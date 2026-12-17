// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.bench

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.sql.{Connection, DriverManager, Statement}
import java.time.Instant
import java.util.Properties
import java.util.concurrent.atomic.AtomicBoolean

import scala.concurrent.duration.{Deadline => _, _}
import scala.util.control.NonFatal

import lakeindex.advisor.plan.OptimizationPlanJson
import lakeindex.advisor.policy.{OptimizationPolicy, PolicyLoader}
import lakeindex.benchmark._
import lakeindex.benchmark.jdbc.{QueryCancelled, QueryRun, TrinoJdbcExecutor}
import lakeindex.benchmark.report._
import lakeindex.catalog.{PolarisIcebergCatalogAdapter, TableRef}
import lakeindex.controlplane.{AdvisorPlanner, BuildInfo, DbTelemetrySink}
import lakeindex.maintenance.{
  CancellationToken,
  MaintenancePlan,
  RewriteMode,
  SparkMaintenanceBackend,
  SparkMaintenanceSession,
  SparkMaintenanceSettings
}
import lakeindex.metadata.config.SyncConfig
import lakeindex.metadata.persistence.{
  BoundedConnectionPool,
  InventoryDao,
  Migrations,
  WorkloadTelemetryDao
}
import lakeindex.metadata.scan.InventoryScanner
import lakeindex.model.Clock
import lakeindex.workload.{
  QueryObservation,
  SqlRedactor,
  TelemetrySettings,
  TrinoEventReceiver,
  Workload,
  WorkloadLoader,
  WorkloadQuerySpec
}

/** `make bench-quick`: the 7-stage quick evaluation under one hard monotonic deadline (ARCHITECTURE
  * §10.6–10.7).
  *
  * The runner is deliberately a thin IO shell over the pure pieces in this package: the stage table
  * ([[StagePlan]]), copy DDL ([[StageCopySql]]), plan-to-variant resolution ([[RewriteTargets]]),
  * execution order ([[AlternationOrder]]), the deadline state machine ([[DeadlineWatcher]]), the
  * run state ([[BenchRunState]]) and report assembly ([[BenchReportAssembly]]). Every partial,
  * timed-out or failed run still produces a report.
  */
object BenchQuick {

  private final case class QuerySource(spec: WorkloadQuerySpec, sql: String)

  private final class StageTimedOut extends RuntimeException("hard deadline reached")

  private final class StageFailed(message: String) extends RuntimeException(message)

  private final class StageNoOp extends RuntimeException("advisor returned no-op")

  /** Resources opened by stages; closed in reverse order on every exit path. */
  private final class RunResources {
    var pool: BoundedConnectionPool = _
    var receiver: TrinoEventReceiver = _
    var adapter: PolarisIcebergCatalogAdapter = _
    var spark: org.apache.spark.sql.SparkSession = _
    val connections = scala.collection.mutable.ArrayBuffer.empty[Connection]

    var inventoryDao: InventoryDao = _
    var telemetryDao: WorkloadTelemetryDao = _
    var baseExecutor: TrinoJdbcExecutor = _
    var optExecutor: TrinoJdbcExecutor = _
    var observationWindowStart: Option[Instant] = None
    var planId: Option[lakeindex.model.OptimizationPlanId] = None
    var targets: Vector[RewriteTarget] = Vector.empty
    var planPath: Option[Path] = None

    def close(): Unit = {
      if (spark != null) {
        try spark.stop()
        catch { case NonFatal(_) => () }
        spark = null
      }
      if (receiver != null) {
        try receiver.stop()
        catch { case NonFatal(_) => () }
        receiver = null
      }
      connections.foreach(connection =>
        try connection.close()
        catch { case NonFatal(_) => () }
      )
      connections.clear()
      if (adapter != null) {
        try adapter.close()
        catch { case NonFatal(_) => () }
        adapter = null
      }
      if (pool != null) {
        try pool.close()
        catch { case NonFatal(_) => () }
        pool = null
      }
    }
  }

  def main(args: Array[String]): Unit =
    if (args.exists(arg => arg == "--help" || arg == "-h")) println(usage)
    else
      BenchConfig.parse(args.toList) match {
        case Left(message) =>
          Console.err.println(s"bench-quick: $message")
          Console.err.println(usage)
          sys.exit(2)
        case Right(config) =>
          sys.exit(run(config))
      }

  // --- top-level flow --------------------------------------------------------

  private def run(cliConfig: BenchConfig): Int = {
    val clock = Clock.system
    val startedAt = Instant.now()
    val stamp = BenchConfig.stamp(startedAt)
    val cwd = Paths.get(sys.props("user.dir")).toAbsolutePath
    val env = BenchEnvironment.load(sys.env, cwd.resolve(".env"))
    def lookup(key: String): Option[String] = env.get(key)

    val config = BenchConfig.applyEnvironmentOverrides(cliConfig, env) match {
      case Right(value) => value
      case Left(message) =>
        Console.err.println(s"bench-quick: configuration error: $message")
        return 2
    }
    val deadlineOverrideNotes =
      if (config.deadline != cliConfig.deadline)
        Vector(
          s"hard deadline shrunk from ${cliConfig.deadline} to ${config.deadline} by " +
            BenchConfig.DeadlineEnv
        )
      else Vector.empty

    val syncConfig = SyncConfig.fromEnv(lookup, "polaris") match {
      case Right(value) => value
      case Left(error) =>
        Console.err.println(s"bench-quick: configuration error: ${error.render}")
        return 2
    }
    val telemetrySettings = TelemetrySettings.fromEnv(lookup) match {
      case Right(value) => value
      case Left(error) =>
        Console.err.println(s"bench-quick: configuration error: ${error.detail}")
        return 2
    }
    val workload = WorkloadLoader.load(config.workloadDir.resolve("workload.yaml")) match {
      case Right(value) => value
      case Left(error) =>
        Console.err.println(s"bench-quick: workload.yaml failed to load: $error")
        return 2
    }
    val policy = PolicyLoader.load(config.policyPath) match {
      case Right(value) => value
      case Left(error) =>
        Console.err.println(s"bench-quick: policy ${config.policyPath}: $error")
        return 2
    }
    val queriesEither = loadQueries(config.workloadDir, workload)
    val queries = queriesEither match {
      case Right(value) => value
      case Left(message) =>
        Console.err.println(s"bench-quick: $message")
        return 2
    }
    val copyTablesEither =
      StageCopySql.loadTableNames(config.workloadDir.resolve("opt-tables.conf"))
    val copyTables = copyTablesEither match {
      case Right(value) => value
      case Left(error) =>
        Console.err.println(s"bench-quick: opt-tables.conf: ${error.detail}")
        return 2
    }

    val hostInfo = captureHostInfo()
    val hostStateStart = PowerThermal.capture()
    val deadline = Deadline(clock.nanoTime, config.deadline)
    val token = CancellationToken()
    val runComplete = new AtomicBoolean(false)
    val resources = new RunResources

    val state = new BenchRunState(
      RunSnapshot(
        startedAt = startedAt,
        stamp = stamp,
        workloadName = workload.name,
        policyName = config.policyPath.toString,
        targetFileSizeBytes = policy.targetFileSizeBytes,
        tolerance = config.tolerance,
        baseSchema = config.baseSchema,
        optSchema = config.optSchema,
        hostStateStart = hostStateStart,
        hostOs = hostInfo.os,
        hostChip = hostInfo.chip,
        hostMemoryBytes = hostInfo.memoryBytes,
        containerVmMemoryBytes = hostInfo.containerVmMemoryBytes,
        gitCommit = captureGitCommit(cwd),
        dependencyVersions = Map(
          "lakeindex" -> BuildInfo.version,
          "scala" -> BuildInfo.scalaVersion,
          "jdk" -> Runtime.version().toString
        ),
        configuredRepetitions = config.repetitions,
        selectedRepetitions = config.repetitions,
        notes = deadlineOverrideNotes
      )
    )

    val reportWritten = new AtomicBoolean(false)

    def assembleNow(): BenchmarkReport = {
      val snapshot = state.snapshot.copy(hostStateEnd = Some(PowerThermal.capture()))
      BenchReportAssembly.assemble(snapshot, Instant.now().toString)
    }

    def writeReportOnce(): Option[(BenchmarkReport, Vector[Path])] =
      if (!reportWritten.compareAndSet(false, true)) None
      else {
        val report = assembleNow()
        val files = writeReportFiles(config.outputDir, stamp, report)
        Some((report, files))
      }

    DeadlineWatcher.start(
      deadline = deadline,
      grace = config.grace,
      clock = clock,
      pollInterval = 250.millis,
      runComplete = runComplete,
      onDeadline = () => token.cancel("hard deadline reached"),
      onGraceExpired = () => {
        // The main thread is still blocked past the grace period (for example inside a Spark
        // action). Write the partial report from the state snapshot and stop the process.
        try writeReportOnce()
        finally {
          Console.out.flush()
          Console.err.flush()
          Runtime.getRuntime.halt(1)
        }
      }
    )

    var timedOut = false
    var failure: Option[String] = None
    try
      runStages(
        config,
        clock,
        deadline,
        state,
        token,
        resources,
        syncConfig,
        telemetrySettings,
        policy,
        queries,
        copyTables
      )
    catch {
      case _: StageTimedOut    => timedOut = true
      case _: StageNoOp        => ()
      case failed: StageFailed => failure = Some(failed.getMessage)
      case NonFatal(error)     => failure = Some(s"unexpected failure: ${describe(error)}")
    } finally {
      runComplete.set(true)
      resources.close()
    }

    val isTimedOut =
      timedOut || (token.isCancelled && failure.isEmpty && state.snapshot.noOpReason.isEmpty)
    state.update { current =>
      current.copy(
        timedOut = current.timedOut || isTimedOut,
        failure = if (isTimedOut) None else failure.orElse(current.failure),
        // Equivalence verification is never skipped: compare whatever paired repetitions exist
        // even when the run stopped early.
        comparisons =
          if (current.comparisons.nonEmpty) current.comparisons
          else computeComparisons(current, queries, config.tolerance)
      )
    }

    writeReportOnce() match {
      case Some((report, files)) =>
        println(ReportWriter.render(report, ReportFormat.Markdown))
        files.foreach(path => println(s"bench-quick: wrote $path"))
        println(s"bench-quick: status ${report.status}")
        if (report.status == RunStatus.Completed) 0 else 1
      case None => 1
    }
  }

  private def loadQueries(
      workloadDir: Path,
      workload: Workload
  ): Either[String, Vector[QuerySource]] = {
    val loaded = workload.queries.map { spec =>
      val path = workloadDir.resolve(spec.file)
      try Right(QuerySource(spec, Files.readString(path, StandardCharsets.UTF_8)))
      catch {
        case NonFatal(error) =>
          Left(s"query ${spec.id} in $path: ${describe(error)}")
      }
    }
    loaded.collectFirst { case Left(message) => message } match {
      case Some(message) => Left(message)
      case None          => Right(loaded.flatMap(_.toOption))
    }
  }

  // --- stages ----------------------------------------------------------------

  private def runStages(
      config: BenchConfig,
      clock: Clock,
      deadline: Deadline,
      state: BenchRunState,
      token: CancellationToken,
      resources: RunResources,
      syncConfig: SyncConfig,
      telemetrySettings: TelemetrySettings,
      policy: OptimizationPolicy,
      queries: Vector[QuerySource],
      copyTables: Vector[String]
  ): Unit = {
    def checkDeadline(): Unit =
      if (token.isCancelled) throw new StageTimedOut

    def runStage(name: String)(body: => Unit): Unit = {
      val contingency = state.snapshot.stageOutcomes.lastOption
        .map(_.contingencyRemaining)
        .getOrElse(StagePlan.contingency)
      val budget = StagePlan.budgetFor(name, contingency)
      state.update(_.copy(inFlightStage = Some(name)))
      val started = clock.nanoTime
      body
      val elapsed = FiniteDuration(math.max(0L, clock.nanoTime - started), NANOSECONDS)
      state.update(current =>
        current.copy(
          stageOutcomes = current.stageOutcomes :+ budget.complete(elapsed),
          inFlightStage = None
        )
      )
    }

    def fail(message: String): Nothing = throw new StageFailed(message)

    // ----- Stage 1: preflight ------------------------------------------------

    runStage(StagePlan.preflight) {
      checkDeadline()
      loadJdbcDriver("org.postgresql.Driver")
      loadJdbcDriver("io.trino.jdbc.TrinoDriver")
      val pool = new BoundedConnectionPool(syncConfig.postgres)
      resources.pool = pool
      Migrations.apply(pool) match {
        case Right(_)    => ()
        case Left(error) => fail(s"migration failed: ${error.detail}")
      }
      resources.inventoryDao = new InventoryDao(pool)
      resources.telemetryDao = new WorkloadTelemetryDao(pool)

      val receiver =
        new TrinoEventReceiver(telemetrySettings, new DbTelemetrySink(resources.telemetryDao))
      receiver.start() match {
        case Right(_) => resources.receiver = receiver
        case Left(error) =>
          fail(
            s"telemetry receiver could not bind ${telemetrySettings.host}:${telemetrySettings.port} " +
              s"(${error.detail}); stop any standalone receiver first"
          )
      }

      val adapter = new PolarisIcebergCatalogAdapter(syncConfig.polaris)
      resources.adapter = adapter

      val baseTables = adapter.listTables(config.baseSchema) match {
        case Right(tables) => tables.map(_.name).toSet
        case Left(error) =>
          fail(s"catalog list ${config.baseSchema} failed: ${error.operation}: ${error.detail}")
      }
      val missing = copyTables.filterNot(baseTables.contains)
      if (missing.nonEmpty)
        fail(
          s"${config.baseSchema} is missing table(s) ${missing.mkString(", ")}; run make bench-seed"
        )

      val baseConnection =
        try connect(config.jdbcUrl(config.baseSchema), config.user)
        catch { case NonFatal(error) => fail(s"cannot connect to Trino: ${describe(error)}") }
      resources.connections += baseConnection
      val executor = new TrinoJdbcExecutor(baseConnection, clock, 600, Some(token))
      resources.baseExecutor = executor

      val trinoVersion =
        try queryVersion(executor)
        catch { case NonFatal(error) => fail(s"Trino health check failed: ${describe(error)}") }
      state.update(current =>
        current.copy(dependencyVersions = current.dependencyVersions + ("trino" -> trinoVersion))
      )

      val lineitemFiles =
        tableFileStats(executor, config.catalog, config.baseSchema, "lineitem").fileCount
      if (lineitemFiles < MinLineitemFiles)
        fail(
          s"${config.baseSchema}.lineitem has $lineitemFiles data file(s); the small-file profile " +
            s"needs at least $MinLineitemFiles (PLAN D3)"
        )

      copyTables.foreach { table =>
        adapter.loadTableInfo(TableRef(config.baseSchema, table)) match {
          case Right(info) =>
            val snapshotId = info.currentSnapshotId.map(_.value.toString).getOrElse("unavailable")
            state.update(current =>
              current.copy(
                baselineSnapshotIds = current.baselineSnapshotIds + (table -> snapshotId)
              )
            )
          case Left(error) =>
            fail(
              s"catalog read of ${config.baseSchema}.$table failed: ${error.operation}: ${error.detail}"
            )
        }
      }
    }

    // ----- Stage 2: profiling pass (also the base warm-up) -------------------

    runStage(StagePlan.profiling) {
      checkDeadline()
      val executor = resources.baseExecutor
      val telemetryDao = resources.telemetryDao
      val windowStart = Instant.now()
      resources.observationWindowStart = Some(windowStart)
      val records = Vector.newBuilder[ExecutionRecord]
      queries.foreach { query =>
        checkDeadline()
        val run = executeChecked(executor, query.sql, token)
        records += ExecutionRecord(
          query = query.spec.id,
          variant = Variant.Base.name,
          repetition = 0,
          result = run.result,
          elapsedMs = run.elapsedMs,
          stats = run.stats
        )
        val persisted = waitForEvent(
          telemetryDao,
          run.stats.queryId,
          windowStart,
          EventWaitTimeout,
          deadline,
          clock,
          token
        )
        if (!persisted)
          state.update(current =>
            current.copy(
              notes = current.notes :+
                s"profiling event for ${query.spec.id} was not persisted within ${EventWaitTimeout.toSeconds}s"
            )
          )
      }
      state.update(_.copy(profiling = records.result()))
    }

    // ----- Stage 3: metadata sync + workload analysis + advisor plan ---------

    runStage(StagePlan.plan) {
      checkDeadline()
      val adapter = resources.adapter
      val scanner = new InventoryScanner(adapter, resources.inventoryDao, syncConfig)
      val syncReport = scanner.syncNamespace(config.baseSchema)
      if (syncReport.failed)
        fail(s"inventory sync failed for ${syncReport.failedCount} table(s)")
      val inventory = resources.inventoryDao.readTableInventories(Some(config.baseSchema)) match {
        case Right(rows) => rows
        case Left(error) => fail(s"inventory read failed: ${error.detail}")
      }
      val since = resources.observationWindowStart.getOrElse(Instant.EPOCH)
      val observations = resources.telemetryDao
        .loadObservations(Some(since.minusSeconds(1)), None, ObservationLimit) match {
        case Right(rows) => rows
        case Left(error) => fail(s"telemetry read failed: ${error.detail}")
      }
      val fingerprints = queries.map { query =>
        SqlRedactor.normalize(query.sql) match {
          case Right(normalized) => normalized.fingerprint
          case Left(error) =>
            fail(s"query ${query.spec.id} could not be fingerprinted: ${error.detail}")
        }
      }.toSet

      val plan = AdvisorPlanner.plan(
        policy,
        inventory,
        observations,
        Some(fingerprints),
        Some(config.baseSchema)
      )
      Files.createDirectories(config.outputDir)
      val planPath = config.outputDir.resolve(s"bench-quick-${state.snapshot.stamp}.plan.json")
      Files.writeString(planPath, OptimizationPlanJson.render(plan), StandardCharsets.UTF_8)
      resources.planPath = Some(planPath)
      state.update(current =>
        current.copy(notes =
          current.notes ++ Vector(
            s"advisor plan ${plan.planId.value} decision ${plan.decision}; plan JSON: ${planPath.getFileName}"
          )
        )
      )

      if (plan.decision != "recommend" || plan.actions.isEmpty) {
        val reason =
          plan.noOpReason.getOrElse(s"advisor decision '${plan.decision}' with no actions")
        val exclusions = plan.excluded
          .map(exclusion => s"${exclusion.tableName.getOrElse("?")}:${exclusion.gate}")
          .mkString(", ")
        state.update(current =>
          current.copy(
            noOpReason = Some(reason),
            notes = current.notes ++
              (if (exclusions.nonEmpty) Vector(s"advisor exclusions: $exclusions")
               else Vector.empty)
          )
        )
        throw new StageNoOp
      }

      RewriteTargets.fromPlan(plan, copyTables) match {
        case Right(targets) =>
          resources.planId = Some(plan.planId)
          resources.targets = targets
        case Left(error) =>
          fail(s"advisor plan is outside the ${config.optSchema} scope: ${error.detail}")
      }
    }

    // ----- Stage 4: reset + physical CTAS copy -------------------------------

    runStage(StagePlan.copy) {
      checkDeadline()
      val ddl = StageCopySql.ddl(
        copyTables,
        config.catalog,
        config.baseSchema,
        config.optSchema,
        policy.targetFileSizeBytes
      )
      val baseConnection = resources.connections.head
      ddl.foreach { sql =>
        checkDeadline()
        executeDdl(baseConnection, sql, token)
      }
      val optConnection =
        try connect(config.jdbcUrl(config.optSchema), config.user)
        catch {
          case NonFatal(error) =>
            fail(s"cannot connect to Trino ${config.optSchema}: ${describe(error)}")
        }
      resources.connections += optConnection
      resources.optExecutor = new TrinoJdbcExecutor(optConnection, clock, 600, Some(token))

      copyTables.foreach { table =>
        checkDeadline()
        val info = resources.adapter.loadTableInfo(TableRef(config.optSchema, table)) match {
          case Right(value) => value
          case Left(error) =>
            fail(
              s"catalog read of ${config.optSchema}.$table failed: ${error.operation}: ${error.detail}"
            )
        }
        val before = tableFileStats(resources.baseExecutor, config.catalog, config.optSchema, table)
        val snapshotId = info.currentSnapshotId.map(_.value.toString).getOrElse("unavailable")
        state.update(current =>
          current.copy(
            tableUuids = current.tableUuids + (table -> info.tableUuid.value.toString),
            optimizedSnapshotIds = current.optimizedSnapshotIds + (table -> snapshotId),
            tableStats =
              current.tableStats + (table -> TableStats(before = Some(before), after = None))
          )
        )
      }
    }

    // ----- Stage 5: sorted rewrite (Spark, in-process) -----------------------

    runStage(StagePlan.rewrite) {
      checkDeadline()
      val planId = resources.planId.getOrElse(fail("no advisor plan for the rewrite stage"))
      val spark = SparkMaintenanceSession.create(syncConfig.polaris, SparkMaintenanceSettings())
      resources.spark = spark
      try {
        val backend = new SparkMaintenanceBackend(spark, resources.adapter)
        resources.targets.foreach { target =>
          if (!token.isCancelled) {
            checkDeadline()
            val info = resources.adapter
              .loadTableInfo(TableRef(config.optSchema, target.tableName)) match {
              case Right(value) => value
              case Left(error) =>
                fail(
                  s"catalog read of ${config.optSchema}.${target.tableName} failed: ${error.operation}: ${error.detail}"
                )
            }
            val snapshot = resources.adapter.loadCurrentSnapshot(info) match {
              case Right(Some(value)) => value
              case Right(None) =>
                fail(s"${config.optSchema}.${target.tableName} has no current snapshot")
              case Left(error) =>
                fail(
                  s"snapshot read failed for ${target.tableName}: ${error.operation}: ${error.detail}"
                )
            }
            val schema = info.schemas
              .find(_.schemaId == info.currentSchemaId)
              .getOrElse(fail(s"${target.tableName} current schema is missing"))
            val fieldId = RewriteTargets.resolveField(target, schema) match {
              case Right(value) => value
              case Left(error)  => fail(error.detail)
            }
            val maintenancePlan = MaintenancePlan.fromSnapshot(
              planId = planId,
              info = info,
              source = snapshot,
              sortFieldId = fieldId,
              targetFileSizeBytes = policy.targetFileSizeBytes,
              rewriteMode = RewriteMode.Sort
            )
            val validated = backend.validate(maintenancePlan) match {
              case Right(value) => value
              case Left(error) => fail(s"validation of ${target.tableName} failed: ${error.detail}")
            }
            backend.rewrite(validated, token) match {
              case Right(result) =>
                state.update(current =>
                  current.copy(
                    rewrites = current.rewrites :+ RewriteOutcome(
                      target.tableName,
                      Right(
                        RewriteStats(
                          bytes = result.rewrittenDataBytes,
                          durationMs = result.durationMillis,
                          outputFileCount = result.afterDataFileCount.toLong
                        )
                      )
                    ),
                    optimizedSnapshotIds =
                      current.optimizedSnapshotIds + (target.tableName -> result.afterSnapshotId.value.toString)
                  )
                )
              case Left(error) if token.isCancelled =>
                state.update(current =>
                  current.copy(
                    rewrites = current.rewrites :+ RewriteOutcome(
                      target.tableName,
                      Left("rewrite cancelled at the hard deadline")
                    )
                  )
                )
                throw new StageTimedOut
              case Left(error) =>
                fail(s"rewrite of ${target.tableName} failed: ${error.detail}")
            }
          }
        }
      } finally {
        try spark.stop()
        catch { case NonFatal(_) => () }
        resources.spark = null
      }

      copyTables.foreach { table =>
        checkDeadline()
        val after = tableFileStats(resources.baseExecutor, config.catalog, config.optSchema, table)
        val snapshotId = resources.adapter
          .loadTableInfo(TableRef(config.optSchema, table))
          .toOption
          .flatMap(_.currentSnapshotId)
          .map(_.value.toString)
        state.update { current =>
          val existing = current.tableStats.getOrElse(table, TableStats(None, None))
          current.copy(
            tableStats = current.tableStats + (table -> existing.copy(after = Some(after))),
            optimizedSnapshotIds = snapshotId.fold(current.optimizedSnapshotIds)(id =>
              current.optimizedSnapshotIds + (table -> id)
            )
          )
        }
      }
    }

    // ----- Stage 6: warm-up + alternating measured repetitions ---------------

    runStage(StagePlan.measure) {
      checkDeadline()
      val baseExecutor = resources.baseExecutor
      val optExecutor = resources.optExecutor
      val byId = queries.map(query => query.spec.id -> query).toMap

      // One discarded warm-up pass on bench_opt (the base warm-up is the stage-2 profiling pass).
      queries.foreach { query =>
        checkDeadline()
        executeChecked(optExecutor, query.sql, token)
      }

      val profilingSumMs = state.snapshot.profiling.map(_.elapsedMs).sum
      val perRepetitionMs = math.max(1.0, 2.0 * profilingSumMs * 1.5)
      val decision =
        RepetitionPolicy.plan(
          config.repetitions,
          math.round(perRepetitionMs).millis,
          deadline.remaining(clock)
        )
      state.update(current =>
        current.copy(reducedRepetitions = decision.reduced, selectedRepetitions = decision.selected)
      )

      val schedule = AlternationOrder.schedule(queries.map(_.spec), decision.selected)
      schedule.foreach { execution =>
        checkDeadline()
        val source = byId(execution.query)
        val executor = execution.variant match {
          case Variant.Base => baseExecutor
          case Variant.Opt  => optExecutor
        }
        val run = executeChecked(executor, source.sql, token)
        val repetition = execution.repetition.getOrElse(0)
        state.update(current =>
          current.copy(measured =
            current.measured :+
              ExecutionRecord(
                query = execution.query,
                variant = execution.variant.name,
                repetition = repetition,
                result = run.result,
                elapsedMs = run.elapsedMs,
                stats = run.stats
              )
          )
        )
      }

      // `physicalInputRows` is not exposed by trino-jdbc; join it from the persisted engine events
      // by query ID. A missing event leaves the metric unavailable, never guessed.
      val queryIds = state.snapshot.measured.flatMap(_.stats.queryId).toSet
      if (queryIds.nonEmpty) {
        val waitLimit =
          math.min(EventWaitTimeout.toNanos, deadline.remaining(clock).toNanos).nanos
        val events = waitForEvents(
          resources.telemetryDao,
          queryIds,
          resources.observationWindowStart.getOrElse(Instant.EPOCH),
          waitLimit,
          clock
        )
        state.update(current =>
          current.copy(measured = current.measured.map { record =>
            val rows = record.stats.queryId
              .flatMap(events.get)
              .flatMap(_.stats.physicalInputRows)
            rows match {
              case Some(value) =>
                record.copy(stats = record.stats.withPhysicalInputRows(Some(value)))
              case None => record
            }
          })
        )
      }
    }

    // ----- Stage 7: equivalence + report -------------------------------------

    runStage(StagePlan.report) {
      checkDeadline()
      state.update(
        _.copy(comparisons = computeComparisons(state.snapshot, queries, config.tolerance))
      )
    }
  }

  // --- helpers ---------------------------------------------------------------

  private val EventWaitTimeout: FiniteDuration = 30.seconds
  private val ObservationLimit = 200000
  private val MinLineitemFiles = 8

  private def checkDeadlineFlag(token: CancellationToken): Unit =
    if (token.isCancelled) throw new StageTimedOut

  private def executeChecked(
      executor: TrinoJdbcExecutor,
      sql: String,
      token: CancellationToken
  ): QueryRun =
    try executor.execute(sql)
    catch {
      case _: QueryCancelled                                 => throw new StageTimedOut
      case error: java.sql.SQLException if token.isCancelled => throw new StageTimedOut
      case NonFatal(error)                                   =>
        // Structured error: query IDs and exception types only; never overstate a cancelled query.
        if (token.isCancelled) throw new StageTimedOut
        else throw new StageFailed(s"query execution failed: ${describe(error)}")
    }

  private def waitForEvent(
      dao: WorkloadTelemetryDao,
      queryId: Option[String],
      since: Instant,
      timeout: FiniteDuration,
      deadline: Deadline,
      clock: Clock,
      token: CancellationToken
  ): Boolean =
    queryId match {
      case None => false
      case Some(id) =>
        val started = clock.nanoTime
        var found = false
        var keepLooking = true
        while (!found && keepLooking) {
          dao.loadObservations(Some(since.minusSeconds(1)), None, ObservationLimit) match {
            case Right(observations) =>
              found = observations.exists(_.queryId == id)
              if (!found) {
                val elapsed = FiniteDuration(clock.nanoTime - started, NANOSECONDS)
                val expired =
                  elapsed >= timeout || deadline.isExpired(clock) || token.isCancelled
                if (expired) keepLooking = false
                else
                  try Thread.sleep(200L)
                  catch { case _: InterruptedException => keepLooking = false }
              }
            case Left(_) =>
              keepLooking = false
          }
        }
        if (token.isCancelled) checkDeadlineFlag(token)
        found
    }

  private def waitForEvents(
      dao: WorkloadTelemetryDao,
      queryIds: Set[String],
      since: Instant,
      timeout: FiniteDuration,
      clock: Clock
  ): Map[String, QueryObservation] = {
    val started = clock.nanoTime
    var collected = Map.empty[String, QueryObservation]
    var done = false
    while (!done) {
      dao.loadObservations(Some(since.minusSeconds(1)), None, ObservationLimit) match {
        case Right(observations) =>
          collected = observations
            .filter(observation => queryIds.contains(observation.queryId))
            .map(observation => observation.queryId -> observation)
            .toMap
          val elapsed = FiniteDuration(clock.nanoTime - started, NANOSECONDS)
          if (collected.size >= queryIds.size || elapsed >= timeout) done = true
          else
            try Thread.sleep(200L)
            catch { case _: InterruptedException => done = true }
        case Left(_) => done = true
      }
    }
    collected
  }

  private def computeComparisons(
      snapshot: RunSnapshot,
      queries: Vector[QuerySource],
      tolerance: Double
  ): Vector[ComparisonRecord] = {
    val measured = snapshot.measured.filter(_.repetition > 0)
    val byKey =
      measured.map(record => (record.query, record.variant, record.repetition) -> record).toMap
    val repetitions = measured.map(_.repetition).distinct.sorted
    queries.flatMap { query =>
      repetitions.flatMap { repetition =>
        for {
          base <- byKey.get((query.spec.id, Variant.Base.name, repetition))
          opt <- byKey.get((query.spec.id, Variant.Opt.name, repetition))
        } yield {
          val config = ComparisonConfig(
            relativeTolerance = tolerance,
            hasLimit = query.spec.hasLimit,
            orderIsTotal = query.spec.orderIsTotal
          )
          val multiset = ResultComparator.compare(base.result, opt.result, config)
          val ordered =
            if (query.spec.hasLimit)
              Some(ResultComparator.compareInOrder(base.result, opt.result, config))
            else None
          ComparisonRecord(query.spec.id, repetition, multiset, ordered)
        }
      }
    }
  }

  private def executeDdl(connection: Connection, sql: String, token: CancellationToken): Unit = {
    if (token.isCancelled) throw new StageTimedOut
    val statement: Statement = connection.createStatement()
    try {
      statement.setQueryTimeout(120)
      statement.execute(sql)
    } catch {
      case error: java.sql.SQLException if token.isCancelled => throw new StageTimedOut
      case NonFatal(error) =>
        throw new StageFailed(s"stage-4 DDL failed: ${describe(error)}")
    } finally statement.close()
  }

  private def connect(url: String, user: String): Connection = {
    val properties = new Properties()
    properties.setProperty("user", user)
    properties.setProperty("source", "lakeindex-bench-quick")
    DriverManager.setLoginTimeout(30)
    DriverManager.getConnection(url, properties)
  }

  private def loadJdbcDriver(name: String): Unit =
    try Class.forName(name, true, Thread.currentThread().getContextClassLoader)
    catch { case _: ClassNotFoundException => () }

  private def queryVersion(executor: TrinoJdbcExecutor): String =
    executor
      .execute("SELECT version()")
      .result
      .rows
      .headOption
      .flatMap(_.headOption)
      .collect { case CellValue.Text(value) => value }
      .getOrElse("unavailable")

  /** Data-file count, bytes and row groups from Trino's own `$files` metadata table. */
  private def tableFileStats(
      executor: TrinoJdbcExecutor,
      catalog: String,
      schema: String,
      table: String
  ): TableSize = {
    val sql =
      s"""SELECT
         |  count(*) FILTER (WHERE content = 0),
         |  coalesce(sum(file_size_in_bytes) FILTER (WHERE content = 0), 0),
         |  coalesce(sum(cardinality(split_offsets)) FILTER (WHERE content = 0), 0),
         |  count(*) FILTER (WHERE content = 0 AND split_offsets IS NULL)
         |FROM $catalog.$schema."$table$$files"""".stripMargin
    val row = executor.execute(sql).result.rows.headOption.getOrElse {
      throw new StageFailed(s"no rows from $catalog.$schema.\"$table$$files\"")
    }
    val values = row.map {
      case CellValue.Integral(value) => value
      case other                     => throw new StageFailed(s"unexpected file-stat cell $other")
    }
    val files = values.headOption.getOrElse(0L)
    val bytes = values.lift(1).getOrElse(0L)
    val rowGroups = values.lift(2).getOrElse(0L)
    val missingOffsets = values.lift(3).getOrElse(0L)
    TableSize(
      fileCount = files,
      bytes = bytes,
      rowGroups = if (missingOffsets > 0L) None else Some(rowGroups)
    )
  }

  private final case class HostInfo(
      os: String,
      chip: String,
      memoryBytes: Option[Long],
      containerVmMemoryBytes: Option[Long]
  )

  private def captureHostInfo(): HostInfo = {
    val os = commandOutput("uname", "-sr")
      .getOrElse(s"${System.getProperty("os.name")} ${System.getProperty("os.version")}")
    val chip = commandOutput("sysctl", "-n", "machdep.cpu.brand_string")
      .orElse(commandOutput("uname", "-m"))
      .getOrElse("unavailable")
    val memory = commandOutput("sysctl", "-n", "hw.memsize").flatMap(_.toLongOption)
    val vmMemory =
      commandOutput("docker", "info", "--format", "{{.MemTotal}}").flatMap(_.toLongOption)
    HostInfo(os, chip, memory, vmMemory)
  }

  private def captureGitCommit(cwd: Path): Option[String] =
    commandOutput("git", "-C", cwd.toString, "rev-parse", "--short", "HEAD")

  private def commandOutput(command: String*): Option[String] =
    try {
      val process = new ProcessBuilder(command: _*).redirectErrorStream(true).start()
      try {
        val output =
          new String(process.getInputStream.readAllBytes(), StandardCharsets.UTF_8)
        val finished = process.waitFor(5, java.util.concurrent.TimeUnit.SECONDS)
        if (finished && process.exitValue() == 0)
          output.linesIterator.map(_.trim).find(_.nonEmpty)
        else None
      } finally process.destroyForcibly()
    } catch {
      case NonFatal(_) => None
    }

  private[bench] def writeReportFiles(
      outputDir: Path,
      stamp: String,
      report: BenchmarkReport
  ): Vector[Path] = {
    Files.createDirectories(outputDir)
    val base = s"bench-quick-$stamp"
    val json = outputDir.resolve(s"$base.json")
    val csv = outputDir.resolve(s"$base.csv")
    val md = outputDir.resolve(s"$base.md")
    Files.writeString(json, ReportWriter.render(report, ReportFormat.Json), StandardCharsets.UTF_8)
    Files.writeString(csv, ReportWriter.render(report, ReportFormat.Csv), StandardCharsets.UTF_8)
    Files.writeString(
      md,
      ReportWriter.render(report, ReportFormat.Markdown),
      StandardCharsets.UTF_8
    )
    Vector(md, json, csv)
  }

  private def describe(error: Throwable): String =
    Option(error.getMessage).map(_.trim).filter(_.nonEmpty).getOrElse(error.getClass.getSimpleName)

  val usage: String =
    """Usage: lakeindex-bench [options]
      |
      |  --deadline <dur>      Hard monotonic deadline for stages 1-7 (default: 27m)
      |  --grace <dur>         Unwind grace after the deadline before a forced partial report (default: 90s)
      |                        (env LAKEINDEX_BENCH_DEADLINE can only shrink --deadline, e.g. 30s)
      |  --workload <dir>      Workload directory (default: bench/tpch-sf1-quick)
      |  --policy <yaml>       Policy YAML (default: bench/tpch-sf1-quick/policy.yaml)
      |  --output <dir>        Report directory (default: bench/results)
      |  --repetitions <n>     Configured measured repetitions, may only be reduced (default: 3)
      |  --tolerance <value>   Relative tolerance for floating columns (default: 1e-9)
      |  --base-schema <name>  Baseline schema (default: bench_base)
      |  --opt-schema <name>   Optimized variant schema (default: bench_opt)
      |  --trino-url <url>     Trino base URL (default: http://localhost:8080)
      |  --catalog <name>      Trino catalog (default: iceberg)
      |  --user <name>         JDBC user (default: lakeindex-bench)
      |  --help                Print this help
      |""".stripMargin
}
