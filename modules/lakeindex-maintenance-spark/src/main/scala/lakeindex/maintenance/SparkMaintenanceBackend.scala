// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.maintenance

import java.util.UUID

import scala.util.control.NonFatal

import org.apache.iceberg.{HasTableOperations, NullOrder, Snapshot, SortOrder, Table, TableMetadata}
import org.apache.iceberg.actions.{RewriteDataFiles, SizeBasedFileRewritePlanner}
import org.apache.iceberg.spark.Spark3Util
import org.apache.iceberg.spark.actions.SparkActions
import org.apache.spark.scheduler.{SparkListener, SparkListenerJobEnd, SparkListenerJobStart}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connector.catalog.{Identifier, TableCatalog}

import lakeindex.catalog.{CatalogAdapter, CatalogError, CurrentSnapshot}
import lakeindex.model._

/** Executes a validated maintenance plan through Iceberg's Spark `RewriteDataFiles` action.
  *
  * Safety properties:
  *   - The action is Iceberg's own rewrite implementation. No manifest or snapshot metadata is
  *     hand-edited; the commit goes through `RewriteFiles` with the action's validation.
  *   - Partial progress is disabled. A failed or cancelled rewrite never leaves a partially
  *     rewritten table: the commit is a single atomic replacement at the end.
  *   - The live snapshot and file sets must still equal the validated plan. The action scans the
  *     table's current snapshot, so this guard is what makes the action's scope identical to the
  *     plan's selected files. A concurrent change requires a replan.
  *   - Cancellation cancels Spark jobs only. It never interrupts a thread, so a commit already in
  *     flight completes atomically; the result records that cancellation arrived too late.
  *   - The committed snapshot is verified independently through the catalog adapter: it descends
  *     from the source snapshot, carries this plan's marker, and no selected input file remains.
  */
final class SparkMaintenanceBackend(
    spark: SparkSession,
    adapter: CatalogAdapter,
    settings: SparkMaintenanceSettings = SparkMaintenanceSettings(),
    clock: Clock = Clock.system
) extends MaintenanceBackend {

  override val backendName: String = "spark-rewrite"

  private val validator = new CatalogMaintenanceBackend(adapter)

  override def validate(plan: MaintenancePlan): Either[MaintenanceError, ValidatedPlan] =
    validator.validate(plan)

  override def rewrite(validated: ValidatedPlan): Either[MaintenanceError, MaintenanceResult] =
    rewrite(validated, CancellationToken())

  override def rewrite(
      validated: ValidatedPlan,
      cancellation: CancellationToken
  ): Either[MaintenanceError, MaintenanceResult] = {
    val plan = validated.plan
    try {
      cancellation.checkpoint("start")
      inspectScope(validated).flatMap { live =>
        cancellation.checkpoint("table load")
        loadIcebergTable(plan).flatMap { table =>
          executeRewrite(validated, live, table, cancellation)
        }
      }
    } catch {
      case cancelled: RewriteCancelled =>
        Left(MaintenanceError.RewriteCancelled(cancelled.reason, plan.sourceSnapshotId))
    }
  }

  // --- pre-flight ------------------------------------------------------------

  /** Re-run the conflict policy now and require that the action's current-snapshot scan sees
    * exactly the files the plan selected. Appends are safe for Iceberg but would widen the rewrite
    * beyond the plan, so they require a replan until a file-scoped action is available.
    */
  private def inspectScope(validated: ValidatedPlan): Either[MaintenanceError, ValidatedPlan] = {
    val plan = validated.plan
    validator.validate(plan).flatMap { current =>
      if (
        current.currentSnapshot.snapshot.snapshotId !=
          validated.currentSnapshot.snapshot.snapshotId
      )
        Left(
          MaintenanceError.RewriteScopeChanged(
            s"the table changed after validation (validated at " +
              s"${validated.currentSnapshot.snapshot.snapshotId.value}, now at " +
              s"${current.currentSnapshot.snapshot.snapshotId.value})"
          )
        )
      else if (current.currentSnapshot.snapshot.snapshotId != plan.sourceSnapshotId)
        Left(
          MaintenanceError.RewriteScopeChanged(
            s"the validated plan includes ${current.appendedDataFiles.size} appended data file(s); " +
              "the rewrite action scans the current snapshot and would rewrite files outside the plan"
          )
        )
      else if (current.sortColumnName != validated.sortColumnName)
        Left(
          MaintenanceError.RewriteScopeChanged(
            s"the sort field now resolves to '${current.sortColumnName}' instead of " +
              s"'${validated.sortColumnName}'"
          )
        )
      else {
        val liveData = current.currentSnapshot.membership.dataFiles.map(_.fileId).toSet
        val liveDeletes = current.currentSnapshot.membership.deleteFiles.map(_.fileId).toSet
        if (liveData != plan.selectedDataFileSet)
          Left(
            MaintenanceError.RewriteScopeChanged(
              s"live data files (${liveData.size}) differ from the plan's selected data files " +
                s"(${plan.selectedDataFileSet.size})"
            )
          )
        else if (liveDeletes != plan.selectedDeleteFileSet)
          Left(
            MaintenanceError.RewriteScopeChanged(
              s"live delete files (${liveDeletes.size}) differ from the plan's selected delete " +
                s"files (${plan.selectedDeleteFileSet.size})"
            )
          )
        else Right(current)
      }
    }
  }

  /** Load the Iceberg table through the Spark catalog and re-check the table UUID. */
  private def loadIcebergTable(plan: MaintenancePlan): Either[MaintenanceError, Table] =
    try {
      val namespace = plan.tableRef.namespace.split('.').filter(_.nonEmpty)
      if (namespace.isEmpty)
        Left(MaintenanceError.RewriteFailed("table namespace is empty"))
      else
        spark.sessionState.catalogManager.catalog(settings.catalogName) match {
          case catalog: TableCatalog =>
            val sparkTable = catalog.loadTable(Identifier.of(namespace, plan.tableRef.name))
            val table = Spark3Util.toIcebergTable(sparkTable)
            // The Spark catalog can hand back a cached table; refresh before reading the
            // snapshot the action will scan.
            table.refresh()
            tableMetadata(table) match {
              case Left(error) => Left(error)
              case Right(metadata) =>
                TableUuid.parse(metadata.uuid()) match {
                  case Right(uuid) if uuid == plan.tableUuid =>
                    val current = Option(table.currentSnapshot()).map(_.snapshotId())
                    if (current.contains(plan.sourceSnapshotId.value)) Right(table)
                    else
                      Left(
                        MaintenanceError.RewriteScopeChanged(
                          s"the Spark table is at snapshot " +
                            s"${current.map(_.toString).getOrElse("<none>")}, not the plan's " +
                            s"source ${plan.sourceSnapshotId.value}"
                        )
                      )
                  case Right(uuid) =>
                    Left(MaintenanceError.TableUuidMismatch(plan.tableUuid, uuid))
                  case Left(error) =>
                    Left(MaintenanceError.RewriteFailed(s"invalid table UUID in metadata: $error"))
                }
            }
          case other =>
            Left(
              MaintenanceError.RewriteFailed(
                s"Spark catalog '${settings.catalogName}' is not a table catalog " +
                  s"(${other.getClass.getName})"
              )
            )
        }
    } catch {
      case NonFatal(error) => Left(MaintenanceError.RewriteFailed(describe(error)))
    }

  private def tableMetadata(table: Table): Either[MaintenanceError, TableMetadata] =
    table match {
      case operations: HasTableOperations => Right(operations.operations().current())
      case other =>
        Left(
          MaintenanceError.RewriteFailed(
            s"table '${other.name()}' does not expose TableOperations"
          )
        )
    }

  // --- rewrite ---------------------------------------------------------------

  private def executeRewrite(
      validated: ValidatedPlan,
      live: ValidatedPlan,
      table: Table,
      cancellation: CancellationToken
  ): Either[MaintenanceError, MaintenanceResult] = {
    val plan = validated.plan
    val before = live.currentSnapshot
    val beforeRecordCount = before.membership.dataFiles.iterator.map(_.recordCount).sum

    for {
      sortOrder <- sortOrderFor(plan, table)
      outcome <- {
        cancellation.checkpoint("rewrite action")
        val action = configureAction(plan, table, sortOrder)
        Right(runAction(action, cancellation))
      }
      result <- complete(
        validated,
        table,
        before,
        beforeRecordCount,
        outcome,
        cancellation
      )
    } yield result
  }

  private def sortOrderFor(
      plan: MaintenancePlan,
      table: Table
  ): Either[MaintenanceError, Option[SortOrder]] =
    if (plan.rewriteMode == RewriteMode.BinPack) Right(None)
    else
      Option(table.schema().findField(plan.sortFieldId.value)) match {
        case None =>
          Left(
            MaintenanceError.FieldMissing(
              plan.sortFieldId,
              SchemaId(table.schema().schemaId()),
              "current Spark table"
            )
          )
        case Some(field) =>
          // Resolve by field ID, then sort by the current name. NULLS LAST matches the common
          // SQL default; null placement does not affect correctness.
          Right(
            Some(
              SortOrder
                .builderFor(table.schema())
                .asc(field.name(), NullOrder.NULLS_LAST)
                .build()
            )
          )
      }

  private def configureAction(
      plan: MaintenancePlan,
      table: Table,
      sortOrder: Option[SortOrder]
  ): RewriteDataFiles = {
    val action = SparkActions
      .get(spark)
      .rewriteDataFiles(table)
      // One atomic commit at the end: cancellation or failure leaves the old snapshot.
      .option(RewriteDataFiles.PARTIAL_PROGRESS_ENABLED, "false")
      .option(RewriteDataFiles.TARGET_FILE_SIZE_BYTES, plan.targetFileSizeBytes.toString)
      .option(
        RewriteDataFiles.MAX_CONCURRENT_FILE_GROUP_REWRITES,
        settings.maxConcurrentFileGroupRewrites.toString
      )
      .option(RewriteDataFiles.REWRITE_JOB_ORDER, RewriteDataFiles.REWRITE_JOB_ORDER_DEFAULT)
      // The plan selected every current file; rewrite the plan, not just files below thresholds.
      .option(SizeBasedFileRewritePlanner.REWRITE_ALL, "true")
      // New data files take a new sequence number, so delete files already applied by the
      // rewrite no longer apply to the output and can be removed as dangling.
      .option(RewriteDataFiles.USE_STARTING_SEQUENCE_NUMBER, "false")
      .option(RewriteDataFiles.REMOVE_DANGLING_DELETES, "true")
      .snapshotProperty("lakeindex.plan-id", plan.planId.value)
      .snapshotProperty("lakeindex.rewrite-mode", plan.rewriteMode.name)

    plan.rewriteMode match {
      case RewriteMode.Sort =>
        sortOrder match {
          case Some(order) => action.sort(order)
          case None        => action.sort()
        }
      case RewriteMode.BinPack => action.binPack()
    }
  }

  /** Run the action with cooperative, non-interrupting Spark job cancellation. */
  private def runAction(
      action: RewriteDataFiles,
      cancellation: CancellationToken
  ): SparkActionOutcome = {
    val sc = spark.sparkContext
    val jobTag = s"lakeindex-rewrite-${UUID.randomUUID()}"
    val jobGroup = s"lakeindex-rewrite-${UUID.randomUUID()}"
    val canceller = new RewriteJobCanceller(spark, cancellation)

    // Job tags and groups are inherited by jobs launched from this thread. Iceberg's rewrite
    // groups are launched from its own pool, so the listener also cancels jobs whose Iceberg
    // group starts with REWRITE-DATA-FILES-. All three mechanisms cancel jobs, never threads.
    cancellation.onCancel { () =>
      canceller.cancelActive()
      sc.cancelJobGroup(jobGroup, "lakeindex cooperative cancellation")
      sc.cancelJobsWithTag(jobTag, "lakeindex cooperative cancellation")
    }

    sc.setJobGroup(jobGroup, "lakeindex rewrite", interruptOnCancel = false)
    sc.addJobTag(jobTag)
    sc.addSparkListener(canceller)

    val started = clock.nanoTime
    val outcome =
      try Right(action.execute())
      catch { case NonFatal(error) => Left(error) }
    val elapsedMillis = math.max(0L, (clock.nanoTime - started) / 1000000L)

    try sc.removeSparkListener(canceller)
    finally {
      sc.removeJobTag(jobTag)
      sc.clearJobGroup()
    }

    SparkActionOutcome(outcome, elapsedMillis)
  }

  // --- post-commit verification ---------------------------------------------

  private def complete(
      validated: ValidatedPlan,
      table: Table,
      before: CurrentSnapshot,
      beforeRecordCount: Long,
      outcome: SparkActionOutcome,
      cancellation: CancellationToken
  ): Either[MaintenanceError, MaintenanceResult] = {
    val plan = validated.plan
    refresh(table)
    loadAfter(plan) match {
      case Left(error) =>
        Left(
          MaintenanceError.RewriteFailed(
            s"${outcome.result.left.map(describe).getOrElse("rewrite completed")}; " +
              s"post-rewrite snapshot read failed: ${error.detail}"
          )
        )
      case Right(after) =>
        if (after.snapshot.snapshotId == before.snapshot.snapshotId) {
          if (cancellation.isCancelled)
            Left(
              MaintenanceError.RewriteCancelled(
                cancellation.reason.getOrElse("cancelled"),
                before.snapshot.snapshotId
              )
            )
          else
            outcome.result match {
              case Left(error) => Left(MaintenanceError.RewriteFailed(describe(error)))
              case Right(_) =>
                Left(MaintenanceError.RewriteProducedNoChange(before.snapshot.snapshotId))
            }
        } else
          verifyCommit(
            plan,
            table,
            before,
            beforeRecordCount,
            after,
            outcome,
            cancellation
          )
    }
  }

  private def verifyCommit(
      plan: MaintenancePlan,
      table: Table,
      before: CurrentSnapshot,
      beforeRecordCount: Long,
      after: CurrentSnapshot,
      outcome: SparkActionOutcome,
      cancellation: CancellationToken
  ): Either[MaintenanceError, MaintenanceResult] = {
    val afterFiles = after.membership.dataFiles
    val afterDeletes = after.membership.deleteFiles.map(_.fileId).toSet
    val afterRecordCount = afterFiles.iterator.map(_.recordCount).sum
    val remainingSelected = afterFiles.iterator
      .map(_.fileId)
      .toSet
      .intersect(plan.selectedDataFileSet)
    val remainingDeletes = afterDeletes.intersect(plan.selectedDeleteFileSet)
    val beforeDeleteFiles = before.membership.deleteFiles.map(_.fileId).toSet
    val unexpectedDeletes = afterDeletes -- beforeDeleteFiles

    for {
      _ <-
        if (isAncestor(before.snapshot.snapshotId, after.snapshot.snapshotId, table))
          Right(())
        else
          Left(
            MaintenanceError.RewriteVerificationFailed(
              before.snapshot.snapshotId,
              s"the new snapshot ${after.snapshot.snapshotId.value} does not descend from the " +
                "source snapshot"
            )
          )
      _ <-
        if (hasPlanMarker(table, before.snapshot.snapshotId, plan.planId))
          Right(())
        else
          Left(
            MaintenanceError.RewriteVerificationFailed(
              before.snapshot.snapshotId,
              "no committed snapshot carries this plan's marker"
            )
          )
      _ <-
        if (remainingSelected.isEmpty)
          Right(())
        else
          Left(
            MaintenanceError.RewriteVerificationFailed(
              before.snapshot.snapshotId,
              s"${remainingSelected.size} selected data file(s) are still live"
            )
          )
      _ <-
        if (unexpectedDeletes.isEmpty)
          Right(())
        else
          Left(
            MaintenanceError.RewriteVerificationFailed(
              before.snapshot.snapshotId,
              s"${unexpectedDeletes.size} new delete file(s) appeared during the rewrite"
            )
          )
      _ <- measuredCountsMatch(outcome, before.snapshot.snapshotId, before)
      result <- Right(
        buildResult(
          plan,
          before,
          beforeRecordCount,
          after,
          afterRecordCount,
          outcome,
          remainingDeletes,
          cancellation
        )
      )
    } yield result
  }

  /** The action's own counts must agree with the plan's scope. A concurrent append after the
    * pre-flight check would make the action rewrite extra files; the table is still valid, but the
    * plan was not honoured and the result is not reported as success.
    */
  private def measuredCountsMatch(
      outcome: SparkActionOutcome,
      source: SnapshotId,
      before: CurrentSnapshot
  ): Either[MaintenanceError, Unit] =
    outcome.result match {
      case Left(_) => Right(())
      case Right(result) =>
        val expectedFiles = before.membership.dataFiles.size
        val expectedBytes = before.membership.dataFiles.iterator.map(_.sizeBytes).sum
        if (result.rewrittenDataFilesCount() != expectedFiles)
          Left(
            MaintenanceError.RewriteVerificationFailed(
              source,
              s"the action rewrote ${result.rewrittenDataFilesCount()} data file(s), " +
                s"expected $expectedFiles"
            )
          )
        else if (result.rewrittenBytesCount() != expectedBytes)
          Left(
            MaintenanceError.RewriteVerificationFailed(
              source,
              s"the action rewrote ${result.rewrittenBytesCount()} byte(s), expected $expectedBytes"
            )
          )
        else Right(())
    }

  private def buildResult(
      plan: MaintenancePlan,
      before: CurrentSnapshot,
      beforeRecordCount: Long,
      after: CurrentSnapshot,
      afterRecordCount: Long,
      outcome: SparkActionOutcome,
      remainingDeletes: Set[DataFileId],
      cancellation: CancellationToken
  ): MaintenanceResult = {
    val measured = outcome.result.toOption
    val beforeFiles = before.membership.dataFiles
    val rewrittenBytes = measured
      .map(_.rewrittenBytesCount())
      .getOrElse(beforeFiles.iterator.map(_.sizeBytes).sum)
    val rewrittenFiles = measured
      .map(_.rewrittenDataFilesCount().toLong)
      .getOrElse(beforeFiles.size.toLong)
    val addedFiles = measured
      .map(_.addedDataFilesCount())
      .getOrElse(after.membership.dataFiles.size)
    val removedDeletes = measured
      .map(_.removedDeleteFilesCount())
      .getOrElse(
        math.max(0, before.membership.deleteFiles.size - after.membership.deleteFiles.size)
      )

    val notes = Vector.newBuilder[String]
    notes += s"${plan.rewriteMode.name} rewrite replaced ${beforeFiles.size} file(s) with " +
      s"$addedFiles file(s) at a ${plan.targetFileSizeBytes}-byte target"
    if (remainingDeletes.nonEmpty)
      notes += s"${remainingDeletes.size} selected delete file(s) remain live"
    outcome.result match {
      case Left(error) =>
        notes += s"the action reported a failure after the rewrite commit: ${describe(error)}"
      case Right(_) => ()
    }
    if (cancellation.isCancelled)
      notes += "cancellation was requested but arrived after the rewrite committed"

    MaintenanceResult(
      planId = plan.planId,
      tableUuid = plan.tableUuid,
      beforeSnapshotId = before.snapshot.snapshotId,
      afterSnapshotId = after.snapshot.snapshotId,
      rewrittenDataBytes = rewrittenBytes,
      rewrittenFileCount = rewrittenFiles,
      durationMillis = outcome.durationMillis,
      addedDataFileCount = addedFiles,
      removedDeleteFileCount = removedDeletes,
      beforeDataFileCount = beforeFiles.size,
      afterDataFileCount = after.membership.dataFiles.size,
      beforeRecordCount = beforeRecordCount,
      afterRecordCount = afterRecordCount,
      rewriteMode = plan.rewriteMode,
      cancellationRequested = cancellation.isCancelled,
      notes = notes.result()
    )
  }

  private def loadAfter(plan: MaintenancePlan): Either[MaintenanceError, CurrentSnapshot] =
    adapter.loadTableInfo(plan.tableRef).left.map(catalogFailure).flatMap { info =>
      if (info.tableUuid != plan.tableUuid)
        Left(MaintenanceError.TableUuidMismatch(plan.tableUuid, info.tableUuid))
      else
        adapter.loadCurrentSnapshot(info).left.map(catalogFailure).flatMap {
          case Some(value) => Right(value)
          case None        => Left(MaintenanceError.NoCurrentSnapshot(info.tableUuid))
        }
    }

  private def refresh(table: Table): Unit =
    try table.refresh()
    catch { case NonFatal(_) => () }

  private def isAncestor(source: SnapshotId, candidate: SnapshotId, table: Table): Boolean = {
    var current: Option[Snapshot] = Option(table.snapshot(candidate.value))
    var steps = 0
    while (current.exists(_.snapshotId() != source.value) && steps < 10000) {
      current = current.flatMap(snapshot => Option(snapshot.parentId())).flatMap { parentId =>
        Option(table.snapshot(parentId.longValue()))
      }
      steps += 1
    }
    current.exists(_.snapshotId() == source.value)
  }

  /** The rewrite commit carries `lakeindex.plan-id` in its summary. A follow-up dangling-delete
    * commit may be the current snapshot, so walk back to the source snapshot.
    */
  private def hasPlanMarker(
      table: Table,
      source: SnapshotId,
      planId: OptimizationPlanId
  ): Boolean = {
    var current: Option[Snapshot] = Option(table.currentSnapshot())
    var found = false
    var steps = 0
    while (current.exists(_.snapshotId() != source.value) && !found && steps < 10000) {
      val snapshot = current.get
      if (
        Option(snapshot.summary())
          .flatMap(summary => Option(summary.get("lakeindex.plan-id")))
          .contains(planId.value)
      ) found = true
      else {
        current = Option(snapshot.parentId()).flatMap(id => Option(table.snapshot(id)))
        steps += 1
      }
    }
    found
  }

  // --- helpers ---------------------------------------------------------------

  private def catalogFailure(error: CatalogError): MaintenanceError =
    MaintenanceError.CatalogFailure(error.operation, error.detail)

  private def describe(error: Throwable): String = {
    val message = Option(error.getMessage).filter(_.nonEmpty).getOrElse(error.getClass.getName)
    s"${error.getClass.getSimpleName}: $message"
  }
}

/** Cancels Iceberg's rewrite Spark jobs when the token fires.
  *
  * Iceberg tags each rewrite job with a group id prefix (`REWRITE-DATA-FILES-`). The listener
  * tracks active jobs with that prefix and calls `SparkContext.cancelJob`, which cancels tasks
  * cooperatively and never interrupts the driver thread that performs the Iceberg commit.
  */
private final case class SparkActionOutcome(
    result: Either[Throwable, RewriteDataFiles.Result],
    durationMillis: Long
)

private final class RewriteJobCanceller(
    spark: SparkSession,
    cancellation: CancellationToken
) extends SparkListener {

  private val activeJobs = new java.util.concurrent.ConcurrentHashMap[Int, java.lang.Boolean]()

  override def onJobStart(event: SparkListenerJobStart): Unit = {
    val group = Option(event.properties)
      .flatMap(properties => Option(properties.getProperty("spark.jobGroup.id")))
      .getOrElse("")
    if (group.startsWith("REWRITE-DATA-FILES-")) {
      activeJobs.put(event.jobId, java.lang.Boolean.TRUE)
      if (cancellation.isCancelled) cancel(event.jobId)
    }
  }

  override def onJobEnd(event: SparkListenerJobEnd): Unit = {
    activeJobs.remove(event.jobId)
    ()
  }

  def cancelActive(): Unit = {
    val iterator = activeJobs.keySet().iterator()
    while (iterator.hasNext) cancel(iterator.next())
  }

  private def cancel(jobId: Int): Unit =
    try spark.sparkContext.cancelJob(jobId, "lakeindex cooperative cancellation")
    catch { case NonFatal(_) => () }
}
