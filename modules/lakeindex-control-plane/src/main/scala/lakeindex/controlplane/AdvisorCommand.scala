// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.controlplane

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}

import scala.util.control.NonFatal

import lakeindex.advisor.AdvisorEngine
import lakeindex.advisor.evidence.EvidenceAssembler
import lakeindex.advisor.plan.{OptimizationPlan, OptimizationPlanJson}
import lakeindex.advisor.policy.{OptimizationPolicy, PolicyLoader}
import lakeindex.metadata.config.PostgresSettings
import lakeindex.metadata.persistence.{
  BoundedConnectionPool,
  InventoryDao,
  Migrations,
  TableInventoryRow,
  WorkloadTelemetryDao
}
import lakeindex.model.QueryFingerprint
import lakeindex.workload.{ProbePhase, QueryObservation, SqlRedactor, WorkloadLoader}

/** `lakeindex advisor plan ...`.
  *
  * Phase 5 is plan-only: `--dry-run` is the default and the only mode. The command loads evidence
  * from PostgreSQL (inventory and redacted telemetry), applies a policy, and prints the versioned
  * JSON plan. Apply is Phase 6 and requires an approved plan ID.
  */
object AdvisorCommand {

  final case class Options(
      workload: Option[Path],
      policy: Path,
      namespace: Option[String],
      dryRun: Boolean
  )

  def parse(args: List[String]): Either[String, Options] =
    args match {
      case "plan" :: rest => parsePlan(rest)
      case "apply" :: _ =>
        Left("advisor apply is not implemented until Phase 6; use `advisor plan --dry-run`")
      case Nil        => Left("advisor requires a subcommand")
      case other :: _ => Left(s"unknown advisor subcommand '$other'")
    }

  private def parsePlan(args: List[String]): Either[String, Options] = {
    def loop(
        remaining: List[String],
        workload: Option[Path],
        policy: Path,
        namespace: Option[String],
        dryRun: Boolean
    ): Either[String, Options] =
      remaining match {
        case Nil =>
          if (!dryRun)
            Right(Options(workload, policy, namespace, dryRun = true))
          else Right(Options(workload, policy, namespace, dryRun))
        case "--workload" :: value :: tail =>
          loop(tail, Some(Paths.get(value)), policy, namespace, dryRun)
        case "--policy" :: value :: tail =>
          loop(tail, workload, Paths.get(value), namespace, dryRun)
        case "--namespace" :: value :: tail =>
          loop(tail, workload, policy, Some(value), dryRun)
        case "--dry-run" :: tail =>
          loop(tail, workload, policy, namespace, dryRun = true)
        case "--workload" :: Nil  => Left("--workload needs a path")
        case "--policy" :: Nil    => Left("--policy needs a path")
        case "--namespace" :: Nil => Left("--namespace needs a value")
        case option :: _          => Left(s"unexpected argument '$option'")
      }
    loop(args, None, Paths.get("policy.default.yaml"), None, dryRun = false)
  }

  def execute(args: List[String], env: String => Option[String]): Int =
    parse(args) match {
      case Left(message) =>
        Console.err.println(s"advisor: $message")
        Console.err.println(usage)
        2
      case Right(options) =>
        runPlan(options, env) match {
          case Left((code, message)) =>
            Console.err.println(s"advisor: $message")
            code
          case Right(plan) =>
            print(OptimizationPlanJson.render(plan))
            0
        }
    }

  /** Run the plan and return either an exit code plus message, or the plan. */
  def runPlan(
      options: Options,
      env: String => Option[String]
  ): Either[(Int, String), OptimizationPlan] =
    for {
      policy <- loadPolicy(options.policy)
      scope <- loadWorkloadScope(options.workload)
      plan <- withDatabase(env, options.namespace) { (inventory, observations) =>
        Right(
          AdvisorPlanner.plan(
            policy,
            inventory,
            observations,
            scope._1,
            options.namespace,
            scope._2
          )
        )
      }
    } yield plan

  private def loadPolicy(path: Path): Either[(Int, String), OptimizationPolicy] =
    PolicyLoader.load(path) match {
      case Right(policy) => Right(policy)
      case Left(error)   => Left((2, s"policy ${path}: $error"))
    }

  private def loadWorkloadScope(
      path: Option[Path]
  ): Either[
    (Int, String),
    (Option[Set[QueryFingerprint]], Map[QueryFingerprint, ProbePhase])
  ] =
    path match {
      case None => Right((None, Map.empty))
      case Some(workloadPath) =>
        WorkloadLoader.load(workloadPath) match {
          case Left(error) => Left((2, s"workload $workloadPath: $error"))
          case Right(workload) =>
            val base = workloadPath.toAbsolutePath.getParent
            val fingerprints = workload.queries.map { spec =>
              val file = base.resolve(spec.file)
              try {
                val sql = Files.readString(file, StandardCharsets.UTF_8)
                SqlRedactor.normalize(sql) match {
                  case Right(normalized) =>
                    Right((normalized.fingerprint, spec.probePhase))
                  case Left(error) =>
                    Left(s"query ${spec.id} in $file: ${error.detail}")
                }
              } catch {
                case NonFatal(error) =>
                  Left(s"query ${spec.id} in $file: ${error.getClass.getSimpleName}")
              }
            }
            fingerprints.collectFirst { case Left(message) => message } match {
              case Some(message) => Left((2, message))
              case None =>
                val parsed = fingerprints.collect { case Right(value) => value }
                val annotations = parsed.collect { case (fingerprint, Some(phase)) =>
                  fingerprint -> phase
                }.toMap
                Right((Some(parsed.map(_._1).toSet), annotations))
            }
        }
    }

  private def withDatabase(
      env: String => Option[String],
      namespace: Option[String]
  )(
      operation: (Vector[TableInventoryRow], Vector[QueryObservation]) => Either[
        (Int, String),
        OptimizationPlan
      ]
  ): Either[(Int, String), OptimizationPlan] =
    PostgresSettings.fromEnv(env) match {
      case Left(error) =>
        Left((2, s"configuration error: ${error.render}"))
      case Right(settings) =>
        val pool = new BoundedConnectionPool(settings)
        try
          Migrations.apply(pool) match {
            case Left(error) => Left((2, s"migration failed: ${error.detail}"))
            case Right(_) =>
              val inventoryDao = new InventoryDao(pool)
              val telemetryDao = new WorkloadTelemetryDao(pool)
              inventoryDao.readTableInventories(namespace) match {
                case Left(error) => Left((1, s"inventory read failed: ${error.detail}"))
                case Right(inventory) =>
                  val limit = 100000
                  telemetryDao.loadObservations(None, None, limit) match {
                    case Left(error) => Left((1, s"telemetry read failed: ${error.detail}"))
                    case Right(observations) =>
                      if (observations.size >= limit)
                        Console.err.println(
                          s"advisor: telemetry window truncated at $limit events"
                        )
                      operation(inventory, observations)
                  }
              }
          }
        finally pool.close()
    }

  val usage: String =
    """Usage: lakeindex advisor plan [--workload <yaml>] [--policy <yaml>]
      |                              [--namespace <name>] [--dry-run]
      |
      |  --workload   Workload descriptor used to scope observed fingerprints
      |  --policy     Policy YAML (default: policy.default.yaml)
      |  --namespace  Restrict inventory to one namespace
      |  --dry-run    Accepted; plan-only mode is the default until Phase 6
      |""".stripMargin
}

/** Pure wiring used by the CLI and the integration test. */
object AdvisorPlanner {

  def plan(
      policy: OptimizationPolicy,
      inventory: Vector[TableInventoryRow],
      observations: Vector[QueryObservation],
      workloadFingerprints: Option[Set[QueryFingerprint]],
      namespace: Option[String],
      probeAnnotations: Map[QueryFingerprint, ProbePhase] = Map.empty
  ): OptimizationPlan = {
    val scoped = namespace match {
      case None        => inventory
      case Some(value) => inventory.filter(_.namespace == value)
    }
    val evidence =
      EvidenceAssembler.assemble(scoped, observations, workloadFingerprints, probeAnnotations)
    AdvisorEngine.plan(policy, evidence)
  }
}
