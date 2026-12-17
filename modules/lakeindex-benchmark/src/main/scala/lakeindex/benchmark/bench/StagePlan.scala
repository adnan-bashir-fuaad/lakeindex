// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.bench

import scala.concurrent.duration.{Deadline => _, _}

import lakeindex.benchmark.StageBudget

/** One pipeline stage and its planned allocation from ARCHITECTURE §10.6. */
final case class StageSpec(name: String, planned: FiniteDuration)

/** Stage identifiers and the §10.6 budget table (24 min planned + 3 min contingency = 27 hard). */
object StagePlan {

  val preflight = "preflight"
  val profiling = "profiling"
  val plan = "plan"
  val copy = "copy"
  val rewrite = "rewrite"
  val measure = "measure"
  val report = "report"

  val contingency: FiniteDuration = 3.minutes
  val hardDeadline: FiniteDuration = 27.minutes
  val ceiling: FiniteDuration = 30.minutes

  val stages: Vector[StageSpec] = Vector(
    StageSpec(preflight, 90.seconds),
    StageSpec(profiling, 90.seconds),
    StageSpec(plan, 120.seconds),
    StageSpec(copy, 180.seconds),
    StageSpec(rewrite, 360.seconds),
    StageSpec(measure, 480.seconds),
    StageSpec(report, 120.seconds)
  )

  def plannedTotal: FiniteDuration = stages.iterator.map(_.planned).reduce(_ + _)

  lazy val invariantsOk: Boolean =
    plannedTotal + contingency == hardDeadline && hardDeadline + 3.minutes == ceiling

  require(
    invariantsOk,
    "the stage table must add up to the 27-minute deadline and 30-minute ceiling"
  )

  def spec(name: String): Option[StageSpec] = stages.find(_.name == name)

  /** The budget a stage starts with, given the contingency left by earlier stages. */
  def budgetFor(name: String, contingencyRemaining: FiniteDuration): StageBudget =
    spec(name) match {
      case Some(value) => StageBudget(value.name, value.planned, contingencyRemaining)
      case None        => StageBudget(name, Duration.Zero, contingencyRemaining)
    }
}
