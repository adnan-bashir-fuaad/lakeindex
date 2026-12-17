// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.bench

import lakeindex.workload.WorkloadQuerySpec

/** The two variants compared by the quick evaluation. */
sealed trait Variant extends Product with Serializable {
  def name: String
}

object Variant {
  case object Base extends Variant {
    override val name: String = "base"
  }
  case object Opt extends Variant {
    override val name: String = "opt"
  }
  val all: Vector[Variant] = Vector(Base, Opt)
}

/** One scheduled execution. `repetition` is `None` for the discarded warm-up pass. */
final case class ScheduledExecution(query: String, variant: Variant, repetition: Option[Int])

/** Execution order for stage 6 (ARCHITECTURE §10.5 point 3, D7).
  *
  * One discarded `bench_opt` warm-up pass, then measured repetitions. Within repetition `r`, the
  * six queries run in workload order on one variant first and the other variant second; the leading
  * variant alternates by repetition (odd repetitions start with base, even with opt) so neither
  * variant is systematically measured first or second.
  */
object AlternationOrder {

  def schedule(
      queries: Vector[WorkloadQuerySpec],
      repetitions: Int
  ): Vector[ScheduledExecution] = {
    require(queries.nonEmpty, "at least one query is required")
    require(repetitions >= 1, "at least one measured repetition is required")

    val warmup = queries.map(spec => ScheduledExecution(spec.id, Variant.Opt, None))
    val measured = (1 to repetitions).toVector.flatMap { repetition =>
      val order =
        if (repetition % 2 == 1) Vector(Variant.Base, Variant.Opt)
        else Vector(Variant.Opt, Variant.Base)
      order.flatMap(variant =>
        queries.map(spec => ScheduledExecution(spec.id, variant, Some(repetition)))
      )
    }
    warmup ++ measured
  }
}
