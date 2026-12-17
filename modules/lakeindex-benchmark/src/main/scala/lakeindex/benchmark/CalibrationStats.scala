// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark

/** Summary statistics for one query's measured repetitions, in milliseconds. */
final case class CalibrationStats(samplesMs: Vector[Double]) {

  require(samplesMs.nonEmpty, "at least one measured repetition is required")
  require(
    samplesMs.forall(value => value >= 0.0 && !value.isNaN),
    "samples must be finite and non-negative"
  )

  private val sorted: Vector[Double] = samplesMs.sorted

  def count: Int = sorted.size

  def minMs: Double = sorted.head

  def maxMs: Double = sorted.last

  def medianMs: Double =
    if (sorted.size % 2 == 1) sorted(sorted.size / 2)
    else (sorted(sorted.size / 2 - 1) + sorted(sorted.size / 2)) / 2.0

  /** Nearest-rank percentile: with few samples p95 is the maximum, which is deliberately
    * conservative for a budget estimate.
    */
  def percentileMs(percentile: Double): Double = {
    require(percentile > 0.0 && percentile <= 1.0, "percentile must be in (0, 1]")
    val rank = math.max(1, math.ceil(percentile * sorted.size).toInt)
    sorted(math.min(rank, sorted.size) - 1)
  }

  def p95Ms: Double = percentileMs(0.95)
}

/** Estimate of the stage-6 query phase from measured per-query p95 values.
  *
  * Stage 6 is one warm-up pass on `bench_opt` plus the measured repetitions on both variants
  * (ARCHITECTURE §10.6). Each execution is priced at the query's p95, which is conservative: the
  * median is lower and the optimized variant is expected to be no slower for the filtered queries.
  */
final case class Stage6Estimate(
    perQueryP95Ms: Map[String, Double],
    warmupPasses: Int,
    measuredRepetitions: Int,
    variants: Int,
    budgetMs: Double
) {

  require(perQueryP95Ms.nonEmpty, "at least one query is required")
  require(warmupPasses >= 0, "warm-up passes must be non-negative")
  require(measuredRepetitions >= 1, "measured repetitions must be at least 1")
  require(variants >= 1, "variant count must be at least 1")
  require(budgetMs > 0.0, "budget must be positive")

  def queryCount: Int = perQueryP95Ms.size

  def warmupExecutions: Int = warmupPasses * queryCount

  def measuredExecutions: Int = measuredRepetitions * variants * queryCount

  def sumP95Ms: Double = perQueryP95Ms.values.sum

  def estimatedMs: Double = sumP95Ms * (warmupPasses + measuredRepetitions * variants)

  def estimatedSeconds: Double = estimatedMs / 1000.0

  def fits: Boolean = estimatedMs <= budgetMs
}

object Stage6Estimate {

  /** Stage 6's allocation in ARCHITECTURE §10.6: 8.0 minutes. */
  val DefaultBudgetMs: Double = 8.0 * 60.0 * 1000.0

  def from(
      perQueryP95Ms: Map[String, Double],
      warmupPasses: Int,
      measuredRepetitions: Int,
      variants: Int,
      budgetMs: Double = DefaultBudgetMs
  ): Stage6Estimate =
    Stage6Estimate(
      perQueryP95Ms = perQueryP95Ms,
      warmupPasses = warmupPasses,
      measuredRepetitions = measuredRepetitions,
      variants = variants,
      budgetMs = budgetMs
    )

  /** Largest measured repetition count that fits the budget, or 0 if even the warm-up does not. */
  def maxMeasuredRepetitions(
      perQueryP95Ms: Map[String, Double],
      warmupPasses: Int,
      variants: Int,
      budgetMs: Double = DefaultBudgetMs
  ): Int = {
    require(perQueryP95Ms.nonEmpty, "at least one query is required")
    require(warmupPasses >= 0, "warm-up passes must be non-negative")
    require(variants >= 1, "variant count must be at least 1")

    val costPerPass = perQueryP95Ms.values.sum
    if (costPerPass <= 0.0) Int.MaxValue
    else {
      val totalPasses = math.floor(budgetMs / costPerPass).toInt
      val forMeasurements = totalPasses - warmupPasses
      if (forMeasurements <= 0) 0 else forMeasurements / variants
    }
  }
}
