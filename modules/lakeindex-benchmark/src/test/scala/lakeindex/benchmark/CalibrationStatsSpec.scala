// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark

import org.scalatest.funsuite.AnyFunSuite

final class CalibrationStatsSpec extends AnyFunSuite {

  test("median and nearest-rank p95") {
    val odd = CalibrationStats(Vector(50.0, 10.0, 30.0, 20.0, 40.0))
    assert(odd.minMs == 10.0)
    assert(odd.maxMs == 50.0)
    assert(odd.medianMs == 30.0)
    assert(odd.p95Ms == 50.0)

    val even = CalibrationStats(Vector(1.0, 2.0, 3.0, 4.0))
    assert(even.medianMs == 2.5)
    assert(even.p95Ms == 4.0)
  }

  test("p95 is the nearest rank, not interpolation") {
    val samples = CalibrationStats((1 to 20).map(_.toDouble).toVector)
    assert(samples.percentileMs(0.95) == 19.0)
    assert(samples.percentileMs(1.0) == 20.0)
    assert(samples.percentileMs(0.01) == 1.0)
  }

  test("stage 6 estimate prices every execution at p95") {
    val p95 = Map("q01" -> 1000.0, "q03" -> 500.0, "q06" -> 100.0)
    val estimate = Stage6Estimate.from(p95, warmupPasses = 1, measuredRepetitions = 3, variants = 2)

    assert(estimate.queryCount == 3)
    assert(estimate.warmupExecutions == 3)
    assert(estimate.measuredExecutions == 18)
    assert(estimate.sumP95Ms == 1600.0)
    assert(estimate.estimatedMs == 1600.0 * 7.0)
    assert(estimate.fits)
  }

  test("max repetitions respects the budget and the warm-up") {
    val p95 = Map("q01" -> 10_000.0, "q03" -> 10_000.0)
    // 480,000 ms budget / 20,000 ms per pass = 24 passes; 1 warm-up leaves 23;
    // two variants means 11 measured repetitions fit.
    assert(Stage6Estimate.maxMeasuredRepetitions(p95, warmupPasses = 1, variants = 2) == 11)

    val expensive = Map("q01" -> 400_000.0)
    assert(Stage6Estimate.maxMeasuredRepetitions(expensive, warmupPasses = 1, variants = 2) == 0)
  }

  test("an expensive stage 6 does not fit") {
    val p95 = Map("q01" -> 100_000.0)
    val estimate = Stage6Estimate.from(p95, warmupPasses = 1, measuredRepetitions = 3, variants = 2)
    assert(!estimate.fits)
  }
}
