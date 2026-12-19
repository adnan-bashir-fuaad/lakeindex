// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.index

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.parquet.RangeValue

final class BloomFilterSpec extends AnyFunSuite {

  test("a built bloom filter never has false negatives for its values") {
    val params = BloomParams.Default
    val values = Vector.tabulate(200)(index => RangeValue.SignedIntegral(index.toLong * 7L))
    val bits = BloomFilter.build(params, values)
    values.foreach { value =>
      assert(BloomFilter.mayContain(params, bits, Some("signed-integral"), value))
    }
    // Most absent values are rejected; the filter is useful, not merely conservative.
    val absent = (0 until 200).map(index => RangeValue.SignedIntegral(1_000_000L + index.toLong))
    val rejected =
      absent.count(value => !BloomFilter.mayContain(params, bits, Some("signed-integral"), value))
    assert(rejected > 100)
  }

  test("NaN, mismatched kinds and invalid params stay conservative") {
    val params = BloomParams.Default
    val bits = BloomFilter.build(params, Vector(RangeValue.Floating(1.5d)))
    assert(BloomFilter.mayContain(params, bits, Some("floating"), RangeValue.Floating(Double.NaN)))
    assert(
      BloomFilter.mayContain(params, Vector.empty, Some("floating"), RangeValue.Floating(1.5d))
    )
    // A signed-integral query against a floating artifact cannot safely use the bloom.
    assert(
      BloomFilter.mayContain(params, bits, Some("floating"), RangeValue.SignedIntegral(1L))
    )
    assert(
      BloomFilter.mayContain(BloomParams(0, 0), bits, Some("floating"), RangeValue.Floating(2.0d))
    )
  }

  test("byte and float keys are canonical and stable") {
    val a = BloomFilter.keyBytes(RangeValue.Bytes(BloomFilter.utf8("alpha"))).map(_.toVector)
    val b = BloomFilter.keyBytes(RangeValue.Bytes(BloomFilter.utf8("alpha"))).map(_.toVector)
    assert(a.isDefined && a == b)
    assert(BloomFilter.keyBytes(RangeValue.Floating(Double.NaN)).isEmpty)
    assert(
      BloomFilter.keyBytes(RangeValue.Floating(-0.0d)).map(_.toVector) ==
        BloomFilter.keyBytes(RangeValue.Floating(0.0d)).map(_.toVector)
    )
  }
}
