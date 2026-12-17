// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.advisor.evidence

import java.nio.{ByteBuffer, ByteOrder}

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.parquet.RangeValue

final class BoundsDecoderSpec extends AnyFunSuite {

  private def dateHex(days: Int): String = {
    val buffer = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN)
    buffer.putInt(days)
    buffer.array().map(byte => f"${byte & 0xff}%02x").mkString
  }

  test("dates decode from little-endian days") {
    assert(
      BoundsDecoder.decode("date", dateHex(8036)) ==
        Some(RangeValue.SignedIntegral(8036L))
    )
  }

  test("integer and long bounds decode with signed little-endian ordering") {
    assert(BoundsDecoder.decode("int", "ffffffff") == Some(RangeValue.SignedIntegral(-1L)))
    assert(
      BoundsDecoder.decode("long", "0100000000000000") ==
        Some(RangeValue.SignedIntegral(1L))
    )
    assert(
      BoundsDecoder.decode("timestamp", "ffffffffffffffff") ==
        Some(RangeValue.SignedIntegral(-1L))
    )
  }

  test("floating bounds decode from IEEE little-endian bytes") {
    assert(
      BoundsDecoder.decode("double", "000000000000f03f") ==
        Some(RangeValue.Floating(1.0))
    )
  }

  test("decimal bounds decode as big-endian two's complement") {
    assert(
      BoundsDecoder.decode("decimal(10, 2)", "0a") ==
        Some(RangeValue.SignedBigInt(BigInt(10)))
    )
    assert(
      BoundsDecoder.decode("decimal(10, 2)", "f6") ==
        Some(RangeValue.SignedBigInt(BigInt(-10)))
    )
  }

  test("boolean bounds decode as integral values") {
    assert(BoundsDecoder.decode("boolean", "01") == Some(RangeValue.SignedIntegral(1L)))
  }

  test("truncation-prone and unsupported types are not sortable") {
    Vector("string", "uuid", "binary", "fixed[16]", "struct<a:int>").foreach { typeString =>
      assert(!BoundsDecoder.isSortable(typeString), typeString)
      assert(BoundsDecoder.decode(typeString, "00").isEmpty, typeString)
    }
  }

  test("malformed hex, wrong byte lengths and NaN bounds are unusable") {
    assert(BoundsDecoder.decode("date", "not-hex").isEmpty)
    assert(BoundsDecoder.decode("date", "0100").isEmpty)
    assert(BoundsDecoder.decode("long", "0100").isEmpty)
    assert(BoundsDecoder.decode("double", "0000").isEmpty)
    // Canonical quiet NaN: 0x7ff8000000000000 in little-endian order.
    assert(BoundsDecoder.decode("double", "000000000000f87f").isEmpty)
  }
}
