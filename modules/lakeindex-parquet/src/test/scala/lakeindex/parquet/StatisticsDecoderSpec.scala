// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.parquet

import org.scalatest.funsuite.AnyFunSuite

import org.apache.parquet.format.{Statistics, Type}

import lakeindex.model.FieldId

final class StatisticsDecoderSpec extends AnyFunSuite {

  private def leaf(
      physicalType: String,
      convertedType: Option[String] = None,
      logicalType: Option[String] = None,
      logicalTypeSigned: Option[Boolean] = None
  ): SchemaLeaf =
    SchemaLeaf(
      path = Vector("field"),
      fieldId = Some(FieldId(1)),
      physicalType = physicalType,
      typeLength = None,
      convertedType = convertedType,
      logicalType = logicalType,
      logicalTypeSigned = logicalTypeSigned,
      repetition = Some("OPTIONAL"),
      maxDefinitionLevel = 1,
      maxRepetitionLevel = 0,
      precision = None,
      scale = None
    )

  private def int32(value: Int): Array[Byte] =
    Array(
      (value & 0xff).toByte,
      ((value >>> 8) & 0xff).toByte,
      ((value >>> 16) & 0xff).toByte,
      ((value >>> 24) & 0xff).toByte
    )

  private def int64(value: Long): Array[Byte] =
    (0 until 8).map(shift => ((value >>> (shift * 8)) & 0xff).toByte).toArray

  private def padded(value: Long, length: Int): Array[Byte] = {
    val source = java.math.BigInteger.valueOf(value).toByteArray
    val result = new Array[Byte](length)
    java.util.Arrays.fill(result, if (value < 0L) 0xff.toByte else 0x00.toByte)
    System.arraycopy(source, 0, result, length - source.length, source.length)
    result
  }

  test("numeric bounds are exact even without explicit exactness flags") {
    val statistics = new Statistics()
    statistics.setMin_value(int32(10))
    statistics.setMax_value(int32(20))
    statistics.setNull_count(0L)

    val decoded = StatisticsDecoder.decode(statistics, Type.INT32, Some(leaf("INT32")))
    assert(decoded.source == BoundsSource.ValueBounds)
    assert(decoded.nullCount.contains(0L))
    assert(decoded.lower.flatMap(_.value).contains(RangeValue.SignedIntegral(10L)))
    assert(decoded.upper.flatMap(_.value).contains(RangeValue.SignedIntegral(20L)))
    assert(decoded.lower.exists(_.exact))
    assert(decoded.upper.exists(_.exact))
    assert(
      decoded.usableRange
        .flatMap(_.lower match {
          case RangeValue.SignedIntegral(value) => Some(value)
          case _                                => None
        })
        .contains(10L)
    )
  }

  test("byte-array bounds without exactness flags are recorded but unusable") {
    val statistics = new Statistics()
    statistics.setMin_value("alpha".getBytes("UTF-8"))
    statistics.setMax_value("bravo".getBytes("UTF-8"))

    val decoded =
      StatisticsDecoder.decode(
        statistics,
        Type.BYTE_ARRAY,
        Some(leaf("BYTE_ARRAY", logicalType = Some("STRING")))
      )
    assert(decoded.source == BoundsSource.ValueBounds)
    assert(decoded.lower.exists(bound => !bound.exact && bound.value.isDefined))
    assert(decoded.upper.exists(bound => !bound.exact && bound.value.isDefined))
    assert(decoded.usableRange.isEmpty)
  }

  test("byte-array bounds marked exact become usable") {
    val statistics = new Statistics()
    statistics.setMin_value("alpha".getBytes("UTF-8"))
    statistics.setMax_value("bravo".getBytes("UTF-8"))
    statistics.setIs_min_value_exact(true)
    statistics.setIs_max_value_exact(true)

    val decoded =
      StatisticsDecoder.decode(
        statistics,
        Type.BYTE_ARRAY,
        Some(leaf("BYTE_ARRAY", logicalType = Some("STRING")))
      )
    assert(decoded.lower.exists(_.exact))
    assert(decoded.upper.exists(_.exact))
    assert(decoded.usableRange.isDefined)
  }

  test("legacy binary bounds are never exact") {
    val statistics = new Statistics()
    statistics.setMin("alpha".getBytes("UTF-8"))
    statistics.setMax("bravo".getBytes("UTF-8"))

    val decoded =
      StatisticsDecoder.decode(
        statistics,
        Type.BYTE_ARRAY,
        Some(leaf("BYTE_ARRAY", logicalType = Some("STRING")))
      )
    assert(decoded.source == BoundsSource.LegacyBounds)
    assert(decoded.lower.exists(bound => !bound.exact))
    assert(decoded.upper.exists(bound => !bound.exact))
    assert(decoded.usableRange.isEmpty)
  }

  test("NaN bounds are recorded as raw bytes but stay unusable") {
    val statistics = new Statistics()
    statistics.setMin_value(int64(java.lang.Double.doubleToLongBits(1.5d)))
    statistics.setMax_value(int64(java.lang.Double.doubleToLongBits(Double.NaN)))

    val decoded = StatisticsDecoder.decode(statistics, Type.DOUBLE, Some(leaf("DOUBLE")))
    assert(decoded.lower.flatMap(_.value).contains(RangeValue.Floating(1.5d)))
    assert(decoded.upper.exists(_.value.isEmpty))
    assert(decoded.usableRange.isEmpty)
  }

  test("decimal fixed-length bounds decode as two's-complement integers") {
    val statistics = new Statistics()
    statistics.setMin_value(padded(-12345L, 9))
    statistics.setMax_value(padded(67890L, 9))

    val decoded = StatisticsDecoder.decode(
      statistics,
      Type.FIXED_LEN_BYTE_ARRAY,
      Some(
        leaf("FIXED_LEN_BYTE_ARRAY", convertedType = Some("DECIMAL"), logicalType = Some("DECIMAL"))
      )
    )
    assert(decoded.lower.flatMap(_.value).contains(RangeValue.SignedBigInt(BigInt(-12345))))
    assert(decoded.upper.flatMap(_.value).contains(RangeValue.SignedBigInt(BigInt(67890))))
    assert(decoded.usableRange.isDefined)
  }

  test("unsigned 64-bit bounds use unsigned comparison") {
    val statistics = new Statistics()
    statistics.setMin_value(int64(0L))
    statistics.setMax_value(int64(-1L))

    val decoded = StatisticsDecoder.decode(
      statistics,
      Type.INT64,
      Some(leaf("INT64", convertedType = Some("UINT_64")))
    )
    assert(decoded.lower.flatMap(_.value).contains(RangeValue.UnsignedIntegral(0L)))
    assert(decoded.upper.flatMap(_.value).contains(RangeValue.UnsignedIntegral(-1L)))
    assert(decoded.usableRange.isDefined)
    assert(
      RangeValue
        .compare(
          RangeValue.UnsignedIntegral(-1L),
          RangeValue.UnsignedIntegral(0L)
        )
        .contains(1)
    )
  }

  test("an empty statistics struct has no bounds and no null count") {
    val decoded = StatisticsDecoder.decode(new Statistics(), Type.INT32, None)
    assert(decoded.source == BoundsSource.Absent)
    assert(decoded.nullCount.isEmpty)
    assert(!decoded.hasAnyBound)
    assert(decoded.usableRange.isEmpty)
  }
}
