// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.parquet

import org.apache.parquet.format.{Statistics, Type}

/** Decode footer statistics into raw bytes plus a conservative range value.
  *
  * The rules that matter for correctness:
  *   - `BYTE_ARRAY` bounds may be truncated; they are usable only when the writer marked them
  *     exact.
  *   - Deprecated `min`/`max` binary bounds carry no exactness flag and are never usable as bounds.
  *   - Missing bounds, undecodable values, NaNs and reversed ranges stay unusable.
  *   - Names are irrelevant: the physical type and the schema leaf come from the footer itself.
  */
private[parquet] object StatisticsDecoder {

  def decode(
      statistics: Statistics,
      physicalType: Type,
      leaf: Option[SchemaLeaf]
  ): ParquetStatistics = {
    val valueLower =
      if (statistics.isSetMin_value) Option(statistics.getMin_value) else None
    val valueUpper =
      if (statistics.isSetMax_value) Option(statistics.getMax_value) else None

    val (lower, upper, source) =
      if (valueLower.isDefined || valueUpper.isDefined) {
        (
          valueLower.map(raw =>
            StatBound(
              rawBytes = raw.toVector,
              exact = valueBoundIsExact(statistics, physicalType, lower = true),
              value = decodeValue(raw, physicalType, leaf)
            )
          ),
          valueUpper.map(raw =>
            StatBound(
              rawBytes = raw.toVector,
              exact = valueBoundIsExact(statistics, physicalType, lower = false),
              value = decodeValue(raw, physicalType, leaf)
            )
          ),
          BoundsSource.ValueBounds
        )
      } else {
        val legacyLower = if (statistics.isSetMin) Option(statistics.getMin) else None
        val legacyUpper = if (statistics.isSetMax) Option(statistics.getMax) else None
        if (legacyLower.isDefined || legacyUpper.isDefined) {
          (
            legacyLower.map(raw =>
              StatBound(
                rawBytes = raw.toVector,
                exact = physicalType != Type.BYTE_ARRAY,
                value = decodeValue(raw, physicalType, leaf)
              )
            ),
            legacyUpper.map(raw =>
              StatBound(
                rawBytes = raw.toVector,
                exact = physicalType != Type.BYTE_ARRAY,
                value = decodeValue(raw, physicalType, leaf)
              )
            ),
            BoundsSource.LegacyBounds
          )
        } else {
          (None, None, BoundsSource.Absent)
        }
      }

    ParquetStatistics(
      nullCount = if (statistics.isSetNull_count) Some(statistics.getNull_count) else None,
      distinctCount =
        if (statistics.isSetDistinct_count) Some(statistics.getDistinct_count) else None,
      nanCount = if (statistics.isSetNan_count) Some(statistics.getNan_count) else None,
      lower = lower,
      upper = upper,
      source = source
    )
  }

  /** Only BYTE_ARRAY statistics are truncated by Parquet writers. */
  private def valueBoundIsExact(
      statistics: Statistics,
      physicalType: Type,
      lower: Boolean
  ): Boolean =
    physicalType match {
      case Type.BYTE_ARRAY =>
        if (lower) statistics.isSetIs_min_value_exact && statistics.isIs_min_value_exact
        else statistics.isSetIs_max_value_exact && statistics.isIs_max_value_exact
      case _ => true
    }

  private def decodeValue(
      raw: Array[Byte],
      physicalType: Type,
      leaf: Option[SchemaLeaf]
  ): Option[RangeValue] = {
    val logicalType = leaf.flatMap(_.logicalType)
    val convertedType = leaf.flatMap(_.convertedType)
    val isDecimal = logicalType.contains("DECIMAL") || convertedType.contains("DECIMAL")
    val isUnsigned =
      convertedType.exists(name =>
        name == "UINT_8" || name == "UINT_16" || name == "UINT_32" || name == "UINT_64"
      ) ||
        (logicalType.contains("INTEGER") && leaf.flatMap(_.logicalTypeSigned).contains(false))

    physicalType match {
      // UINT_8/16/32 are stored as INT32 and fit in a positive Long. UINT_64 is stored as INT64
      // and needs unsigned comparison of the raw bits.
      case Type.INT32 if raw.length == 4 =>
        val value = littleEndianInt(raw)
        if (isUnsigned) Some(RangeValue.SignedIntegral(java.lang.Integer.toUnsignedLong(value)))
        else Some(RangeValue.SignedIntegral(value.toLong))

      case Type.INT64 if raw.length == 8 =>
        val bits = littleEndianLong(raw)
        if (isUnsigned) Some(RangeValue.UnsignedIntegral(bits))
        else Some(RangeValue.SignedIntegral(bits))

      case Type.BOOLEAN if raw.length == 1 =>
        Some(RangeValue.SignedIntegral(if (raw(0) != 0) 1L else 0L))

      case Type.FLOAT if raw.length == 4 =>
        val value = java.lang.Float.intBitsToFloat(littleEndianInt(raw))
        if (value.isNaN) None else Some(RangeValue.Floating(normalizeZero(value.toDouble)))

      case Type.DOUBLE if raw.length == 8 =>
        val value = java.lang.Double.longBitsToDouble(littleEndianLong(raw))
        if (value.isNaN) None else Some(RangeValue.Floating(normalizeZero(value)))

      case Type.BYTE_ARRAY =>
        if (isDecimal) Some(RangeValue.SignedBigInt(bigInt(raw)))
        else Some(RangeValue.Bytes(raw.toVector))

      case Type.FIXED_LEN_BYTE_ARRAY =>
        if (isDecimal) Some(RangeValue.SignedBigInt(bigInt(raw)))
        else if (logicalType.contains("FLOAT16")) None
        else if (convertedType.contains("INTERVAL")) None
        else Some(RangeValue.Bytes(raw.toVector))

      // INT96 ordering is not the byte order and has no supported logical type here.
      case _ => None
    }
  }

  private def normalizeZero(value: Double): Double = if (value == 0.0d) 0.0d else value

  private def bigInt(raw: Array[Byte]): BigInt = BigInt(new java.math.BigInteger(raw))

  private def littleEndianInt(raw: Array[Byte]): Int =
    (raw(0) & 0xff) |
      ((raw(1) & 0xff) << 8) |
      ((raw(2) & 0xff) << 16) |
      ((raw(3) & 0xff) << 24)

  private def littleEndianLong(raw: Array[Byte]): Long = {
    var value = 0L
    var index = 7
    while (index >= 0) {
      value = (value << 8) | (raw(index) & 0xffL)
      index -= 1
    }
    value
  }
}
