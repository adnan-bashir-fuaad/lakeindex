// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.advisor.evidence

import java.nio.{ByteBuffer, ByteOrder}
import java.util.{HexFormat, Locale}

import scala.util.control.NonFatal

import lakeindex.parquet.RangeValue

/** Decodes Iceberg file-level bounds for locality arithmetic.
  *
  * Only types whose bounds are safe to order are accepted. `string`, `uuid`, `binary` and `fixed`
  * are excluded because Iceberg writers may truncate them (Trino truncates strings to 16
  * characters, D13) and the truncation is not detectable from the bound alone. A truncated bound
  * must never be treated as an exact range.
  *
  * This is not a predicate evaluator: it exists only so the advisor can compare file intervals.
  */
object BoundsDecoder {

  private val hexFormat = HexFormat.of()

  private val DecimalType = """decimal\(\s*\d+\s*,\s*\d+\s*\)""".r

  /** True when a field of this Iceberg type has bounds the advisor can order safely. */
  def isSortable(typeString: String): Boolean =
    sortableKind(typeString).isDefined

  def decode(typeString: String, hex: String): Option[RangeValue] =
    sortableKind(typeString).flatMap { kind =>
      parseHex(hex).flatMap(bytes => decodeBytes(kind, bytes))
    }

  private sealed trait Kind
  private object Kind {
    case object Int32 extends Kind
    case object Int64 extends Kind
    case object Int16 extends Kind
    case object Int8 extends Kind
    case object Float32 extends Kind
    case object Float64 extends Kind
    case object BooleanValue extends Kind
    case object DecimalValue extends Kind
  }

  private def sortableKind(typeString: String): Option[Kind] = {
    val normalized = Option(typeString).getOrElse("").trim.toLowerCase(Locale.ROOT)
    normalized match {
      case "int" | "integer" | "date" => Some(Kind.Int32)
      case "long" | "bigint" | "time" | "timestamp" | "timestamptz" | "timestamp with time zone" =>
        Some(Kind.Int64)
      case "short" | "smallint" => Some(Kind.Int16)
      case "byte" | "tinyint"   => Some(Kind.Int8)
      case "float"              => Some(Kind.Float32)
      case "double"             => Some(Kind.Float64)
      case "boolean"            => Some(Kind.BooleanValue)
      case DecimalType()        => Some(Kind.DecimalValue)
      case _                    => None
    }
  }

  private def parseHex(value: String): Option[Array[Byte]] =
    if (value == null || value.isEmpty) None
    else
      try Some(hexFormat.parseHex(value))
      catch { case NonFatal(_) => None }

  private def decodeBytes(kind: Kind, bytes: Array[Byte]): Option[RangeValue] = {
    val littleEndian = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN)
    kind match {
      case Kind.Int32 if bytes.length == 4 =>
        Some(RangeValue.SignedIntegral(littleEndian.getInt.toLong))
      case Kind.Int64 if bytes.length == 8 =>
        Some(RangeValue.SignedIntegral(littleEndian.getLong))
      case Kind.Int16 if bytes.length == 2 =>
        Some(RangeValue.SignedIntegral(littleEndian.getShort.toLong))
      case Kind.Int8 if bytes.length == 1 =>
        Some(RangeValue.SignedIntegral(bytes(0).toLong))
      case Kind.Float32 if bytes.length == 4 =>
        val value = littleEndian.getFloat.toDouble
        if (value.isNaN) None else Some(RangeValue.Floating(value))
      case Kind.Float64 if bytes.length == 8 =>
        val value = littleEndian.getDouble
        if (value.isNaN) None else Some(RangeValue.Floating(value))
      case Kind.BooleanValue if bytes.length == 1 =>
        Some(RangeValue.SignedIntegral((bytes(0) & 0xff).toLong))
      case Kind.DecimalValue if bytes.nonEmpty =>
        // Iceberg decimal bounds are the unscaled value in big-endian two's complement.
        Some(RangeValue.SignedBigInt(BigInt(bytes)))
      case _ => None
    }
  }
}
