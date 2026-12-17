// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.parquet

/** A decoded, order-preserving value used only for locality arithmetic.
  *
  * Stats stay available as raw bytes. Decoding here is deliberately narrow: it exists so row-group
  * ranges can be compared, never so a query predicate can be answered. A value that cannot be
  * decoded conservatively is `None` at the call site, which makes the range unusable rather than
  * guessed.
  */
sealed trait RangeValue extends Product with Serializable

object RangeValue {

  /** Signed INT32/INT64 (and BOOLEAN as 0/1), and unsigned integers that fit in a positive Long. */
  final case class SignedIntegral(value: Long) extends RangeValue

  /** UINT64: the raw 64 bits compared with unsigned ordering. */
  final case class UnsignedIntegral(bits: Long) extends RangeValue

  final case class Floating(value: Double) extends RangeValue

  /** BINARY and non-decimal FIXED_LEN_BYTE_ARRAY, compared as unsigned lexicographic bytes. */
  final case class Bytes(value: Vector[Byte]) extends RangeValue

  /** Decimal FIXED_LEN_BYTE_ARRAY: big-endian two's complement, compared as an integer. */
  final case class SignedBigInt(value: BigInt) extends RangeValue

  sealed trait Kind extends Product with Serializable

  object Kind {
    case object SignedIntegralKind extends Kind
    case object UnsignedIntegralKind extends Kind
    case object FloatingKind extends Kind
    case object BytesKind extends Kind
    case object SignedBigIntKind extends Kind
  }

  def kind(value: RangeValue): Kind = value match {
    case _: SignedIntegral   => Kind.SignedIntegralKind
    case _: UnsignedIntegral => Kind.UnsignedIntegralKind
    case _: Floating         => Kind.FloatingKind
    case _: Bytes            => Kind.BytesKind
    case _: SignedBigInt     => Kind.SignedBigIntKind
  }

  /** Compare two values of the same kind; `None` means the kinds differ and no safe order exists.
    */
  def compare(left: RangeValue, right: RangeValue): Option[Int] =
    (left, right) match {
      case (SignedIntegral(a), SignedIntegral(b))     => Some(java.lang.Long.compare(a, b))
      case (UnsignedIntegral(a), UnsignedIntegral(b)) => Some(java.lang.Long.compareUnsigned(a, b))
      case (Floating(a), Floating(b))                 => Some(java.lang.Double.compare(a, b))
      case (Bytes(a), Bytes(b))                       => Some(compareUnsigned(a, b))
      case (SignedBigInt(a), SignedBigInt(b))         => Some(a.compare(b))
      case _                                          => None
    }

  /** Ordering for one homogeneous group. Never call it with mixed kinds. */
  val ordering: Ordering[RangeValue] = new Ordering[RangeValue] {
    override def compare(left: RangeValue, right: RangeValue): Int =
      RangeValue.compare(left, right).getOrElse {
        throw new IllegalArgumentException(
          s"mixed range value kinds: ${kind(left)} vs ${kind(right)}"
        )
      }
  }

  /** Unsigned lexicographic comparison; Parquet string bounds use this order. */
  private def compareUnsigned(left: Vector[Byte], right: Vector[Byte]): Int = {
    val common = math.min(left.length, right.length)
    var index = 0
    var result = 0
    while (index < common && result == 0) {
      val a = left(index) & 0xff
      val b = right(index) & 0xff
      if (a != b) result = java.lang.Integer.compare(a, b)
      index += 1
    }
    if (result != 0) result else java.lang.Integer.compare(left.length, right.length)
  }
}

/** Inclusive range `[lower, upper]` of values from one row group for one field. */
final case class ValueRange(lower: RangeValue, upper: RangeValue) {

  def overlaps(other: ValueRange): Option[Boolean] =
    for {
      lowerAgainstUpper <- RangeValue.compare(lower, other.upper)
      otherLowerAgainstUpper <- RangeValue.compare(other.lower, upper)
    } yield lowerAgainstUpper <= 0 && otherLowerAgainstUpper <= 0
}

object ValueRange {

  /** Construct only a well-ordered range. Reversed or undecodable bounds stay unusable. */
  def between(lower: RangeValue, upper: RangeValue): Option[ValueRange] =
    RangeValue.compare(lower, upper).filter(_ <= 0).map(_ => ValueRange(lower, upper))
}
