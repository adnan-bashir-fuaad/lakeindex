// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.index

import java.nio.charset.StandardCharsets

import lakeindex.parquet.RangeValue

/** Deterministic block bloom filters for equality/IN predicates.
  *
  * No external dependency: FNV-1a 64-bit double hashing over a canonical value encoding. The filter
  * may produce false positives but never false negatives for values of the stored kind; NaN and
  * cross-kind queries always return "may contain" so callers keep the block.
  */
object BloomFilter {

  def kindName(kind: RangeValue.Kind): String = kind match {
    case RangeValue.Kind.SignedIntegralKind   => "signed-integral"
    case RangeValue.Kind.UnsignedIntegralKind => "unsigned-integral"
    case RangeValue.Kind.FloatingKind         => "floating"
    case RangeValue.Kind.BytesKind            => "bytes"
    case RangeValue.Kind.SignedBigIntKind     => "signed-big-int"
  }

  def parseKind(name: String): Option[RangeValue.Kind] = name match {
    case "signed-integral"   => Some(RangeValue.Kind.SignedIntegralKind)
    case "unsigned-integral" => Some(RangeValue.Kind.UnsignedIntegralKind)
    case "floating"          => Some(RangeValue.Kind.FloatingKind)
    case "bytes"             => Some(RangeValue.Kind.BytesKind)
    case "signed-big-int"    => Some(RangeValue.Kind.SignedBigIntKind)
    case _                   => None
  }

  /** Canonical key bytes; `None` for NaN, which is never equal to any value. */
  def keyBytes(value: RangeValue): Option[Array[Byte]] = value match {
    case RangeValue.SignedIntegral(number) =>
      val buffer = java.nio.ByteBuffer.allocate(9)
      buffer.put(1.toByte).putLong(number)
      Some(buffer.array())
    case RangeValue.UnsignedIntegral(bits) =>
      val buffer = java.nio.ByteBuffer.allocate(9)
      buffer.put(2.toByte).putLong(bits)
      Some(buffer.array())
    case RangeValue.Floating(number) =>
      if (number.isNaN) None
      else {
        val normalized = if (number == 0.0d) 0.0d else number
        val buffer = java.nio.ByteBuffer.allocate(9)
        buffer.put(3.toByte).putLong(java.lang.Double.doubleToRawLongBits(normalized))
        Some(buffer.array())
      }
    case RangeValue.Bytes(bytes) =>
      val buffer = java.nio.ByteBuffer.allocate(5 + bytes.length)
      buffer.put(4.toByte).putInt(bytes.length)
      bytes.foreach(buffer.put)
      Some(buffer.array())
    case RangeValue.SignedBigInt(number) =>
      val raw = number.toByteArray
      val buffer = java.nio.ByteBuffer.allocate(5 + raw.length)
      buffer.put(5.toByte).putInt(raw.length).put(raw)
      Some(buffer.array())
  }

  private def fnv1a64(bytes: Array[Byte], seed: Long): Long = {
    var hash = seed
    var index = 0
    while (index < bytes.length) {
      hash ^= (bytes(index) & 0xffL)
      hash *= 0x100000001b3L
      index += 1
    }
    hash
  }

  private def bitCount(params: BloomParams, valueCount: Int): Int =
    math
      .max(64L, valueCount.toLong * params.bitsPerElement.toLong)
      .min(Int.MaxValue.toLong - 7L)
      .toInt

  /** Build a bitset for the given block values. NaN values are skipped (they equal nothing). */
  def build(params: BloomParams, values: Iterable[RangeValue]): Vector[Byte] = {
    val encodings = values.iterator.flatMap(keyBytes).toVector
    val numBits = bitCount(params, encodings.length)
    val bits = new Array[Byte]((numBits + 7) / 8)
    encodings.foreach { encoded =>
      val h1 = fnv1a64(encoded, 0xcbf29ce484222325L)
      val h2 = fnv1a64(encoded, 0x9e3779b97f4a7c15L) | 1L
      var i = 0
      while (i < params.hashFunctions) {
        val combined = h1 + i.toLong * h2
        val bit = java.lang.Long.remainderUnsigned(combined, numBits.toLong).toInt
        bits(bit >>> 3) = (bits(bit >>> 3) | (1 << (bit & 7))).toByte
        i += 1
      }
    }
    bits.toVector
  }

  /** True unless the filter proves the value absent. NaN, unknown kind, invalid params and
    * mismatched kinds all keep the block (conservative).
    */
  def mayContain(
      params: BloomParams,
      bits: Vector[Byte],
      storedKind: Option[String],
      value: RangeValue
  ): Boolean = {
    if (params.bitsPerElement <= 0 || params.hashFunctions <= 0 || bits.isEmpty) return true
    storedKind match {
      case Some(kind) if parseKind(kind).exists(_ != RangeValue.kind(value)) => return true
      case _                                                                 => ()
    }
    keyBytes(value) match {
      case None => true
      case Some(encoded) =>
        val numBits = bits.length.toLong * 8L
        if (numBits <= 0L) true
        else {
          val h1 = fnv1a64(encoded, 0xcbf29ce484222325L)
          val h2 = fnv1a64(encoded, 0x9e3779b97f4a7c15L) | 1L
          var i = 0
          var present = true
          while (i < params.hashFunctions && present) {
            val combined = h1 + i.toLong * h2
            val bit = java.lang.Long.remainderUnsigned(combined, numBits).toInt
            val byte = bits(bit >>> 3)
            if ((byte & (1 << (bit & 7))) == 0) present = false
            i += 1
          }
          present
        }
    }
  }

  /** Encode a UTF-8 string as the byte literal used by string equality lookups. */
  def utf8(value: String): Vector[Byte] = value.getBytes(StandardCharsets.UTF_8).toVector
}
