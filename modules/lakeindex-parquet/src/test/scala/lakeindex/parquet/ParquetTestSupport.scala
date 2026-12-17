// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.parquet

import java.io.IOException
import java.nio.ByteBuffer

import org.apache.parquet.io.{InputFile, SeekableInputStream}

/** In-memory `InputFile` for malformed-footer tests and for feeding the oracle the same bytes. */
final class ByteArrayInputFile(bytes: Array[Byte]) extends InputFile {

  override def getLength: Long = bytes.length.toLong

  override def newStream(): SeekableInputStream = new SeekableInputStream {
    private var position = 0

    override def getPos: Long = position.toLong

    override def seek(newPosition: Long): Unit = {
      if (newPosition < 0L || newPosition > bytes.length.toLong) {
        throw new IOException(s"seek out of bounds: $newPosition")
      }
      position = newPosition.toInt
    }

    override def readFully(buffer: Array[Byte]): Unit = readFully(buffer, 0, buffer.length)

    override def readFully(buffer: Array[Byte], offset: Int, length: Int): Unit = {
      if (position + length > bytes.length) {
        throw new IOException("unexpected end of in-memory file")
      }
      System.arraycopy(bytes, position, buffer, offset, length)
      position += length
    }

    override def read(): Int =
      if (position >= bytes.length) -1
      else {
        val value = bytes(position) & 0xff
        position += 1
        value
      }

    override def read(buffer: Array[Byte], offset: Int, length: Int): Int =
      if (position >= bytes.length) -1
      else {
        val available = math.min(length, bytes.length - position)
        System.arraycopy(bytes, position, buffer, offset, available)
        position += available
        available
      }

    override def read(buffer: ByteBuffer): Int =
      if (position >= bytes.length) -1
      else {
        val available = math.min(buffer.remaining(), bytes.length - position)
        buffer.put(bytes, position, available)
        position += available
        available
      }

    override def readFully(buffer: ByteBuffer): Unit = {
      val length = buffer.remaining()
      val scratch = new Array[Byte](length)
      readFully(scratch, 0, length)
      buffer.put(scratch)
    }
  }
}

object ParquetTestSupport {

  val Magic: Array[Byte] = "PAR1".getBytes(java.nio.charset.StandardCharsets.US_ASCII)

  def littleEndianInt(value: Int): Array[Byte] =
    Array(
      (value & 0xff).toByte,
      ((value >>> 8) & 0xff).toByte,
      ((value >>> 16) & 0xff).toByte,
      ((value >>> 24) & 0xff).toByte
    )

  /** Rebuild a Parquet file with a new footer serialized by the format writer. */
  def replaceFooter(
      original: Array[Byte],
      footerStartOffset: Long,
      newFooter: Array[Byte]
  ): Array[Byte] = {
    require(footerStartOffset >= 4L, "footer must follow the leading magic")
    require(footerStartOffset <= original.length.toLong, "footer start out of bounds")
    val prefix = java.util.Arrays.copyOfRange(original, 0, footerStartOffset.toInt)
    prefix ++ newFooter ++ littleEndianInt(newFooter.length) ++ Magic
  }
}
