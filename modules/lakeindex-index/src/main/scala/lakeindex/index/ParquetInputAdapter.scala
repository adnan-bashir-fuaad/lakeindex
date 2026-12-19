// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.index

import java.io.EOFException
import java.nio.ByteBuffer

import org.apache.iceberg.io.{
  InputFile => IcebergInputFile,
  SeekableInputStream => IcebergSeekableInputStream
}
import org.apache.parquet.io.{
  InputFile => ParquetInputFile,
  SeekableInputStream => ParquetSeekableInputStream
}

/** Adapts an Iceberg `InputFile` (the table's FileIO stream) to the parquet-mr `InputFile`
  * abstraction without changing the read surface. Only metadata/footer and index reads use this
  * path.
  */
object ParquetInputAdapter {

  def adapt(input: IcebergInputFile): ParquetInputFile = new ParquetInputFile {
    override def getLength: Long = input.getLength
    override def newStream(): ParquetSeekableInputStream = new AdapterStream(input.newStream())
  }
}

private final class AdapterStream(inner: IcebergSeekableInputStream)
    extends ParquetSeekableInputStream {

  override def getPos: Long = inner.getPos
  override def seek(newPos: Long): Unit = inner.seek(newPos)
  override def read(): Int = inner.read()
  override def read(bytes: Array[Byte], offset: Int, length: Int): Int =
    inner.read(bytes, offset, length)

  override def readFully(bytes: Array[Byte]): Unit = readFully(bytes, 0, bytes.length)

  override def readFully(bytes: Array[Byte], start: Int, length: Int): Unit = {
    var remaining = length
    var position = start
    while (remaining > 0) {
      val count = read(bytes, position, remaining)
      if (count < 0) throw new EOFException("stream ended inside readFully")
      position += count
      remaining -= count
    }
  }

  override def read(buffer: ByteBuffer): Int = {
    val length = buffer.remaining()
    if (length <= 0) 0
    else {
      val temp = new Array[Byte](math.min(length, 64 * 1024))
      val count = inner.read(temp, 0, temp.length)
      if (count > 0) buffer.put(temp, 0, count)
      count
    }
  }

  override def readFully(buffer: ByteBuffer): Unit = {
    while (buffer.remaining() > 0) {
      val count = read(buffer)
      if (count < 0) throw new EOFException("stream ended inside readFully(ByteBuffer)")
    }
  }

  override def close(): Unit = inner.close()
}
