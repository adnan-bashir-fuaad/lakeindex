// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.research

import java.io.{EOFException, InputStream}
import java.nio.ByteBuffer

import org.apache.iceberg.io.{
  InputFile => IcebergInputFile,
  SeekableInputStream => IcebergSeekableInputStream
}
import org.apache.parquet.io.{
  InputFile => ParquetInputFile,
  SeekableInputStream => ParquetSeekableInputStream
}

/** Adapts an Iceberg `InputFile` (for example the S3FileIO stream of a table) to the parquet-mr
  * `InputFile` abstraction while recording every read into `log`.
  *
  * The accounting is independent of how the stream is chunked internally: `bytesFetched` is the sum
  * of every read that reached the wrapped stream, and `requests` counts read calls. Read calls are
  * a proxy for object-store requests, not an identity: S3FileIO serves many small read calls from
  * one buffered range GET, and decoders (for example the Thrift reader of page indexes) issue
  * byte-wise calls.
  */
final class CountingInputFile(inner: IcebergInputFile, log: ReadLog) extends ParquetInputFile {
  override def getLength: Long = inner.getLength
  override def newStream(): ParquetSeekableInputStream = new CountingStream(inner.newStream(), log)
}

private final class CountingStream(inner: IcebergSeekableInputStream, log: ReadLog)
    extends ParquetSeekableInputStream {

  override def getPos: Long = inner.getPos
  override def seek(newPos: Long): Unit = inner.seek(newPos)

  override def read(): Int = {
    val before = inner.getPos
    val value = inner.read()
    if (value >= 0) log.record(before, 1L)
    value
  }

  override def read(bytes: Array[Byte], offset: Int, length: Int): Int = {
    val before = inner.getPos
    val read = inner.read(bytes, offset, length)
    if (read > 0) log.record(before, read.toLong)
    read
  }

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
    val before = inner.getPos
    val length = buffer.remaining()
    val temp = new Array[Byte](math.min(length, 64 * 1024))
    val count = inner.read(temp, 0, temp.length)
    if (count > 0) {
      buffer.put(temp, 0, count)
      log.record(before, count.toLong)
    }
    count
  }

  override def readFully(buffer: ByteBuffer): Unit = {
    while (buffer.remaining() > 0) {
      val count = read(buffer)
      if (count < 0) throw new EOFException("stream ended inside readFully(ByteBuffer)")
    }
  }

  override def close(): Unit = inner.close()
}

/** Exposes an `InputStream`-only reader over the same counting wrapper (used by tests). */
object CountingInputFile {
  def fromStream(stream: InputStream, length: Long, log: ReadLog): ParquetInputFile =
    new ParquetInputFile {
      override def getLength: Long = length
      override def newStream(): ParquetSeekableInputStream =
        new CountingStream(
          new IcebergSeekableInputStream {
            override def getPos: Long = position
            override def seek(newPos: Long): Unit = {
              if (newPos != position) throw new UnsupportedOperationException("non-sequential test")
            }
            override def read(): Int = {
              val value = stream.read()
              if (value >= 0) position += 1
              value
            }
            override def read(bytes: Array[Byte], offset: Int, len: Int): Int = {
              val read = stream.read(bytes, offset, len)
              if (read > 0) position += read
              read
            }
            private var position: Long = 0L
          },
          log
        )
    }
}
