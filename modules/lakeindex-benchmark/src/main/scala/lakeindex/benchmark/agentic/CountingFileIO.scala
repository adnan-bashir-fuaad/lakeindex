// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.agentic

import java.util.concurrent.atomic.AtomicLong

import org.apache.iceberg.io.{FileIO, InputFile, OutputFile, SeekableInputStream}

final case class FileIOCounts(
    fileCalls: Long,
    lengthCalls: Long,
    streamOpens: Long,
    bytesRead: Long
) {

  /** One stream open is a lower bound on object-store GET requests. */
  def requestsLowerBound: Long = streamOpens

  /** Length checks may also issue HEAD/metadata requests; upper-bound sensitivity input. */
  def requestsUpperBound: Long = streamOpens + lengthCalls
}

/** Evaluation-only FileIO wrapper that counts input-file materialization calls.
  *
  * It is a proxy for object-store request pressure in the planner/HTTP profile, not a measured S3
  * HTTP trace: a single stream open may issue multiple ranged requests depending on the FileIO.
  */
final class CountingFileIO(delegate: FileIO, injectedRttNanos: Long = 0L) extends FileIO {
  require(injectedRttNanos >= 0L, "injectedRttNanos must be non-negative")
  private val fileCalls = new AtomicLong(0L)
  private val lengthCalls = new AtomicLong(0L)
  private val streamOpens = new AtomicLong(0L)
  private val bytesRead = new AtomicLong(0L)

  def counts: FileIOCounts =
    FileIOCounts(fileCalls.get(), lengthCalls.get(), streamOpens.get(), bytesRead.get())

  private def injectLatency(): Unit =
    if (injectedRttNanos > 0L) {
      val millis = injectedRttNanos / 1000000L
      val nanos = (injectedRttNanos % 1000000L).toInt
      try Thread.sleep(millis, nanos)
      catch { case _: InterruptedException => Thread.currentThread().interrupt() }
    }

  override def newInputFile(path: String): InputFile = {
    fileCalls.incrementAndGet()
    new CountingInputFile(delegate.newInputFile(path))
  }

  override def newInputFile(path: String, length: Long): InputFile = {
    fileCalls.incrementAndGet()
    new CountingInputFile(delegate.newInputFile(path, length))
  }

  override def newOutputFile(path: String): OutputFile = delegate.newOutputFile(path)

  override def deleteFile(path: String): Unit = delegate.deleteFile(path)

  override def close(): Unit = delegate.close()

  private final class CountingInputFile(inner: InputFile) extends InputFile {
    override def getLength: Long = {
      injectLatency()
      lengthCalls.incrementAndGet()
      inner.getLength
    }

    override def newStream(): SeekableInputStream = {
      injectLatency()
      streamOpens.incrementAndGet()
      new CountingSeekableInputStream(inner.newStream())
    }

    override def location(): String = inner.location()

    override def exists(): Boolean = inner.exists()
  }

  private final class CountingSeekableInputStream(inner: SeekableInputStream)
      extends SeekableInputStream {
    override def getPos: Long = inner.getPos

    override def seek(position: Long): Unit = inner.seek(position)

    override def read(): Int = {
      val value = inner.read()
      if (value >= 0) bytesRead.incrementAndGet()
      value
    }

    override def read(buffer: Array[Byte], offset: Int, length: Int): Int = {
      val count = inner.read(buffer, offset, length)
      if (count > 0) bytesRead.addAndGet(count.toLong)
      count
    }

    override def available(): Int = inner.available()

    override def skip(count: Long): Long = inner.skip(count)

    override def close(): Unit = inner.close()
  }
}
