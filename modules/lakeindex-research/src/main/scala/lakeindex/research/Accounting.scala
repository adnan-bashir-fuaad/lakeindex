// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.research

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.{AtomicLong, LongAdder}

import scala.jdk.CollectionConverters._

/** One ranged read observed on a counted input stream: `length` bytes starting at file `offset`. */
final case class ReadEvent(offset: Long, length: Long) {
  def end: Long = offset + length
}

/** Thread-safe collector of the reads issued through a [[CountingInputFile]]. */
final class ReadLog {
  private val events = new ConcurrentLinkedQueue[ReadEvent]()
  private val bytes = new LongAdder()
  private val requests = new AtomicLong(0L)

  def record(offset: Long, length: Long): Unit =
    if (length > 0L) {
      events.add(ReadEvent(offset, length))
      bytes.add(length)
      requests.incrementAndGet()
    }

  def totalBytes: Long = bytes.sum()
  def totalRequests: Long = requests.get()
  def eventCount: Int = events.size()

  /** Events in issue order (single-threaded streams; order is deterministic per file). */
  def snapshot: Vector[ReadEvent] = events.iterator().asScala.toVector
}

/** Byte accounting for one file scan.
  *
  * `footerBytes` covers reads issued while the Parquet reader was being opened (trailer + footer).
  * `indexBytes` covers reads fully contained in a ColumnIndex/OffsetIndex range of a predicate
  * column; every other post-open read counts as `dataBytes`, so the identity `bytesFetched =
  * footerBytes + indexBytes + dataBytes` holds by construction.
  */
final case class Accounting(
    bytesFetched: Long,
    requests: Long,
    footerBytes: Long,
    indexBytes: Long,
    dataBytes: Long
)

object Accounting {

  /** Byte range `[offset, offset + length)` of one page-index structure. */
  final case class Range(offset: Long, length: Long) {
    def end: Long = offset + length
    def contains(event: ReadEvent): Boolean = event.offset >= offset && event.end <= end
  }

  /** Partition a file's read events into footer / index / data buckets. */
  def classify(
      events: Vector[ReadEvent],
      eventsAtOpen: Int,
      indexRanges: Vector[Range]
  ): Accounting = {
    val (footerEvents, rest) = events.splitAt(eventsAtOpen)
    val footerBytes = footerEvents.map(_.length).sum
    var indexBytes = 0L
    var dataBytes = 0L
    rest.foreach { event =>
      if (indexRanges.exists(_.contains(event))) indexBytes += event.length
      else dataBytes += event.length
    }
    val total = events.map(_.length).sum
    Accounting(
      bytesFetched = total,
      requests = events.length.toLong,
      footerBytes = footerBytes,
      indexBytes = indexBytes,
      dataBytes = dataBytes
    )
  }
}
