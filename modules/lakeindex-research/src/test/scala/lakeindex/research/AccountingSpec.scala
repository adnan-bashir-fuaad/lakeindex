// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.research

import java.nio.file.Files

import org.scalatest.funsuite.AnyFunSuite

final class AccountingSpec extends AnyFunSuite {

  test("counting stream records exact byte totals and request counts") {
    val path = Files.createTempFile("accounting", ".bin")
    Files.write(path, Array.tabulate[Byte](100)(i => i.toByte))
    val log = new ReadLog
    val input = new CountingInputFile(new LocalFileIo().newInputFile(path.toString), log)
    val stream = input.newStream()
    try {
      stream.seek(10L)
      val buffer = new Array[Byte](25)
      stream.readFully(buffer)
      assert(log.totalBytes == 25L)
      assert(log.totalRequests == 1L)
      assert(log.snapshot == Vector(ReadEvent(10L, 25L)))
      stream.seek(90L)
      val half = stream.read
      assert(half >= 0)
      assert(log.totalBytes == 26L)
      assert(log.snapshot.last == ReadEvent(90L, 1L))
    } finally stream.close()
  }

  test("classification splits footer, index and data bytes without losing any") {
    import Accounting._
    val events = Vector(
      ReadEvent(0L, 100L), // footer (before the open marker)
      ReadEvent(500L, 40L), // inside index range
      ReadEvent(900L, 200L), // data
      ReadEvent(1100L, 60L) // data (adjacent)
    )
    val ranges = Vector(Range(480L, 80L))
    val accounting = Accounting.classify(events, eventsAtOpen = 1, indexRanges = ranges)
    assert(accounting.bytesFetched == 400L)
    assert(accounting.requests == 4L)
    assert(accounting.footerBytes == 100L)
    assert(accounting.indexBytes == 40L)
    assert(accounting.dataBytes == 260L)
    assert(
      accounting.bytesFetched == accounting.footerBytes + accounting.indexBytes + accounting.dataBytes
    )
  }

  test("an event that only partially overlaps an index range stays in data bytes") {
    import Accounting._
    val events = Vector(ReadEvent(470L, 50L)) // starts before the range
    val accounting = Accounting.classify(events, eventsAtOpen = 0, Vector(Range(480L, 80L)))
    assert(accounting.indexBytes == 0L)
    assert(accounting.dataBytes == 50L)
  }
}
