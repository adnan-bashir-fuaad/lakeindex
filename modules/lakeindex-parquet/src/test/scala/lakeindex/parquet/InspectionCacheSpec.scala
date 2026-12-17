// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.parquet

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.model.{DataFileId, TableUuid}

final class InspectionCacheSpec extends AnyFunSuite {

  private val tableA = TableUuid.random()
  private val tableB = TableUuid.random()
  private val fileA = DataFileId("s3://bucket/a.parquet")
  private val fileB = DataFileId("s3://bucket/b.parquet")
  private val input = new ByteArrayInputFile(Array.emptyByteArray)

  private final class CountingInspector(
      respond: InspectionKey => Either[ParquetError, ParquetInspection]
  ) extends ParquetFileInspector {
    var calls: Int = 0

    override def inspect(
        input: org.apache.parquet.io.InputFile,
        key: InspectionKey
    ): Either[ParquetError, ParquetInspection] = {
      calls += 1
      respond(key)
    }
  }

  private def emptyInspection(key: InspectionKey): ParquetInspection =
    ParquetInspection(
      key = key,
      fileSizeBytes = 0L,
      footer = FooterInfo(1, None, 0L, 0, Vector.empty, false, false, 0L, 0L),
      schemaLeaves = Vector.empty,
      rowGroups = Vector.empty,
      fieldLocality = Vector.empty,
      smallFile = SmallFileIndicators(0L, 0L, 0, None, None, None, None, None, None),
      unmappedColumns = Vector.empty,
      issues = Vector.empty
    )

  test("a repeated inspection reuses the immutable result") {
    val inspector = new CountingInspector(key => Right(emptyInspection(key)))
    val cached = new CachedParquetInspector(inspector, new InspectionCache.InMemory())

    val first = cached.inspect(input, tableA, fileA).toOption.get
    val second = cached.inspect(input, tableA, fileA).toOption.get

    assert(!first.cacheHit)
    assert(second.cacheHit)
    assert(first.inspection eq second.inspection)
    assert(inspector.calls == 1)
  }

  test("the key includes the table UUID and the file identity") {
    val inspector = new CountingInspector(key => Right(emptyInspection(key)))
    val cached = new CachedParquetInspector(inspector, new InspectionCache.InMemory())

    assert(!cached.inspect(input, tableA, fileA).toOption.get.cacheHit)
    assert(!cached.inspect(input, tableB, fileA).toOption.get.cacheHit)
    assert(!cached.inspect(input, tableA, fileB).toOption.get.cacheHit)
    assert(cached.inspect(input, tableA, fileA).toOption.get.cacheHit)
    assert(inspector.calls == 3)
  }

  test("a changed inspector version invalidates the previous result") {
    val cache = new InspectionCache.InMemory()
    val inspector = new CountingInspector(key => Right(emptyInspection(key)))
    val firstVersion = new CachedParquetInspector(inspector, cache, InspectorVersion("v1"))
    val secondVersion = new CachedParquetInspector(inspector, cache, InspectorVersion("v2"))

    val first = firstVersion.inspect(input, tableA, fileA).toOption.get
    val second = secondVersion.inspect(input, tableA, fileA).toOption.get

    assert(!first.cacheHit)
    assert(!second.cacheHit)
    assert(first.inspection.key.inspectorVersion == InspectorVersion("v1"))
    assert(second.inspection.key.inspectorVersion == InspectorVersion("v2"))
    assert(inspector.calls == 2)
  }

  test("failures are never cached") {
    val inspector = new CountingInspector(_ => Left(ParquetError.NotParquetFile(fileA, "boom")))
    val cached = new CachedParquetInspector(inspector, new InspectionCache.InMemory())

    assert(cached.inspect(input, tableA, fileA).isLeft)
    assert(cached.inspect(input, tableA, fileA).isLeft)
    assert(inspector.calls == 2)
  }

  test("the cache is bounded and evicts the least recently used entry") {
    val cache = new InspectionCache.InMemory(maxEntries = 1)
    val inspector = new CountingInspector(key => Right(emptyInspection(key)))
    val cached = new CachedParquetInspector(inspector, cache)

    cached.inspect(input, tableA, fileA)
    cached.inspect(input, tableA, fileB)
    cached.inspect(input, tableA, fileA)

    assert(inspector.calls == 3)
    assert(cache.size == 1)
  }

  test("a version can be purged explicitly") {
    val cache = new InspectionCache.InMemory()
    val key = InspectionKey(tableA, fileA, InspectorVersion("v1"))
    val other = InspectionKey(tableA, fileB, InspectorVersion("v2"))
    cache.put(key, emptyInspection(key))
    cache.put(other, emptyInspection(other))

    assert(cache.removeVersion(InspectorVersion("v1")) == 1)
    assert(cache.get(key).isEmpty)
    assert(cache.get(other).isDefined)
  }

  test("caching an inspection under a different key is rejected") {
    val cache = new InspectionCache.InMemory()
    val key = InspectionKey(tableA, fileA, InspectorVersion("v1"))
    val otherKey = InspectionKey(tableA, fileB, InspectorVersion("v1"))
    assertThrows[IllegalArgumentException] {
      cache.put(key, emptyInspection(otherKey))
    }
  }
}
