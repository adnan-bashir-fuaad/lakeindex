// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.index

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.model.{DataFileId, FieldId, IndexFormatVersion, TableUuid}
import lakeindex.parquet.RangeValue

final class SidecarCodecSpec extends AnyFunSuite {

  private val identity = IndexIdentity(
    tableUuid = TableUuid.random(),
    fileId = DataFileId("s3://warehouse/ns/table/data/file-1.parquet"),
    fileSizeBytes = 4096L,
    fieldId = FieldId(7),
    indexType = IndexType.RangeBlocks,
    formatVersion = IndexFormatVersion.Current,
    builderVersion = IndexBuilderVersion.Current
  )

  private def roundTrip(artifact: IndexArtifact): IndexArtifact =
    SidecarCodec.decode(SidecarCodec.encode(artifact)) match {
      case Right(value) => value
      case Left(error)  => fail(s"decode failed: ${error.detail}")
    }

  test("range-blocks artifact round-trips with every value kind and optional bounds") {
    val artifact = IndexArtifact(
      identity,
      RangeBlocksPayload(
        rowCount = 30L,
        blocks = Vector(
          BlockBounds(
            RowBlock(0L, 10L),
            allNull = false,
            lower = Some(RangeValue.SignedIntegral(5L)),
            upper = Some(RangeValue.SignedIntegral(9L))
          ),
          BlockBounds(RowBlock(10L, 10L), allNull = true, None, None),
          BlockBounds(
            RowBlock(20L, 10L),
            allNull = false,
            lower = Some(RangeValue.Floating(1.5d)),
            upper = None
          )
        )
      )
    )
    assert(roundTrip(artifact) == artifact)
    val bytes = IndexArtifact(
      identity.copy(indexType = IndexType.RangeBlocks),
      RangeBlocksPayload(
        rowCount = 2L,
        blocks = Vector(
          BlockBounds(
            RowBlock(0L, 2L),
            allNull = false,
            lower = Some(RangeValue.Bytes(Vector(1, 2, 3))),
            upper = Some(RangeValue.Bytes(Vector(4, 5)))
          )
        )
      )
    )
    assert(roundTrip(bytes) == bytes)
    val big = IndexArtifact(
      identity,
      RangeBlocksPayload(
        rowCount = 1L,
        blocks = Vector(
          BlockBounds(
            RowBlock(0L, 1L),
            allNull = false,
            lower = Some(RangeValue.SignedBigInt(BigInt("-12345678901234567890"))),
            upper = Some(RangeValue.UnsignedIntegral(-1L))
          )
        )
      )
    )
    assert(roundTrip(big) == big)
  }

  test("xray, bloom and synopsis artifacts round-trip") {
    val xray = IndexArtifact(
      identity.copy(indexType = IndexType.Xray),
      XrayPayload(
        10L,
        Vector(XrayBlock(RowBlock(0L, 10L), Vector(XrayRange(4L, 100L), XrayRange(200L, 50L))))
      )
    )
    assert(roundTrip(xray) == xray)

    val bloom = IndexArtifact(
      identity.copy(indexType = IndexType.BloomBlocks),
      BloomPayload(
        10L,
        BloomParams.Default,
        Some("signed-integral"),
        Vector(BloomBlock(RowBlock(0L, 10L), Vector[Byte](1, 2, 3, -1)))
      )
    )
    assert(roundTrip(bloom) == bloom)

    val synopsis = IndexArtifact(
      identity.copy(indexType = IndexType.Synopsis),
      SynopsisPayload(
        rowCount = 100L,
        rowGroupCount = 3,
        hasPageIndex = true,
        nullCount = Some(4L),
        distinctCount = None,
        lower = Some(RangeValue.SignedIntegral(1L)),
        upper = Some(RangeValue.SignedIntegral(100L))
      )
    )
    assert(roundTrip(synopsis) == synopsis)
  }

  test("compressible bloom blocks are deflated and round-trip exactly") {
    val bits = Vector.fill(4096)(0.toByte)
    val bloom = IndexArtifact(
      identity.copy(indexType = IndexType.BloomBlocks),
      BloomPayload(
        100L,
        BloomParams.Default,
        Some("signed-integral"),
        Vector(BloomBlock(RowBlock(0L, 100L), bits))
      )
    )
    val encoded = SidecarCodec.encode(bloom)
    assert(encoded.length < 512, s"expected compressed artifact, got ${encoded.length} bytes")
    assert(roundTrip(bloom) == bloom)

    val random = new scala.util.Random(42)
    val incompressible = Vector.fill(1024)(random.nextInt(256).toByte)
    val rawBloom = IndexArtifact(
      identity.copy(indexType = IndexType.BloomBlocks),
      BloomPayload(
        100L,
        BloomParams.Default,
        Some("signed-integral"),
        Vector(BloomBlock(RowBlock(0L, 100L), incompressible))
      )
    )
    assert(roundTrip(rawBloom) == rawBloom)
  }

  test("corrupt, truncated and checksum-mismatched bytes are typed misses") {
    val artifact = IndexArtifact(
      identity,
      RangeBlocksPayload(
        1L,
        Vector(BlockBounds(RowBlock(0L, 1L), false, Some(RangeValue.SignedIntegral(1L)), None))
      )
    )
    val encoded = SidecarCodec.encode(artifact)

    assert(SidecarCodec.decode(Array.emptyByteArray).isLeft)
    assert(SidecarCodec.decode(encoded.dropRight(1)).isLeft)
    assert(SidecarCodec.decode("NOPE".getBytes("UTF-8")).isLeft)

    val flipped = encoded.clone()
    flipped(10) = (flipped(10) ^ 0x5a).toByte
    SidecarCodec.decode(flipped) match {
      case Left(_: IndexError.CorruptArtifact) => ()
      case other                               => fail(s"expected CorruptArtifact, got $other")
    }
  }

  test("an unknown format version is an unsupported format, not corrupt data") {
    val artifact = IndexArtifact(
      identity,
      RangeBlocksPayload(
        1L,
        Vector(BlockBounds(RowBlock(0L, 1L), false, Some(RangeValue.SignedIntegral(1L)), None))
      )
    )
    val original = SidecarCodec.encode(artifact)
    val bodyLength = original.length - 4
    val mutated = original.clone()
    // Format version is the 4 bytes immediately after the LIXI magic; rewrite it and recompute
    // the checksum so the decoder reaches the version check.
    mutated(4) = 0
    mutated(5) = 0
    mutated(6) = 0
    mutated(7) = 99.toByte
    val checksum = SidecarCodec.crc32c(java.util.Arrays.copyOf(mutated, bodyLength)).toInt
    mutated(bodyLength) = (checksum >>> 24).toByte
    mutated(bodyLength + 1) = (checksum >>> 16).toByte
    mutated(bodyLength + 2) = (checksum >>> 8).toByte
    mutated(bodyLength + 3) = checksum.toByte

    SidecarCodec.decode(mutated) match {
      case Left(_: IndexError.UnsupportedFormat) => ()
      case other                                 => fail(s"expected UnsupportedFormat, got $other")
    }
  }
}
