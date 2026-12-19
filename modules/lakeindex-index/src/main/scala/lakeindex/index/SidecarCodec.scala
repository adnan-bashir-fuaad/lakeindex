// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.index

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, DataInputStream, DataOutputStream}
import java.nio.charset.StandardCharsets
import java.util.UUID
import java.util.zip.{CRC32C, DataFormatException, Deflater, Inflater}

import scala.util.control.NonFatal

import lakeindex.model.{DataFileId, FieldId, IndexFormatVersion, TableUuid}
import lakeindex.parquet.RangeValue

/** Versioned binary encoding for LakeIndex sidecar index artifacts.
  *
  * Layout: magic `LIXI`, format version, identity fields, payload, trailing CRC32C over every
  * preceding byte. Decoding is total: malformed, truncated, unknown-version or checksum-mismatched
  * bytes become a typed `IndexError` and callers fall back to a normal scan.
  */
object SidecarCodec {

  private val Magic: Array[Byte] = "LIXI".getBytes(StandardCharsets.US_ASCII)

  /** Upper bounds protect the decoder from implausible allocation on corrupt input. */
  private val MaxBlocks = 5_000_000
  private val MaxBytes = 64 * 1024 * 1024
  private val MaxStringBytes = 1024 * 1024
  private val MinBlockBytesForDeflate = 64

  private val BloomEncodingRaw: Byte = 0
  private val BloomEncodingDeflate: Byte = 1

  def crc32c(bytes: Array[Byte]): Long = {
    val crc = new CRC32C()
    crc.update(bytes, 0, bytes.length)
    crc.getValue
  }

  def encode(artifact: IndexArtifact): Array[Byte] = {
    val payloadBytes = new ByteArrayOutputStream()
    val payloadOut = new DataOutputStream(payloadBytes)
    writePayload(payloadOut, artifact)
    payloadOut.flush()

    val body = new ByteArrayOutputStream()
    val out = new DataOutputStream(body)
    out.write(Magic)
    out.writeInt(artifact.identity.formatVersion.value)
    out.writeUTF(artifact.identity.indexType.name)
    val uuid = artifact.identity.tableUuid.value
    out.writeLong(uuid.getMostSignificantBits)
    out.writeLong(uuid.getLeastSignificantBits)
    out.writeUTF(artifact.identity.fileId.value)
    out.writeLong(artifact.identity.fileSizeBytes)
    out.writeInt(artifact.identity.fieldId.value)
    out.writeInt(artifact.identity.builderVersion)
    out.write(payloadBytes.toByteArray)
    out.flush()
    val bodyBytes = body.toByteArray
    val checksum = crc32c(bodyBytes)
    out.writeInt(checksum.toInt)
    out.flush()
    body.toByteArray
  }

  def decode(bytes: Array[Byte]): Either[IndexError, IndexArtifact] =
    if (bytes == null || bytes.length < Magic.length + 4 + 4) {
      Left(IndexError.CorruptArtifact("artifact is shorter than the minimum header"))
    } else
      try {
        val bodyLength = bytes.length - 4
        val stored = java.nio.ByteBuffer
          .wrap(bytes, bodyLength, 4)
          .getInt
        val computed = crc32c(java.util.Arrays.copyOf(bytes, bodyLength)).toInt
        if (stored != computed)
          Left(IndexError.CorruptArtifact("checksum mismatch"))
        else decodeBody(bytes, bodyLength)
      } catch {
        case _: java.io.EOFException =>
          Left(IndexError.CorruptArtifact("unexpected end of artifact"))
        case _: java.io.UTFDataFormatException =>
          Left(IndexError.CorruptArtifact("malformed string in artifact"))
      }

  private def decodeBody(bytes: Array[Byte], bodyLength: Int): Either[IndexError, IndexArtifact] = {
    val in = new DataInputStream(new ByteArrayInputStream(bytes, 0, bodyLength))
    val magic = new Array[Byte](Magic.length)
    in.readFully(magic)
    if (!java.util.Arrays.equals(magic, Magic)) Left(IndexError.CorruptArtifact("bad magic"))
    else {
      val version = in.readInt()
      if (version != IndexFormatVersion.Current.value)
        Left(
          IndexError.UnsupportedFormat(
            s"sidecar format version $version is not supported (current ${IndexFormatVersion.Current.value})"
          )
        )
      else {
        val typeName = in.readUTF()
        IndexType.fromName(typeName) match {
          case None => Left(IndexError.CorruptArtifact(s"unknown index type '$typeName'"))
          case Some(indexType) =>
            val tableUuid = new UUID(in.readLong(), in.readLong())
            val filePath = readString(in)
            val fileSize = in.readLong()
            val fieldId = in.readInt()
            val builderVersion = in.readInt()
            for {
              payload <- readPayload(in, indexType)
              _ <-
                if (in.read() != -1)
                  Left(IndexError.CorruptArtifact("trailing bytes after payload"))
                else Right(())
            } yield IndexArtifact(
              IndexIdentity(
                tableUuid = TableUuid(tableUuid),
                fileId = DataFileId(filePath),
                fileSizeBytes = fileSize,
                fieldId = FieldId(fieldId),
                indexType = indexType,
                formatVersion = IndexFormatVersion(version),
                builderVersion = builderVersion
              ),
              payload
            )
        }
      }
    }
  }

  private def writePayload(out: DataOutputStream, artifact: IndexArtifact): Unit = {
    val identity = artifact.identity
    artifact.payload match {
      case payload: RangeBlocksPayload =>
        require(identity.indexType == IndexType.RangeBlocks, "payload/type mismatch")
        out.writeLong(payload.rowCount)
        out.writeInt(payload.blocks.length)
        payload.blocks.foreach { block =>
          out.writeLong(block.row.rowStart)
          out.writeLong(block.row.rowCount)
          out.writeBoolean(block.allNull)
          writeOptionalValue(out, block.lower)
          writeOptionalValue(out, block.upper)
        }
      case payload: XrayPayload =>
        require(identity.indexType == IndexType.Xray, "payload/type mismatch")
        out.writeLong(payload.rowCount)
        out.writeInt(payload.blocks.length)
        payload.blocks.foreach { block =>
          out.writeLong(block.row.rowStart)
          out.writeLong(block.row.rowCount)
          out.writeInt(block.ranges.length)
          block.ranges.foreach { range =>
            out.writeLong(range.offset)
            out.writeLong(range.length)
          }
        }
      case payload: BloomPayload =>
        require(identity.indexType == IndexType.BloomBlocks, "payload/type mismatch")
        out.writeLong(payload.rowCount)
        out.writeInt(payload.params.bitsPerElement)
        out.writeInt(payload.params.hashFunctions)
        payload.valueKind match {
          case Some(kind) =>
            out.writeBoolean(true)
            out.writeUTF(kind)
          case None => out.writeBoolean(false)
        }
        out.writeInt(payload.blocks.length)
        payload.blocks.foreach { block =>
          out.writeLong(block.row.rowStart)
          out.writeLong(block.row.rowCount)
          val raw = block.bits.toArray
          val deflated = if (raw.length >= MinBlockBytesForDeflate) deflate(raw) else None
          val (encoding, stored) = deflated match {
            case Some(compressed) if compressed.length < raw.length =>
              (BloomEncodingDeflate, compressed)
            case _ => (BloomEncodingRaw, raw)
          }
          out.writeByte(encoding)
          out.writeInt(raw.length)
          out.writeInt(stored.length)
          out.write(stored)
        }
      case payload: SynopsisPayload =>
        require(identity.indexType == IndexType.Synopsis, "payload/type mismatch")
        out.writeLong(payload.rowCount)
        out.writeInt(payload.rowGroupCount)
        out.writeBoolean(payload.hasPageIndex)
        writeOptionalLong(out, payload.nullCount)
        writeOptionalLong(out, payload.distinctCount)
        writeOptionalValue(out, payload.lower)
        writeOptionalValue(out, payload.upper)
    }
  }

  private def readPayload(
      in: DataInputStream,
      indexType: IndexType
  ): Either[IndexError, IndexPayload] = {
    def fail[A](reason: String): Either[IndexError, A] = Left(IndexError.CorruptArtifact(reason))
    def readRow(): Either[IndexError, RowBlock] = {
      val start = in.readLong()
      val count = in.readLong()
      if (start < 0L || count <= 0L) fail(s"invalid row block start=$start count=$count")
      else if (start > Long.MaxValue - count) fail("row block overflows")
      else Right(RowBlock(start, count))
    }
    def count(max: Int, what: String): Either[IndexError, Int] = {
      val n = in.readInt()
      if (n < 0 || n > max) fail(s"implausible $what count $n") else Right(n)
    }
    indexType match {
      case IndexType.RangeBlocks =>
        val rowCount = in.readLong()
        for {
          n <- count(MaxBlocks, "range block")
          blocks <- readVector(n) {
            for {
              row <- readRow()
              allNull = in.readBoolean()
              lower <- readOptionalValue(in)
              upper <- readOptionalValue(in)
            } yield BlockBounds(row, allNull, lower, upper)
          }
        } yield RangeBlocksPayload(rowCount, blocks)
      case IndexType.Xray =>
        val rowCount = in.readLong()
        for {
          n <- count(MaxBlocks, "xray block")
          blocks <- readVector(n) {
            for {
              row <- readRow()
              rangeCount <- count(MaxBlocks, "xray range")
              ranges <- readVector(rangeCount) {
                val offset = in.readLong()
                val length = in.readLong()
                if (offset < 0L || length <= 0L)
                  fail(s"invalid xray range offset=$offset length=$length")
                else Right(XrayRange(offset, length))
              }
            } yield XrayBlock(row, ranges)
          }
        } yield XrayPayload(rowCount, blocks)
      case IndexType.BloomBlocks =>
        val rowCount = in.readLong()
        val bitsPerElement = in.readInt()
        val hashFunctions = in.readInt()
        if (
          bitsPerElement <= 0 || bitsPerElement > 1024 || hashFunctions <= 0 || hashFunctions > 64
        )
          fail(s"invalid bloom params bitsPerElement=$bitsPerElement hashFunctions=$hashFunctions")
        else {
          val valueKind = if (in.readBoolean()) Some(readString(in)) else None
          for {
            n <- count(MaxBlocks, "bloom block")
            blocks <- readVector(n) {
              for {
                row <- readRow()
                encoding = in.readByte()
                rawLength <- count(MaxBytes, "bloom raw bytes")
                storedLength <- count(MaxBytes, "bloom stored bytes")
                stored = readBytes(in, storedLength).toArray
                bits <- decodeBloomBlock(encoding, rawLength, stored)
              } yield BloomBlock(row, bits.toVector)
            }
          } yield BloomPayload(
            rowCount,
            BloomParams(bitsPerElement, hashFunctions),
            valueKind,
            blocks
          )
        }
      case IndexType.Synopsis =>
        val rowCount = in.readLong()
        val rowGroupCount = in.readInt()
        if (rowGroupCount < 0) fail(s"invalid row group count $rowGroupCount")
        else {
          val hasPageIndex = in.readBoolean()
          for {
            nullCount <- readOptionalLong(in)
            distinctCount <- readOptionalLong(in)
            lower <- readOptionalValue(in)
            upper <- readOptionalValue(in)
          } yield SynopsisPayload(
            rowCount,
            rowGroupCount,
            hasPageIndex,
            nullCount,
            distinctCount,
            lower,
            upper
          )
        }
    }
  }

  private def deflate(bytes: Array[Byte]): Option[Array[Byte]] =
    try {
      val deflater = new Deflater(Deflater.BEST_COMPRESSION)
      try {
        deflater.setInput(bytes)
        deflater.finish()
        val out = new ByteArrayOutputStream()
        val buffer = new Array[Byte](4096)
        while (!deflater.finished()) {
          val written = deflater.deflate(buffer)
          if (written > 0) out.write(buffer, 0, written)
        }
        Some(out.toByteArray)
      } finally deflater.end()
    } catch {
      case NonFatal(_) => None
    }

  private def decodeBloomBlock(
      encoding: Byte,
      rawLength: Int,
      stored: Array[Byte]
  ): Either[IndexError, Array[Byte]] =
    encoding match {
      case BloomEncodingRaw =>
        if (stored.length != rawLength)
          Left(IndexError.CorruptArtifact("raw bloom block length mismatch"))
        else Right(stored)
      case BloomEncodingDeflate =>
        inflate(stored, rawLength)
      case other =>
        Left(IndexError.CorruptArtifact(s"unknown bloom block encoding $other"))
    }

  private def inflate(bytes: Array[Byte], expected: Int): Either[IndexError, Array[Byte]] =
    if (expected < 0 || expected > MaxBytes)
      Left(IndexError.CorruptArtifact(s"implausible bloom raw length $expected"))
    else {
      val inflater = new Inflater()
      try {
        inflater.setInput(bytes)
        val out = new Array[Byte](expected)
        val buffer = new Array[Byte](4096)
        var offset = 0
        var failure: Option[IndexError] = None
        while (!inflater.finished() && failure.isEmpty) {
          val produced = inflater.inflate(buffer)
          if (produced > 0) {
            if (offset + produced > expected)
              failure = Some(
                IndexError.CorruptArtifact("decompressed bloom block exceeds declared length")
              )
            else {
              System.arraycopy(buffer, 0, out, offset, produced)
              offset += produced
            }
          } else if (inflater.needsInput() || inflater.needsDictionary()) {
            failure = Some(IndexError.CorruptArtifact("compressed bloom block is truncated"))
          }
        }
        failure match {
          case Some(error) => Left(error)
          case None if offset != expected =>
            Left(IndexError.CorruptArtifact("decompressed bloom block length mismatch"))
          case None => Right(out)
        }
      } catch {
        case _: DataFormatException =>
          Left(IndexError.CorruptArtifact("corrupt compressed bloom block"))
      } finally inflater.end()
    }

  private def readVector[A](
      n: Int
  )(read: => Either[IndexError, A]): Either[IndexError, Vector[A]] = {
    val builder = Vector.newBuilder[A]
    var index = 0
    var error: Option[IndexError] = None
    while (index < n && error.isEmpty) {
      read match {
        case Left(failure) => error = Some(failure)
        case Right(value)  => builder += value
      }
      index += 1
    }
    error.toLeft(builder.result())
  }

  private def readBytes(in: DataInputStream, length: Int): Vector[Byte] = {
    val bytes = new Array[Byte](length)
    in.readFully(bytes)
    bytes.toVector
  }

  private def writeOptionalValue(out: DataOutputStream, value: Option[RangeValue]): Unit =
    value match {
      case None => out.writeByte(0)
      case Some(v) =>
        out.writeByte(1)
        writeValue(out, v)
    }

  private def writeValue(out: DataOutputStream, value: RangeValue): Unit = value match {
    case RangeValue.SignedIntegral(number) =>
      out.writeByte(1)
      out.writeLong(number)
    case RangeValue.UnsignedIntegral(bits) =>
      out.writeByte(2)
      out.writeLong(bits)
    case RangeValue.Floating(number) =>
      out.writeByte(3)
      out.writeLong(java.lang.Double.doubleToRawLongBits(number))
    case RangeValue.Bytes(bytes) =>
      out.writeByte(4)
      out.writeInt(bytes.length)
      bytes.foreach(byte => out.writeByte(byte.toInt))
    case RangeValue.SignedBigInt(number) =>
      val raw = number.toByteArray
      out.writeByte(5)
      out.writeInt(raw.length)
      out.write(raw)
  }

  private def readOptionalValue(in: DataInputStream): Either[IndexError, Option[RangeValue]] = {
    val tag = in.readByte()
    if (tag == 0.toByte) Right(None)
    else if (tag == 1.toByte) readValue(in).map(Some(_))
    else Left(IndexError.CorruptArtifact(s"invalid optional value tag $tag"))
  }

  private def readValue(in: DataInputStream): Either[IndexError, RangeValue] = {
    val tag = in.readByte().toInt
    if (tag == 1) Right(RangeValue.SignedIntegral(in.readLong()))
    else if (tag == 2) Right(RangeValue.UnsignedIntegral(in.readLong()))
    else if (tag == 3) Right(RangeValue.Floating(java.lang.Double.longBitsToDouble(in.readLong())))
    else if (tag == 4) {
      val length = in.readInt()
      if (length < 0 || length > MaxStringBytes)
        Left(IndexError.CorruptArtifact(s"implausible bytes bound length $length"))
      else Right(RangeValue.Bytes(readBytes(in, length)))
    } else if (tag == 5) {
      val length = in.readInt()
      if (length != 0 && (length < 0 || length > MaxStringBytes))
        Left(IndexError.CorruptArtifact(s"implausible bigint bound length $length"))
      else {
        val raw = readBytes(in, length)
        Right(RangeValue.SignedBigInt(BigInt(if (raw.isEmpty) Array[Byte](0) else raw.toArray)))
      }
    } else Left(IndexError.CorruptArtifact(s"invalid value tag $tag"))
  }

  private def writeOptionalLong(out: DataOutputStream, value: Option[Long]): Unit =
    value match {
      case None =>
        out.writeBoolean(false)
      case Some(number) =>
        out.writeBoolean(true)
        out.writeLong(number)
    }

  private def readOptionalLong(in: DataInputStream): Either[IndexError, Option[Long]] = {
    val present = in.readBoolean()
    if (present) Right(Some(in.readLong())) else Right(None)
  }

  private def readString(in: DataInputStream): String = in.readUTF()
}
