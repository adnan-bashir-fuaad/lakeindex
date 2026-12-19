// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.index

import lakeindex.model.{DataFileId, FieldId}

/** Conservative lookup expression used by the index protocol (AND / OR / IN / comparisons). */
sealed trait LookupExpr extends Product with Serializable

object LookupExpr {
  final case class Cmp(comparison: Comparison) extends LookupExpr
  final case class In(fieldId: FieldId, literals: Vector[Literal]) extends LookupExpr
  final case class And(terms: Vector[LookupExpr]) extends LookupExpr
  final case class Or(terms: Vector[LookupExpr]) extends LookupExpr

  def fromPredicate(predicate: Predicate): LookupExpr =
    And(predicate.comparisons.map(Cmp.apply))

  def fields(expr: LookupExpr): Vector[FieldId] = {
    val seen = scala.collection.mutable.LinkedHashSet.empty[FieldId]
    def visit(node: LookupExpr): Unit = node match {
      case Cmp(comparison) => seen += comparison.fieldId
      case In(fieldId, _)  => seen += fieldId
      case And(terms)      => terms.foreach(visit)
      case Or(terms)       => terms.foreach(visit)
    }
    visit(expr)
    seen.toVector
  }

  /** Canonical rendering for cache keys and logs (never includes user-visible query text). */
  def canonical(expr: LookupExpr): String = expr match {
    case Cmp(c) => s"f${c.fieldId.value}${c.opText}${c.literal}"
    case In(fieldId, literals) =>
      s"f${fieldId.value} in [${literals.map(_.toString).mkString(",")}]"
    case And(terms) => terms.map(canonical).mkString("(", " AND ", ")")
    case Or(terms)  => terms.map(canonical).mkString("(", " OR ", ")")
  }

  /** Literal-free predicate shape for telemetry and redundant-probe correlation. */
  def shape(expr: LookupExpr): String = expr match {
    case Cmp(c) => s"f${c.fieldId.value}${c.opText}${literalKind(c.literal)}"
    case In(fieldId, literals) =>
      s"f${fieldId.value} in (${literals.map(literalKind).distinct.sorted.mkString(",")})"
    case And(terms) => terms.map(shape).mkString("(", " AND ", ")")
    case Or(terms)  => terms.map(shape).mkString("(", " OR ", ")")
  }

  private def literalKind(literal: Literal): String = literal match {
    case _: Literal.IntLit       => "int"
    case _: Literal.LongLit      => "long"
    case _: Literal.DoubleLit    => "double"
    case _: Literal.DateLit      => "date"
    case _: Literal.TimestampLit => "timestamp"
    case _: Literal.BytesLit     => "bytes"
  }
}

final case class FieldIndexes(
    ranges: Option[RangeBlocksPayload] = None,
    xray: Option[XrayPayload] = None,
    bloom: Option[BloomPayload] = None
)

final case class LookupFile(
    fileId: DataFileId,
    sizeBytes: Long,
    recordCount: Option[Long],
    indexes: Map[FieldId, FieldIndexes]
)

final case class RowRange(startRow: Long, rowCount: Long) {
  def endRow: Long = startRow + rowCount
}

final case class ByteSpan(offset: Long, length: Long) {
  def end: Long = offset + length
}

final case class FileCandidate(
    fileId: DataFileId,
    fileSizeBytes: Long,
    fallback: Boolean,
    rowRanges: Vector[RowRange],
    byteRanges: Vector[ByteSpan],
    estimatedRows: Long
)

final case class LookupCoverage(
    totalFiles: Int,
    indexedFiles: Int,
    fallbackFiles: Int,
    prunedFiles: Int
) {
  def complete: Boolean = fallbackFiles == 0
}

final case class LookupResult(
    coverage: LookupCoverage,
    candidates: Vector[FileCandidate],
    truncated: Boolean
)

/** Conservative lookup planner over sidecar indexes.
  *
  * Correctness contract: every candidate set is a superset of the rows that can satisfy the
  * predicate. A file without usable, complete index coverage is returned as a `fallback` candidate
  * (never dropped). Unknown/null/NaN/truncated statistics keep their block. The result never claims
  * exactness for deleted rows: Iceberg delete files still apply at read time.
  */
object LookupPlanner {

  def plan(
      expr: LookupExpr,
      files: Vector[LookupFile],
      requestedFields: Vector[FieldId] = Vector.empty,
      maxBlocks: Option[Int] = None,
      maxBytes: Option[Long] = None
  ): LookupResult = {
    val orderedFiles = files.sortBy(_.fileId.value)
    val candidates = Vector.newBuilder[FileCandidate]
    var indexedFiles = 0
    var fallbackFiles = 0
    var prunedFiles = 0
    var truncated = false

    var usedBlocks = 0
    var usedBytes = 0L
    var stopped = false

    orderedFiles.foreach { file =>
      if (!stopped) {
        val evaluated = evaluate(expr, file)
        evaluated match {
          case None =>
            // No usable/indexed evaluation: return the whole file as fallback.
            fallbackFiles += 1
            val recordRows = file.recordCount
            val candidate = FileCandidate(
              fileId = file.fileId,
              fileSizeBytes = file.sizeBytes,
              fallback = true,
              rowRanges =
                recordRows.map(count => Vector(RowRange(0L, count))).getOrElse(Vector.empty),
              byteRanges = Vector.empty,
              estimatedRows = recordRows.getOrElse(0L)
            )
            val fitsBlocks = maxBlocks.forall(limit => usedBlocks + 1 <= limit)
            val fitsBytes = maxBytes.forall(limit => usedBytes + file.sizeBytes <= limit)
            if (!fitsBlocks || !fitsBytes) {
              truncated = true
              stopped = true
            } else {
              usedBlocks += 1
              usedBytes += file.sizeBytes
              candidates += candidate
            }
          case Some(intervals) =>
            indexedFiles += 1
            if (intervals.isEmpty) {
              prunedFiles += 1
            } else {
              val byteSpans = byteSpansFor(file, expr, requestedFields, intervals)
              val candidate = FileCandidate(
                fileId = file.fileId,
                fileSizeBytes = file.sizeBytes,
                fallback = false,
                rowRanges = intervals,
                byteRanges = byteSpans,
                estimatedRows = intervals.map(_.rowCount).sum
              )
              val addedBlocks = intervals.size
              val addedBytes = byteSpans.map(_.length).sum
              val fitsBlocks = maxBlocks.forall(limit => usedBlocks + addedBlocks <= limit)
              val fitsBytes = maxBytes.forall(limit => usedBytes + addedBytes <= limit)
              if (!fitsBlocks || !fitsBytes) {
                // Partial response: report that the result is truncated; clients must not treat
                // missing files as absent.
                truncated = true
                stopped = true
                if (usedBlocks == 0 && usedBytes == 0L) {
                  // Nothing fit; still return an explicitly truncated empty result.
                }
              } else {
                usedBlocks += addedBlocks
                usedBytes += addedBytes
                candidates += candidate
              }
            }
        }
      }
    }

    LookupResult(
      coverage = LookupCoverage(
        totalFiles = orderedFiles.size,
        indexedFiles = indexedFiles,
        fallbackFiles = fallbackFiles,
        prunedFiles = prunedFiles
      ),
      candidates = candidates.result(),
      truncated = truncated
    )
  }

  /** `None` means the expression cannot be evaluated from this file's indexes; `Some(empty)` means
    * indexes prove no rows can match; `Some(intervals)` is the conservative candidate set.
    */
  private def evaluate(expr: LookupExpr, file: LookupFile): Option[Vector[RowRange]] = expr match {
    case LookupExpr.Cmp(comparison) =>
      rangesOf(file, comparison.fieldId).map { ranges =>
        val bloom = usableBloom(file, comparison.fieldId, ranges)
        val kept = Vector.newBuilder[RowRange]
        ranges.blocks.zipWithIndex.foreach { case (bounds, index) =>
          val rangeMatches =
            PredicateOps.intervalMayMatch(comparison, bounds.lower, bounds.upper, bounds.allNull)
          val bloomMatches = (comparison.op, bloom) match {
            case (ComparisonOp.Eq, Some(payload)) =>
              payload.blocks.lift(index) match {
                case Some(block) =>
                  BloomFilter.mayContain(
                    payload.params,
                    block.bits,
                    payload.valueKind,
                    comparison.literalValue
                  )
                case None => true
              }
            case _ => true
          }
          if (rangeMatches && bloomMatches) {
            kept += RowRange(bounds.row.rowStart, bounds.row.rowCount)
          }
        }
        mergeAdjacent(kept.result())
      }
    case LookupExpr.In(fieldId, literals) =>
      if (literals.isEmpty) None
      else
        rangesOf(file, fieldId).map { ranges =>
          val bloom = usableBloom(file, fieldId, ranges)
          val kept = Vector.newBuilder[RowRange]
          ranges.blocks.zipWithIndex.foreach { case (bounds, index) =>
            val bloomBlock = bloom.flatMap(_.blocks.lift(index))
            val matches = !bounds.allNull && literals.exists { literal =>
              val comparison = Comparison(fieldId, ComparisonOp.Eq, literal)
              val rangeMatches =
                PredicateOps.intervalMayMatch(comparison, bounds.lower, bounds.upper, false)
              val bloomMatches = (bloom, bloomBlock) match {
                case (Some(payload), Some(block)) =>
                  BloomFilter.mayContain(
                    payload.params,
                    block.bits,
                    payload.valueKind,
                    comparison.literalValue
                  )
                case _ => true
              }
              rangeMatches && bloomMatches
            }
            if (matches) kept += RowRange(bounds.row.rowStart, bounds.row.rowCount)
          }
          mergeAdjacent(kept.result())
        }
    case LookupExpr.And(terms) =>
      if (terms.isEmpty) {
        file.recordCount.map(count => Vector(RowRange(0L, count)))
      } else {
        var accumulated: Option[Vector[RowRange]] = None
        var sawKnown = false
        terms.foreach { term =>
          evaluate(term, file) match {
            case Some(intervals) =>
              sawKnown = true
              accumulated = accumulated match {
                case None        => Some(intervals)
                case Some(value) => Some(intersect(value, intervals))
              }
            case None => () // an unindexed conjunct cannot prune on its own
          }
        }
        if (!sawKnown) None else accumulated
      }
    case LookupExpr.Or(terms) =>
      if (terms.isEmpty) None
      else {
        val evaluated = terms.map(term => evaluate(term, file))
        if (evaluated.exists(_.isEmpty)) None
        else Some(union(evaluated.flatten.flatten))
      }
  }

  private def rangesOf(file: LookupFile, fieldId: FieldId): Option[RangeBlocksPayload] =
    file.indexes
      .get(fieldId)
      .flatMap(_.ranges)
      .filter(_.complete)

  /** Bloom payload usable only when its block grid aligns with the range-block grid. */
  private def usableBloom(
      file: LookupFile,
      fieldId: FieldId,
      ranges: RangeBlocksPayload
  ): Option[BloomPayload] =
    file.indexes.get(fieldId).flatMap(_.bloom).filter { bloom =>
      bloom.complete &&
      bloom.rowCount == ranges.rowCount &&
      bloom.blocks.length == ranges.blocks.length &&
      bloom.blocks.zip(ranges.blocks).forall { case (b, r) => b.row == r.row }
    }

  private def byteSpansFor(
      file: LookupFile,
      expr: LookupExpr,
      requestedFields: Vector[FieldId],
      intervals: Vector[RowRange]
  ): Vector[ByteSpan] = {
    val fields = (LookupExpr.fields(expr) ++ requestedFields).distinct.sortBy(_.value)
    val spans = Vector.newBuilder[ByteSpan]
    fields.foreach { fieldId =>
      file.indexes.get(fieldId).flatMap(_.xray).filter(_.complete).foreach { xray =>
        xray.blocks.foreach { block =>
          val blockEnd = block.row.rowEnd
          val intersects = intervals
            .exists(range => range.startRow < blockEnd && range.endRow > block.row.rowStart)
          if (intersects) {
            block.ranges.foreach(range => spans += ByteSpan(range.offset, range.length))
          }
        }
      }
    }
    spans
      .result()
      .distinct
      .sortBy(span => (span.offset, span.length))
  }

  private def mergeAdjacent(ranges: Vector[RowRange]): Vector[RowRange] =
    if (ranges.isEmpty) ranges
    else {
      val sorted = ranges.sortBy(_.startRow)
      val merged = Vector.newBuilder[RowRange]
      var current = sorted.head
      sorted.tail.foreach { range =>
        if (range.startRow <= current.endRow) {
          val end = math.max(current.endRow, range.endRow)
          current = RowRange(current.startRow, end - current.startRow)
        } else {
          merged += current
          current = range
        }
      }
      merged += current
      merged.result()
    }

  private def intersect(left: Vector[RowRange], right: Vector[RowRange]): Vector[RowRange] = {
    val result = Vector.newBuilder[RowRange]
    var i = 0
    var j = 0
    while (i < left.length && j < right.length) {
      val start = math.max(left(i).startRow, right(j).startRow)
      val end = math.min(left(i).endRow, right(j).endRow)
      if (start < end) result += RowRange(start, end - start)
      if (left(i).endRow < right(j).endRow) i += 1 else j += 1
    }
    mergeAdjacent(result.result())
  }

  private def union(ranges: Vector[RowRange]): Vector[RowRange] = mergeAdjacent(ranges)
}
