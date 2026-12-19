// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.index

import java.nio.{ByteBuffer, ByteOrder}

import scala.language.existentials

import scala.jdk.CollectionConverters._

import org.apache.parquet.column.ColumnDescriptor
import org.apache.parquet.column.statistics._
import org.apache.parquet.filter2.compat.FilterCompat
import org.apache.parquet.filter2.predicate.{FilterApi, FilterPredicate}
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData
import org.apache.parquet.schema.{MessageType, PrimitiveType}
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName

import lakeindex.model.FieldId
import lakeindex.parquet.RangeValue

/** Resolves Iceberg field IDs against one file's own Parquet schema. Never resolves by name. */
final case class FileColumns(
    schema: MessageType,
    descriptors: Map[FieldId, ColumnDescriptor],
    leafTypes: Map[FieldId, PrimitiveType]
) {
  def descriptor(fieldId: FieldId): Option[ColumnDescriptor] = descriptors.get(fieldId)
  def leaf(fieldId: FieldId): Option[PrimitiveType] = leafTypes.get(fieldId)
}

object FileColumns {

  /** Field-ID → descriptor mapping from the footer schema; columns without a positive Parquet
    * `field_id` are simply unmapped (never matched by name).
    */
  def from(schema: MessageType): FileColumns = {
    val descriptors = scala.collection.mutable.Map.empty[FieldId, ColumnDescriptor]
    val leafTypes = scala.collection.mutable.Map.empty[FieldId, PrimitiveType]
    schema.getColumns.asScala.foreach { descriptor =>
      val leaf = schema.getType(descriptor.getPath: _*)
      Option(leaf.getId).foreach { id =>
        val fieldId = FieldId(id.intValue())
        descriptors.put(fieldId, descriptor)
        leafTypes.put(fieldId, leaf.asPrimitiveType())
      }
    }
    FileColumns(schema, descriptors.toMap, leafTypes.toMap)
  }
}

/** Conservative bounds for one chunk of one column (row-group footer statistics). */
final case class StatsBounds(allNull: Boolean, lower: Option[RangeValue], upper: Option[RangeValue])

object StatsBounds {
  val unknown: StatsBounds = StatsBounds(allNull = false, lower = None, upper = None)

  /** Bounds from parquet-mr typed footer statistics.
    *
    * Usable only when statistics exist, carry non-null values and decode to non-NaN bounds for a
    * numeric physical type. Binary bounds are never trusted here: parquet-mr exposes no exactness
    * flag through this API and binary bounds may be truncated (mirrors Phase 3 D18). Anything
    * unusable yields `unknown`, which never prunes.
    */
  def fromColumn(chunk: ColumnChunkMetaData, numValues: Long): StatsBounds = {
    val stats = chunk.getStatistics
    if (stats == null) unknown
    else if (stats.isNumNullsSet && stats.getNumNulls >= numValues)
      StatsBounds(allNull = true, None, None)
    else if (stats.isEmpty || !stats.hasNonNullValue) unknown
    else {
      val (lower, upper) = chunk.getPrimitiveType.getPrimitiveTypeName match {
        case PrimitiveTypeName.INT32 =>
          stats match {
            case s: IntStatistics =>
              (
                Some(RangeValue.SignedIntegral(s.getMin.toLong)),
                Some(RangeValue.SignedIntegral(s.getMax.toLong))
              )
            case _ => (None, None)
          }
        case PrimitiveTypeName.INT64 =>
          stats match {
            case s: LongStatistics =>
              (Some(RangeValue.SignedIntegral(s.getMin)), Some(RangeValue.SignedIntegral(s.getMax)))
            case _ => (None, None)
          }
        case PrimitiveTypeName.DOUBLE =>
          stats match {
            case s: DoubleStatistics =>
              val min = s.getMin
              val max = s.getMax
              if (min.isNaN || max.isNaN) (None, None)
              else (Some(RangeValue.Floating(min)), Some(RangeValue.Floating(max)))
            case _ => (None, None)
          }
        case PrimitiveTypeName.FLOAT =>
          stats match {
            case s: FloatStatistics =>
              val min = s.getMin
              val max = s.getMax
              if (min.isNaN || max.isNaN) (None, None)
              else
                (Some(RangeValue.Floating(min.toDouble)), Some(RangeValue.Floating(max.toDouble)))
            case _ => (None, None)
          }
        case PrimitiveTypeName.BOOLEAN =>
          stats match {
            case s: BooleanStatistics =>
              (
                Some(RangeValue.SignedIntegral(if (s.getMin) 1L else 0L)),
                Some(RangeValue.SignedIntegral(if (s.getMax) 1L else 0L))
              )
            case _ => (None, None)
          }
        case _ => (None, None)
      }
      StatsBounds(allNull = false, lower = lower, upper = upper)
    }
  }
}

/** Decodes raw min/max bytes (ColumnIndex entries) into a [[RangeValue]]. */
object BoundDecode {

  /** Little-endian numeric decoding for ColumnIndex values. Binary, boolean and unsupported
    * encodings return `None` (bounds unusable → no pruning). NaN bounds also return `None`.
    */
  def fromColumnIndex(bytes: ByteBuffer, physical: PrimitiveTypeName): Option[RangeValue] = {
    if (bytes == null) return None
    val buffer = bytes.duplicate().order(ByteOrder.LITTLE_ENDIAN)
    physical match {
      case PrimitiveTypeName.INT32 if buffer.remaining() == 4 =>
        Some(RangeValue.SignedIntegral(buffer.getInt.toLong))
      case PrimitiveTypeName.INT64 if buffer.remaining() == 8 =>
        Some(RangeValue.SignedIntegral(buffer.getLong))
      case PrimitiveTypeName.DOUBLE if buffer.remaining() == 8 =>
        val value = buffer.getDouble
        if (value.isNaN) None else Some(RangeValue.Floating(normalizeZero(value)))
      case PrimitiveTypeName.FLOAT if buffer.remaining() == 4 =>
        val value = buffer.getFloat
        if (value.isNaN) None else Some(RangeValue.Floating(normalizeZero(value.toDouble)))
      case _ => None
    }
  }

  private def normalizeZero(value: Double): Double = if (value == 0.0d) 0.0d else value
}

/** Translates the measurement driver predicate into parquet-mr's filter2 predicate (for
  * ColumnIndexFilter and RowRanges computation in the filtered reader path).
  */
object ParquetFilter {

  def from(predicate: Predicate, nameOf: FieldId => String): FilterPredicate = {
    val predicates = predicate.comparisons.map { comparison =>
      val name = nameOf(comparison.fieldId)
      comparison.literal match {
        case Literal.IntLit(value)     => intPredicate(name, comparison.op, value)
        case Literal.DateLit(value)    => intPredicate(name, comparison.op, value)
        case Literal.LongLit(value)    => longPredicate(name, comparison.op, value)
        case Literal.TimestampLit(mib) => longPredicate(name, comparison.op, mib)
        case Literal.DoubleLit(value)  => doublePredicate(name, comparison.op, value)
        case _: Literal.BytesLit =>
          throw new UnsupportedOperationException(
            "binary literals are not translated to the parquet-mr filter API"
          )
      }
    }
    predicates.reduceLeft((left, right) => FilterApi.and(left, right))
  }

  def compatFilter(predicate: Predicate, nameOf: FieldId => String): FilterCompat.Filter =
    FilterCompat.get(from(predicate, nameOf))

  private def intPredicate(name: String, op: ComparisonOp, value: Int): FilterPredicate = {
    val column = FilterApi.intColumn(name)
    val literal = java.lang.Integer.valueOf(value)
    op match {
      case ComparisonOp.Lt => FilterApi.lt(column, literal)
      case ComparisonOp.Le => FilterApi.ltEq(column, literal)
      case ComparisonOp.Gt => FilterApi.gt(column, literal)
      case ComparisonOp.Ge => FilterApi.gtEq(column, literal)
      case ComparisonOp.Eq => FilterApi.eq(column, literal)
    }
  }

  private def longPredicate(name: String, op: ComparisonOp, value: Long): FilterPredicate = {
    val column = FilterApi.longColumn(name)
    val literal = java.lang.Long.valueOf(value)
    op match {
      case ComparisonOp.Lt => FilterApi.lt(column, literal)
      case ComparisonOp.Le => FilterApi.ltEq(column, literal)
      case ComparisonOp.Gt => FilterApi.gt(column, literal)
      case ComparisonOp.Ge => FilterApi.gtEq(column, literal)
      case ComparisonOp.Eq => FilterApi.eq(column, literal)
    }
  }

  private def doublePredicate(name: String, op: ComparisonOp, value: Double): FilterPredicate = {
    val column = FilterApi.doubleColumn(name)
    val literal = java.lang.Double.valueOf(value)
    op match {
      case ComparisonOp.Lt => FilterApi.lt(column, literal)
      case ComparisonOp.Le => FilterApi.ltEq(column, literal)
      case ComparisonOp.Gt => FilterApi.gt(column, literal)
      case ComparisonOp.Ge => FilterApi.gtEq(column, literal)
      case ComparisonOp.Eq => FilterApi.eq(column, literal)
    }
  }
}
