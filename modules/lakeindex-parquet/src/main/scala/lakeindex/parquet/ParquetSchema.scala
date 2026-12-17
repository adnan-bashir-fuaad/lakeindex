// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.parquet

import scala.collection.mutable

import org.apache.parquet.format.{FieldRepetitionType, LogicalType, SchemaElement}

import lakeindex.model.FieldId

/** One leaf column as declared by the Parquet schema.
  *
  * `fieldId` is the Parquet `field_id`, which Iceberg writers populate from the Iceberg schema. A
  * missing or non-positive ID is `None`; such a column is reported as unmapped rather than guessed
  * from its name.
  */
final case class SchemaLeaf(
    path: Vector[String],
    fieldId: Option[FieldId],
    physicalType: String,
    typeLength: Option[Int],
    convertedType: Option[String],
    logicalType: Option[String],
    logicalTypeSigned: Option[Boolean],
    repetition: Option[String],
    maxDefinitionLevel: Int,
    maxRepetitionLevel: Int,
    precision: Option[Int],
    scale: Option[Int]
)

object ParquetSchema {

  /** Rebuild the leaf columns and their paths from the footer's depth-first schema list.
    *
    * The first element is the root group. Groups contribute their names to descendant paths but are
    * not columns themselves. Any structural inconsistency is a hard failure: guessing a path would
    * make field-ID mapping unsafe.
    */
  def leaves(elements: java.util.List[SchemaElement]): Either[String, Vector[SchemaLeaf]] = {
    if (elements == null || elements.isEmpty) Left("schema is absent or empty")
    else {
      val root = elements.get(0)
      if (!root.isSetName) Left("root schema element has no name")
      else if (!root.isSetNum_children) Left("root schema element has no child count")
      else if (root.getNum_children <= 0) Left("root schema element declares no fields")
      else {
        val builder = Vector.newBuilder[SchemaLeaf]
        val parsed = parseChildren(
          elements = elements,
          startIndex = 1,
          childCount = root.getNum_children,
          parentPath = Vector.empty,
          definitionLevel = 0,
          repetitionLevel = 0,
          builder = builder
        )

        parsed.flatMap { nextIndex =>
          if (nextIndex != elements.size) {
            Left(s"schema has ${elements.size - nextIndex} trailing elements after the root group")
          } else {
            val leaves = builder.result()
            val paths = leaves.map(_.path)
            if (paths.distinct.size != paths.size) Left("schema declares a duplicate leaf path")
            else Right(leaves)
          }
        }
      }
    }
  }

  private def parseChildren(
      elements: java.util.List[SchemaElement],
      startIndex: Int,
      childCount: Int,
      parentPath: Vector[String],
      definitionLevel: Int,
      repetitionLevel: Int,
      builder: mutable.Builder[SchemaLeaf, Vector[SchemaLeaf]]
  ): Either[String, Int] = {
    var index = startIndex
    var remaining = childCount
    while (remaining > 0) {
      parseField(elements, index, parentPath, definitionLevel, repetitionLevel, builder) match {
        case Left(error) => return Left(error)
        case Right(next) =>
          index = next
          remaining -= 1
      }
    }
    Right(index)
  }

  private def parseField(
      elements: java.util.List[SchemaElement],
      index: Int,
      parentPath: Vector[String],
      definitionLevel: Int,
      repetitionLevel: Int,
      builder: mutable.Builder[SchemaLeaf, Vector[SchemaLeaf]]
  ): Either[String, Int] = {
    if (index >= elements.size) Left("schema ended before all declared children were read")
    else {
      val element = elements.get(index)
      if (!element.isSetName) Left(s"schema element $index has no name")
      else {
        val name = element.getName
        val path = parentPath :+ name
        val repetition = if (element.isSetRepetition_type) {
          Some(element.getRepetition_type.name())
        } else None
        val (childDefinitionLevel, childRepetitionLevel) =
          levels(
            element.getRepetition_type,
            element.isSetRepetition_type,
            definitionLevel,
            repetitionLevel
          )

        if (element.isSetType) {
          if (element.isSetNum_children && element.getNum_children > 0) {
            Left(s"leaf column '${path.mkString(".")}' declares children")
          } else if (element.getType == null) {
            Left(s"leaf column '${path.mkString(".")}' has no physical type")
          } else {
            builder += SchemaLeaf(
              path = path,
              fieldId = fieldIdOf(element),
              physicalType = element.getType.name(),
              typeLength = if (element.isSetType_length) Some(element.getType_length) else None,
              convertedType = if (element.isSetConverted_type) {
                Some(element.getConverted_type.name())
              } else None,
              logicalType = logicalTypeName(element),
              logicalTypeSigned = logicalTypeSigned(element),
              repetition = repetition,
              maxDefinitionLevel = childDefinitionLevel,
              maxRepetitionLevel = childRepetitionLevel,
              precision = if (element.isSetPrecision) Some(element.getPrecision) else None,
              scale = if (element.isSetScale) Some(element.getScale) else None
            )
            Right(index + 1)
          }
        } else if (!element.isSetNum_children || element.getNum_children <= 0) {
          Left(s"group '${path.mkString(".")}' has no type and no children")
        } else {
          parseChildren(
            elements = elements,
            startIndex = index + 1,
            childCount = element.getNum_children,
            parentPath = path,
            definitionLevel = childDefinitionLevel,
            repetitionLevel = childRepetitionLevel,
            builder = builder
          )
        }
      }
    }
  }

  private def levels(
      repetitionType: FieldRepetitionType,
      repetitionSet: Boolean,
      definitionLevel: Int,
      repetitionLevel: Int
  ): (Int, Int) =
    if (!repetitionSet || repetitionType == null) (definitionLevel, repetitionLevel)
    else
      repetitionType match {
        case FieldRepetitionType.REQUIRED => (definitionLevel, repetitionLevel)
        case FieldRepetitionType.OPTIONAL => (definitionLevel + 1, repetitionLevel)
        case FieldRepetitionType.REPEATED => (definitionLevel + 1, repetitionLevel + 1)
      }

  private def fieldIdOf(element: SchemaElement): Option[FieldId] =
    if (element.isSetField_id && element.getField_id > 0) Some(FieldId(element.getField_id))
    else None

  private def logicalTypeName(element: SchemaElement): Option[String] =
    if (!element.isSetLogicalType) None
    else {
      val logicalType: LogicalType = element.getLogicalType
      if (logicalType == null || !logicalType.isSet) None
      else Option(logicalType.getSetField).map(_.name())
    }

  /** Signedness is only meaningful for the INTEGER logical type; absent means "not stated". */
  private def logicalTypeSigned(element: SchemaElement): Option[Boolean] =
    if (!element.isSetLogicalType) None
    else {
      val logicalType: LogicalType = element.getLogicalType
      if (logicalType != null && logicalType.isSetINTEGER) {
        Option(logicalType.getINTEGER).map(_.isIsSigned)
      } else None
    }

}
