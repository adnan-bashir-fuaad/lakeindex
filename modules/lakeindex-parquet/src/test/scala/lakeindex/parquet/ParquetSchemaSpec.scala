// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.parquet

import java.util.{ArrayList => JArrayList}

import org.scalatest.funsuite.AnyFunSuite

import org.apache.parquet.format.{FieldRepetitionType, IntType, LogicalType, SchemaElement, Type}

import lakeindex.model.FieldId

final class ParquetSchemaSpec extends AnyFunSuite {

  private def element(
      name: String,
      repetition: Option[FieldRepetitionType] = None,
      physicalType: Option[Type] = None,
      children: Option[Int] = None,
      fieldId: Option[Int] = None
  ): SchemaElement = {
    val value = new SchemaElement()
    value.setName(name)
    repetition.foreach(value.setRepetition_type)
    physicalType.foreach(value.setType)
    children.foreach(value.setNum_children)
    fieldId.foreach(value.setField_id)
    value
  }

  private def schema(values: SchemaElement*): java.util.List[SchemaElement] = {
    val list = new JArrayList[SchemaElement]()
    values.foreach(list.add)
    list
  }

  test("an absent or empty schema is rejected") {
    assert(ParquetSchema.leaves(null).isLeft)
    assert(ParquetSchema.leaves(schema()).isLeft)
  }

  test("the root must be named and declare its children") {
    assert(ParquetSchema.leaves(schema(element(""))).isLeft)
    assert(ParquetSchema.leaves(schema(element("root"))).isLeft)
    assert(ParquetSchema.leaves(schema(element("root", children = Some(0)))).isLeft)
  }

  test("leaf paths, field IDs and levels are reconstructed") {
    val parsed = ParquetSchema.leaves(
      schema(
        element("root", children = Some(2)),
        element(
          "address",
          repetition = Some(FieldRepetitionType.OPTIONAL),
          children = Some(1),
          fieldId = Some(10)
        ),
        element(
          "zip",
          repetition = Some(FieldRepetitionType.OPTIONAL),
          physicalType = Some(Type.INT32),
          fieldId = Some(11)
        ),
        element(
          "id",
          repetition = Some(FieldRepetitionType.REQUIRED),
          physicalType = Some(Type.INT32),
          fieldId = Some(12)
        )
      )
    )

    val leaves = parsed.toOption.get
    assert(leaves.map(_.path) == Vector(Vector("address", "zip"), Vector("id")))
    assert(leaves.map(_.fieldId) == Vector(Some(FieldId(11)), Some(FieldId(12))))
    assert(leaves.head.maxDefinitionLevel == 2)
    assert(leaves(1).maxDefinitionLevel == 0)
  }

  test("non-positive field IDs are unmapped rather than guessed") {
    val parsed = ParquetSchema
      .leaves(
        schema(
          element("root", children = Some(2)),
          element(
            "zero",
            repetition = Some(FieldRepetitionType.OPTIONAL),
            physicalType = Some(Type.INT32),
            fieldId = Some(0)
          ),
          element(
            "negative",
            repetition = Some(FieldRepetitionType.OPTIONAL),
            physicalType = Some(Type.INT32),
            fieldId = Some(-7)
          )
        )
      )
      .toOption
      .get
    assert(parsed.map(_.fieldId) == Vector(None, None))
  }

  test("logical integer signedness is captured") {
    val unsigned = element(
      "unsigned",
      repetition = Some(FieldRepetitionType.OPTIONAL),
      physicalType = Some(Type.INT32),
      fieldId = Some(1)
    )
    unsigned.setLogicalType(LogicalType.INTEGER(new IntType(32, false)))
    val parsed = ParquetSchema
      .leaves(schema(element("root", children = Some(1)), unsigned))
      .toOption
      .get
    assert(parsed.head.logicalType.contains("INTEGER"))
    assert(parsed.head.logicalTypeSigned.contains(false))
  }

  test("structurally inconsistent schemas are rejected") {
    val leafWithChildren = schema(
      element("root", children = Some(1)),
      element(
        "leaf",
        repetition = Some(FieldRepetitionType.OPTIONAL),
        physicalType = Some(Type.INT32),
        children = Some(1)
      )
    )
    assert(ParquetSchema.leaves(leafWithChildren).isLeft)

    val groupWithoutChildren = schema(
      element("root", children = Some(1)),
      element("group", repetition = Some(FieldRepetitionType.OPTIONAL))
    )
    assert(ParquetSchema.leaves(groupWithoutChildren).isLeft)

    val trailing = schema(
      element("root", children = Some(1)),
      element(
        "leaf",
        repetition = Some(FieldRepetitionType.OPTIONAL),
        physicalType = Some(Type.INT32)
      ),
      element("extra", repetition = Some(FieldRepetitionType.OPTIONAL))
    )
    assert(ParquetSchema.leaves(trailing).isLeft)

    val duplicatePaths = schema(
      element("root", children = Some(2)),
      element(
        "same",
        repetition = Some(FieldRepetitionType.OPTIONAL),
        physicalType = Some(Type.INT32),
        fieldId = Some(1)
      ),
      element(
        "same",
        repetition = Some(FieldRepetitionType.OPTIONAL),
        physicalType = Some(Type.INT64),
        fieldId = Some(2)
      )
    )
    assert(ParquetSchema.leaves(duplicatePaths).isLeft)
  }
}
