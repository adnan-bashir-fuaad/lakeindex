// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.bench

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.catalog.{FieldInfo, SchemaInfo}
import lakeindex.model.{FieldId, SchemaId}

final class RewriteTargetsSpec extends AnyFunSuite {

  private val allowed = Vector("lineitem", "orders", "customer", "part")

  private val target = RewriteTarget("lineitem", "l_shipdate", FieldId(11))

  private val schema = SchemaInfo(
    schemaId = SchemaId(0),
    fields = Vector(
      FieldInfo(FieldId(1), "l_orderkey", "long", optional = false),
      FieldInfo(FieldId(11), "l_shipdate", "date", optional = false),
      FieldInfo(FieldId(12), "l_commitdate", "date", optional = false)
    )
  )

  test("plan actions map to rewrite targets in plan order") {
    val targets = Vector(target, RewriteTarget("orders", "o_orderdate", FieldId(5)))
    assert(RewriteTargets.fromTargets(targets, allowed) == Right(targets))
  }

  test("an action for a table outside the copied variant fails closed") {
    val error = RewriteTargets.fromTargets(
      Vector(target, RewriteTarget("partsupp", "ps_partkey", FieldId(1))),
      allowed
    )
    assert(error == Left(RewriteTargetError.TableOutsideScope("partsupp", allowed)))
  }

  test("duplicate actions for one table fail closed") {
    val error = RewriteTargets.fromTargets(
      Vector(target, RewriteTarget("lineitem", "l_commitdate", FieldId(12))),
      allowed
    )
    assert(error == Left(RewriteTargetError.DuplicateTable("lineitem")))
  }

  test("the sort field resolves by name in the variant schema and requires the same field ID") {
    assert(RewriteTargets.resolveField(target, schema) == Right(FieldId(11)))
  }

  test("a missing field, ambiguous name or mismatched field ID is rejected") {
    assert(
      RewriteTargets.resolveField(target.copy(fieldName = "l_missing"), schema) ==
        Left(RewriteTargetError.FieldNotFound("lineitem", "l_missing"))
    )

    val duplicateNames = schema.copy(fields =
      schema.fields :+ FieldInfo(FieldId(99), "l_shipdate", "date", optional = true)
    )
    assert(
      RewriteTargets.resolveField(target, duplicateNames) ==
        Left(RewriteTargetError.FieldAmbiguous("lineitem", "l_shipdate", 2))
    )

    assert(
      RewriteTargets.resolveField(target.copy(fieldId = FieldId(12)), schema) ==
        Left(RewriteTargetError.FieldIdMismatch("lineitem", "l_shipdate", FieldId(12), FieldId(11)))
    )
  }
}
