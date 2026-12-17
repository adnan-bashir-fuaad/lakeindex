// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.metadata.scan

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.metadata.persistence.FileKey
import lakeindex.model.FileContent

final class ScanDiffSpec extends AnyFunSuite {

  private def data(path: String): FileKey = FileKey(path, FileContent.Data)
  private def position(path: String): FileKey = FileKey(path, FileContent.PositionDelete)

  test("identical memberships produce an empty diff") {
    val membership = Vector(data("a"), data("b"))
    assert(ScanDiff.between(membership, membership).isEmpty)
  }

  test("added files are reported in deterministic order") {
    val diff = ScanDiff.between(Vector(data("a")), Vector(data("a"), data("c"), data("b")))
    assert(diff.added == Vector(data("b"), data("c")))
    assert(diff.removed.isEmpty)
  }

  test("removed files are reported separately") {
    val diff = ScanDiff.between(Vector(data("a"), data("b")), Vector(data("b")))
    assert(diff.removed == Vector(data("a")))
    assert(diff.added.isEmpty)
  }

  test("a content-type change is one removal and one addition") {
    val diff = ScanDiff.between(Vector(data("f")), Vector(position("f")))
    assert(diff.removed == Vector(data("f")))
    assert(diff.added == Vector(position("f")))
  }

  test("duplicate inputs do not distort the diff") {
    val diff = ScanDiff.between(Vector(data("a"), data("a")), Vector(data("a")))
    assert(diff.isEmpty)
  }

  test("an oversized insertion is a pure addition") {
    val previous = Vector(data("keep"))
    val current = Vector(data("keep")) ++ (1 to 10).map(i => data(s"new-$i"))
    val diff = ScanDiff.between(previous, current)
    assert(diff.added.size == 10)
    assert(diff.removed.isEmpty)
  }
}
