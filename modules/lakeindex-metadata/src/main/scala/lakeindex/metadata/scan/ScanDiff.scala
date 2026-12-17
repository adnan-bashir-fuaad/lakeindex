// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.metadata.scan

import lakeindex.metadata.persistence.FileKey
import lakeindex.model.FileContent

/** Difference between two snapshot memberships, by file path and content type.
  *
  * Pure and order-independent: the same inputs always yield the same sorted output, so an
  * incremental scan and a full rescan are directly comparable.
  */
final case class ScanDiff(added: Vector[FileKey], removed: Vector[FileKey]) {
  def isEmpty: Boolean = added.isEmpty && removed.isEmpty
}

object ScanDiff {

  /** Compare a previous membership with the current one.
    *
    * A path present on both sides with a different content type yields one removal and one
    * addition: treating it as unchanged would hide a semantic change.
    */
  def between(previous: Vector[FileKey], current: Vector[FileKey]): ScanDiff = {
    val before = previous.toSet
    val after = current.toSet
    ScanDiff(
      added = (after -- before).toVector.sorted(ordering),
      removed = (before -- after).toVector.sorted(ordering)
    )
  }

  private val ordering: Ordering[FileKey] =
    Ordering.by((key: FileKey) => (key.path, contentOrder(key.content)))

  def contentOrder(content: FileContent): Int =
    content match {
      case FileContent.Data           => 0
      case FileContent.PositionDelete => 1
      case FileContent.EqualityDelete => 2
    }
}
