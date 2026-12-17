// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.maintenance

/** Physical rewrite strategy selected by a maintenance plan.
  *
  * `Sort` applies the plan's sort field through Iceberg's sort rewrite action; `BinPack` only
  * compacts fragments to the target file size. Both use Iceberg's `RewriteDataFiles` action and the
  * plan's `targetFileSizeBytes`; neither edits table metadata directly.
  */
sealed trait RewriteMode extends Product with Serializable {
  def name: String
}

object RewriteMode {

  case object Sort extends RewriteMode {
    override val name: String = "sort"
  }

  case object BinPack extends RewriteMode {
    override val name: String = "bin-pack"
  }

  def fromString(value: String): Either[String, RewriteMode] =
    value.trim.toLowerCase match {
      case "sort"                 => Right(Sort)
      case "bin-pack" | "binpack" => Right(BinPack)
      case other                  => Left(s"unsupported rewrite mode '$other'")
    }
}
