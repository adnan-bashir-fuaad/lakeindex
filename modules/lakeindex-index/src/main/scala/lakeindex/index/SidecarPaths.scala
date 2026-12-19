// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.index

import java.nio.charset.StandardCharsets
import java.security.MessageDigest

/** Deterministic object-store locations for LakeIndex sidecar artifacts.
  *
  * Sidecars live under a LakeIndex-owned prefix outside the Iceberg data/metadata namespace so
  * table orphan-file cleanup can never mistake them for table files. Every component is derived
  * from the artifact identity; no object-store listing is ever used to discover state.
  */
object SidecarPaths {

  /** Default LakeIndex prefix for a table location: `<scheme>://<authority>/_lakeindex/indices`.
    * Local paths fall back to `<tableLocation>/_lakeindex-indices`.
    */
  def defaultBasePrefix(tableLocation: String): String = {
    val trimmed = tableLocation.replaceAll("/+$", "")
    val schemeEnd = trimmed.indexOf("://")
    if (schemeEnd > 0) {
      val authorityEnd = trimmed.indexOf('/', schemeEnd + 3)
      val authority = if (authorityEnd < 0) trimmed else trimmed.substring(0, authorityEnd)
      s"$authority/_lakeindex/indices"
    } else s"$trimmed/_lakeindex-indices"
  }

  def resolveBasePrefix(tableLocation: String, overridePrefix: Option[String]): String =
    overridePrefix.filter(_.trim.nonEmpty).map(_.trim.replaceAll("/+$", "")).getOrElse {
      defaultBasePrefix(tableLocation)
    }

  def artifactPath(basePrefix: String, identity: IndexIdentity): String = {
    val base = basePrefix.replaceAll("/+$", "")
    val fileHash = sha256Hex(s"${identity.fileId.value}:${identity.fileSizeBytes}").take(32)
    s"$base/${identity.tableUuid.value}/${identity.indexType.name}/" +
      s"v${identity.formatVersion.value}/${fileHash}-f${identity.fieldId.value}" +
      s"-b${identity.builderVersion}.lix"
  }

  def sha256Hex(value: String): String =
    MessageDigest
      .getInstance("SHA-256")
      .digest(value.getBytes(StandardCharsets.UTF_8))
      .map(byte => f"${byte & 0xff}%02x")
      .mkString
}
