// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.Files

import sbt._
import sbt.librarymanagement.UpdateReport

/** Phase L (D49): dependency license rows taken from sbt's own update report.
  *
  * The maintained plugin `com.github.sbt:sbt-license-report:1.5.0` was evaluated at Gate L1 and
  * rejected: its Ivy re-resolution fails on `netty-codec-native-quic`, whose POM declares
  * `<packaging>${packaging.type}</packaging>` (Ivy builds the artifact URL
  * `...netty-codec-native-quic-4.2.7.Final.${packaging.type}` and throws URISyntaxException). This
  * task reads the same POM-declared license metadata directly from the coursier-backed update
  * report instead: no extra resolution, no extra plugin, no network beyond the build.
  */
object LicenseReport {

  final case class Row(
      organization: String,
      name: String,
      revision: String,
      licenses: Vector[String],
      licenseUrls: Vector[String],
      homepage: String
  )

  def rowsFrom(report: UpdateReport): Vector[Row] =
    report.configurations
      .flatMap(_.modules)
      .filterNot(_.evicted)
      .map { module =>
        Row(
          organization = module.module.organization,
          name = module.module.name,
          revision = module.module.revision,
          licenses = module.licenses.map(_._1).distinct.sorted.toVector,
          licenseUrls = module.licenses.flatMap(_._2).distinct.sorted.toVector,
          homepage = module.homepage.getOrElse("")
        )
      }
      .toVector

  /** Distinct rows by (organization, name, revision); licenses are unioned across projects. */
  def merge(rows: Seq[Row]): Vector[Row] =
    rows
      .groupBy(r => (r.organization, r.name, r.revision))
      .toVector
      .sortBy { case ((org, name, rev), _) => (org, name, rev) }
      .map { case ((org, name, rev), rs) =>
        Row(
          organization = org,
          name = name,
          revision = rev,
          licenses = rs.flatMap(_.licenses).distinct.sorted.toVector,
          licenseUrls = rs.flatMap(_.licenseUrls).distinct.sorted.toVector,
          homepage = rs.map(_.homepage).find(_.nonEmpty).getOrElse("")
        )
      }

  private def csvField(value: String): String =
    if (value.exists(c => c == ',' || c == '"' || c == '\n'))
      "\"" + value.replace("\"", "\"\"") + "\""
    else value

  /** Writes the merged CSV; returns the file. Deterministic byte-for-byte for the same graph. */
  def write(file: File, rows: Vector[Row]): File = {
    val header = "organization,name,revision,licenses,license_urls,homepage"
    val lines = rows.map { row =>
      Seq(
        row.organization,
        row.name,
        row.revision,
        row.licenses.mkString("; "),
        row.licenseUrls.mkString("; "),
        row.homepage
      ).map(csvField).mkString(",")
    }
    IO.createDirectory(file.getParentFile)
    Files.write(
      file.toPath,
      (header +: lines).mkString("\n").concat("\n").getBytes(StandardCharsets.UTF_8)
    )
    file
  }
}
