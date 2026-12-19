// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.controlplane

import java.nio.file.Paths

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.catalog.TableRef

final class MaintenanceCommandSpec extends AnyFunSuite {

  test("maintenance rewrite parses the table, sort column, policy and confirm flags") {
    val parsed = MaintenanceCommand.parseRewrite(
      List(
        "--table",
        "ns.tbl",
        "--sort-column",
        "l_shipdate",
        "--target-file-size-bytes",
        "1024",
        "--policy",
        "policy.limited.yaml",
        "--confirm"
      )
    )
    assert(
      parsed == Right(
        MaintenanceCommand.RewriteOptions(
          catalog = "polaris",
          table = TableRef("ns", "tbl"),
          sortColumn = "l_shipdate",
          targetFileSizeBytes = Some(1024L),
          policy = Paths.get("policy.limited.yaml"),
          confirm = true
        )
      )
    )
  }

  test("maintenance rewrite defaults to dry-run and validates required arguments") {
    val parsed =
      MaintenanceCommand.parseRewrite(List("--table", "ns.tbl", "--sort-column", "col"))
    assert(parsed.exists(options => !options.confirm && options.targetFileSizeBytes.isEmpty))

    assert(MaintenanceCommand.parseRewrite(List("--table", "ns.tbl")).isLeft)
    assert(MaintenanceCommand.parseRewrite(List("--sort-column", "col")).isLeft)
    assert(
      MaintenanceCommand
        .parseRewrite(
          List("--table", "ns.tbl", "--sort-column", "col", "--target-file-size-bytes", "0")
        )
        .isLeft
    )
    assert(
      MaintenanceCommand
        .parseRewrite(List("--table", "ns.tbl", "--sort-column", "col", "extra"))
        .isLeft
    )
  }
}
