// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.research

import java.nio.file.Files

import org.scalatest.funsuite.AnyFunSuite

import lakeindex.research.pilot.WideTableSensitivityMain

final class WideTableSensitivitySpec extends AnyFunSuite {

  test(
    "wide-table fixture keeps point candidates conservative and exposes xray projection pruning"
  ) {
    val config = WideTableSensitivityMain.Config(
      rows = 128,
      payloadColumns = 12,
      rowsPerGroup = 128,
      rowsPerPage = 16,
      repeats = 3,
      out = None
    )
    val (lines, allCorrect, dir) = WideTableSensitivityMain.run(config)
    try {
      assert(allCorrect)
      val values = lines
        .drop(1)
        .map(_.split(",", 3))
        .map(parts => ((parts(0), parts(1)), parts(2)))
        .toMap
      assert(values(("build", "rows")) == "128")
      assert(values(("build", "columns")) == "13")
      assert(values(("summary", "all_no_false_negatives")) == "true")
      assert(values(("probe", "point-narrow-key_candidate_rows")) == "16")
      assert(values(("probe", "point-wide-all_candidate_rows")) == "16")
      val narrowBytes = values(("probe", "point-narrow-key_candidate_bytes")).toLong
      val wideBytes = values(("probe", "point-wide-all_candidate_bytes")).toLong
      val fileBytes = values(("build", "file_bytes")).toLong
      assert(narrowBytes > 0L)
      assert(wideBytes > narrowBytes)
      assert(wideBytes < fileBytes)
      assert(values(("probe", "point-wide-all_no_false_negatives")) == "true")
      assert(values(("probe", "range-wide-all_no_false_negatives")) == "true")
    } finally {
      Files.walk(dir).sorted(java.util.Comparator.reverseOrder()).forEach(Files.delete)
    }
  }
}
