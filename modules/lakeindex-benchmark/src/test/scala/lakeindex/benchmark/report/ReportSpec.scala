// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.report

import java.nio.charset.StandardCharsets

import org.scalatest.funsuite.AnyFunSuite

final class ReportSpec extends AnyFunSuite {

  private def golden(name: String): String = {
    val stream = getClass.getResourceAsStream(s"/reports/$name")
    assert(stream != null, s"missing golden resource /reports/$name")
    try new String(stream.readAllBytes(), StandardCharsets.UTF_8)
    finally stream.close()
  }

  test("full report matches the JSON golden file") {
    assert(JsonReportWriter.write(ReportFixtures.full) == golden("full.json"))
  }

  test("full report matches the CSV golden file") {
    assert(CsvReportWriter.write(ReportFixtures.full) == golden("full.csv"))
  }

  test("full report matches the Markdown golden file") {
    assert(MarkdownReportWriter.write(ReportFixtures.full) == golden("full.md"))
  }

  test("partial report matches the JSON golden file") {
    assert(JsonReportWriter.write(ReportFixtures.partial) == golden("partial.json"))
  }

  test("partial report matches the CSV golden file") {
    assert(CsvReportWriter.write(ReportFixtures.partial) == golden("partial.csv"))
  }

  test("partial report matches the Markdown golden file") {
    assert(MarkdownReportWriter.write(ReportFixtures.partial) == golden("partial.md"))
  }

  test("unavailable metrics are explicit in every format") {
    val json = JsonReportWriter.write(ReportFixtures.partial)
    val csv = CsvReportWriter.write(ReportFixtures.partial)
    val markdown = MarkdownReportWriter.write(ReportFixtures.partial)

    assert(json.contains("\"status\": \"unavailable\""))
    assert(csv.contains(",unavailable,"))
    assert(markdown.contains("unavailable ("))
  }
}
