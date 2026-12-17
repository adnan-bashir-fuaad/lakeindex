// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.bench

import scala.util.control.NonFatal

/** Power source at one point in time. `label` is the raw `pmset -g batt` headline. */
final case class PowerState(label: Option[String], onBattery: Boolean)

/** Thermal state at one point in time. `label` is the normalized `pmset -g therm` text. */
final case class ThermalState(label: Option[String], warning: Boolean)

final case class HostState(power: PowerState, thermal: ThermalState) {
  def suspect: Boolean = power.onBattery || thermal.warning
}

/** Parsing and capture for the AC-power / thermal discipline of ARCHITECTURE §11.4.
  *
  * `pmset` output is recorded raw so the report carries exactly what the host said; the suspect
  * rule only fires on a battery source or a positive thermal-warning marker. Unreadable output is
  * `unavailable`, never treated as clean-and-measured or as a warning by guess.
  */
object PowerThermal {

  private val Trim = "\\s+"

  def parsePower(output: String): PowerState = {
    val line = output.linesIterator.map(_.trim).find(_.nonEmpty)
    line match {
      case None       => PowerState(None, onBattery = false)
      case Some(text) => PowerState(Some(text), onBattery = text.contains("Battery Power"))
    }
  }

  def parseThermal(output: String): ThermalState = {
    val collapsed = output.linesIterator
      .map(_.trim)
      .filter(_.nonEmpty)
      .mkString("; ")
    val normalized = collapsed.replaceAll(Trim, " ").trim
    if (normalized.isEmpty) ThermalState(None, warning = false)
    else ThermalState(Some(normalized), warning = thermalWarning(normalized))
  }

  /** Conservative marker check. Every known macOS `pmset -g therm` shape is handled explicitly; an
    * unrecognized shape is recorded verbatim and does not raise the flag.
    */
  private[bench] def thermalWarning(normalized: String): Boolean = {
    val lower = normalized.toLowerCase
    val explicitLevel =
      """(?i)thermal warning level:\s*(\d+)""".r.findFirstMatchIn(normalized).map(_.group(1))
    val speedLimit =
      """(?i)cpu_speed_limit\s*[:=]\s*(\d+)""".r.findFirstMatchIn(normalized).map(_.group(1))
    explicitLevel match {
      case Some(level) => level.toIntOption.exists(_ > 0)
      case None =>
        speedLimit match {
          case Some(limit) => limit.toIntOption.exists(_ < 100)
          case None =>
            if (lower.contains("no thermal warning level has been recorded")) false
            else if (lower.contains("thermal warning level has been recorded")) true
            else if (lower.contains("throttled") || lower.contains("throttling")) true
            else false
        }
    }
  }

  /** Run `pmset` for the current state. Missing `pmset` or a non-zero exit yields unavailable. */
  def capture(): HostState = {
    val power = parsePower(run(Seq("pmset", "-g", "batt")))
    val thermal = parseThermal(run(Seq("pmset", "-g", "therm")))
    HostState(power, thermal)
  }

  private def run(command: Seq[String]): String =
    try {
      val process = new ProcessBuilder(command: _*).redirectErrorStream(true).start()
      try {
        val output =
          new String(process.getInputStream.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8)
        val finished = process.waitFor(5, java.util.concurrent.TimeUnit.SECONDS)
        if (finished && process.exitValue() == 0) output else ""
      } finally process.destroyForcibly()
    } catch {
      case NonFatal(_) => ""
    }
}
