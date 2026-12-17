// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.bench

import org.scalatest.funsuite.AnyFunSuite

final class PowerThermalSpec extends AnyFunSuite {

  test("AC power is recorded verbatim and is not suspect") {
    val state = PowerThermal.parsePower(
      "Now drawing from 'AC Power'\n -InternalBattery-0 (id=123) 100%; charged; 0:00 remaining present: true"
    )
    assert(state.label == Some("Now drawing from 'AC Power'"))
    assert(!state.onBattery)
    assert(!HostState(state, ThermalState(None, warning = false)).suspect)
  }

  test("battery power raises the suspect flag") {
    val state = PowerThermal.parsePower(
      "Now drawing from 'Battery Power'\n -InternalBattery-0 72%; discharging"
    )
    assert(state.label.exists(_.contains("Battery Power")))
    assert(state.onBattery)
    assert(HostState(state, ThermalState(None, warning = false)).suspect)
  }

  test("empty or unrecognized power output is unavailable, not a battery claim") {
    val empty = PowerThermal.parsePower("")
    assert(empty.label.isEmpty)
    assert(!empty.onBattery)
    val garbage = PowerThermal.parsePower("pmset: something unexpected")
    assert(garbage.label == Some("pmset: something unexpected"))
    assert(!garbage.onBattery)
  }

  test("a clean thermal report is recorded and not flagged") {
    val state = PowerThermal.parseThermal(
      "Note: No thermal warning level has been recorded\nNote: No performance warning level has been recorded"
    )
    assert(!state.warning)
    assert(state.label.exists(_.contains("No thermal warning level has been recorded")))
    assert(state.label.exists(_.contains("; ")))
  }

  test("thermal warning markers raise the suspect flag") {
    assert(PowerThermal.parseThermal("Thermal Warning Level: 2").warning)
    assert(PowerThermal.parseThermal("CPU_Speed_Limit: 80").warning)
    assert(PowerThermal.parseThermal("system is throttled").warning)
    assert(PowerThermal.parseThermal("thermal warning level has been recorded").warning)
  }

  test("zero thermal levels and full speed are not warnings") {
    assert(!PowerThermal.parseThermal("Thermal Warning Level: 0").warning)
    assert(!PowerThermal.parseThermal("CPU_Speed_Limit: 100").warning)
  }

  test("empty thermal output is unavailable and not a warning") {
    val state = PowerThermal.parseThermal("   \n")
    assert(state.label.isEmpty)
    assert(!state.warning)
  }
}
