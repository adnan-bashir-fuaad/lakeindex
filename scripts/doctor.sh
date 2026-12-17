#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0

# Preflight checks for the LakeIndex development machine (ARCHITECTURE §11.5).
# Phase 0a does not need containers; a missing runtime is a warning, not a failure.

set -u

pass_count=0
warn_count=0
fail_count=0

report() {
  local status="$1"
  local name="$2"
  local detail="$3"
  case "$status" in
    PASS) pass_count=$((pass_count + 1)) ;;
    WARN) warn_count=$((warn_count + 1)) ;;
    FAIL) fail_count=$((fail_count + 1)) ;;
  esac
  printf '[%s] %-22s %s\n' "$status" "$name" "$detail"
}

find_java() {
  if [ -n "${JAVA_HOME:-}" ] && [ -x "${JAVA_HOME}/bin/java" ]; then
    printf '%s\n' "${JAVA_HOME}/bin/java"
    return 0
  fi

  if [ -x /usr/libexec/java_home ]; then
    local mac_home
    mac_home=$(/usr/libexec/java_home -v 21 2>/dev/null || true)
    if [ -n "$mac_home" ] && [ -x "$mac_home/bin/java" ]; then
      printf '%s\n' "$mac_home/bin/java"
      return 0
    fi
  fi

  local launcher
  for launcher in cs coursier; do
    if command -v "$launcher" >/dev/null 2>&1; then
      local coursier_home
      coursier_home=$("$launcher" java-home --jvm 21 2>/dev/null || true)
      if [ -n "$coursier_home" ] && [ -x "$coursier_home/bin/java" ]; then
        printf '%s\n' "$coursier_home/bin/java"
        return 0
      fi
    fi
  done

  if command -v java >/dev/null 2>&1; then
    command -v java
    return 0
  fi

  return 1
}

printf 'LakeIndex doctor (Phase 0b)\n'
printf '%s\n' '---------------------------'

java_bin=""
if java_bin=$(find_java); then
  java_version=$("$java_bin" -XshowSettings:properties -version 2>&1 \
    | awk -F'= ' '/java.specification.version/ {print $2; exit}')
  java_vendor=$("$java_bin" -XshowSettings:properties -version 2>&1 \
    | awk -F'= ' '/java.vendor =/ {print $2; exit}')
  if [ "$java_version" = "21" ]; then
    report PASS "JDK 21" "${java_bin} (${java_version}, ${java_vendor:-unknown vendor})"
  else
    report FAIL "JDK 21" "found ${java_version:-unknown}; set JAVA_HOME to a JDK 21"
  fi
else
  report FAIL "JDK 21" "no java launcher found; install JDK 21 and set JAVA_HOME"
fi

architecture=$(uname -m)
if [ "$architecture" = "arm64" ]; then
  report PASS "CPU architecture" "$architecture"
else
  report FAIL "CPU architecture" "$architecture (arm64 required for the target profile)"
fi

runtime=""
vm_memory_bytes=""
if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
  runtime="docker"
  vm_memory_bytes=$(docker info --format '{{.MemTotal}}' 2>/dev/null || true)
elif command -v podman >/dev/null 2>&1; then
  runtime="podman"
fi

if [ -n "$runtime" ]; then
  report PASS "Container runtime" "$runtime reachable"
else
  report WARN "Container runtime" "none reachable (required in Phase 0b)"
fi

planned_vm_memory=12884901888 # 12 GiB, ARCHITECTURE §11.1
vm_overhead_tolerance=536870912 # 0.5 GiB guest/kernel reserve

# `docker info` reports memory visible inside the guest, not the configured
# allocation. Colima exposes the configured value; use it when Colima is the
# active Docker context. Other runtimes fall back to a documented 0.5 GiB
# overhead tolerance around the plan.
configured_vm_memory_bytes=""
if command -v colima >/dev/null 2>&1 && command -v jq >/dev/null 2>&1; then
  docker_host=$(docker context inspect --format '{{.Endpoints.docker.Host}}' 2>/dev/null || true)
  case "$docker_host" in
    *".colima/"*)
      configured_vm_memory_bytes=$(
        colima list --json 2>/dev/null \
          | jq -r 'if type == "array" then (.[] | select(.status == "Running") | .memory) else (if .status == "Running" then .memory else empty end) end' 2>/dev/null \
          | head -n 1
      )
      ;;
  esac
fi

vm_memory_gib=""
case "$vm_memory_bytes" in
  '' | *[!0-9]*) ;;
  *) vm_memory_gib=$(awk -v bytes="$vm_memory_bytes" 'BEGIN { printf "%.1f", bytes / 1073741824 }') ;;
esac

case "$configured_vm_memory_bytes" in
  '' | *[!0-9]*)
    case "$vm_memory_bytes" in
      '' | *[!0-9]*)
        if [ -z "$runtime" ]; then
          report WARN "Container VM memory" "unavailable without a container runtime"
        else
          report WARN "Container VM memory" "runtime did not report memory"
        fi
        ;;
      *)
        minimum_guest=$((planned_vm_memory - vm_overhead_tolerance))
        if [ "$vm_memory_bytes" -ge "$planned_vm_memory" ]; then
          report PASS "Container VM memory" "${vm_memory_gib} GiB guest-visible (plan: 12 GiB)"
        elif [ "$vm_memory_bytes" -ge "$minimum_guest" ]; then
          report PASS "Container VM memory" "${vm_memory_gib} GiB guest-visible (within 0.5 GiB of the 12 GiB plan; runtime did not expose the configured cap)"
        else
          report FAIL "Container VM memory" "${vm_memory_gib} GiB guest-visible (plan: 12 GiB)"
        fi
        ;;
    esac
    ;;
  *)
    configured_vm_memory_gib=$(awk -v bytes="$configured_vm_memory_bytes" 'BEGIN { printf "%.1f", bytes / 1073741824 }')
    if [ -n "$vm_memory_gib" ]; then
      guest_detail="${vm_memory_gib} GiB guest-visible"
    else
      guest_detail="guest-visible memory unavailable"
    fi
    if [ "$configured_vm_memory_bytes" -ge "$planned_vm_memory" ]; then
      report PASS "Container VM memory" "${configured_vm_memory_gib} GiB configured (${guest_detail})"
    else
      report FAIL "Container VM memory" "${configured_vm_memory_gib} GiB configured (plan: 12 GiB)"
    fi
    ;;
esac

# Iceberg rejects a commit whose update timestamp is more than one minute before the last
# snapshot-log timestamp. Host-side Spark commits go through Polaris, so the host and container
# clocks must agree inside that tolerance. Clamshell sleep can drift the Colima VM clock by many
# minutes; a skewed run fails the rewrite instead of producing a wrong snapshot.
if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
  trino_container=$(docker ps --format '{{.Names}}' 2>/dev/null | grep -m1 'lakeindex-trino' || true)
  if [ -n "$trino_container" ]; then
    host_epoch=$(date +%s)
    container_epoch=$(docker exec "$trino_container" date +%s 2>/dev/null || true)
    case "$container_epoch" in
      '' | *[!0-9]*)
        report WARN "Clock skew" "Trino container clock unavailable"
        ;;
      *)
        skew=$((host_epoch - container_epoch))
        if [ "$skew" -lt 0 ]; then skew=$((-skew)); fi
        if [ "$skew" -le 60 ]; then
          report PASS "Clock skew" "host and Trino differ by ${skew}s (Iceberg tolerance 60s)"
        else
          report FAIL "Clock skew" "host and Trino differ by ${skew}s; Iceberg rejects commits over 60s"
        fi
        ;;
    esac
  else
    report WARN "Clock skew" "lakeindex-trino is not running; re-run doctor after infra-up"
  fi
fi

if command -v pmset >/dev/null 2>&1; then
  power_state=$(pmset -g batt 2>/dev/null | head -n 1)
  case "$power_state" in
    *"AC Power"*)
      report PASS "Power source" "AC power"
      ;;
    *"Battery Power"*)
      report WARN "Power source" "battery power (benchmark timings would be suspect)"
      ;;
    *)
      report WARN "Power source" "unavailable (pmset gave no readable state)"
      ;;
  esac
else
  report WARN "Power source" "unavailable (pmset not found)"
fi

free_kb=$(df -Pk . 2>/dev/null | awk 'NR == 2 { print $4 }')
case "$free_kb" in
  '' | *[!0-9]*)
    report WARN "Free disk" "unavailable"
    ;;
  *)
    free_gib=$((free_kb / 1048576))
    if [ "$free_gib" -ge 50 ]; then
      report PASS "Free disk" "${free_gib} GiB free"
    else
      report FAIL "Free disk" "${free_gib} GiB free (at least 50 GiB recommended)"
    fi
    ;;
esac

printf '%s\n' '---------------------------'
printf '%d passed, %d warnings, %d failed\n' "$pass_count" "$warn_count" "$fail_count"

if [ "$fail_count" -gt 0 ]; then
  exit 1
fi
