#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0

# Phase 7 quick evaluation wrapper (ARCHITECTURE §10.6-10.7).
#
#   make bench-quick
#   make bench-quick ARGS="--deadline 90s"      # manual trial / forced-timeout run
#   LAKEINDEX_BENCH_DEADLINE=30s make bench-quick  # shrink-only env override for a timeout drill
#
# Stages 1-7 run in the Scala runner (./lakeindex-bench, staged from the benchmark module)
# under one monotonic 27-minute deadline enforced by the runner itself. This wrapper handles
# the host-side discipline before the runner's clock starts:
#   1. scripts/doctor.sh preflight (JDK, arch, VM memory, clock skew, power, disk). FAIL rows
#      abort; battery power is a warning and the runner's report marks timings suspect.
#   2. sbt benchmark/stage (compile + stage). Timed and reported as bootstrap, like image
#      pulls, because the 30-minute contract runs start-to-report.
#   3. caffeinate -is: no idle or system sleep during the measured run (ARCHITECTURE §11.4).
set -euo pipefail

ROOT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$ROOT_DIR"

info() { printf 'bench-quick: %s\n' "$*"; }
warn() { printf 'bench-quick: WARNING: %s\n' "$*" >&2; }

# TPC-H query text is not redistributed (D48). Fail early with instructions instead of a
# mid-run file error.
missing=()
while IFS= read -r rel; do
  [ -n "$rel" ] || continue
  [ -f "$ROOT_DIR/bench/tpch-sf1-quick/$rel" ] || missing+=("$rel")
done < <(awk -F': ' '/^[a-z0-9]+\.file:/ {print $2}' "$ROOT_DIR/bench/tpch-sf1-quick/workload.yaml")
if [ "${#missing[@]}" -gt 0 ]; then
  echo "bench-quick: missing TPC-H query files: ${missing[*]}" >&2
  echo "  Obtain the query text from TPC under its terms and place it under bench/tpch-sf1-quick/queries/." >&2
  echo "  See bench/tpch-sf1-quick/queries/README.md." >&2
  exit 2
fi

if [ ! -f "$ROOT_DIR/.env" ]; then
  echo "bench-quick: missing .env; copy .env.example to .env and run make bootstrap" >&2
  exit 2
fi

info "preflight: doctor"
if ! bash scripts/doctor.sh; then
  echo "bench-quick: doctor reported failures; fix them and re-run" >&2
  exit 1
fi
if command -v pmset >/dev/null 2>&1 && pmset -g batt 2>/dev/null | head -n 1 | grep -q 'Battery Power'; then
  warn "battery power detected; timings will be marked suspect (ARCHITECTURE §11.4)"
fi

if ! command -v sbt >/dev/null 2>&1; then
  echo "bench-quick: sbt is not on PATH; stage the runner with 'sbt benchmark/stage' first or add sbt to PATH" >&2
  exit 1
fi

info "bootstrap: sbt benchmark/stage"
BOOTSTRAP_START=$(date +%s)
sbt -batch benchmark/stage
BOOTSTRAP_END=$(date +%s)
info "bootstrap: staged in $((BOOTSTRAP_END - BOOTSTRAP_START))s (outside the runner deadline; counted in make wall clock)"

if [ ! -x "$ROOT_DIR/lakeindex-bench" ]; then
  echo "bench-quick: staged launcher $ROOT_DIR/lakeindex-bench is missing" >&2
  exit 1
fi

# ARGS lets a manual trial pass flags, e.g.: make bench-quick ARGS="--deadline 90s"
if command -v caffeinate >/dev/null 2>&1; then
  # shellcheck disable=SC2086
  exec caffeinate -is "$ROOT_DIR/lakeindex-bench" ${ARGS:-}
else
  warn "caffeinate not found; running without the sleep-prevention wrapper"
  # shellcheck disable=SC2086
  exec "$ROOT_DIR/lakeindex-bench" ${ARGS:-}
fi
