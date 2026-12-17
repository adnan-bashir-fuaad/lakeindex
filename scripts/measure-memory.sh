#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0

# Sample container memory (docker stats) and host JVM RSS during a seed-like load.
#
# Default load: Trino CTAS of tpch.sf1.lineitem into iceberg.smoke.lineitem_seed.
# The stack must already be up (`make infra-up`) and Polaris must not be restarted
# during the run (its catalog is in-memory).
#
# Usage:
#   scripts/measure-memory.sh [--interval SECONDS] [--host-jvm-pid PID]
#                             [--load "shell command"]
#
# Examples:
#   scripts/measure-memory.sh
#   scripts/measure-memory.sh --interval 1
#   scripts/measure-memory.sh --host-jvm-pid "$(pgrep -f SparkSubmit | head -1)"
#   scripts/measure-memory.sh --load "your-load-command"

set -euo pipefail

ROOT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
ENV_FILE="${ENV_FILE:-$ROOT_DIR/.env}"
VERSIONS_FILE="$ROOT_DIR/versions.env"
OUTPUT_DIR="${OUTPUT_DIR:-$ROOT_DIR/bench/results}"

INTERVAL_SECONDS="${SAMPLE_INTERVAL_SECONDS:-2}"
HOST_JVM_PID="${HOST_JVM_PID:-}"
LOAD_COMMAND=""

usage() {
  sed -n '2,16p' "$0" | sed 's/^# \{0,1\}//'
}

while [ "$#" -gt 0 ]; do
  case "$1" in
    --interval)
      INTERVAL_SECONDS="$2"
      shift 2
      ;;
    --host-jvm-pid)
      HOST_JVM_PID="$2"
      shift 2
      ;;
    --load)
      LOAD_COMMAND="$2"
      shift 2
      ;;
    --help | -h)
      usage
      exit 0
      ;;
    *)
      echo "unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

[ -f "$VERSIONS_FILE" ] || { echo "missing $VERSIONS_FILE" >&2; exit 1; }
[ -f "$ENV_FILE" ] || { echo "missing $ENV_FILE; copy .env.example to .env" >&2; exit 1; }
command -v docker >/dev/null 2>&1 || { echo 'docker is required' >&2; exit 1; }
command -v awk >/dev/null 2>&1 || { echo 'awk is required' >&2; exit 1; }

set -a
# shellcheck disable=SC1090
. "$VERSIONS_FILE"
# shellcheck disable=SC1090
. "$ENV_FILE"
set +a

compose() {
  docker compose --env-file "$ENV_FILE" "$@"
}

running_services=$(compose ps --status running --format '{{.Service}}' 2>/dev/null || true)
for service in postgres rustfs polaris trino; do
  if ! printf '%s\n' "$running_services" | grep -qx "$service"; then
    echo "service $service is not running; run make infra-up first" >&2
    exit 1
  fi
done
bash "$ROOT_DIR/scripts/wait-for-services.sh" trino

mkdir -p "$OUTPUT_DIR"
stamp=$(date -u +%Y%m%dT%H%M%SZ)
csv="$OUTPUT_DIR/memory-$stamp.csv"
printf 'timestamp,source,name,cpu_percent,mem_used_bytes,mem_limit_bytes,mem_percent\n' > "$csv"

to_bytes() {
  local value="$1"
  local number unit

  number=$(printf '%s' "$value" | sed -E 's/^([0-9.]+).*/\1/')
  unit=$(printf '%s' "$value" | sed -E 's/^[0-9.]+//')

  case "$unit" in
    B) awk -v n="$number" 'BEGIN { printf "%.0f", n }' ;;
    KiB) awk -v n="$number" 'BEGIN { printf "%.0f", n * 1024 }' ;;
    MiB) awk -v n="$number" 'BEGIN { printf "%.0f", n * 1048576 }' ;;
    GiB) awk -v n="$number" 'BEGIN { printf "%.0f", n * 1073741824 }' ;;
    *) echo 0 ;;
  esac
}

sample_docker() {
  local now
  now=$(date -u +%s)

  docker stats --no-stream \
    --format '{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}|{{.MemPerc}}' 2>/dev/null \
    | grep '^lakeindex-' \
    | while IFS='|' read -r name cpu usage percent; do
        local used limit
        used=${usage%% / *}
        limit=${usage##* / }
        printf '%s,docker,%s,%s,%s,%s,%s\n' \
          "$now" "$name" "${cpu%\%}" "$(to_bytes "$used")" "$(to_bytes "$limit")" "${percent%\%}" \
          >> "$csv"
      done
}

sample_host_jvm() {
  local now
  now=$(date -u +%s)

  if [ -n "$HOST_JVM_PID" ]; then
    local rss
    rss=$(ps -o rss= -p "$HOST_JVM_PID" 2>/dev/null | tr -d ' ' || true)
    if [ -n "$rss" ]; then
      printf '%s,host-jvm,%s,,%s,,\n' "$now" "$HOST_JVM_PID" "$((rss * 1024))" >> "$csv"
    fi
    return
  fi

  ps -axo pid=,rss=,command= 2>/dev/null | while read -r pid rss command; do
    case "$command" in
      *java* | *sbt* | *[Ss]park*)
        case "$command" in
          *lakeindex* | *[Ss]park*)
            if [ "$pid" != "$$" ]; then
              printf '%s,host-jvm,%s,,%s,,\n' "$now" "$pid" "$((rss * 1024))" >> "$csv"
            fi
            ;;
        esac
        ;;
    esac
  done
}

sampler() {
  while true; do
    sample_docker
    sample_host_jvm
    sleep "$INTERVAL_SECONDS"
  done
}

echo "Sampling every ${INTERVAL_SECONDS}s into $csv"
sampler &
sampler_pid=$!
trap 'kill "$sampler_pid" 2>/dev/null || true; wait "$sampler_pid" 2>/dev/null || true' EXIT

load_status=0
if [ -n "$LOAD_COMMAND" ]; then
  echo "Running load: $LOAD_COMMAND"
  bash -c "$LOAD_COMMAND" || load_status=$?
else
  echo 'Running default seed-like load: tpch.sf1.lineitem -> iceberg.smoke.lineitem_seed'
  {
    compose exec -T trino trino --execute "CREATE SCHEMA IF NOT EXISTS iceberg.smoke"
    compose exec -T trino trino --execute "DROP TABLE IF EXISTS iceberg.smoke.lineitem_seed"
    compose exec -T trino trino --execute \
      "CREATE TABLE iceberg.smoke.lineitem_seed AS SELECT * FROM tpch.sf1.lineitem"
  } || load_status=$?
fi

kill "$sampler_pid" 2>/dev/null || true
wait "$sampler_pid" 2>/dev/null || true
trap - EXIT

echo
echo 'Peak container memory:'
awk -F, 'NR > 1 && $2 == "docker" {
           if ($5 + 0 > peak[$3]) peak[$3] = $5 + 0
         }
         END {
           for (name in peak) printf "  %-28s %8.1f MiB\n", name, peak[name] / 1048576
         }' "$csv" | sort

echo
if awk -F, 'NR > 1 && $2 == "host-jvm" { found = 1 } END { exit !found }' "$csv"; then
  echo 'Peak host JVM RSS:'
  awk -F, 'NR > 1 && $2 == "host-jvm" {
             if ($5 + 0 > peak[$3]) peak[$3] = $5 + 0
           }
           END {
             for (pid in peak) printf "  pid %-10s %8.1f MiB\n", pid, peak[pid] / 1048576
           }' "$csv" | sort
else
  echo 'Peak host JVM RSS: no host JVM observed'
  echo '  (pass --host-jvm-pid PID when measuring Spark or LakeIndex)'
fi

echo
printf 'Samples: %s\n' "$(($(wc -l < "$csv") - 1))"
printf 'CSV: %s\n' "$csv"
printf 'Load status: %s\n' "$load_status"

exit "$load_status"
