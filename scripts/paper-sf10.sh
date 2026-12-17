#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0

# Phase R gap: SF10 metadata-only pruning-potential analysis (PLAN R4.1; paper/BRIEF.md §4.2).
#
# Long job (outside the ~5-minute paper-experiments run): materializes TPC-H SF10 lineitem
# (~60M rows) into `paper_sf10` via Trino CTAS, builds a sorted copy in `paper_sf10_sorted`
# with the Iceberg Spark rewrite, then runs the metadata-only analysis (footers and page
# indexes only; never data pages). Re-running drops and recreates the SF10 tables.
#
# Preconditions: infra up + bootstrap + bench-seed as for make paper-experiments.
set -euo pipefail

ROOT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
ENV_FILE="${ENV_FILE:-$ROOT_DIR/.env}"
[ -f "$ROOT_DIR/versions.env" ] || { echo "missing versions.env" >&2; exit 1; }
[ -f "$ENV_FILE" ] || { echo "missing $ENV_FILE; copy .env.example to .env" >&2; exit 1; }

set -a
# shellcheck disable=SC1090
. "$ROOT_DIR/versions.env"
# shellcheck disable=SC1090
. "$ENV_FILE"
set +a

if command -v sbt >/dev/null 2>&1; then
  SBT="sbt"
elif [ -x "$HOME/Library/Application Support/Coursier/bin/sbt" ]; then
  SBT="$HOME/Library/Application Support/Coursier/bin/sbt"
else
  echo "sbt not found on PATH and not in the Coursier bin directory" >&2
  exit 1
fi
if [ -z "${JAVA_HOME:-}" ] && [ -d /opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home ]; then
  export JAVA_HOME=/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home
fi

TRINO_URL="${TRINO_URL:-http://localhost:8080}"
TRINO_USER="${TRINO_USER:-lakeindex-paper-sf10}"
SF10_UNSORTED="${SF10_UNSORTED:-paper_sf10.lineitem}"
SF10_SORTED="${SF10_SORTED:-paper_sf10_sorted.lineitem}"
TARGET_FILE_SIZE="${TARGET_FILE_SIZE:-16777216}"

trino_sql() {
  local sql="$1"
  local resp next err
  resp=$(curl -fsS --max-time 120 -X POST "${TRINO_URL}/v1/statement" \
    -H "X-Trino-User: ${TRINO_USER}" -H "X-Trino-Source: lakeindex-paper" \
    --data-binary "$sql")
  for _ in $(seq 1 3600); do
    next=$(printf '%s' "$resp" | jq -r '.nextUri // empty')
    [ -n "$next" ] || break
    sleep 1
    resp=$(curl -fsS --max-time 120 "$next")
  done
  err=$(printf '%s' "$resp" | jq -r '.error.message // empty')
  if [ -n "$err" ]; then
    echo "trino error: $err" >&2
    return 1
  fi
}

cd "$ROOT_DIR"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
RAW_DIR="paper/data/raw/paper-sf10-$STAMP"
mkdir -p "$RAW_DIR"
CSV="paper/data/sf10-metadata-potential.csv"

echo "== [1/4] namespace + SF10 lineitem via Trino CTAS (tpch.sf10)"
"$SBT" -batch "research/runMain lakeindex.research.pilot.EnsureNamespaceMain paper_sf10"
trino_sql "CREATE SCHEMA IF NOT EXISTS iceberg.paper_sf10"
trino_sql "DROP TABLE IF EXISTS iceberg.paper_sf10.lineitem"
# Trino's tpch connector exposes short column names; alias them to the TPC-H names exactly like
# bench/tpch-sf1-quick/seed-tables.conf so the SF10 schema matches bench_base.lineitem.
LINITEM_SELECT="orderkey as l_orderkey, partkey as l_partkey, suppkey as l_suppkey, linenumber as l_linenumber, quantity as l_quantity, extendedprice as l_extendedprice, discount as l_discount, tax as l_tax, returnflag as l_returnflag, linestatus as l_linestatus, shipdate as l_shipdate, commitdate as l_commitdate, receiptdate as l_receiptdate, shipinstruct as l_shipinstruct, shipmode as l_shipmode, comment as l_comment"
trino_sql "CREATE TABLE iceberg.paper_sf10.lineitem WITH (format = 'PARQUET', format_version = 2, target_max_file_size = '${TARGET_FILE_SIZE}B') AS SELECT ${LINITEM_SELECT} FROM tpch.sf10.lineitem"
echo "ctas done"

echo "== [2/4] ensure sorted namespace"
"$SBT" -batch "research/runMain lakeindex.research.pilot.EnsureNamespaceMain paper_sf10_sorted"

echo "== [3/4] sorted SF10 copy (Spark rewrite, sort by l_shipdate)"
"$SBT" -batch "maintenanceSpark/runMain lakeindex.maintenance.SortedLayoutPrep \
  --source $SF10_UNSORTED --target $SF10_SORTED --sort-column l_shipdate \
  --target-file-size-bytes $TARGET_FILE_SIZE"

echo "== [4/4] metadata-only pruning-potential analysis"
"$SBT" -batch "research/runMain lakeindex.research.pilot.MetadataPotentialMain \
  --tables unsorted=$SF10_UNSORTED,sorted=$SF10_SORTED --out $RAW_DIR --tag paper-sf10-$STAMP"
cp "$RAW_DIR/sf10-metadata-potential.csv" "$CSV"

echo "== done: $CSV (raw: $RAW_DIR)"
