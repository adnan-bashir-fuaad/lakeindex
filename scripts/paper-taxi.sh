#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0

# Phase R gap: real-dataset sweep on NYC TLC Yellow Taxi trip records (D39; paper/DATASETS.md).
#
# Downloads the two official monthly Parquet files (2024-01, 2024-02) from the TLC data host
# into gitignored paper/data/raw/taxi-download/ (if absent), materializes an unsorted Iceberg
# table via Spark CTAS from the Parquet files, builds a copy sorted by tpep_pickup_datetime
# with the Iceberg Spark rewrite, then runs TaxiSweepMain with the same correctness and
# accounting gates as the SF1 sweep.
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

TAXI_DIR="$ROOT_DIR/paper/data/raw/taxi-download"
TAXI_URL_BASE="https://d37ci6vzurychx.cloudfront.net/trip-data"
TARGET_FILE_SIZE="${TARGET_FILE_SIZE:-16777216}"

cd "$ROOT_DIR"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
RAW_DIR="paper/data/raw/paper-taxi-$STAMP"
mkdir -p "$RAW_DIR" "$TAXI_DIR"
CSV="paper/data/taxi-sweep.csv"

echo "== [1/4] download yellow_tripdata 2024-01 and 2024-02 (if absent)"
for month in 2024-01 2024-02; do
  file="$TAXI_DIR/yellow_tripdata_${month}.parquet"
  if [ ! -f "$file" ]; then
    curl -fsSL --max-time 900 -o "$file" "${TAXI_URL_BASE}/yellow_tripdata_${month}.parquet"
  fi
  echo "  $file $(wc -c < "$file") bytes"
done

echo "== [2/4] materialize unsorted taxi table paper_taxi.yellow (Spark CTAS from Parquet)"
"$SBT" -batch "research/runMain lakeindex.research.pilot.EnsureNamespaceMain paper_taxi"
"$SBT" -batch "maintenanceSpark/runMain lakeindex.maintenance.SortedLayoutPrep \
  --source-parquet $TAXI_DIR --target paper_taxi.yellow \
  --target-file-size-bytes $TARGET_FILE_SIZE"

echo "== [3/4] sorted taxi copy paper_taxi_sorted.yellow (rewrite sorted by tpep_pickup_datetime)"
"$SBT" -batch "research/runMain lakeindex.research.pilot.EnsureNamespaceMain paper_taxi_sorted"
"$SBT" -batch "maintenanceSpark/runMain lakeindex.maintenance.SortedLayoutPrep \
  --source-parquet $TAXI_DIR --target paper_taxi_sorted.yellow \
  --sort-column tpep_pickup_datetime --target-file-size-bytes $TARGET_FILE_SIZE"

echo "== [4/4] taxi sweep (2 layouts x 7 predicates x L1-L3)"
"$SBT" -batch "research/runMain lakeindex.research.pilot.TaxiSweepMain \
  --layouts unsorted=paper_taxi.yellow,sorted=paper_taxi_sorted.yellow \
  --out $RAW_DIR --tag paper-taxi-$STAMP"
cp "$RAW_DIR/taxi-sweep.csv" "$CSV"

echo "== done: $CSV (raw: $RAW_DIR)"
