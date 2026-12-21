#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0

# Phase R paper experiments (PLAN R3-R4): layout preparation, SF1 pilot scans, G4 factor sweep,
# writer study, and the generated evidence/numbers.tex.
#
# Preconditions: infra up (`make infra-up`), Polaris bootstrapped (`make bootstrap`),
# SF1 seeded (`make bench-seed`). Spark (layout prep) and the measurement driver never run at the
# same time as Trino queries; nothing here starts Trino work.
#
# Outputs:
#   paper/data/raw/paper-experiments-<stamp>/ (scans.csv, sweep.csv, metadata JSONs)
#   paper/data/pilot-summary.csv      (pilot scans: 2 layouts x 3 predicates x L0-L3)
#   paper/data/sweep-summary.csv      (factor sweep: layouts x 7 predicates x L1-L3)
#   paper/data/writer-study.csv       (Trino vs Spark writer page-index presence/size)
#   evidence/numbers.tex            (generated \newcommand macros from the CSVs)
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

# sbt / JDK 21 resolution (non-interactive shells may not have the user's PATH).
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

UNSORTED_TABLE="${UNSORTED_TABLE:-bench_base.lineitem}"
SORTED_NAMESPACE="${SORTED_NAMESPACE:-paper}"
SORT_COLUMN="${SORT_COLUMN:-l_shipdate}"
SAMPLE_FILES="${SAMPLE_FILES:-5}"
TARGET_FILE_SIZE="${TARGET_FILE_SIZE:-16777216}"
BIG_FILE_SIZE="${BIG_FILE_SIZE:-134217728}"

cd "$ROOT_DIR"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
RAW_DIR="paper/data/raw/paper-experiments-$STAMP"
mkdir -p "$RAW_DIR"
SUMMARY_CSV="paper/data/pilot-summary.csv"
SWEEP_CSV="paper/data/sweep-summary.csv"
WRITER_CSV="paper/data/writer-study.csv"

prep_layout() {
  # $1 = target table, rest = SortedLayoutPrep layout flags
  local target="$1"
  shift
  "$SBT" -batch "maintenanceSpark/runMain lakeindex.maintenance.SortedLayoutPrep \
    --source $UNSORTED_TABLE --target $target $*"
}

echo "== [1/7] ensure namespace '$SORTED_NAMESPACE'"
"$SBT" -batch "research/runMain lakeindex.research.pilot.EnsureNamespaceMain $SORTED_NAMESPACE"

echo "== [2/7] prepare layouts: sorted variants, z-order"
prep_layout paper.lineitem_sorted --sort-column "$SORT_COLUMN" --target-file-size-bytes "$TARGET_FILE_SIZE"
prep_layout paper.lineitem_sorted_prl5000 --sort-column "$SORT_COLUMN" --page-row-limit 5000
prep_layout paper.lineitem_sorted_prl2000 --sort-column "$SORT_COLUMN" --page-row-limit 2000
prep_layout paper.lineitem_sorted_rg4m --sort-column "$SORT_COLUMN" --row-group-size-bytes 4194304
prep_layout paper.lineitem_sorted_128m --sort-column "$SORT_COLUMN" --target-file-size-bytes "$BIG_FILE_SIZE"
prep_layout paper.lineitem_zorder --zorder l_shipdate,l_discount

echo "== [3/7] pilot scans (L0-L3 x 3 predicates x 2 base layouts)"
"$SBT" -batch "research/runMain lakeindex.research.pilot.PilotMain \
  --unsorted $UNSORTED_TABLE --sorted paper.lineitem_sorted --out $RAW_DIR --tag paper-experiments-$STAMP"
cp "$RAW_DIR/scans.csv" "$SUMMARY_CSV"

echo "== [4/7] G4 factor sweep (7 layouts x 7 predicates x L1-L3)"
SWEEP_LAYOUTS="unsorted=$UNSORTED_TABLE"
SWEEP_LAYOUTS="$SWEEP_LAYOUTS,sorted=paper.lineitem_sorted"
SWEEP_LAYOUTS="$SWEEP_LAYOUTS,sorted_prl5000=paper.lineitem_sorted_prl5000"
SWEEP_LAYOUTS="$SWEEP_LAYOUTS,sorted_prl2000=paper.lineitem_sorted_prl2000"
SWEEP_LAYOUTS="$SWEEP_LAYOUTS,sorted_rg4m=paper.lineitem_sorted_rg4m"
SWEEP_LAYOUTS="$SWEEP_LAYOUTS,sorted_128m=paper.lineitem_sorted_128m"
SWEEP_LAYOUTS="$SWEEP_LAYOUTS,zorder=paper.lineitem_zorder"
"$SBT" -batch "research/runMain lakeindex.research.pilot.SweepMain \
  --layouts $SWEEP_LAYOUTS --out $RAW_DIR --tag paper-sweep-$STAMP"
cp "$RAW_DIR/sweep.csv" "$SWEEP_CSV"

echo "== [5/7] writer study ($SAMPLE_FILES files per table)"
"$SBT" -batch "research/runMain lakeindex.research.pilot.WriterStudyMain \
  --tables trino:$UNSORTED_TABLE,spark:paper.lineitem_sorted --sample $SAMPLE_FILES \
  --out $WRITER_CSV --metadata $RAW_DIR/writer-study-metadata.json --tag writer-study-$STAMP"

echo "== [6/7] stock-Trino reference (unsorted vs sorted, 5 reps)"
TRINO_RAW_DIR="$RAW_DIR/trino"
"$SBT" -batch "research/runMain lakeindex.research.pilot.TrinoReferenceMain \
  --tables unsorted=iceberg.$UNSORTED_TABLE,sorted=iceberg.paper.lineitem_sorted \
  --out $TRINO_RAW_DIR --reps 5 --tag trino-reference-$STAMP"
cp "$TRINO_RAW_DIR/trino-reference.csv" paper/data/trino-reference.csv

echo "== [7/7] generate evidence/numbers.tex"
"$SBT" -batch "research/runMain lakeindex.research.paper.NumbersGenMain --data paper/data --evidence evidence"

echo "== done"
echo "raw:     $RAW_DIR"
echo "summary: $SUMMARY_CSV, $SWEEP_CSV, $WRITER_CSV, paper/data/trino-reference.csv, evidence/numbers.tex"
