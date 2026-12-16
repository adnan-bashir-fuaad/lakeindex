#!/usr/bin/env bash
# Phase R paper experiments (PLAN R3.4-R3.6): SF1 pilot scans + writer study.
#
# Preconditions: infra up (`make infra-up`), Polaris bootstrapped (`make bootstrap`),
# SF1 seeded (`make bench-seed`). Spark (layout prep) and the scan harness never run at the
# same time as Trino queries; nothing here starts Trino work.
#
# Outputs:
#   paper/data/raw/paper-experiments-<stamp>/scans.csv + metadata.json (+ writer-study metadata)
#   paper/data/pilot-summary.csv      (committed summary of the pilot scans)
#   paper/data/writer-study.csv       (committed summary of the writer study)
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
SORTED_TABLE="${SORTED_TABLE:-paper.lineitem_sorted}"
SORT_COLUMN="${SORT_COLUMN:-l_shipdate}"
SAMPLE_FILES="${SAMPLE_FILES:-5}"
TARGET_FILE_SIZE="${TARGET_FILE_SIZE:-16777216}"

cd "$ROOT_DIR"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
RAW_DIR="paper/data/raw/paper-experiments-$STAMP"
mkdir -p "$RAW_DIR"
SUMMARY_CSV="paper/data/pilot-summary.csv"
WRITER_CSV="paper/data/writer-study.csv"

echo "== [1/5] ensure namespace '$SORTED_NAMESPACE'"
"$SBT" -batch "research/runMain lakeindex.research.pilot.EnsureNamespaceMain $SORTED_NAMESPACE"

echo "== [2/5] prepare sorted layout $SORTED_TABLE (sort by $SORT_COLUMN, target $TARGET_FILE_SIZE B)"
"$SBT" -batch "maintenanceSpark/runMain lakeindex.maintenance.SortedLayoutPrep \
  --source $UNSORTED_TABLE --target $SORTED_TABLE --sort-column $SORT_COLUMN \
  --target-file-size-bytes $TARGET_FILE_SIZE"

echo "== [3/5] pilot scans (L0-L3 x 3 predicates x 2 layouts)"
"$SBT" -batch "research/runMain lakeindex.research.pilot.PilotMain \
  --unsorted $UNSORTED_TABLE --sorted $SORTED_TABLE --out $RAW_DIR --tag paper-experiments-$STAMP"
cp "$RAW_DIR/scans.csv" "$SUMMARY_CSV"

echo "== [4/5] writer study ($SAMPLE_FILES files per table)"
"$SBT" -batch "research/runMain lakeindex.research.pilot.WriterStudyMain \
  --tables trino:$UNSORTED_TABLE,spark:$SORTED_TABLE --sample $SAMPLE_FILES \
  --out $WRITER_CSV --metadata $RAW_DIR/writer-study-metadata.json --tag writer-study-$STAMP"

echo "== [5/5] done"
echo "raw:     $RAW_DIR"
echo "summary: $SUMMARY_CSV"
echo "writer:  $WRITER_CSV"
