#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0

# Materialize the eight TPC-H SF1 tables into <catalog>.bench_base as Iceberg v2/Parquet
# through Trino CTAS, then capture per-table inventory.
#
# One-time bootstrap: outside the 30-minute evaluation budget (ARCHITECTURE §10.3).
#
#   make bench-seed              seed missing tables, skip existing ones, capture inventory
#   RESEED=yes make bench-seed   drop and recreate all eight tables (benchmark tables only)
#
# Small-file profile (PLAN D3): per-table `target_max_file_size`, which Trino persists as
# Iceberg `write.target-file-size-bytes`. The value is read from the benchmark policy's
# `target_file_size_bytes` so seeding and the rewrite target cannot drift.
#
# Metrics: Trino 484 does not expose Iceberg's `write.metadata.metrics.*` properties
# (`extra_properties` rejects them). The connector's writer defaults still emit bounds;
# the inventory verifies every workload filter column has non-null lower AND upper bounds.
#
# Output: bench/results/bench-seed-<UTC>.json and .md (gitignored).
set -euo pipefail

ROOT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
ENV_FILE="${ENV_FILE:-$ROOT_DIR/.env}"
VERSIONS_FILE="$ROOT_DIR/versions.env"
POLICY_FILE="${POLICY_FILE:-$ROOT_DIR/bench/tpch-sf1-quick/policy.yaml}"
TABLES_FILE="${TABLES_FILE:-$ROOT_DIR/bench/tpch-sf1-quick/seed-tables.conf}"

[ -f "$VERSIONS_FILE" ] || { echo "missing $VERSIONS_FILE" >&2; exit 1; }
[ -f "$ENV_FILE" ] || { echo "missing $ENV_FILE; copy .env.example to .env" >&2; exit 1; }
[ -f "$POLICY_FILE" ] || { echo "missing $POLICY_FILE" >&2; exit 1; }
[ -f "$TABLES_FILE" ] || { echo "missing $TABLES_FILE" >&2; exit 1; }

set -a
# shellcheck disable=SC1090
. "$VERSIONS_FILE"
# shellcheck disable=SC1090
. "$ENV_FILE"
set +a

TRINO_URL="${TRINO_URL:-http://localhost:8080}"
POLARIS_URL="${POLARIS_URL:-http://localhost:8181}"
TRINO_CATALOG="${TRINO_CATALOG:-iceberg}"
BENCH_SCHEMA="${BENCH_SCHEMA:-bench_base}"
TPCH_CATALOG="${TPCH_CATALOG:-tpch}"
TPCH_SCHEMA="${TPCH_SCHEMA:-sf1}"
RESEED="${RESEED:-no}"
MIN_LINEITEM_FILES="${MIN_LINEITEM_FILES:-8}"
TRINO_USER="${TRINO_USER:-lakeindex-bench-seed}"

die() { printf 'bench-seed: %s\n' "$*" >&2; exit 1; }
info() { printf 'bench-seed: %s\n' "$*"; }
warn() { printf 'bench-seed: WARNING: %s\n' "$*" >&2; }

require_cmd() {
  command -v "$1" >/dev/null 2>&1 || die "$1 is required"
}

trim() {
  local s=$1
  s="${s#"${s%%[![:space:]]*}"}"
  s="${s%"${s##*[![:space:]]}"}"
  printf '%s' "$s"
}

# Seconds with millisecond resolution when perl is available.
now_s() {
  if command -v perl >/dev/null 2>&1; then
    perl -MTime::HiRes=time -e 'printf "%.3f", time'
  else
    date +%s
  fi
}

elapsed() {
  awk -v a="$1" -v b="$2" 'BEGIN { d = b - a; if (d < 0) d = 0; printf "%.3f", d }'
}

num_or_null() {
  case "$1" in
    '' | null) printf 'null' ;;
    *) printf '%s' "$1" ;;
  esac
}

require_cmd curl
require_cmd jq

for name in POLARIS_CATALOG POLARIS_ROOT_CLIENT_ID POLARIS_ROOT_CLIENT_SECRET; do
  if [ -z "${!name:-}" ]; then
    die "missing $name in $ENV_FILE"
  fi
done

# Trino HTTP protocol. Prints data rows as TSV; fails on statement errors.
trino_sql() {
  local sql="$1"
  local catalog="${2:-$TRINO_CATALOG}"
  local schema="${3:-}"
  local -a headers=(
    -H "X-Trino-User: ${TRINO_USER}"
    -H "X-Trino-Source: lakeindex"
    -H "X-Trino-Catalog: ${catalog}"
  )
  if [ -n "$schema" ]; then
    headers+=(-H "X-Trino-Schema: ${schema}")
  fi

  local resp state next tries=0
  resp=$(curl -sS --max-time 60 -X POST "${TRINO_URL}/v1/statement" "${headers[@]}" --data-binary "$sql") ||
    { printf 'bench-seed: Trino request failed\n' >&2; return 1; }

  while :; do
    state=$(printf '%s' "$resp" | jq -r '.stats.state // empty')
    if [ "$state" = "FAILED" ]; then
      printf '%s\n' "$resp" | jq -r '
        (.error.message // "query failed") +
        (if .error.failureInfo.cause.message then ": " + .error.failureInfo.cause.message else "" end)
      ' >&2
      return 1
    fi
    printf '%s' "$resp" | jq -r 'select(.data != null) | .data[] | @tsv'
    next=$(printf '%s' "$resp" | jq -r '.nextUri // empty')
    if [ -z "$next" ] || [ "$state" = "FINISHED" ]; then
      break
    fi
    tries=$((tries + 1))
    if [ "$tries" -gt 7200 ]; then
      printf 'bench-seed: Trino query timed out\n' >&2
      return 1
    fi
    sleep 0.25
    resp=$(curl -sS --max-time 60 "$next") ||
      { printf 'bench-seed: Trino poll failed\n' >&2; return 1; }
  done
}

table_exists() {
  local n
  n=$(trino_sql "SELECT count(*) FROM ${TRINO_CATALOG}.information_schema.tables WHERE table_schema = '${BENCH_SCHEMA}' AND table_name = '$1'" "$TRINO_CATALOG")
  [ "$n" = "1" ] && printf '1' || printf '0'
}

table_property() {
  trino_sql "SELECT value FROM ${TRINO_CATALOG}.${BENCH_SCHEMA}.\"$1\$properties\" WHERE key = '$2'" "$TRINO_CATALOG" | head -n 1
}

polaris_token() {
  curl -sS --fail-with-body --max-time 30 -X POST "${POLARIS_URL}/api/catalog/v1/oauth/tokens" \
    -H 'Content-Type: application/x-www-form-urlencoded' \
    --data-urlencode 'grant_type=client_credentials' \
    --data-urlencode "client_id=${POLARIS_ROOT_CLIENT_ID}" \
    --data-urlencode "client_secret=${POLARIS_ROOT_CLIENT_SECRET}" \
    --data-urlencode 'scope=PRINCIPAL_ROLE:ALL' |
    jq -r '.access_token // empty'
}

load_table() {
  curl -sS --fail-with-body --max-time 30 \
    "${POLARIS_URL}/api/catalog/v1/${POLARIS_CATALOG}/namespaces/${BENCH_SCHEMA}/tables/$1" \
    -H "Authorization: Bearer $POLARIS_TOKEN" \
    -H "Polaris-Realm: ${POLARIS_REALM:-POLARIS}"
}

validate_ident() {
  case "$1" in
    '' | [0-9]* | *[!a-z0-9_]*) die "invalid identifier '$1'" ;;
  esac
}

validate_ident "$TRINO_CATALOG"
validate_ident "$BENCH_SCHEMA"
validate_ident "$TPCH_CATALOG"
validate_ident "$TPCH_SCHEMA"

# --- Configuration -----------------------------------------------------------

TARGET_BYTES=$(awk -F: '/^target_file_size_bytes:[[:space:]]*/ { v = $2; sub(/#.*/, "", v); gsub(/[[:space:]]/, "", v); print v; exit }' "$POLICY_FILE")
case "$TARGET_BYTES" in
  '' | *[!0-9]*) die "could not read a numeric target_file_size_bytes from $POLICY_FILE" ;;
esac

TABLE_NAMES=()
TABLE_SELECTS=()
TABLE_FILTERS=()
while IFS='|' read -r raw_name raw_select raw_filters; do
  name=$(trim "$raw_name")
  case "$name" in
    '' | \#*) continue ;;
  esac
  select_list=$(trim "$raw_select")
  filters=$(trim "$raw_filters")
  validate_ident "$name"
  [ -n "$select_list" ] || die "missing SELECT list for $name in $TABLES_FILE"
  TABLE_NAMES[${#TABLE_NAMES[@]}]="$name"
  TABLE_SELECTS[${#TABLE_SELECTS[@]}]="$select_list"
  TABLE_FILTERS[${#TABLE_FILTERS[@]}]="$filters"
done <"$TABLES_FILE"

[ "${#TABLE_NAMES[@]}" -eq 8 ] ||
  die "$TABLES_FILE must define exactly 8 tables (found ${#TABLE_NAMES[@]})"

# --- Preflight ---------------------------------------------------------------

curl -fsS --max-time 5 "${TRINO_URL}/v1/info" >/dev/null ||
  die "Trino is not reachable at $TRINO_URL (run: make infra-up)"
POLARIS_HEALTH_URL="${POLARIS_HEALTH_URL:-http://localhost:8182/q/health}"
curl -fsS --max-time 5 "$POLARIS_HEALTH_URL" >/dev/null ||
  die "Polaris is not reachable at $POLARIS_HEALTH_URL (run: make infra-up)"

TRINO_VERSION=$(curl -sS --max-time 5 "${TRINO_URL}/v1/info" | jq -r '.nodeVersion.version // "unavailable"')

POLARIS_TOKEN=$(polaris_token)
[ -n "$POLARIS_TOKEN" ] || die "could not obtain a Polaris token; check .env and make bootstrap"

# --- Seed --------------------------------------------------------------------

TMP_DIR=$(mktemp -d)
trap 'rm -rf "$TMP_DIR"' EXIT
SEED_TIMES="$TMP_DIR/seed-times.tsv"
: >"$SEED_TIMES"

info "Target file size: ${TARGET_BYTES} B (from $(basename "$POLICY_FILE"))"
info "Seeding ${TRINO_CATALOG}.${BENCH_SCHEMA} from ${TPCH_CATALOG}.${TPCH_SCHEMA}"
if [ "$RESEED" = "yes" ]; then
  warn "RESEED=yes: dropping and recreating the eight benchmark tables"
fi

SEED_START=$(now_s)
trino_sql "CREATE SCHEMA IF NOT EXISTS ${TRINO_CATALOG}.${BENCH_SCHEMA}" >/dev/null

for i in "${!TABLE_NAMES[@]}"; do
  t="${TABLE_NAMES[$i]}"
  select_list="${TABLE_SELECTS[$i]}"
  exists=$(table_exists "$t")

  if [ "$exists" = "1" ] && [ "$RESEED" != "yes" ]; then
    existing_target=$(table_property "$t" "write.target-file-size-bytes")
    existing_format_version=$(table_property "$t" "format-version")
    existing_file_format=$(table_property "$t" "write.format.default")
    if [ "$existing_target" != "$TARGET_BYTES" ] ||
      [ "$existing_format_version" != "2" ] ||
      [ "$existing_file_format" != "PARQUET" ]; then
      die "$t exists with a different profile (target=${existing_target:-unset}, format-version=${existing_format_version:-unset}, format=${existing_file_format:-unset}); re-run with RESEED=yes"
    fi
    info "skip ${t} (already seeded, target=${existing_target} B)"
    printf '%s\t\n' "$t" >>"$SEED_TIMES"
    continue
  fi

  if [ "$RESEED" = "yes" ]; then
    info "dropping ${t}"
    trino_sql "DROP TABLE IF EXISTS ${TRINO_CATALOG}.${BENCH_SCHEMA}.${t}" >/dev/null
  fi

  t0=$(now_s)
  trino_sql "CREATE TABLE ${TRINO_CATALOG}.${BENCH_SCHEMA}.${t} WITH (
    format = 'PARQUET',
    format_version = 2,
    target_max_file_size = '${TARGET_BYTES}B'
  ) AS SELECT ${select_list} FROM ${TPCH_CATALOG}.${TPCH_SCHEMA}.${t}" >/dev/null
  t1=$(now_s)
  seconds=$(elapsed "$t0" "$t1")
  info "seeded ${t} in ${seconds}s"
  printf '%s\t%s\n' "$t" "$seconds" >>"$SEED_TIMES"
done

SEED_END=$(now_s)
SEED_SECONDS=$(elapsed "$SEED_START" "$SEED_END")

# --- Inventory ---------------------------------------------------------------

info "Capturing inventory"

GENERATED_AT=$(date -u +%Y-%m-%dT%H:%M:%SZ)
GIT_COMMIT=$(git -C "$ROOT_DIR" rev-parse --short HEAD 2>/dev/null || printf 'unavailable')
GIT_DIRTY=false
[ -z "$(git -C "$ROOT_DIR" status --porcelain 2>/dev/null)" ] || GIT_DIRTY=true
CONTAINER_RUNTIME=$(docker context show 2>/dev/null || printf 'unavailable')
CHIP=$(sysctl -n machdep.cpu.brand_string 2>/dev/null || printf 'unavailable')
MEMORY_BYTES=$(sysctl -n hw.memsize 2>/dev/null || printf 'null')
case "$MEMORY_BYTES" in
  '' | *[!0-9]*) MEMORY_BYTES=null ;;
esac
POWER_SOURCE=$(pmset -g batt 2>/dev/null | head -n 1 | tr -d '\t' || true)
[ -n "$POWER_SOURCE" ] || POWER_SOURCE=unavailable
THERMAL=$(pmset -g therm 2>/dev/null | tr '\n' '; ' | sed 's/; *$//' || true)
[ -n "$THERMAL" ] || THERMAL=unavailable
POWER_SUSPECT=false
case "$POWER_SOURCE" in
  *Battery*) POWER_SUSPECT=true ;;
esac

METRICS_NOTE="trino-484-default: write.metadata.metrics.* is not settable through Trino; bounds verified per filter column"

TABLES_JSON='[]'
for i in "${!TABLE_NAMES[@]}"; do
  t="${TABLE_NAMES[$i]}"
  filters="${TABLE_FILTERS[$i]}"

  file_row=$(trino_sql "SELECT
      count(*) FILTER (WHERE content = 0),
      coalesce(sum(file_size_in_bytes) FILTER (WHERE content = 0), 0),
      coalesce(min(file_size_in_bytes) FILTER (WHERE content = 0), 0),
      coalesce(max(file_size_in_bytes) FILTER (WHERE content = 0), 0),
      coalesce(sum(record_count) FILTER (WHERE content = 0), 0),
      coalesce(sum(cardinality(split_offsets)) FILTER (WHERE content = 0), 0),
      count(*) FILTER (WHERE content = 0 AND split_offsets IS NULL),
      count(*) FILTER (WHERE content <> 0),
      count(*) FILTER (WHERE content = 0 AND file_format <> 'PARQUET')
    FROM ${TRINO_CATALOG}.${BENCH_SCHEMA}.\"${t}\$files\"" "$TRINO_CATALOG")
  IFS=$'\t' read -r file_count total_bytes min_file_bytes max_file_bytes row_count \
    row_group_count files_without_split_offsets delete_file_count non_parquet_files <<<"$file_row"

  columns_tsv=$(trino_sql "SELECT column_name, data_type
    FROM ${TRINO_CATALOG}.information_schema.columns
    WHERE table_schema = '${BENCH_SCHEMA}' AND table_name = '${t}'
    ORDER BY ordinal_position" "$TRINO_CATALOG")
  columns_json=$(printf '%s\n' "$columns_tsv" | jq -R -s '
    split("\n") | map(select(length > 0) | split("\t") | {name: .[0], type: .[1]})')
  floating_json=$(printf '%s' "$columns_json" | jq -c '[.[] | select(.type == "double" or .type == "real") | .name]')
  decimal_json=$(printf '%s' "$columns_json" | jq -c '[.[] | select(.type | startswith("decimal")) | .name]')

  props_tsv=$(trino_sql "SELECT key, value FROM ${TRINO_CATALOG}.${BENCH_SCHEMA}.\"${t}\$properties\" ORDER BY key" "$TRINO_CATALOG")
  props_json=$(printf '%s\n' "$props_tsv" | jq -R -s '
    split("\n") | map(select(length > 0) | split("\t") | {key: .[0], value: (.[1] // "")}) | from_entries')
  target_prop=$(printf '%s' "$props_json" | jq -r '.["write.target-file-size-bytes"] // empty')
  format_version_prop=$(printf '%s' "$props_json" | jq -r '.["format-version"] // empty')
  file_format_prop=$(printf '%s' "$props_json" | jq -r '.["write.format.default"] // empty')
  location=$(printf '%s' "$props_json" | jq -r '.["location"] // empty')

  uuid=""
  metadata_location=""
  metadata_json=$(load_table "$t" 2>/dev/null || true)
  if [ -n "$metadata_json" ]; then
    uuid=$(printf '%s' "$metadata_json" | jq -r '.metadata["table-uuid"] // empty')
    metadata_location=$(printf '%s' "$metadata_json" | jq -r '."metadata-location" // empty')
  else
    warn "could not load ${t} metadata from Polaris; table UUID will be null"
  fi

  # Exact 64-bit snapshot ID from Trino (jq would round values above 2^53).
  snapshot_id=$(trino_sql "SELECT snapshot_id FROM ${TRINO_CATALOG}.${BENCH_SCHEMA}.\"${t}\$refs\" WHERE name = 'main' AND type = 'BRANCH'" "$TRINO_CATALOG" | head -n 1)

  filter_json=$(printf '%s' "$filters" | tr ',' '\n' |
    sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//' |
    jq -R -s 'split("\n") | map(select(length > 0))')

  bounds_json='{}'
  if [ -n "$filters" ]; then
    bounds_sql=""
    first=1
    for col in $(printf '%s' "$filters" | tr ',' ' '); do
      if [ -z "$col" ]; then
        continue
      fi
      case "$col" in
        *[!a-z0-9_]*) die "invalid filter column '$col' for $t in $TABLES_FILE" ;;
      esac
      [ "$first" -eq 1 ] || bounds_sql="${bounds_sql} UNION ALL "
      bounds_sql="${bounds_sql}SELECT '${col}' AS column_name, count_if(json_extract_scalar(readable_metrics, '\$.${col}.lower_bound') IS NULL OR json_extract_scalar(readable_metrics, '\$.${col}.upper_bound') IS NULL) AS files_missing_bounds FROM ${TRINO_CATALOG}.${BENCH_SCHEMA}.\"${t}\$files\" WHERE content = 0"
      first=0
    done
    bounds_tsv=$(trino_sql "$bounds_sql" "$TRINO_CATALOG")
    bounds_json=$(printf '%s\n' "$bounds_tsv" | jq -R -s '
      split("\n") | map(select(length > 0) | split("\t") | {(.[0]): (.[1] | tonumber)}) | add // {}')
  fi

  seed_seconds_json=$(awk -F'\t' -v name="$t" '$1 == name { if ($2 == "") print "null"; else print $2; exit }' "$SEED_TIMES")
  [ -n "$seed_seconds_json" ] || seed_seconds_json=null

  settings_ok=false
  if [ "$target_prop" = "$TARGET_BYTES" ] &&
    [ "$format_version_prop" = "2" ] &&
    [ "$file_format_prop" = "PARQUET" ] &&
    [ "$delete_file_count" = "0" ] &&
    [ "$non_parquet_files" = "0" ]; then
    settings_ok=true
  fi

  table_json=$(jq -cn \
    --arg name "$t" \
    --arg uuid "$uuid" \
    --arg snapshot_id "$snapshot_id" \
    --arg metadata_location "$metadata_location" \
    --arg location "$location" \
    --argjson format_version "$(num_or_null "$format_version_prop")" \
    --argjson file_count "$file_count" \
    --argjson total_bytes "$total_bytes" \
    --argjson min_file_bytes "$min_file_bytes" \
    --argjson max_file_bytes "$max_file_bytes" \
    --argjson row_count "$row_count" \
    --argjson row_group_count "$row_group_count" \
    --argjson files_without_split_offsets "$files_without_split_offsets" \
    --argjson delete_file_count "$delete_file_count" \
    --argjson non_parquet_file_count "$non_parquet_files" \
    --argjson columns "$columns_json" \
    --argjson floating_columns "$floating_json" \
    --argjson decimal_columns "$decimal_json" \
    --argjson filter_columns "$filter_json" \
    --argjson filter_column_files_missing_bounds "$bounds_json" \
    --argjson properties "$props_json" \
    --argjson seed_seconds "$seed_seconds_json" \
    --argjson settings_ok "$settings_ok" \
    '{
      name: $name,
      table_uuid: (if $uuid == "" then null else $uuid end),
      snapshot_id: (if $snapshot_id == "" then null else $snapshot_id end),
      metadata_location: (if $metadata_location == "" then null else $metadata_location end),
      location: (if $location == "" then null else $location end),
      format_version: $format_version,
      file_count: $file_count,
      total_bytes: $total_bytes,
      min_file_bytes: $min_file_bytes,
      max_file_bytes: $max_file_bytes,
      row_count: $row_count,
      row_group_count: $row_group_count,
      row_group_source: "iceberg split_offsets",
      files_without_split_offsets: $files_without_split_offsets,
      delete_file_count: $delete_file_count,
      non_parquet_file_count: $non_parquet_file_count,
      columns: $columns,
      floating_columns: $floating_columns,
      decimal_columns: $decimal_columns,
      filter_columns: $filter_columns,
      filter_column_files_missing_bounds: $filter_column_files_missing_bounds,
      properties: $properties,
      seed_seconds: $seed_seconds,
      settings_ok: $settings_ok
    }')

  TABLES_JSON=$(jq -cn --argjson existing "$TABLES_JSON" --argjson table "$table_json" '$existing + [$table]')
  info "inventoried ${t}"
done

SEED_TIMES_JSON=$(jq -Rn '[inputs | split("\t") | {
  table: .[0],
  seconds: (if (.[1] // "") == "" then null else (.[1] | tonumber) end)
}]' <"$SEED_TIMES")
CTAS_SECONDS_TOTAL=$(printf '%s' "$SEED_TIMES_JSON" | jq '[.[] | .seconds // 0] | add // 0')
RESEED_BOOL=false
if [ "$RESEED" = "yes" ]; then RESEED_BOOL=true; fi

LINEITEM_JSON=$(printf '%s' "$TABLES_JSON" | jq -c '[.[] | select(.name == "lineitem")][0] // {}')

D3_JSON=$(jq -cn \
  --argjson lineitem "$LINEITEM_JSON" \
  --argjson target "$TARGET_BYTES" \
  --argjson min_files "$MIN_LINEITEM_FILES" \
  '{
    target_file_size_bytes: $target,
    lineitem_files: ($lineitem.file_count // 0),
    lineitem_total_bytes: ($lineitem.total_bytes // 0),
    lineitem_row_groups: ($lineitem.row_group_count // 0),
    min_files_for_observable_pruning: $min_files,
    enough_files_for_file_level_pruning: (($lineitem.file_count // 0) >= $min_files),
    basis: "A one-year predicate over a globally sorted table touches about 1/7 of files; at least 8 files skips at least 75%. Heuristic for review, not a measured pruning result."
  }')

D5_JSON=$(printf '%s' "$TABLES_JSON" | jq -c '{
  floating_columns: ([.[] | .floating_columns[]] | unique),
  decimal_columns: ([.[] | .decimal_columns[]] | unique),
  relative_tolerance: 1e-9,
  basis: "Trino tpch connector types materialize unchanged. double columns are floating and compare with tolerance; every other column compares exactly."
}')

FINAL_JSON=$(jq -n \
  --arg generated_at "$GENERATED_AT" \
  --arg git_commit "$GIT_COMMIT" \
  --argjson git_dirty "$GIT_DIRTY" \
  --arg host "$(uname -n 2>/dev/null || printf 'unavailable')" \
  --arg os "$(uname -sr 2>/dev/null || printf 'unavailable')" \
  --arg chip "$CHIP" \
  --argjson memory_bytes "$MEMORY_BYTES" \
  --arg container_runtime "$CONTAINER_RUNTIME" \
  --arg power_source "$POWER_SOURCE" \
  --argjson power_suspect "$POWER_SUSPECT" \
  --arg thermal "$THERMAL" \
  --arg trino_version "$TRINO_VERSION" \
  --arg catalog "$TRINO_CATALOG" \
  --arg schema "$BENCH_SCHEMA" \
  --arg source "${TPCH_CATALOG}.${TPCH_SCHEMA}" \
  --argjson target "$TARGET_BYTES" \
  --argjson seed_wall "$SEED_SECONDS" \
  --argjson seed_times "$SEED_TIMES_JSON" \
  --argjson ctas_seconds_total "$CTAS_SECONDS_TOTAL" \
  --argjson reseed "$RESEED_BOOL" \
  --arg metrics_note "$METRICS_NOTE" \
  --argjson tables "$TABLES_JSON" \
  --argjson d3 "$D3_JSON" \
  --argjson d5 "$D5_JSON" \
  '{
    generated_at: $generated_at,
    dataset: "TPC-H SF1 (Trino tpch connector)",
    catalog: $catalog,
    schema: $schema,
    source: $source,
    target_file_size_bytes: $target,
    metrics_mode: $metrics_note,
    seed: {
      wall_seconds: $seed_wall,
      ctas_seconds_total: $ctas_seconds_total,
      reseed_included: $reseed,
      per_table: $seed_times,
      power_source: $power_source,
      power_suspect: $power_suspect,
      thermal: $thermal
    },
    environment: {
      git_commit: $git_commit,
      git_dirty: $git_dirty,
      host: $host,
      os: $os,
      chip: $chip,
      memory_bytes: $memory_bytes,
      container_runtime: $container_runtime,
      trino_version: $trino_version
    },
    tables: $tables,
    d3: $d3,
    d5: $d5
  }')

OUT_DIR="$ROOT_DIR/bench/results"
mkdir -p "$OUT_DIR"
STAMP=$(date -u +%Y%m%dT%H%M%SZ)
OUT_JSON="$OUT_DIR/bench-seed-${STAMP}.json"
OUT_MD="$OUT_DIR/bench-seed-${STAMP}.md"
printf '%s\n' "$FINAL_JSON" | jq . >"$OUT_JSON"

{
  printf '# bench_base seed inventory\n\n'
  printf -- '- Generated: %s\n' "$GENERATED_AT"
  DIRTY_SUFFIX=""
  if [ "$GIT_DIRTY" = "true" ]; then DIRTY_SUFFIX=" (working tree dirty)"; fi
  printf -- '- Commit: %s%s\n' "$GIT_COMMIT" "$DIRTY_SUFFIX"
  printf -- '- Catalog/schema: `%s.%s` from `%s.%s`\n' "$TRINO_CATALOG" "$BENCH_SCHEMA" "$TPCH_CATALOG" "$TPCH_SCHEMA"
  printf -- '- Trino: %s; target file size: %s B\n' "$TRINO_VERSION" "$TARGET_BYTES"
  printf -- '- Seed phase: %ss wall (%s); CTAS total %ss\n' "$SEED_SECONDS" \
    "$([ "$RESEED_BOOL" = "true" ] && printf 'includes drop/purge' || printf 'no drops')" \
    "$CTAS_SECONDS_TOTAL"
  printf -- '- Power: %s; thermal: %s\n' "$POWER_SOURCE" "$THERMAL"
  printf -- '- Metrics: %s\n\n' "$METRICS_NOTE"
  printf '## Tables\n\n'
  printf '| Table | Files | Total MiB | Min MiB | Max MiB | Rows | Row groups | Seed s | UUID | Snapshot |\n'
  printf '|---|---:|---:|---:|---:|---:|---:|---:|---|---|\n'
  printf '%s' "$TABLES_JSON" | jq -r '.[] | [
    .name,
    (.file_count | tostring),
    ((.total_bytes / 1048576 * 10 | round) / 10),
    ((.min_file_bytes / 1048576 * 100 | round) / 100),
    ((.max_file_bytes / 1048576 * 100 | round) / 100),
    (.row_count | tostring),
    (.row_group_count | tostring),
    (if .seed_seconds == null then "-" else (.seed_seconds | tostring) end),
    (.table_uuid // "unavailable"),
    (.snapshot_id // "unavailable")
  ] | @tsv' |
    while IFS=$'\t' read -r name files mib minb maxb rows rgs secs uuid snap; do
      printf '| %s | %s | %s | %s | %s | %s | %s | %s | `%s` | `%s` |\n' \
        "$name" "$files" "$mib" "$minb" "$maxb" "$rows" "$rgs" "$secs" "$uuid" "$snap"
    done
  printf '\n## Column types\n\n'
  printf 'Floating columns (`double`): %s\n\n' "$(printf '%s' "$TABLES_JSON" | jq -r '[.[] | .name as $t | .floating_columns[] | "`\($t).\(.)`"] | join(", ")')"
  printf 'Decimal columns: %s\n\n' "$(printf '%s' "$TABLES_JSON" | jq -r '([.[] | .name as $t | .decimal_columns[] | "`\($t).\(.)`"] | join(", ")) as $d | if $d == "" then "none" else $d end')"
  printf '## Filter-column bounds\n\n'
  printf '| Table | Filter columns | Files missing lower or upper bound |\n'
  printf '|---|---|---:|\n'
  printf '%s' "$TABLES_JSON" | jq -r '.[] | [
    .name,
    (.filter_columns | join(", ")),
    (([.filter_column_files_missing_bounds[]] | add) // 0 | tostring)
  ] | @tsv' |
    while IFS=$'\t' read -r name cols missing; do
      printf '| %s | %s | %s |\n' "$name" "$cols" "$missing"
    done
  printf '\n## Decisions\n\n'
  printf -- '- D3: target %s B; `lineitem` has %s files and %s row groups. Enough files for file-level pruning: **%s**.\n' \
    "$TARGET_BYTES" \
    "$(printf '%s' "$LINEITEM_JSON" | jq -r '.file_count // 0')" \
    "$(printf '%s' "$LINEITEM_JSON" | jq -r '.row_group_count // 0')" \
    "$(printf '%s' "$D3_JSON" | jq -r '.enough_files_for_file_level_pruning')"
  printf -- '- D5: floating columns are `double`; no decimal columns: **%s**. Relative tolerance for floating output: 1e-9; all other columns exact.\n' \
    "$(printf '%s' "$D5_JSON" | jq -r 'if (.decimal_columns | length) == 0 then "confirmed" else "decimal columns present" end')"
  printf '\n## Warnings\n\n'
  warnings=$(printf '%s' "$TABLES_JSON" | jq -r '[.[] | select(.settings_ok == false) | .name] | join(", ")')
  if [ -n "$warnings" ]; then
    printf -- '- Settings mismatch on: %s\n' "$warnings"
  else
    printf -- '- None\n'
  fi
  printf '%s' "$TABLES_JSON" | jq -r '.[] | select(.files_without_split_offsets > 0) | "- \(.name): \(.files_without_split_offsets) files have no split_offsets; row-group count is a lower bound"'
  printf '%s' "$TABLES_JSON" | jq -r '.[] | (([.filter_column_files_missing_bounds[]] | add) // 0) as $m | select($m > 0) | "- \(.name): \($m) files are missing a bound on at least one filter column"'
} >"$OUT_MD"

cat "$OUT_MD"

printf '\nbench-seed: inventory JSON: %s\n' "${OUT_JSON#"$ROOT_DIR"/}"
printf 'bench-seed: inventory MD:   %s\n' "${OUT_MD#"$ROOT_DIR"/}"

if [ "$(printf '%s' "$D3_JSON" | jq -r '.enough_files_for_file_level_pruning')" != "true" ]; then
  warn "D3: lineitem has fewer than ${MIN_LINEITEM_FILES} files. File-level pruning may not be observable; propose a smaller target file size in PLAN D3 before continuing."
fi

if [ "$POWER_SUSPECT" = "true" ]; then
  warn "seed ran on battery power; record the duration as suspect and re-run on AC power for a clean number"
fi
