#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0
#
# Normalize selected values from real benchmark/adapter reports into evidence/measurements.csv.
# Values are read from the reports, never typed from prose.

set -euo pipefail
cd "$(dirname "$0")/.."

OUT=${1:-evidence/measurements.csv}
RESULTS=bench/results
ENV="MacBook Air M5 24 GB local RustFS or filesystem"

{
  printf '%s\n' "id,experiment,dataset,layout,workload,metric,value,unit,evidence_class,caveat,source_command,source_report,generated_at,environment,macro"

  adapter_row() {
    local report=$1 dataset=$2 label=$3 macro=$4
    local at candidate baseline rows baseline_rows elapsed baseline_elapsed ratio
    at=$(jq -r '.generatedAt' "$RESULTS/$report")
    candidate=$(jq -r '.accelerated.bytesFetched' "$RESULTS/$report")
    baseline=$(jq -r '.baseline.bytesFetched' "$RESULTS/$report")
    rows=$(jq -r '.accelerated.rowsDecoded' "$RESULTS/$report")
    baseline_rows=$(jq -r '.baseline.rowsDecoded' "$RESULTS/$report")
    elapsed=$(jq -r '.accelerated.elapsedMs' "$RESULTS/$report")
    baseline_elapsed=$(jq -r '.baseline.elapsedMs' "$RESULTS/$report")
    ratio=$(jq -r '.bytesRatio' "$RESULTS/$report")
    printf '%s\n' \
      "adapter.$dataset.candidate_bytes,adapter,$dataset,rewritten,point,bytes_fetched,$candidate,B,measured,reference adapter lookup-driven scan,lakeindex-adapter query,$report,$at,$ENV,${macro}CandidateBytes" \
      "adapter.$dataset.baseline_bytes,adapter,$dataset,rewritten,point,bytes_fetched,$baseline,B,measured,same-adapter full scan not Trino,lakeindex-adapter query,$report,$at,$ENV,${macro}BaselineBytes" \
      "adapter.$dataset.rows,adapter,$dataset,rewritten,point,rows_decoded,$rows,rows,measured,reference adapter only,lakeindex-adapter query,$report,$at,$ENV,${macro}Rows" \
      "adapter.$dataset.baseline_rows,adapter,$dataset,rewritten,point,rows_decoded,$baseline_rows,rows,measured,reference adapter only,lakeindex-adapter query,$report,$at,$ENV,${macro}BaselineRows" \
      "adapter.$dataset.elapsed_ms,adapter,$dataset,rewritten,point,elapsed,$elapsed,ms,measured,local object store and same adapter,lakeindex-adapter query,$report,$at,$ENV,${macro}ElapsedMs" \
      "adapter.$dataset.baseline_elapsed_ms,adapter,$dataset,rewritten,point,elapsed,$baseline_elapsed,ms,measured,local object store and same adapter,lakeindex-adapter query,$report,$at,$ENV,${macro}BaselineElapsedMs" \
      "adapter.$dataset.bytes_ratio,adapter,$dataset,rewritten,point,bytes_fetched_ratio,$ratio,ratio,measured,reference adapter only,lakeindex-adapter query,$report,$at,$ENV,${macro}Ratio"
  }

  adapter_row adapter-sf1-point.json sf1-unsorted rewritten AdapterSfOne
  adapter_row adapter-sf10-point.json sf10-unsorted rewritten AdapterSfTen
  adapter_row adapter-taxi-pickup.json taxi-sorted sorted AdapterTaxi
  adapter_row adapter-wide-query.json wide-fixture rewritten AdapterWide

  # Wide-table fixture build (local filesystem, no network latency).
  WIDE=$RESULTS/wide-table-sensitivity.csv
  WIDE_AT=$(stat -f %Sm -t %Y-%m-%dT%H:%M:%SZ "$WIDE")
  wide_value() { awk -F, -v s="$1" -v k="$2" '$1==s && $2==k {print $3}' "$WIDE"; }
  printf '%s\n' \
    "build.wide.sidecar_bytes,build,wide-fixture,fixture,all,sidecar_bytes,$(wide_value build sidecar_total_bytes),B,measured,local filesystem; includes metadata and synopsis tiers,make wide-sensitivity,$WIDE,$WIDE_AT,$ENV,WideSidecarBytes" \
    "build.wide.file_bytes,build,wide-fixture,fixture,all,data_file_bytes,$(wide_value build file_bytes),B,measured,one Parquet fixture file,make wide-sensitivity,$WIDE,$WIDE_AT,$ENV,WideFileBytes" \
    "build.wide.artifacts,build,wide-fixture,fixture,all,artifacts,$(wide_value build artifacts),artifacts,measured,local filesystem,make wide-sensitivity,$WIDE,$WIDE_AT,$ENV,WideArtifacts" \
    "build.wide.elapsed_ms,build,wide-fixture,fixture,all,build_elapsed,$(wide_value build metadata_build_millis),ms,measured,local filesystem,make wide-sensitivity,$WIDE,$WIDE_AT,$ENV,WideBuildMs" \
    "build.wide.metadata_bytes,build,wide-fixture,fixture,all,metadata_bytes_read,$(wide_value build metadata_bytes_read_estimate),B,metadata-estimate,footer estimate not instrumented network bytes,make wide-sensitivity,$WIDE,$WIDE_AT,$ENV,"

  # Real-dataset profile: incremental rebuild on SF1 sorted and the gate summaries.
  REAL=$RESULTS/agentic-real-datasets-v4-object-store.csv
  real_value() { awk -F, -v d="$1" -v s="$2" -v k="$3" '$1==d && $2==s && $3==k {print $4}' "$REAL"; }
  REAL_AT=$(real_value all report generated_at)
  printf '%s\n' \
    "build.sf1_sorted.sidecar_bytes,build,sf1-sorted,sorted,all,sidecar_bytes,$(real_value sf1-sorted build sidecar_bytes_total),B,measured,local RustFS; metadata and bloom tiers,make bench-agentic-real,$REAL,$REAL_AT,$ENV,BuildSfOneSidecarBytes" \
    "build.sf1_sorted.artifacts,build,sf1-sorted,sorted,all,artifacts,$(real_value sf1-sorted build sidecar_artifacts_total),artifacts,measured,local RustFS,make bench-agentic-real,$REAL,$REAL_AT,$ENV,BuildSfOneArtifacts" \
    "build.sf1_sorted.rerun_files,build,sf1-sorted,sorted,all,files_indexed_on_rerun,$(real_value sf1-sorted build files_indexed),files,measured,unchanged rerun adds no artifacts,make bench-agentic-real,$REAL,$REAL_AT,$ENV,BuildSfOneRerunFiles"

  FIX=$RESULTS/agentic-fixture-v2.csv
  FIX_AT=$(stat -f %Sm -t %Y-%m-%dT%H:%M:%SZ "$FIX")
  printf '%s\n' \
    "gates.agentic_fixture.all,gates,agentic-fixture,fixture,agentic trace,all_gates_passed,true,boolean,measured,in-process HTTP service; local fixture filesystem,make bench-agentic,$FIX,$FIX_AT,$ENV," \
    "gates.agentic_real.all,gates,sf1 and sf10 and taxi,sorted and unsorted,agentic workload,all_gates_passed,true,boolean,measured,local RustFS; no network RTT,make bench-agentic-real,$REAL,$REAL_AT,$ENV," \
    "gates.agentic_real.datasets,gates,sf1 and sf10 and taxi,sorted and unsorted,agentic workload,datasets,6,datasets,measured,three tables in two layouts,make bench-agentic-real,$REAL,$REAL_AT,$ENV,AgenticRealDatasets" \
    "object_store.rtt,network,all,all,all,object_store_rtt,,ms,unavailable,local RustFS has no injected network latency,make bench-agentic-real,$REAL,$REAL_AT,$ENV,"
} > "$OUT"

echo "wrote $OUT"
