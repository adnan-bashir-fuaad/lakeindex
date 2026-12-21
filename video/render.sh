#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0
# Render the LakeIndex explainer: ./video/render.sh ql | final
set -euo pipefail

VIDEO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$VIDEO_DIR"

mode="${1:-ql}"
case "$mode" in
  ql|final) ;;
  *) echo "usage: ./video/render.sh [ql|final]" >&2; exit 2 ;;
esac

PY="$VIDEO_DIR/.venv/bin/python"
MANIM="$VIDEO_DIR/.venv/bin/manim"
if [[ ! -x "$PY" || ! -x "$MANIM" ]]; then
  echo "missing video/.venv; install with: python3.12 -m venv video/.venv && video/.venv/bin/python -m pip install -r video/requirements.txt" >&2
  exit 1
fi

LOG_DIR="$VIDEO_DIR/out/logs"
MEDIA_DIR="$VIDEO_DIR/media"
OUT_DIR="$VIDEO_DIR/out/$mode"
mkdir -p "$LOG_DIR" "$MEDIA_DIR" "$OUT_DIR"

if ! "$PY" "$VIDEO_DIR/style.py" voice > "$LOG_DIR/voice.log" 2>&1; then
  echo "narration generation failed"; tail -15 "$LOG_DIR/voice.log"; exit 1
fi

files=(s1_hook s2_parquet s3_iceberg s4_funnel s5_lakeindex s6_lookup s6_evaluation s7_takeaways)
classes=(Scene1Hook Scene2Parquet Scene3Iceberg Scene4Funnel Scene5LakeIndex Scene6Lookup Scene6Evaluation Scene7Takeaways)
if [[ "$mode" == "ql" ]]; then
  quality=(-ql)
else
  quality=(-r 1920,1080 --fps 30)
fi

mp4s=()
for i in "${!files[@]}"; do
  file="${files[$i]}"
  cls="${classes[$i]}"
  log="$LOG_DIR/${file}_${mode}.log"
  if ! "$MANIM" "${quality[@]}" --disable_caching --media_dir "$MEDIA_DIR" "scenes/$file.py" "$cls" > "$log" 2>&1; then
    echo "render failed: $file"; tail -15 "$log"; exit 1
  fi
  mp4="$(ls -t "$MEDIA_DIR"/videos/"$file"/*/"$cls.mp4" 2>/dev/null | head -n 1 || true)"
  if [[ -z "$mp4" ]]; then
    echo "missing render output for $file"; exit 1
  fi
  mp4s+=("$mp4")
  echo "rendered $file"
done

list="$OUT_DIR/concat.txt"
: > "$list"
for mp4 in "${mp4s[@]}"; do
  printf "file '%s'\n" "$mp4" >> "$list"
done
output="$OUT_DIR/lakeindex-explainer-${mode}.mp4"
if ! ffmpeg -nostdin -y -loglevel error -f concat -safe 0 -i "$list" -c copy "$output" > "$LOG_DIR/concat_${mode}.log" 2>&1; then
  echo "concatenation failed"; tail -15 "$LOG_DIR/concat_${mode}.log"; exit 1
fi
echo "wrote $output"
