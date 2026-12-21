#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0
#
# Cross-artifact consistency checks: generated numbers resolve, and stale product claims do not
# reappear in the paper, white paper, presentation or explainer.

set -euo pipefail
cd "$(dirname "$0")/.."

test -s evidence/numbers.tex
test -s evidence/numbers.json
jq -e 'type == "object" and length > 0' evidence/numbers.json >/dev/null

# Every generated-style macro used by an artifact must be defined in the shared file.
used=$(
  grep -rhoE '\\(Adapter|Wide|Build|Agentic|Pilot|Sweep|Writer|SfTen|Taxi)[A-Za-z]+' \
    paper/sections whitepaper/main.tex presentation/sections video 2>/dev/null || true
)
if [[ -n "$used" ]]; then
  while IFS= read -r macro; do
    name=${macro#\\}
    grep -q "\\\\newcommand{\\\\${name}}" evidence/numbers.tex || {
      echo "undefined generated macro: $macro"
      exit 1
    }
  done < <(printf '%s\n' "$used" | sort -u)
fi

# Stale product claims and unsupported commands.
stale=(
  'apply --plan --confirm'
  'maintenance apply'
  'only then consider optional index artifacts'
  'LakeIndex applies layout changes as a two-phase plan and apply'
)
for pattern in "${stale[@]}"; do
  if grep -R -n -F --exclude-dir=__pycache__ "$pattern" \
      paper/sections whitepaper/main.tex presentation/sections video/scenes video/narration.md \
      video/storyboard.md >/dev/null 2>&1; then
    echo "stale artifact claim: $pattern"
    exit 1
  fi
done

# A lookup must never be described as an authoritative result, and the adapter as a plugin.
if grep -R -n -E 'stock (Trino|Spark) (consumes|uses) (LakeIndex )?sidecar' \
    paper/sections whitepaper/main.tex presentation/sections video/scenes >/dev/null 2>&1; then
  echo "unsupported stock-engine integration claim"
  exit 1
fi

echo "artifact checks passed"
