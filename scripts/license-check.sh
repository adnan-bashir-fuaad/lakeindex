#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0

# Phase L license gate (D45-D49).
# Checks, without the Python `reuse` tool:
#   1. sbt headerCheckAll      - Scala sources carry the short SPDX header;
#   2. sbt licenseReport       - every dependency row offers an allowed license, or is a
#                                reviewed empty-metadata exception recorded in LICENSING-AUDIT.md;
#   3. git ls-files            - every tracked file has an in-file SPDX tag, matches REUSE.toml
#                                (last matching annotation wins), or is a root legal text;
#                                every LicenseRef-* used has a text under LICENSES/.
# Usage: scripts/license-check.sh   (also available as `make license-check`).
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

fail=0

# Non-interactive shells may not have sbt or JDK 21 on PATH (same convention as the other scripts).
if command -v sbt >/dev/null 2>&1; then
  SBT="sbt"
elif [ -x "$HOME/Library/Application Support/Coursier/bin/sbt" ]; then
  SBT="$HOME/Library/Application Support/Coursier/bin/sbt"
else
  echo "license-check: sbt not found on PATH and not in the Coursier bin directory" >&2
  exit 1
fi
if [ -z "${JAVA_HOME:-}" ] && [ -d /opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home ]; then
  export JAVA_HOME=/opt/homebrew/opt/openjdk@21/libexec/openjdk.jdk/Contents/Home
fi

echo "license-check: headerCheckAll + licenseReport"
"$SBT" -batch headerCheckAll licenseReport

report="target/license-reports/dependency-licenses.csv"
if [ ! -s "$report" ]; then
  echo "license-check: missing dependency report: $report" >&2
  exit 1
fi

echo "license-check: screening $report"
if ! awk '
function parse_csv(line, f,   n, i, c, cur, q) {
  n = 0; cur = ""; q = 0
  for (i = 1; i <= length(line); i++) {
    c = substr(line, i, 1)
    if (q) {
      if (c == "\"") {
        if (substr(line, i + 1, 1) == "\"") { cur = cur "\""; i++ } else q = 0
      } else cur = cur c
    } else if (c == "\"") q = 1
    else if (c == ",") { f[++n] = cur; cur = "" }
    else cur = cur c
  }
  f[++n] = cur
  return n
}
function classify(label,   l) {
  l = tolower(label)
  if (l ~ /commons clause/) return "DENIED:Commons Clause"
  if (l ~ /sspl|server side public license/) return "DENIED:SSPL"
  if (l ~ /agpl|affero/) return "DENIED:AGPL"
  if (l ~ /business source|busl|(^|[^a-z])bsl([^a-z]|$)/) return "DENIED:BSL/BUSL"
  if (l ~ /noncommercial|non-commercial|non commercial|cc-by-nc/) return "DENIED:NonCommercial"
  if (l ~ /cddl/) return "ALLOWED:CDDL"
  if (l ~ /lgpl|lesser general public license/) return "DENIED:LGPL"
  if (l ~ /gpl|general public license/) return "DENIED:GPL"
  if (l ~ /apache/) return "ALLOWED:Apache"
  if (l ~ /mit/) return "ALLOWED:MIT"
  if (l ~ /bsd/) return "ALLOWED:BSD"
  if (l ~ /eclipse distribution license|(^|[^a-z])edl([^a-z]|$)/) return "ALLOWED:EDL"
  if (l ~ /eclipse public license|(^|[^a-z])epl([^a-z]|$)/) return "ALLOWED:EPL"
  if (l ~ /mozilla public license|(^|[^a-z])mpl([^a-z]|$)/) return "ALLOWED:MPL"
  if (l ~ /public domain/) return "ALLOWED:PublicDomain"
  if (l ~ /w3c/) return "ALLOWED:W3C"
  if (l ~ /jquery/) return "ALLOWED:jQuery"
  if (l ~ /unicode-3\.0/) return "ALLOWED:Unicode-3.0"
  if (l ~ /bouncy castle/) return "ALLOWED:BouncyCastle"
  return "UNKNOWN"
}
BEGIN {
  allow["org.apache.datasketches:datasketches-memory:3.0.2"] = "Apache-2.0 in jar META-INF/LICENSE (LICENSING-AUDIT section 4)"
  allow["org.apache.xbean:xbean-asm9-shaded:4.28"] = "Apache-2.0 in jar (LICENSING-AUDIT section 4)"
  allow["oro:oro:2.0.8"] = "Apache-1.1 in jar (LICENSING-AUDIT section 4)"
  total = 0; accepted = 0; failed = 0; skipped = 0; allowlisted = 0
}
NR == 1 { next }
{
  parse_csv($0, row)
  org = row[1]; name = row[2]; rev = row[3]; lic = row[4]
  key = org ":" name ":" rev
  total++
  if (org == "io.lakeindex") { skipped++; next }
  if (lic == "") {
    if (key in allow) { allowlisted++; accepted++; next }
    print "license-check: FAIL dependency " key ": no license metadata (not in the reviewed allowlist)" > "/dev/stderr"
    failed++; next
  }
  n = split(lic, labels, "; ")
  allowed = 0; reasons = ""
  for (i = 1; i <= n; i++) {
    gsub(/^ +| +$/, "", labels[i])
    if (labels[i] == "") continue
    verdict = classify(labels[i])
    if (reasons != "") reasons = reasons ", "
    reasons = reasons labels[i] " [" verdict "]"
    if (verdict ~ /^ALLOWED:/) allowed = 1
  }
  if (allowed) accepted++
  else {
    print "license-check: FAIL dependency " key ": " reasons > "/dev/stderr"
    failed++
  }
}
END {
  print "license-check: dependencies " total " rows: " accepted " accepted (" allowlisted " via empty-metadata allowlist, " skipped " first-party modules skipped), " failed " rejected"
  if (failed > 0) exit 1
}
' "$report"; then
  fail=1
fi

echo "license-check: checking file coverage"

ann_patterns=()
ann_regexes=()
ann_licenses=()
refs=""
add_ref() {
  case "$1" in
    LicenseRef-*) refs="${refs}$1"$'\n' ;;
  esac
}

glob_to_regex() {
  local pat="$1" out="" i=0 n=${#1} c
  while [ "$i" -lt "$n" ]; do
    c="${pat:$i:1}"
    if [ "$c" = "*" ]; then
      if [ "$((i + 1))" -lt "$n" ] && [ "${pat:$((i + 1)):1}" = "*" ]; then
        out="${out}.*"
        i=$((i + 2))
        continue
      else
        out="${out}[^/]*"
      fi
    elif [ "$c" = "?" ]; then
      out="${out}[^/]"
    else
      case "$c" in
        '.'|'+'|'('|')'|'['|']'|'{'|'}'|'^'|'$'|'|'|'\')
          out="${out}\\${c}" ;;
        *)
          out="${out}${c}" ;;
      esac
    fi
    i=$((i + 1))
  done
  printf '%s' "$out"
}

annotations="$(mktemp)"
trap 'rm -f "$annotations"' EXIT

if [ ! -f REUSE.toml ]; then
  echo "license-check: missing REUSE.toml" >&2
  exit 1
fi

awk '
function quoted(s) {
  sub(/^[^"]*"/, "", s)
  sub(/"[^"]*$/, "", s)
  return s
}
/^[[:space:]]*#/ { next }
/^[[:space:]]*$/ { next }
/^\[\[annotations\]\]/ { path = ""; lic = ""; next }
path == "" && /^path[[:space:]]*=/ { path = quoted($0); next }
/^SPDX-License-Identifier[[:space:]]*=/ {
  lic = quoted($0)
  if (path != "" && lic != "") print path "\t" lic
  next
}
' REUSE.toml > "$annotations"

while IFS=$'\t' read -r pat lic; do
  [ -n "$pat" ] || continue
  ann_patterns+=("$pat")
  ann_regexes+=("$(glob_to_regex "$pat")")
  ann_licenses+=("$lic")
  add_ref "$lic"
done < "$annotations"

file_count=0
in_file=0
annotated=0
legal=0

while IFS= read -r -d '' file; do
  file_count=$((file_count + 1))
  case "$file" in
    LICENSE|NOTICE|LICENSES/*)
      legal=$((legal + 1))
      continue
      ;;
  esac

  if head -10 "$file" | grep -q 'SPDX-License-Identifier:'; then
    spdx_id="$(head -10 "$file" | sed -n 's/.*SPDX-License-Identifier:[[:space:]]*\([^[:space:]]*\).*/\1/p' | head -1)"
    if [ -z "$spdx_id" ]; then
      echo "license-check: FAIL malformed SPDX-License-Identifier: $file" >&2
      fail=1
    else
      in_file=$((in_file + 1))
      add_ref "$spdx_id"
    fi
    continue
  fi

  matched=""
  for idx in "${!ann_patterns[@]}"; do
    if [[ "$file" =~ ^${ann_regexes[$idx]}$ ]]; then
      matched="${ann_licenses[$idx]}"
    fi
  done
  if [ -n "$matched" ]; then
    annotated=$((annotated + 1))
  else
    echo "license-check: FAIL no license declaration: $file" >&2
    fail=1
  fi
done < <(git ls-files -z)

ref_count=0
if [ -n "$refs" ]; then
  while IFS= read -r ref; do
    [ -n "$ref" ] || continue
    ref_count=$((ref_count + 1))
    if ! compgen -G "LICENSES/${ref}.*" >/dev/null; then
      echo "license-check: FAIL missing LICENSES/ text for $ref" >&2
      fail=1
    fi
  done < <(printf '%s' "$refs" | sort -u)
fi

echo "license-check: $file_count tracked files: $in_file in-file SPDX, $annotated via REUSE.toml, $legal legal texts; $ref_count LicenseRef-* resolved"

if [ "$fail" -ne 0 ]; then
  echo "license-check: FAILED" >&2
  exit 1
fi
echo "license-check: OK"
