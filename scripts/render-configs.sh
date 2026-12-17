#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0

# Render the Trino Iceberg catalog config from the local-only .env values.
# The generated file contains credentials and is gitignored.

set -euo pipefail

ROOT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
ENV_FILE="${ENV_FILE:-$ROOT_DIR/.env}"
VERSIONS_FILE="$ROOT_DIR/versions.env"
TEMPLATE="$ROOT_DIR/infra/trino/catalog/iceberg.properties.template"
OUTPUT_DIR="$ROOT_DIR/infra/generated/trino"
OUTPUT="$OUTPUT_DIR/iceberg.properties"

[ -f "$VERSIONS_FILE" ] || { echo "missing $VERSIONS_FILE" >&2; exit 1; }
[ -f "$ENV_FILE" ] || { echo "missing $ENV_FILE; copy .env.example to .env" >&2; exit 1; }
[ -f "$TEMPLATE" ] || { echo "missing $TEMPLATE" >&2; exit 1; }

set -a
# shellcheck disable=SC1090
. "$VERSIONS_FILE"
# shellcheck disable=SC1090
. "$ENV_FILE"
set +a

required=(POLARIS_CATALOG POLARIS_CLIENT_ID POLARIS_CLIENT_SECRET POLARIS_REALM S3_REGION)
for name in "${required[@]}"; do
  if [ -z "${!name:-}" ]; then
    echo "missing $name in $ENV_FILE" >&2
    exit 1
  fi
done

escape_sed() {
  printf '%s' "$1" | sed -e 's/[&|\\]/\\&/g'
}

umask 077
mkdir -p "$OUTPUT_DIR"
sed \
  -e "s|\${POLARIS_CATALOG}|$(escape_sed "$POLARIS_CATALOG")|g" \
  -e "s|\${POLARIS_CLIENT_ID}|$(escape_sed "$POLARIS_CLIENT_ID")|g" \
  -e "s|\${POLARIS_CLIENT_SECRET}|$(escape_sed "$POLARIS_CLIENT_SECRET")|g" \
  -e "s|\${POLARIS_REALM}|$(escape_sed "$POLARIS_REALM")|g" \
  -e "s|\${S3_REGION}|$(escape_sed "$S3_REGION")|g" \
  "$TEMPLATE" > "$OUTPUT"
chmod 600 "$OUTPUT"

printf 'Rendered %s\n' "$OUTPUT"
