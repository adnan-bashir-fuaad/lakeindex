#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0

# Stop containers but keep named volumes (seeded data survives; CLAUDE.md §1).

set -euo pipefail

ROOT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
ENV_FILE="${ENV_FILE:-$ROOT_DIR/.env}"
VERSIONS_FILE="$ROOT_DIR/versions.env"

[ -f "$VERSIONS_FILE" ] || { echo "missing $VERSIONS_FILE" >&2; exit 1; }
[ -f "$ENV_FILE" ] || { echo "missing $ENV_FILE; copy .env.example to .env" >&2; exit 1; }

set -a
# shellcheck disable=SC1090
. "$VERSIONS_FILE"
# shellcheck disable=SC1090
. "$ENV_FILE"
set +a

docker compose --env-file "$ENV_FILE" down --remove-orphans
echo 'Containers stopped; named volumes kept.'
