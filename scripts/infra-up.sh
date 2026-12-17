#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0

# Start PostgreSQL, RustFS and Polaris, bootstrap the catalog/bucket, then start Trino.
# Keeps the startup order required because Trino loads its Iceberg catalog from Polaris.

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

compose() {
  docker compose --env-file "$ENV_FILE" "$@"
}

bash "$ROOT_DIR/scripts/render-configs.sh"

echo 'Starting PostgreSQL, RustFS and Polaris...'
compose up -d postgres rustfs polaris
bash "$ROOT_DIR/scripts/wait-for-services.sh" postgres rustfs polaris

bash "$ROOT_DIR/scripts/bootstrap.sh"

echo 'Starting Trino...'
compose up -d trino
bash "$ROOT_DIR/scripts/wait-for-services.sh" trino

echo
echo 'Infrastructure is up. Next checks:'
echo '  make wait-for-services                    # all four services'
echo '  docker compose exec trino trino --execute "SHOW CATALOGS"'
