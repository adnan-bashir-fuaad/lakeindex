#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0

# Wait for selected services to become reachable. With no arguments, waits for all.
# Usage: scripts/wait-for-services.sh [postgres] [rustfs] [polaris] [trino]

set -u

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

TIMEOUT_SECONDS="${WAIT_TIMEOUT_SECONDS:-300}"
INTERVAL_SECONDS="${WAIT_INTERVAL_SECONDS:-2}"

compose() {
  docker compose --env-file "$ENV_FILE" "$@"
}

check_postgres() {
  compose exec -T postgres pg_isready -U "$POSTGRES_USER" -d "$POSTGRES_DB" >/dev/null 2>&1
}

check_rustfs() {
  curl -fsS http://localhost:9000/health >/dev/null 2>&1
}

check_polaris() {
  curl -fsS http://localhost:8182/q/health >/dev/null 2>&1
}

check_trino() {
  # /v1/info returns 200 while the server is still initializing.
  curl -fsS http://localhost:8080/v1/info 2>/dev/null | jq -e '.starting == false' >/dev/null 2>&1
}

wait_for() {
  local name="$1"
  local check="$2"
  local start=$SECONDS

  printf 'Waiting for %s' "$name"
  until "$check"; do
    if (( SECONDS - start >= TIMEOUT_SECONDS )); then
      printf ' timed out after %ss\n' "$TIMEOUT_SECONDS"
      return 1
    fi
    printf '.'
    sleep "$INTERVAL_SECONDS"
  done
  printf ' ready\n'
}

services=("$@")
if [ ${#services[@]} -eq 0 ]; then
  services=(postgres rustfs polaris trino)
fi

for service in "${services[@]}"; do
  case "$service" in
    postgres)
      wait_for postgres check_postgres || { compose ps; compose logs --tail=50 postgres; exit 1; }
      ;;
    rustfs)
      wait_for rustfs check_rustfs || { compose ps; compose logs --tail=50 rustfs; exit 1; }
      ;;
    polaris)
      wait_for polaris check_polaris || { compose ps; compose logs --tail=50 polaris; exit 1; }
      ;;
    trino)
      wait_for trino check_trino || { compose ps; compose logs --tail=50 trino; exit 1; }
      ;;
    *)
      echo "unknown service: $service" >&2
      exit 1
      ;;
  esac
done
