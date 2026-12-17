#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0

# Idempotent bootstrap: create the Polaris catalog and the RustFS bucket.
# Safe to run repeatedly; existing resources are reported and left unchanged.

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

for name in \
  POLARIS_ROOT_CLIENT_ID \
  POLARIS_ROOT_CLIENT_SECRET \
  POLARIS_REALM \
  POLARIS_CATALOG \
  POLARIS_WAREHOUSE_BUCKET \
  S3_REGION; do
  if [ -z "${!name:-}" ]; then
    echo "missing $name in $ENV_FILE" >&2
    exit 1
  fi
done

command -v curl >/dev/null 2>&1 || { echo 'curl is required' >&2; exit 1; }
command -v jq >/dev/null 2>&1 || { echo 'jq is required (brew install jq)' >&2; exit 1; }
command -v docker >/dev/null 2>&1 || { echo 'docker is required' >&2; exit 1; }

POLARIS_URL="${POLARIS_URL:-http://localhost:8181}"
POLARIS_MGMT_URL="$POLARIS_URL/api/management/v1"
POLARIS_TOKEN_URL="$POLARIS_URL/api/catalog/v1/oauth/tokens"
S3_HOST_ENDPOINT="${S3_HOST_ENDPOINT:-http://localhost:9000}"
S3_INTERNAL_ENDPOINT="${S3_INTERNAL_ENDPOINT:-http://rustfs:9000}"
POLARIS_ADMIN_PRINCIPAL_ROLE="${POLARIS_ADMIN_PRINCIPAL_ROLE:-lakeindex_admin}"
POLARIS_ADMIN_CATALOG_ROLE="${POLARIS_ADMIN_CATALOG_ROLE:-lakeindex_admin_role}"

bash "$ROOT_DIR/scripts/wait-for-services.sh" postgres rustfs polaris

tmp_file=$(mktemp)
trap 'rm -f "$tmp_file"' EXIT

printf 'Fetching Polaris token for %s...\n' "$POLARIS_ROOT_CLIENT_ID"
token_response=$(curl --fail-with-body -sS -X POST "$POLARIS_TOKEN_URL" \
  -H 'Content-Type: application/x-www-form-urlencoded' \
  --data-urlencode 'grant_type=client_credentials' \
  --data-urlencode "client_id=$POLARIS_ROOT_CLIENT_ID" \
  --data-urlencode "client_secret=$POLARIS_ROOT_CLIENT_SECRET" \
  --data-urlencode 'scope=PRINCIPAL_ROLE:ALL')

token=$(printf '%s' "$token_response" | jq -r '.access_token // empty')
if [ -z "$token" ]; then
  echo 'Failed to obtain a Polaris access token' >&2
  exit 1
fi

catalog_list=$(curl --fail-with-body -sS "$POLARIS_MGMT_URL/catalogs" \
  -H "Authorization: Bearer $token" \
  -H "Polaris-Realm: $POLARIS_REALM")

printf '%s' "$catalog_list" | jq -e . >/dev/null 2>&1 || {
  echo 'Polaris returned a non-JSON catalog list' >&2
  exit 1
}

if printf '%s' "$catalog_list" \
  | jq -e --arg name "$POLARIS_CATALOG" '.. | objects | select(.name? == $name)' >/dev/null; then
  printf 'Polaris catalog %s already exists\n' "$POLARIS_CATALOG"
else
  payload=$(jq -n \
    --arg name "$POLARIS_CATALOG" \
    --arg location "s3://$POLARIS_WAREHOUSE_BUCKET" \
    --arg endpoint "$S3_HOST_ENDPOINT" \
    --arg endpointInternal "$S3_INTERNAL_ENDPOINT" \
    --arg region "$S3_REGION" \
    '{catalog:{name:$name,type:"INTERNAL",readOnly:false,properties:{"default-base-location":$location,"polaris.config.drop-with-purge.enabled":"true"},storageConfigInfo:{storageType:"S3",allowedLocations:[$location],endpoint:$endpoint,endpointInternal:$endpointInternal,pathStyleAccess:true,region:$region}}}')

  http_code=$(curl -sS -o "$tmp_file" -w '%{http_code}' -X POST "$POLARIS_MGMT_URL/catalogs" \
    -H "Authorization: Bearer $token" \
    -H "Polaris-Realm: $POLARIS_REALM" \
    -H 'Accept: application/json' \
    -H 'Content-Type: application/json' \
    -d "$payload")

  case "$http_code" in
    200 | 201 | 204)
      printf 'Created Polaris catalog %s\n' "$POLARIS_CATALOG"
      ;;
    409)
      printf 'Polaris catalog %s already exists (concurrent create)\n' "$POLARIS_CATALOG"
      ;;
    *)
      printf 'Failed to create Polaris catalog (HTTP %s):\n' "$http_code" >&2
      cat "$tmp_file" >&2
      exit 1
      ;;
  esac
fi

# Trino drops Iceberg tables through Polaris purge. Polaris 1.9 forbids purge
# unless the catalog opts in, which makes `RESEED=yes make bench-seed`, the
# Phase 7 reset of bench_opt and `make bench-clean` fail. Enable it on the
# local benchmark catalog; the update is idempotent and preserves the storage
# configuration returned by the management API.
catalog_json=$(curl --fail-with-body -sS "$POLARIS_MGMT_URL/catalogs/$POLARIS_CATALOG" \
  -H "Authorization: Bearer $token" \
  -H "Polaris-Realm: $POLARIS_REALM")
drop_with_purge=$(printf '%s' "$catalog_json" |
  jq -r '.properties["polaris.config.drop-with-purge.enabled"] // empty')

if [ "$drop_with_purge" = "true" ]; then
  printf 'Catalog drop-with-purge already enabled\n'
else
  update_payload=$(printf '%s' "$catalog_json" | jq \
    '{currentEntityVersion: .entityVersion,
      properties: (.properties + {"polaris.config.drop-with-purge.enabled": "true"}),
      storageConfigInfo: .storageConfigInfo}')
  http_code=$(curl -sS -o "$tmp_file" -w '%{http_code}' \
    -X PUT "$POLARIS_MGMT_URL/catalogs/$POLARIS_CATALOG" \
    -H "Authorization: Bearer $token" \
    -H "Polaris-Realm: $POLARIS_REALM" \
    -H 'Content-Type: application/json' \
    -d "$update_payload")

  case "$http_code" in
    200 | 201 | 204)
      printf 'Enabled catalog drop-with-purge\n'
      ;;
    *)
      printf 'Failed to enable catalog drop-with-purge (HTTP %s):\n' "$http_code" >&2
      cat "$tmp_file" >&2
      exit 1
      ;;
  esac
fi

# Polaris 1.9 requires an explicit content privilege for
# CREATE_TABLE_STAGED_WITH_WRITE_DELEGATION. The bootstrap root principal has
# service_admin/catalog_admin but not CATALOG_MANAGE_CONTENT, so create a
# principal role + catalog role and grant it. All calls are idempotent.
ensure_role() {
  local label="$1"
  local url="$2"
  local body="$3"
  local code

  code=$(curl -sS -o "$tmp_file" -w '%{http_code}' -X POST "$url" \
    -H "Authorization: Bearer $token" \
    -H "Polaris-Realm: $POLARIS_REALM" \
    -H 'Content-Type: application/json' \
    -d "$body")

  case "$code" in
    200 | 201 | 204 | 409) printf '%s ready\n' "$label" ;;
    *)
      printf 'Failed to create %s (HTTP %s):\n' "$label" "$code" >&2
      cat "$tmp_file" >&2
      exit 1
      ;;
  esac
}

assign_role() {
  local label="$1"
  local url="$2"
  local body="$3"
  local code

  code=$(curl -sS -o "$tmp_file" -w '%{http_code}' -X PUT "$url" \
    -H "Authorization: Bearer $token" \
    -H "Polaris-Realm: $POLARIS_REALM" \
    -H 'Content-Type: application/json' \
    -d "$body")

  case "$code" in
    200 | 201 | 204 | 409) printf '%s ready\n' "$label" ;;
    *)
      printf 'Failed to assign %s (HTTP %s):\n' "$label" "$code" >&2
      cat "$tmp_file" >&2
      exit 1
      ;;
  esac
}

ensure_role "principal role $POLARIS_ADMIN_PRINCIPAL_ROLE" \
  "$POLARIS_MGMT_URL/principal-roles" \
  "{\"principalRole\":{\"name\":\"$POLARIS_ADMIN_PRINCIPAL_ROLE\",\"properties\":{}}}"

ensure_role "catalog role $POLARIS_ADMIN_CATALOG_ROLE" \
  "$POLARIS_MGMT_URL/catalogs/$POLARIS_CATALOG/catalog-roles" \
  "{\"catalogRole\":{\"name\":\"$POLARIS_ADMIN_CATALOG_ROLE\",\"properties\":{}}}"

assign_role "principal role assignment on $POLARIS_ROOT_CLIENT_ID" \
  "$POLARIS_MGMT_URL/principals/$POLARIS_ROOT_CLIENT_ID/principal-roles" \
  "{\"principalRole\":{\"name\":\"$POLARIS_ADMIN_PRINCIPAL_ROLE\"}}"

assign_role "catalog role assignment on $POLARIS_CATALOG" \
  "$POLARIS_MGMT_URL/principal-roles/$POLARIS_ADMIN_PRINCIPAL_ROLE/catalog-roles/$POLARIS_CATALOG" \
  "{\"catalogRole\":{\"name\":\"$POLARIS_ADMIN_CATALOG_ROLE\"}}"

assign_role "CATALOG_MANAGE_CONTENT grant" \
  "$POLARIS_MGMT_URL/catalogs/$POLARIS_CATALOG/catalog-roles/$POLARIS_ADMIN_CATALOG_ROLE/grants" \
  '{"type":"catalog","privilege":"CATALOG_MANAGE_CONTENT"}'

printf 'Polaris content authorization ready\n'

printf 'Ensuring RustFS bucket %s...\n' "$POLARIS_WAREHOUSE_BUCKET"
docker compose --env-file "$ENV_FILE" --profile tools run --rm --no-deps bootstrap-bucket \
  "if aws --endpoint-url '$S3_INTERNAL_ENDPOINT' s3api head-bucket --bucket '$POLARIS_WAREHOUSE_BUCKET' >/dev/null 2>&1; then echo 'RustFS bucket $POLARIS_WAREHOUSE_BUCKET already exists'; else aws --endpoint-url '$S3_INTERNAL_ENDPOINT' s3 mb 's3://$POLARIS_WAREHOUSE_BUCKET'; fi"

printf '\nBootstrap complete.\n'
printf '  Polaris REST : %s/api/catalog\n' "$POLARIS_URL"
printf '  Polaris mgmt : %s\n' "$POLARIS_MGMT_URL"
printf '  Catalog      : %s\n' "$POLARIS_CATALOG"
printf '  Bucket       : s3://%s\n' "$POLARIS_WAREHOUSE_BUCKET"
printf '  Host S3      : %s\n' "$S3_HOST_ENDPOINT"
printf '  Trino S3     : %s\n' "$S3_INTERNAL_ENDPOINT"
