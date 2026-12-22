#!/usr/bin/env bash
# SPDX-FileCopyrightText: 2026 Adnan Bashir
# SPDX-License-Identifier: Apache-2.0

# One-shot Compose bootstrap job for the local quickstart stack (PLAN-quickstart
# Phase 1). Runs inside the pinned AWS CLI image after the object store, registry and
# Polaris catalog are healthy, before the LakeIndex service starts:
#   1. creates the object-store bucket,
#   2. creates the Polaris catalog (S3 storage config, path-style, internal and host
#      endpoints) and enables drop-with-purge,
#   3. creates the role grants required by Polaris 1.9 for content writes.
# Safe to run repeatedly. No secret or access token is printed.

set -euo pipefail

for name in \
  POLARIS_ROOT_CLIENT_ID \
  POLARIS_ROOT_CLIENT_SECRET \
  POLARIS_REALM \
  POLARIS_CATALOG \
  POLARIS_WAREHOUSE_BUCKET \
  S3_REGION \
  S3_INTERNAL_ENDPOINT; do
  if [ -z "${!name:-}" ]; then
    echo "bootstrap: missing $name" >&2
    exit 1
  fi
done

POLARIS_URL="${POLARIS_URL:-http://catalog:8181}"
POLARIS_MGMT_URL="$POLARIS_URL/api/management/v1"
POLARIS_TOKEN_URL="$POLARIS_URL/api/catalog/v1/oauth/tokens"
POLARIS_ADMIN_PRINCIPAL_ROLE="${POLARIS_ADMIN_PRINCIPAL_ROLE:-quickstart_admin}"
POLARIS_ADMIN_CATALOG_ROLE="${POLARIS_ADMIN_CATALOG_ROLE:-quickstart_admin_role}"

wait_url() {
  local label="$1"
  local url="$2"
  local timeout="${3:-120}"
  local start=$SECONDS

  printf 'bootstrap: waiting for %s' "$label"
  until curl -fsS -m 2 "$url" >/dev/null 2>&1; do
    if (( SECONDS - start >= timeout )); then
      printf ' timed out after %ss\n' "$timeout" >&2
      return 1
    fi
    printf '.'
    sleep 2
  done
  printf ' ready\n'
}

wait_url "object store" "http://object-store:9000/health"
wait_url "catalog" "http://catalog:8182/q/health"

printf 'bootstrap: ensuring bucket %s\n' "$POLARIS_WAREHOUSE_BUCKET"
if aws --endpoint-url "$S3_INTERNAL_ENDPOINT" s3api head-bucket \
  --bucket "$POLARIS_WAREHOUSE_BUCKET" >/dev/null 2>&1; then
  printf 'bootstrap: bucket %s already exists\n' "$POLARIS_WAREHOUSE_BUCKET"
else
  aws --endpoint-url "$S3_INTERNAL_ENDPOINT" s3 mb "s3://$POLARIS_WAREHOUSE_BUCKET" >/dev/null
  printf 'bootstrap: created bucket %s\n' "$POLARIS_WAREHOUSE_BUCKET"
fi

tmp_file=$(mktemp)
trap 'rm -f "$tmp_file"' EXIT

printf 'bootstrap: fetching Polaris token for %s\n' "$POLARIS_ROOT_CLIENT_ID"
token=""
attempt=0
while [ -z "$token" ] && [ "$attempt" -lt 30 ]; do
  http_code=$(curl -sS -o "$tmp_file" -w '%{http_code}' -X POST "$POLARIS_TOKEN_URL" \
    -H 'Content-Type: application/x-www-form-urlencoded' \
    --data-urlencode 'grant_type=client_credentials' \
    --data-urlencode "client_id=$POLARIS_ROOT_CLIENT_ID" \
    --data-urlencode "client_secret=$POLARIS_ROOT_CLIENT_SECRET" \
    --data-urlencode 'scope=PRINCIPAL_ROLE:ALL' || true)
  token=$(jq -r '.access_token // empty' "$tmp_file" 2>/dev/null || true)
  if [ -z "$token" ]; then
    attempt=$((attempt + 1))
    [ "$attempt" -lt 30 ] && sleep 1
  fi
done
if [ -z "$token" ]; then
  printf 'bootstrap: failed to obtain Polaris token (HTTP %s)\n' "${http_code:-?}" >&2
  exit 1
fi

catalog_list=$(curl --fail-with-body -sS "$POLARIS_MGMT_URL/catalogs" \
  -H "Authorization: Bearer $token" \
  -H "Polaris-Realm: $POLARIS_REALM")

if printf '%s' "$catalog_list" \
  | jq -e --arg name "$POLARIS_CATALOG" '.. | objects | select(.name? == $name)' >/dev/null; then
  printf 'bootstrap: Polaris catalog %s already exists\n' "$POLARIS_CATALOG"
else
  # Only endpointInternal is set: Polaris uses it for its own S3 calls and does not send an
  # s3.endpoint override to clients, so host clients (PyIceberg/DuckDB) use their host
  # endpoint and the LakeIndex container uses http://object-store:9000 (PLAN D10).
  payload=$(jq -n \
    --arg name "$POLARIS_CATALOG" \
    --arg location "s3://$POLARIS_WAREHOUSE_BUCKET" \
    --arg endpointInternal "$S3_INTERNAL_ENDPOINT" \
    --arg region "$S3_REGION" \
    '{catalog:{name:$name,type:"INTERNAL",readOnly:false,properties:{"default-base-location":$location,"polaris.config.drop-with-purge.enabled":"true"},storageConfigInfo:{storageType:"S3",allowedLocations:[$location],endpointInternal:$endpointInternal,pathStyleAccess:true,region:$region}}}')

  http_code=$(curl -sS -o "$tmp_file" -w '%{http_code}' -X POST "$POLARIS_MGMT_URL/catalogs" \
    -H "Authorization: Bearer $token" \
    -H "Polaris-Realm: $POLARIS_REALM" \
    -H 'Accept: application/json' \
    -H 'Content-Type: application/json' \
    -d "$payload")

  case "$http_code" in
    200 | 201 | 204)
      printf 'bootstrap: created Polaris catalog %s\n' "$POLARIS_CATALOG"
      ;;
    409)
      printf 'bootstrap: Polaris catalog %s already exists (concurrent create)\n' "$POLARIS_CATALOG"
      ;;
    *)
      printf 'bootstrap: failed to create Polaris catalog (HTTP %s):\n' "$http_code" >&2
      cat "$tmp_file" >&2
      exit 1
      ;;
  esac
fi

catalog_json=$(curl --fail-with-body -sS "$POLARIS_MGMT_URL/catalogs/$POLARIS_CATALOG" \
  -H "Authorization: Bearer $token" \
  -H "Polaris-Realm: $POLARIS_REALM")
catalog_ready=$(printf '%s' "$catalog_json" | jq -r --arg internal "$S3_INTERNAL_ENDPOINT" '
  (.properties["polaris.config.drop-with-purge.enabled"] == "true") and
  ((.storageConfigInfo.endpoint // null) == null) and
  (.storageConfigInfo.endpointInternal == $internal)')

if [ "$catalog_ready" = "true" ]; then
  printf 'bootstrap: catalog drop-with-purge and storage config ready\n'
else
  update_payload=$(printf '%s' "$catalog_json" | jq --arg internal "$S3_INTERNAL_ENDPOINT" \
    '{currentEntityVersion: .entityVersion,
      properties: (.properties + {"polaris.config.drop-with-purge.enabled": "true"}),
      storageConfigInfo: ((.storageConfigInfo + {endpointInternal: $internal}) | del(.endpoint))}')
  http_code=$(curl -sS -o "$tmp_file" -w '%{http_code}' \
    -X PUT "$POLARIS_MGMT_URL/catalogs/$POLARIS_CATALOG" \
    -H "Authorization: Bearer $token" \
    -H "Polaris-Realm: $POLARIS_REALM" \
    -H 'Content-Type: application/json' \
    -d "$update_payload")

  case "$http_code" in
    200 | 201 | 204)
      printf 'bootstrap: updated catalog drop-with-purge and storage config\n'
      ;;
    *)
      printf 'bootstrap: failed to update catalog storage config (HTTP %s):\n' "$http_code" >&2
      cat "$tmp_file" >&2
      exit 1
      ;;
  esac
fi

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
    200 | 201 | 204 | 409) printf 'bootstrap: %s ready\n' "$label" ;;
    *)
      printf 'bootstrap: failed to create %s (HTTP %s):\n' "$label" "$code" >&2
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
    200 | 201 | 204 | 409) printf 'bootstrap: %s ready\n' "$label" ;;
    *)
      printf 'bootstrap: failed to assign %s (HTTP %s):\n' "$label" "$code" >&2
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

printf 'bootstrap: complete (catalog=%s bucket=s3://%s)\n' \
  "$POLARIS_CATALOG" "$POLARIS_WAREHOUSE_BUCKET"
