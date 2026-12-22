# Docker-first external deployment quickstart

## Context

The current packaging path works, but it is oriented around the local evaluation stack and `make`.
A user with their own Apache Polaris/Iceberg deployment should be able to build the LakeIndex image
with plain Docker, start it against their catalog and object store, and call the lookup/synopsis
service from Python without touching the repository’s Make targets or sbt.

The first supported external catalog is **Apache Polaris over Iceberg REST**. This is not a generic
Iceberg REST catalog integration and not a Trino/Spark engine integration. Python receives
conservative lookup hints with `coverage`, `fallback`, and `truncated`; stock Trino and Spark do not
consume those hints.

## 1. Docker deployment path

Add a deployment-only Compose file and environment template:

- `deploy/docker-compose.yml`
  - `lakeindex-postgres`: pinned `POSTGRES_IMAGE` from `versions.env`, internal-only, healthchecked.
  - `lakeindex`: `${LAKEINDEX_IMAGE}` or `lakeindex:${LAKEINDEX_VERSION}`, command
    `index serve --host 0.0.0.0 --port 8092`, port `8092`, `restart: unless-stopped`,
    `env_file: ./deploy/lakeindex.env`, `extra_hosts: host.docker.internal:host-gateway`.
- `deploy/lakeindex.env.example`
  - External Polaris REST URI and credentials.
  - Catalog/realm/scope.
  - S3 endpoint, region, path-style setting, and credential mode.
  - LakeIndex-owned sidecar prefix and S3 access key/secret.
  - PostgreSQL user/password/database and `POSTGRES_HOST=lakeindex-postgres`.
  - Optional `LAKEINDEX_LOOKUP_TOKEN`.

Update `Dockerfile` to `EXPOSE 8092`. Keep the existing entrypoint and Spark-free runtime image.
Do not add a Make target; document plain Docker commands only.

Document this flow in `docs/DOCKER.md` and link it from `README.md`:

```bash
set -a; . ./versions.env; set +a
docker build \
  --build-arg VERSION="$LAKEINDEX_VERSION" \
  --build-arg REVISION="$(git rev-parse --short HEAD)" \
  --build-arg JDK_BASE_IMAGE="$JDK_BASE_IMAGE" \
  --build-arg JRE_BASE_IMAGE="$JRE_BASE_IMAGE" \
  -t "lakeindex:$LAKEINDEX_VERSION" .

cp deploy/lakeindex.env.example deploy/lakeindex.env
# edit deploy/lakeindex.env

docker compose --env-file versions.env -f deploy/docker-compose.yml \
  run --rm lakeindex sync --catalog polaris --namespace <namespace>
docker compose --env-file versions.env -f deploy/docker-compose.yml \
  run --rm lakeindex index build --catalog polaris --namespace <namespace> \
  --fields <field-ids>
docker compose --env-file versions.env -f deploy/docker-compose.yml up -d
```

The existing release workflow already builds multi-arch images; the local command above builds the
host architecture.

## 2. Python example client

Add a dependency-free Python 3 example under `examples/python/`:

- `lakeindex_client.py`
  - `LakeIndexClient` with `status()`, `synopsis(table, snapshot_id)`, and `lookup(request)`.
  - Uses only `urllib.request`, `json`, and `argparse`.
  - Optional bearer token from `--token` or `LAKEINDEX_LOOKUP_TOKEN`.
  - Validates protocol version 1 and prints `coverage`, `fallback`, `truncated`, and candidate
    counts without claiming an engine scan.
  - CLI:
    - `status`
    - `synopsis --table <ns.table> --snapshot-id <id>`
    - `lookup --request <json-file>`
- `lookup_request.json`
  - Generic placeholder request with table, snapshot ID, predicate, fields, and `maxBlocks`.
- `README.md`
  - Three-command quickstart and an explicit “hints, not engine skipping” limitation.

Update `CLAUDE.md` so Python is allowed in `examples/python/` as non-runtime documentation/example
code outside the sbt build; it remains excluded from first-party runtime modules.

## 3. Documentation and bookkeeping

- Add a concise external-deployment section to `README.md` pointing to `docs/DOCKER.md`.
- State clearly:
  - Polaris-compatible Iceberg REST only.
  - The image contains the Spark-free CLI/control plane, not Trino or Spark.
  - Python receives lookup hints; it does not make stock Trino/Spark skip data.
  - Sidecars need LakeIndex-owned S3 credentials for the separate `_lakeindex` prefix.
- Record a `PLAN.md` decision for the Docker-first external quickstart and Python example scope.
- Update `REUSE.toml` for the new Python, JSON, Compose, and env-template files.
- Update the repository layout table in `README.md` for `deploy/` and `examples/`.

## Verification

- `docker compose --env-file versions.env -f deploy/docker-compose.yml config`
- `docker build` using the documented command.
- `python3 -m py_compile examples/python/lakeindex_client.py`
- `python3 examples/python/lakeindex_client.py --help`
- `make license-check`
- If the existing local Polaris/PostgreSQL/RustFS stack is available, run the documented external
  Compose path against `host.docker.internal`, then verify:
  - `sync`
  - `index build`
  - `index serve`
  - Python `status`
  - Python `lookup` against the example request
- Do not claim generic Iceberg REST support, PyIceberg equivalence, or Trino/Spark engine skipping.
