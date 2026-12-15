# Local infrastructure (Phase 0b)

This directory holds the Docker Compose stack and component configuration for the local
MacBook profile. The stack was first started successfully on 2026-12-15: all four services
became healthy, the Polaris catalog and RustFS bucket were bootstrapped idempotently, and Trino
listed the `iceberg` catalog. After granting `CATALOG_MANAGE_CONTENT` to the bootstrap
principal, Trino created and read `iceberg.smoke.smoke` (`1|a`, `2|b`). The image architectures
were verified with `docker image inspect` (all `arm64`). Image digests are still pending; pin
them before treating the stack as reproducible.

## Services and memory limits

| Service | Image | Container limit | Data |
|---|---|---|---|
| Trino | `trinodb/trino:484` | 5.5 GiB (`-Xmx4G`) | stateless (`/tmp/trino`) |
| Polaris | `apache/polaris:1.9.1` | 1 GiB | in-memory for the first spike (D12) |
| RustFS | `rustfs/rustfs:1.0.7` | 512 MiB | `rustfs-data` named volume |
| PostgreSQL | `postgres:17.12-bookworm` | 512 MiB | `postgres-data` named volume |

Trino's `query.max-memory-per-node` is **2560 MB**, not 3 GB: Trino reserves 30% of the 4 GiB
heap as headroom, and 3 GB per node fails startup with `Invalid memory configuration`.

All services declare `platform: linux/arm64`; the images are multi-arch with an arm64 manifest.
`versions.env` pins each image by tag plus the multi-arch manifest digest captured from the first
green run. The container VM must be capped at 12 GiB (ARCHITECTURE §11.1, PLAN D8). `colima list --json`
reports the configured allocation (12884901888 bytes on this machine); `docker info` reports
guest-visible memory (about 11.65 GiB). The difference is VM/kernel overhead, not a shortfall.
`make doctor` checks the configured cap when Colima is the active Docker context and otherwise
allows a documented 0.5 GiB overhead tolerance.

## Endpoints

| Component | From the host (Spark, LakeIndex) | From containers (Trino) |
|---|---|---|
| Trino | `http://localhost:8080` | `http://trino:8080` |
| LakeIndex telemetry receiver | `http://localhost:8091/api/events` | `http://host.docker.internal:8091/api/events` |
| Polaris REST | `http://localhost:8181/api/catalog` | `http://polaris:8181/api/catalog` |
| Polaris health | `http://localhost:8182/q/health` | `http://polaris:8182/q/health` |
| RustFS S3 | `http://localhost:9000` | `http://rustfs:9000` |
| RustFS console | `http://localhost:9001` | — |
| PostgreSQL | `localhost:5432` | `postgres:5432` |

## D10 (proposed, not decided)

For the first spike, host processes use `localhost` endpoints and containers use service names.
Polaris and Trino use the bootstrap root principal for local development; this is explicitly
unsafe and must be replaced by a dedicated principal (and, where possible, vended credentials)
before the stack is shared. Trino's catalog config enables `vended-credentials-enabled=true`;
static S3 keys are deliberately not written into the catalog file. If RustFS vending does not
work, add `s3.aws-access-key` / `s3.aws-secret-key` to the rendered catalog as a documented
fallback.

Polaris 1.9 denies `CREATE_TABLE_STAGED_WITH_WRITE_DELEGATION` to root's
`service_admin`/`catalog_admin` roles. `make bootstrap` creates the `lakeindex_admin` principal
role and `lakeindex_admin_role` catalog role, grants `CATALOG_MANAGE_CONTENT`, and assigns both to
root. If bootstrap runs while Trino is already up, restart Trino so it obtains a token containing
the new role.

## D12 (open)

Polaris currently uses its default in-memory persistence. PostgreSQL is provisioned with
`lakeindex` and `polaris` databases so the persistence decision can be made without recreating
the volume. Restarting Polaris therefore requires re-running `make bootstrap` (the script is
idempotent).

## Benchmark seeding and catalog settings

`make bench-seed` materializes the eight TPC-H SF1 tables into `iceberg.bench_base` through Trino
CTAS and writes an inventory to `bench/results/bench-seed-<UTC>.json` and `.md` (gitignored).
It is a one-time bootstrap outside the 30-minute evaluation budget. Re-running it skips tables
that already match the profile; `RESEED=yes make bench-seed` drops and recreates all eight.

The small-file profile (PLAN D3) is a per-table `target_max_file_size` property, which Trino
persists as Iceberg `write.target-file-size-bytes`. It is read from
`bench/tpch-sf1-quick/policy.yaml` so the seed and the rewrite target stay aligned. The
catalog-level equivalent, if a deployment needs a global default, is `iceberg.target-max-file-size`.

Trino `DROP TABLE` purges data through Polaris. Polaris 1.9 denies purge unless the catalog opts
in, so `make bootstrap` idempotently sets
`polaris.config.drop-with-purge.enabled=true` on the local catalog. This is required by
`RESEED=yes`, the Phase 7 reset of `bench_opt`, and `make bench-clean`; it applies to the whole
local catalog, which is benchmark-only.

## Files

- `docker-compose.yml` — services, limits, volumes, configs.
- `trino/config.properties`, `trino/jvm.config`, `trino/node.properties` — coordinator config.
- `trino/catalog/iceberg.properties.template` — rendered to `generated/trino/iceberg.properties`
  by `scripts/render-configs.sh`; the generated file contains local-only credentials and is
  gitignored.
- `trino/event-listener.properties` — HTTP event listener mounted at
  `/etc/trino/event-listener.properties`; posts completed query events to the host receiver on port
  8091. `host.docker.internal` resolves through Compose `extra_hosts: host-gateway`. Start
  `./lakeindex workload ingest --source trino-events` before running queries; Trino retries delivery
  if the receiver is down and does not fail queries.
- `spark/spark-defaults.conf` — host-side `local[4]`, 3 GiB driver heap, UI off.
- `postgres/init/01-create-databases.sql` — creates the second database once, on first init.
- `.env.example` (repo root) — copy to `.env`; never commit `.env`.

## Commands

```bash
cp .env.example .env
chmod 600 .env
make doctor
make infra-up          # starts core services, bootstraps, then starts Trino
make bootstrap         # idempotent re-run; also enables catalog drop-with-purge
make wait-for-services
make bench-seed        # one-time SF1 seed + inventory (outside the 30-minute budget)
RESEED=yes make bench-seed  # drop and recreate the eight benchmark tables
bash scripts/measure-memory.sh  # peak container + host JVM memory during the seed-like load
make infra-down        # keeps named volumes

# Phase 4 telemetry (run in a second terminal before executing queries)
./lakeindex workload ingest --source trino-events
./lakeindex workload summary --format text
./lakeindex workload purge --retention-days 30
```
