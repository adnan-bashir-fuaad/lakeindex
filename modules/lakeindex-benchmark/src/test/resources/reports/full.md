# LakeIndex benchmark report

- Generated: 2026-01-15T10:00:00Z
- Status: completed
- Git commit: abc1234
- Dependencies: calcite=1.38.0, scala=2.13.16

## Host

| Field | Value |
| --- | --- |
| OS | macOS 15.3 |
| Chip | Apple M5 |
| Memory | 25769803776 bytes |
| Container VM memory | 12884901888 bytes |
| Power source at start | AC Power |
| Power source at end | AC Power |
| Thermal state at start | nominal |
| Thermal state at end | nominal |

## Dataset

- Identity: tpch-sf1

| Table | Table UUID | Baseline snapshot | Optimized snapshot |
| --- | --- | --- | --- |
| lineitem | 11111111-1111-1111-1111-111111111111 | 1001 | 1002 |
| orders | 22222222-2222-2222-2222-222222222222 | 2001 | 2002 |

## Policy

| Field | Value |
| --- | --- |
| Name | bench/tpch-sf1-quick/policy.yaml |
| Target file size | 16777216 bytes |

## Equivalence

| Field | Value |
| --- | --- |
| Status | equivalent |
| Tolerance | 0.000000001 |
| Digest | 9f2c1d3e4b5a69788796a5b4c3d2e1f0 |

- row counts match
- all non-floating columns match exactly
- floating columns match within 1e-9

## Per-query metrics

| Query | Variant | Rep | Elapsed | CPU | Physical bytes | Processed bytes | Physical rows | Processed rows | Planning | Queue |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| q01 | base | 1 | 1234.5 ms | 1100 ms | 157286400 bytes | 157286400 bytes | 6001215 rows | 6001215 rows | 12 ms | 3 ms |
| q01 | opt | 1 | 1000 ms | unavailable (engine did not report CPU time) | 120000000 bytes | 120000000 bytes | 4500000 rows | 4500000 rows | 10 ms | unavailable (planning/queue split unavailable) |
| q06 | base | 1 | 400 ms | 380 ms | unavailable (connector did not expose physical bytes) | 50000000 bytes | unavailable (connector did not expose physical rows) | 2000000 rows | 8 ms | 2 ms |

## Tables

| Table | Files before | Files after | Bytes before | Bytes after | Row groups before | Row groups after |
| --- | --- | --- | --- | --- | --- | --- |
| lineitem | 48 files | 24 files | 157286400 bytes | 150000000 bytes | 96 rowGroups | 48 rowGroups |

## Rewrites

| Table | Bytes | Duration | Output files |
| --- | --- | --- | --- |
| lineitem | 150000000 bytes | 180000 ms | 24 files |

## Aggregates

| Metric | Value |
| --- | --- |
| Bytes-read reduction | 0.24 ratio |
| Latency ratio | 0.81 ratio |

## Stages

| Stage | Planned | Elapsed | Overrun | Contingency consumed | Contingency remaining | Exceeded contingency | Completed |
| --- | --- | --- | --- | --- | --- | --- | --- |
| preflight | 90000 ms | 4200 ms | 0 ms | 0 ms | 180000 ms | false | true |
| profiling | 90000 ms | 5100 ms | 0 ms | 0 ms | 180000 ms | false | true |
| plan | 120000 ms | 3100 ms | 0 ms | 0 ms | 180000 ms | false | true |
| copy | 180000 ms | 18500 ms | 0 ms | 0 ms | 180000 ms | false | true |
| rewrite | 360000 ms | 41000 ms | 0 ms | 0 ms | 180000 ms | false | true |
| measure | 480000 ms | 14200 ms | 0 ms | 0 ms | 180000 ms | false | true |
| report | 120000 ms | 800 ms | 0 ms | 0 ms | 180000 ms | false | true |

## Warnings

| Warning | Value |
| --- | --- |
| Reduced repetitions | false |
| Suspect thermal state | false |
| Timeout | false |

