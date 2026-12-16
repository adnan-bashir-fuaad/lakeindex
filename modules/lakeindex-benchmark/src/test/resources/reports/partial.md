# LakeIndex benchmark report

- Generated: 2026-01-15T10:27:00Z
- Status: timedOut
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
| Power source at end | Battery Power |
| Thermal state at start | nominal |
| Thermal state at end | throttled |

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
| Status | notRun |
| Tolerance | 0.000000001 |
| Digest | unavailable |

- equivalence verification did not run before the hard deadline

## Per-query metrics

| Query | Variant | Rep | Elapsed | CPU | Physical bytes | Processed bytes | Physical rows | Processed rows | Planning | Queue |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| q01 | base | 1 | 1234.5 ms | 1100 ms | unavailable (profiling pass did not complete) | unavailable (profiling pass did not complete) | 6001215 rows | 6001215 rows | 12 ms | 3 ms |

## Tables

| Table | Files before | Files after | Bytes before | Bytes after | Row groups before | Row groups after |
| --- | --- | --- | --- | --- | --- | --- |
| lineitem | 48 files | unavailable (rewrite did not complete) | 157286400 bytes | unavailable (rewrite did not complete) | 96 rowGroups | unavailable (rewrite did not complete) |

## Rewrites

| Table | Bytes | Duration | Output files |
| --- | --- | --- | --- |
| lineitem | unavailable (rewrite cancelled at the hard deadline) | unavailable (rewrite cancelled at the hard deadline) | unavailable (rewrite cancelled at the hard deadline) |

## Aggregates

| Metric | Value |
| --- | --- |
| Bytes-read reduction | unavailable (requires completed baseline and optimized measurements) |
| Latency ratio | unavailable (requires completed baseline and optimized measurements) |

## Stages

| Stage | Planned | Elapsed | Overrun | Contingency consumed | Contingency remaining | Exceeded contingency | Completed |
| --- | --- | --- | --- | --- | --- | --- | --- |
| preflight | 90000 ms | 4200 ms | 0 ms | 0 ms | 180000 ms | false | true |
| profiling | 90000 ms | 5100 ms | 0 ms | 0 ms | 180000 ms | false | true |
| plan | 120000 ms | 3100 ms | 0 ms | 0 ms | 180000 ms | false | true |
| copy | 180000 ms | 18500 ms | 0 ms | 0 ms | 180000 ms | false | true |
| rewrite | 360000 ms | 41000 ms | 0 ms | 0 ms | 180000 ms | false | true |
| measure | 480000 ms | unavailable (stage cancelled at the hard deadline) | unavailable (stage cancelled at the hard deadline) | unavailable (stage cancelled at the hard deadline) | unavailable (stage cancelled at the hard deadline) | false | false |
| report | 120000 ms | 900 ms | 0 ms | 0 ms | 0 ms | false | true |

## Warnings

| Warning | Value |
| --- | --- |
| Reduced repetitions | true |
| Suspect thermal state | true |
| Timeout | true |

- hard deadline reached
- active Trino statements were cancelled
- partial report written from completed stages

