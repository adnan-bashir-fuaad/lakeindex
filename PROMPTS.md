# PROMPTS.md — Claude Code prompts to execute PLAN.md

Run **one prompt per Claude Code session**. Between prompts: review the diff, `git commit`, then `/clear`
(or start a fresh session). CLAUDE.md is loaded automatically and already holds the workflow and rules,
so these prompts stay short and only name scope, order and stop conditions.

Conventions
- `(agent)` prompts can run unattended. `(human)` prompts need you at the keyboard (Docker, memory, decisions).
- Use plan mode (`Shift+Tab` twice) for prompts marked **[plan first]**; approve the plan, then let it execute.
- Every prompt ends with the same reporting duty: what was run, what passed, what was **not** run.
- If a prompt's stop condition triggers, do not push on — paste Claude's report into the chat with me.

---

## Step 0 — Repo setup (human, no prompt)

```bash
mkdir lakeindex && cd lakeindex && git init
# copy CLAUDE.md, ARCHITECTURE.md, PLAN.md into the repo root
git add . && git commit -m "docs: LakeIndex architecture, plan, claude instructions"
claude        # start Claude Code in the repo root
```

---

## Phase 0a — skeleton and pure foundations (agent)

### P1 — Build skeleton **[plan first]**
```
Read CLAUDE.md, ARCHITECTURE.md §3.2 and PLAN.md Phase 0a. Do ONLY these Phase 0a items:
1. SBT multi-project build with the nine modules under modules/, JDK 21, Scala 2.13.
2. project/Dependencies.scala and versions.env as the only version sources (placeholder pins).
3. scalafmt config, compiler warnings, sbt aliases fmtCheck / ci / itest, and the
   lakeindex.tags.Integration ScalaTest tag excluded from `sbt test`.
4. controlPlane/stage producing ./lakeindex that prints version and effective configuration.
Follow the module dependency direction exactly (ARCHITECTURE §3.2); model has no infra dependencies.
Run the Verify command of each item. Tick only items whose Verify passed, update "Current focus" in PLAN.md.
Stop after item 4. Report what you ran and what you did not run.
```

### P2 — Domain model and pure logic
```
Read CLAUDE.md and PLAN.md Phase 0a. Do ONLY these items:
1. lakeindex-model: typed IDs (TableUuid, SnapshotId, FieldId, DataFileId, QueryFingerprint,
   OptimizationPlanId), snapshot/file records (ARCHITECTURE §5.1) and typed error ADTs.
2. Monotonic Clock, Deadline and StageBudget with an injectable clock (ARCHITECTURE §10.6–10.7):
   stage overrun consumes contingency, hard-deadline status, reduced-repetition rule (min 1, never increased).
3. ResultComparator (ARCHITECTURE §10.4), including a test where two floating-point summation orders
   differ in the last bits but still compare equal, and an invalid-comparison flag for LIMIT without total order.
Write the tests first or alongside. Run `sbt model/test` and the benchmark module tests. Tick only what passed.
Stop after item 3 and report.
```

### P3 — Reports, policy, queries, parse spike, Makefile
```
Read CLAUDE.md, ARCHITECTURE §6.2, §10 and PLAN.md Phase 0a. Do ONLY these items:
1. Report model + JSON/CSV/Markdown writers with an explicit `unavailable` metric value; golden-file tests
   incl. a partial-report case.
2. policy.yaml schema, loader, validation; policy.default.yaml and bench/tpch-sf1-quick/policy.yaml.
3. Six query files (Q1, Q3, Q6, Q12, Q14, Q19) with fixed TPC-H validation parameters and UNQUALIFIED table
   names, plus workload.yaml. State in your report which parameters you used.
4. Calcite parse spike for all six queries. Anything Calcite cannot parse confidently must be recorded as
   "unclassified" with a reason — do not invent table/column references.
5. Makefile with all targets from CLAUDE.md (stubs print "not implemented") and a real `make doctor`.
Then run `sbt ci`. If every Phase 0a item is verified, tick the "Exit gate", set Current focus to Phase 0b.
Report, including any query text you were unsure about.
```

### P3b — Fresh-eyes review (separate session, agent)
```
Review the git diff since the last commit against CLAUDE.md §2–4 and ARCHITECTURE §8. Do not modify code.
List violations (dependency direction, untyped strings in the domain, version literals outside
versions.env/Dependencies.scala, blocking calls without timeouts, missing tests). Rank by severity.
```

---

## Phase 0b — compatibility and machine-profile spike (human + agent)

> Do these with Claude Code running next to you. It writes scripts and configs; **you** run
> Docker commands where the prompt says so and paste output back.

### P4 — Compose, images, bootstrap scripts **[plan first]**
```
Read CLAUDE.md, ARCHITECTURE §4, §11 and PLAN.md Phase 0b. Create (do NOT start anything yet):
- docker-compose.yml: Trino, Polaris, RustFS, PostgreSQL with explicit memory limits from ARCHITECTURE §11.1,
  named volumes (no bind mounts to macOS paths), pinned tags, arm64 images only.
- infra/ configs for Trino (stock Iceberg connector -> Polaris REST, tpch catalog, HTTP event listener
  config placeholder) and a Spark config for host-side local[4] with 3 GiB driver heap.
- An idempotent bootstrap script for the Polaris catalog and RustFS bucket.
- scripts for infra-up / infra-down / wait-for-services, wired into the Makefile.
Look up the current docs for each component instead of guessing property names. Then give me a numbered list
of exact commands I should run by hand, in order, and what output to paste back. Do not claim anything works.
```

### P5 — Compatibility spike (paste my command outputs as we go)
```
Context: I ran the commands from your last list; outputs below.
<paste outputs>
Diagnose failures one at a time, fix configs/scripts, and tell me the next command to run. The goal is the
Phase 0b checks in PLAN.md: arm64-native images; Trino creates/reads an Iceberg table via Polaris; Spark 4.1
local-mode (host JDK 21) reads and rewrites it; Trino reads the rewrite; LakeIndex loads it via RESTCatalog.
Record any S3 endpoint / credential-vending decision in PLAN Decision log D10 and Polaris persistence in D12.
Do not tick an item until I paste evidence that it passed.
```

### P6 — Pin versions and measure memory
```
Using the working stack: pin exact versions in versions.env (no floating tags; add image digests), run
`sbt evicted` and explain every eviction. Write scripts/measure-memory.sh that samples `docker stats` and
host JVM RSS during a seed-like load, then tell me how to run it. After I paste results, update
ARCHITECTURE §11.1 only if the numbers contradict the plan, fill the Measurements log, and tick the
Phase 0b exit gate only if peak memory fits with headroom.
```

---

## Phase 1 — benchmark bootstrap and calibration

### P7 — Seed and inventory
```
Read CLAUDE.md, ARCHITECTURE §10.2–10.3 and PLAN.md Phase 1. Implement `make bench-seed`: materialize the
eight TPC-H SF1 tables into Iceberg v2/Parquet in bench_base via Trino CTAS from the tpch catalog, using the
small-file profile (Decision D3; verify the exact Trino property name in the docs) and metrics mode `full`
for filter columns. Time the seed. Then capture per-table inventory (table UUID, snapshot ID, file count and
sizes, row groups) and the column types (floating vs decimal). Tell me what to run; report numbers I paste
back. Settle D5; if lineitem has too few files for file-level pruning, propose a new D3 value and stop.
```

### P8 — Stability and calibration
```
Run (with me) each of the six queries on bench_base at least 3 times through the benchmark module's
JDBC runner. Use ResultComparator to confirm stable row counts/equivalence; confirm Q3's LIMIT is
deterministic. Record per-query elapsed times in the PLAN Measurements log and choose warm-up/repetition
counts (D7) so stage 6 fits 8 minutes at the measured p95. If real timings break the budget table, propose
changes to PLAN and ARCHITECTURE §10.6 in the same change. Tick the Phase 1 exit gate only on evidence.
```

---

## Phases 2–5 — the product core

### P9 — Phase 2 catalog and inventory **[plan first]**
```
Read CLAUDE.md, ARCHITECTURE §5.1, §7 and PLAN.md Phase 2. Implement the CatalogAdapter interface,
PolarisIcebergCatalogAdapter, PostgreSQL migrations/persistence and the snapshot/manifest/file inventory with
incremental checkpoints. Never list object-store prefixes. Bounded concurrency, explicit timeouts, retries on
reads only. Integration tests via `sbt itest` against the running stack. Prove the exit gate: inventory
equals Iceberg's current snapshot membership. Report which tests ran against real Polaris.
```

### P10 — Phase 3 Parquet inspector
```
Read CLAUDE.md, ARCHITECTURE §5.2 and PLAN.md Phase 3. First propose the independent metadata oracle (D9)
compatible with the no-Python rule and wait for my choice. Then implement the footer/row-group/column-chunk
inspector keyed by field ID, page-index detection, range-overlap/locality metrics and the cache keyed by
table UUID + file identity + inspector version. Fixture tests with nulls, truncated and missing stats.
Check the exit gate against the oracle on sampled seeded files.
```

### P11 — Phase 4 workload telemetry
```
Read CLAUDE.md, ARCHITECTURE §5.3 and PLAN.md Phase 4. Implement the Trino event receiver (quick ack, bounded
queue, idempotent duplicates, malformed events rejected without blocking), redaction BEFORE persistence,
fingerprinting, the workload model from the Calcite parse, and per-fingerprint aggregation from engine
statistics only. Wire the Trino HTTP event listener in compose. Exit gate: the workload summary shows
l_shipdate and o_orderdate as high-use filter columns. Run `sbt workload/test` and the telemetry integration suite.
```

### P12 — Phase 5 advisor **[plan first]**
```
Read CLAUDE.md, ARCHITECTURE §6 and PLAN.md Phase 5. Implement the policy-driven advisor with NO table or
column names in advisor code. Required tests: (a) policy.default.yaml on SF1 evidence returns a justified
no-op; (b) the benchmark policy selects lineitem and orders sort candidates from workload+metadata evidence;
(c) deterministic output for fixed inputs. Every recommendation must include evidence, action, estimated
rewrite bytes, expected benefit, confidence/unknowns and safety constraints. Run `./lakeindex advisor plan
--dry-run` against the seeded dataset and show me the plan JSON.
```

---

## Phase 6 — maintenance worker

### P13 — Rewrite safety first
```
Read CLAUDE.md, ARCHITECTURE §7 and PLAN.md Phase 6. Do ONLY: the MaintenanceBackend interface, plan
validation (table UUID, source snapshot ID, schema ID), field-ID -> current-name resolution with fail-closed
behavior, the rename test, and the conflict policy table (§7.3) with one integration test per row. No rewrite
execution yet. Do not mock Iceberg transactions in tests that claim to verify snapshot correctness.
```

### P14 — Rewrite execution
```
Read CLAUDE.md, ARCHITECTURE §7 and PLAN.md Phase 6. Implement the Spark sort rewrite using the
Iceberg-supported rewrite action/procedure (no hand-edited metadata), policy target file size, bin-pack
option, before/after snapshot capture, rewritten-bytes/duration recording, cooperative cancellation (never
kill a commit in flight), and the delete-file fixture (position and equality deletes remain correct). Run
Spark with local[4] and a 3 GiB driver heap. Exit gate: sorted rewrite yields a valid snapshot readable by
Spark and Trino with identical results. Report exactly what ran.
```

---

## Phase 7 — the 30-minute pipeline

### P15 — Pipeline implementation **[plan first]**
```
Read CLAUDE.md, ARCHITECTURE §10–11 and PLAN.md Phase 7. Implement `make bench-quick` with stages 1–7 and a
single monotonic 27-minute deadline: idempotent bench_opt reset + CTAS copy of lineitem, orders, customer,
part (no views); profiling pass feeding the advisor; Spark rewrite; opt warm-up; alternating-order
repetitions; equivalence before comparison; reduced-repetition rule; partial report on timeout; caffeinate
wrapper; AC-power and thermal checks with the suspect flag. Unit/regression tests: `sbt benchmark/test`.
Do not run the full benchmark in this session.
```

### P16 — The first real run (human at the machine, AC power, other apps closed)
```
Run `make doctor`, then `make bench-quick` and monitor it. When finished, read the generated report and
tell me: wall clock vs the 30-minute ceiling; per-stage durations vs the budget table; equivalence status of
all six queries; per-query bytes-read and latency ratios; any `unavailable` metrics; thermal/power flags.
Fill the Measurements log with measured numbers only. Do not tune anything yet and do not hide regressions
(Q1 and Q19 are canaries).
```

### P17 — Timeout and partial-report drill
```
Force a timeout (e.g. an environment override that shrinks the deadline) and verify that the run cancels
Trino statements, does not kill an in-flight commit, and writes a valid partial report. Add this as an
automated regression test. Then tick the Phase 7 exit gate only if all four conditions are met on the target
laptop.
```

---

## Utility prompts

**Resume after an interruption**
```
Read PLAN.md "Current focus" and the git log. Summarize where we stopped, which unchecked items are next,
and any `[!]` blockers. Do not change code yet; wait for my go-ahead.
```

**Debug a failing verification (paste the failure)**
```
This Verify command failed: <command>. Output: <paste>. Find the root cause before changing anything.
Do not weaken the test or the invariant to make it pass. Fix the cause, re-run, and report.
```

**Doc consistency check (after any design change)**
```
Compare CLAUDE.md, ARCHITECTURE.md and PLAN.md against the code. List inconsistencies (budgets, commands,
module names, decisions). Fix the docs in one change and say what you changed.
```

**Honest-claims audit (before reporting results to anyone)**
```
Audit every performance or correctness claim in reports/ and the docs. For each, name the executed command
or measurement that supports it; list claims with no evidence. Never use the word "TPC-H result" for this suite.
```
