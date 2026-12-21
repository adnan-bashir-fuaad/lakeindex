<!-- SPDX-FileCopyrightText: 2026 Adnan Bashir -->
<!-- SPDX-License-Identifier: CC-BY-4.0 -->

# Evidence and shared claims

This directory is the common evidence source for the research paper, white paper, slides and
explainer video. The operating documents (`PLAN.md`, `ARCHITECTURE.md`, `README.md`) remain the
source for behaviour and commands; this directory records only measured or explicitly qualified
outcomes.

## Vocabulary

- **Sidecar index**: derived, rebuildable metadata stored outside the table. It is identified by
  table UUID, data-file identity, field ID, index type and format/builder version. It is never
  Iceberg table state.
- **Lookup result**: a conservative candidate set returned with explicit `coverage`, `fallback`
  and `truncated` fields. It is not an authoritative query answer. Delete files still apply at
  read time, and an unknown, missing or incompatible sidecar means a normal scan.
- **Reference adapter**: the first-party `lakeindex-adapter` protocol consumer. It verifies the
  protocol and the mechanism end to end. It is not a Trino plugin, DuckDB extension or Velox
  connector, and a comparison inside the adapter is not a comparison with a stock engine.
- **Layout rewrite**: a manual `maintenance rewrite` action. The advisor recommends it only when
  a policy explicitly opts in; it is not the default LakeIndex action.

## Evidence classes

| Class | Meaning |
|---|---|
| `measured` | Read from an executed report or an instrumented counter. |
| `metadata-estimate` | Computed from file metadata or page indexes without reading data pages. |
| `modeled` | Calculated from measured call counts and an assumed parameter such as RTT. |
| `unavailable` | Not measured in the stated environment; prose must say so. |

Local RustFS/filesystem timings are measured for that environment. Object-store network RTT is
unavailable; sensitivity rows are modeled unless they come from an explicitly injected delay.
A missing run is recorded as unavailable, never filled in from an earlier log entry.

## Files

- `measurements.csv` — normalized long-form records. `source_report` names the raw report from
  the command in `source_command`; `generated_at` and `environment` describe that run.
- `numbers.tex` / `numbers.json` — generated from the paper CSVs and the numeric rows here. Do
  not edit either by hand. Only `measured` rows with a `macro` name are exposed.
- `CLAIMS.md` — the headline-claim matrix shared by the four artifacts.

Collect selected values from real reports with `scripts/collect-evidence.sh`; the script reads
the report fields and writes `measurements.csv`. Raw reports stay under the ignored
`bench/results/` directory. Regenerate the macros with:

```bash
sbt -batch 'research/runMain lakeindex.research.paper.NumbersGenMain --data paper/data --evidence evidence'
```

`make artifacts-check` regenerates and compares them, then runs the artifact checks.
