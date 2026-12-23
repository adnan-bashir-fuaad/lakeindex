# LICENSING-AUDIT.md — Gate L1 audit (Phase L)

Prepared 2026-12-17 for user review at Gate L1 (STOP). Basis for `CLAUDE.md` §9; the
machine-readable map is `REUSE.toml`. This file is not legal advice: items that look like legal
questions are flagged in §6 for the user to resolve, not settled here.

Status: **L2 applied; Gate L3 verification passed** (2026-12-17). The L1 audit was reviewed and
the user approved the L2 implementation (D45–D49). `REUSE.toml`, the SPDX headers, the
paper/presentation notices and `make license-check` now carry this map. TPC-H query text was
removed from the distributed tree (D48; §3.1).

## 1. Decisions (user-confirmed 2026-12-17)

| Question | Answer |
|---|---|
| Copyright holder | **Adnan Bashir** (personal) |
| Start year | **2026** (first commit 2026-12-13) |
| Employer / university / funding rights | None — the user confirmed they hold all rights to license the work |
| Repository documentation + `presentation/` sources and diagrams | **CC-BY-4.0** |
| Benchmark result data (`paper/data/` CSVs, benchmark report fixtures) | **CC-BY-4.0** (CC0 1.0 was offered and declined) |
| `paper/` | `paper/LICENSE-NOTE.md` + `LicenseRef-LakeIndex-Paper-Draft` (draft manuscript, all rights reserved; the venue rights block governs the published version) — no blanket license |
| Completeness tooling | First-party shell script (`scripts/license-check.sh`); the Python `reuse` CLI is not installed |

**Dependency deny list** (from the task; enforced by `make license-check`): GPL, AGPL, LGPL
(unless dynamically linked and explicitly approved by the user), SSPL, BSL/BUSL, Commons Clause,
any NonCommercial license. Missing or unknown licenses fail the check and are listed below.

## 2. License map: file pattern → license → reason

296 tracked files at audit time (170 `.scala`, 38 `.tex`, 25 `.md`, 15 `.sh`, 9 `.sql`, 9 `.csv`,
4 `.properties`, 3 `.yaml`, 3 `.conf`, 3 `.gitkeep`, 2 `.sbt`, 2 `.json`, 2 `.bib`, and 14
single files). No tracked binaries, images, fonts, jars or archives.

| Pattern (tracked files) | Proposed license | Mechanism | Reason |
|---|---|---|---|
| `modules/**` Scala sources (169) + `project/Dependencies.scala` (1) | Apache-2.0 | in-file `//` SPDX header via sbt-header | first-party code |
| `modules/lakeindex-benchmark/src/test/resources/reports/**` (2 `.csv`, 2 `.json`, 2 `.md`) | CC-BY-4.0 | `REUSE.toml` | benchmark result fixtures (user choice D46) |
| `modules/lakeindex-metadata/src/main/resources/db/migration/V1__inventory.sql`, `V2__workload_telemetry.sql` | Apache-2.0 | `REUSE.toml` only | first-party schema; **no comment header**: the hand-rolled runner (D16) checksums applied migration files — a header would invalidate checksums on existing local databases |
| `build.sbt`, `project/plugins.sbt`, `project/build.properties` | Apache-2.0 | in-file `//` / `#` header (scripted) | build files (meta-build, outside sbt-header's reach) |
| `scripts/**` (15 `.sh`, `figures-check.pl`) | Apache-2.0 | in-file `#` header after the shebang | first-party tooling |
| `Makefile`, `docker-compose.yml`, `versions.env`, `.env.example`, `.scalafmt.conf`, `.gitignore`, `policy.default.yaml` | Apache-2.0 | in-file `#` header | build/config (`versions.env` and `Makefile` tolerate `#` comments: Dependencies.scala filters them; make treats them as comments) |
| `infra/**` (`*.properties`, `*.template`, `spark-defaults.conf`, `postgres/init/01-create-databases.sql`) | Apache-2.0 | in-file `#` / `--` header | first-party container configuration |
| `infra/trino/jvm.config` | Apache-2.0 | `REUSE.toml` only | **no comment possible**: Trino's launcher passes every line as a JVM argument |
| `bench/tpch-sf1-quick/{policy,workload}.yaml`, `{opt,seed}-tables.conf` | Apache-2.0 | in-file `#` header (after confirming the `.conf` parser skips `#` lines) | first-party benchmark configuration |
| `bench/tpch-sf1-quick/queries/README.md` | CC-BY-4.0 | `REUSE.toml` | first-party instructions; TPC-H query text is not distributed (D48, §3.1) |
| Repository docs: `README.md`, `README_extended.md`, `ARCHITECTURE.md`, `PLAN.md`, `CLAUDE.md`, `PROMPTS.md`, `REPRODUCE.md`, `LICENSING-AUDIT.md`, `infra/README.md` | CC-BY-4.0 | `REUSE.toml` | repository documentation (D46) |
| `presentation/**` (20 `.tex`, 8 `.md`, `glossary-terms.txt`) | CC-BY-4.0 | `REUSE.toml` | slide sources and diagrams (D46); first-party — `theme.tex` configures standard Beamer themes, no theme code is bundled |
| `paper/**` except `paper/data/**` and `paper/cidr-2027.cls` (manuscript `.tex`, figures, sections, `.md` working docs, `refs.bib`, `paper/smoke/**`) | `LicenseRef-LakeIndex-Paper-Draft` | `REUSE.toml` + `paper/LICENSE-NOTE.md` | draft manuscript, no license granted yet (D47) |
| `paper/data/**` (7 `.csv`, generated `numbers.tex`, `.gitkeep`) | CC-BY-4.0 | `REUSE.toml` | first-party measured benchmark data (D46); CSV files are parser inputs — no in-file headers |
| `paper/figures/.gitkeep`, `paper/sections/.gitkeep` | `LicenseRef-LakeIndex-Paper-Draft` | `REUSE.toml` (`paper/**`) | empty placeholder files |
| `paper/cidr-2027.cls` | `LicenseRef-CIDR-2027-CLS` | `REUSE.toml` only | third-party, verbatim, see §3.2 |
| `quickstart/**` (compose, bootstrap script, init SQL/wrapper) | Apache-2.0 | in-file `#` / `--` SPDX header | first-party quickstart infrastructure |
| `quickstart/init/polaris-schema.inc` | Apache-2.0 | `REUSE.toml` (ASF header kept) | third-party, verbatim, see §3.3 |

Observation order rule in `REUSE.toml`: general annotations first, specific overrides last (REUSE
spec 3.2: "exclusively the last matching table in the file is used for that Covered File").

## 3. Third-party and derived content

### 3.1 TPC-H query text — **removed from the distributed tree** (D48)

The six hand-adapted TPC-H query files (q01, q03, q06, q12, q14, q19) were previously tracked
under `bench/tpch-sf1-quick/queries/`. Checked 2026-12-17:

- tpc.org/tpch/ and the TPC homepage show "Copyright © 1988-2026 TPC. All rights reserved." and
  no license grant for the specification or query text.
- The TPC Terms of Service (tpc.org/information/terms_of_service5.asp) contain no grant for
  benchmark materials; they defer *results* use to the "TPC Policies" (not reproduced there) and
  state "All rights reserved".
- The full TPC-H specification (with its own embedded terms) sits behind TPC's download flow and
  was **not** read.

Resolution: the query files are no longer tracked or distributed. `bench/tpch-sf1-quick/queries/`
contains instructions in its `README.md`; users who have accepted TPC's terms obtain the text
from TPC and place the files locally. `make bench-quick` checks for them and fails early with
that instruction. Unit and integration tests use first-party SQL fixtures under
`modules/**/src/test/resources/sql/`. Removing the files from the current tree does not remove
them from earlier commits: **git history must be scrubbed before this repository is made
public.**

TPC-H *seed data* is not in the repository: it is generated by the Trino 484 `tpch` connector
(Apache-2.0 code) into container volumes.

### 3.2 `paper/cidr-2027.cls` — third-party, verbatim

Official CIDR 2027 LaTeX class, downloaded 2026-12-16 from cidrdb.org and stored verbatim
(SHA-256 `f5fb0613b16d34828b94a3d26a7f60baa3103e31605f2ae65a08a06d2f623480`, `paper/VENUE.md`).
Its own header says it is a docstrip of ACM `acmart` v1.78 ("For the copyright see the source
file … For distribution of the original source see the terms for copying and modification in
the file acmart.dtx"); acmart is distributed under the **LaTeX Project Public License 1.3**
(CTAN, checked 2026-12-17). Kept unmodified, never hand-edited; `LicenseRef-CIDR-2027-CLS` in
`REUSE.toml` + `LICENSES/`.

### 3.3 `quickstart/init/polaris-schema.inc` — third-party, verbatim

Apache Polaris 1.9.1 relational-jdbc PostgreSQL schema, extracted verbatim from the pinned
`apache/polaris:1.9.1` image (`/deployments/lib/main/org.apache.polaris.polaris-relational-jdbc-1.9.1.jar`,
resource `postgres/schema.sql`, SHA-256
`b329b38ac242f47642b4d8484a8d033600007407bb65d71899bc672f35e0bb05`). Distributed under the
Apache License 2.0; the original ASF license header is kept in the file. `REUSE.toml` maps it
to Apache-2.0 (see `LICENSES/Apache-2.0.txt`). The first-party wrapper
`quickstart/init/02-polaris-schema.sql` applies it to the `polaris` database on first
initialization.

### 3.4 First-party items that might look third-party (checked, not third-party)

- `presentation/preamble/theme.tex` and `tikz-styles.tex`: first-party; they select standard
  Beamer themes (`\usetheme{Madrid}`, `\usecolortheme{dolphin}`) that TeX Live supplies at build
  time. No Beamer/theme code is vendored in the repository.
- `infra/**` and `docker-compose.yml`: first-party authored with standard vendor configuration
  values (Trino/Polaris/Spark settings); no vendor files were copied verbatim.
- NYC TLC Yellow Taxi data: downloaded at experiment time into gitignored
  `paper/data/raw/taxi-download/`; dataset terms already recorded honestly in
  `paper/DATASETS.md` (D39). The committed `paper/data/taxi-sweep.csv` holds LakeIndex's own
  measurements (first-party, CC-BY-4.0).
- `evidence/numbers.tex`: generated by the first-party `NumbersGenMain` from the committed
  CSVs (first-party, CC-BY-4.0 with `paper/data/**`).
- `.env.example`, `.gitignore`, `.scalafmt.conf`: first-party configuration.

### 3.5 Shaded third-party bundles (resolved at build time, nothing vendored)

`iceberg-aws-bundle` and `hadoop-client-runtime` shade relocated third-party code inside their
jars; they are resolved by sbt from Maven Central at build time (never committed) and remain
under their own upstream licenses. They appear as top-level artifacts in the dependency report.

## 4. Dependencies (sbt build)

**Tooling.** `com.github.sbt:sbt-license-report:1.5.0` (the maintained sbt-org fork of the old
typesafe plugin, Maven-verified 2026-12-17) was pinned and tried at Gate L1. Its `updateLicenses`
step re-resolves every project with Ivy and fails on `io.netty:netty-codec-native-quic:4.2.7.Final`:
that POM declares `<packaging>${packaging.type}</packaging>`, so the plugin builds the artifact URL
`.../netty-codec-native-quic-4.2.7.Final.${packaging.type}` → `URISyntaxException`, and the resolve
has no exclusion hook (`licenseDepExclusions` applies only after resolution). The plugin therefore
cannot produce a report for this graph and was removed. Replaced by the first-party sbt task
`licenseReport` (`project/LicenseReport.scala` + `build.sbt`): it reads the same POM-declared
license metadata from sbt's coursier-backed update report (all 10 modules, all configurations,
transitives; evicted modules filtered out; rows merged by organization:name:revision). Output:
`target/license-reports/dependency-licenses.csv` (gitignored, deterministic). No new plugin, no new
runtime dependency.

**Result** (`sbt licenseReport`, 2026-12-17): 273 rows — 265 external modules and 8 internal
`io.lakeindex` modules (project dependencies on its own modules; internal → Apache-2.0 by this
repository). License families across the external rows: Apache-2.0 (all spellings), MIT,
BSD-2/3-Clause, 0BSD, EPL-2.0, EDL-1.0, CDDL-1.1, MPL-1.1, Unicode-3.0, Bouncy Castle Licence,
Apache-1.1, and Public Domain / W3C / jQuery tokens inside multi-license lists.

**Deny-list screen: no dependency is limited to a deny-listed license.** Every GPL/LGPL mention is
one alternative in a dual/triple license where a non-denied license is available. Items listed for
the user's confirmation (to notice; not blockers under a choice-of-license reading):

| Artifact(s) | Declared licenses | Reading |
|---|---|---|
| `jakarta.annotation-api 2.1.1`, `jakarta.servlet-api 5.0.0`, `jakarta.transaction-api 1.3.3`, `jakarta.ws.rs-api 3.0.0`, `org.glassfish.hk2:{hk2-api,hk2-locator,hk2-utils,osgi-resource-locator,aopalliance-repackaged}`, `org.glassfish.jersey.*:3.0.18` | EPL-2.0 **or** GPLv2 with Classpath Exception (some rows list more alternatives) | take under **EPL-2.0**; the GPL alternative is not used |
| `javax.annotation:javax.annotation-api 1.3.2`, `javax.servlet:javax.servlet-api 4.0.1` | CDDL-1.1 **+** GPLv2 with Classpath Exception (dual) | take under **CDDL-1.1** |
| `org.javassist:javassist 3.30.2-GA` | Apache-2.0, LGPL-2.1, MPL-1.1 (triple) | take under **Apache-2.0** (no LGPL use) |
| `org.rocksdb:rocksdbjni 9.8.4` | Apache-2.0, GPLv2 (dual) | take under **Apache-2.0** |
| `org.locationtech.jts:jts-core 1.19.0/1.20.0`, `jts-io-common 1.19.0` | EDL-1.0, EPL-2.0 (dual) | neither deny-listed; take under EDL-1.0 (BSD-3-style) |
| `com.ibm.icu:icu4j 77.1` | Unicode-3.0 | MIT-like; allowed |
| `org.bouncycastle:bcprov-jdk18on 1.80` | Bouncy Castle Licence | MIT-like; allowed |

**POM without license metadata (3 rows)** — jar contents checked 2026-12-17:
`org.apache.datasketches:datasketches-memory 3.0.2` ships Apache-2.0 (META-INF/LICENSE);
`org.apache.xbean:xbean-asm9-shaded 4.28` ships Apache-2.0; **`oro:oro 2.0.8` ships the Apache
Software License 1.1** (historical permissive license, not on the deny list). These three are
allowlisted in the screen with this audit as the reference.

## 5. Container images (pinned in `versions.env`)

Images are pulled at runtime and never redistributed by this repository. Licenses from the
projects' own repositories (checked 2026-12-17):

| Image | License | Note |
|---|---|---|
| `trinodb/trino:484` | Apache-2.0 | Trino project |
| `apache/polaris:1.9.1` | Apache-2.0 | Apache Polaris |
| `rustfs/rustfs:1.0.7` | Apache-2.0 | upstream repository `rustfs/rustfs` verified 2026-12-17 |
| `postgres:17.12-bookworm` | PostgreSQL License (BSD-style) | PostgreSQL project; not on the deny list |
| `amazon/aws-cli:2.43.7` | Apache-2.0 | `aws/aws-cli` LICENSE.txt verified 2026-12-17 |

None is on the deny list.

## 6. Open questions for the user (flagged, not settled here)

1. **TPC-H query text terms (D48) — resolved.** TPC's public terms grant no license for the
   query text, so the six files were removed from the tracked tree and are user-supplied
   locally; see §3.1. Scrub the files from git history before making the repository public.
2. **Confirm the choice-of-license readings in §4** — EPL-2.0 over GPLv2-with-classpath-exception
   (jakarta/hk2/jersey), CDDL-1.1 over GPLv2-with-classpath-exception (javax.annotation/servlet),
   Apache-2.0 over LGPL-2.1/MPL-1.1 (javassist) and over GPLv2 (rocksdbjni), EDL-1.0 over EPL-2.0
   (jts) — and the three POM-metadata gaps verified from the jars (datasketches-memory and
   xbean-asm9-shaded Apache-2.0; oro Apache-1.1). No dependency is limited to a deny-listed
   license.

The dependency-report tooling choice (first-party task, §4/D49) and the completeness tooling
(shell fallback, no `reuse` CLI) were answered at L1.

## 7. Not verified / limitations

- The TPC-H specification text and "TPC Policies" document were not downloaded or read.
- Dependency licenses are taken from the generated report (POM metadata; the 3 rows without POM
  metadata were verified from the jars' LICENSE files, §4).
- Container-image licenses come from the upstream projects' repositories, not from the exact
  image filesystem contents.
- This audit is not legal advice.
