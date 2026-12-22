<!-- SPDX-FileCopyrightText: 2026 Adnan Bashir -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

# Compatibility

LakeIndex uses Scala 2.13 on JDK 21. Only the pins below are supported; other versions are untested. Dates are 2026-12-20.

| Component | Version tested | Status |
| --- | --- | --- |
| Runtime JDK (`JRE_BASE_IMAGE`, linux/arm64) | 21.0.13.1 (`eclipse-temurin:21.0.13.1_2-jre-ubi9-minimal`) | tested — Phase 2 local image built (96-jar Spark-free runtime), container `--version`/`--help`, `index serve` `/v1/status` healthy, one-shot `index build` |
| Runtime JDK (`JRE_BASE_IMAGE`, linux/amd64) | 21.0.13.1 | untested — CI only |
| Build JDK (`JDK_BASE_IMAGE`) | 21.0.13.1 (`eclipse-temurin:21.0.13.1_2-jdk-noble`) | tested — local arm64 image build; amd64 untested |
| Scala | 2.13.18 | tested — `sbt ci` and packaging |
| Iceberg | 1.12.0 | tested — host `sbt ci`; container `sync`/`advisor plan` against local Polaris |
| Spark | 4.1.4 | untested — assembly built with Spark provided; no `spark-submit` run |
| Trino | 484 | untested — separate container only; not in the image |
| Parquet | 1.18.2 | tested — host `sbt ci` |
| PostgreSQL JDBC | 42.7.15 | tested — container `sync`/`advisor plan` against local PostgreSQL |

## Spark maintenance assembly

`lakeindex-maintenance-spark_2.13-<version>-assembly.jar` is built with `sbt maintenanceSpark/assembly`, against Spark 4.1.4, Iceberg 1.12.0 (`iceberg-spark-4.1_2.13`) and Scala 2.13.18. Spark, Iceberg, Hadoop, Scala standard library and Trino jars are excluded from the JAR; supply the matching Spark and Iceberg runtime through `spark-submit`. The module's runnable entry point is `lakeindex.maintenance.SortedLayoutPrep` (the policy-gated `maintenance rewrite` command runs via the CLI/control plane outside the Docker image). The invocation was not executed in this packaging pass (untested):

```bash
spark-submit \
  --class lakeindex.maintenance.SortedLayoutPrep \
  --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0,org.apache.iceberg:iceberg-aws-bundle:1.12.0 \
  lakeindex-maintenance-spark_2.13-<version>-assembly.jar <layout-prep-args>
```
