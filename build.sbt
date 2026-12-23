// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

import Dependencies.{Deps, Versions}
import de.heikoseeberger.sbtheader.{CommentStyle, FileType, License}

ThisBuild / organization := "io.lakeindex"
ThisBuild / scalaVersion := Versions.scala
ThisBuild / version := Versions.lakeIndex
// Phase L (D45–D46): license metadata; homepage is the repository's real remote.
ThisBuild / organizationName := "LakeIndex"
ThisBuild / startYear := Some(2026)
ThisBuild / licenses := Seq("Apache-2.0" -> url("https://www.apache.org/licenses/LICENSE-2.0"))
ThisBuild / homepage := Some(url("https://github.com/adnan-bashir-fuaad/lakeindex"))

lazy val IntegrationTagName = "lakeindex.tags.Integration"

lazy val itestOnly = taskKey[Unit]("Run only tests tagged lakeindex.tags.Integration")
lazy val stage = taskKey[File]("Stage the ./lakeindex launcher")
lazy val imageStage = taskKey[File]("Stage a Spark-free CLI distribution for the Docker image")
lazy val licenseReportRows =
  taskKey[Vector[LicenseReport.Row]]("Dependency license rows from the update report (Phase L)")
lazy val licenseReport =
  taskKey[File]("Write the merged dependency license report CSV (Phase L)")

lazy val commonSettings = Seq(
  scalacOptions ++= Seq(
    "-encoding",
    "UTF-8",
    "-release",
    Versions.jdkRelease,
    "-deprecation",
    "-feature",
    "-unchecked",
    "-Xlint"
  ),
  javacOptions ++= Seq("--release", Versions.jdkRelease),
  exportJars := true,
  libraryDependencies += Deps.scalaTest,
  // `test` excludes integration-tagged tests; `testOnly` stays unfiltered so `itestOnly`
  // can select the tag explicitly with -n.
  Test / test := (Test / testOnly).toTask(s" -- -l $IntegrationTagName").value,
  itestOnly := (Test / testOnly).toTask(s" -- -n $IntegrationTagName").value,
  // Phase L (D49): per-project dependency license rows; the root task merges them.
  licenseReportRows := LicenseReport.rowsFrom(update.value),
  // Phase L (D49): short SPDX header in every Scala source (`SPDX-FileCopyrightText: 2026
  // Adnan Bashir` + `SPDX-License-Identifier: Apache-2.0`), two `//` lines; `headerCheckAll`
  // (part of `sbt ci`) enforces it via sbt-header. License.Custom is used because the
  // SpdxSyntax style of License.ALv2 emits a plain "Copyright ..." line instead of the
  // SPDX-FileCopyrightText tag.
  headerLicense := Some(
    License.Custom(
      "SPDX-FileCopyrightText: 2026 Adnan Bashir\nSPDX-License-Identifier: Apache-2.0"
    )
  ),
  headerMappings := headerMappings.value + (FileType.scala -> CommentStyle.cppStyleLineComment)
)

/** Stage a self-contained launcher: the module jar plus its dependency classpath under
  * `target/<libDirName>/lib`, and a `./<launcherName>` script that loads `.env` defaults.
  */
def renderLauncherScript(
    libDirName: String,
    jvmOptions: String,
    mainClass: String,
    defaultJavaToolOptions: String = ""
): String = {
  val template =
    """#!/bin/sh
      |set -eu
      |SELF_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
      |# Local configuration defaults from .env. Explicitly exported variables win; values are
      |# never printed by the launcher itself (see --show-config for the redacted view).
      |if [ -f "$SELF_DIR/.env" ]; then
      |  while IFS= read -r line || [ -n "$line" ]; do
      |    case "$line" in '' | '#'*) continue ;; esac
      |    key=${line%%=*}
      |    case "$key" in *[!A-Za-z0-9_]*) continue ;; esac
      |    value=${line#*=}
      |    eval "current=\${$key-}"
      |    [ -n "$current" ] || export "$key=$value"
      |  done < "$SELF_DIR/.env"
      |fi
      |if [ -n "${JAVA_HOME:-}" ]; then JAVA="$JAVA_HOME/bin/java"; else JAVA=java; fi
      |__DEFAULT_JAVA_TOOL_OPTIONS__exec "$JAVA" __JVM_OPTIONS__-cp "$SELF_DIR/target/__LIB_DIR__/lib/*" __MAIN_CLASS__ "$@"
      |""".stripMargin
  val defaultOptions =
    if (defaultJavaToolOptions.trim.isEmpty) ""
    else
      "if [ -z \"${JAVA_TOOL_OPTIONS:-}\" ]; then\n" +
        "  JAVA_TOOL_OPTIONS=\"" + defaultJavaToolOptions.trim + "\"\n" +
        "  export JAVA_TOOL_OPTIONS\n" +
        "fi\n"
  template
    .replace("__DEFAULT_JAVA_TOOL_OPTIONS__", defaultOptions)
    .replace("__JVM_OPTIONS__", jvmOptions)
    .replace("__LIB_DIR__", libDirName)
    .replace("__MAIN_CLASS__", mainClass)
}

def stageLauncher(
    launcherName: String,
    libDirName: String,
    jvmOptions: String,
    mainClass: String
) = Def.task {
  val log = streams.value.log
  val root = (ThisBuild / baseDirectory).value
  val moduleJar = (Compile / packageBin).value
  val dependencyJars = (Compile / dependencyClasspath).value.files.filter(_.isFile)
  val libDir = root / "target" / libDirName / "lib"
  IO.delete(libDir)
  IO.createDirectory(libDir)
  (dependencyJars :+ moduleJar).foreach { jar =>
    IO.copyFile(jar, libDir / jar.getName)
  }
  val launcher = root / launcherName
  IO.write(launcher, renderLauncherScript(libDirName, jvmOptions, mainClass))
  launcher.setExecutable(true)
  log.info(s"Staged launcher at $launcher")
  launcher
}

/** Host profile for the benchmark runner JVM (ARCHITECTURE §11.1): 3 GiB heap and the JDK module
  * opens Spark 4.1 needs in local mode, matching the maintenance test JVM.
  */
def assemblyExcludedJar(name: String): Boolean =
  name.startsWith("spark-") ||
    name.startsWith("iceberg-") ||
    name.startsWith("scala-library-") ||
    name.startsWith("scala-reflect-") ||
    name.startsWith("scala-compiler-") ||
    name.startsWith("hadoop-") ||
    name.startsWith("trino-")

val BenchJvmOptions: String =
  Seq(
    "-Xmx3g",
    "-XX:+UseG1GC",
    "-Dio.netty.tryReflectionSetAccessible=true",
    "--add-opens=java.base/java.lang=ALL-UNNAMED",
    "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
    "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
    "--add-opens=java.base/java.io=ALL-UNNAMED",
    "--add-opens=java.base/java.net=ALL-UNNAMED",
    "--add-opens=java.base/java.nio=ALL-UNNAMED",
    "--add-opens=java.base/java.util=ALL-UNNAMED",
    "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
    "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
    "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
    "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
    "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"
  ).mkString(" ") + " "

lazy val model = (project in file("modules/lakeindex-model"))
  .settings(commonSettings, name := "lakeindex-model")

lazy val catalogIceberg = (project in file("modules/lakeindex-catalog-iceberg"))
  .dependsOn(model)
  .settings(
    commonSettings,
    name := "lakeindex-catalog-iceberg",
    libraryDependencies ++= Seq(Deps.icebergCore, Deps.icebergAws, Deps.icebergAwsBundle)
  )

lazy val parquet = (project in file("modules/lakeindex-parquet"))
  .dependsOn(model)
  .settings(
    commonSettings,
    name := "lakeindex-parquet",
    libraryDependencies ++= Seq(
      Deps.parquetCommon,
      Deps.parquetFormatStructures,
      Deps.parquetHadoop % Test,
      Deps.hadoopClientApi % Test
    ),
    // Fixture writers and temp files are shared per suite; run suites serially.
    Test / parallelExecution := false
  )

lazy val workload = (project in file("modules/lakeindex-workload"))
  .dependsOn(model)
  .settings(
    commonSettings,
    name := "lakeindex-workload",
    libraryDependencies ++= Seq(Deps.calciteCore, Deps.jacksonDatabind)
  )

/** FloeScan-leaning derived sidecar index core: shared conservative pruning/page-index types,
  * sidecar artifact model + codec, index builder and lookup planner/cache. Pure library; it never
  * depends on policy/advisor, PostgreSQL, Spark or an engine.
  */
lazy val index = (project in file("modules/lakeindex-index"))
  .dependsOn(model, catalogIceberg, parquet)
  .settings(
    commonSettings,
    name := "lakeindex-index",
    libraryDependencies ++= Seq(
      Deps.parquetHadoop,
      Deps.hadoopClientApi,
      Deps.hadoopClientRuntime
    ),
    // Fixture writers and temp files are shared per suite; run suites serially.
    Test / parallelExecution := false
  )

lazy val metadata = (project in file("modules/lakeindex-metadata"))
  // `test->test` exposes the independent Parquet oracle to the Phase 3 exit-gate suite.
  .dependsOn(model, catalogIceberg, workload, parquet % "compile->compile;test->test", index)
  .settings(
    commonSettings,
    name := "lakeindex-metadata",
    libraryDependencies += Deps.postgresJdbc,
    // Independent exit-gate oracle: compare inventory with Trino's $files over JDBC only.
    libraryDependencies += Deps.trinoJdbc % Test,
    // Integration suites share one dedicated test database; run them one at a time.
    Test / parallelExecution := false
  )

/** First-party engine-neutral scan adapter (Phase 9): consumes the HTTP lookup protocol, reads
  * Iceberg table files through the catalog's FileIO, and applies candidate row ranges with
  * parquet-mr's row-range filtered reader. It is a reference adapter, not a Trino/DuckDB plugin.
  */
lazy val adapter = (project in file("modules/lakeindex-adapter"))
  .dependsOn(metadata)
  .settings(
    commonSettings,
    name := "lakeindex-adapter",
    libraryDependencies ++= Seq(
      Deps.parquetHadoop,
      Deps.hadoopClientApi,
      Deps.hadoopClientRuntime,
      Deps.jacksonDatabind
    ),
    stage := stageLauncher(
      "lakeindex-adapter",
      "adapter-stage",
      "",
      "lakeindex.adapter.AdapterMain"
    ).value
  )

lazy val advisor = (project in file("modules/lakeindex-advisor"))
  .dependsOn(metadata)
  .settings(
    commonSettings,
    name := "lakeindex-advisor",
    // Plan JSON is written with the same pinned Jackson tree API as the receiver.
    libraryDependencies += Deps.jacksonDatabind
  )

/** Host JVM options for Spark 4.1 in local mode (heap + JDK module opens, ARCHITECTURE §11.1). */
val SparkHostJvmOptions: Seq[String] = Seq(
  "-Xmx3g",
  "-XX:+UseG1GC",
  "-Dio.netty.tryReflectionSetAccessible=true",
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
  "--add-opens=java.base/java.io=ALL-UNNAMED",
  "--add-opens=java.base/java.net=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
  "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
  "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"
)

/** Image runtime JVM options: heap/metaspace/code-cache come from JAVA_TOOL_OPTIONS. The launcher
  * only supplies a default when the variable is unset (the compose file sets it).
  */
val ImageJavaToolOptionsDefault: String =
  "-Xms256m -Xmx768m -XX:MaxMetaspaceSize=192m -XX:ReservedCodeCacheSize=64m"

val ImageJvmOptions: String =
  Seq(
    "-XX:+UseG1GC",
    "-Dio.netty.tryReflectionSetAccessible=true",
    "--add-opens=java.base/java.lang=ALL-UNNAMED",
    "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
    "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
    "--add-opens=java.base/java.io=ALL-UNNAMED",
    "--add-opens=java.base/java.net=ALL-UNNAMED",
    "--add-opens=java.base/java.nio=ALL-UNNAMED",
    "--add-opens=java.base/java.util=ALL-UNNAMED",
    "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
    "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
    "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
    "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
    "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED"
  ).mkString(" ") + " "

lazy val maintenanceSpark = (project in file("modules/lakeindex-maintenance-spark"))
  // `test->test` exposes the live-stack fixture and Trino JDBC helper for the conflict-policy ITs.
  .dependsOn(advisor, metadata % "test->test")
  .settings(
    commonSettings,
    name := "lakeindex-maintenance-spark",
    libraryDependencies ++= Seq(
      Deps.icebergSpark,
      Deps.sparkSql,
      // Spark 4.1 pins jackson-module-scala 2.21.x, which refuses databind 2.22.x. Align the
      // module with the build's databind pin instead of downgrading the telemetry path.
      Deps.jacksonModuleScala,
      Deps.trinoJdbc % Test,
      // Delete-file fixture writers; production rewrites go through the Spark action only.
      Deps.icebergParquet % Test,
      Deps.icebergData % Test
    ),
    // Spark runs in the host JVM (ARCHITECTURE §11.1). The driver heap is a process setting:
    // `spark.driver.memory` is ignored in local mode, so the forked test JVM carries the 3 GiB.
    Test / fork := true,
    Test / parallelExecution := false,
    Test / javaOptions ++= SparkHostJvmOptions,
    // Paper layout prep (Phase R) runs the same Spark action from `main`; fork it the same way.
    Compile / run / fork := true,
    Compile / run / javaOptions ++= SparkHostJvmOptions,
    // Phase P: assembly JAR; Spark/Iceberg runtime classes are supplied by the user's Spark.
    assembly / test := {},
    assembly / mainClass := Some("lakeindex.maintenance.SortedLayoutPrep"),
    assembly / assemblyJarName :=
      s"lakeindex-maintenance-spark_${scalaBinaryVersion.value}-${version.value}-assembly.jar",
    assembly / assemblyOption := (assembly / assemblyOption).value.withIncludeScala(false),
    assembly / assemblyExcludedJars :=
      (Compile / fullClasspath).value.filter(entry => assemblyExcludedJar(entry.data.getName)),
    assembly / assemblyMergeStrategy := {
      case PathList("META-INF", "services", _*) => MergeStrategy.concat
      case PathList("META-INF", xs @ _*)
          if xs.lastOption
            .exists(x => x.endsWith(".SF") || x.endsWith(".DSA") || x.endsWith(".RSA")) =>
        MergeStrategy.discard
      case PathList("META-INF", "versions", xs @ _*)
          if xs.lastOption.contains("module-info.class") =>
        MergeStrategy.discard
      case "module-info.class"            => MergeStrategy.discard
      case PathList("META-INF", _*)       => MergeStrategy.discard
      case x if x.startsWith("META-INF/") => MergeStrategy.discard
      case x                              => MergeStrategy.first
    }
  )

lazy val controlPlane = (project in file("modules/lakeindex-control-plane"))
  // `test->test` exposes the shared live-stack fixture (IntegrationEnv) to the telemetry suite.
  .dependsOn(advisor, maintenanceSpark, metadata % "compile->compile;test->test")
  .settings(
    commonSettings,
    name := "lakeindex-control-plane",
    libraryDependencies += Deps.trinoJdbc % Test,
    Compile / sourceGenerators += Def.task {
      val output =
        (Compile / sourceManaged).value / "lakeindex" / "controlplane" / "BuildInfo.scala"
      IO.write(
        output,
        s"""package lakeindex.controlplane
           |
           |object BuildInfo {
           |  val version: String = "${Versions.lakeIndex}"
           |  val scalaVersion: String = "${Versions.scala}"
           |  val jdkRelease: String = "${Versions.jdkRelease}"
           |}
           |""".stripMargin
      )
      Seq(output)
    }.taskValue,
    // `maintenance rewrite` loads Spark for the manual rewrite path; the launcher therefore
    // carries the same 3 GiB heap and JDK module opens as the maintenance/benchmark JVMs.
    stage := stageLauncher(
      "lakeindex",
      "stage",
      SparkHostJvmOptions.mkString(" ") + " ",
      "lakeindex.controlplane.Main"
    ).value,
    // Phase P / quickstart Phase 2: Spark-free image staging. The runtime classpath is the
    // control-plane modules' own runtime classpath without maintenanceSpark (and therefore
    // without Spark, iceberg-spark, Trino JDBC, Jackson Scala modules and other Spark
    // transitive jars). The reference scan adapter is included so quickstart users never need
    // a host JDK or sbt to run it. The launcher keeps heap/metaspace settings in
    // JAVA_TOOL_OPTIONS.
    imageStage := {
      val log = streams.value.log
      val root = (ThisBuild / baseDirectory).value
      stage.value
      val imageRoot = root / "target" / "image-stage"
      IO.delete(imageRoot)
      val libDir = imageRoot / "target" / "stage" / "lib"
      IO.createDirectory(libDir)
      val moduleJars = Seq(
        (model / Compile / packageBin).value,
        (catalogIceberg / Compile / packageBin).value,
        (parquet / Compile / packageBin).value,
        (workload / Compile / packageBin).value,
        (index / Compile / packageBin).value,
        (metadata / Compile / packageBin).value,
        (advisor / Compile / packageBin).value,
        (adapter / Compile / packageBin).value,
        (Compile / packageBin).value
      )
      val externalJars = Seq(
        (model / Compile / externalDependencyClasspath).value,
        (catalogIceberg / Compile / externalDependencyClasspath).value,
        (parquet / Compile / externalDependencyClasspath).value,
        (workload / Compile / externalDependencyClasspath).value,
        (index / Compile / externalDependencyClasspath).value,
        (metadata / Compile / externalDependencyClasspath).value,
        (advisor / Compile / externalDependencyClasspath).value
      ).flatMap(_.map(_.data)).filter(_.isFile)
      val jarsByName = (moduleJars ++ externalJars).filter(_.isFile).groupBy(_.getName)
      jarsByName.foreach { case (name, files) =>
        if (files.map(_.getCanonicalPath).distinct.size > 1) {
          log.warn(s"imageStage: multiple jars named $name; using ${files.head.getAbsolutePath}")
        }
      }
      val jars = jarsByName.toVector.sortBy(_._1).map(_._2.head)
      jars.foreach(jar => IO.copyFile(jar, libDir / jar.getName))
      val launcher = imageRoot / "lakeindex"
      IO.write(
        launcher,
        renderLauncherScript(
          "stage",
          ImageJvmOptions,
          "lakeindex.controlplane.Main",
          ImageJavaToolOptionsDefault
        )
      )
      launcher.setExecutable(true)
      val adapterLauncher = imageRoot / "lakeindex-adapter"
      IO.write(
        adapterLauncher,
        renderLauncherScript(
          "stage",
          ImageJvmOptions,
          "lakeindex.adapter.AdapterMain",
          ImageJavaToolOptionsDefault
        )
      )
      adapterLauncher.setExecutable(true)
      log.info(s"Staged image runtime: ${jars.size} jars under $libDir")
      imageRoot
    }
  )

lazy val benchmark = (project in file("modules/lakeindex-benchmark"))
  .dependsOn(controlPlane)
  .settings(
    commonSettings,
    name := "lakeindex-benchmark",
    libraryDependencies += Deps.trinoJdbc,
    stage := stageLauncher(
      "lakeindex-bench",
      "bench-stage",
      BenchJvmOptions,
      "lakeindex.benchmark.bench.BenchQuick"
    ).value
  )

// Paper measurement driver (Phase R, PLAN R3): depends inward on model, catalog-iceberg, metadata (config)
// and parquet (Phase 3 inspector); nothing depends on it. Spark stays out of this module.
lazy val research = (project in file("modules/lakeindex-research"))
  .dependsOn(model, catalogIceberg, metadata, parquet, index)
  .settings(
    commonSettings,
    name := "lakeindex-research",
    libraryDependencies ++= Seq(
      Deps.parquetHadoop,
      Deps.hadoopClientApi,
      Deps.hadoopClientRuntime,
      Deps.jacksonDatabind,
      // Stock-Trino end-to-end reference runs (JDBC driver only; never Trino server classes).
      Deps.trinoJdbc
    ),
    // Fixture files are shared per suite; run suites serially.
    Test / parallelExecution := false
  )

lazy val root = (project in file("."))
  .aggregate(
    model,
    catalogIceberg,
    parquet,
    workload,
    index,
    metadata,
    adapter,
    advisor,
    maintenanceSpark,
    controlPlane,
    benchmark,
    research
  )
  .settings(
    name := "lakeindex",
    publish / skip := true,
    // Phase L (D49): merged dependency license report over every module and transitive.
    licenseReport := {
      val rows =
        (model / licenseReportRows).value ++
          (catalogIceberg / licenseReportRows).value ++
          (parquet / licenseReportRows).value ++
          (workload / licenseReportRows).value ++
          (index / licenseReportRows).value ++
          (metadata / licenseReportRows).value ++
          (adapter / licenseReportRows).value ++
          (advisor / licenseReportRows).value ++
          (maintenanceSpark / licenseReportRows).value ++
          (controlPlane / licenseReportRows).value ++
          (benchmark / licenseReportRows).value ++
          (research / licenseReportRows).value
      LicenseReport.write(
        target.value / "license-reports" / "dependency-licenses.csv",
        LicenseReport.merge(rows)
      )
    }
  )

addCommandAlias("fmtCheck", ";scalafmtCheckAll;scalafmtSbtCheck")
addCommandAlias("ci", ";fmtCheck;headerCheckAll;compile;test")
addCommandAlias(
  "itest",
  Seq(
    model,
    catalogIceberg,
    parquet,
    workload,
    index,
    metadata,
    adapter,
    advisor,
    maintenanceSpark,
    controlPlane,
    benchmark,
    research
  ).map(project => s";${project.id}/itestOnly").mkString
)
