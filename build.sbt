import Dependencies.{Deps, Versions}

ThisBuild / organization := "io.lakeindex"
ThisBuild / scalaVersion := Versions.scala
ThisBuild / version := Versions.lakeIndex

lazy val IntegrationTagName = "lakeindex.tags.Integration"

lazy val itestOnly = taskKey[Unit]("Run only tests tagged lakeindex.tags.Integration")
lazy val stage = taskKey[File]("Stage the ./lakeindex launcher")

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
  itestOnly := (Test / testOnly).toTask(s" -- -n $IntegrationTagName").value
)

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
      Deps.parquetHadoop,
      Deps.hadoopClientApi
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

lazy val metadata = (project in file("modules/lakeindex-metadata"))
  // `test->test` exposes the independent Parquet oracle to the Phase 3 exit-gate suite.
  .dependsOn(model, catalogIceberg, workload, parquet % "compile->compile;test->test")
  .settings(
    commonSettings,
    name := "lakeindex-metadata",
    libraryDependencies += Deps.postgresJdbc,
    // Independent exit-gate oracle: compare inventory with Trino's $files over JDBC only.
    libraryDependencies += Deps.trinoJdbc % Test,
    // Integration suites share one dedicated test database; run them one at a time.
    Test / parallelExecution := false
  )

lazy val advisor = (project in file("modules/lakeindex-advisor"))
  .dependsOn(metadata)
  .settings(
    commonSettings,
    name := "lakeindex-advisor",
    // Plan JSON is written with the same pinned Jackson tree API as the receiver.
    libraryDependencies += Deps.jacksonDatabind
  )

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
    Test / javaOptions ++= Seq(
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
    stage := {
      val log = streams.value.log
      val root = (ThisBuild / baseDirectory).value
      val moduleJar = (Compile / packageBin).value
      val dependencyJars = (Compile / dependencyClasspath).value.files.filter(_.isFile)
      val libDir = root / "target" / "stage" / "lib"
      IO.delete(libDir)
      IO.createDirectory(libDir)
      (dependencyJars :+ moduleJar).foreach { jar =>
        IO.copyFile(jar, libDir / jar.getName)
      }
      val launcher = root / "lakeindex"
      IO.write(
        launcher,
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
          |exec "$JAVA" -cp "$SELF_DIR/target/stage/lib/*" lakeindex.controlplane.Main "$@"
          |""".stripMargin
      )
      launcher.setExecutable(true)
      log.info(s"Staged launcher at $launcher")
      launcher
    }
  )

lazy val benchmark = (project in file("modules/lakeindex-benchmark"))
  .dependsOn(controlPlane)
  .settings(
    commonSettings,
    name := "lakeindex-benchmark",
    libraryDependencies += Deps.trinoJdbc
  )

lazy val root = (project in file("."))
  .aggregate(
    model,
    catalogIceberg,
    parquet,
    workload,
    metadata,
    advisor,
    maintenanceSpark,
    controlPlane,
    benchmark
  )
  .settings(
    name := "lakeindex",
    publish / skip := true
  )

addCommandAlias("fmtCheck", ";scalafmtCheckAll;scalafmtSbtCheck")
addCommandAlias("ci", ";fmtCheck;compile;test")
addCommandAlias(
  "itest",
  Seq(
    model,
    catalogIceberg,
    parquet,
    workload,
    metadata,
    advisor,
    maintenanceSpark,
    controlPlane,
    benchmark
  ).map(project => s";${project.id}/itestOnly").mkString
)
