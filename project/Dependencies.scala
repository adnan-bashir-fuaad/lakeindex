// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

import java.io.File

import scala.io.Source

import sbt._

/** Dependency coordinates. Every version literal lives in `versions.env`. */
object Dependencies {

  private val versionsFile = new File("versions.env")

  private lazy val versions: Map[String, String] = {
    require(
      versionsFile.isFile,
      s"versions.env not found at ${versionsFile.getAbsolutePath}; run sbt from the repository root"
    )
    Source
      .fromFile(versionsFile)
      .getLines()
      .map(_.trim)
      .filter(line => line.nonEmpty && !line.startsWith("#"))
      .map { line =>
        line.split("=", 2) match {
          case Array(key, value) => key.trim -> value.trim
          case _                 => sys.error(s"Malformed line in versions.env: $line")
        }
      }
      .toMap
  }

  private def version(key: String): String =
    versions.getOrElse(key, sys.error(s"Missing $key in versions.env"))

  object Versions {
    val lakeIndex: String =
      sys.env.get("LAKEINDEX_VERSION").map(_.trim).filter(_.nonEmpty).getOrElse {
        version("LAKEINDEX_VERSION")
      }
    val scala: String = version("SCALA_VERSION")
    val scalaTest: String = version("SCALATEST_VERSION")
    val jdkRelease: String = version("JDK_RELEASE")

    // Phase 0b pins; declared here so no version literal enters build.sbt.
    val iceberg: String = version("ICEBERG_VERSION")
    val spark: String = version("SPARK_VERSION")
    val trinoJdbc: String = version("TRINO_JDBC_VERSION")
    val parquet: String = version("PARQUET_VERSION")
    val hadoopClient: String = version("HADOOP_CLIENT_VERSION")
    val calcite: String = version("CALCITE_VERSION")
    val jackson: String = version("JACKSON_VERSION")
    val postgresJdbc: String = version("POSTGRES_JDBC_VERSION")
  }

  /** Iceberg's Spark artifacts are named for the Spark major.minor line and Scala binary version.
    * Derive both from the pins so a version bump cannot silently select a mismatched artifact.
    */
  private object SparkArtifacts {
    val majorMinor: String = {
      val parts = Versions.spark.split('.')
      require(
        parts.length >= 2,
        s"SPARK_VERSION must look like MAJOR.MINOR.PATCH: ${Versions.spark}"
      )
      s"${parts(0)}.${parts(1)}"
    }

    val scalaBinary: String = Versions.scala.split('.').take(2).mkString(".")
  }

  object Deps {
    val scalaTest: ModuleID = "org.scalatest" %% "scalatest" % Versions.scalaTest % Test

    /** SQL parsing only; no Calcite execution or schema dependency. */
    val calciteCore: ModuleID = "org.apache.calcite" % "calcite-core" % Versions.calcite

    /** JSON tree parsing for Trino event payloads; no databind of attacker-controlled types. */
    val jacksonDatabind: ModuleID =
      "com.fasterxml.jackson.core" % "jackson-databind" % Versions.jackson

    /** Spark's Scala module must match the databind version selected for the whole build. */
    val jacksonModuleScala: ModuleID =
      "com.fasterxml.jackson.module" %% "jackson-module-scala" % Versions.jackson

    /** Trino JDBC driver only; never the server or Trino classes. */
    val trinoJdbc: ModuleID = "io.trino" % "trino-jdbc" % Versions.trinoJdbc

    /** Iceberg Java core: catalog APIs, REST catalog client, table metadata and manifest readers.
      */
    val icebergCore: ModuleID = "org.apache.iceberg" % "iceberg-core" % Versions.iceberg

    /** Iceberg's Spark integration (catalog, actions). Spark itself is declared separately. */
    val icebergSpark: ModuleID = "org.apache.iceberg" %
      s"iceberg-spark-${SparkArtifacts.majorMinor}_${SparkArtifacts.scalaBinary}" % Versions.iceberg

    /** Parquet and generic-record Iceberg writers used by the delete-file test fixture. */
    val icebergParquet: ModuleID = "org.apache.iceberg" % "iceberg-parquet" % Versions.iceberg
    val icebergData: ModuleID = "org.apache.iceberg" % "iceberg-data" % Versions.iceberg

    /** Spark SQL for the in-process maintenance rewrite. Never a server dependency. */
    val sparkSql: ModuleID = "org.apache.spark" %% "spark-sql" % Versions.spark

    /** S3FileIO for manifest/data reads through the S3 API. */
    val icebergAws: ModuleID = "org.apache.iceberg" % "iceberg-aws" % Versions.iceberg

    /** Shaded AWS SDK classes the bundle relocates; required at runtime by iceberg-aws. */
    val icebergAwsBundle: ModuleID = "org.apache.iceberg" % "iceberg-aws-bundle" % Versions.iceberg

    /** PostgreSQL driver for LakeIndex operational state only; never the catalog authority. */
    val postgresJdbc: ModuleID = "org.postgresql" % "postgresql" % Versions.postgresJdbc

    /** Parquet format structs and the footer reader used by the physical inspector. */
    val parquetFormatStructures: ModuleID =
      "org.apache.parquet" % "parquet-format-structures" % Versions.parquet

    /** Parquet InputFile/SeekableInputStream abstractions; no Hadoop client is required. */
    val parquetCommon: ModuleID = "org.apache.parquet" % "parquet-common" % Versions.parquet

    /** Parquet reader/writer runtime: Phase 3 test fixtures and the measurement driver (research).
      */
    val parquetHadoop: ModuleID =
      "org.apache.parquet" % "parquet-hadoop" % Versions.parquet

    /** Hadoop API types parquet-hadoop signatures reference; fixtures and the measurement driver.
      */
    val hadoopClientApi: ModuleID =
      "org.apache.hadoop" % "hadoop-client-api" % Versions.hadoopClient

    /** Shaded Hadoop runtime (woodstox and friends) needed when parquet-hadoop opens a reader
      * through its Hadoop configuration path (measurement driver only; no cluster code).
      */
    val hadoopClientRuntime: ModuleID =
      "org.apache.hadoop" % "hadoop-client-runtime" % Versions.hadoopClient
  }
}
