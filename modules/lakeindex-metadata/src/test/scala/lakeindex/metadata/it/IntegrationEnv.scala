// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.metadata.it

import java.nio.file.{Files, Path, Paths}
import java.sql.{Connection, DriverManager, ResultSet}
import java.util.Properties

import scala.jdk.CollectionConverters._

import org.scalatest.Tag

import lakeindex.catalog.{PolarisIcebergCatalogAdapter, TableRef}
import lakeindex.metadata.config.SyncConfig
import lakeindex.metadata.persistence.{
  BoundedConnectionPool,
  InventoryDao,
  MetadataError,
  Migrations,
  WorkloadTelemetryDao
}

/** Integration tests are excluded from `sbt test` and run only under `sbt itest`. */
object IntegrationTag extends Tag("lakeindex.tags.Integration")

/** Shared fixture for the live local stack (Polaris + RustFS + PostgreSQL + Trino).
  *
  * The inventory database is a dedicated `lakeindex_itest` database so tests never touch the
  * development `lakeindex` state. All values come from `.env` (or the process environment), the
  * same source the CLI launcher uses.
  */
final class IntegrationEnv private (
    val config: SyncConfig,
    val pool: BoundedConnectionPool,
    val dao: InventoryDao,
    val telemetryDao: WorkloadTelemetryDao
) extends AutoCloseable {

  lazy val adapter: PolarisIcebergCatalogAdapter = new PolarisIcebergCatalogAdapter(config.polaris)

  def withConnection[A](operation: String)(body: Connection => A): A =
    pool.withConnection(operation) { connection =>
      try Right(body(connection))
      catch {
        case sql: java.sql.SQLException =>
          Left(
            MetadataError.PersistenceFailed(
              operation,
              Option(sql.getMessage).getOrElse(sql.getClass.getSimpleName)
            )
          )
      }
    } match {
      case Right(value) => value
      case Left(error)  => throw new IllegalStateException(error.detail, null)
    }

  def execute(sql: String): Unit = executeBound(sql)(_ => ())

  def executeBound(sql: String)(bind: java.sql.PreparedStatement => Unit): Unit =
    withConnection("itest execute") { connection =>
      val statement = connection.prepareStatement(sql)
      try {
        bind(statement)
        statement.execute()
      } finally statement.close()
    }

  def query[A](sql: String)(
      bind: java.sql.PreparedStatement => Unit
  )(read: ResultSet => A): A =
    withConnection("itest query") { connection =>
      val statement = connection.prepareStatement(sql)
      try {
        bind(statement)
        val result = statement.executeQuery()
        try read(result)
        finally result.close()
      } finally statement.close()
    }

  /** Drop every inventory row for a table (cascades to snapshots, files, membership, checkpoint).
    */
  def purgeTable(tableUuid: lakeindex.model.TableUuid): Unit =
    executeBound("DELETE FROM iceberg_tables WHERE table_uuid = ?")(_.setObject(1, tableUuid.value))

  def purgeNamespace(catalogName: String, namespace: String): Unit =
    executeBound("DELETE FROM iceberg_tables WHERE catalog_name = ? AND namespace = ?") {
      statement =>
        statement.setString(1, catalogName)
        statement.setString(2, namespace)
    }

  def loadTableInfo(namespace: String, table: String): lakeindex.catalog.TableInfo =
    adapter.loadTableInfo(TableRef(namespace, table)) match {
      case Right(info) => info
      case Left(error) => throw new IllegalStateException(s"${error.operation}: ${error.detail}")
    }

  override def close(): Unit = {
    adapter.close()
    pool.close()
  }
}

object IntegrationEnv {

  val itestDatabase = "lakeindex_itest"

  def open(): IntegrationEnv = {
    loadJdbcDrivers()
    val env = environment()
    def lookup(key: String): Option[String] =
      if (key == "LAKEINDEX_PG_DATABASE") Some(itestDatabase) else env.get(key)

    val config = SyncConfig.fromEnv(lookup, "polaris") match {
      case Right(value) => value
      case Left(error) =>
        throw new IllegalStateException(s"integration configuration: ${error.render}")
    }
    ensureDatabase(config)
    val pool = new BoundedConnectionPool(config.postgres)
    val dao = new InventoryDao(pool)
    val telemetryDao = new WorkloadTelemetryDao(pool)
    Migrations.apply(pool) match {
      case Right(_) => new IntegrationEnv(config, pool, dao, telemetryDao)
      case Left(error) =>
        pool.close()
        throw new IllegalStateException(s"migration failed: ${error.detail}")
    }
  }

  /** Register JDBC drivers explicitly.
    *
    * Service-loaded drivers can miss the first `DriverManager` call when sbt runs several module
    * test classloaders in one JVM. Loading by name is deterministic.
    */
  private[it] def loadJdbcDrivers(): Unit =
    Vector("org.postgresql.Driver", "io.trino.jdbc.TrinoDriver").foreach { name =>
      try Class.forName(name, true, Thread.currentThread().getContextClassLoader)
      catch { case _: ClassNotFoundException => () }
    }

  /** Create the dedicated test database by connecting to the development database. */
  private def ensureDatabase(config: SyncConfig): Unit = {
    val admin = config.postgres.copy(database =
      if (config.postgres.database == itestDatabase) "lakeindex" else config.postgres.database
    )
    val properties = new Properties()
    properties.setProperty("user", admin.user)
    properties.setProperty("password", admin.password)
    properties.setProperty("connectTimeout", "5")
    val connection = DriverManager.getConnection(admin.jdbcUrl, properties)
    try {
      val exists = connection
        .createStatement()
        .executeQuery(s"SELECT 1 FROM pg_database WHERE datname = '$itestDatabase'")
      val present =
        try exists.next()
        finally exists.close()
      if (!present) {
        val statement = connection.createStatement()
        try statement.execute(s"CREATE DATABASE $itestDatabase")
        catch {
          case sql: java.sql.SQLException if sql.getSQLState == "42P04" => () // concurrent create
        } finally statement.close()
      }
    } finally connection.close()
  }

  /** Process environment first, then `.env` from the repository root as a fallback. */
  private[it] def environment(): Map[String, String] = {
    val file = repoRoot.resolve(".env")
    val fromFile =
      if (Files.exists(file))
        Files
          .readAllLines(file)
          .asScala
          .map(_.trim)
          .filter(line => line.nonEmpty && !line.startsWith("#") && line.contains("="))
          .map { line =>
            val index = line.indexOf('=')
            line.substring(0, index).trim -> line.substring(index + 1).trim
          }
          .toMap
      else Map.empty[String, String]
    fromFile ++ sys.env
  }

  private def repoRoot: Path = {
    var current = Paths.get(sys.props("user.dir")).toAbsolutePath.normalize()
    while (current != null && !Files.exists(current.resolve("versions.env"))) {
      current = current.getParent
    }
    if (current == null) throw new IllegalStateException("could not locate the repository root")
    current
  }
}

/** Minimal Trino JDBC client used as an independent reader of Iceberg metadata. */
final class TrinoClient(
    url: String,
    user: String,
    catalog: String,
    schema: String,
    connectTimeoutSeconds: Int = 10
) {

  private def connect(): Connection = {
    IntegrationEnv.loadJdbcDrivers()
    val properties = new Properties()
    properties.setProperty("user", user)
    DriverManager.getConnection(s"$url/$catalog/$schema", properties)
  }

  def execute(sql: String): Unit = {
    val connection = connect()
    try {
      val statement = connection.createStatement()
      try statement.execute(sql)
      finally statement.close()
    } finally connection.close()
  }

  def rows[A](sql: String)(read: ResultSet => A): Vector[A] = {
    val connection = connect()
    try {
      val statement = connection.createStatement()
      try {
        val result = statement.executeQuery(sql)
        try {
          val builder = Vector.newBuilder[A]
          while (result.next()) builder += read(result)
          builder.result()
        } finally result.close()
      } finally statement.close()
    } finally connection.close()
  }

  /** Physical files of a table according to Trino's own `$files` metadata table. */
  def tableFiles(table: String): Vector[(String, Short, Long, Long)] =
    rows(s"""SELECT file_path, content, file_size_in_bytes, record_count FROM "$table$$files"""") {
      result =>
        (result.getString(1), result.getShort(2), result.getLong(3), result.getLong(4))
    }
}

object TrinoClient {

  def fromEnvironment(catalog: String, schema: String): TrinoClient = {
    val env = IntegrationEnv.environment()
    val httpUrl = env.getOrElse("TRINO_URL", "http://localhost:8080")
    val jdbcUrl = "jdbc:trino://" + httpUrl.stripPrefix("http://").stripPrefix("https://")
    new TrinoClient(jdbcUrl, "lakeindex-itest", catalog, schema)
  }
}
