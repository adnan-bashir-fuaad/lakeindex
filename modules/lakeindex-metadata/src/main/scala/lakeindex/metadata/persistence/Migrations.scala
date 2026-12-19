// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.metadata.persistence

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.sql.Connection

import scala.io.Source

/** A forward-only SQL migration. The SQL lives in a resource file; this list is code so the order
  * is explicit and testable (a resource directory cannot be enumerated reliably from a jar).
  */
final case class Migration(version: Int, name: String, resource: String) {
  require(version > 0, "migration version must be positive")
}

object Migrations {

  val all: Vector[Migration] = Vector(
    Migration(1, "inventory", "/db/migration/V1__inventory.sql"),
    Migration(2, "workload_telemetry", "/db/migration/V2__workload_telemetry.sql"),
    Migration(3, "index_registry", "/db/migration/V3__index_registry.sql"),
    Migration(
      4,
      "workload_probe_annotations",
      "/db/migration/V4__workload_probe_annotations.sql"
    ),
    Migration(5, "agentic_probe_telemetry", "/db/migration/V5__agentic_probe_telemetry.sql")
  )

  private val lockKey = "lakeindex.inventory.migrations"

  def load(migration: Migration): Either[MetadataError, String] =
    Option(getClass.getResourceAsStream(migration.resource)) match {
      case None =>
        Left(
          MetadataError.MigrationFailed(
            Some(migration.version),
            s"migration resource ${migration.resource} is missing"
          )
        )
      case Some(stream) =>
        val source = Source.fromInputStream(stream, "UTF-8")
        try Right(source.mkString)
        finally source.close()
    }

  def checksum(sql: String): String = {
    val digest = MessageDigest.getInstance("SHA-256")
    digest
      .digest(sql.getBytes(StandardCharsets.UTF_8))
      .map(byte => f"${byte & 0xff}%02x")
      .mkString
  }

  /** Apply all pending migrations in one transaction.
    *
    * A transaction-scoped advisory lock serialises concurrent starts (e.g. two CLI invocations). A
    * previously applied migration whose checksum changed aborts the whole run: schema drift must be
    * fixed with a new migration, never by editing history.
    */
  def apply(pool: BoundedConnectionPool): Either[MetadataError, Vector[Int]] =
    pool.withConnection("applyMigrations")(applyToConnection)

  def applyToConnection(connection: Connection): Either[MetadataError, Vector[Int]] = {
    val previousAutoCommit = connection.getAutoCommit
    connection.setAutoCommit(false)
    try {
      acquireLock(connection)
      createBookkeeping(connection)
      val applied = readApplied(connection)
      val appliedVersions = Vector.newBuilder[Int]
      var failure: Option[MetadataError] = None

      val pending = all.sortBy(_.version).iterator
      while (pending.hasNext && failure.isEmpty) {
        val migration = pending.next()
        load(migration) match {
          case Left(error) => failure = Some(error)
          case Right(sql) =>
            val digest = checksum(sql)
            applied.get(migration.version) match {
              case Some(existing) if existing != digest =>
                failure = Some(
                  MetadataError.MigrationFailed(
                    Some(migration.version),
                    s"migration ${migration.version} (${migration.name}) was already applied with a different checksum"
                  )
                )
              case Some(_) => ()
              case None =>
                execute(connection, sql) match {
                  case Left(error) => failure = Some(error)
                  case Right(()) =>
                    record(connection, migration, digest) match {
                      case Left(error) => failure = Some(error)
                      case Right(())   => appliedVersions += migration.version
                    }
                }
            }
        }
      }

      failure match {
        case Some(error) => rollback(connection, error)
        case None =>
          connection.commit()
          Right(appliedVersions.result())
      }
    } catch {
      case sql: java.sql.SQLException =>
        rollback(
          connection,
          MetadataError.MigrationFailed(
            None,
            Option(sql.getMessage).getOrElse(sql.getClass.getSimpleName)
          )
        )
    } finally {
      connection.setAutoCommit(previousAutoCommit)
    }
  }

  private def acquireLock(connection: Connection): Unit = {
    val statement = connection.prepareStatement("SELECT pg_advisory_xact_lock(hashtext(?))")
    try {
      statement.setString(1, lockKey)
      statement.executeQuery().close()
    } finally statement.close()
  }

  private def createBookkeeping(connection: Connection): Unit = {
    val statement = connection.createStatement()
    try
      statement.execute(
        """CREATE TABLE IF NOT EXISTS schema_migrations (
          |  version INTEGER PRIMARY KEY,
          |  name TEXT NOT NULL,
          |  checksum TEXT NOT NULL,
          |  applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
          |)""".stripMargin
      )
    finally statement.close()
  }

  private def readApplied(connection: Connection): Map[Int, String] = {
    val statement = connection.createStatement()
    try {
      val result = statement.executeQuery("SELECT version, checksum FROM schema_migrations")
      val builder = Map.newBuilder[Int, String]
      while (result.next()) builder += result.getInt(1) -> result.getString(2)
      result.close()
      builder.result()
    } finally statement.close()
  }

  private def execute(connection: Connection, sql: String): Either[MetadataError, Unit] = {
    val statement = connection.createStatement()
    try {
      statement.execute(sql)
      Right(())
    } catch {
      case failure: java.sql.SQLException =>
        Left(
          MetadataError.MigrationFailed(
            None,
            Option(failure.getMessage).getOrElse(failure.getClass.getSimpleName)
          )
        )
    } finally statement.close()
  }

  private def record(
      connection: Connection,
      migration: Migration,
      digest: String
  ): Either[MetadataError, Unit] = {
    val statement =
      connection.prepareStatement(
        "INSERT INTO schema_migrations (version, name, checksum) VALUES (?, ?, ?)"
      )
    try {
      statement.setInt(1, migration.version)
      statement.setString(2, migration.name)
      statement.setString(3, digest)
      statement.executeUpdate()
      Right(())
    } catch {
      case failure: java.sql.SQLException =>
        Left(
          MetadataError.MigrationFailed(
            Some(migration.version),
            Option(failure.getMessage).getOrElse(failure.getClass.getSimpleName)
          )
        )
    } finally statement.close()
  }

  private def rollback[A](
      connection: Connection,
      error: MetadataError
  ): Either[MetadataError, A] = {
    try connection.rollback()
    catch { case _: java.sql.SQLException => () }
    Left(error)
  }
}
