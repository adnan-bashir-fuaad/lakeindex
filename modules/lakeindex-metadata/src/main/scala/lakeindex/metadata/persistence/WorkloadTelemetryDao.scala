// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.metadata.persistence

import java.sql.{Connection, PreparedStatement, ResultSet, SQLException, Types, Timestamp}
import java.time.Instant

import lakeindex.model.QueryFingerprint
import lakeindex.workload._

/** Persistence for completed query observations.
  *
  * `event_id` is the primary key, so a Trino retry after a restart is a no-op. Query text is stored
  * only in its redacted form. Engine metrics are nullable: a missing value stays missing.
  */
final class WorkloadTelemetryDao(pool: BoundedConnectionPool) {

  def insertBatch(observations: Vector[QueryObservation]): Either[MetadataError, Int] =
    if (observations.isEmpty) Right(0)
    else
      pool.withConnection("insertWorkloadEvents") { connection =>
        val operation = "insertWorkloadEvents"
        val previousAutoCommit = connection.getAutoCommit
        connection.setAutoCommit(false)
        try {
          var inserted = 0
          observations.foreach { observation =>
            if (insertEvent(connection, observation)) inserted += 1
          }
          connection.commit()
          Right(inserted)
        } catch {
          case sql: SQLException =>
            try connection.rollback()
            catch { case _: SQLException => () }
            Left(MetadataError.PersistenceFailed(operation, sqlDetail(sql)))
        } finally {
          connection.setAutoCommit(previousAutoCommit)
        }
      }

  def deleteOlderThan(cutoff: Instant): Either[MetadataError, Int] =
    pool.withConnection("deleteWorkloadEvents") { connection =>
      val statement =
        connection.prepareStatement("DELETE FROM workload_query_events WHERE observed_at < ?")
      try {
        statement.setTimestamp(1, Timestamp.from(cutoff))
        Right(statement.executeUpdate())
      } catch {
        case sql: SQLException =>
          Left(MetadataError.PersistenceFailed("deleteWorkloadEvents", sqlDetail(sql)))
      } finally statement.close()
    }

  def countEvents: Either[MetadataError, Long] =
    pool.withConnection("countWorkloadEvents") { connection =>
      val statement = connection.createStatement()
      try {
        val result = statement.executeQuery("SELECT count(*) FROM workload_query_events")
        try {
          if (result.next()) Right(result.getLong(1))
          else Right(0L)
        } finally result.close()
      } catch {
        case sql: SQLException =>
          Left(MetadataError.PersistenceFailed("countWorkloadEvents", sqlDetail(sql)))
      } finally statement.close()
    }

  /** Load observations in observation order. `limit` bounds memory; callers aggregate afterwards.
    */
  def loadObservations(
      since: Option[Instant],
      until: Option[Instant],
      limit: Int
  ): Either[MetadataError, Vector[QueryObservation]] =
    pool.withConnection("loadWorkloadEvents") { connection =>
      val conditions = Vector.newBuilder[String]
      if (since.isDefined) conditions += "observed_at >= ?"
      if (until.isDefined) conditions += "observed_at < ?"
      val where = conditions.result() match {
        case Vector() => ""
        case values   => "WHERE " + values.mkString(" AND ")
      }
      val sql =
        s"""SELECT event_id, engine, engine_version, query_id, fingerprint, redacted_sql,
           |       query_state, success, failure_type, classification, unclassified_reason,
           |       elapsed_millis, cpu_millis, physical_input_bytes, physical_input_rows,
           |       processed_input_bytes, processed_input_rows, output_bytes, output_rows,
           |       peak_memory_bytes, query_end_time, observed_at, probe_phase, probe_intent,
           |       probe_id, session_id
           |FROM workload_query_events
           |$where
           |ORDER BY observed_at, event_id
           |LIMIT ?""".stripMargin

      val statement = connection.prepareStatement(sql)
      try {
        var index = 1
        since.foreach { value =>
          statement.setTimestamp(index, Timestamp.from(value))
          index += 1
        }
        until.foreach { value =>
          statement.setTimestamp(index, Timestamp.from(value))
          index += 1
        }
        statement.setInt(index, math.max(1, limit))

        val result = statement.executeQuery()
        val parents =
          try {
            val builder = Vector.newBuilder[ParentRow]
            while (result.next()) builder += readParent(result)
            builder.result()
          } finally result.close()

        if (parents.isEmpty) Right(Vector.empty)
        else
          for {
            tables <- loadTables(connection, parents.map(_.eventId))
            columns <- loadColumns(connection, parents.map(_.eventId))
            joins <- loadJoinKeys(connection, parents.map(_.eventId))
          } yield parents.map(parent =>
            parent.toObservation(tables.getOrElse(parent.eventId, Vector.empty))(
              columns.getOrElse(parent.eventId, Vector.empty),
              joins.getOrElse(parent.eventId, Vector.empty)
            )
          )
      } catch {
        case sql: SQLException =>
          Left(MetadataError.PersistenceFailed("loadWorkloadEvents", sqlDetail(sql)))
      } finally statement.close()
    }

  // --- writes ----------------------------------------------------------------

  private def insertEvent(connection: Connection, observation: QueryObservation): Boolean = {
    val statement = connection.prepareStatement(
      """INSERT INTO workload_query_events (
        |  event_id, engine, engine_version, query_id, fingerprint, redacted_sql,
        |  query_state, success, failure_type, classification, unclassified_reason,
        |  elapsed_millis, cpu_millis, physical_input_bytes, physical_input_rows,
        |  processed_input_bytes, processed_input_rows, output_bytes, output_rows,
        |  peak_memory_bytes, query_end_time, observed_at, probe_phase, probe_intent,
        |  probe_id, session_id
        |) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        |ON CONFLICT (event_id) DO NOTHING""".stripMargin
    )
    try {
      val (classification, reason) = observation.classification match {
        case QueryClassification.Classified(_)       => ("classified", None)
        case QueryClassification.Unclassified(value) => ("unclassified", Some(value))
      }
      statement.setString(1, observation.eventId.value)
      statement.setString(2, observation.engine)
      statement.setString(3, observation.engineVersion)
      statement.setString(4, observation.queryId)
      statement.setString(5, observation.fingerprint.value)
      statement.setString(6, observation.redactedSql)
      statement.setString(7, observation.queryState)
      statement.setBoolean(8, observation.success)
      setOptionalString(statement, 9, observation.failureType)
      statement.setString(10, classification)
      setOptionalString(statement, 11, reason)
      val stats = observation.stats
      setOptionalLong(statement, 12, stats.elapsedMillis)
      setOptionalLong(statement, 13, stats.cpuMillis)
      setOptionalLong(statement, 14, stats.physicalInputBytes)
      setOptionalLong(statement, 15, stats.physicalInputRows)
      setOptionalLong(statement, 16, stats.processedInputBytes)
      setOptionalLong(statement, 17, stats.processedInputRows)
      setOptionalLong(statement, 18, stats.outputBytes)
      setOptionalLong(statement, 19, stats.outputRows)
      setOptionalLong(statement, 20, stats.peakMemoryBytes)
      statement.setTimestamp(21, Timestamp.from(observation.queryEndTime))
      statement.setTimestamp(22, Timestamp.from(observation.observedAt))
      setOptionalString(statement, 23, observation.probePhase.map(_.label))
      setOptionalString(statement, 24, observation.probeIntent)
      setOptionalString(statement, 25, observation.probeId)
      setOptionalString(statement, 26, observation.sessionId)

      val inserted = statement.executeUpdate() == 1
      if (inserted) insertChildren(connection, observation)
      inserted
    } finally statement.close()
  }

  private def insertChildren(connection: Connection, observation: QueryObservation): Unit = {
    val eventId = observation.eventId

    val tableRows = observation.classification match {
      case QueryClassification.Classified(analysis) =>
        analysis.tables.zipWithIndex.map { case (table, index) => (table, index) }
      case _: QueryClassification.Unclassified => Vector.empty
    }
    batch(
      connection,
      "INSERT INTO workload_event_tables (event_id, ordinal, table_name) VALUES (?, ?, ?)",
      tableRows,
      (statement: PreparedStatement, row: (String, Int)) => {
        val (table, ordinal) = row
        statement.setString(1, eventId.value)
        statement.setInt(2, ordinal)
        statement.setString(3, table)
      }
    )

    val columnRows = observation.classification match {
      case QueryClassification.Classified(analysis) =>
        val filters = analysis.filters.zipWithIndex.map { case (filter, index) =>
          ColumnRow(
            "filter",
            index,
            filter.column,
            Some(filter.operator),
            Some(filter.literalClass)
          )
        }
        val projections = analysis.projectionColumns.zipWithIndex.map { case (column, index) =>
          ColumnRow("projection", index, column, None, None)
        }
        val aggregations = analysis.aggregationColumns.zipWithIndex.map { case (column, index) =>
          ColumnRow("aggregation", index, column, None, None)
        }
        val groupBy = analysis.groupByColumns.zipWithIndex.map { case (column, index) =>
          ColumnRow("group_by", index, column, None, None)
        }
        filters ++ projections ++ aggregations ++ groupBy
      case _: QueryClassification.Unclassified => Vector.empty
    }
    batch(
      connection,
      """INSERT INTO workload_event_columns (
        |  event_id, role, ordinal, column_name, table_name, operator, literal_class
        |) VALUES (?, ?, ?, ?, ?, ?, ?)""".stripMargin,
      columnRows,
      (statement: PreparedStatement, row: ColumnRow) => {
        statement.setString(1, eventId.value)
        statement.setString(2, row.role)
        statement.setInt(3, row.ordinal)
        statement.setString(4, row.column.name)
        setOptionalString(statement, 5, row.column.table)
        setOptionalString(statement, 6, row.operator)
        setOptionalString(statement, 7, row.literalClass)
      }
    )

    val joinRows = observation.classification match {
      case QueryClassification.Classified(analysis) =>
        analysis.joinKeys.zipWithIndex.map { case (key, index) => (key, index) }
      case _: QueryClassification.Unclassified => Vector.empty
    }
    batch(
      connection,
      """INSERT INTO workload_event_join_keys (
        |  event_id, ordinal, left_column, left_table, right_column, right_table
        |) VALUES (?, ?, ?, ?, ?, ?)""".stripMargin,
      joinRows,
      (statement: PreparedStatement, row: (JoinKey, Int)) => {
        val (key, ordinal) = row
        statement.setString(1, eventId.value)
        statement.setInt(2, ordinal)
        statement.setString(3, key.left.name)
        setOptionalString(statement, 4, key.left.table)
        statement.setString(5, key.right.name)
        setOptionalString(statement, 6, key.right.table)
      }
    )
  }

  private def batch[A](
      connection: Connection,
      sql: String,
      rows: Vector[A],
      bind: (PreparedStatement, A) => Unit
  ): Unit =
    if (rows.nonEmpty) {
      val statement = connection.prepareStatement(sql)
      try {
        rows.foreach { row =>
          bind(statement, row)
          statement.addBatch()
        }
        statement.executeBatch()
      } finally statement.close()
    }

  // --- reads -----------------------------------------------------------------

  private def loadTables(
      connection: Connection,
      eventIds: Vector[String]
  ): Either[MetadataError, Map[String, Vector[String]]] =
    queryByIds(
      connection,
      eventIds,
      "SELECT event_id, table_name FROM workload_event_tables WHERE event_id = ANY(?) " +
        "ORDER BY event_id, ordinal"
    ) { result =>
      result.getString(1) -> result.getString(2)
    }.map(_.groupBy(_._1).map { case (eventId, rows) => eventId -> rows.map(_._2) })

  private def loadColumns(
      connection: Connection,
      eventIds: Vector[String]
  ): Either[MetadataError, Map[String, Vector[ColumnRow]]] =
    queryByIds(
      connection,
      eventIds,
      """SELECT event_id, role, ordinal, column_name, table_name, operator, literal_class
        |FROM workload_event_columns WHERE event_id = ANY(?) ORDER BY event_id, role, ordinal""".stripMargin
    ) { result =>
      result.getString(1) -> ColumnRow(
        role = result.getString(2),
        ordinal = result.getInt(3),
        column = ColumnRef(result.getString(4), optionalString(result, 5)),
        operator = optionalString(result, 6),
        literalClass = optionalString(result, 7)
      )
    }.map(_.groupBy(_._1).map { case (eventId, rows) => eventId -> rows.map(_._2) })

  private def loadJoinKeys(
      connection: Connection,
      eventIds: Vector[String]
  ): Either[MetadataError, Map[String, Vector[JoinKey]]] =
    queryByIds(
      connection,
      eventIds,
      """SELECT event_id, left_column, left_table, right_column, right_table
        |FROM workload_event_join_keys WHERE event_id = ANY(?) ORDER BY event_id, ordinal""".stripMargin
    ) { result =>
      result.getString(1) -> JoinKey(
        ColumnRef(result.getString(2), optionalString(result, 3)),
        ColumnRef(result.getString(4), optionalString(result, 5))
      )
    }.map(_.groupBy(_._1).map { case (eventId, rows) => eventId -> rows.map(_._2) })

  private def queryByIds[A](
      connection: Connection,
      eventIds: Vector[String],
      sql: String
  )(read: ResultSet => A): Either[MetadataError, Vector[A]] = {
    val statement = connection.prepareStatement(sql)
    try {
      val ids = connection.createArrayOf("text", eventIds.toArray[Object])
      statement.setArray(1, ids)
      val result = statement.executeQuery()
      try {
        val builder = Vector.newBuilder[A]
        while (result.next()) builder += read(result)
        Right(builder.result())
      } finally result.close()
    } catch {
      case sqlError: SQLException =>
        Left(MetadataError.PersistenceFailed("loadWorkloadEvents", sqlDetail(sqlError)))
    } finally statement.close()
  }

  private def readParent(result: ResultSet): ParentRow =
    ParentRow(
      eventId = result.getString(1),
      engine = result.getString(2),
      engineVersion = result.getString(3),
      queryId = result.getString(4),
      fingerprint = result.getString(5),
      redactedSql = result.getString(6),
      queryState = result.getString(7),
      success = result.getBoolean(8),
      failureType = optionalString(result, 9),
      classification = result.getString(10),
      unclassifiedReason = optionalString(result, 11),
      stats = EngineQueryStats(
        elapsedMillis = optionalLong(result, 12),
        cpuMillis = optionalLong(result, 13),
        physicalInputBytes = optionalLong(result, 14),
        physicalInputRows = optionalLong(result, 15),
        processedInputBytes = optionalLong(result, 16),
        processedInputRows = optionalLong(result, 17),
        outputBytes = optionalLong(result, 18),
        outputRows = optionalLong(result, 19),
        peakMemoryBytes = optionalLong(result, 20)
      ),
      queryEndTime = result.getTimestamp(21).toInstant,
      observedAt = result.getTimestamp(22).toInstant,
      probePhase = optionalString(result, 23),
      probeIntent = optionalString(result, 24),
      probeId = optionalString(result, 25),
      sessionId = optionalString(result, 26)
    )

  private def optionalString(result: ResultSet, index: Int): Option[String] = {
    val value = result.getString(index)
    if (result.wasNull() || value == null) None else Some(value)
  }

  private def optionalLong(result: ResultSet, index: Int): Option[Long] = {
    val value = result.getLong(index)
    if (result.wasNull()) None else Some(value)
  }

  private def setOptionalString(
      statement: PreparedStatement,
      index: Int,
      value: Option[String]
  ): Unit =
    value match {
      case Some(text) => statement.setString(index, text)
      case None       => statement.setNull(index, Types.VARCHAR)
    }

  private def setOptionalLong(statement: PreparedStatement, index: Int, value: Option[Long]): Unit =
    value match {
      case Some(number) => statement.setLong(index, number)
      case None         => statement.setNull(index, Types.BIGINT)
    }

  private def sqlDetail(error: SQLException): String =
    Option(error.getMessage).getOrElse(error.getClass.getSimpleName)
}

private[persistence] final case class ColumnRow(
    role: String,
    ordinal: Int,
    column: ColumnRef,
    operator: Option[String],
    literalClass: Option[String]
)

private[persistence] final case class ParentRow(
    eventId: String,
    engine: String,
    engineVersion: String,
    queryId: String,
    fingerprint: String,
    redactedSql: String,
    queryState: String,
    success: Boolean,
    failureType: Option[String],
    classification: String,
    unclassifiedReason: Option[String],
    stats: EngineQueryStats,
    queryEndTime: Instant,
    observedAt: Instant,
    probePhase: Option[String],
    probeIntent: Option[String],
    probeId: Option[String],
    sessionId: Option[String]
) {
  def toObservation(tables: Vector[String])(
      columns: Vector[ColumnRow],
      joins: Vector[JoinKey]
  ): QueryObservation = {
    val analysis =
      if (classification == "classified")
        QueryClassification.Classified(
          QueryAnalysis(
            tables = tables,
            filters = columns
              .filter(_.role == "filter")
              .map(row =>
                FilterPredicate(
                  row.column,
                  row.operator.getOrElse("?"),
                  row.literalClass.getOrElse("unknown")
                )
              ),
            projectionColumns = columns.filter(_.role == "projection").map(_.column),
            joinKeys = joins,
            aggregationColumns = columns.filter(_.role == "aggregation").map(_.column),
            groupByColumns = columns.filter(_.role == "group_by").map(_.column)
          )
        )
      else
        QueryClassification.Unclassified(
          unclassifiedReason.getOrElse("unclassified query")
        )

    QueryObservation(
      eventId = WorkloadEventId(eventId),
      engine = engine,
      engineVersion = engineVersion,
      queryId = queryId,
      fingerprint = QueryFingerprint(fingerprint),
      redactedSql = redactedSql,
      queryState = queryState,
      success = success,
      failureType = failureType,
      classification = analysis,
      stats = stats,
      queryEndTime = queryEndTime,
      observedAt = observedAt,
      probePhase = probePhase.flatMap(ProbePhase.fromLabel),
      probeIntent = probeIntent,
      probeId = probeId,
      sessionId = sessionId
    )
  }
}
