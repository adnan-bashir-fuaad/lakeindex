// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.benchmark.jdbc

import java.sql.{ResultSet => JdbcResultSet, ResultSetMetaData, Types}

import lakeindex.benchmark.{CellValue, ColumnKind, ResultColumn, ResultSet}

/** Maps a JDBC result set into the benchmark's typed rows.
  *
  * The mapping is deliberately strict: an unknown JDBC type fails the run instead of silently
  * comparing its `toString`, because that could hide a type change between layouts.
  */
object JdbcResultReader {

  def read(resultSet: JdbcResultSet): ResultSet = {
    val metadata = resultSet.getMetaData
    val columnCount = metadata.getColumnCount
    val columns = (1 to columnCount).map(index => column(metadata, index)).toVector

    val duplicate =
      columns.groupBy(_.name).collectFirst { case (name, matches) if matches.size > 1 => name }
    duplicate.foreach(name =>
      throw new IllegalArgumentException(s"duplicate result column label '$name'")
    )

    val rows = Vector.newBuilder[Vector[CellValue]]
    while (resultSet.next()) {
      val row = (1 to columnCount).map { index =>
        cell(
          resultSet.getObject(index),
          metadata.getColumnType(index),
          metadata.getColumnLabel(index)
        )
      }.toVector
      rows += row
    }
    ResultSet(columns, rows.result())
  }

  private def column(metadata: ResultSetMetaData, index: Int): ResultColumn = {
    val label = Option(metadata.getColumnLabel(index)).map(_.trim).filter(_.nonEmpty) match {
      case Some(value) => value
      case None =>
        Option(metadata.getColumnName(index))
          .map(_.trim)
          .filter(_.nonEmpty)
          .getOrElse(s"column_$index")
    }
    ResultColumn(label, kind(metadata.getColumnType(index)))
  }

  private[jdbc] def kind(sqlType: Int): ColumnKind =
    sqlType match {
      case Types.DOUBLE | Types.REAL | Types.FLOAT => ColumnKind.Floating
      case _                                       => ColumnKind.Exact
    }

  private[jdbc] def cell(value: Any, sqlType: Int, column: String): CellValue =
    value match {
      case null                          => CellValue.Null
      case boolean: Boolean              => CellValue.Bool(boolean)
      case byte: Byte                    => CellValue.Integral(byte.toLong)
      case short: Short                  => CellValue.Integral(short.toLong)
      case int: Int                      => CellValue.Integral(int.toLong)
      case long: Long                    => CellValue.Integral(long)
      case decimal: java.math.BigDecimal => CellValue.Decimal(scala.math.BigDecimal(decimal))
      case float: Float                  => CellValue.Floating(float.toDouble)
      case double: Double                => CellValue.Floating(double)
      case text: String                  => CellValue.Text(text)
      case date: java.sql.Date           => CellValue.Text(date.toLocalDate.toString)
      case time: java.sql.Time           => CellValue.Text(time.toLocalTime.toString)
      case stamp: java.sql.Timestamp     => CellValue.Text(stamp.toLocalDateTime.toString)
      case bytes: Array[Byte]            => CellValue.Bytes(bytes.toVector)
      case other =>
        throw new IllegalArgumentException(
          s"column '$column' returned unsupported JDBC type ${other.getClass.getName} (SQL type $sqlType)"
        )
    }
}
