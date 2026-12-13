package lakeindex.workload

import org.apache.calcite.sql.parser.{SqlParseException, SqlParser}

import scala.util.control.NonFatal

/** Outcome of the Phase 0a SQL parse spike.
  *
  * A query Calcite cannot parse confidently is recorded as [[QueryParseResult.Unclassified]] with
  * the parser's reason. No table or column references are invented for unclassified queries.
  */
sealed trait QueryParseResult extends Product with Serializable

object QueryParseResult {
  final case class Parsed(spec: WorkloadQuerySpec) extends QueryParseResult
  final case class Unclassified(spec: WorkloadQuerySpec, reason: String) extends QueryParseResult
}

object CalciteQueryParser {

  def parse(spec: WorkloadQuerySpec, sql: String): QueryParseResult =
    try {
      SqlParser.create(sql, SqlParser.config()).parseQuery()
      QueryParseResult.Parsed(spec)
    } catch {
      case error: SqlParseException =>
        QueryParseResult.Unclassified(spec, reason(error))
      case NonFatal(error) =>
        QueryParseResult.Unclassified(
          spec,
          s"${error.getClass.getSimpleName}: ${reason(error)}"
        )
    }

  private def reason(error: Throwable): String =
    Option(error.getMessage).map(_.trim).filter(_.nonEmpty).getOrElse(error.getClass.getSimpleName)
}
