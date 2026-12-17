// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.workload

import java.util.Locale

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import org.apache.calcite.sql._
import org.apache.calcite.sql.`type`.SqlTypeName
import org.apache.calcite.sql.parser.{SqlParseException, SqlParser, SqlParserPos}

/** Outcome of the Phase 0a SQL parse spike. */
sealed trait QueryParseResult extends Product with Serializable

object QueryParseResult {
  final case class Parsed(spec: WorkloadQuerySpec, analysis: QueryAnalysis) extends QueryParseResult
  final case class Unclassified(spec: WorkloadQuerySpec, reason: String) extends QueryParseResult
}

/** Best-effort Calcite SQL analysis.
  *
  * The parser has no schema: it extracts only what the syntax states. Tables, predicates, join keys
  * and aggregation columns are therefore syntactic facts. Column ownership stays unknown unless the
  * query qualifies it or an alias in the same FROM clause resolves it. A query Calcite cannot parse
  * is *unclassified*; no table or column is invented for it.
  *
  * Parse reasons never contain the query text: Calcite's exception message includes the SQL, which
  * may contain literals. Only the error class and parser position are surfaced.
  */
object CalciteQueryParser {

  private val comparisonOperators: Map[SqlKind, String] = Map(
    SqlKind.EQUALS -> "=",
    SqlKind.NOT_EQUALS -> "<>",
    SqlKind.LESS_THAN -> "<",
    SqlKind.LESS_THAN_OR_EQUAL -> "<=",
    SqlKind.GREATER_THAN -> ">",
    SqlKind.GREATER_THAN_OR_EQUAL -> ">="
  )

  private val aggregateKinds: Set[SqlKind] =
    Set(
      SqlKind.COUNT,
      SqlKind.SUM,
      SqlKind.SUM0,
      SqlKind.AVG,
      SqlKind.MIN,
      SqlKind.MAX,
      SqlKind.COUNTIF
    )

  private val aggregateNames: Set[String] =
    Set("COUNT", "COUNT_IF", "COUNTIF", "SUM", "SUM0", "AVG", "MIN", "MAX")

  /** Calcite's default parser represents standard aggregates as OTHER_FUNCTION with a named
    * operator, so the kind alone is not enough.
    */
  private def isAggregate(call: SqlCall): Boolean =
    aggregateKinds.contains(call.getKind) ||
      aggregateNames.contains(call.getOperator.getName.toUpperCase(Locale.ROOT))

  def parse(spec: WorkloadQuerySpec, sql: String): QueryParseResult =
    analyze(sql) match {
      case Right(analysis) => QueryParseResult.Parsed(spec, analysis)
      case Left(reason)    => QueryParseResult.Unclassified(spec, reason)
    }

  /** Analyze one query. The left side is a persistence-safe reason. */
  def analyze(sql: String): Either[String, QueryAnalysis] =
    try {
      val node = SqlParser.create(sql, SqlParser.config()).parseQuery()
      analyzeTop(node)
    } catch {
      case error: SqlParseException =>
        Left(sanitized(error))
      case NonFatal(error) =>
        Left(error.getClass.getSimpleName)
    }

  private def sanitized(error: SqlParseException): String = {
    val position = error.getPos
    if (position == null || position == SqlParserPos.ZERO) "SqlParseException"
    else
      s"SqlParseException at line ${position.getLineNum}, column ${position.getColumnNum}"
  }

  private def analyzeTop(node: SqlNode): Either[String, QueryAnalysis] =
    node match {
      case select: SqlSelect => Right(analyzeSelect(select))
      case call: SqlCall =>
        call.getKind match {
          case SqlKind.ORDER_BY =>
            call.getOperandList.asScala.headOption match {
              case Some(query) => analyzeTop(query)
              case None        => Left("ORDER BY without a query")
            }
          case SqlKind.UNION | SqlKind.INTERSECT | SqlKind.MINUS =>
            mergeEither(call.getOperandList.asScala.toVector.map(analyzeTop))
          case _ => Left(s"unsupported query shape ${call.getKind}")
        }
      case list: SqlNodeList =>
        mergeEither(list.getList.asScala.toVector.map(analyzeTop))
      case other => Left(s"unsupported query node ${other.getClass.getSimpleName}")
    }

  private def mergeEither(
      parts: Vector[Either[String, QueryAnalysis]]
  ): Either[String, QueryAnalysis] =
    parts.foldLeft[Either[String, QueryAnalysis]](Right(QueryAnalysis.empty)) {
      case (Left(reason), _)          => Left(reason)
      case (Right(acc), Left(reason)) => Left(reason)
      case (Right(acc), Right(next))  => Right(merge(acc, next))
    }

  private final case class FromInfo(
      tables: Vector[String],
      aliases: Map[String, Option[String]],
      conditions: Vector[SqlNode],
      nested: Vector[QueryAnalysis]
  )

  private object FromInfo {
    val empty: FromInfo = FromInfo(Vector.empty, Map.empty, Vector.empty, Vector.empty)
  }

  private def analyzeSelect(select: SqlSelect): QueryAnalysis = {
    val from = collectFrom(select.getFrom)

    val own = Vector(
      analyzePredicate(select.getWhere, from.aliases),
      analyzePredicate(select.getHaving, from.aliases)
    ) ++ from.conditions.map(condition => analyzePredicate(condition, from.aliases))

    val predicates = own.foldLeft(PredicateAnalysis.empty)((acc, next) =>
      PredicateAnalysis(
        filters = dedupe(acc.filters ++ next.filters),
        joinKeys = dedupe(acc.joinKeys ++ next.joinKeys)
      )
    )

    val projectionColumns = dedupe(
      select.getSelectList.getList.asScala.toVector.flatMap(collectProjection(_, from.aliases))
    )
    val grouping = Option(select.getGroup)
      .map(_.getList.asScala.toVector)
      .getOrElse(Vector.empty)
    val groupByColumns = dedupe(grouping.flatMap(collectIdentifiers(_, from.aliases)))
    val aggregateColumns = dedupe(
      select.getSelectList.getList.asScala.toVector
        .flatMap(collectAggregateColumns(_, from.aliases)) ++
        Option(select.getHaving).toVector.flatMap(collectAggregateColumns(_, from.aliases))
    )

    val ownAnalysis = QueryAnalysis(
      tables = from.tables,
      filters = predicates.filters,
      projectionColumns = projectionColumns,
      joinKeys = predicates.joinKeys,
      aggregationColumns = aggregateColumns,
      groupByColumns = groupByColumns
    )
    from.nested.foldLeft(ownAnalysis)(merge)
  }

  private def collectFrom(node: SqlNode): FromInfo = {
    if (node == null) FromInfo.empty
    else
      node match {
        case list: SqlNodeList =>
          list.getList.asScala.toVector.map(collectFrom).foldLeft(FromInfo.empty)(mergeFrom)
        case select: SqlSelect =>
          FromInfo(Vector.empty, Map.empty, Vector.empty, Vector(analyzeSelect(select)))
        case identifier: SqlIdentifier if !identifier.isStar =>
          val names = normalizedNames(identifier)
          val table = names.mkString(".")
          val alias = names.lastOption
          FromInfo(
            tables = Vector(table),
            aliases = alias.map(name => name -> Some(table)).toMap,
            conditions = Vector.empty,
            nested = Vector.empty
          )
        case join: SqlJoin =>
          val left = collectFrom(join.getLeft)
          val right = collectFrom(join.getRight)
          val condition = Option(join.getCondition).toVector
          mergeFrom(mergeFrom(left, right), FromInfo.empty.copy(conditions = condition))
        case call: SqlBasicCall if call.getKind == SqlKind.AS =>
          val base = collectFrom(call.operand(0))
          val alias = if (call.operandCount() > 1) plainAlias(call.operand(1)) else None
          // An alias over a joined subquery does not identify one physical table. Resolve it to
          // "unknown" rather than inventing ownership from the first table.
          val table = if (base.tables.size == 1) base.tables.headOption else None
          base.copy(aliases = base.aliases ++ alias.map(name => name -> table))
        case call: SqlCall =>
          call.getKind match {
            case SqlKind.UNION | SqlKind.INTERSECT | SqlKind.MINUS =>
              call.getOperandList.asScala.toVector
                .flatMap(operand =>
                  analyzeTop(operand).toOption
                    .map(analysis => FromInfo.empty.copy(nested = Vector(analysis)))
                )
                .foldLeft(FromInfo.empty)(mergeFrom)
            case _ =>
              // Table functions and other non-relation calls are not tables. Do not turn their
              // arguments into invented table names.
              FromInfo.empty
          }
        case _ => FromInfo.empty
      }
  }

  private def mergeFrom(left: FromInfo, right: FromInfo): FromInfo =
    FromInfo(
      tables = dedupe(left.tables ++ right.tables),
      aliases = left.aliases ++ right.aliases,
      conditions = left.conditions ++ right.conditions,
      nested = left.nested ++ right.nested
    )

  private final case class PredicateAnalysis(
      filters: Vector[FilterPredicate],
      joinKeys: Vector[JoinKey]
  )

  private object PredicateAnalysis {
    val empty: PredicateAnalysis = PredicateAnalysis(Vector.empty, Vector.empty)
  }

  private def analyzePredicate(
      node: SqlNode,
      aliases: Map[String, Option[String]]
  ): PredicateAnalysis = {
    if (node == null) PredicateAnalysis.empty
    else
      node match {
        case list: SqlNodeList =>
          list.getList.asScala.toVector
            .map(analyzePredicate(_, aliases))
            .foldLeft(PredicateAnalysis.empty)(combinePredicates)
        case select: SqlSelect =>
          val analysis = analyzeSelect(select)
          PredicateAnalysis(analysis.filters, analysis.joinKeys)
        case call: SqlCall =>
          call.getKind match {
            case SqlKind.AND | SqlKind.OR =>
              call.getOperandList.asScala.toVector
                .map(analyzePredicate(_, aliases))
                .foldLeft(PredicateAnalysis.empty)(combinePredicates)
            case SqlKind.NOT =>
              call.getOperandList.asScala.headOption match {
                case Some(inner: SqlCall) if inner.getKind == SqlKind.LIKE =>
                  inner.getOperandList.asScala.toVector match {
                    case Vector(left, right) =>
                      predicateFor(left, "NOT LIKE", right, aliases)
                    case _ => PredicateAnalysis.empty
                  }
                case Some(inner: SqlCall) if inner.getKind == SqlKind.IN =>
                  inner.getOperandList.asScala.toVector match {
                    case Vector(left, right) =>
                      predicateFor(left, "NOT IN", right, aliases)
                    case _ => PredicateAnalysis.empty
                  }
                case Some(inner: SqlCall) if inner.getKind == SqlKind.BETWEEN =>
                  inner.getOperandList.asScala.toVector match {
                    case Vector(left, lower, upper) =>
                      plainColumn(left, aliases) match {
                        case Some(column) =>
                          PredicateAnalysis(
                            Vector(
                              FilterPredicate(
                                column,
                                "NOT BETWEEN",
                                commonLiteralClass(Vector(lower, upper))
                              )
                            ),
                            Vector.empty
                          )
                        case None => PredicateAnalysis.empty
                      }
                    case _ => PredicateAnalysis.empty
                  }
                case Some(inner) => analyzePredicate(inner, aliases)
                case None        => PredicateAnalysis.empty
              }
            case kind if comparisonOperators.contains(kind) =>
              comparison(call, comparisonOperators(kind), aliases)
            case SqlKind.LIKE =>
              call.getOperandList.asScala.toVector match {
                case Vector(left, right) =>
                  predicateFor(left, "LIKE", right, aliases)
                case _ => PredicateAnalysis.empty
              }
            case SqlKind.IN | SqlKind.NOT_IN =>
              val operator = if (call.getKind == SqlKind.IN) "IN" else "NOT IN"
              call.getOperandList.asScala.toVector match {
                case Vector(left, right) =>
                  predicateFor(left, operator, right, aliases)
                case _ => PredicateAnalysis.empty
              }
            case SqlKind.BETWEEN =>
              call.getOperandList.asScala.toVector match {
                case Vector(left, lower, upper) =>
                  plainColumn(left, aliases) match {
                    case Some(column) =>
                      PredicateAnalysis(
                        Vector(
                          FilterPredicate(
                            column,
                            "BETWEEN",
                            commonLiteralClass(Vector(lower, upper))
                          )
                        ),
                        Vector.empty
                      )
                    case None => PredicateAnalysis.empty
                  }
                case _ => PredicateAnalysis.empty
              }
            case SqlKind.IS_NULL | SqlKind.IS_NOT_NULL =>
              val operator = if (call.getKind == SqlKind.IS_NULL) "IS NULL" else "IS NOT NULL"
              call.getOperandList.asScala.headOption.flatMap(plainColumn(_, aliases)) match {
                case Some(column) =>
                  PredicateAnalysis(
                    Vector(FilterPredicate(column, operator, "null")),
                    Vector.empty
                  )
                case None => PredicateAnalysis.empty
              }
            case SqlKind.IS_TRUE | SqlKind.IS_FALSE | SqlKind.IS_NOT_TRUE | SqlKind.IS_NOT_FALSE =>
              call.getOperandList.asScala.headOption.flatMap(plainColumn(_, aliases)) match {
                case Some(column) =>
                  PredicateAnalysis(
                    Vector(FilterPredicate(column, call.getKind.name, "boolean")),
                    Vector.empty
                  )
                case None => PredicateAnalysis.empty
              }
            case SqlKind.EXISTS | SqlKind.SCALAR_QUERY =>
              call.getOperandList.asScala.toVector
                .map(analyzePredicate(_, aliases))
                .foldLeft(PredicateAnalysis.empty)(combinePredicates)
            case _ =>
              // Do not interpret arbitrary expressions as predicates; only explicit boolean forms.
              PredicateAnalysis.empty
          }
        case identifier: SqlIdentifier if !identifier.isStar =>
          // A bare boolean column: `WHERE is_deleted`.
          plainColumn(identifier, aliases) match {
            case Some(column) =>
              PredicateAnalysis(Vector(FilterPredicate(column, "IS TRUE", "boolean")), Vector.empty)
            case None => PredicateAnalysis.empty
          }
        case _ => PredicateAnalysis.empty
      }
  }

  private def comparison(
      call: SqlCall,
      operator: String,
      aliases: Map[String, Option[String]]
  ): PredicateAnalysis =
    call.getOperandList.asScala.toVector match {
      case Vector(left, right) =>
        val leftColumn = plainColumn(left, aliases)
        val rightColumn = plainColumn(right, aliases)
        (leftColumn, rightColumn) match {
          case (Some(l), Some(r)) =>
            PredicateAnalysis(Vector.empty, Vector(JoinKey(l, r)))
          case (Some(column), None) =>
            PredicateAnalysis(
              Vector(FilterPredicate(column, operator, literalClass(right))),
              Vector.empty
            )
          case (None, Some(column)) =>
            PredicateAnalysis(
              Vector(FilterPredicate(column, operator, literalClass(left))),
              Vector.empty
            )
          case (None, None) => PredicateAnalysis.empty
        }
      case _ => PredicateAnalysis.empty
    }

  private def predicateFor(
      left: SqlNode,
      operator: String,
      right: SqlNode,
      aliases: Map[String, Option[String]]
  ): PredicateAnalysis =
    plainColumn(left, aliases) match {
      case Some(column) =>
        PredicateAnalysis(
          Vector(FilterPredicate(column, operator, literalClass(right))),
          Vector.empty
        )
      case None => PredicateAnalysis.empty
    }

  private def combinePredicates(
      left: PredicateAnalysis,
      right: PredicateAnalysis
  ): PredicateAnalysis =
    PredicateAnalysis(
      filters = left.filters ++ right.filters,
      joinKeys = left.joinKeys ++ right.joinKeys
    )

  /** Identifiers in a SELECT list, excluding those consumed by an aggregate call. */
  private def collectProjection(
      node: SqlNode,
      aliases: Map[String, Option[String]]
  ): Vector[ColumnRef] =
    node match {
      case call: SqlCall if isAggregate(call) => Vector.empty
      case identifier: SqlIdentifier if !identifier.isStar =>
        plainColumn(identifier, aliases).toVector
      case call: SqlCall =>
        call.getOperandList.asScala.toVector.flatMap(collectProjection(_, aliases))
      case list: SqlNodeList =>
        list.getList.asScala.toVector.flatMap(collectProjection(_, aliases))
      case _ => Vector.empty
    }

  /** Identifiers referenced from inside aggregate calls, including nested expressions. */
  private def collectAggregateColumns(
      node: SqlNode,
      aliases: Map[String, Option[String]]
  ): Vector[ColumnRef] =
    node match {
      case call: SqlCall if isAggregate(call) =>
        call.getOperandList.asScala.toVector.flatMap(collectIdentifiers(_, aliases))
      case call: SqlCall =>
        call.getOperandList.asScala.toVector.flatMap(collectAggregateColumns(_, aliases))
      case list: SqlNodeList =>
        list.getList.asScala.toVector.flatMap(collectAggregateColumns(_, aliases))
      case _ => Vector.empty
    }

  private def collectIdentifiers(
      node: SqlNode,
      aliases: Map[String, Option[String]]
  ): Vector[ColumnRef] =
    node match {
      case identifier: SqlIdentifier if !identifier.isStar =>
        plainColumn(identifier, aliases).toVector
      case call: SqlCall =>
        call.getOperandList.asScala.toVector.flatMap(collectIdentifiers(_, aliases))
      case list: SqlNodeList =>
        list.getList.asScala.toVector.flatMap(collectIdentifiers(_, aliases))
      case _ => Vector.empty
    }

  private def plainAlias(node: SqlNode): Option[String] =
    node match {
      case identifier: SqlIdentifier if identifier.names.size() == 1 =>
        Some(normalizedNames(identifier).head)
      case _ => None
    }

  private def plainColumn(
      node: SqlNode,
      aliases: Map[String, Option[String]]
  ): Option[ColumnRef] =
    node match {
      case identifier: SqlIdentifier if !identifier.isStar && identifier.names.size() > 0 =>
        val names = normalizedNames(identifier)
        val columnName = names.last
        if (names.size == 1) Some(ColumnRef(columnName, None))
        else {
          val qualifier = names(names.size - 2)
          // A known alias over a subquery resolves to "unknown", not to the alias name.
          val table = aliases.get(qualifier) match {
            case Some(known) => known
            case None        => Some(qualifier)
          }
          Some(ColumnRef(columnName, table))
        }
      case _ => None
    }

  private def normalizedNames(identifier: SqlIdentifier): Vector[String] =
    (0 until identifier.names.size()).map { index =>
      val raw = identifier.names.get(index)
      if (identifier.isComponentQuoted(index)) raw else raw.toLowerCase(Locale.ROOT)
    }.toVector

  private def literalClass(node: SqlNode): String =
    node match {
      // Calcite's default parser keeps typed literals such as DATE '...' as unknown literals and
      // exposes the type tag instead of a SqlTypeName.
      case unknown: SqlUnknownLiteral =>
        unknown.tag.toLowerCase(Locale.ROOT) match {
          case "date"                             => "date"
          case "time"                             => "time"
          case "timestamp"                        => "timestamp"
          case "interval"                         => "interval"
          case "binary" | "varbinary" | "x" | "b" => "binary"
          case _                                  => "literal"
        }
      case literal: SqlLiteral => literalClassOf(literal.getTypeName)
      case call: SqlCall
          if call.getKind == SqlKind.MINUS_PREFIX ||
            call.getKind == SqlKind.PLUS_PREFIX =>
        call.getOperandList.asScala.headOption.map(literalClass).getOrElse("expression")
      case call: SqlCall =>
        val operands = call.getOperandList.asScala.toVector
        if (operands.exists(containsIdentifier)) "expression"
        else commonLiteralClass(operands)
      case list: SqlNodeList =>
        commonLiteralClass(list.getList.asScala.toVector)
      case _ => "expression"
    }

  private def commonLiteralClass(nodes: Vector[SqlNode]): String = {
    val classes = nodes.map(literalClass).distinct
    classes match {
      case Vector(single) => single
      case Vector()       => "expression"
      case _              => "mixed"
    }
  }

  private def containsIdentifier(node: SqlNode): Boolean =
    node match {
      case _: SqlIdentifier  => true
      case call: SqlCall     => call.getOperandList.asScala.exists(containsIdentifier)
      case list: SqlNodeList => list.getList.asScala.exists(containsIdentifier)
      case _                 => false
    }

  private def literalClassOf(typeName: SqlTypeName): String =
    if (typeName == null) "literal"
    else if (typeName == SqlTypeName.CHAR || typeName == SqlTypeName.VARCHAR) "string"
    else if (typeName == SqlTypeName.DATE) "date"
    else if (typeName == SqlTypeName.TIME) "time"
    else if (typeName == SqlTypeName.TIMESTAMP) "timestamp"
    else if (
      typeName == SqlTypeName.TINYINT || typeName == SqlTypeName.SMALLINT ||
      typeName == SqlTypeName.INTEGER || typeName == SqlTypeName.BIGINT ||
      typeName == SqlTypeName.DECIMAL || typeName == SqlTypeName.FLOAT ||
      typeName == SqlTypeName.REAL || typeName == SqlTypeName.DOUBLE
    ) "numeric"
    else if (typeName == SqlTypeName.BOOLEAN) "boolean"
    else if (typeName == SqlTypeName.NULL) "null"
    else if (typeName.name().startsWith("INTERVAL_")) "interval"
    else if (typeName == SqlTypeName.BINARY || typeName == SqlTypeName.VARBINARY) "binary"
    else "literal"

  private def dedupe[A](values: Vector[A]): Vector[A] = {
    val seen = scala.collection.mutable.LinkedHashSet.empty[A]
    values.foreach(seen.add)
    seen.toVector
  }

  private def merge(left: QueryAnalysis, right: QueryAnalysis): QueryAnalysis =
    QueryAnalysis(
      tables = dedupe(left.tables ++ right.tables),
      filters = dedupe(left.filters ++ right.filters),
      projectionColumns = dedupe(left.projectionColumns ++ right.projectionColumns),
      joinKeys = dedupe(left.joinKeys ++ right.joinKeys),
      aggregationColumns = dedupe(left.aggregationColumns ++ right.aggregationColumns),
      groupByColumns = dedupe(left.groupByColumns ++ right.groupByColumns)
    )
}
