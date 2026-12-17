// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.workload

/** A column reference extracted from SQL syntax.
  *
  * `table` is present only when the query qualifies the column or when an alias resolves to a table
  * in the same SELECT. LakeIndex never guesses column ownership from a name: an unqualified column
  * stays unqualified until schema evidence joins it.
  */
final case class ColumnRef(name: String, table: Option[String]) {
  def display: String = table.fold(name)(prefix => s"$prefix.$name")
}

/** One data-skipping predicate. `literalClass` describes the compared constant, never its value. */
final case class FilterPredicate(column: ColumnRef, operator: String, literalClass: String)

/** Two columns compared to each other in a join condition. */
final case class JoinKey(left: ColumnRef, right: ColumnRef)

/** What the SQL parser could extract without a schema.
  *
  * All vectors are de-duplicated and order-preserving, so a fixed query produces a deterministic
  * analysis. Nothing here is inferred from statistics or from the engine's table list.
  */
final case class QueryAnalysis(
    tables: Vector[String],
    filters: Vector[FilterPredicate],
    projectionColumns: Vector[ColumnRef],
    joinKeys: Vector[JoinKey],
    aggregationColumns: Vector[ColumnRef],
    groupByColumns: Vector[ColumnRef]
)

object QueryAnalysis {
  val empty: QueryAnalysis =
    QueryAnalysis(
      Vector.empty,
      Vector.empty,
      Vector.empty,
      Vector.empty,
      Vector.empty,
      Vector.empty
    )
}

/** Result of the best-effort Calcite parse.
  *
  * Unclassified queries carry a reason that is safe to persist: it never includes the query text,
  * which can contain literals.
  */
sealed trait QueryClassification extends Product with Serializable

object QueryClassification {
  final case class Classified(analysis: QueryAnalysis) extends QueryClassification
  final case class Unclassified(reason: String) extends QueryClassification
}
