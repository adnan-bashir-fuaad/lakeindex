// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.maintenance

import java.util.Locale

/** Iceberg primitive types that a sort rewrite may target.
  *
  * Nested structs/lists/maps are rejected by the backend before this check. Strings and binary
  * values are sortable by Iceberg even though the advisor excludes them from locality-based
  * pruning; validation must not confuse "not a pruning candidate" with "not a valid sort type".
  */
object MaintenanceFieldTypes {

  private val simpleTypes: Set[String] = Set(
    "boolean",
    "int",
    "integer",
    "long",
    "bigint",
    "short",
    "smallint",
    "byte",
    "tinyint",
    "float",
    "double",
    "date",
    "time",
    "timestamp",
    "timestamptz",
    "timestamp with time zone",
    "string",
    "varchar",
    "uuid",
    "binary",
    "varbinary"
  )

  private val decimalType = """decimal\(\s*\d+\s*,\s*\d+\s*\)""".r
  private val fixedType = """fixed\[\s*\d+\s*\]""".r

  def isSupportedPrimitive(typeString: String): Boolean = {
    val normalized = Option(typeString).getOrElse("").trim.toLowerCase(Locale.ROOT)
    normalized.nonEmpty && (
      simpleTypes.contains(normalized) ||
        decimalType.pattern.matcher(normalized).matches() ||
        fixedType.pattern.matcher(normalized).matches()
    )
  }
}
