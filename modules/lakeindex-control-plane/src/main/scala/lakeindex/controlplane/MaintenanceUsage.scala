// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.controlplane

/** Usage text for the maintenance command, kept separate from [[MaintenanceCommand]] so the
  * Spark-free runtime image can print help without loading the maintenance/Spark classes.
  */
object MaintenanceUsage {

  val usage: String =
    """Usage: lakeindex maintenance rewrite --table <namespace.name> --sort-column <column>
      |                                  [--policy <yaml>] [--target-file-size-bytes N]
      |                                  [--confirm]
      |
      |  rewrite  Preview or execute a policy-bounded sort rewrite of one Iceberg table (manual
      |           confirmation required; never changes partition specs, field IDs or deletes data)
      |""".stripMargin
}
