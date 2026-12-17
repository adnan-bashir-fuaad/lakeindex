// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.research.pilot

import lakeindex.metadata.config.SyncConfig
import lakeindex.research.Tables

/** Creates the paper experiment namespace if it does not exist (idempotent).
  *
  * `writer-study`-independent helper used by scripts/paper-experiments.sh before the sorted layout
  * is prepared; other namespaces (for example `bench_base`) are reused as they are.
  */
object EnsureNamespaceMain {

  def main(args: Array[String]): Unit = {
    if (args.length != 1) {
      Console.err.println("usage: EnsureNamespaceMain <namespace>")
      sys.exit(2)
    }
    val settings = SyncConfig.fromEnv(key => sys.env.get(key), "polaris") match {
      case Left(error) =>
        Console.err.println(s"ensure-namespace: configuration error: ${error.render}")
        sys.exit(2)
      case Right(value) => value.polaris
    }
    val session = new Tables.Session(settings)
    try {
      session.ensureNamespace(args(0))
      println(s"ensure-namespace: ${args(0)} ready")
    } finally session.close()
  }
}
