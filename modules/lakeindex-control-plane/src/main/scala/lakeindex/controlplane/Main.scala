// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.controlplane

/** Phase 0a CLI entry point. Argument parsing is deliberately dependency-free. */
object Main {

  private val usage: String =
    """Usage: lakeindex [--version | --show-config | --help]
      |       lakeindex sync --catalog <profile> --namespace <name>
      |       lakeindex workload ingest --source trino-events
      |       lakeindex workload summary [--format text|json]
      |       lakeindex advisor plan [--policy <yaml>] [--dry-run]
      |       lakeindex index build|watch|status|lookup|serve ...
      |       lakeindex maintenance rewrite --table <ns.name> --sort-column <column> [--confirm]
      |
      |  --version      Print the LakeIndex version
      |  --show-config  Print version and effective configuration
      |  --help         Print this help
      |""".stripMargin + "\n" + SyncCommand.usage + "\n" + WorkloadCommand.usage + "\n" +
      AdvisorCommand.usage + "\n" + IndexCommand.usage + "\n" + MaintenanceUsage.usage

  def main(args: Array[String]): Unit =
    args.toList match {
      case Nil                         => println(renderAll())
      case List("--version")           => println(versionLine)
      case List("--show-config")       => println(renderAll())
      case List("--help") | List("-h") => println(usage)
      case "sync" :: rest              => sys.exit(SyncCommand.execute(rest, sys.env.get))
      case "workload" :: rest          => sys.exit(WorkloadCommand.execute(rest, sys.env.get))
      case "advisor" :: rest           => sys.exit(AdvisorCommand.execute(rest, sys.env.get))
      case "index" :: rest             => sys.exit(IndexCommand.execute(rest, sys.env.get))
      case "maintenance" :: rest       => sys.exit(runMaintenance(rest))
      case other =>
        Console.err.println(s"Unknown arguments: ${other.mkString(" ")}")
        Console.err.println(usage)
        sys.exit(2)
    }

  /** `maintenance` needs the Spark maintenance module, which the Spark-free container image omits.
    * Keep the failure explicit instead of leaking a NoClassDefFoundError stack trace.
    */
  private def runMaintenance(args: List[String]): Int =
    try MaintenanceCommand.execute(args, sys.env.get)
    catch {
      case _: LinkageError =>
        Console.err.println(
          "maintenance: not available in the Spark-free runtime image; use the Spark assembly JAR"
        )
        2
    }

  private def versionLine: String = s"lakeindex ${BuildInfo.version}"

  private def renderAll(): String = {
    val config = EffectiveConfig.render(EffectiveConfig.resolve(sys.env.get))
    s"""$versionLine
       |Scala ${BuildInfo.scalaVersion} · JDK ${Runtime.version()}
       |Effective configuration:
       |$config""".stripMargin
  }
}
