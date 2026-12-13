package lakeindex.controlplane

/** Phase 0a CLI entry point. Argument parsing is deliberately dependency-free. */
object Main {

  private val usage: String =
    """Usage: lakeindex [--version | --show-config | --help]
      |
      |  --version      Print the LakeIndex version
      |  --show-config  Print version and effective configuration
      |  --help         Print this help
      |""".stripMargin

  def main(args: Array[String]): Unit =
    args.toList match {
      case Nil                         => println(renderAll())
      case List("--version")           => println(versionLine)
      case List("--show-config")       => println(renderAll())
      case List("--help") | List("-h") => println(usage)
      case other =>
        Console.err.println(s"Unknown arguments: ${other.mkString(" ")}")
        Console.err.println(usage)
        sys.exit(2)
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
