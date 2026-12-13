package lakeindex.controlplane

/** One resolved configuration entry, including where its value came from. */
final case class ConfigEntry(key: String, value: String, source: String)

/** Effective configuration for the Phase 0a launcher.
  *
  * Resolution takes an explicit environment lookup so tests never depend on the process environment
  * and future configuration sources can be composed without changing rendering. Only known,
  * non-secret keys are ever printed.
  */
object EffectiveConfig {

  private final case class Definition(key: String, envVar: String, default: String)

  private val definitions = List(
    Definition("catalog", "LAKEINDEX_CATALOG", "unset"),
    Definition("namespace", "LAKEINDEX_NAMESPACE", "unset"),
    Definition("log.level", "LAKEINDEX_LOG_LEVEL", "info")
  )

  def resolve(env: String => Option[String]): List[ConfigEntry] =
    definitions.map { definition =>
      env(definition.envVar).filter(_.nonEmpty) match {
        case Some(value) => ConfigEntry(definition.key, value, "env")
        case None        => ConfigEntry(definition.key, definition.default, "default")
      }
    }

  def render(entries: List[ConfigEntry]): String = {
    val width = entries.map(_.key.length).maxOption.getOrElse(0)
    entries
      .map { entry =>
        val padding = " " * (width - entry.key.length)
        s"  ${entry.key}$padding = ${entry.value}  (${entry.source})"
      }
      .mkString("\n")
  }
}
