// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.research

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.time.Instant
import java.util.concurrent.TimeUnit

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode

/** Environment facts written next to every experiment CSV (paper/BRIEF.md §4.3).
  *
  * Missing commands are recorded as `unavailable`, never guessed. `versions.env` holds version pins
  * only (no secrets) and is safe to copy into the run metadata.
  */
object RunMetadata {

  def collect(tag: String, extra: (String, String)*): ObjectNode = {
    val mapper = new ObjectMapper()
    val root = mapper.createObjectNode()
    root.put("tag", tag)
    root.put("generated_utc", Instant.now().toString)
    root.put("java_version", System.getProperty("java.version"))
    root.put("java_vm", System.getProperty("java.vm.name"))
    root.put("os_name", System.getProperty("os.name"))
    root.put("os_arch", System.getProperty("os.arch"))
    root.put("available_processors", Runtime.getRuntime.availableProcessors())
    root.put("max_memory_bytes", Runtime.getRuntime.maxMemory())
    root.put(
      "git_commit",
      command(Seq("git", "rev-parse", "HEAD")).map(_.trim).getOrElse("unavailable")
    )
    root.put(
      "git_branch",
      command(Seq("git", "rev-parse", "--abbrev-ref", "HEAD")).map(_.trim).getOrElse("unavailable")
    )
    root.put("container_runtime", dockerInfo())
    root.put(
      "power_source",
      command(Seq("pmset", "-g", "batt")).map(_.replace('\n', ' ').trim).getOrElse("unavailable")
    )
    root.put(
      "thermal_state",
      command(Seq("pmset", "-g", "therm")).map(_.trim).getOrElse("unavailable")
    )
    root.put(
      "cpu_brand",
      command(Seq("sysctl", "-n", "machdep.cpu.brand_string")).map(_.trim).getOrElse("unavailable")
    )
    root.put(
      "memory_bytes",
      command(Seq("sysctl", "-n", "hw.memsize")).map(_.trim).getOrElse("unavailable")
    )
    val versions = mapper.createObjectNode()
    versionsEnv().foreach { case (key, value) => versions.put(key, value) }
    root.set("versions_env", versions)
    extra.foreach { case (key, value) => root.put(key, value) }
    root
  }

  def write(root: ObjectNode, path: Path): Unit = {
    val mapper = new ObjectMapper()
    Option(path.getParent).foreach(Files.createDirectories(_))
    Files.writeString(
      path,
      mapper.writerWithDefaultPrettyPrinter().writeValueAsString(root) + "\n",
      StandardCharsets.UTF_8
    )
  }

  private def versionsEnv(): Map[String, String] = {
    val file = Paths.get("versions.env")
    if (!Files.isRegularFile(file)) Map.empty
    else
      Files
        .readAllLines(file, StandardCharsets.UTF_8)
        .asScala
        .map(_.trim)
        .filter(line => line.nonEmpty && !line.startsWith("#"))
        .flatMap { line =>
          val equals = line.indexOf('=')
          if (equals <= 0) None
          else Some(line.substring(0, equals).trim -> line.substring(equals + 1).trim)
        }
        .toMap
  }

  private def dockerInfo(): String =
    command(Seq("docker", "info", "--format", "{{.ServerVersion}}"))
      .map(version => s"docker ${version.trim}")
      .getOrElse("unavailable")

  private def command(args: Seq[String], timeoutSeconds: Long = 10L): Option[String] =
    try {
      val process = new ProcessBuilder(args: _*).redirectErrorStream(true).start()
      process.getOutputStream.close()
      val finished = process.waitFor(timeoutSeconds, TimeUnit.SECONDS)
      if (!finished) {
        process.destroyForcibly()
        None
      } else {
        val output = new String(process.getInputStream.readAllBytes(), StandardCharsets.UTF_8)
        if (process.exitValue() == 0) Some(output) else None
      }
    } catch {
      case NonFatal(_) => None
    }
}
