// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

addSbtPlugin("org.scalameta" % "sbt-scalafmt" % "2.5.2")
// Phase L (D49): SPDX license headers for Scala sources. Maintained at sbt/sbt-header;
// 5.10.0 is the latest version published on Maven Central (verified 2026-12-17).
addSbtPlugin("de.heikoseeberger" % "sbt-header" % "5.10.0")

// Phase P packaging: assembly JAR for lakeindex-maintenance-spark (latest on Maven Central
// verified 2026-12-20).
addSbtPlugin("com.eed3si9n" % "sbt-assembly" % "2.5.0")
