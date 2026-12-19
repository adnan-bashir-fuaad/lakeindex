// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.research

import java.util.HashMap

import scala.jdk.CollectionConverters._

import org.apache.iceberg.{CatalogProperties, Table}
import org.apache.iceberg.catalog.{Namespace, TableIdentifier}
import org.apache.iceberg.exceptions.AlreadyExistsException
import org.apache.iceberg.expressions.{Expression, Expressions}
import org.apache.iceberg.rest.RESTCatalog
import org.apache.iceberg.rest.auth.OAuth2Properties

import lakeindex.catalog.{PolarisSettings, S3CredentialMode}
import lakeindex.index._
import lakeindex.model.FieldId

/** Catalog access for the measurement driver.
  *
  * The properties mirror `PolarisIcebergCatalogAdapter.catalogProperties` (PLAN D14) so the
  * measurement driver loads tables exactly like the product control plane: REST catalog, OAuth2
  * credential, vended storage credentials, explicit client timeouts, single transport retry.
  */
object Tables {

  def catalogProperties(settings: PolarisSettings): java.util.Map[String, String] = {
    val properties = new HashMap[String, String]()
    properties.put(CatalogProperties.URI, settings.restUri)
    properties.put(CatalogProperties.WAREHOUSE_LOCATION, settings.warehouse)
    properties.put(CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.aws.s3.S3FileIO")
    properties.put(
      OAuth2Properties.CREDENTIAL,
      s"${settings.credentialId}:${settings.credentialSecret}"
    )
    properties.put(OAuth2Properties.SCOPE, settings.scope)
    properties.put("header.Polaris-Realm", settings.realm)
    properties.put("header.X-Iceberg-Access-Delegation", "vended-credentials")
    properties.put("rest.client.connection-timeout-ms", settings.connectTimeout.toMillis.toString)
    properties.put("rest.client.socket-timeout-ms", settings.socketTimeout.toMillis.toString)
    properties.put("rest.client.max-retries", "1")
    settings.s3.endpoint.foreach(endpoint => properties.put("s3.endpoint", endpoint))
    properties.put("s3.path-style-access", settings.s3.pathStyleAccess.toString)
    settings.s3.region.foreach(region => properties.put("client.region", region))
    settings.s3.credentialMode match {
      case S3CredentialMode.Static(accessKeyId, secretAccessKey) =>
        properties.put("s3.access-key-id", accessKeyId)
        properties.put("s3.secret-access-key", secretAccessKey)
      case S3CredentialMode.Vended => ()
    }
    properties
  }

  final class Session(settings: PolarisSettings) extends AutoCloseable {
    private val catalog: RESTCatalog = {
      val instance = new RESTCatalog()
      instance.initialize("lakeindex-research", catalogProperties(settings))
      instance
    }

    def table(reference: String): Table = {
      val dot = reference.indexOf('.')
      require(dot > 0 && dot < reference.length - 1, s"expected namespace.table, got '$reference'")
      catalog.loadTable(
        TableIdentifier.of(reference.substring(0, dot), reference.substring(dot + 1))
      )
    }

    /** Create the namespace if it does not exist (idempotent). */
    def ensureNamespace(namespace: String): Unit =
      try catalog.createNamespace(Namespace.of(namespace))
      catch { case _: AlreadyExistsException => () }

    override def close(): Unit = catalog.close()
  }

  /** Iceberg expression for the measurement driver predicate. Literals follow Iceberg's binding
    * rules: ISO date strings for DATE columns (the day count is converted at bind time), boxed
    * numbers otherwise.
    */
  def icebergExpression(table: Table, predicate: Predicate): Expression = {
    val schema = table.schema()
    val expressions = predicate.comparisons.map { comparison =>
      val name = Option(schema.findColumnName(comparison.fieldId.value)).getOrElse(
        throw new IllegalArgumentException(
          s"field id ${comparison.fieldId.value} is not in the table schema"
        )
      )
      val literal: AnyRef = comparison.literal match {
        case Literal.IntLit(value)     => java.lang.Integer.valueOf(value)
        case Literal.LongLit(value)    => java.lang.Long.valueOf(value)
        case Literal.DoubleLit(value)  => java.lang.Double.valueOf(value)
        case Literal.DateLit(day)      => Literal.isoDate(day)
        case Literal.TimestampLit(mib) => Literal.isoTimestamp(mib)
        case Literal.BytesLit(value)   => java.nio.ByteBuffer.wrap(value.toArray)
      }
      val expression: Expression = comparison.op match {
        case ComparisonOp.Lt => Expressions.lessThan(name, literal)
        case ComparisonOp.Le => Expressions.lessThanOrEqual(name, literal)
        case ComparisonOp.Gt => Expressions.greaterThan(name, literal)
        case ComparisonOp.Ge => Expressions.greaterThanOrEqual(name, literal)
        case ComparisonOp.Eq => Expressions.equal(name, literal)
      }
      expression
    }
    expressions.reduceLeft(Expressions.and)
  }

  /** File plan for one scan. `filter` absent means a full scan (every live data file). */
  def planFiles(table: Table, filter: Option[Expression]): Vector[PlannedFile] = {
    val scan = filter match {
      case Some(expression) => table.newScan().filter(expression)
      case None             => table.newScan()
    }
    val tasks = scan.planFiles()
    try {
      tasks.asScala.toVector
        .map(task => PlannedFile(task.file().location(), task.file().fileSizeInBytes()))
        .sortBy(_.path)
    } finally tasks.close()
  }

  /** Iceberg schema field-ID resolution used to build parquet-mr filter column names. */
  def fieldNameResolver(table: Table): FieldId => String = { fieldId =>
    Option(table.schema().findColumnName(fieldId.value)).getOrElse(
      throw new IllegalArgumentException(s"field id ${fieldId.value} is not in the table schema")
    )
  }
}
