// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.catalog

import java.io.UncheckedIOException
import java.net.{ConnectException, SocketTimeoutException, UnknownHostException}
import java.util.concurrent.ThreadLocalRandom

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

import org.apache.iceberg.{
  CatalogProperties,
  HasTableOperations,
  ManifestContent,
  ManifestFile,
  PartitionSpec,
  Table,
  TableMetadata
}
import org.apache.iceberg.catalog.{Namespace, TableIdentifier}
import org.apache.iceberg.exceptions.{
  BadRequestException,
  ForbiddenException,
  NoSuchIcebergTableException,
  NoSuchNamespaceException,
  NoSuchTableException,
  NoSuchWarehouseException,
  NotAuthorizedException,
  RESTException,
  ServiceFailureException,
  ServiceUnavailableException,
  UnprocessableEntityException,
  ValidationException
}
import org.apache.iceberg.io.FileIO
import org.apache.iceberg.rest.RESTCatalog
import org.apache.iceberg.rest.auth.OAuth2Properties

import lakeindex.model._

/** How the S3 client authenticates when reading manifests and data files.
  *
  * `Vended` relies on Polaris returning storage credentials in the load-table response (the
  * production-shaped path). `Static` injects the local RustFS keys, which the local stack also
  * accepts. The choice is recorded in PLAN D14 after the integration test.
  */
sealed trait S3CredentialMode extends Product with Serializable

object S3CredentialMode {
  case object Vended extends S3CredentialMode

  /** Static keys are secret; `toString` must never reveal them (logging/redaction safety). */
  final case class Static(accessKeyId: String, secretAccessKey: String) extends S3CredentialMode {
    override def toString: String = "Static(accessKeyId=***, secretAccessKey=***)"
  }

  def fromString(value: String): Either[String, S3CredentialMode] =
    value.trim.toLowerCase match {
      case "vended" => Right(Vended)
      case other    => Left(s"unsupported S3 credential mode '$other' (expected vended or static)")
    }
}

final case class S3Settings(
    endpoint: Option[String],
    pathStyleAccess: Boolean,
    region: Option[String],
    credentialMode: S3CredentialMode
) {
  override def toString: String =
    s"S3Settings(endpoint=$endpoint, pathStyleAccess=$pathStyleAccess, region=$region, " +
      s"credentialMode=$credentialMode)"
}

/** Connection settings for the Polaris REST catalog.
  *
  * Secrets live in `credentialSecret` and are excluded from `toString` so an accidental log of the
  * settings cannot leak them.
  */
final case class PolarisSettings(
    restUri: String,
    warehouse: String,
    credentialId: String,
    credentialSecret: String,
    scope: String,
    realm: String,
    s3: S3Settings,
    connectTimeout: FiniteDuration,
    socketTimeout: FiniteDuration,
    callTimeout: FiniteDuration
) {
  require(restUri.nonEmpty, "Polaris REST URI must be non-empty")
  require(warehouse.nonEmpty, "Polaris warehouse must be non-empty")
  require(credentialId.nonEmpty, "Polaris credential ID must be non-empty")
  require(credentialSecret.nonEmpty, "Polaris credential secret must be non-empty")
  require(connectTimeout.toNanos > 0L, "connect timeout must be positive")
  require(socketTimeout.toNanos > 0L, "socket timeout must be positive")
  require(callTimeout.toNanos > 0L, "call timeout must be positive")

  override def toString: String =
    s"PolarisSettings(restUri=$restUri, warehouse=$warehouse, credentialId=$credentialId, " +
      s"credentialSecret=***, scope=$scope, realm=$realm, s3=$s3, " +
      s"connectTimeout=$connectTimeout, socketTimeout=$socketTimeout, callTimeout=$callTimeout)"
}

/** Iceberg REST catalog adapter for Apache Polaris.
  *
  * Read-only by construction: the adapter exposes no commit, rewrite or delete path, and its
  * manifest walk starts from the table metadata's manifest list, never from an object-store
  * listing. Every call has an explicit timeout; retries apply to reads only (see [[RetryPolicy]]).
  */
final class PolarisIcebergCatalogAdapter(
    settings: PolarisSettings,
    retryPolicy: RetryPolicy = RetryPolicy.default,
    clock: Clock = Clock.system,
    sleeper: Sleeper = Sleeper.system,
    random: () => Double = () => ThreadLocalRandom.current().nextDouble()
) extends CatalogAdapter {

  private val catalog: RESTCatalog = {
    val instance = new RESTCatalog()
    instance.initialize("lakeindex-polaris", catalogProperties(settings))
    instance
  }

  override def close(): Unit = catalog.close()

  override def listTables(namespace: String): Either[CatalogError, Vector[TableRef]] =
    withRetry(s"listTables $namespace", callDeadline()) {
      catalog
        .listTables(Namespace.of(namespace))
        .asScala
        .toVector
        .map(identifier => TableRef(identifier.namespace().toString, identifier.name()))
    }

  override def loadTableInfo(ref: TableRef): Either[CatalogError, TableInfo] = {
    val operation = s"loadTableInfo ${ref.qualified}"
    withRetry(operation, callDeadline()) {
      val table = catalog.loadTable(TableIdentifier.of(ref.namespace, ref.name))
      tableInfo(ref, table)
    }
  }

  override def loadSnapshotRecords(
      info: TableInfo,
      snapshotIds: Set[SnapshotId]
  ): Either[CatalogError, SnapshotRecordBatch] = {
    val operation = s"loadSnapshotRecords ${info.ref.qualified}"
    if (snapshotIds.isEmpty) Right(SnapshotRecordBatch(Vector.empty, 0L))
    else
      withDeadline(operation, callDeadline()) { deadline =>
        val table = catalog.loadTable(TableIdentifier.of(info.ref.namespace, info.ref.name))
        val metadata = tableMetadata(table)
        requireSameTable(operation, info, metadata)
        val io = table.io()
        val requested = snapshotIds.toVector.sortBy(_.value)

        val (records, bytes) = requested.foldLeft((Vector.empty[SnapshotRecord], 0L)) {
          case ((records, bytesRead), snapshotId) =>
            Option(metadata.snapshot(snapshotId.value)) match {
              case None => (records, bytesRead) // expired between metadata load and this call
              case Some(snapshot) =>
                val manifests =
                  readOrFail(operation, deadline)(snapshot.allManifests(io).asScala.toVector)
                val specId = partitionSpecIdOf(manifests, metadata)
                val (branch, tag) = referenceOf(info, snapshotId)
                val record = IcebergConversions.snapshotRecord(
                  info.tableUuid,
                  snapshot,
                  metadata,
                  specId,
                  branch,
                  tag
                )
                val listBytes = readOrFail(operation, deadline) {
                  io.newInputFile(snapshot.manifestListLocation()).getLength
                }
                (records :+ record, bytesRead + listBytes)
            }
        }

        SnapshotRecordBatch(records, bytes)
      }
  }

  override def loadCurrentSnapshot(
      info: TableInfo
  ): Either[CatalogError, Option[CurrentSnapshot]] = {
    val operation = s"loadCurrentSnapshot ${info.ref.qualified}"
    withDeadline(operation, callDeadline()) { deadline =>
      val table = catalog.loadTable(TableIdentifier.of(info.ref.namespace, info.ref.name))
      val metadata = tableMetadata(table)
      requireSameTable(operation, info, metadata)
      val io = table.io()
      Option(metadata.currentSnapshot()) match {
        case None => None
        case Some(snapshot) =>
          val manifests =
            readOrFail(operation, deadline)(snapshot.allManifests(io).asScala.toVector)
          val specsById =
            metadata.specsById().asScala.map { case (id, spec) => id.intValue() -> spec }.toMap

          val dataRecords = manifests
            .filter(_.content() == ManifestContent.DATA)
            .flatMap(manifest => readManifest(operation, deadline, manifest, specsById, io, info))
          val deleteRecords = manifests
            .filter(_.content() == ManifestContent.DELETES)
            .flatMap(manifest =>
              readDeleteManifest(operation, deadline, manifest, specsById, io, info)
            )

          val manifestBytes = manifests.iterator.map(_.length()).sum
          val listBytes = readOrFail(operation, deadline)(
            io.newInputFile(snapshot.manifestListLocation()).getLength
          )

          val dataSorted = dataRecords.sortBy(_.path)
          val deleteSorted = deleteRecords.sortBy(_.path)
          assertDistinct(operation, dataSorted ++ deleteSorted)

          val specId = partitionSpecIdOf(manifests, metadata)
          val snapshotId = SnapshotId(snapshot.snapshotId())
          val (branch, tag) = referenceOf(info, snapshotId)
          val record = IcebergConversions.snapshotRecord(
            info.tableUuid,
            snapshot,
            metadata,
            specId,
            branch,
            tag
          )

          Some(
            CurrentSnapshot(
              record,
              FileMembership(dataSorted, deleteSorted, listBytes, manifestBytes),
              operation = Option(snapshot.operation()).map(_.toString),
              summary = Option(snapshot.summary()).map(_.asScala.toMap).getOrElse(Map.empty)
            )
          )
      }
    }
  }

  override def loadSnapshotMembership(
      info: TableInfo,
      snapshotId: SnapshotId
  ): Either[CatalogError, Option[FileMembership]] = {
    val operation = s"loadSnapshotMembership ${info.ref.qualified} ${snapshotId.value}"
    withDeadline(operation, callDeadline()) { deadline =>
      val table = catalog.loadTable(TableIdentifier.of(info.ref.namespace, info.ref.name))
      val metadata = tableMetadata(table)
      requireSameTable(operation, info, metadata)
      Option(metadata.snapshot(snapshotId.value)) match {
        case None => None
        case Some(snapshot) =>
          val io = table.io()
          val manifests =
            readOrFail(operation, deadline)(snapshot.allManifests(io).asScala.toVector)
          val specsById =
            metadata.specsById().asScala.map { case (id, spec) => id.intValue() -> spec }.toMap
          val dataRecords = manifests
            .filter(_.content() == ManifestContent.DATA)
            .flatMap(manifest => readManifest(operation, deadline, manifest, specsById, io, info))
          val deleteRecords = manifests
            .filter(_.content() == ManifestContent.DELETES)
            .flatMap(manifest =>
              readDeleteManifest(operation, deadline, manifest, specsById, io, info)
            )
          val manifestBytes = manifests.iterator.map(_.length()).sum
          val listBytes = readOrFail(operation, deadline)(
            io.newInputFile(snapshot.manifestListLocation()).getLength
          )
          val dataSorted = dataRecords.sortBy(_.path)
          val deleteSorted = deleteRecords.sortBy(_.path)
          assertDistinct(operation, dataSorted ++ deleteSorted)
          Some(FileMembership(dataSorted, deleteSorted, listBytes, manifestBytes))
      }
    }
  }

  override def tableIO(info: TableInfo): Either[CatalogError, FileIO] = {
    val operation = s"tableIO ${info.ref.qualified}"
    withDeadline(operation, callDeadline()) { _ =>
      val table = catalog.loadTable(TableIdentifier.of(info.ref.namespace, info.ref.name))
      val metadata = tableMetadata(table)
      requireSameTable(operation, info, metadata)
      table.io()
    }
  }

  // --- internals -------------------------------------------------------------

  /** Carries a typed error out of a `try` that would otherwise classify it as unexpected. */
  private final class CategorizedFailure(val error: CatalogError)
      extends RuntimeException(error.detail)

  private def callDeadline(): Option[Long] = Some(clock.nanoTime + settings.callTimeout.toNanos)

  private def withRetry[A](
      operation: String,
      deadline: Option[Long]
  )(body: => A): Either[CatalogError, A] =
    withRetryOn(operation, deadline)(body)

  private def withDeadline[A](
      operation: String,
      deadline: Option[Long]
  )(body: Option[Long] => A): Either[CatalogError, A] = {
    val resolved = deadline.orElse(callDeadline())
    try Right(body(resolved))
    catch {
      case failure: CategorizedFailure => Left(failure.error)
      case exception: Exception =>
        classify(operation, exception) match {
          case Some(error) => Left(error)
          case None        => throw exception
        }
    }
  }

  private def withRetryOn[A](
      operation: String,
      deadline: Option[Long]
  )(body: => A): Either[CatalogError, A] =
    RetryPolicy.run(retryPolicy, clock, sleeper, deadline, random) { _ =>
      try Right(body)
      catch {
        case exception: Exception =>
          classify(operation, exception) match {
            case Some(error) => Left(error)
            case None        => throw exception
          }
      }
    }

  private def readOrFail[A](
      operation: String,
      deadline: Option[Long]
  )(body: => A): A =
    withRetryOn(operation, deadline)(body) match {
      case Right(value) => value
      case Left(error)  => throw new CategorizedFailure(error)
    }

  private def readManifest(
      operation: String,
      deadline: Option[Long],
      manifest: ManifestFile,
      specsById: Map[Int, PartitionSpec],
      io: FileIO,
      info: TableInfo
  ): Vector[DataFileRecord] = {
    val entries = readOrFail(operation, deadline) {
      val reader = org.apache.iceberg.ManifestFiles.read(manifest, io, javaSpecs(specsById))
      try reader.iterator().asScala.toVector
      finally reader.close()
    }
    entries.map { file =>
      IcebergConversions.toDataFileRecord(info.tableUuid, file, specsById) match {
        case Right(record) => record
        case Left(error)   => throw new CategorizedFailure(error)
      }
    }
  }

  private def readDeleteManifest(
      operation: String,
      deadline: Option[Long],
      manifest: ManifestFile,
      specsById: Map[Int, PartitionSpec],
      io: FileIO,
      info: TableInfo
  ): Vector[DataFileRecord] = {
    val entries = readOrFail(operation, deadline) {
      val reader =
        org.apache.iceberg.ManifestFiles.readDeleteManifest(manifest, io, javaSpecs(specsById))
      try reader.iterator().asScala.toVector
      finally reader.close()
    }
    entries.map { file =>
      IcebergConversions.toDataFileRecord(info.tableUuid, file, specsById) match {
        case Right(record) => record
        case Left(error)   => throw new CategorizedFailure(error)
      }
    }
  }

  private def javaSpecs(
      specsById: Map[Int, PartitionSpec]
  ): java.util.Map[java.lang.Integer, PartitionSpec] =
    specsById.map { case (id, spec) => java.lang.Integer.valueOf(id) -> spec }.asJava

  /** Identity is the table UUID. If the table was dropped and recreated between the metadata load
    * and this read, persisting the result would attribute files to the wrong table.
    */
  private def requireSameTable(
      operation: String,
      info: TableInfo,
      metadata: TableMetadata
  ): Unit =
    TableUuid.parse(metadata.uuid()) match {
      case Right(current) if current == info.tableUuid => ()
      case Right(current) =>
        throw new CategorizedFailure(
          CatalogError.StaleMetadata(
            operation,
            s"table UUID changed from ${info.tableUuid.value} to ${current.value} during the scan"
          )
        )
      case Left(error) =>
        throw new CategorizedFailure(
          CatalogError.MalformedResponse(operation, s"invalid table UUID in metadata: $error")
        )
    }

  private def tableInfo(ref: TableRef, table: Table): TableInfo = {
    val metadata = tableMetadata(table)
    val uuid = TableUuid
      .parse(metadata.uuid())
      .fold(error => throw new IllegalArgumentException(s"invalid table UUID: $error"), identity)

    val (branches, tags) = metadata
      .refs()
      .asScala
      .toVector
      .foldLeft(
        (Map.empty[SnapshotId, String], Map.empty[SnapshotId, String])
      ) { case ((branchAcc, tagAcc), (name, ref)) =>
        val snapshotId = SnapshotId(ref.snapshotId())
        if (ref.isBranch) (branchAcc.updated(snapshotId, name), tagAcc)
        else (branchAcc, tagAcc.updated(snapshotId, name))
      }

    TableInfo(
      tableUuid = uuid,
      ref = ref,
      formatVersion = metadata.formatVersion(),
      location = metadata.location(),
      currentSnapshotId =
        Option(metadata.currentSnapshot()).map(snapshot => SnapshotId(snapshot.snapshotId())),
      schemas = metadata.schemas().asScala.toVector.map(IcebergConversions.schemaInfo),
      currentSchemaId = SchemaId(metadata.currentSchemaId()),
      partitionSpecs = metadata.specs().asScala.toVector.map(IcebergConversions.partitionSpecInfo),
      sortOrders = metadata.sortOrders().asScala.toVector.map(IcebergConversions.sortOrderInfo),
      defaultSortOrderId = SortOrderId(metadata.defaultSortOrderId()),
      snapshotIds =
        metadata.snapshots().asScala.toVector.map(snapshot => SnapshotId(snapshot.snapshotId())),
      branches = branches,
      tags = tags,
      snapshotParents = metadata
        .snapshots()
        .asScala
        .toVector
        .map(snapshot =>
          SnapshotId(snapshot.snapshotId()) ->
            Option(snapshot.parentId()).map(id => SnapshotId(id.longValue()))
        )
        .toMap
    )
  }

  private def tableMetadata(table: Table): TableMetadata =
    table match {
      case operations: HasTableOperations => operations.operations().current()
      case other =>
        throw new IllegalStateException(
          s"table ${other.name()} does not expose TableOperations; unsupported catalog implementation"
        )
    }

  /** A snapshot spans the specs of its manifests. Iceberg records no single spec ID for a snapshot,
    * so the newest (highest) spec ID present is recorded; an empty snapshot falls back to the
    * table's default spec.
    */
  private def partitionSpecIdOf(
      manifests: Vector[ManifestFile],
      metadata: TableMetadata
  ): PartitionSpecId = {
    val specIds = manifests.iterator.map(_.partitionSpecId()).toVector
    PartitionSpecId(if (specIds.isEmpty) metadata.defaultSpecId() else specIds.max)
  }

  private def referenceOf(
      info: TableInfo,
      snapshotId: SnapshotId
  ): (Option[String], Option[String]) =
    info.branches.get(snapshotId) match {
      case Some(branch) => (Some(branch), None)
      case None         => (None, info.tags.get(snapshotId))
    }

  private def assertDistinct(operation: String, files: Vector[DataFileRecord]): Unit = {
    val duplicates = files.groupBy(_.path).collect { case (path, list) if list.sizeIs > 1 => path }
    if (duplicates.nonEmpty)
      throw new CategorizedFailure(
        CatalogError.MalformedResponse(
          operation,
          s"manifest walk produced duplicate file paths: ${duplicates.toVector.sorted.take(5).mkString(", ")}"
        )
      )
  }

  /** Map the expected Iceberg failure surface to typed errors. Returns `None` for exceptions the
    * caller cannot interpret, which then propagate unchanged.
    */
  private def classify(operation: String, exception: Exception): Option[CatalogError] = {
    val detail =
      Option(exception.getMessage).filter(_.nonEmpty).getOrElse(exception.getClass.getName)

    exception match {
      case _: NoSuchTableException | _: NoSuchIcebergTableException =>
        Some(CatalogError.TableNotFound(operation, detail))
      case _: NoSuchNamespaceException | _: NoSuchWarehouseException =>
        Some(CatalogError.NamespaceNotFound(operation, detail))
      case _: ForbiddenException | _: NotAuthorizedException =>
        Some(CatalogError.Forbidden(operation, detail))
      case _: ServiceUnavailableException | _: ServiceFailureException =>
        Some(CatalogError.TransientFailure(operation, detail))
      case _: BadRequestException | _: ValidationException | _: UnprocessableEntityException =>
        Some(CatalogError.InvalidRequest(operation, detail))
      case _: UncheckedIOException =>
        Some(CatalogError.Unreachable(operation, detail))
      case _: ConnectException | _: SocketTimeoutException | _: UnknownHostException |
          _: java.io.InterruptedIOException =>
        Some(CatalogError.Unreachable(operation, detail))
      case _: RESTException =>
        // Generic REST failure: the HTTP client retry is disabled, and a read may recover.
        Some(CatalogError.TransientFailure(operation, detail))
      case _: IllegalArgumentException =>
        Some(CatalogError.InvalidRequest(operation, detail))
      case _ =>
        classifyCause(operation, exception)
    }
  }

  private def classifyCause(operation: String, exception: Exception): Option[CatalogError] =
    Option(exception.getCause)
      .collect { case cause: Exception => cause }
      .filterNot(_ eq exception)
      .flatMap(cause => classify(operation, cause))

  private def catalogProperties(settings: PolarisSettings): java.util.Map[String, String] = {
    val properties = new java.util.HashMap[String, String]()
    properties.put(CatalogProperties.URI, settings.restUri)
    properties.put(CatalogProperties.WAREHOUSE_LOCATION, settings.warehouse)
    properties.put(CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.aws.s3.S3FileIO")
    properties.put(
      OAuth2Properties.CREDENTIAL,
      s"${settings.credentialId}:${settings.credentialSecret}"
    )
    properties.put(OAuth2Properties.SCOPE, settings.scope)
    properties.put("header.Polaris-Realm", settings.realm)
    // Ask Polaris for short-lived storage credentials on load (vended mode). Harmless in static
    // mode: the response credentials are applied to S3FileIO only when present.
    properties.put("header.X-Iceberg-Access-Delegation", "vended-credentials")
    properties.put("rest.client.connection-timeout-ms", settings.connectTimeout.toMillis.toString)
    properties.put("rest.client.socket-timeout-ms", settings.socketTimeout.toMillis.toString)
    // The HTTP client rejects 0, so allow its single transport-level retry. LakeIndex's own
    // RetryPolicy still owns backoff, deadlines and the typed failure surface; it applies to reads.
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
}
