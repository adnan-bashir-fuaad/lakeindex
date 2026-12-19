// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.catalog

import org.apache.iceberg.aws.s3.S3FileIO
import org.apache.iceberg.io.FileIO

/** LakeIndex-owned sidecar storage settings (see [[SidecarStorageFileIO]]).
  *
  * Table-vended Polaris credentials are scoped to the table location and cannot write the separate
  * LakeIndex sidecar prefix; sidecar reads/writes use this dedicated identity instead.
  * `accessKeyId`/`secretAccessKey` come from `LAKEINDEX_INDEX_S3_ACCESS_KEY` /
  * `LAKEINDEX_INDEX_S3_SECRET_KEY`, falling back to static-mode credentials or (local dev only) the
  * RustFS keys. Secrets are excluded from `toString`.
  */
final case class IndexStorageSettings(
    prefix: Option[String],
    accessKeyId: Option[String],
    secretAccessKey: Option[String],
    endpoint: Option[String] = None
) {
  def credentials: Option[(String, String)] =
    for {
      access <- accessKeyId
      secret <- secretAccessKey
    } yield (access, secret)

  override def toString: String =
    s"IndexStorageSettings(prefix=${prefix.getOrElse("(derived per table)")}, " +
      s"credentials=${if (credentials.isDefined) "configured" else "missing"})"
}

/** Builds the dedicated S3 FileIO for LakeIndex-owned sidecar artifacts.
  *
  * Polaris vended credentials are scoped to the table location and must not be used to write the
  * separate `_lakeindex` prefix. Sidecar storage therefore needs its own LakeIndex identity
  * (configured keys or, for the local RustFS stack, the documented local fallback). Failures are
  * typed configuration errors; secrets are never included in a message.
  */
object SidecarStorageFileIO {

  def create(
      s3: S3Settings,
      index: IndexStorageSettings
  ): Either[String, FileIO] =
    index.credentials match {
      case None =>
        Left(
          "no LakeIndex-owned S3 credentials for the sidecar prefix: set " +
            "LAKEINDEX_INDEX_S3_ACCESS_KEY and LAKEINDEX_INDEX_S3_SECRET_KEY " +
            "(table-vended Polaris credentials are scoped to the table location)"
        )
      case Some((accessKeyId, secretAccessKey)) =>
        try {
          val properties = new java.util.HashMap[String, String]()
          index.endpoint
            .orElse(s3.endpoint)
            .foreach(endpoint => properties.put("s3.endpoint", endpoint))
          properties.put("s3.path-style-access", s3.pathStyleAccess.toString)
          s3.region.foreach(region => properties.put("client.region", region))
          properties.put("s3.access-key-id", accessKeyId)
          properties.put("s3.secret-access-key", secretAccessKey)
          val io = new S3FileIO()
          io.initialize(properties)
          Right(io)
        } catch {
          case error: RuntimeException =>
            Left(
              s"could not initialize sidecar S3 FileIO: ${Option(error.getMessage)
                  .filter(_.nonEmpty)
                  .getOrElse(error.getClass.getSimpleName)}"
            )
        }
    }
}
