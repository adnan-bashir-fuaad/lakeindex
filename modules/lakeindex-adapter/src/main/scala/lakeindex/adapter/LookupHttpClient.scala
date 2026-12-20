// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.adapter

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.time.Duration

import scala.util.control.NonFatal

/** HTTP client for the engine-neutral lookup protocol v1 (`POST /v1/lookup`).
  *
  * The request body is forwarded verbatim. A bearer token, when supplied, is never logged or
  * included in error messages.
  */
final class LookupHttpClient(
    baseUrl: String,
    authToken: Option[String] = None,
    timeout: Duration = Duration.ofSeconds(120)
) {
  private val endpoint =
    baseUrl.replaceAll("/+$", "") + "/v1/lookup"
  private val http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build()

  def lookup(requestBody: Array[Byte]): Either[String, AdapterResponse] =
    try {
      val builder = HttpRequest
        .newBuilder(URI.create(endpoint))
        .timeout(timeout)
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofByteArray(requestBody))
      authToken.foreach(token => builder.header("Authorization", s"Bearer $token"))
      val response = http.send(builder.build(), HttpResponse.BodyHandlers.ofByteArray())
      if (response.statusCode() != 200)
        Left(s"lookup service returned HTTP ${response.statusCode()}")
      else AdapterProtocol.parseResponse(response.body())
    } catch {
      case NonFatal(error) =>
        Left(
          s"lookup request failed: " +
            Option(error.getMessage).filter(_.nonEmpty).getOrElse(error.getClass.getSimpleName)
        )
    }
}
