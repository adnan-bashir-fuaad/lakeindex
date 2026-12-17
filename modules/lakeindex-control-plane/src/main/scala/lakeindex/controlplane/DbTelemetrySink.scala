// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.controlplane

import java.time.Instant

import lakeindex.metadata.persistence.WorkloadTelemetryDao
import lakeindex.workload.{QueryObservation, TelemetryError, TelemetrySink}

/** Binds the receiver's sink interface to LakeIndex operational state in PostgreSQL. */
final class DbTelemetrySink(dao: WorkloadTelemetryDao) extends TelemetrySink {

  override def persist(
      observations: Vector[QueryObservation]
  ): Either[TelemetryError, Int] =
    dao
      .insertBatch(observations)
      .left
      .map(error => TelemetryError.PersistenceFailed("insertWorkloadEvents", error.detail))

  override def deleteOlderThan(cutoff: Instant): Either[TelemetryError, Int] =
    dao
      .deleteOlderThan(cutoff)
      .left
      .map(error => TelemetryError.PersistenceFailed("deleteWorkloadEvents", error.detail))
}
