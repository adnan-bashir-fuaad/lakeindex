// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.model

/** Monotonic time source. Implementations must never move backwards.
  *
  * Lives in the model module because time-dependent logic outside the benchmark (scan durations,
  * retry deadlines) must take an injectable clock without depending on a higher module.
  */
trait Clock {
  def nanoTime: Long
}

object Clock {

  val system: Clock = new Clock {
    override def nanoTime: Long = System.nanoTime()
  }
}
