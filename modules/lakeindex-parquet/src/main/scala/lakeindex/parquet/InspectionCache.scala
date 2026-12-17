// SPDX-FileCopyrightText: 2026 Adnan Bashir
// SPDX-License-Identifier: Apache-2.0

package lakeindex.parquet

/** Immutable-result cache for physical inspections.
  *
  * Implementations must never store failures or mutable state. The key includes the inspector
  * version, so a version change is a cache miss without any explicit purge.
  */
trait InspectionCache {

  def get(key: InspectionKey): Option[ParquetInspection]

  def put(key: InspectionKey, inspection: ParquetInspection): Unit

  def size: Int

  def clear(): Unit

  /** Remove entries produced by one inspector version; returns the number removed. */
  def removeVersion(version: InspectorVersion): Int
}

object InspectionCache {

  /** Bounded LRU cache that is safe for concurrent inspection workers.
    *
    * The result objects are immutable, so a hit can be shared without copying.
    */
  final class InMemory(maxEntries: Int = 1024) extends InspectionCache {

    require(maxEntries > 0, "maxEntries must be positive")

    private val entries = new java.util.LinkedHashMap[
      InspectionKey,
      ParquetInspection
    ](16, 0.75f, true) {
      override def removeEldestEntry(
          eldest: java.util.Map.Entry[InspectionKey, ParquetInspection]
      ): Boolean = this.size() > maxEntries
    }

    override def get(key: InspectionKey): Option[ParquetInspection] =
      entries.synchronized(Option(entries.get(key)))

    override def put(key: InspectionKey, inspection: ParquetInspection): Unit = {
      require(
        inspection.key == key,
        s"inspection key ${inspection.key} does not match cache key $key"
      )
      entries.synchronized(entries.put(key, inspection))
      ()
    }

    override def size: Int = entries.synchronized(entries.size())

    override def clear(): Unit = entries.synchronized(entries.clear())

    override def removeVersion(version: InspectorVersion): Int = entries.synchronized {
      val iterator = entries.entrySet().iterator()
      var removed = 0
      while (iterator.hasNext) {
        if (iterator.next().getKey.inspectorVersion == version) {
          iterator.remove()
          removed += 1
        }
      }
      removed
    }
  }
}
