package lakeindex.benchmark

/** Monotonic time source. Implementations must never move backwards. */
trait Clock {
  def nanoTime: Long
}

object Clock {

  val system: Clock = new Clock {
    override def nanoTime: Long = System.nanoTime()
  }
}
