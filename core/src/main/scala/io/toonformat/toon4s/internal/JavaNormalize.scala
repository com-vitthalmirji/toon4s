package io.toonformat.toon4s
package internal

import java.time.format.DateTimeFormatter

import scala.jdk.CollectionConverters._

/**
 * Recognizes the `java.*` collection and value types that JToon4s callers (or Scala callers passing
 * Java values through) hand to the encoder. Kept separate from [[Normalize]] so its general-purpose
 * dispatch does not need to know about Java-specific types.
 */
private[toon4s] object JavaNormalize {

  /** The Scala value that stands for a Java one. The collections are views, nothing is copied. */
  def toScala(value: Any): Option[Any] = value match {
  case m: java.util.Map[_, _]     => Some(m.asScala)
  case it: java.lang.Iterable[_]  => Some(it.asScala)
  case bd: java.math.BigDecimal   => Some(BigDecimal(bd))
  case bi: java.math.BigInteger   => Some(BigInt(bi))
  case opt: java.util.Optional[_] => Some(if (opt.isPresent) Some(opt.get) else None)
  // A SQL date has no time and a SQL time has no date: toInstant throws on both.
  case date: java.sql.Date =>
    Some(date.toLocalDate.toString)
  case time: java.sql.Time =>
    // toLocalTime drops the milliseconds
    val millis = Math.floorMod(time.getTime, 1000L)
    val local = time.toLocalTime.plusNanos(millis * 1000000L)
    Some(DateTimeFormatter.ISO_LOCAL_TIME.format(local))
  case date: java.util.Date =>
    Some(date.toInstant.toString)
  case _ =>
    None
  }

}
