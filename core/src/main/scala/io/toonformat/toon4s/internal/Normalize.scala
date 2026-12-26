package io.toonformat.toon4s
package internal

import java.time._
import java.time.format.DateTimeFormatter
import java.time.temporal.{ChronoField, TemporalAccessor}

import scala.annotation.tailrec
import scala.collection.{Map => ScalaMap}
import scala.collection.immutable.VectorMap
import scala.util.Try

import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.error.EncodeError

private[toon4s] object Normalize {

  /**
   * The value as JSON. The encoder checks the depth too, but a value that contains itself would
   * never get there.
   */
  def toJson(value: Any, maxDepth: Option[Int] = EncodeOptions().maxDepth): JsonValue =
    toJson(value, maxDepth, 0)

  @tailrec
  private def toJson(value: Any, maxDepth: Option[Int], depth: Int): JsonValue = value match {
  case jv: JsonValue           => jv
  case null                    => JNull
  case s: String               => JString(s)
  case b: Boolean              => JBool(b)
  case i: Byte                 => JNumber(BigDecimal(i))
  case s: Short                => JNumber(BigDecimal(s))
  case i: Int                  => JNumber(BigDecimal(i))
  case l: Long                 => JNumber(BigDecimal(l))
  case bi: BigInt              => normalizeBigInt(bi)
  case f: Float if f.isFinite  => JNumber(ShortestDecimal(f))
  case d: Double if d.isFinite => JNumber(ShortestDecimal(d))
  case f: Float                => JNull
  case d: Double               => JNull
  case bd: BigDecimal          => JNumber(bd)
  case Some(v)                 => toJson(v, maxDepth, depth)
  case None                    => JNull
  case m: ScalaMap[_, _]       => mapToJObj(m, maxDepth, depth)
  case set: collection.Set[_]  =>
    iteratorToJArray(set.iterator, maxDepth, depth)
  case array: Array[_] =>
    iteratorToJArray(array.iterator, maxDepth, depth)
  case temporal: TemporalAccessor =>
    JString(formatTemporal(temporal))
  case it: Iterable[_] =>
    iteratorToJArray(it.iterator, maxDepth, depth)
  case p: Product =>
    productToJObj(p, maxDepth, depth)
  case other =>
    JavaNormalize.toScala(other) match {
    case Some(scalaValue) => toJson(scalaValue, maxDepth, depth)
    case None             => JString(String.valueOf(other))
    }
  }

  /**
   * The entries of a map as an object, in their order. Keys become strings, so two keys of one map
   * can end up with the same name, such as `1` and `"1"`. That is an error: an object holds one
   * value per name, and the other would be lost.
   */
  private def mapToJObj(map: ScalaMap[_, _], maxDepth: Option[Int], depth: Int): JObj = {
    Nesting.check(depth, maxDepth)
    val builder = VectorMap.newBuilder[String, JsonValue]
    val iter = map.iterator
    var count = 0
    while (iter.hasNext) {
      val (key, value) = iter.next()
      builder.addOne(stringifyKey(key) -> toJson(value, maxDepth, depth + 1))
      count += 1
    }
    val fields = builder.result()
    if (fields.size == count) JObj(fields)
    else {
      val names = map.iterator.map { case (key, _) => stringifyKey(key) }.toVector
      val repeated = names.diff(names.distinct).head
      throw EncodeError.Normalization(s"Two keys of a map have the same name \"$repeated\"")
    }
  }

  private def productToJObj(product: Product, maxDepth: Option[Int], depth: Int): JObj = {
    Nesting.check(depth, maxDepth)
    val names = product.productElementNames
    val elems = product.productIterator
    if (!names.hasNext) JObj(VectorMap.empty)
    else {
      val builder = VectorMap.newBuilder[String, JsonValue]
      while (names.hasNext) {
        builder.addOne(names.next(), toJson(elems.next(), maxDepth, depth + 1))
      }
      JObj(builder.result())
    }
  }

  private def iteratorToJArray(iter: Iterator[_], maxDepth: Option[Int], depth: Int): JArray = {
    Nesting.check(depth, maxDepth)
    if (!iter.hasNext) JArray(Vector.empty)
    else {
      val builder = Vector.newBuilder[JsonValue]
      while (iter.hasNext) {
        builder.addOne(toJson(iter.next(), maxDepth, depth + 1))
      }
      JArray(builder.result())
    }
  }

  private val SafeIntegerMax = BigInt("9007199254740991")

  private val SafeIntegerMin = -SafeIntegerMax

  private def normalizeBigInt(value: BigInt): JsonValue = {
    if (value >= SafeIntegerMin && value <= SafeIntegerMax) JNumber(BigDecimal(value))
    else JString(value.toString)
  }

  private def stringifyKey(key: Any): String = key match {
  case s: String => s
  case other     => String.valueOf(other)
  }

  private def formatTemporal(temporal: TemporalAccessor): String = temporal match {
  case instant: Instant             => instant.toString
  case zoned: ZonedDateTime         => zoned.toInstant.toString
  case offset: OffsetDateTime       => offset.toInstant.toString
  case localDateTime: LocalDateTime =>
    localDateTime.atOffset(ZoneOffset.UTC).toInstant.toString
  case localDate: LocalDate =>
    localDate.atStartOfDay(ZoneOffset.UTC).toInstant.toString
  case localTime: LocalTime =>
    localTime
      .atDate(LocalDate.ofEpochDay(0))
      .atOffset(ZoneOffset.UTC)
      .toInstant
      .toString
  case _ if temporal.isSupported(ChronoField.INSTANT_SECONDS) =>
    val seconds = temporal.getLong(ChronoField.INSTANT_SECONDS)
    val nanos = temporal.get(ChronoField.NANO_OF_SECOND)
    Instant.ofEpochSecond(seconds, nanos).toString
  case _ =>
    Try(DateTimeFormatter.ISO_DATE_TIME.format(temporal)).getOrElse(temporal.toString)
  }

}
