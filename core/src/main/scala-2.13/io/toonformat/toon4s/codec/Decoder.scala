package io.toonformat.toon4s.codec

import java.time.{Instant, LocalDate, LocalDateTime, LocalTime, OffsetDateTime, ZonedDateTime}

import io.toonformat.toon4s.JsonValue
import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.error.DecodeError

trait Decoder[A] {

  def apply(v: JsonValue): Either[DecodeError, A]

}

object Decoder {

  def apply[A](implicit d: Decoder[A]): Decoder[A] = d

  // Primitives
  implicit val stringDecoder: Decoder[String] = {
    case JString(s) => Right(s)
    case other      => Left(MappingError.kind("string", other))
  }

  implicit val booleanDecoder: Decoder[Boolean] = {
    case JBool(b) => Right(b)
    case other    => Left(MappingError.kind("boolean", other))
  }

  implicit val bigDecimalDecoder: Decoder[BigDecimal] = {
    case JNumber(n) => Right(n)
    case other      => Left(MappingError.kind("number", other))
  }

  implicit val intDecoder: Decoder[Int] = {
    case JNumber(n) if n.isValidInt => Right(n.toInt)
    case other                      => Left(MappingError.whole("int", other))
  }

  implicit val longDecoder: Decoder[Long] = {
    case JNumber(n) if n.isValidLong => Right(n.toLong)
    case other                       => Left(MappingError.whole("long", other))
  }

  implicit val doubleDecoder: Decoder[Double] = {
    case JNumber(n) => Right(n.toDouble)
    case other      => Left(MappingError.kind("double", other))
  }

  // Collections
  implicit def optionDecoder[A](implicit d: Decoder[A]): Decoder[Option[A]] = {
    case JNull => Right(None)
    case x     => d(x).map(Some(_))
  }

  implicit def listDecoder[A](implicit d: Decoder[A]): Decoder[List[A]] = {
    case JArray(xs) =>
      xs.foldLeft[Either[DecodeError, List[A]]](Right(Nil)) {
        case (Right(acc), j) =>
          d(j) match {
          case Right(a) => Right(a :: acc)
          case Left(e)  => Left(MappingError.at(s"Item ${acc.length + 1}", e))
          }
        case (l @ Left(_), _) => l
      }.map(_.reverse)
    case other => Left(MappingError.kind("array", other))
  }

  implicit def vectorDecoder[A](implicit d: Decoder[A]): Decoder[Vector[A]] = {
    case JArray(xs) =>
      xs.foldLeft[Either[DecodeError, Vector[A]]](Right(Vector.empty)) {
        case (Right(acc), j) =>
          d(j) match {
          case Right(a) => Right(acc :+ a)
          case Left(e)  => Left(MappingError.at(s"Item ${acc.length + 1}", e))
          }
        case (l @ Left(_), _) => l
      }
    case other => Left(MappingError.kind("array", other))
  }

  implicit def mapDecoder[A](implicit d: Decoder[A]): Decoder[Map[String, A]] = {
    case JObj(fields) =>
      fields.foldLeft[Either[DecodeError, Map[String, A]]](Right(Map.empty)) {
        case (Right(acc), (k, j)) =>
          d(j) match {
          case Right(a) => Right(acc + (k -> a))
          case Left(e)  => Left(MappingError.at(s"Entry ${acc.size + 1}", e))
          }
        case (l @ Left(_), _) => l
      }
    case other => Left(MappingError.kind("object", other))
  }

  // java.time instances (strict ISO-8601 parsing)
  implicit val instantDecoder: Decoder[Instant] = {
    case JString(s) =>
      try Right(Instant.parse(s))
      catch {
        case _: Throwable => Left(MappingError.format("Instant (ISO-8601)"))
      }
    case other => Left(MappingError.kind("string for Instant", other))
  }

  implicit val localDateDecoder: Decoder[LocalDate] = {
    case JString(s) =>
      try Right(LocalDate.parse(s))
      catch {
        case _: Throwable =>
          Left(MappingError.format("LocalDate (YYYY-MM-DD)"))
      }
    case other => Left(MappingError.kind("string for LocalDate", other))
  }

  implicit val localDateTimeDecoder: Decoder[LocalDateTime] = {
    case JString(s) =>
      try Right(LocalDateTime.parse(s))
      catch {
        case _: Throwable => Left(MappingError.format("LocalDateTime (YYYY-MM-DDThh:mm:ss[.SSS])"))
      }
    case other => Left(MappingError.kind("string for LocalDateTime", other))
  }

  implicit val offsetDateTimeDecoder: Decoder[OffsetDateTime] = {
    case JString(s) =>
      try Right(OffsetDateTime.parse(s))
      catch {
        case _: Throwable => Left(MappingError.format("OffsetDateTime (ISO-8601)"))
      }
    case other => Left(MappingError.kind("string for OffsetDateTime", other))
  }

  implicit val zonedDateTimeDecoder: Decoder[ZonedDateTime] = {
    case JString(s) =>
      try Right(ZonedDateTime.parse(s))
      catch { case _: Throwable => Left(MappingError.format("ZonedDateTime (ISO-8601)")) }
    case other => Left(MappingError.kind("string for ZonedDateTime", other))
  }

  implicit val localTimeDecoder: Decoder[LocalTime] = {
    case JString(s) =>
      try Right(LocalTime.parse(s))
      catch {
        case _: Throwable =>
          Left(MappingError.format("LocalTime (hh:mm[:ss[.SSS]])"))
      }
    case other => Left(MappingError.kind("string for LocalTime", other))
  }

}
