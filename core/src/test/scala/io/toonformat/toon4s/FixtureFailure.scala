package io.toonformat.toon4s

import scala.annotation.tailrec
import scala.util.{Failure, Success, Try}

import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.error.{DecodeError, EncodeError}

/** The way a fixture case fails, with the name it has in a pending list. */
sealed abstract class FailureKind(val label: String)

object FailureKind {

  case object WrongValue extends FailureKind("wrong value")

  /** An invalid document is accepted. */
  case object NoError extends FailureKind("no error")

  case object SyntaxError extends FailureKind("syntax error")

  case object RangeError extends FailureKind("range error")

  case object HeaderError extends FailureKind("header error")

  case object MappingError extends FailureKind("mapping error")

  /**
   * `Toon.encode` returns an `EncodeError`. This can be a crash too: it wraps every exception in
   * `EncodeError.Normalization`, so the two look the same from outside.
   */
  case object EncodeFailure extends FailureKind("encode error")

  /** An exception, thrown or wrapped in `DecodeError.Unexpected`. */
  case object Crashed extends FailureKind("exception")

  private val byLabel = List(
    WrongValue,
    NoError,
    SyntaxError,
    RangeError,
    HeaderError,
    MappingError,
    EncodeFailure,
    Crashed,
  ).map(kind => kind.label -> kind).toMap

  def of(error: DecodeError): FailureKind = error match {
  case _: DecodeError.Syntax        => SyntaxError
  case _: DecodeError.Range         => RangeError
  case _: DecodeError.InvalidHeader => HeaderError
  case _: DecodeError.Mapping       => MappingError
  case _: DecodeError.Unexpected    => Crashed
  }

  /** Reads lines like `no error: decode/<file>/<name>`. */
  def parsePending(lines: Seq[String]): Map[String, FailureKind] = {
    val cases = lines.filter(_.nonEmpty).map { line =>
      val (label, name) = line.span(_ != ':')
      val kind = byLabel.getOrElse(
        label,
        throw new IllegalArgumentException(s"Unknown kind of failure in the pending list: $line"),
      )
      name.stripPrefix(": ") -> kind
    }
    val names = cases.map(_._1)
    names.diff(names.distinct).headOption.foreach { name =>
      throw new IllegalArgumentException(s"The pending list has this case more than once: $name")
    }
    cases.toMap
  }

}

final case class FixtureFailure(kind: FailureKind, detail: String)

object FixtureFailure {

  /** `None` as the expected value stands for a document that has to be rejected. */
  def ofDecode(
      result: Try[Either[DecodeError, JsonValue]],
      expected: Option[JsonValue],
  ): Option[FixtureFailure] = (result, expected) match {
  case (Failure(ex), _) => Some(FixtureFailure(FailureKind.Crashed, ex.toString))
  case (Success(Left(err)), None) if FailureKind.of(err) != FailureKind.Crashed => None
  case (Success(Left(err)), _)        => Some(FixtureFailure(FailureKind.of(err), err.toString))
  case (Success(Right(actual)), None) =>
    Some(FixtureFailure(FailureKind.NoError, s"expected an error, but got $actual"))
  case (Success(Right(actual)), Some(value)) =>
    if (sameInOrder(actual, value)) None else wrongValue(actual.toString, value.toString)
  }

  def ofEncode(
      result: Try[Either[EncodeError, String]],
      expected: String,
  ): Option[FixtureFailure] = result match {
  case Failure(ex)                => Some(FixtureFailure(FailureKind.Crashed, ex.toString))
  case Success(Left(err))         => Some(FixtureFailure(FailureKind.EncodeFailure, err.toString))
  case Success(Right(`expected`)) => None
  case Success(Right(actual))     => wrongValue(actual, expected)
  }

  /** `JObj` compares its fields as a map, but in TOON their order counts (4.4, section 2). */
  def sameInOrder(a: JsonValue, b: JsonValue): Boolean = {
    @tailrec
    def same(rest: List[(JsonValue, JsonValue)]): Boolean = rest match {
    case Nil                          => true
    case (JObj(x), JObj(y)) :: others =>
      x.keysIterator.sameElements(y.keysIterator) &&
      same(x.valuesIterator.zip(y.valuesIterator) ++: others)
    case (JArray(x), JArray(y)) :: others =>
      x.size == y.size && same(x.iterator.zip(y.iterator) ++: others)
    case (x, y) :: others => x == y && same(others)
    }
    same(List(a -> b))
  }

  private def wrongValue(actual: String, expected: String): Option[FixtureFailure] =
    Some(FixtureFailure(FailureKind.WrongValue, s"expected\n$expected\nbut got\n$actual"))

}
