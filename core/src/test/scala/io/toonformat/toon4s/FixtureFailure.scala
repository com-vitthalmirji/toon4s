package io.toonformat.toon4s

import scala.util.{Failure, Success, Try}

import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.error.{DecodeError, EncodeError}

/** The way a fixture case fails, with the name it has in a pending list. */
sealed abstract class FailureKind(val label: String)

object FailureKind {

  case object WrongValue extends FailureKind("wrong value")

  /** An invalid document is accepted. */
  case object NoError extends FailureKind("no error")

  case object Rejected extends FailureKind("error")

  /** An exception, thrown or wrapped in `DecodeError.Unexpected`. */
  case object Crashed extends FailureKind("exception")

  private val byLabel = List(WrongValue, NoError, Rejected, Crashed).map(k => k.label -> k).toMap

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
  case (Failure(ex), _)                                => crashed(ex)
  case (Success(Left(err: DecodeError.Unexpected)), _) => crashed(err)
  case (Success(Left(_)), None)                        => None
  case (Success(Left(err)), Some(_))                   => rejected(err)
  case (Success(Right(actual)), None)                  =>
    Some(FixtureFailure(FailureKind.NoError, s"expected an error, but got $actual"))
  case (Success(Right(actual)), Some(value)) =>
    if (sameInOrder(actual, value)) None else wrongValue(actual, value)
  }

  def ofEncode(
      result: Try[Either[EncodeError, String]],
      expected: String,
  ): Option[FixtureFailure] = result match {
  case Failure(ex)                => crashed(ex)
  case Success(Left(err))         => rejected(err)
  case Success(Right(`expected`)) => None
  case Success(Right(actual))     => wrongValue(actual, expected)
  }

  /** `JObj` compares its fields as a map, but in TOON their order counts (4.4, section 2). */
  def sameInOrder(a: JsonValue, b: JsonValue): Boolean = (a, b) match {
  case (JObj(x), JObj(y)) =>
    x.toVector.corresponds(y.toVector) {
      case ((k1, v1), (k2, v2)) => k1 == k2 && sameInOrder(v1, v2)
    }
  case (JArray(x), JArray(y)) => x.corresponds(y)(sameInOrder)
  case _                      => a == b
  }

  private def wrongValue(actual: Any, expected: Any): Option[FixtureFailure] =
    Some(FixtureFailure(FailureKind.WrongValue, s"expected\n$expected\nbut got\n$actual"))

  private def rejected(err: Throwable): Option[FixtureFailure] =
    Some(FixtureFailure(FailureKind.Rejected, err.getMessage))

  private def crashed(err: Throwable): Option[FixtureFailure] =
    Some(FixtureFailure(FailureKind.Crashed, err.toString))

}
