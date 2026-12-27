package io.toonformat.toon4s

import java.io.StringWriter

import scala.annotation.nowarn

import io.toonformat.toon4s.error.DecodeError
import munit.FunSuite

object JToon4sSpec {

  def toEither[E, T](result: ToonResult[E, T]): Either[E, T] =
    result.fold[Either[E, T]](value => Right(value), error => Left(error))

}

class JToon4sSpec extends FunSuite {

  import JToon4sSpec.toEither

  test("fold calls only the function for the case that happened") {
    def describe(result: ToonResult[String, Int]): String =
      result.fold[String](value => s"value $value", error => s"error $error")

    assertEquals(describe(ToonResult.success(1)), "value 1")
    assertEquals(describe(ToonResult.failure("no")), "error no")
  }

  // Void has no other value than null
  test("fold treats a success without a value as a success") {
    val written = JToon4s.encodeTo(Map("n" -> 42), new StringWriter())
    assertEquals(written.fold[String](_ => "written", _.getMessage), "written")
  }

  // They go in 1.0.0 (#235)
  @nowarn("cat=deprecation")
  private def getters[E, T](result: ToonResult[E, T]): (T, E) = (result.getValue, result.getError)

  test("the deprecated getters still return null for the other case") {
    val error = DecodeError.Syntax("wrong", None)
    assertEquals(getters(ToonResult.success[DecodeError, String]("text")), ("text", null))
    assertEquals(getters(ToonResult.failure[DecodeError, String](error)), (null, error))
  }

  test("JToon4s.encode/decode roundtrip") {
    val data = Map("tags" -> List("jazz", "chill", "lofi"))
    val dec = toEither(JToon4s.encode(data, EncodeOptions()))
      .flatMap(toon => toEither(JToon4s.decode(toon, DecodeOptions())))
    assert(dec.isRight, dec.toString)
  }

  test("JToon4s.encodeTo streams to Writer") {
    val data = Map("n" -> 42)
    val sw = new StringWriter()
    val res = JToon4s.encodeTo(data, sw, EncodeOptions())
    assert(res.isSuccess)
    val s = sw.toString
    assert(s.contains("n: 42"))
  }

}
