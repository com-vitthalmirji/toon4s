package io.toonformat.toon4s.json

import scala.collection.immutable.VectorMap
import scala.util.{Failure, Success, Try}

import io.toonformat.toon4s.JsonValue._
import munit.FunSuite

/** What the parser accepts and rejects, by the JSON grammar (RFC 8259). */
class SimpleJsonSpec extends FunSuite {

  private def error(json: String): String = Try(SimpleJson.parse(json)) match {
  case Failure(JsonParseException(message)) => message
  case Failure(other) => fail(s"expected a JsonParseException for $json", other)
  case Success(value) => fail(s"expected $json to be rejected, got $value")
  }

  test("a number with a leading zero is rejected") {
    assertEquals(error("01"), "Number with a leading zero at position 0")
    assertEquals(error("-01"), "Number with a leading zero at position 0")
    assertEquals(error("""{"a": 007}"""), "Number with a leading zero at position 6")
    assertEquals(error("[1,02]"), "Number with a leading zero at position 3")
    List("00", "-00", "01.5", "00e1").foreach { json =>
      assertEquals(error(json), "Number with a leading zero at position 0", json)
    }
  }

  test("zero, fractions and exponents are still numbers") {
    val numbers = List(
      "0" -> "0",
      "-0" -> "0",
      "0.05" -> "0.05",
      "-0.5" -> "-0.5",
      "0e1" -> "0",
      "10" -> "10",
      "1e05" -> "100000",
      "1E+2" -> "100",
      "25e-01" -> "2.5",
      "1.0050" -> "1.0050",
    )
    numbers.foreach {
      case (json, value) => assertEquals(SimpleJson.parse(json), JNumber(BigDecimal(value)), json)
    }
  }

  test("digits outside ASCII are not JSON digits") {
    assertEquals(error("\u0661"), "Unexpected character '\u0661' at position 0")
    assertEquals(error("1\u0662"), "Unexpected trailing content at position 1")
    assertEquals(error("1.\u0663"), "Expected digit after decimal point at position 2")
    assertEquals(error("1e\u0664"), "Expected digit in exponent at position 2")
  }

  test("a raw control character in a string or a key is rejected") {
    assertEquals(
      error("\"a\nb\""),
      "Unescaped control character U+000A in string at position 2",
    )
    (0 until 0x20).foreach { c =>
      val message = error("\"" + c.toChar + "\"")
      assertEquals(message, f"Unescaped control character U+$c%04X in string at position 1")
    }
    assertEquals(
      error("{\"a\tb\":1}"),
      "Unescaped control character U+0009 in string at position 3",
    )
  }

  test("escaped controls, and characters from U+0020 up, are kept") {
    assertEquals(
      SimpleJson.parse("\"\\b\\f\\n\\r\\t\\u0000\\u001f\\u00E9\""),
      JString("\b\f\n\r\t\u0000\u001f\u00e9"),
    )
    assertEquals(SimpleJson.parse("\" \u007f\u0085\""), JString(" \u007f\u0085"))
  }

  test("a unicode escape needs four hex digits") {
    List("+123", "-123", " 123", "12g4", "\uff11234").foreach { hex =>
      assertEquals(error("\"\\u" + hex + "\""), s"Invalid unicode escape at position 1: \\u$hex")
    }
    assertEquals(error("\"\\u12\""), "Invalid unicode escape sequence")
  }

  test("only the four JSON white space characters may stand between tokens") {
    assertEquals(
      SimpleJson.parse(" \t\r\n{ \"a\" :\n1 }\t"),
      JObj(VectorMap("a" -> JNumber(1))),
    )
    assertEquals(error("\u000b1"), "Unexpected character '\u000b' at position 0")
    assertEquals(error("1\f"), "Unexpected trailing content at position 1")
    assertEquals(error("[1,\u20032]"), "Unexpected character '\u2003' at position 3")
  }

}
