package io.toonformat.toon4s.error

import java.io.{IOException, Reader, StringReader}
import java.time.{Instant, LocalDate, LocalDateTime, LocalTime, OffsetDateTime, ZonedDateTime}

import scala.collection.immutable.VectorMap

import io.toonformat.toon4s._
import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.codec.Decoder
import io.toonformat.toon4s.decode.Streaming
import io.toonformat.toon4s.json.{JsonParseException, SimpleJson}
import munit.FunSuite

/** A message says what is wrong with a value, not what the value is. */
class ErrorMessageSpec extends FunSuite {

  private def messageOf(result: Either[ToonError, Any]): String =
    result.fold(_.message, value => fail(s"expected an error, got $value"))

  test("decode does not quote the document") {
    val invalidEscape = "Invalid escape sequence"
    val hexDigits = "Invalid \\u escape: expected 4 hex digits"
    val surrogate = "Invalid \\u escape: lone surrogate is not permitted"
    List(
      "ada: 1\nada: 2" -> "Duplicate key at the same depth",
      "a[ada]: 1" -> "Invalid array length",
      "a[ada:1]: 1" -> "Invalid array length",
      "a[0042]: 1" -> "Array length with leading zeros is not allowed",
      "a[1]{group{x}?}:\n  1" -> "Unexpected character after nested field group 'group'",
      "a: \"\\q\"" -> invalidEscape,
      "\"\\q\": 1" -> invalidEscape,
      "a[2]: \"\\q\",2" -> invalidEscape,
      "a[1]{f}:\n  \"\\q\"" -> invalidEscape,
      "a: \"\\u12q4\"" -> hexDigits,
      "\"\\u12q4\": 1" -> hexDigits,
      "a: \"\\ud801\"" -> surrogate,
      "\"\\ud801\": 1" -> surrogate,
    ).foreach {
      case (text, message) =>
        assertEquals(messageOf(Toon.decode(text)), message, text)
        assertEquals(messageOf(Toon.decodeFrom(new StringReader(text))), message, text)
    }
  }

  test("a path conflict names the kinds and not the key") {
    val options = DecodeOptions(expandPaths = PathExpansion.Safe)
    List(
      "ada.x: 1\nada: 2" -> "Path expansion conflict (existing=object, incoming=number)",
      "ada: 2\nada.x: 1" -> "Path expansion conflict (existing=number, incoming=object)",
      "ada: a\nada.x.y: 1" -> "Path expansion conflict (existing=string, incoming=object)",
      "ada.x: 1\nada.x: true" -> "Duplicate key at the same depth",
      "ada.x: 1\nada:\n  x: true" -> "Path expansion conflict (existing=number, incoming=boolean)",
    ).foreach {
      case (text, message) => assertEquals(messageOf(Toon.decode(text, options)), message, text)
    }
  }

  test("the text of a failure from other code is not used") {
    val reader = new Reader {
      def read(buffer: Array[Char], offset: Int, length: Int): Int = throw new IOException("ada")
      def close(): Unit = ()
    }
    val value =
      new Object { override def toString: String = throw new IllegalStateException("ada") }
    val io = "unexpected java.io.IOException"
    val state = "unexpected java.lang.IllegalStateException"

    assertEquals(messageOf(Toon.decodeFrom(reader)), io)
    assertEquals(
      messageOf(Streaming.foreachTabular(reader)((_, _, _) => ())),
      s"Failed to parse streaming input: $io",
    )
    assertEquals(messageOf(Toon.encode(value)), state)
    assertEquals(messageOf(Toon.encodeTo(value, new java.io.StringWriter())), state)
  }

  test("invalid JSON text gives the position and not the text") {
    List(
      "ada" -> "Unexpected character at position 0",
      "{\"a\":\"\\q\"}" -> "Invalid escape sequence at position 6",
      "{\"a\":\"\\u12q4\"}" -> "Invalid unicode escape at position 6",
      "[1, 4e99999999999]" -> "Invalid number literal at position 4",
    ).foreach {
      case (json, message) =>
        val error = intercept[JsonParseException](SimpleJson.parse(json))
        assertEquals(error.getMessage, message, json)
    }
  }

  private val ada = JString("ada")

  test("a typed decoder names the kind that it found") {
    val values = List(
      ada -> "string",
      JNumber(1.5) -> "number",
      JBool(true) -> "boolean",
      JNull -> "null",
      JArray(Vector(ada)) -> "array",
      JObj(VectorMap("ada" -> ada)) -> "object",
    )
    def check(decoder: Decoder[_], expected: String, own: String*): Unit =
      values.filterNot(value => own.contains(value._2)).foreach {
        case (value, kind) =>
          assertEquals(messageOf(decoder(value)), s"Expected $expected, found $kind")
      }

    check(Decoder[String], "string", "string")
    check(Decoder[Boolean], "boolean", "boolean")
    check(Decoder[BigDecimal], "number", "number")
    check(Decoder[Double], "double", "number")
    check(Decoder[Int], "int", "number")
    check(Decoder[Long], "long", "number")
    check(Decoder[List[Int]], "array", "array")
    check(Decoder[Vector[Int]], "array", "array")
    check(Decoder[Map[String, Int]], "object", "object")
    check(Decoder[Instant], "string for Instant", "string")
    check(Decoder[LocalDate], "string for LocalDate", "string")
    check(Decoder[LocalDateTime], "string for LocalDateTime", "string")
    check(Decoder[OffsetDateTime], "string for OffsetDateTime", "string")
    check(Decoder[ZonedDateTime], "string for ZonedDateTime", "string")
    check(Decoder[LocalTime], "string for LocalTime", "string")
  }

  test("a typed decoder does not quote a value of the right kind that does not fit") {
    val number = "found a number with a fraction or out of range"
    val text = "found a string in another format"
    List[(Decoder[_], JsonValue, String)](
      (Decoder[Int], JNumber(1.5), s"Expected int, $number"),
      (Decoder[Int], JNumber(BigDecimal(Int.MaxValue) + 1), s"Expected int, $number"),
      (Decoder[Long], JNumber(BigDecimal(Long.MaxValue) + 1), s"Expected long, $number"),
      (Decoder[Instant], ada, s"Expected Instant (ISO-8601), $text"),
      (Decoder[LocalDate], ada, s"Expected LocalDate (YYYY-MM-DD), $text"),
      (Decoder[LocalDateTime], ada, s"Expected LocalDateTime (YYYY-MM-DDThh:mm:ss[.SSS]), $text"),
      (Decoder[OffsetDateTime], ada, s"Expected OffsetDateTime (ISO-8601), $text"),
      (Decoder[ZonedDateTime], ada, s"Expected ZonedDateTime (ISO-8601), $text"),
      (Decoder[LocalTime], ada, s"Expected LocalTime (hh:mm[:ss[.SSS]]), $text"),
    ).foreach {
      case (decoder, value, message) => assertEquals(messageOf(decoder(value)), message)
    }
  }

  test("a typed decoder says which item is wrong") {
    val items = JArray(Vector(JNumber(1), JNumber(2), ada, JNull))
    val expected = "Item 3: Expected int, found string"
    assertEquals(messageOf(Decoder[List[Int]].apply(items)), expected)
    assertEquals(messageOf(Decoder[Vector[Int]].apply(items)), expected)

    val entries = JObj(VectorMap("ada" -> JArray(Vector(JNumber(1))), "bob" -> items))
    assertEquals(messageOf(Decoder[Map[String, List[Int]]].apply(entries)), s"Entry 2: $expected")
  }

}
