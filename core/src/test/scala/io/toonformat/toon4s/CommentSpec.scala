package io.toonformat.toon4s

import java.io.{StringReader, StringWriter}

import scala.collection.immutable.VectorMap

import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.decode.Streaming
import io.toonformat.toon4s.error.DecodeError
import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop._

/** Comment lines (spec §5.1) in generated documents, and the quotes that keep `#` strings data. */
class CommentSpec extends ScalaCheckSuite {

  private val strict = DecodeOptions()

  private val lenient = DecodeOptions(strictness = Strictness.Lenient)

  private val bothModes = List(strict, lenient)

  private def obj(fields: (String, JsonValue)*): JObj = JObj(VectorMap(fields: _*))

  /** Decodes from a String and from a Reader, which must agree. */
  private def decode(input: String, options: DecodeOptions): Either[DecodeError, JsonValue] = {
    val result = Toon.decode(input, options)
    assertEquals(Toon.decodeFrom(new StringReader(input), options), result)
    result
  }

  /** Everything the streaming helper reports. */
  private def stream(input: String): (Vector[String], Boolean) = {
    val rows = Vector.newBuilder[String]
    val end = Streaming.foreachTabular(new StringReader(input), strict) {
      (key, fields, values) => rows += s"$key $fields $values"
    }
    (rows.result(), end.isRight)
  }

  private val text: Gen[String] = Gen.oneOf("#", "#a", "# b: 1", "a#", " #", "x", "1", "-", "")

  private val scalar: Gen[JsonValue] =
    Gen.oneOf(text.map(JString(_)), Gen.chooseNum(-9, 9).map(n => JNumber(n)), Gen.const(JNull))

  private def value(depth: Int): Gen[JsonValue] =
    if (depth == 0) scalar
    else
      Gen.oneOf(
        scalar,
        Gen.listOf(value(depth - 1)).map(items => JArray(items.toVector)),
        Gen.listOf(Gen.zip(text, value(depth - 1))).map(fields => JObj(fields.to(VectorMap))),
        Gen
          .listOf(Gen.zip(scalar, scalar))
          .map(rows => JArray(rows.map { case (x, y) => obj("#x" -> x, "y" -> y) }.toVector)),
      )

  private val document: Gen[JsonValue] = Gen.resize(8, value(3))

  private val comment: Gen[String] = for {
    indentation <- Gen.chooseNum(0, 9)
    note <- Gen.oneOf("", " note", "\"open", " a: 1", "[2]: 1", "- x", "\t", "\\q", "\ud83d", "\r")
  } yield " " * indentation + "#" + note

  /** Puts each comment before the line with that number, or after the last one. */
  private def insert(toon: String, comments: List[(Int, String)]): String = {
    val lines = toon.split("\n", -1).toVector
    val before = comments.map { case (at, c) => (at % (lines.size + 1), c) }.groupMap(_._1)(_._2)
    (0 to lines.size)
      .flatMap(i => before.getOrElse(i, Nil) ++ lines.lift(i))
      .mkString("\n")
  }

  private val comments: Gen[List[(Int, String)]] =
    Gen.nonEmptyListOf(Gen.zip(Gen.chooseNum(0, 1000), comment))

  property("comments change nothing, wherever they are and whatever they say") {
    forAll(document, comments) {
      (value, notes) =>
        val toon = Toon.encodeUnsafe(value)
        val commented = insert(toon, notes)
        bothModes.foreach { options =>
          val decoded = decode(commented, options)
          assertEquals(decoded, Right(value), commented)
          // Only the text shows the order of the fields
          assertEquals(decoded.map(Toon.encodeUnsafe(_)), Right(toon))
        }
        assertEquals(stream(commented), stream(toon), commented)
    }
  }

  property("a broken document has the same error with and without comments, at the same text") {
    def problem(input: String, options: DecodeOptions) = {
      val lines = input.split("\n", -1)
      decode(input, options).left.map {
        e => (e.message, e.location.map(l => (l.column, lines(l.line - 1))))
      }
    }
    forAll(document, comments, Gen.chooseNum(0, 1000), Gen.oneOf("  ", "\t", " ")) {
      (value, notes, at, shift) =>
        val lines = Toon.encodeUnsafe(value).split("\n", -1).toVector
        val i = at % lines.size
        val broken = List(lines.patch(i, Nil, 1), lines.updated(i, shift + lines(i)))
          .map(_.mkString("\n"))
        for {
          toon <- broken
          options <- bothModes
        } assertEquals(problem(insert(toon, notes), options), problem(toon, options), toon)
    }
  }

  test("errors count comment lines") {
    bothModes.foreach { options =>
      val result = decode("# one\na: 1\n  # two\n    b: 2", options)
      assertEquals(result.left.toOption.flatMap(_.location).map(_.line), Some(4))
    }
  }

  test("a comment is a full line: `#` after a tab or after other text is content") {
    assertEquals(
      decode("t[2]{x}:\n  1\n\t#x", lenient),
      Right(obj("t" -> JArray(Vector(obj("x" -> JNumber(1)), obj("x" -> JString("#x")))))),
    )
    bothModes.foreach { options =>
      assertEquals(decode("a: 1 # x", options), Right(obj("a" -> JString("1 # x"))))
      assertEquals(decode("a: #x", options), Right(obj("a" -> JString("#x"))))
      assertEquals(decode("[1]:\n  - #x", options), Right(JArray(Vector(JString("#x")))))
    }
  }

  test("comments after a byte-order mark and with CRLF") {
    bothModes.foreach { options =>
      assertEquals(decode("\ufeff# x\r\n#\r\na: 1\r\n", options), Right(obj("a" -> JNumber(1))))
      assertEquals(decode("\ufeff  # x", options), Right(obj()))
    }
  }

  property("encoded text has no comment lines, for any delimiter") {
    forAll(document, Gen.oneOf[Delimiter](Delimiter.Comma, Delimiter.Tab, Delimiter.Pipe)) {
      (value, delimiter) =>
        val options = EncodeOptions(delimiter = delimiter)
        val toon = Toon.encodeUnsafe(value, options)
        assert(!toon.linesIterator.exists(_.trim.startsWith("#")), toon)
        bothModes.foreach(o => assertEquals(decode(toon, o), Right(value), toon))
        val out = new StringWriter
        assertEquals(Toon.encodeTo(value, out, options).map(_ => out.toString), Right(toon))
    }
  }

  test("text from before comments: strict mode notices a lost row, lenient mode skips it") {
    val old = "t[2]{x,y}:\n  #a,1\n  b,2"
    assert(decode(old, strict).isLeft)
    assertEquals(
      decode(old, lenient),
      Right(obj("t" -> JArray(Vector(obj("x" -> JString("b"), "y" -> JNumber(2)))))),
    )
    bothModes.foreach(options => assertEquals(decode("#a", options), Right(obj())))
  }

}
