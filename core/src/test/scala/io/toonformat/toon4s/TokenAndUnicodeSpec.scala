package io.toonformat.toon4s

import java.io.{StringReader, StringWriter}

import scala.collection.immutable.VectorMap

import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.error.{DecodeError, EncodeError}
import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop._

/**
 * Whitespace, quoting and Unicode (spec §3, §7 and §12), as far as the spec fixtures do not cover
 * them: every position a token can have, generated text, unpaired surrogates and the Writer path.
 */
class TokenAndUnicodeSpec extends ScalaCheckSuite {

  private val strict = DecodeOptions()

  private val bothModes = List(strict, DecodeOptions(strictness = Strictness.Lenient))

  private val delimiters = List(Delimiter.Comma, Delimiter.Tab, Delimiter.Pipe)

  private def obj(fields: (String, JsonValue)*): JObj = JObj(VectorMap(fields: _*))

  private def text(values: String*): JArray = JArray(values.map(JString(_)).toVector)

  /** Decodes from a String and from a Reader, which must agree. */
  private def decode(input: String, options: DecodeOptions): Either[DecodeError, JsonValue] = {
    val result = Toon.decode(input, options)
    assertEquals(Toon.decodeFrom(new StringReader(input), options), result)
    result
  }

  /** Encodes to a String and to a Writer, which must agree. */
  private def encode(value: JsonValue, options: EncodeOptions): Either[EncodeError, String] = {
    val result = Toon.encode(value, options)
    val out = new StringWriter
    assertEquals(Toon.encodeTo(value, out, options).map(_ => out.toString), result)
    result
  }

  /** `s` at every place of a document where a string or a key can be. */
  private def everywhere(s: String): List[JsonValue] = List(
    JString(s),
    obj(s -> JNumber(1)),
    obj(s -> text(s, "x", s), "k" -> JString(s)),
    JArray(Vector(obj(s -> JString(s), "k" -> JNumber(1)), obj(s -> JNull, "k" -> JString(s)))),
    JArray(Vector(JString(s), obj(s -> obj(s -> JString(s))), text(s))),
  )

  /** Encodes the result again, because only the text shows the order of the fields. */
  private def assertRoundTrip(value: JsonValue): Unit =
    for {
      delimiter <- delimiters
      encodeOptions = EncodeOptions(delimiter = delimiter)
      toon = encode(value, encodeOptions)
        .fold(err => fail(s"encode failed for $value: ${err.message}"), identity)
      options <- bothModes
    } {
      val decoded = decode(toon, options)
      assertEquals(decoded, Right(value), toon)
      assertEquals(decoded.flatMap(Toon.encode(_, encodeOptions)), Right(toon))
    }

  // Whitespace

  private val notASpace = List("\t", "\u00a0", "\u2003", "\u3000", "\u0085", "\u000b", "\ufeff")

  test("only spaces around a token are dropped") {
    bothModes.foreach { options =>
      notASpace.foreach { ws =>
        val token = s"${ws}v$ws"
        assertEquals(decode(s"k:   $token  ", options), Right(obj("k" -> JString(token))))
        assertEquals(decode(s"a[2]:  $token , x ", options), Right(obj("a" -> text(token, "x"))))
        assertEquals(
          decode(s"a[2]:\n  -  $token  \n  - x", options),
          Right(obj("a" -> text(token, "x"))),
        )
        assertEquals(
          decode(s"t[1]{a,b}:\n  x , $token ", options),
          Right(obj("t" -> JArray(Vector(obj("a" -> JString("x"), "b" -> JString(token)))))),
        )
        assertEquals(decode(s"k$ws : 1", options), Right(obj(s"k$ws" -> JNumber(1))))
      }
    }
  }

  test("a tab after a number or a literal makes it a string") {
    val expected = obj("a" -> JString("1\t"), "b" -> JString("true\t"), "c" -> JString("\t"))
    bothModes.foreach(o => assertEquals(decode("a: 1\t\nb: true\t\nc: \t", o), Right(expected)))
  }

  test("nothing but spaces may follow a closing quote") {
    val quoted = obj("a b" -> JString("x"))
    bothModes.foreach { options =>
      assertEquals(decode("\"a b\"  :  \"x\"  ", options), Right(quoted))
      List("\"a\"\t: 1", "\"a\"b: 1", "k: \"a\"\t", "k: \"a\"\u00a0", "a[1]: \"a\"b")
        .foreach(input => assert(decode(input, options).isLeft, input))
    }
  }

  test("a line ends at LF, and only one CR before it is dropped") {
    bothModes.foreach { options =>
      assertEquals(
        decode("a: x\r\nb: y\r\r\nc: 1\r2\r\n\r\nd: z  \r\n", options),
        Right(
          obj(
            "a" -> JString("x"),
            "b" -> JString("y\r"),
            "c" -> JString("1\r2"),
            "d" -> JString("z"),
          )
        ),
      )
    }
  }

  property("a Reader gives the same lines, however few characters it returns at once") {
    val line = Gen.oneOf(
      Gen.const(""),
      Gen.const("a: \ud83d\ude00\r"),
      Gen.choose(0, 20000).map("b: " + "x" * _),
    )
    forAll(Gen.listOf(line).map(_.mkString("\n")), Gen.oneOf(1, 7, 8192, 100000)) {
      (input, size) =>
        val reader = new StringReader(input) {
          override def read(buffer: Array[Char], offset: Int, length: Int): Int =
            super.read(buffer, offset, length.min(size))
        }
        val options = DecodeOptions(strictness = Strictness.Lenient)
        assertEquals(Toon.decodeFrom(reader, options), Toon.decode(input, options))
    }
  }

  // Byte-order mark

  test("one byte-order mark is dropped, whatever the document starts with") {
    bothModes.foreach { options =>
      List("a: 1", "[2]: 1,2", "[1]{a}:\n  1", "\"a\": 1", "x", "", "\n\na: 1").foreach { input =>
        assertEquals(decode(s"\ufeff$input", options), decode(input, options), input)
      }
      assertEquals(decode("\ufeff\ufeff", options), Right(JString("\ufeff")))
    }
  }

  test("the column of an error does not count the byte-order mark") {
    val location = decode("\ufeff\ta: 1", strict).left.toOption.flatMap(_.location)
    assertEquals(location.map(l => (l.line, l.column)), Some((1, 1)))
  }

  test("only a root string that starts with U+FEFF needs quotes for it") {
    assertEquals(encode(JString("\ufeffa"), EncodeOptions()), Right("\"\ufeffa\""))
    assertEquals(encode(obj("k" -> JString("\ufeffa")), EncodeOptions()), Right("k: \ufeffa"))
  }

  // Quoting

  test("control characters are escaped, all other characters are written as they are") {
    ('\u0000' to '\u00ff').foreach { c =>
      val escaped = c match {
      case '\n'         => "\\n"
      case '\r'         => "\\r"
      case '\t'         => "\\t"
      case '"'          => "\\\""
      case '\\'         => "\\\\"
      case _ if c < ' ' => "\\u%04x".format(c.toInt)
      case _            => c.toString
      }
      // The colon forces quotes
      assertEquals(encode(JString(s":$c"), EncodeOptions()), Right("\":" + escaped + "\""))
    }
  }

  test("a string that looks like a number stays a string") {
    val numeric = List("+1", "-1", "+0.5", "007", "+1e5", "1E+5", "1.5e-3", "-0", "+00.10E07")
    val other =
      List("+", "+-1", "1.", ".5", "+.5", "1e", "1e+", "1.e5", "1.2.3", "0x1F", "1_000", "٣")
    numeric.foreach(s => assertEquals(encode(JString(s), EncodeOptions()), Right("\"" + s + "\"")))
    other.foreach(s => assertEquals(encode(JString(s), EncodeOptions()), Right(s)))
    (numeric ++ other).foreach(s => everywhere(s).foreach(assertRoundTrip))
  }

  // Unicode

  test("every character of the basic plane survives at both ends of a string") {
    val characters = ('\u0000' to '\uffff').filterNot(Character.isSurrogate)
    val values = JArray(characters.map(c => JString(s"${c}x$c")).toVector)
    val keys = JObj(characters.map(c => s"${c}x$c" -> JNumber(1)).to(VectorMap))
    List(values, keys).foreach { value =>
      assertEquals(encode(value, EncodeOptions()).flatMap(decode(_, strict)), Right(value))
    }
  }

  private val scalarValue: Gen[String] = Gen.frequency(
    4 -> Gen.oneOf((" \t\r\n\"\\:,|-+[]{}01e." ++ notASpace.mkString).map(_.toString)),
    2 -> Gen.oneOf("null", "true", "a", "z", "\u0301"),
    2 -> Gen.choose(0, 0xD7FF).map(cp => new String(Character.toChars(cp))),
    1 -> Gen.choose(0xE000, 0xFFFF).map(cp => new String(Character.toChars(cp))),
    2 -> Gen.choose(0x10000, 0x10FFFF).map(cp => new String(Character.toChars(cp))),
  )

  private val scalarValues: Gen[String] = Gen.listOf(scalarValue).map(_.mkString)

  property("any text survives as a key and as a value") {
    forAll(scalarValues)(s => everywhere(s).foreach(assertRoundTrip))
  }

  private val high = "\ud83d"

  private val low = "\ude00"

  private val unpaired = List(high, low, s"$low$high", s"$high$high$low", s"$high$low$low")

  test("an unpaired surrogate cannot be encoded, neither in a key nor in a value") {
    unpaired.flatMap(s => List(s, s"a$s", s"$s b", s": $s")).flatMap(everywhere).foreach { value =>
      delimiters.foreach { delimiter =>
        encode(value, EncodeOptions(delimiter = delimiter)) match {
        case Left(EncodeError.Normalization(message)) =>
          assert(message.contains("unpaired surrogate U+D"), message)
        case other => fail(s"unexpected $other")
        }
      }
    }
  }

  test("an unpaired surrogate in a document is an error with its position") {
    bothModes.foreach { options =>
      unpaired.foreach { s =>
        List(s"a: 1\nk: $s", s"a: 1\n$s: 1", s"a: 1\nk[1]: \"$s\"").foreach { input =>
          val location = decode(input, options).left.toOption.flatMap(_.location)
          assertEquals(location.map(_.line), Some(2), input)
        }
      }
      val location = decode(s"k: a$high", options).left.toOption.flatMap(_.location)
      assertEquals(location.map(_.column), Some(5))
      assertEquals(decode(s"k: $high$low", options), Right(obj("k" -> JString(s"$high$low"))))
    }
  }

  test("an escaped surrogate is an error, also as a pair") {
    bothModes.foreach { options =>
      List("\\ud83d", "\\ude00", "\\ud83d\\ude00", "\\uD83D\\uDE00").foreach { escape =>
        assert(decode("k: \"" + escape + "\"", options).isLeft, escape)
        assert(decode("\"" + escape + "\": 1", options).isLeft, escape)
      }
    }
  }

}
