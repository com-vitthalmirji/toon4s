package io.toonformat.toon4s

import scala.collection.immutable.VectorMap

import io.toonformat.toon4s.JsonValue._
import munit.ScalaCheckSuite
import org.scalacheck.{Gen, Shrink, Test}
import org.scalacheck.Prop._

/**
 * Property-based tests for TOON encoding/decoding using ScalaCheck.
 *
 * Tests universal properties that should hold for all valid inputs, catching edge cases that
 * example-based tests miss.
 */
class PropertyTests extends ScalaCheckSuite {

  // ===== Generators =====

  /**
   * Characters with a meaning in TOON, or that a decoder could trim or drop. Keys and strings both
   * draw from this list. Each entry is well-formed text, so that joined entries are too.
   */
  private val specialCharacters: List[String] =
    Delimiter.values.map(_.char.toString) ++ List(
      ":",
      "#",
      "-",
      "\"",
      "\\",
      "[",
      "]",
      "{",
      "}",
      ".",
      " ",
      "\n",
      "\r",
      "\u0001", // control character without a short escape
      "\u00A0", // no-break space
      "\uFEFF", // byte order mark
      "\u0301", // combining mark
      "\u2028", // line separator
      "\uD83D\uDE00", // surrogate pair
    )

  /** The one special character that no TOON text can hold. */
  private val loneSurrogates: List[String] = List("\uD83D", "\uDE00")

  /** Strings that are another type without quotes. */
  private val literalLookalikes: List[String] =
    List("true", "false", "null", "123", "-1", "05", "1.5", "1e5")

  /**
   * Mostly plain text, so that ordinary shapes are still covered. The other strings are short,
   * because a rule is only tested by a string that no other rule puts in quotes.
   */
  val genText: Gen[String] = {
    val character = Gen.frequency(
      2 -> Gen.alphaNumChar.map(_.toString),
      1 -> Gen.oneOf(specialCharacters),
    )
    Gen.frequency(
      4 -> Gen.alphaNumStr,
      3 -> genList(0, 4, character).map(_.mkString),
      1 -> Gen.oneOf(literalLookalikes),
    )
  }

  /** The size is part of the generated value, so it differs from case to case. */
  private def genList[A](min: Int, max: Int, item: Gen[A]): Gen[List[A]] =
    Gen.choose(min, max).flatMap(Gen.listOfN(_, item))

  /** Generate valid primitive JsonValue instances. */
  val genPrimitive: Gen[JsonValue] = Gen.frequency(
    1 -> Gen.const(JNull),
    1 -> Gen.oneOf(true, false).map(JBool.apply),
    1 -> Gen.choose(-1000000.0, 1000000.0).map(d => JNumber(BigDecimal(d))),
    3 -> genText.map(JString.apply),
  )

  /** Generate small valid JsonValue instances (depth-limited to avoid stack overflow). */
  def genJsonValue(depth: Int = 3): Gen[JsonValue] = {
    if (depth <= 0) genPrimitive
    else
      Gen.frequency(
        5 -> genPrimitive,
        2 -> genArray(depth),
        2 -> genObject(depth),
        1 -> genTable,
      )
  }

  private def maxSize(depth: Int): Int = if (depth > 1) 5 else 10

  def genArray(depth: Int): Gen[JArray] =
    genList(0, maxSize(depth), genJsonValue(depth - 1)).map(items => JArray(items.toVector))

  def genObject(depth: Int): Gen[JObj] =
    genList(1, maxSize(depth), Gen.zip(genText, genJsonValue(depth - 1)))
      .map(fields => JObj(VectorMap.from(fields)))

  /** Rows with the same keys, which independent objects almost never have. */
  val genTable: Gen[JArray] = for {
    keys <- genList(1, 4, genText).map(_.distinct)
    rows <- genList(1, 4, Gen.listOfN(keys.size, genPrimitive))
  } yield JArray(rows.map(row => JObj(VectorMap.from(keys.zip(row)))).toVector)

  // ===== Shrinking =====

  /** Removes whole code points, because half a surrogate pair would fail for another reason. */
  implicit private val shrinkText: Shrink[String] = {
    val codePoints = Shrink.shrinkContainer[List, Int](identity, Shrink.shrinkAny, implicitly)
    Shrink.xmap[List[Int], String](
      _.map(codePoint => new String(Character.toChars(codePoint))).mkString,
      _.codePoints.toArray.toList,
    )(codePoints)
  }

  /** ScalaCheck can't shrink a JsonValue by itself. A part of the value is tried first. */
  implicit private lazy val shrinkJson: Shrink[JsonValue] = Shrink.withLazyList {
    case JString(text) => Shrink.shrink(text).to(LazyList).map(JString.apply)
    case JArray(items) => items.to(LazyList) ++ Shrink.shrink(items).map(JArray.apply)
    case JObj(fields)  =>
      fields.values.to(LazyList) ++
        Shrink.shrink(fields.toVector).filter(_.nonEmpty).map(f => JObj(VectorMap.from(f)))
    case _ => LazyList.empty
  }

  // ===== Properties =====

  property("encode always succeeds for valid JsonValue") {
    forAll(genJsonValue(3)) {
      json => Toon.encode(json).isRight
    }
  }

  property("a no-op replacer preserves encoded output") {
    forAll(genJsonValue(3)) {
      json =>
        val options =
          EncodeOptions(replacer = Some((_, value, _) => Some(EncodeReplacement.Json(value))))
        Toon.encode(json, options) == Toon.encode(json)
    }
  }

  private def assertRoundTrip(json: JsonValue, delimiter: Delimiter): Unit = {
    val toon = Toon.encode(json, EncodeOptions(delimiter = delimiter)).fold(throw _, identity)
    assertEquals(Toon.decode(toon), Right(json), s"For TOON:\n$toon")
  }

  property("decode of encode is the original value") {
    forAll(genJsonValue(3), Gen.oneOf(Delimiter.values))(assertRoundTrip)
  }

  // Large values rarely hold the one string that a rule is for, so each string is tested alone too
  property("decode of encode is the original string in every position") {
    forAll(genText, Gen.oneOf(Delimiter.values)) {
      (text, delimiter) =>
        val string = JString(text)
        val row = JObj(VectorMap(text -> string))
        val list = JArray(Vector(string, JArray(Vector.empty)))
        List(string, row, JArray(Vector(string)), list, JArray(Vector(row, row)))
          .foreach(assertRoundTrip(_, delimiter))
    }
  }

  property("a lone surrogate in a key or a string is an encode error") {
    forAll(genText, Gen.oneOf(loneSurrogates), genText) {
      (before, surrogate, after) =>
        val text = before + surrogate + after
        assert(Toon.encode(JObj(VectorMap("text" -> JString(text)))).isLeft)
        assert(Toon.encode(JObj(VectorMap(text -> JNull))).isLeft)
    }
  }

  property("numbers preserve precision") {
    forAll(Gen.choose(-1e10, 1e10).map(BigDecimal.apply)) {
      num =>
        val json = JObj(VectorMap("num" -> JNumber(num)))
        val encoded = Toon.encode(json)
        encoded match {
        case Right(toon) =>
          val decoded = Toon.decode(toon)
          decoded match {
          case Right(JObj(fields)) =>
            // Navigate to find the number
            fields.values.headOption match {
            case Some(inner) =>
              extractNumber(inner) match {
              case Some(result) => result.compare(num) == 0
              case None         => fail(s"Could not extract number from $inner")
              }
            case None => fail("No fields in decoded object")
            }
          case Right(other) =>
            fail(s"Expected JObj, got $other")
          case Left(err) =>
            fail(s"Decode failed: ${err.message}")
          }
        case Left(err) =>
          fail(s"Encode failed: ${err.message}")
        }
    }
  }

  private def extractNumber(json: JsonValue): Option[BigDecimal] = json match {
  case JNumber(n)                       => Some(n)
  case JObj(fields) if fields.size == 1 => fields.values.headOption.flatMap(extractNumber)
  case _                                => None
  }

  property("booleans roundtrip correctly") {
    forAll(Gen.oneOf(true, false)) {
      bool =>
        val json = JObj(VectorMap("flag" -> JBool(bool)))
        val encoded = Toon.encode(json)
        encoded match {
        case Right(toon) =>
          val decoded = Toon.decode(toon)
          decoded.isRight
        case Left(err) =>
          fail(s"Encode failed: ${err.message}")
        }
    }
  }

  property("arrays with uniform primitives encode successfully") {
    forAll(Gen.nonEmptyListOf(Gen.choose(1, 100)).suchThat(_.size <= 50)) {
      nums =>
        val json = JArray(
          nums
            .map(n => JNumber(BigDecimal(n)))
            .toVector
        )
        val encoded = Toon.encode(json)
        encoded match {
        case Right(toon) =>
          // Should decode successfully
          Toon.decode(toon).isRight
        case Left(_) => false
        }
    }
  }

  property("objects with simple fields encode successfully") {
    forAll(Gen.choose(1, 5)) {
      numKeys =>
        val keys = (1 to numKeys)
          .map(i => s"key$i")
          .toList
        val json = JObj(
          VectorMap.from(
            keys.map(k => k -> JString(k))
          )
        )
        val encoded = Toon.encode(json)
        encoded match {
        case Right(toon) =>
          Toon.decode(toon).isRight
        case Left(_) => false
        }
    }
  }

  property("delimiter options work with all delimiters") {
    forAll(genPrimitive, Gen.oneOf(Delimiter.Comma, Delimiter.Tab, Delimiter.Pipe)) {
      (json, delim) =>
        val options = EncodeOptions(delimiter = delim)
        val encoded = Toon.encode(json, options)
        encoded match {
        case Right(toon) =>
          val decoded = Toon.decode(toon, DecodeOptions())
          decoded.isRight
        case Left(_) => false
        }
    }
  }

  property("lenient mode accepts more inputs than strict") {
    // Blank line in array - should fail in strict, succeed in lenient
    val toon = """arr[2]:
                 |  - item1
                 |
                 |  - item2""".stripMargin
    val strict = Toon.decode(toon, DecodeOptions(strictness = Strictness.Strict))
    val lenient = Toon.decode(toon, DecodeOptions(strictness = Strictness.Lenient))
    strict.isLeft && lenient.isRight
  }

  property("malformed TOON with invalid escape fails") {
    // Invalid escape sequence
    val malformed = """text: "\x""""
    Toon.decode(malformed).isLeft
  }

  property("malformed TOON with unterminated string fails") {
    // Unterminated string
    val malformed = """text: "unterminated"""
    Toon.decode(malformed).isLeft
  }

  property("malformed TOON with array length mismatch fails in strict mode") {
    // Array declares 5 items but provides 3
    val malformed = "arr[5]: 1,2,3"
    Toon.decode(malformed, DecodeOptions(strictness = Strictness.Strict)).isLeft
  }

  // ===== Configuration =====

  // A broken quoting rule can take several hundred cases to show
  override def scalaCheckTestParameters: Test.Parameters =
    super.scalaCheckTestParameters
      .withMinSuccessfulTests(1000) // 1000 successful tests per property
      .withMaxDiscardRatio(20) // Allow more discards for filtered generators

}
