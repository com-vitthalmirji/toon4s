package io.toonformat.toon4s

import java.io.{IOException, Reader, StringReader}

import scala.annotation.nowarn
import scala.util.Try

import io.toonformat.toon4s.decode.{ImmutableDecoders, Parser, Streaming}
import io.toonformat.toon4s.decode.context.{ContextAwareParsers, ParseContext}
import io.toonformat.toon4s.decode.validation.{
  LenientValidationPolicy,
  StrictValidationPolicy,
  ValidationPolicy,
}
import io.toonformat.toon4s.error.{DecodeError, ErrorLocation}
import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

/** Every error in a document has the line and the column where it is. */
class ErrorPositionSpec extends ScalaCheckSuite {

  private val lenient = DecodeOptions(strictness = Strictness.Lenient)

  private def check(name: String, options: DecodeOptions = DecodeOptions())(
      cases: (String, String)*
  ): Unit = test(name) {
    cases.foreach {
      case (toon, expected) =>
        assertEquals(Toon.decode(toon, options).left.map(_.getMessage), Left(expected), toon)
    }
  }

  check("an escape is found deep in the document")(
    """k: "a\qb"""" -> "1:6: Invalid escape sequence",
    """"a\qb": 1""" -> "1:3: Invalid escape sequence",
    """a[3]: 1, "x\q", 3""" -> "1:12: Invalid escape sequence",
    "\ufeffk: \"\\q\"\r\n" -> "1:5: Invalid escape sequence",
    """users[2]{id,name}:
      |  1,"Ada"
      |  2,"a\qb"""".stripMargin -> "3:7: Invalid escape sequence",
    "items[1]:\n  - name: x\n    note: \"\\u12\"" ->
      "3:12: Invalid \\u escape: fewer than 4 hex digits before end of string",
    "items[1]:\n  - name: \"\\q\"" -> "2:12: Invalid escape sequence",
    """u[1]{a,"b\q"}:
      |  1,2""".stripMargin -> "1:10: Invalid escape sequence",
  )

  check("a string or a key that ends too early or too late")(
    "k: \"a\"b" -> "1:7: Unterminated or trailing content after string literal",
    "[1]:\n  -   \"a" -> "2:9: Unterminated or trailing content after string literal",
    "\"ab: 1\nb: 2" -> "1:7: Unterminated quoted key",
    "a: 1\nbcd" -> "2:4: Missing colon after key",
    "a: 1\n\"b\" c: 2" -> "2:5: Missing colon after key",
  )

  check("an array header")(
    "a[1: 2" -> "1:2: The bracket segment is not closed",
    "a[x]: 1" -> "1:3: Invalid array length",
    "a[02]: 1,2" -> "1:3: Array length with leading zeros is not allowed",
    "a [1]: 1" -> "1:2: Whitespace between a key and its bracket segment is not allowed",
    "a[1] : 1" -> "1:5: Whitespace after the bracket segment is not allowed",
    "a[1]x: 1" ->
      "1:5: Content between bracket segment and colon is not allowed in strict mode",
    "a[1]{id}: 5" ->
      "1:11: A header with a field list cannot have values on the same line",
    "a[1]{id,id}:" -> "1:9: Duplicate field name 'id' in the field list",
    "a[1]{id,}:" -> "1:9: A field list needs a name in every place",
    "a[1]{{x}}:" -> "1:6: Field group must have a field name before '{'",
    "a[1]{id|x}:" ->
      "1:8: Delimiter mismatch: bracket and field-list segments must use the same delimiter",
    "a[1]{id {x}}:" ->
      "1:8: Whitespace between a field name and its nested field group is not allowed",
    "a[1]{g{x}y}:" -> "1:10: Unexpected character after nested field group 'g'",
    "a[1]{id: 1" -> "1:11: The field list is not closed",
    "a[1]{id}x:" -> "1:9: Expected a colon after the field list",
  )

  // What is missing would be at the next line, or after the last one
  check("an array with too few items, too many items or a blank line")(
    "a[3]: 1,2" -> "1:7: Expected 3 inline array items, but got 2",
    "l[1]:\n  - [2]: 1" -> "2:10: Expected 2 inline array items, but got 1",
    "u[2]{id}:\n  1" -> "2:4: Expected 2 tabular rows, but got 1",
    "u[2]{id}:\n  1\nb: 2" -> "3:1: Expected 2 tabular rows, but got 1",
    "u[1]{id}:\n  1\n  2" -> "3:3: Expected 1 tabular rows, but found more",
    "u[2]{id}:\n  1\n\n  2" -> "3:1: Blank lines inside tabular array are not allowed",
    "u[2]{id,name}:\n  1,a\n  2" -> "3:3: Expected 2 tabular row values, but got 1",
    "l[2]:\n  - 1" -> "2:6: Expected 2 list array items, but got 1",
    "l[1]:\n  - 1\n  - 2" -> "3:3: Expected 1 list array items, but found more",
    "l[2]:\n  - 1\n\n\n  - 2" -> "3:1: Blank lines inside list array are not allowed",
    "l[1]:\n  x" -> "2:3: Expected a list item",
  )

  check("the structure of the document")(
    "  a: 1" -> "1:3: The first line must not be indented",
    "[1]: 1\nb: 2" -> "2:1: Unexpected content after the root value",
    "a: 1\na: 2" -> "2:1: Duplicate key at the same depth",
    "a:\n   b: 1" -> "2:4: Indentation must be exact multiple of 2, but found 3 spaces",
  )

  check(
    "a limit",
    DecodeOptions(maxDepth = Some(1), maxArrayLength = Some(2), maxStringLength = Some(2)),
  )(
    "a:\n  b:\n    c: 1" -> "3:5: Exceeded maximum nesting depth of 1",
    "a[3]: 1,2,3" -> "1:1: Exceeded maximum array length of 2",
    "k: abc" -> "1:4: Exceeded maximum string length of 2",
  )

  check("a limit in lenient mode", lenient.copy(maxArrayLength = Some(2)))(
    "a[9]: 1, 2, 3" -> "1:13: Exceeded maximum array length of 2",
    "u[9]{id}:\n  1\n  2\n  3" -> "4:3: Exceeded maximum array length of 2",
  )

  private val documents: Gen[String] = {
    val value = Gen.oneOf("1", "x y", "\"a\\nb\"", "\"\\u0041\"", "true", "[]", "")
    val table = Gen.choose(1, 3).flatMap(n =>
      Gen
        .listOfN(n, Gen.zip(value, value))
        .map(_.map { case (a, b) => s"  $a,$b" }.mkString(s"t[$n]{id,\"n\\\"\"}:\n", "\n", "\n"))
    )
    val list = value.map(v => s"l[2]:\n  - a: $v\n    b[2]: 1,$v\n  - $v\n")
    val fields =
      Gen.zip(value, value, value).map { case (a, b, c) => s"k: $a\no:\n  \"q r\": $b\n  z: $c\n" }
    // The number in front keeps the keys apart, or most errors would be a duplicate key
    Gen
      .listOf(Gen.oneOf(table, list, fields))
      .map(_.zipWithIndex.map {
        case (part, i) => part.replaceAll("(?m)^(?=\\w)", s"p$i")
      }.mkString)
  }

  // One character is lost, added or replaced, or the text ends too early
  private val broken: Gen[String] = for {
    text <- documents
    at <- Gen.choose(0, text.length)
    added <- Gen.oneOf(Gen.const(""), Gen.oneOf("\"\\:[]{},|#- \t\n\ud800x9".toSeq).map(_.toString))
    skipped <- Gen.oneOf(0, 0, 1, text.length)
  } yield text.take(at) + added + text.drop(at + skipped)

  private def inside(text: String, error: DecodeError): Boolean = {
    val lines = text.split("\n", -1)
    error.location.exists(at =>
      at.line >= 1 && at.line <= lines.length &&
        at.column >= 1 && at.column <= lines(at.line - 1).length + 1
    )
  }

  override def scalaCheckTestParameters =
    super.scalaCheckTestParameters.withMinSuccessfulTests(2000)

  property("an error of a broken document is at a place in it") {
    forAll(broken, Gen.oneOf(DecodeOptions(), lenient)) {
      (text, options) =>
        val stream = Streaming.foreachTabular(new StringReader(text), options)((_, _, _) => ())
        List(
          Toon.decode(text, options).left.toOption,
          Toon.decodeFrom(new StringReader(text), options).left.toOption,
          stream.left.toOption,
        ).flatten.foreach(error => assert(inside(text, error), s"$error for:\n$text"))
    }
  }

  test("an error has no location if it is not at a place in the text") {
    val expand = DecodeOptions(expandPaths = PathExpansion.Safe)
    val failing = new Reader {
      def read(buffer: Array[Char], offset: Int, length: Int): Int = throw new IOException("gone")
      def close(): Unit = ()
    }
    val errors = List(
      Toon.decode("a: 1\na.b: 2", expand),
      Toon.decodeFrom(failing),
      ToonTyped.decodeAs[Int]("one"),
    )
    assertEquals(errors.map(_.left.map(_.location)), List.fill(3)(Left(None)))
  }

  test("an error of the parser cannot be made without a location") {
    assertEquals(compileErrors("""DecodeError.Syntax("x", None)"""), "")
    assert(compileErrors("""DecodeError.Syntax("x")""").nonEmpty)
    assert(compileErrors("""DecodeError.Range("x")""").nonEmpty)
    assert(compileErrors("""DecodeError.InvalidHeader("x")""").nonEmpty)
  }

  test("a parser that is called with a text of its own counts from the start of it") {
    val error = intercept[DecodeError.Syntax](Parser.parseStringLiteral(" \"a\\q\""))
    assertEquals(error.location, Some(ErrorLocation(1, 4)))
  }

  test("a parser with a context counts from there") {
    implicit val ctx: ParseContext = ParseContext(7, 10, "")
    assertEquals(
      ContextAwareParsers.parseStringLiteralEither("\"a\\q\"").left.map(_.getMessage),
      Left("7:12: Invalid escape sequence"),
    )
    assertEquals(
      ContextAwareParsers.parseKeyTokenEither("a b", 0).left.map(_.getMessage),
      Left("7:4: Missing colon after key"),
    )
  }

  // #216 deprecates it
  @nowarn("cat=deprecation")
  private def decodeImmutable(toon: String): JsonValue =
    ImmutableDecoders.decode(toon, DecodeOptions())

  test("ImmutableDecoders has the location too") {
    List(
      "a[3]: 1, \"x\\q\", 3" -> "1:12: Invalid escape sequence",
      "u[1]{id}:\n  \"\\q\"" -> "2:4: Invalid escape sequence",
      "u[2]{id}:\n  1" -> "2:4: Expected 2 tabular rows, but got 1",
      "u[1]{id}:\n  1\n  2" -> "3:3: Expected 1 tabular rows, but found more",
    ).foreach {
      case (toon, expected) =>
        val error = intercept[DecodeError](decodeImmutable(toon))
        assertEquals(error.getMessage, expected, toon)
    }
  }

  // The published forms, until 1.0.0
  @nowarn("cat=deprecation")
  private def checksWithoutLocation(policy: ValidationPolicy): List[Either[Throwable, Unit]] =
    List(
      () => policy.validateArrayCount(3, 5, "items"),
      () => policy.validateNoExtraItems(hasExtra = true, 5, "items"),
      () => policy.validateNoBlankLines(hasBlankLines = true, "a list"),
      () => policy.validateDepth(4, Some(3)),
      () => policy.validateArrayLength(4, Some(3)),
      () => policy.validateStringLength(4, Some(3)),
    ).map(run => Try(run()).toEither)

  test("the checks of ValidationPolicy without a location fail as before") {
    val limits = List(
      Left(DecodeError.Range("Exceeded maximum nesting depth of 3", None)),
      Left(DecodeError.Range("Exceeded maximum array length of 3", None)),
      Left(DecodeError.Syntax("Exceeded maximum string length of 3", None)),
    )
    assertEquals(
      checksWithoutLocation(StrictValidationPolicy),
      List(
        Left(DecodeError.Range("Expected 5 items, but got 3", None)),
        Left(DecodeError.Range("Expected 5 items, but found more", None)),
        Left(DecodeError.Syntax("Blank lines inside a list are not allowed", None)),
      ) ++ limits,
    )
    assertEquals(checksWithoutLocation(LenientValidationPolicy), List.fill(3)(Right(())) ++ limits)
  }

}
