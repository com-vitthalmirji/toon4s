package io.toonformat.toon4s

import scala.collection.immutable.VectorMap

import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.error.{DecodeError, ErrorLocation}
import munit.FunSuite

class DecodeSpec extends FunSuite {

  test("decode tabular array into objects") {
    val input =
      """users[2]{id,name}:
        |  1,Alice
        |  2,Bob
        |""".stripMargin

    val expected = JObj(
      VectorMap(
        "users" -> JArray(
          Vector(
            JObj(VectorMap("id" -> JNumber(BigDecimal(1)), "name" -> JString("Alice"))),
            JObj(VectorMap("id" -> JNumber(BigDecimal(2)), "name" -> JString("Bob"))),
          )
        )
      )
    )

    assertEquals(Toon.decode(input), Right(expected))
  }

  test("decode list array of objects") {
    val input =
      """items[2]:
        |  - id: 1
        |    name: First
        |  - id: 2
        |    name: Second
        |""".stripMargin

    val expected = JObj(
      VectorMap(
        "items" -> JArray(
          Vector(
            JObj(VectorMap("id" -> JNumber(BigDecimal(1)), "name" -> JString("First"))),
            JObj(VectorMap("id" -> JNumber(BigDecimal(2)), "name" -> JString("Second"))),
          )
        )
      )
    )

    assertEquals(Toon.decode(input), Right(expected))
  }

  test("decode list array of primitives") {
    val input =
      """tags[3]:
        |  - alpha
        |  - beta
        |  - gamma
        |""".stripMargin

    val expected = JObj(
      VectorMap(
        "tags" -> JArray(
          Vector(JString("alpha"), JString("beta"), JString("gamma"))
        )
      )
    )

    assertEquals(Toon.decode(input), Right(expected))
  }

  test("strict length validation for list arrays") {
    val input =
      """tags[1]:
        |  - alpha
        |  - beta
        |""".stripMargin

    val result = Toon.decode(input)
    assert(result.isLeft)
    assert(result.left.exists(_.isInstanceOf[DecodeError.Range]))
  }

  test("blank lines inside tabular array rejected in strict mode") {
    val input =
      """users[2]{id,name}:
        |  1,Alice
        |
        |  2,Bob
        |""".stripMargin

    val result = Toon.decode(input)
    assert(result.isLeft)
    assert(result.left.exists(_.isInstanceOf[DecodeError.Syntax]))
  }

  test("unicode escapes are accepted and decoded (spec v3.1)") {
    // A is 'A' — should decode successfully per spec v3.1
    val input = "name: \"test\\u004" + "1value\""
    val result = Toon.decode(input)
    assert(result.isRight, s"Unicode escape \\u0041 should be accepted, got: $result")
    result.foreach {
      case JObj(fields) =>
        assertEquals(fields.get("name"), Some(JString("testAvalue")))
      case other => fail(s"Expected object, got $other")
    }
  }

  test("all valid TOON escapes are accepted") {
    // Triple-quoted: backslashes are literal. TOON sees: "quote:\" slash:\\\\ newline:\n tab:\t"
    val input = """text: "quote:\" slash:\\\\ newline:\n tab:\t""""

    val result = Toon.decode(input)
    assert(result.isRight)
    result.foreach {
      case JObj(fields) =>
        fields.get("text") match {
        case Some(JString(s)) =>
          // After TOON unescape: \" -> ", \\\\ -> \\, \n -> newline, \t -> tab
          assert(s.contains("quote:\""))
          assert(s.contains("slash:\\\\"))
          assert(s.contains("\n"))
          assert(s.contains("\t"))
        case other => fail(s"Expected JString, got $other")
        }
      case other => fail(s"Expected JObj, got $other")
    }
  }

  test("invalid escape sequences are rejected") {
    val invalidEscapes = List(
      ("\\x", "message: \"test\\xvalue\""),
      ("\\a", "message: \"test\\avalue\""),
      ("\\b", "message: \"test\\bvalue\""),
      ("\\f", "message: \"test\\fvalue\""),
      ("\\v", "message: \"test\\vvalue\""),
      ("\\0", "message: \"test\\0value\""),
    )

    invalidEscapes.foreach {
      case (escape, input) =>
        val result = Toon.decode(input)
        assert(result.isLeft, s"Escape $escape should be rejected")
        result.left.foreach {
          err =>
            assert(err.isInstanceOf[DecodeError.Syntax])
            assert(err.message.contains("Invalid escape sequence"))
        }
    }
  }

  test("path expansion conflict throws in strict mode") {
    val input =
      """user.name: Alice
        |user: 1
        |""".stripMargin

    val options = DecodeOptions(
      indent = 2,
      strictness = Strictness.Strict,
      expandPaths = PathExpansion.Safe,
    )

    val result = Toon.decode(input, options)
    assert(result.isLeft, "Strict mode should reject path expansion conflicts")
    result.left.foreach { err =>
      assert(err.isInstanceOf[DecodeError.Syntax])
      assert(err.message.contains("Path expansion conflict"))
      assert(err.message.contains("existing=object"))
    }
  }

  test("path expansion conflict resolves with LWW in lenient mode") {
    val input =
      """user.name: Alice
        |user: 1
        |""".stripMargin

    val options = DecodeOptions(
      indent = 2,
      strictness = Strictness.Lenient,
      expandPaths = PathExpansion.Safe,
    )

    val result = Toon.decode(input, options)
    assert(result.isRight, s"Lenient mode should resolve conflict, got $result")
    val expected = JObj(VectorMap("user" -> JNumber(BigDecimal(1))))
    assertEquals(result, Right(expected))
  }

  test("path expansion handles array vs object conflicts in lenient mode") {
    val input =
      """data.items: 1
        |data:
        |  items[1]:
        |    - 2
        |""".stripMargin

    val options = DecodeOptions(
      indent = 2,
      strictness = Strictness.Lenient,
      expandPaths = PathExpansion.Safe,
    )

    val result = Toon.decode(input, options)
    assert(result.isRight, s"Lenient mode should resolve array/object conflict, got $result")
    val expected = JObj(
      VectorMap("data" -> JObj(VectorMap("items" -> JArray(Vector(JNumber(BigDecimal(2)))))))
    )
    assertEquals(result, Right(expected))
  }

  test("decodeFrom matches decode for PathExpansion.Safe and PathExpansion.Off") {
    val input = "a.b: 1\n"

    val safeOpts = DecodeOptions(expandPaths = PathExpansion.Safe)
    val safeExpected = JObj(VectorMap("a" -> JObj(VectorMap("b" -> JNumber(BigDecimal(1))))))
    assertEquals(Toon.decode(input, safeOpts), Right(safeExpected))
    assertEquals(
      Toon.decodeFrom(new java.io.StringReader(input), safeOpts),
      Toon.decode(input, safeOpts),
    )

    val offOpts = DecodeOptions(expandPaths = PathExpansion.Off)
    val offExpected = JObj(VectorMap("a.b" -> JNumber(BigDecimal(1))))
    assertEquals(Toon.decode(input, offOpts), Right(offExpected))
    assertEquals(
      Toon.decodeFrom(new java.io.StringReader(input), offOpts),
      Toon.decode(input, offOpts),
    )
  }

  test("decodeFrom matches decode for quoted dotted keys with PathExpansion.Safe and Off") {
    val input =
      """"a.b": 1
        |c.d: 2
        |""".stripMargin

    List(PathExpansion.Safe, PathExpansion.Off).foreach { mode =>
      val opts = DecodeOptions(expandPaths = mode)
      assertEquals(Toon.decodeFrom(new java.io.StringReader(input), opts), Toon.decode(input, opts))
    }

    val safeResult = Toon.decodeFrom(
      new java.io.StringReader(input),
      DecodeOptions(expandPaths = PathExpansion.Safe),
    )
    assertEquals(
      safeResult,
      Right(
        JObj(
          VectorMap(
            "a.b" -> JNumber(BigDecimal(1)),
            "c" -> JObj(VectorMap("d" -> JNumber(BigDecimal(2)))),
          )
        )
      ),
    )
  }

  test("decodeFrom handles path expansion collisions identically to decode") {
    val input =
      """user.name: Alice
        |user: 1
        |""".stripMargin

    val strictOpts = DecodeOptions(strictness = Strictness.Strict, expandPaths = PathExpansion.Safe)
    assertEquals(
      Toon.decodeFrom(new java.io.StringReader(input), strictOpts),
      Toon.decode(input, strictOpts),
    )
    assert(
      Toon
        .decodeFrom(new java.io.StringReader(input), strictOpts)
        .left
        .exists(err =>
          err.isInstanceOf[DecodeError.Syntax] && err.message.contains("Path expansion conflict")
        )
    )

    val lenientOpts =
      DecodeOptions(strictness = Strictness.Lenient, expandPaths = PathExpansion.Safe)
    assertEquals(
      Toon.decodeFrom(new java.io.StringReader(input), lenientOpts),
      Toon.decode(input, lenientOpts),
    )
  }

  // The examples of #191 and #192, which ImmutableDecoders gets wrong
  private def decodeModes(input: String): (DecodeResult[JsonValue], DecodeResult[JsonValue]) =
    (
      Toon.decode(input, DecodeOptions(strictness = Strictness.Strict)),
      Toon.decode(input, DecodeOptions(strictness = Strictness.Lenient)),
    )

  test("a list with one item is decoded in both modes") {
    val expected = Right(JObj(VectorMap("items" -> JArray(Vector(JString("x"))))))
    assertEquals(decodeModes("items[1]:\n  - x"), (expected, expected))
  }

  test("a duplicate key is an error in strict mode, and the last value wins in lenient mode") {
    val (strict, lenient) = decodeModes("key: 1\nkey: 2")
    val location = Some(ErrorLocation(2, 1))
    assertEquals(
      strict,
      Left(DecodeError.Syntax("Duplicate key at the same depth", location)),
    )
    assertEquals(lenient, Right(JObj(VectorMap("key" -> JNumber(BigDecimal(2))))))
  }

  test("a blank line inside a list is an error in strict mode only") {
    val (strict, lenient) = decodeModes("items[2]:\n  - a\n\n  - b")
    assertEquals(
      strict,
      Left(
        DecodeError
          .Syntax("Blank lines inside list array are not allowed", Some(ErrorLocation(3, 1)))
      ),
    )
    assertEquals(
      lenient,
      Right(JObj(VectorMap("items" -> JArray(Vector(JString("a"), JString("b")))))),
    )
  }

}
