package io.toonformat.toon4s

import java.io.StringReader

import scala.collection.immutable.VectorMap

import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.error.DecodeError
import munit.FunSuite

/** Comment lines (spec §5.1) and the `#`-leading quoting rule that keeps them unambiguous (§7.2). */
class CommentLineSpec extends FunSuite {

  private val strict = DecodeOptions(strictness = Strictness.Strict)

  test("an error after a comment still reports the line number the input gave it") {
    // The bad line is line 4 of the file. Stripping the two comments must not renumber it.
    val input = "# one\na: 1\n# two\n\tb: 2"
    val err = Toon.decode(input, strict).left.toOption.get
    val location = err match {
      case DecodeError.Syntax(_, loc) => loc
      case other                      => fail(s"expected a Syntax error, got $other")
    }
    assertEquals(location.map(_.line), Some(4))
  }

  test("a comment between tabular rows ends nothing and is not counted as a row") {
    val input = "rows[2]{a,b}:\n  1,2\n# between\n  3,4"
    assertEquals(
      Toon.decode(input, strict),
      Right(
        JObj(
          VectorMap(
            "rows" -> JArray(
              Vector(
                JObj(VectorMap("a" -> JNumber(1), "b" -> JNumber(2))),
                JObj(VectorMap("a" -> JNumber(3), "b" -> JNumber(4))),
              )
            )
          )
        )
      ),
    )
  }

  test("a comment is not a blank line, so it does not trip the blank-line rule in a list") {
    val input = "items[2]:\n  - a\n# not blank\n  - b"
    assertEquals(
      Toon.decode(input, strict),
      Right(JObj(VectorMap("items" -> JArray(Vector(JString("a"), JString("b")))))),
    )
  }

  test("only spaces may precede the hash, so a tab-indented hash is content, not a comment") {
    // Lenient mode, because a tab in indentation is itself rejected under strict.
    val lenient = DecodeOptions(strictness = Strictness.Lenient)
    val decoded = Toon.decode("a:\n\t#x: 1", lenient)
    assert(decoded.isRight, decoded.toString)
    assertEquals(decoded, Right(JObj(VectorMap("a" -> JObj(VectorMap("#x" -> JNumber(1)))))))
  }

  test("a document of only comments and blank lines is the empty object") {
    assertEquals(Toon.decode("# a\n\n   # b\n", strict), Right(JObj(VectorMap.empty)))
  }

  test("comment stripping is identical for String and Reader input") {
    val input = "# c\nrows[1]{a}:\n# mid\n  1"
    assertEquals(
      Toon.decodeFrom(new StringReader(input), strict),
      Toon.decode(input, strict),
    )
  }

  test("a value starting with hash is quoted, so encoder output never reads back as a comment") {
    val value = JObj(VectorMap("k" -> JString("#x")))
    val encoded = Toon.encode(value).toOption.get
    assertEquals(encoded, "k: \"#x\"")
    assertEquals(Toon.decode(encoded, strict), Right(value))
  }

  test("a hash-leading string round-trips in every position that can hold one") {
    val value = JObj(
      VectorMap(
        "field" -> JString("#v"),
        "inline" -> JArray(Vector(JString("#a"), JString("#b"))),
        "rows" -> JArray(
          Vector(
            JObj(VectorMap("c" -> JString("#1"))),
            JObj(VectorMap("c" -> JString("#2"))),
          )
        ),
      )
    )
    val encoded = Toon.encode(value).toOption.get
    assert(!encoded.linesIterator.exists(_.trim.startsWith("#")), encoded)
    assertEquals(Toon.decode(encoded, strict), Right(value))
  }

}
