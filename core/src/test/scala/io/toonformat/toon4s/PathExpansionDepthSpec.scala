package io.toonformat.toon4s

import java.io.StringReader

import scala.collection.immutable.VectorMap
import scala.concurrent.{ExecutionContext, Future}

import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.error.{DecodeError, ErrorLocation}
import munit.FunSuite

/** A dotted key makes nested objects, so `maxDepth` has to limit it as it limits nested lines. */
class PathExpansionDepthSpec extends FunSuite {

  private def options(maxDepth: Int): DecodeOptions =
    DecodeOptions(expandPaths = PathExpansion.Safe, maxDepth = Some(maxDepth))

  private val default = DecodeOptions(expandPaths = PathExpansion.Safe)

  private def dotted(segments: Int): String = List.fill(segments)("a").mkString(".")

  // Path expansion works on values, so its error has no place in the text
  private def tooDeep(limit: Int, at: Option[ErrorLocation] = None) =
    Left(DecodeError.Range(s"Exceeded maximum nesting depth of $limit", at))

  private def decode(input: String, options: DecodeOptions) = {
    val result = Toon.decode(input, options)
    assertEquals(Toon.decodeFrom(new StringReader(input), options), result)
    result
  }

  // The deepest field stands at depth `segments - 1`, as it would on its own line
  private def nested(segments: Int, value: JsonValue): JsonValue =
    (1 to segments).foldLeft(value)((inner, _) => JObj(VectorMap("a" -> inner)))

  test("a key may have one segment more than maxDepth, like nested lines") {
    val one = JNumber(1)
    assertEquals(decode(s"${dotted(4)}: 1", options(3)), Right(nested(4, one)))
    assertEquals(decode(s"${dotted(5)}: 1", options(3)), tooDeep(3))
    val lines = (indent: Int) => "  " * indent
    val asLines = (0 until 5).map(i => s"${lines(i)}a:${if (i == 4) " 1" else ""}")
    val fifthLine = Some(ErrorLocation(5, 9))
    assertEquals(decode(asLines.mkString("\n"), options(3)), tooDeep(3, fifthLine))
    assertEquals(decode(asLines.mkString("\n"), options(4)), Right(nested(5, one)))
  }

  test("the segments add to the depth of the object they are in") {
    val input = s"x:\n  y:\n    ${dotted(3)}: 1"
    assert(decode(input, options(4)).isRight)
    assertEquals(decode(input, options(3)), tooDeep(3))
    val below = s"${dotted(3)}:\n  b.c: 1"
    assert(decode(below, options(4)).isRight)
    assertEquals(decode(below, options(3)), tooDeep(3))
  }

  test("a dotted field of a table is limited too") {
    val input = s"rows[1]{${dotted(3)}}:\n  1"
    assertEquals(
      decode(input, options(3)),
      Right(JObj(VectorMap("rows" -> JArray(Vector(nested(3, JNumber(1))))))),
    )
    assertEquals(decode(input, options(2)), tooDeep(2))
  }

  test("a key that is far too long is an error, not a stack overflow") {
    List(1002, 100000).foreach { segments =>
      assertEquals(decode(s"${dotted(segments)}: 1", default), tooDeep(1000))
      assertEquals(decode(s"rows[1]{${dotted(segments)}}:\n  1", default), tooDeep(1000))
    }
    // not compared as values: `equals` of so many levels needs a bigger stack
    assert(Toon.decode(s"${dotted(1001)}: 1", default).isRight)
  }

  test("a table with deeply nested field groups is an error, not a stack overflow") {
    val fields = "a{" * 100000 + "b" + "}" * 100000
    assertEquals(decode(s"rows[1]{$fields}:\n  1", default), tooDeep(1000))
  }

  test("a quoted or not eligible key has no segments") {
    val key = dotted(10)
    assertEquals(
      decode(s"\"$key\": 1", options(3)),
      Right(JObj(VectorMap(key -> JNumber(1)))),
    )
    assertEquals(
      decode(s"$key.1x: 1", options(3)),
      Right(JObj(VectorMap(s"$key.1x" -> JNumber(1)))),
    )
  }

  test("the time does not double with every level") {
    // With two expansions per level, 24 levels took 12 seconds. In a Future, so that munit can stop
    // waiting instead of hanging if that comes back.
    val levels = 60
    val lines = (0 until levels).map(i => "  " * i + "k:") :+ ("  " * levels + "a.b: 1")
    val expanded = (1 to levels).foldLeft[JsonValue](nestedAB)((v, _) => JObj(VectorMap("k" -> v)))
    Future(decode(lines.mkString("\n"), default))(ExecutionContext.global)
      .map(assertEquals(_, Right(expanded)))(munitExecutionContext)
  }

  private def nestedAB: JsonValue =
    JObj(VectorMap("a" -> JObj(VectorMap("b" -> JNumber(1)))))

}
