package io.toonformat.toon4s

import java.io.StringReader

import scala.collection.immutable.VectorMap

import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.decode.Streaming
import io.toonformat.toon4s.error.DecodeError
import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop._

/**
 * Headers, depths and counts (spec §5.2, §6, §8, §12 and §14), as far as the spec fixtures do not
 * cover them: error positions, limits, generated documents and the streaming helpers.
 */
class HeaderAndScopeSpec extends ScalaCheckSuite {

  private val strict = DecodeOptions()

  private val lenient = DecodeOptions(strictness = Strictness.Lenient)

  private val bothModes = List(strict, lenient)

  /** Decodes from a String and from a Reader, which must agree. */
  private def decode(input: String, options: DecodeOptions): Either[DecodeError, JsonValue] = {
    val result = Toon.decode(input, options)
    assertEquals(Toon.decodeFrom(new StringReader(input), options), result)
    result
  }

  private def errorLine(result: Either[DecodeError, JsonValue]): Option[Int] =
    result.left.toOption.flatMap(_.location).map(_.line)

  private def numbers(values: Int*): JArray = JArray(values.map(n => JNumber(n)).toVector)

  /** The rows that reach the callback, and how the stream ends. */
  private def streamRows(
      input: String,
      options: DecodeOptions,
  ): (Vector[(Option[String], Vector[String])], Either[DecodeError, Unit]) = {
    val rows = Vector.newBuilder[(Option[String], Vector[String])]
    val end = Streaming.foreachTabular(new StringReader(input), options) {
      (key, _, values) => rows += key -> values
    }
    (rows.result(), end)
  }

  // Depth

  test("a line that is too deep is an error with its position, not the end of the document") {
    bothModes.foreach { options =>
      assertEquals(errorLine(decode("a: 1\n    b: 2\nc: 3", options)), Some(2))
      assertEquals(errorLine(decode("t[1]{x}:\n  1\n    2\nc: 3", options)), Some(3))
      assertEquals(errorLine(decode("l[1]:\n  - 1\n    2\nc: 3", options)), Some(3))
    }
  }

  test("a line that does not fit its list or table is an error with its position") {
    bothModes.foreach { options =>
      assertEquals(errorLine(decode("l[1]:\n  - 1\n  x: 2", options)), Some(3))
      assertEquals(errorLine(decode("t[1]{x}:\n  1\n  y: 2", options)), Some(3))
    }
  }

  test("lenient mode follows a scope that starts too deep, but only to its end") {
    val nested = JObj(VectorMap("b" -> JNumber(1), "c" -> JNumber(2)))
    assertEquals(
      decode("a:\n      b: 1\n      c: 2\nd: 3", lenient),
      Right(JObj(VectorMap("a" -> nested, "d" -> JNumber(3)))),
    )
    assertEquals(errorLine(decode("a:\n      b: 1\n    c: 2", lenient)), Some(3))
  }

  test("an empty object as the first field of a list item keeps the next field out of it") {
    val nothing = JObj(VectorMap.empty)
    val item = JObj(VectorMap("x" -> nothing, "y" -> JNumber(1)))
    val nested = JObj(VectorMap("x" -> JObj(VectorMap("y" -> JNumber(1)))))
    List(item, nested).foreach { value =>
      val list = JArray(Vector(value, JNumber(1)))
      val toon = Toon.encodeUnsafe(list)
      bothModes.foreach { options =>
        assertEquals(decode(toon, options), Right(list))
        // Only the text shows the order of the fields
        assertEquals(decode(toon, options).map(Toon.encodeUnsafe(_)), Right(toon))
      }
    }
  }

  private val scalar: Gen[Any] = Gen.oneOf(Gen.chooseNum(-99, 99), Gen.alphaStr, Gen.const(true))

  private def value(depth: Int): Gen[Any] =
    if (depth == 0) scalar
    else
      Gen.oneOf(
        scalar,
        Gen.listOf(value(depth - 1)),
        Gen.mapOf(Gen.zip(Gen.oneOf("a", "b", "c", "d"), value(depth - 1))),
        Gen.zip(scalar, scalar).flatMap {
          case (x, y) =>
            Gen.listOf(Gen.const(Map("x" -> x, "y" -> y)))
        },
      )

  private val document: Gen[String] =
    Gen
      .resize(8, Gen.nonEmptyListOf(value(3)))
      .map(items => Toon.encodeUnsafe(items.zipWithIndex.map { case (v, i) => s"k$i" -> v }.toMap))

  property("in strict mode no line can be moved far to the right") {
    forAll(document, Gen.chooseNum(0, 1000)) {
      (toon, seed) =>
        val lines = toon.split("\n", -1).toVector
        val i = seed % lines.size
        val moved = lines.updated(i, "  " * 40 + lines(i)).mkString("\n")
        assertEquals(errorLine(decode(moved, strict)), Some(i + 1), moved)
    }
  }

  property(
    "a table that is cut off is an error in strict mode, and keeps its rows in lenient mode"
  ) {
    forAll(Gen.chooseNum(1, 8), Gen.chooseNum(0, 7)) {
      (size, keep) =>
        val kept = keep.min(size - 1)
        val rows = Vector.tabulate(size)(i => s"\n  $i,x$i")
        val cut = s"t[$size]{id,name}:" + rows.take(kept).mkString
        assert(decode(cut, strict).isLeft)
        val expected = Vector.tabulate(kept)(i =>
          JObj(VectorMap("id" -> JNumber(i), "name" -> JString(s"x$i")))
        )
        assertEquals(decode(cut, lenient), Right(JObj(VectorMap("t" -> JArray(expected)))))
    }
  }

  // Headers

  test(
    "a repeated field name: strict mode rejects it, lenient mode keeps the last value in place"
  ) {
    val input = "t[1]{a,b,a}:\n  1,2,3"
    assert(decode(input, strict).isLeft)
    decode(input, lenient) match {
    case Right(JObj(fields)) =>
      assertEquals(
        fields("t"),
        JArray(Vector(JObj(VectorMap("a" -> JNumber(3), "b" -> JNumber(2))))),
      )
      val JArray(Vector(JObj(row))) = fields("t"): @unchecked
      assertEquals(row.keys.toList, List("a", "b"))
    case other => fail(s"unexpected $other")
    }
  }

  test("a quoted and an unquoted key are the same key, unless only one of them is a path") {
    val paths = strict.copy(expandPaths = PathExpansion.Safe)
    assert(Toon.decode("name: 1\n\"name\": 2", strict).isLeft)
    assert(Toon.decode("name: 1\n\"name\": 2", paths).isLeft)
    assert(Toon.decode("a.b: 1\n\"a.b\": 2", strict).isLeft)
    assertEquals(
      Toon.decode("a.b: 1\n\"a.b\": 2", paths),
      Right(JObj(VectorMap("a" -> JObj(VectorMap("b" -> JNumber(1))), "a.b" -> JNumber(2)))),
    )
  }

  test("a quoted key may start with the character that marks quoted keys") {
    val input = "\"\\u0001a\": 1"
    val expected = JObj(VectorMap("\u0001a" -> JNumber(1)))
    assertEquals(decode(input, strict), Right(expected))
    assertEquals(
      Toon.decode(input, strict.copy(expandPaths = PathExpansion.Safe)),
      Right(expected),
    )
  }

  test("a huge declared length costs nothing") {
    val unlimited = strict.copy(maxArrayLength = None)
    assert(decode("a[2147483647]:\n  - 1", unlimited).isLeft)
    assert(decode("a[99999999999999999999]: 1", unlimited).isLeft)
  }

  test("a single quote character is an unterminated string") {
    bothModes.foreach { options =>
      List("\"", "a: \"", "a[1]: \"", "t[1]{x}:\n  \"").foreach { input =>
        decode(input, options) match {
        case Left(_: DecodeError.Syntax) => ()
        case other                       => fail(s"$input: $other")
        }
      }
    }
  }

  // Counts

  private val threeItems = List(
    "a[LEN]: 1,2,3",
    "a[LEN]:\n  - 1\n  - 2\n  - 3",
    "a[LEN]{x}:\n  1\n  2\n  3",
  )

  test("maxArrayLength counts the items that are there, whatever the header says") {
    threeItems.foreach { input =>
      val declared = List("0", "1", "3", "9").map(n => input.replace("LEN", n))
      declared.foreach { toon =>
        assert(decode(toon, lenient.copy(maxArrayLength = Some(3))).isRight, toon)
        decode(toon, lenient.copy(maxArrayLength = Some(2))) match {
        case Left(_: DecodeError.Range) => ()
        case other                      => fail(s"$toon: $other")
        }
      }
      assert(decode(input.replace("LEN", "3"), strict.copy(maxArrayLength = Some(3))).isRight)
      assert(decode(input.replace("LEN", "3"), strict.copy(maxArrayLength = Some(2))).isLeft)
    }
  }

  test("lenient mode keeps all items, strict mode stops at the first one too many") {
    val rows = JArray(Vector(1, 2, 3).map(n => JObj(VectorMap("x" -> JNumber(n)))))
    val expected = List(numbers(1, 2, 3), numbers(1, 2, 3), rows)
    threeItems.zip(expected).foreach {
      case (input, items) =>
        val toon = input.replace("LEN", "2")
        assertEquals(decode(toon, lenient), Right(JObj(VectorMap("a" -> items))))
        assert(decode(toon, strict).isLeft)
    }
  }

  // Streaming

  test("a row with a missing cell ends the stream with an error and is not passed on") {
    val input = "items[2]{name,age}:\n  Ada"
    bothModes.foreach { options =>
      val (rows, end) = streamRows(input, options)
      assertEquals(rows, Vector.empty)
      assertEquals(end.left.toOption.flatMap(_.location).map(_.line), Some(2))

      val arrays = Streaming.foreachArrays(new StringReader(input), options)(
        (_, _) => (),
        (_, _, values) => fail(s"unexpected row $values"),
      )
      assertEquals(arrays, end)
    }
  }

  test("streaming checks the number of rows like the decoder") {
    val short = "t[3]{a}:\n  1\n  2\nx: 1"
    val long = "t[1]{a}:\n  1\n  2\nx: 1"
    val rows = Vector(Some("t") -> Vector("1"), Some("t") -> Vector("2"))
    List(short, long).foreach { input =>
      assertEquals(streamRows(input, strict)._2.isLeft, Toon.decode(input, strict).isLeft)
      assertEquals(streamRows(input, lenient), (rows, Right(())))
    }
    assertEquals(streamRows(long, strict)._1, rows.take(1))
  }

  test("streaming stops at maxArrayLength before it passes on the next row") {
    val (rows, end) = streamRows("t[1]{a}:\n  1\n  2\n  3", lenient.copy(maxArrayLength = Some(2)))
    assertEquals(rows.map(_._2), Vector(Vector("1"), Vector("2")))
    assertEquals(end.left.map(_.getClass.getSimpleName), Left("Range"))
  }

  test("a malformed header ends the stream with a Left, not an exception") {
    val (rows, end) = streamRows("t[1]{a}:\n  1\nu[+1]{a}:\n  2", strict)
    assertEquals(rows.size, 1)
    assertEquals(end.left.map(_.getClass.getSimpleName), Left("InvalidHeader"))
  }

  test("a table on the hyphen line of a list item is streamed too") {
    val input = "orders[1]:\n  - items[2]{sku,qty}:\n      A1,2\n      B2,1\n    id: 7"
    assert(Toon.decode(input).isRight)
    val rows = Vector(Some("items") -> Vector("A1", "2"), Some("items") -> Vector("B2", "1"))
    assertEquals(streamRows(input, strict), (rows, Right(())))
  }

  test("an exception from a callback reaches the caller") {
    val stop = new IllegalStateException("stop")
    val thrown = intercept[IllegalStateException] {
      Streaming.foreachTabular(new StringReader("t[1]{a}:\n  1"))((_, _, _) => throw stop)
    }
    assert(thrown eq stop)
  }

  property("streaming accepts every document that the decoder accepts") {
    forAll(document) { toon =>
      assertEquals(streamRows(toon, strict)._2, Right(()), toon)
      assertEquals(streamRows(toon, lenient)._2, Right(()), toon)
    }
  }

}
