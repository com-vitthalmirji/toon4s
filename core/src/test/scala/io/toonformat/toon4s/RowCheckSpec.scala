package io.toonformat.toon4s

import java.io.StringReader

import scala.annotation.nowarn
import scala.collection.immutable.VectorMap

import io.toonformat.toon4s.RowCheck._
import io.toonformat.toon4s.decode.{ImmutableDecoders, Streaming}
import io.toonformat.toon4s.error.{DecodeError, ErrorLocation}
import munit.FunSuite

class RowCheckSpec extends FunSuite {

  private def mismatch(text: String): (Int, Int, Int) = Toon.checkRows(text) match {
  case Mismatch(declared, actual, header) => (declared, actual, header.line)
  case other                              => fail(s"expected a Mismatch for\n$text\ngot $other")
  }

  private val table = "users[4]{id,name}:\n  1,Ada\n  2,Bob\n  3,Cyd\n  4,Dan"

  test("a text with every declared row is decoded") {
    assertEquals[RowCheck, Any](
      Toon.checkRows(table),
      Toon.decode(table).fold(error => fail(error.toString), Complete(_)),
    )
  }

  test("a table with fewer rows gives both numbers, the first missing row and the header") {
    val header = ErrorLocation(2, 1)
    val expected = Mismatch(4, 2, header)
    assertEquals[RowCheck, RowCheck](
      Toon.checkRows("total: 4\nusers[4]{id,name}:\n  1,Ada\n  2,Bob\nnext: x"),
      expected,
    )
    assertEquals(expected.firstMissing, Some(3))
  }

  test("a table with more rows gives the number of all rows") {
    assertEquals(mismatch("r[2]{a}:\n  1\n  2\n  3\n  4\n  5\nnext: x"), (2, 5, 1))
    assertEquals(Mismatch(2, 5, ErrorLocation(1, 1)).firstMissing, None)
  }

  test("lists and inline arrays are checked too") {
    assertEquals(mismatch("a: 1\nitems[3]:\n  - x\n  - y"), (3, 2, 2))
    assertEquals(
      mismatch("items[1]:\n  - id: 1\n  - id: 2\n    n: 2\n  - id: 3\n    n: 3"),
      (1, 3, 1),
    )
    assertEquals(mismatch("tags[3]: a,b"), (3, 2, 1))
    assertEquals(mismatch("tags[1]: a,b\nx: 1\ny: 2"), (1, 2, 1))
    assertEquals(mismatch("[2]{a}:\n  1"), (2, 1, 1))
  }

  test("the header of an array on a hyphen line starts after the hyphen") {
    List("o[1]:\n  - t[2]:\n      - a", "o[1]:\n  - t[2]{a}:\n      1", "o[1]:\n  - [2]: 1")
      .foreach { text =>
        assertEquals[RowCheck, RowCheck](
          Toon.checkRows(text),
          Mismatch(2, 1, ErrorLocation(2, 5)),
        )
      }
  }

  test("a wrong count inside an item is reported for the inner array") {
    val text =
      "orders[2]:\n  - id: 1\n    items[2]{sku}:\n      a\n  - id: 2\n    items[1]{sku}:\n      b"
    assertEquals(mismatch(text), (2, 1, 3))
  }

  test("if the text ends inside an item, the outermost short array is reported") {
    val text =
      "orders[3]:\n  - id: 1\n    items[1]{sku}:\n      a\n  - id: 2\n    items[2]{sku}:\n      b"
    assertEquals(mismatch(text), (3, 1, 1))
  }

  test("if only the last declared row is cut off, the reason is the error in that row") {
    val text = "orders[2]:\n  - id: 1\n  - id: 2\n    items[4]{sku}:\n      b"
    assertEquals(mismatch(text), (4, 1, 4))
  }

  test("another error is not a wrong count") {
    List(
      "r[2]{a,b}:\n  1,2\n  3",
      "o[1]:\n  - t[2]:\n      - a\n\n      - b",
      "o[1]:\n  - id: 1\n    id: 2",
      "r[3]{a,b}:\n  1,2\n  3\n  4,5",
      "r[2]{a}:\n  \"x\n  2",
      "r[1]{a}:\n  1\nname: \"x",
    ).foreach { text =>
      assertEquals[Either[Any, Any], Either[Any, Any]](
        Toon.checkRows(text) match {
        case Invalid(error) => Left(error)
        case other          => Right(other)
        },
        Toon.decode(text),
      )
    }
  }

  // #216 deprecates it
  @nowarn("cat=deprecation")
  private def decodeImmutable(text: String): JsonValue =
    ImmutableDecoders.decode(text, DecodeOptions())

  test("every decoder still reports a wrong count as a Range error") {
    val fewer =
      DecodeError.Range("Expected 2 tabular rows, but got 1", Some(ErrorLocation(2, 4)))
    val more =
      DecodeError.Range("Expected 2 tabular rows, but found more", Some(ErrorLocation(4, 3)))
    List("r[2]{a}:\n  1" -> fewer, "r[2]{a}:\n  1\n  2\n  3" -> more).foreach {
      case (text, error) =>
        assertEquals[Any, Any](Toon.decode(text), Left(error))
        assertEquals[Any, Any](
          Streaming.foreachTabular(new StringReader(text))((_, _, _) => ()),
          Left(error),
        )
        assertEquals(intercept[DecodeError.Range](decodeImmutable(text)), error)
    }
  }

  test("the check is strict for lenient options too") {
    val lenient = DecodeOptions(strictness = Strictness.Lenient)
    assertEquals(
      Toon.checkRows("tags[3]: a,b", lenient),
      Toon.checkRows("tags[3]: a,b"),
    )
  }

  /** The lengths at which the start of the text passes the check, so the cut is not seen. */
  private def missedCuts(text: String): Vector[Int] =
    (1 until text.length).toVector.filter { length =>
      Toon.checkRows(text.take(length)) match {
      case Complete(_) => true
      case _           => false
      }
    }

  test("a cut table is not seen only inside the header and inside the last value") {
    val rows = Vector.tabulate(50)(i => VectorMap("id" -> (i + 1), "name" -> s"user ${i + 1}"))
    val text = Toon.encode(VectorMap("users" -> rows)).fold(error => fail(error.toString), identity)
    val header = "users[50]{id,name}:"
    val missed = missedCuts(text)
    assert(text.startsWith(header + "\n") && text.endsWith(",user 50"), text)
    assertEquals(
      missed,
      (1 until header.length).toVector ++ (text.length - "user 50".length until text.length),
    )
    // The numbers in the README
    assertEquals((text.length - 1, missed.length), (650, 25))
  }

  test("a cut table gives the number of whole rows") {
    val lines = table.split("\n").toVector
    lines.indices.drop(1).foreach { rows =>
      val whole = lines.take(rows).mkString("\n")
      assertEquals(mismatch(whole), (4, rows - 1, 1))
      assertEquals(mismatch(s"$whole\n"), (4, rows - 1, 1))
      if (rows < 4) assertEquals(mismatch(s"$whole\n  $rows"), (4, rows - 1, 1))
    }
  }

  test("a cut list with tables is not seen only in the header and in the last item") {
    val orders = Vector.tabulate(20) { i =>
      VectorMap(
        "id" -> (i + 1),
        "items" -> Vector(VectorMap("sku" -> "a", "n" -> 1), VectorMap("sku" -> "b", "n" -> 2)),
      )
    }
    val text =
      Toon.encode(VectorMap("orders" -> orders)).fold(error => fail(error.toString), identity)
    val missed = missedCuts(text)
    val lastItem = text.lastIndexOf("\n  - ")
    assert(text.startsWith("orders[20]:\n  - id: 1\n"), text)
    assertEquals(missed.filter(cut => cut >= "orders[20]:".length && cut < lastItem), Vector.empty)
    assertEquals((text.length - 1, missed.length), (1041, 24))
  }

}
