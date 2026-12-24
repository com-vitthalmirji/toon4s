package io.toonformat.toon4s

import io.toonformat.toon4s.decode.Streaming
import munit.FunSuite

class StreamingSpec extends FunSuite {

  test("foreachTabular streams rows under tabular header") {
    val toon =
      """users[2]{id,name}:
        |  1,Ada
        |  2,Bob
        |""".stripMargin
    val reader = new java.io.StringReader(toon)
    val acc =
      scala.collection.mutable.ArrayBuffer.empty[(Option[String], List[String], Vector[String])]
    val res = Streaming.foreachTabular(reader) {
      (k, f, v) => acc += ((k, f, v))
    }
    assert(res.isRight)
    assertEquals(acc.length, 2)
    assertEquals(acc.head._1, Some("users"))
    assertEquals(acc.head._2, List("id", "name"))
    assertEquals(acc.head._3, Vector("1", "Ada"))
  }

  test("foreachArrays streams nested headers and rows with path") {
    val toon =
      """orders[1]:
        |  - id: 1001
        |    items[2]{sku,qty}:
        |      A1,2
        |      B2,1
        |""".stripMargin
    val reader = new java.io.StringReader(toon)
    val headers = scala.collection.mutable.ArrayBuffer.empty[(Vector[String], String)]
    val rows = scala.collection.mutable.ArrayBuffer.empty[(Vector[String], Vector[String])]
    val res = Streaming.foreachArrays(reader)(
      (path, h) =>
        headers += ((path, h.key.getOrElse(""))),
      (path, _, values) => rows += ((path, values)),
    )
    assert(res.isRight)
    assert(headers.map(_._2).contains("items"))
    assertEquals(rows.map(_._2).toList, List(Vector("A1", "2"), Vector("B2", "1")))
  }

  test("foreachTabular streams nested field groups with flattened leaf columns across delimiters") {
    val toon =
      "users[2|]{name|address{city|zip}}:\n  Ada|NYC|10001\n  Bob|LA|90001\n"
    val reader = new java.io.StringReader(toon)
    val acc =
      scala.collection.mutable.ArrayBuffer.empty[(Option[String], List[String], Vector[String])]
    val res = Streaming.foreachTabular(reader) {
      (k, f, v) => acc += ((k, f, v))
    }
    assert(res.isRight)
    assertEquals(acc.length, 2)
    assertEquals(acc.head._1, Some("users"))
    assertEquals(acc.head._2, List("name", "city", "zip"))
    assertEquals(acc(0)._3, Vector("Ada", "NYC", "10001"))
    assertEquals(acc(1)._3, Vector("Bob", "LA", "90001"))
  }

  test("foreachTabular and foreachArrays enforce row width against nested leaf count") {
    val shortRow =
      """users[1]{name,address{city,zip}}:
        |  Ada,NYC
        |""".stripMargin
    val longRow =
      """users[1]{name,address{city,zip}}:
        |  Ada,NYC,10001,extra
        |""".stripMargin

    List(Strictness.Strict, Strictness.Lenient).foreach { strictness =>
      val opts = DecodeOptions(strictness = strictness)
      List(shortRow, longRow).foreach { input =>
        val res1 = Streaming.foreachTabular(new java.io.StringReader(input), opts)((_, _, _) => ())
        assert(res1.isLeft, s"Expected Left for foreachTabular ($strictness), got $res1")
        assert(res1.left.exists(_.isInstanceOf[error.DecodeError.Range]))

        val res2 =
          Streaming.foreachArrays(
            new java.io.StringReader(input),
            opts,
          )((_, _) => (), (_, _, _) => ())
        assert(res2.isLeft, s"Expected Left for foreachArrays ($strictness), got $res2")
        assert(res2.left.exists(_.isInstanceOf[error.DecodeError.Range]))
      }
    }
  }

  test("foreachTabular and foreachArrays return Left on malformed nested field groups") {
    val bad =
      """users[1]{name,address{}}:
        |  Ada,NYC
        |""".stripMargin
    val res1 = Streaming.foreachTabular(new java.io.StringReader(bad))((_, _, _) => ())
    assert(res1.left.exists(_.isInstanceOf[error.DecodeError.InvalidHeader]))

    val res2 =
      Streaming.foreachArrays(new java.io.StringReader(bad))((_, _) => (), (_, _, _) => ())
    assert(res2.left.exists(_.isInstanceOf[error.DecodeError.InvalidHeader]))
  }

}
