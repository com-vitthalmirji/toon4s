package io.toonformat.toon4s.spark.datasource

import java.io.ByteArrayOutputStream
import java.nio.charset.StandardCharsets.UTF_8

import scala.collection.immutable.VectorMap
import scala.collection.mutable.ArrayBuffer
import scala.util.Random

import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.Toon

class PendingChunkTest extends munit.FunSuite {

  private def obj(values: (String, io.toonformat.toon4s.JsonValue)*): JObj =
    JObj(VectorMap(values: _*))

  private def canonical(key: String, rows: ArrayBuffer[JObj]): Array[Byte] =
    Toon.encode(obj(key -> JArray(rows.toVector))).fold(throw _, identity).getBytes(UTF_8)

  private def check(key: String, inputs: Vector[JObj], interval: Int): Unit = {
    val pending = new PendingChunk(key)
    val rows = ArrayBuffer.empty[JObj]
    inputs.zipWithIndex.foreach {
      case (row, index) =>
        rows += row
        if (index % interval == 0) {
          val expected = canonical(key, rows)
          assertEquals(pending.measure(rows), expected.length.toLong)
          assertEquals(pending.measure(rows), expected.length.toLong)
        }
    }
    assert(pending.finish(rows))
    val out = new ByteArrayOutputStream()
    pending.writeTo(out)
    assertEquals(out.toByteArray.toVector, canonical(key, rows).toVector)
    assertEquals(pending.byteCount, out.size().toLong)
    pending.reset()
    assertEquals(pending.measure(ArrayBuffer.empty[JObj]), 0L)
  }

  test("cached canonical bodies survive header count digit changes and escaped multibyte keys") {
    val rows = Vector.tabulate(1001) { i =>
      obj("weird,key\n🙂" -> JNumber(BigDecimal(i)), "null" -> JString("日本🙂\n,\"\\"))
    }
    check("count,\n🙂", rows, 10)
    check("key", rows.take(101), 1)
  }

  test("tabular recursive field order changes retain original layout") {
    val rows = Vector.tabulate(103) { i =>
      val nested = if (i % 2 == 0) obj("x" -> JNull, "y" -> JString("é"))
      else obj("y" -> JString("é"), "x" -> JNumber(BigDecimal(i)))
      if (i % 2 == 0) obj("nested" -> nested, "id" -> JNull)
      else obj("id" -> JNumber(BigDecimal(i)), "nested" -> nested)
    }
    check("rows", rows, 1)
  }

  test("tabular-to-list downgrade remains list through long homogeneous suffixes") {
    val rows = Vector.tabulate(121) { i =>
      if (i == 5) obj("a" -> JArray(Vector(JString("🙂"))))
      else if (i == 46) obj()
      else if (i % 15 == 0) obj("z" -> JNull)
      else obj("a" -> JNumber(BigDecimal(i)))
    }
    check("key", rows, 1)
    check("key", rows, 10)
  }

  test("seeded mixed and recursive rows against independent canonical encoding") {
    val r = new Random(2492027L)
    def value(depth: Int): io.toonformat.toon4s.JsonValue = {
      val n = r.nextInt(if (depth == 0) 4 else 6)
      n match {
      case 0 => JNull
      case 1 => JString(Vector("", "é日本", "\n,", "null", "🙂\"\\")(r.nextInt(5)))
      case 2 => JNumber(BigDecimal(r.nextInt(100)))
      case 3 => JBool(r.nextBoolean())
      case 4 => JArray(Vector.fill(r.nextInt(4))(value(depth - 1)))
      case _ => obj("x" -> value(depth - 1), "y" -> value(depth - 1))
      }
    }
    (0 until 30).foreach { _ =>
      val rows = Vector.fill(110)(obj("a" -> value(3), "b" -> value(2)))
      check("k\n,🙂", rows, r.nextInt(12) + 1)
    }
  }

  test("over-budget records discard cache but keep exact measurement after layout transition") {
    val rows = ArrayBuffer(obj("x" -> JString("🙂" * 2048)))
    val pending = new PendingChunk("key", maxCachedBytes = 1024)
    assertEquals(pending.measure(rows), canonical("key", rows).length.toLong)
    rows += obj("x" -> JArray(Vector(JNumber(BigDecimal(1)))))
    assertEquals(pending.measure(rows), canonical("key", rows).length.toLong)
    assert(!pending.finish(rows))
    pending.reset()
    rows.clear()
    rows += obj("x" -> JString("hi"))
    assertEquals(pending.measure(rows), canonical("key", rows).length.toLong)
    assert(pending.finish(rows))
  }

  test("segment budget reached, exact counts continue, and unpolled write uses legacy path") {
    val rows = ArrayBuffer.empty[JObj]
    val pending = new PendingChunk("key", maxCachedSegments = 2)
    (0 until 5).foreach { i =>
      rows += obj("x" -> JNumber(BigDecimal(i)))
      assertEquals(pending.measure(rows), canonical("key", rows).length.toLong)
    }
    assert(!pending.finish(rows))
    pending.reset()
    assert(!pending.finish(rows))
  }

  test("header size counts toward cache budget, including multibyte key and header growth") {
    val key = "🙂" * 128
    val rows = ArrayBuffer(obj("large" + ("é" * 128) -> JNull))
    val pending = new PendingChunk(key, maxCachedBytes = 128)
    assertEquals(pending.measure(rows), canonical(key, rows).length.toLong)
    assert(!pending.finish(rows))
    rows += obj("large" + ("é" * 128) -> JNumber(BigDecimal(1)))
    assertEquals(pending.measure(rows), canonical(key, rows).length.toLong)
    assert(!pending.finish(rows))
    val digits = ArrayBuffer(obj("x" -> JNull))
    val exact = canonical("key", digits).length.toLong
    val budget = new PendingChunk("key", maxCachedBytes = exact)
    assertEquals(budget.measure(digits), exact)
    assert(budget.finish(digits))
    digits += obj("x" -> JNull)
    assertEquals(budget.measure(digits), canonical("key", digits).length.toLong)
    assert(!budget.finish(digits))
  }

}
