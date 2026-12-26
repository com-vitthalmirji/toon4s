package io.toonformat.toon4s

import java.io.StringWriter

import scala.collection.immutable.VectorMap

import io.toonformat.toon4s.JsonValue._
import munit.FunSuite

class KeyFoldingSpec extends FunSuite {

  private val nested = JObj(
    VectorMap(
      "a" -> JObj(
        VectorMap(
          "b" -> JObj(VectorMap("c" -> JString("v")))
        )
      )
    )
  )

  test("safe key folding still folds nested object chains") {
    val options = EncodeOptions(keyFolding = KeyFolding.Safe)
    assertEquals(Toon.encode(nested, options), Right("a.b.c: v"))

    val writer = new StringWriter()
    assertEquals(Toon.encodeTo(nested, writer, options), Right(()))
    assertEquals(writer.toString, "a.b.c: v")
  }

  test("flattenDepth limits how many nested keys are folded") {
    val options = EncodeOptions(keyFolding = KeyFolding.Safe, flattenDepth = 2)
    assertEquals(Toon.encode(nested, options), Right("a.b:\n  c: v"))
  }

}
