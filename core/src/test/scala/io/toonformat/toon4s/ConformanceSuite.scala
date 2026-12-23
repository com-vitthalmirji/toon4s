package io.toonformat.toon4s

import scala.io.Source
import scala.util.Using

import io.toonformat.toon4s.JsonValue._
import munit.FailException

/** The fixtures of TOON 3.3, the version toon4s implements. */
class ConformanceSuite extends SpecFixtureSuite("conformance")

/**
 * The fixtures of TOON 4.4, which toon4s does not fully support yet: `conformance-4.4-pending.txt`
 * lists the cases that are still open.
 */
class Toon44ConformanceSuite
    extends SpecFixtureSuite("conformance-4.4", Toon44ConformanceSuite.pending) {

  test("all fixtures of the pinned spec commit are run") {
    assertEquals(fileCount, 23)
    assertEquals(caseNames.size, 564)
    assertEquals(caseNames.distinct.size, 564)
  }

  test("every pending case is a case of the suite") {
    assertEquals(Toon44ConformanceSuite.pending.diff(caseNames.toSet), Set.empty[String])
  }

  test("indentSize reaches the decode and the encode options") {
    val options = JObj(scala.collection.immutable.VectorMap("indentSize" -> JNumber(4)))
    assertEquals(parseDecodeOptions(options), DecodeOptions(indent = 4))
    assertEquals(parseEncodeOptions(options), EncodeOptions(indent = 4))
  }

  test("a fixture option the harness does not know is an error") {
    val options = JObj(scala.collection.immutable.VectorMap("indentation" -> JNumber(4)))
    intercept[FailException](parseDecodeOptions(options))
    intercept[FailException](parseEncodeOptions(options))
  }

}

object Toon44ConformanceSuite {

  private val pending: Set[String] =
    Using.resource(Source.fromResource("conformance-4.4-pending.txt")(scala.io.Codec.UTF8)) {
      _.getLines().filter(_.nonEmpty).toSet
    }

}
