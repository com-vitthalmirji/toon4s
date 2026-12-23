package io.toonformat.toon4s

import scala.collection.immutable.VectorMap
import scala.io.Source
import scala.util.{Failure, Success, Using}

import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.error.DecodeError
import munit.FailException

/** The fixtures of TOON 3.3, the version toon4s implements. */
class ConformanceSuite extends SpecFixtureSuite("conformance")

/**
 * The fixtures of TOON 4.4, which toon4s does not fully support yet: `conformance-4.4-pending.txt`
 * lists the cases that are still open, and how they fail.
 */
class Toon44ConformanceSuite
    extends SpecFixtureSuite("conformance-4.4", Toon44ConformanceSuite.pending) {

  test("all fixtures of the pinned spec commit are run") {
    assertEquals(fileCount, 23)
    assertEquals(caseNames.size, 564)
    assertEquals(caseNames.distinct.size, 564)
  }

  test("every pending case is a case of the suite") {
    assertEquals(Toon44ConformanceSuite.pending.keySet.diff(caseNames.toSet), Set.empty[String])
  }

  test("indentSize reaches the decode and the encode options") {
    val options = JObj(VectorMap("indentSize" -> JNumber(4)))
    assertEquals(parseDecodeOptions(options), DecodeOptions(indent = 4))
    assertEquals(parseEncodeOptions(options), EncodeOptions(indent = 4))
  }

  test("a fixture option the harness does not know is an error") {
    val options = JObj(VectorMap("indentation" -> JNumber(4)))
    intercept[FailException](parseDecodeOptions(options))
    intercept[FailException](parseEncodeOptions(options))
  }

  test("a fixture option that is not an Int is an error") {
    List("2.5", "4294967298", "-2147483649").foreach { number =>
      val options = JObj(VectorMap("indentSize" -> JNumber(BigDecimal(number))))
      intercept[FailException](parseDecodeOptions(options))
      intercept[FailException](parseEncodeOptions(options))
    }
  }

  test("each way to fail has its own kind") {
    def kind(input: String, expected: Option[JsonValue]) =
      FixtureFailure.ofDecode(Success(Toon.decode(input)), expected).map(_.kind)
    val one = JObj(VectorMap("a" -> JNumber(1)))
    assertEquals(kind("a: 1", Some(one)), None)
    assertEquals(kind("a: 2", Some(one)), Some(FailureKind.WrongValue))
    assertEquals(kind("a: \"x", Some(one)), Some(FailureKind.Rejected))
    assertEquals(kind("a: 1", None), Some(FailureKind.NoError))
    assertEquals(kind("a: \"x", None), None)

    val crash = Failure(new IllegalStateException("boom"))
    val wrapped = Success(Left(DecodeError.Unexpected("boom")))
    List(Some(one), None).foreach { expected =>
      assertEquals(FixtureFailure.ofDecode(crash, expected).map(_.kind), Some(FailureKind.Crashed))
      assertEquals(
        FixtureFailure.ofDecode(wrapped, expected).map(_.kind),
        Some(FailureKind.Crashed),
      )
    }
  }

  test("a pending case must keep failing, and in the same way") {
    val wrongValue = Some(FixtureFailure(FailureKind.WrongValue, "detail"))
    assertOutcome("case", wrongValue, Some(FailureKind.WrongValue))
    intercept[FailException](assertOutcome("case", wrongValue, None))
    intercept[FailException](assertOutcome("case", None, Some(FailureKind.WrongValue)))
    List(FailureKind.Rejected, FailureKind.Crashed, FailureKind.NoError).foreach { other =>
      val changed = Some(FixtureFailure(other, "detail"))
      val error = intercept[FailException] {
        assertOutcome("case", changed, Some(FailureKind.WrongValue))
      }
      assert(error.getMessage.contains(s"pending as 'wrong value', but it is '${other.label}'"))
    }
  }

  test("the pending list rejects a repeated case and an unknown kind of failure") {
    val name = "decode/objects/a: b"
    assertEquals(
      FailureKind.parsePending(List(s"no error: $name", "")),
      Map[String, FailureKind](name -> FailureKind.NoError),
    )
    List("no error", "wrong value").foreach { second =>
      intercept[IllegalArgumentException] {
        FailureKind.parsePending(List(s"no error: $name", s"$second: $name"))
      }
    }
    intercept[IllegalArgumentException](FailureKind.parsePending(List(s"other: $name")))
    intercept[IllegalArgumentException](FailureKind.parsePending(List(name)))
  }

  test("fields in another order are a wrong value, at any depth") {
    val ab = JObj(VectorMap("a" -> JNumber(1), "b" -> JNumber(2)))
    val ba = JObj(VectorMap("b" -> JNumber(2), "a" -> JNumber(1)))
    assertEquals(ab, ba)
    List[JsonValue => JsonValue](
      identity,
      v => JArray(Vector(JNull, v)),
      v => JObj(VectorMap("x" -> JArray(Vector(JObj(VectorMap("y" -> v)))))),
    ).foreach { nest =>
      def failure(actual: JsonValue) =
        FixtureFailure.ofDecode(Success(Right(nest(actual))), Some(nest(ab))).map(_.kind)
      assertEquals(failure(ab), None)
      assertEquals(failure(ba), Some(FailureKind.WrongValue))
    }
  }

}

object Toon44ConformanceSuite {

  private val pending: Map[String, FailureKind] =
    Using.resource(Source.fromResource("conformance-4.4-pending.txt")(scala.io.Codec.UTF8)) {
      source => FailureKind.parsePending(source.getLines().toVector)
    }

}
