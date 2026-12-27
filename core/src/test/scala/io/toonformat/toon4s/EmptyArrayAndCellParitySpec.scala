package io.toonformat.toon4s

import java.io.StringReader

import scala.annotation.nowarn
import scala.collection.immutable.VectorMap

import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.decode.{ImmutableDecoders, Streaming}
import io.toonformat.toon4s.decode.parsers.PrimitiveParser
import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop._

/**
 * Tests for TOON 4.4 §§4 & 9.1 distinguishing structural empty arrays (`[]`) from scalar/tabular
 * string cells across delimiters and String/Reader entry points (#153).
 */
class EmptyArrayAndCellParitySpec extends ScalaCheckSuite {

  private val strictOpts = DecodeOptions(strictness = Strictness.Strict)

  // Still tested while it is there; it goes in 1.0.0 (#216)
  @nowarn("cat=deprecation")
  private def decodeImmutable(input: String, options: DecodeOptions): JsonValue =
    ImmutableDecoders.decode(input, options)

  private val delimiters = List(Delimiter.Comma, Delimiter.Tab, Delimiter.Pipe)

  private def decodeParity(
      input: String,
      options: DecodeOptions = strictOpts,
  ): Either[error.DecodeError, JsonValue] = {
    val fromString = Toon.decode(input, options)
    val fromReader = Toon.decodeFrom(new StringReader(input), options)
    assertEquals(fromReader, fromString)
    fromString
  }

  test("primitive parser leaves [] as a scalar string while structural contexts yield JArray()") {
    assertEquals(PrimitiveParser.parsePrimitiveToken("[]"), JString("[]"))
    assertEquals(PrimitiveParser.parsePrimitiveToken(" \"[]\" "), JString("[]"))

    assertEquals(decodeParity("[]"), Right(JArray(Vector.empty)))
    assertEquals(decodeImmutable("[]", strictOpts), JArray(Vector.empty))
    assertEquals(decodeParity("\"[]\""), Right(JString("[]")))

    val fieldInput = "items: []\nquoted: \"[]\""
    val fieldExpected = JObj(
      VectorMap("items" -> JArray(Vector.empty), "quoted" -> JString("[]"))
    )
    assertEquals(decodeParity(fieldInput), Right(fieldExpected))
    assertEquals(decodeImmutable(fieldInput, strictOpts), fieldExpected)

    val bareListInput = "items[3]:\n  - []\n  - \"[]\"\n  - [1]: x"
    assertEquals(
      decodeParity(bareListInput),
      Right(
        JObj(
          VectorMap(
            "items" -> JArray(
              Vector(JArray(Vector.empty), JString("[]"), JArray(Vector(JString("x"))))
            )
          )
        )
      ),
    )
  }

  test("decodes key: [] on hyphen line and in later fields of list-item objects") {
    val input =
      """items[2]:
        |  - data: []
        |    name: Ada
        |  - name: Bob
        |    data: []""".stripMargin

    val expected = JObj(
      VectorMap(
        "items" -> JArray(
          Vector(
            JObj(VectorMap("data" -> JArray(Vector.empty), "name" -> JString("Ada"))),
            JObj(VectorMap("name" -> JString("Bob"), "data" -> JArray(Vector.empty))),
          )
        )
      )
    )

    assertEquals(decodeParity(input), Right(expected))
  }

  test("decodes unquoted [] as JString in inline arrays and tabular cells across delimiters") {
    delimiters.foreach { delim =>
      val hdrDelim = if (delim == Delimiter.Comma) "" else delim.char.toString
      val sep = delim.char

      val inlineInput = s"a[2$hdrDelim]: []${sep}x"
      val inlineExpected = JObj(VectorMap("a" -> JArray(Vector(JString("[]"), JString("x")))))
      assertEquals(decodeParity(inlineInput), Right(inlineExpected))
      val rootInline = s"[2$hdrDelim]: []${sep}x"
      assertEquals(
        decodeImmutable(rootInline, strictOpts),
        JArray(Vector(JString("[]"), JString("x"))),
      )

      val tabInput = s"rows[2$hdrDelim]{left${sep}right}:\n  []${sep}ok\n  ok$sep[]"
      val tabExpected = JObj(
        VectorMap(
          "rows" -> JArray(
            Vector(
              JObj(VectorMap("left" -> JString("[]"), "right" -> JString("ok"))),
              JObj(VectorMap("left" -> JString("ok"), "right" -> JString("[]"))),
            )
          )
        )
      )
      assertEquals(decodeParity(tabInput), Right(tabExpected))

      val streamed = Vector.newBuilder[(Option[String], Vector[String])]
      val streamRes = Streaming.foreachTabular(new StringReader(tabInput), strictOpts) {
        (k, _, values) => streamed += k -> values
      }
      assertEquals(streamRes, Right(()))
      assertEquals(
        streamed.result(),
        Vector(Some("rows") -> Vector("[]", "ok"), Some("rows") -> Vector("ok", "[]")),
      )
    }
  }

  private val bracketStringGen: Gen[String] =
    Gen.oneOf(
      Gen.const("[]"),
      Gen.const("[0]"),
      Gen.const("[a,b]"),
      Gen.const("a[b]c"),
      for {
        prefix <- Gen.alphaNumStr.map(_.take(4))
        inner <- Gen.oneOf("", "0", "x", "a,b", "c|d", "e\tf")
        suffix <- Gen.alphaNumStr.map(_.take(4))
      } yield s"$prefix[$inner]$suffix",
    )

  property("strings containing brackets round-trip across delimiters with String/Reader parity") {
    forAll(
      Gen.nonEmptyListOf(bracketStringGen).map(_.take(5)),
      Gen.oneOf(delimiters),
    ) { (values, delim) =>
      val inlineObj = JObj(VectorMap("arr" -> JArray(values.map(JString(_)).toVector)))
      val encOpts = EncodeOptions(delimiter = delim)
      val inlineToon = Toon.encode(inlineObj, encOpts).toOption.get
      assertEquals(decodeParity(inlineToon), Right(inlineObj))

      val rowsObj = JObj(
        VectorMap(
          "rows" -> JArray(
            values.zipWithIndex.map {
              case (v, i) =>
                JObj(VectorMap("id" -> JNumber(i), "label" -> JString(v)))
            }.toVector
          )
        )
      )
      val tabToon = Toon.encode(rowsObj, encOpts).toOption.get
      assertEquals(decodeParity(tabToon), Right(rowsObj))
    }
  }

}
