package io.toonformat.toon4s

import java.io.StringWriter

import scala.collection.immutable.VectorMap

import io.toonformat.toon4s.EncodeReplacement.{Json => JsonReplacement, RawString}
import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.error.EncodeError
import munit.FunSuite

class EncodeReplacerSpec extends FunSuite {

  test("replacer receives root and nested paths, and can omit fields and array elements") {
    val value = JObj(
      VectorMap(
        "drop" -> JString("root"),
        "rootValue" -> JString("before"),
        "scores" -> JArray(Vector(JNumber(1))),
        "outer" -> JObj(
          VectorMap(
            "drop" -> JBool(true),
            "rows" -> JArray(
              Vector(
                JObj(VectorMap("name" -> JString("Ada"))),
                JObj(VectorMap("name" -> JString("Bob"))),
              )
            ),
          )
        ),
      )
    )
    var sawRoot = false
    var sawDeepPath = false
    val deepNamePath = List(
      PathSegment.Field("outer"),
      PathSegment.Field("rows"),
      PathSegment.Index(0),
      PathSegment.Field("name"),
    )
    val secondRowPath = List(
      PathSegment.Field("outer"),
      PathSegment.Field("rows"),
      PathSegment.Index(1),
    )
    val scorePath = List(PathSegment.Field("scores"), PathSegment.Index(0))
    val replacer: EncodeReplacer = (key, current, path) => {
      if (key.isEmpty && path.isEmpty) sawRoot = true
      if (path == deepNamePath) sawDeepPath = true
      if (key == "drop") None
      else if (key == "rootValue") Some(JsonReplacement(JString("after")))
      else if (path == scorePath) Some(JsonReplacement(JNumber(2)))
      else if (path == deepNamePath) Some(JsonReplacement(JString("Grace")))
      else if (path == secondRowPath) None
      else Some(JsonReplacement(current))
    }

    val encoded = Toon.encode(value, EncodeOptions(replacer = Some(replacer))).toOption.get
    val decoded = Toon.decode(encoded).toOption.get
    assert(sawRoot)
    assert(sawDeepPath)
    assertEquals(
      decoded,
      JObj(
        VectorMap(
          "rootValue" -> JString("after"),
          "scores" -> JArray(Vector(JNumber(2))),
          "outer" -> JObj(
            VectorMap(
              "rows" -> JArray(Vector(JObj(VectorMap("name" -> JString("Grace")))))
            )
          ),
        )
      ),
    )
  }

  test("RawString emits a primitive without quoting") {
    val value = JObj(VectorMap("number" -> JString("42"), "flag" -> JString("true")))
    val options = EncodeOptions(replacer = Some {
      (key, current, _) =>
        if (key == "number") Some(RawString("42"))
        else if (key == "flag") Some(RawString("true"))
        else Some(JsonReplacement(current))
    })

    assertEquals(Toon.encode(value, options), Right("number: 42\nflag: true"))
  }

  test("raw placeholder restoration does not rescan substituted content") {
    val value = JObj(VectorMap("first" -> JString("x"), "second" -> JString("y")))
    val rawValue = io.toonformat.toon4s.encode.Primitives.encodeStringLiteral(
      "\u0000toon4s-raw-1\u0000",
      Delimiter.Comma,
    )
    val options = EncodeOptions(replacer = Some {
      (key, current, _) =>
        if (key == "first") Some(RawString(rawValue))
        else if (key == "second") Some(RawString("true"))
        else Some(JsonReplacement(current))
    })

    assertEquals(
      Toon.encode(value, options),
      Right(s"first: $rawValue\nsecond: true"),
    )
  }

  test("RawString returned for a container is ignored") {
    val value = JObj(VectorMap("items" -> JArray(Vector(JNumber(1)))))
    val options = EncodeOptions(replacer = Some {
      (_, current, _) =>
        current match {
        case _: JArray => Some(RawString("ignored"))
        case _         => Some(JsonReplacement(current))
        }
    })

    assertEquals(Toon.encode(value, options), Right("items[1]: 1"))
  }

  test("RawString with a comment-marker line returns an EncodeError") {
    val value = JObj(VectorMap("text" -> JString("safe")))
    val options = EncodeOptions(replacer = Some {
      (key, current, _) =>
        if (key == "text") Some(RawString("first line\n#comment"))
        else Some(JsonReplacement(current))
    })

    assert(Toon.encode(value, options).left.toOption.get.isInstanceOf[EncodeError.InvalidRawString])
  }

  test("encodeTo applies omission and raw replacement") {
    val value = JObj(VectorMap("drop" -> JString("x"), "value" -> JString("true")))
    val options = EncodeOptions(replacer = Some {
      (key, current, _) =>
        if (key == "drop") None
        else if (key == "value") Some(RawString("true"))
        else Some(JsonReplacement(current))
    })
    val writer = new StringWriter()

    assertEquals(Toon.encodeTo(value, writer, options), Right(()))
    assertEquals(writer.toString, "value: true")
  }

}
