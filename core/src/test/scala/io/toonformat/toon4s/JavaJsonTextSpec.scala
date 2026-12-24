package io.toonformat.toon4s

import io.toonformat.toon4s.error.{DecodeError, EncodeError}
import munit.FunSuite

/** JSON text to TOON and back, called from Java through JavaQuickstart where a value is expected. */
class JavaJsonTextSpec extends FunSuite {

  private val json = """{"users":[{"id":1,"name":"Ada"},{"id":2,"name":"Bob"}],"next":null}"""

  private val toon = "users[2]{id,name}:\n  1,Ada\n  2,Bob\nnext: null"

  test("JSON text becomes TOON, and TOON becomes the same JSON text") {
    assertEquals(JavaQuickstart.fromJson(json), toon)
    assertEquals(JavaQuickstart.toJson(toon), json)
  }

  test("fields keep their order and numbers their exact value") {
    val exact = """{"z":123456789012345678901234567890,"a":0.12345678901234567890123,"m":-7}"""
    assertEquals(
      JavaQuickstart.fromJson(exact),
      "z: 123456789012345678901234567890\na: 0.12345678901234567890123\nm: -7",
    )
    assertEquals(JavaQuickstart.toJson(JavaQuickstart.fromJson(exact)), exact)
  }

  test("a root that is not an object works too") {
    List("null", "true", "1.5", "\"text\"", "[]", "{}", "[1,\"a\",null]").foreach {
      text => assertEquals(JavaQuickstart.toJson(JavaQuickstart.fromJson(text)), text)
    }
  }

  test("the given options are used") {
    val piped = EncodeOptions(indent = 4, delimiter = Delimiter.Pipe)
    assertEquals(
      JavaQuickstart.fromJson(json, piped),
      "users[2|]{id|name}:\n    1|Ada\n    2|Bob\nnext: null",
    )
    val tooFew = "tags[3]: a,b"
    assert(!JToon4s.decodeToJson(tooFew).isSuccess)
    val lenient = DecodeOptions(strictness = Strictness.Lenient)
    assertEquals(JavaQuickstart.toJson(tooFew, lenient), """{"tags":["a","b"]}""")
  }

  test("malformed JSON is an EncodeError") {
    List("", "{\"a\":", "{\"a\":1} x", "nope").foreach {
      text =>
        val result = JToon4s.encodeJson(text)
        assert(!result.isSuccess, text)
        result.getError match {
        case EncodeError.Normalization(message) =>
          assert(message.startsWith("Invalid JSON input: "), message)
          val fromJava = intercept[IllegalArgumentException](JavaQuickstart.fromJson(text))
          assertEquals(fromJava.getMessage, message)
        case other => fail(s"expected an EncodeError.Normalization, got $other")
        }
    }
  }

  test("malformed TOON is the DecodeError that decode returns") {
    val malformed = "key: value\n\tnested: wrong"
    val result = JToon4s.decodeToJson(malformed)
    assert(!result.isSuccess)
    assertEquals[DecodeError, DecodeError](result.getError, JToon4s.decode(malformed).getError)
    val fromJava = intercept[IllegalArgumentException](JavaQuickstart.toJson(malformed))
    assertEquals(fromJava.getMessage, result.getError.getMessage)
  }

  test("encode still writes a String that holds JSON as one TOON string") {
    assertEquals(JToon4s.encode("{\"a\":1}").getValue, "\"{\\\"a\\\":1}\"")
  }

}
