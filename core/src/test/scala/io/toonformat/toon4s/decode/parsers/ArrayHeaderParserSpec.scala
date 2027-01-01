package io.toonformat.toon4s.decode.parsers

import io.toonformat.toon4s.Delimiter
import io.toonformat.toon4s.error.DecodeError
import munit.FunSuite

class ArrayHeaderParserSpec extends FunSuite {

  test("parseBracketSegment accepts a length and delimiter without a strictness flag") {
    assertEquals(
      ArrayHeaderParser.parseBracketSegment("5", Delimiter.Comma),
      (5, Delimiter.Comma),
    )
  }

  test("parseBracketSegment rejects malformed segments") {
    intercept[DecodeError.InvalidHeader] {
      ArrayHeaderParser.parseBracketSegment("05", Delimiter.Comma)
    }
  }

  test("deprecated strictness overload delegates to bracket parsing") {
    val method = ArrayHeaderParser.getClass.getMethod(
      "parseBracketSegment",
      classOf[String],
      classOf[Delimiter],
      java.lang.Boolean.TYPE,
    )
    assertEquals(
      method.invoke(ArrayHeaderParser, "5", Delimiter.Comma, java.lang.Boolean.valueOf(true)),
      ArrayHeaderParser.parseBracketSegment("5", Delimiter.Comma),
    )
  }

}
