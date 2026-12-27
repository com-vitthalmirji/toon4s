package io.toonformat.toon4s
package encode

import java.io.StringWriter

import io.toonformat.toon4s.decode.parsers.StringLiteralParser
import munit.FunSuite

/** The escapes of spec section 7.1. `quoteAndEscape` and `writeStringLiteral` share them. */
class EscapeSpec extends FunSuite {

  private val controls: List[Char] = ('\u0000' to '\u001f').toList

  private val short: Map[Char, String] =
    Map('\\' -> "\\\\", '"' -> "\\\"", '\n' -> "\\n", '\r' -> "\\r", '\t' -> "\\t")

  // writeStringLiteral adds quotes only where they are needed. The colon makes them necessary
  private def check(text: String, escaped: String): Unit = {
    val expected = "\":" + escaped + "\""
    val out = new StringWriter
    Primitives.writeStringLiteral(s":$text", Delimiter.Comma, out)
    val codes = text.map(c => f"${c.toInt}%04x").mkString(" ")
    assertEquals(Primitives.quoteAndEscape(s":$text"), expected, codes)
    assertEquals(out.toString, expected, codes)
    assertEquals(StringLiteralParser.unescapeString(escaped), text, codes)
  }

  test("the empty string is two quotes") {
    assertEquals(Primitives.quoteAndEscape(""), "\"\"")
  }

  test("backslash, quote, newline, carriage return and tab have a short escape") {
    short.foreach { case (c, escape) => check(s"a${c}b", s"a${escape}b") }
  }

  test("every other control character is written as its code") {
    check("\u0000\u0008\u001b\u001f", "\\u0000\\u0008\\u001b\\u001f")
    controls.filterNot(short.contains).foreach(c => check(s"a${c}b", f"a\\u${c.toInt}%04xb"))
  }

  test("everything else stays as it is") {
    (' ' to Char.MaxValue)
      .filterNot(c => short.contains(c) || c.isSurrogate)
      .foreach(c => check(s"a${c}b", s"a${c}b"))
    List("\ud83d\ude00", "\ud800\udc00", "\udbff\udfff").foreach(pair => check(pair, pair))
  }

  test("escapes next to each other") {
    check("\\\"\n\\n\t\u0001", "\\\\\\\"\\n\\\\n\\t\\u0001")
  }

}
