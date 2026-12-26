package io.toonformat.toon4s
package encode

import java.io.StringWriter

import scala.util.Random

import io.toonformat.toon4s.decode.parsers.StringLiteralParser
import munit.FunSuite

/**
 * The escapes are implemented three times in Primitives: `quoteAndEscape` for a `String`,
 * `escapeString` without the quotes, and `writeEscaped` for a `Writer`. The three must give
 * byte-identical text for every string.
 */
class EscapeEquivalenceSpec extends FunSuite {

  // writeEscaped is private: writeStringLiteral calls it for a string that needs quotes
  private def written(text: String): String = {
    val out = new StringWriter
    Primitives.writeStringLiteral(text, Delimiter.Comma, out)
    out.toString
  }

  private def codeUnits(text: String): String = text.map(c => f"${c.toInt}%04x").mkString(" ")

  // The colon makes the quotes necessary, whatever comes after it
  private def check(text: String): Unit = {
    val value = s":$text"
    val quoted = "\"" + Primitives.escapeString(value) + "\""
    assertEquals(Primitives.quoteAndEscape(value), quoted, s"quoteAndEscape: ${codeUnits(value)}")
    assertEquals(written(value), quoted, s"writeEscaped: ${codeUnits(value)}")
  }

  // Newline, carriage return and tab are among the control characters
  private val special: List[Char] =
    ('\u0000' to '\u001f').toList ++ List('\\', '"', '\u007f', '\u0085', '\u2028')

  // Valid pairs, halves without the other one, and halves in the wrong order
  private val surrogates: List[String] =
    List("\ud83d\ude00", "\ud800\udc00", "\udbff\udfff", "\ud83d", "\ude00", "\ude00\ud83d")

  test("the empty string is written the same") {
    assertEquals(Primitives.escapeString(""), "")
    assertEquals(Primitives.quoteAndEscape(""), "\"\"")
    assertEquals(written(""), "\"\"")
  }

  test("every special character is written the same, alone and next to others") {
    (special.map(_.toString) ++ surrogates).foreach {
      text => List(text, s"a$text", s"${text}a", s"$text$text", s"\\$text\"").foreach(check)
    }
  }

  test("every char is written the same") {
    (Char.MinValue to Char.MaxValue).foreach(c => check(c.toString))
  }

  test("random strings are written the same") {
    val random = new Random(42L)
    def piece(): String = random.nextInt(4) match {
    case 0 => special(random.nextInt(special.length)).toString
    case 1 => surrogates(random.nextInt(surrogates.length))
    case 2 => random.nextInt(0x10000).toChar.toString
    case _ => (' ' + random.nextInt(95)).toChar.toString
    }
    (1 to 50000).foreach(_ => check(Vector.fill(random.nextInt(20))(piece()).mkString))
  }

  // Without this, the three could be wrong in the same way
  test("the decoder reads the escapes back") {
    (special.map(_.toString) ++ surrogates.take(3) ++ List("", "a\\nb", "\\u0041")).foreach {
      text =>
        assertEquals(
          StringLiteralParser.unescapeString(Primitives.escapeString(text)),
          text,
          codeUnits(text),
        )
    }
  }

}
