package io.toonformat.toon4s
package decode
package parsers

import io.toonformat.toon4s.{Constants => C}
import io.toonformat.toon4s.JsonValue
import io.toonformat.toon4s.error.ErrorLocation

/**
 * Parser for primitive values (strings, numbers, booleans, null).
 *
 * ==Design: Single responsibility principle + Pattern matching==
 *
 * This object handles only primitive value parsing:
 *   - Detecting value types (numeric, boolean, null, string)
 *   - Converting strings to appropriate JsonValue types
 *   - Handling quoted vs unquoted strings
 *
 * ==Type detection plan==
 *   1. Empty/whitespace → empty string 2. Starts with `"` → quoted string 3. Matches boolean/null
 *      literals → JBool/JNull 4. Matches numeric pattern → JNumber 5. Everything else → unquoted
 *      string
 *
 * @example
 *   {{{
 * PrimitiveParser.parsePrimitiveToken("42")          // JNumber(42)
 * PrimitiveParser.parsePrimitiveToken("true")        // JBool(true)
 * PrimitiveParser.parsePrimitiveToken("\"hello\"")   // JString("hello")
 * PrimitiveParser.parsePrimitiveToken("null")        // JNull
 *   }}}
 */
object PrimitiveParser {

  /**
   * Parse a primitive token into a JsonValue.
   *
   * ==Pattern matching for type detection==
   * Uses guards and predicates to determine the appropriate type.
   *
   * @param token
   *   The token string to parse
   * @return
   *   The corresponding JsonValue (JString, JNumber, JBool, or JNull)
   *
   * @example
   *   {{{
   * parsePrimitiveToken("123")       // JNumber(BigDecimal(123))
   * parsePrimitiveToken("3.14")      // JNumber(BigDecimal(3.14))
   * parsePrimitiveToken("true")      // JBool(true)
   * parsePrimitiveToken("false")     // JBool(false)
   * parsePrimitiveToken("null")      // JNull
   * parsePrimitiveToken("\"text\"")  // JString("text")
   * parsePrimitiveToken("text")      // JString("text")
   *   }}}
   */
  def parsePrimitiveToken(token: String): JsonValue =
    parsePrimitiveToken(token, ErrorLocation.Start)

  /** As above, for a token that starts at `at`. */
  private[decode] def parsePrimitiveToken(token: String, at: ErrorLocation): JsonValue = {
    val trimmed = Token.trim(token)

    // Empty string case
    if (trimmed.isEmpty) JsonValue.JString("")

    // Quoted string case
    else if (trimmed.headOption.contains('"'))
      JsonValue.JString(StringLiteralParser.parseStringLiteral(token, at))

    // Boolean/null literal case
    else if (isBooleanOrNullLiteral(trimmed))
      trimmed match {
      case C.TrueLiteral  => JsonValue.JBool(true)
      case C.FalseLiteral => JsonValue.JBool(false)
      case _              => JsonValue.JNull
      }

    // Numeric case
    else if (isNumericLiteral(trimmed)) {
      val bd = BigDecimal(trimmed)
      // Normalize -0 to 0 for canonical representation
      val norm = if (bd == BigDecimal(0) && trimmed.startsWith("-")) BigDecimal(0) else bd
      JsonValue.JNumber(norm)
    }

    // Default: unquoted string
    else JsonValue.JString(trimmed)
  }

  /**
   * Check if a value is a boolean or null literal.
   *
   * ==Pure predicate function==
   * Simple equality check, no side effects.
   *
   * @param value
   *   The string value to check
   * @return
   *   true if the value is "true", "false", or "null"
   *
   * @example
   *   {{{
   * isBooleanOrNullLiteral("true")   // true
   * isBooleanOrNullLiteral("false")  // true
   * isBooleanOrNullLiteral("null")   // true
   * isBooleanOrNullLiteral("123")    // false
   *   }}}
   */
  private def isBooleanOrNullLiteral(value: String): Boolean =
    value == C.TrueLiteral || value == C.FalseLiteral || value == C.NullLiteral

  /**
   * Regex pattern for numeric literals.
   *
   * Matches:
   *   - Optional negative sign
   *   - Integer part (one or more digits)
   *   - Optional decimal part (dot followed by digits)
   *   - Optional exponent (e/E followed by optional sign and digits)
   *
   * Examples: `42`, `-3.14`, `1.23e10`, `-5.67E-8`
   */
  /**
   * Check if a token represents a valid numeric literal.
   *
   * Equivalent to the grammar `^-?[0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?$` with leading zeros
   * rejected (so "007" is not a number but "0.7" is). Implemented as a single character scan
   * instead of a regex so no Matcher is allocated per token on the decode hot path.
   *
   * @example
   *   {{{
   * isNumericLiteral("42")       // true
   * isNumericLiteral("-3.14")    // true
   * isNumericLiteral("1.23e10")  // true
   * isNumericLiteral("007")      // false (leading zero)
   * isNumericLiteral("0.7")      // true (valid decimal)
   * isNumericLiteral("abc")      // false
   *   }}}
   */
  private def isNumericLiteral(token: String): Boolean = {
    val n = token.length
    if (n == 0) false
    else {
      var i = 0
      if (token.charAt(0) == '-') i += 1
      val intStart = i
      while (i < n && isAsciiDigit(token.charAt(i))) i += 1
      val intLen = i - intStart
      if (intLen == 0) false
      else if (intLen >= 2 && token.charAt(intStart) == '0') false // leading zero
      else {
        var ok = true
        if (i < n && token.charAt(i) == '.') {
          i += 1
          val fracStart = i
          while (i < n && isAsciiDigit(token.charAt(i))) i += 1
          if (i == fracStart) ok = false
        }
        if (ok && i < n && (token.charAt(i) == 'e' || token.charAt(i) == 'E')) {
          i += 1
          if (i < n && (token.charAt(i) == '+' || token.charAt(i) == '-')) i += 1
          val expStart = i
          while (i < n && isAsciiDigit(token.charAt(i))) i += 1
          if (i == expStart) ok = false
        }
        ok && i == n
      }
    }
  }

  private def isAsciiDigit(c: Char): Boolean = c >= '0' && c <= '9'

}
