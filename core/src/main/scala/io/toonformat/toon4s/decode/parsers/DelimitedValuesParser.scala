package io.toonformat.toon4s
package decode
package parsers

import scala.annotation.tailrec

import io.toonformat.toon4s.{Delimiter, JsonValue}
import io.toonformat.toon4s.error.{DecodeError, ErrorLocation, MessageText}

/**
 * Parser for delimiter-separated values with quote awareness.
 *
 * ==Design: Single responsibility principle + State machine==
 *
 * This object handles only delimited value parsing:
 *   - Splitting strings on delimiters (respecting quotes)
 *   - Preserving escaped characters within quotes
 *   - Converting values to primitives for tabular data
 *
 * ==State machine==
 * Tracks whether we're inside quotes to know when delimiters are significant:
 *   - Outside quotes: delimiter splits values
 *   - Inside quotes: delimiter is part of the value
 *
 * @example
 *   {{{
 * DelimitedValuesParser.parseDelimitedValues("a,b,c", Delimiter.Comma)
 * // Result: Vector("a", "b", "c")
 *
 * DelimitedValuesParser.parseDelimitedValues("\"a,b\",c", Delimiter.Comma)
 * // Result: Vector("\"a,b\"", "c") - comma inside quotes is preserved
 *   }}}
 */
object DelimitedValuesParser {

  /**
   * Parse a delimited string into a vector of value strings.
   *
   * Spaces around a value are dropped, a tab or an NBSP is part of it.
   *
   * @param input
   *   The input string containing delimited values
   * @param delim
   *   The delimiter to split on
   * @return
   *   Vector of trimmed value strings
   *
   * @example
   *   {{{
   * parseDelimitedValues("1,2,3", Delimiter.Comma)
   * // Vector("1", "2", "3")
   *
   * parseDelimitedValues("a\tb\tc", Delimiter.Tab)
   * // Vector("a", "b", "c")
   *
   * parseDelimitedValues("\"x,y\",z", Delimiter.Comma)
   * // Vector("\"x,y\"", "z") - quoted comma preserved
   *
   * parseDelimitedValues("a,\"b\\\"c\",d", Delimiter.Comma)
   * // Vector("a", "\"b\\\"c\"", "d") - escaped quote preserved
   *   }}}
   */
  def parseDelimitedValues(input: String, delim: Delimiter): Vector[String] =
    parseDelimitedValues(input, delim, None, ErrorLocation.Start)

  /**
   * As above, for an input that starts at `at`. It fails at the first value over the limit instead
   * of keeping it.
   */
  private[decode] def parseDelimitedValues(
      input: String,
      delim: Delimiter,
      maxValues: Option[Int],
      at: ErrorLocation,
  ): Vector[String] =
    split(input, delim, maxValues, at)(input.substring)

  /** The same values as primitives. An error in one of them is at its place in the input. */
  private[decode] def parsePrimitives(
      input: String,
      delim: Delimiter,
      maxValues: Option[Int],
      at: ErrorLocation,
  ): Vector[JsonValue] =
    split(input, delim, maxValues, at) {
      (start, end) => mapTokenToPrimitive(input.substring(start, end), at + start)
    }

  /** Calls `read` with the start and the end of every value, without the spaces around it. */
  private[decode] def split[A](
      input: String,
      delim: Delimiter,
      maxValues: Option[Int],
      at: ErrorLocation,
  )(read: (Int, Int) => A): Vector[A] = {
    @tailrec
    def loop(from: Int, values: Vector[A]): Vector[A] = {
      val start = Token.skipSpaces(input, from)
      maxValues.filter(values.length >= _).foreach { limit =>
        throw DecodeError.Range(s"Exceeded maximum array length of $limit", Some(at + start))
      }
      val next = StringLiteralParser.findUnquotedChar(input, delim.char, from)
      val end = Token.contentEnd(input, start, if (next < 0) input.length else next)
      val withNext = values :+ read(start, end)
      if (next < 0) withNext else loop(next + 1, withNext)
    }

    if (input.isEmpty) Vector.empty else loop(0, Vector.empty)
  }

  /**
   * Map string values to primitive JsonValues for tabular data.
   *
   * ==Validation plan==
   * Only allows primitive types in tabular rows:
   *   - Strings (quoted or unquoted)
   *   - Numbers
   *   - Booleans
   *   - Null
   *
   * Arrays and objects are not allowed in tabular cells.
   *
   * @param values
   *   Vector of string values to convert
   * @return
   *   Vector of JsonValue primitives
   * @throws io.toonformat.toon4s.error.DecodeError.Syntax
   *   if a value is not a primitive (array/object)
   *
   * @example
   *   {{{
   * mapRowValuesToPrimitives(Vector("42", "true", "\"text\""))
   * // Vector(JNumber(42), JBool(true), JString("text"))
   *
   * mapRowValuesToPrimitives(Vector("1", "null", "3.14"))
   * // Vector(JNumber(1), JNull, JNumber(3.14))
   *   }}}
   */
  def mapRowValuesToPrimitives(values: Vector[String]): Vector[JsonValue] =
    values.map(mapTokenToPrimitive)

  /** Parse a single tabular token to a primitive JsonValue, rejecting arrays and objects. */
  def mapTokenToPrimitive(token: String): JsonValue =
    mapTokenToPrimitive(token, ErrorLocation.Start)

  /** As above, for a token that starts at `at`. */
  private[decode] def mapTokenToPrimitive(token: String, at: ErrorLocation): JsonValue =
    PrimitiveParser.parsePrimitiveToken(token, at) match {
    case s: JsonValue.JString => s
    case n: JsonValue.JNumber => n
    case b: JsonValue.JBool   => b
    case JsonValue.JNull      => JsonValue.JNull
    case other                =>
      throw DecodeError.Syntax(
        s"Tabular rows must contain primitive values, but found: ${MessageText.kindOf(other)}",
        Some(at),
      )
    }

}
