package io.toonformat.toon4s
package decode
package parsers

import io.toonformat.toon4s.{Constants => C, Delimiter}
import io.toonformat.toon4s.error.DecodeError

/**
 * Parser for TOON array headers.
 *
 * ==Design: Single responsibility principle + Parser combinators==
 *
 * This object handles only array header parsing:
 *   - Extracting key names
 *   - Parsing bracket segments `[N]`, `[N\t]`, etc.
 *   - Parsing field lists `{field1,field2}`
 *   - Finding inline values after colon
 *
 * ==Header Syntax==
 * {{{
 * key[length]delim{fields}: inline_values
 * ^   ^       ^     ^        ^
 * |   |       |     |        optional inline values
 * |   |       |     optional field names
 * |   |       optional delimiter marker
 * |   required length
 * optional key name
 * }}}
 *
 * @example
 *   {{{
 * ArrayHeaderParser.parseArrayHeaderLine("arr[3]: 1,2,3", Delimiter.Comma)
 * // Some((ArrayHeaderInfo(Some("arr"), 3, Comma, Nil), Some("1,2,3")))
 *
 * ArrayHeaderParser.parseArrayHeaderLine("users[2]{id,name}:", Delimiter.Comma)
 * // Some((ArrayHeaderInfo(Some("users"), 2, Comma, List("id","name")), None))
 *   }}}
 */
object ArrayHeaderParser {

  /**
   * Parse an array header line.
   *
   * A line is a header if its first `[` comes before its first colon, not counting quoted text.
   * Such a line has to follow the header grammar (spec §6), or it is an error.
   *
   * Lenient mode keeps one exception from TOON 3.3: if the brackets do not hold a length, or are
   * followed by more text, the line is an ordinary field and the brackets are part of its key.
   *
   * @param content
   *   The line content to parse
   * @param defaultDelim
   *   Default delimiter if not specified in header
   * @return
   *   Option of (header info, optional inline values after colon)
   * @throws io.toonformat.toon4s.error.DecodeError.InvalidHeader
   *   if the header is malformed
   *
   * @example
   *   {{{
   * parseArrayHeaderLine("data[5]: a,b,c,d,e", Delimiter.Comma)
   * // Some((ArrayHeaderInfo(...), Some("a,b,c,d,e")))
   *
   * parseArrayHeaderLine("[3\t]:", Delimiter.Comma)
   * // Some((ArrayHeaderInfo(..., Delimiter.Tab, ...), None))
   *
   * parseArrayHeaderLine("not an array", Delimiter.Comma)
   * // None
   *   }}}
   */
  def parseArrayHeaderLine(
      content: String,
      defaultDelim: Delimiter,
      isStrict: Boolean = false,
  ): Option[(ArrayHeaderInfo, Option[String])] = {
    val open = bracketStart(content)
    if (open < 0) None
    else {
      val close = content.indexOf(C.CloseBracket.toInt, open)
      if (close < 0) malformed("The bracket segment is not closed")
      val segment = content.substring(open + 1, close)
      if (StringLiteralParser.findUnquotedChar(segment, C.Colon) >= 0)
        malformed(s"Invalid array length: $segment")

      // The colon that makes this a header is not in the brackets, so something follows them
      (readBracketSegment(segment, defaultDelim), content.charAt(close + 1)) match {
      case (Left(_), _) if !isStrict                           => None
      case (Left(message), _)                                  => malformed(message)
      case (Right((length, delimiter)), C.Colon | C.OpenBrace) =>
        val key = parseHeaderKey(content.substring(0, open))
        val (fields, colon) = parseFieldList(content, close + 1, delimiter, isStrict)
        val inline = Some(content.substring(colon + 1).trim).filter(_.nonEmpty)
        if (fields.nonEmpty && inline.nonEmpty)
          malformed("A header with a field list cannot have values on the same line")
        Some(ArrayHeaderInfo(key, length, delimiter, fields) -> inline)
      case (_, C.Space | C.Tab) =>
        malformed("Whitespace after the bracket segment is not allowed")
      case _ if isStrict =>
        malformed("Content between bracket segment and colon is not allowed in strict mode")
      case _ => None
      }
    }
  }

  private def malformed(message: String): Nothing = throw DecodeError.InvalidHeader(message)

  /** Index of the `[` that makes this line a header, or -1. */
  private def bracketStart(content: String): Int =
    if (content.indexOf(C.OpenBracket.toInt) < 0) -1
    else {
      val first = StringLiteralParser.findFirstUnquoted(content, C.OpenBracket, C.Colon)
      val isHeader = first >= 0 && content.charAt(first) == C.OpenBracket &&
        StringLiteralParser.findUnquotedChar(content, C.Colon) >= 0
      if (isHeader) first else -1
    }

  private def parseHeaderKey(token: String): Option[String] =
    if (token.isEmpty) None
    else if (token.last == C.Space || token.last == C.Tab)
      malformed("Whitespace between a key and its bracket segment is not allowed")
    else Some(StringLiteralParser.parseStringLiteral(token))

  /**
   * Parse the field list, if there is one.
   *
   * @return
   *   The field names, and the position of the colon that ends the header
   */
  private def parseFieldList(
      content: String,
      start: Int,
      delimiter: Delimiter,
      isStrict: Boolean,
  ): (List[String], Int) =
    if (content.charAt(start) != C.OpenBrace) (Nil, start)
    else {
      val list = content.substring(start + 1)
      val end = StringLiteralParser.findFirstUnquoted(list, C.OpenBrace, C.CloseBrace)
      if (end < 0) malformed("The field list is not closed")
      if (list.charAt(end) == C.OpenBrace) malformed("Nested field groups are not supported")
      if (!list.startsWith(":", end + 1)) malformed("Expected a colon after the field list")
      (parseFieldNames(list.substring(0, end), delimiter, isStrict), start + 1 + end + 1)
    }

  private def parseFieldNames(
      segment: String,
      delimiter: Delimiter,
      isStrict: Boolean,
  ): List[String] = {
    val otherDelimiters =
      List(Delimiter.Comma, Delimiter.Tab, Delimiter.Pipe).filter(_ != delimiter)
    if (otherDelimiters.exists(d => StringLiteralParser.findUnquotedChar(segment, d.char) >= 0))
      malformed(
        "Delimiter mismatch: bracket and field-list segments must use the same delimiter"
      )
    val tokens = DelimitedValuesParser.parseDelimitedValues(segment, delimiter)
    if (tokens.isEmpty || tokens.exists(_.isEmpty))
      malformed("A field list needs a name in every place")
    val names = tokens.map(StringLiteralParser.parseStringLiteral).toList
    if (isStrict && names.distinct.size != names.size)
      malformed(s"Duplicate field name '${names.diff(names.distinct).head}' in the field list")
    names
  }

  /**
   * Parse the bracket segment to extract length and delimiter.
   *
   * ==Pattern matching for configuration parsing==
   *
   * Bracket segment syntax:
   *   - `5` → length 5, default delimiter
   *   - `5\t` → length 5, tab delimiter
   *   - `5|` → length 5, pipe delimiter
   *
   * @param seg
   *   The string inside brackets
   * @param defaultDelim
   *   Default delimiter to use
   * @return
   *   Tuple of (length, delimiter)
   * @throws io.toonformat.toon4s.error.DecodeError.InvalidHeader
   *   if length is not a valid integer
   *
   * @example
   *   {{{
   * parseBracketSegment("5", Delimiter.Comma)
   * // (5, Delimiter.Comma)
   *
   * parseBracketSegment("3\t", Delimiter.Comma)
   * // (3, Delimiter.Tab)
   *
   * parseBracketSegment("7|", Delimiter.Comma)
   * // (7, Delimiter.Pipe)
   *   }}}
   */
  def parseBracketSegment(
      seg: String,
      defaultDelim: Delimiter,
      isStrict: Boolean = false,
  ): (Int, Delimiter) =
    readBracketSegment(seg, defaultDelim).fold(malformed, identity)

  private def readBracketSegment(
      seg: String,
      defaultDelim: Delimiter,
  ): Either[String, (Int, Delimiter)] = {
    val (digits, delimiter) = seg.lastOption match {
    case Some(C.Tab)  => (seg.init, Delimiter.Tab)
    case Some(C.Pipe) => (seg.init, Delimiter.Pipe)
    case _            => (seg, defaultDelim)
    }
    if (seg.startsWith("#"))
      Left("[#N] length-marker syntax was removed in spec v2.0 and is not valid")
    else if (digits.isEmpty || !digits.forall(isAsciiDigit)) Left(s"Invalid array length: $seg")
    else if (digits.length > 1 && digits.startsWith("0"))
      Left(s"Array length with leading zeros is not allowed: [$seg]")
    // A length over the Int range is more than the decoder can hold, so the count cannot match
    else Right((digits.toIntOption.getOrElse(Int.MaxValue), delimiter))
  }

  // Not Character.isDigit, which also accepts the digits of other scripts
  private def isAsciiDigit(ch: Char): Boolean = ch >= '0' && ch <= '9'

  /**
   * Check if content after a list hyphen is an array header.
   *
   * ==Predicate function for type detection==
   *
   * Used to distinguish between:
   *   - `- [3]: 1,2,3` (array item)
   *   - `- key: value` (object field)
   *
   * @param content
   *   Content after the `- ` prefix
   * @return
   *   true if content starts with `[` and contains an unquoted `:`
   *
   * @example
   *   {{{
   * isArrayHeaderAfterHyphen("[3]: 1,2,3")  // true
   * isArrayHeaderAfterHyphen("key: value")  // false
   * isArrayHeaderAfterHyphen("[no colon")   // false
   *   }}}
   */
  def isArrayHeaderAfterHyphen(content: String): Boolean =
    content.trim.startsWith("[") && StringLiteralParser.findUnquotedChar(content, C.Colon) != -1

  /**
   * Check if content after a list hyphen is an object field.
   *
   * ==Predicate function for type detection==
   *
   * @param content
   *   Content after the `- ` prefix
   * @return
   *   true if content contains an unquoted `:`
   *
   * @example
   *   {{{
   * isObjectFirstFieldAfterHyphen("name: Alice")  // true
   * isObjectFirstFieldAfterHyphen("just text")    // false
   *   }}}
   */
  def isObjectFirstFieldAfterHyphen(content: String): Boolean =
    StringLiteralParser.findUnquotedChar(content, C.Colon) != -1

}
