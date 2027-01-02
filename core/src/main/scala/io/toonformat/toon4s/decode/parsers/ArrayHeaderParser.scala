package io.toonformat.toon4s
package decode
package parsers

import scala.annotation.tailrec

import io.toonformat.toon4s.{Constants => C, Delimiter}
import io.toonformat.toon4s.error.{DecodeError, ErrorLocation}
import io.toonformat.toon4s.internal.{
  InlineValues,
  ParsedTabularHeader,
  TabularField,
  TabularLayout,
}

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
  final private case class FieldLevel(
      built: Vector[TabularField],
      seen: Set[String],
      groupName: String,
      groupQuoted: Boolean,
  )

  sealed private trait FieldParseState

  final private case class ReadField(
      pos: Int,
      built: Vector[TabularField],
      seen: Set[String],
      parents: List[FieldLevel],
  ) extends FieldParseState

  final private case class CloseGroup(
      completed: Vector[TabularField],
      pos: Int,
      parents: List[FieldLevel],
  ) extends FieldParseState

  def parseArrayHeaderLine(
      content: String,
      defaultDelim: Delimiter,
      isStrict: Boolean = false,
  ): Option[(ArrayHeaderInfo, Option[String])] =
    parseHeaderLine(content, defaultDelim, isStrict, ErrorLocation.Start).map {
      case (parsed, inline) => parsed.info -> inline.map(_.text)
    }

  /** As above, for a content that starts at `at`, and with the tree of the fields. */
  private[toon4s] def parseHeaderLine(
      content: String,
      defaultDelim: Delimiter,
      isStrict: Boolean,
      at: ErrorLocation,
  ): Option[(ParsedTabularHeader, Option[InlineValues])] = {
    def reject(message: String, index: Int): Nothing = malformed(message, at + index)

    val open = bracketStart(content)
    if (open < 0) None
    else {
      val close = content.indexOf(C.CloseBracket.toInt, open)
      if (close < 0) reject("The bracket segment is not closed", open)
      val segment = content.substring(open + 1, close)
      if (StringLiteralParser.findUnquotedChar(segment, C.Colon) >= 0)
        reject("Invalid array length", open + 1)

      // The colon that makes this a header is not in the brackets, so something follows them
      (readBracketSegment(segment, defaultDelim), content.charAt(close + 1)) match {
      case (Left(_), _) if !isStrict                           => None
      case (Left(message), _)                                  => reject(message, open + 1)
      case (Right((length, delimiter)), C.Colon | C.OpenBrace) =>
        val key = parseHeaderKey(content.substring(0, open), at)
        val (fieldTree, hasExplicitFields, colon) =
          parseFieldList(content, close + 1, delimiter, isStrict, at)
        val from = Token.skipSpaces(content, colon + 1)
        val inline =
          if (from == content.length) None
          else Some(InlineValues(Token.trimEnd(content.substring(from)), at + from))
        if (hasExplicitFields && inline.nonEmpty)
          reject("A header with a field list cannot have values on the same line", from)
        val info = ArrayHeaderInfo(key, length, delimiter, TabularLayout.leafNames(fieldTree))
        Some(ParsedTabularHeader(info, fieldTree, hasExplicitFields) -> inline)
      case (_, C.Space | C.Tab) =>
        reject("Whitespace after the bracket segment is not allowed", close + 1)
      case _ if isStrict =>
        reject(
          "Content between bracket segment and colon is not allowed in strict mode",
          close + 1,
        )
      case _ => None
      }
    }
  }

  private def malformed(message: String, at: ErrorLocation): Nothing =
    throw DecodeError.InvalidHeader(message, Some(at))

  /** Index of the `[` that makes this line a header, or -1. */
  private def bracketStart(content: String): Int =
    if (content.indexOf(C.OpenBracket.toInt) < 0) -1
    else {
      val first = StringLiteralParser.findFirstUnquoted(content, C.OpenBracket, C.Colon)
      val isHeader = first >= 0 && content.charAt(first) == C.OpenBracket &&
        StringLiteralParser.findUnquotedChar(content, C.Colon) >= 0
      if (isHeader) first else -1
    }

  private def parseHeaderKey(token: String, at: ErrorLocation): Option[String] =
    if (token.isEmpty) None
    else if (token.last == C.Space || token.last == C.Tab)
      malformed(
        "Whitespace between a key and its bracket segment is not allowed",
        at + (token.length - 1),
      )
    else Some(StringLiteralParser.parseStringLiteral(token, at))

  private def isOtherDelimiter(ch: Char, active: Delimiter): Boolean =
    (ch == C.Comma || ch == C.Tab || ch == C.Pipe) && ch != active.char

  private def decodeFieldName(raw: String, at: ErrorLocation): (String, Boolean) =
    (StringLiteralParser.parseStringLiteral(raw, at), raw.charAt(0) == C.DQuote)

  /**
   * Parse the field list (with arbitrary nested field groups), if there is one.
   *
   * @return
   *   The field tree, whether a `{...}` segment was present, and the position of the colon
   */
  private def parseFieldList(
      content: String,
      start: Int,
      delimiter: Delimiter,
      isStrict: Boolean,
      at: ErrorLocation,
  ): (Vector[TabularField], Boolean, Int) =
    if (content.charAt(start) != C.OpenBrace) (Vector.empty, false, start)
    else {
      val len = content.length
      val delimChar = delimiter.char

      def reject(message: String, index: Int): Nothing = malformed(message, at + index)

      def checkUnique(seen: Set[String], name: String, index: Int): Unit =
        if (isStrict && seen.contains(name))
          reject(s"Duplicate field name '$name' in the field list", index)

      @tailrec
      def step(state: FieldParseState): (Vector[TabularField], Int) = state match {
      case ReadField(rawPos, built, seen, parents) =>
        val pos = Token.skipSpaces(content, rawPos)
        if (pos >= len) reject("The field list is not closed", len)
        val ch = content.charAt(pos)
        if (ch == C.CloseBrace || ch == delimChar)
          reject("A field list needs a name in every place", pos)
        else if (ch == C.OpenBrace)
          reject("Field group must have a field name before '{'", pos)
        else if (isOtherDelimiter(ch, delimiter))
          reject(
            "Delimiter mismatch: bracket and field-list segments must use the same delimiter",
            pos,
          )
        else {
          var i = pos
          var inQuotes = false
          var escaped = false
          var done = false
          var tokenEnd = -1
          var sep: Char = '\u0000'
          while (i < len && !done) {
            val cur = content.charAt(i)
            if (inQuotes) {
              if (escaped) escaped = false
              else if (cur == C.Backslash) escaped = true
              else if (cur == C.DQuote) inQuotes = false
            } else {
              if (cur == C.DQuote) inQuotes = true
              else if (cur == delimChar || cur == C.OpenBrace || cur == C.CloseBrace) {
                done = true
                tokenEnd = i
                sep = cur
              } else if (isOtherDelimiter(cur, delimiter)) {
                reject(
                  "Delimiter mismatch: bracket and field-list segments must use the same delimiter",
                  i,
                )
              }
            }
            i += 1
          }
          if (!done) {
            if (inQuotes)
              throw DecodeError
                .Syntax("Unterminated quoted field name in array header", Some(at + len))
            else reject("The field list is not closed", len)
          }

          if (sep == C.OpenBrace) {
            if (content.charAt(tokenEnd - 1) == C.Space)
              reject(
                "Whitespace between a field name and its nested field group is not allowed",
                tokenEnd - 1,
              )
            val rawSlice = content.substring(pos, tokenEnd)
            val (fieldName, isQuoted) = decodeFieldName(rawSlice, at + pos)
            checkUnique(seen, fieldName, pos)
            val level = FieldLevel(built, seen + fieldName, fieldName, isQuoted)
            step(ReadField(tokenEnd + 1, Vector.empty, Set.empty, level :: parents))
          } else {
            var trimEnd = tokenEnd
            while (trimEnd > pos && content.charAt(trimEnd - 1) == C.Space) trimEnd -= 1
            val rawSlice = content.substring(pos, trimEnd)
            val (fieldName, isQuoted) = decodeFieldName(rawSlice, at + pos)
            checkUnique(seen, fieldName, pos)
            val nextBuilt = built :+ TabularField.Leaf(fieldName, isQuoted)
            val nextSeen = seen + fieldName
            if (sep == delimChar)
              step(ReadField(tokenEnd + 1, nextBuilt, nextSeen, parents))
            else
              step(CloseGroup(nextBuilt, tokenEnd + 1, parents))
          }
        }

      case CloseGroup(completed, afterClosePos, parents) =>
        parents match {
        case Nil =>
          (completed, afterClosePos)
        case FieldLevel(pBuilt, pSeen, groupName, groupQuoted) :: rest =>
          val group = TabularField.Group(groupName, completed, groupQuoted)
          val nextPBuilt = pBuilt :+ group
          val nextPos = Token.skipSpaces(content, afterClosePos)
          if (nextPos >= len) reject("The field list is not closed", len)
          val ch = content.charAt(nextPos)
          if (ch == delimChar)
            step(ReadField(nextPos + 1, nextPBuilt, pSeen, rest))
          else if (ch == C.CloseBrace)
            step(CloseGroup(nextPBuilt, nextPos + 1, rest))
          else if (isOtherDelimiter(ch, delimiter))
            reject(
              "Delimiter mismatch: bracket and field-list segments must use the same delimiter",
              nextPos,
            )
          else
            reject(s"Unexpected character after nested field group '$groupName'", nextPos)
        }
      }

      val (tree, afterBrace) = step(ReadField(start + 1, Vector.empty, Set.empty, Nil))
      if (afterBrace >= len || content.charAt(afterBrace) != C.Colon)
        reject("Expected a colon after the field list", afterBrace)
      (tree, true, afterBrace)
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
    parseBracketSegment(seg, defaultDelim, ErrorLocation.Start)

  /** As above, for a segment that starts at `at`. */
  private[decode] def parseBracketSegment(
      seg: String,
      defaultDelim: Delimiter,
      at: ErrorLocation,
  ): (Int, Delimiter) =
    readBracketSegment(seg, defaultDelim).fold(malformed(_, at), identity)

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
    else if (digits.isEmpty || !digits.forall(isAsciiDigit)) Left("Invalid array length")
    else if (digits.length > 1 && digits.startsWith("0"))
      Left("Array length with leading zeros is not allowed")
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
  def isArrayHeaderAfterHyphen(content: String): Boolean = {
    val colon = StringLiteralParser.findUnquotedChar(content, C.Colon)
    colon >= 0 && Token.trim(content).startsWith("[")
  }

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
