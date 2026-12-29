package io.toonformat.toon4s
package decode

import io.toonformat.toon4s.{Constants => C}
import io.toonformat.toon4s.decode.parsers.{
  ArrayHeaderInfo,
  DelimitedValuesParser,
  StringLiteralParser,
}
import io.toonformat.toon4s.error.DecodeError
import io.toonformat.toon4s.internal.{ParsedTabularHeader, TabularLayout}

/** Reads the rows of a table, with the same checks for [[Decoders]] and [[Streaming]]. */
private[decode] object TabularRows {

  /**
   * The cells of the next row, or None after the last one.
   *
   * @param count
   *   Number of rows read so far
   */
  def next(
      header: ArrayHeaderInfo,
      scope: Scope,
      count: Int,
      cursor: LineCursor,
      options: DecodeOptions,
  ): Option[Vector[String]] = scope.nextLine(cursor) match {
  case Some(line) if isRow(line.content, header.delimiter) =>
    Validation.validateNextItem(count, header.length, "tabular rows", options)
    if (count > 0)
      cursor.current.filter(_.lineNumber + 1 < line.lineNumber).foreach { previous =>
        Validation.validateNoBlankLinesInRange(
          previous.lineNumber,
          line.lineNumber,
          cursor.getBlankLines,
          "tabular array",
        )(options.strictness)
      }
    cursor.advance()
    Some(cells(line, header))
  case Some(line) => Scope.reject(line, "Expected a tabular row")
  case None       =>
    Validation.assertExpectedCount(count, header.length, "tabular rows")(options.strictness)
    None
  }

  /** Split and validate one keyed entry row per TOON 4.4 §9.5. */
  def parseEntryRow(
      line: ParsedLine,
      header: ParsedTabularHeader,
  ): (String, Vector[String]) = {
    val colonIdx = StringLiteralParser.findUnquotedChar(line.content, C.Colon)
    if (colonIdx < 0)
      Scope.reject(line, "Expected an entry row with ':' in keyed tabular object")
    val rawKey = trimAsciiSpaces(line.content.substring(0, colonIdx))
    val entryKey = parseEntryKey(rawKey, line)
    val cellsText = trimAsciiSpaces(line.content.substring(colonIdx + 1))
    val values =
      if (cellsText.isEmpty) Vector.empty
      else DelimitedValuesParser.parseDelimitedValues(cellsText, header.info.delimiter)
    val expectedWidth = TabularLayout.leafCount(header.fields)
    if (values.length != expectedWidth)
      throw DecodeError.Range(
        s"Expected $expectedWidth keyed entry values, but got ${values.length}",
        Some(Scope.location(line)),
      )
    (entryKey, values)
  }

  private def parseEntryKey(rawKey: String, line: ParsedLine): String =
    if (rawKey.startsWith("\"")) {
      val closing = StringLiteralParser.findClosingQuote(rawKey, 0)
      if (closing < 0 || closing != rawKey.length - 1)
        Scope.reject(line, "Malformed quoted entry key in keyed tabular object")
      StringLiteralParser.unescapeString(rawKey.substring(1, closing))
    } else rawKey

  private def trimAsciiSpaces(s: String): String = {
    var start = 0
    var end = s.length
    while (start < end && s.charAt(start) == C.Space) start += 1
    while (end > start && s.charAt(end - 1) == C.Space) end -= 1
    s.substring(start, end)
  }

  /** A line at row depth is a row unless a colon comes before its first delimiter. */
  private def isRow(content: String, delimiter: Delimiter): Boolean = {
    val first = StringLiteralParser.findFirstUnquoted(content, delimiter.char, C.Colon)
    first < 0 || content.charAt(first) == delimiter.char
  }

  // The width is checked in lenient mode too: a missing cell would shift or drop values
  private def cells(line: ParsedLine, header: ArrayHeaderInfo): Vector[String] = {
    val values = Parser.parseDelimitedValues(line.content, header.delimiter)
    if (values.length != header.fields.length)
      throw DecodeError.Range(
        s"Expected ${header.fields.length} tabular row values, but got ${values.length}",
        Some(Scope.location(line)),
      )
    values
  }

}
