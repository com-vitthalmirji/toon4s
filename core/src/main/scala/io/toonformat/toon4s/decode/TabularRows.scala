package io.toonformat.toon4s
package decode

import io.toonformat.toon4s.{Constants => C}
import io.toonformat.toon4s.decode.parsers.{ArrayHeaderInfo, StringLiteralParser}
import io.toonformat.toon4s.error.DecodeError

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
