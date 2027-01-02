package io.toonformat.toon4s
package decode

import io.toonformat.toon4s.{Constants => C}
import io.toonformat.toon4s.decode.parsers.{ArrayHeaderInfo, StringLiteralParser}
import io.toonformat.toon4s.error.{DecodeError, ErrorLocation}

/** Reads the rows of a table, with the same checks for [[Decoders]] and [[Streaming]]. */
private[decode] object TabularRows {

  /**
   * The cells of the next row, or None after the last one.
   *
   * @param count
   *   Number of rows read so far
   * @param read
   *   Splits the text of a row, which starts at the location, into its cells
   */
  def next[A](
      header: ArrayHeaderInfo,
      scope: Scope,
      count: Int,
      cursor: LineCursor,
      options: DecodeOptions,
  )(
      read: (String, Delimiter, ErrorLocation) => Vector[A]
  ): Option[Vector[A]] = scope.nextLine(cursor) match {
  case Some(line) if isRow(line.content, header.delimiter) =>
    Validation.validateNextItem(count, header.length, "tabular rows", line.at(0), options)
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
    Some(cells(line, header, read))
  case Some(line) => Scope.reject(line, "Expected a tabular row")
  case None       =>
    Validation
      .assertExpectedCount(
        count,
        header.length,
        "tabular rows",
        cursor.location,
      )(options.strictness)
    None
  }

  /** A line at row depth is a row unless a colon comes before its first delimiter. */
  private def isRow(content: String, delimiter: Delimiter): Boolean = {
    val first = StringLiteralParser.findFirstUnquoted(content, delimiter.char, C.Colon)
    first < 0 || content.charAt(first) == delimiter.char
  }

  // The width is checked in lenient mode too: a missing cell would shift or drop values
  private def cells[A](
      line: ParsedLine,
      header: ArrayHeaderInfo,
      read: (String, Delimiter, ErrorLocation) => Vector[A],
  ): Vector[A] = {
    val at = line.at(0)
    val values = read(line.content, header.delimiter, at)
    if (values.length != header.fields.length)
      throw DecodeError.Range(
        s"Expected ${header.fields.length} tabular row values, but got ${values.length}",
        Some(at),
      )
    values
  }

}
