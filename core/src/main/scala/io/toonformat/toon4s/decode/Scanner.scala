package io.toonformat.toon4s
package decode

import io.toonformat.toon4s.{Constants => C}
import io.toonformat.toon4s.error.{DecodeError, ErrorLocation}

final case class ParsedLine(raw: String, depth: Int, indent: Int, content: String, lineNumber: Int)

final case class BlankLine(lineNumber: Int, indent: Int, depth: Int)

final case class ScanResult(lines: Vector[ParsedLine], blanks: Vector[BlankLine])

final class LineCursor(
    private val lines: Vector[ParsedLine],
    private val blanks: Vector[BlankLine],
) {

  private var idx = 0

  def peek: Option[ParsedLine] = lines.lift(idx)

  def next(): Option[ParsedLine] = {
    val cur = peek
    idx += 1
    cur
  }

  def current: Option[ParsedLine] = if (idx > 0) Some(lines(idx - 1)) else None

  def atEnd: Boolean = idx >= lines.length

  def length: Int = lines.length

  def peekAtDepth(target: Int): Option[ParsedLine] = peek.filter(_.depth == target)

  def hasMoreAtDepth(target: Int): Boolean = peekAtDepth(target).isDefined

  def getBlankLines: Vector[BlankLine] = blanks

  def advance(): Unit = idx += 1

}

object Scanner {

  import java.io.BufferedReader
  import java.io.Reader

  def toParsedLines(src: String, indentSize: Int, strict: Boolean): ScanResult =
    scan(src.split("\n", -1).iterator, indentSize, strict)

  def toParsedLines(reader: Reader, indentSize: Int, strict: Boolean): ScanResult = {
    val in = new BufferedReader(reader)
    scan(Iterator.continually(in.readLine()).takeWhile(_ != null), indentSize, strict)
  }

  private def scan(source: Iterator[String], indentSize: Int, strict: Boolean): ScanResult = {
    // Comment lines are dropped before any line is classified (spec §5.1). Numbering happens
    // first, so the lines that survive keep the line numbers the input gave them and errors
    // still point at the right place in the file.
    val (blanks, lines) = source.zipWithIndex
      .filterNot { case (raw, _) => isCommentLine(raw) }
      .map { case (raw, index) => toLine(raw, index + 1, indentSize, strict) }
      .toVector
      .partitionMap(identity)
    ScanResult(lines, blanks)
  }

  /**
   * A comment line is one whose first character after zero or more spaces is `#` (spec §5.1).
   *
   * Only spaces may precede it, so a tab in the indentation disqualifies the line: the first
   * character that is not a space is then the tab, not the `#`. Dropping these lines before
   * [[toLine]] is what keeps a comment from counting as a blank line, a row, an entry, or a list
   * item, and keeps it from ending the scope it sits in.
   */
  private def isCommentLine(raw: String): Boolean = {
    val first = raw.indexWhere(_ != C.Space)
    first >= 0 && raw.charAt(first) == C.Hash
  }

  /**
   * Splits a line into its depth and its content.
   *
   * Strict mode allows only whole levels of spaces, even on a line without content. In lenient mode
   * a tab counts as one level, and spaces that do not fill a level are ignored.
   */
  private def toLine(
      raw: String,
      lineNumber: Int,
      indentSize: Int,
      strict: Boolean,
  ): Either[BlankLine, ParsedLine] = {
    val indentation = raw.takeWhile(ch => ch == C.Space || ch == C.Tab)
    val tabs = indentation.count(_ == C.Tab)
    val spaces = indentation.length - tabs
    val content = raw.substring(indentation.length).stripSuffix("\r")
    val blank = content.trim.isEmpty

    def reject(message: String, column: Int) =
      throw DecodeError.Syntax(message, Some(ErrorLocation(lineNumber, column, raw)))
    if (strict && tabs > 0)
      reject(
        "Tabs are not allowed in indentation in strict mode",
        indentation.indexOf(C.Tab.toInt) + 1,
      )
    if (strict && !blank && spaces % indentSize != 0)
      reject(
        s"Indentation must be exact multiple of $indentSize, but found $spaces spaces",
        spaces + 1,
      )

    val depth = tabs + spaces / indentSize
    if (blank) Left(BlankLine(lineNumber, indentation.length, depth))
    else Right(ParsedLine(raw, depth, indentation.length, content, lineNumber))
  }

}
