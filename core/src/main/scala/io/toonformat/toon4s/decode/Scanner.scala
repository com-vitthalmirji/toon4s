package io.toonformat.toon4s
package decode

import scala.annotation.tailrec

import io.toonformat.toon4s.{Constants => C}
import io.toonformat.toon4s.decode.parsers.Token
import io.toonformat.toon4s.error.{DecodeError, ErrorLocation}
import io.toonformat.toon4s.internal.UnicodeText

final case class ParsedLine(
    raw: String,
    depth: Int,
    indent: Int,
    content: String,
    lineNumber: Int,
) {

  /** Where the character at `index` of the content is in the document. */
  private[decode] def at(index: Int): ErrorLocation =
    ErrorLocation(lineNumber, indent + index + 1)

}

final case class BlankLine(lineNumber: Int, indent: Int, depth: Int) {

  private[decode] def location: ErrorLocation = ErrorLocation(lineNumber, 1)

}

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

  /** The start of the next line, or the end of the last line if there is no next one. */
  private[decode] def location: ErrorLocation = LineCursor.location(peek, lines)

  def peekAtDepth(target: Int): Option[ParsedLine] = peek.filter(_.depth == target)

  def hasMoreAtDepth(target: Int): Boolean = peekAtDepth(target).isDefined

  def getBlankLines: Vector[BlankLine] = blanks

  def advance(): Unit = idx += 1

}

private[decode] object LineCursor {

  def location(next: Option[ParsedLine], lines: Vector[ParsedLine]): ErrorLocation =
    next
      .map(_.at(0))
      .orElse(lines.lastOption.map(line => line.at(line.content.length)))
      .getOrElse(ErrorLocation.Start)

}

object Scanner {

  import java.io.Reader

  def toParsedLines(src: String, indentSize: Int, strict: Boolean): ScanResult =
    scan(src.split("\n", -1).iterator, indentSize, strict)

  def toParsedLines(reader: Reader, indentSize: Int, strict: Boolean): ScanResult =
    scan(readLines(reader), indentSize, strict)

  /** Splits at LF only. `BufferedReader.readLine` splits at a CR too, but there it is content. */
  private def readLines(reader: Reader): Iterator[String] = {
    val buffer = new Array[Char](8192)

    // `chunk` is the text that was read last, and the next line starts in it at `from`
    @tailrec
    def nextLine(chunk: String, from: Int, line: StringBuilder): Option[(String, (String, Int))] = {
      val end = chunk.indexOf(C.Newline.toInt, from)
      if (end >= 0) Some(line.append(chunk.substring(from, end)).result() -> (chunk -> (end + 1)))
      else {
        line.append(chunk.substring(from))
        val count = reader.read(buffer)
        if (count >= 0) nextLine(new String(buffer, 0, count), 0, line)
        else Some(line.result() -> ("" -> 0)).filter(_ => line.nonEmpty)
      }
    }

    Iterator.unfold("" -> 0) { case (chunk, from) => nextLine(chunk, from, new StringBuilder) }
  }

  private def scan(source: Iterator[String], indentSize: Int, strict: Boolean): ScanResult = {
    val (blanks, lines) = source.zipWithIndex
      .map {
        case (raw, 0)     => (raw.stripPrefix(C.ByteOrderMark), 1)
        case (raw, index) => (raw, index + 1)
      }
      .filterNot { case (raw, _) => isComment(raw) }
      .map { case (raw, lineNumber) => toLine(raw, lineNumber, indentSize, strict) }
      .toVector
      .partitionMap(identity)
    ScanResult(lines, blanks)
  }

  /** Only spaces can come before the `#`. After a tab it is content (spec section 5.1). */
  private def isComment(raw: String): Boolean =
    raw.startsWith(C.CommentMarker, Token.skipSpaces(raw, 0))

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
    val content = Token.trimEnd(raw.substring(indentation.length).stripSuffix("\r"))
    val blank = content.isEmpty

    def reject(message: String, column: Int) =
      throw DecodeError.Syntax(message, Some(ErrorLocation(lineNumber, column)))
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
    val unpaired = UnicodeText.unpairedSurrogate(raw)
    if (unpaired >= 0)
      reject(s"Unpaired surrogate ${UnicodeText.codeUnit(raw, unpaired)}", unpaired + 1)

    val depth = tabs + spaces / indentSize
    if (blank) Left(BlankLine(lineNumber, indentation.length, depth))
    else Right(ParsedLine(raw, depth, indentation.length, content, lineNumber))
  }

}
