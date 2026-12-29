package io.toonformat.toon4s
package decode

import java.io.{BufferedReader, IOException, Reader}

import scala.annotation.tailrec

import io.toonformat.toon4s.error.DecodeError

/**
 * Demand-driven source of non-blank [[ParsedLine]] values.
 *
 * Buffers at most one peeked line and one previously consumed line (plus a single boolean
 * indicating whether any blank line separated them) so incremental decoding uses O(1) line state.
 */
private[decode] trait LineSource {

  def peek: Option[ParsedLine]

  def current: Option[ParsedLine]

  def hasBlankBeforePeek: Boolean

  def advance(): Unit

}

private[decode] object LineSource {

  def fromScanResult(scan: ScanResult): LineSource =
    new ScanResultLineSource(scan.lines, scan.blanks)

  def fromString(src: String, indentSize: Int, strict: Boolean): LineSource =
    new StreamingLineSource(nextFromString(src), indentSize, strict)

  def fromReader(reader: Reader, indentSize: Int, strict: Boolean): LineSource =
    new StreamingLineSource(nextFromReader(reader), indentSize, strict)

  private def nextFromString(src: String): () => Option[String] = {
    var pos = 0
    var finished = false
    () =>
      if (finished) None
      else {
        val nl = src.indexOf('\n', pos)
        if (nl < 0) {
          finished = true
          Some(src.substring(pos))
        } else {
          val line = src.substring(pos, nl)
          pos = nl + 1
          Some(line)
        }
      }
  }

  // Split strictly on LF ('\n'); Scanner.parseLine strips a single trailing CR from CRLF lines.
  private def nextFromReader(reader: Reader): () => Option[String] = reader match {
  case br: BufferedReader =>
    val buf = new Array[Char](8192)
    var pos = 0
    var len = 0
    var eof = false
    () =>
      if (eof && pos >= len) None
      else
        try {
          val sb = new java.lang.StringBuilder
          var done = false
          var sawAny = false
          while (!done) {
            if (pos >= len) {
              val n = br.read(buf, 0, buf.length)
              if (n == -1) {
                eof = true
                done = true
              } else {
                pos = 0
                len = n
              }
            } else {
              sawAny = true
              var i = pos
              while (i < len && buf(i) != '\n') i += 1
              if (i < len) {
                sb.append(buf, pos, i - pos)
                pos = i + 1
                done = true
              } else {
                sb.append(buf, pos, len - pos)
                pos = len
              }
            }
          }
          if (!sawAny && eof && sb.length() == 0) None else Some(sb.toString)
        } catch {
          case ex: IOException =>
            throw DecodeError.Unexpected(s"Failed to read input: ${ex.getMessage}")
        }
  case _ =>
    var eof = false
    () =>
      if (eof) None
      else
        try {
          val sb = new java.lang.StringBuilder
          var done = false
          var sawChar = false
          while (!done) {
            val ch = reader.read()
            if (ch == -1) {
              eof = true
              done = true
            } else if (ch == '\n') {
              sawChar = true
              done = true
            } else {
              sawChar = true
              sb.append(ch.toChar)
            }
          }
          if (!sawChar && eof) None else Some(sb.toString)
        } catch {
          case ex: IOException =>
            throw DecodeError.Unexpected(s"Failed to read input: ${ex.getMessage}")
        }
  }

  final private class ScanResultLineSource(
      lines: Vector[ParsedLine],
      blanks: Vector[BlankLine],
  ) extends LineSource {

    private var idx = 0

    private var blankIdx = 0

    override def peek: Option[ParsedLine] = lines.lift(idx)

    override def current: Option[ParsedLine] = if (idx > 0) Some(lines(idx - 1)) else None

    override def hasBlankBeforePeek: Boolean = (current, peek) match {
    case (Some(prev), Some(next)) =>
      while (blankIdx < blanks.length && blanks(blankIdx).lineNumber <= prev.lineNumber) {
        blankIdx += 1
      }
      blankIdx < blanks.length && blanks(blankIdx).lineNumber < next.lineNumber
    case _ => false
    }

    override def advance(): Unit = idx += 1

  }

  final private class StreamingLineSource(
      nextRawLine: () => Option[String],
      indentSize: Int,
      strict: Boolean,
  ) extends LineSource {

    private var lineNumber = 0

    private var currentLine: Option[ParsedLine] = None

    private var peekedLine: Option[ParsedLine] = None

    private var blankBetween = false

    private var eof = false

    override def peek: Option[ParsedLine] = {
      if (peekedLine.isEmpty && !eof) pullNextNonBlank()
      peekedLine
    }

    override def current: Option[ParsedLine] = currentLine

    override def hasBlankBeforePeek: Boolean = {
      val _ = peek
      blankBetween
    }

    override def advance(): Unit = {
      currentLine = peek
      peekedLine = None
      blankBetween = false
    }

    @tailrec
    private def pullNextNonBlank(): Unit = nextRawLine() match {
    case None =>
      eof = true
    case Some(raw) =>
      lineNumber += 1
      val normalized = if (lineNumber == 1) raw.stripPrefix(Constants.ByteOrderMark) else raw
      if (Scanner.isComment(normalized)) pullNextNonBlank()
      else
        Scanner.parseLine(normalized, lineNumber, indentSize, strict) match {
        case Left(_) =>
          if (currentLine.isDefined) blankBetween = true
          pullNextNonBlank()
        case Right(parsed) =>
          peekedLine = Some(parsed)
        }
    }

  }

}
