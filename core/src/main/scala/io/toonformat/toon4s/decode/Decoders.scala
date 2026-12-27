package io.toonformat.toon4s
package decode

import scala.annotation.tailrec
import scala.collection.immutable.VectorMap
import scala.util.control.NonFatal

import Validation._
import io.toonformat.toon4s.{Constants => C, JsonValue}
import io.toonformat.toon4s.{DecodeOptions, Delimiter}
import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.decode.parsers._
import io.toonformat.toon4s.error.{DecodeError, ErrorLocation, MessageText}
import io.toonformat.toon4s.internal.{InlineValues, ParsedTabularHeader, TabularLayout}

/**
 * Decodes the lines of a document.
 *
 * Every nested object, list and table reads its lines through a `Scope`, and the root checks that
 * no line is left over. So a line is either decoded or an error, never skipped.
 */
object Decoders {

  private type Header = (ParsedTabularHeader, Option[InlineValues])

  private type Field = (String, JsonValue)

  private val emptyObject = JObj(VectorMap.empty)

  def decode(input: String, options: DecodeOptions): JsonValue = {
    val isStrict = options.strictness == Strictness.Strict
    val scan = Scanner.toParsedLines(input, options.indent, isStrict)
    decodeAndExpand(scan, options)
  }

  private[toon4s] def decodeFrom(in: java.io.Reader, options: DecodeOptions): JsonValue = {
    val isStrict = options.strictness == Strictness.Strict
    val scan = Scanner.toParsedLines(in, options.indent, isStrict)
    decodeAndExpand(scan, options)
  }

  /** Decodes in strict mode, and answers with the numbers if an array has a wrong count. */
  private[toon4s] def checkRows(input: String, options: DecodeOptions): RowCheck = {
    val strict = options.copy(strictness = Strictness.Strict)
    try {
      val parsed = readScan(Scanner.toParsedLines(input, strict.indent, strict = true), strict)
      RowCheck.Complete(PathExpander.expand(parsed, strict))
    } catch {
      // An array stamps its header on the way out, so the location is there. Without one the
      // decode error is still better than wrapping it as unexpected
      case CountError(declared, actual, error, header) =>
        header.fold[RowCheck](RowCheck.Invalid(error))(RowCheck.Mismatch(declared, actual, _))
      case e: DecodeError => RowCheck.Invalid(e)
      case NonFatal(e)    => RowCheck.Invalid(DecodeError.Unexpected(MessageText.reasonOf(e)))
    }
  }

  private def decodeAndExpand(scan: ScanResult, options: DecodeOptions): JsonValue = {
    val parsed = decodeScan(scan, options)
    PathExpander.expand(parsed, options)
  }

  def decodeScan(scan: ScanResult, options: DecodeOptions): JsonValue =
    CountError.unwrap(readScan(scan, options))

  private def readScan(scan: ScanResult, options: DecodeOptions): JsonValue =
    scan.lines.headOption.fold[JsonValue](emptyObject) { first =>
      val cursor = new LineCursor(scan.lines, scan.blanks)
      if (first.depth > 0) Scope.reject(first, "The first line must not be indented")
      val root = decodeRoot(first, cursor, options)
      cursor.peek.foreach(Scope.reject(_, "Unexpected content after the root value"))
      root
    }

  private def decodeRoot(
      first: ParsedLine,
      cursor: LineCursor,
      options: DecodeOptions,
  ): JsonValue = {
    val content = first.content
    val at = first.at(0)
    parseHeader(content, at, options) match {
    case Some(header) if header._1.info.key.isEmpty =>
      cursor.advance()
      decodeArray(header, at, cursor, 0, options)
    case None if content == "[]" =>
      cursor.advance()
      JArray(Vector.empty)
    case None if cursor.length == 1 && isScalar(content) =>
      cursor.advance()
      parsePrimitiveWithValidation(content, at, options)
    case _ => decodeFields(Scope.at(0), cursor, options, VectorMap.empty)
    }
  }

  private def parseHeader(
      content: String,
      at: ErrorLocation,
      options: DecodeOptions,
  ): Option[Header] = {
    val isStrict = options.strictness == Strictness.Strict
    ArrayHeaderParser.parseHeaderLine(content, Delimiter.Comma, isStrict, at)
  }

  /** A line without a colon holds a single value. */
  private def isScalar(content: String): Boolean =
    StringLiteralParser.findUnquotedChar(content, C.Colon) < 0

  /** Parse primitive token with string length validation. */
  private def parsePrimitiveWithValidation(
      token: String,
      at: ErrorLocation,
      options: DecodeOptions,
  ): JsonValue = {
    validateStringLength(token.length, at, options)
    val result = PrimitiveParser.parsePrimitiveToken(token, at)
    result match {
    case JString(s) => validateStringLength(s.length, at, options)
    case _          => ()
    }
    result
  }

  /**
   * Decode the fields of an object.
   *
   * @param before
   *   Fields that are already known: a list item carries its first field on the hyphen line
   */
  private def decodeFields(
      scope: Scope,
      cursor: LineCursor,
      options: DecodeOptions,
      before: VectorMap[String, JsonValue],
  ): JsonValue = {
    @tailrec
    def loop(fields: VectorMap[String, JsonValue]): VectorMap[String, JsonValue] =
      scope.nextLine(cursor) match {
      case Some(line) =>
        cursor.advance()
        val (key, value) = decodeField(line, 0, scope.depth, cursor, options)
        if (options.strictness == Strictness.Strict && fields.contains(key))
          Scope.reject(line, "Duplicate key at the same depth")
        loop(fields.updated(key, value))
      case None => fields
      }

    JObj(loop(before))
  }

  /**
   * Decode one field, with the lines nested under it.
   *
   * @param start
   *   Index of the field in the line, which on a hyphen line is after the hyphen
   * @param depth
   *   Depth of the field. A field on a hyphen line is one level deeper than the hyphen (spec §10)
   */
  private def decodeField(
      line: ParsedLine,
      start: Int,
      depth: Int,
      cursor: LineCursor,
      options: DecodeOptions,
  ): Field = {
    val content = line.content.substring(start)
    val at = line.at(start)
    val (key, value) = parseHeader(content, at, options) match {
    case Some(header) =>
      val key =
        header._1.info.key.getOrElse(Scope.reject(line, "An array in an object needs a key"))
      (key, decodeArray(header, at, cursor, depth, options))
    case None =>
      val (key, afterColon) = KeyParser.parseKeyToken(content, 0, at)
      val valueStart = Token.skipSpaces(content, afterColon)
      val token = content.substring(valueStart)
      if (token == "[]") (key, JArray(Vector.empty))
      else if (token.nonEmpty)
        (key, parsePrimitiveWithValidation(token, at + valueStart, options))
      else {
        val scope = Scope.open(cursor, depth + 1, options)
        scope.nextLine(cursor).foreach(next => validateDepth(scope.start, next.at(0), options))
        (key, decodeFields(scope, cursor, options, VectorMap.empty))
      }
    }
    (InternalKeyEncoding.encode(key, content.startsWith("\""), options.expandPaths), value)
  }

  /**
   * Decode an array, whose header has just been read.
   *
   * @param at
   *   Where the header starts
   * @param depth
   *   Depth of the header
   */
  private def decodeArray(
      header: Header,
      at: ErrorLocation,
      cursor: LineCursor,
      depth: Int,
      options: DecodeOptions,
  ): JsonValue = {
    val (parsed, inlineValues) = header
    val info = parsed.info
    validateDeclaredLength(info.length, at, options)
    try
      inlineValues match {
      case Some(values)                     => decodeInlineArray(info, values, options)
      case None if parsed.hasExplicitFields =>
        JArray(decodeTable(parsed, Scope.open(cursor, depth + 1, options), cursor, options))
      case None =>
        JArray(decodeList(info, Scope.open(cursor, depth + 1, options), cursor, options))
      }
    catch {
      case e: CountError if e.header.isEmpty =>
        val extra = if (inlineValues.isEmpty && e.actual > e.declared) extraRows(cursor) else 0
        throw e.copy(actual = e.actual + extra, header = Some(at))
    }
  }

  /** The rows after the next one, which is where strict mode stopped because it was too many. */
  private def extraRows(cursor: LineCursor): Int = {
    @tailrec
    def loop(depth: Int, rows: Int): Int = cursor.peek match {
    case Some(line) if line.depth >= depth =>
      cursor.advance()
      loop(depth, if (line.depth == depth) rows + 1 else rows)
    case _ => rows
    }

    cursor.next().fold(0)(line => loop(line.depth, 0))
  }

  /**
   * If the text ends inside a row and more rows are declared, the array is short. That says more
   * than the error in the row that was cut off.
   */
  private def endsTooEarly(
      header: ArrayHeaderInfo,
      wholeRows: Int,
      cursor: LineCursor,
  ): PartialFunction[Throwable, Nothing] = {
    case e: DecodeError if cursor.atEnd && wholeRows + 1 < header.length =>
      throw CountError(header.length, wholeRows, e)
    case e: CountError if cursor.atEnd && wholeRows + 1 < header.length =>
      throw CountError(header.length, wholeRows, e.error)
  }

  private def decodeInlineArray(
      header: ArrayHeaderInfo,
      inline: InlineValues,
      options: DecodeOptions,
  ): JsonValue = {
    val values = DelimitedValuesParser
      .parsePrimitives(inline.text, header.delimiter, options.maxArrayLength, inline.at)
    assertExpectedCount(values.length, header.length, "inline array items", inline.at)(
      options.strictness
    )
    JArray(values)
  }

  private def decodeList(
      header: ArrayHeaderInfo,
      scope: Scope,
      cursor: LineCursor,
      options: DecodeOptions,
  ): Vector[JsonValue] = {
    @tailrec
    def loop(items: Vector[JsonValue]): Vector[JsonValue] =
      scope.nextLine(cursor) match {
      case Some(line) if isListItem(line.content) =>
        validateNextItem(items.length, header.length, "list array items", line.at(0), options)
        cursor.advance()
        val item =
          try decodeListItem(line, cursor, scope.depth, options)
          catch endsTooEarly(header, items.length, cursor)
        loop(items :+ item)
      case Some(line) => Scope.reject(line, "Expected a list item")
      case None       => items
      }

    val firstLine = cursor.peek
    val items = loop(Vector.empty)
    assertExpectedCount(items.length, header.length, "list array items", cursor.location)(
      options.strictness
    )
    for {
      first <- firstLine if items.nonEmpty
      last <- cursor.current
    } validateNoBlankLinesInRange(
      first.lineNumber,
      last.lineNumber,
      cursor.getBlankLines,
      "list array",
    )(options.strictness)
    items
  }

  private def isListItem(content: String): Boolean =
    content == C.ListItemMarker || content.startsWith(C.ListItemPrefix)

  private def decodeListItem(
      line: ParsedLine,
      cursor: LineCursor,
      depth: Int,
      options: DecodeOptions,
  ): JsonValue = {
    validateDepth(depth, line.at(0), options)
    val start = Token.skipSpaces(line.content, C.ListItemMarker.length)
    val content = line.content.substring(start)
    val at = line.at(start)
    if (content.isEmpty) emptyObject
    else
      parseHeader(content, at, options) match {
      case Some(header) if header._1.info.key.isEmpty =>
        if (header._1.hasExplicitFields)
          Scope.reject(line, "A table in a list needs a key")
        decodeArray(header, at, cursor, depth, options)
      case None if content == "[]"   => JArray(Vector.empty)
      case None if isScalar(content) => parsePrimitiveWithValidation(content, at, options)
      case _                         =>
        val first = decodeField(line, start, depth + 1, cursor, options)
        decodeFields(Scope.at(depth + 1), cursor, options, VectorMap(first))
      }
  }

  private def decodeTable(
      header: ParsedTabularHeader,
      scope: Scope,
      cursor: LineCursor,
      options: DecodeOptions,
  ): Vector[JsonValue] = {
    val encodeKey: (String, Boolean) => String =
      (name, quoted) => InternalKeyEncoding.encode(name, quoted, options.expandPaths)

    def nextRow(count: Int): Option[Vector[JsonValue]] =
      try TabularRows.next(header.info, scope, count, cursor, options)(readCells)
      catch endsTooEarly(header.info, count, cursor)

    @tailrec
    def loop(rows: Vector[JsonValue]): Vector[JsonValue] =
      nextRow(rows.length) match {
      case Some(cells) =>
        loop(rows :+ TabularLayout.materializeRow(cells, header.fields, encodeKey))
      case None => rows
      }

    loop(Vector.empty)
  }

  private def readCells(row: String, delimiter: Delimiter, at: ErrorLocation): Vector[JsonValue] =
    DelimitedValuesParser.parsePrimitives(row, delimiter, None, at)

}
