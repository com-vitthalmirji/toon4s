package io.toonformat.toon4s
package decode

import scala.annotation.tailrec
import scala.collection.immutable.VectorMap

import Parser._
import Validation._
import io.toonformat.toon4s.{Constants => C, JsonValue}
import io.toonformat.toon4s.{DecodeOptions, Delimiter}
import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.decode.parsers.{DelimitedValuesParser, Token}
import io.toonformat.toon4s.error.DecodeError
import io.toonformat.toon4s.internal.{ParsedTabularHeader, TabularLayout}

/**
 * Decodes the lines of a document.
 *
 * Every nested object, list and table reads its lines through a `Scope`, and the root checks that
 * no line is left over. So a line is either decoded or an error, never skipped.
 */
object Decoders {

  private type Header = (ParsedTabularHeader, Option[String])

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

  private def decodeAndExpand(scan: ScanResult, options: DecodeOptions): JsonValue = {
    val parsed = decodeScan(scan, options)
    PathExpander.expand(parsed, options)
  }

  def decodeScan(scan: ScanResult, options: DecodeOptions): JsonValue =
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
    parseHeader(content, options) match {
    case Some(header) if header._1.info.key.isEmpty =>
      cursor.advance()
      decodeArray(header, cursor, 0, options)
    case None if content == "[]" =>
      cursor.advance()
      JArray(Vector.empty)
    case None if cursor.length == 1 && isScalar(content) =>
      cursor.advance()
      parsePrimitiveWithValidation(content, options)
    case _ => decodeFields(Scope.at(0), cursor, options, VectorMap.empty)
    }
  }

  private def parseHeader(content: String, options: DecodeOptions): Option[Header] =
    parseTabularHeaderLine(content, Delimiter.Comma, options.strictness == Strictness.Strict)

  /** A line without a colon holds a single value. */
  private def isScalar(content: String): Boolean = findUnquotedChar(content, C.Colon) < 0

  /** Parse primitive token with string length validation. */
  private def parsePrimitiveWithValidation(token: String, options: DecodeOptions): JsonValue = {
    validateStringLength(token.length, options)
    val result = parsePrimitiveToken(token)
    result match {
    case JString(s) => validateStringLength(s.length, options)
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
        val (key, value) = decodeField(line, line.content, scope.depth, cursor, options)
        if (options.strictness == Strictness.Strict && fields.contains(key))
          Scope.reject(
            line,
            s"Duplicate key '${InternalKeyEncoding.decode(key)._1}' at the same depth",
          )
        loop(fields.updated(key, value))
      case None => fields
      }

    JObj(loop(before))
  }

  /**
   * Decode one field, with the lines nested under it.
   *
   * @param content
   *   Text of the field, which on a hyphen line is what follows the hyphen
   * @param depth
   *   Depth of the field. A field on a hyphen line is one level deeper than the hyphen (spec §10)
   */
  private def decodeField(
      line: ParsedLine,
      content: String,
      depth: Int,
      cursor: LineCursor,
      options: DecodeOptions,
  ): Field = {
    val (key, value) = parseHeader(content, options) match {
    case Some(header) =>
      val key =
        header._1.info.key.getOrElse(Scope.reject(line, "An array in an object needs a key"))
      (key, decodeArray(header, cursor, depth, options))
    case None =>
      val (key, valueStart) = parseKeyToken(content, 0)
      val token = Token.trim(content.substring(valueStart))
      if (token == "[]") (key, JArray(Vector.empty))
      else if (token.nonEmpty) (key, parsePrimitiveWithValidation(token, options))
      else {
        val scope = Scope.open(cursor, depth + 1, options)
        if (scope.nextLine(cursor).nonEmpty) validateDepth(scope.start, options)
        (key, decodeFields(scope, cursor, options, VectorMap.empty))
      }
    }
    (InternalKeyEncoding.encode(key, content.startsWith("\""), options.expandPaths), value)
  }

  /**
   * Decode an array, whose header has just been read.
   *
   * @param depth
   *   Depth of the header
   */
  private def decodeArray(
      header: Header,
      cursor: LineCursor,
      depth: Int,
      options: DecodeOptions,
  ): JsonValue = {
    val (parsed, inlineValues) = header
    val info = parsed.info
    validateDeclaredLength(info.length, options)
    inlineValues match {
    case Some(values)                     => decodeInlineArray(info, values, options)
    case None if parsed.hasExplicitFields =>
      JArray(decodeTable(parsed, Scope.open(cursor, depth + 1, options), cursor, options))
    case None =>
      JArray(decodeList(info, Scope.open(cursor, depth + 1, options), cursor, options))
    }
  }

  private def decodeInlineArray(
      header: ArrayHeaderInfo,
      inlineValues: String,
      options: DecodeOptions,
  ): JsonValue = {
    val values = DelimitedValuesParser
      .parseDelimitedValues(inlineValues, header.delimiter, options.maxArrayLength)
    assertExpectedCount(values.length, header.length, "inline array items")(options.strictness)
    JArray(mapRowValuesToPrimitives(values))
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
        validateNextItem(items.length, header.length, "list array items", options)
        cursor.advance()
        loop(items :+ decodeListItem(line, cursor, scope.depth, options))
      case Some(line) => Scope.reject(line, "Expected a list item")
      case None       => items
      }

    val firstLine = cursor.peek
    val items = loop(Vector.empty)
    assertExpectedCount(items.length, header.length, "list array items")(options.strictness)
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
    validateDepth(depth, options)
    val content = Token.trim(line.content.substring(C.ListItemMarker.length))
    if (content.isEmpty) emptyObject
    else
      parseHeader(content, options) match {
      case Some(header) if header._1.info.key.isEmpty =>
        if (header._1.hasExplicitFields)
          Scope.reject(line, "A table in a list needs a key")
        decodeArray(header, cursor, depth, options)
      case None if content == "[]"   => JArray(Vector.empty)
      case None if isScalar(content) => parsePrimitiveWithValidation(content, options)
      case _                         =>
        val first = decodeField(line, content, depth + 1, cursor, options)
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

    @tailrec
    def loop(rows: Vector[JsonValue]): Vector[JsonValue] =
      TabularRows.next(header.info, scope, rows.length, cursor, options) match {
      case Some(cells) =>
        val primitives = cells.map(mapTokenToPrimitive)
        loop(rows :+ TabularLayout.materializeRow(primitives, header.fields, encodeKey))
      case None => rows
      }

    loop(Vector.empty)
  }

}
