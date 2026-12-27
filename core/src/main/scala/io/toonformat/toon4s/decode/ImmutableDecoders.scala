package io.toonformat.toon4s
package decode

import scala.annotation.tailrec
import scala.collection.immutable.VectorMap

import io.toonformat.toon4s.{DecodeOptions, Delimiter, JsonValue, Strictness}
import io.toonformat.toon4s.JsonValue.{JArray, JNull, JObj, JString}
import io.toonformat.toon4s.decode.cursor.ImmutableLineCursor
import io.toonformat.toon4s.decode.parsers.Token
import io.toonformat.toon4s.error.DecodeError
import io.toonformat.toon4s.internal.{ParsedTabularHeader, TabularLayout}

/**
 * Immutable decoders using ImmutableLineCursor.
 *
 * ==Design: Pure functional programming + State Monad==
 *
 * This object provides purely functional decoders that use [[cursor.ImmutableLineCursor]] instead
 * of mutable [[LineCursor]]. All operations return new cursor states, making the code referentially
 * transparent and easier to reason about.
 *
 * ==Deprecated==
 * Use [[Decoders]]. This object overflows the stack on a list item (#191) and accepts a duplicate
 * key in strict mode (#192). It will be removed in 1.0.0 and these will not be fixed (#216).
 *
 * ==Benefits==
 *   - Referential transparency
 *   - Safe concurrent access
 *   - Backtracking capabilities
 *   - Easier testing and debugging
 *
 * ==Trade-offs==
 *   - Slightly more allocations (creating new cursor instances)
 *   - More complex type signatures (must thread cursor through operations)
 *
 * @example
 *   {{{
 * val result = ImmutableDecoders.decode(toonInput, DecodeOptions())
 * // Same API as Decoders, but uses immutable cursor internally
 *   }}}
 */
@deprecated("Use Decoders, which has the same methods. Will be removed in 1.0.0.", "0.12.0")
object ImmutableDecoders {

  /**
   * Decode TOON input using immutable cursor.
   *
   * ==Entry Point==
   * Main entry point that delegates to decodeScan.
   *
   * @param input
   *   TOON format input
   * @param options
   *   Decode options
   * @return
   *   Decoded JsonValue
   */
  def decode(input: String, options: DecodeOptions): JsonValue = {
    val isStrict = options.strictness == Strictness.Strict
    val scan = Scanner.toParsedLines(input, options.indent, isStrict)
    decodeScan(scan, options)
  }

  /**
   * Decode from scan result using immutable cursor.
   *
   * ==Pure Functional Entry Point==
   * Creates immutable cursor and starts decoding.
   *
   * @param scan
   *   Scan result with parsed lines
   * @param options
   *   Decode options
   * @return
   *   Decoded JsonValue
   */
  def decodeScan(scan: ScanResult, options: DecodeOptions): JsonValue =
    CountError.unwrap(readScan(scan, options))

  private def readScan(scan: ScanResult, options: DecodeOptions): JsonValue = {
    if (scan.lines.isEmpty) JObj(VectorMap.empty)
    else {
      val cursor = ImmutableLineCursor.fromScanResult(scan)
      val isStrict = options.strictness == Strictness.Strict
      implicit val strictness: Strictness = options.strictness

      // Check for root array
      cursor.peek match {
      case Some(first) if isArrayHeaderAfterHyphen(first.content) =>
        Parser.parseTabularHeaderLine(first.content, Delimiter.Comma, isStrict) match {
        case Some((header, inline)) =>
          val (result, _) =
            decodeArrayFromHeader(
              header,
              inline,
              cursor.advance,
              0,
              options,
              1,
              allowFallback = false,
            )
          result
        case None =>
          if (scan.lines.length == 1 && !isKeyValueLine(first))
            parsePrimitiveWithValidation(first.content, options)
          else {
            val (obj, _) = decodeObject(cursor, 0, options)
            obj
          }
        }
      case Some(line) if scan.lines.length == 1 && !isKeyValueLine(line) =>
        if (line.content == "[]") JArray(Vector.empty)
        else parsePrimitiveWithValidation(line.content, options)
      case _ =>
        val (obj, _) = decodeObject(cursor, 0, options)
        obj
      }
    }
  }

  /**
   * Parse primitive with validation.
   *
   * ==Pure function==
   *
   * @param token
   *   Token to parse
   * @param options
   *   Decode options
   * @return
   *   JsonValue
   */
  private def parsePrimitiveWithValidation(token: String, options: DecodeOptions): JsonValue = {
    Validation.validateStringLength(token.length, options)
    val result = Parser.parsePrimitiveToken(token)
    result match {
    case JString(s) => Validation.validateStringLength(s.length, options)
    case _          => ()
    }
    result
  }

  /**
   * Check if line is key-value format.
   *
   * ==Pure predicate function==
   *
   * @param line
   *   Parsed line
   * @return
   *   true if line contains key-value syntax
   */
  private def isKeyValueLine(line: ParsedLine): Boolean = {
    val content = line.content
    content.headOption match {
    case Some('"') =>
      val closing = Parser.findClosingQuote(content, 0)
      closing != -1 && content.substring(closing + 1).contains(Constants.Colon)
    case _ => content.contains(Constants.Colon)
    }
  }

  /**
   * Check if content is array header after hyphen.
   *
   * ==Delegation to Parser==
   *
   * @param content
   *   Line content
   * @return
   *   true if array header format
   */
  private def isArrayHeaderAfterHyphen(content: String): Boolean =
    Parser.isArrayHeaderAfterHyphen(content)

  /**
   * Decode object from cursor.
   *
   * ==Immutable State Threading==
   * Returns tuple of (result, updated cursor).
   *
   * @param cursor
   *   Current cursor position
   * @param baseDepth
   *   Base depth level
   * @param options
   *   Decode options
   * @param strictness
   *   Strictness mode
   * @return
   *   Tuple of (JsonValue, updated cursor)
   */
  private def decodeObject(
      cursor: ImmutableLineCursor,
      baseDepth: Int,
      options: DecodeOptions,
  )(implicit strictness: Strictness): (JsonValue, ImmutableLineCursor) = {
    Validation.validateDepth(baseDepth, options)

    @tailrec
    def collectFields(
        current: ImmutableLineCursor,
        acc: VectorMap[String, JsonValue],
    ): (VectorMap[String, JsonValue], ImmutableLineCursor) = {
      current.peek match {
      case Some(line) if line.depth == baseDepth =>
        val (kvParse, nextCursor) = parseKeyValue(current, baseDepth, options)
        collectFields(nextCursor, acc + (kvParse.key -> kvParse.value))

      case _ => (acc, current)
      }
    }

    val (fields, finalCursor) = collectFields(cursor, VectorMap.empty)
    (JObj(fields), finalCursor)
  }

  /**
   * Parse key-value pair.
   *
   * ==Immutable state handling==
   * Parses key, value, and returns updated cursor.
   *
   * @param cursor
   *   Current cursor
   * @param baseDepth
   *   Base depth
   * @param options
   *   Decode options
   * @param strictness
   *   Strictness mode
   * @return
   *   Tuple of (KeyValueParse, updated cursor)
   */
  private def parseKeyValue(
      cursor: ImmutableLineCursor,
      baseDepth: Int,
      options: DecodeOptions,
  )(implicit strictness: Strictness): (KeyValueParse, ImmutableLineCursor) = {
    val (lineOpt, nextCursor) = cursor.next

    lineOpt match {
    case Some(line) =>
      val isStrict = options.strictness == Strictness.Strict
      Parser.parseTabularHeaderLine(line.content, Delimiter.Comma, isStrict) match {
      case Some((header, inline)) if header.info.key.nonEmpty =>
        val (value, finalCursor) =
          decodeArrayFromHeader(
            header,
            inline,
            nextCursor,
            baseDepth,
            options,
            1,
            allowFallback = false,
          )
        (KeyValueParse(header.info.key.get, value, baseDepth), finalCursor)
      case _ =>
        val (key, restIdx) = Parser.parseKeyToken(line.content, 0)
        val rest = Token.trim(line.content.substring(restIdx))

        if (rest == "[]") (KeyValueParse(key, JArray(Vector.empty), baseDepth), nextCursor)
        else if (rest.nonEmpty) {
          // Inline value
          val value = parsePrimitiveWithValidation(rest, options)
          (KeyValueParse(key, value, baseDepth), nextCursor)
        } else {
          // Value on next line(s)
          val (value, finalCursor) = decodeValue(nextCursor, baseDepth + 1, options)
          (KeyValueParse(key, value, baseDepth), finalCursor)
        }
      }

    case None => throw DecodeError.Unexpected("Unexpected end of input")
    }
  }

  /**
   * Decode value from cursor.
   *
   * ==Pattern matching + State threading==
   *
   * @param cursor
   *   Current cursor
   * @param depth
   *   Current depth
   * @param options
   *   Decode options
   * @param strictness
   *   Strictness mode
   * @return
   *   Tuple of (JsonValue, updated cursor)
   */
  private def decodeValue(
      cursor: ImmutableLineCursor,
      depth: Int,
      options: DecodeOptions,
      listContext: Boolean = false,
  )(implicit strictness: Strictness): (JsonValue, ImmutableLineCursor) = {
    val isStrict = strictness == Strictness.Strict
    cursor.peek match {
    case Some(line) if line.depth < depth =>
      // Empty value
      (JNull, cursor)

    case Some(line) if line.depth == depth =>
      val content = line.content

      // Check for array header
      Parser.parseTabularHeaderLine(content, Delimiter.Comma, isStrict) match {
      case Some((header, inline)) =>
        val rowOffset = if (listContext && header.hasExplicitFields) 2 else 1
        val allowFallback = listContext && rowOffset > 1
        decodeArrayFromHeader(
          header,
          inline,
          cursor.advance,
          depth,
          options,
          rowOffset,
          allowFallback,
        )

      case None if content.startsWith(Constants.ListItemPrefix) =>
        // List array
        decodeListArray(cursor, depth, options)

      case None =>
        // Object or primitive
        if (isKeyValueLine(line)) decodeObject(cursor, depth, options)
        else {
          val value = parsePrimitiveWithValidation(content, options)
          (value, cursor.advance)
        }
      }

    case None =>
      // End of input
      (JNull, cursor)

    case _ =>
      throw DecodeError.Unexpected(s"Unexpected depth at line ${cursor.position}")
    }
  }

  /**
   * Decode array from header.
   *
   * ==Array decoding with state threading==
   *
   * @param header
   *   Array header info
   * @param inline
   *   Optional inline values
   * @param cursor
   *   Current cursor
   * @param baseDepth
   *   Base depth
   * @param options
   *   Decode options
   * @param strictness
   *   Strictness mode
   * @return
   *   Tuple of (JsonValue, updated cursor)
   */
  private def decodeArrayFromHeader(
      header: ParsedTabularHeader,
      inline: Option[String],
      cursor: ImmutableLineCursor,
      baseDepth: Int,
      options: DecodeOptions,
      rowDepthOffset: Int,
      allowFallback: Boolean,
  )(implicit strictness: Strictness): (JsonValue, ImmutableLineCursor) = {
    val info = header.info
    Validation.validateArrayLength(info.length, options)

    inline match {
    case Some(values) =>
      // Inline array: arr[3]: 1,2,3
      val tokens = Parser.parseDelimitedValues(values, info.delimiter)
      Validation.assertExpectedCount(tokens.length, info.length, "array items")
      val elements = tokens.map(parsePrimitiveWithValidation(_, options))
      (JArray(elements), cursor)

    case None if header.hasExplicitFields =>
      // Tabular array
      decodeTabularArrayWithFallback(
        cursor,
        header,
        baseDepth,
        options,
        rowDepthOffset,
        allowFallback,
      )

    case None =>
      // List array
      decodeListArrayWithLength(cursor, info.length, baseDepth, options)
    }
  }

  /**
   * Decode list array with known length.
   *
   * @param cursor
   *   Current cursor
   * @param expectedLength
   *   Expected length
   * @param baseDepth
   *   Base depth
   * @param options
   *   Decode options
   * @param strictness
   *   Strictness mode
   * @return
   *   Tuple of (JsonValue, updated cursor)
   */
  private def decodeListArrayWithLength(
      cursor: ImmutableLineCursor,
      expectedLength: Int,
      baseDepth: Int,
      options: DecodeOptions,
  )(implicit strictness: Strictness): (JsonValue, ImmutableLineCursor) = {
    val itemDepth = baseDepth + 1

    @tailrec
    def collectItems(
        current: ImmutableLineCursor,
        acc: Vector[JsonValue],
        count: Int,
    ): (Vector[JsonValue], ImmutableLineCursor) = {
      if (count >= expectedLength) (acc, current)
      else {
        current.peek match {
        case Some(line) if line.depth == itemDepth =>
          val (value, nextCursor) = decodeValue(current, itemDepth, options, listContext = true)
          collectItems(nextCursor, acc :+ value, count + 1)

        case _ => (acc, current)
        }
      }
    }

    val (items, finalCursor) = collectItems(cursor, Vector.empty, 0)
    Validation.assertExpectedCount(items.length, expectedLength, "list array items")
    (JArray(items), finalCursor)
  }

  /**
   * Decode list array without length header.
   *
   * @param cursor
   *   Current cursor
   * @param depth
   *   Current depth
   * @param options
   *   Decode options
   * @param strictness
   *   Strictness mode
   * @return
   *   Tuple of (JsonValue, updated cursor)
   */
  private def decodeListArray(
      cursor: ImmutableLineCursor,
      depth: Int,
      options: DecodeOptions,
  )(implicit strictness: Strictness): (JsonValue, ImmutableLineCursor) = {
    @tailrec
    def collectItems(
        current: ImmutableLineCursor,
        acc: Vector[JsonValue],
    ): (Vector[JsonValue], ImmutableLineCursor) = {
      current.peek match {
      case Some(line)
          if line.depth == depth && line.content.startsWith(Constants.ListItemPrefix) =>
        val (value, nextCursor) = decodeValue(current, depth, options, listContext = true)
        collectItems(nextCursor, acc :+ value)

      case _ => (acc, current)
      }
    }

    val (items, finalCursor) = collectItems(cursor, Vector.empty)
    (JArray(items), finalCursor)
  }

  /**
   * Decode tabular array.
   *
   * @param cursor
   *   Current cursor
   * @param header
   *   Array header with fields
   * @param baseDepth
   *   Base depth
   * @param options
   *   Decode options
   * @param strictness
   *   Strictness mode
   * @return
   *   Tuple of (JsonValue, updated cursor)
   */
  private def decodeTabularArray(
      cursor: ImmutableLineCursor,
      header: ParsedTabularHeader,
      baseDepth: Int,
      options: DecodeOptions,
      rowDepthOffset: Int,
  )(implicit strictness: Strictness): (JsonValue, ImmutableLineCursor) = {
    val info = header.info
    val expectedWidth = TabularLayout.leafCount(header.fields)
    val declaredDepth = baseDepth + rowDepthOffset
    val rowDepth = cursor.peek.map(_.depth).filter(_ > baseDepth).getOrElse(declaredDepth)

    @tailrec
    def collectRows(
        current: ImmutableLineCursor,
        acc: Vector[JsonValue],
        count: Int,
    ): (Vector[JsonValue], ImmutableLineCursor) =
      current.peek match {
      case Some(line)
          if line.depth == rowDepth &&
            !line.content.startsWith(Constants.ListItemPrefix) &&
            Validation.isDataRow(line.content, info.delimiter) =>
        Validation.validateNextItem(count, info.length, "tabular rows", options)
        val values = Parser.parseDelimitedValues(line.content, info.delimiter)
        Validation.validateTabularRowWidth(values.length, expectedWidth)
        val jsonVals = Parser.mapRowValuesToPrimitives(values)
        val obj = TabularLayout.materializeRow(jsonVals, header.fields)
        collectRows(current.advance, acc :+ obj, count + 1)

      case _ => (acc, current)
      }

    val (rows, finalCursor) = collectRows(cursor, Vector.empty, 0)
    Validation.assertExpectedCount(rows.length, info.length, "tabular rows")
    (JArray(rows), finalCursor)
  }

  private def decodeTabularArrayWithFallback(
      cursor: ImmutableLineCursor,
      header: ParsedTabularHeader,
      baseDepth: Int,
      options: DecodeOptions,
      primaryOffset: Int,
      allowFallback: Boolean,
  )(implicit strictness: Strictness): (JsonValue, ImmutableLineCursor) = {
    val effectiveOffset =
      if (!allowFallback) primaryOffset
      else
        cursor.peek.map(_.depth) match {
        case Some(d) if d > baseDepth && d != baseDepth + primaryOffset => d - baseDepth
        case _                                                          => primaryOffset
        }
    decodeTabularArray(cursor, header, baseDepth, options, effectiveOffset)
  }

  /**
   * Key-value parse result.
   *
   * ==Internal data structure==
   *
   * @param key
   *   Parsed key
   * @param value
   *   Parsed value
   * @param followDepth
   *   Depth to continue parsing at
   */
  final private case class KeyValueParse(key: String, value: JsonValue, followDepth: Int)

}
