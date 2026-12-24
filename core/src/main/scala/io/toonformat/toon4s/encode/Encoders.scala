package io.toonformat.toon4s
package encode

import scala.collection.immutable.VectorMap

import Primitives._
import io.toonformat.toon4s.{Delimiter, EncodeOptions, KeyFolding}
import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.internal.{Nesting, TabularField, TabularLayout}

object Encoders {

  // Cache for common empty array headers (length 0-10)
  private val emptyHeadersComma = (0 to 10).map(n => s"[$n]:").toArray

  private val emptyHeadersTab = (0 to 10).map(n => s"[$n\t]:").toArray

  private val emptyHeadersPipe = (0 to 10).map(n => s"[$n|]:").toArray

  final private case class FieldEntry(
      key: String,
      value: JsonValue,
      disableChildFolding: Boolean,
  )

  final private case class FoldResult(
      key: String,
      value: JsonValue,
      disableChildFolding: Boolean,
  )

  def encodeTo(value: JsonValue, out: java.io.Writer, options: EncodeOptions): Unit = {
    val folded = applyKeyFolding(value, options)
    folded match {
    case JNull | JBool(_) | JNumber(_) | JString(_) =>
      out.write(encodeRootPrimitive(folded, options.delimiter))
    case JArray(values) =>
      val writer = new StreamLineWriter(options.indent, out)
      encodeArray(None, values, writer, 0, options)
    case JObj(fields) =>
      val writer = new StreamLineWriter(options.indent, out)
      encodeRootObject(fields, writer, options)
    }
  }

  def encode(value: JsonValue, options: EncodeOptions): String = {
    val folded = applyKeyFolding(value, options)
    folded match {
    case JNull | JBool(_) | JNumber(_) | JString(_) =>
      encodeRootPrimitive(folded, options.delimiter)
    case JArray(values) =>
      val writer = new LineWriter(options.indent)
      encodeArray(None, values, writer, 0, options)
      writer.toString
    case JObj(fields) =>
      val writer = new LineWriter(options.indent)
      encodeRootObject(fields, writer, options)
      writer.toString
    }
  }

  private def encodeRootObject(
      fields: VectorMap[String, JsonValue],
      writer: EncodeLineWriter,
      options: EncodeOptions,
  ): Unit =
    inferKeyedLayout(fields) match {
    case Some(layout) =>
      val header = formatTabularHeader(fields.size, None, layout, options.delimiter, isKeyed = true)
      writer.push(0, header)
      emitKeyedRows(fields, layout, writer, 1, options.delimiter)
    case None =>
      encodeObject(fields, writer, 0, options)
    }

  /**
   * Encode a uniform tabular array under `key` from pre-formatted row tokens. Each token must
   * already be a canonical TOON primitive (see the Primitives format methods). The output is
   * byte-identical to encoding `JObj(key -> JArray(rows))` where every row is a flat JObj of the
   * same `fields`.
   *
   * This lets typed callers (such as the Spark integration) emit tabular TOON without building an
   * intermediate JsonValue tree.
   */
  def encodeTabularChunk(
      key: String,
      fields: Array[String],
      rows: scala.collection.Seq[Array[String]],
      options: EncodeOptions,
  ): String = {
    val writer = new LineWriter(options.indent)
    val header = formatHeader(rows.length, Some(key), fields.toList, options.delimiter)
    writer.push(0, header)
    val delim = options.delimiter.char
    rows.foreach { tokens =>
      val sb = new StringBuilder(tokens.length * 11)
      var i = 0
      while (i < tokens.length) {
        if (i > 0) sb.append(delim)
        sb.append(tokens(i))
        i += 1
      }
      writer.push(1, sb.result())
    }
    writer.toString
  }

  private def formatHeader(
      length: Int,
      key: Option[String],
      fields: List[String],
      delimiter: Delimiter,
  ): String = {
    // Fast path: empty array with no key
    if (key.isEmpty && fields.isEmpty && length <= 10) {
      return delimiter match {
      case Delimiter.Comma => emptyHeadersComma(length)
      case Delimiter.Tab   => emptyHeadersTab(length)
      case Delimiter.Pipe  => emptyHeadersPipe(length)
      }
    }

    // Slow path: use StringBuilder
    val builder = new StringBuilder(64)

    key.foreach(k => builder.append(encodeKey(k)))

    builder.append('[')
    builder.append(length)
    delimiter match {
    case Delimiter.Tab   => builder.append('\t')
    case Delimiter.Pipe  => builder.append('|')
    case Delimiter.Comma => // no suffix
    }
    builder.append(']')

    if (fields.nonEmpty) {
      builder.append('{')
      var i = 0
      while (i < fields.length) {
        if (i > 0) builder.append(delimiter.char)
        builder.append(encodeKey(fields(i)))
        i += 1
      }
      builder.append('}')
    }

    builder.append(':')
    builder.result()
  }

  private def formatTabularHeader(
      length: Int,
      key: Option[String],
      layout: Vector[TabularField],
      delimiter: Delimiter,
      isKeyed: Boolean = false,
  ): String = {
    val builder = new StringBuilder(64)
    key.foreach(k => builder.append(encodeKey(k)))
    builder.append('[')
    builder.append(length)
    if (isKeyed) builder.append(':')
    delimiter match {
    case Delimiter.Tab   => builder.append('\t')
    case Delimiter.Pipe  => builder.append('|')
    case Delimiter.Comma => // no suffix
    }
    builder.append(']')
    builder.append(TabularLayout.formatFields(layout, delimiter))
    builder.append(':')
    builder.result()
  }

  private def encodeObject(
      fields: scala.collection.immutable.VectorMap[String, JsonValue],
      writer: EncodeLineWriter,
      depth: Int,
      options: EncodeOptions,
      allowFolding: Boolean = true,
  ): Unit = {
    Nesting.check(depth, options.maxDepth)
    val foldingActive =
      allowFolding && options.keyFolding == KeyFolding.Safe && options.flattenDepth >= 2
    if (!foldingActive) {
      // Fast path: no key folding, so iterate fields directly without building a FieldEntry vector.
      val iter = fields.iterator
      while (iter.hasNext) {
        val (k, v) = iter.next()
        encodeKeyValue(k, v, writer, depth, options, allowFolding)
      }
    } else {
      val prepared = prepareObjectFields(fields, options, allowFolding)
      encodeEntries(prepared.iterator, writer, depth, options, allowFolding)
    }
  }

  // Loops and not foreach where a value holds other values: a closure takes three more frames for
  // each level, and a value of 1,000 levels would not fit the default stack
  private def encodeEntries(
      entries: Iterator[FieldEntry],
      writer: EncodeLineWriter,
      depth: Int,
      options: EncodeOptions,
      allowFolding: Boolean,
  ): Unit =
    while (entries.hasNext) {
      val FieldEntry(k, v, disableChildFolding) = entries.next()
      encodeKeyValue(k, v, writer, depth, options, allowFolding && !disableChildFolding)
    }

  private def encodeListItems(
      values: Vector[JsonValue],
      writer: EncodeLineWriter,
      depth: Int,
      options: EncodeOptions,
      allowFolding: Boolean,
  ): Unit = {
    Nesting.check(depth, options.maxDepth)
    val iter = values.iterator
    while (iter.hasNext) encodeListItem(iter.next(), writer, depth, options, allowFolding)
  }

  private val IdentifierSegmentPattern = "^[A-Za-z_][A-Za-z0-9_]*$".r

  private def isIdentifierSegment(segment: String): Boolean =
    IdentifierSegmentPattern.matches(segment)

  private def prepareObjectFields(
      fields: VectorMap[String, JsonValue],
      options: EncodeOptions,
      allowFolding: Boolean,
  ): Vector[FieldEntry] = {
    if (!allowFolding || options.keyFolding != KeyFolding.Safe || options.flattenDepth < 2)
      fields.toVector.map { case (k, v) => FieldEntry(k, v, disableChildFolding = false) }
    else {
      val literalKeys = fields.keySet
      var emitted = Set.empty[String]
      val builder = Vector.newBuilder[FieldEntry]

      fields.foreach {
        case (key, value) =>
          val FoldResult(foldedKey, foldedValue, disableChild) =
            foldKeyIfEligible(key, value, literalKeys, emitted, options.flattenDepth)
          emitted += foldedKey
          builder += FieldEntry(foldedKey, foldedValue, disableChild)
      }

      builder.result()
    }
  }

  private def applyKeyFolding(value: JsonValue, options: EncodeOptions): JsonValue = value

  private def foldKeyIfEligible(
      key: String,
      value: JsonValue,
      literalKeys: Set[String],
      emittedKeys: Set[String],
      flattenDepth: Int,
  ): FoldResult = {
    def collectChain(
        currentKey: String,
        currentValue: JsonValue,
        acc: Vector[String],
    ): (Vector[String], JsonValue) =
      currentValue match {
      case JObj(obj) if obj.size == 1 =>
        val (nextKey, nextVal) = obj.head
        collectChain(nextKey, nextVal, acc :+ currentKey)
      case other => (acc :+ currentKey, other)
      }

    val (segments, leaf) = value match {
    case JObj(obj) if obj.nonEmpty && obj.size == 1 =>
      collectChain(key, JObj(obj), Vector.empty)
    case other => (Vector(key), other)
    }

    if (segments.length < 2) FoldResult(key, value, disableChildFolding = false)
    else {
      val depthLimit = math.min(segments.length, flattenDepth)
      val prefix = segments.take(depthLimit)

      val safeSegments =
        prefix.forall(seg => isIdentifierSegment(seg) && isValidUnquotedKey(seg))
      if (!safeSegments) FoldResult(key, value, disableChildFolding = true)
      else {
        val foldedKey = prefix.mkString(".")
        val collidesWithLiteral =
          literalKeys.exists(existing => existing == foldedKey && existing != key)
        val collidesWithEmitted =
          emittedKeys.contains(foldedKey) && foldedKey != key

        if (collidesWithLiteral || collidesWithEmitted)
          FoldResult(key, value, disableChildFolding = true)
        else {
          val remainder = segments.drop(depthLimit)
          val foldedValue =
            if (remainder.isEmpty) leaf
            else remainder.foldRight(leaf: JsonValue) {
              case (segment, acc) => JObj(VectorMap(segment -> acc))
            }
          val disableChildren = remainder.nonEmpty
          FoldResult(foldedKey, foldedValue, disableChildren)
        }
      }
    }
  }

  private def encodeKeyValue(
      key: String,
      value: JsonValue,
      writer: EncodeLineWriter,
      depth: Int,
      options: EncodeOptions,
      allowChildFolding: Boolean,
  ): Unit = value match {
  case JNull | JBool(_) | JNumber(_) | JString(_) =>
    writer match {
    case sw: StreamLineWriter => sw.pushKeyValuePrimitive(depth, key, value, options.delimiter)
    case lw: LineWriter       => lw.pushKeyValuePrimitive(depth, key, value, options.delimiter)
    }
  case JArray(values) =>
    encodeArray(Some(key), values, writer, depth, options, allowChildFolding)
  case JObj(obj) =>
    inferKeyedLayout(obj) match {
    case Some(layout) =>
      val header =
        formatTabularHeader(obj.size, Some(key), layout, options.delimiter, isKeyed = true)
      writer.push(depth, header)
      emitKeyedRows(obj, layout, writer, depth + 1, options.delimiter)
    case None =>
      writer match {
      case sw: StreamLineWriter => sw.pushKeyOnly(depth, key)
      case _                    => writer.push(depth, s"${encodeKey(key)}:")
      }
      if (obj.nonEmpty) {
        encodeObject(obj, writer, depth + 1, options, allowChildFolding)
      }
    }
  }

  private def inferKeyedLayout(
      fields: VectorMap[String, JsonValue]
  ): Option[Vector[TabularField]] =
    if (fields.size < 2) None
    else {
      val iter = fields.valuesIterator
      val objs = Vector.newBuilder[JObj]
      var allObjs = true
      while (allObjs && iter.hasNext) {
        iter.next() match {
        case obj: JObj => objs += obj
        case _         => allObjs = false
        }
      }
      if (!allObjs) None else TabularLayout.infer(objs.result())
    }

  private def isArrayOfPrimitives(values: Vector[JsonValue]): Boolean =
    values.forall {
      case JString(_) | JNumber(_) | JBool(_) | JNull => true
      case _                                          => false
    }

  private def isArrayOfObjects(values: Vector[JsonValue]): Boolean =
    values.forall {
      case JObj(_) => true
      case _       => false
    }

  private def appendDelimitedCells(
      sb: StringBuilder,
      cells: Vector[JsonValue],
      delimiter: Delimiter,
  ): Unit = {
    var i = 0
    while (i < cells.length) {
      if (i > 0) sb.append(delimiter.char)
      sb.append(encodePrimitive(cells(i), delimiter))
      i += 1
    }
  }

  private def emitTabularRows(
      rows: Vector[JObj],
      layout: Vector[TabularField],
      writer: EncodeLineWriter,
      rowDepth: Int,
      delimiter: Delimiter,
  ): Unit = {
    rows.foreach {
      row =>
        val cells = TabularLayout.extractRowCells(row, layout)
        writer match {
        case sw: StreamLineWriter =>
          sw.pushRowPrimitives(rowDepth, cells, delimiter)
        case _ =>
          val sb = new StringBuilder(cells.length * 11)
          appendDelimitedCells(sb, cells, delimiter)
          writer.push(rowDepth, sb.result())
        }
    }
  }

  private def emitKeyedRows(
      entries: VectorMap[String, JsonValue],
      layout: Vector[TabularField],
      writer: EncodeLineWriter,
      rowDepth: Int,
      delimiter: Delimiter,
  ): Unit = {
    entries.foreach {
      case (entryKey, entryObj: JObj) =>
        val cells = TabularLayout.extractRowCells(entryObj, layout)
        writer match {
        case sw: StreamLineWriter =>
          sw.pushKeyedEntryRow(rowDepth, entryKey, cells, delimiter)
        case _ =>
          val sb = new StringBuilder(entryKey.length + 2 + cells.length * 11)
          sb.append(encodeKey(entryKey))
          sb.append(": ")
          appendDelimitedCells(sb, cells, delimiter)
          writer.push(rowDepth, sb.result())
        }
      case (entryKey, other) =>
        throw new IllegalStateException(
          s"Expected nested object for keyed entry '$entryKey', got $other"
        )
    }
  }

  private def encodeArray(
      key: Option[String],
      values: Vector[JsonValue],
      writer: EncodeLineWriter,
      depth: Int,
      options: EncodeOptions,
      allowFolding: Boolean = true,
  ): Unit = {
    if (values.isEmpty) {
      // Spec v3.1: canonical empty array form is "key: []" (object-field) or "[]" (root/list)
      val line = key.fold("[]")(k => s"${encodeKey(k)}: []")
      writer.push(depth, line)
    } else if (isArrayOfPrimitives(values)) {
      val header = formatHeader(values.length, key, Nil, options.delimiter)
      writer match {
      case sw: StreamLineWriter =>
        sw.pushDelimitedPrimitives(depth, header, values, options.delimiter)
      case _ =>
        // Pre-allocate StringBuilder capacity to avoid resizing during append
        // Estimate: ~10 chars per value + delimiters
        val estimatedSize = values.length * 11
        val sb = new StringBuilder(estimatedSize)
        var i = 0
        while (i < values.length) {
          if (i > 0) sb.append(options.delimiter.char)
          sb.append(encodePrimitive(values(i), options.delimiter))
          i += 1
        }
        val joined = sb.result()
        val line = s"$header $joined"
        writer.push(depth, line)
      }
    } else if (isArrayOfObjects(values)) {
      val rows = values.collect {
        case obj: JObj => obj
      }
      TabularLayout.infer(rows) match {
      case Some(layout) =>
        val header = formatTabularHeader(rows.length, key, layout, options.delimiter)
        writer.push(depth, header)
        emitTabularRows(rows, layout, writer, depth + 1, options.delimiter)
      case None =>
        val header =
          formatHeader(values.length, key, Nil, options.delimiter)
        writer.push(depth, header)
        encodeListItems(values, writer, depth + 1, options, allowFolding)
      }
    } else {
      val header = formatHeader(values.length, key, Nil, options.delimiter)
      writer.push(depth, header)
      encodeListItems(values, writer, depth + 1, options, allowFolding)
    }
  }

  // TODO: Check feasibility for tailrec
  private def encodeListItem(
      value: JsonValue,
      writer: EncodeLineWriter,
      depth: Int,
      options: EncodeOptions,
      allowFolding: Boolean,
  ): Unit = value match {
  case JNull | JBool(_) | JNumber(_) | JString(_) =>
    writer.pushListItem(depth, encodePrimitive(value, options.delimiter))
  case JArray(inner) if isArrayOfPrimitives(inner) =>
    val header = formatHeader(inner.length, None, Nil, options.delimiter)
    writer match {
    case sw: StreamLineWriter =>
      sw.pushListItemDelimitedPrimitives(depth, header, inner, options.delimiter)
    case _ =>
      // Pre-allocate StringBuilder capacity to avoid resizing
      val estimatedSize = inner.length * 11
      val sb = new StringBuilder(estimatedSize)
      var i = 0
      while (i < inner.length) {
        if (i > 0) sb.append(options.delimiter.char)
        sb.append(encodePrimitive(inner(i), options.delimiter))
        i += 1
      }
      val joined = sb.result()
      val line = if (inner.isEmpty) header else s"$header $joined"
      writer.pushListItem(depth, line)
    }
  case JObj(fields) =>
    val prepared = prepareObjectFields(fields, options, allowFolding)
    if (prepared.isEmpty) {
      writer.pushListItem(depth, "")
    } else {
      val headEntry = prepared.head
      val firstKey = headEntry.key
      val firstVal = headEntry.value
      val headAllow = allowFolding && !headEntry.disableChildFolding
      firstVal match {
      case JNull | JBool(_) | JNumber(_) | JString(_) =>
        writer.pushListItem(
          depth,
          s"${encodeKey(firstKey)}: ${encodePrimitive(firstVal, options.delimiter)}",
        )
      case JArray(arr) if isArrayOfPrimitives(arr) =>
        if (arr.isEmpty) {
          writer.pushListItem(depth, s"${encodeKey(firstKey)}: []")
        } else {
          val header = formatHeader(arr.length, Some(firstKey), Nil, options.delimiter)
          writer match {
          case sw: StreamLineWriter =>
            sw.pushListItemDelimitedPrimitives(depth, header, arr, options.delimiter)
          case _ =>
            val estimatedSize = arr.length * 11
            val sb = new StringBuilder(estimatedSize)
            var i = 0
            while (i < arr.length) {
              if (i > 0) sb.append(options.delimiter.char)
              sb.append(encodePrimitive(arr(i), options.delimiter))
              i += 1
            }
            writer.pushListItem(depth, s"$header ${sb.result()}")
          }
        }
      case JArray(arr) if isArrayOfObjects(arr) =>
        val objectRows = arr.collect {
          case obj: JObj => obj
        }
        TabularLayout.infer(objectRows) match {
        case Some(layout) =>
          val header = formatTabularHeader(
            arr.length,
            Some(firstKey),
            layout,
            options.delimiter,
          )
          writer.pushListItem(depth, header)
          emitTabularRows(objectRows, layout, writer, depth + 2, options.delimiter)
        case None =>
          val header = formatHeader(
            arr.length,
            Some(firstKey),
            Nil,
            options.delimiter,
          )
          writer.pushListItem(depth, header)
          encodeListItems(arr, writer, depth + 2, options, headAllow)
        }
      case JArray(arr) =>
        val header = formatHeader(
          arr.length,
          Some(firstKey),
          Nil,
          options.delimiter,
        )
        writer.pushListItem(depth, header)
        encodeListItems(arr, writer, depth + 2, options, headAllow)
      case JObj(next) =>
        inferKeyedLayout(next) match {
        case Some(layout) =>
          val header =
            formatTabularHeader(
              next.size,
              Some(firstKey),
              layout,
              options.delimiter,
              isKeyed = true,
            )
          writer.pushListItem(depth, header)
          emitKeyedRows(next, layout, writer, depth + 2, options.delimiter)
        case None =>
          writer.pushListItem(depth, s"${encodeKey(firstKey)}:")
          encodeObject(next, writer, depth + 2, options, headAllow)
        }
      }
      encodeEntries(prepared.iterator.drop(1), writer, depth + 1, options, allowFolding)
    }
  case JArray(other) =>
    val header = formatHeader(other.length, None, Nil, options.delimiter)
    writer.pushListItem(depth, header)
    encodeListItems(other, writer, depth + 1, options, allowFolding)
  }

}
