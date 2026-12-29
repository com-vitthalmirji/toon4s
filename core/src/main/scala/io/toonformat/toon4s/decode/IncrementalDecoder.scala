package io.toonformat.toon4s
package decode

import scala.annotation.tailrec
import scala.collection.immutable.VectorMap
import scala.util.control.NonFatal

import Parser._
import Validation._
import io.toonformat.toon4s.{Constants => C, JsonValue}
import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.decode.parsers.{ArrayHeaderInfo, DelimitedValuesParser, Token}
import io.toonformat.toon4s.decode.validation.ValidationPolicy
import io.toonformat.toon4s.error.DecodeError
import io.toonformat.toon4s.internal.{ParsedTabularHeader, TabularField}

/**
 * Shared immutable state-transition parser for both materialized ([[Decoders]]) and incremental
 * ([[Streaming.events]]) TOON decoding.
 *
 * All transitions keep parser state immutable; frame stacks are bounded by nesting depth and
 * in-flight row state is bounded by the active token or row.
 */
private[decode] object IncrementalDecoder {

  private type Header = (ParsedTabularHeader, Option[String])

  sealed private trait RowOp

  final private case class RowField(field: TabularField) extends RowOp

  private case object RowOpenObj extends RowOp

  private case object RowCloseObj extends RowOp

  private case object RowLeafVal extends RowOp

  sealed private trait Frame

  final private case class ObjectFrame(
      scope: Scope,
      seenKeys: Set[String],
      checkDuplicates: Boolean,
  ) extends Frame

  final private case class ListFrame(
      header: ArrayHeaderInfo,
      headerLine: ParsedLine,
      scope: Scope,
      count: Int,
      firstItemLine: Option[Int],
      sawBlankInside: Boolean,
  ) extends Frame

  final private case class TableFrame(
      header: ParsedTabularHeader,
      headerLine: ParsedLine,
      scope: Scope,
      count: Int,
      prevRowLine: Option[Int],
  ) extends Frame

  final private case class TableRowFrame(
      pending: List[RowOp],
      values: Vector[JsonValue],
      valIdx: Int,
  ) extends Frame

  final private case class InlineArrayFrame(
      values: Vector[JsonValue],
      index: Int,
  ) extends Frame

  private case object RootCheckFrame extends Frame

  sealed private trait Phase

  private case object Init extends Phase

  final private case class Pending(event: JsonEvent, after: Phase) extends Phase

  final private case class OpenArray(
      header: Header,
      depth: Int,
      headerLine: ParsedLine,
  ) extends Phase

  final private case class OpenNestedObject(depth: Int) extends Phase

  final private case class PendingFirstField(
      line: ParsedLine,
      content: String,
      depth: Int,
  ) extends Phase

  private case object DispatchFrame extends Phase

  private case object Done extends Phase

  final private case class State(phase: Phase, frames: List[Frame])

  sealed private trait Step

  private object Step {

    final case class Emit(event: JsonEvent, next: State) extends Step

    case object Finished extends Step

  }

  sealed private trait BuildFrame

  final private case class BuildObj(fields: VectorMap[String, JsonValue], key: Option[String])
      extends BuildFrame

  final private case class BuildArr(items: Vector[JsonValue]) extends BuildFrame

  def iterate(
      lines: LineSource,
      options: DecodeOptions,
      retainKeyQuoting: Boolean,
  ): Iterator[DecodeResult[JsonEvent]] =
    if (!retainKeyQuoting && options.expandPaths == PathExpansion.Safe)
      Iterator.single(
        Left(
          DecodeError.Mapping(
            "Streaming events do not support PathExpansion.Safe; use Toon.decode or Toon.decodeFrom for path expansion"
          )
        )
      )
    else
      new EventIterator(lines, options, retainKeyQuoting)

  def materialize(
      lines: LineSource,
      options: DecodeOptions,
      applyPathExpansion: Boolean,
  ): JsonValue = {
    @tailrec
    def loop(
        state: State,
        stack: List[BuildFrame],
        root: Option[JsonValue],
    ): JsonValue =
      stepCheckingTruncation(state, lines, options, retainKeyQuoting = true) match {
      case Step.Finished =>
        root.getOrElse(JObj(VectorMap.empty))
      case Step.Emit(event, nextState) =>
        event match {
        case JsonEvent.StartObject =>
          loop(nextState, BuildObj(VectorMap.empty, None) :: stack, root)
        case JsonEvent.StartArray =>
          loop(nextState, BuildArr(Vector.empty) :: stack, root)
        case JsonEvent.Key(name) =>
          stack match {
          case BuildObj(fields, _) :: rest =>
            loop(nextState, BuildObj(fields, Some(name)) :: rest, root)
          case _ =>
            throw DecodeError.Unexpected("Unexpected Key event outside object")
          }
        case JsonEvent.EndObject =>
          stack match {
          case BuildObj(fields, _) :: rest =>
            val (nextStack, nextRoot) = attachValue(JObj(fields), rest, root)
            loop(nextState, nextStack, nextRoot)
          case _ =>
            throw DecodeError.Unexpected("Unexpected EndObject event")
          }
        case JsonEvent.EndArray =>
          stack match {
          case BuildArr(items) :: rest =>
            val (nextStack, nextRoot) = attachValue(JArray(items), rest, root)
            loop(nextState, nextStack, nextRoot)
          case _ =>
            throw DecodeError.Unexpected("Unexpected EndArray event")
          }
        case JsonEvent.Primitive(value) =>
          val (nextStack, nextRoot) = attachValue(value, stack, root)
          loop(nextState, nextStack, nextRoot)
        }
      }

    val decoded = loop(State(Init, Nil), Nil, None)
    if (applyPathExpansion) PathExpander.expand(decoded, options) else decoded
  }

  private def attachValue(
      value: JsonValue,
      stack: List[BuildFrame],
      root: Option[JsonValue],
  ): (List[BuildFrame], Option[JsonValue]) = stack match {
  case BuildObj(fields, Some(key)) :: rest =>
    (BuildObj(fields.updated(key, value), None) :: rest, root)
  case BuildArr(items) :: rest =>
    (BuildArr(items :+ value) :: rest, root)
  case Nil =>
    (Nil, Some(value))
  case other =>
    throw DecodeError.Unexpected(s"Invalid builder state $other for value $value")
  }

  final private class EventIterator(
      lines: LineSource,
      options: DecodeOptions,
      retainKeyQuoting: Boolean,
  ) extends Iterator[DecodeResult[JsonEvent]] {

    private var state: State = State(Init, Nil)

    private var prefetched: Option[DecodeResult[JsonEvent]] = None

    private var completed = false

    override def hasNext: Boolean = {
      if (!completed && prefetched.isEmpty) pullNext()
      prefetched.isDefined
    }

    override def next(): DecodeResult[JsonEvent] = {
      if (!hasNext) throw new NoSuchElementException("next on empty event iterator")
      val out = prefetched.get
      prefetched = None
      if (out.isLeft) completed = true
      out
    }

    private def pullNext(): Unit =
      try
        stepCheckingTruncation(state, lines, options, retainKeyQuoting) match {
        case Step.Finished =>
          completed = true
        case Step.Emit(event, nextState) =>
          state = nextState
          prefetched = Some(Right(event))
        }
      catch {
        case c: CountError =>
          prefetched = Some(Left(c.error))
        case err: DecodeError =>
          prefetched = Some(Left(err))
        case NonFatal(other) =>
          prefetched = Some(Left(DecodeError.Unexpected(other.getMessage)))
      }

  }

  private def stepCheckingTruncation(
      state: State,
      lines: LineSource,
      options: DecodeOptions,
      retainKeyQuoting: Boolean,
  ): Step =
    try step(state, lines, options, retainKeyQuoting)
    catch {
      case e: CountError if lines.peek.isEmpty =>
        outermostShortList(state) match {
        case Some(lst) =>
          throw CountError(
            lst.header.length,
            lst.count - 1,
            e.error,
            Some(Scope.location(lst.headerLine)),
          )
        case None => throw e
        }
      case e: DecodeError if lines.peek.isEmpty =>
        outermostShortList(state) match {
        case Some(lst) =>
          throw CountError(
            lst.header.length,
            lst.count - 1,
            e,
            Some(Scope.location(lst.headerLine)),
          )
        case None => throw e
        }
    }

  private def outermostShortList(state: State): Option[ListFrame] = {
    val enclosing = state.phase match {
    case DispatchFrame => state.frames.drop(1)
    case _             => state.frames
    }
    enclosing.reverseIterator.collectFirst {
      case lst: ListFrame if lst.count < lst.header.length => lst
    }
  }

  @tailrec
  private def step(
      state: State,
      lines: LineSource,
      options: DecodeOptions,
      retainKeyQuoting: Boolean,
  ): Step = state.phase match {
  case Done =>
    Step.Finished

  case Pending(event, after) =>
    Step.Emit(event, State(after, state.frames))

  case OpenArray(header, depth, headerLine) =>
    val (arrFrame, nextPhase) = buildArrayFrame(header, headerLine, lines, depth, options)
    Step.Emit(JsonEvent.StartArray, State(nextPhase, arrFrame :: state.frames))

  case OpenNestedObject(depth) =>
    val scope = Scope.open(lines, depth, options)
    if (scope.nextLine(lines).nonEmpty) validateDepth(scope.start, options)
    val child = ObjectFrame(scope, Set.empty, options.strictness == Strictness.Strict)
    Step.Emit(JsonEvent.StartObject, State(DispatchFrame, child :: state.frames))

  case PendingFirstField(line, content, depth) =>
    state.frames match {
    case (obj: ObjectFrame) :: rest =>
      dispatchField(line, content, depth, obj, rest, lines, options, retainKeyQuoting)
    case _ =>
      throw DecodeError.Unexpected("Missing object frame for list-item first field")
    }

  case Init =>
    val isStrict = options.strictness == Strictness.Strict
    lines.peek match {
    case None =>
      Step.Emit(JsonEvent.StartObject, State(Pending(JsonEvent.EndObject, Done), Nil))
    case Some(first) if first.depth > 0 =>
      Scope.reject(first, "The first line must not be indented")
    case Some(first) =>
      val content = first.content
      parseHeader(content, options) match {
      case Some(header) if header._1.info.key.isEmpty =>
        lines.advance()
        val (arrFrame, nextPhase) = buildArrayFrame(header, first, lines, depth = 0, options)
        Step.Emit(JsonEvent.StartArray, State(nextPhase, arrFrame :: RootCheckFrame :: Nil))
      case None if content == "[]" =>
        lines.advance()
        Step.Emit(
          JsonEvent.StartArray,
          State(Pending(JsonEvent.EndArray, DispatchFrame), RootCheckFrame :: Nil),
        )
      case None if isScalar(content) =>
        lines.advance()
        if (lines.peek.isEmpty) {
          Step.Emit(
            JsonEvent.Primitive(parsePrimitiveWithValidation(content, options)),
            State(Done, Nil),
          )
        } else {
          val _ = parseKeyToken(first.content, 0)
          throw DecodeError.Unexpected("Unreachable scalar fallback")
        }
      case _ =>
        val rootObj = ObjectFrame(Scope.at(0), Set.empty, isStrict)
        Step.Emit(JsonEvent.StartObject, State(DispatchFrame, rootObj :: Nil))
      }
    }

  case DispatchFrame =>
    state.frames match {
    case Nil =>
      Step.Finished

    case RootCheckFrame :: rest =>
      lines.peek match {
      case Some(extra) => Scope.reject(extra, "Unexpected content after the root value")
      case None        => step(State(DispatchFrame, rest), lines, options, retainKeyQuoting)
      }

    case (obj: ObjectFrame) :: rest =>
      obj.scope.nextLine(lines) match {
      case None =>
        Step.Emit(JsonEvent.EndObject, State(DispatchFrame, rest))
      case Some(line) =>
        val updatedRest = consumeAndTrackBlank(lines, rest)
        dispatchField(
          line,
          line.content,
          obj.scope.depth,
          obj,
          updatedRest,
          lines,
          options,
          retainKeyQuoting,
        )
      }

    case InlineArrayFrame(values, idx) :: rest =>
      if (idx < values.length)
        Step.Emit(
          JsonEvent.Primitive(values(idx)),
          State(DispatchFrame, InlineArrayFrame(values, idx + 1) :: rest),
        )
      else
        Step.Emit(JsonEvent.EndArray, State(DispatchFrame, rest))

    case TableRowFrame(pending, values, valIdx) :: rest =>
      pending match {
      case Nil =>
        Step.Emit(JsonEvent.EndObject, State(DispatchFrame, rest))
      case RowOpenObj :: tail =>
        Step.Emit(
          JsonEvent.StartObject,
          State(DispatchFrame, TableRowFrame(tail, values, valIdx) :: rest),
        )
      case RowCloseObj :: tail =>
        Step.Emit(
          JsonEvent.EndObject,
          State(DispatchFrame, TableRowFrame(tail, values, valIdx) :: rest),
        )
      case RowLeafVal :: tail =>
        Step.Emit(
          JsonEvent.Primitive(values(valIdx)),
          State(DispatchFrame, TableRowFrame(tail, values, valIdx + 1) :: rest),
        )
      case RowField(TabularField.Leaf(name, quoted)) :: tail =>
        val expandMode = if (retainKeyQuoting) options.expandPaths else PathExpansion.Off
        val storedKey = InternalKeyEncoding.encode(name, quoted, expandMode)
        Step.Emit(
          JsonEvent.Key(storedKey),
          State(DispatchFrame, TableRowFrame(RowLeafVal :: tail, values, valIdx) :: rest),
        )
      case RowField(TabularField.Group(name, children, quoted)) :: tail =>
        val expandMode = if (retainKeyQuoting) options.expandPaths else PathExpansion.Off
        val storedKey = InternalKeyEncoding.encode(name, quoted, expandMode)
        val childOps = children.iterator.map(RowField(_)).toList
        Step.Emit(
          JsonEvent.Key(storedKey),
          State(
            DispatchFrame,
            TableRowFrame(RowOpenObj :: (childOps ::: (RowCloseObj :: tail)), values, valIdx) ::
              rest,
          ),
        )
      }

    case (tbl @ TableFrame(header, headerLine, scope, count, prevRowLine)) :: rest =>
      scope.nextLine(lines) match {
      case Some(line) if TabularRows.isRow(line.content, header.info.delimiter) =>
        try validateNextItem(count, header.info.length, "tabular rows", options)
        catch {
          case e: CountError if e.header.isEmpty =>
            val extra = if (e.actual > e.declared) safeExtraRows(lines) else 0
            throw e.copy(actual = e.actual + extra, header = Some(Scope.location(headerLine)))
        }
        if (prevRowLine.isDefined && lines.hasBlankBeforePeek)
          ValidationPolicy
            .fromStrictness(options.strictness)
            .validateNoBlankLines(hasBlankLines = true, "tabular array")
        val updatedRest = consumeAndTrackBlank(lines, rest)
        val rawCells =
          try TabularRows.cells(line, header.info)
          catch {
            case e: DecodeError if lines.peek.isEmpty && count + 1 < header.info.length =>
              throw CountError(header.info.length, count, e, Some(Scope.location(headerLine)))
          }
        val primitives = DelimitedValuesParser.mapRowValuesToPrimitives(rawCells)
        val nextTable = tbl.copy(count = count + 1, prevRowLine = Some(line.lineNumber))
        val rowOps = header.fields.iterator.map(RowField(_)).toList
        val rowFrame = TableRowFrame(rowOps, primitives, 0)
        Step.Emit(JsonEvent.StartObject, State(DispatchFrame, rowFrame :: nextTable :: updatedRest))
      case Some(line) =>
        Scope.reject(line, "Expected a tabular row")
      case None =>
        try assertExpectedCount(count, header.info.length, "tabular rows")(options.strictness)
        catch {
          case e: CountError if e.header.isEmpty =>
            throw e.copy(header = Some(Scope.location(headerLine)))
        }
        Step.Emit(JsonEvent.EndArray, State(DispatchFrame, rest))
      }

    case (lst @ ListFrame(header, headerLine, scope, count, firstLine, sawBlank)) :: rest =>
      scope.nextLine(lines) match {
      case Some(line) if isListItem(line.content) =>
        try validateNextItem(count, header.length, "list array items", options)
        catch {
          case e: CountError if e.header.isEmpty =>
            val extra = if (e.actual > e.declared) safeExtraRows(lines) else 0
            throw e.copy(actual = e.actual + extra, header = Some(Scope.location(headerLine)))
        }
        val blankHere = firstLine.isDefined && lines.hasBlankBeforePeek
        val updatedRest = consumeAndTrackBlank(lines, rest)
        val updatedList = lst.copy(
          count = count + 1,
          firstItemLine = firstLine.orElse(Some(line.lineNumber)),
          sawBlankInside = sawBlank || blankHere,
        )
        validateDepth(scope.depth, options)
        val content = Token.trim(line.content.substring(C.ListItemMarker.length))
        if (content.isEmpty) {
          Step.Emit(
            JsonEvent.StartObject,
            State(Pending(JsonEvent.EndObject, DispatchFrame), updatedList :: updatedRest),
          )
        } else {
          parseHeader(content, options) match {
          case Some(innerHeader) if innerHeader._1.info.key.isEmpty =>
            if (innerHeader._1.hasExplicitFields)
              Scope.reject(line, "A table in a list needs a key")
            val (arrFrame, nextPhase) =
              buildArrayFrame(innerHeader, line, lines, scope.depth, options)
            Step.Emit(
              JsonEvent.StartArray,
              State(nextPhase, arrFrame :: updatedList :: updatedRest),
            )
          case None if content == "[]" =>
            Step.Emit(
              JsonEvent.StartArray,
              State(Pending(JsonEvent.EndArray, DispatchFrame), updatedList :: updatedRest),
            )
          case None if isScalar(content) =>
            Step.Emit(
              JsonEvent.Primitive(parsePrimitiveWithValidation(content, options)),
              State(DispatchFrame, updatedList :: updatedRest),
            )
          case _ =>
            val itemObj = ObjectFrame(
              Scope.at(scope.depth + 1),
              Set.empty,
              options.strictness == Strictness.Strict,
            )
            Step.Emit(
              JsonEvent.StartObject,
              State(
                PendingFirstField(line, content, scope.depth + 1),
                itemObj :: updatedList :: updatedRest,
              ),
            )
          }
        }
      case Some(line) =>
        Scope.reject(line, "Expected a list item")
      case None =>
        try assertExpectedCount(count, header.length, "list array items")(options.strictness)
        catch {
          case e: CountError if e.header.isEmpty =>
            throw e.copy(header = Some(Scope.location(headerLine)))
        }
        if (sawBlank)
          ValidationPolicy
            .fromStrictness(options.strictness)
            .validateNoBlankLines(hasBlankLines = true, "list array")
        Step.Emit(JsonEvent.EndArray, State(DispatchFrame, rest))
      }
    }
  }

  private def dispatchField(
      line: ParsedLine,
      content: String,
      depth: Int,
      obj: ObjectFrame,
      rest: List[Frame],
      lines: LineSource,
      options: DecodeOptions,
      retainKeyQuoting: Boolean,
  ): Step = {
    val (rawKey, nextPhase) = parseHeader(content, options) match {
    case Some(header) =>
      val key =
        header._1.info.key.getOrElse(Scope.reject(line, "An array in an object needs a key"))
      (key, OpenArray(header, depth, line))
    case None =>
      val (key, valueStart) = parseKeyToken(content, 0)
      val token = Token.trim(content.substring(valueStart))
      if (token == "[]") {
        (key, Pending(JsonEvent.StartArray, Pending(JsonEvent.EndArray, DispatchFrame)))
      } else if (token.nonEmpty) {
        val value = parsePrimitiveWithValidation(token, options)
        (key, Pending(JsonEvent.Primitive(value), DispatchFrame))
      } else {
        (key, OpenNestedObject(depth + 1))
      }
    }

    val expandMode = if (retainKeyQuoting) options.expandPaths else PathExpansion.Off
    val encodedKey = InternalKeyEncoding.encode(rawKey, content.startsWith("\""), expandMode)
    if (obj.checkDuplicates && obj.seenKeys.contains(encodedKey))
      Scope.reject(line, s"Duplicate key '$rawKey' at the same depth")

    val nextSeen = if (obj.checkDuplicates) obj.seenKeys + encodedKey else obj.seenKeys
    val nextObj = obj.copy(seenKeys = nextSeen)
    Step.Emit(JsonEvent.Key(encodedKey), State(nextPhase, nextObj :: rest))
  }

  private def buildArrayFrame(
      header: Header,
      headerLine: ParsedLine,
      lines: LineSource,
      depth: Int,
      options: DecodeOptions,
  ): (Frame, Phase) = {
    val (parsed, inlineValues) = header
    val info = parsed.info
    validateDeclaredLength(info.length, options)
    inlineValues match {
    case Some(values) =>
      val raw = DelimitedValuesParser
        .parseDelimitedValues(values, info.delimiter, options.maxArrayLength)
      try assertExpectedCount(raw.length, info.length, "inline array items")(options.strictness)
      catch {
        case e: CountError if e.header.isEmpty =>
          throw e.copy(header = Some(Scope.location(headerLine)))
      }
      val primitives = DelimitedValuesParser.mapRowValuesToPrimitives(raw)
      (InlineArrayFrame(primitives, 0), DispatchFrame)
    case None if parsed.hasExplicitFields =>
      val scope = Scope.open(lines, depth + 1, options)
      (TableFrame(parsed, headerLine, scope, 0, None), DispatchFrame)
    case None =>
      val scope = Scope.open(lines, depth + 1, options)
      (ListFrame(info, headerLine, scope, 0, None, sawBlankInside = false), DispatchFrame)
    }
  }

  private def safeExtraRows(lines: LineSource): Int =
    try {
      @tailrec
      def loop(depth: Int, rows: Int): Int = lines.peek match {
      case Some(line) if line.depth >= depth =>
        lines.advance()
        loop(depth, if (line.depth == depth) rows + 1 else rows)
      case _ => rows
      }

      lines.peek match {
      case Some(firstExtra) =>
        lines.advance()
        loop(firstExtra.depth, 0)
      case None => 0
      }
    } catch {
      case _: DecodeError => 0
    }

  private def consumeAndTrackBlank(lines: LineSource, frames: List[Frame]): List[Frame] = {
    val sawBlank = lines.hasBlankBeforePeek
    lines.advance()
    if (!sawBlank) frames
    else
      frames.map {
        case lst @ ListFrame(_, _, _, _, Some(_), false) => lst.copy(sawBlankInside = true)
        case other                                       => other
      }
  }

  private def parseHeader(content: String, options: DecodeOptions): Option[Header] =
    parseTabularHeaderLine(content, Delimiter.Comma, options.strictness == Strictness.Strict)

  private def isScalar(content: String): Boolean = findUnquotedChar(content, C.Colon) < 0

  private def isListItem(content: String): Boolean =
    content == C.ListItemMarker || content.startsWith(C.ListItemPrefix)

  private def parsePrimitiveWithValidation(token: String, options: DecodeOptions): JsonValue = {
    validateStringLength(token.length, options)
    val result = parsePrimitiveToken(token)
    result match {
    case JString(s) => validateStringLength(s.length, options)
    case _          => ()
    }
    result
  }

}
