package io.toonformat.toon4s.decode

import scala.annotation.tailrec
import scala.util.Try

import io.toonformat.toon4s._
import io.toonformat.toon4s.{Constants => C}
import io.toonformat.toon4s.decode.parsers.{ArrayHeaderInfo, Token}
import io.toonformat.toon4s.error.DecodeError

/**
 * Streaming decoders for TOON inputs, implemented with demand-driven line reads and tail-recursive
 * or immutable-transition state.
 *
 * Existing tabular callbacks (`foreachTabular`, `foreachArrays`) keep their signatures and now read
 * incrementally without buffering the whole input first. [[events]] generalizes streaming to full
 * TOON documents beyond tabular rows.
 */
object Streaming {

  private type Table = (ArrayHeaderInfo, Scope)

  sealed private trait LineStep

  private case object EndOfInput extends LineStep

  private case object SkipLine extends LineStep

  final private case class OpenTable(table: Table) extends LineStep

  /**
   * Streams any TOON document (objects, nested objects, inline/list/tabular arrays, primitives) as
   * demand-driven [[JsonEvent]] items.
   *
   * ==Resource ownership and memory bound==
   * Reads lazily from `in` only as items are pulled via `hasNext`/`next`. Buffered state is bounded
   * by `nesting depth + largest active token or row`, plus in [[Strictness.Strict]] mode the key
   * names of currently open object frames (`seenKeys`) needed to enforce duplicate-key rejection
   * without materializing values; [[Strictness.Lenient]] retains no key set. The caller owns `in`
   * and is responsible for closing it.
   *
   * ==Error and partial output semantics==
   * Decode or I/O errors are returned as a terminal `Left(error)` item, after which iteration ends
   * (`hasNext == false`). Events for valid prefixes before a late error have already been emitted,
   * so downstream consumers writing directly to an output stream may observe partial output before
   * the error arrives. `PathExpansion.Safe` is rejected immediately with
   * `Left(DecodeError.Mapping)` because merging scattered dotted paths cannot preserve bounded
   * streaming state.
   */
  def events(
      in: java.io.Reader,
      options: DecodeOptions = DecodeOptions(),
  ): Iterator[DecodeResult[JsonEvent]] = {
    val isStrict = options.strictness == Strictness.Strict
    IncrementalDecoder.iterate(
      LineSource.fromReader(in, options.indent, isStrict),
      options,
      retainKeyQuoting = false,
    )
  }

  /**
   * Streams tabular array rows to the provided consumer. Invokes `onRow(keyOpt, fields, values)`
   * for each row encountered under any tabular header. Only processes rows directly following a
   * tabular header; nested structures within a row are not streamed.
   */
  def foreachTabular(
      in: java.io.Reader,
      options: DecodeOptions = DecodeOptions(),
  )(
      onRow: (Option[String], List[String], Vector[String]) => Unit
  ): Either[DecodeError, Unit] =
    foreachTable(in, options)(
      _ => (),
      (header, values) => onRow(header.key, header.fields, values),
    )

  /**
   * Streams all tabular headers and their rows. Calls `onHeader(path, header)` when a header is
   * encountered and `onRow(path, header, values)` for each row. The path is empty for now.
   */
  def foreachArrays(
      in: java.io.Reader,
      options: DecodeOptions = DecodeOptions(),
  )(
      onHeader: (Vector[String], ArrayHeaderInfo) => Unit,
      onRow: (Vector[String], ArrayHeaderInfo, Vector[String]) => Unit,
  ): Either[DecodeError, Unit] =
    foreachTable(in, options)(
      header => onHeader(Vector.empty, header),
      (header, values) => onRow(Vector.empty, header, values),
    )

  private def foreachTable(in: java.io.Reader, options: DecodeOptions)(
      onHeader: ArrayHeaderInfo => Unit,
      onRow: (ArrayHeaderInfo, Vector[String]) => Unit,
  ): Either[DecodeError, Unit] = {
    // The callbacks run outside `attempt`, so their own exceptions reach the caller unchanged
    @tailrec
    def loop(source: LineSource, table: Option[Table], count: Int): Either[DecodeError, Unit] =
      table match {
      case None =>
        attempt(readLine(source, options)) match {
        case Right(EndOfInput)      => Right(())
        case Right(SkipLine)        => loop(source, None, 0)
        case Right(OpenTable(next)) =>
          onHeader(next._1)
          loop(source, Some(next), 0)
        case Left(err) => Left(err)
        }
      case Some((header, rows)) =>
        attempt(TabularRows.next(header, rows, count, source, options)) match {
        case Right(Some(values)) =>
          onRow(header, values)
          loop(source, table, count + 1)
        case Right(None) => loop(source, None, 0)
        case Left(err)   => Left(err)
        }
      }

    val isStrict = options.strictness == Strictness.Strict
    loop(LineSource.fromReader(in, options.indent, isStrict), None, 0)
  }

  /** Reads one line outside a table, and returns the table it opens, if any. */
  private def readLine(source: LineSource, options: DecodeOptions): LineStep = {
    val isRoot = source.current.isEmpty
    source.peek match {
    case None       => EndOfInput
    case Some(line) =>
      source.advance()
      // A field on a hyphen line is one level deeper than the hyphen
      val (content, depth) =
        if (line.content.startsWith(C.ListItemPrefix))
          (Token.trim(line.content.substring(C.ListItemPrefix.length)), line.depth + 1)
        else (line.content, line.depth)
      Parser
        .parseArrayHeaderLine(content, Delimiter.Comma, options.strictness == Strictness.Strict)
        .collect { case (header, _) if header.fields.nonEmpty => header }
        .map { header =>
          if (header.key.isEmpty && !isRoot)
            Scope.reject(line, "Only the root table can go without a key")
          Validation.validateDeclaredLength(header.length, options)
          OpenTable((header, Scope.open(source, depth + 1, options)))
        }
        .getOrElse(SkipLine)
    }
  }

  private def attempt[A](body: => A): Either[DecodeError, A] =
    Try(CountError.unwrap(body)).toEither.left.map {
      case err: DecodeError => err
      case other            =>
        DecodeError.Unexpected(s"Failed to parse streaming input: ${other.getMessage}")
    }

}
