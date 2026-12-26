package io.toonformat.toon4s.decode

import scala.annotation.tailrec
import scala.util.Try

import io.toonformat.toon4s._
import io.toonformat.toon4s.{Constants => C}
import io.toonformat.toon4s.decode.parsers.{ArrayHeaderInfo, Token}
import io.toonformat.toon4s.error.DecodeError

/**
 * Experimental streaming helpers for tabular arrays, implemented with total, tail-recursive
 * functions. Side-effects are limited to the user-provided callbacks.
 *
 * Tables are checked as in [[Toon.decode]]: the header, the number of rows and the width of every
 * row. The first problem ends the stream with a `Left`, and a row that fails a check is not passed
 * on. Lines outside a table are only checked for malformed headers.
 */
object Streaming {

  private type Table = (ArrayHeaderInfo, Scope)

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
    def loop(cursor: LineCursor, table: Option[Table], count: Int): Either[DecodeError, Unit] =
      table match {
      case None if cursor.atEnd => Right(())
      case None                 =>
        attempt(readLine(cursor, options)) match {
        case Right(next) =>
          next.foreach { case (header, _) => onHeader(header) }
          loop(cursor, next, 0)
        case Left(err) => Left(err)
        }
      case Some((header, rows)) =>
        attempt(TabularRows.next(header, rows, count, cursor, options)) match {
        case Right(Some(values)) =>
          onRow(header, values)
          loop(cursor, table, count + 1)
        case Right(None) => loop(cursor, None, 0)
        case Left(err)   => Left(err)
        }
      }

    val isStrict = options.strictness == Strictness.Strict
    attempt(Scanner.toParsedLines(in, options.indent, isStrict))
      .flatMap(scan => loop(new LineCursor(scan.lines, scan.blanks), None, 0))
  }

  /** Reads one line outside a table, and returns the table it opens, if any. */
  private def readLine(cursor: LineCursor, options: DecodeOptions): Option[Table] = {
    val isRoot = cursor.current.isEmpty
    cursor.next().flatMap { line =>
      // A field on a hyphen line is one level deeper than the hyphen
      val (content, depth) =
        if (line.content.startsWith(C.ListItemPrefix))
          (Token.trim(line.content.substring(C.ListItemPrefix.length)), line.depth + 1)
        else (line.content, line.depth)
      Parser
        .parseTabularHeaderLine(content, Delimiter.Comma, options.strictness == Strictness.Strict)
        .flatMap {
          case (parsed, _) if parsed.hasExplicitFields =>
            val header = parsed.info
            if (header.key.isEmpty && !isRoot)
              Scope.reject(line, "Only the root table can go without a key")
            Validation.validateDeclaredLength(header.length, options)
            val scope = Scope.open(cursor, depth + 1, options)
            if (parsed.isKeyed) {
              skipScope(cursor, scope)
              None
            } else Some((header, scope))
          case _ => None
        }
    }
  }

  @tailrec
  private def skipScope(cursor: LineCursor, scope: Scope): Unit =
    if (scope.nextLine(cursor).isDefined) {
      cursor.advance()
      skipScope(cursor, scope)
    }

  private def attempt[A](body: => A): Either[DecodeError, A] =
    Try(CountError.unwrap(body)).toEither.left.map {
      case err: DecodeError => err
      case other            =>
        DecodeError.Unexpected(s"Failed to parse streaming input: ${other.getMessage}")
    }

}
