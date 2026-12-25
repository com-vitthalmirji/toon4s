package io.toonformat.toon4s
package decode

import io.toonformat.toon4s.error.{DecodeError, ErrorLocation}

/**
 * The lines that belong to an object, a list or a table.
 *
 * @param start
 *   Depth where the content should stand, one level below the line that opens the scope
 * @param depth
 *   Depth where it does stand. Only lenient mode accepts a first line that is deeper than `start`
 */
final private[decode] case class Scope(start: Int, depth: Int) {

  /**
   * The next line if it belongs to this scope, or None if the scope has ended. The cursor stays
   * where it is. A line that is neither in this scope nor in an outer one is an error, because its
   * content would be lost.
   */
  def nextLine(cursor: LineSource): Option[ParsedLine] = cursor.peek match {
  case Some(line) if line.depth < start  => None
  case Some(line) if line.depth != depth =>
    Scope.reject(line, s"Expected a line at depth $depth, but found depth ${line.depth}")
  case line => line
  }

}

private[decode] object Scope {

  def at(depth: Int): Scope = Scope(depth, depth)

  /** The scope below a line that has just been read. */
  def open(cursor: LineSource, start: Int, options: DecodeOptions): Scope =
    cursor.peek match {
    case Some(first) if first.depth > start && options.strictness == Strictness.Lenient =>
      Scope(start, first.depth)
    case _ => at(start)
    }

  def reject(line: ParsedLine, message: String): Nothing =
    throw DecodeError.Syntax(message, Some(location(line)))

  def location(line: ParsedLine): ErrorLocation =
    ErrorLocation(line.lineNumber, line.indent + 1, line.raw)

}
