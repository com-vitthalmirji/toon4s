package io.toonformat.toon4s

import io.toonformat.toon4s.error.{DecodeError, ErrorLocation}

/**
 * The answer of [[Toon.checkRows]]: does a text have the rows that its headers declare?
 *
 * A row is a line of a table, an item of a list or a value of an inline array.
 */
sealed trait RowCheck

object RowCheck {

  /** Every array has the declared number of rows. */
  final case class Complete(value: JsonValue) extends RowCheck

  /**
   * An array has fewer or more rows than its header declares.
   *
   * If the text ends too early, this is the outermost array that misses a row. Otherwise it is the
   * first array with a wrong count.
   *
   * @param declared
   *   Number of rows in the header
   * @param actual
   *   Number of rows that are there. The last one does not count if the text ends inside it
   * @param header
   *   The line with the header
   */
  final case class Mismatch(declared: Int, actual: Int, header: ErrorLocation) extends RowCheck {

    /** The number of the first missing row, starting at 1, or None if there are too many rows. */
    def firstMissing: Option[Int] = if (actual < declared) Some(actual + 1) else None

  }

  /** The text is not valid for another reason than the number of rows. */
  final case class Invalid(error: DecodeError) extends RowCheck

}
