package io.toonformat.toon4s
package decode
package parsers

import scala.annotation.tailrec

import io.toonformat.toon4s.{Constants => C}

/**
 * Trims keys, field names and values.
 *
 * Only spaces are dropped. A tab, an NBSP or any other Unicode space next to a token belongs to it
 * (spec section 12), so `String.trim` and `Character.isWhitespace` do not fit here.
 */
private[decode] object Token {

  def trim(text: String): String = {
    val start = skipSpaces(text, 0)
    text.substring(start, contentEnd(text, start, text.length))
  }

  def trimEnd(text: String): String = text.substring(0, contentEnd(text, 0, text.length))

  /** Index of the first character at or after `from` that is not a space. */
  @tailrec
  def skipSpaces(text: String, from: Int): Int =
    if (from < text.length && text.charAt(from) == C.Space) skipSpaces(text, from + 1) else from

  /** Index after the last character of `text` from `start` to `end` that is not a space. */
  @tailrec
  def contentEnd(text: String, start: Int, end: Int): Int =
    if (end > start && text.charAt(end - 1) == C.Space) contentEnd(text, start, end - 1) else end

}
