package io.toonformat.toon4s
package internal

import scala.annotation.tailrec

/** TOON text is made of Unicode scalar values, so a surrogate is allowed only as half of a pair. */
private[toon4s] object UnicodeText {

  /** Index of the first surrogate without its other half, or -1. */
  def unpairedSurrogate(text: String): Int = {
    @tailrec
    def loop(i: Int): Int =
      if (i >= text.length) -1
      else if (!Character.isSurrogate(text.charAt(i))) loop(i + 1)
      else if (startsPair(text, i)) loop(i + 2)
      else i
    loop(0)
  }

  def startsPair(text: String, i: Int): Boolean =
    i + 1 < text.length && Character.isSurrogatePair(text.charAt(i), text.charAt(i + 1))

  /** Names the character at `i` as in the Unicode charts, because a lone surrogate prints as `?`. */
  def codeUnit(text: String, i: Int): String = f"U+${text.charAt(i).toInt}%04X"

}
