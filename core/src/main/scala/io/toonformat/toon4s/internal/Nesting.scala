package io.toonformat.toon4s
package internal

import io.toonformat.toon4s.error.EncodeError

private[toon4s] object Nesting {

  /** Fails if an object or an array is too deep. The root is at depth 0, as in the decoder. */
  def check(depth: Int, maxDepth: Option[Int]): Unit = maxDepth match {
  case Some(limit) if depth > limit =>
    throw EncodeError.Normalization(s"Exceeded maximum nesting depth of $limit")
  case _ => ()
  }

}
