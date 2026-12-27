package io.toonformat.toon4s
package decode

import scala.util.control.NoStackTrace

import io.toonformat.toon4s.error.{DecodeError, ErrorLocation}

/**
 * An array does not have the declared number of items.
 *
 * It stays inside this package: `decode` throws `error` in its place, and `checkRows` answers with
 * the numbers.
 *
 * @param header
 *   The line with the header, once the decoder has added it
 */
final private[decode] case class CountError(
    declared: Int,
    actual: Int,
    error: DecodeError,
    header: Option[ErrorLocation] = None,
) extends RuntimeException(error.getMessage, error)
    with NoStackTrace

private[decode] object CountError {

  /** Runs a decoder, with the plain decode error for a wrong count. */
  def unwrap[A](decode: => A): A =
    try decode
    catch { case e: CountError => throw e.error }

}
