package io.toonformat.toon4s

import java.util.function.Function

import scala.annotation.nowarn

import org.jetbrains.annotations.Nullable

/**
 * Java api which represents either a successful result of type T or an error of type Error.
 *
 * [[fold]] is the way to read it: it needs a function for each of the two.
 */
trait ToonResult[Error, T] {

  /** Indicates whether the result is a success. */
  def isSuccess: Boolean

  /** The value, or null if the result is an error. */
  @Nullable
  @deprecated("Returns null for an error. Use fold. Will be removed in 1.0.0.", "0.12.0")
  def getValue: T

  /** The error, or null if the result is a success. */
  @Nullable
  @deprecated("Returns null for a success. Use fold. Will be removed in 1.0.0.", "0.12.0")
  def getError: Error

  /**
   * Applies `onSuccess` to the value, or `onFailure` to the error, and returns the result.
   *
   * {{{
   * String text = JToon4s.encode(payload).fold(
   *     toon -> toon,
   *     error -> { throw new IllegalStateException(error.getMessage()); });
   * }}}
   */
  @nowarn("cat=deprecation")
  def fold[R](onSuccess: Function[_ >: T, _ <: R], onFailure: Function[_ >: Error, _ <: R]): R =
    if (isSuccess) onSuccess.apply(getValue) else onFailure.apply(getError)

}

/** Java api companion object for creating ToonResult instances. */
object ToonResult {

  private case class DefaultToonResult[Error, T](success: Boolean, value: T, error: Error)
      extends ToonResult[Error, T] {

    override def isSuccess: Boolean = success

    override def getValue: T = value

    override def getError: Error = error

  }

  /** Creates a successful ToonResult with the given value. */
  def success[Error, T](value: T): ToonResult[Error, T] =
    DefaultToonResult(success = true, value, null.asInstanceOf[Error])

  /** Creates a failed ToonResult with the given error. */
  def failure[Error, T](error: Error): ToonResult[Error, T] =
    DefaultToonResult(success = false, null.asInstanceOf[T], error)

}
