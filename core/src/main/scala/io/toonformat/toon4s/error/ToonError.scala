package io.toonformat.toon4s.error

/**
 * Where a decode error is in the document. The caller has the document, so this is enough to find
 * the place, and an error needs no text from it.
 *
 * @param line
 *   Line number (1-based)
 * @param column
 *   Column number (1-based). Where a line ends too early, it is one after the last character
 */
final case class ErrorLocation(line: Int, column: Int) {

  /** The location `chars` further on the same line. */
  private[toon4s] def +(chars: Int): ErrorLocation = copy(column = column + chars)

  override def toString: String = s"$line:$column"

}

object ErrorLocation {

  /** For a parser that is called with a text of its own: errors count from the start of it. */
  private[toon4s] val Start = ErrorLocation(1, 1)

}

/**
 * Base trait for all TOON format errors.
 *
 * All errors extend [[java.lang.RuntimeException RuntimeException]] for Java interoperability and
 * can be caught as standard exceptions.
 *
 * ==What a message may say==
 * A message ends up in logs, so it says what is wrong with a value and not what the value is:
 * "found a string", and not the string. It may have:
 *   - a position, a count or a limit
 *   - a name that is part of a schema: a field of a table header, of a case class or of a Spark
 *     schema
 *
 * The key of an object is data, because an object can be a map from customer ids. The text of a
 * failure from other code can have anything in it, so a message names only its class.
 *
 * @see
 *   [[EncodeError]] for encoding failures
 * @see
 *   [[DecodeError]] for decoding failures
 */
sealed trait ToonError extends RuntimeException {

  def message: String

  override def getMessage: String = message

}

/**
 * Errors that occur during TOON encoding.
 *
 * @see
 *   [[EncodeError.Normalization]] for value normalization failures
 * @see
 *   [[EncodeError.InvalidRawString]] for invalid verbatim replacement strings
 */
sealed trait EncodeError extends ToonError

object EncodeError {

  /** Raw encode-time strings cannot contain a line beginning with the TOON comment marker. */
  final case class InvalidRawString(override val message: String)
      extends RuntimeException(message)
      with EncodeError

  /**
   * Failed to normalize a Scala value to JsonValue.
   *
   * This occurs when encoding unsupported types (e.g., functions, threads, custom classes without
   * proper conversion), and when a string or a key has an unpaired surrogate.
   *
   * @param message
   *   Error description
   *
   * @example
   *   {{{
   * Toon.encode(List(() => 42)) // Left(Normalization("Cannot encode function..."))
   *   }}}
   */
  final case class Normalization(override val message: String)
      extends RuntimeException(message)
      with EncodeError

}

/**
 * Errors that occur during TOON decoding.
 *
 * Different error types help distinguish between syntax errors, out-of-range values, invalid
 * headers, and unexpected failures.
 *
 * An error in the text has the line and the column where it is, see [[DecodeError.location]].
 *
 * @see
 *   [[DecodeError.Syntax]] for syntax violations
 * @see
 *   [[DecodeError.Range]] for out-of-range values
 * @see
 *   [[DecodeError.InvalidHeader]] for malformed array headers
 * @see
 *   [[DecodeError.Mapping]] for structure mapping issues
 * @see
 *   [[DecodeError.Unexpected]] for unexpected errors
 */
sealed trait DecodeError extends ToonError {

  /**
   * Where the error is in the document. It is None only if there is no place in the text to name:
   *   - path expansion and the typed decoders work on values, after the text has been parsed
   *   - the failure is not in the text, for example a `Reader` that cannot read
   */
  def location: Option[ErrorLocation]

  override def getMessage: String = location.fold(message)(at => s"$at: $message")

}

object DecodeError {

  /**
   * Syntax error in TOON input.
   *
   * Includes: invalid escape sequences, unterminated strings, malformed structures, blank lines in
   * arrays.
   *
   * @param message
   *   Error description
   * @param location
   *   Line and column, see [[DecodeError.location]]
   *
   * @example
   *   {{{
   * // The message of the exception is "1:8: Invalid escape sequence"
   * Toon.decode("text: \"\\x\"") // Left(Syntax("Invalid escape sequence", Some(1:8)))
   *   }}}
   */
  final case class Syntax(
      override val message: String,
      override val location: Option[ErrorLocation],
  ) extends RuntimeException(message)
      with DecodeError

  /**
   * Value out of allowed range.
   *
   * Includes: array length mismatch, exceeded depth limits, exceeded size limits, count mismatches.
   *
   * @param message
   *   Error description
   * @param location
   *   Line and column, see [[DecodeError.location]]
   *
   * @example
   *   {{{
   * // Left(Range("Expected 5 inline array items, but got 3", Some(1:9)))
   * Toon.decode("arr[5]: 1,2,3")
   *   }}}
   */
  final case class Range(
      override val message: String,
      override val location: Option[ErrorLocation],
  ) extends RuntimeException(message)
      with DecodeError

  /**
   * Invalid array header format.
   *
   * Occurs when array headers (e.g., `arr[N]`, `arr[N]{fields}`) are malformed.
   *
   * @param message
   *   Error description
   * @param location
   *   Line and column, see [[DecodeError.location]]
   *
   * @example
   *   {{{
   * Toon.decode("arr[x]: 1,2,3") // Left(InvalidHeader("Invalid array length", Some(1:5)))
   *   }}}
   */
  final case class InvalidHeader(
      override val message: String,
      override val location: Option[ErrorLocation],
  ) extends RuntimeException(message)
      with DecodeError

  /**
   * Structure mapping error.
   *
   * Occurs when a decoded value does not fit the type it is read as.
   *
   * @param message
   *   Error description
   * @param location
   *   Line and column, see [[DecodeError.location]]
   *
   * @example
   *   {{{
   * ToonTyped.decodeAs[Int]("one") // Left(Mapping("Expected int, found string", None))
   *   }}}
   */
  final case class Mapping(
      override val message: String,
      override val location: Option[ErrorLocation] = None,
  ) extends RuntimeException(message)
      with DecodeError

  /**
   * Unexpected error during decoding.
   *
   * Catch-all for errors that don't fit other categories (e.g., I/O errors, unexpected exceptions).
   *
   * @param message
   *   Error description
   * @param location
   *   Line and column, see [[DecodeError.location]]
   */
  final case class Unexpected(
      override val message: String,
      override val location: Option[ErrorLocation] = None,
  ) extends RuntimeException(message)
      with DecodeError

}

sealed trait JsonError extends ToonError

object JsonError {

  final case class Parse(override val message: String)
      extends RuntimeException(message)
      with JsonError

}

sealed trait IoError extends ToonError

object IoError {

  final case class File(override val message: String, cause: Throwable)
      extends RuntimeException(message, cause)
      with IoError

}
