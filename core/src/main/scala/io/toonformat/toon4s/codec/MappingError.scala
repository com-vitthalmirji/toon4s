package io.toonformat.toon4s
package codec

import io.toonformat.toon4s.JsonValue.JNumber
import io.toonformat.toon4s.error.{DecodeError, MessageText}

/** The errors of the typed decoders: what does not fit and where, but not the value itself. */
private[codec] object MappingError {

  def kind(expected: String, value: JsonValue): DecodeError =
    DecodeError.Mapping(s"Expected $expected, found ${MessageText.kindOf(value)}")

  /** For the types of whole numbers, where a number can be the wrong value too. */
  def whole(expected: String, value: JsonValue): DecodeError = value match {
  case JNumber(_) =>
    DecodeError.Mapping(s"Expected $expected, found a number with a fraction or out of range")
  case other => kind(expected, other)
  }

  /** For a string that is not in the format of `expected`. */
  def format(expected: String): DecodeError =
    DecodeError.Mapping(s"Expected $expected, found a string in another format")

  /**
   * Adds where the value is. A typed decoder has no line and column, so without this nobody could
   * tell which value is wrong. A place is the name of a field in a case class, or a number counted
   * from 1. A key of a map is data, so a map gives the number of the entry.
   */
  def at(place: String, error: DecodeError): DecodeError = error match {
  case DecodeError.Mapping(message, location) => DecodeError.Mapping(s"$place: $message", location)
  case other                                  => other
  }

}
