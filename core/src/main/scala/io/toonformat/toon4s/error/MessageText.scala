package io.toonformat.toon4s
package error

import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.json.JsonParseException

/** What a message may say about a value, or about a failure from other code. See [[ToonError]]. */
private[toon4s] object MessageText {

  /** The kind of a value, without the value. */
  def kindOf(value: JsonValue): String = value match {
  case JObj(_)    => "object"
  case JArray(_)  => "array"
  case JString(_) => "string"
  case JNumber(_) => "number"
  case JBool(_)   => "boolean"
  case JNull      => "null"
  }

  /**
   * Why something failed. The errors of this library follow the rule for messages, so their text is
   * used. Any other failure can have the input in its text, so only its class is named.
   */
  def reasonOf(failure: Throwable): String = failure match {
  case error: ToonError          => error.getMessage
  case error: JsonParseException => error.getMessage
  case other                     => s"unexpected ${other.getClass.getName}"
  }

}
