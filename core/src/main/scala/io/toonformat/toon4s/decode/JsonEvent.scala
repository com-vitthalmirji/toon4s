package io.toonformat.toon4s
package decode

/**
 * Narrow JSON event model emitted by [[Streaming.events]].
 *
 * A valid stream balances [[JsonEvent.StartObject]] / [[JsonEvent.EndObject]] and
 * [[JsonEvent.StartArray]] / [[JsonEvent.EndArray]] around object entries (`Key` followed by a
 * nested value) and array items. [[JsonEvent.Primitive]] values are always primitive JSON values
 * (`JNull`, `JBool`, `JNumber`, or `JString`).
 */
sealed trait JsonEvent extends Product with Serializable

object JsonEvent {

  case object StartObject extends JsonEvent

  case object EndObject extends JsonEvent

  final case class Key(name: String) extends JsonEvent

  case object StartArray extends JsonEvent

  case object EndArray extends JsonEvent

  final case class Primitive(value: JsonValue) extends JsonEvent

}
