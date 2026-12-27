package io.toonformat.toon4s
package decode

import scala.annotation.tailrec
import scala.collection.immutable.VectorMap

import io.toonformat.toon4s.JsonValue
import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.error.DecodeError

private[decode] object PathExpander {

  private val IdentifierSegmentPattern = "^[A-Za-z_][A-Za-z0-9_]*$".r

  def expand(value: JsonValue, options: DecodeOptions): JsonValue =
    if (options.expandPaths == PathExpansion.Safe) expandValue(value, 0, options) else value

  /**
   * The value with its dotted keys expanded, or the same instance if it has none.
   *
   * Each value is expanded only once, since twice per level doubles the time with every level. The
   * loops keep the stack small, so that `maxDepth` levels fit into it.
   *
   * @param depth
   *   How many objects are around the value. A dotted key counts once per segment. Arrays do not
   *   count, because the decoder has already limited the depth of their lines.
   */
  private def expandValue(value: JsonValue, depth: Int, options: DecodeOptions): JsonValue =
    value match {
    case JObj(fields) =>
      Validation.validateDepth(depth, options)
      val expanded = expandFields(fields, depth, options)
      if (expanded eq fields) value else JObj(expanded)
    case JArray(values) =>
      val expanded = expandItems(values, 0, depth, options)
      if (expanded eq values) value else JArray(expanded)
    case other => other
    }

  private def expandFields(
      fields: VectorMap[String, JsonValue],
      depth: Int,
      options: DecodeOptions,
  ): VectorMap[String, JsonValue] = {
    val strict = options.strictness == Strictness.Strict
    val rest = fields.iterator

    // `expanded` is None as long as every field is the same as before
    @tailrec
    def loop(expanded: Option[VectorMap[String, JsonValue]]): VectorMap[String, JsonValue] =
      if (!rest.hasNext) expanded.getOrElse(fields)
      else {
        val (key, value) = rest.next()
        val (name, quoted) = InternalKeyEncoding.decode(key)
        val path = if (quoted) None else pathOf(name)
        val levels = path.fold(1)(_.length)
        if (levels > 1) Validation.validateDepth(depth + levels - 1, options)
        val newValue = expandValue(value, depth + levels, options)
        if (expanded.isEmpty && !quoted && path.isEmpty && (newValue eq value)) loop(None)
        else {
          val before = expanded.getOrElse(fields.takeWhile(_._1 != key))
          val after =
            if (quoted) before.updated(name, newValue)
            else mergeSegments(before, path.getOrElse(Vector(name)), newValue, strict, name)
          loop(Some(after))
        }
      }

    loop(None)
  }

  @tailrec
  private def expandItems(
      items: Vector[JsonValue],
      index: Int,
      depth: Int,
      options: DecodeOptions,
  ): Vector[JsonValue] =
    if (index == items.length) items
    else {
      val item = items(index)
      val expanded = expandValue(item, depth, options)
      val next = if (expanded eq item) items else items.updated(index, expanded)
      expandItems(next, index + 1, depth, options)
    }

  /** The segments of a dotted key, or None if the key is not a path. */
  private def pathOf(key: String): Option[Vector[String]] =
    if (key.contains(".") && isEligiblePath(key)) Some(key.split("\\.", -1).toVector) else None

  private def isEligiblePath(key: String): Boolean = {
    val segments = key.split("\\.", -1)
    segments.nonEmpty && segments.forall(seg => IdentifierSegmentPattern.matches(seg))
  }

  private def mergeSegments(
      acc: VectorMap[String, JsonValue],
      segments: Vector[String],
      value: JsonValue,
      strict: Boolean,
      pathKey: String,
  ): VectorMap[String, JsonValue] = segments match {
  case head +: tail if tail.isEmpty =>
    mergeLeaf(acc, head, value, strict, pathKey)
  case head +: tail =>
    val child: VectorMap[String, JsonValue] = acc.get(head) match {
    case Some(JObj(obj)) => obj
    case Some(existing)  =>
      if (strict)
        throw DecodeError.Syntax(
          s"Path expansion conflict at '$head' (existing=${typeName(existing)}, incoming=object) while expanding '$pathKey'"
        )
      else VectorMap.empty
    case None => VectorMap.empty
    }
    val mergedChild = mergeSegments(child, tail, value, strict, pathKey)
    acc.updated(head, JObj(mergedChild))
  case _ => acc
  }

  private def mergeLeaf(
      acc: VectorMap[String, JsonValue],
      key: String,
      value: JsonValue,
      strict: Boolean,
      pathKey: String,
  ): VectorMap[String, JsonValue] = {
    acc.get(key) match {
    case None                 => acc + (key -> value)
    case Some(JObj(existing)) =>
      value match {
      case JObj(incoming) =>
        val merged = mergeObjects(existing, incoming, strict, pathKey)
        acc.updated(key, JObj(merged))
      case _ =>
        if (strict)
          throw DecodeError.Syntax(
            s"Path expansion conflict at '$key' (existing=object, incoming=${typeName(value)}) while expanding '$pathKey'"
          )
        else acc.updated(key, value)
      }
    case Some(existing) =>
      value match {
      case JObj(incoming) =>
        if (strict)
          throw DecodeError.Syntax(
            s"Path expansion conflict at '$key' (existing=${typeName(existing)}, incoming=object) while expanding '$pathKey'"
          )
        else acc.updated(key, JObj(incoming))
      case _ =>
        if (strict)
          throw DecodeError.Syntax(
            s"Path expansion conflict at '$key' (existing=${typeName(existing)}, incoming=${typeName(value)}) while expanding '$pathKey'"
          )
        else acc.updated(key, value)
      }
    }
  }

  private def typeName(value: JsonValue): String = value match {
  case JObj(_)    => "object"
  case JArray(_)  => "array"
  case JString(_) => "string"
  case JNumber(_) => "number"
  case JBool(_)   => "boolean"
  case JNull      => "null"
  }

  private def mergeObjects(
      left: VectorMap[String, JsonValue],
      right: VectorMap[String, JsonValue],
      strict: Boolean,
      pathKey: String,
  ): VectorMap[String, JsonValue] = {
    var acc = left
    right.foreach {
      case (k, v) =>
        acc = mergeSegments(acc, Vector(k), v, strict, pathKey)
    }
    acc
  }

}
