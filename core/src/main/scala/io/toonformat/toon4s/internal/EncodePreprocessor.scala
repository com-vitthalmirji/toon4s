package io.toonformat.toon4s
package internal

import scala.collection.immutable.VectorMap

import io.toonformat.toon4s.EncodeReplacement.{Json => JsonReplacement, RawString}
import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.error.EncodeError

private[toon4s] object EncodePreprocessor {

  final case class Prepared(value: JsonValue, rawStrings: Vector[(String, String)]) {

    def restoreRawStrings(encoded: String, delimiter: Delimiter): String = {
      val replacements = rawStrings
        .map {
          case (token, raw) =>
            io.toonformat.toon4s.encode.Primitives.encodeStringLiteral(token, delimiter) -> raw
        }
        .sortWith {
          case ((left, _), (right, _)) => left.length > right.length
        }
      val builder = new StringBuilder(encoded.length)
      var index = 0
      while (index < encoded.length) {
        var replacementIndex = 0
        var matched = false
        while (replacementIndex < replacements.length && !matched) {
          val (pattern, raw) = replacements(replacementIndex)
          if (encoded.startsWith(pattern, index)) {
            builder.append(raw)
            index += pattern.length
            matched = true
          } else replacementIndex += 1
        }
        if (!matched) {
          builder.append(encoded.charAt(index))
          index += 1
        }
      }
      builder.result()
    }

  }

  final private case class PendingRaw(path: List[PathSegment], value: String)

  /** Replacements can make a value deeper, without an end if each one is replaced again. */
  def prepare(
      value: JsonValue,
      replacer: EncodeReplacer,
      maxDepth: Option[Int],
  ): EncodeResult[Prepared] = {
    val pending = Vector.newBuilder[PendingRaw]
    var failure: Option[EncodeError] = None

    def transform(
        original: JsonValue,
        key: String,
        path: List[PathSegment],
        outputPath: List[PathSegment],
        depth: Int,
    ): Option[JsonValue] = {
      if (failure.nonEmpty) return None
      val selected = replacer(key, original, path) match {
      case None if path.nonEmpty              => return None
      case None                               => original
      case Some(JsonReplacement(replacement)) => replacement
      case Some(RawString(raw))               =>
        original match {
        case JNull | JBool(_) | JNumber(_) | JString(_) =>
          if (raw.split("\\R", -1).exists(_.startsWith("#"))) {
            failure = Some(EncodeError.InvalidRawString(
              "RawString cannot contain a line beginning with the TOON comment marker (#)"
            ))
            return None
          }
          pending += PendingRaw(outputPath, raw)
          JNull
        case _ => original
        }
      }

      selected match {
      case JObj(fields) =>
        Nesting.check(depth, maxDepth)
        val result = VectorMap.newBuilder[String, JsonValue]
        val iter = fields.iterator
        while (iter.hasNext) {
          val (field, child) = iter.next()
          transform(
            child,
            field,
            path :+ PathSegment.Field(field),
            outputPath :+ PathSegment.Field(field),
            depth + 1,
          ).foreach(value => result.addOne(field, value))
        }
        Some(JObj(result.result()))
      case JArray(values) =>
        Nesting.check(depth, maxDepth)
        val result = Vector.newBuilder[JsonValue]
        var outputIndex = 0
        var inputIndex = 0
        while (inputIndex < values.length) {
          transform(
            values(inputIndex),
            inputIndex.toString,
            path :+ PathSegment.Index(inputIndex),
            outputPath :+ PathSegment.Index(outputIndex),
            depth + 1,
          ).foreach { child =>
            result += child
            outputIndex += 1
          }
          inputIndex += 1
        }
        Some(JArray(result.result()))
      case primitive => Some(primitive)
      }
    }

    val transformed = transform(value, "", Nil, Nil, 0)
    failure match {
    case Some(error) => Left(error)
    case None        => transformed match {
      case None =>
        Right(Prepared(value, Vector.empty))
      case Some(transformed) =>
        val rawEntries = pending.result()
        var prepared = transformed
        val tokens = Vector.newBuilder[(String, String)]
        var tokenIndex = 0
        rawEntries.foreach {
          case PendingRaw(path, raw) =>
            var token = s"\u0000toon4s-raw-$tokenIndex\u0000"
            while (containsToken(prepared, token) || rawEntries.exists(_.value.contains(token))) {
              tokenIndex += 1
              token = s"\u0000toon4s-raw-$tokenIndex\u0000"
            }
            prepared = replaceAtPath(prepared, path, JString(token))
            tokens += token -> raw
            tokenIndex += 1
        }
        Right(Prepared(prepared, tokens.result()))
      }
    }
  }

  private def containsToken(value: JsonValue, token: String): Boolean = value match {
  case JString(s)   => s.contains(token)
  case JObj(fields) =>
    fields.exists {
      case (key, child) => key.contains(token) || containsToken(child, token)
    }
  case JArray(values) => values.exists(containsToken(_, token))
  case _              => false
  }

  private def replaceAtPath(
      value: JsonValue,
      path: List[PathSegment],
      replacement: JsonValue,
  ): JsonValue = path match {
  case Nil                             => replacement
  case PathSegment.Field(name) :: rest =>
    value match {
    case JObj(fields) =>
      JObj(fields.updated(name, replaceAtPath(fields(name), rest, replacement)))
    case other => other
    }
  case PathSegment.Index(index) :: rest =>
    value match {
    case JArray(values) =>
      JArray(values.updated(index, replaceAtPath(values(index), rest, replacement)))
    case other => other
    }
  }

}
