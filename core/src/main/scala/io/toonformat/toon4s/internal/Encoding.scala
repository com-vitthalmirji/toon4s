package io.toonformat.toon4s
package internal

import java.io.Writer

import scala.util.Try

import io.toonformat.toon4s.encode.Encoders
import io.toonformat.toon4s.error.{EncodeError, MessageText}

private[toon4s] object Encoding {

  def encode(value: Any, options: EncodeOptions): EncodeResult[String] =
    normalize(value, options).flatMap(encodeJson(_, options))

  def encodeTo(value: Any, out: Writer, options: EncodeOptions): EncodeResult[Unit] =
    normalize(value, options).flatMap(encodeJsonTo(_, out, options))

  private def normalize(value: Any, options: EncodeOptions): EncodeResult[JsonValue] =
    safely(Normalize.toJson(value, options.maxDepth))

  private def encodeJson(value: JsonValue, options: EncodeOptions): EncodeResult[String] =
    options.replacer match {
    case None           => safely(Encoders.encode(value, options))
    case Some(replacer) =>
      prepare(value, replacer, options).flatMap { prepared =>
        safely(Encoders.encode(prepared.value, options)).map(
          prepared.restoreRawStrings(_, options.delimiter)
        )
      }
    }

  private def encodeJsonTo(
      value: JsonValue,
      out: Writer,
      options: EncodeOptions,
  ): EncodeResult[Unit] =
    options.replacer match {
    case None =>
      safely {
        Encoders.encodeTo(value, out, options)
        out.flush()
      }
    case Some(replacer) =>
      prepare(value, replacer, options).flatMap { prepared =>
        if (prepared.rawStrings.isEmpty)
          safely {
            Encoders.encodeTo(prepared.value, out, options)
            out.flush()
          }
        else
          safely {
            val encoded = Encoders.encode(prepared.value, options)
            out.write(prepared.restoreRawStrings(encoded, options.delimiter))
            out.flush()
          }
      }
    }

  private def prepare(
      value: JsonValue,
      replacer: EncodeReplacer,
      options: EncodeOptions,
  ): EncodeResult[EncodePreprocessor.Prepared] =
    safely(EncodePreprocessor.prepare(value, replacer, options.maxDepth))
      .flatMap(identity)

  private def safely[A](value: => A): EncodeResult[A] =
    Try(value).toEither.left.map {
      case error: EncodeError => error
      case other              => EncodeError.Normalization(MessageText.reasonOf(other))
    }

}
