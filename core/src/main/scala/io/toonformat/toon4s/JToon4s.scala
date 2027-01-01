package io.toonformat.toon4s

import java.io.Writer

import scala.util.Try

import io.toonformat.toon4s.error.{DecodeError, EncodeError, MessageText}
import io.toonformat.toon4s.json.SimpleJson
import io.toonformat.toon4s.util.EitherUtils._

object JToon4s {

  def encode(
      value: Any,
      options: EncodeOptions = EncodeOptions(),
  ): ToonResult[EncodeError, String] =
    Toon.encode(value, options) match {
    case Right(toon) => ToonResult.success(toon)
    case Left(err)   => ToonResult.failure(err)
    }

  /** Encodes with the default options; Java has no default arguments. */
  def encode(value: Any): ToonResult[EncodeError, String] = encode(value, EncodeOptions())

  def encodeTo(
      value: Any,
      out: Writer,
      options: EncodeOptions = EncodeOptions(),
  ): ToonResult[EncodeError, Void] =
    Toon.encodeTo(value, out, options) match {
    case Right(_)  => ToonResult.success(null)
    case Left(err) => ToonResult.failure(err)
    }

  def decode(
      input: String,
      options: DecodeOptions = DecodeOptions(),
  ): ToonResult[DecodeError, JsonValue] =
    Toon.decode(input, options) match {
    case Right(value) => ToonResult.success(value)
    case Left(err)    => ToonResult.failure(err)
    }

  /** Decodes with the default options; Java has no default arguments. */
  def decode(input: String): ToonResult[DecodeError, JsonValue] = decode(input, DecodeOptions())

  /**
   * Converts JSON text to TOON, keeping the order of the fields and the exact value of the numbers.
   * `encode` is for values: it writes a String as one TOON string, even if it holds JSON.
   *
   * @return
   *   The TOON text, or an [[error.EncodeError EncodeError]] when `json` is not valid JSON
   */
  def encodeJson(json: String, options: EncodeOptions): ToonResult[EncodeError, String] =
    Try(SimpleJson.parse(json, options.maxDepth))
      .toEitherMap(t =>
        EncodeError.Normalization(s"Invalid JSON input: ${MessageText.reasonOf(t)}")
      ) match {
    case Right(value) => encode(value, options)
    case Left(err)    => ToonResult.failure(err)
    }

  /** Converts JSON text to TOON with the default options. */
  def encodeJson(json: String): ToonResult[EncodeError, String] = encodeJson(json, EncodeOptions())

  /**
   * Converts TOON to compact JSON text.
   *
   * @return
   *   The JSON text, or a [[error.DecodeError DecodeError]] when `toon` is not valid TOON
   */
  def decodeToJson(toon: String, options: DecodeOptions): ToonResult[DecodeError, String] =
    Toon.decode(toon, options) match {
    case Right(value) => ToonResult.success(SimpleJson.stringify(value))
    case Left(err)    => ToonResult.failure(err)
    }

  /** Converts TOON to compact JSON text with the default options. */
  def decodeToJson(toon: String): ToonResult[DecodeError, String] =
    decodeToJson(toon, DecodeOptions())

  def decodeFrom(
      in: java.io.Reader,
      options: DecodeOptions = DecodeOptions(),
  ): ToonResult[DecodeError, JsonValue] =
    Toon.decodeFrom(in, options) match {
    case Right(value) => ToonResult.success(value)
    case Left(err)    => ToonResult.failure(err)
    }

}
