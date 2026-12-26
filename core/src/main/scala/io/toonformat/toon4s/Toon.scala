package io.toonformat.toon4s

import scala.util.Try

import io.toonformat.toon4s.decode.Decoders
import io.toonformat.toon4s.error.DecodeError

/**
 * Main entry point for the TOON (Token-Oriented Object Notation) format.
 *
 * TOON is a human-readable data serialization format designed for structured data, offering better
 * readability than JSON while maintaining similar expressiveness.
 *
 * ==Basic usage==
 * {{{
 * import io.toonformat.toon4s._
 * import io.toonformat.toon4s.JsonValue._
 *
 * // Encoding
 * val data = JObj(VectorMap("name" -> JString("Alice"), "age" -> JNumber(30)))
 * val toon = Toon.encode(data)
 * // Result: Right("name: Alice\nage: 30")
 *
 * // Decoding
 * val parsed = Toon.decode("name: Alice\nage: 30")
 * // Result: Right(JObj(VectorMap("name" -> JString("Alice"), "age" -> JNumber(30))))
 * }}}
 *
 * ==Custom options==
 * {{{
 * // Use tab delimiter
 * val options = EncodeOptions(delimiter = Delimiter.Tab)
 * Toon.encode(data, options)
 *
 * // Lenient decoding
 * val decodeOpts = DecodeOptions(strictness = Strictness.Lenient)
 * Toon.decode(input, decodeOpts)
 * }}}
 *
 * @see
 *   [[EncodeOptions]] for encoding configuration
 * @see
 *   [[DecodeOptions]] for decoding configuration
 * @see
 *   [[JsonValue]] for the data model
 */
object Toon {

  /**
   * Encodes a value to TOON format.
   *
   * Accepts Scala values (Maps, Lists, primitives) or [[JsonValue]] instances and converts them to
   * TOON format.
   *
   * @param value
   *   The value to encode. Can be a JsonValue or native Scala type (Map, List, String, Number,
   *   Boolean, null)
   * @param options
   *   Encoding options (indent size, delimiter choice)
   * @return
   *   Right(toon) on success, Left(error) on failure
   *
   * @example
   *   {{{
   * val data = Map("name" -> "Alice", "age" -> 30)
   * Toon.encode(data) // Right("name: Alice\nage: 30")
   *   }}}
   */
  def encode(value: Any, options: EncodeOptions = EncodeOptions()): EncodeResult[String] =
    internal.Encoding.encode(value, options)

  /**
   * Encodes a value to TOON format and writes to a Writer.
   *
   * Useful for streaming large outputs directly to files or network sockets without building the
   * entire string in memory.
   *
   * ==Resource management==
   * Caller is responsible for managing the Writer lifecycle. For automatic resource management, use
   * [[scala.util.Using]] (Scala 2.13+).
   *
   * @param value
   *   The value to encode
   * @param out
   *   The Writer to write TOON output to (caller must close)
   * @param options
   *   Encoding options
   * @return
   *   Right(()) on success, Left(error) on failure. After a failure, part of the document may
   *   already be in `out`.
   *
   * @example
   *   {{{
   * // Manual resource management
   * val writer = new java.io.FileWriter("output.toon")
   * try {
   *   Toon.encodeTo(data, writer)
   * } finally {
   *   writer.close()
   * }
   *
   * // Recommended: Using resource management (Scala 2.13+)
   * import scala.util.Using
   * import java.nio.file.{Files, Paths}
   *
   * Using(Files.newBufferedWriter(Paths.get("output.toon"))) { writer =>
   *   Toon.encodeTo(data, writer)
   * }.toEither.left.map(_.getMessage)
   *   }}}
   */
  def encodeTo(
      value: Any,
      out: java.io.Writer,
      options: EncodeOptions = EncodeOptions(),
  ): EncodeResult[Unit] =
    internal.Encoding.encodeTo(value, out, options)

  /**
   * Decodes a TOON string to a JsonValue.
   *
   * Parses TOON format and returns the structured data as a [[JsonValue]] tree.
   *
   * @param input
   *   The TOON string to decode
   * @param options
   *   Decoding options (strictness level, size limits)
   * @return
   *   Right(jsonValue) on success, Left(error) on parse failure
   *
   * @example
   *   {{{
   * val toon = "name: Alice\nage: 30"
   * Toon.decode(toon) match {
   *   case Right(value) => println(value)
   *   case Left(error) => println(s"Parse error: \${error.message}")
   * }
   *   }}}
   */
  def decode(input: String, options: DecodeOptions = DecodeOptions()): DecodeResult[JsonValue] =
    Try(Decoders.decode(input, options)).toEither.left.map {
      case err: DecodeError => err
      case other            => DecodeError.Unexpected(other.getMessage)
    }

  /**
   * Checks that a text has the rows that its headers declare, and decodes it.
   *
   * For a text that may have lost its end on the way, such as the answer of a model. The check is
   * the one of strict mode, whatever `options` says.
   *
   * It can not see a cut inside the header line, or inside the last value of the last row: what is
   * left there is a valid text. When rows are missing, the last row that is there may be cut too,
   * so ask for that one again.
   *
   * @example
   *   {{{
   * Toon.checkRows("users[3]{id,name}:\n  1,Ada\n  2,B") match {
   *   case RowCheck.Complete(json)                => json
   *   case RowCheck.Mismatch(declared, actual, _) => // 3 and 2
   *   case RowCheck.Invalid(error)                => // not valid for another reason
   * }
   *   }}}
   */
  def checkRows(input: String, options: DecodeOptions = DecodeOptions()): RowCheck =
    Decoders.checkRows(input, options)

  /**
   * Encodes a value to TOON format, throwing an exception on error.
   *
   * Convenience method that throws instead of returning Either. Use only when you're certain the
   * input is valid.
   *
   * @param value
   *   The value to encode
   * @param options
   *   Encoding options
   * @return
   *   The TOON string
   * @throws io.toonformat.toon4s.error.EncodeError
   *   if encoding fails
   *
   * @example
   *   {{{
   * val toon = Toon.encodeUnsafe(Map("key" -> "value"))
   *   }}}
   */
  def encodeUnsafe(value: Any, options: EncodeOptions = EncodeOptions()): String =
    encode(value, options).fold(throw _, identity)

  /**
   * Decodes a TOON string to JsonValue, throwing an exception on error.
   *
   * Convenience method that throws instead of returning Either. Use only when you're certain the
   * input is valid.
   *
   * @param input
   *   The TOON string to decode
   * @param options
   *   Decoding options
   * @return
   *   The decoded JsonValue
   * @throws io.toonformat.toon4s.error.DecodeError
   *   if decoding fails
   *
   * @example
   *   {{{
   * val value = Toon.decodeUnsafe("name: Alice")
   *   }}}
   */
  def decodeUnsafe(input: String, options: DecodeOptions = DecodeOptions()): JsonValue =
    decode(input, options).fold(throw _, identity)

  /**
   * Decodes TOON from a Reader.
   *
   * Reads TOON content from a Reader (file, network stream, etc.) and parses it.
   *
   * '''Note:''' This method reads the entire input into memory before parsing. For large files
   * (>100MB), consider memory constraints. See P1.9 documentation for streaming limitations.
   *
   * @param in
   *   The Reader to read TOON content from
   * @param options
   *   Decoding options
   * @return
   *   Right(jsonValue) on success, Left(error) on failure
   *
   * @example
   *   {{{
   * val reader = new java.io.FileReader("data.toon")
   * val result = Toon.decodeFrom(reader)
   * reader.close()
   *   }}}
   */
  def decodeFrom(
      in: java.io.Reader,
      options: DecodeOptions = DecodeOptions(),
  ): DecodeResult[JsonValue] =
    Try(Decoders.decodeFrom(in, options)).toEither.left.map {
      case err: DecodeError => err
      case other            => DecodeError.Unexpected(other.getMessage)
    }

  /**
   * Decodes the bytes of a TOON document, which is always UTF-8.
   *
   * Bytes that are not valid UTF-8 are an error. Use this instead of
   * `decode(new String(bytes, UTF_8))`, which replaces them with U+FFFD and decodes the damaged
   * text.
   *
   * @param bytes
   *   The whole document
   * @param options
   *   Decoding options
   * @return
   *   Right(jsonValue) on success, Left(error) on failure
   *
   * @example
   *   {{{
   * import java.nio.file.{Files, Paths}
   *
   * val result = Toon.decodeBytes(Files.readAllBytes(Paths.get("data.toon")))
   *   }}}
   */
  def decodeBytes(
      bytes: Array[Byte],
      options: DecodeOptions = DecodeOptions(),
  ): DecodeResult[JsonValue] =
    internal.StrictUtf8.decode(bytes).flatMap(decode(_, options))

}
