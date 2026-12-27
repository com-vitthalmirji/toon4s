package io.toonformat.toon4s

/**
 * Configuration options for encoding values to TOON format.
 *
 * ==Usage==
 * {{{
 * import io.toonformat.toon4s._
 *
 * // Default options (2-space indent, comma delimiter)
 * val default = EncodeOptions()
 *
 * // Custom indent and tab delimiter
 * val custom = EncodeOptions(indent = 4, delimiter = Delimiter.Tab)
 *
 * Toon.encode(data, custom)
 * }}}
 *
 * @param indent
 *   Number of spaces per indentation level (default: 2). Must be positive.
 * @param delimiter
 *   Delimiter character for inline arrays and tabular data (default: Comma). See [[Delimiter]] for
 *   options.
 * @param keyFolding
 *   Optional dotted-path key folding (default: Off). When set to [[KeyFolding.Safe]], chains of
 *   single-key objects that satisfy IdentifierSegment rules are folded into `a.b` style keys.
 * @param flattenDepth
 *   Maximum number of segments to fold when [[KeyFolding.Safe]] is enabled (default: unlimited).
 * @param replacer
 *   Optional value transformation applied before encoding. The callback receives the key (empty for
 *   the root and the decimal index for array elements), value, and structured path. Return `None`
 *   to omit an object field or array element; `None` at the root leaves the root value in place.
 * @param maxDepth
 *   Maximum nesting depth of objects and arrays (default: Some(1000), None = no limit), as in
 *   [[DecodeOptions]]. A deeper value, or one that contains itself, is an error. Without a limit
 *   such a value overflows the stack.
 *
 * @see
 *   [[Delimiter]] for delimiter options
 * @see
 *   [[Toon.encode]] for encoding with options
 */
final case class EncodeOptions(
    indent: Int = 2,
    delimiter: Delimiter = Delimiter.Comma,
    keyFolding: KeyFolding = KeyFolding.Off,
    flattenDepth: Int = Int.MaxValue,
    replacer: Option[EncodeReplacer] = None,
    maxDepth: Option[Int] = Some(1000),
) {

  // The shape 0.11.1 published, so code compiled against it still links
  def this(
      indent: Int,
      delimiter: Delimiter,
      keyFolding: KeyFolding,
      flattenDepth: Int,
      replacer: Option[EncodeReplacer],
  ) = this(indent, delimiter, keyFolding, flattenDepth, replacer, Some(1000))

  def this(indent: Int, delimiter: Delimiter, keyFolding: KeyFolding, flattenDepth: Int) =
    this(indent, delimiter, keyFolding, flattenDepth, None)

  require(indent > 0, s"indent must be positive, got: $indent")

  require(indent <= 32, s"indent must be <= 32 for readability, got: $indent")

  require(flattenDepth >= 0, s"flattenDepth must be non-negative, got: $flattenDepth")

  maxDepth.foreach {
    depth => require(depth > 0, s"maxDepth must be positive if specified, got: $depth")
  }

  def copy(
      indent: Int = this.indent,
      delimiter: Delimiter = this.delimiter,
      keyFolding: KeyFolding = this.keyFolding,
      flattenDepth: Int = this.flattenDepth,
      replacer: Option[EncodeReplacer] = this.replacer,
      maxDepth: Option[Int] = this.maxDepth,
  ): EncodeOptions =
    new EncodeOptions(indent, delimiter, keyFolding, flattenDepth, replacer, maxDepth)

  def copy(
      indent: Int,
      delimiter: Delimiter,
      keyFolding: KeyFolding,
      flattenDepth: Int,
  ): EncodeOptions =
    new EncodeOptions(indent, delimiter, keyFolding, flattenDepth, replacer, maxDepth)

  // The shape 0.11.1 published, so code compiled against it still links
  def copy(
      indent: Int,
      delimiter: Delimiter,
      keyFolding: KeyFolding,
      flattenDepth: Int,
      replacer: Option[EncodeReplacer],
  ): EncodeOptions =
    new EncodeOptions(indent, delimiter, keyFolding, flattenDepth, replacer, maxDepth)

}

object EncodeOptions {

  def apply(
      indent: Int,
      delimiter: Delimiter,
      keyFolding: KeyFolding,
      flattenDepth: Int,
  ): EncodeOptions =
    new EncodeOptions(indent, delimiter, keyFolding, flattenDepth)

  // The shape 0.11.x published, so code compiled against it still links
  def apply(
      indent: Int,
      delimiter: Delimiter,
      keyFolding: KeyFolding,
      flattenDepth: Int,
      replacer: Option[EncodeReplacer],
  ): EncodeOptions =
    new EncodeOptions(indent, delimiter, keyFolding, flattenDepth, replacer)

}

sealed trait KeyFolding

object KeyFolding {

  case object Off extends KeyFolding

  case object Safe extends KeyFolding

}

/** A segment in the path passed to an encode-time replacer. */
sealed trait PathSegment

object PathSegment {

  final case class Field(name: String) extends PathSegment

  final case class Index(index: Int) extends PathSegment

}

/**
 * A value returned by an encode-time replacer.
 *
 * `Json` replaces the current value with another JSON-compatible value. `RawString` is emitted
 * verbatim when the current value is primitive; for containers it is ignored.
 */
sealed trait EncodeReplacement

object EncodeReplacement {

  final case class Json(value: JsonValue) extends EncodeReplacement

  final case class RawString(value: String) extends EncodeReplacement

}
