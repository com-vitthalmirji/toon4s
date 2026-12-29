package io.toonformat.toon4s
package decode

import scala.util.control.NonFatal

import io.toonformat.toon4s.JsonValue
import io.toonformat.toon4s.error.DecodeError

/**
 * Materializes TOON documents into [[JsonValue]] trees using the shared [[IncrementalDecoder]]
 * transition model.
 *
 * Every nested object, list and table reads its lines through a [[Scope]], and the root checks that
 * no line is left over. So a line is either decoded or an error, never skipped.
 */
object Decoders {

  def decode(input: String, options: DecodeOptions): JsonValue = {
    val isStrict = options.strictness == Strictness.Strict
    CountError.unwrap(
      IncrementalDecoder.materialize(
        LineSource.fromString(input, options.indent, isStrict),
        options,
        applyPathExpansion = true,
      )
    )
  }

  private[toon4s] def decodeFrom(in: java.io.Reader, options: DecodeOptions): JsonValue = {
    val isStrict = options.strictness == Strictness.Strict
    CountError.unwrap(
      IncrementalDecoder.materialize(
        LineSource.fromReader(in, options.indent, isStrict),
        options,
        applyPathExpansion = true,
      )
    )
  }

  /** Decodes in strict mode, and answers with the numbers if an array has a wrong count. */
  private[toon4s] def checkRows(input: String, options: DecodeOptions): RowCheck = {
    val strict = options.copy(strictness = Strictness.Strict)
    try {
      val parsed = IncrementalDecoder.materialize(
        LineSource.fromString(input, strict.indent, strict = true),
        strict,
        applyPathExpansion = true,
      )
      RowCheck.Complete(parsed)
    } catch {
      // An array stamps its header on the way out, so the location is there. Without one the
      // decode error is still better than wrapping it as unexpected
      case CountError(declared, actual, error, header) =>
        header.fold[RowCheck](RowCheck.Invalid(error))(RowCheck.Mismatch(declared, actual, _))
      case e: DecodeError => RowCheck.Invalid(e)
      case NonFatal(e)    => RowCheck.Invalid(DecodeError.Unexpected(e.getMessage))
    }
  }

  def decodeScan(scan: ScanResult, options: DecodeOptions): JsonValue =
    CountError.unwrap(
      IncrementalDecoder.materialize(
        LineSource.fromScanResult(scan),
        options,
        applyPathExpansion = false,
      )
    )

}
