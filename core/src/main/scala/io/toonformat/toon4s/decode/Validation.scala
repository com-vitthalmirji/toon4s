package io.toonformat.toon4s
package decode

import io.toonformat.toon4s.{Constants => C, DecodeOptions, Delimiter, Strictness}
import io.toonformat.toon4s.decode.parsers.StringLiteralParser
import io.toonformat.toon4s.decode.validation.ValidationPolicy
import io.toonformat.toon4s.error.{DecodeError, ErrorLocation}

/**
 * Validation utilities for TOON decoding.
 *
 * ==Design: Adapter + Policy pattern==
 *
 * This object adapts the old validation API to the new [[validation.ValidationPolicy]] pattern,
 * maintaining backward compatibility while enabling testable policies.
 *
 * ==Migration plan==
 * Existing code uses implicit `Strictness` parameters. This object converts those to explicit
 * `ValidationPolicy` instances internally.
 */
private[decode] object Validation {

  /**
   * Validate depth limit to prevent stack overflow attacks.
   *
   * Always enforced (security), regardless of strictness.
   *
   * @param currentDepth
   *   Current nesting level
   * @param at
   *   Where an error is
   * @param options
   *   Decode options containing depth limit
   */
  def validateDepth(currentDepth: Int, at: ErrorLocation, options: DecodeOptions): Unit =
    validateDepth(currentDepth, Some(at), options)

  /** The same limit for path expansion, which works on values and has no place in the text. */
  def validateDepth(currentDepth: Int, options: DecodeOptions): Unit =
    validateDepth(currentDepth, None, options)

  private def validateDepth(
      currentDepth: Int,
      at: Option[ErrorLocation],
      options: DecodeOptions,
  ): Unit = {
    val policy = ValidationPolicy.fromStrictness(options.strictness)
    policy.validateDepth(currentDepth, options.maxDepth, at)
  }

  /**
   * Validate array length limit to prevent memory exhaustion.
   *
   * Always enforced (security), regardless of strictness.
   *
   * @param length
   *   Array length
   * @param at
   *   Where an error is
   * @param options
   *   Decode options containing length limit
   */
  def validateArrayLength(length: Int, at: ErrorLocation, options: DecodeOptions): Unit = {
    val policy = ValidationPolicy.fromStrictness(options.strictness)
    policy.validateArrayLength(length, options.maxArrayLength, Some(at))
  }

  /**
   * Validate the length a header declares.
   *
   * Only strict mode can reject an array by its header. In lenient mode the declared length is just
   * a hint, and [[validateNextItem]] checks the items instead.
   */
  def validateDeclaredLength(length: Int, at: ErrorLocation, options: DecodeOptions): Unit =
    if (options.strictness == Strictness.Strict) validateArrayLength(length, at, options)

  /**
   * Validate string length limit to prevent memory exhaustion.
   *
   * Always enforced (security), regardless of strictness.
   *
   * @param length
   *   String length
   * @param at
   *   Where an error is
   * @param options
   *   Decode options containing length limit
   */
  def validateStringLength(length: Int, at: ErrorLocation, options: DecodeOptions): Unit = {
    val policy = ValidationPolicy.fromStrictness(options.strictness)
    policy.validateStringLength(length, options.maxStringLength, Some(at))
  }

  /**
   * Assert that actual count matches expected count.
   *
   * Behavior depends on strictness:
   *   - Strict: Throws a [[CountError]] on mismatch
   *   - Lenient: Accepts silently
   *
   * @param actual
   *   Actual count
   * @param expected
   *   Expected count
   * @param itemType
   *   Description of items
   * @param at
   *   Where an error is
   * @param strictness
   *   Strictness mode
   */
  def assertExpectedCount(
      actual: Int,
      expected: Int,
      itemType: String,
      at: ErrorLocation,
  )(implicit strictness: Strictness): Unit = {
    val policy = ValidationPolicy.fromStrictness(strictness)
    try policy.validateArrayCount(actual, expected, itemType, Some(at))
    catch { case e: DecodeError => throw CountError(expected, actual, e) }
  }

  /**
   * Validate that an array may take one more item, before that item is read.
   *
   * Strict mode stops at the declared length, with a [[CountError]] that counts the item it stopped
   * at. The limit on the array length applies in both modes, and to the items that are there, since
   * lenient mode reads them all.
   *
   * @param count
   *   Number of items read so far
   * @param declared
   *   Declared length
   * @param itemType
   *   Description of item type (e.g., "tabular rows")
   * @param at
   *   Where the item is
   * @param options
   *   Decode options containing strictness and length limit
   */
  def validateNextItem(
      count: Int,
      declared: Int,
      itemType: String,
      at: ErrorLocation,
      options: DecodeOptions,
  ): Unit = {
    val policy = ValidationPolicy.fromStrictness(options.strictness)
    try policy.validateNoExtraItems(count >= declared, declared, itemType, Some(at))
    catch { case e: DecodeError => throw CountError(declared, count + 1, e) }
    policy.validateArrayLength(count + 1, options.maxArrayLength, Some(at))
  }

  /**
   * Validate that no blank lines exist in a range. An error is at the first one.
   *
   * @param startLine
   *   Start of range (exclusive)
   * @param endLine
   *   End of range (exclusive)
   * @param blankLines
   *   Vector of blank line positions
   * @param context
   *   Description of context (e.g., "list array")
   * @param strictness
   *   Strictness mode
   */
  def validateNoBlankLinesInRange(
      startLine: Int,
      endLine: Int,
      blankLines: Vector[BlankLine],
      context: String,
  )(implicit strictness: Strictness): Unit = {
    val policy = ValidationPolicy.fromStrictness(strictness)
    blankLines
      .find(blank => blank.lineNumber > startLine && blank.lineNumber < endLine)
      .foreach(blank =>
        policy.validateNoBlankLines(hasBlankLines = true, context, Some(blank.location))
      )
  }

  /** Validate tabular row width against expected leaf count in both strict and lenient modes. */
  def validateTabularRowWidth(actual: Int, expected: Int, at: ErrorLocation): Unit =
    if (actual != expected)
      throw DecodeError.Range(
        s"Expected $expected tabular row values, but found $actual",
        Some(at),
      )

  /** A line at row depth is a row unless an unquoted colon comes before the first delimiter. */
  def isDataRow(content: String, delimiter: Delimiter): Boolean = {
    val first = StringLiteralParser.findFirstUnquoted(content, delimiter.char, C.Colon)
    first < 0 || content.charAt(first) == delimiter.char
  }

}
