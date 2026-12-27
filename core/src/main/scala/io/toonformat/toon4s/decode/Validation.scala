package io.toonformat.toon4s
package decode

import io.toonformat.toon4s.{Constants => C, DecodeOptions, Delimiter, Strictness}
import io.toonformat.toon4s.decode.context.ParseContext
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
   * @param options
   *   Decode options containing depth limit
   */
  def validateDepth(currentDepth: Int, options: DecodeOptions): Unit = {
    val policy = ValidationPolicy.fromStrictness(options.strictness)
    policy.validateDepth(currentDepth, options.maxDepth)
  }

  /**
   * Validate depth limit with error location context.
   *
   * ==Enhanced error tracking==
   * This version enriches errors with ParseContext location information.
   *
   * @param currentDepth
   *   Current nesting level
   * @param options
   *   Decode options containing depth limit
   * @param ctx
   *   Parse context for error location
   */
  def validateDepth(currentDepth: Int, options: DecodeOptions, ctx: ParseContext): Unit = {
    ctx.withLocation {
      validateDepth(currentDepth, options)
    }
  }

  /**
   * Validate array length limit to prevent memory exhaustion.
   *
   * Always enforced (security), regardless of strictness.
   *
   * @param length
   *   Array length
   * @param options
   *   Decode options containing length limit
   */
  def validateArrayLength(length: Int, options: DecodeOptions): Unit = {
    val policy = ValidationPolicy.fromStrictness(options.strictness)
    policy.validateArrayLength(length, options.maxArrayLength)
  }

  /**
   * Validate the length a header declares.
   *
   * Only strict mode can reject an array by its header. In lenient mode the declared length is just
   * a hint, and [[validateNextItem]] checks the items instead.
   */
  def validateDeclaredLength(length: Int, options: DecodeOptions): Unit =
    if (options.strictness == Strictness.Strict) validateArrayLength(length, options)

  /**
   * Validate array length limit with error location context.
   *
   * @param length
   *   Array length
   * @param options
   *   Decode options containing length limit
   * @param ctx
   *   Parse context for error location
   */
  def validateArrayLength(length: Int, options: DecodeOptions, ctx: ParseContext): Unit = {
    ctx.withLocation {
      validateArrayLength(length, options)
    }
  }

  /**
   * Validate string length limit to prevent memory exhaustion.
   *
   * Always enforced (security), regardless of strictness.
   *
   * @param length
   *   String length
   * @param options
   *   Decode options containing length limit
   */
  def validateStringLength(length: Int, options: DecodeOptions): Unit = {
    val policy = ValidationPolicy.fromStrictness(options.strictness)
    policy.validateStringLength(length, options.maxStringLength)
  }

  /**
   * Validate string length limit with error location context.
   *
   * @param length
   *   String length
   * @param options
   *   Decode options containing length limit
   * @param ctx
   *   Parse context for error location
   */
  def validateStringLength(length: Int, options: DecodeOptions, ctx: ParseContext): Unit = {
    ctx.withLocation {
      validateStringLength(length, options)
    }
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
   * @param strictness
   *   Strictness mode
   */
  def assertExpectedCount(
      actual: Int,
      expected: Int,
      itemType: String,
  )(implicit strictness: Strictness): Unit = {
    val policy = ValidationPolicy.fromStrictness(strictness)
    try policy.validateArrayCount(actual, expected, itemType)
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
   * @param options
   *   Decode options containing strictness and length limit
   */
  def validateNextItem(
      count: Int,
      declared: Int,
      itemType: String,
      options: DecodeOptions,
  ): Unit = {
    val policy = ValidationPolicy.fromStrictness(options.strictness)
    try policy.validateNoExtraItems(count >= declared, declared, itemType)
    catch { case e: DecodeError => throw CountError(declared, count + 1, e) }
    policy.validateArrayLength(count + 1, options.maxArrayLength)
  }

  /**
   * Validate that no blank lines exist in a range.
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
    val hasBlankLines = blankLines.exists {
      blank => blank.lineNumber > startLine && blank.lineNumber < endLine
    }

    val policy = ValidationPolicy.fromStrictness(strictness)
    policy.validateNoBlankLines(hasBlankLines, context)
  }

  /** Validate tabular row width against expected leaf count in both strict and lenient modes. */
  def validateTabularRowWidth(actual: Int, expected: Int): Unit =
    if (actual != expected)
      throw DecodeError.Range(s"Expected $expected tabular row values, but found $actual")

  /** A line at row depth is a row unless an unquoted colon comes before the first delimiter. */
  def isDataRow(content: String, delimiter: Delimiter): Boolean = {
    val first = StringLiteralParser.findFirstUnquoted(content, delimiter.char, C.Colon)
    first < 0 || content.charAt(first) == delimiter.char
  }

}
