package io.toonformat.toon4s
package encode

import scala.annotation.tailrec

import io.toonformat.toon4s.{Constants => C, Delimiter}
import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.error.{EncodeError, MessageText}
import io.toonformat.toon4s.internal.{ShortestDecimal, UnicodeText}

private[toon4s] object Primitives {

  def encodePrimitive(p: JsonValue, delim: Delimiter): String = p match {
  case JNull      => C.NullLiteral
  case JBool(b)   => if (b) C.TrueLiteral else C.FalseLiteral
  case JNumber(n) => normalizeNumber(n)
  case JString(s) => encodeStringLiteral(s, delim)
  case other => throw new IllegalArgumentException(s"Not a primitive: ${MessageText.kindOf(other)}")
  }

  def encodeStringLiteral(s: String, delim: Delimiter): String = {
    if (isSafeUnquoted(s, delim)) s else quoteAndEscape(s)
  }

  /** Like `encodePrimitive`, for a document that is only this value. */
  def encodeRootPrimitive(p: JsonValue, delim: Delimiter): String = p match {
  // Without quotes the decoder would take the first character for a byte-order mark
  case JString(s) if s.startsWith(C.ByteOrderMark) => quoteAndEscape(s)
  case _                                           => encodePrimitive(p, delim)
  }

  def quoteAndEscape(s: String): String = {
    val out = new java.lang.StringBuilder(s.length + 18)
    appendQuoted(s, out)
    out.toString
  }

  /**
   * Writes `s` in quotes, with the escapes of spec section 7.1. A `StringBuilder` and a `Writer`
   * are both `Appendable`, so `encode` and `encodeTo` share this.
   */
  private def appendQuoted(s: String, out: Appendable): Unit = {
    val unpaired = UnicodeText.unpairedSurrogate(s)
    if (unpaired >= 0)
      throw EncodeError.Normalization(
        s"Cannot encode a string with the unpaired surrogate ${UnicodeText.codeUnit(s, unpaired)}"
      )

    @tailrec
    def loop(i: Int): Unit =
      if (i < s.length) {
        s.charAt(i) match {
        case '\\'         => out.append("\\\\")
        case '"'          => out.append("\\\"")
        case '\n'         => out.append("\\n")
        case '\r'         => out.append("\\r")
        case '\t'         => out.append("\\t")
        case c if c < ' ' => out.append(f"\\u${c.toInt}%04x")
        case c            => out.append(c)
        }
        loop(i + 1)
      }

    out.append('"')
    loop(0)
    out.append('"')
    ()
  }

  // Spec section 2 requires plain decimal for zero and for 1e-6 <= |n| < 1e21, and permits an
  // exponent outside that range. There, the exponent form is used when it is the shorter one:
  // 1e1000 would take 1001 digits, but an exact 30-digit integer stays as it is.
  private def normalizeNumber(n: BigDecimal): String = {
    val bd = n.bigDecimal
    // Fast path: integral value (no fractional digits) that fits in a long. The canonical form of
    // such a value is just its digits, so skip stripTrailingZeros and toPlainString. The digit
    // bound keeps the long conversion exact (a value with at most 18 digits cannot overflow long).
    if (bd.scale() <= 0 && (bd.precision().toLong - bd.scale()) <= 18) {
      java.lang.Long.toString(bd.longValue())
    } else {
      val digits = bd.stripTrailingZeros
      val exponent = digits.precision().toLong - digits.scale() - 1
      if (digits.signum() == 0) "0"
      else if (exponent >= -6 && exponent < 21) digits.toPlainString
      else {
        val compact = digits.toString.replace('E', 'e')
        if (compact.length < plainLength(digits)) compact else digits.toPlainString
      }
    }
  }

  // The length of n.toPlainString for a non-zero n, without building the string
  private def plainLength(n: java.math.BigDecimal): Long = {
    val precision = n.precision().toLong
    val scale = n.scale().toLong
    val sign = if (n.signum() < 0) 1 else 0
    if (scale <= 0) sign + precision - scale
    else if (scale < precision) sign + precision + 1
    else sign + scale + 2
  }

  // Raw-value primitive formatting. Lets typed callers (such as the Spark integration) emit
  // canonical TOON tokens straight from primitive values without first wrapping them in a
  // JsonValue. Output is identical to encodePrimitive for the same value.
  //
  // formatLong never allocates a BigDecimal, formatBigInt not for a value that fits in a long, and
  // formatDouble not in the range where the spec requires plain decimal.

  val nullToken: String = C.NullLiteral

  def formatBoolean(b: Boolean): String = if (b) C.TrueLiteral else C.FalseLiteral

  def formatLong(n: Long): String = java.lang.Long.toString(n)

  def formatBigInt(n: BigInt): String =
    if (n.bitLength < 64) n.toString else formatBigDecimal(BigDecimal(n))

  /**
   * Format a double in canonical TOON form, with the digits of [[ShortestDecimal]]. In the range
   * where the spec requires plain decimal, this reformats the text of Double.toString in one pass
   * into a single buffer, without allocating a BigDecimal, if that text has the shortest digits.
   * The output is byte-identical to formatBigDecimal(ShortestDecimal(d)). NaN and the infinities
   * are null (section 3).
   */
  def formatDouble(d: Double): String = {
    val magnitude = math.abs(d)
    if (!d.isFinite) nullToken
    else if (d == 0.0) "0" // covers +0.0 and -0.0
    else {
      val text = java.lang.Double.toString(d)
      if (magnitude >= 1e-6 && magnitude < 1e21 && ShortestDecimal.isShortest(d, text)) {
        val sb = new java.lang.StringBuilder(24)
        appendCanonicalDouble(sb, text)
        sb.toString
      } else formatBigDecimal(ShortestDecimal.fromText(d, text))
    }
  }

  private def appendCanonicalDouble(sb: java.lang.StringBuilder, s: String): Unit = {
    val n = s.length
    var start = 0
    if (s.charAt(0) == '-') {
      sb.append('-')
      start = 1
    }
    val dot = s.indexOf('.', start)
    val eIdx = s.indexOf('E', start)
    val intEnd = dot
    val fracStart = dot + 1
    val fracEnd = if (eIdx < 0) n else eIdx
    val exp = if (eIdx < 0) 0 else parseExp(s, eIdx + 1, n)
    val intLen = intEnd - start
    val fracLen = fracEnd - fracStart
    val totalDigits = intLen + fracLen
    // The decimal point sits after `pointPos` significant digits once the exponent is applied.
    val pointPos = intLen + exp

    def digitAt(k: Int): Char =
      if (k < intLen) s.charAt(start + k) else s.charAt(fracStart + (k - intLen))

    if (pointPos <= 0) {
      // All digits are fractional: 0.00...digits, with trailing zeros stripped.
      var last = totalDigits - 1
      while (last >= 0 && digitAt(last) == '0') last -= 1
      sb.append('0').append('.')
      var z = 0
      while (z < -pointPos) { sb.append('0'); z += 1 }
      var k = 0
      while (k <= last) { sb.append(digitAt(k)); k += 1 }
    } else if (pointPos >= totalDigits) {
      // Integer value: all digits plus trailing zeros from the exponent.
      var k = 0
      while (k < totalDigits) { sb.append(digitAt(k)); k += 1 }
      var z = 0
      while (z < pointPos - totalDigits) { sb.append('0'); z += 1 }
    } else {
      // Mixed: integer part then fractional part with trailing zeros stripped.
      var k = 0
      while (k < pointPos) { sb.append(digitAt(k)); k += 1 }
      var last = totalDigits - 1
      while (last >= pointPos && digitAt(last) == '0') last -= 1
      if (last >= pointPos) {
        sb.append('.')
        var j = pointPos
        while (j <= last) { sb.append(digitAt(j)); j += 1 }
      }
    }
  }

  private def parseExp(s: String, from: Int, to: Int): Int = {
    var i = from
    var neg = false
    if (s.charAt(i) == '-') { neg = true; i += 1 }
    var v = 0
    while (i < to) {
      v = v * 10 + (s.charAt(i) - '0')
      i += 1
    }
    if (neg) -v else v
  }

  def formatBigDecimal(n: BigDecimal): String = normalizeNumber(n)

  def encodeKey(key: String): String = {
    if (isValidUnquotedKey(key)) key else quoteAndEscape(key)
  }

  private def isAsciiLetter(c: Char): Boolean =
    (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z')

  private def isAsciiDigit(c: Char): Boolean = c >= '0' && c <= '9'

  // Hand-rolled scan equivalent to "^[A-Za-z_][A-Za-z0-9_.]*$". Avoids a regex Matcher per key.
  def isValidUnquotedKey(key: String): Boolean = {
    if (key.isEmpty) false
    else {
      val first = key.charAt(0)
      if (!(isAsciiLetter(first) || first == '_')) false
      else {
        var i = 1
        var ok = true
        while (ok && i < key.length) {
          val c = key.charAt(i)
          if (!(isAsciiLetter(c) || isAsciiDigit(c) || c == '_' || c == '.')) ok = false
          i += 1
        }
        ok
      }
    }
  }

  /** Whether a decoder reads `value` back without quotes (spec section 7.2). */
  def isSafeUnquoted(value: String, delim: Delimiter): Boolean =
    value.nonEmpty &&
      value.charAt(0) != C.Space &&
      value.charAt(value.length - 1) != C.Space &&
      !value.startsWith(C.ListItemMarker) &&
      !value.startsWith(C.CommentMarker) &&
      !isBooleanOrNull(value) &&
      !isNumericLike(value) &&
      hasNoSyntax(value, delim.char)

  // An unpaired surrogate counts as unsafe, so that it always ends up in appendQuoted
  private def hasNoSyntax(value: String, delim: Char): Boolean = {
    @tailrec
    def loop(i: Int): Boolean =
      if (i >= value.length) true
      else
        value.charAt(i) match {
        case ':' | '"' | '\\' | '[' | ']' | '{' | '}' => false
        case c if c < ' ' || c == delim               => false
        case c if Character.isSurrogate(c)            =>
          if (UnicodeText.startsPair(value, i)) loop(i + 2) else false
        case _ => loop(i + 1)
        }
    loop(0)
  }

  private def isBooleanOrNull(value: String): Boolean =
    value == C.TrueLiteral || value == C.FalseLiteral || value == C.NullLiteral

  // Hand-rolled scan equivalent to "^[+-]?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?$". Avoids a regex Matcher
  // per value on the encode hot path.
  private def isNumericLike(value: String): Boolean = {
    def isAt(i: Int, a: Char, b: Char): Boolean =
      i < value.length && (value.charAt(i) == a || value.charAt(i) == b)
    def skipSign(i: Int): Int = if (isAt(i, '+', '-')) i + 1 else i
    @tailrec
    def skipDigits(i: Int): Int =
      if (i < value.length && isAsciiDigit(value.charAt(i))) skipDigits(i + 1) else i

    // Digits have to follow at `start`, and nothing may follow them
    def isRestDigits(start: Int): Boolean =
      start < value.length && skipDigits(start) == value.length

    val start = skipSign(0)
    val intEnd = skipDigits(start)
    if (intEnd == start) false
    else {
      val fraction = if (isAt(intEnd, '.', '.')) intEnd + 1 else intEnd
      val end = skipDigits(fraction)
      val fractionHasDigits = fraction == intEnd || end > fraction
      fractionHasDigits &&
      (end == value.length || isAt(end, 'e', 'E') && isRestDigits(skipSign(end + 1)))
    }
  }

  // Writer-based primitive emission (avoids intermediate strings)
  def writePrimitive(p: JsonValue, delim: Delimiter, out: java.io.Writer): Unit = p match {
  case JNull      => out.write(C.NullLiteral)
  case JBool(b)   => if (b) out.write(C.TrueLiteral) else out.write(C.FalseLiteral)
  case JNumber(n) => out.write(normalizeNumber(n))
  case JString(s) => writeStringLiteral(s, delim, out)
  case other => throw new IllegalArgumentException(s"Not a primitive: ${MessageText.kindOf(other)}")
  }

  def writeStringLiteral(s: String, delim: Delimiter, out: java.io.Writer): Unit =
    if (isSafeUnquoted(s, delim)) out.write(s) else appendQuoted(s, out)

}
