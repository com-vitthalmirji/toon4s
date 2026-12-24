package io.toonformat.toon4s.internal

import java.math.{BigDecimal => JBigDecimal, MathContext}
import java.math.RoundingMode.{CEILING, FLOOR, HALF_EVEN}

import scala.annotation.tailrec

/**
 * The decimal for a finite double or float: the fewest digits that read back as the same value, and
 * the nearest such decimal if there are several, the even one at a tie (spec section 2).
 *
 * `Double.toString` and `Float.toString` give exactly this since JDK 19, except for the smallest
 * subnormal numbers, where they write two digits although one is enough. Older JDKs can write more
 * digits than needed (JDK-4511638), such as 9.999999999999999E22 for 1e23. So their text is only
 * used when it is known to be the shortest, and the output is the same on every JDK.
 */
private[toon4s] object ShortestDecimal {

  private val jdkWritesShortest = java.lang.Double.toString(1e23) == "1.0E23"

  def apply(d: Double): BigDecimal = fromText(d, java.lang.Double.toString(d))

  /** The same as `apply(d)`, for a caller that already has the result of `Double.toString(d)`. */
  def fromText(d: Double, text: String): BigDecimal =
    if (isShortest(d, text)) BigDecimal(text)
    else BigDecimal(shorten(new JBigDecimal(text), new JBigDecimal(d))(_.doubleValue == d))

  def apply(f: Float): BigDecimal = {
    val text = java.lang.Float.toString(f)
    if (isShortest(f, text)) BigDecimal(text)
    else BigDecimal(shorten(new JBigDecimal(text), new JBigDecimal(f.toDouble))(_.floatValue == f))
  }

  /**
   * Whether `text`, the result of `Double.toString(d)`, has the fewest digits.
   *
   * Two decimals of up to 15 digits never read back as the same normal double, so a text with one
   * dot and up to 15 digits is the shortest on every JDK.
   */
  def isShortest(d: Double, text: String): Boolean =
    d == 0.0 ||
      math.abs(d) >= java.lang.Double.MIN_NORMAL && (jdkWritesShortest || text.length <= 16)

  // The same for a float, where the limit is 6 digits
  private def isShortest(f: Float, text: String): Boolean =
    f == 0.0F ||
      math.abs(f) >= java.lang.Float.MIN_NORMAL && (jdkWritesShortest || text.length <= 7)

  /**
   * Take digits away from `decimal`, which reads back as the value `exact`, for as long as one of
   * the two shorter decimals next to it still reads back. If neither does, no other one can,
   * because the decimals that read back lie next to each other.
   *
   * With the number of digits known, the result is the decimal nearest to `exact`, the even one at
   * a tie. Just below a power of two the values are closer together, so there the nearest one may
   * not read back. Then `decimal` is the only one that does.
   */
  @tailrec
  private[internal] def shorten(decimal: JBigDecimal, exact: JBigDecimal)(
      readsBack: JBigDecimal => Boolean
  ): JBigDecimal = {
    val digits = decimal.stripTrailingZeros.precision
    val shorter =
      if (digits == 1) None
      else
        Iterator(FLOOR, CEILING)
          .map(mode => decimal.round(new MathContext(digits - 1, mode)))
          .find(readsBack)
    shorter match {
    case Some(next) => shorten(next, exact)(readsBack)
    case None       =>
      val nearest = exact.round(new MathContext(digits, HALF_EVEN))
      if (readsBack(nearest)) nearest else decimal
    }
  }

}
