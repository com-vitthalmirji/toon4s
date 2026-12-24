package io.toonformat.toon4s
package encode

/** The number format written out step by step, to compare the optimized code with. */
object NumberFormatReference {

  def apply(n: BigDecimal): String = {
    val plain = n.bigDecimal.stripTrailingZeros.toPlainString
    // n.abs would round a negative number to 34 digits
    val magnitude = BigDecimal.exact(n.bigDecimal.abs)
    if (n.signum == 0) "0"
    else if (magnitude >= BigDecimal("1e-6") && magnitude < BigDecimal("1e21")) plain
    else {
      val digits = n.bigDecimal.unscaledValue.abs.toString.reverse.dropWhile(_ == '0').reverse
      val exponent = n.precision - n.scale - 1
      val fraction = if (digits.length > 1) "." + digits.tail else ""
      val sign = if (n.signum < 0) "-" else ""
      val short = f"$sign%s${digits.head}%s$fraction%se$exponent%+d"
      if (short.length < plain.length) short else plain
    }
  }

}
