package io.toonformat.toon4s.internal

import java.io.StringWriter
import java.math.{BigDecimal => JBigDecimal, MathContext, RoundingMode}
import java.nio.charset.StandardCharsets.US_ASCII
import java.security.MessageDigest

import scala.util.Random

import io.toonformat.toon4s.Toon
import io.toonformat.toon4s.encode.Primitives
import munit.FunSuite

/** Doubles and floats have the fewest digits and the same text on every JDK (issue #157). */
class ShortestDecimalSpec extends FunSuite {

  // Counts up from one digit and does not use Double.toString. At a tie the even digit wins.
  private def reference(exact: JBigDecimal)(readsBack: JBigDecimal => Boolean): JBigDecimal =
    Iterator
      .from(1)
      .map { digits =>
        val both = List(RoundingMode.FLOOR, RoundingMode.CEILING)
          .map(mode => exact.round(new MathContext(digits, mode)))
        val scale = both.map(_.scale).max
        def isOdd(d: JBigDecimal) = d.setScale(scale).unscaledValue.testBit(0)
        both.filter(readsBack).sortBy(d => (d.subtract(exact).abs, isOdd(d)))
      }
      .collectFirst { case nearest :: _ => nearest }
      .getOrElse(exact)

  private def check(d: Double): Unit = {
    val expected = reference(new JBigDecimal(d))(_.doubleValue == d)
    assertEquals(ShortestDecimal(d), BigDecimal(expected), s"d=$d")
  }

  private def check(f: Float): Unit = {
    val expected = reference(new JBigDecimal(f.toDouble))(_.floatValue == f)
    assertEquals(ShortestDecimal(f), BigDecimal(expected), s"f=$f")
  }

  private def randomDoubles(seed: Long, count: Int): Iterator[Double] = {
    val random = new Random(seed)
    Iterator
      .continually(java.lang.Double.longBitsToDouble(random.nextLong()))
      .filter(_.isFinite)
      .take(count)
  }

  private def randomFloats(seed: Long, count: Int): Iterator[Float] = {
    val random = new Random(seed)
    Iterator
      .continually(java.lang.Float.intBitsToFloat(random.nextInt()))
      .filter(_.isFinite)
      .take(count)
  }

  private def around(d: Double): List[Double] = List(math.nextDown(d), d, math.nextUp(d))

  private def written(d: Double): String = {
    val out = new StringWriter
    Toon.encodeTo(
      d,
      out,
    ).fold(err => fail(s"encodeTo failed for $d: ${err.message}"), _ => out.toString)
  }

  test("known values, on their own, in a map, in a list and through a Writer") {
    val expected = List(
      1e23 -> "1e+23",
      2e23 -> "2e+23",
      -1e23 -> "-1e+23",
      1.8054453609416673e18 -> "1805445360941667300",
      Double.MinPositiveValue -> "5e-324",
      java.lang.Double.MIN_NORMAL -> "2.2250738585072014e-308",
      Double.MaxValue -> "1.7976931348623157e+308",
      1e-6 -> "0.000001",
      9.5e-7 -> "9.5e-7",
      942986665059271.75 -> "942986665059271.8", // .7 and .8 are equally near
      1e21 -> "1e+21",
      0.1 -> "0.1",
      0.0 -> "0",
      -0.0 -> "0",
      Double.NaN -> "null",
      Double.PositiveInfinity -> "null",
      Double.NegativeInfinity -> "null",
    )
    expected.foreach {
      case (d, text) =>
        assertEquals(Primitives.formatDouble(d), text, s"formatDouble of $d")
        assertEquals(Toon.encode(d), Right(text), s"encode of $d")
        assertEquals(written(d), text, s"encodeTo of $d")
        assertEquals(Toon.encode(Map("n" -> d)), Right(s"n: $text"), s"encode of a map with $d")
        assertEquals(
          Toon.encode(List(d, d)),
          Right(s"[2]: $text,$text"),
          s"encode of a list with $d",
        )
    }
  }

  test("doubles have the fewest digits and are the nearest such decimal") {
    randomDoubles(seed = 157L, count = 20000).foreach(check)
    (-1073 to 1023).map(math.scalb(1.0, _)).flatMap(around).foreach(check)
    (-323 to 308).map(k => s"1e$k".toDouble).flatMap(around).foreach(check)
    (0 to 3000).map(_ * Double.MinPositiveValue).foreach(check)
    around(Double.MaxValue).filter(_.isFinite).foreach(check)
  }

  test("floats have the fewest digits and are the nearest such decimal") {
    randomFloats(seed = 157L, count = 20000).foreach(check)
    (-148 to 127).map(math.scalb(1.0F, _)).foreach { f =>
      List(math.nextDown(f), f, math.nextUp(f)).foreach(check)
    }
    (0 to 3000).map(_ * Float.MinPositiveValue).foreach(check)
  }

  test("too many digits, as on JDK 18 and older, are taken away") {
    def shorten(d: Double, digits: Int): JBigDecimal = {
      val exact = new JBigDecimal(d)
      ShortestDecimal.shorten(exact.round(new MathContext(digits)), exact)(_.doubleValue == d)
    }

    val powersOfTwo = (-1022 to 1023).map(math.scalb(1.0, _))
    (randomDoubles(seed = 17L, count = 5000) ++ powersOfTwo).foreach { d =>
      val expected = reference(new JBigDecimal(d))(_.doubleValue == d)
      List(17, 18, 25).foreach { digits =>
        assertEquals(BigDecimal(shorten(d, digits)), BigDecimal(expected), s"d=$d from $digits")
      }
    }
  }

  test("a decimal reads back as the same double and the same float") {
    randomDoubles(seed = 1L, count = 100000).foreach(d =>
      assertEquals(ShortestDecimal(d).toDouble, d)
    )
    randomFloats(seed = 1L, count = 100000).foreach(f =>
      assertEquals(ShortestDecimal(f).toFloat, f)
    )
  }

  test("the text of random doubles and floats is the same bytes on every JDK and Scala version") {
    val digest = MessageDigest.getInstance("SHA-256")
    randomDoubles(seed = 23L, count = 100000)
      .foreach(d => digest.update(s"${Primitives.formatDouble(d)}\n".getBytes(US_ASCII)))
    randomFloats(seed = 23L, count = 100000).foreach { f =>
      digest.update(s"${Primitives.formatBigDecimal(ShortestDecimal(f))}\n".getBytes(US_ASCII))
    }
    assertEquals(
      digest.digest().map(b => f"$b%02x").mkString,
      "8b9f96cc4ac655f7a7cea50d9c4bdde8c4d612ffbacbbfc5517276ed1d579190",
    )
  }

}
