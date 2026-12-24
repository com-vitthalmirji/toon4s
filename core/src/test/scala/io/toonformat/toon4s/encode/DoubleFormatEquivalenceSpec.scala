package io.toonformat.toon4s
package encode

import scala.concurrent.duration._
import scala.util.Random

import io.toonformat.toon4s.internal.ShortestDecimal
import munit.FunSuite

/**
 * The no-box formatDouble must be byte-identical to the BigDecimal based formatting for every
 * finite double.
 */
class DoubleFormatEquivalenceSpec extends FunSuite {

  // On JDK 18 and older two million doubles can take longer than the default of 30 seconds
  override val munitTimeout = 2.minutes

  private def reference(d: Double): String = NumberFormatReference(ShortestDecimal(d))

  private def check(d: Double): Unit =
    assertEquals(
      Primitives.formatDouble(d),
      reference(d),
      s"d=$d bits=${java.lang.Double.doubleToLongBits(d)}",
    )

  private val curated = List(
    0.0D,
    -0.0D,
    1.0D,
    -1.0D,
    0.5D,
    -0.5D,
    3.14D,
    100.0D,
    0.001D,
    0.0001D,
    1e7D,
    1e-3D,
    1e-4D,
    1e10D,
    1e20D,
    1e-20D,
    1.5e3D,
    1.23e10D,
    123.456D,
    9999999.0D,
    10000000.0D,
    Double.MinValue,
    Double.MaxValue,
    Double.MinPositiveValue,
    -Double.MinPositiveValue,
    java.lang.Double.MIN_VALUE,
    2.5D,
    -2.5D,
    12345678.9D,
    0.1D,
    0.2D,
    0.3D,
  )

  test("curated doubles are byte-identical") {
    curated.foreach(check)
  }

  test("powers of ten are byte-identical") {
    (-320 to 308).foreach { k =>
      val d = java.lang.Double.parseDouble("1e" + k)
      if (!d.isInfinite && d != 0.0) check(d)
    }
  }

  test("random bit patterns are byte-identical") {
    val rnd = new Random(42L)
    var i = 0
    while (i < 2000000) {
      val d = java.lang.Double.longBitsToDouble(rnd.nextLong())
      if (!d.isNaN && !d.isInfinite) check(d)
      i += 1
    }
  }

  test("random scaled doubles are byte-identical") {
    val rnd = new Random(7L)
    var i = 0
    while (i < 500000) {
      val d = rnd.nextGaussian() * math.pow(10.0, rnd.nextInt(40) - 20)
      if (!d.isNaN && !d.isInfinite) check(d)
      i += 1
    }
  }

  test("microbench new vs old") {
    assume(sys.env.get("TOON4S_BENCH").contains("true"), "set TOON4S_BENCH=true to run")
    val rnd = new Random(1L)
    val data = Array.fill(2000000)(rnd.nextGaussian() * 1000.0)
    def runNew(): Long = {
      var acc = 0L; var i = 0
      while (i < data.length) { acc += Primitives.formatDouble(data(i)).length; i += 1 }
      acc
    }
    def runOld(): Long = {
      var acc = 0L; var i = 0
      while (i < data.length) { acc += reference(data(i)).length; i += 1 }
      acc
    }
    (1 to 3).foreach(_ => { runNew(); runOld() })
    val t0 = System.nanoTime(); runNew(); val tn = System.nanoTime() - t0
    val t1 = System.nanoTime(); runOld(); val to = System.nanoTime() - t1
    println(
      f"formatDouble new=${tn / 1e6}%.1fms old=${to / 1e6}%.1fms speedup=${to.toDouble / tn}%.2fx"
    )
  }

}
