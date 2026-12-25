package io.toonformat.toon4s.spark

import scala.jdk.CollectionConverters._

import io.toonformat.toon4s.spark.SparkToonOps._
import io.toonformat.toon4s.spark.testkit.SparkTestSuite
import org.apache.spark.sql.Row
import org.apache.spark.sql.types._

/** Numbers outside the plain decimal range: the text Spark writes, and the values it reads back. */
class NumberFormatTest extends SparkTestSuite {

  private val numbers = Seq(
    StructField("double", DoubleType),
    StructField("float", FloatType),
    StructField("large", DecimalType(38, 0)),
    StructField("small", DecimalType(38, 30)),
  )

  private val flat = StructType(numbers)

  // An array column sends the rows through the general path instead of the flat one
  private val nested = StructType(numbers :+ StructField("tags", ArrayType(StringType)))

  private def decimal(text: String, scale: Int) = new java.math.BigDecimal(text).setScale(scale)

  // A float that is exact as a double: 2^-30
  private val tiny = math.pow(2, -30).toFloat

  private val rows = List(
    Row(1e300D, tiny, decimal("1e30", 0), decimal("1e-20", 30)),
    Row(-2.5e-7D, -tiny, decimal("-12345678901234567890123456789", 0), decimal("0", 30)),
    Row(1e21D, 1.5F, decimal("1e21", 0), decimal("0.000001", 30)),
    Row(Double.MinPositiveValue, Float.MaxValue, decimal("7", 0), decimal("1.5", 30)),
  )

  private def documents(schema: StructType, data: List[Row]): Vector[String] =
    spark.createDataFrame(data.asJava, schema).coalesce(1).toToon(key = "n")
      .fold(error => fail(error.message), identity)

  test("the flat and the general path write the same numbers") {
    val expected = List(
      "1e+300,9.313225746154785e-10,1e+30,1e-20",
      "-2.5e-7,-9.313225746154785e-10,-12345678901234567890123456789,0",
      "1e+21,1.5,1e+21,0.000001",
      "5e-324,3.4028234663852886e+38,7,1.5",
    )
    assertEquals(
      documents(flat, rows).mkString.linesIterator.drop(1).map(_.trim).toList,
      expected,
    )
    rows.zip(expected).foreach {
      case (row, text) =>
        val document = documents(nested, List(Row.fromSeq(row.toSeq :+ Seq("a")))).mkString
        val written = document.linesIterator.map(_.trim.stripPrefix("- ")).collect {
          case s"$name: $number" if flat.fieldNames.contains(name) => number
        }
        assertEquals(written.mkString(","), text)
    }
  }

  test("all values are read back unchanged") {
    val nestedRows = rows.map(row => Row.fromSeq(row.toSeq :+ Seq("a")))
    List(flat -> rows, nested -> nestedRows).foreach {
      case (schema, data) =>
        val result = SparkToonOps.fromToon(documents(schema, data), schema)(spark)
          .fold(error => fail(error.message), _.take(10).toList)
        assertEquals(result, data)
    }
  }

  test("the JSON size estimate is the length of the JSON text") {
    val df = spark.createDataFrame(rows.asJava, flat).coalesce(1)
    val metrics = df.toonMetrics(ToonSparkOptions(key = "n"), NumberFormatTest.Length)
      .fold(error => fail(error.message), identity)
    val json = rows
      .map(row => SparkJsonInterop.encodeAsJson(SparkJsonInterop.rowToJsonValue(row, flat)))
      .mkString("""{"n":[""", ",", "]}")
    assertEquals(metrics.jsonTokenCount, json.length)
  }

}

object NumberFormatTest {

  /** Counts characters instead of tokens, to see the size that Spark estimates. */
  private object Length extends ToonMetrics.TokenEstimator {

    override def estimate(text: String): Int = text.length

    override def estimate(charCount: Long): Int = charCount.toInt

  }

}
