package io.toonformat.toon4s.spark

import scala.collection.immutable.VectorMap
import scala.jdk.CollectionConverters._

import io.toonformat.toon4s.{Delimiter, EncodeOptions, Toon}
import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.spark.SparkToonOps._
import io.toonformat.toon4s.spark.testkit.SparkTestSuite
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.types._

/**
 * The flat fast path must produce output byte-identical to the general JsonValue path. Reference is
 * computed by converting each row with SparkJsonInterop and encoding the wrapped tabular array.
 */
class SparkDirectEmitterTest extends SparkTestSuite {

  private val delimiters = List(Delimiter.Comma, Delimiter.Tab, Delimiter.Pipe)

  private def reference(
      df: DataFrame,
      key: String,
      maxRowsPerChunk: Int,
      options: EncodeOptions,
  ): Vector[String] = {
    val schema = df.schema
    df.take(1000)
      .toVector
      .map(r => SparkJsonInterop.rowToJsonValue(r, schema))
      .grouped(maxRowsPerChunk)
      .map(chunk =>
        Toon.encode(JObj(VectorMap(key -> JArray(chunk.toVector))), options).toOption.get
      )
      .toVector
  }

  private val fullSchema = StructType(Seq(
    StructField("s", StringType),
    StructField("i", IntegerType),
    StructField("l", LongType),
    StructField("d", DoubleType),
    StructField("f", FloatType),
    StructField("b", BooleanType),
    StructField("by", ByteType),
    StructField("sh", ShortType),
    StructField("dec", DecimalType(38, 18)),
    StructField("dt", DateType),
    StructField("ts", TimestampType),
    StructField("tsNtz", TimestampNTZType),
    StructField("bin", BinaryType),
    StructField("nil", NullType),
    StructField("iv", CalendarIntervalType),
  ))

  private val fullData = Seq(
    Row(
      "plain",
      42,
      Long.MaxValue,
      -0.0D,
      Float.PositiveInfinity,
      true,
      Byte.MaxValue,
      Short.MaxValue,
      new java.math.BigDecimal("12345678901234567890.123456789012345678"),
      java.sql.Date.valueOf("2026-02-06"),
      java.sql.Timestamp.from(java.time.Instant.parse("2026-02-06T12:34:56.789Z")),
      java.time.LocalDateTime.of(2026, 2, 6, 12, 34, 56, 789000000),
      Array[Byte](1, 2, 3),
      null,
      new org.apache.spark.unsafe.types.CalendarInterval(1, 2, 3000L),
    ),
    Row(
      "needs, quote\t|\"here\"",
      Int.MinValue,
      Long.MinValue,
      Double.NaN,
      -0.0F,
      false,
      Byte.MinValue,
      Short.MinValue,
      new java.math.BigDecimal("-0.500000000000000000"),
      java.sql.Date.valueOf("1969-12-31"),
      java.sql.Timestamp.from(java.time.Instant.parse("1969-12-31T23:59:59.123Z")),
      java.time.LocalDateTime.of(1969, 12, 31, 23, 59, 59, 123000000),
      Array.emptyByteArray,
      null,
      new org.apache.spark.unsafe.types.CalendarInterval(0, 0, 0L),
    ),
    Row(
      "",
      0,
      0L,
      Double.PositiveInfinity,
      Float.NaN,
      false,
      0.toByte,
      0.toShort,
      java.math.BigDecimal.ZERO.setScale(18),
      java.sql.Date.valueOf("1970-01-01"),
      java.sql.Timestamp.from(java.time.Instant.EPOCH),
      java.time.LocalDateTime.of(1970, 1, 1, 0, 0, 0),
      Array[Byte](-1, 0, 127),
      null,
      new org.apache.spark.unsafe.types.CalendarInterval(-1, -1, -1000L),
    ),
    Row(
      "trailing",
      1,
      1L,
      Double.NegativeInfinity,
      Float.NegativeInfinity,
      true,
      1.toByte,
      1.toShort,
      new java.math.BigDecimal("100.000000000000000000"),
      java.sql.Date.valueOf("2000-01-01"),
      java.sql.Timestamp.from(java.time.Instant.parse("2000-01-01T00:00:00Z")),
      java.time.LocalDateTime.of(2000, 1, 1, 0, 0, 0),
      Array[Byte](42),
      null,
      new org.apache.spark.unsafe.types.CalendarInterval(2, 0, 0L),
    ),
    Row(null, null, null, null, null, null, null, null, null, null, null, null, null, null, null),
  )

  test("flat fast path matches reference for every DataType, edge value, null, and delimiter") {
    val df = spark.createDataFrame(fullData.asJava, fullSchema).coalesce(1)
    delimiters.foreach { d =>
      val options = EncodeOptions(delimiter = d)
      val actual = df.toToon(ToonSparkOptions("rows", maxRowsPerChunk = 1000, options))
      assert(actual.isRight, clues(d))
      val expected = reference(df, "rows", maxRowsPerChunk = 1000, options)
      assertEquals(actual.toOption.get, expected, clues(d))
    }
  }

  test(
    "SparkToonOps.formatCell matches SparkJsonInterop single-field encoding for every DataType and null"
  ) {
    val rows = spark.createDataFrame(fullData.asJava, fullSchema).take(20)
    delimiters.foreach { d =>
      val options = EncodeOptions(delimiter = d)
      rows.foreach { row =>
        fullSchema.fields.zipWithIndex.foreach {
          case (field, idx) =>
            val cellToken = SparkToonOps.formatCell(row, idx, field.dataType, d)
            val singleSchema = StructType(Seq(field))
            val singleRow = Row(row.get(idx))
            val encoded = Toon
              .encode(
                JObj(VectorMap("k" -> SparkJsonInterop.rowToJsonValue(singleRow, singleSchema))),
                options,
              )
              .toOption
              .get
            val prefix = s"k:\n  ${field.name}: "
            val expectedToken = encoded.stripPrefix(prefix)
            assertEquals(
              cellToken,
              expectedToken,
              s"mismatch for field=${field.name} type=${field.dataType} delim=$d value=${row.get(idx)}",
            )
        }
      }
    }
  }

  test("flat fast path matches reference across chunk boundaries") {
    val schema = StructType(Seq(
      StructField("id", LongType),
      StructField("name", StringType),
    ))
    val data = (1 to 7).map(i => Row(i.toLong, s"user$i"))
    val df = spark.createDataFrame(data.asJava, schema).coalesce(1)
    val options = EncodeOptions()

    val actual = df.toToon(ToonSparkOptions("rows", maxRowsPerChunk = 2, options))
    assert(actual.isRight)
    val expected = reference(df, "rows", maxRowsPerChunk = 2, options)
    assertEquals(actual.toOption.get, expected)
  }

  test("nested schema still uses the general path and round-trips") {
    val schema = StructType(Seq(
      StructField("id", IntegerType),
      StructField("tags", ArrayType(StringType)),
    ))
    val data = Seq(Row(1, Seq("a", "b")), Row(2, Seq("c")))
    val df = spark.createDataFrame(data.asJava, schema).coalesce(1)

    val actual = df.toToon(ToonSparkOptions("rows", maxRowsPerChunk = 1000))
    assert(actual.isRight)
    val expected = reference(df, "rows", maxRowsPerChunk = 1000, EncodeOptions())
    assertEquals(actual.toOption.get, expected)
  }

}
