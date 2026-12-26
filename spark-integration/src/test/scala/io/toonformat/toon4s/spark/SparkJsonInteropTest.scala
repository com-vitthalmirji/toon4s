package io.toonformat.toon4s.spark

import scala.collection.immutable.VectorMap

import io.toonformat.toon4s.JsonValue
import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.spark.testkit.SparkTestSuite
import org.apache.spark.sql.Row
import org.apache.spark.sql.types._

class SparkJsonInteropTest extends SparkTestSuite {

  test("rowToJsonValue: convert simple row") {
    val schema = StructType(Seq(
      StructField("id", IntegerType),
      StructField("name", StringType),
      StructField("active", BooleanType),
    ))

    val row = Row(1, "Alice", true)
    val json = SparkJsonInterop.rowToJsonValue(row, schema)

    assertEquals(
      json,
      JObj(VectorMap(
        "id" -> JNumber(BigDecimal(1)),
        "name" -> JString("Alice"),
        "active" -> JBool(true),
      )),
    )
  }

  test("rowToJsonValue: handle null values") {
    val schema = StructType(Seq(
      StructField("name", StringType),
      StructField("age", IntegerType),
    ))

    val row = Row("Bob", null)
    val json = SparkJsonInterop.rowToJsonValue(row, schema)

    assertEquals(
      json,
      JObj(VectorMap(
        "name" -> JString("Bob"),
        "age" -> JNull,
      )),
    )
  }

  test("rowToJsonValue: handle numeric types") {
    val schema = StructType(Seq(
      StructField("int_val", IntegerType),
      StructField("long_val", LongType),
      StructField("double_val", DoubleType),
      StructField("float_val", FloatType),
    ))

    val row = Row(42, 100L, 3.14, 2.71F)
    val json = SparkJsonInterop.rowToJsonValue(row, schema)

    json match {
    case JObj(fields) =>
      assertEquals(fields("int_val"), JNumber(BigDecimal(42)))
      assertEquals(fields("long_val"), JNumber(BigDecimal(100)))
      assert(fields("double_val").isInstanceOf[JNumber])
      assert(fields("float_val").isInstanceOf[JNumber])
    case _ => fail("Expected JObj")
    }
  }

  test("rowToJsonValue: handle nested struct") {
    val innerSchema = StructType(Seq(
      StructField("city", StringType),
      StructField("zip", IntegerType),
    ))

    val schema = StructType(Seq(
      StructField("name", StringType),
      StructField("address", innerSchema),
    ))

    val row = Row("Alice", Row("NYC", 10001))
    val json = SparkJsonInterop.rowToJsonValue(row, schema)

    json match {
    case JObj(fields) =>
      assertEquals(fields("name"), JString("Alice"))
      assert(fields("address").isInstanceOf[JObj])
    case _ => fail("Expected JObj")
    }
  }

  test("rowToJsonValue: handle arrays") {
    val schema = StructType(Seq(
      StructField("tags", ArrayType(StringType))
    ))

    val row = Row(Seq("scala", "spark", "toon"))
    val json = SparkJsonInterop.rowToJsonValue(row, schema)

    json match {
    case JObj(fields) =>
      assertEquals(
        fields("tags"),
        JArray(Vector(
          JString("scala"),
          JString("spark"),
          JString("toon"),
        )),
      )
    case _ => fail("Expected JObj")
    }
  }

  test("jsonValueToRow: convert simple json") {
    val schema = StructType(Seq(
      StructField("id", IntegerType),
      StructField("name", StringType),
    ))

    val json = JObj(VectorMap(
      "id" -> JNumber(BigDecimal(1)),
      "name" -> JString("Alice"),
    ))

    val row = SparkJsonInterop.jsonValueToRow(json, schema)
    assertEquals(row.getInt(0), 1)
    assertEquals(row.getString(1), "Alice")
  }

  test("jsonValueToRow: handle missing fields") {
    val schema = StructType(Seq(
      StructField("id", IntegerType),
      StructField("name", StringType),
      StructField("age", IntegerType),
    ))

    val json = JObj(VectorMap(
      "id" -> JNumber(BigDecimal(1)),
      "name" -> JString("Alice"),
    ))

    val row = SparkJsonInterop.jsonValueToRow(json, schema)
    assertEquals(row.getInt(0), 1)
    assertEquals(row.getString(1), "Alice")
    assert(row.isNullAt(2))
  }

  test("rowToJsonValueSafe: handle conversion errors") {
    val schema = StructType(Seq(StructField("id", IntegerType)))
    val row = Row(1)

    val result = SparkJsonInterop.rowToJsonValueSafe(row, schema)
    assert(result.isRight)
  }

  test("jsonValueToRowSafe: handle conversion errors") {
    val schema = StructType(Seq(StructField("id", IntegerType)))
    val json = JObj(VectorMap("id" -> JNumber(BigDecimal(1))))

    val result = SparkJsonInterop.jsonValueToRowSafe(json, schema)
    assert(result.isRight)
  }

  test("jsonValueToRowSafe: fail on non-JObj") {
    val schema = StructType(Seq(StructField("id", IntegerType)))
    val json = JArray(Vector(JNumber(BigDecimal(1))))

    val result = SparkJsonInterop.jsonValueToRowSafe(json, schema)
    assert(result.isLeft)
  }

  test("round-trip: Row -> JsonValue -> Row") {
    val schema = StructType(Seq(
      StructField("id", IntegerType),
      StructField("name", StringType),
      StructField("score", DoubleType),
    ))

    val originalRow = Row(42, "test", 95.5)
    val json = SparkJsonInterop.rowToJsonValue(originalRow, schema)
    val reconstructedRow = SparkJsonInterop.jsonValueToRow(json, schema)

    assertEquals(reconstructedRow.getInt(0), 42)
    assertEquals(reconstructedRow.getString(1), "test")
    assertEquals(reconstructedRow.getDouble(2), 95.5, 0.0001)
  }

  test("rowToJsonValue: encode timestamp as ISO-8601") {
    val schema = StructType(Seq(
      StructField("event_time", TimestampType)
    ))

    val timestamp = java.sql.Timestamp.valueOf("2026-02-06 12:34:56")
    val row = Row(timestamp)

    val json = SparkJsonInterop.rowToJsonValue(row, schema)
    json match {
    case JObj(fields) =>
      fields("event_time") match {
      case JString(value) =>
        val parsed = java.time.Instant.parse(value)
        assertEquals(parsed, timestamp.toInstant)
      case other =>
        fail(s"Expected JString timestamp, got $other")
      }
    case other =>
      fail(s"Expected JObj, got $other")
    }
  }

  test("jsonValueToRow: decode ISO-8601 timestamp string") {
    val schema = StructType(Seq(
      StructField("event_time", TimestampType)
    ))

    val timestamp = java.sql.Timestamp.valueOf("2026-02-06 12:34:56")
    val json = JObj(VectorMap("event_time" -> JString(timestamp.toInstant.toString)))

    val row = SparkJsonInterop.jsonValueToRow(json, schema)
    assertEquals(row.getAs[java.sql.Timestamp](0).toInstant, timestamp.toInstant)
  }

  test("round-trip: timestamp_ntz uses LocalDateTime") {
    val schema = StructType(Seq(
      StructField("event_time_ntz", TimestampNTZType)
    ))

    val localDateTime = java.time.LocalDateTime.of(2026, 2, 6, 12, 34, 56, 123000000)
    val row = Row(localDateTime)

    val json = SparkJsonInterop.rowToJsonValue(row, schema)
    val reconstructed = SparkJsonInterop.jsonValueToRow(json, schema)

    assertEquals(reconstructed.getAs[java.time.LocalDateTime](0), localDateTime)
  }

  test("jsonValueToRowSafe: fail on invalid integer coercion") {
    val schema = StructType(Seq(StructField("id", IntegerType)))
    val json = JObj(VectorMap("id" -> JString("not-a-number")))

    val result = SparkJsonInterop.jsonValueToRowSafe(json, schema)
    assert(result.isLeft)
  }

  test("jsonValueToRowSafe: fail on invalid boolean coercion") {
    val schema = StructType(Seq(StructField("active", BooleanType)))
    val json = JObj(VectorMap("active" -> JString("sometimes")))

    val result = SparkJsonInterop.jsonValueToRowSafe(json, schema)
    assert(result.isLeft)
  }

  test("jsonValueToRow: decode map keys using schema key type") {
    val schema = StructType(Seq(
      StructField("scores", MapType(IntegerType, StringType, valueContainsNull = false))
    ))

    val json = JObj(VectorMap(
      "scores" -> JObj(VectorMap("1" -> JString("low"), "2" -> JString("high")))
    ))

    val row = SparkJsonInterop.jsonValueToRow(json, schema)
    val scores = row.getMap[Int, String](0)
    assertEquals(scores.get(1), Some("low"))
    assertEquals(scores.get(2), Some("high"))
  }

  test("rowToJsonValue: structs in structs, arrays and maps, three levels deep") {
    val leaf = StructType("fedcba".map(name => StructField(name.toString, IntegerType)))
    val middle = StructType(Seq(
      StructField("leaf", leaf),
      StructField("leaves", ArrayType(leaf)),
      StructField("byName", MapType(StringType, leaf)),
    ))
    val schema = StructType(Seq(StructField("id", IntegerType), StructField("middle", middle)))

    val leafRow = Row(1, 2, 3, 4, 5, null)
    val row = Row(7, Row(leafRow, Seq(leafRow, null), Map("k" -> leafRow)))

    // Compared as text, because the equality of two JObj ignores the order of the fields
    val leafJson = """{"f":1,"e":2,"d":3,"c":4,"b":5,"a":null}"""
    val expected =
      s"""{"id":7,"middle":{"leaf":$leafJson,"leaves":[$leafJson,null],"byName":{"k":$leafJson}}}"""
    val fromSchema = SparkJsonInterop.rowToJsonValue(row, schema)
    val fromPairs = SparkJsonInterop.rowToJsonValueWithFields(row, schema.fields.zipWithIndex)
    assertEquals(SparkJsonInterop.encodeAsJson(fromSchema), expected)
    assertEquals(SparkJsonInterop.encodeAsJson(fromPairs), expected)
  }

  // Issue #178: every row used to build the field and index pairs of each nested struct again
  test("rowToJsonValueWithFields: a nested struct costs no more than the same struct on its own") {
    val width = 40
    val names = (1 to width).map(i => s"f$i")
    val flat = StructType(names.map(StructField(_, StringType)))
    val flatRow = Row.fromSeq(names)

    // Three structs inside each other: the outer two hold the next one in an extra field
    def around(inner: StructType) = flat.add(StructField("inner", inner))
    val nested = around(around(flat))
    val nestedRow = Row.fromSeq(names :+ Row.fromSeq(names :+ flatRow))

    // The same three structs, one by one, with a string in place of the inner struct
    val wide = flat.add(StructField("inner", StringType))
    val wideRow = Row.fromSeq(names :+ "inner")

    val inOne = allocatedPerRow(nestedRow, nested)
    val oneByOne = allocatedPerRow(flatRow, flat) + 2 * allocatedPerRow(wideRow, wide)
    assert(inOne < oneByOne + 8 * width, s"$inOne bytes per row, one by one $oneByOne")
  }

  /** Bytes that converting one row allocates, with the fields prepared as in a partition loop. */
  private def allocatedPerRow(row: Row, schema: StructType): Long = {
    val threads = java.lang.management.ManagementFactory.getThreadMXBean
      .asInstanceOf[com.sun.management.ThreadMXBean]
    val fieldsWithIndex = schema.fields.zipWithIndex
    val rows = 2000

    def measure(): Long = {
      val before = threads.getCurrentThreadAllocatedBytes
      (1 to rows).foreach(_ => SparkJsonInterop.rowToJsonValueWithFields(row, fieldsWithIndex))
      (threads.getCurrentThreadAllocatedBytes - before) / rows
    }
    // The first rounds also count what the JVM does while it warms up
    Vector.fill(10)(measure()).min
  }

  test("jsonValueToRowSafe: an error names the column and not the value") {
    val text = JString("ada")
    val map = JObj(VectorMap("ada" -> JNumber(1)))
    def mapOf(key: DataType): DataType = MapType(key, IntegerType)

    List[(JsonValue, DataType, String)](
      (text, IntegerType, "Invalid integer value"),
      (text, LongType, "Invalid long value"),
      (text, DoubleType, "Invalid double value"),
      (text, BooleanType, "Invalid boolean value"),
      (text, DateType, "Invalid date value"),
      (text, TimestampType, "Invalid timestamp value"),
      (text, TimestampNTZType, "Invalid timestamp value"),
      (JString("a?"), BinaryType, "Invalid Base64 value"),
      (map, mapOf(IntegerType), "Invalid integer value"),
      (map, mapOf(BooleanType), "Invalid boolean map key"),
      (map, mapOf(DecimalType(10, 2)), "Invalid decimal map key"),
      (map, mapOf(DateType), "Invalid date map key"),
      (map, mapOf(TimestampType), "Invalid timestamp value"),
      (map, mapOf(BinaryType), "Unsupported MapType key type for decoding: binary"),
    ).foreach {
      case (value, dataType, reason) =>
        val inner = StructType(Seq(StructField("inner", dataType)))
        val outer = StructType(Seq(StructField("outer", inner)))
        val row = JObj(VectorMap("outer" -> JObj(VectorMap("inner" -> value))))
        assertEquals(
          SparkJsonInterop.jsonValueToRowSafe(row, outer).left.map(_.message),
          Left(
            s"Failed to convert JsonValue to Row: Column 'outer': Column 'inner': $reason"
          ),
        )
        intercept[IllegalArgumentException](SparkJsonInterop.jsonValueToRow(row, outer))
    }
  }

  test("rowToJsonValueSafe: a failure from other code gives only its class") {
    val schema = StructType(Seq(StructField("id", IntegerType)))
    assertEquals(
      SparkJsonInterop.rowToJsonValueSafe(Row("ada"), schema).left.map(_.message),
      Left("Failed to convert Row to JsonValue: unexpected java.lang.ClassCastException"),
    )
  }

  test("jsonValueToValue: keep large integers as Long, not rounded Double") {
    val big = JNumber(BigDecimal(Long.MaxValue))
    assertEquals(SparkJsonInterop.jsonValueToValue(big), Long.MaxValue)
  }

  test("jsonValueToValue: keep fractional numbers as Double") {
    val frac = JNumber(BigDecimal("25.5"))
    assertEquals(SparkJsonInterop.jsonValueToValue(frac), 25.5D)
  }

}
