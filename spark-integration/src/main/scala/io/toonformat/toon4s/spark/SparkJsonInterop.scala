package io.toonformat.toon4s.spark

import scala.collection.immutable.VectorMap
import scala.jdk.CollectionConverters._
import scala.util.Try

import io.toonformat.toon4s.JsonValue
import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.encode.Primitives
import io.toonformat.toon4s.error.MessageText
import io.toonformat.toon4s.internal.ShortestDecimal
import io.toonformat.toon4s.spark.error.SparkToonError
import org.apache.spark.sql.Row
import org.apache.spark.sql.types._

/**
 * Pure functional conversions between Spark Row and toon4s JsonValue.
 *
 * ==Design principles==
 *   - All functions are pure (referentially transparent, no side effects)
 *   - Exhaustive pattern matching on Spark DataTypes
 *   - Defensive null handling throughout
 *   - Immutable data structures (Vector, VectorMap)
 *   - Type-safe conversions with explicit error handling
 *
 * ==Usage==
 * {{{
 * import io.toonformat.toon4s.spark.SparkJsonInterop
 *
 * val row: Row = df.take(1).head
 * val schema: StructType = df.schema
 *
 * // Convert Row to JsonValue
 * val json: JsonValue = SparkJsonInterop.rowToJsonValue(row, schema)
 *
 * // Convert back to Row
 * val reconstructed: Row = SparkJsonInterop.jsonValueToRow(json, schema)
 * }}}
 */
object SparkJsonInterop {

  /**
   * Convert Spark Row to JsonValue object.
   *
   * Pure function that transforms a Spark Row into a JObj with field names from schema. Handles
   * null values explicitly as JNull.
   *
   * @param row
   *   Spark Row with values
   * @param schema
   *   StructType defining field types and names
   * @return
   *   JsonValue representing the row as JObj
   *
   * @example
   *   {{{
   * val df = Seq((1, "Alice", 25)).toDF("id", "name", "age")
   * val row = df.take(1).head
   * val json = rowToJsonValue(row, df.schema)
   * // json: JObj(VectorMap("id" -> JNumber(1), "name" -> JString("Alice"), "age" -> JNumber(25)))
   *   }}}
   */
  def rowToJsonValue(row: Row, schema: StructType): JsonValue = {
    // The position in `fields` is the position in the row, so no index pairs are needed
    val fields = schema.fields
    JObj(VectorMap.from(Iterator.tabulate(fields.length)(i => namedValue(row, fields(i), i))))
  }

  /**
   * Convert Spark Row to JsonValue using pre-computed field index pairs.
   *
   * Avoids re-computing `schema.fields.zipWithIndex` on every row when called inside a partition
   * loop. Callers should compute the indexed fields once per partition and reuse. Nested structs
   * need no pairs of their own.
   */
  def rowToJsonValueWithFields(
      row: Row,
      fieldsWithIndex: Array[(StructField, Int)],
  ): JsonValue = {
    val pairs = fieldsWithIndex.iterator.map { case (field, idx) => namedValue(row, field, idx) }
    JObj(VectorMap.from(pairs))
  }

  private def namedValue(row: Row, field: StructField, idx: Int): (String, JsonValue) =
    field.name -> (if (row.isNullAt(idx)) JNull else fieldToJsonValue(row.get(idx), field.dataType))

  /**
   * Convert Spark field value to JsonValue.
   *
   * Uses exhaustive pattern matching on DataType for type-safe conversion. Handles nested
   * structures recursively. Unsupported types (e.g., CalendarIntervalType, UserDefinedType) are
   * converted to string representations using toString as a best-effort fallback.
   *
   * @param value
   *   The value from Spark Row
   * @param dataType
   *   Spark DataType for the field
   * @return
   *   Corresponding JsonValue
   */
  private def fieldToJsonValue(value: Any, dataType: DataType): JsonValue = dataType match {
  // ========== Primitive Types ==========

  case StringType =>
    JString(value.asInstanceOf[String])

  case IntegerType =>
    JNumber(BigDecimal(value.asInstanceOf[Int]))

  case LongType =>
    JNumber(BigDecimal(value.asInstanceOf[Long]))

  case DoubleType =>
    val d = value.asInstanceOf[Double]
    if (d.isNaN || d.isInfinity) JNull // NaN and Infinity not supported in JSON
    else JNumber(ShortestDecimal(d))

  case FloatType =>
    val f = value.asInstanceOf[Float]
    if (f.isNaN || f.isInfinity) JNull
    else JNumber(ShortestDecimal(f.toDouble))

  case BooleanType =>
    JBool(value.asInstanceOf[Boolean])

  case ByteType =>
    JNumber(BigDecimal(value.asInstanceOf[Byte].toInt))

  case ShortType =>
    JNumber(BigDecimal(value.asInstanceOf[Short].toInt))

  case DecimalType() =>
    JNumber(BigDecimal(value.asInstanceOf[java.math.BigDecimal]))

  // ========== Complex Types (Recursive) ==========

  case ArrayType(elementType, _) =>
    val seq: scala.collection.Seq[_] = value match {
    case s: scala.collection.Seq[_] => s
    case a: Array[_]                => a.toIndexedSeq
    case l: java.util.List[_]       => l.asScala.toSeq
    case other                      =>
      throw new RowConversionError(
        s"Unsupported array value type: ${other.getClass.getName}"
      )
    }
    val builder = Vector.newBuilder[JsonValue]
    builder.sizeHint(seq.size)
    seq.foreach { elem =>
      builder += (if (elem == null) JNull else fieldToJsonValue(elem, elementType))
    }
    JArray(builder.result())

  case structType: StructType =>
    val row = value.asInstanceOf[Row]
    rowToJsonValue(row, structType)

  case MapType(keyType, valueType, _) =>
    val map = value.asInstanceOf[Map[_, _]]
    val pairs: Map[String, JsonValue] = map.map {
      case (k, v) =>
        val keyStr = k.toString // Keys must be strings in JSON
        val jsonValue =
          if (v == null) JNull
          else fieldToJsonValue(v, valueType)
        keyStr -> jsonValue
    }
    JObj(VectorMap.from(pairs))

  // ========== Temporal Types ==========

  case DateType =>
    JString(value.asInstanceOf[java.sql.Date].toString)

  case TimestampType =>
    JString(value.asInstanceOf[java.sql.Timestamp].toInstant.toString)

  case TimestampNTZType =>
    value match {
    case localDateTime: java.time.LocalDateTime =>
      JString(localDateTime.toString)
    case timestamp: java.sql.Timestamp =>
      JString(timestamp.toLocalDateTime.toString)
    case other =>
      JString(other.toString)
    }

  // ========== Binary Types ==========

  case BinaryType =>
    val bytes = value.asInstanceOf[Array[Byte]]
    JString(java.util.Base64.getEncoder.encodeToString(bytes))

  // ========== Null Type ==========

  case NullType =>
    JNull

  // ========== Unsupported Types ==========

  case other =>
    // Fallback: convert to string representation
    JString(value.toString)
  }

  /**
   * Convert JsonValue to Spark-compatible value.
   *
   * Used for round-trip conversion (TOON -> DataFrame). Returns Scala types that Spark can handle.
   *
   * @param json
   *   JsonValue to convert
   * @return
   *   Spark-compatible value (primitives, Seq, Map)
   *
   * @example
   *   {{{
   * val json = JObj(VectorMap("name" -> JString("Alice"), "age" -> JNumber(25)))
   * val value = jsonValueToValue(json)
   * // value: Map("name" -> "Alice", "age" -> 25)
   *   }}}
   */
  def jsonValueToValue(json: JsonValue): Any = json match {
  case JString(s)     => s
  case JNumber(n)     => numberToScala(n)
  case JBool(b)       => b
  case JNull          => null
  case JArray(values) =>
    values.map(jsonValueToValue).toSeq // Spark expects Seq, not Vector
  case JObj(fields) =>
    fields.map { case (k, v) => k -> jsonValueToValue(v) }.toMap
  }

  /**
   * Convert a numeric JsonValue to the most faithful Scala value. Integral numbers that fit in a
   * Long stay Long (so integers past 2^53 do not round), larger integers stay BigDecimal, and only
   * genuinely fractional numbers become Double.
   */
  private def numberToScala(n: BigDecimal): Any =
    if (n.isWhole) {
      if (n.isValidLong) n.toLong else n
    } else {
      n.toDouble
    }

  /**
   * Convert JsonValue to Spark Row with schema validation.
   *
   * Validates that the JsonValue is a JObj and reconstructs a Row matching the expected schema.
   * Missing fields are filled with null.
   *
   * @param json
   *   JsonValue (must be JObj)
   * @param schema
   *   Expected StructType
   * @return
   *   Spark Row matching schema
   *
   * @throws java.lang.IllegalArgumentException
   *   if json is not JObj, or a value does not fit its column
   *
   * @example
   *   {{{
   * val json = JObj(VectorMap("id" -> JNumber(1), "name" -> JString("Alice")))
   * val schema = StructType(Seq(
   *   StructField("id", IntegerType),
   *   StructField("name", StringType)
   * ))
   * val row = jsonValueToRow(json, schema)
   * // row: Row(1, "Alice")
   *   }}}
   */
  def jsonValueToRow(json: JsonValue, schema: StructType): Row = json match {
  case JObj(fields) =>
    val values = schema.fields.map { field =>
      fields.get(field.name) match {
      case Some(value) =>
        try jsonValueToTypedValue(value, field.dataType)
        catch {
          case e: RowConversionError =>
            throw new RowConversionError(s"Column '${field.name}': ${e.getMessage}")
        }
      case None => null // Missing field defaults to null
      }
    }
    Row.fromSeq(values.toSeq)

  case _ =>
    throw new RowConversionError(
      s"Expected JObj for row conversion, got ${json.getClass.getSimpleName}"
    )
  }

  /**
   * Convert JsonValue to typed value matching Spark DataType.
   *
   * Performs type coercion to match the expected Spark DataType. Handles nested structures
   * recursively.
   *
   * @param json
   *   JsonValue to convert
   * @param dataType
   *   Target Spark DataType
   * @return
   *   Value of appropriate type for Spark
   */
  private def jsonValueToTypedValue(json: JsonValue, dataType: DataType): Any = {
    (json, dataType) match {
    // ========== Null Handling ==========
    case (JNull, _) => null

    // ========== Primitive Conversions ==========
    case (JString(s), StringType)    => s
    case (JNumber(n), IntegerType)   => n.toInt
    case (JNumber(n), LongType)      => n.toLong
    case (JNumber(n), DoubleType)    => n.toDouble
    case (JNumber(n), FloatType)     => n.toFloat
    case (JNumber(n), ByteType)      => n.toByte
    case (JNumber(n), ShortType)     => n.toShort
    case (JNumber(n), DecimalType()) => n.underlying()
    case (JBool(b), BooleanType)     => b

    // ========== Complex Type Conversions ==========
    case (JArray(values), ArrayType(elemType, _)) =>
      values.map(v => jsonValueToTypedValue(v, elemType)).toSeq

    case (obj: JObj, structType: StructType) =>
      jsonValueToRow(obj, structType)

    case (JObj(fields), MapType(keyType, valueType, _)) =>
      fields.map {
        case (k, v) =>
          convertMapKey(k, keyType) -> jsonValueToTypedValue(v, valueType)
      }.toMap

    // ========== Temporal Type Conversions ==========
    case (JString(s), DateType) =>
      Try(java.sql.Date.valueOf(s)).getOrElse {
        throw new RowConversionError("Invalid date value")
      }

    case (JString(s), TimestampType) =>
      parseTimestamp(s)

    case (JString(s), TimestampNTZType) =>
      parseTimestampNtz(s)

    // ========== Binary Conversions ==========
    case (JString(s), BinaryType) =>
      Try(java.util.Base64.getDecoder.decode(s)).getOrElse {
        throw new RowConversionError("Invalid Base64 value")
      }

    // ========== Type Coercion ==========
    case (JString(s), IntegerType) =>
      parseInt(s)

    case (JString(s), LongType) =>
      parseLong(s)

    case (JString(s), DoubleType) =>
      parseDouble(s)

    case (JString(s), BooleanType) =>
      s.toLowerCase match {
      case "true" | "1" | "yes" => true
      case "false" | "0" | "no" => false
      case _                    =>
        throw new RowConversionError("Invalid boolean value")
      }

    // ========== Fallback ==========
    case (JString(s), _) => s
    case (JNumber(n), _) => numberToScala(n)
    case (JBool(b), _)   => b
    case _               => null
    }
  }

  private def parseTimestamp(raw: String): java.sql.Timestamp = {
    val trimmed = raw.trim
    Try(java.sql.Timestamp.from(java.time.Instant.parse(trimmed)))
      .orElse(Try(java.sql.Timestamp.valueOf(trimmed)))
      .orElse(Try(java.sql.Timestamp.valueOf(trimmed.replace("T", " ").stripSuffix("Z"))))
      .getOrElse(throw new RowConversionError("Invalid timestamp value"))
  }

  private def parseTimestampNtz(raw: String): java.time.LocalDateTime = {
    val trimmed = raw.trim
    Try(java.time.LocalDateTime.parse(trimmed))
      .orElse(Try(java.time.LocalDateTime.parse(trimmed.replace(" ", "T"))))
      .orElse(Try(java.time.OffsetDateTime.parse(trimmed).toLocalDateTime))
      .orElse(
        Try(java.time.Instant.parse(trimmed).atOffset(java.time.ZoneOffset.UTC).toLocalDateTime)
      )
      .getOrElse(throw new RowConversionError("Invalid timestamp value"))
  }

  private def parseInt(raw: String): Int =
    Try(raw.trim.toInt).getOrElse {
      throw new RowConversionError("Invalid integer value")
    }

  private def parseLong(raw: String): Long =
    Try(raw.trim.toLong).getOrElse {
      throw new RowConversionError("Invalid long value")
    }

  private def parseDouble(raw: String): Double =
    Try(raw.trim.toDouble).getOrElse {
      throw new RowConversionError("Invalid double value")
    }

  private def convertMapKey(raw: String, keyType: DataType): Any = keyType match {
  case StringType  => raw
  case IntegerType => parseInt(raw)
  case LongType    => parseLong(raw)
  case DoubleType  => parseDouble(raw)
  case FloatType   => parseDouble(raw).toFloat
  case ShortType   => parseInt(raw).toShort
  case ByteType    => parseInt(raw).toByte
  case BooleanType =>
    raw.toLowerCase match {
    case "true" | "1" | "yes" => true
    case "false" | "0" | "no" => false
    case _                    =>
      throw new RowConversionError("Invalid boolean map key")
    }
  case DecimalType() =>
    Try(BigDecimal(raw.trim).underlying()).getOrElse {
      throw new RowConversionError("Invalid decimal map key")
    }
  case DateType =>
    Try(java.sql.Date.valueOf(raw.trim)).getOrElse {
      throw new RowConversionError("Invalid date map key")
    }
  case TimestampType    => parseTimestamp(raw)
  case TimestampNTZType => parseTimestampNtz(raw)
  case other            =>
    throw new RowConversionError(
      s"Unsupported MapType key type for decoding: ${other.simpleString}"
    )
  }

  private def reasonOf(failure: Throwable): String = failure match {
  case error: RowConversionError => error.getMessage
  case other                     => MessageText.reasonOf(other)
  }

  /**
   * Safe conversion with Either error handling.
   *
   * Wraps rowToJsonValue with Try for explicit error handling.
   *
   * @param row
   *   Spark Row
   * @param schema
   *   StructType
   * @return
   *   Either error or JsonValue
   */
  def rowToJsonValueSafe(row: Row, schema: StructType): Either[SparkToonError, JsonValue] = {
    Try(rowToJsonValue(row, schema)).toEither.left.map { ex =>
      SparkToonError.ConversionError(
        s"Failed to convert Row to JsonValue: ${reasonOf(ex)}",
        Some(ex),
      )
    }
  }

  /** Safe conversion using pre-computed field index pairs. */
  def rowToJsonValueSafe(
      row: Row,
      fieldsWithIndex: Array[(StructField, Int)],
  ): Either[SparkToonError, JsonValue] = {
    Try(rowToJsonValueWithFields(row, fieldsWithIndex)).toEither.left.map { ex =>
      SparkToonError.ConversionError(
        s"Failed to convert Row to JsonValue: ${reasonOf(ex)}",
        Some(ex),
      )
    }
  }

  /**
   * Encode a JsonValue as a compact JSON string.
   *
   * Package-visible so that both SparkToonOps and AdaptiveChunking can share this without
   * duplicating serialization logic.
   */
  private[spark] def encodeAsJson(value: JsonValue): String = {
    def escapeString(s: String): String = {
      val sb = new StringBuilder(s.length + 16)
      var i = 0
      while (i < s.length) {
        val c = s.charAt(i)
        c match {
        case '"'              => sb.append("\\\"")
        case '\\'             => sb.append("\\\\")
        case '\b'             => sb.append("\\b")
        case '\f'             => sb.append("\\f")
        case '\n'             => sb.append("\\n")
        case '\r'             => sb.append("\\r")
        case '\t'             => sb.append("\\t")
        case _ if c.isControl =>
          sb.append("\\u")
          sb.append(String.format("%04x", Int.box(c.toInt)))
        case _ =>
          sb.append(c)
        }
        i += 1
      }
      sb.result()
    }

    def encode(v: JsonValue): String = v match {
    case JsonValue.JNull          => "null"
    case JsonValue.JBool(b)       => if (b) "true" else "false"
    case JsonValue.JNumber(n)     => Primitives.formatBigDecimal(n)
    case JsonValue.JString(s)     => "\"" + escapeString(s) + "\""
    case JsonValue.JArray(values) =>
      values.iterator.map(encode).mkString("[", ",", "]")
    case JsonValue.JObj(fields) =>
      fields
        .iterator
        .map { case (k, v) => "\"" + escapeString(k) + "\":" + encode(v) }
        .mkString("{", ",", "}")
    }

    encode(value)
  }

  /**
   * Safe row reconstruction with Either error handling.
   *
   * @param json
   *   JsonValue
   * @param schema
   *   StructType
   * @return
   *   Either error or Row
   */
  def jsonValueToRowSafe(json: JsonValue, schema: StructType): Either[SparkToonError, Row] = {
    Try(jsonValueToRow(json, schema)).toEither.left.map { ex =>
      SparkToonError.ConversionError(
        s"Failed to convert JsonValue to Row: ${reasonOf(ex)}",
        Some(ex),
      )
    }
  }

}

/** Its message follows the rule of [[io.toonformat.toon4s.error.ToonError ToonError]]. */
final private class RowConversionError(message: String) extends IllegalArgumentException(message)
