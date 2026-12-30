package io.toonformat.toon4s.spark.internal

import java.util.Base64

import io.toonformat.toon4s.{Delimiter, JsonValue}
import io.toonformat.toon4s.JsonValue.{JBool, JNull, JNumber, JString}
import io.toonformat.toon4s.encode.Primitives
import io.toonformat.toon4s.internal.ShortestDecimal
import org.apache.spark.sql.Row
import org.apache.spark.sql.types._

/**
 * Single DataType dispatch table shared between the zero-allocation flat-tabular cell formatter
 * (`SparkToonOps.formatCell`) and the `JsonValue` converter (`SparkJsonInterop.fieldToJsonValue`).
 *
 * Keeping one match table ensures the flat fast path and general nested path always agree without
 * allocating intermediate `JsonValue`s or boxing numeric primitives on the flat path.
 */
private[spark] object SparkCellDispatch {

  trait CellReader {
    def isNull: Boolean
    def readString(): String
    def readInt(): Int
    def readLong(): Long
    def readDouble(): Double
    def readFloat(): Float
    def readBoolean(): Boolean
    def readByte(): Byte
    def readShort(): Short
    def readDecimal(): java.math.BigDecimal
    def readAny(): Any
  }

  trait LeafSink[+A] {
    def onNull(): A
    def onString(value: String): A
    def onLong(value: Long): A
    def onDouble(value: Double): A
    def onBoolean(value: Boolean): A
    def onDecimal(value: java.math.BigDecimal): A
  }

  final class RowCellReader extends CellReader {
    private var currentRow: Row = _
    private var currentIndex: Int = 0

    def reset(row: Row, index: Int): this.type = {
      currentRow = row
      currentIndex = index
      this
    }

    override def isNull: Boolean = currentRow.isNullAt(currentIndex)
    override def readString(): String = currentRow.getString(currentIndex)
    override def readInt(): Int = currentRow.getInt(currentIndex)
    override def readLong(): Long = currentRow.getLong(currentIndex)
    override def readDouble(): Double = currentRow.getDouble(currentIndex)
    override def readFloat(): Float = currentRow.getFloat(currentIndex)
    override def readBoolean(): Boolean = currentRow.getBoolean(currentIndex)
    override def readByte(): Byte = currentRow.getByte(currentIndex)
    override def readShort(): Short = currentRow.getShort(currentIndex)
    override def readDecimal(): java.math.BigDecimal = currentRow.getDecimal(currentIndex)
    override def readAny(): Any = currentRow.get(currentIndex)
  }

  final class AnyValueReader(value: Any) extends CellReader {
    override def isNull: Boolean = value == null
    override def readString(): String = value.asInstanceOf[String]
    override def readInt(): Int = value.asInstanceOf[Int]
    override def readLong(): Long = value.asInstanceOf[Long]
    override def readDouble(): Double = value.asInstanceOf[Double]
    override def readFloat(): Float = value.asInstanceOf[Float]
    override def readBoolean(): Boolean = value.asInstanceOf[Boolean]
    override def readByte(): Byte = value.asInstanceOf[Byte]
    override def readShort(): Short = value.asInstanceOf[Short]
    override def readDecimal(): java.math.BigDecimal = value.asInstanceOf[java.math.BigDecimal]
    override def readAny(): Any = value
  }

  val JsonLeafSink: LeafSink[JsonValue] = new LeafSink[JsonValue] {
    override def onNull(): JsonValue = JNull
    override def onString(value: String): JsonValue = JString(value)
    override def onLong(value: Long): JsonValue = JNumber(BigDecimal(value))
    override def onDouble(value: Double): JsonValue = JNumber(ShortestDecimal(value))
    override def onBoolean(value: Boolean): JsonValue = JBool(value)
    override def onDecimal(value: java.math.BigDecimal): JsonValue = JNumber(BigDecimal(value))
  }

  final class ToonTokenSink(delim: Delimiter) extends LeafSink[String] {
    override def onNull(): String = Primitives.nullToken
    override def onString(value: String): String = Primitives.encodeStringLiteral(value, delim)
    override def onLong(value: Long): String = Primitives.formatLong(value)
    override def onDouble(value: Double): String = Primitives.formatDouble(value)
    override def onBoolean(value: Boolean): String = Primitives.formatBoolean(value)
    override def onDecimal(value: java.math.BigDecimal): String =
      Primitives.formatBigDecimal(BigDecimal(value))
  }

  def dispatchLeaf[A](reader: CellReader, dataType: DataType, sink: LeafSink[A]): A =
    if (reader.isNull) sink.onNull()
    else
      dataType match {
      case StringType  => sink.onString(reader.readString())
      case IntegerType => sink.onLong(reader.readInt().toLong)
      case LongType    => sink.onLong(reader.readLong())
      case DoubleType  =>
        val d = reader.readDouble()
        if (d.isNaN || d.isInfinity) sink.onNull() else sink.onDouble(d)
      case FloatType =>
        val f = reader.readFloat()
        if (f.isNaN || f.isInfinity) sink.onNull() else sink.onDouble(f.toDouble)
      case BooleanType    => sink.onBoolean(reader.readBoolean())
      case ByteType       => sink.onLong(reader.readByte().toLong)
      case ShortType      => sink.onLong(reader.readShort().toLong)
      case _: DecimalType => sink.onDecimal(reader.readDecimal())
      case DateType       =>
        sink.onString(reader.readAny().asInstanceOf[java.sql.Date].toString)
      case TimestampType =>
        sink.onString(reader.readAny().asInstanceOf[java.sql.Timestamp].toInstant.toString)
      case TimestampNTZType =>
        val text = reader.readAny() match {
        case ldt: java.time.LocalDateTime => ldt.toString
        case ts: java.sql.Timestamp       => ts.toLocalDateTime.toString
        case other                        => other.toString
        }
        sink.onString(text)
      case BinaryType =>
        val encoded =
          Base64.getEncoder.encodeToString(reader.readAny().asInstanceOf[Array[Byte]])
        sink.onString(encoded)
      case NullType => sink.onNull()
      case _        => sink.onString(reader.readAny().toString)
      }

}
