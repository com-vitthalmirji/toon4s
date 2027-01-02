package io.toonformat.toon4s.spark.datasource

import java.io.{FilterInputStream, InputStream}

import org.apache.spark.sql.connector.metric.{CustomMetric, CustomSumMetric, CustomTaskMetric}

/**
 * Spark constructs the metric classes by reflection in the SQL status listener; keep zero-arg
 * constructors and stable metric names.
 */
final private[datasource] class ToonRowsReadMetric extends CustomSumMetric {

  override def name(): String = "toonRowsRead"

  override def description(): String = "TOON rows read"

}

final private[datasource] class ToonBytesReadMetric extends CustomSumMetric {

  override def name(): String = "toonBytesRead"

  override def description(): String = "TOON bytes read"

}

final private[datasource] class ToonRowsWrittenMetric extends CustomSumMetric {

  override def name(): String = "toonRowsWritten"

  override def description(): String = "TOON rows written"

}

final private[datasource] class ToonBytesWrittenMetric extends CustomSumMetric {

  override def name(): String = "toonBytesWritten"

  override def description(): String = "TOON bytes written"

}

final private[datasource] class ToonFilesWrittenMetric extends CustomSumMetric {

  override def name(): String = "toonFilesWritten"

  override def description(): String = "TOON files written"

}

private[datasource] object ToonDataSourceMetrics {

  def readMetrics: Array[CustomMetric] = Array(new ToonRowsReadMetric, new ToonBytesReadMetric)

  def writeMetrics: Array[CustomMetric] =
    Array(new ToonRowsWrittenMetric, new ToonBytesWrittenMetric, new ToonFilesWrittenMetric)

  private def task(metricName: String, count: Long): CustomTaskMetric = new CustomTaskMetric {
    override def name(): String = metricName
    override def value(): Long = count
  }

  def readValues(rows: Long, bytes: Long): Array[CustomTaskMetric] =
    Array(task("toonRowsRead", rows), task("toonBytesRead", bytes))

  def writeValues(rows: Long, bytes: Long, files: Long): Array[CustomTaskMetric] =
    Array(
      task("toonRowsWritten", rows),
      task("toonBytesWritten", bytes),
      task("toonFilesWritten", files),
    )

}

/**
 * Counts file payload bytes actually delivered to the UTF-8 decoder, not re-encoded text or file
 * lengths from another listing. Spark may stop before reading every file.
 */
final private[datasource] class ToonCountingInputStream(in: InputStream)
    extends FilterInputStream(in) {

  private var count = 0L

  def bytesRead: Long = count

  override def read(): Int = {
    val b = super.read()
    if (b != -1) count += 1L
    b
  }

  override def read(buffer: Array[Byte], offset: Int, length: Int): Int = {
    val n = super.read(buffer, offset, length)
    if (n > 0) count += n.toLong
    n
  }

}
