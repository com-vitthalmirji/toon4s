package io.toonformat.toon4s.spark.datasource

import java.io.OutputStream
import java.nio.charset.StandardCharsets.UTF_8

import scala.collection.mutable.ArrayBuffer

import io.toonformat.toon4s.JsonValue.JObj
import io.toonformat.toon4s.encode.Encoders
import io.toonformat.toon4s.internal.{TabularField, TabularLayout}

/**
 * Incremental byte measurement for the buffered object-array document. Retains canonical header and
 * bodies only within a fixed byte and segment budget. After exceeding either limit, measurements
 * remain exact but the final write uses the original whole-chunk encoder. Allocation of an
 * individual serialized segment is transient and still depends on row size.
 */
final private[datasource] class PendingChunk(
    key: String,
    maxCachedBytes: Long = 4L * 1024 * 1024,
    maxCachedSegments: Int = 4096,
) {

  private val segments = ArrayBuffer.empty[Array[Byte]]

  private var measured = 0

  private var layout = Option.empty[Vector[TabularField]]

  private var bodyBytes = 0L

  private var header = Array.emptyByteArray

  private var headerBytes = 0

  private var retaining = true

  def byteCount: Long = headerBytes.toLong + bodyBytes

  def reset(): Unit = {
    segments.clear()
    measured = 0
    layout = None
    bodyBytes = 0L
    header = Array.emptyByteArray
    headerBytes = 0
    retaining = true
  }

  def measure(rows: ArrayBuffer[JObj]): Long = {
    if (measured == rows.size) return byteCount
    val fresh = rows.view.slice(measured, rows.size).toVector
    // Tabularity is monotone: a prefix violating uniform key/category constraints cannot
    // become tabular with more rows. A valid prefix may be tested against its first row
    // alone, because that row captures the complete recursive key sets, field categories,
    // and the canonical encounter order. This avoids rescanning earlier rows on every poll.
    val nextLayout =
      if (measured == 0) TabularLayout.infer(fresh)
      else if (layout.isEmpty) None
      else TabularLayout.infer(rows.head +: fresh)
    val downgrade = measured > 0 && layout.nonEmpty && nextLayout.isEmpty
    val input = if (downgrade) rows.toVector else fresh
    val bytes = Encoders.defaultObjectArrayBody(input, nextLayout).getBytes(UTF_8)
    val nextHeader = Encoders.defaultObjectArrayHeader(key, rows.size, nextLayout).getBytes(UTF_8)
    // Update state only after both canonical encodings succeed. Each nonempty body
    // is preceded by one newline, including the first row.
    if (downgrade) {
      segments.clear()
      bodyBytes = 0L
    }
    bodyBytes += 1L + bytes.length.toLong
    layout = nextLayout
    measured = rows.size
    headerBytes = nextHeader.length
    if (retaining) {
      if (byteCount <= maxCachedBytes && segments.size < maxCachedSegments) {
        segments += bytes
        header = nextHeader
      } else {
        segments.clear()
        header = Array.emptyByteArray
        retaining = false
      }
    }
    byteCount
  }

  /** False for unpolled or over-budget chunks; preserve original encoding in those cases. */
  def finish(rows: ArrayBuffer[JObj]): Boolean = {
    if (measured == 0 || !retaining) false
    else {
      measure(rows)
      retaining
    }
  }

  def writeTo(out: OutputStream): Unit = {
    out.write(header)
    segments.foreach { bytes =>
      out.write('\n')
      out.write(bytes)
    }
  }

}
