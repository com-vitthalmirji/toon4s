package io.toonformat.toon4s.spark.datasource

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path => JPath}

import scala.jdk.CollectionConverters._
import scala.util.{Random, Using}

import io.toonformat.toon4s.spark.testkit.SparkTestSuite
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.util.{ArrayBasedMapData, GenericArrayData}
import org.apache.spark.sql.connector.metric.CustomTaskMetric
import org.apache.spark.sql.types.{
  ArrayType,
  IntegerType,
  MapType,
  StringType,
  StructField,
  StructType,
}
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.SerializableConfiguration

class ToonDataSourceMetricsTest extends SparkTestSuite {

  private val isWindows = System.getProperty("os.name", "").toLowerCase.contains("win")

  override protected def sparkMaster: String = "local[2]"

  private def withTempDir[A](f: JPath => A): A =
    Using.resource(TempDirectory(Files.createTempDirectory("toon-metrics").toFile))(d =>
      f(d.file.toPath)
    )

  private def dataFiles(dir: JPath): Seq[JPath] =
    if (!Files.exists(dir)) Seq.empty
    else
      Using.resource(Files.list(dir))(
        _.iterator().asScala.filter(p =>
          Files.isRegularFile(p) && p.getFileName.toString.endsWith(".toon")
        ).toVector
      )

  private def totalBytes(files: Seq[JPath]): Long = files.map(Files.size(_)).sum

  private def values(metrics: Array[CustomTaskMetric]): Map[String, Long] =
    metrics.iterator.map(m => m.name() -> m.value()).toMap

  private val readNames = Set("TOON rows read", "TOON bytes read")

  private val writeNames =
    Set("TOON rows written", "TOON bytes written", "TOON files written")

  // Use the same status store and aggregated metric values as the Spark SQL query UI.
  // The SQL listener processes events asynchronously, so only inspect a completed execution
  // with the required metric descriptors and values, not an arbitrarily timed snapshot.
  private def queryMetrics(expectedNames: Set[String])(run: => Unit): Map[String, Long] = {
    val store = spark.sharedState.statusStore
    val before = store.executionsList().map(_.executionId).toSet
    run
    val deadline = System.nanoTime() + 10000000000L
    var result = Option.empty[Map[String, Long]]
    while (result.isEmpty && System.nanoTime() < deadline) {
      result = store.executionsList().iterator
        .filter(e => !before(e.executionId) && e.completionTime.nonEmpty)
        .flatMap { e =>
          val descriptors = e.metrics.filter(m => expectedNames(m.name))
          val aggregated = store.executionMetrics(e.executionId)
          val m = descriptors.flatMap(d => aggregated.get(d.accumulatorId).map(d.name -> _)).toMap
          if (m.keySet == expectedNames) Some(m.view.mapValues(_.toLong).toMap) else None
        }
        .nextOption()
      if (result.isEmpty) Thread.sleep(20)
    }
    assert(result.nonEmpty, s"Missing SQL UI metric values for ${expectedNames.mkString(", ")}")
    result.get
  }

  test("SQL UI aggregates multi-partition writes and reads, including partial chunks and UTF-8") {
    assume(!isWindows, "TOON datasource write tests need winutils on Windows CI")
    withTempDir { dir =>
      val s = spark
      import s.implicits._
      val rows = (0 until 207).map(i => (i, if (i % 2 == 0) "é日本🙂" else "line\n,next"))
      val output = dir.resolve("output")
      val write = queryMetrics(writeNames) {
        rows.toDF("id", "label").repartition(2)
          .write.format("toon").mode("append")
          .option("path", output.toString)
          .option("maxRowsPerFile", "71")
          .save()
      }
      val files = dataFiles(output)
      assertEquals(write("TOON rows written"), 207L)
      assertEquals(write("TOON files written"), files.size.toLong)
      assertEquals(write("TOON bytes written"), totalBytes(files))
      assert(files.size >= 3)
      val read = queryMetrics(readNames) {
        val docs = s.read.format("toon").option("path", output.toString).load().take(files.size + 1)
        assertEquals(docs.length, files.size)
      }
      assertEquals(read("TOON rows read"), files.size.toLong)
      assertEquals(read("TOON bytes read"), totalBytes(files))
    }
  }

  test("SQL UI reports zero for empty writer partitions") {
    assume(!isWindows, "TOON datasource write tests need winutils on Windows CI")
    withTempDir { dir =>
      val output = dir.resolve("output")
      val result = queryMetrics(writeNames) {
        spark.range(0).write.format("toon").mode("append").option("path", output.toString).save()
      }
      assertEquals(result, writeNames.map(_ -> 0L).toMap)
      assertEquals(dataFiles(output), Seq.empty[JPath])
    }
  }

  test("read bytes include CRLF, multibyte, empty documents and newline-only files") {
    withTempDir { dir =>
      val contents = Seq("thing: café🙂\r\nname: 日本\r\n", "", "\r\n")
      contents.zipWithIndex.foreach {
        case (t, i) =>
          Files.write(dir.resolve(s"$i.toon"), t.getBytes(UTF_8))
      }
      Files.write(dir.resolve(".ignored.toon"), "ignore".getBytes(UTF_8))
      val result = queryMetrics(readNames) {
        val rows = spark.read.format("toon").option("path", dir.toString).load().take(2)
        assertEquals(rows.length, 1)
        assertEquals(rows.head.getString(0), "thing: café🙂\nname: 日本")
      }
      assertEquals(result("TOON rows read"), 1L)
      assertEquals(result("TOON bytes read"), contents.map(_.getBytes(UTF_8).length.toLong).sum)
    }
  }

  test("reader snapshots are cumulative; polling does not read files or repeat a row") {
    withTempDir { dir =>
      val path = dir.resolve("input.toon")
      val body = "hello: Café\r\nworld: 🙂\r\n".getBytes(UTF_8)
      Files.write(path, body)
      val factory = new ToonPartitionReaderFactory(
        new SerializableConfiguration(spark.sparkContext.hadoopConfiguration)
      )
      val reader = factory.createReader(ToonInputPartition(path.toUri.toString))
      try {
        val zero = Map("toonRowsRead" -> 0L, "toonBytesRead" -> 0L)
        val expected = Map("toonRowsRead" -> 1L, "toonBytesRead" -> body.length.toLong)
        assertEquals(values(reader.currentMetricsValues()), zero)
        assert(reader.next())
        assertEquals(values(reader.currentMetricsValues()), expected)
        reader.get()
        assert(!reader.next())
        assert(!reader.next())
        assertEquals(values(reader.currentMetricsValues()), expected)
      } finally reader.close()
    }
  }

  test("writer snapshots predict actual bytes of each pending chunk without flushing it") {
    assume(!isWindows, "TOON datasource write tests need winutils on Windows CI")
    withTempDir { dir =>
      val conf = new SerializableConfiguration(spark.sparkContext.hadoopConfiguration)
      val schema = StructType(Seq(StructField("id", IntegerType), StructField("value", StringType)))
      val factory = new ToonDataWriterFactory(dir.toUri.toString, "q", "rows", 10, schema, conf)
      val writer = factory.createWriter(0, 1L)
      val staging = dir.resolve("_temporary").resolve("q")
      val zero = Map("toonRowsWritten" -> 0L, "toonBytesWritten" -> 0L, "toonFilesWritten" -> 0L)
      assertEquals(values(writer.currentMetricsValues()), zero)
      (0 until 27).foreach { i =>
        writer.write(InternalRow(i, UTF8String.fromString(s"é:$i,🙂")))
        val snapshot = values(writer.currentMetricsValues())
        assertEquals(snapshot("toonRowsWritten"), i + 1L)
        assertEquals(snapshot("toonFilesWritten"), (i / 10 + 1).toLong)
        assertEquals(dataFiles(staging).size, (i + 1) / 10)
        assertEquals(values(writer.currentMetricsValues()), snapshot)
      }
      val beforeCommit = values(writer.currentMetricsValues())
      writer.commit()
      assertEquals(values(writer.currentMetricsValues()), beforeCommit)
      val files = dataFiles(staging)
      assertEquals(files.size, 3)
      assertEquals(beforeCommit("toonBytesWritten"), totalBytes(files))
      writer.close()
      // Independent task attempt starts with zero, and an abort removes its files only.
      val failed = factory.createWriter(1, 2L)
      assertEquals(values(failed.currentMetricsValues()), zero)
      (0 until 11).foreach(i => failed.write(InternalRow(i, UTF8String.fromString("x"))))
      assertEquals(values(failed.currentMetricsValues())("toonFilesWritten"), 2L)
      failed.abort()
      failed.close()
      assertEquals(dataFiles(staging).toSet, files.toSet)
    }
  }

  test("randomized nested rows, chunk boundaries and polling verify final filesystem byte totals") {
    assume(!isWindows, "TOON datasource write tests need winutils on Windows CI")
    withTempDir { dir =>
      val conf = new SerializableConfiguration(spark.sparkContext.hadoopConfiguration)
      val schema = StructType(Seq(
        StructField("value", StringType),
        StructField("nested", ArrayType(IntegerType)),
      ))
      val random = new Random(249L)
      for (i <- 0 until 18) {
        val chunkSize = Vector(1, 2, 9, 10, 100, 101)(i % 6)
        val n = random.nextInt(131)
        val query = s"random-$i"
        val factory = new ToonDataWriterFactory(
          dir.toUri.toString,
          query,
          "key with spaces",
          chunkSize,
          schema,
          conf,
        )
        val writer = factory.createWriter(0, 0L)
        (0 until n).foreach { j =>
          val text = Vector("", "é日本", "null", "line\n,🙂", "colon: quotes\"")(random.nextInt(5))
          val nested = new GenericArrayData(Array.tabulate(random.nextInt(5))(k => k + j))
          writer.write(InternalRow(if (j % 7 == 0) null else UTF8String.fromString(text), nested))
          if (random.nextBoolean()) writer.currentMetricsValues()
        }
        val metrics = values(writer.currentMetricsValues())
        writer.commit()
        writer.close()
        val files = dataFiles(dir.resolve("_temporary").resolve(query))
        assertEquals(metrics("toonRowsWritten"), n.toLong)
        assertEquals(metrics("toonFilesWritten"), (n.toLong + chunkSize - 1) / chunkSize)
        assertEquals(metrics("toonFilesWritten"), files.size.toLong)
        assertEquals(metrics("toonBytesWritten"), totalBytes(files))
      }
    }
  }

  test("append metrics describe only the new query, not all existing output") {
    assume(!isWindows, "TOON datasource write tests need winutils on Windows CI")
    withTempDir { dir =>
      def write(n: Long): Unit =
        spark.range(n).coalesce(1).write.format("toon").mode("append")
          .option("path", dir.toString).save()
      write(3L)
      val priorFiles = dataFiles(dir).toSet
      val metrics = queryMetrics(writeNames)(write(7L))
      val added = dataFiles(dir).filterNot(priorFiles)
      assertEquals(metrics("TOON rows written"), 7L)
      assertEquals(metrics("TOON files written"), added.size.toLong)
      assertEquals(metrics("TOON bytes written"), totalBytes(added))
    }
  }

  test("flat UTF-8 header and payload byte totals across decimal count boundaries") {
    assume(!isWindows, "TOON datasource write tests need winutils on Windows CI")
    withTempDir { dir =>
      val conf = new SerializableConfiguration(spark.sparkContext.hadoopConfiguration)
      val schema = StructType(Seq(
        StructField("field[1]\n🙂", StringType),
        StructField("clé,\"", StringType),
      ))
      val factory = new ToonDataWriterFactory(
        dir.toUri.toString,
        "quoted",
        "foo[1]\r\n🙂",
        500,
        schema,
        conf,
      )
      val writer = factory.createWriter(0, 0L)
      val staging = dir.resolve("_temporary").resolve("quoted")
      val rows = (0 until 103).map { i =>
        InternalRow(
          UTF8String.fromString("é" * (i % 11) + "🙂\r\n,\""),
          if (i % 7 == 0) null else UTF8String.fromString(s"value $i"),
        )
      }
      val expected = Set(1, 9, 10, 11, 99, 100, 101, 103)
      rows.zipWithIndex.foreach {
        case (row, i) =>
          writer.write(row)
          if (expected(i + 1)) {
            // Compare each projected snapshot against an independent actual write of that prefix.
            val controlFactory = new ToonDataWriterFactory(
              dir.toUri.toString,
              s"control-$i",
              "foo[1]\r\n🙂",
              500,
              schema,
              conf,
            )
            val control = controlFactory.createWriter(0, 0L)
            rows.take(i + 1).foreach(control.write)
            control.commit()
            control.close()
            val controlFiles = dataFiles(dir.resolve("_temporary").resolve(s"control-$i"))
            assertEquals(
              values(writer.currentMetricsValues())("toonBytesWritten"),
              totalBytes(controlFiles),
            )
            assertEquals(dataFiles(staging).size, 0)
          }
      }
      val last = values(writer.currentMetricsValues())
      writer.commit()
      writer.close()
      assertEquals(last("toonBytesWritten"), totalBytes(dataFiles(staging)))
    }
  }

  test("a formerly flat chunk switches to non-tabular layout after a nested value") {
    assume(!isWindows, "TOON datasource write tests need winutils on Windows CI")
    withTempDir { dir =>
      val conf = new SerializableConfiguration(spark.sparkContext.hadoopConfiguration)
      val schema = StructType(Seq(StructField("nested", ArrayType(IntegerType))))
      val factory =
        new ToonDataWriterFactory(dir.toUri.toString, "mixed", "rows", 500, schema, conf)
      val writer = factory.createWriter(0, 0L)
      (0 until 105).foreach { i =>
        val value = if (i < 100) null else new GenericArrayData(Array(i, i + 1))
        writer.write(InternalRow(value))
        if (i == 98 || i == 99 || i == 100) writer.currentMetricsValues()
      }
      val metrics = values(writer.currentMetricsValues())
      writer.commit()
      writer.close()
      val files = dataFiles(dir.resolve("_temporary").resolve("mixed"))
      assertEquals(metrics("toonRowsWritten"), 105L)
      assertEquals(metrics("toonFilesWritten"), 1L)
      assertEquals(metrics("toonBytesWritten"), totalBytes(files))
    }
  }

  test(
    "incremental size matches actual bytes of recursive table, list, varying map order and empty rows"
  ) {
    assume(!isWindows, "TOON datasource write tests need winutils on Windows CI")
    withTempDir { dir =>
      val conf = new SerializableConfiguration(spark.sparkContext.hadoopConfiguration)
      val key = "quote\"[x]\r日本"
      val structType = StructType(Seq(
        StructField(
          "nested",
          StructType(Seq(StructField("v", StringType), StructField("n", IntegerType))),
        )
      ))
      val mapType = StructType(Seq(StructField("nested", MapType(StringType, IntegerType))))
      def mapValue(i: Int): ArrayBasedMapData = {
        val names = if (i % 3 == 0) Array("b", "a") else Array("a", "b")
        val selected = if (i >= 101) names :+ "c" else names
        new ArrayBasedMapData(
          new GenericArrayData(selected.map(UTF8String.fromString)),
          new GenericArrayData(Array.tabulate(selected.length)(j => i + j)),
        )
      }
      val cases = Seq(
        structType -> (0 until 105).map(i =>
          InternalRow(
            InternalRow(UTF8String.fromString(s"é,[$i]🙂"), i)
          )
        ),
        mapType -> (0 until 105).map(i => InternalRow(mapValue(i))),
        StructType(Nil) -> (0 until 105).map(_ => InternalRow.empty),
      )
      cases.zipWithIndex.foreach {
        case ((schema, rows), shape) =>
          val factory =
            new ToonDataWriterFactory(dir.toUri.toString, s"shape-$shape", key, 500, schema, conf)
          val writer = factory.createWriter(0, 0L)
          val checkpoints = Set(1, 2, 9, 10, 99, 100, 101, 102, 105)
          rows.zipWithIndex.foreach {
            case (row, i) =>
              writer.write(row)
              if (checkpoints(i + 1)) {
                val controlQuery = s"shape-$shape-control-$i"
                val control = new ToonDataWriterFactory(
                  dir.toUri.toString,
                  controlQuery,
                  key,
                  500,
                  schema,
                  conf,
                )
                  .createWriter(0, 0L)
                rows.take(i + 1).foreach(control.write)
                control.commit()
                control.close()
                val files = dataFiles(dir.resolve("_temporary").resolve(controlQuery))
                assertEquals(
                  values(writer.currentMetricsValues())("toonBytesWritten"),
                  totalBytes(files),
                )
              }
          }
          val expected = values(writer.currentMetricsValues())
          writer.commit()
          writer.close()
          val actual = dataFiles(dir.resolve("_temporary").resolve(s"shape-$shape"))
          val control = dataFiles(dir.resolve("_temporary").resolve(s"shape-$shape-control-104"))
          assertEquals(expected("toonBytesWritten"), totalBytes(actual))
          assertEquals(
            Files.readAllBytes(actual.head).toSeq,
            Files.readAllBytes(control.head).toSeq,
          )
      }
    }
  }

  test("oversized record fallback and unpolled tail produce identical bytes to original writer") {
    assume(!isWindows, "TOON datasource write tests need winutils on Windows CI")
    withTempDir { dir =>
      val conf = new SerializableConfiguration(spark.sparkContext.hadoopConfiguration)
      val schema = StructType(Seq(StructField("data", StringType)))
      val records = Vector(
        InternalRow(UTF8String.fromString("🙂" * (1024 * 1024 + 3))),
        InternalRow(UTF8String.fromString("é,\n tail")),
        InternalRow(null),
      )
      def build(query: String) =
        new ToonDataWriterFactory(dir.toUri.toString, query, "key", 10, schema, conf).createWriter(
          0,
          1L,
        )
      val writer = build("large-polled")
      val control = build("large-unpolled")
      writer.write(records.head)
      val early = values(writer.currentMetricsValues())
      assert(early("toonBytesWritten") > 4L * 1024 * 1024)
      assertEquals(values(writer.currentMetricsValues()), early)
      records.tail.foreach(writer.write)
      records.foreach(control.write)
      writer.commit()
      control.commit()
      val actual = dataFiles(dir.resolve("_temporary").resolve("large-polled")).head
      val expected = dataFiles(dir.resolve("_temporary").resolve("large-unpolled")).head
      assertEquals(Files.size(actual), Files.size(expected))
      assert(java.util.Arrays.equals(Files.readAllBytes(actual), Files.readAllBytes(expected)))
      assertEquals(values(writer.currentMetricsValues())("toonBytesWritten"), Files.size(actual))
      writer.close()
      control.close()
    }
  }

}
