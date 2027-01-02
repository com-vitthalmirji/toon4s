package io.toonformat.toon4s.spark.datasource

import java.net.URI
import java.nio.file.{Files, Path => JPath}
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

import scala.jdk.CollectionConverters._
import scala.util.Using

import io.toonformat.toon4s.spark.testkit.SparkTestSuite
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{Path, RawLocalFileSystem}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.types.{IntegerType, StructField, StructType}
import org.apache.spark.util.SerializableConfiguration

class ToonDataSourceV2AbortTest extends SparkTestSuite {

  private val isWindows = System.getProperty("os.name", "").toLowerCase.contains("win")

  private val schema = StructType(Seq(StructField("id", IntegerType)))

  // data files only: the local file system also writes a .crc checksum beside each one
  private def filesUnder(dir: JPath): List[JPath] =
    if (!Files.exists(dir)) Nil
    else
      Using.resource(Files.walk(dir))(
        _.iterator().asScala.filter(p =>
          Files.isRegularFile(p) && p.getFileName.toString.endsWith(".toon")
        ).toList
      )

  private def withTempDir[A](prefix: String)(f: JPath => A): A =
    Using.resource(TempDirectory(Files.createTempDirectory(prefix).toFile))(d => f(d.file.toPath))

  test("format(toon): failure on the first commit rename leaves no part or staging files") {
    assume(!isWindows, "TOON datasource write tests need winutils on Windows CI")
    withTempDir("toon-ds-v2-abort") { dir =>
      val output = dir.resolve("output")
      val hadoopConf = spark.sparkContext.hadoopConfiguration
      // every rename fails, so the job commit cannot move the task output into place
      hadoopConf.set("fs.failrename.impl", classOf[FailRenameRawFileSystem].getName)
      hadoopConf.setBoolean("fs.failrename.impl.disable.cache", true)
      try {
        val sparkSession = spark
        import sparkSession.implicits._
        val failure = intercept[Exception] {
          Seq(1, 2, 3, 4).toDF("id")
            .repartition(2)
            .write
            .format("toon")
            .mode("append")
            .option("path", s"failrename://${output.toAbsolutePath}")
            .option("key", "rows")
            .save()
        }
        assert(
          Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null)
            .exists(e => Option(e.getMessage).exists(_.contains("Failed to rename"))),
          Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).map(e =>
            s"${e.getClass.getName}: ${e.getMessage}"
          ).mkString("\n"),
        )
        assertEquals(
          filesUnder(output),
          Nil,
          "no part file reached the output, and staging was removed",
        )
      } finally {
        hadoopConf.unset("fs.failrename.impl")
        hadoopConf.unset("fs.failrename.impl.disable.cache")
      }
    }
  }

  private def localConf: Configuration = new Configuration(spark.sparkContext.hadoopConfiguration)

  private def batchWrite(output: JPath, queryId: String): ToonBatchWrite =
    new ToonBatchWrite(queryId, output.toUri.toString, "rows", 1, schema, localConf)

  private def factory(output: JPath, queryId: String): ToonDataWriterFactory =
    new ToonDataWriterFactory(
      output.toUri.toString,
      queryId,
      "rows",
      1,
      schema,
      new SerializableConfiguration(localConf),
    )

  test("job abort removes the query's staging files and leaves other queries' alone") {
    assume(!isWindows, "TOON datasource write tests need winutils on Windows CI")
    withTempDir("toon-ds-v2-job-abort") { output =>
      Seq("aborted", "other").foreach { queryId =>
        val writer = factory(output, queryId).createWriter(0, 0L)
        (1 to 3).foreach(i => writer.write(InternalRow(i)))
        writer.commit()
        writer.close()
      }
      assertEquals(filesUnder(output.resolve("_temporary").resolve("aborted")).size, 3)

      batchWrite(output, "aborted").abort(Array.empty)

      assertEquals(filesUnder(output.resolve("_temporary").resolve("aborted")), Nil)
      assertEquals(filesUnder(output.resolve("_temporary").resolve("other")).size, 3)
      assertEquals(
        filesUnder(output).count(_.getParent == output),
        0,
        "nothing was moved into the output",
      )
    }
  }

  test("task abort deletes the files that task wrote and no others") {
    assume(!isWindows, "TOON datasource write tests need winutils on Windows CI")
    withTempDir("toon-ds-v2-task-abort") { output =>
      val writers = factory(output, "query")
      val kept = writers.createWriter(0, 0L)
      val aborted = writers.createWriter(1, 1L)
      (1 to 2).foreach(i => kept.write(InternalRow(i)))
      (1 to 2).foreach(i => aborted.write(InternalRow(i)))
      kept.commit()

      aborted.abort()

      val staged =
        filesUnder(output.resolve("_temporary").resolve("query")).map(_.getFileName.toString)
      assertEquals(staged.size, 2)
      assert(staged.forall(_.contains("-0-0-")), staged)
    }
  }

  test(
    "format(toon): partial commit rename failure rolls back first file, keeps unrelated files, cleans staging, and retries safely"
  ) {
    assume(!isWindows, "TOON datasource write tests need winutils on Windows CI")
    withTempDir("toon-ds-v2-partial-abort") { dir =>
      val output = dir.resolve("output")
      val sparkSession = spark
      import sparkSession.implicits._

      // Seed earlier append output and an unrelated hidden file in the target directory.
      Seq(10)
        .toDF("id")
        .repartition(1)
        .write
        .format("toon")
        .mode("append")
        .option("path", output.toAbsolutePath.toString)
        .option("key", "rows")
        .save()
      val unrelated = output.resolve("_unrelated.txt")
      Files.writeString(unrelated, "preserve-me")
      val priorToonFiles = filesUnder(output).toSet
      assertEquals(priorToonFiles.size, 1)

      val token = UUID.randomUUID().toString
      val hadoopConf = spark.sparkContext.hadoopConfiguration
      hadoopConf.set("fs.partialfail.impl", classOf[PartialFailRenameRawFileSystem].getName)
      hadoopConf.setBoolean("fs.partialfail.impl.disable.cache", true)
      hadoopConf.set(PartialFailRenameRawFileSystem.TokenKey, token)
      PartialFailRenameRawFileSystem.register(token, failOnRenameNumber = 2)

      try {
        val failure = intercept[Exception] {
          Seq(1, 2, 3, 4)
            .toDF("id")
            .repartition(2)
            .write
            .format("toon")
            .mode("append")
            .option("path", s"partialfail://${output.toAbsolutePath}")
            .option("key", "rows")
            .option("maxRowsPerFile", "2")
            .save()
        }

        assert(
          Iterator
            .iterate[Throwable](failure)(_.getCause)
            .takeWhile(_ != null)
            .exists(e => Option(e.getMessage).exists(_.contains("Failed to rename"))),
          Iterator
            .iterate[Throwable](failure)(_.getCause)
            .takeWhile(_ != null)
            .map(e => s"${e.getClass.getName}: ${e.getMessage}")
            .mkString("\n"),
        )
        assertEquals(PartialFailRenameRawFileSystem.renameCount(token), 2)

        // First file moved before the second failed must have been rolled back; staging is removed.
        assertEquals(filesUnder(output).toSet, priorToonFiles)
        assertEquals(filesUnder(output.resolve("_temporary")), Nil)
        assertEquals(Files.readString(unrelated), "preserve-me")

        // Readers see only the pre-failure append, zero partial rows from the aborted write.
        val visibleAfterFailure = spark.read
          .format("toon")
          .option("path", output.toAbsolutePath.toString)
          .load()
          .take(20)
          .map(_.getString(0))
          .toSeq
        assertEquals(visibleAfterFailure, Seq("rows[1]{id}:\n  10"))

        // Retrying the failed append publishes every row once without duplicates.
        Seq(1, 2, 3, 4)
          .toDF("id")
          .repartition(2)
          .write
          .format("toon")
          .mode("append")
          .option("path", output.toAbsolutePath.toString)
          .option("key", "rows")
          .option("maxRowsPerFile", "2")
          .save()

        val afterRetry = spark.read
          .format("toon")
          .option("path", output.toAbsolutePath.toString)
          .load()
          .take(20)
          .map(_.getString(0))
          .mkString("\n")
        Seq(10, 1, 2, 3, 4).foreach { id =>
          val occurrences = afterRetry.linesIterator.count(_ == s"  $id")
          assertEquals(occurrences, 1, s"expected id=$id once after retry, got:\n$afterRetry")
        }
        assertEquals(Files.readString(unrelated), "preserve-me")
      } finally {
        PartialFailRenameRawFileSystem.unregister(token)
        hadoopConf.unset(PartialFailRenameRawFileSystem.TokenKey)
        hadoopConf.unset("fs.partialfail.impl")
        hadoopConf.unset("fs.partialfail.impl.disable.cache")
      }
    }
  }

  test("abort is safe when nothing was staged") {
    assume(!isWindows, "TOON datasource write tests need winutils on Windows CI")
    withTempDir("toon-ds-v2-empty-abort") { output =>
      batchWrite(output, "never-ran").abort(Array.empty)
      assertEquals(filesUnder(output), Nil)
    }
  }

}

// The local disk under its own scheme, with every rename failing: tasks can stage their files, but the
// job commit cannot move them into place. Registered as the file system for "failrename://" paths, and
// self-consistent about its scheme, so Spark's tasks and the driver both accept those paths.
final private[datasource] class FailRenameRawFileSystem extends RawLocalFileSystem {

  override def getUri: URI = URI.create("failrename:///")

  override def getScheme: String = "failrename"

  override def rename(src: Path, dst: Path): Boolean = false

}

// Lets the first N-1 TOON part renames succeed and fails the Nth rename deterministically across
// driver/executor FileSystem instances via a per-test registry token.
final private[datasource] class PartialFailRenameRawFileSystem extends RawLocalFileSystem {

  override def getUri: URI = URI.create("partialfail:///")

  override def getScheme: String = "partialfail"

  override def rename(src: Path, dst: Path): Boolean = {
    val isToonPart = dst.getName.endsWith(".toon") && dst.getParent != null &&
      dst.getParent.getName != "_temporary"
    val fail =
      if (!isToonPart) false
      else PartialFailRenameRawFileSystem.shouldFailRename(Option(getConf).flatMap(c =>
        Option(c.get(PartialFailRenameRawFileSystem.TokenKey))
      ))
    if (fail) false else super.rename(src, dst)
  }

}

private[datasource] object PartialFailRenameRawFileSystem {

  val TokenKey = "toon4s.test.partialfail.token"

  final private case class State(failOnRenameNumber: Int, counter: AtomicInteger)

  private val states = new ConcurrentHashMap[String, State]()

  def register(token: String, failOnRenameNumber: Int): Unit =
    states.put(token, State(failOnRenameNumber, new AtomicInteger(0))): Unit

  def unregister(token: String): Unit =
    states.remove(token): Unit

  def renameCount(token: String): Int =
    Option(states.get(token)).map(_.counter.get()).getOrElse(0)

  def shouldFailRename(tokenOpt: Option[String]): Boolean =
    tokenOpt.flatMap(t => Option(states.get(t))).exists { state =>
      state.counter.incrementAndGet() == state.failOnRenameNumber
    }

}
