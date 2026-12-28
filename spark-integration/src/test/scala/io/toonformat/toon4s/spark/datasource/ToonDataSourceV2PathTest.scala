package io.toonformat.toon4s.spark.datasource

import java.nio.file.Files

import scala.util.Using

import io.toonformat.toon4s.spark.testkit.SparkTestSuite

class ToonDataSourceV2PathTest extends SparkTestSuite {

  override protected def sparkConfig: Map[String, String] = super.sparkConfig ++ Map(
    "spark.hadoop.fs.file.impl" -> classOf[PlainLocalFileSystem].getName,
    "spark.hadoop.fs.file.impl.disable.cache" -> "true",
  )

  private def write(path: String, mode: String, ids: Int*): Unit = {
    val sparkSession = spark
    import sparkSession.implicits._
    ids.toDF("id").write.format("toon").mode(mode).option("path", path).option("key", "rows").save()
  }

  private def read(path: String): List[String] =
    spark.read.format("toon").option("path", path).load().take(10).map(_.getString(0)).toList

  // All of these are ordinary directory names on Linux, macOS and Windows
  Seq("output", "my output", "100% done", "a%20b", "a#b", "a+b", "größe").foreach { name =>
    test(s"format(toon): writes to and reads from a directory named '$name'") {
      Using.resource(TempDirectory(Files.createTempDirectory("toon-ds-v2-path").toFile)) { temp =>
        val path = new java.io.File(temp.file, name).getAbsolutePath

        write(path, "append", 1, 2)
        assertEquals(temp.file.list().toList, List(name))
        assertEquals(read(path), List("rows[2]{id}:\n  1\n  2"))

        write(path, "overwrite", 3)
        assertEquals(temp.file.list().toList, List(name))
        assertEquals(read(path), List("rows[1]{id}:\n  3"))
      }
    }
  }

}
