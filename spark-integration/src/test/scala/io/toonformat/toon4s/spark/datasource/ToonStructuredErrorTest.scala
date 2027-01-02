package io.toonformat.toon4s.spark.datasource

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, ObjectInputStream, ObjectOutputStream}
import java.nio.charset.StandardCharsets
import java.nio.file.Files

import scala.annotation.nowarn
import scala.jdk.CollectionConverters._
import scala.util.Using

import io.toonformat.toon4s.spark.testkit.SparkTestSuite
import org.apache.spark.SparkThrowable

class ToonStructuredErrorTest extends SparkTestSuite {

  import ToonDataSourceV2._

  // Spark 3.5 uses getErrorClass; Spark 4 calls the same value getCondition.
  @nowarn("cat=deprecation")
  private def condition(error: SparkThrowable): String = error.getErrorClass()

  test("the typed boundary exposes precise conditions, SQL states and parameters") {
    val path = "file:/tmp/${name}<path>雪.toon"
    val reason = "detail with ${option} and <reason>"
    val examples = List(
      (MissingRequiredOption("path"), "TOON4S_MISSING_OPTION", "22023", Map("option" -> "path")),
      (
        InvalidOption("maxRowsPerFile", reason),
        "TOON4S_INVALID_OPTION",
        "22023",
        Map("option" -> "maxRowsPerFile", "reason" -> reason),
      ),
      (InvalidEncoding(path), "TOON4S_INVALID_ENCODING", "22021", Map("path" -> path)),
      (CommitFailure(reason), "TOON4S_COMMIT_FAILURE", "58000", Map("reason" -> reason)),
    )
    examples.foreach {
      case (typed, name, state, parameters) =>
        val exception = toException(typed)
        assert(exception.isInstanceOf[SparkThrowable])
        val structured = exception.asInstanceOf[SparkThrowable]
        assertEquals(condition(structured), name)
        // Spark 4 exposes this alias directly; the connector supplies it on both lines.
        assertEquals(exception.getClass.getMethod("getCondition").invoke(exception), name: AnyRef)
        assertEquals(structured.getSqlState(), state)
        assertEquals(structured.getMessageParameters().asScala.toMap, parameters)
        assertEquals(exception.getMessage, typed.message)
    }
  }

  test("structured metadata survives Java exception serialization") {
    val original = toException(InvalidEncoding("file:/tmp/🚀.toon"))
    val bytes = new ByteArrayOutputStream()
    Using.resource(new ObjectOutputStream(bytes))(_.writeObject(original))
    val recovered =
      Using.resource(new ObjectInputStream(new ByteArrayInputStream(bytes.toByteArray)))(
        _.readObject().asInstanceOf[IllegalArgumentException]
      )
    val structured = recovered.asInstanceOf[SparkThrowable]
    assertEquals(condition(structured), "TOON4S_INVALID_ENCODING")
    assertEquals(structured.getSqlState(), "22021")
    assertEquals(
      structured.getMessageParameters().asScala.toMap,
      Map("path" -> "file:/tmp/🚀.toon"),
    )
    assertEquals(recovered.getMessage, original.getMessage)
  }

  test("invalid UTF-8 failure remains structured at the Spark read boundary") {
    Using.resource(TempDirectory(Files.createTempDirectory("toon-structured-test").toFile)) { dir =>
      val bad = Files.write(dir.file.toPath.resolve("bad.toon"), Array[Byte](0x61, -1))
      val thrown = intercept[Exception] {
        spark.read.format("toon").load(bad.toString).collect()
      }
      val error = Iterator.iterate[Throwable](thrown)(_.getCause)
        .takeWhile(_ != null)
        .collectFirst {
          case candidate: SparkThrowable
              if condition(candidate) == "TOON4S_INVALID_ENCODING" => candidate
        }
        .getOrElse(fail("No structured TOON encoding error in the cause chain"))
      assertEquals(error.getSqlState(), "22021")
      val parameters = error.getMessageParameters().asScala.toMap
      assertEquals(parameters.keySet, Set("path"))
      assertEquals(new org.apache.hadoop.fs.Path(parameters("path")).toUri.getPath, bad.toString)
    }
  }

  test("the raw reader does not silently become a syntax validator") {
    Using.resource(TempDirectory(Files.createTempDirectory("toon-structured-raw").toFile)) { dir =>
      val text = "a: \"unterminated"
      assert(io.toonformat.toon4s.Toon.decode(text).isLeft)
      val file =
        Files.write(dir.file.toPath.resolve("raw.toon"), text.getBytes(StandardCharsets.UTF_8))
      assertEquals(
        spark.read.format("toon").load(file.toString).collect().map(_.getString(0)).toList,
        List(text),
      )
    }
  }

}
