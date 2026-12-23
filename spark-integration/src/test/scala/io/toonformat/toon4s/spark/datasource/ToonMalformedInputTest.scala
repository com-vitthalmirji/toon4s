package io.toonformat.toon4s.spark.datasource

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}

import scala.util.Using

import io.toonformat.toon4s.spark.testkit.SparkTestSuite

/**
 * `format("toon")` reads UTF-8 files unchanged and fails on any other bytes. The tests load single
 * files, since listing a directory needs winutils on Windows.
 */
class ToonMalformedInputTest extends SparkTestSuite {

  private def bytes(values: Int*): Array[Byte] = values.map(_.toByte).toArray

  private def utf8(text: String): Array[Byte] = text.getBytes(StandardCharsets.UTF_8)

  private def withDirectory[A](body: Path => A): A =
    Using.resource(TempDirectory(Files.createTempDirectory("toon-utf8-test").toFile)) { dir =>
      body(dir.file.toPath)
    }

  private def read(files: Path*): List[String] =
    files
      .map(file => spark.read.format("toon").load(file.toString))
      .reduce(_ union _)
      .take(100)
      .map(_.getString(0))
      .toList

  private def failure(files: Path*): String =
    Iterator
      .iterate[Throwable](intercept[Exception](read(files: _*)))(_.getCause)
      .takeWhile(_ != null)
      .flatMap(e => Option(e.getMessage))
      .mkString("\n")

  // Longer than the 8192 bytes that the reader decodes at a time
  private val long = "a" * 10000

  test("malformed or cut off bytes fail the read and name the file") {
    withDirectory { dir =>
      List(
        "stray.toon" -> (utf8("a: x") ++ bytes(0xFF) ++ utf8("y")),
        "cut.toon" -> (utf8("a: x") ++ bytes(0xE2, 0x82)),
        "surrogate.toon" -> (utf8("a: ") ++ bytes(0xED, 0xA0, 0x80)),
        "late.toon" -> (utf8(s"a: $long\nb: ") ++ bytes(0xFF)),
      ).foreach {
        case (name, content) =>
          val message = failure(Files.write(dir.resolve(name), content))
          assert(message.contains("TOON file is not valid UTF-8: "), message)
          assert(message.contains(name), message)
      }
    }
  }

  test("one malformed file fails the action, even next to a good one") {
    withDirectory { dir =>
      val good = Files.write(dir.resolve("good.toon"), utf8("a: 1"))
      val bad = Files.write(dir.resolve("bad.toon"), bytes(0x61, 0xFF))
      assertEquals(read(good), List("a: 1"))
      assert(failure(good, bad).contains("bad.toon"))
    }
  }

  test("valid text is read unchanged, also where a character spans two reads") {
    val rocket = new String(Character.toChars(0x1F680))
    val texts = List("a: \uFFFD", s"a: $rocket \u20AC \u00E9") ++
      (8185 to 8192).map(n => s"${"a" * n}$rocket: 1")
    withDirectory { dir =>
      texts.zipWithIndex.foreach {
        case (text, i) =>
          assertEquals(read(Files.write(dir.resolve(s"$i.toon"), utf8(text))), List(text))
      }
    }
  }

}
