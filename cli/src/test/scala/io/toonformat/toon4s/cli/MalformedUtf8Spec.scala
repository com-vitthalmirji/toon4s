package io.toonformat.toon4s.cli

import java.io.ByteArrayInputStream
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}

import munit.FunSuite

/** Bytes that are not UTF-8 are an error, from standard input as well as from a file. */
class MalformedUtf8Spec extends FunSuite {

  private def bytes(values: Int*): Array[Byte] = values.map(_.toByte).toArray

  private def tempFile(content: Array[Byte]): Path = {
    val path = Files.createTempFile("toon4s-cli", ".tmp")
    path.toFile.deleteOnExit()
    Files.write(path, content)
  }

  private def fromStdin(content: Array[Byte]): Either[String, String] =
    Main.readUtf8(Paths.get("-"), new ByteArrayInputStream(content))

  // The message of MalformedInputException; a missing file, for example, would give another one
  private def isMalformed(result: Either[String, Any]): Boolean =
    result.left.exists(_.startsWith("Failed to read input: Input length = "))

  private val malformed = List(
    "a stray byte" -> bytes(0x61, 0xFF, 0x62),
    "a lone continuation byte" -> bytes(0x61, 0x80, 0x62),
    "a character cut off at the end" -> bytes(0x61, 0xE2, 0x82),
    "a character cut off in the middle" -> bytes(0xE2, 0x82, 0x61),
    "an overlong encoding" -> bytes(0xC0, 0x80),
    "an encoded surrogate" -> bytes(0xED, 0xA0, 0x80),
  )

  malformed.foreach {
    case (name, content) =>
      test(s"$name is rejected from standard input and from a file") {
        List(fromStdin(content), Main.readUtf8(tempFile(content))).foreach { result =>
          assert(isMalformed(result), result.toString)
        }
      }
  }

  test("every Unicode character is read unchanged, U+FFFD included") {
    val all = (0 to Character.MAX_CODE_POINT)
      .filterNot(c => c >= Character.MIN_SURROGATE && c <= Character.MAX_SURROGATE)
      .foldLeft(new java.lang.StringBuilder)(_.appendCodePoint(_))
      .toString
    val content = all.getBytes(StandardCharsets.UTF_8)
    assert(fromStdin(content).contains(all))
    assert(Main.readUtf8(tempFile(content)).contains(all))
  }

  test("a run with malformed input fails in both modes and writes no output") {
    val inputs = List(
      Main.EncodeMode -> ("{\"a\":\"x".getBytes(StandardCharsets.UTF_8) ++ bytes(0xFF, 0x22, 0x7D)),
      Main.DecodeMode -> ("a: x".getBytes(StandardCharsets.UTF_8) ++ bytes(0xFF)),
    )
    for {
      (mode, content) <- inputs
      strictness <- List("strict", "lenient")
    } {
      val output = Files.createTempDirectory("toon4s-cli").resolve("out")
      val original = System.in
      System.setIn(new ByteArrayInputStream(content))
      val result =
        try Main.run(Main.Config(
            mode = Some(mode),
            input = Paths.get("-"),
            output = Some(output),
            strictness = strictness,
          ))
        finally System.setIn(original)
      assert(isMalformed(result), s"$mode $strictness $result")
      assert(!Files.exists(output), s"$mode $strictness wrote an output file")
    }
  }

}
