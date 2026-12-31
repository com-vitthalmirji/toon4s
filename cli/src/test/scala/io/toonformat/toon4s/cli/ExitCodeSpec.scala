package io.toonformat.toon4s.cli

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.TimeUnit

import munit.FunSuite

/** Runs the CLI as a process of its own, since that is where its exit code and output streams show. */
class ExitCodeSpec extends FunSuite {

  private case class Result(exitCode: Int, out: String, err: String)

  private def tempFile(suffix: String, content: String = ""): Path = {
    val path = Files.createTempFile("toon4s-cli", suffix)
    path.toFile.deleteOnExit()
    Files.write(path, content.getBytes(StandardCharsets.UTF_8))
  }

  private def read(path: Path): String =
    new String(Files.readAllBytes(path), StandardCharsets.UTF_8).trim

  private def cli(args: String*): Result = {
    val (out, err) = (tempFile(".out"), tempFile(".err"))
    val java = Paths.get(sys.props("java.home"), "bin", "java").toString
    val command = List(java, "-cp", sys.props("java.class.path"), "io.toonformat.toon4s.cli.Main")
    val process = new ProcessBuilder(command ++ args: _*)
      .redirectOutput(out.toFile)
      .redirectError(err.toFile)
      .start()
    process.getOutputStream.close()
    if (!process.waitFor(60, TimeUnit.SECONDS)) {
      process.destroyForcibly()
      fail(s"the CLI did not end: ${args.mkString(" ")}")
    }
    Result(process.exitValue(), read(out), read(err))
  }

  test("--help and --version print to stdout and exit with 0") {
    val help = cli("--help")
    assertEquals((help.exitCode, help.err), (0, ""))
    assert(help.out.contains("Usage: toon4s-cli"), help.out)

    assertEquals(cli("--version"), Result(0, s"toon4s-cli ${BuildVersion.value}", ""))
  }

  test("invalid arguments are reported on stderr and exit with 1") {
    List(
      List("--nope") -> "Unknown option --nope",
      List.empty -> "Missing argument <input>",
      List("--indent", "0", "in.json") -> "indent must be positive",
    ).foreach {
      case (args, message) =>
        val result = cli(args: _*)
        assertEquals((result.exitCode, result.out), (1, ""), args.mkString(" "))
        assert(result.err.contains(message), result.err)
    }
  }

  test("malformed input is reported on stderr and exits with 1") {
    val json = cli(tempFile(".json", """{"a":""").toString)
    assertEquals((json.exitCode, json.out), (1, ""))
    assert(json.err.startsWith("Invalid JSON input"), json.err)

    val toon = cli(tempFile(".toon", "a[2]: 1").toString)
    assertEquals((toon.exitCode, toon.out), (1, ""))
    assert(toon.err.nonEmpty)
  }

  test("a conversion prints only the result and exits with 0") {
    assertEquals(cli(tempFile(".json", """{"a":1}""").toString), Result(0, "a: 1", ""))
    assertEquals(cli(tempFile(".toon", "a: 1").toString), Result(0, """{"a":1}""", ""))
  }

  test("text with the name of a special token is converted with --stats and --optimize") {
    val (json, toon) = ("""{"a":"x <|endoftext|>"}""", "a: x <|endoftext|>")
    List(
      cli("--stats", tempFile(".json", json).toString) -> toon,
      cli("--optimize", tempFile(".json", json).toString) -> toon,
      cli("--stats", tempFile(".toon", toon).toString) -> json,
    ).foreach {
      case (result, expected) =>
        assertEquals((result.exitCode, result.out), (0, expected), result.err)
        assert(result.err.startsWith("[stats] tokenizer=CL100K_BASE"), result.err)
    }
  }

  test("an invalid option before --help is still an error; after it, nothing more is read") {
    val before = cli("--nope", "--help")
    assertEquals((before.exitCode, before.err), (1, "Error: Unknown option --nope"))
    val after = cli("--help", "--nope")
    assertEquals((after.exitCode, after.err), (0, ""))
  }

}
