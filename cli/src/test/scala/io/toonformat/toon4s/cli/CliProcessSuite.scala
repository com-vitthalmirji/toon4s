package io.toonformat.toon4s.cli

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.TimeUnit

import munit.FunSuite

/** Runs the CLI as a process of its own, since that is where its exit code and output streams show. */
abstract class CliProcessSuite extends FunSuite {

  protected case class Result(exitCode: Int, out: String, err: String)

  protected def tempFile(suffix: String, content: String = ""): Path = {
    val path = Files.createTempFile("toon4s-cli", suffix)
    path.toFile.deleteOnExit()
    Files.write(path, content.getBytes(StandardCharsets.UTF_8))
  }

  protected def read(path: Path): String =
    new String(Files.readAllBytes(path), StandardCharsets.UTF_8).trim

  protected def cli(args: String*): Result = {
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

}
