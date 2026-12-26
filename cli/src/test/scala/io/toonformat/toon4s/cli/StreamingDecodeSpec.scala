package io.toonformat.toon4s.cli

import java.io.{InputStream, SequenceInputStream}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}

import munit.FunSuite

class StreamingDecodeSpec extends FunSuite {

  private def tempFile(suffix: String): Path = {
    val path = Files.createTempFile("toon4s-stream-cli", suffix)
    path.toFile.deleteOnExit()
    path
  }

  test("streams large stdin without --stats") {
    val rowCount = 25000
    val headerStream =
      new java.io.ByteArrayInputStream(
        s"rows[$rowCount]{id,tag}:\n".getBytes(StandardCharsets.UTF_8)
      )
    val chunkSize = 500
    val rowStreams = (0 until rowCount by chunkSize).iterator.map { start =>
      val end = math.min(rowCount, start + chunkSize)
      val sb = new StringBuilder(chunkSize * 16)
      var i = start + 1
      while (i <= end) {
        sb.append("  ").append(i).append(",tag_").append(i).append('\n')
        i += 1
      }
      new java.io.ByteArrayInputStream(sb.result().getBytes(StandardCharsets.UTF_8)): InputStream
    }
    val allStreams = Iterator.single(headerStream: InputStream) ++ rowStreams
    val enumStreams = new java.util.Enumeration[InputStream] {
      override def hasMoreElements: Boolean = allStreams.hasNext
      override def nextElement(): InputStream = allStreams.next()
    }
    val input = new SequenceInputStream(enumStreams)
    val output = tempFile(".json")
    val original = System.in
    System.setIn(input)
    val result =
      try Main.run(
          Main.Config(
            mode = Some(Main.DecodeMode),
            input = Paths.get("-"),
            output = Some(output),
          )
        )
      finally System.setIn(original)

    assertEquals(result, Right(()))
    val json = new String(Files.readAllBytes(output), StandardCharsets.UTF_8)
    assert(json.startsWith("""{"rows":[{"id":1,"tag":"tag_1"},"""))
    assert(json.endsWith(s"""{"id":$rowCount,"tag":"tag_$rowCount"}]}"""))
  }

  test("writes no output file on early error and preserves partial prefix on late error") {
    val earlyOut = Files.createTempDirectory("toon4s-stream-early").resolve("early.json")
    // Invalid header on line 1 fails before any event is emitted
    val badHeaderIn = tempFile(".toon")
    Files.write(badHeaderIn, "users[bad]{a}:\n  1".getBytes(StandardCharsets.UTF_8))
    val earlyRes = Main.run(
      Main.Config(mode = Some(Main.DecodeMode), input = badHeaderIn, output = Some(earlyOut))
    )
    assert(earlyRes.isLeft)
    assert(!Files.exists(earlyOut), "Early decode failure must not create output file")

    val lateOut = tempFile(".json")
    val lateIn = tempFile(".toon")
    Files.write(
      lateIn,
      """users[2]{id,name}:
        |  1,Ada
        |  2""".stripMargin.getBytes(StandardCharsets.UTF_8),
    )
    val lateRes = Main.run(
      Main.Config(mode = Some(Main.DecodeMode), input = lateIn, output = Some(lateOut))
    )
    assert(lateRes.left.exists(_.startsWith("3:")), s"Expected line 3 error, got $lateRes")
    val partial = new String(Files.readAllBytes(lateOut), StandardCharsets.UTF_8)
    assert(
      partial.startsWith("""{"users":[{"id":1,"name":"Ada"}"""),
      s"Expected partial streamed JSON prefix, got: $partial",
    )
  }

  test("does not truncate input when -o points to the same file") {
    val rowCount = 2000
    val header = s"rows[$rowCount]{id,tag}:\n"
    val body = (1 to rowCount).map(i => s"  $i,tag_$i\n").mkString
    val file = tempFile(".toon")
    Files.write(file, (header + body).getBytes(StandardCharsets.UTF_8))

    val res = Main.run(
      Main.Config(mode = Some(Main.DecodeMode), input = file, output = Some(file))
    )
    assertEquals(res, Right(()))
    val json = new String(Files.readAllBytes(file), StandardCharsets.UTF_8)
    assert(json.startsWith("""{"rows":[{"id":1,"tag":"tag_1"},"""))
    assert(json.endsWith(s"""{"id":$rowCount,"tag":"tag_$rowCount"}]}"""))

    // If in-place decode fails mid-stream, the original input file remains intact
    val failingContent = "rows[2]{id,name}:\n  1,Ada\n  2"
    val failingFile = tempFile(".toon")
    Files.write(failingFile, failingContent.getBytes(StandardCharsets.UTF_8))
    val failRes = Main.run(
      Main.Config(mode = Some(Main.DecodeMode), input = failingFile, output = Some(failingFile))
    )
    assert(failRes.isLeft)
    assertEquals(
      new String(Files.readAllBytes(failingFile), StandardCharsets.UTF_8),
      failingContent,
    )
  }

  test("lenient CLI decode preserves last-write-wins for repeated keys") {
    val input = tempFile(".toon")
    val output = tempFile(".json")
    Files.write(input, "k: 1\nk: 2\n".getBytes(StandardCharsets.UTF_8))

    val res = Main.run(
      Main.Config(
        mode = Some(Main.DecodeMode),
        input = input,
        output = Some(output),
        strictness = "lenient",
      )
    )
    assertEquals(res, Right(()))
    assertEquals(new String(Files.readAllBytes(output), StandardCharsets.UTF_8), """{"k":2}""")
  }

}
