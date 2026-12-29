package io.toonformat.toon4s.cli

import java.nio.file.Files

import scala.collection.immutable.VectorMap

import io.toonformat.toon4s.JsonValue
import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.json.SimpleJson

class JsonLinesSpec extends CliProcessSuite {

  private val users = """{"users":[{"id":1,"name":"Ada"},{"id":2,"name":"Bob"}]}"""

  private val usersToon = "users[2]{id,name}:\n  1,Ada\n  2,Bob"

  /** The one object on standard output. */
  private def report(result: Result): VectorMap[String, JsonValue] = {
    assertEquals(result.out.linesIterator.size, 1, result.out)
    SimpleJson.parse(result.out) match {
    case JObj(fields) => fields
    case other        => fail(s"not an object: $other")
    }
  }

  /** The line `--stats` prints for people, put together from the fields. */
  private def humanLine(fields: VectorMap[String, JsonValue]): String = {
    val shown = fields.collect {
      case (name, JString(s)) => s"$name=$s"
      case (name, JNumber(n)) => s"$name=$n"
    }
    shown.mkString("[stats] ", " ", "%")
  }

  test("the object has the fields of the --stats line, and the file has only the TOON") {
    val input = tempFile(".json", users).toString
    val (jsonOut, statsOut) = (tempFile(".toon"), tempFile(".toon"))
    val json = cli(input, "--json-lines", "--tokenizer", "o200k", "-o", jsonOut.toString)
    val stats = cli(input, "--stats", "--tokenizer", "o200k", "-o", statsOut.toString)

    assertEquals((json.exitCode, json.err), (0, ""))
    val fields = report(json)
    assertEquals(fields.keys.toList, List("tokenizer", "input", "output", "delta", "savings"))
    assertEquals(humanLine(fields), stats.err)
    assertEquals((read(jsonOut), read(statsOut)), (usersToon, usersToon))
  }

  test("without -o the object carries the text, in UTF-8") {
    val names = tempFile(".json", """{"name":"Zoë","city":"東京"}""")
    val encoded = cli(names.toString, "--json-lines")
    assertEquals((encoded.exitCode, encoded.err), (0, ""))
    assertEquals(report(encoded).get("text"), Some(JString("name: Zoë\ncity: 東京")))

    val decoded = cli(tempFile(".toon", usersToon).toString, "--json-lines")
    assertEquals(report(decoded).get("text"), Some(JString(users)))
  }

  test("an empty input has no savings field") {
    val fields = report(cli(tempFile(".toon").toString, "--json-lines"))
    assertEquals(fields.get("input"), Some(JNumber(0)))
    assertEquals(fields.get("text"), Some(JString("{}")))
    assert(!fields.contains("savings"), fields.toString)
  }

  test("a failure is an object with the message of standard error, and the exit code stays 1") {
    val folder = Files.createTempDirectory("toon4s-cli")
    folder.toFile.deleteOnExit()
    List(
      List(tempFile(".json", """{"a":""").toString) -> "Invalid JSON input",
      List(tempFile(".json").toString) -> "Invalid JSON input",
      List(tempFile(".toon", "a[2]: 1").toString) -> "Expected 2",
      List(folder.resolve("missing.json").toString) -> "Failed to read input",
      List(tempFile(".json", users).toString, "-o", folder.toString) -> "Failed to write output",
    ).foreach {
      case (args, reason) =>
        val result = cli(args :+ "--json-lines": _*)
        assertEquals(result.exitCode, 1, args.mkString(" "))
        assert(result.err.contains(reason), result.err)
        assertEquals(report(result), VectorMap[String, JsonValue]("error" -> JString(result.err)))
    }
  }

  test("without the flag, the text goes to standard output and the line to standard error") {
    val result = cli(tempFile(".json", users).toString, "--stats")
    assertEquals(result.exitCode, 0)
    assertEquals(result.out.linesIterator.mkString("\n"), usersToon)
    val line = """\[stats\] tokenizer=CL100K_BASE input=\d+ output=\d+ delta=-?\d+ savings=-?\d+%"""
    assert(result.err.matches(line), result.err)

    val empty = cli(tempFile(".toon").toString, "--stats")
    assert(empty.err.endsWith(" savings=0%"), empty.err)
  }

}
