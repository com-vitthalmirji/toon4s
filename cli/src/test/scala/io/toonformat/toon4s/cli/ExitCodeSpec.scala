package io.toonformat.toon4s.cli

class ExitCodeSpec extends CliProcessSuite {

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

  test("an invalid option before --help is still an error; after it, nothing more is read") {
    val before = cli("--nope", "--help")
    assertEquals((before.exitCode, before.err), (1, "Error: Unknown option --nope"))
    val after = cli("--help", "--nope")
    assertEquals((after.exitCode, after.err), (0, ""))
  }

}
