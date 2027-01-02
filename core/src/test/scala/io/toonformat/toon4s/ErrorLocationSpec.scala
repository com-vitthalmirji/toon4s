package io.toonformat.toon4s

import munit.FunSuite

/**
 * Tests for error location reporting (P2.5).
 *
 * Verifies that errors include line/column information, and nothing from the document.
 */
class ErrorLocationSpec extends FunSuite {

  test("tab in indentation error shows line and column") {
    val toon = """
key: value
	nested: wrong
""".trim

    val result = Toon.decode(toon)
    assert(result.isLeft, "Should fail on tab in indentation")
    result.left.foreach {
      err =>
        val msg = err.getMessage
        assert(msg.contains("2:"), s"Error should include line number: $msg")
        assert(msg.contains("Tabs are not allowed"), s"Error message: $msg")
        assert(!msg.contains("nested"), s"Error should not quote the document: $msg")
    }
  }

  test("invalid indentation shows line and column") {
    val toon = """
key: value
   nested: wrong
""".trim

    val result = Toon.decode(toon, DecodeOptions())
    assert(result.isLeft, "Should fail on invalid indentation")
    result.left.foreach {
      err =>
        val msg = err.getMessage
        assert(msg.contains("2:"), s"Error should include line number: $msg")
        assert(msg.contains("Indentation must be exact multiple"), s"Error message: $msg")
    }
  }

  test("Scanner errors include location information") {
    // This test verifies that errors caught during scanning (like tab/indentation errors)
    // include location info since Scanner has access to line numbers and raw content
    val toon1 = "\tkey: value" // Tab at start

    val result1 = Toon.decode(toon1)
    assert(result1.isLeft, "Should fail on tab")
    result1.left.foreach {
      err =>
        val msg = err.getMessage
        assert(msg.contains("1:"), s"Error should include line number: $msg")
    }
  }

  test("error location toString format") {
    val loc = error.ErrorLocation(5, 12)
    assertEquals(loc.toString, "5:12")
  }

  test("error getMessage includes location") {
    val loc = error.ErrorLocation(5, 12)
    val err = error.DecodeError.Syntax("Missing colon after key", Some(loc))

    assertEquals(err.getMessage, "5:12: Missing colon after key")
  }

  test("error getMessage without location") {
    val err = error.DecodeError.Syntax("Missing colon after key", None)

    val msg = err.getMessage
    assertEquals(msg, "Missing colon after key")
    assert(!msg.contains(":"), "Message should not contain location markers")
  }

}
