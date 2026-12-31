package io.toonformat.toon4s.cli

import io.toonformat.toon4s.cli.token.TokenEstimator
import munit.FunSuite

class TokenEstimatorSpec extends FunSuite {

  // 7 tokens as text, for example < | end of text | >, and 1 as the special token
  private val endOfText = "<|endoftext|>"

  TokenEstimator.supportedNames.foreach {
    name =>
      test(s"$name counts the name of a special token as text") {
        assertEquals(TokenEstimator.estimateTokens(endOfText, name), 7)
      }
  }

  test("the default tokenizer counts the name of a special token as text") {
    assertEquals(TokenEstimator.estimateTokens(endOfText), 7)
  }

}
