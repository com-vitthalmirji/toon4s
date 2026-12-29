package io.toonformat.toon4s.cli

import io.toonformat.toon4s.JsonValue
import io.toonformat.toon4s.JsonValue.{JNumber, JString}
import io.toonformat.toon4s.cli.token.TokenEstimator

/**
 * The token counts of one conversion. The line for people and the fields for programs are both made
 * here, so that they always say the same.
 */
final private[cli] case class Stats(tokenizer: String, input: Int, output: Int) {

  private val delta: Int = output - input

  /** In percent. An empty input has none, since there is nothing to compare with. */
  private val savings: Option[Long] =
    Option.when(input > 0)(Math.round((1.0 - output.toDouble / input) * 100))

  def line: String =
    s"[stats] tokenizer=$tokenizer input=$input output=$output delta=$delta " +
      s"savings=${savings.getOrElse(0L)}%"

  def fields: Vector[(String, JsonValue)] =
    Vector(
      "tokenizer" -> JString(tokenizer),
      "input" -> JNumber(BigDecimal(input)),
      "output" -> JNumber(BigDecimal(output)),
      "delta" -> JNumber(BigDecimal(delta)),
    ) ++ savings.map(percent => "savings" -> JNumber(BigDecimal(percent)))

}

private[cli] object Stats {

  def measure(inputText: String, outputText: String, tokenizer: String): Stats =
    Stats(
      TokenEstimator.canonicalName(tokenizer),
      TokenEstimator.estimateTokens(inputText, tokenizer),
      TokenEstimator.estimateTokens(outputText, tokenizer),
    )

}
