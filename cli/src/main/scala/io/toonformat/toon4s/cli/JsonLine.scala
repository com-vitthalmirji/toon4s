package io.toonformat.toon4s.cli

import java.nio.charset.StandardCharsets

import scala.collection.immutable.VectorMap

import io.toonformat.toon4s.JsonValue
import io.toonformat.toon4s.JsonValue.{JObj, JString}
import io.toonformat.toon4s.json.SimpleJson

/** What `--json-lines` prints: one object on one line of standard output for each input. */
private[cli] object JsonLine {

  /** `text` is the converted text, when it was not written to a file. */
  def printResult(stats: Stats, text: Option[String]): Unit =
    print(stats.fields ++ text.map(t => "text" -> JString(t)))

  def printError(message: String): Unit = print(Vector("error" -> JString(message)))

  /** Always UTF-8. `println` would use the encoding of the platform. */
  private def print(fields: Vector[(String, JsonValue)]): Unit = {
    val line = SimpleJson.stringify(JObj(VectorMap.from(fields))) + "\n"
    System.out.write(line.getBytes(StandardCharsets.UTF_8))
    System.out.flush()
  }

}
