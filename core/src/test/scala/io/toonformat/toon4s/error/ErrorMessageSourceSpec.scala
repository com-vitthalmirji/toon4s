package io.toonformat.toon4s.error

import java.nio.file.{Files, Path, Paths}

import scala.jdk.CollectionConverters._
import scala.util.Using
import scala.util.matching.Regex

import munit.FunSuite

/**
 * Finds what the code puts into the messages of errors. A new expression fails this test, so that
 * somebody decides whether it may be there. The rule is at [[ToonError]].
 */
class ErrorMessageSourceSpec extends FunSuite {

  // The kind of a value, the reason of a failure and the name of a class are always fine
  private val harmless: Regex = """(MessageText\.)?(kindOf|reasonOf)\(.*\)|.*\.?getClass(\..*)?""".r

  private val core = Map(
    // places: the name of a field in a case class, or a number
    "Decoder.scala" -> Set(
      "label",
      "acc.length + 1",
      "acc.size + 1",
      "list.length + 1",
      "b.result().length + 1",
      "b.result().size + 1",
    ),
    "MappingError.scala" -> Set("expected", "place", "message"),
    // names of fields in the header of a table
    "ArrayHeaderParser.scala" -> Set("name", "groupName"),
    "TabularLayout.scala" -> Set("name"),
    // counts, limits and positions
    "ImmutableDecoders.scala" -> Set("cursor.position"),
    "DelimitedValuesParser.scala" -> Set("limit"),
    "Nesting.scala" -> Set("limit"),
    "Scanner.scala" -> Set("indentSize", "spaces", "UnicodeText.codeUnit(raw, unpaired)"),
    "Scope.scala" -> Set("depth", "line.depth"),
    "TabularRows.scala" -> Set("header.fields.length", "values.length"),
    "Validation.scala" -> Set("expected", "actual"),
    "ValidationPolicy.scala" -> Set("expected", "actual", "itemType", "context", "limit"),
    // the message of the decode error inside it, which this search checks where it is made
    "CountError.scala" -> Set("error.getMessage"),
    // the code of a lone surrogate, which is half a character
    "Primitives.scala" -> Set("UnicodeText.codeUnit(s, unpaired)"),
    // positions, the limit, what the parser expects there, and the code of a control character
    "SimpleJson.scala" -> Set(
      "index",
      "idx",
      "start",
      "nextIndex",
      "afterValueWs",
      "expected",
      "char",
      "context",
      "input.charAt(idx).toInt",
      "maxDepth",
    ),
  )

  private val spark = Map(
    "SparkJsonInterop.scala" -> Set("field.name", "e.getMessage", "other.simpleString"),
    // `ex` is the failure of a Spark job or a Hadoop call. It is the only hint there
    "SparkToonOps.scala" -> Set(
      "ex.getMessage",
      "outputPath",
      "message",
      "reason",
      "field",
      "value",
      "guidance",
      "several.length",
      "totalBytes",
      "maxChunks",
      "maxPayloadBytes",
      "maxPartitionMetrics",
      "MaxCollectedChunksConfKey",
      "MaxCollectedPayloadBytesConfKey",
      "MaxCollectedPartitionMetricsConfKey",
      "metrics.firstError.getOrElse(\"unknown error\")",
    ),
    "ToonDataSourceV2.scala" -> Set("ex.getMessage", "move.from", "move.to"),
  )

  // No new work goes into these packages (#258)
  private val frozenInSpark = Set("integrations", "llm", "monitoring")

  private val root: Path =
    Iterator
      .iterate(Paths.get("").toAbsolutePath)(_.getParent)
      .takeWhile(_ != null)
      .find(dir => Files.exists(dir.resolve("build.sbt")))
      .getOrElse(fail("no build.sbt above the working directory"))

  private def quotedIn(module: String, skip: Set[String] = Set.empty): Map[String, Set[String]] = {
    val files = Using.resource(Files.walk(root.resolve(module).resolve("src").resolve("main")))(
      _.iterator().asScala.filter(_.getFileName.toString.endsWith(".scala")).toList
    )
    files
      .filterNot(file => skip(file.getParent.getFileName.toString))
      .groupMapReduce(_.getFileName.toString)(file => quoted(Files.readString(file)))(_ ++ _)
      .view
      .mapValues(_.filterNot(harmless.matches))
      .filter(_._2.nonEmpty)
      .toMap
  }

  // An expression that is no longer in the code has to leave the list too
  private def check(found: Map[String, Set[String]], allowed: Map[String, Set[String]]): Unit =
    (found.keySet ++ allowed.keySet).toList.sorted.foreach { file =>
      assertEquals(
        found.getOrElse(file, Set.empty).toList.sorted,
        allowed.getOrElse(file, Set.empty).toList.sorted,
        s"$file: an error message must not quote a value, see ToonError.scala",
      )
    }

  test("no message in core quotes a value")(check(quotedIn("core"), core))

  test("no message in spark-integration quotes a value")(
    check(quotedIn("spark-integration", skip = frozenInSpark), spark)
  )

  test("the search finds each way to put a value into a message") {
    val calls = List(
      """DecodeError.Mapping(s"found $other")""" -> "other",
      """EncodeError.Normalization(t.getMessage)""" -> "t.getMessage",
      """throw new IllegalArgumentException(s"got ${row.get(1)}")""" -> "row.get(1)",
      """malformed("got " + segment)""" -> "segment",
      "Scope.reject(\n  line,\n  s\"key '$key'\",\n)" -> "key",
      """Left(s"bad: $seg")""" -> "seg",
    )
    calls.foreach { case (code, expression) => assertEquals(quoted(code), Set(expression), code) }
    assertEquals(quoted("""val header = s"$name[$n]:" // not an error"""), Set.empty[String])
  }

  private val errorCall: Regex =
    """(?:\w*(?:Error|Exception|Failure)(?:\.\w+)?|\bmalformed|\breject|\bLeft)\(""".r

  // ${a}, $a, a.getMessage, and "text" + a
  private val expression: Regex =
    """\$\{([^}]*)\}|\$(\w+)|(\w+(?:\.\w+)*\.getMessage)|"\s*\+\s*(\w+)\b(?!")""".r

  private def quoted(source: String): Set[String] = {
    val comment = """\s*(//|/\*|\*).*"""
    val code = source.linesIterator.filterNot(_.matches(comment)).mkString("\n")
    val messages = errorCall.findAllMatchIn(code).map(call => untilClosed(code.drop(call.end)))
    messages.flatMap(expression.findAllMatchIn(_).flatMap(_.subgroups.filter(_ != null))).toSet
  }

  /** The text up to the parenthesis that closes the call. */
  private def untilClosed(code: String): String = {
    val open = code.iterator.scanLeft(1) {
      case (depth, '(') => depth + 1
      case (depth, ')') => depth - 1
      case (depth, _)   => depth
    }
    code.take(open.takeWhile(_ > 0).size - 1)
  }

}
