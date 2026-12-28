package io.toonformat.toon4s.json

import java.nio.ByteBuffer
import java.nio.charset.{CharacterCodingException, StandardCharsets}
import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.FutureTask

import scala.collection.immutable.VectorMap
import scala.io.{Codec, Source}
import scala.jdk.CollectionConverters._
import scala.util.Using

import com.fasterxml.jackson.core.{
  JsonFactoryBuilder,
  JsonProcessingException,
  StreamReadConstraints,
}
import com.fasterxml.jackson.databind.{DeserializationFeature, JsonNode}
import com.fasterxml.jackson.databind.json.JsonMapper
import com.fasterxml.jackson.databind.node.JsonNodeFactory
import io.toonformat.toon4s.{FixtureFailure, JsonValue}
import io.toonformat.toon4s.JsonValue._
import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

/**
 * Compares [[SimpleJson]] with Jackson, which only the tests depend on.
 *
 * `json-test-suite` is `test_parsing` of https://github.com/nst/JSONTestSuite at commit 1ef36fa,
 * unchanged. A file is named `y_` if a parser must accept it, `n_` if it must reject it, and `i_`
 * if it may do either. `json-differences.txt` lists where the two parsers do not agree, and why.
 */
class SimpleJsonReferenceSpec extends ScalaCheckSuite {

  import SimpleJsonReferenceSpec._

  override protected def scalaCheckTestParameters =
    super.scalaCheckTestParameters.withMinSuccessfulTests(1000)

  test("the corpus is complete, and only the files that are not UTF-8 are left out") {
    assertEquals(corpusFiles.size, 318)
    assertEquals(corpus.size, 293)
  }

  test("SimpleJson accepts what the corpus marks as valid, and rejects what it marks as invalid") {
    def names(prefix: String) = corpus.filter(_.name.startsWith(s"corpus/$prefix"))
    assertEquals(names("y_").filter(c => simpleJson(c.text).isEmpty).map(_.name), Vector.empty)
    assertEquals(names("n_").filter(c => simpleJson(c.text).nonEmpty).map(_.name), Vector.empty)
  }

  test("SimpleJson agrees with Jackson, except for the known differences") {
    val found = onLargeStack {
      (corpus ++ repositoryFixtures ++ limits).flatMap(c => difference(c.text).map(c.name -> _))
    }
    assertEquals(found.toMap, knownDifferences)
  }

  test("each way to disagree is seen") {
    val one = Some(JNumber(1))
    assertEquals(compare(one, one), None)
    assertEquals(compare(None, None), None)
    assertEquals(compare(one, None), Some("only SimpleJson accepts it"))
    assertEquals(compare(None, one), Some("only Jackson accepts it"))
    assertEquals(compare(one, Some(JNumber(2))), Some("another value"))
  }

  property("Jackson reads what SimpleJson writes") {
    forAll(document)(value => assertSame(jackson(SimpleJson.stringify(value)), value))
  }

  property("SimpleJson reads what Jackson writes") {
    forAll(document)(value =>
      assertSame(simpleJson(mapper.writeValueAsString(toNode(value))), value)
    )
  }

  property("SimpleJson agrees with Jackson on JSON with small mistakes") {
    forAll(damaged)(text => assertEquals(difference(text), None, text))
  }

  private def assertSame(read: Option[JsonValue], written: JsonValue): Unit =
    assert(read.exists(FixtureFailure.sameInOrder(_, written)), s"$read is not $written")

}

object SimpleJsonReferenceSpec {

  final private case class Case(name: String, text: String)

  // Without limits of its own, because only the grammar is compared
  private val mapper: JsonMapper = {
    val unlimited = StreamReadConstraints
      .builder()
      .maxNestingDepth(Int.MaxValue)
      .maxNumberLength(Int.MaxValue)
      .maxStringLength(Int.MaxValue)
      .build()
    JsonMapper
      .builder(new JsonFactoryBuilder().streamReadConstraints(unlimited).build())
      .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
      .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
      .enable(DeserializationFeature.USE_BIG_INTEGER_FOR_INTS)
      .build()
  }

  /** None if the text is rejected. Another exception than a parse error is a crash: it is thrown. */
  private def simpleJson(text: String): Option[JsonValue] =
    try Some(SimpleJson.parse(text))
    catch { case _: JsonParseException => None }

  private def jackson(text: String): Option[JsonValue] =
    try Some(mapper.readTree(text)).filterNot(_.isMissingNode).map(fromNode)
    catch {
      // The second one is for an exponent that a BigDecimal cannot hold
      case _: JsonProcessingException | _: NumberFormatException => None
    }

  /** Turning Jackson's tree into a JsonValue needs more stack for the deep arrays than we do. */
  private def onLargeStack[A](body: => A): A = {
    val task = new FutureTask[A](() => body)
    new Thread(null, task, "json-reference", 64L * 1024 * 1024).start()
    task.get()
  }

  private def difference(text: String): Option[String] = compare(simpleJson(text), jackson(text))

  private def compare(ours: Option[JsonValue], reference: Option[JsonValue]): Option[String] =
    (ours, reference) match {
    case (Some(a), Some(b)) if FixtureFailure.sameInOrder(a, b) => None
    case (Some(_), Some(_))                                     => Some("another value")
    case (Some(_), None) => Some("only SimpleJson accepts it")
    case (None, Some(_)) => Some("only Jackson accepts it")
    case (None, None)    => None
    }

  private def fromNode(node: JsonNode): JsonValue =
    if (node.isObject)
      // By its iterator, because a Scala set would lose the order of the fields
      JObj(VectorMap.from(node.properties().iterator().asScala.map { e =>
        e.getKey -> fromNode(e.getValue)
      }))
    else if (node.isArray) JArray(node.elements().asScala.map(fromNode).toVector)
    else if (node.isTextual) JString(node.textValue())
    else if (node.isNumber) JNumber(BigDecimal(node.decimalValue()))
    else if (node.isBoolean) JBool(node.booleanValue())
    else JNull

  private def toNode(value: JsonValue): JsonNode = value match {
  case JNull       => JsonNodeFactory.instance.nullNode()
  case JBool(b)    => JsonNodeFactory.instance.booleanNode(b)
  case JNumber(n)  => JsonNodeFactory.instance.numberNode(n.bigDecimal)
  case JString(s)  => JsonNodeFactory.instance.textNode(s)
  case JArray(vs)  => vs.foldLeft(JsonNodeFactory.instance.arrayNode())((a, v) => a.add(toNode(v)))
  case JObj(items) =>
    val node = JsonNodeFactory.instance.objectNode()
    items.foreach { case (key, item) => node.set[JsonNode](key, toNode(item)) }
    node
  }

  private def jsonFiles(resource: String): Vector[Path] = {
    val root = Paths.get(getClass.getClassLoader.getResource(resource).toURI)
    Using.resource(Files.walk(root))(
      _.iterator().asScala.filter(_.toString.endsWith(".json")).toVector.sorted
    )
  }

  private def utf8(path: Path): Option[String] =
    try Some(StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(Files.readAllBytes(path))))
        .map(_.toString)
    catch { case _: CharacterCodingException => None }

  private val corpusFiles: Vector[Path] = jsonFiles("json-test-suite")

  // Bytes that are not UTF-8 never reach a parser that takes a String
  private val corpus: Vector[Case] =
    corpusFiles.flatMap(path => utf8(path).map(Case(s"corpus/${path.getFileName}", _)))

  private val repositoryFixtures: Vector[Case] =
    for {
      suite <- Vector("conformance", "conformance-4.4")
      path <- jsonFiles(suite)
      text <- utf8(path)
    } yield Case(s"$suite/${path.getParent.getFileName}/${path.getFileName}", text)

  private val limits: Vector[Case] =
    Vector(
      "largest double" -> "1.7976931348623157e308",
      "smallest double" -> "4.9e-324",
      "more than a double can hold" -> "[1e400,-1e400,1e-400]",
      "2000 digits" -> "7" * 2000,
      "exponent that no BigDecimal has" -> "1e99999999999",
      "arrays 1001 deep" -> ("[" * 1001 + "]" * 1001),
      "arrays 1002 deep" -> ("[" * 1002 + "]" * 1002),
      "empty" -> "",
      "only spaces" -> " \n ",
    ).map { case (name, text) => Case(s"limits/$name", text) }

  private val knownDifferences: Map[String, String] =
    Using.resource(Source.fromResource("json-differences.txt")(Codec.UTF8)) { source =>
      source.getLines().filterNot(line => line.isEmpty || line.startsWith("#")).map { line =>
        line.split(" \\| ") match {
        case Array(name, how, reason) if reason.trim.nonEmpty => name -> how
        case _ => throw new IllegalArgumentException(s"Not 'case | how | reason': $line")
        }
      }.toMap
    }

  // Any UTF-16 code unit, so lone surrogates too, but often one that JSON has to escape
  private val text: Gen[String] =
    Gen.stringOf(Gen.oneOf(
      Gen.choose(0.toChar, 0x7F.toChar),
      Gen.choose(Char.MinValue, Char.MaxValue),
    ))

  private val number: Gen[BigDecimal] =
    for {
      digits <- Gen.choose(Long.MinValue, Long.MaxValue)
      scale <- Gen.choose(-400, 400)
    } yield BigDecimal(digits, scale)

  private val scalar: Gen[JsonValue] =
    Gen.oneOf(
      Gen.const(JNull),
      Gen.oneOf(true, false).map(JBool(_)),
      number.map(JNumber(_)),
      text.map(JString(_)),
    )

  private def value(depth: Int): Gen[JsonValue] =
    if (depth == 0) scalar
    else {
      val nested = Gen.lzy(value(depth - 1))
      Gen.oneOf(
        scalar,
        Gen.listOf(nested).map(items => JArray(items.toVector)),
        Gen.listOf(Gen.zip(text, nested)).map(fields => JObj(VectorMap.from(fields))),
      )
    }

  private val document: Gen[JsonValue] = Gen.resize(6, value(3))

  /** Valid JSON in which one to three characters were inserted, replaced or removed. */
  private val damaged: Gen[String] = {
    val syntax =
      Gen.oneOf("[]{}:,\"\\/ \t\n\r0123456789-+.eEtrufalsnbx\u0000\u001f\u00a0\ufeff\ud800".toSeq)
    def damage(json: String): Gen[String] =
      for {
        at <- Gen.choose(0, json.length)
        char <- syntax
        removed <- Gen.choose(0, 1)
        inserted <- Gen.oneOf("", char.toString)
      } yield json.take(at) + inserted + json.drop(at + removed)

    for {
      json <- document.map(SimpleJson.stringify)
      times <- Gen.choose(1, 3)
      result <- (1 to times).foldLeft(Gen.const(json))((gen, _) => gen.flatMap(damage))
    } yield result
  }

}
