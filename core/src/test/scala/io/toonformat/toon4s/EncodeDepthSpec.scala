package io.toonformat.toon4s

import java.io.StringWriter

import scala.collection.immutable.VectorMap
import scala.collection.mutable

import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.error.EncodeError
import io.toonformat.toon4s.json.{JsonParseException, SimpleJson}
import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop.forAll

final case class DepthNode(next: Option[DepthNode])

final case class DepthCell(var content: Any)

/** `EncodeOptions.maxDepth`: a value that is too deep, or that contains itself, is an error. */
class EncodeDepthSpec extends ScalaCheckSuite {

  private def limited(maxDepth: Int): EncodeOptions = EncodeOptions(maxDepth = Some(maxDepth))

  private def tooDeep(maxDepth: Int): EncodeResult[Nothing] =
    Left(EncodeError.Normalization(s"Exceeded maximum nesting depth of $maxDepth"))

  /** `levels` objects or arrays inside each other. */
  private def nest[A](levels: Int, innermost: A)(wrap: A => A): A =
    (1 to levels).foldLeft(innermost)((value, _) => wrap(value))

  // One way to put a value into another for each branch of the normalizer
  private val wrappers: List[(String, Any => Any)] = List(
    "List" -> (value => List(value)),
    "Set" -> (value => Set(value)),
    "Array" -> (value => Array(value)),
    "Map" -> (value => Map("k" -> value)),
    "Some in a Map" -> (value => Map("k" -> Some(value))),
    "case class" -> (value => Tuple1(value)),
    "java.util.List" -> (value => java.util.Collections.singletonList(value)),
    "java.util.Map" -> (value => java.util.Collections.singletonMap("k", value)),
    "java.util.Optional in a List" -> (value => List(java.util.Optional.of(value))),
  )

  private val oneJson: JsonValue = JNumber(1)

  private def jsonArrays(levels: Int): JsonValue =
    nest(levels, oneJson)(value => JArray(Vector(value)))

  private def jsonObjects(levels: Int): JsonValue =
    nest(levels, oneJson)(value => JObj(VectorMap("k" -> value)))

  /** The stack that a thread gets by default on most platforms, whatever the test runner uses. */
  private def onDefaultStack[A](body: => A): A = onStack(1024 * 1024)(body)

  private def onStack[A](bytes: Long)(body: => A): A = {
    var result: Either[Throwable, A] = Left(new IllegalStateException("not run"))
    val thread = new Thread(
      null,
      () =>
        result =
          try Right(body)
          catch { case error: Throwable => Left(error) },
      "encode-depth",
      bytes,
    )
    thread.start()
    thread.join()
    result.fold(error => fail(s"failed with $error"), identity)
  }

  wrappers.foreach {
    case (name, wrap) =>
      test(s"$name: the root is at depth 0, so a limit of 3 is four levels") {
        assert(Toon.encode(nest[Any](4, 1)(wrap), limited(3)).isRight)
        assertEquals(Toon.encode(nest[Any](5, 1)(wrap), limited(3)), tooDeep(3))
      }

      test(s"$name: the default limit fits the default stack") {
        assert(onDefaultStack(Toon.encode(nest[Any](1001, 1)(wrap))).isRight)
        assertEquals(onDefaultStack(Toon.encode(nest[Any](1002, 1)(wrap))), tooDeep(1000))
      }
  }

  test("a JsonValue has the same limit, alone, in another value and from a typed encoder") {
    implicit val raw: codec.Encoder[JsonValue] = value => value
    List[Int => JsonValue](jsonArrays, jsonObjects).foreach {
      json =>
        assert(Toon.encode(json(4), limited(3)).isRight)
        assertEquals(Toon.encode(json(5), limited(3)), tooDeep(3))
        assertEquals(Toon.encode(Map("a" -> json(5)), limited(3)), tooDeep(3))
        assertEquals(ToonTyped.encode(json(5), limited(3)), tooDeep(3))
        assert(onDefaultStack(Toon.encode(json(1001))).isRight)
        assertEquals(onDefaultStack(Toon.encode(json(1002))), tooDeep(1000))
    }
  }

  test("a recursive case class has the limit too") {
    val nodes = nest(5, DepthNode(None))(node => DepthNode(Some(node)))
    assert(Toon.encode(nodes, limited(5)).isRight)
    assertEquals(Toon.encode(nodes, limited(4)), tooDeep(4))
  }

  test("a value that contains itself is an error") {
    val map = mutable.Map[String, Any]("x" -> 1)
    map("self") = map
    val buffer = mutable.ListBuffer[Any](1)
    buffer += Map("items" -> buffer)
    val javaMap = new java.util.HashMap[String, Any]
    javaMap.put("self", java.util.Arrays.asList(1, javaMap))
    val javaList = new java.util.ArrayList[Any]
    javaList.add(javaList)
    val cell = DepthCell(1)
    cell.content = cell
    List[Any](map, buffer, javaMap, javaList, cell).foreach {
      value => assertEquals(onDefaultStack(Toon.encode(value)), tooDeep(1000))
    }
  }

  test("encodeTo has the limit too") {
    val out = new StringWriter
    assertEquals(Toon.encodeTo(nest[Any](5, 1)(List(_)), out, limited(3)), tooDeep(3))
    assertEquals(Toon.encodeTo(jsonObjects(5), out, limited(3)), tooDeep(3))
    assertEquals(Toon.encodeTo(jsonObjects(4), out, limited(3)), Right(()))
  }

  test("a replacer can't get around the limit") {
    val wraps = List[JsonValue => JsonValue](
      value => JArray(Vector(value)),
      value => JObj(VectorMap("k" -> value)),
    )
    wraps.foreach { wrap =>
      val replacer: EncodeReplacer = (_, value, _) => Some(EncodeReplacement.Json(wrap(value)))
      val options = EncodeOptions(replacer = Some(replacer))
      assertEquals(onDefaultStack(Toon.encode(1, options)), tooDeep(1000))
    }
  }

  test("None is no limit") {
    val options = EncodeOptions(maxDepth = None)
    List[Any](nest[Any](3000, 1)(List(_)), jsonObjects(3000)).foreach {
      value => assert(onStack(64L * 1024 * 1024)(Toon.encode(value, options)).isRight)
    }
  }

  test("maxDepth must be positive, and the copy methods keep it") {
    intercept[IllegalArgumentException](limited(0))
    assertEquals(limited(7).copy(indent = 4).maxDepth, Some(7))
    assertEquals(limited(7).copy(4, Delimiter.Tab, KeyFolding.Off, 2).maxDepth, Some(7))
    assertEquals(EncodeOptions().maxDepth, DecodeOptions().maxDepth)
  }

  private val nested: Gen[Any] = {
    val leaf = Gen.oneOf[Any](1, "a b", true)
    def value(levels: Int): Gen[Any] =
      if (levels == 0) leaf
      else
        Gen.oneOf(
          leaf,
          Gen.listOfN(2, value(levels - 1)),
          value(levels - 1).map(List(_)),
          value(levels - 1).map(inner => VectorMap("a" -> inner, "b" -> 1)),
          value(levels - 1).map(inner => VectorMap("b" -> 1, "a" -> inner)),
        )
    Gen.choose(0, 7).flatMap(value)
  }

  property("what can be encoded can be decoded with the same limit") {
    forAll(nested, Gen.choose(1, 6)) {
      (value, limit) =>
        Toon.encode(value, limited(limit)).toOption.foreach {
          toon =>
            val decoded = Toon.decode(toon, DecodeOptions(maxDepth = Some(limit)))
            assert(decoded.isRight, s"limit $limit, $decoded for:\n$toon")
        }
    }
  }

  test("JSON text has the limit too") {
    List("[" -> "]", "{\"k\":" -> "}").foreach {
      case (open, close) =>
        def text(levels: Int): String = open * levels + "1" + close * levels
        assertEquals(SimpleJson.parse(text(4), Some(3)), SimpleJson.parse(text(4)))
        val error = intercept[JsonParseException](SimpleJson.parse(text(5), Some(3)))
        assertEquals(
          error.message,
          s"Exceeded maximum nesting depth of 3 at position ${4 * open.length}",
        )

        assert(onDefaultStack(JToon4s.encodeJson(text(1001))).isSuccess)
        assertEquals(
          onDefaultStack(JToon4s.encodeJson(text(100000))),
          ToonResult.failure[EncodeError, String](
            EncodeError.Normalization(
              s"Invalid JSON input: Exceeded maximum nesting depth of 1000 at position ${1001 * open.length}"
            )
          ),
        )
        val unlimited = EncodeOptions(maxDepth = None)
        assert(onStack(64L * 1024 * 1024)(JToon4s.encodeJson(text(3000), unlimited)).isSuccess)
    }
  }

}
