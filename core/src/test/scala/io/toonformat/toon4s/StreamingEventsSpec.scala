package io.toonformat.toon4s

import java.io.{Reader, StringReader}
import java.nio.file.{Files, Path, Paths}

import scala.collection.immutable.VectorMap
import scala.jdk.CollectionConverters._

import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.decode.{JsonEvent, Streaming}
import io.toonformat.toon4s.error.DecodeError
import io.toonformat.toon4s.json.SimpleJson
import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop._

/**
 * Verifies incremental TOON decoding via [[Streaming.events]] and demand-driven reads in
 * [[Streaming.foreachTabular]] / [[Streaming.foreachArrays]] (#155).
 */
class StreamingEventsSpec extends ScalaCheckSuite {

  import StreamingEventsSpec._

  private def reconstruct(
      events: Iterator[DecodeResult[JsonEvent]]
  ): Either[DecodeError, JsonValue] = {
    var stack: List[Recon.Frame] = Nil
    var root: Option[JsonValue] = None
    var failure: Option[DecodeError] = None

    def attach(value: JsonValue, target: List[Recon.Frame]): List[Recon.Frame] = target match {
    case Recon.Obj(fields, Some(k)) :: rest =>
      Recon.Obj(fields.updated(k, value), None) :: rest
    case Recon.Arr(items) :: rest =>
      Recon.Arr(items :+ value) :: rest
    case Nil =>
      root = Some(value)
      Nil
    case other =>
      fail(s"Invalid reconstruction state $other for value $value")
    }

    while (failure.isEmpty && events.hasNext) {
      events.next() match {
      case Left(err) =>
        failure = Some(err)
      case Right(JsonEvent.StartObject) =>
        stack = Recon.Obj(VectorMap.empty, None) :: stack
      case Right(JsonEvent.Key(name)) =>
        stack match {
        case Recon.Obj(fields, _) :: rest =>
          stack = Recon.Obj(fields, Some(name)) :: rest
        case other =>
          fail(s"Unexpected Key($name) in state $other")
        }
      case Right(JsonEvent.EndObject) =>
        stack match {
        case Recon.Obj(fields, None) :: rest =>
          stack = attach(JObj(fields), rest)
        case other =>
          fail(s"Unexpected EndObject in state $other")
        }
      case Right(JsonEvent.StartArray) =>
        stack = Recon.Arr(Vector.empty) :: stack
      case Right(JsonEvent.EndArray) =>
        stack match {
        case Recon.Arr(items) :: rest =>
          stack = attach(JArray(items), rest)
        case other =>
          fail(s"Unexpected EndArray in state $other")
        }
      case Right(JsonEvent.Primitive(value)) =>
        stack = attach(value, stack)
      }
    }

    failure match {
    case Some(err) =>
      assert(!events.hasNext, "Event iterator should stop after yielding terminal error")
      Left(err)
    case None =>
      assertEquals(stack, Nil)
      Right(root.getOrElse(fail("Expected root value")))
    }
  }

  /** Tracks every read from a String-backed Reader without internal buffering past the line. */
  final private class CountingReader(src: String) extends Reader {

    private var pos = 0

    var readCalls = 0

    var charsRead = 0

    var sawEof = false

    override def read(cbuf: Array[Char], off: Int, len: Int): Int = {
      readCalls += 1
      if (pos >= src.length) {
        sawEof = true
        -1
      } else {
        val n = math.min(len, src.length - pos)
        src.getChars(pos, pos + n, cbuf, off)
        pos += n
        charsRead += n
        n
      }
    }

    override def read(): Int = {
      readCalls += 1
      if (pos >= src.length) {
        sawEof = true
        -1
      } else {
        val ch = src.charAt(pos)
        pos += 1
        charsRead += 1
        ch.toInt
      }
    }

    override def close(): Unit = ()

  }

  private def decodeFixtureDir(suite: String): Path =
    Paths.get(getClass.getResource(s"/$suite/decode").toURI)

  private def asObj(v: JsonValue): VectorMap[String, JsonValue] = v match {
  case JObj(fields) => fields
  case other        => fail(s"Expected JSON object, got $other")
  }

  private def asArr(v: JsonValue): Vector[JsonValue] = v match {
  case JArray(items) => items
  case other         => fail(s"Expected JSON array, got $other")
  }

  private def asStr(v: JsonValue): String = v match {
  case JString(s) => s
  case other      => fail(s"Expected JSON string, got $other")
  }

  private def asInt(v: JsonValue): Int = v match {
  case JNumber(n) => n.toInt
  case other      => fail(s"Expected JSON number, got $other")
  }

  private def asBool(v: JsonValue): Boolean = v match {
  case JBool(b) => b
  case other    => fail(s"Expected JSON boolean, got $other")
  }

  private def loadApplicableFixtures(
      suite: String,
      pending: Set[String],
  ): Vector[(String, String, DecodeOptions)] = {
    val dir = decodeFixtureDir(suite)
    val files = Files.list(dir).iterator().asScala.filter(_.toString.endsWith(
      ".json"
    )).toVector.sortBy(_.getFileName.toString)
    files.flatMap { path =>
      val fileName = path.getFileName.toString.stripSuffix(".json")
      val root = asObj(SimpleJson.parse(Files.readString(path)))
      asArr(root("tests")).flatMap { entry =>
        val tc = asObj(entry)
        val name = asStr(tc("name"))
        val fullName = s"decode/$fileName/$name"
        val input = asStr(tc("input"))
        val optsMap = tc.get("options").map(asObj).getOrElse(VectorMap.empty)
        val strict =
          if (optsMap.get("strict").forall(asBool)) Strictness.Strict else Strictness.Lenient
        val indent = optsMap.get("indentSize").orElse(optsMap.get("indent")).map(asInt).getOrElse(2)
        val expand = optsMap.get("expandPaths").map(asStr) match {
        case Some("safe") => PathExpansion.Safe
        case _            => PathExpansion.Off
        }
        val options = DecodeOptions(indent = indent, strictness = strict, expandPaths = expand)
        if (expand == PathExpansion.Safe || pending.contains(fullName)) None
        else Some((fullName, input, options))
      }
    }
  }

  private def checkFixtureSuite(suite: String): Unit = {
    val cases = loadApplicableFixtures(suite, Set.empty)
    assert(cases.nonEmpty)
    cases.foreach {
      case (name, input, options) =>
        val expected = Toon.decode(input, options)
        val actual = reconstruct(Streaming.events(new StringReader(input), options))
        (expected, actual) match {
        case (Right(expVal), Right(actVal)) =>
          assertEquals(actVal, expVal, name)
        case (Left(expErr), Left(actErr)) =>
          assertEquals(
            actErr.getClass.getName,
            expErr.getClass.getName,
            s"$name: $expErr vs $actErr",
          )
        case other =>
          fail(s"$name mismatch: expected $expected, got $actual ($other)")
        }
    }
  }

  test("event reconstruction matches Toon.decode on all applicable TOON 3.3 and 4.4 fixtures") {
    checkFixtureSuite("conformance")
    checkFixtureSuite("conformance-4.4")
  }

  private val scalarGen: Gen[JsonValue] =
    Gen.oneOf(
      Gen.const(JNull),
      Gen.oneOf(true, false).map(JBool(_)),
      Gen.chooseNum(-1000, 1000).map(n => JNumber(BigDecimal(n))),
      Gen.alphaNumStr.map(s => JString(s.take(12))),
      Gen.oneOf("true", "42", "a,b", "x:y", "[1]", "- item").map(JString(_)),
    )

  private val uniformRowGen: Gen[JArray] =
    for {
      n <- Gen.chooseNum(1, 5)
      rows <- Gen.listOfN(
        n,
        for {
          id <- Gen.chooseNum(1, 999)
          label <- Gen.alphaNumStr.map(_.take(8))
          ok <- Gen.oneOf(true, false)
        } yield JObj(
          VectorMap("id" -> JNumber(id), "label" -> JString(label), "ok" -> JBool(ok))
        ),
      )
    } yield JArray(rows.toVector)

  private def mixedValueGen(depth: Int): Gen[JsonValue] =
    if (depth <= 0) scalarGen
    else
      Gen.frequency(
        4 -> scalarGen,
        2 -> uniformRowGen,
        2 -> Gen.chooseNum(0, 4).flatMap(n =>
          Gen.listOfN(n, mixedValueGen(depth - 1)).map(xs => JArray(xs.toVector))
        ),
        3 -> Gen.chooseNum(0, 4).flatMap(n =>
          Gen.listOfN(
            n,
            for {
              k <- Gen.identifier.map(_.take(8))
              v <- mixedValueGen(depth - 1)
            } yield k -> v,
          ).map(pairs => JObj(VectorMap.from(pairs)))
        ),
      )

  property("event reconstruction matches Toon.decode across generated mixed nested documents") {
    forAll(
      mixedValueGen(3),
      Gen.oneOf(Delimiter.Comma, Delimiter.Tab, Delimiter.Pipe),
      Gen.oneOf(2, 4),
    ) { (value, delim, indent) =>
      val encOpts = EncodeOptions(delimiter = delim, indent = indent)
      val decOpts = DecodeOptions(indent = indent)
      val toon = Toon.encodeUnsafe(value, encOpts)
      assertEquals(
        reconstruct(Streaming.events(new StringReader(toon), decOpts)),
        Toon.decode(toon, decOpts),
      )
      assertEquals(Toon.decodeFrom(new StringReader(toon), decOpts), Toon.decode(toon, decOpts))
    }
  }

  test("delivers first event before EOF and stops reading when iteration pauses") {
    val rows = (1 to 200).map(i => s"  $i,user_$i,active").mkString("\n")
    val doc = s"users[200]{id,name,status}:\n$rows\ntail: done\n"
    val reader = new CountingReader(doc)
    val events = Streaming.events(reader)

    assertEquals(reader.readCalls, 0)
    assertEquals(reader.charsRead, 0)

    assertEquals(events.next(), Right(JsonEvent.StartObject))
    assertEquals(events.next(), Right(JsonEvent.Key("users")))
    assertEquals(events.next(), Right(JsonEvent.StartArray))
    assertEquals(events.next(), Right(JsonEvent.StartObject))
    assertEquals(events.next(), Right(JsonEvent.Key("id")))
    assertEquals(events.next(), Right(JsonEvent.Primitive(JNumber(1))))

    assert(!reader.sawEof, "First row events should arrive well before EOF")
    assert(
      reader.charsRead < doc.length / 4,
      s"Read too far ahead: ${reader.charsRead}/${doc.length}",
    )

    val pausedReads = reader.readCalls
    val pausedChars = reader.charsRead
    // Remaining fields of row 1 are already in-flight; no further read occurs until row 2 is
    // demanded
    assertEquals(events.next(), Right(JsonEvent.Key("name")))
    assertEquals(events.next(), Right(JsonEvent.Primitive(JString("user_1"))))
    assertEquals(events.next(), Right(JsonEvent.Key("status")))
    assertEquals(events.next(), Right(JsonEvent.Primitive(JString("active"))))
    assertEquals(events.next(), Right(JsonEvent.EndObject))
    assertEquals(reader.readCalls, pausedReads)
    assertEquals(reader.charsRead, pausedChars)

    val remaining = events.toVector
    assert(remaining.forall(_.isRight))
    assertEquals(
      remaining.takeRight(3),
      Vector(
        Right(JsonEvent.Key("tail")),
        Right(JsonEvent.Primitive(JString("done"))),
        Right(JsonEvent.EndObject),
      ),
    )
    assert(reader.sawEof)
  }

  test("foreachTabular and foreachArrays emit rows before EOF without whole-input scan") {
    val rows = (1 to 200).map(i => s"  $i,name_$i").mkString("\n")
    val doc = s"items[200]{id,name}:\n$rows\n"

    val r1 = new CountingReader(doc)
    var sawFirstBeforeEof = false
    val res1 = Streaming.foreachTabular(r1) {
      (_, _, values) =>
        if (values.head == "1") sawFirstBeforeEof = !r1.sawEof && r1.charsRead < doc.length / 4
    }
    assertEquals(res1, Right(()))
    assert(sawFirstBeforeEof, "foreachTabular should emit row 1 before reaching EOF")

    val r2 = new CountingReader(doc)
    var sawArrayRowBeforeEof = false
    val res2 = Streaming.foreachArrays(r2)(
      (_, _) => (),
      (_, _, values) =>
        if (values.head == "1") sawArrayRowBeforeEof = !r2.sawEof && r2.charsRead < doc.length / 4,
    )
    assertEquals(res2, Right(()))
    assert(sawArrayRowBeforeEof, "foreachArrays should emit row 1 before reaching EOF")
  }

  test("reports useful late errors after emitting valid prefix events") {
    val badRowWidth =
      """users[3]{id,name}:
        |  1,Ada
        |  2,Bob
        |  3""".stripMargin
    val emitted = Vector.newBuilder[DecodeResult[JsonEvent]]
    val it = Streaming.events(new StringReader(badRowWidth))
    while (it.hasNext) emitted += it.next()
    val items = emitted.result()
    assert(items.dropRight(1).forall(_.isRight))
    assert(items.contains(Right(JsonEvent.Primitive(JString("Ada")))))
    items.last match {
    case Left(err: DecodeError.Range) =>
      assertEquals(err.location.map(_.line), Some(4))
    case other =>
      fail(s"Expected late Range error at line 4, got $other")
    }
    assert(!it.hasNext)

    val trailingRoot = "[1]: a\njunk: 2"
    val trailing = reconstruct(Streaming.events(new StringReader(trailingRoot)))
    assert(trailing.left.exists(_.isInstanceOf[DecodeError.Syntax]))

    val safeRejected = Streaming.events(
      new StringReader("a.b: 1"),
      DecodeOptions(expandPaths = PathExpansion.Safe),
    ).toVector
    assertEquals(safeRejected.size, 1)
    assert(safeRejected.head.left.exists(_.isInstanceOf[DecodeError.Mapping]))
  }

  test("streams 25,000 generated rows with bounded depth and in-flight row state") {
    val totalRows = 25000
    val generatedReader = new Reader {
      private val header = s"rows[$totalRows]{id,tag}:\n"
      private var idx = 0
      private var line = header
      private var pos = 0

      override def read(cbuf: Array[Char], off: Int, len: Int): Int = {
        if (idx > totalRows && pos >= line.length) -1
        else {
          var copied = 0
          while (copied < len && (idx <= totalRows || pos < line.length)) {
            if (pos >= line.length) {
              idx += 1
              if (idx <= totalRows) {
                line = s"  $idx,tag_$idx\n"
                pos = 0
              }
            } else {
              val n = math.min(len - copied, line.length - pos)
              line.getChars(pos, pos + n, cbuf, off + copied)
              pos += n
              copied += n
            }
          }
          if (copied == 0) -1 else copied
        }
      }

      override def close(): Unit = ()
    }

    val it = Streaming.events(generatedReader)
    var seenObjects = 0
    var maxStackDepth = 0
    var depth = 0
    var maxTokenBytes = 0
    while (it.hasNext) {
      it.next() match {
      case Left(err) => fail(s"Unexpected error: $err")
      case Right(ev) =>
        ev match {
        case JsonEvent.StartObject | JsonEvent.StartArray =>
          depth += 1
          if (depth > maxStackDepth) maxStackDepth = depth
          if (ev == JsonEvent.StartObject && depth == 3) seenObjects += 1
        case JsonEvent.EndObject | JsonEvent.EndArray =>
          depth -= 1
        case JsonEvent.Key(k) =>
          if (k.length > maxTokenBytes) maxTokenBytes = k.length
        case JsonEvent.Primitive(JString(s)) =>
          if (s.length > maxTokenBytes) maxTokenBytes = s.length
        case JsonEvent.Primitive(_) => ()
        }
      }
    }
    assertEquals(depth, 0)
    assertEquals(seenObjects, totalRows)
    assertEquals(maxStackDepth, 3)
    assert(maxTokenBytes < 32, s"Unexpectedly large in-flight token length: $maxTokenBytes")
  }

  test(
    "wide flat objects detect late duplicate keys strictly and stream uncapped in lenient mode"
  ) {
    val keyCount = 2000
    val wideLines = (1 to keyCount).map(i => s"k$i: $i").mkString("\n")
    val dupInput = s"$wideLines\nk1: 9999\n"

    val strictRes = reconstruct(Streaming.events(new StringReader(dupInput), DecodeOptions()))
    strictRes match {
    case Left(err: DecodeError.Syntax) =>
      assertEquals(err.location.map(_.line), Some(keyCount + 1))
    case other =>
      fail(s"Expected strict duplicate-key Syntax error at line ${keyCount + 1}, got $other")
    }

    val lenientRes = reconstruct(
      Streaming.events(
        new StringReader(dupInput),
        DecodeOptions(strictness = Strictness.Lenient),
      )
    )
    assertEquals(
      lenientRes,
      Toon.decode(dupInput, DecodeOptions(strictness = Strictness.Lenient)),
    )
  }

  test("foreachTabular and foreachArrays return Left rather than throwing on bad line after skip") {
    val badInput = "foo: bar\n\tbad: 1\n"
    val tabRes = Streaming.foreachTabular(new StringReader(badInput))((_, _, _) => ())
    assert(tabRes.left.exists(_.isInstanceOf[DecodeError.Syntax]), tabRes.toString)

    val arrRes = Streaming.foreachArrays(new StringReader(badInput))((_, _) => (), (_, _, _) => ())
    assert(arrRes.left.exists(_.isInstanceOf[DecodeError.Syntax]), arrRes.toString)
  }

  test("String, raw Reader, and BufferedReader agree on bare carriage return and CRLF") {
    val inputs = List(
      "a: x\ry\n",
      "a: 1\r\nb: 2\r\n",
      "items[2]:\r\n  - x\ry\r\n  - ok\r\n",
    )
    inputs.foreach { input =>
      val fromString = Toon.decode(input)
      val fromRawReader = Toon.decodeFrom(new StringReader(input))
      val fromBuffered = Toon.decodeFrom(new java.io.BufferedReader(new StringReader(input)))
      val fromEventsRaw = reconstruct(Streaming.events(new StringReader(input)))
      val fromEventsBuf =
        reconstruct(Streaming.events(new java.io.BufferedReader(new StringReader(input))))
      assertEquals(fromRawReader, fromString)
      assertEquals(fromBuffered, fromString)
      assertEquals(fromEventsRaw, fromString)
      assertEquals(fromEventsBuf, fromString)
    }
  }

  test("Streaming.events skips comments while preserving physical line numbers and row counts") {
    val commentedTable =
      """# header comment
        |users[2]{id,name}:
        |  # row 1 comment
        |  1,Ada
        |  # row 2 comment
        |  2,Bob""".stripMargin
    val expected = Toon.decode(commentedTable)
    assertEquals(reconstruct(Streaming.events(new StringReader(commentedTable))), expected)
    assertEquals(
      expected,
      Right(
        JObj(
          VectorMap(
            "users" -> JArray(
              Vector(
                JObj(VectorMap("id" -> JNumber(1), "name" -> JString("Ada"))),
                JObj(VectorMap("id" -> JNumber(2), "name" -> JString("Bob"))),
              )
            )
          )
        )
      ),
    )

    val errAfterComment = "a: 1\n# skipped line 2\n  bad: 3"
    val err = reconstruct(Streaming.events(new StringReader(errAfterComment)))
    err match {
    case Left(e: DecodeError.Syntax) =>
      assertEquals(e.location.map(_.line), Some(3))
    case other =>
      fail(s"Expected Syntax error at physical line 3, got $other")
    }
  }

}

private[toon4s] object StreamingEventsSpec {

  object Recon {

    sealed trait Frame

    final case class Obj(fields: VectorMap[String, JsonValue], key: Option[String]) extends Frame

    final case class Arr(items: Vector[JsonValue]) extends Frame

  }

}
