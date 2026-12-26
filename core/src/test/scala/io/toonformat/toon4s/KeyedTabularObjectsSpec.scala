package io.toonformat.toon4s

import java.io.{StringReader, StringWriter}
import java.nio.charset.StandardCharsets

import scala.collection.immutable.VectorMap

import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.decode.{ImmutableDecoders, Streaming}
import io.toonformat.toon4s.error.DecodeError
import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop._

class KeyedTabularObjectsSpec extends ScalaCheckSuite {

  private val strictOpts = DecodeOptions(strictness = Strictness.Strict)

  private val lenientOpts = DecodeOptions(strictness = Strictness.Lenient)

  private def expectedLf(fixture: String): String = fixture.replace("\r\n", "\n")

  private def decodeOk(input: String, opts: DecodeOptions = strictOpts): JsonValue =
    Toon.decode(input, opts) match {
    case Right(value) => value
    case Left(err)    => fail(s"Expected decode to succeed, got $err for:\n$input")
    }

  private def assertDecodeFails(input: String, opts: DecodeOptions = strictOpts): DecodeError =
    Toon.decode(input, opts) match {
    case Left(err)   => err
    case Right(val0) => fail(s"Expected decode failure, got $val0 for:\n$input")
    }

  property("ordered maps of uniform objects round-trip deterministically across delimiters") {
    val genDelim = Gen.oneOf(Delimiter.Comma, Delimiter.Tab, Delimiter.Pipe)
    val genKey = Gen.oneOf("alpha", "beta", "42", "my key", "a:b", "user.id", "k[2]", "a,b")
    val genPrim: Gen[JsonValue] = Gen.oneOf(
      Gen.alphaNumStr.map(s => JString(if (s.isEmpty) "v" else s)),
      Gen.choose(-1000, 1000).map(n => JNumber(BigDecimal(n))),
      Gen.oneOf(true, false).map(JBool.apply),
      Gen.const(JNull),
    )

    val genCase = for {
      delim <- genDelim
      entryCount <- Gen.choose(2, 5)
      keys <-
        Gen.containerOfN[Vector, String](entryCount * 2, genKey).map(_.distinct.take(entryCount))
      if keys.size >= 2
      entries <- Gen.sequence[Vector[(String, JObj)], (String, JObj)](
        keys.map { entryKey =>
          for {
            age <- genPrim
            city <- genPrim
            note <- Gen.oneOf("plain", "has,comma", "has|pipe", "ok")
            metaLat <- genPrim
            pairs = Vector(
              "age" -> age,
              "city" -> city,
              "note" -> JString(note),
              "geo" -> JObj(VectorMap("lat" -> metaLat)),
            )
            ordered =
              if (entryKey.hashCode % 2 == 0) pairs else pairs.reverse
          } yield entryKey -> JObj(VectorMap.from(ordered))
        }
      )
    } yield (delim, VectorMap.from(entries))

    forAll(genCase) {
      case (delim, mapEntries) =>
        val doc = JObj(VectorMap("users" -> JObj(mapEntries)))
        val encOpts = EncodeOptions(delimiter = delim)

        val encoded1 = Toon.encode(doc, encOpts).fold(e => fail(e.message), identity)
        val encoded2 = {
          val sw = new StringWriter()
          Toon.encodeTo(doc, sw, encOpts).fold(e => fail(e.message), _ => sw.toString)
        }

        assertEquals(
          encoded1.getBytes(StandardCharsets.UTF_8).toSeq,
          encoded2.getBytes(StandardCharsets.UTF_8).toSeq,
        )
        assert(encoded1.startsWith(s"users[${mapEntries.size}:"))

        val firstEntry = mapEntries.head._2.value
        val outerOrder = firstEntry.keys.toVector
        val normalizedEntries = mapEntries.map {
          case (ek, JObj(fields)) =>
            val ordered = outerOrder.map { k =>
              firstEntry(k) match {
              case JObj(sub0) =>
                val subM = fields(k).asInstanceOf[JObj].value
                k -> JObj(VectorMap.from(sub0.keys.toVector.map(sk => sk -> subM(sk))))
              case _ => k -> fields(k)
              }
            }
            ek -> JObj(VectorMap.from(ordered))
        }
        val expectedDoc = JObj(VectorMap("users" -> JObj(normalizedEntries)))

        val decoded = decodeOk(encoded1)
        assertEquals(decoded, expectedDoc)
        // Entry encounter order must match exactly
        assertEquals(
          decoded.asInstanceOf[JObj].value("users").asInstanceOf[JObj].value.keys.toVector,
          mapEntries.keys.toVector,
        )
        assertEquals(
          Toon.decodeFrom(new StringReader(encoded1), strictOpts),
          Right(expectedDoc),
        )
        assertEquals(ImmutableDecoders.decode(encoded1, strictOpts), expectedDoc)
        true
    }
  }

  test("decodes and encodes root, nested, and list-item first-field keyed tabular objects") {
    val rootInput =
      """[2:]{age,city}:
        |  alice: 30,Berlin
        |  bob: 25,Oslo""".stripMargin
    val rootExpected = JObj(
      VectorMap(
        "alice" -> JObj(VectorMap("age" -> JNumber(30), "city" -> JString("Berlin"))),
        "bob" -> JObj(VectorMap("age" -> JNumber(25), "city" -> JString("Oslo"))),
      )
    )
    assertEquals(decodeOk(rootInput), rootExpected)
    assertEquals(ImmutableDecoders.decode(rootInput, strictOpts), rootExpected)
    assertEquals(Toon.encode(rootExpected).toOption.get, expectedLf(rootInput))

    val nestedInput =
      """env:
        |  servers[2:]{host,port}:
        |    alpha: a.example.com,8080
        |    beta: b.example.com,9090""".stripMargin
    val nestedExpected = JObj(
      VectorMap(
        "env" -> JObj(
          VectorMap(
            "servers" -> JObj(
              VectorMap(
                "alpha" -> JObj(
                  VectorMap("host" -> JString("a.example.com"), "port" -> JNumber(8080))
                ),
                "beta" -> JObj(
                  VectorMap("host" -> JString("b.example.com"), "port" -> JNumber(9090))
                ),
              )
            )
          )
        )
      )
    )
    assertEquals(decodeOk(nestedInput), nestedExpected)
    assertEquals(ImmutableDecoders.decode(nestedInput, strictOpts), nestedExpected)
    assertEquals(Toon.encode(nestedExpected).toOption.get, expectedLf(nestedInput))

    val listItemInput =
      """items[2]:
        |  - config[2:]{x}:
        |      a: 1
        |      b: 2
        |    status: ok
        |  - status: down""".stripMargin
    val listItemExpected = JObj(
      VectorMap(
        "items" -> JArray(
          Vector(
            JObj(
              VectorMap(
                "config" -> JObj(
                  VectorMap(
                    "a" -> JObj(VectorMap("x" -> JNumber(1))),
                    "b" -> JObj(VectorMap("x" -> JNumber(2))),
                  )
                ),
                "status" -> JString("ok"),
              )
            ),
            JObj(VectorMap("status" -> JString("down"))),
          )
        )
      )
    )
    assertEquals(decodeOk(listItemInput), listItemExpected)
    assertEquals(ImmutableDecoders.decode(listItemInput, strictOpts), listItemExpected)
    assertEquals(Toon.encode(listItemExpected).toOption.get, expectedLf(listItemInput))
  }

  test("keeps entry keys literal including under PathExpansion.Safe and KeyFolding.Safe") {
    val input =
      """m[3:]{v}:
        |  a.b: 1
        |  c,d: 2
        |  k[2]: 3""".stripMargin
    val expected = JObj(
      VectorMap(
        "m" -> JObj(
          VectorMap(
            "a.b" -> JObj(VectorMap("v" -> JNumber(1))),
            "c,d" -> JObj(VectorMap("v" -> JNumber(2))),
            "k[2]" -> JObj(VectorMap("v" -> JNumber(3))),
          )
        )
      )
    )
    val safeOpts = DecodeOptions(expandPaths = PathExpansion.Safe)
    assertEquals(decodeOk(input, safeOpts), expected)
    assertEquals(Toon.decodeFrom(new StringReader(input), safeOpts), Right(expected))

    // KeyFolding.Safe must not collapse a keyed-tabular-eligible object into folded dotted chains
    val foldingDoc = JObj(
      VectorMap(
        "env" -> JObj(
          VectorMap(
            "dev" -> JObj(VectorMap("host" -> JString("d.local"))),
            "prod" -> JObj(VectorMap("host" -> JString("p.local"))),
          )
        )
      )
    )
    val foldedOut =
      Toon.encode(foldingDoc, EncodeOptions(keyFolding = KeyFolding.Safe)).toOption.get
    assertEquals(foldedOut, "env[2:]{host}:\n  dev: d.local\n  prod: p.local")
  }

  test("handles duplicate entry keys strictly vs lenient LWW") {
    val dupInput =
      """m[3:]{v}:
        |  a: 1
        |  b: 2
        |  a: 3""".stripMargin

    val strictErr = assertDecodeFails(dupInput, strictOpts)
    assert(strictErr.isInstanceOf[DecodeError.Syntax])
    val _ = intercept[DecodeError.Syntax](ImmutableDecoders.decode(dupInput, strictOpts))

    val lenientDecoded = decodeOk(
      """m[3:]{v}:
        |  a: 1
        |  b: 2
        |  a: 3""".stripMargin,
      lenientOpts,
    )
    val expectedLenient = JObj(
      VectorMap(
        "m" -> JObj(
          VectorMap(
            "a" -> JObj(VectorMap("v" -> JNumber(3))),
            "b" -> JObj(VectorMap("v" -> JNumber(2))),
          )
        )
      )
    )
    assertEquals(lenientDecoded, expectedLenient)
    assertEquals(
      lenientDecoded.asInstanceOf[JObj].value("m").asInstanceOf[JObj].value.keys.toVector,
      Vector("a", "b"),
    )
    assertEquals(
      ImmutableDecoders.decode(dupInput, lenientOpts),
      expectedLenient,
    )
  }

  test("rejects wrong widths without allocating from huge declared counts") {
    val hugeWrongWidth =
      """m[999999999:]{a,b}:
        |  k: 1""".stripMargin
    val hugeEmptyCells =
      """m[999999999:]{a}:
        |  k:""".stripMargin

    List(hugeWrongWidth, hugeEmptyCells).foreach { bad =>
      assert(assertDecodeFails(bad, strictOpts).isInstanceOf[DecodeError.Range])
      assert(assertDecodeFails(bad, lenientOpts).isInstanceOf[DecodeError.Range])
      val _ = intercept[DecodeError.Range](ImmutableDecoders.decode(bad, lenientOpts))
    }

    val boundedLenient = DecodeOptions(strictness = Strictness.Lenient, maxArrayLength = Some(1))
    val twoRows =
      """m[1:]{v}:
        |  a: 1
        |  b: 2""".stripMargin
    assert(assertDecodeFails(twoRows, boundedLenient).isInstanceOf[DecodeError.Range])
    val _ = intercept[DecodeError.Range](ImmutableDecoders.decode(twoRows, boundedLenient))
  }

  test("rejects invalid keyed headers and non-colon entry lines") {
    val badInputs = List(
      "m[2:]:\n  a: 1\n  b: 2",
      "m[2:]{v}",
      "m[2|:] {v}:\n  a: 1",
      "m[2 :] {v}:\n  a: 1",
      "m[2:,]{v}:\n  a: 1",
      "m[1:]{v}: inline",
      "m[1:]{v}:\n  no_colon",
      "items[1]:\n  - [1:]{v}:\n      a: 1",
    )

    badInputs.foreach(bad => assertDecodeFails(bad, strictOpts))

    val lenientRejected = List(
      "users[1|:]{age}:\n  alice: 30",
      "m[2:,]{v}:\n  a: 1",
      "users[1:]extra{age}:\n  alice: 30",
    )
    lenientRejected.foreach { bad =>
      assert(assertDecodeFails(bad, strictOpts).isInstanceOf[DecodeError.InvalidHeader])
      assert(assertDecodeFails(bad, lenientOpts).isInstanceOf[DecodeError.InvalidHeader])
    }

    // Streaming helpers skip valid keyed tabular objects rather than misreading them as tabular
    // arrays
    val mixed =
      """servers[2:]{host,port}:
        |  alpha: a,8080
        |  beta: b,9090
        |users[1]{id,name}:
        |  1,Ada""".stripMargin
    val seen = scala.collection.mutable.ArrayBuffer.empty[(Option[String], Vector[String])]
    val res = Streaming.foreachTabular(new StringReader(mixed)) {
      (k, _, values) => seen += ((k, values))
    }
    assertEquals(res, Right(()))
    assertEquals(seen.toList, List((Some("users"), Vector("1", "Ada"))))
  }

  test("preserves unquoted tab in entry key and rejects trailing tab after quoted key") {
    val unquotedTab = "users[1:]{age}:\n  alice\t: 30"
    val expectedTab = JObj(
      VectorMap("users" -> JObj(VectorMap("alice\t" -> JObj(VectorMap("age" -> JNumber(30))))))
    )
    assertEquals(decodeOk(unquotedTab, strictOpts), expectedTab)
    assertEquals(ImmutableDecoders.decode(unquotedTab, strictOpts), expectedTab)

    val quotedTrailingTab = "users[1:]{age}:\n  \"alice\"\t: 30"
    assert(assertDecodeFails(quotedTrailingTab, strictOpts).isInstanceOf[DecodeError.Syntax])
    val _ = intercept[DecodeError.Syntax](ImmutableDecoders.decode(quotedTrailingTab, strictOpts))
  }

  test("immutable decoder enforces declared row depth strictly and recovers in lenient mode") {
    val overIndented = "users[1:]{age}:\n    alice: 30"
    val _ = intercept[DecodeError.Syntax](ImmutableDecoders.decode(overIndented, strictOpts))
    assertEquals(
      ImmutableDecoders.decode(overIndented, lenientOpts),
      JObj(VectorMap("users" -> JObj(VectorMap("alice" -> JObj(VectorMap("age" -> JNumber(30))))))),
    )
  }

  test("streaming skips keyed entry rows containing brackets before subsequent tables") {
    val mixed =
      """m[2:]{v}:
        |  k[x]: 3
        |  k[1]: 4
        |users[1]{id,name}:
        |  1,Ada""".stripMargin
    val decoded = decodeOk(mixed, strictOpts)
    assertEquals(
      decoded.asInstanceOf[JObj].value("m").asInstanceOf[JObj].value.keys.toVector,
      Vector("k[x]", "k[1]"),
    )

    val tabularSeen = scala.collection.mutable.ArrayBuffer.empty[(Option[String], Vector[String])]
    assertEquals(
      Streaming.foreachTabular(new StringReader(mixed))((k, _, v) => tabularSeen += ((k, v))),
      Right(()),
    )
    assertEquals(tabularSeen.toList, List((Some("users"), Vector("1", "Ada"))))

    val arrayHeaders = scala.collection.mutable.ArrayBuffer.empty[Option[String]]
    val arrayRows = scala.collection.mutable.ArrayBuffer.empty[Vector[String]]
    assertEquals(
      Streaming.foreachArrays(new StringReader(mixed))(
        (_, h) => arrayHeaders += h.key,
        (_, _, v) => arrayRows += v,
      ),
      Right(()),
    )
    assertEquals(arrayHeaders.toList, List(Some("users")))
    assertEquals(arrayRows.toList, List(Vector("1", "Ada")))
  }

  test("rejects trailing tab after root keyed or keyless tabular header") {
    List("[1:]{age}:\t\n  alice: 30", "[1]{age}:\t\n  30").foreach { bad =>
      List(strictOpts, lenientOpts).foreach { opts =>
        assert(assertDecodeFails(bad, opts).isInstanceOf[DecodeError.InvalidHeader])
        val _ = intercept[DecodeError.InvalidHeader](ImmutableDecoders.decode(bad, opts))
      }
    }
  }

  test("rejects trailing content after root keyless and keyed tables in both decoders") {
    val keylessTrailing =
      """[1]{age}:
        |  30
        |extra: 1""".stripMargin
    val keyedTrailing =
      """[1:]{age}:
        |  alice: 30
        |extra: 1""".stripMargin

    List(keylessTrailing, keyedTrailing).foreach { bad =>
      List(strictOpts, lenientOpts).foreach { opts =>
        assert(assertDecodeFails(bad, opts).isInstanceOf[DecodeError.Syntax])
        val _ = intercept[DecodeError.Syntax](ImmutableDecoders.decode(bad, opts))
      }
    }
  }

}
