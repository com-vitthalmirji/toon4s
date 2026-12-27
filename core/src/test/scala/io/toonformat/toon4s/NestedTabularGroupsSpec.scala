package io.toonformat.toon4s

import java.io.StringWriter
import java.nio.charset.StandardCharsets

import scala.annotation.{nowarn, tailrec}
import scala.collection.immutable.VectorMap

import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.decode.ImmutableDecoders
import io.toonformat.toon4s.error.DecodeError
import munit.ScalaCheckSuite
import org.scalacheck.Gen
import org.scalacheck.Prop._

class NestedTabularGroupsSpec extends ScalaCheckSuite {

  private val strictOpts = DecodeOptions(strictness = Strictness.Strict)

  private val lenientOpts = DecodeOptions(strictness = Strictness.Lenient)

  // Still tested while it is there; it goes in 1.0.0 (#216)
  @nowarn("cat=deprecation")
  private def decodeImmutable(input: String, options: DecodeOptions): JsonValue =
    ImmutableDecoders.decode(input, options)

  private def expectedLf(fixture: String): String = fixture.replace("\r\n", "\n")

  private def decodeOk(input: String, opts: DecodeOptions = strictOpts): JsonValue = {
    Toon.decode(input, opts) match {
    case Right(value) => value
    case Left(err)    => fail(s"Expected decode to succeed, got $err for:\n$input")
    }
  }

  private def assertDecodeFails(input: String, opts: DecodeOptions = strictOpts): DecodeError = {
    Toon.decode(input, opts) match {
    case Left(err)   => err
    case Right(val0) => fail(s"Expected decode failure, got $val0 for:\n$input")
    }
  }

  property("uniform nested objects round-trip deterministically across delimiters") {
    val schemaGen: Gen[(Delimiter, Vector[(String, Vector[String])])] = for {
      delim <- Gen.oneOf(Delimiter.Comma, Delimiter.Tab, Delimiter.Pipe)
      groupCount <- Gen.choose(1, 4)
      groups <- Gen.listOfN(
        groupCount,
        for {
          outer <- Gen.oneOf("meta", "address", "a.b", "x-y", "profile")
          subCount <- Gen.choose(1, 3)
          subs <- Gen.listOfN(
            subCount,
            Gen.oneOf("city", "zip", "id", "tag", "code", "note"),
          )
        } yield (outer, subs.distinct.toVector),
      )
    } yield {
      // Ensure distinct outer group names
      val unique = groups.foldLeft((Vector.empty[(String, Vector[String])], Set.empty[String])) {
        case ((acc, seen), (name, subs)) =>
          val finalName = if (seen.contains(name)) s"${name}_${acc.size}" else name
          (acc :+ (finalName, subs), seen + finalName)
      }
      (delim, unique._1)
    }

    val testCaseGen: Gen[(Delimiter, Vector[JsonValue], Boolean)] = for {
      (delim, groups) <- schemaGen
      rowCount <- Gen.choose(1, 5)
      reorder <- Gen.oneOf(true, false)
      primGen = Gen.oneOf(
        Gen.alphaNumStr.map(s => JString(if (s.isEmpty) "v" else s)),
        Gen.choose(-1000, 1000).map(n => JNumber(BigDecimal(n))),
        Gen.oneOf(true, false).map(JBool.apply),
        Gen.const(JNull),
      )
      rows <- Gen.listOfN(
        rowCount,
        for {
          idVal <- primGen
          subMaps <- Gen.sequence[Vector[(String, JsonValue)], (String, JsonValue)](
            groups.map {
              case (gName, subKeys) =>
                Gen
                  .sequence[Vector[(String, JsonValue)], (String, JsonValue)](
                    subKeys.map(sk => primGen.map(v => (sk, v)))
                  )
                  .map { pairs =>
                    val ordered = if (reorder) scala.util.Random.shuffle(pairs) else pairs
                    gName -> JObj(VectorMap.from(ordered))
                  }
            }
          )
        } yield {
          val base = Vector("id" -> idVal) ++ subMaps
          val topOrdered = if (reorder) scala.util.Random.shuffle(base) else base
          JObj(VectorMap.from(topOrdered))
        },
      )
    } yield (delim, rows.toVector, reorder)

    forAll(testCaseGen) {
      case (delim, rows, _) =>
        // Move "id" / first-row key order deterministically via JObj wrapper
        val doc = JObj(VectorMap("items" -> JArray(rows)))
        val encOpts = EncodeOptions(delimiter = delim)
        val encoded1 = Toon.encode(doc, encOpts).fold(e => fail(e.message), identity)
        val encoded2 = {
          val sw = new StringWriter()
          Toon.encodeTo(doc, sw, encOpts).fold(e => fail(e.message), _ => sw.toString)
        }

        // Deterministic bytes between String and Writer encoders
        assertEquals(
          encoded1.getBytes(StandardCharsets.UTF_8).toSeq,
          encoded2.getBytes(StandardCharsets.UTF_8).toSeq,
        )
        // Must use tabular form (not list-item "- ")
        assert(!encoded1.contains("\n  - "), s"Expected tabular form, got:\n$encoded1")

        // Round-trip matches row-0 canonical key order
        val expectedNormalized = {
          val firstRow = rows.head.asInstanceOf[JObj].value
          val outerKeys = firstRow.keys.toVector
          val normalizedRows = rows.map { r =>
            val rm = r.asInstanceOf[JObj].value
            val pairs = outerKeys.map { k =>
              firstRow(k) match {
              case JObj(sub0) =>
                val subKeys = sub0.keys.toVector
                val subM = rm(k).asInstanceOf[JObj].value
                k -> JObj(VectorMap.from(subKeys.map(sk => sk -> subM(sk))))
              case _ => k -> rm(k)
              }
            }
            JObj(VectorMap.from(pairs))
          }
          JObj(VectorMap("items" -> JArray(normalizedRows)))
        }

        val decoded = decodeOk(encoded1)
        assertEquals(decoded, expectedNormalized)
        val immutableDecoded = decodeImmutable(encoded1, strictOpts)
        assertEquals(immutableDecoded, expectedNormalized)
        true
    }
  }

  test("decodes nested field group across all three delimiters") {
    val cases = List(
      (
        Delimiter.Comma,
        """users[2]{name,address{city,zip}}:
          |  Ada,NYC,10001
          |  Bob,LA,90001""".stripMargin,
      ),
      (
        Delimiter.Tab,
        "users[2\t]{name\taddress{city\tzip}}:\n  Ada\tNYC\t10001\n  Bob\tLA\t90001",
      ),
      (
        Delimiter.Pipe,
        """users[2|]{name|address{city|zip}}:
          |  Ada|NYC|10001
          |  Bob|LA|90001""".stripMargin,
      ),
    )

    val expected = JObj(
      VectorMap(
        "users" -> JArray(
          Vector(
            JObj(
              VectorMap(
                "name" -> JString("Ada"),
                "address" -> JObj(VectorMap("city" -> JString("NYC"), "zip" -> JNumber(10001))),
              )
            ),
            JObj(
              VectorMap(
                "name" -> JString("Bob"),
                "address" -> JObj(VectorMap("city" -> JString("LA"), "zip" -> JNumber(90001))),
              )
            ),
          )
        )
      )
    )

    cases.foreach {
      case (delim, toon) =>
        assertEquals(decodeOk(toon), expected)
        assertEquals(decodeImmutable(toon, strictOpts), expected)
        val reencoded = Toon.encode(expected, EncodeOptions(delimiter = delim)).toOption.get
        assertEquals(reencoded, expectedLf(toon))
        val writer = new StringWriter()
        assert(Toon.encodeTo(expected, writer, EncodeOptions(delimiter = delim)).isRight)
        assertEquals(writer.toString, expectedLf(toon))
    }
  }

  test("supports root tabular array and list-item tabular array with nested field groups") {
    val rootInput =
      """[2]{id,address{city}}:
        |  1,Berlin
        |  2,Tokyo""".stripMargin
    val rootExpected = JArray(
      Vector(
        JObj(VectorMap(
          "id" -> JNumber(1),
          "address" -> JObj(VectorMap("city" -> JString("Berlin"))),
        )),
        JObj(VectorMap(
          "id" -> JNumber(2),
          "address" -> JObj(VectorMap("city" -> JString("Tokyo"))),
        )),
      )
    )
    assertEquals(decodeOk(rootInput), rootExpected)
    assertEquals(Toon.encode(rootExpected).toOption.get, expectedLf(rootInput))

    val listItemInput =
      """orders[1]:
        |  - users[1]{name,address{city}}:
        |      Ada,Paris
        |    status: shipped""".stripMargin
    val listItemExpected = JObj(
      VectorMap(
        "orders" -> JArray(
          Vector(
            JObj(
              VectorMap(
                "users" -> JArray(
                  Vector(
                    JObj(
                      VectorMap(
                        "name" -> JString("Ada"),
                        "address" -> JObj(VectorMap("city" -> JString("Paris"))),
                      )
                    )
                  )
                ),
                "status" -> JString("shipped"),
              )
            )
          )
        )
      )
    )
    assertEquals(decodeOk(listItemInput), listItemExpected)
    assertEquals(Toon.encode(listItemExpected).toOption.get, expectedLf(listItemInput))
  }

  test("allows repeated field names across different nesting levels") {
    val toon =
      """transfers[2]{id,sender{id,city},receiver{id,city}}:
        |  t1,s1,NYC,r1,LA
        |  t2,s2,SFO,r2,SEA""".stripMargin

    val expected = JObj(
      VectorMap(
        "transfers" -> JArray(
          Vector(
            JObj(
              VectorMap(
                "id" -> JString("t1"),
                "sender" -> JObj(VectorMap("id" -> JString("s1"), "city" -> JString("NYC"))),
                "receiver" -> JObj(VectorMap("id" -> JString("r1"), "city" -> JString("LA"))),
              )
            ),
            JObj(
              VectorMap(
                "id" -> JString("t2"),
                "sender" -> JObj(VectorMap("id" -> JString("s2"), "city" -> JString("SFO"))),
                "receiver" -> JObj(VectorMap("id" -> JString("r2"), "city" -> JString("SEA"))),
              )
            ),
          )
        )
      )
    )

    assertEquals(decodeOk(toon), expected)
    assertEquals(Toon.encode(expected).toOption.get, expectedLf(toon))
  }

  test("supports quoted field and group names including braces, delimiters, and path expansion") {
    val toon =
      """items[1]{"full name","a{b}"{"c,d","e\"f",geo.lat}}:
        |  "Ada, L.",1,2,40.7""".stripMargin
    val expected = JObj(
      VectorMap(
        "items" -> JArray(
          Vector(
            JObj(
              VectorMap(
                "full name" -> JString("Ada, L."),
                "a{b}" -> JObj(
                  VectorMap(
                    "c,d" -> JNumber(1),
                    "e\"f" -> JNumber(2),
                    "geo.lat" -> JNumber(BigDecimal("40.7")),
                  )
                ),
              )
            )
          )
        )
      )
    )
    assertEquals(decodeOk(toon), expected)
    assertEquals(Toon.encode(expected).toOption.get, expectedLf(toon))

    // With PathExpansion.Safe, quoted dotted keys stay literal while unquoted dotted keys expand
    val pathToon =
      """rows[1]{a{"lit.key",sub.x}}:
        |  1,2""".stripMargin
    val pathOpts = DecodeOptions(expandPaths = PathExpansion.Safe)
    val expanded = decodeOk(pathToon, pathOpts)
    val fromReader = Toon.decodeFrom(new java.io.StringReader(pathToon), pathOpts) match {
    case Right(value) => value
    case Left(err)    => fail(s"Expected decodeFrom to succeed, got $err")
    }
    assertEquals(fromReader, expanded)
    val row =
      expanded.asInstanceOf[JObj].value("rows").asInstanceOf[JArray].value.head.asInstanceOf[JObj]
    val aObj = row.value("a").asInstanceOf[JObj].value
    assertEquals(aObj("lit.key"), JNumber(1))
    assertEquals(aObj("sub"), JObj(VectorMap("x" -> JNumber(2))))
  }

  test("disqualifies non-uniform nested arrays and falls back to list form") {
    val mixedNullAndObj = JObj(
      VectorMap(
        "items" -> JArray(
          Vector(
            JObj(VectorMap("name" -> JString("a"), "meta" -> JObj(VectorMap("k" -> JNumber(1))))),
            JObj(VectorMap("name" -> JString("b"), "meta" -> JNull)),
          )
        )
      )
    )
    val withEmptyNestedObj = JObj(
      VectorMap(
        "items" -> JArray(
          Vector(
            JObj(VectorMap("name" -> JString("a"), "meta" -> JObj(VectorMap.empty))),
            JObj(VectorMap("name" -> JString("b"), "meta" -> JObj(VectorMap.empty))),
          )
        )
      )
    )
    val withArrayInsideNested = JObj(
      VectorMap(
        "items" -> JArray(
          Vector(
            JObj(
              VectorMap(
                "name" -> JString("a"),
                "meta" -> JObj(VectorMap("tags" -> JArray(Vector(JString("x"))))),
              )
            ),
            JObj(
              VectorMap(
                "name" -> JString("b"),
                "meta" -> JObj(VectorMap("tags" -> JArray(Vector(JString("y"))))),
              )
            ),
          )
        )
      )
    )

    List(mixedNullAndObj, withEmptyNestedObj, withArrayInsideNested).foreach { doc =>
      val encoded = Toon.encode(doc).toOption.get
      assert(!encoded.contains("meta{"), s"Expected fallback to list form, got:\n$encoded")
      assertEquals(decodeOk(encoded), doc)
    }
  }

  test("rejects malformed nested field groups in both strict and lenient modes") {
    val malformed = List(
      "users[1]{}:\n  1",
      "users[1]{a,b{}}:\n  1",
      "users[1]{a,}:\n  1",
      "users[1]{,a}:\n  1",
      "users[1]{a,{b}}:\n  1,2",
      "users[1]{{b}}:\n  1",
      "users[1]{a,b {c}}:\n  1,2",
      "users[1]{a,b{c}d}:\n  1,2",
      "users[1]{a,b{c}{d}}:\n  1,2,3",
      "users[1]{a,b{c}:\n  1,2",
      "users[1]{\"unterminated}:\n  1",
      "users[1]{a{b}}: 1",
      "users[1\t]{a,b{c}}:\n  1\t2",
      "users[1]{a|b{c}}:\n  1,2",
      "users[1]{a\tb}:\n  1,2",
    )

    malformed.foreach { bad =>
      val strictErr = assertDecodeFails(bad, strictOpts)
      assert(strictErr.isInstanceOf[DecodeError.InvalidHeader] || strictErr.isInstanceOf[
        DecodeError.Syntax
      ])
      val lenientErr = assertDecodeFails(bad, lenientOpts)
      assert(lenientErr.isInstanceOf[DecodeError.InvalidHeader] || lenientErr.isInstanceOf[
        DecodeError.Syntax
      ])
    }
  }

  test("enforces same-level duplicate field names in strict mode and LWW in lenient mode") {
    val sameLevelDup =
      """users[1]{a,b{x,x}}:
        |  1,2,3""".stripMargin
    val groupCollisionDup =
      """users[1]{a{x},a{y}}:
        |  1,2""".stripMargin

    assertDecodeFails(sameLevelDup, strictOpts)
    assertDecodeFails(groupCollisionDup, strictOpts)

    val lenientDecoded = decodeOk(sameLevelDup, lenientOpts)
    val expectedLenient = JObj(
      VectorMap(
        "users" -> JArray(
          Vector(
            JObj(
              VectorMap(
                "a" -> JNumber(1),
                "b" -> JObj(VectorMap("x" -> JNumber(3))),
              )
            )
          )
        )
      )
    )
    assertEquals(lenientDecoded, expectedLenient)
  }

  test(
    "enforces leaf row width in both strict and lenient modes and reads extra rows when lenient"
  ) {
    val tooFewCells =
      """users[1]{name,address{city,zip}}:
        |  Ada,NYC""".stripMargin
    val tooManyCells =
      """users[1]{name,address{city,zip}}:
        |  Ada,NYC,10001,extra""".stripMargin

    List(tooFewCells, tooManyCells).foreach { bad =>
      assert(assertDecodeFails(bad, strictOpts).isInstanceOf[DecodeError.Range])
      assert(assertDecodeFails(bad, lenientOpts).isInstanceOf[DecodeError.Range])
    }

    val extraRowsWithDeclaredLen =
      """users[1]{name,address{city}}:
        |  Ada,NYC
        |  Bob,LA
        |count: 2""".stripMargin
    assert(assertDecodeFails(extraRowsWithDeclaredLen, strictOpts).isInstanceOf[DecodeError.Range])

    val lenientDecoded = decodeOk(extraRowsWithDeclaredLen, lenientOpts)
    val expected = JObj(
      VectorMap(
        "users" -> JArray(
          Vector(
            JObj(
              VectorMap(
                "name" -> JString("Ada"),
                "address" -> JObj(VectorMap("city" -> JString("NYC"))),
              )
            ),
            JObj(
              VectorMap(
                "name" -> JString("Bob"),
                "address" -> JObj(VectorMap("city" -> JString("LA"))),
              )
            ),
          )
        ),
        "count" -> JNumber(2),
      )
    )
    assertEquals(lenientDecoded, expected)

    val boundedLenientOpts =
      DecodeOptions(strictness = Strictness.Lenient, maxArrayLength = Some(1))
    assert(Toon.decode(extraRowsWithDeclaredLen, boundedLenientOpts).left.exists(
      _.isInstanceOf[DecodeError.Range]
    ))
    val _ = intercept[DecodeError.Range] {
      decodeImmutable(extraRowsWithDeclaredLen, boundedLenientOpts)
    }
  }

  test("handles deep nested field groups stack-safely without an artificial depth cap") {
    val depth = 250

    @tailrec
    def buildNestedValue(rem: Int, acc: JsonValue): JsonValue =
      if (rem < 0) acc else buildNestedValue(rem - 1, JObj(VectorMap(s"k$rem" -> acc)))

    val deepObj = JObj(
      VectorMap("items" -> JArray(Vector(buildNestedValue(
        depth - 1,
        JNumber(42),
      ).asInstanceOf[JObj])))
    )
    val encoded = Toon.encode(deepObj).toOption.get
    val decoded = decodeOk(encoded)
    assertEquals(decoded, deepObj)
  }

}
