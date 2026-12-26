package io.toonformat.toon4s

import java.io.{BufferedReader, ByteArrayInputStream, InputStream}
import java.nio.charset.{MalformedInputException, StandardCharsets}

import scala.util.Random

import io.toonformat.toon4s.error.DecodeError
import io.toonformat.toon4s.internal.StrictUtf8
import munit.FunSuite

/** Bytes that are not UTF-8 are an error and never become U+FFFD (specification, section 4). */
class DecodeBytesSpec extends FunSuite {

  private val modes = List(Strictness.Strict, Strictness.Lenient)
    .map(strictness => DecodeOptions(strictness = strictness))

  private def bytes(values: Int*): Array[Byte] = values.map(_.toByte).toArray

  private def utf8(text: String): Array[Byte] = text.getBytes(StandardCharsets.UTF_8)

  private def hex(content: Array[Byte]): String = content.map(b => f"$b%02x").mkString(" ")

  private def notUtf8(offset: Int) =
    Left(DecodeError.Syntax(s"Not valid UTF-8 at byte offset $offset"))

  /** Gives one byte per read, so every character of more than one byte is split across reads. */
  private def byteByByte(content: Array[Byte]): InputStream =
    new ByteArrayInputStream(content) {
      override def read(target: Array[Byte], offset: Int, length: Int): Int =
        super.read(target, offset, math.min(length, 1))
    }

  private def readAll(in: InputStream): String = {
    val reader = new BufferedReader(StrictUtf8.reader(in))
    Iterator.continually(reader.read()).takeWhile(_ >= 0).map(_.toChar).mkString
  }

  private val malformed = List(
    "a stray byte" -> bytes(0xFF),
    "a lone continuation byte" -> bytes(0x80),
    "two bytes of a three byte character" -> bytes(0xE2, 0x82),
    "three bytes of a four byte character" -> bytes(0xF0, 0x9F, 0x9A),
    "an overlong slash" -> bytes(0xC0, 0xAF),
    "an overlong NUL" -> bytes(0xE0, 0x80, 0x80),
    "an encoded surrogate" -> bytes(0xED, 0xA0, 0x80),
    "a code point above U+10FFFF" -> bytes(0xF4, 0x90, 0x80, 0x80),
  )

  malformed.foreach {
    case (name, bad) =>
      test(s"$name is an error, at the end and in the middle") {
        val before = utf8("k: \u00e9")
        for {
          content <- List(before ++ bad, before ++ bad ++ utf8("x\nb: 1"))
          options <- modes
        } assertEquals(Toon.decodeBytes(content, options), notUtf8(before.length), hex(content))
      }

      test(s"$name fails a read from a stream, however the bytes arrive") {
        val content = utf8("k: \u00e9") ++ bad
        List(new ByteArrayInputStream(content), byteByByte(content)).foreach { in =>
          intercept[MalformedInputException](readAll(in))
        }
      }
  }

  test("valid bytes give the same result as their text") {
    val rocket = new String(Character.toChars(0x1F680))
    val texts = List(
      "",
      "a: 1\nb[2]: x,y",
      s"name: \u00e9 \u20ac $rocket",
      "\ufeffa: 1", // a byte-order mark
      "a: \ufffd", // U+FFFD that is in the input stays
      "a: \"open", // not valid TOON
      "a:\n   b: 1", // wrong indentation, an error in strict mode only
    )
    for {
      text <- texts
      options <- modes
    } assertEquals(Toon.decodeBytes(utf8(text), options), Toon.decode(text, options), text)
    texts.foreach(text => assertEquals(readAll(byteByByte(utf8(text))), text))
  }

  // Only valid UTF-8 comes back unchanged from a String, which replaces everything else
  test("random bytes are read unchanged or not at all") {
    val random = new Random(212)
    val parts = malformed.map(_._2) ++ List("a", "\u00e9", "\u20ac", "\ufffd").map(utf8)
    val inputs = List.fill(20000)(List.fill(random.nextInt(4))(parts(random.nextInt(parts.size))))
      .map(_.toArray.flatten)
    val (valid, invalid) = inputs.partition { content =>
      utf8(new String(content, StandardCharsets.UTF_8)).sameElements(content)
    }
    assert(valid.size > 1000 && invalid.size > 1000, s"${valid.size} and ${invalid.size}")
    valid.foreach { content =>
      assertEquals(
        StrictUtf8.decode(content),
        Right(new String(content, StandardCharsets.UTF_8)),
        hex(content),
      )
    }
    invalid.foreach(content => assert(StrictUtf8.decode(content).isLeft, hex(content)))
  }

}
