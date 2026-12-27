package io.toonformat.toon4s
package json

import scala.annotation.tailrec
import scala.collection.immutable.VectorMap
import scala.util.Try

import io.toonformat.toon4s.JsonValue
import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.encode.Primitives

final case class JsonParseException(message: String) extends RuntimeException(message)

object SimpleJson {

  /** Parses JSON text that is nested at most as deep as [[EncodeOptions]] allows by default. */
  def parse(input: String): JsonValue = parse(input, EncodeOptions().maxDepth)

  /**
   * Parses JSON text.
   *
   * @param maxDepth
   *   Maximum nesting depth of objects and arrays, as in [[EncodeOptions]]. None = no limit.
   * @throws JsonParseException
   *   if the text is not valid JSON or is nested deeper
   */
  def parse(input: String, maxDepth: Option[Int]): JsonValue = {
    val (value, finalIndex) = Parser.parseValue(input, 0, 0, maxDepth.getOrElse(Int.MaxValue))
    val nextIndex = Parser.skipWhitespace(input, finalIndex)
    if (nextIndex < input.length) {
      throw JsonParseException(s"Unexpected trailing content at position $nextIndex")
    }
    value
  }

  // Optimized stringify using while loops and builders to avoid intermediate allocations
  def stringify(value: JsonValue): String = value match {
  case JNull          => "null"
  case JBool(b)       => if (b) "true" else "false"
  case JNumber(n)     => Primitives.formatBigDecimal(n)
  case JString(s)     => quote(s)
  case JArray(values) =>
    // Use StringBuilder with while loop instead of .map().mkString()
    if (values.isEmpty) "[]"
    else {
      val builder = new StringBuilder(values.length * 20)
      builder.append('[')
      var i = 0
      while (i < values.length) {
        if (i > 0) builder.append(',')
        builder.append(stringify(values(i)))
        i += 1
      }
      builder.append(']')
      builder.result()
    }
  case JObj(fields) =>
    // Use while loop with iterator instead of .map().mkString()
    if (fields.isEmpty) "{}"
    else {
      val builder = new StringBuilder(fields.size * 30)
      builder.append('{')
      val iter = fields.iterator
      var first = true
      while (iter.hasNext) {
        if (!first) builder.append(',')
        first = false
        val (k, v) = iter.next()
        builder.append(quote(k))
        builder.append(':')
        builder.append(stringify(v))
      }
      builder.append('}')
      builder.result()
    }
  }

  // TODO: Check feasibility for tailrec
  def toScala(value: JsonValue): Any = value match {
  case JNull      => None
  case JBool(b)   => b
  case JNumber(n) => n
  case JString(s) => s
  case JArray(vs) => vs.map(toScala)
  case JObj(obj)  =>
    val builder = VectorMap.newBuilder[String, Any]
    val iter = obj.iterator
    while (iter.hasNext) {
      val (k, v) = iter.next()
      builder.addOne(k -> toScala(v))
    }
    builder.result()
  }

  private def quote(value: String): String = {
    // Single-pass quote and escape using while loop
    // Avoids foldLeft allocation overhead and intermediate builder stages
    val builder = new StringBuilder(value.length + 18)
    builder.append('"')
    var i = 0
    while (i < value.length) {
      value.charAt(i) match {
      case '"'              => builder.append("\\\"")
      case '\\'             => builder.append("\\\\")
      case '\b'             => builder.append("\\b")
      case '\f'             => builder.append("\\f")
      case '\n'             => builder.append("\\n")
      case '\r'             => builder.append("\\r")
      case '\t'             => builder.append("\\t")
      case c if c.isControl => builder.append(f"\\u${c.toInt}%04x")
      case c                => builder.append(c)
      }
      i += 1
    }
    builder.append('"')
    builder.result()
  }

  private object Parser {

    @tailrec
    def skipWhitespace(input: String, index: Int): Int = {
      if (index >= input.length || !isWhitespace(input.charAt(index))) index
      else skipWhitespace(input, index + 1)
    }

    // JSON (RFC 8259) allows four white space characters and ASCII digits. Char.isWhitespace and
    // Char.isDigit would accept other Unicode ones too.
    private def isWhitespace(c: Char): Boolean = c == ' ' || c == '\t' || c == '\n' || c == '\r'

    private def isDigit(c: Char): Boolean = c >= '0' && c <= '9'

    private def isHexDigit(c: Char): Boolean =
      isDigit(c) || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')

    def parseValue(
        input: String,
        startIndex: Int,
        depth: Int,
        maxDepth: Int,
    ): (JsonValue, Int) = {
      val index = skipWhitespace(input, startIndex)
      if (index >= input.length) {
        throw JsonParseException(s"Unexpected end of input at position $index")
      }
      input.charAt(index) match {
      case '{' | '[' if depth > maxDepth =>
        throw JsonParseException(
          s"Exceeded maximum nesting depth of $maxDepth at position $index"
        )
      case '"' =>
        val (str, nextIndex) = parseString(input, index)
        (JString(str), nextIndex)
      case '{' => parseObject(input, index, depth, maxDepth)
      case '[' => parseArray(input, index, depth, maxDepth)
      case 't' =>
        val newIndex = consumeLiteral(input, index, "true")
        (JBool(true), newIndex)
      case 'f' =>
        val newIndex = consumeLiteral(input, index, "false")
        (JBool(false), newIndex)
      case 'n' =>
        val newIndex = consumeLiteral(input, index, "null")
        (JNull, newIndex)
      case ch if ch == '-' || isDigit(ch) => parseNumber(input, index)
      case other                          =>
        throw JsonParseException(s"Unexpected character '$other' at position $index")
      }
    }

    private def parseString(input: String, startIndex: Int): (String, Int) = {
      val index = expect(input, startIndex, '"')

      @tailrec
      def parseChars(idx: Int, builder: StringBuilder): (String, Int) = {
        if (idx >= input.length) {
          throw JsonParseException("Unterminated string literal")
        } else if (input.charAt(idx) == '"') {
          (builder.result(), idx + 1)
        } else if (input.charAt(idx) == '\\') {
          if (idx + 1 >= input.length) {
            throw JsonParseException("Unterminated escape sequence in string literal")
          }
          val (escapedChar, charsConsumed) = input.charAt(idx + 1) match {
          case '"'  => ('"', 2)
          case '\\' => ('\\', 2)
          case '/'  => ('/', 2)
          case 'b'  => ('\b', 2)
          case 'f'  => ('\f', 2)
          case 'n'  => ('\n', 2)
          case 'r'  => ('\r', 2)
          case 't'  => ('\t', 2)
          case 'u'  =>
            if (idx + 5 >= input.length) {
              throw JsonParseException("Invalid unicode escape sequence")
            }
            val hex = input.substring(idx + 2, idx + 6)
            // parseInt alone would take a sign: "+123" is not four hex digits
            if (!hex.forall(isHexDigit)) {
              throw JsonParseException(s"Invalid unicode escape at position $idx: \\u$hex")
            }
            (Integer.parseInt(hex, 16).toChar, 6)
          case other => throw JsonParseException(s"Invalid escape sequence: \\$other")
          }
          parseChars(idx + charsConsumed, builder.append(escapedChar))
        } else if (input.charAt(idx) < ' ') {
          throw JsonParseException(
            f"Unescaped control character U+${input.charAt(idx).toInt}%04X in string at position $idx"
          )
        } else {
          parseChars(idx + 1, builder.append(input.charAt(idx)))
        }
      }

      val (str, newIndex) = parseChars(index, new StringBuilder)
      (str, newIndex)
    }

    private def parseObject(
        input: String,
        startIndex: Int,
        depth: Int,
        maxDepth: Int,
    ): (JsonValue, Int) = {
      val afterBrace = expect(input, startIndex, '{')
      val index = skipWhitespace(input, afterBrace)

      if (index < input.length && input.charAt(index) == '}') {
        (JObj(VectorMap.empty), index + 1)
      } else {
        // A loop and not a method of its own, which would take one more frame for each level
        val fields = VectorMap.newBuilder[String, JsonValue]
        var idx = index
        var open = true
        while (open) {
          val afterWs = skipWhitespace(input, idx)
          val (key, afterKey) = parseString(input, afterWs)
          val afterKeyWs = skipWhitespace(input, afterKey)
          val afterColon = expect(input, afterKeyWs, ':')
          val (value, afterValue) = parseValue(input, afterColon, depth + 1, maxDepth)
          fields.addOne(key -> value)
          val afterValueWs = skipWhitespace(input, afterValue)

          if (afterValueWs < input.length && input.charAt(afterValueWs) == '}') open = false
          else if (afterValueWs >= input.length || input.charAt(afterValueWs) != ',')
            throw JsonParseException(s"Expected ',' or '}' at position $afterValueWs")
          idx = afterValueWs + 1
        }
        (JObj(fields.result()), idx)
      }
    }

    private def parseArray(
        input: String,
        startIndex: Int,
        depth: Int,
        maxDepth: Int,
    ): (JsonValue, Int) = {
      val afterBracket = expect(input, startIndex, '[')
      val index = skipWhitespace(input, afterBracket)

      if (index < input.length && input.charAt(index) == ']') {
        (JArray(Vector.empty), index + 1)
      } else {
        val elements = Vector.newBuilder[JsonValue]
        var idx = index
        var open = true
        while (open) {
          val (value, afterValue) = parseValue(input, idx, depth + 1, maxDepth)
          elements.addOne(value)
          val afterValueWs = skipWhitespace(input, afterValue)

          if (afterValueWs < input.length && input.charAt(afterValueWs) == ']') open = false
          else if (afterValueWs >= input.length || input.charAt(afterValueWs) != ',')
            throw JsonParseException(s"Expected ',' or ']' at position $afterValueWs")
          idx = afterValueWs + 1
        }
        (JArray(elements.result()), idx)
      }
    }

    private def parseNumber(input: String, startIndex: Int): (JsonValue, Int) = {
      val start = startIndex
      val afterSign = if (startIndex < input.length && input.charAt(startIndex) == '-') {
        startIndex + 1
      } else {
        startIndex
      }

      val afterDigits = readDigitsOrThrow(input, afterSign, "digit")
      if (input.charAt(afterSign) == '0' && afterDigits > afterSign + 1) {
        throw JsonParseException(s"Number with a leading zero at position $start")
      }

      val afterDecimal = if (afterDigits < input.length && input.charAt(afterDigits) == '.') {
        val afterPoint = afterDigits + 1
        readDigitsOrThrow(input, afterPoint, "digit after decimal point")
      } else {
        afterDigits
      }

      val afterExponent =
        if (
            afterDecimal < input.length &&
            (input.charAt(afterDecimal) == 'e' || input.charAt(afterDecimal) == 'E')
        ) {
          val afterE = afterDecimal + 1
          val afterExpSign =
            if (
                afterE < input.length &&
                (input.charAt(afterE) == '+' || input.charAt(afterE) == '-')
            ) {
              afterE + 1
            } else {
              afterE
            }
          readDigitsOrThrow(input, afterExpSign, "digit in exponent")
        } else {
          afterDecimal
        }

      val literal = input.substring(start, afterExponent)
      val number = Try(BigDecimal(literal)).fold(
        _ => throw JsonParseException(s"Invalid number literal: $literal"),
        identity,
      )
      (JNumber(number), afterExponent)
    }

    @tailrec
    private def readDigitsOrThrow(input: String, index: Int, context: String): Int = {
      if (index >= input.length || !isDigit(input.charAt(index))) {
        if (index == 0 || (index > 0 && !isDigit(input.charAt(index - 1)))) {
          throw JsonParseException(s"Expected $context at position $index")
        }
        index
      } else {
        readDigitsOrThrow(input, index + 1, context)
      }
    }

    private def consumeLiteral(input: String, index: Int, expected: String): Int = {
      if (!input.substring(index).startsWith(expected)) {
        throw JsonParseException(s"Expected literal '$expected' at position $index")
      }
      index + expected.length
    }

    private def expect(input: String, index: Int, char: Char): Int = {
      if (index >= input.length || input.charAt(index) != char) {
        throw JsonParseException(s"Expected '$char' at position $index")
      }
      index + 1
    }

  }

}
