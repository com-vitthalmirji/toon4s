package io.toonformat.toon4s.internal

import java.io.{InputStream, InputStreamReader, Reader}
import java.nio.{ByteBuffer, CharBuffer}
import java.nio.charset.{CharsetDecoder, CodingErrorAction, StandardCharsets}

import io.toonformat.toon4s.DecodeResult
import io.toonformat.toon4s.error.DecodeError

/**
 * Reads bytes as UTF-8 and fails on malformed ones (specification, section 4). `new String` and a
 * reader made from the charset replace them with U+FFFD.
 */
private[toon4s] object StrictUtf8 {

  /** The text of `bytes`, or an error that says where the first malformed sequence starts. */
  def decode(bytes: Array[Byte]): DecodeResult[String] = {
    val in = ByteBuffer.wrap(bytes)
    // UTF-8 never has more chars than bytes, so this has room for all of them
    val out = CharBuffer.allocate(bytes.length)
    if (newDecoder().decode(in, out, true).isError)
      Left(DecodeError.Syntax(s"Not valid UTF-8 at byte offset ${in.position()}"))
    else Right(out.flip().toString)
  }

  /**
   * Reads `in` in pieces. Malformed bytes, or a character cut off at the end, are thrown as a
   * [[java.nio.charset.CharacterCodingException CharacterCodingException]].
   */
  def reader(in: InputStream): Reader = new InputStreamReader(in, newDecoder())

  // A decoder keeps state, so every read needs its own
  private def newDecoder(): CharsetDecoder =
    StandardCharsets.UTF_8
      .newDecoder()
      .onMalformedInput(CodingErrorAction.REPORT)
      .onUnmappableCharacter(CodingErrorAction.REPORT)

}
