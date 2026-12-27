package io.toonformat.toon4s

private[toon4s] object Constants {

  val ListItemMarker = "-"

  val ListItemPrefix = "- "

  val CommentMarker = "#"

  val Comma = ','

  val Colon = ':'

  val Space = ' '

  val Pipe = '|'

  val OpenBracket = '['

  val CloseBracket = ']'

  val OpenBrace = '{'

  val CloseBrace = '}'

  val Backslash = '\\'

  val DQuote = '"'

  val Newline = '\n'

  val CarriageReturn = '\r'

  val Tab = '\t'

  /** U+FEFF is this mark at the start of a document, and content everywhere else. */
  val ByteOrderMark = "\ufeff"

  val NullLiteral = "null"

  val TrueLiteral = "true"

  val FalseLiteral = "false"

}
