package io.toonformat.toon4s.cli

import java.io.InputStream
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}

import io.toonformat.toon4s._
import io.toonformat.toon4s.json.SimpleJson
import io.toonformat.toon4s.util.EitherUtils._
import scopt.{OEffect, OParser}

object Main {

  sealed trait Mode

  private[cli] case object EncodeMode extends Mode

  private[cli] case object DecodeMode extends Mode

  final private[cli] case class Config(
      mode: Option[Mode] = None,
      input: Path = Paths.get(""),
      output: Option[Path] = None,
      indent: Int = 2,
      strictness: String = "strict", // CLI string, converted to Strictness
      delimiter: Delimiter = Delimiter.Comma,
      keyFolding: String = "off",
      flattenDepth: Int = Int.MaxValue,
      expandPaths: String = "off",
      stats: Boolean = false,
      jsonLines: Boolean = false,
      optimize: Boolean = false,
      tokenizer: String = "cl100k",
  )

  /** What the arguments ask for. */
  sealed private[cli] trait Command

  final private[cli] case class Convert(config: Config) extends Command

  /** `--help` or `--version`: printing the text is all there is to do. */
  private[cli] case object ShowInfo extends Command

  private[cli] case object InvalidArguments extends Command

  def main(args: Array[String]): Unit = {
    val (command, messages) = parse(args.toSeq)
    OParser.runEffects(messages)
    val succeeded = command match {
    case Convert(config) =>
      val result = run(config)
      result.left.foreach { err =>
        if (config.jsonLines) JsonLine.printError(err)
        System.err.println(err)
      }
      result.isRight
    case ShowInfo         => true
    case InvalidArguments => false
    }
    if (!succeeded) sys.exit(1)
  }

  /** The command, and the messages to print for it. */
  private[cli] def parse(args: Seq[String]): (Command, List[OEffect]) = {
    val (config, effects) = OParser.runParser(parser, args, Config())
    // --help and --version end with Terminate. scopt also collects errors after it, such as the
    // missing <input>, and those do not count.
    val (messages, terminated) = effects.span(!_.isInstanceOf[OEffect.Terminate])
    val command = config match {
    case _ if messages.exists(_.isInstanceOf[OEffect.ReportError]) => InvalidArguments
    case _ if terminated.nonEmpty                                  => ShowInfo
    case Some(valid)                                               => Convert(valid)
    case None                                                      => InvalidArguments
    }
    (command, messages)
  }

  // "-" reads standard input, so the CLI can sit in a pipeline
  // Both branches fail on malformed UTF-8; new String(bytes, UTF_8) would replace it with U+FFFD
  private[cli] def readUtf8(path: Path, stdin: => InputStream = System.in): Either[String, String] =
    scala.util
      .Try {
        if (path.toString == "-")
          StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(stdin.readAllBytes())).toString
        else Files.readString(path, StandardCharsets.UTF_8)
      }
      .toEither
      .left
      .map(t => s"Failed to read input: ${t.getMessage}")

  private def emitWithStats(
      inputText: String,
      outputText: String,
      config: Config,
  ): Either[String, Unit] = {
    def stats = Stats.measure(inputText, outputText, config.tokenizer)
    if (config.jsonLines) {
      val counted = stats
      // The object says that the conversion worked, so a file has to be there first.
      if (config.output.isEmpty) Right(JsonLine.printResult(counted, Some(outputText)))
      else writeOutput(outputText, config.output).map(_ => JsonLine.printResult(counted, None))
    } else {
      if (config.stats) System.err.println(stats.line)
      writeOutput(outputText, config.output)
    }
  }

  private[cli] def run(config: Config): Either[String, Unit] = config.mode match {
  case Some(EncodeMode) => runEncode(config)
  case Some(DecodeMode) => runDecode(config)
  case None             =>
    inferMode(config.input)
      .map(mode => run(config.copy(mode = Some(mode))))
      .getOrElse(Left("Please specify --encode or --decode (or use a .json or .toon input file)"))
  }

  // Without --encode or --decode, the input's extension says which way to go.
  private[cli] def inferMode(input: Path): Option[Mode] = {
    val name = Option(input.getFileName).map(_.toString.toLowerCase).getOrElse("")
    if (name.endsWith(".json")) Some(EncodeMode)
    else if (name.endsWith(".toon")) Some(DecodeMode)
    else None
  }

  private def runEncode(config: Config): Either[String, Unit] = {
    for {
      jsonInput <- readUtf8(config.input)
      scalaValue <- scala.util
        .Try(SimpleJson.toScala(SimpleJson.parse(jsonInput)))
        .toEitherMap(t => s"Invalid JSON input: ${t.getMessage}")
      base = EncodeOptions(
        indent = config.indent,
        delimiter = config.delimiter,
        keyFolding = asKeyFolding(config.keyFolding),
        flattenDepth = config.flattenDepth,
      )
      opt <- if (config.optimize) optimize(scalaValue, base, config.tokenizer) else Right(base)
      encoded <- Toon.encode(scalaValue, opt).left.map(_.getMessage)
      _ <- emitWithStats(jsonInput, encoded, config)
    } yield ()
  }

  private def runDecode(config: Config): Either[String, Unit] = {
    val options = DecodeOptions(
      indent = config.indent,
      strictness = asStrictness(config.strictness),
      expandPaths = asExpandPaths(config.expandPaths),
    )
    for {
      toonInput <- readUtf8(config.input)
      // getMessage, not message: a decode error adds its line, column and snippet there
      json <- Toon.decode(toonInput, options).left.map(_.getMessage)
      rendered = SimpleJson.stringify(json)
      _ <- emitWithStats(toonInput, rendered, config)
    } yield ()
  }

  private def writeOutput(content: String, output: Option[Path]): Either[String, Unit] =
    scala.util
      .Try {
        output match {
        case Some(path) =>
          Option(path.getParent).foreach(p => Files.createDirectories(p))
          Files.write(path, content.getBytes(StandardCharsets.UTF_8))
        case None =>
          println(content)
        }
      }
      .toEither
      .left
      .map(ex => s"Failed to write output: ${ex.getMessage}")
      .map(_ => ())

  private[cli] val parser = {
    import scopt.OParser
    val builder = OParser.builder[Config]
    import builder._
    OParser.sequence(
      programName("toon4s-cli"),
      head("toon4s-cli", BuildVersion.value),
      help("help").text("Show help and exit."),
      version("version").text("Print the version and exit."),
      opt[Unit]("encode")
        .action((_, c) => c.copy(mode = Some(EncodeMode)))
        .text("Encode JSON input to TOON output (the default for a .json input)."),
      opt[Unit]("decode")
        .action((_, c) => c.copy(mode = Some(DecodeMode)))
        .text("Decode TOON input to JSON output (the default for a .toon input)."),
      opt[String]('o', "output")
        .valueName("<file>")
        .action((path, c) => c.copy(output = Some(Paths.get(path))))
        .text("Optional output path; defaults to stdout."),
      opt[Int]("indent")
        .valueName("<n>")
        .validate(n => if (n > 0) success else failure("indent must be positive"))
        .action((indent, c) => c.copy(indent = indent))
        .text("Indentation used for encoding (default: 2)."),
      opt[Boolean]("strict")
        .hidden()
        .optional()
        .action { (v, c) =>
          System.err.println(
            "[deprecated] --strict is deprecated; use --strictness strict|lenient (defaults to strict)."
          )
          c.copy(strictness = if (v) "strict" else "lenient")
        }
        .text("Deprecated alias for --strictness (use --strictness strict|lenient)."),
      opt[String]("strictness")
        .valueName("strict|lenient")
        .validate(v =>
          if (Set("strict", "lenient").contains(v.toLowerCase)) success
          else failure("strictness must be 'strict' or 'lenient'")
        )
        .action((v, c) => c.copy(strictness = v.toLowerCase))
        .text(
          "Strictness mode (default: strict). " +
            "'strict' enforces TOON v3.3 §14 (strict mode errors): count mismatches, indentation errors, etc. " +
            "'lenient' recovers from wrong counts, repeated keys, uneven indentation, blank lines and skipped levels."
        ),
      opt[String]("delimiter")
        .valueName("comma|tab|pipe")
        .validate(value =>
          parseDelimiter(value)
            .map(_ => success)
            .getOrElse(failure("delimiter must be comma, tab, or pipe"))
        )
        .action((value, c) =>
          parseDelimiter(value)
            .map(delim => c.copy(delimiter = delim))
            .getOrElse(c)
        )
        .text("Delimiter for encoding tabular data (default: comma)."),
      opt[String]("key-folding")
        .valueName("off|safe")
        .validate(v =>
          if (Set("off", "safe").contains(v.toLowerCase)) success
          else failure("key-folding must be 'off' or 'safe'")
        )
        .action((v, c) => c.copy(keyFolding = v.toLowerCase))
        .text("Fold single-key object chains into dotted paths (default: off)."),
      opt[Int]("flatten-depth")
        .valueName("<n>")
        .validate(n => if (n >= 0) success else failure("flatten-depth must be non-negative"))
        .action((n, c) => c.copy(flattenDepth = n))
        .text("Maximum segments to fold when key-folding is safe (default: unlimited)."),
      opt[String]("expand-paths")
        .valueName("off|safe")
        .validate(v =>
          if (Set("off", "safe").contains(v.toLowerCase)) success
          else failure("expand-paths must be 'off' or 'safe'")
        )
        .action((v, c) => c.copy(expandPaths = v.toLowerCase))
        .text("Decode dotted keys into nested objects (default: off)."),
      opt[Unit]("optimize")
        .action((_, c) => c.copy(optimize = true, stats = true))
        .text("Optimize delimiter and key-folding for token savings (enables --stats)."),
      opt[Unit]("stats")
        .action((_, c) => c.copy(stats = true))
        .text("Print GPT token counts for input/output to stderr."),
      opt[Unit]("json-lines")
        .action((_, c) => c.copy(jsonLines = true, stats = true))
        .text(
          "Print one JSON object to stdout instead, with the --stats fields and, without -o, " +
            "the converted text. A failure is an object with an error field."
        ),
      opt[String]("tokenizer")
        .valueName("cl100k|o200k|p50k|r50k")
        .validate(name =>
          if (token.TokenEstimator.isSupported(name)) success
          else failure(
            "tokenizer must be cl100k, o200k, p50k or r50k (a _base suffix is also accepted)"
          )
        )
        .action((name, c) => c.copy(tokenizer = name))
        .text("Tokenizer to use with --stats (default: cl100k)."),
      arg[String]("<input>")
        .required()
        .action((path, c) => c.copy(input = Paths.get(path)))
        .text("Input file path, or - to read standard input."),
    )
  }

  private def parseDelimiter(value: String): Option[Delimiter] =
    value.toLowerCase match {
    case "comma" | "," => Some(Delimiter.Comma)
    case "tab" | "\\t" => Some(Delimiter.Tab)
    case "pipe" | "|"  => Some(Delimiter.Pipe)
    case _             => None
    }

  private def asStrictness(s: String): Strictness = s.toLowerCase match {
  case "strict"  => Strictness.Strict
  case "lenient" => Strictness.Lenient
  case _         => Strictness.Strict // Default to strict for safety
  }

  private def asKeyFolding(s: String): KeyFolding = s.toLowerCase match {
  case "safe" => KeyFolding.Safe
  case _      => KeyFolding.Off
  }

  private def asExpandPaths(s: String): PathExpansion = s.toLowerCase match {
  case "safe" => PathExpansion.Safe
  case _      => PathExpansion.Off
  }

  private def optimize(
      scalaValue: Any,
      base: EncodeOptions,
      tokenizer: String,
  ): Either[String, EncodeOptions] = {
    val delimiters = List(Delimiter.Comma, Delimiter.Tab, Delimiter.Pipe)
    val foldingModes = List(KeyFolding.Off, KeyFolding.Safe)
    val candidates = for {
      d <- delimiters
      f <- foldingModes
    } yield base.copy(delimiter = d, keyFolding = f)
    val normalized = io.toonformat.toon4s.internal.Normalize.toJson(scalaValue, base.maxDepth)
    val scored = candidates.map {
      opt =>
        val str = io.toonformat.toon4s.encode.Encoders.encode(normalized, opt)
        val toks = token.TokenEstimator.estimateTokens(str, tokenizer)
        (opt, toks)
    }
    val best = scored.minBy(_._2)
    Right(best._1)
  }

}
