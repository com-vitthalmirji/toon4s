package io.toonformat.toon4s.cli

import java.io.{
  BufferedReader,
  BufferedWriter,
  InputStream,
  InputStreamReader,
  OutputStreamWriter,
  Writer,
}
import java.nio.ByteBuffer
import java.nio.charset.{CodingErrorAction, StandardCharsets}
import java.nio.file.{Files, Path, Paths, StandardCopyOption}

import io.toonformat.toon4s._
import io.toonformat.toon4s.decode.{JsonEvent, Streaming}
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
      result.left.foreach(err => System.err.println(err))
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
      output: Option[Path],
      stats: Boolean,
      tokenizer: String,
  ): Either[String, Unit] = {
    val write = () => writeOutput(outputText, output)
    if (!stats) write()
    else {
      val name = token.TokenEstimator.canonicalName(tokenizer)
      val in = token.TokenEstimator.estimateTokens(inputText, tokenizer)
      val out = token.TokenEstimator.estimateTokens(outputText, tokenizer)
      val pct = if (in > 0) Math.round((1.0 - out.toDouble / in) * 100).toInt else 0
      System.err.println(
        s"[stats] tokenizer=$name input=$in output=$out delta=${out - in} savings=$pct%"
      )
      write()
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
      _ <- emitWithStats(jsonInput, encoded, config.output, config.stats, config.tokenizer)
    } yield ()
  }

  private def runDecode(config: Config): Either[String, Unit] = {
    val options = DecodeOptions(
      indent = config.indent,
      strictness = asStrictness(config.strictness),
      expandPaths = asExpandPaths(config.expandPaths),
    )
    if (
        !config.stats &&
        options.strictness == Strictness.Strict &&
        options.expandPaths == PathExpansion.Off
    )
      runStreamingDecode(config, options)
    else
      for {
        toonInput <- readUtf8(config.input)
        // getMessage, not message: a decode error adds its line, column and snippet there
        json <- Toon.decode(toonInput, options).left.map(_.getMessage)
        rendered = SimpleJson.stringify(json)
        _ <- emitWithStats(toonInput, rendered, config.output, config.stats, config.tokenizer)
      } yield ()
  }

  /**
   * Streams TOON directly to compact JSON without full input or output buffering.
   *
   * Opens file inputs/outputs at the CLI boundary and delays creating an output file until the
   * first decoded event arrives. If a late decode error occurs mid-stream, earlier JSON output has
   * already been written and the stream stops cleanly with an error status.
   */
  private def runStreamingDecode(config: Config, options: DecodeOptions): Either[String, Unit] = {
    val decoder = StandardCharsets.UTF_8
      .newDecoder()
      .onMalformedInput(CodingErrorAction.REPORT)
      .onUnmappableCharacter(CodingErrorAction.REPORT)
    val isStdin = config.input.toString == "-"

    val sameFile = !isStdin && config.output.exists { out =>
      scala.util.Try(Files.exists(out) && Files.isSameFile(config.input, out)).getOrElse(false)
    }

    val readerTry = scala.util.Try {
      val stream = if (isStdin) System.in else Files.newInputStream(config.input)
      new BufferedReader(new InputStreamReader(stream, decoder))
    }

    readerTry match {
    case scala.util.Failure(ex) =>
      Left(s"Failed to read input: ${ex.getMessage}")
    case scala.util.Success(reader) =>
      var outWriter: Writer = null
      var ownsOutWriter = false
      var tempOutput: Option[Path] = None
      var succeeded = false
      try {
        def ensureWriter(): Writer = {
          if (outWriter == null) {
            outWriter = config.output match {
            case Some(path) =>
              val parent = Option(path.getParent).getOrElse(Paths.get("."))
              Files.createDirectories(parent)
              ownsOutWriter = true
              if (sameFile) {
                val tmp = Files.createTempFile(parent, ".toon4s-", ".tmp")
                tempOutput = Some(tmp)
                Files.newBufferedWriter(tmp, StandardCharsets.UTF_8)
              } else {
                Files.newBufferedWriter(path, StandardCharsets.UTF_8)
              }
            case None =>
              new BufferedWriter(new OutputStreamWriter(System.out, StandardCharsets.UTF_8))
            }
          }
          outWriter
        }

        val events = Streaming.events(reader, options)
        var frames: List[JsonWriteFrame] = Nil
        var error: Option[String] = None

        while (error.isEmpty && events.hasNext) {
          events.next() match {
          case Right(event) =>
            val w = ensureWriter()
            frames = writeJsonEvent(w, frames, event)
          case Left(err) =>
            error = Some(err.getMessage)
          }
        }

        error match {
        case Some(msg) =>
          if (outWriter != null) scala.util.Try(outWriter.flush())
          Left(msg)
        case None =>
          val w = ensureWriter()
          if (config.output.isEmpty) w.write('\n')
          w.flush()
          if (ownsOutWriter) {
            outWriter.close()
            outWriter = null
          }
          if (!isStdin) reader.close()
          (tempOutput, config.output) match {
          case (Some(tmp), Some(dest)) =>
            Files.move(tmp, dest, StandardCopyOption.REPLACE_EXISTING)
          case _ => ()
          }
          succeeded = true
          Right(())
        }
      } catch {
        case ex: Exception =>
          if (outWriter != null) scala.util.Try(outWriter.flush())
          Left(s"Failed to write output: ${ex.getMessage}")
      } finally {
        if (ownsOutWriter && outWriter != null) scala.util.Try(outWriter.close())
        if (!isStdin) scala.util.Try(reader.close())
        if (!succeeded) tempOutput.foreach(tmp => scala.util.Try(Files.deleteIfExists(tmp)))
      }
    }
  }

  sealed private trait JsonWriteFrame

  final private case class WriteObj(hasFields: Boolean, expectValue: Boolean) extends JsonWriteFrame

  final private case class WriteArr(hasItems: Boolean) extends JsonWriteFrame

  private def prepareValuePrefix(
      writer: Writer,
      stack: List[JsonWriteFrame],
  ): List[JsonWriteFrame] =
    stack match {
    case WriteObj(hasFields, true) :: rest =>
      WriteObj(hasFields, expectValue = false) :: rest
    case WriteArr(false) :: rest =>
      WriteArr(hasItems = true) :: rest
    case WriteArr(true) :: rest =>
      writer.write(',')
      WriteArr(hasItems = true) :: rest
    case other =>
      other
    }

  private def writeJsonEvent(
      writer: Writer,
      stack: List[JsonWriteFrame],
      event: JsonEvent,
  ): List[JsonWriteFrame] = event match {
  case JsonEvent.StartObject =>
    val next = prepareValuePrefix(writer, stack)
    writer.write('{')
    WriteObj(hasFields = false, expectValue = false) :: next
  case JsonEvent.EndObject =>
    writer.write('}')
    stack.tail
  case JsonEvent.Key(name) =>
    stack match {
    case WriteObj(hasFields, _) :: rest =>
      if (hasFields) writer.write(',')
      writer.write(SimpleJson.stringify(JsonValue.JString(name)))
      writer.write(':')
      WriteObj(hasFields = true, expectValue = true) :: rest
    case _ =>
      stack
    }
  case JsonEvent.StartArray =>
    val next = prepareValuePrefix(writer, stack)
    writer.write('[')
    WriteArr(hasItems = false) :: next
  case JsonEvent.EndArray =>
    writer.write(']')
    stack.tail
  case JsonEvent.Primitive(value) =>
    val next = prepareValuePrefix(writer, stack)
    writer.write(SimpleJson.stringify(value))
    next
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
        .text(
          "Decode TOON input to JSON output (the default for a .toon input). " +
            "Streams incrementally in strict mode unless --stats or --expand-paths safe is set; " +
            "late errors stop after already-emitted partial output."
        ),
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
