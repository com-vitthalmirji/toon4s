package io.toonformat.toon4s.spark.datasource

import java.io.IOException
import java.nio.file.{Files, Path => JPath}
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

import scala.jdk.CollectionConverters._
import scala.util.Using

import munit.{FunSuite, Location}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileStatus, Path, RawLocalFileSystem}
import org.apache.hadoop.fs.permission.FsPermission
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.connector.write.{DataWriter, WriterCommitMessage}
import org.apache.spark.sql.types.{IntegerType, StructField, StructType}
import org.apache.spark.util.SerializableConfiguration

class ToonDataSourceV2CommitTest extends FunSuite {

  private val schema = StructType(Seq(StructField("id", IntegerType)))

  private val conf: Configuration = {
    val c = new Configuration()
    c.set("fs.file.impl", classOf[PlainLocalFileSystem].getName)
    c.setBoolean("fs.file.impl.disable.cache", true)
    c
  }

  private def withOutput[A](f: JPath => A): A =
    Using.resource(TempDirectory(Files.createTempDirectory("toon-ds-v2-commit").toFile))(d =>
      f(d.file.toPath)
    )

  private def write(output: JPath, queryId: String): ToonBatchWrite =
    new ToonBatchWrite(queryId, output.toUri.toString, "rows", 1, schema, conf)

  // One task attempt that has written its rows, one file each, and has not committed yet
  private def attempt(output: JPath, queryId: String, partition: Int, taskId: Long)(
      ids: Int*
  ): DataWriter[InternalRow] = {
    val serializableConf = new SerializableConfiguration(conf)
    val writer =
      new ToonDataWriterFactory(output.toUri.toString, queryId, "rows", 1, schema, serializableConf)
        .createWriter(partition, taskId)
    ids.foreach(id => writer.write(InternalRow(id)))
    writer
  }

  private def entries(dir: JPath): List[JPath] =
    if (!Files.exists(dir)) Nil
    else Using.resource(Files.list(dir))(_.iterator().asScala.toList)

  private def files(dir: JPath): List[JPath] = entries(dir).filter(Files.isRegularFile(_))

  // All that the commit left in the output, directories too
  private def published(output: JPath): List[String] =
    entries(output).map(_.getFileName.toString).filterNot(_ == "_temporary")

  private def documents(dir: JPath): List[String] = files(dir).map(Files.readString(_)).sorted

  private def staging(output: JPath, queryId: String): JPath =
    output.resolve("_temporary").resolve(queryId)

  private def document(id: Int): String = s"rows[1]{id}:\n  $id"

  test("a commit moves the files of the committed attempt only") {
    withOutput { output =>
      // the first attempt of partition 3 wrote two rows and its executor died; the retry wrote all
      // three
      attempt(output, "query", partition = 3, taskId = 100)(1, 2)
      val winner = attempt(output, "query", partition = 3, taskId = 101)(1, 2, 3).commit()
      assertEquals(files(staging(output, "query")).size, 5, "the attempts share no file")
      attempt(output, "other", partition = 0, taskId = 7)(9)

      write(output, "query").commit(Array(winner))

      assertEquals(documents(output), List(1, 2, 3).map(document))
      assert(!Files.exists(staging(output, "query")), "the staging directory is removed")
      assertEquals(documents(staging(output, "other")), List(document(9)), "another query's files")
    }
  }

  test("a commit moves the files of every partition") {
    withOutput { output =>
      val messages = Array(
        attempt(output, "query", partition = 0, taskId = 0)(1, 2).commit(),
        attempt(output, "query", partition = 1, taskId = 1)().commit(),
        attempt(output, "query", partition = 2, taskId = 2)(3).commit(),
      )

      write(output, "query").commit(messages)

      assertEquals(documents(output), List(1, 2, 3).map(document))
    }
  }

  test("an append from another application keeps the files of the first one") {
    withOutput { output =>
      // partition and task ids start at 0 again in every application, only the query id differs
      Seq("first" -> 1, "second" -> 2).foreach {
        case (queryId, id) =>
          val message = attempt(output, queryId, partition = 0, taskId = 0)(id).commit()
          write(output, queryId).commit(Array(message))
      }

      assertEquals(documents(output), List(1, 2).map(document))
    }
  }

  test("a commit without files adds nothing to the output") {
    withOutput { output =>
      write(output, "never-staged").commit(Array.empty)
      assertEquals(published(output), Nil)

      attempt(output, "query", partition = 0, taskId = 0)(1)
      write(output, "query").commit(Array.empty)
      assertEquals(published(output), Nil)
      assert(!Files.exists(staging(output, "query")), "the staging directory is removed")
    }
  }

  // Each case adds one bad entry after a good one, which must not be moved either
  private def rejects(name: String, reason: String)(
      bad: JPath => WriterCommitMessage
  )(implicit loc: Location): Unit =
    test(s"a commit moves nothing when $name") {
      withOutput { output =>
        val good = attempt(output, "query", partition = 0, taskId = 0)(1).commit()
        val message = bad(output)

        val failure = intercept[IllegalArgumentException] {
          write(output, "query").commit(Array(good, message))
        }

        assert(failure.getMessage.contains(reason), failure.getMessage)
        assertEquals(published(output), Nil)
      }
    }

  private def message(files: JPath*): WriterCommitMessage =
    ToonWriterCommitMessage(files.map(_.toUri.toString).toArray)

  rejects("a message is not from this writer", "Unknown commit message")(_ =>
    new WriterCommitMessage {}
  )

  rejects("a message is null", "Unknown commit message")(_ => null)

  rejects("a file is in another query's staging directory", "is not in the staging directory")(
    output => attempt(output, "other", partition = 1, taskId = 1)(2).commit()
  )

  rejects("a path leaves the staging directory", "is not in the staging directory")(output =>
    ToonWriterCommitMessage(Array(s"${staging(output, "query").toUri}/../other/part-1-1-0.toon"))
  )

  rejects("a file is listed twice", "is listed twice")(output =>
    message(files(staging(output, "query")): _*)
  )

  rejects("a listed file is missing", "is missing or not a regular file")(output =>
    message(staging(output, "query").resolve("part-1-1-0.toon"))
  )

  rejects("a directory took the place of a listed file", "is missing or not a regular file") {
    output =>
      val before = files(staging(output, "query"))
      val committed = attempt(output, "query", partition = 1, taskId = 1)(2).commit()
      files(staging(output, "query")).diff(before).foreach { file =>
        Files.delete(file)
        Files.createDirectory(file)
        Files.writeString(file.resolve("orphan.toon"), document(2))
      }
      committed
  }

  private def partialFailConf(
      token: String,
      failOnRenameNumber: Int,
      failOutputDelete: Boolean = false,
      publishBeforeThrowOnFail: Boolean = false,
      failDestinationExistsCheckOnCall: Option[Int] = None,
      failStagingDelete: Boolean = false,
  ): Configuration = {
    PartialFailPlainLocalFileSystem.register(
      token,
      failOnRenameNumber,
      failOutputDelete,
      publishBeforeThrowOnFail,
      failDestinationExistsCheckOnCall,
      failStagingDelete,
    )
    val c = new Configuration()
    c.set("fs.file.impl", classOf[PartialFailPlainLocalFileSystem].getName)
    c.setBoolean("fs.file.impl.disable.cache", true)
    c.set(PartialFailPlainLocalFileSystem.TokenKey, token)
    c
  }

  test(
    "a commit failing on the second rename rolls back the first file, preserves unrelated files, and retries cleanly"
  ) {
    withOutput { output =>
      val earlierMsg = attempt(output, "earlier", partition = 0, taskId = 0)(0).commit()
      write(output, "earlier").commit(Array(earlierMsg))

      val unrelated = output.resolve("notes.txt")
      Files.writeString(unrelated, "unrelated-content")

      val msg1 = attempt(output, "failing", partition = 0, taskId = 0)(1).commit()
      val msg2 = attempt(output, "failing", partition = 1, taskId = 1)(2).commit()
      val otherStaged = attempt(output, "other", partition = 0, taskId = 0)(9).commit()
      assert(otherStaged != null)

      val token = UUID.randomUUID().toString
      val faultyConf = partialFailConf(token, failOnRenameNumber = 2)
      try {
        val failure = intercept[IllegalArgumentException] {
          new ToonBatchWrite(
            "failing",
            output.toUri.toString,
            "rows",
            1,
            schema,
            faultyConf,
          ).commit(Array(msg1, msg2))
        }
        assert(failure.getMessage.contains("Failed to rename"), failure.getMessage)
        assertEquals(PartialFailPlainLocalFileSystem.renameCount(token), 2)

        assertEquals(
          files(output).filter(_.getFileName.toString.endsWith(".toon")).map(Files.readString(_)),
          List(document(0)),
          "first moved file of the failing commit must be rolled back",
        )
        assertEquals(Files.readString(unrelated), "unrelated-content")
        assert(
          !Files.exists(staging(output, "failing")),
          "failed query staging directory is removed",
        )
        assertEquals(
          documents(staging(output, "other")),
          List(document(9)),
          "other query staging stays untouched",
        )

        // Safe retry with a fresh queryId publishes all rows once alongside earlier data.
        val retry1 = attempt(output, "retry", partition = 0, taskId = 0)(1).commit()
        val retry2 = attempt(output, "retry", partition = 1, taskId = 1)(2).commit()
        write(output, "retry").commit(Array(retry1, retry2))

        assertEquals(
          files(
            output
          ).filter(_.getFileName.toString.endsWith(".toon")).map(Files.readString(_)).sorted,
          List(0, 1, 2).map(document),
        )
        assertEquals(Files.readString(unrelated), "unrelated-content")
      } finally PartialFailPlainLocalFileSystem.unregister(token)
    }
  }

  test(
    "a rollback delete failure surfaces as a suppressed error without hiding the rename failure"
  ) {
    withOutput { output =>
      val unrelated = output.resolve("notes.txt")
      Files.writeString(unrelated, "unrelated-content")

      val msg1 = attempt(output, "failing", partition = 0, taskId = 0)(1).commit()
      val msg2 = attempt(output, "failing", partition = 1, taskId = 1)(2).commit()

      val token = UUID.randomUUID().toString
      val faultyConf = partialFailConf(token, failOnRenameNumber = 2, failOutputDelete = true)
      try {
        val failure = intercept[IllegalArgumentException] {
          new ToonBatchWrite(
            "failing",
            output.toUri.toString,
            "rows",
            1,
            schema,
            faultyConf,
          ).commit(Array(msg1, msg2))
        }
        assert(failure.getMessage.contains("Failed to rename"), failure.getMessage)
        assert(
          failure.getSuppressed.exists(
            _.getMessage.contains("Failed to roll back partial commit file")
          ),
          failure.getSuppressed.map(_.getMessage).mkString("\n"),
        )
        assert(!Files.exists(staging(output, "failing")), "staging directory is still cleaned up")
        assertEquals(Files.readString(unrelated), "unrelated-content")
      } finally PartialFailPlainLocalFileSystem.unregister(token)
    }
  }

  test(
    "when the second rename publishes its destination and then throws, owned output is rolled back"
  ) {
    withOutput { output =>
      val earlierMsg = attempt(output, "earlier", partition = 0, taskId = 0)(0).commit()
      write(output, "earlier").commit(Array(earlierMsg))

      val msg1 = attempt(output, "failing-throw", partition = 0, taskId = 0)(1).commit()
      val msg2 = attempt(output, "failing-throw", partition = 1, taskId = 1)(2).commit()

      val token = UUID.randomUUID().toString
      val faultyConf = partialFailConf(
        token,
        failOnRenameNumber = 2,
        publishBeforeThrowOnFail = true,
      )
      try {
        val failure = intercept[IllegalArgumentException] {
          new ToonBatchWrite(
            "failing-throw",
            output.toUri.toString,
            "rows",
            1,
            schema,
            faultyConf,
          ).commit(Array(msg1, msg2))
        }
        assert(failure.getMessage.contains("Failed to rename"), failure.getMessage)
        assert(failure.getCause.isInstanceOf[IOException], s"unexpected cause: ${failure.getCause}")
        assertEquals(
          files(output).filter(_.getFileName.toString.endsWith(".toon")).map(Files.readString(_)),
          List(document(0)),
          "both moved files must be rolled back when destination ownership is established",
        )
        assert(!Files.exists(staging(output, "failing-throw")))
      } finally PartialFailPlainLocalFileSystem.unregister(token)
    }
  }

  test("pre-existing output destination is rejected before moving any file and never rolled back") {
    withOutput { output =>
      val msg1 = attempt(output, "dup-dest", partition = 0, taskId = 0)(1).commit()
      val msg2 = attempt(output, "dup-dest", partition = 1, taskId = 1)(2).commit()

      // Occupy the first destination beforehand, simulating a pre-existing file that rename would
      // overwrite.
      val preExisting = output.resolve("part-0-0-dup-dest-0.toon")
      Files.writeString(preExisting, document(99))

      val token = UUID.randomUUID().toString
      val faultyConf = partialFailConf(token, failOnRenameNumber = 2)
      try {
        val failure = intercept[IllegalArgumentException] {
          new ToonBatchWrite(
            "dup-dest",
            output.toUri.toString,
            "rows",
            1,
            schema,
            faultyConf,
          ).commit(Array(msg1, msg2))
        }
        assert(failure.getMessage.contains("Destination already exists"), failure.getMessage)
        assertEquals(PartialFailPlainLocalFileSystem.renameCount(token), 0)
        assertEquals(Files.readString(preExisting), document(99))
        assertEquals(documents(output), List(document(99)))
        assert(!Files.exists(staging(output, "dup-dest")))
      } finally PartialFailPlainLocalFileSystem.unregister(token)
    }
  }

  test("unverifiable destination before moves fails without renaming any file") {
    withOutput { output =>
      val msg1 = attempt(output, "unverifiable-pre", partition = 0, taskId = 0)(1).commit()
      val msg2 = attempt(output, "unverifiable-pre", partition = 1, taskId = 1)(2).commit()

      val token = UUID.randomUUID().toString
      val faultyConf = partialFailConf(
        token,
        failOnRenameNumber = 0,
        failDestinationExistsCheckOnCall = Some(1),
      )
      try {
        val failure = intercept[IllegalArgumentException] {
          new ToonBatchWrite(
            "unverifiable-pre",
            output.toUri.toString,
            "rows",
            1,
            schema,
            faultyConf,
          ).commit(Array(msg1, msg2))
        }
        assert(failure.getMessage.contains("Failed to check destination"), failure.getMessage)
        assertEquals(PartialFailPlainLocalFileSystem.renameCount(token), 0)
        assertEquals(published(output), Nil)
      } finally PartialFailPlainLocalFileSystem.unregister(token)
    }
  }

  test(
    "when destination verification fails mid-loop, already moved files are rolled back and destination is reported"
  ) {
    withOutput { output =>
      val msg1 = attempt(output, "unowned", partition = 0, taskId = 0)(1).commit()
      val msg2 = attempt(output, "unowned", partition = 1, taskId = 1)(2).commit()

      val token = UUID.randomUUID().toString
      // First exists(move2.to) call (pre-check) passes; second call (right before rename 2) fails.
      val faultyConf = partialFailConf(
        token,
        failOnRenameNumber = 0,
        failDestinationExistsCheckOnCall = Some(2),
      )
      try {
        val failure = intercept[IllegalArgumentException] {
          new ToonBatchWrite(
            "unowned",
            output.toUri.toString,
            "rows",
            1,
            schema,
            faultyConf,
          ).commit(Array(msg1, msg2))
        }
        assert(
          failure.getMessage.contains("must be checked before retrying append"),
          failure.getMessage,
        )
        assertEquals(PartialFailPlainLocalFileSystem.renameCount(token), 1)
        assertEquals(
          files(output).filter(_.getFileName.toString.endsWith(".toon")),
          Nil,
          "file 1 is rolled back and file 2 rename was never attempted",
        )
      } finally PartialFailPlainLocalFileSystem.unregister(token)
    }
  }

  test(
    "when all renames succeed but staging cleanup returns false, commit succeeds and keeps published files"
  ) {
    withOutput { output =>
      val msg1 = attempt(output, "cleanup-only", partition = 0, taskId = 0)(1).commit()
      val msg2 = attempt(output, "cleanup-only", partition = 1, taskId = 1)(2).commit()

      val token = UUID.randomUUID().toString
      val faultyConf = partialFailConf(
        token,
        failOnRenameNumber = 0,
        failStagingDelete = true,
      )
      try {
        new ToonBatchWrite(
          "cleanup-only",
          output.toUri.toString,
          "rows",
          1,
          schema,
          faultyConf,
        ).commit(Array(msg1, msg2))

        assertEquals(PartialFailPlainLocalFileSystem.renameCount(token), 2)
        assertEquals(
          files(
            output
          ).filter(_.getFileName.toString.endsWith(".toon")).map(Files.readString(_)).sorted,
          List(document(1), document(2)),
          "published files must remain intact and commit must not trigger a duplicate retry",
        )
        assert(Files.exists(staging(output, "cleanup-only")), "leftover staging stayed")
      } finally PartialFailPlainLocalFileSystem.unregister(token)
    }
  }

  test("a false return from staging delete while staging still exists attaches a cleanup failure") {
    withOutput { output =>
      val msg1 = attempt(output, "staging-stuck", partition = 0, taskId = 0)(1).commit()
      val msg2 = attempt(output, "staging-stuck", partition = 1, taskId = 1)(2).commit()

      val token = UUID.randomUUID().toString
      val faultyConf = partialFailConf(
        token,
        failOnRenameNumber = 2,
        failStagingDelete = true,
      )
      try {
        val commitFailure = intercept[IllegalArgumentException] {
          new ToonBatchWrite(
            "staging-stuck",
            output.toUri.toString,
            "rows",
            1,
            schema,
            faultyConf,
          ).commit(Array(msg1, msg2))
        }
        assert(commitFailure.getMessage.contains("Failed to rename"), commitFailure.getMessage)
        assert(
          commitFailure.getSuppressed.exists(
            _.getMessage.contains("Failed to clean up staging directory")
          ),
          commitFailure.getSuppressed.map(_.getMessage).mkString("\n"),
        )
        assert(Files.exists(staging(output, "staging-stuck")), "staging directory stayed in place")

        val abortFailure = intercept[IllegalArgumentException] {
          new ToonBatchWrite(
            "staging-stuck",
            output.toUri.toString,
            "rows",
            1,
            schema,
            faultyConf,
          ).abort(Array(msg1, msg2))
        }
        assert(
          abortFailure.getMessage.contains("Failed to clean up staging directory"),
          abortFailure.getMessage,
        )
      } finally PartialFailPlainLocalFileSystem.unregister(token)
    }
  }

}

// The local disk without the two calls that need Hadoop's native library on Windows
class PlainLocalFileSystem extends RawLocalFileSystem {

  override def listStatus(path: Path): Array[FileStatus] =
    pathToFile(path).listFiles().map(file => getFileStatus(new Path(path, file.getName)))

  override def setPermission(path: Path, permission: FsPermission): Unit = ()

}

final private[datasource] class PartialFailPlainLocalFileSystem extends PlainLocalFileSystem {

  override def exists(f: Path): Boolean =
    if (
        f.getName.endsWith(".toon") &&
        f.getParent != null &&
        f.getParent.getName != "_temporary" &&
        PartialFailPlainLocalFileSystem.shouldFailExistsCheck(tokenOpt, f)
    ) {
      throw new IOException(s"Simulated exists failure for $f")
    } else super.exists(f)

  override def rename(src: Path, dst: Path): Boolean = {
    val isCommitMove = dst.getName.endsWith(".toon") && dst.getParent != null &&
      dst.getParent.getName != "_temporary"
    if (!isCommitMove) {
      super.rename(src, dst)
    } else if (PartialFailPlainLocalFileSystem.shouldFailRename(tokenOpt)) {
      if (PartialFailPlainLocalFileSystem.shouldPublishBeforeThrow(tokenOpt)) {
        super.rename(src, dst)
        throw new IOException(s"Simulated post-publish failure for $dst")
      } else {
        false
      }
    } else {
      super.rename(src, dst)
    }
  }

  override def delete(path: Path, recursive: Boolean): Boolean = {
    val isRolledBackFile =
      !recursive && path.getName.endsWith(".toon") && path.getParent != null &&
        Option(path.getParent.getParent).forall(_.getName != "_temporary")
    val isStagingDir =
      recursive && path.getParent != null && path.getParent.getName == "_temporary"
    val failOutput =
      isRolledBackFile && PartialFailPlainLocalFileSystem.shouldFailDelete(tokenOpt)
    val failStaging =
      isStagingDir && PartialFailPlainLocalFileSystem.shouldFailStagingDelete(tokenOpt)
    if (failOutput || failStaging) false else super.delete(path, recursive)
  }

  private def tokenOpt: Option[String] =
    Option(getConf).flatMap(c => Option(c.get(PartialFailPlainLocalFileSystem.TokenKey)))

}

private[datasource] object PartialFailPlainLocalFileSystem {

  val TokenKey = "toon4s.test.commitfail.token"

  final private case class State(
      failOnRenameNumber: Int,
      failOutputDelete: Boolean,
      publishBeforeThrowOnFail: Boolean,
      failDestinationExistsCheckOnCall: Option[Int],
      failStagingDelete: Boolean,
      counter: AtomicInteger,
      failedExistsCount: AtomicInteger,
  )

  private val states = new ConcurrentHashMap[String, State]()

  def register(
      token: String,
      failOnRenameNumber: Int,
      failOutputDelete: Boolean,
      publishBeforeThrowOnFail: Boolean,
      failDestinationExistsCheckOnCall: Option[Int],
      failStagingDelete: Boolean,
  ): Unit =
    states.put(
      token,
      State(
        failOnRenameNumber,
        failOutputDelete,
        publishBeforeThrowOnFail,
        failDestinationExistsCheckOnCall,
        failStagingDelete,
        new AtomicInteger(0),
        new AtomicInteger(0),
      ),
    ): Unit

  def unregister(token: String): Unit =
    states.remove(token): Unit

  def renameCount(token: String): Int =
    Option(states.get(token)).map(_.counter.get()).getOrElse(0)

  def shouldFailRename(tokenOpt: Option[String]): Boolean =
    tokenOpt.flatMap(t => Option(states.get(t))).exists { state =>
      state.counter.incrementAndGet() == state.failOnRenameNumber
    }

  def shouldPublishBeforeThrow(tokenOpt: Option[String]): Boolean =
    tokenOpt.flatMap(t => Option(states.get(t))).exists(_.publishBeforeThrowOnFail)

  def shouldFailExistsCheck(tokenOpt: Option[String], path: Path): Boolean =
    tokenOpt.flatMap(t => Option(states.get(t))).exists { state =>
      state.failDestinationExistsCheckOnCall.exists { targetCall =>
        path.getName.contains("-1-") && state.failedExistsCount.incrementAndGet() == targetCall
      }
    }

  def shouldFailDelete(tokenOpt: Option[String]): Boolean =
    tokenOpt.flatMap(t => Option(states.get(t))).exists(_.failOutputDelete)

  def shouldFailStagingDelete(tokenOpt: Option[String]): Boolean =
    tokenOpt.flatMap(t => Option(states.get(t))).exists(_.failStagingDelete)

}
