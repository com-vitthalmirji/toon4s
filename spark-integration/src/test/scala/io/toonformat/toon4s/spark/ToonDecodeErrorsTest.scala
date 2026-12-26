package io.toonformat.toon4s.spark

import io.toonformat.toon4s.spark.error.SparkToonError
import io.toonformat.toon4s.spark.testkit.SparkTestSuite
import org.apache.spark.sql.{Dataset, Encoders, Row}
import org.apache.spark.sql.types._

/** `fromToonWithErrors` keeps the good rows; `fromToon` still fails on the first bad document. */
class ToonDecodeErrorsTest extends SparkTestSuite {

  override protected def sparkMaster: String = "local[2]"

  private val schema = StructType(Seq(
    StructField("id", IntegerType),
    StructField("name", StringType),
  ))

  private val ada = "users[1]{id,name}:\n  1,Ada"

  private val bobAndEve = "users[2]{id,name}:\n  2,Bob\n  3,Eve"

  private val missingCell = "users[2]{id,name}:\n  4,Dan\n  5"

  private val noRows = "tags[2]: a,b"

  private def dataset(documents: String*): Dataset[String] =
    spark.createDataset(documents)(Encoders.STRING)

  private def decode(documents: Dataset[String]): ToonDecodeResult =
    SparkToonOps.fromToonDatasetWithErrors(documents, schema)
      .fold(error => fail(s"decode failed: ${error.message}"), identity)

  private def ids(result: ToonDecodeResult): Set[Int] =
    result.rows.take(100).map(_.getInt(0)).toSet

  test("one bad document among good ones: the other rows and one typed error") {
    val result = SparkToonOps.fromToonWithErrors(Vector(ada, missingCell, bobAndEve), schema)(spark)
      .fold(error => fail(s"decode failed: ${error.message}"), identity)

    assertEquals(result.rows.take(100).toList, List(Row(1, "Ada"), Row(2, "Bob"), Row(3, "Eve")))
    assertEquals(result.rows.schema, schema)
    result.errors.take(100).toList match {
    case List(ToonDocumentError(document, error: SparkToonError.DecodingError)) =>
      assertEquals(document, Some(missingCell))
      assert(error.message.contains("TOON decoding failed"), error.message)
    case other => fail(s"expected one DecodingError, got $other")
    }
  }

  test("the default still fails on one bad document") {
    val df = SparkToonOps.fromToon(Vector(ada, missingCell, bobAndEve), schema)(spark)
      .fold(error => fail(s"decode failed: ${error.message}"), identity)
    val causes = Iterator
      .iterate[Throwable](intercept[Exception](df.take(100)))(_.getCause)
      .takeWhile(_ != null)
      .flatMap(e => Option(e.getMessage))
      .mkString("\n")
    assert(causes.contains("TOON decoding failed"), causes)
  }

  test("without bad documents both ways give the same rows") {
    val documents = dataset(ada, bobAndEve)
    val result = decode(documents)
    val default = SparkToonOps.fromToonDataset(documents, schema)
      .fold(error => fail(s"decode failed: ${error.message}"), identity)

    assertEquals(result.rows.take(100).toList, default.take(100).toList)
    assertEquals(result.rows.schema, default.schema)
    assertEquals(result.errors.count(), 0L)
  }

  test("the error still names its document after a shuffle") {
    val good = (1 to 40).map(i => s"users[1]{id,name}:\n  $i,n$i")
    val bad = (1 to 5).map(i => s"users[2]{id,name}:\n  $i,only one row")
    val result = decode(dataset(good ++ bad: _*).repartition(7))

    assertEquals(ids(result), (1 to 40).toSet)
    val errors = result.errors.repartition(3).take(100)
    assertEquals(errors.flatMap(_.document).toList.sorted, bad.toList.sorted)
  }

  test("a document without a clear row array and a null are errors too") {
    val result = decode(dataset(noRows, ada, null))

    assertEquals(ids(result), Set(1))
    val messages = result.errors.take(100).map(e => e.document -> e.error.message).toMap
    assertEquals(
      messages,
      Map(
        Some(noRows) -> "TOON document has no array of row objects",
        None -> "TOON document is null",
      ),
    )
  }

  test("only bad documents give no rows") {
    val result = decode(dataset(missingCell, noRows))
    assertEquals(result.rows.count(), 0L)
    assertEquals(result.errors.count(), 2L)
  }

  test("errors can be saved as columns, a missing document as null") {
    val session = spark
    import session.implicits._
    val table = decode(dataset(ada, noRows, null)).errors
      .map(e => (e.document, e.error.message))
      .toDF("document", "error")

    assertEquals(table.schema("document"), StructField("document", StringType, nullable = true))
    assertEquals(table.select("document").take(100).toList, List(Row(noRows), Row(null)))
  }

}
