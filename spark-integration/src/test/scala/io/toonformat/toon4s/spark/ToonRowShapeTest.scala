package io.toonformat.toon4s.spark

import scala.jdk.CollectionConverters._

import io.toonformat.toon4s.spark.SparkToonOps._
import io.toonformat.toon4s.spark.testkit.SparkTestSuite
import org.apache.spark.sql.Row
import org.apache.spark.sql.types._

/** Which documents `fromToon` reads rows from, and which it rejects instead of losing data. */
class ToonRowShapeTest extends SparkTestSuite {

  private val schema = StructType(Seq(
    StructField("id", IntegerType),
    StructField("name", StringType),
  ))

  private def rows(documents: String*): List[Row] =
    SparkToonOps.fromToon(documents.toVector, schema)(spark) match {
    case Right(df)   => df.take(100).toList
    case Left(error) => fail(error.message)
    }

  private def failure(documents: String*): String = {
    val error = intercept[Exception](rows(documents: _*))
    Iterator
      .iterate[Throwable](error)(_.getCause)
      .takeWhile(_ != null)
      .flatMap(e => Option(e.getMessage))
      .mkString("\n")
  }

  private val ada = Row(1, "Ada")

  private val bob = Row(2, "Bob")

  test("rows come from a root array, a wrapped one, or a deeper one") {
    assertEquals(rows("[2]{id,name}:\n  1,Ada\n  2,Bob"), List(ada, bob))
    assertEquals(rows("users[2]{id,name}:\n  1,Ada\n  2,Bob"), List(ada, bob))
    assertEquals(rows("page:\n  users[1]{id,name}:\n    1,Ada"), List(ada))
  }

  test("fields beside the row array do not matter, unless they could hold rows too") {
    assertEquals(
      rows("total: 1\ntags[2]: a,b\nusers[1]{id,name}:\n  1,Ada\nsource:\n  system: crm"),
      List(ada),
    )
  }

  test("an empty array has no rows") {
    assertEquals(rows("[0]:"), Nil)
    assertEquals(rows("users[0]:"), Nil)
    assertEquals(rows("users[0]:", "users[1]{id,name}:\n  2,Bob"), List(bob))
  }

  test("what toToon writes is read back, with no rows and with arrays inside the rows") {
    val orders = ArrayType(StructType(Seq(StructField("sku", StringType))))
    val nested = StructType(Seq(StructField("id", IntegerType), StructField("orders", orders)))
    val data = List(Row(1, Seq(Row("a"), Row("b"))), Row(2, Seq(Row("c"))))

    def roundTrip(rows: List[Row]): Either[Any, List[Row]] = for {
      documents <- spark.createDataFrame(rows.asJava, nested).coalesce(1).toToon(key = "data")
      df <- SparkToonOps.fromToon(documents, nested)(spark)
    } yield df.take(100).toList

    assertEquals(roundTrip(data), Right(data))
    assertEquals(roundTrip(Nil), Right(Nil))
  }

  test("a document with no array of objects fails the action") {
    val documents = List(
      "42",
      "hello",
      "[3]: 1,2,3",
      "tags[2]: a,b",
      "users[2]:\n  - id: 1\n    name: Ada\n  - 7",
      "id: 1\nname: Ada",
      "",
    )
    documents.foreach { document =>
      val message = failure(document)
      assert(message.contains("TOON document has no array of row objects"), s"[$document] $message")
    }
  }

  test("a document with several arrays of objects fails and names them") {
    val message =
      failure("users[1]{id,name}:\n  1,Ada\npage:\n  admins[1]{id,name}:\n    2,Bob")
    assert(
      message.contains(
        "TOON document has more than one array that could hold the rows: users, page.admins"
      ),
      message,
    )
    assert(failure("users[1]{id,name}:\n  1,Ada\nerrors[0]:").contains("users, errors"))
  }

  test("one bad document fails the read, even next to good ones") {
    val message = failure("users[1]{id,name}:\n  1,Ada", "tags[2]: a,b")
    assert(message.contains("TOON document has no array of row objects"), message)
  }

}
