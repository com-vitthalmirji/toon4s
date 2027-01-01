package io.toonformat.toon4s.error

import scala.collection.immutable.VectorMap

import io.toonformat.toon4s.JsonValue
import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.codec.Decoder
import munit.FunSuite

class DerivedErrorMessageSpec extends FunSuite {

  case class Address(zip: Int) derives Decoder

  case class User(name: String, address: Address) derives Decoder

  case class Users(users: List[User]) derives Decoder

  case class Adult(age: Int) derives Decoder {

    require(age >= 18, s"$age is too young")

  }

  private def obj(fields: (String, JsonValue)*): JsonValue = JObj(VectorMap(fields*))

  private def messageOf(result: Either[DecodeError, Any]): String =
    result.fold(_.message, value => fail(s"expected an error, got $value"))

  test("the field is named, and the value is not quoted") {
    val good = obj("name" -> JString("ada"), "address" -> obj("zip" -> JNumber(1)))
    List(
      obj("name" -> JString("bob"), "address" -> obj("zip" -> JString("secret"))) ->
        "Field 'address': Field 'zip': Expected int, found string",
      obj("name" -> JString("bob"), "address" -> obj()) ->
        "Field 'address': Missing required field 'zip'",
      obj("name" -> good, "address" -> obj()) -> "Field 'name': Expected string, found object",
      JString("secret") -> "Expected object for product, found string",
    ).foreach {
      case (bad, message) =>
        assertEquals(messageOf(Decoder[User].apply(bad)), message)
        assertEquals(
          messageOf(Decoder[Users].apply(obj("users" -> JArray(Vector(good, bad))))),
          s"Field 'users': Item 2: $message",
        )
    }
  }

  test("a constructor that throws gives the class of the exception") {
    assertEquals(
      messageOf(Decoder[Adult].apply(obj("age" -> JNumber(7)))),
      "The constructor failed: unexpected java.lang.IllegalArgumentException",
    )
  }

}
