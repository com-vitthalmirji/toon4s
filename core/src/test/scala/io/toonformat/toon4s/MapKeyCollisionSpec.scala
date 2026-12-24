package io.toonformat.toon4s

import java.io.StringWriter
import java.util.{Arrays, LinkedHashMap}

import scala.collection.immutable.VectorMap

import io.toonformat.toon4s.error.EncodeError
import munit.FunSuite

/** Keys become strings, so two keys of one map must not end up with the same name. */
class MapKeyCollisionSpec extends FunSuite {

  private def javaMap(entries: (Any, Any)*): LinkedHashMap[Any, Any] = {
    val map = new LinkedHashMap[Any, Any]()
    entries.foreach { case (k, v) => map.put(k, v) }
    map
  }

  // the same entries as a Scala map and as a Java one
  private def maps(entries: (Any, Any)*): List[Any] =
    List(VectorMap(entries: _*), javaMap(entries: _*))

  private def encodeTo(value: Any): (Either[EncodeError, Unit], String) = {
    val out = new StringWriter()
    val result = Toon.encodeTo(value, out)
    (result, out.toString)
  }

  private def assertCollision(value: Any, name: String): Unit = {
    val error = EncodeError.Normalization(s"Two keys of a map have the same name \"$name\"")
    assertEquals(Toon.encode(value), Left(error), value.toString)
    assertEquals(encodeTo(value), (Left(error), ""), value.toString)
  }

  test("two keys with the same name are an error, in either order") {
    maps(1 -> "number", "1" -> "text").foreach(assertCollision(_, "1"))
    maps("1" -> "text", 1 -> "number").foreach(assertCollision(_, "1"))
    maps("a" -> 0, true -> 1, "b" -> 2, "true" -> 3).foreach(assertCollision(_, "true"))
  }

  test("a null key and the key \"null\" have the same name") {
    maps((null, 1), "null" -> 2).foreach(assertCollision(_, "null"))
  }

  test("a collision inside a nested value is an error too") {
    maps(1 -> "number", "1" -> "text").foreach {
      map =>
        assertCollision(Map("outer" -> List(Map("inner" -> map))), "1")
        assertCollision(javaMap("outer" -> Arrays.asList(javaMap("inner" -> map))), "1")
    }
  }

  test("the same name in two different maps is not a collision") {
    maps(1 -> Map("1" -> "inner"), 2 -> Map(1 -> "inner")).foreach {
      map =>
        assertEquals(
          Toon.encode(map),
          Right("[2:]{\"1\"}:\n  \"1\": inner\n  \"2\": inner"),
        )
    }
  }

  test("maps whose keys stay apart keep all their values, in order") {
    val expected = "\"3\": c\n\"1\": a\n\"2\": b\nx: d"
    maps(3 -> "c", "1" -> "a", 2L -> "b", 'x' -> "d").foreach {
      map =>
        assertEquals(Toon.encode(map), Right(expected))
        assertEquals(encodeTo(map), (Right(()), expected))
    }
  }

}
