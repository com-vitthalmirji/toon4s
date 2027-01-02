package io.toonformat.toon4s
package internal

import scala.annotation.tailrec
import scala.collection.immutable.VectorMap

import io.toonformat.toon4s.JsonValue._
import io.toonformat.toon4s.decode.parsers.ArrayHeaderInfo
import io.toonformat.toon4s.encode.Primitives
import io.toonformat.toon4s.error.{ErrorLocation, MessageText}

/**
 * Shared recursive tabular column layout used by encoding, decoding, and streaming paths.
 *
 * All tree inference, formatting, flattening, and materialization operations use immutable state
 * and explicit-stack tail recursion so arbitrary nesting depths never exhaust the JVM call stack.
 */
sealed private[toon4s] trait TabularField {

  def name: String

  def quoted: Boolean

}

private[toon4s] object TabularField {

  final case class Leaf(name: String, quoted: Boolean = false) extends TabularField

  final case class Group(name: String, children: Vector[TabularField], quoted: Boolean = false)
      extends TabularField

}

final private[toon4s] case class ParsedTabularHeader(
    info: ArrayHeaderInfo,
    fields: Vector[TabularField],
    hasExplicitFields: Boolean,
)

/** The values after the colon of a header, and where they start in the document. */
final private[toon4s] case class InlineValues(text: String, at: ErrorLocation)

private[toon4s] object TabularLayout {

  sealed private trait FormatToken

  final private case class FField(field: TabularField) extends FormatToken

  final private case class FDelim(delim: Char) extends FormatToken

  private case object FOpen extends FormatToken

  private case object FClose extends FormatToken

  final private case class InferFrame(
      keys: Vector[String],
      objs: Vector[JObj],
      idx: Int,
      built: Vector[TabularField],
      groupKey: String,
  )

  final private case class MaterializeFrame(
      fields: Vector[TabularField],
      nextIdx: Int,
      acc: VectorMap[String, JsonValue],
      groupKey: String,
  )

  /** Total number of leaf columns in depth-first pre-order. */
  def leafCount(fields: Vector[TabularField]): Int = {
    @tailrec
    def loop(pending: List[TabularField], acc: Int): Int = pending match {
    case Nil                                    => acc
    case TabularField.Leaf(_, _) :: tail        => loop(tail, acc + 1)
    case TabularField.Group(_, kids, _) :: tail => loop(kids.toList ::: tail, acc)
    }
    loop(fields.toList, 0)
  }

  /** Flattened leaf field names in depth-first pre-order. */
  def leafNames(fields: Vector[TabularField]): List[String] = {
    @tailrec
    def loop(pending: List[TabularField], acc: List[String]): List[String] = pending match {
    case Nil                                    => acc.reverse
    case TabularField.Leaf(name, _) :: tail     => loop(tail, name :: acc)
    case TabularField.Group(_, kids, _) :: tail => loop(kids.toList ::: tail, acc)
    }
    loop(fields.toList, Nil)
  }

  /** Format a field layout into `{f1,g{f2,f3}}` using the active header delimiter. */
  def formatFields(fields: Vector[TabularField], delimiter: Delimiter): String = {
    if (fields.isEmpty) ""
    else {
      val sb = new StringBuilder(64)

      def interleave(fs: Vector[TabularField]): List[FormatToken] = {
        val builder = List.newBuilder[FormatToken]
        var i = 0
        while (i < fs.length) {
          if (i > 0) builder += FDelim(delimiter.char)
          builder += FField(fs(i))
          i += 1
        }
        builder.result()
      }

      @tailrec
      def loop(stack: List[FormatToken]): Unit = stack match {
      case Nil                => ()
      case FDelim(ch) :: tail =>
        sb.append(ch)
        loop(tail)
      case FOpen :: tail =>
        sb.append('{')
        loop(tail)
      case FClose :: tail =>
        sb.append('}')
        loop(tail)
      case FField(TabularField.Leaf(name, _)) :: tail =>
        sb.append(Primitives.encodeKey(name))
        loop(tail)
      case FField(TabularField.Group(name, children, _)) :: tail =>
        sb.append(Primitives.encodeKey(name))
        loop(FOpen :: interleave(children) ::: (FClose :: tail))
      }

      loop(FOpen :: interleave(fields) ::: List(FClose))
      sb.result()
    }
  }

  /**
   * Infer a recursive tabular layout from a non-empty vector of object rows.
   *
   * Returns `Some(layout)` when all rows are non-empty objects sharing the same key set at every
   * level, and every column converges either to uniform primitives across all rows or uniform
   * non-empty objects (recursively). Row 0 defines key encounter order at each level.
   */
  def infer(rows: Vector[JObj]): Option[Vector[TabularField]] = {
    if (rows.isEmpty || rows.exists(_.value.isEmpty)) return None

    def allSameKeys(keys: Vector[String], objs: Vector[JObj]): Boolean = {
      val expectedSize = keys.length
      var i = 1
      var ok = true
      while (ok && i < objs.length) {
        val m = objs(i).value
        if (m.size != expectedSize) ok = false
        else {
          var j = 0
          while (ok && j < expectedSize) {
            if (!m.contains(keys(j))) ok = false
            j += 1
          }
        }
        i += 1
      }
      ok
    }

    def isPrimitive(v: JsonValue): Boolean = v match {
    case _: JObj   => false
    case _: JArray => false
    case _         => true
    }

    @tailrec
    def loop(
        keys: Vector[String],
        objs: Vector[JObj],
        idx: Int,
        built: Vector[TabularField],
        parents: List[InferFrame],
    ): Option[Vector[TabularField]] = {
      if (idx >= keys.length) {
        parents match {
        case Nil                                                      => Some(built)
        case InferFrame(pKeys, pObjs, pNextIdx, pBuilt, gKey) :: rest =>
          val group = TabularField.Group(gKey, built)
          loop(pKeys, pObjs, pNextIdx, pBuilt :+ group, rest)
        }
      } else {
        val key = keys(idx)
        objs(0).value(key) match {
        case _: JArray => None
        case _: JObj   =>
          val nested = Vector.newBuilder[JObj]
          var i = 0
          var ok = true
          while (ok && i < objs.length) {
            objs(i).value(key) match {
            case sub: JObj if sub.value.nonEmpty => nested += sub
            case _                               => ok = false
            }
            i += 1
          }
          if (!ok) None
          else {
            val subObjs = nested.result()
            val subKeys = subObjs(0).value.keys.toVector
            if (!allSameKeys(subKeys, subObjs)) None
            else {
              val frame = InferFrame(keys, objs, idx + 1, built, key)
              loop(subKeys, subObjs, 0, Vector.empty, frame :: parents)
            }
          }
        case _ =>
          var i = 1
          var ok = true
          while (ok && i < objs.length) {
            if (!isPrimitive(objs(i).value(key))) ok = false
            i += 1
          }
          if (!ok) None
          else loop(keys, objs, idx + 1, built :+ TabularField.Leaf(key), parents)
        }
      }
    }

    val rootKeys = rows(0).value.keys.toVector
    if (!allSameKeys(rootKeys, rows)) None
    else loop(rootKeys, rows, 0, Vector.empty, Nil)
  }

  /** Extract leaf cell values from a row object in depth-first pre-order matching `fields`. */
  def extractRowCells(row: JObj, fields: Vector[TabularField]): Vector[JsonValue] = {
    val out = Vector.newBuilder[JsonValue]

    @tailrec
    def loop(pending: List[(JObj, TabularField)]): Vector[JsonValue] = pending match {
    case Nil                                       => out.result()
    case (obj, TabularField.Leaf(name, _)) :: tail =>
      out += obj.value(name)
      loop(tail)
    case (obj, TabularField.Group(name, children, _)) :: tail =>
      obj.value(name) match {
      case sub: JObj =>
        val next = children.iterator.map(child => (sub, child)).toList
        loop(next ::: tail)
      case other =>
        throw new IllegalStateException(
          s"Expected nested object for tabular group '$name', got ${MessageText.kindOf(other)}"
        )
      }
    }

    loop(fields.iterator.map(field => (row, field)).toList)
  }

  /**
   * Reconstruct a nested `JObj` from flat leaf cell values matching `fields` in depth-first order.
   *
   * Precondition: `values.length == leafCount(fields)`.
   */
  def materializeRow(
      values: Vector[JsonValue],
      fields: Vector[TabularField],
      encodeKey: (String, Boolean) => String = (name, _) => name,
  ): JObj = {
    @tailrec
    def loop(
        currentFields: Vector[TabularField],
        idx: Int,
        acc: VectorMap[String, JsonValue],
        valIdx: Int,
        parents: List[MaterializeFrame],
    ): JObj = {
      if (idx >= currentFields.length) {
        parents match {
        case Nil                                                     => JObj(acc)
        case MaterializeFrame(pFields, pNextIdx, pAcc, gKey) :: rest =>
          loop(pFields, pNextIdx, pAcc + (gKey -> JObj(acc)), valIdx, rest)
        }
      } else {
        currentFields(idx) match {
        case TabularField.Leaf(name, quoted) =>
          val storedKey = encodeKey(name, quoted)
          loop(currentFields, idx + 1, acc + (storedKey -> values(valIdx)), valIdx + 1, parents)
        case TabularField.Group(name, children, quoted) =>
          val storedKey = encodeKey(name, quoted)
          val frame = MaterializeFrame(currentFields, idx + 1, acc, storedKey)
          loop(children, 0, VectorMap.empty, valIdx, frame :: parents)
        }
      }
    }

    loop(fields, 0, VectorMap.empty, 0, Nil)
  }

}
