/*
 * Copyright 2025 SOFTNETWORK
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package app.softnetwork.elastic.client

import app.softnetwork.elastic.client.HitReading.StoredDates
import app.softnetwork.elastic.sql.{listMapOf, StringValue => SqlString, StringValues}
import app.softnetwork.elastic.sql.query.{MultiSearch, SingleSearch}
import app.softnetwork.elastic.sql.schema.{Column, Schema}

import scala.collection.immutable.ListMap
import scala.collection.mutable.ListBuffer

/** TF-1e -- a write stores a date by its TARGET's type.
  *
  * `INSERT ... SELECT` and `CREATE TABLE ... AS SELECT` write a text the source holds (a keyword, a
  * text, a computed VARCHAR, a GROUP BY or window key) into a path the target indexes as a date
  * ([[indexedAsDate]]) AS A DATE: the text is cast as core reads a text as a date
  * (`ElasticConversion.readTextAsTemporal`, the text arm of `jsonNodeToAny`: 0.25.0's reading of
  * every `_source` text), and the write prints the temporal value as it prints a date column
  * (`mapToJsonNode`). A target that took 0.25.0's write takes this one; any other path keeps the
  * text exact (D-TF-16). `INSERT ... VALUES` keeps its literals (D5).
  *
  * Built ONCE per write: the target's date tree ([[target]], from the index the write already
  * loads: no request is added), then the statement's cast set ([[of]]: that tree minus every path
  * the statement already reads as a date, so a date is never parsed twice). Applied to the FINAL
  * row of every route ([[cast]], `ScrollApi.scrollWithSchema`), only for a write whose cast set is
  * not empty: every other stream is returned as is.
  */
private[client] object WriteDates {

  /** D1 -- whether the target `table` indexes `column` as a date: a `date` / `date_nanos` field
    * (`HitReading.storesDate`), a field that is not an object nor a nested list with a date
    * multi-field (its value is parsed by that date mapping too), or a field whose `copy_to` names a
    * field `table` maps as a date. THE predicate of the target's date tree (#292).
    */
  def indexedAsDate(table: Schema): Column => Boolean =
    column =>
      HitReading.storesDate(column) ||
      (!HitReading.holdsFields(column) && column.multiFields.exists(HitReading.storesDate)) ||
      copiedInto(column).exists(name => table.find(name).exists(HitReading.storesDate))

  /** The fields `column` copies its value into (`copy_to`: one name or a list of names). A name is
    * the SQL `StringValue`, imported as `SqlString`: on Scala 2.12 the client package's own
    * `StringValue` (an aggregate value, `AggregateResult.scala`) hides an explicit import of the
    * SQL one (scala/bug#2458; on 2.13 the import wins).
    */
  private def copiedInto(column: Column): Seq[String] =
    column.options.get("copy_to") match {
      case Some(SqlString(name))     => name :: Nil
      case Some(StringValues(names)) => names.map(_.value)
      case _                         => Nil
    }

  /** D3 -- the date tree of the target `table` (`HitReading.storedDatesOf`, by [[indexedAsDate]]):
    * each path it indexes as a date, at every depth and spelling; `None` when it indexes none.
    * Built once per write.
    */
  def target(table: Schema): Option[StoredDates] =
    Option(HitReading.storedDatesOf(table.columns, indexedAsDate(table)))

  /** D3 -- the cast set of the statement `single` (resolved: its source schema attached) writing
    * into a target whose date tree is `target`: that tree minus each path the statement reads as a
    * date, by its row key --
    *   - a plain column (or each column of `*`) the SOURCE maps as a date (`HitReading.storesDate`,
    *     the predicate of the document plan's date readers), or each date an object column holds
    *     (`HitReading.storedDates`);
    *   - a computed output whose declared type is temporal (its reader ran the parse).
    *
    * `None` when nothing is left to cast, and for a statement without a source schema: its rows
    * read every `_source` text as `jsonNodeToAny` reads it (TF-1a D7). Once per write.
    */
  def of(single: SingleSearch, target: StoredDates): Option[StoredDates] =
    single.schema match {
      case None => None
      case Some(table) =>
        val tree = copyOf(target)
        val aliases = single.fieldAliases
        single.select.fieldsWithComputedAliases.foreach { f =>
          if (HitReading.isStar(f))
            table.columns.foreach(c => subtractRead(tree, aliases.getOrElse(c.name, c.name), c))
          else if (HitReading.isComputed(f)) {
            val key = f.outputName
            if (tree.dates.contains(key) && MultiSearch.fieldType(f, single).sqlType.isTemporal)
              remove(tree, key)
          } else {
            val id = f.identifier
            if (!id.nested && id.name.nonEmpty)
              table.find(id.name).foreach(c => subtractRead(tree, f.outputName, c))
          }
        }
        if (tree.dates.isEmpty) None else Some(tree)
    }

  /** `tree` without the paths the document plan reads as a date for the source column `column`,
    * written under the row key `key`.
    */
  private def subtractRead(tree: StoredDates, key: String, column: Column): Unit =
    if (HitReading.storesDate(column)) remove(tree, key)
    else {
      val read = HitReading.storedDates(column)
      if (read ne null) {
        val it = read.dates.iterator()
        while (it.hasNext) remove(tree, s"$key.${it.next()}")
      }
    }

  /** `tree` without `path`, at every spelling: the path itself, and its rest under each prefix
    * `tree` holds an object for (`obj.in.at`: `in.at` under `obj`, `at` under `obj.in`); an object
    * left without a date is dropped.
    */
  private def remove(tree: StoredDates, path: String): Unit = {
    tree.dates.remove(path)
    var dot = path.indexOf('.')
    while (dot > 0) {
      val prefix = path.substring(0, dot)
      val sub = tree.under.get(prefix)
      if (sub ne null) {
        remove(sub, path.substring(dot + 1))
        if (sub.dates.isEmpty) tree.under.remove(prefix)
      }
      dot = path.indexOf('.', dot + 1)
    }
  }

  /** A deep copy of `tree`: [[of]] never changes the target's own tree. */
  private def copyOf(tree: StoredDates): StoredDates = {
    val under = new java.util.HashMap[String, StoredDates]()
    val it = tree.under.entrySet().iterator()
    while (it.hasNext) {
      val e = it.next()
      under.put(e.getKey, copyOf(e.getValue))
    }
    new StoredDates(new java.util.HashSet[String](tree.dates), under)
  }

  /** D1 -- `row` with each text at a path of `dates` cast (`ElasticConversion.readTextAsTemporal`),
    * a list of texts element by element, a map or a list of maps under an object of `dates` walked
    * the same way; any other value (typed, a number, null, absent) as it is. Every spelling of a
    * path is reached (R8): ONE lookup per entry of `dates` -- each holds a path's every spelling,
    * so the flat `obj.at` the normalizer null-fills and the `obj` holding `{at: text}` are both
    * read. The keys keep their order; `row` itself (`eq`) when nothing changes.
    */
  def cast(row: ListMap[String, Any], dates: StoredDates): ListMap[String, Any] = {
    val changes = changesOf(row, dates)
    if (changes eq null) row else rebuilt(row, changes)
  }

  /** What `tree` changes in `m`: `null` when nothing changes; the changed entry itself, a `(key,
    * value)` pair, when ONE key changes (a write's usual row: no map is allocated, and the pair is
    * the rebuilt row's entry; AC7); from the second change on, a `java.util.HashMap` of each
    * changed key to its new value.
    */
  private def changesOf(m: Map[String, Any], tree: StoredDates): AnyRef = {
    var changes: AnyRef = null
    val di = tree.dates.iterator()
    while (di.hasNext) {
      val key = di.next()
      m.get(key) match {
        case Some(v) =>
          val c = castDate(v)
          if (c.asInstanceOf[AnyRef] ne v.asInstanceOf[AnyRef])
            changes = withChange(changes, key, c)
        case None =>
      }
    }
    if (!tree.under.isEmpty) {
      val ui = tree.under.entrySet().iterator()
      while (ui.hasNext) {
        val e = ui.next()
        m.get(e.getKey) match {
          case Some(v) =>
            val c = castUnder(v, e.getValue)
            if (c.asInstanceOf[AnyRef] ne v.asInstanceOf[AnyRef])
              changes = withChange(changes, e.getKey, c)
          case None =>
        }
      }
    }
    changes
  }

  /** `changes` (held as [[changesOf]] holds them) with `key` changed to `value`. */
  private def withChange(changes: AnyRef, key: String, value: Any): AnyRef =
    changes match {
      case null => (key, value)
      case (first: String, firstValue) =>
        val all = new java.util.HashMap[String, Any]()
        all.put(first, firstValue)
        all.put(key, value)
        all
      case all: java.util.HashMap[_, _] =>
        all.asInstanceOf[java.util.HashMap[String, Any]].put(key, value)
        all
    }

  /** `m` with `changes` applied (held as [[changesOf]] holds them, never `null`), in `m`'s key
    * order.
    */
  private def rebuilt(m: Map[String, Any], changes: AnyRef): ListMap[String, Any] =
    changes match {
      case pair: Tuple2[_, _] =>
        val one = pair.asInstanceOf[(String, Any)]
        val key = one._1
        listMapOf(m.iterator.map(e => if (e._1 == key) one else e))
      case all: java.util.HashMap[_, _] =>
        val byKey = all.asInstanceOf[java.util.HashMap[String, Any]]
        listMapOf(m.iterator.map { e =>
          if (byKey.containsKey(e._1)) e._1 -> byKey.get(e._1) else e
        })
    }

  /** A value at a date path: a text cast, a list element by element; `v` itself otherwise. */
  private def castDate(v: Any): Any = v match {
    case text: String => ElasticConversion.readTextAsTemporal(text)
    case list: Seq[_] => mapped(list, castDate)
    case other        => other
  }

  /** A value at an object path holding dates `tree`: a map walked, a list element by element. */
  private def castUnder(v: Any, tree: StoredDates): Any = v match {
    case map: Map[_, _] =>
      val m = map.asInstanceOf[Map[String, Any]]
      val changes = changesOf(m, tree)
      if (changes eq null) v else rebuilt(m, changes)
    case list: Seq[_] => mapped(list, castUnder(_, tree))
    case other        => other
  }

  /** `list` with `f` applied to each element, in ONE pass (`f` runs once per element): `list`
    * itself when no element changes, else a `List`.
    */
  private def mapped(list: Seq[_], f: Any => Any): Any = {
    var out: ListBuffer[Any] = null
    var i = 0
    val it = list.iterator
    while (it.hasNext) {
      val v = it.next()
      val c = f(v)
      if (out ne null) out += c
      else if (c.asInstanceOf[AnyRef] ne v.asInstanceOf[AnyRef]) {
        out = ListBuffer.empty[Any]
        out ++= list.iterator.take(i)
        out += c
      }
      i += 1
    }
    if (out eq null) list else out.toList
  }
}
