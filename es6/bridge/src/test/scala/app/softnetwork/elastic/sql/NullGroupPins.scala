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

package app.softnetwork.elastic.sql

/** TF-2c (D1) -- a pinned request body with the NULL group of its GROUP BY levels, as the bridge
  * emits it: the body a pin held before, plus, beside each level that keeps its NULL group, the
  * keyed `filters` aggregation of the documents with no value for its key, holding a copy of the
  * level's own sub-aggregations. A pin states its body as it always did and names the levels that
  * now answer their NULL group, so the bytes main sends stay readable in the pin.
  *
  * Text in, text out, on the compact JSON the serializer writes: nothing is re-serialized, so every
  * other byte of the pin is compared as it is. A level is found by its name and its `terms` /
  * `date_histogram` object, which must occur exactly once. Same helper as the bridge template's.
  */
object NullGroupPins {

  /** The NUL a NULL group's name starts with, as the JSON body escapes it. */
  private val nul: String = "\\" + "u0000"

  /** The JSON key of the NULL group beside `level` (`NullGroup.siblingOf`). */
  def siblingKey(level: String): String = "\"" + nul + "null:" + level + "\""

  /** The JSON key of the root guard of a chain whose first level is `level` (`NullGroup.guardOf`).
    */
  def guardKey(level: String): String = "\"" + nul + "nulls:" + level + "\""

  /** WHERE's `<field> IS NULL`: the predicate of a field level's NULL group. */
  def missing(field: String): String =
    s"""{"bool":{"must_not":[{"exists":{"field":"$field"}}]}}"""

  /** `body` with the NULL group of `level` (a field level on `field`) right after the level. */
  def withNullGroup(body: String, level: String, field: String): String =
    withNullGroupOf(body, level, missing(field))

  /** `body` with the NULL group of `level`, of the documents `predicate` holds, right after it. */
  def withNullGroupOf(body: String, level: String, predicate: String): String = {
    val (start, end) = levelObject(body, level)
    val aggs = aggsWithin(body, start, end)
    val group = siblingKey(level) + ":" + nullFilters(predicate) +
      aggs.map(a => ",\"aggs\":" + a).getOrElse("") + "}"
    body.substring(0, end + 1) + "," + group + body.substring(end + 1)
  }

  /** `body` with the ONE root guard of a chain of root levels, `levels` outermost first, each with
    * the field it reads: main's tree as it is, and after its first level the guard of the documents
    * with no value at any of them, holding a copy of the chain with the NULL group of each level
    * beside it in each parent bucket.
    */
  def withNullGuard(body: String, levels: Seq[(String, String)]): String =
    withNullGuardOf(body, levels.map { case (level, field) => level -> missing(field) })

  /** [[withNullGuard]], each level with its NULL group's predicate. */
  def withNullGuardOf(body: String, levels: Seq[(String, String)]): String = {
    require(levels.size >= 2, "a guard holds a chain of two levels or more")
    val first = levels.head._1
    val (start, end) = levelObject(body, first)
    val chain = levels.reverse.foldLeft(
      "{" + "\"" + first + "\":" + body.substring(start, end + 1) + "}"
    ) { case (copy, (level, predicate)) => withNullGroupOf(copy, level, predicate) }
    val any =
      s"""{"bool":{"should":[${levels.map(_._2).mkString(",")}],"minimum_should_match":"1"}}"""
    val guard = guardKey(first) + ":" + nullFilters(any) + ",\"aggs\":" + chain + "}"
    body.substring(0, end + 1) + "," + guard + body.substring(end + 1)
  }

  private def nullFilters(predicate: String): String =
    "{\"filters\":{\"filters\":{\"null\":" + predicate + "}}"

  /** The bounds (its `{` and its `}`) of the object of `level`'s `terms` / `date_histogram`. */
  private def levelObject(body: String, level: String): (Int, Int) = {
    val starts = Seq("terms", "date_histogram").flatMap { kind =>
      val key = "\"" + level + "\":{\"" + kind + "\":"
      Iterator
        .iterate(body.indexOf(key))(i => body.indexOf(key, i + 1))
        .takeWhile(_ >= 0)
        .map(_ + level.length + 3)
        .toList
    }
    require(
      starts.size == 1,
      s"level $level: ${starts.size} terms / date_histogram objects in the pinned body $body"
    )
    (starts.head, close(body, starts.head))
  }

  /** The index of the `}` that closes the object opening at `open`, strings skipped. */
  private def close(body: String, open: Int): Int = {
    var depth = 0
    var inString = false
    var i = open
    while (i < body.length) {
      val c = body.charAt(i)
      if (inString) {
        if (c == '\\') i += 1
        else if (c == '"') inString = false
      } else if (c == '"') inString = true
      else if (c == '{' || c == '[') depth += 1
      else if (c == '}' || c == ']') {
        depth -= 1
        if (depth == 0) return i
      }
      i += 1
    }
    throw new IllegalArgumentException(s"no end to the object at $open in $body")
  }

  /** The `aggs` object of the object `[start, end]`, a member of the object itself. */
  private def aggsWithin(body: String, start: Int, end: Int): Option[String] = {
    var depth = 0
    var inString = false
    var i = start
    var found: Option[String] = None
    while (i <= end && found.isEmpty) {
      val c = body.charAt(i)
      if (inString) {
        if (c == '\\') i += 1
        else if (c == '"') inString = false
      } else if (c == '"') {
        if (depth == 1 && body.startsWith("\"aggs\":{", i)) {
          val open = i + "\"aggs\":".length
          found = Some(body.substring(open, close(body, open) + 1))
        } else inString = true
      } else if (c == '{' || c == '[') depth += 1
      else if (c == '}' || c == ']') depth -= 1
      i += 1
    }
    found
  }
}
