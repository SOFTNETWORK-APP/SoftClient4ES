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

package app.softnetwork.elastic.sql.query

import app.softnetwork.elastic.sql.schema.{mapper, AnalyzedText, Column}
import app.softnetwork.elastic.sql.{GenericIdentifier, Identifier}
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.{ArrayNode, JsonNodeFactory, ObjectNode}

/** `c = v`, `c <> v`, `c IN (…)`, `c NOT IN (…)` over a text column Elasticsearch ANALYZES
  * (`Column.analyzedText`): the field's terms are the words of a value, so a `term` query compares
  * a word -- `= 'nord'` matched `Paris Nord`, `= 'Paris Nord'` matched nothing, and a `DELETE` on
  * `c <> 'Paris Nord'` deleted that row too. The whole value is compared instead, as on a KEYWORD.
  *
  * The ONE plan of it, read by both bridges (`equalTo`), as the JSON of the query: `should` of
  *
  *   - the `terms` of a sub-field that holds the whole value (`AnalyzedText.exactField`), when
  *     there is one;
  *   - for a document with no value in that sub-field (loaded before it was added, over its
  *     `ignore_above`, or in an index of a pattern that does not map it), [[checked]]: the value
  *     read from `_source`, only for the documents whose words are the literal's ([[candidates]]).
  *
  * 🔴 A value `_source` does not hold keeps the answer of the `term` query, by words: a field
  * filled by `copy_to`, an index with no `_source` or one that leaves the column out, an `alias`
  * field read through `_field_caps`. So does an element of a `nested` field, which has no `_source`
  * of its own, where no sub-field holds its value.
  */
private[sql] object TextEquality {

  /** What `_source` holds at `params.path`: `find` answers 1 for a key of `params.values`, -1 for
    * another value, 0 for nothing; a list holds each of its values. The score is 1 for a match, and
    * where there is nothing, for a document whose words match (`params.word`). A SCORE script: the
    * one script of a query that reads `_source` on every major. Its text never changes, so a node
    * compiles it once.
    */
  private[sql] val Script: String =
    "int find(def n, String p, Map vs) { if (n instanceof List) { int r = 0; for (def e : n) { " +
    "int f = find(e, p, vs); if (f == 1) { return 1; } if (f == -1) { r = -1; } } return r; } " +
    "if (p.length() == 0) { return n == null ? 0 : " +
    "(!(n instanceof Map) && vs.containsKey(n.toString()) ? 1 : -1); } " +
    "if (!(n instanceof Map)) { return 0; } int r = 0; for (int i = p.indexOf('.'); i > 0; " +
    "i = p.indexOf('.', i + 1)) { " +
    "int f = find(n.get(p.substring(0, i)), p.substring(i + 1), vs); " +
    "if (f == 1) { return 1; } if (f == -1) { r = -1; } } int f = find(n.get(p), '', vs); " +
    "return f == 0 ? r : f; } int f = find(params._source, params.path, params.values); " +
    "return f == 1 || (f == 0 && params.word) ? 1 : 0;"

  /** The words the `match` queries of one condition may hold, or the characters where a declared
    * analyzer may cut a word into several terms: Elasticsearch refuses more than 1,024 clauses.
    * Above, every document that has a value is a candidate.
    */
  private val MaxWords: Int = 500

  /** The JSON of the query of the rows whose `identifier` is one of `texts`; `None` where `term` /
    * `terms` on the column's own field is that query: a column that is not an analyzed text, or of
    * no known type (no schema), which never evaluates `texts`; an element of a `nested` field no
    * sub-field holds the value of.
    */
  def query(identifier: Identifier, texts: => Seq[String]): Option[String] =
    columnOf(identifier).flatMap { column =>
      column.analyzedText.flatMap(plan(identifier.name, column, _, texts)).map(_.toString)
    }

  /** The column a bare `identifier` reads. An UNNEST column may be resolved to a top-level column
    * of the same name when the UNNEST's alias is its path's own name: its path tells them apart.
    */
  private def columnOf(identifier: Identifier): Option[Column] = identifier match {
    case g: GenericIdentifier if g.functions.isEmpty && g.name.trim.nonEmpty =>
      g.col.filter(c => !g.nested || MultiSearch.fullPath(c) == g.name)
    case _ => None
  }

  private def plan(
    field: String,
    column: Column,
    text: AnalyzedText,
    texts: Seq[String]
  ): Option[ObjectNode] =
    if (texts.isEmpty) None
    else {
      val exact = text.exactField(texts.iterator.map(_.length).max).map(f => s"$field.$f")
      // the query of a column that is not analyzed: over this one, it compares words
      val word = terms(field, texts)
      if (column.underNested) exact.map(either(_, texts, word))
      else {
        // the name the document gives the column: a stage of a materialized view renames it, and
        // `column` keeps the name it has in its own table
        val own = s".${column.name}"
        val path =
          if (column.multiField && field.endsWith(own)) field.dropRight(own.length) else field
        val value = checked(path, texts, candidates(field, texts, text), word)
        Some(exact.fold(value)(either(_, texts, value)))
      }
    }

  /** The rows whose sub-field `exact` holds one of `texts`, and those of `otherwise` where it holds
    * nothing.
    */
  private def either(exact: String, texts: Seq[String], otherwise: ObjectNode): ObjectNode =
    anyOf(
      Seq(
        terms(exact, texts),
        obj(
          "bool" -> obj(
            "filter"   -> array(Seq(otherwise)),
            "must_not" -> array(Seq(exists(exact)))
          )
        )
      )
    )

  /** `candidates`, kept where `_source` holds one of `texts` at `path`, or holds nothing there and
    * `word` matches: a score below 1 is no match.
    */
  private def checked(
    path: String,
    texts: Seq[String],
    candidates: Seq[ObjectNode],
    word: ObjectNode
  ): ObjectNode = {
    val values = obj(texts.distinct.map(_ -> json.booleanNode(true)): _*)
    def scored(filter: ObjectNode, matches: Boolean): ObjectNode =
      obj(
        "filter" -> filter,
        "script_score" -> obj(
          "script" -> obj(
            "lang"   -> text("painless"),
            "source" -> text(Script),
            "params" -> obj(
              "path"   -> text(path),
              "values" -> values,
              "word"   -> json.booleanNode(matches)
            )
          )
        )
      )
    obj(
      "function_score" -> obj(
        "query" -> obj("bool" -> obj("filter" -> array(candidates))),
        "functions" -> array(
          Seq(
            scored(word, matches = true),
            scored(obj("bool" -> obj("must_not" -> array(Seq(word)))), matches = false)
          )
        ),
        "score_mode" -> text("first"),
        "min_score"  -> json.numberNode(1),
        "boost_mode" -> text("replace")
      )
    )
  }

  /** Filters every document whose value at `field` is one of `texts` passes: analyzed the same way,
    * the same value gives the same words.
    *
    * 🔴 The words must be the INDEX analyzer's. `match` takes the field's `search_analyzer`, so
    * wherever a mapping declares one, EVERY `match` names the `analyzer`; where no analyzer can be
    * named (`AnalyzedText.of`), every document that has a value is a candidate. `match_phrase`
    * would miss a row of a field indexed without positions.
    */
  private def candidates(
    field: String,
    texts: Seq[String],
    column: AnalyzedText
  ): Seq[ObjectNode] = {
    val size =
      if (column.searched || column.analyzer.isDefined) texts.iterator.map(_.length).sum
      else texts.iterator.map(t => math.max(1, words(t))).sum

    def matching(value: String, zeroTerms: String): ObjectNode = {
      val options = obj(
        "query"                               -> text(value),
        "operator"                            -> text("and"),
        "zero_terms_query"                    -> text(zeroTerms),
        "auto_generate_synonyms_phrase_query" -> json.booleanNode(false)
      )
      if (column.searched) column.analyzer.foreach(a => options.replace("analyzer", text(a)))
      obj("match" -> obj(field -> options))
    }

    // a value with no letter nor digit (`''`, `'--'`) may have no word at all: its candidates are
    // the rows that have the field and no word, not every row. A list that holds it beside a value
    // with words has words, and is not one of them
    def wordless(value: String): ObjectNode =
      anyOf(
        Seq(
          matching(value, "none"),
          obj(
            "bool" -> obj(
              "filter"   -> array(Seq(matching(value, "all"), exists(field))),
              "must_not" -> array(Seq(obj("range" -> obj(field -> obj("gte" -> text(""))))))
            )
          )
        )
      )

    if ((column.searched && column.analyzer.isEmpty) || size > MaxWords) Seq(exists(field))
    else {
      val (empty, worded) = texts.distinct.partition(words(_) == 0)
      val matches = anyOf(worded.map(matching(_, "all")) ++ empty.map(wordless))
      if (worded.isEmpty) Seq(matches) else Seq(matches, exists(field))
    }
  }

  /** The words of `value`, as the standard analyzer counts them at most: each run of letters and
    * digits, and each character of a script written without spaces.
    */
  private def words(value: String): Int = {
    var count = 0
    var inside = false
    var i = 0
    while (i < value.length) {
      val c = value.codePointAt(i)
      val word = Character.isLetterOrDigit(c)
      if (word && (!inside || c >= 0x0e00)) count += 1
      inside = word
      i += Character.charCount(c)
    }
    count
  }

  private def json: JsonNodeFactory = JsonNodeFactory.instance

  private def text(value: String): JsonNode = json.textNode(value)

  private def obj(fields: (String, JsonNode)*): ObjectNode = {
    val node = mapper.createObjectNode()
    fields.foreach { case (name, value) => node.replace(name, value) }
    node
  }

  private def array(values: Seq[JsonNode]): ArrayNode = {
    val node = mapper.createArrayNode()
    values.foreach(v => node.add(v))
    node
  }

  private def terms(field: String, texts: Seq[String]): ObjectNode =
    obj("terms" -> obj(field -> array(texts.map(text))))

  private def exists(field: String): ObjectNode = obj("exists" -> obj("field" -> text(field)))

  private def anyOf(queries: Seq[ObjectNode]): ObjectNode =
    if (queries.size == 1) queries.head
    else
      obj(
        "bool" -> obj("should" -> array(queries), "minimum_should_match" -> json.numberNode(1))
      )
}
