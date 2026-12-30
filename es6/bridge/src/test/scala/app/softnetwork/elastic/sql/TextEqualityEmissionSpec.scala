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

import app.softnetwork.elastic.schema.Index
import app.softnetwork.elastic.sql.bridge._
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.SingleSearch
import app.softnetwork.elastic.sql.schema.{mergedSchema, Schema, TableType}
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** The query of `=`, `<>`, `IN`, `NOT IN` over an analyzed text: the whole value is compared, in
  * the sub-field that holds it or in `_source`, never a word. The bodies below are the ones
  * measured on Elasticsearch 6.8.23, 7.17.29, 8.18.3 and 9.0.3, written by hand; a query of a
  * column that is not an analyzed text does not move. Same cases as the template bridge's copy.
  */
class TextEqualityEmissionSpec extends AnyFlatSpec with Matchers {

  implicit val timestamp: Long = 0L

  private val mapper = new ObjectMapper()

  private val script: String =
    "int find(def n, String p, Map vs) { if (n instanceof List) { int r = 0; for (def e : n) { " +
    "int f = find(e, p, vs); if (f == 1) { return 1; } if (f == -1) { r = -1; } } return r; } " +
    "if (p.length() == 0) { return n == null ? 0 : (!(n instanceof Map) && " +
    "vs.containsKey(n.toString()) ? 1 : -1); } if (!(n instanceof Map)) { return 0; } int r = 0; " +
    "for (int i = p.indexOf('.'); i > 0; i = p.indexOf('.', i + 1)) { " +
    "int f = find(n.get(p.substring(0, i)), p.substring(i + 1), vs); if (f == 1) { return 1; } " +
    "if (f == -1) { r = -1; } } int f = find(n.get(p), '', vs); return f == 0 ? r : f; } " +
    "int f = find(params._source, params.path, params.values); " +
    "return f == 1 || (f == 0 && params.word) ? 1 : 0;"

  private def schemaOf(index: String, properties: String): Schema =
    Index(index, s"""{"mappings":{"properties":{$properties}},"settings":{}}""").schema

  private val t: Schema = schemaOf(
    "t",
    """"id":{"type":"keyword"},"k":{"type":"keyword"},"n":{"type":"long"},"x":{"type":"double"},
      |"b":{"type":"boolean"},"d":{"type":"date"},
      |"plain":{"type":"text"},
      |"label":{"type":"text","fields":{"raw":{"type":"keyword","ignore_above":256}}},
      |"norm":{"type":"text","fields":{"raw":{"type":"keyword","normalizer":"lowercase"}}},
      |"whole":{"type":"text","analyzer":"keyword"},
      |"edge":{"type":"text","analyzer":"edge","search_analyzer":"standard"},
      |"tri":{"type":"text","analyzer":"tri"},
      |"content":{"type":"text","fields":{"en":{"type":"text","analyzer":"english"},
      |  "whole":{"type":"text","analyzer":"keyword"}}},
      |"wild":{"type":"text","fields":{"w":{"type":"wildcard"},"k":{"type":"keyword"}}},
      |"product":{"type":"text"},
      |"obj":{"properties":{"label":{"type":"text"}}},
      |"items":{"type":"nested","properties":{"product":{"type":"text"},"sku":{"type":"keyword"},
      |  "title":{"type":"text","fields":{"raw":{"type":"keyword"}}}}}""".stripMargin
  )

  /** The body `sql` renders. */
  private def bodyOf(sql: String, schema: Option[Schema] = Some(t)): JsonNode =
    Parser(sql) match {
      case Right(s: SingleSearch) =>
        val request: ElasticSearchRequest = schema.fold(s)(x => s.update(Some(x)))
        mapper.readTree(request.query)
      case other => fail(s"[$sql] expected a SingleSearch, got $other")
    }

  /** The one filter `WHERE where` renders. */
  private def filterOf(where: String, schema: Option[Schema] = Some(t)): JsonNode = {
    val filter =
      bodyOf(s"SELECT id FROM t WHERE $where", schema).path("query").path("bool").path("filter")
    withClue(s"[$where] $filter ")(filter.size() shouldBe 1)
    filter.get(0)
  }

  private def quoted(value: String): String = mapper.writeValueAsString(value)

  private def matching(
    field: String,
    value: String,
    zero: String = "all",
    analyzer: String = ""
  ): String = {
    val named = if (analyzer.isEmpty) "" else s""","analyzer":"$analyzer""""
    s"""{"match":{"$field":{"query":${quoted(value)},"operator":"and",""" +
    s""""zero_terms_query":"$zero","auto_generate_synonyms_phrase_query":false$named}}}"""
  }

  private def exists(field: String): String = s"""{"exists":{"field":"$field"}}"""

  private def noWord(field: String, value: String, analyzer: String = ""): String =
    s"""{"bool":{"minimum_should_match":1,"should":[${matching(field, value, "none", analyzer)},
       |{"bool":{"filter":[${matching(field, value, "all", analyzer)},${exists(field)}],
       |"must_not":[{"range":{"$field":{"gte":""}}}]}}]}}""".stripMargin

  private def anyOf(queries: String*): String =
    s"""{"bool":{"minimum_should_match":1,"should":[${queries.mkString(",")}]}}"""

  private def termsOf(field: String, values: Seq[String]): String =
    s"""{"terms":{"$field":[${values.map(quoted).mkString(",")}]}}"""

  /** `candidates`, by the value `_source` holds at `path`; by the words of `field` where it holds
    * none.
    */
  private def checkedAt(
    path: String,
    field: String,
    candidates: String,
    values: String*
  ): String = {
    val word = termsOf(field, values)
    val keys = values.map(v => s"${quoted(v)}:true").mkString(",")
    val others = s"""{"bool":{"must_not":[$word]}}"""
    def scored(filter: String, matches: Boolean): String =
      s"""{"filter":$filter,"script_score":{"script":{"lang":"painless",
         |"source":${quoted(script)},
         |"params":{"path":"$path","values":{$keys},"word":$matches}}}}""".stripMargin
    s"""{"function_score":{"query":{"bool":{"filter":[$candidates]}},
       |"functions":[${scored(word, matches = true)},${scored(others, matches = false)}],
       |"score_mode":"first","min_score":1,"boost_mode":"replace"}}""".stripMargin
  }

  private def checked(field: String, candidates: String, values: String*): String =
    checkedAt(field, field, candidates, values: _*)

  /** The sub-field `exact`, and `otherwise` where it has no value. */
  private def withExact(exact: String, otherwise: String, values: String*): String =
    anyOf(
      termsOf(exact, values),
      s"""{"bool":{"filter":[$otherwise],"must_not":[${exists(exact)}]}}"""
    )

  private def negated(field: String, query: String): String =
    s"""{"bool":{"filter":[${exists(field)}],"must_not":[$query]}}"""

  private def shouldRender(
    where: String,
    expected: String,
    schema: Schema = t
  ): Unit = {
    val found = filterOf(where, Some(schema))
    withClue(s"[$where]\n$found\n")(found shouldBe mapper.readTree(expected))
    ()
  }

  private val plainS1: String =
    checked("plain", s"${matching("plain", "S1")},${exists("plain")}", "S1")

  private val labelS1: String =
    withExact(
      "label.raw",
      checked("label", s"${matching("label", "S1")},${exists("label")}", "S1"),
      "S1"
    )

  "an equality over an analyzed text" should "compare the value _source holds, among the rows holding its words" in {
    shouldRender("plain = 'S1'", plainS1)
    shouldRender("plain <> 'S1'", negated("plain", plainS1))
    shouldRender("plain != 'S1'", negated("plain", plainS1))
    shouldRender("NOT plain = 'S1'", negated("plain", plainS1))
    shouldRender(
      "obj.label = 'Paris Nord'",
      checked(
        "obj.label",
        s"${matching("obj.label", "Paris Nord")},${exists("obj.label")}",
        "Paris Nord"
      )
    )
    // a number and a boolean are compared as their text, as on a KEYWORD
    shouldRender(
      "plain = 5",
      checked("plain", s"${matching("plain", "5")},${exists("plain")}", "5")
    )
    shouldRender(
      "plain = true",
      checked("plain", s"${matching("plain", "true")},${exists("plain")}", "true")
    )
  }

  it should "read the sub-field that holds the whole value, and _source where that one has none" in {
    shouldRender("label = 'S1'", labelS1)
    shouldRender("label <> 'S1'", negated("label", labelS1))
  }

  it should "not read a sub-field that does not hold the value: normalized, or shorter" in {
    shouldRender(
      "norm = 'S1'",
      checked("norm", s"${matching("norm", "S1")},${exists("norm")}", "S1")
    )
    val long = "z" * 257
    shouldRender(
      s"label = '$long'",
      checked("label", s"${matching("label", long)},${exists("label")}", long)
    )
  }

  it should "read a KEYWORD sub-field before a wildcard one" in {
    shouldRender(
      "wild = 'S1'",
      withExact(
        "wild.k",
        checked("wild", s"${matching("wild", "S1")},${exists("wild")}", "S1"),
        "S1"
      )
    )
  }

  it should "read the value of a text sub-field at its parent's path" in {
    val candidates = s"${matching("content.en", "S1")},${exists("content.en")}"
    val en = checkedAt("content", "content.en", candidates, "S1")
    shouldRender("content.en = 'S1'", en)
    shouldRender("content.en <> 'S1'", negated("content.en", en))
  }

  it should "read _source for a user typed from _field_caps, which says nothing of a sub-field" in {
    val caps = t.copy(tableType = TableType.FieldCapabilities)
    shouldRender(
      "label = 'S1'",
      checked("label", s"${matching("label", "S1")},${exists("label")}", "S1"),
      caps
    )
  }

  it should "read every row that has a value past a few hundred characters of a declared analyzer" in {
    // a trigram analyzer gives a term per character: 1,100 clauses failed on 6.8 and 7.17
    val value = "abcdefghij" * 110
    shouldRender(s"tri = '$value'", checked("tri", exists("tri"), value))
    shouldRender(
      "tri = 'S1'",
      checked("tri", s"${matching("tri", "S1")},${exists("tri")}", "S1")
    )
  }

  it should "look for a value with no word among the rows with no word" in {
    shouldRender("plain = ''", checked("plain", noWord("plain", ""), ""))
    shouldRender("plain = '--'", checked("plain", noWord("plain", "--"), "--"))
  }

  it should "name the index analyzer in every match when the field is searched with another" in {
    shouldRender(
      "edge = 'S1'",
      checked("edge", s"${matching("edge", "S1", "all", "edge")},${exists("edge")}", "S1")
    )
    shouldRender("edge = '😀'", checked("edge", noWord("edge", "😀", "edge"), "😀"))
  }

  "a membership over an analyzed text" should "be one query of every value" in {
    val candidates =
      s"${anyOf(matching("plain", "S1"), matching("plain", "alpha"))},${exists("plain")}"
    val in = checked("plain", candidates, "S1", "alpha")
    shouldRender("plain IN ('S1', 'alpha')", in)
    shouldRender("plain NOT IN ('S1', 'alpha')", negated("plain", in))
    shouldRender(
      "label IN ('S1', 'alpha')",
      withExact(
        "label.raw",
        checked(
          "label",
          s"${anyOf(matching("label", "S1"), matching("label", "alpha"))},${exists("label")}",
          "S1",
          "alpha"
        ),
        "S1",
        "alpha"
      )
    )
  }

  it should "read every row that has a value past a few hundred literals" in {
    val values = (1 to 1200).map(i => s"v$i")
    shouldRender(
      s"plain IN (${values.map(v => s"'$v'").mkString(",")})",
      checked("plain", exists("plain"), values: _*)
    )
  }

  /** The schema of a pattern whose indices have these properties, in index-name order. */
  private def pattern(properties: String*): Schema =
    mergedSchema(
      "p_*",
      properties.zipWithIndex.map { case (p, i) => s"p_$i" -> schemaOf(s"p_$i", p) }
    )._1

  "a pattern that maps the column text in one index and keyword in another" should "be compared as a text, in every order" in {
    val keyword = """"c":{"type":"keyword"}"""
    val expected = checked("c", s"${matching("c", "S1")},${exists("c")}", "S1")
    Seq("text", "match_only_text").foreach { analyzed =>
      val text = s""""c":{"type":"$analyzed"}"""
      shouldRender("c = 'S1'", expected, pattern(text, keyword))
      shouldRender("c = 'S1'", expected, pattern(keyword, text))
    }
    val raw = """"c":{"type":"text","fields":{"raw":{"type":"keyword"}}}"""
    Seq(pattern(raw, keyword), pattern(keyword, raw)).foreach { p =>
      shouldRender("c = 'S1'", withExact("c.raw", expected, "S1"), p)
    }
  }

  "a pattern whose column has a search_analyzer" should "name its analyzer only when every index has it" in {
    val edge = """"c":{"type":"text","analyzer":"edge","search_analyzer":"standard"}"""
    shouldRender(
      "c = 'S1'",
      checked("c", s"${matching("c", "S1", "all", "edge")},${exists("c")}", "S1"),
      pattern(edge, edge)
    )
    // Elasticsearch fails a `match` naming an analyzer the index does not define, mapped or not
    Seq(""""id":{"type":"keyword"}""", """"c":{"type":"text"}""", """"c":{"type":"keyword"}""")
      .foreach { other =>
        shouldRender("c = 'S1'", checked("c", exists("c"), "S1"), pattern(edge, other))
        shouldRender("c = 'S1'", checked("c", exists("c"), "S1"), pattern(other, edge))
      }
  }

  "inside a nested object" should "read the sub-field, and the words where it has no value" in {
    filterOf("items.title = 'Paris Nord'").path("nested").path("query") shouldBe mapper.readTree(
      withExact("items.title.raw", termsOf("items.title", Seq("Paris Nord")), "Paris Nord")
    )
    filterOf("items.title IN ('S1', 'alpha')").path("nested").path("query") shouldBe
    mapper.readTree(
      withExact("items.title.raw", termsOf("items.title", Seq("S1", "alpha")), "S1", "alpha")
    )
  }

  it should "keep its query without a sub-field, whatever the literal" in {
    Seq(
      "= 'alpha'",
      "= 'Paris Nord'",
      "= ''",
      "<> 'Paris Nord'",
      "<> ''",
      "IN ('S1', 'alpha')",
      "NOT IN ('S1', 'alpha')"
    ).foreach { condition =>
      def query(from: String, column: String): String =
        bodyOf(s"SELECT id $from WHERE $column $condition").toString
      // `sku` is a KEYWORD: its query does not move
      withClue(condition) {
        query("FROM t", "items.product") shouldBe
        query("FROM t", "items.sku").replace("items.sku", "items.product")
        // an UNNEST whose alias is its path's own name, beside a top-level text of the same name
        Seq("i", "items").foreach { alias =>
          val from = s"FROM t JOIN UNNEST(t.items) AS $alias"
          query(from, s"$alias.product") shouldBe
          query(from, s"$alias.sku").replace("items.sku", "items.product")
        }
      }
    }
    filterOf("items.product = 'Paris Nord'") shouldBe
    filterOf("NESTED(items.product = 'Paris Nord')", schema = None)
    filterOf("items.sku = 'S1'") shouldBe filterOf("NESTED(items.sku = 'S1')", schema = None)
  }

  "every other column" should "keep its query" in {
    Seq(
      "k = 'S1'",
      "k <> 'S1'",
      "k IN ('S1', 'alpha')",
      "k NOT IN ('S1', 'alpha')",
      "k = ''",
      "n = 5",
      "n <> 5",
      "n IN (1, 2)",
      "x = 1.5",
      "b = true",
      "b <> true",
      "d = '2024-01-05'",
      "whole = 'Paris Nord'",
      "whole IN ('S1', 'alpha')",
      "content.whole = 'Paris Nord'",
      // not an equality: a text's words, as before
      "plain LIKE 'S1%'",
      "plain > 'S1'",
      "plain IS NULL"
    ).foreach { where =>
      withClue(where)(filterOf(where) shouldBe filterOf(where, schema = None))
    }
    filterOf("k = 'S1'") shouldBe mapper.readTree("""{"term":{"k":{"value":"S1"}}}""")
    filterOf("k IN ('S1', 'alpha')") shouldBe mapper.readTree("""{"terms":{"k":["S1","alpha"]}}""")
    // with no schema a text is not known to be one
    filterOf("plain = 'S1'", schema = None) shouldBe
    mapper.readTree("""{"term":{"plain":{"value":"S1"}}}""")
  }
}
