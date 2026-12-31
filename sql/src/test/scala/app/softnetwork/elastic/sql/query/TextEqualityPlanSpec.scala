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

import app.softnetwork.elastic.schema.Index
import app.softnetwork.elastic.sql.Identifier
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.schema.{
  mapper,
  mergedSchema,
  AnalyzedText,
  Column,
  MergedKey,
  Schema,
  TableType
}
import com.fasterxml.jackson.databind.JsonNode
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.jdk.CollectionConverters._

/** What a comparison of an analyzed text reads from the MAPPING: whether the column is analyzed,
  * which sub-field holds its whole values, and which rows are candidates for the rest
  * (`TextEquality`).
  */
class TextEqualityPlanSpec extends AnyFlatSpec with Matchers {

  private def schemaOf(name: String, properties: String): Schema =
    Index(name, s"""{"mappings":{"properties":{$properties}},"settings":{}}""").schema

  private def columnOf(mapping: String): Column =
    schemaOf("t", s""""c":$mapping""").find("c").get

  /** The schema of a pattern whose members have these properties, in index-name order. */
  private def pattern(properties: String*): Schema =
    mergedSchema(
      "p_*",
      properties.zipWithIndex.map { case (p, i) => s"p_$i" -> schemaOf(s"p_$i", p) }
    )._1

  /** The column `c` of a pattern whose members map it so, as a comparison reads it. */
  private def merged(mappings: String*): Column = compared(pattern(mappings.map(field(_)): _*))

  private def field(mapping: String): String = s""""c":$mapping"""

  private def compared(schema: Schema, path: String = "c"): Column =
    schema.asCompared(path, schema.find(path).get)

  private def exact(column: Column, longest: Int): Option[String] =
    column.analyzedText.flatMap(_.exactField(longest))

  private def text(fields: String): String = s"""{"type":"text","fields":{$fields}}"""

  "a text field" should "be analyzed, unless its analyzer is keyword" in {
    Seq(
      """{"type":"text"}""",
      """{"type":"text","analyzer":"english"}""",
      """{"type":"match_only_text"}""",
      """{"type":"search_as_you_type"}""",
      """{"type":"annotated_text"}"""
    ).foreach(m => withClue(m)(columnOf(m).analyzed shouldBe true))
    Seq(
      """{"type":"text","analyzer":"keyword"}""",
      """{"type":"keyword"}""",
      """{"type":"wildcard"}""",
      """{"type":"long"}""",
      """{"type":"date"}""",
      """{"type":"ip"}"""
    ).foreach(m => withClue(m)(columnOf(m).analyzed shouldBe false))
  }

  "the exact sub-field" should "be the mapping's, never the name's" in {
    Seq(
      """"raw":{"type":"keyword"}"""                                           -> Some("raw"),
      """"w":{"type":"wildcard"}"""                                            -> Some("w"),
      """"whole":{"type":"text","analyzer":"keyword"}"""                       -> Some("whole"),
      """"keyword":{"type":"keyword","normalizer":"lower"}"""                  -> None,
      """"keyword":{"type":"keyword","null_value":"none"}"""                   -> None,
      """"keyword":{"type":"keyword","index":false}"""                         -> None,
      """"keyword":{"type":"text","analyzer":"english"}"""                     -> None,
      """"keyword":{"type":"token_count","analyzer":"x"}"""                    -> None,
      """"a":{"type":"keyword","normalizer":"lower"},"b":{"type":"keyword"}""" -> Some("b"),
      // `terms` over a wildcard is one clause per value
      """"a":{"type":"wildcard"},"b":{"type":"keyword"}""" -> Some("b")
    ).foreach { case (fields, expected) =>
      withClue(fields)(exact(columnOf(text(fields)), 5) shouldBe expected)
    }
    exact(columnOf("""{"type":"text"}"""), 5) shouldBe None
  }

  it should "hold the longest value it is asked for" in {
    val c = columnOf(text(""""k":{"type":"keyword","ignore_above":10},"l":{"type":"keyword"}"""))
    exact(c, 10) shouldBe Some("k")
    exact(c, 11) shouldBe Some("l")
    exact(columnOf(text(""""k":{"type":"keyword","ignore_above":10}""")), 11) shouldBe None
  }

  "a column under a nested field" should "say so at any depth" in {
    val t = schemaOf(
      "t",
      """"items":{"type":"nested","properties":{"o":{"properties":{"c":{"type":"text"}}}}},""" +
      """"obj":{"properties":{"c":{"type":"text"}}}"""
    )
    t.find("items.o.c").get.underNested shouldBe true
    t.find("obj.c").get.underNested shouldBe false
  }

  "a column of a pattern" should "be compared as a text when one index analyzes it, in every order" in {
    val keyword = """{"type":"keyword"}"""
    val plain = """{"type":"text"}"""
    val whole = """{"type":"text","analyzer":"keyword"}"""
    val matchOnly = """{"type":"match_only_text"}"""
    Seq(
      Seq(keyword, plain),
      Seq(plain, keyword),
      Seq(whole, plain),
      Seq(plain, whole),
      Seq(keyword, matchOnly),
      Seq(matchOnly, keyword)
    ).foreach { mappings =>
      withClue(mappings)(merged(mappings: _*).analyzedText should not be empty)
    }
    Seq(Seq(keyword, keyword), Seq(whole, keyword)).foreach { mappings =>
      withClue(mappings)(merged(mappings: _*).analyzedText shouldBe None)
    }
  }

  it should "keep the term query where another index maps it as no text" in {
    // Elasticsearch finds `5.0` for '5' and an instant for its day; the text of `_source` is neither
    val plain = """{"type":"text"}"""
    val withRaw = text(""""raw":{"type":"keyword"}""")
    for {
      analyzed <- Seq(plain, withRaw)
      other    <- Seq("double", "long", "date", "boolean", "ip").map(t => s"""{"type":"$t"}""")
      mappings <- Seq(Seq(analyzed, other), Seq(other, analyzed))
    } withClue(mappings) {
      val column = merged(mappings: _*)
      column.analyzedText shouldBe None
      plan(column, Seq("5")) shouldBe None
    }
  }

  it should "stay the column of the index that decides it, and nothing of the comparison be written" in {
    val edge = """{"type":"text","analyzer":"edge","search_analyzer":"standard"}"""
    val s = pattern(field("""{"type":"keyword"}"""), field(edge))
    compared(s).analyzedText should not be empty
    // what CREATE TABLE AS writes, ORDER BY's `unmapped_type`, DESCRIBE
    val c = s.find("c").get
    c.mappingType shouldBe "keyword"
    c.options.keySet should contain noneOf ("analyzer", "search_analyzer", MergedKey)
    val target = Parser("SELECT c FROM p_*") match {
      case Right(search: SingleSearch) => s.mergeWithSearch(search).copy(name = "t")
      case other                       => fail(s"$other")
    }
    target.find("c").get.mappingType shouldBe "keyword"
    Seq(s, target).foreach { table =>
      Seq(
        table.sql,
        table.indexMappings.toString,
        table.columns.flatMap(_.asMap(table)).mkString
      ).foreach { written =>
        written should not include MergedKey
        written should not include "analyzer"
      }
    }
  }

  it should "use a sub-field only for what it holds in every index that maps it" in {
    val normalized = text(""""raw":{"type":"keyword","normalizer":"lower"}""")
    val short = text(""""raw":{"type":"keyword","ignore_above":10}""")
    val long = text(""""raw":{"type":"keyword","ignore_above":256}""")
    val none = """{"type":"text"}"""
    val properties = """{"properties":{"raw":{"type":"keyword"}}}"""
    Seq(
      Seq(short, normalized),
      Seq(normalized, short),
      // `c.raw` is a property there, not the value of `c`
      Seq(long, properties)
    ).foreach { mappings =>
      withClue(mappings)(exact(merged(mappings: _*), 5) shouldBe None)
    }
    Seq(Seq(short, long), Seq(long, short)).foreach { mappings =>
      withClue(mappings) {
        exact(merged(mappings: _*), 10) shouldBe Some("raw")
        exact(merged(mappings: _*), 11) shouldBe None
      }
    }
    exact(merged(none, long), 11) shouldBe Some("raw")
  }

  it should "name an analyzer only when every index has the column with that analyzer" in {
    val standard = """{"type":"text"}"""
    val english = """{"type":"text","analyzer":"english"}"""
    val edge = """{"type":"text","analyzer":"edge","search_analyzer":"standard"}"""
    val keyword = """{"type":"keyword"}"""
    def analysis(schema: Schema, path: String = "c"): (Option[String], Boolean) = {
      val text: AnalyzedText = compared(schema, path).analyzedText.get
      text.analyzer -> text.searched
    }
    analysis(pattern(field(edge), field(edge))) shouldBe Some("edge") -> true
    Seq(Seq(standard, edge), Seq(edge, standard), Seq(keyword, edge)).foreach { mappings =>
      withClue(mappings)(analysis(pattern(mappings.map(field(_)): _*)) shouldBe None -> true)
    }
    // an index that lacks the column, or the object that holds it, may lack its analyzer
    val other = """"id":{"type":"keyword"}"""
    analysis(pattern(field(edge), other)) shouldBe None -> true
    analysis(pattern(s""""o":{"properties":{${field(edge)}}}""", other), "o.c") shouldBe
    None -> true
    // no `search_analyzer`: each index searches with its own analyzer
    analysis(pattern(field(standard), field(english)))._2 shouldBe false
  }

  // ---- the query --------------------------------------------------------------------------------

  private def plan(column: Column, texts: Seq[String]): Option[JsonNode] =
    TextEquality
      .query(
        app.softnetwork.elastic.sql.GenericIdentifier("c", col = Some(column)),
        texts
      )
      .map(q => mapper.readTree(q))

  private def candidatesOf(q: JsonNode): JsonNode =
    q.path("function_score").path("query").path("bool").path("filter")

  private val everyRow: JsonNode = mapper.readTree("""[{"exists":{"field":"c"}}]""")

  "a column that is not an analyzed text" should "have no plan" in {
    Seq("""{"type":"keyword"}""", """{"type":"long"}""", """{"type":"text","analyzer":"keyword"}""")
      .foreach(m => withClue(m)(plan(columnOf(m), Seq("a")) shouldBe None))
    TextEquality.query(Identifier("c"), Seq("a")) shouldBe None
  }

  it should "make no text of the literals" in {
    val keyword = columnOf("""{"type":"keyword"}""")
    TextEquality.query(
      app.softnetwork.elastic.sql.GenericIdentifier("c", col = Some(keyword)),
      fail("the literals were read")
    ) shouldBe None
  }

  "a multi-field" should "be read in _source at its parent's path" in {
    val t = schemaOf(
      "t",
      """"c":{"type":"text","fields":{"en":{"type":"text","analyzer":"english"}}},""" +
      """"k":{"type":"keyword","fields":{"txt":{"type":"text"}}},""" +
      """"o":{"properties":{"c":{"type":"text"}}}"""
    )
    Seq("c" -> "c", "c.en" -> "c", "k.txt" -> "k", "o.c" -> "o.c").foreach { case (name, path) =>
      val query = TextEquality.query(
        app.softnetwork.elastic.sql.GenericIdentifier(name, col = t.find(name)),
        Seq("alpha")
      )
      withClue(name) {
        mapper.readTree(query.get).findValuesAsText("path").asScala.distinct shouldBe Seq(path)
      }
    }
  }

  "a column of an object" should "be read at its own path, whatever the object is mapped as" in {
    Seq("object", "passthrough").foreach { kind =>
      val t = schemaOf("t", s""""o":{"type":"$kind","properties":{"c":{"type":"text"}}}""")
      val query = TextEquality.query(
        app.softnetwork.elastic.sql.GenericIdentifier("o.c", col = t.find("o.c")),
        Seq("alpha")
      )
      withClue(kind) {
        mapper.readTree(query.get).findValuesAsText("path").asScala.distinct shouldBe Seq("o.c")
      }
    }
  }

  "a column a document holds under another name" should "be read under that name" in {
    // a stage of a materialized view: `d.label AS status` is `status` in its documents
    val t = schemaOf(
      "t",
      """"label":{"type":"text","fields":{"en":{"type":"text","analyzer":"english"}}},""" +
      """"o":{"properties":{"label":{"type":"text"}}}"""
    )
    for {
      column <- Seq("label", "label.en", "o.label")
      name   <- Seq("status", "x.status")
    } withClue(s"$column AS $name") {
      val query = TextEquality.query(
        app.softnetwork.elastic.sql.GenericIdentifier(name, col = t.find(column)),
        Seq("alpha")
      )
      mapper.readTree(query.get).findValuesAsText("path").asScala.distinct shouldBe Seq(name)
    }
  }

  "the candidates" should "be the rows holding the words of the literal, a few hundred words at most" in {
    val c = columnOf("""{"type":"text"}""")
    val few = plan(c, (1 to 500).map(i => s"v$i")).get
    candidatesOf(few).get(0).path("bool").path("should").size() shouldBe 500
    candidatesOf(plan(c, (1 to 501).map(i => s"v$i")).get) shouldBe everyRow
    // the words of one literal count too, and so does each character of a text without spaces
    candidatesOf(plan(c, Seq(Seq.fill(501)("w").mkString(" "))).get) shouldBe everyRow
    candidatesOf(plan(c, Seq("東" * 501)).get) shouldBe everyRow
    candidatesOf(plan(c, Seq("z" * 3000)).get) should not be everyRow
  }

  it should "be counted by characters where the mapping declares an analyzer, which may cut a word" in {
    val tri = columnOf("""{"type":"text","analyzer":"tri"}""")
    candidatesOf(plan(tri, Seq("z" * 500)).get) should not be everyRow
    candidatesOf(plan(tri, Seq("z" * 501)).get) shouldBe everyRow
    // the analyzer of one index of a pattern counts
    val of = merged("""{"type":"text"}""", """{"type":"text","analyzer":"tri"}""")
    candidatesOf(plan(of, Seq("z" * 501)).get) shouldBe everyRow
  }

  it should "be every row that has a value when no analyzer gives the words of every index" in {
    val c =
      merged("""{"type":"text"}""", """{"type":"text","analyzer":"e","search_analyzer":"s"}""")
    candidatesOf(plan(c, Seq("S1")).get) shouldBe everyRow
  }

  it should "send the index analyzer in every match where the mapping has a search_analyzer" in {
    val c = columnOf("""{"type":"text","analyzer":"edge","search_analyzer":"standard"}""")
    Seq("S1", "😀", "").foreach { literal =>
      val matches = plan(c, Seq(literal)).get.findValues("match").asScala.toList
      withClue(literal) {
        matches should have size (if (literal == "S1") 1L else 2L)
        matches.map(_.path("c").path("analyzer").asText()).distinct shouldBe List("edge")
      }
    }
  }

  // ---- a schema typed from `_field_caps` ----------------------------------------------------------

  "a text typed from _field_caps" should "keep no sub-field: none is known to hold the whole value" in {
    val t = schemaOf("t", """"c":{"type":"text","fields":{"raw":{"type":"keyword"}}}""")
    def columnRead(schema: Schema): Column =
      Parser("SELECT c FROM t WHERE c = 'a'") match {
        case Right(s: SingleSearch) =>
          s.update(Some(schema)).where.flatMap(_.criteria) match {
            case Some(e: GenericExpression) =>
              e.identifier.asInstanceOf[app.softnetwork.elastic.sql.GenericIdentifier].col.get
            case other => fail(s"$other")
          }
        case other => fail(s"$other")
      }
    exact(columnRead(t), 1) shouldBe Some("raw")
    exact(columnRead(t.copy(tableType = TableType.FieldCapabilities)), 1) shouldBe None
    // over a pattern too, whose merged column is another index's `keyword`
    val p = pattern(
      """"c":{"type":"keyword"}""",
      """"c":{"type":"text","fields":{"raw":{"type":"keyword"}}}"""
    )
    exact(columnRead(p), 1) shouldBe Some("raw")
    val caps = columnRead(p.copy(tableType = TableType.FieldCapabilities))
    caps.analyzedText should not be empty
    exact(caps, 1) shouldBe None
  }
}
