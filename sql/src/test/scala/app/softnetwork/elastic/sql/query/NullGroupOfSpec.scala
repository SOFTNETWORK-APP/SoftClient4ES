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
import app.softnetwork.elastic.sql.{BooleanValue, ObjectValue, StringValue, Value}
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.schema.{
  mapper,
  CompositeKey,
  IngestPipelineType,
  IngestProcessor,
  IngestProcessorType,
  PrimaryKeyProcessor,
  Table,
  TableType
}
import app.softnetwork.elastic.sql.transform.TermsGroupBy
import com.fasterxml.jackson.databind.JsonNode
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.collection.immutable.ListMap

/** TF-2c -- the ONE decision per GROUP BY level whether it answers its NULL group
  * (`SingleSearch.nullGroups`, D6), the order its rows take (`GroupedRowOrder`, D5), and the view
  * key that keeps a NULL group apart (`PrimaryKeyProcessor.nullAware`,
  * `TermsGroupBy.missingBucket`, D10).
  *
  * The D6 table was measured on both majors against DuckDB 1.5.5: a Keep level answered by the
  * counterfactual equals DuckDB; a Drop level was RIGHT at main and the counterfactual added a NULL
  * row DuckDB does not have. The refusals keep main's text.
  */
class NullGroupOfSpec extends AnyFlatSpec with Matchers {

  private def single(sql: String): SingleSearch =
    Parser(sql) match {
      case Right(ss: SingleSearch) => ss
      case other                   => fail(s"[$sql] expected a SingleSearch, got $other")
    }

  private def decisions(sql: String): Seq[(String, NullGroup)] = {
    val ss = single(sql)
    ss.buckets.map(b => b.name -> ss.nullGroupOf(b))
  }

  private val one = "SELECT pz, COUNT(*) AS c, SUM(n) AS s FROM t "
  private val two = "SELECT g, pz, COUNT(*) AS c FROM t "

  // ------------------------------------------------------------------------------- D6: the table

  "nullGroups" should "keep the NULL group of a level no condition removes" in {
    decisions(one + "GROUP BY pz") shouldBe Seq("pz" -> NullGroup.Keep)
    decisions(two + "GROUP BY g, pz") shouldBe Seq("g" -> NullGroup.Keep, "pz" -> NullGroup.Keep)
    // G12: WHERE keeps the NULL rows only
    decisions(one + "WHERE pz IS NULL GROUP BY pz") shouldBe Seq("pz" -> NullGroup.Keep)
  }

  it should "keep it under an aggregate-only HAVING, which filters the NULL group as any (H1 H8 H13)" in {
    decisions(one + "GROUP BY pz HAVING COUNT(*) > 1") shouldBe Seq("pz" -> NullGroup.Keep)
    decisions(one + "GROUP BY pz HAVING SUM(n) > 40") shouldBe Seq("pz" -> NullGroup.Keep)
    decisions(two + "GROUP BY g, pz HAVING COUNT(*) > 1") shouldBe
    Seq("g" -> NullGroup.Keep, "pz" -> NullGroup.Keep)
  }

  it should "drop it where a HAVING leaf filters the key (H2 H4 H5 H7)" in {
    Seq(
      "pz IS NOT NULL",
      "pz <> 'a'",
      "pz IN ('a', 'b')",
      "COUNT(*) > 1 AND pz <> 'a'"
    ).foreach { having =>
      withClue(having) {
        decisions(one + s"GROUP BY pz HAVING $having") shouldBe Seq("pz" -> NullGroup.Drop)
      }
    }
  }

  it should "drop only the level a HAVING key filter reads (H15 H16)" in {
    decisions(two + "GROUP BY g, pz HAVING g <> 'y'") shouldBe
    Seq("g" -> NullGroup.Drop, "pz" -> NullGroup.Keep)
    decisions(two + "GROUP BY g, pz HAVING pz IN ('a', 'b')") shouldBe
    Seq("g" -> NullGroup.Keep, "pz" -> NullGroup.Drop)
  }

  it should "drop it where a top-level WHERE conjunct rejects a NULL key (G13 H17)" in {
    Seq(
      "pz IS NOT NULL",
      "pz = 'a'",
      "pz <> 'a'",
      "pz IN ('a', 'b')",
      "pz LIKE 'a%'",
      "n > 1 AND pz IS NOT NULL"
    ).foreach { where =>
      withClue(where) {
        decisions(one + s"WHERE $where GROUP BY pz") shouldBe Seq("pz" -> NullGroup.Drop)
      }
    }
    // H17: WHERE drops the outer NULL group, the inner one is kept
    decisions(two + "WHERE g IS NOT NULL GROUP BY g, pz") shouldBe
    Seq("g" -> NullGroup.Drop, "pz" -> NullGroup.Keep)
  }

  it should "keep it where WHERE does not reject a NULL key on every row" in {
    Seq(
      // a disjunct may keep the NULL rows
      "pz = 'a' OR n > 1",
      // another column
      "n > 1",
      // a function of the key: COALESCE(pz, 'x') is 'x' on every NULL pz, so the NULL rows stay
      "COALESCE(pz, 'x') = 'x'"
    ).foreach { where =>
      withClue(where) {
        decisions(one + s"WHERE $where GROUP BY pz") shouldBe Seq("pz" -> NullGroup.Keep)
      }
    }
  }

  it should "keep every level of a window request, which has no GROUP BY" in {
    val ss = single("SELECT pz, SUM(n) OVER (PARTITION BY pz) AS w FROM t")
    ss.buckets should not be empty
    ss.buckets.foreach(b => ss.nullGroupOf(b) shouldBe NullGroup.Keep)
  }

  it should "be computed once per statement" in {
    val ss = single(two + "GROUP BY g, pz HAVING g <> 'y'")
    ss.nullGroups should be theSameInstanceAs ss.nullGroups
  }

  "a level's key" should "say whether it can be NULL: a column and a function of it can, a defaulted COALESCE cannot (D2)" in {
    single(one + "GROUP BY pz").buckets.head.keyMayBeNull shouldBe true
    // a chained function reads the key's nameless identifier: never its own `nullable`
    single(
      "SELECT UPPER(pz) AS k, COUNT(*) AS c FROM t GROUP BY UPPER(pz)"
    ).buckets.head.keyMayBeNull shouldBe true
    single(
      "SELECT ROUND(x, 1) AS k, COUNT(*) AS c FROM t GROUP BY ROUND(x, 1)"
    ).buckets.head.keyMayBeNull shouldBe true
    single(
      "SELECT COALESCE(pz, qz) AS k, COUNT(*) AS c FROM t GROUP BY COALESCE(pz, qz)"
    ).buckets.head.keyMayBeNull shouldBe true
    // a NULL test answers TRUE or FALSE
    single(
      "SELECT ISNULL(pz) AS k, COUNT(*) AS c FROM t GROUP BY ISNULL(pz)"
    ).buckets.head.keyMayBeNull shouldBe false
    single(
      "SELECT DATE_TRUNC(d, MONTH) AS k, COUNT(*) AS c FROM t GROUP BY DATE_TRUNC(d, MONTH)"
    ).buckets.head.keyMayBeNull shouldBe true
    single(
      "SELECT COALESCE(pz, 'none') AS k, COUNT(*) AS c FROM t GROUP BY COALESCE(pz, 'none')"
    ).buckets.head.keyMayBeNull shouldBe false
  }

  "a HAVING test of the key for NULL" should "keep main's refusal text (H3)" in {
    Parser(one + "GROUP BY pz HAVING pz IS NULL") match {
      case Left(error) => error.msg should startWith("HAVING cannot filter on pz IS NULL")
      case other       => fail(s"expected the refusal, got $other")
    }
  }

  // --------------------------------------------------------------------------- D5: row order

  "GroupedRowOrder" should "order ONE level whose NULL group is kept under an aggregate ORDER BY" in {
    // O13 / O12: the NULL row is placed by its aggregate, then cut with the others
    val order = GroupedRowOrder.of(single(one + "GROUP BY pz ORDER BY c DESC LIMIT 2"))
    order.map(_.sortKeys) shouldBe Some(Seq("c" -> Desc))
    order.flatMap(_.limit) shouldBe Some(2)
    // ... and keep the level's own size: its top n holds the global top n but the NULL row
    val ss = single(one + "GROUP BY pz ORDER BY c DESC LIMIT 2")
    GroupedRowOrder.levelSize(ss)(ss.buckets.head) shouldBe None
  }

  it should "cut ONE level whose NULL group is kept under a LIMIT, the NULL row last" in {
    GroupedRowOrder.of(single(one + "GROUP BY pz LIMIT 3")) shouldBe
    Some(GroupedRowOrder(Nil, Some(3)))
    GroupedRowOrder.of(single(one + "GROUP BY pz ORDER BY pz DESC LIMIT 3")) shouldBe
    Some(GroupedRowOrder(Nil, Some(3)))
  }

  it should "leave ONE level whose NULL group is dropped as main does" in {
    GroupedRowOrder.of(single(one + "WHERE pz IS NOT NULL GROUP BY pz LIMIT 3")) shouldBe None
    GroupedRowOrder.of(
      single(one + "GROUP BY pz HAVING pz <> 'a' ORDER BY c DESC LIMIT 3")
    ) shouldBe
    None
    // no LIMIT, no aggregate sort: the level's own order, the NULL row read last
    GroupedRowOrder.of(single(one + "GROUP BY pz ORDER BY pz DESC")) shouldBe None
  }

  it should "place a NULL key last under DESC too: a DESC level key reads NULL below every value" in {
    val order = GroupedRowOrder.of(single(two + "GROUP BY g, pz ORDER BY pz DESC LIMIT 4"))
    order.map(_.sortKeys) shouldBe Some(Seq("pz" -> Desc))
    order.map(_.lowNulls) shouldBe Some(Set("pz"))
    GroupedRowOrder
      .of(single(two + "GROUP BY g, pz ORDER BY pz ASC LIMIT 4"))
      .map(_.lowNulls) shouldBe Some(Set.empty[String])
  }

  it should "leave a UNION ALL leg of one level on the one-shot parse (A-9)" in {
    GroupedRowOrder.ofSeveralLevels(single(one + "GROUP BY pz ORDER BY c DESC LIMIT 2")) shouldBe
    None
    GroupedRowOrder.ofSeveralLevels(single(two + "GROUP BY g, pz LIMIT 2")).isDefined shouldBe true
  }

  it should "place ONE level's NULL row among the others as they come, and sort several levels' rows (AC10f, A-14)" in {
    def presorted(sql: String): Option[GroupedRowOrder.Presorted] =
      GroupedRowOrder.of(single(sql)).map(_.presorted)
    // ONE level, whatever its order: the rows keep Elasticsearch's order, the NULL row is placed
    // among them, the level's key column naming it
    Seq(
      one + "GROUP BY pz ORDER BY c DESC LIMIT 2",
      one + "GROUP BY pz ORDER BY s ASC",
      "SELECT pz, MAX(n) AS m FROM t GROUP BY pz ORDER BY m DESC LIMIT 2",
      "SELECT pz, MIN(n) AS m FROM t GROUP BY pz ORDER BY m ASC LIMIT 2",
      // an aggregate only the ORDER BY reads
      "SELECT pz FROM t GROUP BY pz ORDER BY COUNT(*) DESC LIMIT 2",
      // an AVG, whose group with no value Elasticsearch does not place alike on every major
      "SELECT pz, AVG(n) AS a FROM t GROUP BY pz ORDER BY a DESC LIMIT 2",
      // a key after the aggregate: Elasticsearch breaks the ties by the key ascending
      one + "GROUP BY pz ORDER BY c DESC, pz DESC LIMIT 2",
      // the key first: Elasticsearch orders the level by the aggregate
      one + "GROUP BY pz ORDER BY pz, c DESC LIMIT 2",
      // two aggregates
      one + "GROUP BY pz ORDER BY c DESC, s ASC LIMIT 2"
    ).foreach { sql =>
      withClue(s"[$sql] ")(presorted(sql) shouldBe Some(GroupedRowOrder.Presorted.Placed("pz")))
    }
    // a date histogram, which is sent ordered by its key only: by its column too
    val months = single(
      "SELECT DATE_TRUNC(d, MONTH) AS k, COUNT(*) AS c FROM t GROUP BY DATE_TRUNC(d, MONTH) " +
      "ORDER BY c DESC LIMIT 2"
    )
    months.buckets.map(_.isDateHistogram) shouldBe Seq(true)
    GroupedRowOrder.of(months).map(_.presorted) shouldBe
    Some(GroupedRowOrder.Presorted.Placed(months.buckets.head.name))
    // several levels: every row is sorted, a NULL group's row told by its key columns
    presorted(two + "GROUP BY g, pz ORDER BY c DESC LIMIT 2") shouldBe
    Some(GroupedRowOrder.Presorted.Sorted(Seq("g", "pz")))
    presorted(two + "GROUP BY g, pz ORDER BY pz DESC LIMIT 4") shouldBe
    Some(GroupedRowOrder.Presorted.Sorted(Seq("g", "pz")))
    // ...and an order that sorts nothing -- a cut, a skip -- names none
    GroupedRowOrder.of(single(one + "GROUP BY pz LIMIT 3")).map(_.presorted) shouldBe
    Some(GroupedRowOrder.Presorted.No)
    GroupedRowOrder.of(single(two + "GROUP BY g, pz LIMIT 3")).map(_.presorted) shouldBe
    Some(GroupedRowOrder.Presorted.No)
    GroupedRowOrder
      .of(single(one + "WHERE pz IS NOT NULL GROUP BY pz LIMIT 3 OFFSET 1"))
      .map(_.presorted) shouldBe Some(GroupedRowOrder.Presorted.No)
    // a UNION ALL leg's rows renamed to the first branch's columns: its key column too
    GroupedRowOrder.Presorted.Placed("qz").renamed(Map("qz" -> "pz")) shouldBe
    GroupedRowOrder.Presorted.Placed("pz")
    GroupedRowOrder.Presorted
      .Sorted(Seq("g", "qz"))
      .renamed(c => if (c == "qz") "pz" else c) shouldBe
    GroupedRowOrder.Presorted.Sorted(Seq("g", "pz"))
    GroupedRowOrder.Presorted.No.renamed(_ => "x") shouldBe GroupedRowOrder.Presorted.No
  }

  it should "cut to the LIMIT the rows it gives no order, once a level keeps its NULL group (R0-2)" in {
    // Elasticsearch's `terms` size was their only cut; each NULL group comes on top of it
    Seq(
      // a sort key that is neither a level nor an aggregate (L3, L5, L6), on one level or two
      one + "GROUP BY pz ORDER BY LENGTH(pz) LIMIT 2",
      one + "GROUP BY pz ORDER BY UPPER(pz) LIMIT 2",
      one + "GROUP BY pz ORDER BY COUNT(*) + 1 DESC LIMIT 2",
      two + "GROUP BY g, pz ORDER BY LENGTH(pz) LIMIT 2",
      // a window function beside the GROUP BY (L17)
      "SELECT pz, COUNT(*) AS c, RANK() OVER (ORDER BY COUNT(*) DESC) AS r FROM t GROUP BY pz " +
      "LIMIT 2",
      // a level over an UNNEST element, beside a root level (L14) or alone (N3)
      "SELECT t.cat AS cat, i.sku AS sku, MIN(i.qty) AS m FROM t JOIN UNNEST(t.items) AS i " +
      "GROUP BY t.cat, i.sku LIMIT 2",
      "SELECT i.sku AS sku, MIN(i.qty) AS m FROM t JOIN UNNEST(t.items) AS i GROUP BY i.sku LIMIT 2"
    ).foreach { sql =>
      withClue(s"[$sql] ") {
        val ss = single(sql)
        GroupedRowOrder.of(ss) shouldBe Some(GroupedRowOrder(Nil, Some(2)))
        // it sorts and skips nothing: no level's size, no route, no aggregate read moves
        GroupedRowOrder.ofSeveralLevels(ss) shouldBe None
        ss.buckets.foreach(level => GroupedRowOrder.levelSize(ss)(level) shouldBe None)
        GroupedRowOrder.readAggregations(ss) shouldBe ss.sqlAggregations
      }
    }
  }

  it should "leave the rows it gives no order as main does with no NULL group kept or no LIMIT" in {
    GroupedRowOrder.of(
      single(one + "WHERE pz IS NOT NULL GROUP BY pz ORDER BY LENGTH(pz) LIMIT 2")
    ) shouldBe None
    GroupedRowOrder.of(single(one + "GROUP BY pz ORDER BY LENGTH(pz)")) shouldBe None
    GroupedRowOrder.of(
      single("SELECT i.sku AS sku, MIN(i.qty) AS m FROM t JOIN UNNEST(t.items) AS i GROUP BY i.sku")
    ) shouldBe None
    // an OFFSET the rows cannot skip in the statement's order stays refused, by main's text
    Parser(one + "GROUP BY pz ORDER BY LENGTH(pz) LIMIT 2 OFFSET 1") match {
      case Left(error) =>
        error.msg should include(
          "OFFSET is not supported with an ORDER BY over an expression that is neither a GROUP BY " +
          "key nor an aggregate"
        )
      case other => fail(s"expected the refusal, got $other")
    }
  }

  // ------------------------------------------------------------------- D10: the view key (AC9)

  private val pin =
    "String nul = Character.toString((char) 0); " +
    "String c0 = ctx['g'] == null ? nul : ctx['g'].toString(); " +
    "String c1 = ctx['kw'] == null ? nul : ctx['kw'].toString(); " +
    "ctx._id = c0 + '||' + c1;"

  "a NULL-aware view key" should "render the script measured on Elasticsearch 8.18.3" in {
    val pk = PrimaryKeyProcessor(column = "_id", value = Seq("g", "kw"), nullAware = true)
    pk.processorType shouldBe IngestProcessorType.Script
    val script = pk.node.get("script")
    script.get("source").asText() shouldBe pin
    script.get("lang").asText() shouldBe "painless"
    script.has("field") shouldBe false
    script.has("ignore_empty_value") shouldBe false
    CompositeKey.nullAwareScript(Seq("g", "kw")) shouldBe pin
    CompositeKey.NullComponent shouldBe "\u0000"
  }

  it should "read back as itself, whatever its description, with no pipeline diff" in {
    val pk = PrimaryKeyProcessor(column = "_id", value = Seq("g", "kw"), nullAware = true)
    val back = IngestProcessor(IngestPipelineType.Default, pk.node)
    back match {
      // the read-back holds the description the processor was sent with
      case p: PrimaryKeyProcessor => p.copy(description = None) shouldBe pk
      case other                  => fail(s"expected the key, got $other")
    }
    pk.diff(back) shouldBe None
    back.node shouldBe pk.node
    // Elasticsearch 6.8 keeps no description: recognised by its source
    val bare = pk.node.deepCopy()
    bare
      .get("script")
      .asInstanceOf[com.fasterxml.jackson.databind.node.ObjectNode]
      .remove("description")
    IngestProcessor(IngestPipelineType.Default, bare) match {
      case p: PrimaryKeyProcessor =>
        p.nullAware shouldBe true
        p.value shouldBe Seq("g", "kw")
      case other => fail(s"expected the key, got $other")
    }
  }

  it should "read a dotted column along its path, and back" in {
    val source = CompositeKey.nullAwareScript(Seq("a.b", "it's"))
    source should include("ctx['a']?.get('b')")
    source should include("ctx['it\\'s']")
    CompositeKey.nullAwareColumns(source) shouldBe Some(Seq("a.b", "it's"))
  }

  it should "leave every other script and the template key as they are" in {
    CompositeKey.nullAwareColumns("ctx._id = ctx.g;") shouldBe None
    CompositeKey.nullAwareColumns(pin.replace("ctx._id", "ctx.x")) shouldBe None
    val template = PrimaryKeyProcessor(column = "_id", value = Seq("g", "kw"))
    template.processorType shouldBe IngestProcessorType.Set
    template.node.get("set").get("value").asText() shouldBe "{{g}}||{{kw}}"
    IngestProcessor(IngestPipelineType.Default, template.node) match {
      case p: PrimaryKeyProcessor =>
        p.nullAware shouldBe false
        p.value shouldBe Seq("g", "kw")
      case other => fail(s"expected the key, got $other")
    }
  }

  it should "replace the template key of the table it is passed to, and no other" in {
    val table =
      Parser("CREATE TABLE v (g KEYWORD, kw KEYWORD, c BIGINT, PRIMARY KEY (g, kw))") match {
        case Right(ct: CreateTable) => ct.schema
        case other                  => fail(s"expected a CREATE TABLE, got $other")
      }
    def idProcessors(t: Table): Seq[app.softnetwork.elastic.sql.schema.IngestProcessor] =
      t.defaultPipeline.processors.filter(_.column == "_id")
    idProcessors(table).map(_.processorType) shouldBe Seq(IngestProcessorType.Set)
    val nullAware = PrimaryKeyProcessor(column = "_id", value = Seq("g", "kw"), nullAware = true)
    val view = table.copy(processors = Seq(nullAware))
    idProcessors(view) shouldBe Seq(nullAware)
    // a NULL-aware processor of another key is not this table's key
    val stale = PrimaryKeyProcessor(column = "_id", value = Seq("g"), nullAware = true)
    idProcessors(table.copy(processors = Seq(stale))).map(_.processorType) shouldBe
    Seq(IngestProcessorType.Set)
  }

  // ---------------------------- A-15: the DDL text carries the NULL-aware key (`_meta`, U1-U5)

  private def created(sql: String): CreateTable =
    Parser(sql) match {
      case Right(ct: CreateTable) => ct
      case other                  => fail(s"[$sql] expected a CREATE TABLE, got $other")
    }

  private val viewKey =
    PrimaryKeyProcessor(column = "_id", value = Seq("g", "kw"), nullAware = true)

  /** The view without its NULL-aware key: the text 0.25.0 printed. */
  private lazy val templateView: Table =
    created("CREATE TABLE v (g KEYWORD, kw KEYWORD, c BIGINT, PRIMARY KEY (g, kw))").schema
      .copy(tableType = TableType.MaterializedView)
      .update()

  /** A two-key view keeping its NULL groups, as the extension passes it to core. */
  private lazy val nullAwareView: Table = templateView.copy(processors = Seq(viewKey)).update()

  private def keyProcessors(t: Table): Seq[IngestProcessor] =
    t.defaultPipeline.processors.filter(_.column == "_id")

  private def metaOf(t: Table): ListMap[String, Value[_]] =
    t.mappings.get("_meta") match {
      case Some(ObjectValue(meta)) => meta
      case other                   => fail(s"${t.name}: no _meta, $other")
    }

  /** `_meta` holding the key alone. */
  private val keyOnly: ListMap[String, Value[_]] =
    ListMap(CompositeKey.NullAwareMetaKey -> BooleanValue(true))

  /** The key's entry as `ObjectValue.ddl` renders it inside `_meta`. */
  private val keyText: String = ObjectValue(keyOnly).ddl.stripPrefix("(").stripSuffix(")")

  private def occurrences(text: String, of: String): Int = text.split(of, -1).length - 1

  /** The table read from the mapping and settings of `mappingsOf` WITH the pipeline of `pipelineOf`
    * (the read pipeline is the truth).
    */
  private def shown(mappingsOf: Table, pipelineOf: Table): Table = {
    val mappings = mapper.createObjectNode()
    mappings.set[JsonNode]("mappings", mappingsOf.indexMappings)
    val settings = mapper.createObjectNode()
    settings.set[JsonNode]("settings", mappingsOf.indexSettings)
    Index(
      name = "v",
      mappings = mappings,
      settings = settings,
      defaultPipeline = Some(pipelineOf.defaultPipelineNode)
    ).schema
  }

  /** The table `loadSchema` reads (SHOW CREATE TABLE, a CTAS source, ALTER): `Index(v, json)` over
    * the `GET /v` document of `t`, its mapping and settings, and NO pipeline.
    */
  private def loaded(t: Table): Table = {
    val document = mapper.createObjectNode()
    document.set[JsonNode]("mappings", t.indexMappings)
    document.set[JsonNode]("settings", t.indexSettings)
    val root = mapper.createObjectNode()
    root.set[JsonNode]("v", document)
    Index("v", mapper.writeValueAsString(root)).schema
  }

  "a NULL-aware view key in the DDL text (A-15)" should "render in _meta, and nothing else (U1)" in {
    metaOf(nullAwareView).get(CompositeKey.NullAwareMetaKey) shouldBe Some(BooleanValue(true))
    nullAwareView.sql should include(s"_meta = ${ObjectValue(metaOf(nullAwareView)).ddl}")
    // right after the key's columns
    metaOf(nullAwareView).keys.take(2).toList shouldBe
    List("primary_key", CompositeKey.NullAwareMetaKey)
    // the counterfactual: the template view's text has no key, and is the view's without it
    metaOf(templateView).contains(CompositeKey.NullAwareMetaKey) shouldBe false
    templateView.sql should not include CompositeKey.NullAwareMetaKey
    nullAwareView.sql.replace(s", $keyText", "") shouldBe templateView.sql
  }

  it should "resolve from the text to the same key and pipeline, a fixed point (U2)" in {
    val back = created(nullAwareView.sql).schema
    keyProcessors(back) shouldBe Seq(viewKey)
    back.defaultPipeline.node shouldBe nullAwareView.defaultPipeline.node
    back.sql shouldBe nullAwareView.sql
    // the counterfactual: the template text resolves to the template key
    keyProcessors(created(templateView.sql).schema).map(_.processorType) shouldBe
    Seq(IngestProcessorType.Set)
  }

  it should "be read by one function, and re-derived by every update() (U3)" in {
    val declared = ListMap[String, Value[_]]("_meta" -> ObjectValue(keyOnly))
    CompositeKey.declaredNullAware(declared, List("g", "kw")) shouldBe Some(viewKey)
    // the key without a PRIMARY KEY gives nothing
    CompositeKey.declaredNullAware(declared, Nil) shouldBe None
    val keyless =
      created(s"CREATE TABLE w (g KEYWORD, c BIGINT) OPTIONS (mappings = (_meta = ($keyText)))")
    keyless.schema.nullAwareKey shouldBe None
    metaOf(keyless.schema).contains(CompositeKey.NullAwareMetaKey) shouldBe false
    // the key without a NULL-aware processor: update() drops it
    val stray: ListMap[String, Value[_]] =
      metaOf(templateView).updated(CompositeKey.NullAwareMetaKey, BooleanValue(true))
    templateView
      .copy(mappings = templateView.mappings.updated("_meta", ObjectValue(stray)))
      .update()
      .sql shouldBe templateView.sql
    // a NULL-aware processor of other columns is not this key: no key either
    templateView.copy(processors = Seq(viewKey.copy(value = Seq("g")))).update().sql shouldBe
    templateView.sql
    // a stale value gives neither the NULL-aware processor nor the key
    Seq[Value[_]](BooleanValue(false), StringValue("true")).foreach { stale =>
      val text =
        nullAwareView.sql.replace(keyText, s"${CompositeKey.NullAwareMetaKey} = ${stale.ddl}")
      val schema = created(text).schema
      withClue(s"[$text] ") {
        keyProcessors(schema).map(_.processorType) shouldBe Seq(IngestProcessorType.Set)
        schema.sql shouldBe templateView.sql
      }
    }
    // update().update() renders it once
    val twice = nullAwareView.update()
    twice.sql shouldBe nullAwareView.sql
    occurrences(twice.sql, CompositeKey.NullAwareMetaKey) shouldBe 1
  }

  it should "be read from a read pipeline, which wins over a stored _meta (U4)" in {
    // a NULL-aware pipeline under a `_meta` with no key: the key in the text, read back NULL-aware
    val nullAware = shown(templateView, nullAwareView)
    occurrences(nullAware.sql, keyText) shouldBe 1
    keyProcessors(created(nullAware.sql).schema) shouldBe Seq(viewKey)
    // the counterfactual: a template pipeline under a `_meta` holding the key gives no key
    val template = shown(nullAwareView, templateView)
    template.sql should not include CompositeKey.NullAwareMetaKey
    keyProcessors(created(template.sql).schema).map(_.processorType) shouldBe
    Seq(IngestProcessorType.Set)
  }

  it should "be read by SHOW CREATE TABLE from the stored _meta when no pipeline is read (U4b)" in {
    // `loadSchema` reads no pipeline: the key `_meta` holds, so the text the read pipeline gives
    val withKey = loaded(nullAwareView)
    occurrences(withKey.sql, keyText) shouldBe 1
    keyProcessors(withKey) shouldBe Seq(viewKey)
    keyProcessors(created(withKey.sql).schema) shouldBe Seq(viewKey)
    withKey.sql shouldBe shown(nullAwareView, nullAwareView).sql
    // the counterfactual: no key in `_meta` gives the template, byte-identical
    val withoutKey = loaded(templateView)
    withoutKey.sql should not include CompositeKey.NullAwareMetaKey
    keyProcessors(withoutKey).map(_.processorType) shouldBe Seq(IngestProcessorType.Set)
    withoutKey.sql shouldBe withKey.sql.replace(s", $keyText", "")
    withoutKey.sql shouldBe shown(templateView, templateView).sql
  }

  it should "follow a CREATE TABLE AS SELECT only when it projects the whole key (U5)" in {
    val whole = nullAwareView.mergeWithSearch(single("SELECT g, kw, c FROM v"))
    metaOf(whole).get(CompositeKey.NullAwareMetaKey) shouldBe Some(BooleanValue(true))
    keyProcessors(whole) shouldBe Seq(viewKey)
    // a subset of the key does not tell the rows apart: no key at all, nor its processor
    val subset = nullAwareView.mergeWithSearch(single("SELECT g, c FROM v"))
    metaOf(subset).contains(CompositeKey.NullAwareMetaKey) shouldBe false
    subset.primaryKey shouldBe Nil
    keyProcessors(subset) shouldBe empty
    // nor does `*`, which inherits none
    keyProcessors(nullAwareView.mergeWithSearch(single("SELECT * FROM v"))) shouldBe empty
  }

  it should "follow it from a CTAS source loaded with no pipeline (U5b)" in {
    // the source as `ctasTargetTable` loads it (`loadSchema`): `Index(v, json).schema`
    val source = loaded(nullAwareView)
    val whole = source.mergeWithSearch(single("SELECT g, kw, c FROM v"))
    metaOf(whole).get(CompositeKey.NullAwareMetaKey) shouldBe Some(BooleanValue(true))
    keyProcessors(whole) shouldBe Seq(viewKey)
    // a subset of the key: no key, nor its processor
    val subset = source.mergeWithSearch(single("SELECT g, c FROM v"))
    metaOf(subset).contains(CompositeKey.NullAwareMetaKey) shouldBe false
    keyProcessors(subset) shouldBe empty
  }

  // ------------------- Amendment 2: a write's client `_id`, as the key's pipeline writes it (U6)

  "a NULL-aware key's client _id" should "be its script's: NUL for NULL or absent (U6)" in {
    val e = "x||"
    val n = "x||\u0000"
    def nullAwareId(document: Map[String, Any], columns: String*): String =
      CompositeKey.idOf(document, columns, CompositeKey.Form.NullAware)
    nullAwareId(Map("a" -> "x", "b" -> null), "a", "b") shouldBe n
    nullAwareId(Map("a" -> "x"), "a", "b") shouldBe n
    // "" is a value, apart from NULL
    nullAwareId(Map("a" -> "x", "b" -> ""), "a", "b") shouldBe e
    // one key: its NULL is the NUL alone
    nullAwareId(Map("k" -> null), "k") shouldBe CompositeKey.NullComponent
    // a value is its text, each column in the key's order, equal values kept apart
    nullAwareId(Map("a" -> 7, "b" -> 7), "a", "b") shouldBe "7||7"
    nullAwareId(Map("a" -> "x", "b" -> "y"), "b", "a") shouldBe "y||x"
    // its script's `toString()`: nothing is escaped, and a dotted column is read along its path
    nullAwareId(Map("a" -> """DOM\bob"""), "a") shouldBe """DOM\bob"""
    nullAwareId(Map("a" -> Map("b" -> 1)), "a.b") shouldBe "1"
    nullAwareId(Map("a" -> null), "a.b") shouldBe CompositeKey.NullComponent
    // the counterfactual: the template key renders an absent column "", the `_id` of ''
    val template = CompositeKey.Form.Template("t_ddl_default_pipeline")
    CompositeKey.idOf(Map("a" -> "x"), Seq("a", "b"), template) shouldBe e
    CompositeKey.idOf(Map("a" -> "x", "b" -> ""), Seq("a", "b"), template) shouldBe e
    CompositeKey.idOf(Map("a" -> 7, "b" -> 7), Seq("a", "b"), template) shouldBe "7||7"
  }

  "a view's terms group source" should "ask for the NULL group only when it keeps one" in {
    mapper.writeValueAsString(TermsGroupBy("g").node) shouldBe """{"terms":{"field":"g"}}"""
    mapper.writeValueAsString(TermsGroupBy("g", missingBucket = true).node) shouldBe
    """{"terms":{"field":"g","missing_bucket":true}}"""
  }
}
