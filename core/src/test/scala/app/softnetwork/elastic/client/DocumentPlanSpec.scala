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

import app.softnetwork.elastic.schema.Index
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.SingleSearch
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.TextNode
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.slf4j.{Logger, LoggerFactory}

import scala.collection.immutable.ListMap
import scala.jdk.CollectionConverters._

/** TF-1a (D5, D6, D-TF-16) -- the DOCUMENT plan (`HitReading.document`), built by
  * `SchemaColumns.of` for the `DocumentContext` marker a write reads its SELECT in: each `_source`
  * key as stored -- text exact, dates typed: a keyword as its own text, a column mapped as a date,
  * at any depth, as 0.25.0 read it --, each computed value and aggregate by its type, a dotted
  * column kept nested, a DATE partition paired by instant on both sides of the window join (TF-2a:
  * its doc value), and the `_source` keys of the unselected uncovered partition paths dropped by
  * the window projection. One case per kind; network-free (canned responses).
  */
class DocumentPlanSpec extends AnyFlatSpec with Matchers {

  private val version = "8.18.3"

  private val schema =
    Index(
      "tf1a_dp",
      """{"tf1a_dp": {"aliases": {}, "mappings": {"_meta": {"columns": {}},
        | "properties": {"id": {"type": "keyword"}, "g": {"type": "keyword"},
        |   "n": {"type": "integer"}, "d": {"type": "date", "format": "yyyy-MM-dd"},
        |   "dc": {"type": "date", "format": "dd/MM/yyyy"},
        |   "ts": {"type": "date", "format": "strict_date_time"}, "kw": {"type": "keyword"},
        |   "obj": {"properties": {"a": {"type": "integer"}, "b": {"type": "integer"},
        |     "at": {"type": "keyword"}, "dt": {"type": "date", "format": "strict_date_time"}}},
        |   "children": {"type": "nested", "properties": {"name": {"type": "keyword"},
        |     "q": {"type": "integer"}, "dt": {"type": "date", "format": "strict_date_time"}}}}},
        | "settings": {"index": {"number_of_shards": "1"}}}}""".stripMargin
    ).schema

  private def statement(sql: String, typed: Boolean = true): SingleSearch = Parser(sql) match {
    case Right(s: SingleSearch) => if (typed) s.update(Some(schema)) else s
    case other                  => fail(s"[$sql] expected a SingleSearch, got $other")
  }

  private def document(single: SingleSearch): SchemaColumns =
    SchemaColumns.of(single, DocumentContext(), Some(version)) match {
      case s: SchemaColumns => s
      case other            => fail(s"[${single.sql}] expected the document plan, got $other")
    }

  private def native(single: SingleSearch): SchemaColumns =
    SchemaColumns.of(single, NativeContext, Some(version)) match {
      case s: SchemaColumns => s
      case other            => fail(s"[${single.sql}] expected the native plan, got $other")
    }

  private def outputs(single: SingleSearch): Seq[String] =
    single.select.fieldsWithComputedAliases.map(_.outputName)

  private def hitsPage(hits: String*): String =
    s"""{"hits": {"total": ${hits.size}, "hits": [${hits.mkString(",")}]}}"""

  private def rows(
    single: SingleSearch,
    page: String,
    ctx: ConversionContext,
    aggregations: ListMap[String, ClientAggregation] = ListMap.empty
  ): Seq[ListMap[String, Any]] =
    ElasticConversion
      .parseResponse(page, single.fieldAliases, aggregations, outputs(single))(ctx)
      .get

  private def isList(v: Any): Boolean = v.isInstanceOf[Iterable[_]] || v.isInstanceOf[Array[_]]

  /** The document a write stores for `row`: `IndicesApi.runInsertByQuery`'s post-map (D8), `_id`
    * out, then `mapToJsonNode` (Jackson's JavaTimeModule: a temporal cell as its ISO text). A
    * `_source` key is read as stored (D6): a keyword as its own text (A-2), a date as 0.25.0 read
    * it (D-TF-16), which this prints as 0.25.0 printed it.
    */
  private def written(row: ListMap[String, Any]): JsonNode =
    app.softnetwork.elastic.sql.serialization.mapToJsonNode(
      row - ElasticConversion.DocumentIdField
    )

  private def json(text: String): JsonNode =
    app.softnetwork.elastic.sql.serialization.JacksonConfig.objectMapper.readTree(text)

  /** 0.25.0's reading of a `_source` value (every one of them, then): its typed value where it
    * reads as a temporal (`jsonNodeToAny`).
    */
  private def v025(text: String): Any =
    ElasticConversion.jsonNodeToAny(TextNode.valueOf(text), ListMap.empty)

  /** The text 0.25.0's write stored for `text`: its 0.25.0 reading, printed by the post-map. */
  private def v025Written(text: String): String =
    written(ListMap("x" -> v025(text))).get("x").asText()

  /** The keys the document plan of a `tf1a_dp` statement reads by a `_source` reader (D-TF-16):
    * each column mapped as a date, each object or list holding one, and the flat dotted key of each
    * date under them.
    */
  private val dateKeys = Set("d", "dc", "ts", "obj", "obj.dt", "children", "children.dt")

  private val client = new NopeClientApi {
    override protected def logger: Logger = LoggerFactory.getLogger(classOf[DocumentPlanSpec])
  }

  behavior of "the document plan"

  it should "be built for the DocumentContext marker, never strict, never `*`-folded" in {
    Seq(
      "SELECT id, n FROM tf1a_dp",
      "SELECT * FROM tf1a_dp",
      "SELECT id, obj.a FROM tf1a_dp"
    ).foreach { sql =>
      withClue(s"[$sql] ") {
        val plan = document(statement(sql)).reading
        plan.document shouldBe true
        plan.strict shouldBe false
        plan.star shouldBe false
        // D-TF-16: a `_source` reader for the date-mapped keys only, every other key as stored
        plan.source.keySet.asScala.toSet shouldBe dateKeys
        plan.storedText shouldBe true
        plan.ignoredReaders.isEmpty shouldBe true
        plan.listPaths.isEmpty shouldBe true
        plan.inner shouldBe empty
        native(statement(sql)).reading.document shouldBe false
      }
    }
  }

  it should "read a computed column by its type, a scalar, and NULL where the hit has none" in {
    val single = statement("SELECT id, n + 1 AS n1 FROM tf1a_dp")
    val page = hitsPage(
      """{"_id": "1", "_source": {"id": "r1", "n": 1}, "fields": {"n1": [2]}}""",
      """{"_id": "3", "_source": {"id": "r3", "n": null}}"""
    )
    val doc = rows(single, page, document(single))
    val nat = rows(single, page, native(single))
    doc.map(_("n1")) shouldBe nat.map(_("n1"))
    isList(doc.head("n1")) shouldBe false
    Option(doc.head("n1")) should not be empty
    Option(doc(1).getOrElse("n1", null)) shouldBe None
  }

  it should "keep a `_source` date as 0.25.0 wrote it: an ISO date or a custom format's text" in {
    val single = statement("SELECT id, d, dc FROM tf1a_dp")
    // an ISO date and a custom-format one (`dd/MM/yyyy`): the document written is the `_source`
    // read, byte for byte -- never the query's typed rewrite (`2025-01-06T00:00:00Z`) its target
    // refuses
    val stored = """{"id": "r1", "d": "2025-01-06", "dc": "06/01/2025"}"""
    val page = hitsPage(s"""{"_id": "1", "_source": $stored}""")
    val row = rows(single, page, document(single)).head
    row("d") shouldBe v025("2025-01-06")
    written(row) shouldBe json(stored)
  }

  it should "write a keyword's ISO-like text verbatim and a date as 0.25.0 did, at every depth" in {
    val single = statement("SELECT id, ts, kw, obj, children FROM tf1a_dp")
    val text = "2025-01-06T10:15:30.000+02:00"
    // the text 0.25.0's write stored for a date (and for every ISO-like text, then)
    val printed = "2025-01-06T10:15:30+02:00"
    v025Written(text) shouldBe printed
    // a keyword, an object's keyword and a list element's keyword: each the text its source stored
    // (A-2), as the query answers it; a date, an object's date and a list element's date: each as
    // 0.25.0 read and wrote it (D-TF-16), so a target that took 0.25.0's write takes it
    val stored =
      s"""{"id": "r1", "ts": "$text", "kw": "$text", "obj": {"a": 1, "at": "$text", "dt": "$text"},
         | "children": [{"name": "$text", "q": 1, "dt": "$text"}]}""".stripMargin
    val expected =
      s"""{"id": "r1", "ts": "$printed", "kw": "$text",
         | "obj": {"a": 1, "at": "$text", "dt": "$printed"},
         | "children": [{"name": "$text", "q": 1, "dt": "$printed"}]}""".stripMargin
    val row = rows(single, hitsPage(s"""{"_id": "1", "_source": $stored}"""), document(single)).head
    row("ts") shouldBe v025(text)
    row("kw") shouldBe text
    written(row) shouldBe json(expected)
    // a flat dotted key of `_source` names the same fields
    val flat = s"""{"id": "r2", "obj.dt": "$text", "obj.at": "$text"}"""
    val flatRow = rows(single, hitsPage(s"""{"_id": "2", "_source": $flat}"""), document(single))
    written(flatRow.head) shouldBe json(
      s"""{"id": "r2", "obj.dt": "$printed", "obj.at": "$text"}"""
    )
  }

  it should "read every `_source` key as 0.25.0 and the query do when the statement has no schema" in {
    // D7: no mapping, no date to tell from a keyword -- the write stores what the query answers,
    // as 0.25.0 stored it
    val single = statement("SELECT id, ts, kw FROM tf1a_dp", typed = false)
    val text = "2025-01-06T10:15:30.000+02:00"
    val page = hitsPage(s"""{"_id": "1", "_source": {"id": "r1", "ts": "$text", "kw": "$text"}}""")
    val plan = document(single).reading
    plan.document shouldBe true
    plan.storedText shouldBe false
    plan.source.isEmpty shouldBe true
    val row = rows(single, page, document(single)).head
    row("ts") shouldBe v025(text)
    row("kw") shouldBe v025(text)
    row("kw") shouldBe rows(single, page, native(single)).head("kw")
  }

  it should "keep a dotted column nested (D13)" in {
    val single = statement("SELECT id, obj.a FROM tf1a_dp")
    val page = hitsPage("""{"_id": "1", "_source": {"id": "r1", "obj": {"a": 1, "b": 6}}}""")
    val row = rows(single, page, document(single)).head
    row("obj") shouldBe Map("a" -> 1, "b" -> 6)
    Option(row.getOrElse("obj.a", null)) shouldBe None
    // the query reads the path
    rows(single, page, native(single)).head("obj.a") shouldBe 1
  }

  it should "read no UNNEST element field by a typed reader, and keep the element conversions" in {
    val plain = statement("SELECT t.id, c.q FROM tf1a_dp AS t JOIN UNNEST(t.children) AS c")
    document(plain).reading.inner shouldBe empty
    native(plain).reading.inner should not be empty
    val converted = statement(
      "SELECT t.id, CAST(c.q AS VARCHAR) AS qs FROM tf1a_dp AS t " +
      "JOIN UNNEST(t.children) AS c"
    )
    native(converted).elements should not be empty
    document(converted).elements.keySet shouldBe native(converted).elements.keySet
  }

  it should "read an aggregate by its type, as the query does" in {
    val single = statement("SELECT g, SUM(n) AS s FROM tf1a_dp GROUP BY g")
    val aggs = ListMap(single.sqlAggregations.toSeq.map { case (k, v) =>
      k -> sqlAggregationToClientAggregation(v)
    }: _*)
    val page =
      """{"hits": {"total": 3, "hits": []}, "aggregations": {"g": {"buckets": [
        | {"key": "a", "doc_count": 2, "s": {"value": 3.0}},
        | {"key": "b", "doc_count": 1, "s": {"value": 4.0}}]}}}""".stripMargin
    val doc = rows(single, page, document(single), aggs)
    doc shouldBe rows(single, page, native(single), aggs)
    doc.map(_("g")) shouldBe Seq("a", "b")
    doc.foreach(row => isList(row("s")) shouldBe false)
  }

  it should "read a computed column with no schema as the native plan does (D7, D10)" in {
    val single = statement("SELECT id, UPPER(id) AS u FROM tf1a_dp", typed = false)
    val page =
      hitsPage("""{"_id": "1", "_source": {"id": "r1"}, "fields": {"u": ["R1"]}}""")
    rows(single, page, document(single)).map(_("u")) shouldBe
    rows(single, page, native(single)).map(_("u"))
  }

  // ---- the window join (D6; TF-2a) ------------------------------------------------------------

  /** The window aggregation request, as `SearchApi.buildWindowAggregationRequest` derives it. */
  private def aggregationRequest(request: SingleSearch): SingleSearch =
    request
      .copy(
        select = request.select.copy(fields = request.windowFields.map(_.update(request))),
        groupBy = None,
        orderBy = None,
        limit = None
      )
      .update()

  /** The join plan of `request` read in `context` (no scripted level: no translated body read). */
  private def plan(request: SingleSearch, context: ConversionContext): WindowJoin =
    WindowJoin.of(request, aggregationRequest(request), "{}", context, Some(version))

  private def baseContext(request: SingleSearch, join: WindowJoin, context: ConversionContext) =
    SchemaColumns.ofWindowBase(join, request.withoutWindows, context, Some(version))

  private def baseRow(
    request: SingleSearch,
    join: WindowJoin,
    source: String,
    context: ConversionContext,
    fields: Option[String] = None
  ): ListMap[String, Any] = {
    val base = request.withoutWindows
    ElasticConversion
      .parseResponse(
        s"""{"hits": {"total": 1, "hits": [{"_id": "1", "_source": $source""" +
        fields.fold("")(f => s""", "fields": $f""") + "}]}}",
        base.fieldAliases,
        ListMap.empty,
        outputs(base),
        retainDocumentId = true
      )(baseContext(request, join, context))
      .get
      .head
  }

  private def cacheKey(
    request: SingleSearch,
    join: WindowJoin,
    p: String,
    bucket: String
  ): ListMap[String, Any] = {
    val aggRequest = aggregationRequest(request)
    val (roots, _) = ElasticConversion.parseAggregationRoots(
      json(
        s"""{"hits": {"total": 1, "hits": []}, "aggregations": {"$p": {"buckets": [$bucket]}}}"""
      ),
      aggRequest.fieldAliases,
      ListMap(aggRequest.sqlAggregations.toSeq.map { case (k, v) =>
        k -> sqlAggregationToClientAggregation(v)
      }: _*)
    )(join.aggregationContext)
    PartitionKeys
      .of(join.paths.head.levels, join.aggregationContext, base = false)
      .of(roots(p).head)
  }

  it should "pair a DATE partition by instant, keep its stored text, drop the hidden key" in {
    val request =
      statement("SELECT LOWER(id) AS rid, d, SUM(n) OVER (PARTITION BY d) AS sd FROM tf1a_dp")
    // ONE decision, both sides: a plain date level is read from its `epoch_millis` doc value
    val join = plan(request, DocumentContext())
    join.levels.map(_.source) shouldBe Seq(WindowJoin.DocValue("d", date = true))
    join.uncovered shouldBe empty
    val ctx = baseContext(request, join, DocumentContext())
    ctx match {
      case s: SchemaColumns =>
        s.reading.document shouldBe true
        // no `exact` reader (`2025-01-06T00:00:00Z`): 0.25.0's reading (D-TF-16)
        s.reading.source.get("d")(TextNode.valueOf("2025-01-06")) shouldBe v025("2025-01-06")
      case other => fail(s"expected the document plan, got $other")
    }
    val row = baseRow(
      request,
      join,
      """{"id": "R1", "n": 1, "d": "2025-01-06"}""",
      DocumentContext(),
      fields = Some("""{"d": ["1736121600000"]}""")
    )
    // no `exact` reader: the write stores the stored text (W20f), not `2025-01-06T00:00:00Z`
    written(row).get("d") shouldBe TextNode.valueOf("2025-01-06")
    row("d") shouldBe v025("2025-01-06")
    row(WindowJoin.partKey("d")) shouldBe "1736121600000"
    // the cache side reads the bucket's instant: the same key
    val base = PartitionKeys.of(join.paths.head.levels, ctx, base = true).of(row)
    val cache = cacheKey(
      request,
      join,
      "d",
      """{"key": 1736121600000, "key_as_string": "2025-01-06", "doc_count": 1,
        | "sd": {"value": 1.0}}""".stripMargin
    )
    base shouldBe cache
    base.hashCode shouldBe cache.hashCode
    // the projection drops the hidden key, keeps the stored text
    val projected = client.windowRowProjection(request, join, ctx)(row + ("sd" -> 1L))
    projected.contains(WindowJoin.partKey("d")) shouldBe false
    written(projected).get("d") shouldBe TextNode.valueOf("2025-01-06")
  }

  it should "read a KEYWORD partition from its doc value, the selected column keeping its reader" in {
    val request =
      statement("SELECT LOWER(id) AS rid, g, SUM(n) OVER (PARTITION BY g) AS sg FROM tf1a_dp")
    val join = plan(request, DocumentContext())
    join.levels.map(_.source) shouldBe Seq(WindowJoin.DocValue("g", date = false))
    // the selected `g` keeps the reading the document plan gives it without the window: a keyword
    // written as its stored text (D-TF-16), no typed `_source` reader
    val plain = document(statement("SELECT LOWER(id) AS rid, g FROM tf1a_dp"))
    val ctx = baseContext(request, join, DocumentContext())
    ctx match {
      case s: SchemaColumns =>
        s.reading.document shouldBe true
        s.reading.source.containsKey("g") shouldBe plain.reading.source.containsKey("g")
        s.reading.windowKeys.containsKey("g") shouldBe true
      case other => fail(s"expected the document plan, got $other")
    }
    // the doc value feeds the hidden key only (D5): a doc value that differs from the stored text
    // (a normalizer's `ab` beside the stored `Ab`) never takes the selected column's place
    val row = baseRow(
      request,
      join,
      """{"id": "R1", "n": 1, "g": "Ab"}""",
      DocumentContext(),
      fields = Some("""{"g": ["ab"]}""")
    )
    row("g") shouldBe "Ab"
    row(WindowJoin.partKey("g")) shouldBe "ab"
    val projected = client.windowRowProjection(request, join, ctx)(row + ("sg" -> 1L))
    projected.contains(WindowJoin.partKey("g")) shouldBe false
    written(projected).get("g") shouldBe TextNode.valueOf("Ab")
  }

  it should "drop the `_source` key of each unselected uncovered partition path, and keep a selected one" in {
    val source = ListMap[String, Any](
      ElasticConversion.DocumentIdField -> "1",
      "rid"                             -> "r1",
      "n1"                              -> 2,
      "sg"                              -> 3L,
      "c"                               -> 1L
    )
    def projected(sql: String, row: ListMap[String, Any]): ListMap[String, Any] = {
      val request = statement(sql)
      val join = plan(request, DocumentContext())
      client.windowRowProjection(request, join, baseContext(request, join, DocumentContext()))(row)
    }
    // W34: a computed-only base, `g` not selected: its key is the doc value, under the hidden key
    // the projection drops; the request asks no `_source` for it
    val w34sql =
      "SELECT LOWER(id) AS rid, n + 1 AS n1, SUM(n) OVER (PARTITION BY g) AS sg FROM tf1a_dp"
    val w34request = statement(w34sql)
    client.windowBaseSourceIncludes(
      plan(w34request, DocumentContext()),
      w34request.withoutWindows
    ) shouldBe empty
    val w34 = projected(w34sql, source + (WindowJoin.partKey("g") -> "a"))
    w34.contains("g") shouldBe false
    w34.contains(WindowJoin.partKey("g")) shouldBe false
    w34.contains(ElasticConversion.DocumentIdField) shouldBe false
    w34("rid") shouldBe "r1"
    // W34u: the column under a function. The base row holds the `_source` keys its computed-only
    // request fetches (`windowBaseSourceIncludes`), and the projection drops each one not output:
    // both read `WindowJoin.sourceColumns` (#292). `UPPER(g)` names no path there (its bucket is
    // unnamed: Elasticsearch 8 refuses the query and the write alike, `Invalid aggregation name
    // []`), so its base fetches no `g` and the document holds the outputs only
    val w34u = statement(
      "SELECT LOWER(id) AS rid, COUNT(*) OVER (PARTITION BY UPPER(g)) AS c FROM tf1a_dp"
    )
    val w34uJoin = plan(w34u, DocumentContext())
    val w34uRow = ListMap[String, Any](
      ElasticConversion.DocumentIdField -> "1",
      "rid"                             -> "r1",
      "c"                               -> 1L
    ) ++ client
      .windowBaseSourceIncludes(w34uJoin, w34u.withoutWindows)
      .map(path => path.takeWhile(_ != '.') -> "a")
    client
      .windowRowProjection(w34u, w34uJoin, baseContext(w34u, w34uJoin, DocumentContext()))(w34uRow)
      .keySet shouldBe Set("rid", "c")
    // W34d: a path, covered by its doc value: no `obj` fetched, the hidden key dropped
    val w34d = projected(
      "SELECT LOWER(id) AS rid, COUNT(*) OVER (PARTITION BY obj.a) AS c FROM tf1a_dp",
      source + (WindowJoin.partKey("obj.a") -> 1)
    )
    w34d.contains("obj") shouldBe false
    w34d.contains(WindowJoin.partKey("obj.a")) shouldBe false
    // TF-2e: a `date_histogram` level, covered by its field's doc value: no `d` fetched, the
    // hidden key dropped
    val trunc =
      "SELECT LOWER(id) AS rid, COUNT(*) OVER (PARTITION BY DATE_TRUNC(d, MONTH)) AS c FROM tf1a_dp"
    val truncRequest = statement(trunc)
    client.windowBaseSourceIncludes(
      plan(truncRequest, DocumentContext()),
      truncRequest.withoutWindows
    ) shouldBe empty
    val truncRow = projected(trunc, source + (WindowJoin.partKey("d") -> "1735689600000"))
    truncRow.contains("d") shouldBe false
    truncRow.contains(WindowJoin.partKey("d")) shouldBe false
    // an uncovered level (two keys sharing the name `d`) is read from `_source`: its key fetched,
    // then dropped when not output
    val shared =
      "SELECT LOWER(id) AS rid, COUNT(*) OVER (PARTITION BY d) AS c, " +
      "COUNT(*) OVER (PARTITION BY DATE_TRUNC(d, MONTH)) AS cm FROM tf1a_dp"
    val sharedRequest = statement(shared)
    client.windowBaseSourceIncludes(
      plan(sharedRequest, DocumentContext()),
      sharedRequest.withoutWindows
    ) shouldBe Seq("d")
    projected(shared, source + ("cm" -> 1L) + ("d" -> "2025-01-06")).contains("d") shouldBe false
    // a selected `obj.b` keeps `obj`, a selected `g` keeps `g`
    projected(
      "SELECT LOWER(id) AS rid, obj.b, COUNT(*) OVER (PARTITION BY obj.a) AS c FROM tf1a_dp",
      source + ("obj" -> Map("a" -> 1, "b" -> 6))
    ).contains("obj") shouldBe true
    projected(
      "SELECT LOWER(id) AS rid, g, SUM(n) OVER (PARTITION BY g) AS sg FROM tf1a_dp",
      source + ("g" -> "a")
    ).contains("g") shouldBe true
  }
}
