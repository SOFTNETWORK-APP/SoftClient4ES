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

import app.softnetwork.elastic.client.result.{ElasticFailure, ElasticSuccess}
import app.softnetwork.elastic.client.spi.ClientLogCapture
import app.softnetwork.elastic.schema.Index
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.{NullGroup, SingleSearch}
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.{
  BooleanNode,
  DoubleNode,
  IntNode,
  JsonNodeFactory,
  LongNode,
  NullNode,
  TextNode
}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.slf4j.{Logger, LoggerFactory}

import scala.collection.immutable.ListMap
import scala.jdk.CollectionConverters._

/** TF-2a -- the join plan of a window-enriched statement (`WindowJoin`): what each partition level
  * is read from (D2), the reader both sides share (D3), the hit `fields` entries the base asks and
  * the row keys they feed (D4, D5), the cache of each partition path (D6) and the enrichment of a
  * base row, a miss included (D7). Network-free (canned responses).
  */
class WindowJoinSpec extends AnyFlatSpec with Matchers {

  private val version = "8.18.3"

  private val json = new ObjectMapper()

  private val schema =
    Index(
      "wj",
      """{"wj": {"aliases": {}, "mappings": {"_meta": {"columns": {
        |   "tags": {"data_type": "ARRAY<KEYWORD>"}}},
        | "properties": {"id": {"type": "keyword"}, "n": {"type": "integer"},
        |   "pz": {"type": "keyword"}, "pk": {"type": "keyword"}, "g": {"type": "keyword"},
        |   "d": {"type": "date"}, "l": {"type": "long"}, "x": {"type": "double"},
        |   "r": {"type": "float"}, "b": {"type": "boolean"}, "tags": {"type": "keyword"},
        |   "kids": {"type": "nested", "properties": {"name": {"type": "keyword"}}}}},
        | "settings": {"index": {"number_of_shards": "1"}}}}""".stripMargin
    ).schema

  private def statement(sql: String, typed: Boolean = true): SingleSearch = Parser(sql) match {
    case Right(s: SingleSearch) => if (typed) s.update(Some(schema)) else s
    case other                  => fail(s"[$sql] expected a SingleSearch, got $other")
  }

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

  private def plan(
    request: SingleSearch,
    context: ConversionContext = NativeContext,
    aggBody: String = "{}"
  ): WindowJoin =
    WindowJoin.of(request, aggregationRequest(request), aggBody, context, Some(version))

  private def clientAggregations(single: SingleSearch): ListMap[String, ClientAggregation] =
    ListMap(single.sqlAggregations.toSeq.map { case (k, v) =>
      k -> sqlAggregationToClientAggregation(v)
    }: _*)

  private def outputs(single: SingleSearch): Seq[String] =
    single.select.fieldsWithComputedAliases.map(_.outputName)

  /** The caches `join` builds from the window aggregation response `response`. */
  private def caches(
    request: SingleSearch,
    join: WindowJoin,
    response: String,
    rankings: (ListMap[String, Any], Seq[(String, _)]) => Map[String, Map[String, Long]] = (_, _) =>
      Map.empty
  ): WindowJoin.Caches = {
    val aggRequest = aggregationRequest(request)
    val aggregations = clientAggregations(aggRequest)
    val (roots, global) =
      ElasticConversion.parseAggregationRoots(
        json.readTree(response),
        aggRequest.fieldAliases,
        aggregations
      )(join.aggregationContext)
    join.caches(roots, global, aggregations, (row, windows) => rankings(row, windows))
  }

  /** The base rows of the hits `hits` (each `{"_id": …, "_source": …, "fields": …}`). */
  private def baseRows(
    request: SingleSearch,
    join: WindowJoin,
    context: ConversionContext,
    hits: String*
  ): Seq[ListMap[String, Any]] = {
    val base = request.withoutWindows
    ElasticConversion
      .parseResponse(
        s"""{"hits": {"total": ${hits.size}, "hits": [${hits.mkString(",")}]}}""",
        base.fieldAliases,
        ListMap.empty,
        outputs(base),
        retainDocumentId = true
      )(SchemaColumns.ofWindowBase(join, base, context, Some(version)))
      .get
  }

  private val logger: Logger = LoggerFactory.getLogger(classOf[WindowJoinSpec])

  private val client = new NopeClientApi {
    override protected def logger: Logger = LoggerFactory.getLogger(classOf[WindowJoinSpec])
  }

  private val b1 = "SELECT id, n, SUM(n) OVER (PARTITION BY pz) AS s FROM wj"

  private val b3 =
    "SELECT id, n, pz, SUM(n) OVER (PARTITION BY pz) AS s, SUM(n) OVER (PARTITION BY pk) AS s2 " +
    "FROM wj"

  behavior of "the join plan's sources (D2)"

  it should "leave uncovered a shared name, a nested level, a run without schema, a non-native context" in {
    // two keys sharing the name `d` (`PARTITION BY d` beside `PARTITION BY DATE_TRUNC(d, MONTH)`)
    val shared = plan(
      statement(
        "SELECT id, COUNT(*) OVER (PARTITION BY d) AS c, " +
        "COUNT(*) OVER (PARTITION BY DATE_TRUNC(d, MONTH)) AS cm FROM wj"
      )
    )
    shared.levels.map(l => l.name -> l.source) shouldBe Seq("d" -> WindowJoin.Uncovered)
    // ONE list for every reader of an uncovered level's `_source` path (#292)
    shared.uncovered.map(_.name) shouldBe Seq("d")
    shared.sourceColumns shouldBe Seq("d")
    shared.hitKeys.wire.isEmpty shouldBe true
    // an ARRAY level is never planned: `validateResolved` refuses it first (TF-2d D5)
    // a nested level: a PARTITION BY column of an UNNEST element (`identifier.nested`), which the
    // bridges aggregate under a `nested` aggregation
    val nested = statement(
      "SELECT t.id, COUNT(*) OVER (PARTITION BY k.name) AS c FROM wj AS t JOIN UNNEST(t.kids) AS k"
    )
    nested.windowFunctions.flatMap(_.buckets).map(_.identifier.nested) shouldBe Seq(true)
    plan(nested).levels.map(_.covered) shouldBe Seq(false)
    // A-5: no schema, every level typed ANY; the body asked as is
    val schemaless = plan(statement(b1, typed = false))
    schemaless.levels.map(_.covered) shouldBe Seq(false)
    schemaless.baseRequest(
      """{"query":{"match_all":{}}}"""
    ) shouldBe """{"query":{"match_all":{}}}"""
    // A-6: outside NativeContext / DocumentContext, none
    plan(statement(b1), EntityContext).levels.map(_.covered) shouldBe Seq(false)
    // covered in the document plan
    plan(statement(b1), DocumentContext()).levels.map(_.source) shouldBe
    Seq(WindowJoin.DocValue("pz", date = false))
  }

  it should "read two partition keys under one name as 0.25.0 read them, and refuse two scripts of one name (R7)" in {
    // two unaliased functions: both named "" (Elasticsearch refuses the name, as on main)
    plan(
      statement(
        "SELECT id, COUNT(*) OVER (PARTITION BY UPPER(pk)) AS c, " +
        "COUNT(*) OVER (PARTITION BY LOWER(g)) AS c2 FROM wj"
      )
    ).levels.map(_.covered) shouldBe Seq(false)
    // R7: a scripted level whose name two different scripts hold in the translated body
    val request =
      statement("SELECT id, UPPER(pk) AS up, COUNT(*) OVER (PARTITION BY UPPER(pk)) AS c FROM wj")
    val body =
      """{"aggs": {"up": {"terms": {"script": {"source": "a"}}},
        | "w": {"filter": {"match_all": {}}, "aggs": {"up": {"terms": {"script": {"source": "b"}}}}}}}""".stripMargin
    the[IllegalStateException] thrownBy plan(request, aggBody = body) should have message
    "Two window partitions named 'up' hold different scripts"
    // ... which the statement answers as its failure, never a silent pairing
    client.windowJoin(request, aggregationRequest(request), ElasticQuery(body, Seq("wj")))(
      NativeContext
    ) match {
      case ElasticFailure(error) =>
        error.message shouldBe "Two window partitions named 'up' hold different scripts"
        error.operation shouldBe Some("search")
      case other => fail(s"expected a failure, got $other")
    }
    // one script under one name, at two depths: one source
    val same =
      """{"aggs": {"up": {"terms": {"script": {"source": "a"}}},
        | "w": {"filter": {"match_all": {}}, "aggs": {"up": {"terms": {"script": {"source": "a"}}}}}}}""".stripMargin
    plan(request, aggBody = same).levels.map(_.source) shouldBe
    Seq(WindowJoin.Script(json.readTree("""{"source": "a"}""")))
    client.windowJoin(request, aggregationRequest(request), ElasticQuery(same, Seq("wj")))(
      NativeContext
    ) shouldBe a[ElasticSuccess[_]]
  }

  it should "pair an uncovered level a computed item names with no bucket (A-7)" in {
    // a date_histogram level outside a covering context (an ARRAY level is refused before
    // planning, TF-2d D5; a date_histogram level a covering context reads is covered, TF-2e)
    val sql =
      "SELECT id, UPPER(id) AS d, COUNT(*) OVER (PARTITION BY DATE_TRUNC(d, MONTH)) AS c FROM wj"
    val request = statement(sql)
    // a statement every route accepts, never refused before the plan
    request.validateResolved() shouldBe Right(())
    val join = plan(request, EntityContext)
    join.levels.map(l => l.covered -> l.unpairable) shouldBe Seq(false -> true)
    PartitionKeys
      .of(join.paths.head.levels, EntityContext, base = true)
      .of(
        ListMap("d" -> "X")
      ) shouldBe ListMap("d" -> AggregateReading.Unread)
    // A-2: the truncation selected under its own name, outside a covering context
    val q1 = statement(
      "SELECT id, DATE_TRUNC(d, MONTH) AS m, " +
      "COUNT(*) OVER (PARTITION BY DATE_TRUNC(d, MONTH)) AS c FROM wj"
    )
    plan(q1, EntityContext).levels.map(l => (l.name, l.covered, l.unpairable)) shouldBe
    Seq(("m", false, true))
    plan(q1).levels.map(l => (l.name, l.source, l.unpairable)) shouldBe
    Seq(("m", WindowJoin.DocValue("d", date = true), false))
    // not without a schema: the computed value is the key, as on main
    plan(statement(sql, typed = false)).levels.map(_.unpairable) shouldBe Seq(false)
    // nor a covered level: its key is its doc value
    plan(
      statement("SELECT id, UPPER(id) AS pz, SUM(n) OVER (PARTITION BY pz) AS s FROM wj")
    ).levels.map(l => l.covered -> l.unpairable) shouldBe Seq(true -> false)
  }

  it should "fail on a list level an unvalidated statement brings, which validateResolved refuses (TF-2d D5)" in {
    val sql = "SELECT id, tags, COUNT(*) OVER (PARTITION BY tags) AS c FROM wj"
    val refusal =
      "PARTITION BY tags is not supported: the column is declared ARRAY<KEYWORD>, and " +
      "Elasticsearch partitions a document by each of its values where SQL partitions it by the " +
      "whole list. Partition by a scalar column, or group the elements with GROUP BY tags."
    val request = statement(sql)
    request.validateResolved() shouldBe Left(refusal)
    // planned anyway, the level would be typed KEYWORD and covered: an internal error instead
    val internal =
      "Internal error: the window level PARTITION BY tags reached the join plan; the statement " +
      s"should have been refused before planning. $refusal"
    the[IllegalStateException] thrownBy plan(request) should have message internal
    // ... which the statement answers as its failure, never rows
    client.windowJoin(request, aggregationRequest(request), ElasticQuery("{}", Seq("wj")))(
      NativeContext
    ) match {
      case ElasticFailure(error) => error.message shouldBe internal
      case other                 => fail(s"expected a failure, got $other")
    }
    // no schema, no declared list: accepted and planned alike, the level uncovered (A-5)
    val schemaless = statement(sql, typed = false)
    schemaless.validateResolved() shouldBe Right(())
    plan(schemaless).levels.map(_.covered) shouldBe Seq(false)
  }

  behavior of "a date_histogram partition level (TF-2e)"

  private def truncated(unit: String): String =
    s"SELECT id, COUNT(*) OVER (PARTITION BY DATE_TRUNC(d, $unit)) AS c FROM wj"

  it should "be covered by its field's doc value in the native and the document plan" in {
    val join = plan(statement(truncated("MONTH")))
    join.levels.map(l => l.name -> l.source) shouldBe
    Seq("d" -> WindowJoin.DocValue("d", date = true))
    join.uncovered shouldBe empty
    join.sourceColumns shouldBe empty
    join.hitKeys.wire.get("d").map(_.rowKey).toSeq shouldBe Seq(WindowJoin.partKey("d"))
    join.hiddenKeys shouldBe Seq(WindowJoin.partKey("d"))
    json
      .readTree(join.baseRequest("""{"query":{"match_all":{}}}"""))
      .get("docvalue_fields")
      .toString shouldBe """[{"field":"d","format":"epoch_millis"}]"""
    plan(statement(truncated("MONTH")), DocumentContext()).levels.map(_.source) shouldBe
    Seq(WindowJoin.DocValue("d", date = true))
  }

  it should "stay uncovered without a schema, outside a covering context, or under a shared name" in {
    // A-5, A-6
    plan(statement(truncated("MONTH"), typed = false)).levels.map(_.covered) shouldBe Seq(false)
    plan(statement(truncated("MONTH")), EntityContext).levels.map(_.covered) shouldBe Seq(false)
    // two truncations of one column, unaliased: one name, two keys (A-1's residual)
    plan(
      statement(
        "SELECT id, COUNT(*) OVER (PARTITION BY DATE_TRUNC(d, MONTH)) AS cm, " +
        "COUNT(*) OVER (PARTITION BY DATE_TRUNC(d, YEAR)) AS cy FROM wj"
      )
    ).levels.map(l => l.name -> l.covered) shouldBe Seq("d" -> false)
    // the column and its truncation in one window
    plan(
      statement("SELECT id, COUNT(*) OVER (PARTITION BY d, DATE_TRUNC(d, MONTH)) AS c FROM wj")
    ).levels.map(l => l.name -> l.covered) shouldBe Seq("d" -> false)
  }

  it should "feed a column and its truncation selected under its own name from one doc value" in {
    val join = plan(
      statement(
        "SELECT id, d, DATE_TRUNC(d, MONTH) AS m, " +
        "COUNT(*) OVER (PARTITION BY d, DATE_TRUNC(d, MONTH)) AS c FROM wj"
      )
    )
    join.levels.map(l => l.name -> l.source) shouldBe Seq(
      "d" -> WindowJoin.DocValue("d", date = true),
      "m" -> WindowJoin.DocValue("d", date = true)
    )
    val targets = join.hitKeys.wire.get("d")
    targets.map(_.rowKey).toSeq shouldBe Seq(WindowJoin.partKey("d"), WindowJoin.partKey("m"))
    // each level through its own reader: 2024-02-10T08:15:42.123Z
    targets.map(_.reader.value(TextNode.valueOf("1707552942123"))).toSeq shouldBe
    Seq("1707552942123", "1706745600000")
    json
      .readTree(join.baseRequest("""{"query":{"match_all":{}}}"""))
      .get("docvalue_fields")
      .toString shouldBe """[{"field":"d","format":"epoch_millis"}]"""
  }

  it should "cover a window's level only where the window aggregation holds it" in {
    // three windows over one column under three names: the window aggregation holds the levels
    // its bucket tree keeps, and a level it holds no key of is read as 0.25.0 read it -- never
    // through another level's buckets
    val request = statement(
      "SELECT id, DATE_TRUNC(d, MONTH) AS m, DATE_TRUNC(d, YEAR) AS y, " +
      "COUNT(*) OVER (PARTITION BY DATE_TRUNC(d, MONTH)) AS cm, " +
      "COUNT(*) OVER (PARTITION BY DATE_TRUNC(d, YEAR)) AS cy, " +
      "COUNT(*) OVER (PARTITION BY d) AS cd FROM wj"
    )
    val held = aggregationRequest(request).buckets.map(_.name).toSet
    val join = plan(request)
    join.levels.map(_.name) shouldBe Seq("m", "y", "d")
    join.levels.foreach(l => withClue(s"${l.name}: ")(l.covered shouldBe held.contains(l.name)))
    join.levels.head.source shouldBe WindowJoin.DocValue("d", date = true)
  }

  it should "read its bucket key and its doc value with ONE floor of the level's unit (D3)" in {
    // 2024-02-10T08:15:42.123Z, per unit of `Bucket.dateHistogramUnit`
    Seq(
      "YEAR"    -> "1704067200000",
      "QUARTER" -> "1704067200000",
      "MONTH"   -> "1706745600000",
      "WEEK"    -> "1707091200000",
      "DAY"     -> "1707523200000",
      "HOUR"    -> "1707552000000",
      "MINUTE"  -> "1707552900000",
      "SECOND"  -> "1707552942000"
    ).foreach { case (unit, start) =>
      val reader = plan(statement(truncated(unit))).levels.head.reader
      withClue(s"$unit: ") {
        reader.value(TextNode.valueOf("1707552942123")) shouldBe start
        reader.value(LongNode.valueOf(1707552942123L)) shouldBe start
        // Elasticsearch's bucket key is the period start: kept, never `key_as_string`
        reader.read(bucket(start, Some("2024-01-01T00:00:00.000Z")), false) shouldBe start
        WindowJoin.keyOf(
          JsonNodeFactory.instance.arrayNode().add("1707552942123.456789"),
          reader
        ) shouldBe start
        WindowJoin.keyOf(
          JsonNodeFactory.instance.arrayNode().add("1").add("2"),
          reader
        ) shouldBe AggregateReading.Unread
      }
    }
  }

  it should "pair UPPER(id) AS d beside DATE_TRUNC(d, MONTH) by the column, the item renamed (D4)" in {
    // DuckDB binds `d` in `date_trunc('month', d)` to the column (T0-2): the level reads its doc
    // value, and the computed item named as it travels renamed and is read back under its name
    val request = statement(
      "SELECT UPPER(id) AS d, COUNT(*) OVER (PARTITION BY DATE_TRUNC(d, MONTH)) AS c FROM wj"
    )
    request.validateResolved() shouldBe Right(())
    val join = plan(request)
    join.levels.map(l => (l.name, l.covered, l.unpairable)) shouldBe Seq(("d", true, false))
    val asked = json.readTree(
      join.baseRequest(
        """{"query":{"match_all":{}},"script_fields":{"d":{"script":{"source":"x"}}}}"""
      )
    )
    asked.get("script_fields").has(WindowJoin.outKey("d")) shouldBe true
    asked.get("script_fields").has("d") shouldBe false
    asked.get("docvalue_fields").toString shouldBe """[{"field":"d","format":"epoch_millis"}]"""
    val base = request.withoutWindows
    SchemaColumns.ofWindowBase(join, base, NativeContext, Some(version)) match {
      case s: SchemaColumns => s.reading.renamed.get(WindowJoin.outKey("d")) shouldBe "d"
      case other            => fail(s"expected SchemaColumns, got $other")
    }
    val row = baseRows(
      request,
      join,
      NativeContext,
      s"""{"_id": "1", "_source": {"id": "w1"},
         | "fields": {"d": ["1707552942123"], ${json.writeValueAsString(
        WindowJoin.outKey("d")
      )}: ["W1"]}}""".stripMargin
    ).head
    row("d") shouldBe "W1"
    row(WindowJoin.partKey("d")) shouldBe "1706745600000"
    row.keySet should not contain WindowJoin.outKey("d")
  }

  behavior of "the hit entries of the base request (D4, D5)"

  it should "map each asked entry to its levels' hidden keys, and a renamed item back to its name" in {
    val join = plan(statement(b3))
    val wire = join.hitKeys.wire
    wire.keySet().asScala.toSet shouldBe Set("pz", "pk")
    wire.get("pz").map(_.rowKey).toSeq shouldBe Seq(WindowJoin.partKey("pz"))
    join.hitKeys.docValues.asScala.toSet shouldBe Set("pz", "pk")
    join.hiddenKeys shouldBe Seq(WindowJoin.partKey("pz"), WindowJoin.partKey("pk"))
    // E1: an item named as a requested doc value travels renamed and is read back under its name
    val e1 =
      statement("SELECT id, n, CONCAT(pz, '') AS pz, SUM(n) OVER (PARTITION BY pz) AS s FROM wj")
    val e1Join = plan(e1)
    SchemaColumns.ofWindowBase(e1Join, e1.withoutWindows, NativeContext, Some(version)) match {
      case s: SchemaColumns =>
        s.reading.renamed.get(WindowJoin.outKey("pz")) shouldBe "pz"
        s.reading.windowKeys.get("pz").column shouldBe false
      case other => fail(s"expected SchemaColumns, got $other")
    }
    val row = baseRows(
      e1,
      e1Join,
      NativeContext,
      s"""{"_id": "1", "_source": {"id": "w1", "n": 1},
         | "fields": {"pz": ["a"], ${json.writeValueAsString(
        WindowJoin.outKey("pz")
      )}: ["a"]}}""".stripMargin
    ).head
    row("pz") shouldBe "a"
    row(WindowJoin.partKey("pz")) shouldBe "a"
    row.keySet should not contain WindowJoin.outKey("pz")
  }

  it should "feed one entry to every level it holds (fan-out)" in {
    val request = statement(b1)
    val base = request.withoutWindows
    val reader = plan(request).levels.head.reader
    val wire = new java.util.HashMap[String, Array[WindowJoin.Target]]()
    wire.put(
      "pz",
      Array(
        new WindowJoin.Target(WindowJoin.partKey("a"), reader),
        new WindowJoin.Target(WindowJoin.partKey("b"), reader)
      )
    )
    val dates = SetOperationValues.DateReading(Some(version))
    val reading = HitReading.of(
      base,
      dates,
      HitReading.multiValuedFor(base, dates.elasticVersion),
      Set.empty,
      Nil,
      new WindowJoin.HitKeys(wire, java.util.Collections.singleton("pz"))
    )
    val row = ElasticConversion
      .parseResponse(
        """{"hits": {"total": 1, "hits": [{"_id": "1", "_source": {"id": "w1", "n": 1},
          | "fields": {"pz": ["k"]}}]}}""".stripMargin,
        base.fieldAliases,
        ListMap.empty,
        outputs(base),
        retainDocumentId = true
      )(SchemaColumns(reading, base.doubleKeyLevels)(ElementConversions.of(base, dates)))
      .get
      .head
    row(WindowJoin.partKey("a")) shouldBe "k"
    row(WindowJoin.partKey("b")) shouldBe "k"
    // a doc value is no column: the generic arm does not put it over `_source`
    row.keySet should not contain "pz"
  }

  it should "read one value as the key, none as NULL, several as no key" in {
    val reader = plan(statement(b1)).levels.head.reader
    val nodes = JsonNodeFactory.instance
    WindowJoin.keyOf(null, reader) shouldBe (null: Any)
    WindowJoin.keyOf(NullNode.getInstance, reader) shouldBe (null: Any)
    WindowJoin.keyOf(nodes.arrayNode(), reader) shouldBe (null: Any)
    WindowJoin.keyOf(nodes.arrayNode().addNull(), reader) shouldBe (null: Any)
    WindowJoin.keyOf(nodes.arrayNode().add("a"), reader) shouldBe "a"
    WindowJoin.keyOf(nodes.arrayNode().add("a").add("b"), reader) shouldBe AggregateReading.Unread
    WindowJoin.keyOf(TextNode.valueOf("a"), reader) shouldBe "a"
  }

  behavior of "the reader both sides share (D3)"

  private def readerOf(p: String): AggregateReading.KeyReader =
    plan(statement(s"SELECT id, SUM(n) OVER (PARTITION BY $p) AS s FROM wj")).levels.head.reader

  private def bucket(key: String, keyAsString: Option[String] = None) =
    json.readTree(
      s"""{"key": $key${keyAsString.fold("")(k =>
        s""", "key_as_string": "$k""""
      )}, "doc_count": 1}"""
    )

  it should "read a bucket key and its doc value as one value, per type" in {
    // keyword: the text
    readerOf("pk").value(TextNode.valueOf("a")) shouldBe "a"
    readerOf("pk").read(bucket("\"a\""), doubleLevel = false) shouldBe "a"
    // date: the epoch milliseconds' text, a date_nanos fraction left out; never `key_as_string`
    readerOf("d").value(TextNode.valueOf("1706697000123.456")) shouldBe "1706697000123"
    readerOf("d").read(bucket("1706697000123", Some("2024-01-31T10:30:00.123Z")), false) shouldBe
    "1706697000123"
    // boolean: `1` / `0` and the doc value's `true` / `false`
    readerOf("b").value(BooleanNode.TRUE) shouldBe java.lang.Boolean.TRUE
    readerOf("b").read(bucket("1", Some("true")), false) shouldBe java.lang.Boolean.TRUE
    // whole numbers: an Integer, a Long
    readerOf("n").value(IntNode.valueOf(7)) shouldBe Integer.valueOf(7)
    readerOf("n").read(bucket("7"), false) shouldBe Integer.valueOf(7)
    readerOf("l").value(LongNode.valueOf(10000000000L)) shouldBe java.lang.Long.valueOf(
      10000000000L
    )
    readerOf("l").read(bucket("10000000000"), false) shouldBe java.lang.Long.valueOf(10000000000L)
    // DOUBLE, REAL
    readerOf("x").value(DoubleNode.valueOf(1.5)) shouldBe java.lang.Double.valueOf(1.5)
    readerOf("x").read(bucket("1.5"), false) shouldBe java.lang.Double.valueOf(1.5)
    readerOf("r").value(DoubleNode.valueOf(0.1)) shouldBe java.lang.Float.valueOf(0.1f)
    readerOf("r").read(bucket("0.1"), false) shouldBe java.lang.Float.valueOf(0.1f)
    // a value the typed reader cannot read: the key arm of `extractBucketKey`, on both sides
    readerOf("n").value(TextNode.valueOf("abc")) shouldBe "abc"
    readerOf("n").read(bucket("\"abc\""), false) shouldBe "abc"
  }

  behavior of "the caches and the enrichment (D6, D7)"

  it should "hold one cache per partition path, the Global one included, and join each row on its path" in {
    val i5 = statement(
      "SELECT id, n, pz, SUM(n) OVER (PARTITION BY pz) AS s, SUM(n) OVER (PARTITION BY pk) AS s2, " +
      "COUNT(*) OVER () AS c FROM wj"
    )
    val join = plan(i5)
    join.paths.map(_.levels.map(_.name)).toSeq shouldBe Seq(Seq("pz"), Seq("pk"), Nil)
    join.paths.map(_.outputs).toSeq shouldBe Seq(Seq("s"), Seq("s2"), Seq("c"))
    val built = caches(
      i5,
      join,
      """{"hits": {"total": {"value": 3, "relation": "eq"}, "hits": []}, "aggregations": {
        | "pz": {"buckets": [{"key": "a", "doc_count": 2, "s": {"value": 3.0}},
        |   {"key": "b", "doc_count": 1, "s": {"value": 4.0}}]},
        | "pk": {"buckets": [{"key": "x", "doc_count": 3, "s2": {"value": 7.0}}]},
        | "c": {"value": 3}}}""".stripMargin
    )
    // Σ: 2 + 1 + the Global partition
    built.size shouldBe 4
    val enrich = join.enricher(
      built,
      SchemaColumns.ofWindowBase(join, i5.withoutWindows, NativeContext, Some(version)),
      logger
    )
    val row = enrich(
      ListMap(
        "id"                     -> "w1",
        "_id"                    -> "1",
        WindowJoin.partKey("pz") -> "b",
        WindowJoin.partKey("pk") -> "x"
      )
    )
    row.keySet should contain allOf ("s", "s2", "c")
    row("s") should not be (null: Any)
    row("s2") should not be (null: Any)
    row("c") should not be (null: Any)
  }

  it should "leave a missing partition's outputs absent, its rankings NULL, and warn ONCE per statement" in {
    val request = statement(
      "SELECT id, n, SUM(n) OVER (PARTITION BY pz) AS s, " +
      "ROW_NUMBER() OVER (PARTITION BY pz ORDER BY id) AS rn, " +
      "SUM(n) OVER (PARTITION BY pk) AS s2 FROM wj"
    )
    val join = plan(request)
    val built = caches(
      request,
      join,
      """{"hits": {"total": {"value": 3, "relation": "eq"}, "hits": []}, "aggregations": {
        | "pz": {"buckets": [{"key": "a", "doc_count": 2, "s": {"value": 3.0}}]},
        | "pk": {"buckets": [{"key": "x", "doc_count": 3, "s2": {"value": 7.0}}]}}}""".stripMargin,
      (_, windows) => windows.map { case (name, _) => name -> Map("1" -> 1L, "2" -> 2L) }.toMap
    )
    val ctx = SchemaColumns.ofWindowBase(join, request.withoutWindows, NativeContext, Some(version))
    val captureLogger = LoggerFactory.getLogger(s"${ClientLogCapture.LoggerName}.WindowJoinSpec")
    val (rows, events) = ClientLogCapture.capture {
      val enrich = join.enricher(built, ctx, captureLogger)
      Seq(
        enrich(
          ListMap("_id" -> "1", WindowJoin.partKey("pz") -> "a", WindowJoin.partKey("pk") -> "x")
        ),
        // a miss: a base key of an output's name is removed, the operand untouched
        enrich(
          ListMap(
            "_id"                    -> "2",
            "n"                      -> 5,
            "s"                      -> "stale",
            WindowJoin.partKey("pz") -> "zz",
            WindowJoin.partKey("pk") -> "x"
          )
        ),
        enrich(ListMap("_id" -> "3", WindowJoin.partKey("pz") -> null))
      )
    }
    rows.head("rn") shouldBe 1L
    rows.head.keySet should contain allOf ("s", "s2")
    rows(1).keySet should not contain "s"
    rows(1)("rn") shouldBe (null: Any)
    rows(1)("n") shouldBe 5
    rows(1).keySet should contain("s2")
    rows(2).keySet should not contain "s"
    val warnings = events.filter(e =>
      e.level == "WARN" && e.message.startsWith("⚠️ No window values found for partition:")
    )
    warnings.size shouldBe 1
    // a new statement warns again
    val (_, again) = ClientLogCapture.capture {
      plan(request).enricher(built, ctx, captureLogger)(ListMap("_id" -> "9"))
    }
    again.count(_.level == "WARN") shouldBe 1
  }

  it should "pair under EntityContext as 0.25.0 did (A-6)" in {
    val request = statement(b1)
    val join = plan(request, EntityContext)
    val built = caches(
      request,
      join,
      """{"hits": {"total": 1, "hits": []}, "aggregations": {
        | "pz": {"buckets": [{"key": "a", "doc_count": 1, "s": {"value": 1.0}}]}}}""".stripMargin
    )
    val enrich = join.enricher(built, EntityContext, logger)
    enrich(ListMap("_id" -> "1", "pz" -> "a")).keySet should contain("s")
    enrich(ListMap("_id" -> "2", "pz" -> "b")).keySet should not contain "s"
  }

  behavior of "the window aggregation response, read per root (D6)"

  it should "read each root tree on its own, and the root-level values once" in {
    val request = statement(
      "SELECT id, SUM(n) OVER (PARTITION BY pz) AS s, SUM(n) OVER (PARTITION BY pk) AS s2, " +
      "COUNT(*) OVER () AS c FROM wj"
    )
    val aggRequest = aggregationRequest(request)
    val join = plan(request)
    val (roots, global) = ElasticConversion.parseAggregationRoots(
      json.readTree(
        """{"hits": {"total": {"value": 3, "relation": "eq"}, "hits": []}, "aggregations": {
          | "pz": {"buckets": [{"key": "a", "doc_count": 2, "s": {"value": 3.0}},
          |   {"key": "b", "doc_count": 1, "s": {"value": 4.0}}]},
          | "pk": {"buckets": [{"key": "x", "doc_count": 3, "s2": {"value": 7.0}}]},
          | "c": {"value": 3}}}""".stripMargin
      ),
      aggRequest.fieldAliases,
      clientAggregations(aggRequest)
    )(join.aggregationContext)
    roots.keys.toSeq shouldBe Seq("pz", "pk")
    roots("pz").size shouldBe 2
    roots("pk").size shouldBe 1
    roots.values.flatten.foreach(row => row.keySet should not contain "bucket_root")
    // a root's rows hold its own levels only: no cross-join of the roots
    roots("pz").foreach(row => row.keySet should not contain "pk")
    global.keySet should contain("c")
    global.keySet should not contain "bucket_root"
    an[Exception] should be thrownBy ElasticConversion.parseAggregationRoots(
      json.readTree("""{"error": {"reason": "boom"}}"""),
      aggRequest.fieldAliases,
      clientAggregations(aggRequest)
    )(join.aggregationContext)
  }

  behavior of "the window aggregation response's NULL partitions (TF-2c, D4, F1)"

  /** A JSON string literal: a NULL group's NUL escaped, as Elasticsearch answers its name. */
  private def q(text: String): String = json.writeValueAsString(text)

  private def number(v: Any): Double = v.toString.toDouble

  private def nullBucket(level: String, bucket: String): String =
    s"""${q(NullGroup.siblingOf(level))}: {"buckets": {"null": $bucket}}"""

  it should "join a base row with no partition value to the NULL partition (one level)" in {
    val request = statement(b1)
    val join = plan(request)
    val built = caches(
      request,
      join,
      s"""{"hits": {"total": 3, "hits": []}, "aggregations": {
         | ${nullBucket("pz", """{"doc_count": 1, "s": {"value": 8.0}}""")},
         | "pz": {"buckets": [{"key": "a", "doc_count": 2, "s": {"value": 3.0}}]}}}""".stripMargin
    )
    // AC10j: one entry more than 0.25.0, the NULL partition's
    built.size shouldBe 2
    val enrich = join.enricher(
      built,
      SchemaColumns.ofWindowBase(join, request.withoutWindows, NativeContext, Some(version)),
      logger
    )
    number(enrich(ListMap("_id" -> "1", WindowJoin.partKey("pz") -> null))("s")) shouldBe 8.0
    number(enrich(ListMap("_id" -> "2", WindowJoin.partKey("pz") -> "a"))("s")) shouldBe 3.0
  }

  it should "join each base row to its partition of two levels, the guard's NULL partitions included" in {
    val request = statement("SELECT id, n, SUM(n) OVER (PARTITION BY pz, pk) AS s FROM wj")
    val join = plan(request)
    join.paths.map(_.levels.map(_.name)).toSeq shouldBe Seq(Seq("pz", "pk"))
    val built = caches(
      request,
      join,
      s"""{"hits": {"total": 4, "hits": []}, "aggregations": {
         | "pz": {"buckets": [{"key": "a", "doc_count": 1,
         |   "pk": {"buckets": [{"key": "x", "doc_count": 1, "s": {"value": 1.0}}]}}]},
         | ${q(NullGroup.guardOf("pz"))}: {"buckets": {"null": {"doc_count": 3,
         |   "pz": {"buckets": [{"key": "a", "doc_count": 1, "pk": {"buckets": []},
         |     ${nullBucket("pk", """{"doc_count": 1, "s": {"value": 2.0}}""")}}]},
         |   ${nullBucket(
        "pz",
        s"""{"doc_count": 2,
           |     "pk": {"buckets": [{"key": "x", "doc_count": 1, "s": {"value": 3.0}}]},
           |     ${nullBucket("pk", """{"doc_count": 1, "s": {"value": 4.0}}""")}}""".stripMargin
      )}}}}}}""".stripMargin
    )
    built.size shouldBe 4
    val enrich = join.enricher(
      built,
      SchemaColumns.ofWindowBase(join, request.withoutWindows, NativeContext, Some(version)),
      logger
    )
    def s(pz: Any, pk: Any): Double =
      number(
        enrich(
          ListMap("_id" -> "1", WindowJoin.partKey("pz") -> pz, WindowJoin.partKey("pk") -> pk)
        )("s")
      )
    s("a", "x") shouldBe 1.0
    s("a", null) shouldBe 2.0
    s(null, "x") shouldBe 3.0
    s(null, null) shouldBe 4.0
  }

  it should "join a dateless base row to a covered date_histogram NULL partition (TF-2e)" in {
    // TF-2e covers a field `date_histogram` level (a schema, a covering context): its NULL sibling
    // is the NULL partition of the rows with no date, DuckDB's answer
    val request =
      statement("SELECT id, n, SUM(n) OVER (PARTITION BY DATE_TRUNC(d, MONTH)) AS s FROM wj")
    val response =
      s"""{"hits": {"total": 3, "hits": []}, "aggregations": {
         | "d": {"buckets": [{"key_as_string": "2024-02-01T00:00:00.000Z", "key": 1706745600000,
         |   "doc_count": 2, "s": {"value": 3.0}}]},
         | ${nullBucket("d", """{"doc_count": 1, "s": {"value": 8.0}}""")}}}""".stripMargin
    val join = plan(request)
    join.levels.map(l => l.name -> l.source) shouldBe
    Seq("d" -> WindowJoin.DocValue("d", date = true))
    val built = caches(request, join, response)
    // AC10j: the NULL partition is one entry more
    built.size shouldBe 2
    val enrich = join.enricher(
      built,
      SchemaColumns.ofWindowBase(join, request.withoutWindows, NativeContext, Some(version)),
      logger
    )
    number(enrich(ListMap("_id" -> "1", WindowJoin.partKey("d") -> null))("s")) shouldBe 8.0
    number(enrich(ListMap("_id" -> "2", WindowJoin.partKey("d") -> "1706745600000"))("s")) shouldBe
    3.0
    // the counterfactual: the same level uncovered (A-6, outside a covering context) never pairs
    // its NULL (A-10): the row with no date misses, its window output absent
    val uncovered = plan(request, EntityContext)
    uncovered.levels.map(_.covered) shouldBe Seq(false)
    val missed =
      uncovered.enricher(caches(request, uncovered, response), EntityContext, logger)(
        ListMap("_id" -> "3", "d" -> null)
      )
    missed.keySet should not contain "s"
  }

  it should "plan a scripted level the guard copies: one script under its name (termsScripts, R7)" in {
    val request = statement(
      "SELECT id, pz, UPPER(pk) AS up, COUNT(*) OVER (PARTITION BY pz, UPPER(pk)) AS c FROM wj"
    )
    val script = """{"source": "doc['pk'].value.toUpperCase()", "lang": "painless"}"""
    val nullTest = """{"source": "(doc['pk'].value.toUpperCase()) == null", "lang": "painless"}"""
    val missing = """{"bool": {"must_not": [{"exists": {"field": "pz"}}]}}"""
    def upWithNull: String =
      s""""up": {"terms": {"script": $script}},
         | ${q(NullGroup.siblingOf("up"))}: {"filters": {"filters": {"null":
         |   {"script": {"script": $nullTest}}}}}""".stripMargin
    val body =
      s"""{"size": 0, "aggs": {
         | "pz": {"terms": {"field": "pz"}, "aggs": {"up": {"terms": {"script": $script}}}},
         | ${q(NullGroup.guardOf("pz"))}: {"filters": {"filters": {"null": {"bool": {"should": [
         |   $missing, {"script": {"script": $nullTest}}], "minimum_should_match": 1}}}},
         |  "aggs": {"pz": {"terms": {"field": "pz"}, "aggs": {$upWithNull}},
         |   ${q(NullGroup.siblingOf("pz"))}: {"filters": {"filters": {"null": $missing}},
         |     "aggs": {$upWithNull}}}}}}""".stripMargin
    noException should be thrownBy plan(request, aggBody = body)
    plan(request, aggBody = body).levels.map(l => l.name -> l.source) shouldBe Seq(
      "pz" -> WindowJoin.DocValue("pz", date = false),
      "up" -> WindowJoin.Script(json.readTree(script))
    )
  }
}
