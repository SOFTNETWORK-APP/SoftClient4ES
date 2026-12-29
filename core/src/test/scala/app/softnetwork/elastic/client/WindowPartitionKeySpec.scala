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
import app.softnetwork.elastic.sql.query.{NullGroup, SingleSearch}
import com.fasterxml.jackson.databind.ObjectMapper
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.slf4j.{Logger, LoggerFactory}

import java.time.{LocalDate, LocalTime, ZoneOffset, ZonedDateTime}
import scala.collection.immutable.ListMap

/** SCHEMA-2b (B7 / B8, A-23), TF-2a (D2 - D5) -- both sides of a window statement's join read a
  * partition level by ONE rule, from what the level's `terms` aggregation reads: the base row's
  * hidden key (`SchemaColumns.ofWindowBase`, the level's doc value or script field) and the window
  * aggregation's bucket key (`WindowJoin.aggregationContext`) give equal partition keys, with equal
  * hashes, for every partition column type of fixture `s2b_w`; a date pairs by the instant
  * Elasticsearch buckets it by, whatever its stored spelling. Network-free (canned pages).
  */
class WindowPartitionKeySpec extends AnyFlatSpec with Matchers {

  private val version = "8.18.3"

  private val json = new ObjectMapper()

  private val properties =
    """{"id": {"type": "keyword"}, "n": {"type": "integer"},
      | "pk1": {"type": "keyword"}, "pk2": {"type": "keyword"}, "pu": {"type": "keyword"},
      | "pt": {"type": "date"}, "pb": {"type": "boolean"},
      | "pd": {"type": "date", "format": "epoch_second"}, "pe": {"type": "date"},
      | "pz": {"type": "date", "format": "yyyy-MM-dd HH:mm z"}, "pn": {"type": "integer"},
      | "tm": {"type": "date"}}""".stripMargin

  private val schema =
    Index(
      "s2b_w",
      s"""{"s2b_w": {"aliases": {}, "mappings": {"_meta": {"columns": {
         |   "pd": {"data_type": "DATE"}, "pe": {"data_type": "DATE"}, "tm": {"data_type": "TIME"}}},
         | "properties": $properties}, "settings": {"index": {"number_of_shards": "1"}}}}""".stripMargin
    ).schema

  private def statement(sql: String): SingleSearch = Parser(sql) match {
    case Right(s: SingleSearch) => s.update(Some(schema))
    case other                  => fail(s"[$sql] expected a SingleSearch, got $other")
  }

  private def windowStatement(p: String): SingleSearch =
    statement(
      s"SELECT id, n, $p, ROW_NUMBER() OVER (PARTITION BY $p ORDER BY id) AS rn, " +
      s"SUM(n) OVER (PARTITION BY $p) AS s FROM s2b_w"
    )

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

  /** The join plan of `request`; `aggBody` stands for its translated window aggregation, read only
    * for a scripted level's `terms.script`.
    */
  private def plan(
    request: SingleSearch,
    context: ConversionContext = NativeContext,
    aggBody: String = "{}",
    elasticVersion: String = version
  ): WindowJoin =
    WindowJoin.of(request, aggregationRequest(request), aggBody, context, Some(elasticVersion))

  private def clientAggregations(single: SingleSearch): ListMap[String, ClientAggregation] =
    ListMap(single.sqlAggregations.toSeq.map { case (k, v) =>
      k -> sqlAggregationToClientAggregation(v)
    }: _*)

  private def outputs(single: SingleSearch): Seq[String] =
    single.select.fieldsWithComputedAliases.map(_.outputName)

  /** A JSON string literal: a hidden name's NUL escaped. */
  private def q(text: String): String = json.writeValueAsString(text)

  /** The base row `_source` (and the hit's `fields`, when given) reads as, in `context`. */
  private def baseRow(
    request: SingleSearch,
    source: String,
    context: ConversionContext = NativeContext,
    fields: Option[String] = None,
    join: Option[WindowJoin] = None
  ): ListMap[String, Any] = {
    val base = request.withoutWindows
    val ctx =
      SchemaColumns.ofWindowBase(
        join.getOrElse(plan(request, context)),
        base,
        context,
        Some(version)
      )
    ElasticConversion
      .parseResponse(
        s"""{"hits": {"total": 1, "hits": [{"_id": "1", "_source": $source""" +
        fields.fold("")(f => s""", "fields": $f""") + "}]}}",
        base.fieldAliases,
        ListMap.empty,
        outputs(base),
        retainDocumentId = true
      )(ctx)
      .get
      .head
  }

  /** The base side: the partition key of the base row `_source` and `fields` read as. */
  private def baseKey(
    request: SingleSearch,
    source: String,
    context: ConversionContext = NativeContext,
    fields: Option[String] = None,
    join: Option[WindowJoin] = None
  ): ListMap[String, Any] = {
    val j = join.getOrElse(plan(request, context))
    val ctx = SchemaColumns.ofWindowBase(j, request.withoutWindows, context, Some(version))
    PartitionKeys
      .of(j.paths.head.levels, ctx, base = true)
      .of(baseRow(request, source, context, fields, Some(j)))
  }

  /** The cache side: the partition key of the window aggregation's bucket `bucket` of level `p`,
    * read per root as the window route reads it (`ElasticConversion.parseAggregationRoots`).
    */
  private def cacheKey(
    request: SingleSearch,
    p: String,
    bucket: String,
    context: ConversionContext = NativeContext,
    join: Option[WindowJoin] = None
  ): ListMap[String, Any] = {
    val j = join.getOrElse(plan(request, context))
    val aggRequest = aggregationRequest(request)
    val (roots, _) = ElasticConversion.parseAggregationRoots(
      json.readTree(
        s"""{"hits": {"total": 1, "hits": []}, "aggregations": {"$p": {"buckets": [$bucket]}}}"""
      ),
      aggRequest.fieldAliases,
      clientAggregations(aggRequest)
    )(j.aggregationContext)
    PartitionKeys.of(j.paths.head.levels, j.aggregationContext, base = false).of(roots(p).head)
  }

  private def samePartition(a: ListMap[String, Any], b: ListMap[String, Any]): Unit = {
    a shouldBe b
    a.hashCode shouldBe b.hashCode
  }

  private def utc(y: Int, mo: Int, d: Int, h: Int = 0, mi: Int = 0, ms: Int = 0): ZonedDateTime =
    ZonedDateTime.of(y, mo, d, h, mi, 0, ms * 1000000, ZoneOffset.UTC)

  behavior of "a window partition key"

  it should "pair a keyword spelled as a time or a date by its doc value (pk1, pk2)" in {
    val r1 = windowStatement("pk1")
    val source = """{"id": "1", "n": 1, "pk1": "10:30"}"""
    val k1 = baseKey(r1, source, fields = Some("""{"pk1": ["10:30"]}"""))
    k1 shouldBe ListMap("pk1" -> "10:30")
    samePartition(
      k1,
      cacheKey(r1, "pk1", """{"key": "10:30", "doc_count": 1, "s": {"value": 1.0}}""")
    )
    // the displayed value stays the `_source` one; the key has its own row key
    val row = baseRow(r1, source, fields = Some("""{"pk1": ["10:30"]}"""))
    row("pk1") shouldBe "10:30"
    row(WindowJoin.partKey("pk1")) shouldBe "10:30"
    val r2 = windowStatement("pk2")
    samePartition(
      baseKey(r2, """{"id": "1", "n": 1}""", fields = Some("""{"pk2": ["2024-01-31"]}""")),
      cacheKey(r2, "pk2", """{"key": "2024-01-31", "doc_count": 1, "s": {"value": 1.0}}""")
    )
  }

  it should "pair a BOOLEAN, an INT and a TIMESTAMP by their doc values (pb, pn, pt)" in {
    val rb = windowStatement("pb")
    val kb = baseKey(rb, """{"id": "1", "n": 1, "pb": true}""", fields = Some("""{"pb": [true]}"""))
    kb shouldBe ListMap("pb" -> java.lang.Boolean.TRUE)
    samePartition(
      kb,
      cacheKey(
        rb,
        "pb",
        """{"key": 1, "key_as_string": "true", "doc_count": 1, "s": {"value": 1.0}}"""
      )
    )
    val ri = windowStatement("pn")
    val ki = baseKey(ri, """{"id": "1", "n": 1, "pn": 7}""", fields = Some("""{"pn": [7]}"""))
    ki shouldBe ListMap("pn" -> Integer.valueOf(7))
    samePartition(ki, cacheKey(ri, "pn", """{"key": 7, "doc_count": 1, "s": {"value": 1.0}}"""))
    val rt = windowStatement("pt")
    val source = """{"id": "1", "n": 1, "pt": "2024-01-31T10:30:00.123456Z"}"""
    val kt = baseKey(rt, source, fields = Some("""{"pt": ["1706697000123"]}"""))
    kt shouldBe ListMap("pt" -> "1706697000123")
    samePartition(
      kt,
      cacheKey(
        rt,
        "pt",
        """{"key": 1706697000123, "key_as_string": "2024-01-31T10:30:00.123Z", "doc_count": 1,
          | "s": {"value": 1.0}}""".stripMargin
      )
    )
    // a `date_nanos` doc value's sub-millisecond fraction is left out, as its bucket leaves it
    baseKey(rt, source, fields = Some("""{"pt": ["1706697000123.456"]}""")) shouldBe kt
    // the displayed value stays the `_source` one
    baseRow(rt, source, fields = Some("""{"pt": ["1706697000123"]}"""))("pt") shouldBe
    utc(2024, 1, 31, 10, 30, 123)
  }

  it should "pair a DATE by its instant: a day with its day, a DATE not a day with its own bucket (pd, pe)" in {
    val rd = windowStatement("pd")
    val day = baseKey(
      rd,
      """{"id": "1", "n": 1, "pd": 1706659200}""",
      fields = Some("""{"pd": ["1706659200000"]}""")
    )
    day shouldBe ListMap("pd" -> "1706659200000")
    samePartition(
      day,
      cacheKey(
        rd,
        "pd",
        """{"key": 1706659200000, "key_as_string": "1706659200", "doc_count": 1, "s": {"value": 1.0}}"""
      )
    )
    baseRow(
      rd,
      """{"id": "1", "n": 1, "pd": 1706659200}""",
      fields = Some("""{"pd": ["1706659200000"]}""")
    )("pd") shouldBe LocalDate.of(2024, 1, 31)
    // 10:30 and 14:00: each pairs with its own bucket (main paired none), never the day's
    Seq(1706697000L -> "1706697000", 1706709600L -> "1706709600").foreach { case (seconds, text) =>
      val b = baseKey(
        rd,
        s"""{"id": "1", "n": 1, "pd": $seconds}""",
        fields = Some(s"""{"pd": ["${seconds * 1000}"]}""")
      )
      val c = cacheKey(
        rd,
        "pd",
        s"""{"key": ${seconds * 1000}, "key_as_string": "$text", "doc_count": 1, "s": {"value": 1.0}}"""
      )
      samePartition(b, c)
      b should not be day
    }
    val re = windowStatement("pe")
    samePartition(
      baseKey(
        re,
        """{"id": "1", "n": 1, "pe": "2024-01-31T00:00:00Z"}""",
        fields = Some("""{"pe": ["1706659200000"]}""")
      ),
      cacheKey(
        re,
        "pe",
        """{"key": 1706659200000, "key_as_string": "2024-01-31T00:00:00.000Z", "doc_count": 1,
          | "s": {"value": 1.0}}""".stripMargin
      )
    )
    samePartition(
      baseKey(
        re,
        """{"id": "1", "n": 1, "pe": "2024-01-31T10:30:00Z"}""",
        fields = Some("""{"pe": ["1706697000000"]}""")
      ),
      cacheKey(
        re,
        "pe",
        """{"key": 1706697000000, "key_as_string": "2024-01-31T10:30:00.000Z", "doc_count": 1,
          | "s": {"value": 1.0}}""".stripMargin
      )
    )
  }

  it should "pair a date read as stored (pz) by instant, as Elasticsearch buckets a date" in {
    // 2024-01-31 10:30 UTC = 11:30 CET (CET = UTC+1 in January) = 1706697000000 ms: one instant,
    // so one bucket, whose `key_as_string` Elasticsearch 8.18.3 spells `2024-01-31 10:30 Z` (its
    // own DateFormatter / DocValueFormat run on the mapping's format) -- neither stored spelling.
    // Both sides pair by the instant Elasticsearch supplies: the bucket's millisecond `key` and the
    // column's `epoch_millis` doc value (the same formatters print `1706697000000` for both docs).
    val rz = windowStatement("pz")
    val bucket =
      """{"key": 1706697000000, "key_as_string": "2024-01-31 10:30 Z", "doc_count": 2,
        | "s": {"value": 3.0}}""".stripMargin
    val instant = Some("""{"pz": ["1706697000000"]}""")
    val utcDoc =
      baseKey(rz, """{"id": "1", "n": 1, "pz": "2024-01-31 10:30 UTC"}""", fields = instant)
    val cetDoc =
      baseKey(rz, """{"id": "2", "n": 2, "pz": "2024-01-31 11:30 CET"}""", fields = instant)
    utcDoc shouldBe ListMap("pz" -> "1706697000000")
    samePartition(utcDoc, cacheKey(rz, "pz", bucket))
    samePartition(cetDoc, cacheKey(rz, "pz", bucket))
    // another instant is another partition
    val w3 = baseKey(
      rz,
      """{"id": "3", "n": 4, "pz": "2024-02-01 00:00 UTC"}""",
      fields = Some("""{"pz": ["1706745600000"]}""")
    )
    w3 should not be utcDoc
    samePartition(
      w3,
      cacheKey(
        rz,
        "pz",
        """{"key": 1706745600000, "key_as_string": "2024-02-01 00:00 Z", "doc_count": 1,
          | "s": {"value": 4.0}}""".stripMargin
      )
    )
    // the displayed value stays the stored text; the instant has its own row key
    val row = baseRow(rz, """{"id": "2", "n": 2, "pz": "2024-01-31 11:30 CET"}""", fields = instant)
    row("pz") shouldBe "2024-01-31 11:30 CET"
    row(WindowJoin.partKey("pz")) shouldBe "1706697000000"
    // a document without the doc value (no `pz`) has a NULL component: TF-2c, it pairs with the
    // NULL partition the window aggregation answers (`NullGroup.siblingOf`), as DuckDB's NULL
    // partition holds it
    val noValue = baseKey(rz, """{"id": "4", "n": 8}""")
    noValue shouldBe ListMap("pz" -> null)
    samePartition(noValue, nullPartitionKey(rz, "pz", """{"doc_count": 1, "s": {"value": 8.0}}"""))
  }

  /** The cache side of a level's NULL partition: the last row of its root, read as the window route
    * reads it (TF-2c, F1: the NULL group in its level's root).
    */
  private def nullPartitionKey(
    request: SingleSearch,
    p: String,
    bucket: String,
    context: ConversionContext = NativeContext
  ): ListMap[String, Any] = {
    val j = plan(request, context)
    val aggRequest = aggregationRequest(request)
    val (roots, _) = ElasticConversion.parseAggregationRoots(
      json.readTree(
        s"""{"hits": {"total": 1, "hits": []}, "aggregations": {"$p": {"buckets": []},
           | ${q(NullGroup.siblingOf(p))}: {"buckets": {"null": $bucket}}}}""".stripMargin
      ),
      aggRequest.fieldAliases,
      clientAggregations(aggRequest)
    )(j.aggregationContext)
    roots.keys.toSeq shouldBe Seq(p)
    PartitionKeys.of(j.paths.head.levels, j.aggregationContext, base = false).of(roots(p).last)
  }

  it should "pair an UNCOVERED level's NULL with no partition, the NULL one included (TF-2c, A-10)" in {
    // an uncovered level's base value is `_source`'s, whose NULL is not what the level's
    // aggregation read (a multi-field, `copy_to`, `null_value`): Unread, as 0.25.0 paired it with
    // no bucket; a value pairs as before; a name the row lacks is left out. The cache side keeps
    // the NULL partition under NULL. A `date_histogram` level is uncovered without a schema (its
    // field DATE_TRUNC with one is covered since TF-2e: the next case)
    val untypedSql =
      "SELECT id, n, COUNT(*) OVER (PARTITION BY DATE_TRUNC(pt, MONTH)) AS c FROM s2b_w"
    val untypedTruncation = Parser(untypedSql) match {
      case Right(s: SingleSearch) => s
      case other                  => fail(s"[$untypedSql] expected a SingleSearch, got $other")
    }
    untypedTruncation.schema shouldBe None
    Seq(
      plan(windowStatement("pk1"), EntityContext),
      plan(untypedTruncation)
    ).foreach { join =>
      val name = join.levels.head.name
      withClue(s"$name ") {
        join.levels.map(_.covered) shouldBe Seq(false)
        val base = PartitionKeys.of(join.levels, EntityContext, base = true)
        base.of(ListMap(name -> null)) shouldBe ListMap(name -> AggregateReading.Unread)
        base.of(ListMap(name -> "a")) shouldBe ListMap(name -> "a")
        base.of(ListMap.empty[String, Any]) shouldBe ListMap.empty[String, Any]
        PartitionKeys
          .of(join.levels, EntityContext, base = false)
          .of(ListMap(name -> null)) shouldBe
        ListMap(name -> null)
      }
    }
  }

  it should "pair a covered date_histogram level's NULL with the NULL partition (TF-2c, TF-2e)" in {
    // a field DATE_TRUNC with a schema, in a covering context, is covered (TF-2e): a document
    // without the doc value has a NULL component, equal to the cache side's NULL partition key --
    // the pair the uncovered level above never makes
    val rt =
      statement("SELECT id, n, SUM(n) OVER (PARTITION BY DATE_TRUNC(pt, MONTH)) AS s FROM s2b_w")
    plan(rt).levels.map(l => l.name -> l.covered) shouldBe Seq("pt" -> true)
    val noValue = baseKey(rt, """{"id": "4", "n": 8}""")
    noValue shouldBe ListMap("pt" -> null)
    samePartition(noValue, nullPartitionKey(rt, "pt", """{"doc_count": 1, "s": {"value": 8.0}}"""))
  }

  it should "pair a TIME of day (tm) by its instant" in {
    val rm = windowStatement("tm")
    val source = """{"id": "1", "n": 1, "tm": "1970-01-01T10:30:00Z"}"""
    val time = baseKey(rm, source, fields = Some("""{"tm": ["37800000"]}"""))
    time shouldBe ListMap("tm" -> "37800000")
    samePartition(
      time,
      cacheKey(
        rm,
        "tm",
        """{"key": 37800000, "key_as_string": "1970-01-01T10:30:00.000Z", "doc_count": 1,
          | "s": {"value": 1.0}}""".stripMargin
      )
    )
    baseRow(rm, source, fields = Some("""{"tm": ["37800000"]}"""))("tm") shouldBe
    LocalTime.of(10, 30)
  }

  it should "pair a doc value of several values with no bucket (D5)" in {
    val r1 = windowStatement("pk1")
    val several = baseKey(r1, """{"id": "1", "n": 1}""", fields = Some("""{"pk1": ["a", "b"]}"""))
    several shouldBe ListMap("pk1" -> AggregateReading.Unread)
    several should not be cacheKey(
      r1,
      "pk1",
      """{"key": "a", "doc_count": 1, "s": {"value": 1.0}}"""
    )
    baseKey(r1, """{"id": "1", "n": 1}""", fields = Some("""{"pk1": []}""")) shouldBe
    ListMap("pk1" -> null)
  }

  it should "keep today's reading on both sides under EntityContext (a mode-W subquery)" in {
    val rb = windowStatement("pb")
    val base = baseKey(rb, """{"id": "1", "n": 1, "pb": true}""", EntityContext)
    val cache = cacheKey(
      rb,
      "pb",
      """{"key": 1, "key_as_string": "true", "doc_count": 1, "s": {"value": 1.0}}""",
      EntityContext
    )
    base shouldBe ListMap("pb" -> true)
    // the key as 0.24.0 read it: `key_as_string` first
    cache shouldBe ListMap("pb" -> "true")
    // no level is covered there (A-6)
    plan(rb, EntityContext).levels.map(_.covered) shouldBe Seq(false)
  }

  it should "read an unselected partition column from its doc value (B10)" in {
    Seq(
      "SELECT UPPER(id) AS u, SUM(n) OVER (PARTITION BY pu) AS s FROM s2b_w",
      "SELECT id, SUM(n) OVER (PARTITION BY pu) AS s FROM s2b_w"
    ).foreach { sql =>
      withClue(s"[$sql] ") {
        val request = statement(sql)
        baseKey(request, """{"id": "a", "n": 1}""", fields = Some("""{"pu": ["x"]}""")) shouldBe
        ListMap("pu" -> "x")
      }
    }
  }

  behavior of "the final projection of a window statement (B7 d)"

  private val client = new NopeClientApi {
    override protected def logger: Logger = LoggerFactory.getLogger(classOf[WindowPartitionKeySpec])
  }

  it should "drop the hidden partition keys and `_id` in its one rebuild" in {
    val request = statement("SELECT id, SUM(n) OVER (PARTITION BY pu) AS s FROM s2b_w")
    val base = request.withoutWindows
    val join = plan(request)
    val ctx = SchemaColumns.ofWindowBase(join, base, NativeContext, Some(version))
    val project = client.windowRowProjection(request, join, ctx)
    project(
      ListMap("id" -> "a", "_id" -> "1", WindowJoin.partKey("pu") -> "x", "s" -> 3L)
    ) shouldBe ListMap("id" -> "a", "s" -> 3L)
    // under EntityContext: today's normalization, then `_id` stripped
    val legacy = client.windowRowProjection(request, plan(request, EntityContext), EntityContext)
    legacy(ListMap("id" -> "a", "_id" -> "1", "pu" -> "x", "s" -> 3L)) shouldBe
    ListMap("id" -> "a", "s" -> 3L, "pu" -> "x")
  }

  it should "drop the hidden key of a partition level, strict or under `*`" in {
    val hidden = WindowJoin.partKey("pz")
    val strict = statement("SELECT id, SUM(n) OVER (PARTITION BY pz) AS s FROM s2b_w")
    val strictJoin = plan(strict)
    val strictCtx =
      SchemaColumns.ofWindowBase(strictJoin, strict.withoutWindows, NativeContext, Some(version))
    client.windowRowProjection(strict, strictJoin, strictCtx)(
      ListMap("id" -> "a", "_id" -> "1", "pz" -> "2024-01-31 10:30 UTC", hidden -> "1", "s" -> 3L)
    ) shouldBe ListMap("id" -> "a", "s" -> 3L)
    val star = statement("SELECT *, SUM(n) OVER (PARTITION BY pz) AS s FROM s2b_w")
    val starJoin = plan(star)
    val starCtx =
      SchemaColumns.ofWindowBase(starJoin, star.withoutWindows, NativeContext, Some(version))
    val projected = client.windowRowProjection(star, starJoin, starCtx)(
      ListMap("id" -> "a", "_id" -> "1", "pz" -> "2024-01-31 10:30 UTC", hidden -> "1", "s" -> 3L)
    )
    projected("pz") shouldBe "2024-01-31 10:30 UTC"
    projected.keySet should not contain hidden
    // `*` is no column (#43): the window route's projection requests `s`, never `*`
    projected.keySet should not contain "*"
  }

  behavior of "the base query of a window statement"

  private val body = """{"query": {"match_all": {}}, "_source": {"includes": ["id"]}}"""

  private def baseQuery(join: WindowJoin, query: String = body): String =
    client.windowBaseQuery(ElasticQuery(query, Seq("s2b_w")), join).query

  it should "ask the doc value of each plain partition level, a date as epoch_millis (D4)" in {
    Seq("pk1", "pk2", "pu", "pb", "pn").foreach { p =>
      withClue(s"$p ") {
        json.readTree(baseQuery(plan(windowStatement(p)))) shouldBe json.readTree(
          s"""{"query": {"match_all": {}}, "_source": {"includes": ["id"]},
             | "docvalue_fields": [{"field": "$p"}]}""".stripMargin
        )
      }
    }
    Seq("pt", "pd", "pe", "pz", "tm").foreach { p =>
      withClue(s"$p ") {
        json.readTree(baseQuery(plan(windowStatement(p)))) shouldBe json.readTree(
          s"""{"query": {"match_all": {}}, "_source": {"includes": ["id"]},
             | "docvalue_fields": [{"field": "$p", "format": "epoch_millis"}]}""".stripMargin
        )
      }
    }
  }

  it should "ask a non-date doc value with use_field_mapping on Elasticsearch 6 only (D4)" in {
    json.readTree(baseQuery(plan(windowStatement("pk1"), elasticVersion = "6.8.23"))) shouldBe
    json.readTree(
      """{"query": {"match_all": {}}, "_source": {"includes": ["id"]},
        | "docvalue_fields": [{"field": "pk1", "format": "use_field_mapping"}]}""".stripMargin
    )
    json.readTree(baseQuery(plan(windowStatement("pz"), elasticVersion = "6.8.23"))) shouldBe
    json.readTree(
      """{"query": {"match_all": {}}, "_source": {"includes": ["id"]},
        | "docvalue_fields": [{"field": "pz", "format": "epoch_millis"}]}""".stripMargin
    )
    Seq("7.17.29", "9.0.3").foreach { v =>
      withClue(s"$v ") {
        json.readTree(baseQuery(plan(windowStatement("pk1"), elasticVersion = v))) shouldBe
        json.readTree(
          """{"query": {"match_all": {}}, "_source": {"includes": ["id"]},
            | "docvalue_fields": [{"field": "pk1"}]}""".stripMargin
        )
      }
    }
  }

  it should "keep its request byte for byte under EntityContext, and name an asked field once" in {
    // a mode-W subquery keeps today's reading on both sides, and its request
    baseQuery(plan(windowStatement("pz"), EntityContext)) shouldBe body
    // a body that already asks the doc value, by name or by object, asks it once
    val join = plan(windowStatement("pk1"))
    json.readTree(join.baseRequest("""{"docvalue_fields": ["pk1", {"field": "x"}]}""")) shouldBe
    json.readTree("""{"docvalue_fields": ["pk1", {"field": "x"}]}""")
    json.readTree(join.baseRequest("""{"docvalue_fields": [{"field": "pk1"}]}""")) shouldBe
    json.readTree("""{"docvalue_fields": [{"field": "pk1"}]}""")
    json.readTree(join.baseRequest("""{"docvalue_fields": [{"field": "x"}]}""")) shouldBe
    json.readTree("""{"docvalue_fields": [{"field": "x"}, {"field": "pk1"}]}""")
  }

  // D4 -- a computed-only base fetches no `_source` (`SingleSearch.sourceless`), yet its rows read
  // the partition keys the plan does not cover from it (B10): its request asks the `_source` of
  // those columns only, in the parse that asks the doc values; a covered level asks no `_source`; a
  // base with a plain column keeps its includes; a global window keeps `_source: false`
  it should "ask the _source of its uncovered partition columns for a computed-only base, in one parse" in {
    // the body both bridges send for a sourceless base (`fetchSource false`, es6 and es8 alike)
    val sourceless = """{"query":{"match_all":{}},"_source":false}"""
    def rewritten(sql: String, aggBody: String = "{}"): (Seq[String], String) = {
      val request = statement(sql)
      val join = plan(request, aggBody = aggBody)
      val includes = client.windowBaseSourceIncludes(join, request.withoutWindows)
      (
        includes,
        client.windowBaseQuery(ElasticQuery(sourceless, Seq("s2b_w")), join, includes).query
      )
    }
    // plain, unselected: covered by its doc value, no `_source`
    val (pu, puBody) =
      rewritten("SELECT UPPER(id) AS u, SUM(n) OVER (PARTITION BY pu) AS s FROM s2b_w")
    pu shouldBe empty
    json.readTree(puBody) shouldBe json.readTree(
      """{"query":{"match_all":{}},"_source":false,"docvalue_fields":[{"field":"pu"}]}"""
    )
    // a dotted path no index declares (ANY, A-5) is uncovered; covered levels and an unnamed
    // function (no path) ask none: each name once
    rewritten(
      "SELECT 2 AS k, SUM(n) OVER (PARTITION BY pk1, pk2) AS s, " +
      "ROW_NUMBER() OVER (PARTITION BY pk1, obj.a ORDER BY id) AS rn, " +
      "COUNT(*) OVER (PARTITION BY UPPER(pk2)) AS c FROM s2b_w"
    )._1 shouldBe Seq("obj.a")
    // a scripted level (named by its SELECT alias, E2b) whose script the translated body holds:
    // covered by a hidden script field holding the same script
    val script = """{"source": "doc['pk2'].value.toUpperCase()", "lang": "painless"}"""
    val (upper, upperBody) = rewritten(
      "SELECT UPPER(id) AS u, UPPER(pk2) AS up, COUNT(*) OVER (PARTITION BY UPPER(pk2)) AS c " +
      "FROM s2b_w",
      s"""{"size": 0, "aggs": {"up": {"terms": {"script": $script, "size": 65536}}}}"""
    )
    upper shouldBe empty
    json.readTree(upperBody) shouldBe json.readTree(
      s"""{"query":{"match_all":{}},"_source":false,
         | "script_fields":{${q(WindowJoin.partKey("up"))}:{"script":$script}}}""".stripMargin
    )
    // a global window keeps `_source: false`
    val (global, globalBody) = rewritten("SELECT UPPER(id) AS u, COUNT(*) OVER () AS c FROM s2b_w")
    global shouldBe empty
    globalBody shouldBe sourceless
    // a base with a plain column, `*` or `_id` keeps its own includes
    Seq(
      "SELECT id, SUM(n) OVER (PARTITION BY obj.a) AS s FROM s2b_w",
      "SELECT *, SUM(n) OVER (PARTITION BY obj.a) AS s FROM s2b_w",
      "SELECT _id, SUM(n) OVER (PARTITION BY obj.a) AS s FROM s2b_w"
    ).foreach { sql =>
      withClue(s"[$sql] ") {
        val request = statement(sql)
        client.windowBaseSourceIncludes(plan(request), request.withoutWindows) shouldBe empty
      }
    }
    // nothing asked: the body itself
    val global2 = plan(statement("SELECT UPPER(id) AS u, COUNT(*) OVER () AS c FROM s2b_w"))
    global2.baseRequest(sourceless) should be theSameInstanceAs sourceless
  }

  it should "cover each level by the source its terms aggregation reads (D2)" in {
    Seq("pk1", "pk2", "pb", "pn").foreach { p =>
      withClue(s"$p ") {
        plan(windowStatement(p)).levels.map(_.source) shouldBe Seq(WindowJoin.DocValue(p, false))
      }
    }
    Seq("pt", "pd", "pe", "pz", "tm").foreach { p =>
      withClue(s"$p ") {
        plan(windowStatement(p)).levels.map(_.source) shouldBe Seq(WindowJoin.DocValue(p, true))
      }
    }
    plan(windowStatement("pz"), EntityContext).levels.map(_.source) shouldBe
    Seq(WindowJoin.Uncovered)
    // a scripted level: its script field where the translated body holds its script, else as
    // 0.25.0 read it
    val e2b = statement(
      "SELECT id, n, UPPER(pk2) AS up, SUM(n) OVER (PARTITION BY UPPER(pk2)) AS s FROM s2b_w"
    )
    val script = """{"source": "doc['pk2'].value.toUpperCase()", "lang": "painless"}"""
    plan(e2b, aggBody = s"""{"aggs": {"up": {"terms": {"script": $script}}}}""").levels
      .map(l => l.name -> l.source) shouldBe
    Seq("up" -> WindowJoin.Script(json.readTree(script)))
    plan(e2b).levels.map(l => l.name -> l.source) shouldBe Seq("up" -> WindowJoin.Uncovered)
  }

  it should "give both sides one rule when a computed column takes the partition column's name" in {
    // E1 / E2: the computed item travels as a script field named `pz`, which Elasticsearch would
    // answer as ONE entry with the `pz` doc value (the doc value's): the base request renames it,
    // the base reading reads it back under `pz`, and the key is the doc value -- both sides pair
    // by instant (DuckDB's answer: the window partitions by the COLUMN `pz`)
    val bucket =
      """{"key": 1706697000000, "key_as_string": "2024-01-31 10:30 Z", "doc_count": 2,
        | "s": {"value": 3.0}}""".stripMargin
    val source = """{"id": "1", "n": 1, "pk1": "a", "pz": "2024-01-31 10:30 UTC"}"""
    val itemScript = """{"source": "params.x", "lang": "painless"}"""
    Seq(
      "CONCAT(pz, '') AS pz" -> "2024-01-31T10:30Z",
      "UPPER(pk1) AS pz"     -> "A"
    ).foreach { case (item, computed) =>
      withClue(s"$item ") {
        val r = statement(s"SELECT id, n, $item, SUM(n) OVER (PARTITION BY pz) AS s FROM s2b_w")
        val join = plan(r)
        join.levels.map(_.source) shouldBe Seq(WindowJoin.DocValue("pz", true))
        val asked = json.readTree(
          baseQuery(
            join,
            s"""{"query": {"match_all": {}}, "_source": {"includes": ["id", "n"]},
               | "script_fields": {"pz": {"script": $itemScript}}}""".stripMargin
          )
        )
        asked shouldBe json.readTree(
          s"""{"query": {"match_all": {}}, "_source": {"includes": ["id", "n"]},
             | "docvalue_fields": [{"field": "pz", "format": "epoch_millis"}],
             | "script_fields": {${q(
            WindowJoin.outKey("pz")
          )}: {"script": $itemScript}}}""".stripMargin
        )
        // the hit answers the doc value under `pz`, the item under its renamed name
        val fields =
          Some(s"""{"pz": ["1706697000000"], ${q(WindowJoin.outKey("pz"))}: ["$computed"]}""")
        val row = baseRow(r, source, fields = fields, join = Some(join))
        row("pz") shouldBe computed
        val key = baseKey(r, source, fields = fields, join = Some(join))
        key shouldBe ListMap("pz" -> "1706697000000")
        samePartition(key, cacheKey(r, "pz", bucket, join = Some(join)))
      }
    }
    // the plain column pairs by instant too, on both sides
    val plain = statement("SELECT id, n, pz, SUM(n) OVER (PARTITION BY pz) AS s FROM s2b_w")
    val key = baseKey(plain, source, fields = Some("""{"pz": ["1706697000000"]}"""))
    key shouldBe ListMap("pz" -> "1706697000000")
    samePartition(key, cacheKey(plain, "pz", bucket))
  }
}
