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
import app.softnetwork.elastic.sql.query._
import app.softnetwork.elastic.sql.schema.Schema
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.ZonedDateTime
import scala.collection.JavaConverters._

/** What a GROUP BY statement asks Elasticsearch for, level by level: which aggregations hang from
  * which level, and how each level is keyed. The same rows as the hand-maintained es6 bridge's
  * copy.
  *
  * The answers these requests give are asserted on every major by the shared testkit trait
  * `GroupedAggregateSemanticsSpec`.
  */
class GroupedAggregateEmissionSpec extends AnyFlatSpec with Matchers {

  implicit def timestamp: Long = ZonedDateTime.parse("2025-12-31T00:00:00Z").toInstant.toEpochMilli

  private val mapper = new ObjectMapper()

  private val properties: String =
    """{"id": {"type": "keyword"}, "g1": {"type": "keyword"}, "k": {"type": "keyword"},
      | "n": {"type": "integer"}, "x": {"type": "double"}, "d": {"type": "date"},
      | "ts": {"type": "date"}}""".stripMargin

  private val schema: Schema =
    Index(
      "t",
      s"""{"t": {"aliases": {}, "mappings": {"properties": $properties}, """ +
      s""""settings": {"index": {"number_of_shards": "1"}}}}"""
    ).schema

  /** The request of `sql`, with the mapping attached as core attaches it. */
  private def body(sql: String, over: Schema = schema): JsonNode = {
    val parsed: SingleSearch = Parser(sql) match {
      case Right(s: SingleSearch) => s
      case other                  => fail(s"[$sql] did not parse as a SingleSearch: $other")
    }
    val request: ElasticSearchRequest = parsed.update(Some(over))
    mapper.readTree(request.query)
  }

  /** The aggregation named `name`, at any depth of `node`. */
  private def aggNamed(node: JsonNode, name: String): Option[JsonNode] =
    Option(node.get("aggs")).flatMap { aggs =>
      Option(aggs.get(name)).orElse(
        aggs.fields().asScala.toSeq.view.flatMap(e => aggNamed(e.getValue, name)).headOption
      )
    }

  /** The names of the sub-aggregations of the aggregation named `name`. */
  private def childrenOf(node: JsonNode, name: String): Seq[String] =
    aggNamed(node, name)
      .flatMap(n => Option(n.get("aggs")))
      .map(_.fieldNames().asScala.toSeq.sorted)
      .getOrElse(Nil)

  behavior of "an aggregate under a GROUP BY whose first key is an expression"

  it should "hang from the innermost level, as it does under a column key" in {
    val caseKey = "CASE WHEN d > '2024-02-01' THEN k ELSE 'x' END"
    Seq(
      // the defect: the expression key first -- COUNT(*) hung from no level at all
      s"SELECT $caseKey AS kk, g1, COUNT(*) AS c FROM t GROUP BY kk, g1"                  -> "g1",
      s"SELECT $caseKey AS kk, g1, COUNT(*) AS c FROM t GROUP BY kk, g1 HAVING kk <> 'x'" -> "g1",
      s"SELECT n + 0 AS kk, g1, MAX(x) AS c FROM t GROUP BY n + 0, g1"                    -> "g1",
      // the controls: the expression key last, and two column keys
      s"SELECT g1, $caseKey AS kk, COUNT(*) AS c FROM t GROUP BY g1, kk" -> "kk",
      "SELECT g1, k, COUNT(*) AS c FROM t GROUP BY g1, k"                -> "k"
    ).foreach { case (sql, leaf) =>
      withClue(s"[$sql] ") {
        childrenOf(body(sql), leaf) should contain("c")
      }
    }
  }

  behavior of "a scripted GROUP BY key"

  /** The `value_type` the level `name` is sent with. */
  private def valueTypeOf(node: JsonNode, name: String): Option[String] =
    aggNamed(node, name).flatMap(n => Option(n.path("terms").get("value_type"))).map(_.asText())

  it should "be a numeric terms level when it reports a number" in {
    Seq(
      "SELECT n + 0 AS kk, COUNT(*) AS c FROM t GROUP BY n + 0 ORDER BY kk DESC" -> Some("long"),
      "SELECT n * 2 AS kk, COUNT(*) AS c FROM t GROUP BY n * 2"                  -> Some("long"),
      "SELECT x * 2 AS kk, COUNT(*) AS c FROM t GROUP BY x * 2"                  -> Some("double"),
      "SELECT g1, n + 0 AS kk, COUNT(*) AS c FROM t GROUP BY g1, n + 0"          -> Some("long"),
      // beside a key filter of exact numbers of its type
      "SELECT n + 0 AS kk, COUNT(*) AS c FROM t GROUP BY n + 0 HAVING kk <> 5"      -> Some("long"),
      "SELECT n + 0 AS kk, COUNT(*) AS c FROM t GROUP BY n + 0 HAVING kk IN (5, 7)" -> Some("long"),
      // the controls: a field key, and a key that reports a string
      "SELECT n AS kk, COUNT(*) AS c FROM t GROUP BY n"               -> None,
      "SELECT UPPER(k) AS kk, COUNT(*) AS c FROM t GROUP BY UPPER(k)" -> None
    ).foreach { case (sql, expected) =>
      withClue(s"[$sql] ") {
        valueTypeOf(body(sql), "kk") shouldBe expected
      }
    }
  }

  // A date part renders NUMERIC and reports BIGINT, the whole number its script returns: DuckDB
  // 1.5.5 answers BIGINT for every one (`typeof(year(d))`, ..., `typeof(extract(hour FROM ts))`).
  // Sent as a `double` level, `GROUP BY YEAR(d)` answered the key 2024.0.
  it should "be a whole-number level for a date part, the BIGINT it reports" in {
    val parts = Seq(
      "YEAR(%s)",
      "MONTH(%s)",
      "DAY(%s)",
      "QUARTER(%s)",
      "WEEK(%s)",
      "DAYOFWEEK(%s)",
      "DAYOFYEAR(%s)",
      "HOUR(%s)",
      "MINUTE(%s)",
      "SECOND(%s)",
      "EXTRACT(YEAR FROM %s)",
      "EXTRACT(HOUR FROM %s)"
    )
    for (part <- parts; c <- Seq("d", "ts")) {
      val key = part.format(c)
      val sql = s"SELECT $key AS kk, COUNT(*) AS c FROM t GROUP BY $key"
      withClue(s"[$sql] ") { valueTypeOf(body(sql), "kk") shouldBe Some("long") }
    }
    Seq(
      // beside a key filter of exact numbers of its type
      "SELECT YEAR(d) AS kk, COUNT(*) AS c FROM t GROUP BY YEAR(d) HAVING kk IN (2024, 2025)" ->
      Some("long"),
      // GREATEST / LEAST cast to the common type they report: BIGINT beside an INT, DOUBLE beside
      // a DOUBLE
      "SELECT GREATEST(n, YEAR(d)) AS kk, COUNT(*) AS c FROM t GROUP BY GREATEST(n, YEAR(d))" ->
      Some("long"),
      "SELECT LEAST(x, YEAR(d)) AS kk, COUNT(*) AS c FROM t GROUP BY LEAST(x, YEAR(d))" ->
      Some("double")
    ).foreach { case (sql, expected) =>
      withClue(s"[$sql] ") { valueTypeOf(body(sql), "kk") shouldBe expected }
    }
  }

  // `num` a scaled_float (a DOUBLE since SCHEMA-7) and `ip` an ip (a KEYWORD); `g` a geo_point, no
  // number
  private val untyped: Schema =
    Index(
      "u",
      """{"u": {"aliases": {}, "mappings": {"properties": {"n": {"type": "integer"},
        | "b": {"type": "boolean"}, "num": {"type": "scaled_float", "scaling_factor": 100},
        | "ip": {"type": "ip"}, "g": {"type": "geo_point"}}},
        | "settings": {"index": {"number_of_shards": "1"}}}}""".stripMargin
    ).schema

  // A conditional REPORTS the common type of its typed arms, which any number wins: beside an
  // integer literal a scaled_float, an ip or a geo_point arm reported BIGINT while they were
  // untyped. MEASURED on Elasticsearch 8.18.3: sent as a `long` level, `COALESCE(num, 2)` grouped
  // -3.75 with -3, and `COALESCE(ip, 2)` failed every shard. SCHEMA-7 (D1): a scaled_float is a
  // DOUBLE -- its doc value is the double it scales back to --, so a key over it is a `double`
  // level, whose keys are those numbers; an ip or a geo_point arm still keeps the string `terms`.
  it should "keep its string terms when an arm it answers is no number of its type" in {
    Seq(
      "COALESCE(num, 2)"            -> Some("double"),
      "GREATEST(num, 2)"            -> Some("double"),
      "LEAST(num, 2)"               -> Some("double"),
      "COALESCE(ip, 2)"             -> None,
      "NULLIF(ip, 2)"               -> None,
      "COALESCE(g, 2)"              -> None,
      "COALESCE(NULLIF(num, 0), 2)" -> Some("double"),
      // the controls: a cast to a number, a whole-number arm, a BOOLEAN arm (1 or 0, the INTEGER
      // DuckDB types it), and arithmetic over the scaled_float, a DOUBLE
      "COALESCE(CAST(num AS DOUBLE), 2)" -> Some("double"),
      "COALESCE(n, 2)"                   -> Some("long"),
      "COALESCE(n, b)"                   -> Some("long"),
      "num + 0"                          -> Some("double")
    ).foreach { case (key, expected) =>
      val sql = s"SELECT $key AS kk, COUNT(*) AS c FROM u GROUP BY $key"
      withClue(s"[$sql] ") { valueTypeOf(body(sql, untyped), "kk") shouldBe expected }
    }
  }

  behavior of "a GROUP BY key over a field the mapping does not map"

  /** The script of the level `name`. */
  private def keyScriptOf(node: JsonNode, name: String): String =
    aggNamed(node, name)
      .map(_.path("terms").path("script").path("source").asText())
      .getOrElse(fail(s"no level $name"))

  // MEASURED on Elasticsearch 8.18.3 and 6.8.23: `doc['sd']` of a field no mapping holds failed
  // every shard ("No field found for [sd] in mapping"), where DuckDB reads `sd` NULL in every row.
  it should "read that field guarded, and every mapped field as before" in {
    val unmapped = "(!doc.containsKey('sd') || doc['sd'].size() == 0 ? null : doc['sd'].value)"
    keyScriptOf(
      body(
        "SELECT TO_DATE(sd, 'yyyy-MM-dd') AS kk, COUNT(*) AS c FROM t " +
        "GROUP BY TO_DATE(sd, 'yyyy-MM-dd')"
      ),
      "kk"
    ) should startWith(s"def param1 = $unmapped; ")
    val beside =
      keyScriptOf(body("SELECT COALESCE(sd, k) AS kk, COUNT(*) AS c FROM t GROUP BY kk"), "kk")
    beside should include(unmapped)
    beside should include("(doc['k'].size() == 0 ? null : doc['k'].value)")
    beside should not include "containsKey('k')"
    // the control: a key over mapped fields alone reads them as before
    keyScriptOf(body("SELECT UPPER(k) AS kk, COUNT(*) AS c FROM t GROUP BY UPPER(k)"), "kk") should
    not include "containsKey"
  }

  behavior of "a GROUP BY of several levels"

  /** The `size` the level `name` is sent with. */
  private def sizeOf(node: JsonNode, name: String): Int =
    aggNamed(node, name)
      .map(_.path("terms").path("size").asInt())
      .getOrElse(fail(s"no level $name"))

  /** The `order` the level `name` is sent with, as its JSON text. */
  private def orderOf(node: JsonNode, name: String): String =
    aggNamed(node, name)
      .map(_.path("terms").path("order").toString)
      .getOrElse(fail(s"no level $name"))

  it should "send every bucket only on the levels above the first sort key's level" in {
    Seq(
      // sorted after they are read: the level of the first sort key, and the levels below it, keep
      // the LIMIT, in that key's order; the levels above it send every bucket
      "SELECT g1, k, COUNT(*) AS c FROM t GROUP BY g1, k ORDER BY k DESC LIMIT 2" -> ((65536, 2)),
      "SELECT g1, k, COUNT(*) AS c FROM t GROUP BY g1, k ORDER BY c DESC LIMIT 2" -> ((65536, 2)),
      "SELECT g1, k, COUNT(*) AS c FROM t GROUP BY g1, k ORDER BY k, g1 LIMIT 2"  -> ((65536, 2)),
      // the last level is ordered by the aggregate: a key sorted beside it is not, inside a parent
      "SELECT g1, k, COUNT(*) AS c FROM t GROUP BY g1, k ORDER BY c DESC, k DESC LIMIT 2" ->
      ((65536, 65536)),
      "SELECT g1, k, COUNT(*) AS c FROM t GROUP BY g1, k ORDER BY k DESC, c DESC LIMIT 2" ->
      ((65536, 65536)),
      // the controls: no ORDER BY, the levels' own order -- each level keeps the LIMIT
      "SELECT g1, k, COUNT(*) AS c FROM t GROUP BY g1, k LIMIT 2"                -> ((2, 2)),
      "SELECT g1, k, COUNT(*) AS c FROM t GROUP BY g1, k ORDER BY g1, k LIMIT 2" -> ((2, 2))
    ).foreach { case (sql, (g1, k)) =>
      withClue(s"[$sql] ") {
        val request = body(sql)
        sizeOf(request, "g1") shouldBe g1
        sizeOf(request, "k") shouldBe k
      }
    }
    orderOf(
      body("SELECT g1, k, COUNT(*) AS c FROM t GROUP BY g1, k ORDER BY k DESC LIMIT 2"),
      "k"
    ) should include(""""_key":"desc"""")
    orderOf(
      body("SELECT g1, k, COUNT(*) AS c FROM t GROUP BY g1, k ORDER BY c DESC LIMIT 2"),
      "k"
    ) should include(""""c":"desc"""")
    // the control: one level keeps the LIMIT
    sizeOf(
      body("SELECT g1, COUNT(*) AS c FROM t GROUP BY g1 ORDER BY c DESC LIMIT 2"),
      "g1"
    ) shouldBe
    2
  }

  it should "order its levels by the aggregate an ORDER BY spells, returned or not" in {
    orderOf(
      body("SELECT g1, k, COUNT(*) AS c FROM t GROUP BY g1, k ORDER BY COUNT(*) DESC LIMIT 2"),
      "k"
    ) should include(""""c":"desc"""")
    sizeOf(
      body("SELECT g1, k FROM t GROUP BY g1, k ORDER BY COUNT(*) DESC LIMIT 2"),
      "k"
    ) shouldBe 2
    sizeOf(
      body("SELECT g1, k, MAX(n) AS m FROM t GROUP BY g1, k ORDER BY MAX(n) DESC LIMIT 3"),
      "g1"
    ) shouldBe 65536
  }

  behavior of "the order of the last level of a GROUP BY"

  /** The `order` the level `name` is sent with, key by key. */
  private def ordersOf(node: JsonNode, name: String): Seq[(String, String)] = {
    val order = aggNamed(node, name)
      .map(_.path("terms").path("order"))
      .getOrElse(fail(s"no level $name"))
    val keys = if (order.isArray) order.elements().asScala.toSeq else Seq(order)
    keys.flatMap(_.fields().asScala.toSeq.map(e => e.getKey -> e.getValue.asText()))
  }

  /** The request of `sql` with no mapping attached (an UNNEST over a field `t` does not map). */
  private def unmapped(sql: String): JsonNode =
    Parser(sql) match {
      case Right(s: SingleSearch) =>
        val request: ElasticSearchRequest = s
        mapper.readTree(request.query)
      case other => fail(s"[$sql] did not parse as a SingleSearch: $other")
    }

  private val oneLevel = "SELECT k, SUM(n) AS s, COUNT(*) AS c FROM t GROUP BY k ORDER BY "

  it should "be the ORDER BY's, key by key" in {
    Seq(
      // the key first: it is unique, nothing after it orders anything
      "k, c DESC"         -> Seq("_key" -> "asc"),
      "k DESC, c DESC"    -> Seq("_key" -> "desc"),
      "c DESC, k DESC"    -> Seq("c" -> "desc", "_key" -> "desc"),
      "c DESC, k DESC, s" -> Seq("c" -> "desc", "_key" -> "desc"),
      // two aggregates, whatever their order in the SELECT
      "c, s DESC"         -> Seq("c" -> "asc", "s" -> "desc"),
      "s DESC, c"         -> Seq("s" -> "desc", "c" -> "asc"),
      "c, s DESC, k DESC" -> Seq("c" -> "asc", "s" -> "desc", "_key" -> "desc"),
      // an aggregate spelled by its expression, one named twice
      "COUNT(*) DESC, s"    -> Seq("c" -> "desc", "s" -> "asc"),
      "c, s, COUNT(*) DESC" -> Seq("c" -> "asc", "s" -> "asc"),
      // an expression no bucket order can say is left out, as before
      "LENGTH(k), c DESC" -> Seq("c" -> "desc")
    ).foreach { case (orderBy, expected) =>
      withClue(s"[$orderBy] ")(ordersOf(body(oneLevel + orderBy), "k") shouldBe expected)
    }
    // more aggregates than a small Map keeps in order
    val five = Seq("e" -> "asc", "a" -> "desc", "d" -> "asc", "b" -> "desc", "c" -> "asc")
    ordersOf(
      body(
        "SELECT k, SUM(n) AS a, MIN(n) AS b, COUNT(*) AS c, MAX(n) AS d, SUM(x) AS e FROM t " +
        "GROUP BY k ORDER BY " + five.map { case (name, way) => s"$name $way" }.mkString(", ")
      ),
      "k"
    ) shouldBe five
    // a key that shares its name with an aggregate of it: the key
    ordersOf(
      body("SELECT n, COUNT(n) FROM t GROUP BY n ORDER BY n DESC"),
      "n"
    ) shouldBe Seq("_key" -> "desc")
  }

  it should "keep the request of an ORDER BY Elasticsearch answered right" in {
    def same(orderBy: String, as: String): Unit =
      withClue(s"[$orderBy] as [$as] ")(body(oneLevel + orderBy) shouldBe body(oneLevel + as))
    // its own tie-break, never sent
    same("c DESC, k", "c DESC")
    same("c DESC, k ASC", "c DESC")
    orderOf(body(oneLevel + "c DESC"), "k") shouldBe """{"c":"desc"}"""
    orderOf(body(oneLevel + "k DESC"), "k") shouldBe """{"_key":"desc"}"""
    ordersOf(body(oneLevel + "s DESC, c DESC"), "k") shouldBe Seq("s" -> "desc", "c" -> "desc")
  }

  it should "leave out the keys of the levels above, constant inside a parent" in {
    val two = "SELECT g1, k, COUNT(*) AS c, SUM(n) AS s FROM t GROUP BY g1, k ORDER BY "
    Seq(
      "g1, c DESC, k"      -> Seq("c" -> "desc"),
      "g1, c DESC, k DESC" -> Seq("c" -> "desc", "_key" -> "desc"),
      "c DESC, g1, k DESC" -> Seq("c" -> "desc", "_key" -> "desc"),
      "k, c DESC"          -> Seq("_key" -> "asc"),
      "s, g1 DESC, c DESC" -> Seq("s" -> "asc", "c" -> "desc")
    ).foreach { case (orderBy, expected) =>
      withClue(s"[$orderBy] ")(ordersOf(body(two + orderBy), "k") shouldBe expected)
    }
  }

  it should "be the ORDER BY's inside an UNNEST" in {
    val unnested =
      "SELECT i.sku AS sku, MIN(i.qty) AS m, MAX(i.qty) AS x FROM t JOIN UNNEST(t.items) AS i " +
      "GROUP BY i.sku ORDER BY "
    Seq(
      "m DESC, sku DESC" -> Seq("m" -> "desc", "_key" -> "desc"),
      "sku, m DESC"      -> Seq("_key" -> "asc"),
      "x, m DESC"        -> Seq("x" -> "asc", "m" -> "desc"),
      "m DESC, sku"      -> Seq("m" -> "desc")
    ).foreach { case (orderBy, expected) =>
      withClue(s"[$orderBy] ")(ordersOf(unmapped(unnested + orderBy), "sku") shouldBe expected)
    }
  }

  // core orders a level by the paths `GroupedRowOrder.placed` answers, in a body rendered here: the
  // two name an aggregation alike
  it should "read each key by the path core places the groups with no value by" in {
    val percentile = "PERCENTILE_CONT(%s) WITHIN GROUP (ORDER BY n)"
    Seq(
      "SELECT k, MIN(n) AS m FROM t GROUP BY k ORDER BY m DESC LIMIT 2",
      // an aggregate with no alias, one the SELECT does not return
      "SELECT k, MIN(n) FROM t GROUP BY k ORDER BY MIN(n) DESC LIMIT 2",
      "SELECT k FROM t GROUP BY k ORDER BY MAX(x), COUNT(*) DESC LIMIT 2",
      // two percents of one column, in one aggregation
      s"SELECT k, ${percentile.format("0.5")} AS p50, ${percentile.format("0.9")} AS p90 FROM t " +
      "GROUP BY k ORDER BY p90 DESC, p50 DESC LIMIT 2",
      "SELECT g1, k, AVG(n) AS a FROM t GROUP BY g1, k ORDER BY a DESC, g1, k DESC LIMIT 2",
      "SELECT i.sku AS sku, MIN(i.qty) AS m FROM t JOIN UNNEST(t.items) AS i GROUP BY i.sku " +
      "ORDER BY m DESC, sku DESC LIMIT 2"
    ).foreach { sql =>
      withClue(s"[$sql] ") {
        val request = Parser(sql) match {
          case Right(s: SingleSearch) => s
          case other                  => fail(s"did not parse as a SingleSearch: $other")
        }
        val level = GroupedRowOrder.placed(request).getOrElse(fail("not placed")).levels.last
        ordersOf(unmapped(sql), level.name) shouldBe
        level.keys.map(key => key.path -> (if (key.direction == Asc) "asc" else "desc"))
        // and it is an aggregation of the level
        level.keys.map(_.path.takeWhile(_ != '[')).filterNot(_ == "_key").foreach { name =>
          childrenOf(unmapped(sql), level.name) should contain(name)
        }
      }
    }
  }

  it should "ask every group where NULLS FIRST needs them" in {
    def sizeWith(orderBy: String): Int =
      sizeOf(
        body(s"SELECT k, MIN(n) AS m, AVG(n) AS a FROM t GROUP BY k ORDER BY $orderBy LIMIT 2"),
        "k"
      )
    sizeWith("m NULLS FIRST") shouldBe 65536
    sizeWith("a DESC NULLS FIRST") shouldBe 65536
    sizeWith("m DESC NULLS FIRST") shouldBe 2
    sizeWith("k NULLS FIRST") shouldBe 2
    sizeWith("m NULLS LAST") shouldBe 2
    sizeOf(
      unmapped(
        "SELECT i.sku AS sku, MIN(i.qty) AS m FROM t JOIN UNNEST(t.items) AS i GROUP BY i.sku " +
        "ORDER BY m NULLS FIRST LIMIT 2"
      ),
      "sku"
    ) shouldBe 65536
  }

  it should "ask every group of a level an aggregate over an UNNEST orders" in {
    val grouped =
      "SELECT t.cat AS cat, MIN(i.qty) AS m FROM t JOIN UNNEST(t.items) AS i GROUP BY t.cat ORDER BY "
    // no `order` of the level reaches the aggregate: its rows are sorted once they are read
    sizeOf(unmapped(grouped + "m DESC LIMIT 2"), "cat") shouldBe 65536
    orderOf(unmapped(grouped + "m DESC LIMIT 2"), "cat") shouldBe ""
    // the key first is unique: the level is ordered by it, and keeps the LIMIT
    sizeOf(unmapped(grouped + "cat DESC, m LIMIT 2"), "cat") shouldBe 2
    orderOf(unmapped(grouped + "cat DESC, m LIMIT 2"), "cat") shouldBe """{"_key":"desc"}"""
  }

  behavior of "a ranking of the groups of a GROUP BY"

  it should "send no top_hits and no partition, but every group and the aggregates it reads" in {
    val request = body(
      "SELECT g1, k, COUNT(*) AS c, RANK() OVER (PARTITION BY k ORDER BY SUM(n) DESC) AS r FROM t " +
      "GROUP BY g1, k ORDER BY r LIMIT 2"
    )
    request.toString should not include "top_hits"
    sizeOf(request, "g1") shouldBe 65536
    sizeOf(request, "k") shouldBe 65536
    request.get("aggs").fieldNames().asScala.count(_ == "k") shouldBe 0
    childrenOf(request, "k") should have size 2
    childrenOf(request, "k") should contain("c")
  }
}
