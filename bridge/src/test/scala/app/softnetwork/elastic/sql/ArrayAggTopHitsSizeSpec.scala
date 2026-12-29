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
import app.softnetwork.elastic.sql.schema.{mergedSchema, Schema}
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.ZonedDateTime
import scala.jdk.CollectionConverters._

/** TF-2d (D1, D2, A-2, A-8) -- the `size` of every `ARRAY_AGG` `top_hits`: a window's, a GROUP BY
  * group's or the global one. Its inline `LIMIT n`, else every value up to the source's
  * `index.max_inner_result_window` (raised or lowered), else Elasticsearch's 100 -- never the
  * statement's LIMIT, never `top_hits`' own default of 3, which answered three values of a longer
  * list with HTTP 200. Ranking windows and FIRST / LAST keep their sizes.
  *
  * The emission is pinned here; that Elasticsearch answers the lists is asserted at RUN level
  * (`WindowLimitsSpec`). Same cases as the hand-maintained es6 bridge's copy.
  */
class ArrayAggTopHitsSizeSpec extends AnyFlatSpec with Matchers {

  implicit def timestamp: Long = ZonedDateTime.parse("2025-12-31T00:00:00Z").toInstant.toEpochMilli

  private val mapper = new ObjectMapper()

  /** The schema of `index` as core attaches it (`SearchApi.resolveWithSchema`, #306): loaded from
    * the document `GET <index>` answers, so the setting travels the path it travels in production.
    */
  private def schemaOf(index: String, maxInnerResultWindow: Option[Int]): Schema = {
    val setting =
      maxInnerResultWindow.map(w => s""", "max_inner_result_window": "$w"""").getOrElse("")
    Index(
      index,
      s"""{"$index": {"aliases": {}, "mappings": {"properties": {"id": {"type": "keyword"}, """ +
      """"pk": {"type": "keyword"}, "pz": {"type": "keyword"}, "items": {"type": "nested", """ +
      """"properties": {"sku": {"type": "keyword"}}}}}, """ +
      s""""settings": {"index": {"number_of_shards": "1"$setting}}}}"""
    ).schema
  }

  private def parse(sql: String): SingleSearch =
    Parser(sql) match {
      case Right(s: SingleSearch) => s
      case other                  => fail(s"[$sql] did not parse as a SingleSearch: $other")
    }

  /** The request core sends: a window statement's window aggregation request (core's
    * `buildWindowAggregationRequest`: its window items, no GROUP BY, no ORDER BY, no LIMIT), else
    * the statement itself.
    */
  private def rendered(sql: String, schema: Option[Schema]): String = {
    val parsed = parse(sql)
    val resolved = schema.fold(parsed)(s => parsed.update(Some(s)))
    val sent: SingleSearch =
      if (resolved.windowRowQuery)
        resolved
          .copy(
            select = resolved.select.copy(fields = resolved.windowFields.map(_.update(resolved))),
            groupBy = None,
            orderBy = None,
            limit = None
          )
          .update()
      else resolved
    val request: ElasticSearchRequest = sent
    request.query
  }

  /** The `size` of every `top_hits` of the request core sends for `sql`, in ONE copy of the levels'
    * sub-aggregations. TF-2c (D1): the NULL group beside a level holds a copy of the level's
    * sub-aggregations, so every copy is asserted to ask for the same sizes.
    */
  private def topHitsSizes(sql: String, schema: Option[Schema] = None): Seq[Option[Int]] = {
    val body = mapper.readTree(rendered(sql, schema))
    val blocks =
      body.findValues("top_hits").asScala.toSeq.map(b => Option(b.get("size")).map(_.asInt()))
    def names(node: JsonNode): Seq[String] =
      Option(node.get("aggs")).toSeq.flatMap(
        _.fields().asScala.toSeq.flatMap(entry => entry.getKey +: names(entry.getValue))
      )
    val copies = 1 + names(body).count(NullGroup.isNullGroupName)
    if (blocks.isEmpty) blocks
    else {
      withClue(s"$copies copies of $blocks: ") {
        blocks.size % copies shouldBe 0
        blocks.grouped(blocks.size / copies).toSeq.distinct should have size 1
      }
      blocks.take(blocks.size / copies)
    }
  }

  /** The `size` of every `inner_hits` block of the request rendered for `sql`. */
  private def innerHitsSizes(sql: String, schema: Option[Schema]): Seq[Option[Int]] = {
    val blocks = mapper.readTree(rendered(sql, schema)).findValues("inner_hits")
    (0 until blocks.size()).map(i => Option(blocks.get(i).get("size")).map(_.asInt()))
  }

  private val unset: Option[Schema] = Some(schemaOf("tf2_w", None))

  "An ARRAY_AGG without an inline LIMIT" should "ask for 100 values: window (K3), global (X2), GROUP BY (Y1)" in {
    for (schema <- Seq(None, unset)) {
      topHitsSizes(
        "SELECT id, pk, ARRAY_AGG(id) OVER (PARTITION BY pk) AS l FROM tf2_w",
        schema
      ) shouldBe
      Seq(Some(100))
      topHitsSizes("SELECT ARRAY_AGG(id) AS l FROM tf2_w", schema) shouldBe Seq(Some(100))
      topHitsSizes("SELECT pk, ARRAY_AGG(id) AS l FROM tf2_w GROUP BY pk", schema) shouldBe
      Seq(Some(100))
      topHitsSizes("SELECT ARRAY_AGG(DISTINCT id) AS l FROM tf2_w", schema) shouldBe Seq(Some(100))
    }
  }

  it should "never take the statement's LIMIT (K2, X2w, Y2, K8, Y3)" in {
    topHitsSizes(
      "SELECT id, pz, ARRAY_AGG(pk) OVER (PARTITION BY pz) AS l FROM tf2_w " +
      "WHERE pz IS NOT NULL ORDER BY id LIMIT 2",
      unset
    ) shouldBe Seq(Some(100))
    topHitsSizes("SELECT ARRAY_AGG(id) AS l FROM tf2_w LIMIT 100", unset) shouldBe Seq(Some(100))
    topHitsSizes(
      "SELECT pk, ARRAY_AGG(id) AS l FROM tf2_w GROUP BY pk ORDER BY pk LIMIT 2",
      unset
    ) shouldBe Seq(Some(100))
    topHitsSizes(
      "SELECT id, pk, ARRAY_AGG(id) OVER (PARTITION BY pk) AS l FROM tf2_w LIMIT 150",
      unset
    ) shouldBe Seq(Some(100))
    topHitsSizes("SELECT pk, ARRAY_AGG(id) AS l FROM tf2_w GROUP BY pk LIMIT 150", unset) shouldBe
    Seq(Some(100))
  }

  it should "ask for the source's index.max_inner_result_window, lowered or raised (K10, A-8)" in {
    val sql = "SELECT id, pk, ARRAY_AGG(id) OVER (PARTITION BY pk) AS l FROM tf2_w"
    topHitsSizes(sql, Some(schemaOf("tf2_w", Some(50)))) shouldBe Seq(Some(50))
    topHitsSizes(sql, Some(schemaOf("tf2_w", Some(300)))) shouldBe Seq(Some(300))
    topHitsSizes(
      "SELECT ARRAY_AGG(id) AS l FROM tf2_w",
      Some(schemaOf("tf2_w", Some(300)))
    ) shouldBe
    Seq(Some(300))
  }

  it should "ask for the smallest setting of an index pattern's members (D2's merged entry)" in {
    val (pattern, _) = mergedSchema(
      "tf2_w*",
      Seq("tf2_wa" -> schemaOf("tf2_wa", Some(50)), "tf2_wb" -> schemaOf("tf2_wb", None))
    )
    pattern.settings shouldBe empty
    topHitsSizes(
      "SELECT id, pk, ARRAY_AGG(id) OVER (PARTITION BY pk) AS l FROM tf2_w*",
      Some(pattern)
    ) shouldBe Seq(Some(50))
  }

  "An ARRAY_AGG with an inline LIMIT n" should "ask for n (K2w, K3w, K4, K5)" in {
    topHitsSizes(
      "SELECT id, pz, ARRAY_AGG(pk) OVER (PARTITION BY pz LIMIT 100) AS l FROM tf2_w " +
      "WHERE pz IS NOT NULL ORDER BY id LIMIT 2",
      unset
    ) shouldBe Seq(Some(100))
    topHitsSizes(
      "SELECT id, pk, ARRAY_AGG(id) OVER (PARTITION BY pk ORDER BY id LIMIT 2) AS l FROM tf2_w",
      unset
    ) shouldBe Seq(Some(2))
    topHitsSizes(
      "SELECT id, pk, ARRAY_AGG(id) OVER (PARTITION BY pk ORDER BY id DESC LIMIT 2) AS l FROM tf2_w",
      Some(schemaOf("tf2_w", Some(50)))
    ) shouldBe Seq(Some(2))
    topHitsSizes(
      "SELECT id, pk, ARRAY_AGG(id) OVER (PARTITION BY pk LIMIT 200) AS l FROM tf2d_wr",
      Some(schemaOf("tf2d_wr", Some(300)))
    ) shouldBe Seq(Some(200))
  }

  "A ranking window and FIRST / LAST" should "keep their sizes" in {
    topHitsSizes(
      "SELECT id, RANK() OVER (PARTITION BY pk ORDER BY id DESC) AS r FROM tf2_w",
      unset
    ) shouldBe Seq(Some(100))
    topHitsSizes(
      "SELECT id, RANK() OVER (PARTITION BY pk ORDER BY id DESC LIMIT 3) AS r FROM tf2_w",
      unset
    ) shouldBe Seq(Some(3))
    // a non-positive ranking LIMIT falls back to the default, as before (A-10)
    topHitsSizes(
      "SELECT id, RANK() OVER (PARTITION BY pk ORDER BY id DESC LIMIT 0) AS r FROM tf2_w",
      unset
    ) shouldBe Seq(Some(100))
    // the ranking default does not follow the index's setting
    topHitsSizes(
      "SELECT id, RANK() OVER (PARTITION BY pk ORDER BY id DESC) AS r FROM tf2_w",
      Some(schemaOf("tf2_w", Some(300)))
    ) shouldBe Seq(Some(100))
    topHitsSizes(
      "SELECT id, FIRST_VALUE(id) OVER (PARTITION BY pk ORDER BY id) AS f, " +
      "LAST_VALUE(id) OVER (PARTITION BY pk ORDER BY id) AS l FROM tf2_w",
      unset
    ) shouldBe Seq(Some(1), Some(1))
  }

  "An UNNEST over an index pattern" should "ask for the smallest setting of its members (A-11)" in {
    val (pattern, _) = mergedSchema(
      "tf2_w*",
      Seq("tf2_wa" -> schemaOf("tf2_wa", Some(4)), "tf2_wb" -> schemaOf("tf2_wb", None))
    )
    innerHitsSizes(
      "SELECT t.id, item.sku FROM tf2_w* AS t JOIN UNNEST(t.items) AS item",
      Some(pattern)
    ) shouldBe Seq(Some(4))
  }
}
