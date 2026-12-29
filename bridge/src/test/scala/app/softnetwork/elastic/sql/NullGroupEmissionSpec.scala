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

import app.softnetwork.elastic.sql.bridge._
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query._
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.ZonedDateTime
import scala.jdk.CollectionConverters._

/** TF-2c (D1, D2, D3) -- where the NULL group of a GROUP BY level is emitted, and what it holds.
  *
  *   - ONE root level that keeps it: a keyed `filters` aggregation `NullGroup.siblingOf(level)`
  *     beside the level, its one bucket `null` holding the documents WHERE's `<key> IS NULL` holds
  *     (`must_not exists` on the level's field, or the level's key script compared with null), and
  *     the level's own sub-aggregations;
  *   - several root levels: main's tree untouched, plus ONE root guard `NullGroup.guardOf(first)`
  *     of the documents with a NULL key at any kept level, holding a copy of the chain with a NULL
  *     group beside each kept level in each parent bucket;
  *   - a nested level: its NULL group beside it inside `nested`;
  *   - nothing for a level the statement drops it at (`SingleSearch.nullGroupOf`), nor for a key
  *     that cannot be NULL. Never a `missing` value on a level, which would merge NULL with "" or
  *     0.
  *
  * Structural, through Jackson: these body shapes were RUN on Elasticsearch 8.18.3 and 6.8.23. Same
  * cases as the hand-maintained es6 bridge's copy.
  */
class NullGroupEmissionSpec extends AnyFlatSpec with Matchers {

  implicit def timestamp: Long = ZonedDateTime.parse("2025-12-31T00:00:00Z").toInstant.toEpochMilli

  private val mapper = new ObjectMapper()

  private def parse(sql: String): SingleSearch =
    Parser(sql) match {
      case Right(s: SingleSearch) => s
      case other                  => fail(s"[$sql] did not parse as a SingleSearch: $other")
    }

  /** The request core sends for `sql`: a window statement's window aggregation request (its window
    * items, no GROUP BY, no ORDER BY, no LIMIT), else the statement itself.
    */
  private def sent(sql: String): SingleSearch = {
    val parsed = parse(sql)
    if (parsed.windowRowQuery)
      parsed
        .copy(
          select = parsed.select.copy(fields = parsed.windowFields.map(_.update(parsed))),
          groupBy = None,
          orderBy = None,
          limit = None
        )
        .update()
    else parsed
  }

  private def body(request: SingleSearch): JsonNode = {
    val elastic: ElasticSearchRequest = request
    mapper.readTree(elastic.query)
  }

  /** The sub-aggregations of an aggregation (or of the body). */
  private def subs(node: JsonNode): JsonNode =
    if (node.has("aggs")) node.get("aggs") else node.path("aggregations")

  private def names(aggs: JsonNode): Seq[String] = aggs.fieldNames().asScala.toSeq

  /** Every aggregation name of `node`, at any depth. */
  private def allNames(node: JsonNode): Seq[String] = {
    val here = names(subs(node))
    here ++ here.flatMap(n => allNames(subs(node).get(n)))
  }

  /** The one query of a NULL group or a guard: its keyed `filters` bucket `null`. */
  private def nullFilter(agg: JsonNode): JsonNode = {
    val filters = agg.path("filters").path("filters")
    names(filters) shouldBe Seq("null")
    filters.get("null")
  }

  private def mustNotExists(query: JsonNode): String = {
    val mustNot = query.path("bool").path("must_not")
    val clauses = if (mustNot.isArray) mustNot.elements().asScala.toSeq else Seq(mustNot)
    clauses should have size 1
    clauses.head.path("exists").path("field").asText()
  }

  private def scriptSource(node: JsonNode): String = {
    val source = node.findValue("source")
    source should not be null
    source.asText()
  }

  private def noMissing(node: JsonNode): Unit =
    node.findValues("terms").asScala.foreach(_.has("missing") shouldBe false)

  // ------------------------------------------------------------------------- ONE root level (D1)

  "ONE field level that keeps its NULL group" should "get a filters sibling of the documents with no value, holding its sub-aggregations" in {
    val request = sent("SELECT status, COUNT(*) AS c, SUM(n) AS s FROM t GROUP BY status")
    val level = request.buckets.head.name
    request.nullGroupOf(request.buckets.head) shouldBe NullGroup.Keep
    val root = subs(body(request))
    names(root) should contain allOf (level, NullGroup.siblingOf(level))
    names(root).filter(NullGroup.isNullGroupName) shouldBe Seq(NullGroup.siblingOf(level))
    val sibling = root.get(NullGroup.siblingOf(level))
    mustNotExists(nullFilter(sibling)) shouldBe "status"
    subs(sibling) shouldBe subs(root.get(level))
    noMissing(body(request))
  }

  "ONE scripted level that keeps its NULL group" should "test the level's own key script for null" in {
    val request = sent("SELECT UPPER(status) AS k, COUNT(*) AS c FROM t GROUP BY UPPER(status)")
    val level = request.buckets.head.name
    val root = subs(body(request))
    val keySource = scriptSource(root.get(level).path("terms"))
    val nullQuery = nullFilter(root.get(NullGroup.siblingOf(level)))
    val nullSource = scriptSource(nullQuery)
    nullSource should endWith(")) == null")
    // the same prologue and the same expression as the level's key (#292): only the comparison
    // added, the expression read as `def` (a primitive is never compared with null)
    (0 to keySource.length).exists { i =>
      keySource.take(i) + "((def) (" + keySource.drop(i) + ")) == null" == nullSource
    } shouldBe true
    Option(nullQuery.findValue("params")) shouldBe
    Option(root.get(level).path("terms").findValue("params"))
    subs(root.get(NullGroup.siblingOf(level))) shouldBe subs(root.get(level))
  }

  "ONE DATE_TRUNC level" should "get its NULL group beside its date_histogram, on the field it reads" in {
    val request =
      sent("SELECT DATE_TRUNC(d, MONTH) AS k, COUNT(*) AS c FROM t GROUP BY DATE_TRUNC(d, MONTH)")
    val level = request.buckets.head.name
    val root = subs(body(request))
    root.get(level).has("date_histogram") shouldBe true
    mustNotExists(nullFilter(root.get(NullGroup.siblingOf(level)))) shouldBe "d"
  }

  // ------------------------------------------------------------------- several root levels (D1)

  "Two root levels that keep their NULL groups" should "leave main's tree as it is and add ONE guard holding the chain with its NULL groups" in {
    val request = sent("SELECT country, city, COUNT(*) AS c FROM t GROUP BY country, city")
    val (first, second) = (request.buckets.head.name, request.buckets(1).name)
    val root = subs(body(request))
    names(root).filter(NullGroup.isNullGroupName) shouldBe Seq(NullGroup.guardOf(first))
    // main's tree: no NULL group anywhere in it
    allNames(root.get(first)).filter(NullGroup.isNullGroupName) shouldBe empty
    // the guard: the documents with a NULL key at either level
    val guard = root.get(NullGroup.guardOf(first))
    val any = nullFilter(guard).path("bool")
    any.path("minimum_should_match").asText() shouldBe "1"
    any.path("should").elements().asScala.toSeq.map(mustNotExists) should contain theSameElementsAs
    Seq("country", "city")
    // the chain, a NULL group beside each level in each parent bucket
    val copy = subs(guard)
    names(copy) should contain theSameElementsAs Seq(first, NullGroup.siblingOf(first))
    Seq(copy.get(first), copy.get(NullGroup.siblingOf(first))).foreach { parent =>
      names(subs(parent)) should contain allOf (second, NullGroup.siblingOf(second))
      mustNotExists(nullFilter(subs(parent).get(NullGroup.siblingOf(second)))) shouldBe "city"
    }
    // each level of the copy as main sends it
    copy.get(first).get("terms") shouldBe root.get(first).get("terms")
    subs(copy.get(first)).get(second).get("terms") shouldBe
    subs(root.get(first)).get(second).get("terms")
    noMissing(body(request))
  }

  "Two root levels, the second scripted" should "put the key script's null test in the guard" in {
    val request =
      sent("SELECT country, UPPER(city) AS k, COUNT(*) AS c FROM t GROUP BY country, UPPER(city)")
    val first = request.buckets.head.name
    val guard = subs(body(request)).get(NullGroup.guardOf(first))
    val should = nullFilter(guard).path("bool").path("should").elements().asScala.toSeq
    should should have size 2
    should.count(_.has("script")) shouldBe 1
    scriptSource(should.find(_.has("script")).get) should endWith(")) == null")
  }

  "Two root levels, one dropped by WHERE" should "guard and group only the level that keeps its NULL group" in {
    val request = sent(
      "SELECT country, city, COUNT(*) AS c FROM t WHERE city IS NOT NULL GROUP BY country, city"
    )
    val (first, second) = (request.buckets.head.name, request.buckets(1).name)
    request.nullGroupOf(request.buckets(1)) shouldBe NullGroup.Drop
    val guard = subs(body(request)).get(NullGroup.guardOf(first))
    val should = nullFilter(guard).path("bool").path("should").elements().asScala.toSeq
    should.map(mustNotExists) shouldBe Seq("country")
    allNames(guard) should contain(NullGroup.siblingOf(first))
    allNames(guard) should not contain NullGroup.siblingOf(second)
  }

  // ---------------------------------------------------------------------- nothing to emit (D2, D6)

  "A level whose NULL group is dropped, or whose key cannot be NULL" should "be emitted as main emits it" in {
    Seq(
      "SELECT status, COUNT(*) AS c FROM t WHERE status IS NOT NULL GROUP BY status",
      "SELECT status, COUNT(*) AS c FROM t WHERE status = 'a' GROUP BY status",
      "SELECT status, COUNT(*) AS c FROM t GROUP BY status HAVING status <> 'a'",
      "SELECT COALESCE(status, 'none') AS k, COUNT(*) AS c FROM t GROUP BY COALESCE(status, 'none')",
      "SELECT ISNULL(status) AS k, COUNT(*) AS c FROM t GROUP BY ISNULL(status)"
    ).foreach { sql =>
      withClue(sql) {
        val tree = body(sent(sql))
        allNames(tree).filter(NullGroup.isNullGroupName) shouldBe empty
        noMissing(tree)
      }
    }
  }

  // -------------------------------------------------------------------------- nested level (D1)

  "A nested level that keeps its NULL group" should "get it beside the level, inside nested" in {
    // a metric over the element: a COUNT(*)-only GROUP BY over an UNNEST key sends no nested
    // level (pre-existing, recorded)
    val request = sent(
      "SELECT i.qty AS q, MIN(i.qty) AS m FROM orders o JOIN UNNEST(o.items) AS i GROUP BY i.qty"
    )
    val level = request.buckets.head
    request.nullGroupOf(level) shouldBe NullGroup.Keep
    val root = subs(body(request))
    names(root).filter(NullGroup.isNullGroupName) shouldBe empty
    val nested = names(root).map(root.get).filter(_.has("nested"))
    nested should have size 1
    val inside = subs(nested.head)
    names(inside) should contain allOf (level.name, NullGroup.siblingOf(level.name))
    mustNotExists(nullFilter(inside.get(NullGroup.siblingOf(level.name)))) shouldBe
    level.identifier.path
  }

  // ---------------------------------------------------------------------------- windows (D6)

  "A window partition" should "get its NULL group as a GROUP BY level does" in {
    val request = sent("SELECT id, pz, SUM(n) OVER (PARTITION BY pz) AS w FROM t")
    request.buckets should not be empty
    val level = request.buckets.head.name
    request.nullGroupOf(request.buckets.head) shouldBe NullGroup.Keep
    val root = subs(body(request))
    names(root) should contain allOf (level, NullGroup.siblingOf(level))
    mustNotExists(nullFilter(root.get(NullGroup.siblingOf(level)))) shouldBe "pz"
    subs(root.get(NullGroup.siblingOf(level))) shouldBe subs(root.get(level))
  }
}
