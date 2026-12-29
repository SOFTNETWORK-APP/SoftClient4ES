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

import akka.actor.ActorSystem
import akka.stream.scaladsl.Sink
import app.softnetwork.elastic.client.result.{ElasticError, ElasticResult, ElasticSuccess}
import app.softnetwork.elastic.schema.Index
import app.softnetwork.elastic.sql.{query, PainlessContextType}
import app.softnetwork.elastic.sql.query.{Limit, SelectStatement, SingleSearch}
import app.softnetwork.elastic.sql.schema.Schema
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.slf4j.{Logger, LoggerFactory}

import java.util.concurrent.atomic.AtomicBoolean
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}

/** TF-1a (AC1, D1) -- `RowRoute`, the ONE decision of how a statement's rows are fetched, is the
  * composition `run` applied at v0.25.0: `SearchExecutor`'s door on the PARSED statement
  * (`limit.isDefined || fields.isEmpty` answers whole, else the stream pages), then
  * `searchResolvedAsync`'s arms on the RESOLVED one (paged when a row statement has no LIMIT or a
  * LIMIT above `max_result_window`, the window enrichment for a window row query, one search
  * otherwise). The oracle below is a test-local copy of that composition, never `RowRoute` itself;
  * each statement of population R is decided parsed AND resolved (through a client whose mapping is
  * seeded), with and without a `score`. Plus the dispatch cost (AC6) and where a translation
  * refusal surfaces on each route (R6). Network-free.
  */
class RowRouteSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll {

  implicit private val system: ActorSystem = ActorSystem("row-route-spec")

  override def afterAll(): Unit = {
    system.terminate()
    super.afterAll()
  }

  private val mapper = new ObjectMapper()

  private def schemaOf(index: String, properties: String): Schema =
    Index(
      index,
      s"""{"$index": {"aliases": {}, "mappings": {"_meta": {"columns": {}},
         | "properties": $properties}, "settings": {"index": {"number_of_shards": "1"}}}}""".stripMargin
    ).schema

  private val rr: Schema = schemaOf(
    "rr_t",
    """{"id": {"type": "keyword"}, "g": {"type": "keyword"}, "c": {"type": "keyword"},
      | "n": {"type": "integer"}, "a": {"type": "integer"}, "d": {"type": "date"},
      | "obj": {"properties": {"a": {"type": "integer"}, "b": {"type": "integer"}}},
      | "children": {"type": "nested", "properties": {"name": {"type": "keyword"},
      |   "q": {"type": "integer"}}}}""".stripMargin
  )

  private val rru: Schema =
    schemaOf("rr_u", """{"c": {"type": "keyword"}, "m": {"type": "integer"}}""")

  private val oneHit: JsonNode =
    mapper.readTree(
      """{"hits": {"total": {"value": 1, "relation": "eq"},
        | "hits": [{"_id": "1", "_source": {"id": "1", "c": "x", "g": "x", "n": 1}}]}}""".stripMargin
    )

  /** Seeded schemas, a known version, every search answered by one hit; its translation refuses
    * while `refuse` is set (R6).
    */
  private class RouteClient extends NopeClientApi {
    override protected def logger: Logger = LoggerFactory.getLogger(classOf[RowRouteSpec])

    val refuse = new AtomicBoolean(false)

    override private[client] def executeVersion(): ElasticResult[String] =
      ElasticResult.success("8.18.3")

    override private[client] def executeSingleSearch(
      elasticQuery: ElasticQuery
    ): ElasticResult[Option[JsonNode]] = ElasticResult.success(Some(oneHit))

    override private[client] def executeSingleSearchAsync(elasticQuery: ElasticQuery)(implicit
      ec: ExecutionContext
    ): Future[ElasticResult[Option[JsonNode]]] =
      Future.successful(ElasticResult.success(Some(oneHit)))

    override private[client] implicit def singleSearchToJsonQuery(
      sqlSearch: query.SingleSearch
    )(implicit
      timestamp: Long,
      contextType: PainlessContextType = PainlessContextType.Query
    ): String =
      if (refuse.get())
        throw ElasticError(
          message = s"translation refused: ${sqlSearch.sql}",
          statusCode = Some(400),
          operation = Some("search")
        )
      else "{\"query\": {\"match_all\": {}}}"
  }

  private def client(): RouteClient = {
    val c = new RouteClient
    c.updateSchema("rr_t", rr)
    c.updateSchema("rr_u", rru)
    c
  }

  private def parsed(sql: String): SingleSearch =
    SelectStatement(sql).statement match {
      case Some(single: SingleSearch) => single
      case other                      => fail(s"[$sql] expected a SingleSearch, got $other")
    }

  // ---- the v0.25.0 composition, copied (the oracle) ----------------------------------------

  /** `GatewayApi`'s SearchExecutor door at v0.25.0: answered whole (`QueryStructured`). */
  private def oldDoorAnswersWhole(single: SingleSearch): Boolean =
    single.limit.isDefined || single.fields.isEmpty

  /** `SearchApi.requiresScrollPaging` at v0.25.0. */
  private def oldRequiresScrollPaging(limit: Option[Limit]): Boolean =
    limit match {
      case None => true
      case Some(l) =>
        l.limit.toLong + l.offset.map(_.offset.toLong).getOrElse(0L) >
          SearchApi.DefaultMaxResultWindow
    }

  /** `searchResolvedAsync`'s arms at v0.25.0, on the resolved statement. */
  private def oldSearchArm(resolved: SingleSearch): RowRoute =
    if (resolved.returnsRows && oldRequiresScrollPaging(resolved.limit)) RowRoute.Paged
    else if (resolved.windowRowQuery) RowRoute.WindowSearch
    else RowRoute.OneSearch

  private def oldComposition(parsed: SingleSearch, resolved: SingleSearch): RowRoute =
    if (!oldDoorAnswersWhole(parsed)) RowRoute.Paged else oldSearchArm(resolved)

  // ---- population R (spec §4), each with its expected route where it is unambiguous ---------

  private val population: Seq[(String, Option[RowRoute])] = Seq(
    // plain, star, ORDER BY only, all-computed: every row, paged
    "SELECT id, n FROM rr_t"                              -> Some(RowRoute.Paged),
    "SELECT * FROM rr_t"                                  -> Some(RowRoute.Paged),
    "SELECT id FROM rr_t ORDER BY n DESC"                 -> Some(RowRoute.Paged),
    "SELECT UPPER(id) AS u, n + 1 AS m FROM rr_t"         -> Some(RowRoute.Paged),
    "SELECT UPPER(id) AS u, n + 1 AS m FROM rr_t LIMIT 3" -> Some(RowRoute.OneSearch),
    "SELECT id, obj.a FROM rr_t"                          -> Some(RowRoute.Paged),
    // GROUP BY, global aggregate, HAVING
    "SELECT g, COUNT(*) AS c FROM rr_t GROUP BY g" -> Some(RowRoute.OneSearch),
    "SELECT g, COUNT(*) AS cnt FROM rr_t GROUP BY g HAVING COUNT(*) > 1 ORDER BY cnt DESC LIMIT 5" ->
    Some(RowRoute.OneSearch),
    "SELECT COUNT(*) AS cnt, MAX(n) AS m FROM rr_t"        -> Some(RowRoute.OneSearch),
    "SELECT COUNT(*) AS cnt FROM rr_t HAVING COUNT(*) > 0" -> Some(RowRoute.OneSearch),
    "SELECT DISTINCT g FROM rr_t"                          -> None,
    // LIMIT within and above `max_result_window`
    "SELECT id FROM rr_t LIMIT 2"                 -> Some(RowRoute.OneSearch),
    "SELECT id FROM rr_t ORDER BY id LIMIT 2"     -> Some(RowRoute.OneSearch),
    "SELECT id FROM rr_t LIMIT 2 OFFSET 3"        -> Some(RowRoute.OneSearch),
    "SELECT id FROM rr_t LIMIT 10000"             -> Some(RowRoute.OneSearch),
    "SELECT id FROM rr_t LIMIT 10001"             -> Some(RowRoute.Paged),
    "SELECT id FROM rr_t LIMIT 9999 OFFSET 2"     -> Some(RowRoute.Paged),
    "SELECT id FROM rr_t LIMIT 9998 OFFSET 2"     -> Some(RowRoute.OneSearch),
    "SELECT UPPER(id) AS u FROM rr_t LIMIT 10001" -> Some(RowRoute.Paged),
    // windows: without a LIMIT, with one, over aggregate-only fields, with a GROUP BY
    "SELECT id, n, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn FROM rr_t" ->
    Some(RowRoute.Paged),
    "SELECT id, n, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn FROM rr_t LIMIT 3" ->
    Some(RowRoute.WindowSearch),
    "SELECT id, SUM(n) OVER (PARTITION BY g) AS sg FROM rr_t LIMIT 10001"   -> Some(RowRoute.Paged),
    "SELECT LOWER(id) AS rid, SUM(n) OVER (PARTITION BY g) AS sg FROM rr_t" -> Some(RowRoute.Paged),
    "SELECT LOWER(id) AS rid, SUM(n) OVER (PARTITION BY g) AS sg FROM rr_t LIMIT 3" ->
    Some(RowRoute.WindowSearch),
    "SELECT COUNT(*) OVER (PARTITION BY g) AS cg FROM rr_t" -> None,
    "SELECT g, MAX(d) AS m, DATEDIFF(MAX(d) OVER (), '2024-01-01') AS x FROM rr_t GROUP BY g" ->
    None,
    // a whole-result window beside a column: a window row statement like any other
    "SELECT id, COUNT(*) OVER () AS c FROM rr_t"       -> Some(RowRoute.Paged),
    "SELECT id, MAX(n) OVER () AS m FROM rr_t LIMIT 3" -> Some(RowRoute.WindowSearch),
    // UNNEST, with and without an element WHERE
    "SELECT t.id, ch.name FROM rr_t AS t JOIN UNNEST(t.children) AS ch"                -> None,
    "SELECT t.id, ch.name FROM rr_t AS t JOIN UNNEST(t.children) AS ch WHERE ch.q > 1" -> None,
    "SELECT t.id, ch.name FROM rr_t AS t JOIN UNNEST(t.children) AS ch LIMIT 5"        -> None,
    // a WHERE subquery, resolved
    "SELECT id FROM rr_t WHERE g IN (SELECT c FROM rr_u)"         -> Some(RowRoute.Paged),
    "SELECT id FROM rr_t WHERE g IN (SELECT c FROM rr_u) LIMIT 5" -> Some(RowRoute.OneSearch)
  )

  private lazy val decidedPopulation
    : Seq[(String, SingleSearch, SingleSearch, Option[RowRoute])] = {
    val c = client()
    population.flatMap { case (sql, expected) =>
      val p = parsed(sql)
      Seq(p, p.copy(score = Some(1.0))).map { statement =>
        c.resolveWithSchema(statement) match {
          case ElasticSuccess(resolved) => (sql, statement, resolved, expected)
          case other                    => fail(s"[$sql] does not resolve: $other")
        }
      }
    }
  }

  "RowRoute" should "decide every statement of population R as the v0.25.0 composition (AC1)" in {
    population.size should be >= 30
    val mismatches = decidedPopulation.collect {
      case (sql, p, r, _) if RowRoute.of(p, r) != oldComposition(p, r) =>
        s"$sql (score=${p.score}): ${RowRoute.of(p, r)} vs ${oldComposition(p, r)}"
    }
    mismatches shouldBe empty
    decidedPopulation.foreach { case (sql, p, r, expected) =>
      withClue(s"[$sql] score=${p.score} ") {
        expected.foreach(route => RowRoute.of(p, r) shouldBe route)
      }
    }
    // the population is not degenerate: every route occurs
    decidedPopulation.map { case (_, p, r, _) => RowRoute.of(p, r) }.distinct.toSet shouldBe
    Set(RowRoute.OneSearch, RowRoute.WindowSearch, RowRoute.Paged)
  }

  it should "keep SearchExecutor's door (streams) and the paging test as they were" in {
    decidedPopulation.foreach { case (sql, p, r, _) =>
      withClue(s"[$sql] score=${p.score} ") {
        RowRoute.streams(p) shouldBe !oldDoorAnswersWhole(p)
        RowRoute.streams(r) shouldBe !oldDoorAnswersWhole(r)
        RowRoute.requiresScrollPaging(p.limit) shouldBe oldRequiresScrollPaging(p.limit)
        RowRoute.ofSearch(r) shouldBe oldSearchArm(r)
      }
    }
    // both answers of the door occur
    decidedPopulation.map { case (_, p, _, _) => RowRoute.streams(p) }.distinct.toSet shouldBe
    Set(true, false)
    Seq(None, Some(Limit(10000, None)), Some(Limit(10001, None)), Some(Limit(0, None))).foreach {
      limit =>
        RowRoute.requiresScrollPaging(limit) shouldBe oldRequiresScrollPaging(limit)
    }
  }

  it should "never reach a route for a plain aggregate beside a column, nor a row-varying window sort" in {
    // the two shapes population R used to route as paged queries: refused by the parser now
    Seq("SELECT a, MAX(a) AS m FROM rr_t", "SELECT c FROM rr_t ORDER BY COUNT(*)").foreach { sql =>
      withClue(s"[$sql] ") {
        val select = SelectStatement(sql)
        select.statement shouldBe None
        select.parseError.getOrElse("") should include("cannot be selected beside the aggregate")
      }
    }
    // a window whose value varies by row, written only in ORDER BY: refused before any request
    val sorted = parsed("SELECT c FROM rr_t ORDER BY SUM(n) OVER (PARTITION BY g)")
    client().resolveWithSchema(sorted) match {
      case ElasticSuccess(resolved) => fail(s"expected a refusal, got ${resolved.sql}")
      case failure =>
        failure.error.map(_.statusCode) shouldBe Some(Some(400))
        failure.error.map(_.message).getOrElse("") should include("cannot be a sort key")
    }
  }

  it should "dispatch in at most 50 µs per statement (AC6, 10k warm calls, median)" in {
    val pairs = decidedPopulation.map { case (_, p, r, _) => (p, r) }.toArray
    // cold: the first decision over freshly parsed statements (lazy `fields` / `returnsRows`)
    val cold = population.map { case (sql, _) =>
      val p = parsed(sql)
      val t0 = System.nanoTime()
      RowRoute.of(p, p)
      System.nanoTime() - t0
    }.sorted
    var sink = 0
    var i = 0
    while (i < 10000) {
      val (p, r) = pairs(i % pairs.length)
      if (RowRoute.of(p, r) == RowRoute.Paged) sink += 1
      i += 1
    }
    val timed = new Array[Long](10000)
    i = 0
    while (i < 10000) {
      val (p, r) = pairs(i % pairs.length)
      val t0 = System.nanoTime()
      if (RowRoute.of(p, r) == RowRoute.Paged) sink += 1
      timed(i) = System.nanoTime() - t0
      i += 1
    }
    java.util.Arrays.sort(timed)
    val median = timed(timed.length / 2)
    info(
      s"COST.dispatch warm median ${median} ns, p99 ${timed(timed.length * 99 / 100)} ns; " +
      s"cold median ${cold(cold.length / 2)} ns over ${cold.size} statements (sink $sink)"
    )
    median should be <= 50000L
  }

  // ---- R6: where a translation refusal surfaces -----------------------------------------------

  it should "throw a OneSearch translation refusal when the stream is built (R6)" in {
    implicit val context: ConversionContext = NativeContext
    val c = client()
    c.refuse.set(true)
    val refused = intercept[ElasticError] {
      c.scroll(SelectStatement("SELECT g, COUNT(*) AS cnt FROM rr_t GROUP BY g"))
    }
    refused.statusCode shouldBe Some(400)
    refused.message should include("translation refused")
  }

  it should "fail a WindowSearch stream on a translation refusal when it runs (R6)" in {
    implicit val context: ConversionContext = NativeContext
    val c = client()
    c.refuse.set(true)
    val source = c.scroll(
      SelectStatement(
        "SELECT id, n, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn FROM rr_t LIMIT 3"
      )
    )
    val failure = Await.result(source.runWith(Sink.seq).failed, 30.seconds)
    failure should not be null
  }

  it should "answer a OneSearch stream with the rows of the ONE search, once (R6 control)" in {
    implicit val context: ConversionContext = NativeContext
    val c = client()
    val rows = Await.result(
      c.scroll(SelectStatement("SELECT id FROM rr_t ORDER BY id LIMIT 2")).runWith(Sink.seq),
      30.seconds
    )
    rows.map(_._1("id")) shouldBe Seq("1")
    rows.map(_._2.totalBatches).distinct shouldBe Seq(1L)
  }
}
