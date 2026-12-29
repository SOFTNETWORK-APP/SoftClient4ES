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

import akka.NotUsed
import akka.actor.ActorSystem
import akka.stream.scaladsl.{Sink, Source}
import app.softnetwork.elastic.client.result.{
  ElasticError,
  ElasticFailure,
  ElasticResult,
  ElasticSuccess
}
import app.softnetwork.elastic.client.scroll.{ScrollConfig, ScrollMetrics}
import app.softnetwork.elastic.schema.Index
import app.softnetwork.elastic.sql.{query, PainlessContextType}
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.{SQLAggregation, SingleSearch}
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.slf4j.{Logger, LoggerFactory}

import java.time.{ZoneOffset, ZonedDateTime}
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import scala.collection.immutable.ListMap
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._
import scala.util.{Failure, Success}

/** TF-2b (D8, A-11) -- the mixed hits + aggregations response (`jsonToRows` Case 4) and the sort
  * key that would ask for one.
  *
  *   - An aggregate written `OVER ()` is a window: its value is read once, on the window join's
  *     GLOBAL path, typed by the statement's schema -- never merged onto the hits by Case 4.
  *   - Under a statement context (`SchemaColumns`), a response carrying both hits and aggregations
  *     is an internal error with status 500, and the search route keeps that status (`parsedRows`)
  *     instead of `ElasticResult.fromTry`'s generic failure; the paged route fails its stream on
  *     such a page before any row. A raw DSL caller keeps the merge.
  *   - A window whose value varies by row as a sort key -- written only in ORDER BY, or selected
  *     and written again or named by its position -- is refused with a named 400 before any request
  *     is sent.
  *
  * Network-free.
  */
class CaseFourSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll {

  implicit val system: ActorSystem = ActorSystem("case-four-spec")

  override def afterAll(): Unit = {
    Await.result(system.terminate(), 10.seconds)
    super.afterAll()
  }

  private val esVersion = "8.18.3"

  private val mapper = new ObjectMapper()

  private val schema =
    Index(
      "cf_t",
      """{"cf_t": {"aliases": {}, "mappings": {"_meta": {"columns": {}},
        | "properties": {"id": {"type": "keyword"}, "k": {"type": "keyword"},
        |   "n": {"type": "integer"}, "pt": {"type": "date"}}},
        | "settings": {"index": {"number_of_shards": "1"}}}}""".stripMargin
    ).schema

  private def statement(sql: String): SingleSearch = Parser(sql) match {
    case Right(s: SingleSearch) => s.update(Some(schema))
    case other                  => fail(s"[$sql] expected a SingleSearch, got $other")
  }

  private def utc(y: Int, mo: Int, d: Int): ZonedDateTime =
    ZonedDateTime.of(y, mo, d, 0, 0, 0, 0, ZoneOffset.UTC)

  private def clientAggregations(single: SingleSearch): ListMap[String, ClientAggregation] =
    ListMap(single.sqlAggregations.toSeq.map { case (k, v) =>
      k -> sqlAggregationToClientAggregation(v)
    }: _*)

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

  private val mixed: String =
    """{"hits": {"total": {"value": 1, "relation": "eq"},
      |   "hits": [{"_id": "1", "_source": {"id": "1", "k": "a", "n": 3}}]},
      | "aggregations": {"c": {"value": 1.0}}}""".stripMargin

  /** Seeded schema, a known version, every search answered by [[mixed]]; counts the searches. */
  private class MixedClient extends NopeClientApi {
    override protected def logger: Logger = LoggerFactory.getLogger(classOf[CaseFourSpec])

    val searches = new AtomicInteger(0)

    override private[client] def executeVersion(): ElasticResult[String] =
      ElasticResult.success(esVersion)

    override private[client] def executeSingleSearch(
      elasticQuery: ElasticQuery
    ): ElasticResult[Option[JsonNode]] = {
      searches.incrementAndGet()
      ElasticResult.success(Some(mapper.readTree(mixed)))
    }

    override private[client] def executeSingleSearchAsync(elasticQuery: ElasticQuery)(implicit
      ec: ExecutionContext
    ): Future[ElasticResult[Option[JsonNode]]] = {
      searches.incrementAndGet()
      Future.successful(ElasticResult.success(Some(mapper.readTree(mixed))))
    }

    override private[client] implicit def singleSearchToJsonQuery(
      sqlSearch: query.SingleSearch
    )(implicit
      timestamp: Long,
      contextType: PainlessContextType = PainlessContextType.Query
    ): String = "{\"query\": {\"match_all\": {}}}"
  }

  private def client(): MixedClient = {
    val c = new MixedClient
    c.updateSchema("cf_t", schema)
    c
  }

  private def parsed(sql: String): SingleSearch = Parser(sql) match {
    case Right(s: SingleSearch) => s
    case other                  => fail(s"[$sql] expected a SingleSearch, got $other")
  }

  behavior of "a mixed hits + aggregations response (D8)"

  it should "fail with the named internal error under a statement context, and keep a raw caller's merge" in {
    val single = statement("SELECT COUNT(*) AS c FROM cf_t")
    val ctx = SchemaColumns.of(single, NativeContext, Some(esVersion))
    ctx shouldBe a[SchemaColumns]
    def read(context: ConversionContext) =
      ElasticConversion.parseResponse(
        mixed,
        single.fieldAliases,
        clientAggregations(single),
        single.select.fieldsWithComputedAliases.map(_.outputName)
      )(context)
    read(ctx).failed.get match {
      case e: ElasticError =>
        e.message shouldBe ElasticConversion.MixedRowsMessage
        e.statusCode shouldBe Some(500)
      case other => fail(s"expected the named internal error, got $other")
    }
    // a raw DSL caller keeps Case 4: the hit's row, answered
    read(NativeContext).get should have size 1
    // the message names no work item and no internal class
    ElasticConversion.MixedRowsMessage should not include "TF-"
    ElasticConversion.MixedRowsMessage should not include "Case 4"
  }

  it should "reach the search caller with its status 500, not fromTry's generic failure" in {
    val c = client()
    implicit val context: ConversionContext = NativeContext
    c.search(parsed("SELECT COUNT(*) AS c FROM cf_t")) match {
      case ElasticFailure(error) =>
        error.statusCode shouldBe Some(500)
        error.message shouldBe ElasticConversion.MixedRowsMessage
      case other => fail(s"expected the named internal error, got $other")
    }
    c.searches.get() shouldBe 1
  }

  behavior of "an OVER () aggregate's value (D2, D8)"

  it should "be read once on the window join's global path, typed, never on every hit by Case 4" in {
    val request = statement("SELECT id, COUNT(*) OVER () AS c, MAX(pt) OVER () AS m FROM cf_t")
    request.windowRowQuery shouldBe true
    request.fields shouldBe empty
    val aggRequest = aggregationRequest(request)
    val join = WindowJoin.of(request, aggRequest, "{}", NativeContext, Some(esVersion))
    def global(m: String): ListMap[String, Any] =
      ElasticConversion
        .parseAggregationRoots(
          mapper.readTree(
            s"""{"hits": {"total": {"value": 1, "relation": "eq"}, "hits": []},
               | "aggregations": {"c": {"value": 1.0}, "m": $m}}""".stripMargin
          ),
          aggRequest.fieldAliases,
          clientAggregations(aggRequest)
        )(join.aggregationContext)
        ._2
    val typed =
      global("""{"value": 1.7066592E12, "value_as_string": "2024-01-31T00:00:00.000Z"}""")
    typed("c") shouldBe java.lang.Long.valueOf(1L)
    typed("m") shouldBe utc(2024, 1, 31)
    // Elasticsearch 8's 0.0 for a MAX over no value must not become the epoch
    global("""{"value": 0.0}""").get("m") should not be Some(utc(1970, 1, 1))
  }

  behavior of "a window varying by row as a sort key (A-11)"

  it should "be refused with a named 400 before any request, selected or not" in {
    implicit val context: ConversionContext = NativeContext
    Seq(
      // written only in ORDER BY (OB4)
      "SELECT id FROM cf_t ORDER BY SUM(n) OVER (PARTITION BY k)",
      "SELECT id FROM cf_t ORDER BY SUM(n) OVER (PARTITION BY k) LIMIT 5",
      "SELECT id, n FROM cf_t ORDER BY COUNT(*) OVER (PARTITION BY k) DESC, id LIMIT 5",
      // selected too, the window written again or named by its position: its value is joined onto
      // the rows after Elasticsearch sorted them, so the sort cannot read it either (it reached
      // the mixed-response internal error before)
      "SELECT id, SUM(n) OVER (PARTITION BY k) AS s FROM cf_t ORDER BY SUM(n) OVER (PARTITION BY k)",
      "SELECT id, SUM(n) OVER (PARTITION BY k) AS s FROM cf_t ORDER BY 2",
      "SELECT id, SUM(n) OVER (PARTITION BY k) AS s FROM cf_t ORDER BY 2 DESC, id LIMIT 5"
    ).foreach { sql =>
      withClue(s"[$sql] ") {
        val c = client()
        c.search(parsed(sql)) match {
          case ElasticFailure(error) =>
            error.statusCode shouldBe Some(400)
            error.message should include("cannot be a sort key")
            error.message should include("ORDER BY")
            error.message should include("OVER (PARTITION BY k)")
          case other => fail(s"expected a refusal, got $other")
        }
        c.searches.get() shouldBe 0
      }
    }
  }

  it should "keep a sort on a selected window's alias, and a GROUP BY statement's sorts" in {
    Seq(
      // no window in the key: Elasticsearch refuses a sort on a field it does not hold (OB1)
      "SELECT id, SUM(n) OVER (PARTITION BY k) AS s FROM cf_t ORDER BY s",
      "SELECT k, SUM(n) AS s FROM cf_t GROUP BY k ORDER BY s",
      "SELECT k, SUM(n) AS s FROM cf_t GROUP BY k ORDER BY 2"
    ).foreach { sql =>
      withClue(s"[$sql] ")(parsed(sql).rowVaryingWindowSort shouldBe None)
    }
    client().resolveWithSchema(parsed("SELECT id FROM cf_t ORDER BY id")) shouldBe a[
      ElasticSuccess[_]
    ]
  }

  behavior of "a mixed hits + aggregations page on the paged route (D8)"

  it should "fail the stream with the named internal error before any row" in {
    val c = new PagedMixedClient
    c.updateSchema("cf_t", schema)
    implicit val context: ConversionContext = NativeContext
    val served = new AtomicInteger(0)
    val failure = Await.result(
      c.scroll(parsed("SELECT id, n FROM cf_t"))
        .runWith(Sink.foreach[(ListMap[String, Any], ScrollMetrics)] { _ =>
          served.incrementAndGet()
          ()
        })
        .failed,
      30.seconds
    )
    failure.getMessage should include(ElasticConversion.MixedRowsMessage)
    served.get() shouldBe 0
    // the route the aggregations force (classic scroll), under the statement's own context
    c.pages.get() shouldBe 1
    c.hitsOnlyPages.get() shouldBe 0
    c.pageContext.get() shouldBe a[SchemaColumns]
  }

  /** [[MixedClient]] whose request body carries an aggregation, so the paged route pages it by
    * classic scroll (`determineScrollStrategy`); its one page is [[mixed]], read as both clients'
    * `extractAllResults` read a scroll page (`JavaClientApi`, `RestHighLevelClientApi`): the page
    * parsed under the context the route hands over, a parse failure failing the page.
    */
  private class PagedMixedClient extends MixedClient {
    val pages = new AtomicInteger(0)
    val hitsOnlyPages = new AtomicInteger(0)
    val pageContext = new AtomicReference[ConversionContext](null)

    override private[client] implicit def singleSearchToJsonQuery(
      sqlSearch: query.SingleSearch
    )(implicit
      timestamp: Long,
      contextType: PainlessContextType = PainlessContextType.Query
    ): String =
      """{"query": {"match_all": {}}, "aggs": {"c": {"value_count": {"field": "_index"}}}}"""

    override private[client] def scrollClassic(
      elasticQuery: ElasticQuery,
      fieldAliases: ListMap[String, String],
      aggregations: ListMap[String, SQLAggregation],
      config: ScrollConfig
    )(implicit
      system: ActorSystem,
      context: ConversionContext
    ): Source[ListMap[String, Any], NotUsed] = {
      pages.incrementAndGet()
      pageContext.set(context)
      Source.single(mixed).mapConcat { page =>
        ElasticConversion.parseSingleSearchResponse(
          mapper.readTree(page),
          fieldAliases,
          ListMap(aggregations.toSeq.map { case (k, v) =>
            k -> sqlAggregationToClientAggregation(v)
          }: _*),
          retainDocumentId = config.retainDocumentId
        ) match {
          case Success(rows) => rows.toList
          case Failure(ex) =>
            throw new IllegalStateException(s"Failed to parse scroll page: ${ex.getMessage}", ex)
        }
      }
    }

    override private[client] def searchAfter(
      elasticQuery: ElasticQuery,
      fieldAliases: ListMap[String, String],
      config: ScrollConfig,
      hasSorts: Boolean
    )(implicit
      system: ActorSystem,
      context: ConversionContext
    ): Source[ListMap[String, Any], NotUsed] = {
      hitsOnlyPages.incrementAndGet()
      Source.empty
    }

    override private[client] def pitSearchAfter(
      elasticQuery: ElasticQuery,
      fieldAliases: ListMap[String, String],
      config: ScrollConfig,
      hasSorts: Boolean
    )(implicit
      system: ActorSystem,
      context: ConversionContext
    ): Source[ListMap[String, Any], NotUsed] = {
      hitsOnlyPages.incrementAndGet()
      Source.empty
    }
  }
}
