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

package app.softnetwork.elastic.client.extensions

import akka.NotUsed
import akka.actor.ActorSystem
import akka.stream.scaladsl.Source
import app.softnetwork.elastic.client._
import app.softnetwork.elastic.client.result._
import app.softnetwork.elastic.client.scroll.{ScrollConfig, ScrollMetrics}
import app.softnetwork.elastic.licensing._
import app.softnetwork.elastic.licensing.metrics.MetricsApi
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.{
  DqlStatement,
  Limit,
  SearchStatement,
  SelectStatement,
  SingleSearch
}
import com.typesafe.config.ConfigFactory
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.slf4j.{Logger, LoggerFactory}

import java.util.concurrent.atomic.AtomicReference
import scala.collection.immutable.ListMap
import scala.concurrent.Await
import scala.concurrent.duration._

/** Unit tests for [[CoreDqlExtension]] — the Community-baseline single-index result cap (Story
  * P0.5). No Docker / no Elasticsearch: a recording [[NopeClientApi]] captures the forwarded
  * [[SearchStatement]] and the [[ScrollConfig]] so we assert the cap DECISION and the attached
  * [[ResultTruncation]] directly.
  *
  * Seam (OQ-2 resolution): the production `CoreDqlExtension` drives `client.scroll(single, config)`
  * for the no-LIMIT cap path and `client.dqlExecutor.execute(single)` (→ `SearchExecutor` →
  * `scroll`/`searchAsync`) for the passthrough paths. The test client overrides BOTH `scroll` and
  * `searchAsync` to record, so every branch is observable without a full ES stub or a `dqlExecutor`
  * spy (which is a concrete `lazy val DqlRouterExecutor` and not cleanly mockable).
  */
class CoreDqlExtensionSpec extends AnyFlatSpec with Matchers {

  implicit val system: ActorSystem = ActorSystem("core-dql-extension-test")

  private val testLogger: Logger = LoggerFactory.getLogger(getClass)

  // ---- license-manager + strategy stubs (mirror LicenseExecutorSpec) ----

  private def managerWithQuota(q: Quota, tier: LicenseType): LicenseManager =
    new LicenseManager {
      override def validate(key: String): Either[LicenseError, LicenseKey] =
        Left(InvalidLicense("test"))
      override def hasFeature(feature: Feature): Boolean = true
      override def quotas: Quota = q
      override def licenseType: LicenseType = tier
    }

  private def strategy(
    mgr: LicenseManager,
    collector: TelemetryCollector = TelemetryCollector.Noop
  ): LicenseRefreshStrategy =
    new LicenseRefreshStrategy {
      override def initialize(): LicenseKey = LicenseKey.Community
      override def refresh(): Either[LicenseError, LicenseKey] = Left(RefreshNotSupported)
      override def licenseManager: LicenseManager = mgr
      override def telemetryCollector: TelemetryCollector = collector
    }

  /** Records every statement forwarded to the scroll / searchAsync seam plus the scroll config, so
    * tests can assert the cap decision (which path, what maxDocuments).
    */
  private class RecordingClient extends NopeClientApi {
    override protected def logger: Logger = testLogger

    val scrolledStatement = new AtomicReference[SearchStatement]()
    val scrolledConfig = new AtomicReference[ScrollConfig]()
    val searchedStatement = new AtomicReference[SearchStatement]()

    /** SCHEMA-2 (D13) -- the production routes open a stream through `scrollWithSchema`. */
    override private[client] def scrollWithSchema(
      statement: app.softnetwork.elastic.sql.query.SearchStatement,
      config: app.softnetwork.elastic.client.scroll.ScrollConfig
    )(implicit
      system: akka.actor.ActorSystem,
      context: app.softnetwork.elastic.client.ConversionContext
    ): (
      Option[app.softnetwork.elastic.client.ResultSchema],
      akka.stream.scaladsl.Source[
        (
          scala.collection.immutable.ListMap[String, Any],
          app.softnetwork.elastic.client.scroll.ScrollMetrics
        ),
        akka.NotUsed
      ]
    ) = None -> scroll(statement, config)

    override def scroll(
      statement: SearchStatement,
      config: ScrollConfig = ScrollConfig()
    )(implicit
      system: ActorSystem,
      context: ConversionContext
    ): Source[(ListMap[String, Any], ScrollMetrics), NotUsed] = {
      scrolledStatement.set(statement)
      scrolledConfig.set(config)
      Source.empty[(ListMap[String, Any], ScrollMetrics)]
    }

    override def searchAsync(
      statement: SearchStatement
    )(implicit
      ec: scala.concurrent.ExecutionContext,
      context: ConversionContext
    ): scala.concurrent.Future[ElasticResult[ElasticResponse]] = {
      searchedStatement.set(statement)
      scala.concurrent.Future.successful(
        ElasticSuccess(
          ElasticResponse(
            sql = None,
            query = "{}",
            results = Seq(ListMap[String, Any]("ok" -> 1)),
            fieldAliases = ListMap.empty,
            aggregations = ListMap.empty
          )
        )
      )
    }
  }

  /** Story 22.6 — the running-budget client. `RecordingClient` above keeps only the LAST scroll (an
    * `AtomicReference`) and serves no rows, so neither the per-leg budget nor the concatenation is
    * observable through it. This one records EVERY scroll with its config and serves `rowsPerLeg`
    * rows, which is what makes "leg 2 was bounded by what leg 1 left" a measurable claim rather
    * than a narrated one.
    */
  private class BudgetClient(rowsPerLeg: Int, failExecute: Boolean = false) extends NopeClientApi {
    override protected def logger: Logger = testLogger

    @volatile var scrolls: Seq[(SearchStatement, ScrollConfig)] = Seq.empty
    @volatile var executed: Seq[SearchStatement] = Seq.empty

    /** SCHEMA-2 (D13) -- the production routes open a stream through `scrollWithSchema`. */
    override private[client] def scrollWithSchema(
      statement: app.softnetwork.elastic.sql.query.SearchStatement,
      config: app.softnetwork.elastic.client.scroll.ScrollConfig
    )(implicit
      system: akka.actor.ActorSystem,
      context: app.softnetwork.elastic.client.ConversionContext
    ): (
      Option[app.softnetwork.elastic.client.ResultSchema],
      akka.stream.scaladsl.Source[
        (
          scala.collection.immutable.ListMap[String, Any],
          app.softnetwork.elastic.client.scroll.ScrollMetrics
        ),
        akka.NotUsed
      ]
    ) = None -> scroll(statement, config)

    override def scroll(
      statement: SearchStatement,
      config: ScrollConfig = ScrollConfig()
    )(implicit
      system: ActorSystem,
      context: ConversionContext
    ): Source[(ListMap[String, Any], ScrollMetrics), NotUsed] = {
      synchronized { scrolls = scrolls :+ ((statement, config)) }
      // 🔴 `rowsPerLeg` rows REGARDLESS of the statement's own LIMIT — because that is exactly what
      // the real `ScrollApi.scroll(statement, config)` does (issue O1, pre-existing: it honours
      // `config.maxDocuments` and IGNORES the statement's `LIMIT`). A stub that honoured the LIMIT
      // would hide the defect this fixture exists to catch.
      val served = config.maxDocuments.map(_.toInt.min(rowsPerLeg)).getOrElse(rowsPerLeg)
      Source(
        (1 to served)
          .map(i => (ListMap[String, Any]("a" -> i), ScrollMetrics()))
          .toList
      )
    }

    /** The route a LIMITed row leg and an aggregation leg take. It HONOURS the statement's LIMIT,
      * which is the whole reason such a leg must not be scrolled.
      */
    override def searchAsync(
      statement: SearchStatement
    )(implicit
      ec: scala.concurrent.ExecutionContext,
      context: ConversionContext
    ): scala.concurrent.Future[ElasticResult[ElasticResponse]] = {
      // 🔴 A leg bounded ABOVE `index.max_result_window` must reach the REAL routing, which sends
      // it through `scroll` and answers `QueryStream`. Intercepting every statement here made that
      // arm unreachable, so the test written for it passed with the arm disabled.
      val needsPaging = statement match {
        case s: SingleSearch => s.returnsRows && s.limit.exists(_.limit > 10000)
        case _               => false
      }
      if (needsPaging) return super.searchAsync(statement)
      synchronized { executed = executed :+ statement }
      if (failExecute)
        return scala.concurrent.Future.successful(
          ElasticFailure(ElasticError(message = "branch blew up", statusCode = Some(503)))
        )
      val bound = statement match {
        case s: SingleSearch => s.limit.map(_.limit).getOrElse(rowsPerLeg)
        case _               => rowsPerLeg
      }
      scala.concurrent.Future.successful(
        ElasticSuccess(
          ElasticResponse(
            sql = None,
            query = "{}",
            results = (1 to bound.min(rowsPerLeg)).map(i => ListMap[String, Any]("a" -> i)),
            fieldAliases = ListMap.empty,
            aggregations = ListMap.empty
          )
        )
      )
    }
  }

  /** A client whose `dqlExecutor` answers a variant no leg can produce today.
    *
    * The cap fold's `case other` arm is the loud backstop against a silent row drop, and NOTHING
    * reached it: the prior review's mutation (`case _ => success(acc)` placed before it) survived
    * the whole core suite, 1100/1100 green. `EmptyResult` is a real `QueryResult` member and is not
    * one of the three the executor can answer for a `SingleSearch`, so it exercises the arm without
    * pretending the executor does something it does not.
    */
  /** Legs with DIFFERENT row counts, so that "the budget was spent at a leg boundary" can be told
    * apart from "…and a leg that was dropped actually had rows" (issue #355).
    *
    * `BudgetClient` serves the same `rowsPerLeg` to every leg, so with it an EMPTY remaining leg is
    * unrepresentable and the over-report is invisible. Legs are consumed in order, and a leg past
    * the end of the list serves nothing — `scroll` and `searchAsync` share the counter because the
    * fold executes legs sequentially and takes exactly one of the two routes per leg.
    */
  private class PerLegRowsClient(rowsPerLeg: Seq[Int]) extends NopeClientApi {
    override protected def logger: Logger = testLogger

    @volatile var scrolls: Seq[(SearchStatement, ScrollConfig)] = Seq.empty
    @volatile var executed: Seq[SearchStatement] = Seq.empty
    private val leg = new java.util.concurrent.atomic.AtomicInteger(0)

    private def nextLegRows(): Int = {
      val i = leg.getAndIncrement()
      rowsPerLeg.applyOrElse(i, (_: Int) => 0)
    }

    /** SCHEMA-2 (D13) -- the production routes open a stream through `scrollWithSchema`. */
    override private[client] def scrollWithSchema(
      statement: app.softnetwork.elastic.sql.query.SearchStatement,
      config: app.softnetwork.elastic.client.scroll.ScrollConfig
    )(implicit
      system: akka.actor.ActorSystem,
      context: app.softnetwork.elastic.client.ConversionContext
    ): (
      Option[app.softnetwork.elastic.client.ResultSchema],
      akka.stream.scaladsl.Source[
        (
          scala.collection.immutable.ListMap[String, Any],
          app.softnetwork.elastic.client.scroll.ScrollMetrics
        ),
        akka.NotUsed
      ]
    ) = None -> scroll(statement, config)

    override def scroll(
      statement: SearchStatement,
      config: ScrollConfig = ScrollConfig()
    )(implicit
      system: ActorSystem,
      context: ConversionContext
    ): Source[(ListMap[String, Any], ScrollMetrics), NotUsed] = {
      synchronized { scrolls = scrolls :+ ((statement, config)) }
      val available = nextLegRows()
      // as the real one does: honours `config.maxDocuments`, IGNORES the statement's own LIMIT
      val served = config.maxDocuments.map(_.toInt.min(available)).getOrElse(available)
      Source((1 to served).map(i => (ListMap[String, Any]("a" -> i), ScrollMetrics())).toList)
    }

    override def searchAsync(
      statement: SearchStatement
    )(implicit
      ec: scala.concurrent.ExecutionContext,
      context: ConversionContext
    ): scala.concurrent.Future[ElasticResult[ElasticResponse]] = {
      synchronized { executed = executed :+ statement }
      val available = nextLegRows()
      val bound = statement match {
        case sel: SingleSearch => sel.limit.map(_.limit).getOrElse(available)
        case _                 => available
      }
      scala.concurrent.Future.successful(
        ElasticSuccess(
          ElasticResponse(
            sql = None,
            query = "{}",
            results = (1 to bound.min(available)).map(i => ListMap[String, Any]("a" -> i)),
            fieldAliases = ListMap.empty,
            aggregations = ListMap.empty
          )
        )
      )
    }
  }

  private class UnexpectedVariantClient extends NopeClientApi {
    override protected def logger: Logger = testLogger

    /** SCHEMA-2 (D13) -- the production routes open a stream through `scrollWithSchema`. */
    override private[client] def scrollWithSchema(
      statement: app.softnetwork.elastic.sql.query.SearchStatement,
      config: app.softnetwork.elastic.client.scroll.ScrollConfig
    )(implicit
      system: akka.actor.ActorSystem,
      context: app.softnetwork.elastic.client.ConversionContext
    ): (
      Option[app.softnetwork.elastic.client.ResultSchema],
      akka.stream.scaladsl.Source[
        (
          scala.collection.immutable.ListMap[String, Any],
          app.softnetwork.elastic.client.scroll.ScrollMetrics
        ),
        akka.NotUsed
      ]
    ) = None -> scroll(statement, config)

    override def scroll(
      statement: SearchStatement,
      config: ScrollConfig = ScrollConfig()
    )(implicit
      system: ActorSystem,
      context: ConversionContext
    ): Source[(ListMap[String, Any], ScrollMetrics), NotUsed] =
      Source.single((ListMap[String, Any]("a" -> 1), ScrollMetrics()))

    override lazy val dqlExecutor: DqlRouterExecutor = new DqlRouterExecutor(
      searchExecutor,
      pipelineExecutor,
      tableExecutor,
      watcherExecutor,
      policyExecutor,
      clusterExecutor,
      licenseExecutor,
      fromlessSelectExecutor
    ) {
      override def execute(
        statement: DqlStatement
      )(implicit system: ActorSystem): scala.concurrent.Future[ElasticResult[QueryResult]] =
        scala.concurrent.Future.successful(ElasticSuccess(EmptyResult))
    }
  }

  /** A client that counts the ONE-SHOT searches Elasticsearch is asked for, and answers each with
    * an empty hit set so a WHERE subquery can actually resolve.
    *
    * `resolveWithSchema(single)` is NOT a pure check: when a leg carries a WHERE subquery it runs
    * `SubqueryResolver.resolve`, which EXECUTES the inner statement, and there is no cache. This
    * counter is what tells "the seam resolved once and the fold reused it" from "every leg resolved
    * again and the inner query ran twice".
    */
  private class InnerSearchCountingClient extends NopeClientApi {
    override protected def logger: Logger = testLogger
    val innerSearches = new java.util.concurrent.atomic.AtomicInteger(0)

    private def emptyResponse: ElasticResult[Option[com.fasterxml.jackson.databind.JsonNode]] = {
      val mapper = new com.fasterxml.jackson.databind.ObjectMapper()
      val root = mapper.createObjectNode()
      val hits = root.putObject("hits")
      hits.putArray("hits")
      hits.putObject("total").put("value", 0)
      ElasticResult.success(Some(root))
    }

    override private[client] def executeSingleSearch(
      elasticQuery: ElasticQuery
    ): ElasticResult[Option[com.fasterxml.jackson.databind.JsonNode]] = {
      innerSearches.incrementAndGet()
      emptyResponse
    }

    @volatile var scrolled: Seq[SearchStatement] = Seq.empty

    /** SCHEMA-2 (D13) -- the production routes open a stream through `scrollWithSchema`. */
    override private[client] def scrollWithSchema(
      statement: app.softnetwork.elastic.sql.query.SearchStatement,
      config: app.softnetwork.elastic.client.scroll.ScrollConfig
    )(implicit
      system: akka.actor.ActorSystem,
      context: app.softnetwork.elastic.client.ConversionContext
    ): (
      Option[app.softnetwork.elastic.client.ResultSchema],
      akka.stream.scaladsl.Source[
        (
          scala.collection.immutable.ListMap[String, Any],
          app.softnetwork.elastic.client.scroll.ScrollMetrics
        ),
        akka.NotUsed
      ]
    ) = None -> scroll(statement, config)

    override def scroll(
      statement: SearchStatement,
      config: ScrollConfig = ScrollConfig()
    )(implicit
      system: ActorSystem,
      context: ConversionContext
    ): Source[(ListMap[String, Any], ScrollMetrics), NotUsed] = {
      synchronized { scrolled = scrolled :+ statement }
      Source.single((ListMap[String, Any]("a" -> 1), ScrollMetrics()))
    }
  }

  /** A client that records whether the cap path consulted the `UNION ALL` seam, and can make it
    * refuse. The seam is where AD-4's cross-branch TYPE re-check lives (pinned against a real stub
    * schema in `TemporalLiteralSearchSpec`); rule (3) reaches it through `search(multi)` and the
    * cap fold, which executes leg by leg, did not — so the guard was live on the plain client and
    * bypassed on the licensed gateway.
    */
  private class SeamClient(refuse: Boolean) extends NopeClientApi {
    override protected def logger: Logger = testLogger
    @volatile var seamCalls = 0
    @volatile var scrolls = 0

    override private[client] def resolveWithSchema(
      multiple: app.softnetwork.elastic.sql.query.MultiSearch
    ): ElasticResult[app.softnetwork.elastic.sql.query.MultiSearch] = {
      seamCalls += 1
      if (refuse)
        ElasticResult.failure(
          ElasticError(message = "branch types disagree", statusCode = Some(400))
        )
      else super.resolveWithSchema(multiple)
    }

    /** SCHEMA-2 (D13) -- the production routes open a stream through `scrollWithSchema`. */
    override private[client] def scrollWithSchema(
      statement: app.softnetwork.elastic.sql.query.SearchStatement,
      config: app.softnetwork.elastic.client.scroll.ScrollConfig
    )(implicit
      system: akka.actor.ActorSystem,
      context: app.softnetwork.elastic.client.ConversionContext
    ): (
      Option[app.softnetwork.elastic.client.ResultSchema],
      akka.stream.scaladsl.Source[
        (
          scala.collection.immutable.ListMap[String, Any],
          app.softnetwork.elastic.client.scroll.ScrollMetrics
        ),
        akka.NotUsed
      ]
    ) = None -> scroll(statement, config)

    override def scroll(
      statement: SearchStatement,
      config: ScrollConfig = ScrollConfig()
    )(implicit
      system: ActorSystem,
      context: ConversionContext
    ): Source[(ListMap[String, Any], ScrollMetrics), NotUsed] = {
      scrolls += 1
      Source.single((ListMap[String, Any]("a" -> 1), ScrollMetrics()))
    }
  }

  /** A client whose rows carry THAT leg's own column names, with every value naming its own column
    * — the fixture the three-route agreement needs. A stub that serves `"a" -> i` for every leg
    * cannot tell a correct re-key from a wrong one.
    */
  private class NamedRowsClient extends NopeClientApi {
    override protected def logger: Logger = testLogger

    private def rowOf(statement: SearchStatement, leg: Int): ListMap[String, Any] = {
      val names = statement match {
        case sel: SingleSearch => sel.select.fieldsWithComputedAliases.map(_.outputName)
        case _                 => Seq(s"leg$leg")
      }
      ListMap(names.map(k => k -> (s"$k@$leg": Any)): _*)
    }

    @volatile private var legs = 0
    private def nextLeg(): Int = synchronized { legs += 1; legs }

    /** SCHEMA-2 (D13) -- the production routes open a stream through `scrollWithSchema`. */
    override private[client] def scrollWithSchema(
      statement: app.softnetwork.elastic.sql.query.SearchStatement,
      config: app.softnetwork.elastic.client.scroll.ScrollConfig
    )(implicit
      system: akka.actor.ActorSystem,
      context: app.softnetwork.elastic.client.ConversionContext
    ): (
      Option[app.softnetwork.elastic.client.ResultSchema],
      akka.stream.scaladsl.Source[
        (
          scala.collection.immutable.ListMap[String, Any],
          app.softnetwork.elastic.client.scroll.ScrollMetrics
        ),
        akka.NotUsed
      ]
    ) = None -> scroll(statement, config)

    override def scroll(
      statement: SearchStatement,
      config: ScrollConfig = ScrollConfig()
    )(implicit
      system: ActorSystem,
      context: ConversionContext
    ): Source[(ListMap[String, Any], ScrollMetrics), NotUsed] =
      Source.single((rowOf(statement, nextLeg()), ScrollMetrics()))
  }

  private def runWith(
    sql: String,
    quota: Quota,
    client: ElasticClientApi,
    tier: LicenseType = LicenseType.Community
  ): ElasticResult[QueryResult] = {
    val parsed = Parser(sql) match {
      case Right(s) => s
      case Left(e)  => fail(s"parse failed: ${e.msg}")
    }
    Await.result(newExtension(quota, tier).execute(parsed, client), 10.seconds)
  }

  private def newExtension(quota: Quota, tier: LicenseType): CoreDqlExtension = {
    val ext = new CoreDqlExtension()
    ext.initialize(ConfigFactory.empty(), strategy(managerWithQuota(quota, tier)))
    ext
  }

  private def run(
    sql: String,
    quota: Quota,
    tier: LicenseType = LicenseType.Community
  ): (RecordingClient, ElasticResult[QueryResult]) = {
    val parsed = Parser(sql) match {
      case Right(s) => s
      case Left(e)  => fail(s"parse failed: ${e.msg}")
    }
    val client = new RecordingClient()
    val ext = newExtension(quota, tier)
    val res = Await.result(ext.execute(parsed, client), 5.seconds)
    (client, res)
  }

  private def truncationOf(res: ElasticResult[QueryResult]): Option[ResultTruncation] =
    res.asInstanceOf[ElasticSuccess[QueryResult]].value match {
      case q: QueryRows       => q.truncation
      case q: QueryStream     => q.truncation
      case q: QueryStructured => q.truncation
      case other              => fail(s"unexpected result variant: $other")
    }

  // ---- AC-6: routing verdict guard ----

  behavior of "CoreDqlExtension routing"

  it should "parse a single-index SELECT to a bare SingleSearch (not SelectStatement)" in {
    Parser("SELECT a, b FROM idx") match {
      case Right(_: SingleSearch) => succeed
      case Right(_: SelectStatement) =>
        fail("parser wrapped SELECT in SelectStatement — routing assumption broken")
      case other => fail(s"unexpected parse result: $other")
    }
  }

  // ---- AC-1 + AC-2: no-LIMIT on Community → capped scroll + truncation ----

  behavior of "CoreDqlExtension no-LIMIT cap (Community)"

  it should "drive a capped scroll (maxDocuments = quota) and flag truncation for a no-LIMIT single-index query" in {
    val (client, res) = run("SELECT a, b FROM idx", Quota.Community)

    res shouldBe a[ElasticSuccess[_]]

    // AC-1: the scroll was driven bounded by maxDocuments = the Community quota.
    client.scrolledStatement.get() shouldBe a[SingleSearch]
    client.scrolledConfig.get().maxDocuments shouldBe Some(10000L)
    // searchAsync must NOT be used for the over-quota path (would hit max_result_window on Pro).
    client.searchedStatement.get() shouldBe null

    // AC-2: truncation present and non-silent.
    val trunc = truncationOf(res)
    trunc.map(_.truncated) shouldBe Some(true)
    trunc.map(_.limit) shouldBe Some(10000L)
    trunc.flatMap(t => Some(t.warning)).getOrElse("") should not be empty
  }

  /** Story 22.2 (AD-8 / PD-4) — ROUTING and the licensed cap do not move for a WHERE subquery.
    *
    * ⚠️ Scope of this row, stated so it is not read as more than it is: `RecordingClient` overrides
    * `scroll` wholesale and therefore never crosses `resolveWithSchema`, so nothing here exercises
    * the subquery PHASE — it asserts only that the statement is claimed by `canHandle` as an
    * ordinary `DqlStatement`, takes the scroll arm rather than `searchAsync`, and is capped at the
    * OUTER quota (the inner statement is not quota-checked, PD-4). The phase itself is proved
    * Docker-free in `SubqueryResolverSpec` and `RelationalClosureGuardSpec`, and on a real cluster
    * in `WhereSubqueryCompletenessSpec`.
    */
  it should "route an uncorrelated WHERE subquery exactly like a plain SELECT (story 22.2)" in {
    val (client, res) =
      run("SELECT a, b FROM idx WHERE a IN (SELECT a FROM other)", Quota.Community)
    res shouldBe a[ElasticSuccess[_]]
    client.scrolledStatement.get() shouldBe a[SingleSearch]
    client.scrolledConfig.get().maxDocuments shouldBe Some(10000L) // the OUTER cap, unchanged
    client.searchedStatement.get() shouldBe null
    truncationOf(res).map(_.limit) shouldBe Some(10000L)
  }

  it should "cap a no-LIMIT query at the Pro quota (1,000,000) via scroll, never searchAsync" in {
    val (client, res) = run("SELECT a, b FROM idx", Quota.Pro, LicenseType.Pro)

    res shouldBe a[ElasticSuccess[_]]
    client.scrolledConfig.get().maxDocuments shouldBe Some(1000000L)
    client.searchedStatement.get() shouldBe null
    truncationOf(res).map(_.limit) shouldBe Some(1000000L)
  }

  // ---- AC-3: explicit LIMIT within quota → untouched, no flag ----

  behavior of "CoreDqlExtension explicit LIMIT within quota"

  it should "forward an explicit LIMIT <= quota unchanged with no truncation flag" in {
    val (client, res) = run("SELECT a FROM idx LIMIT 50", Quota.Community)

    res shouldBe a[ElasticSuccess[_]]
    // limit defined → SearchExecutor routes to searchAsync, not the capped scroll.
    client.searchedStatement.get() match {
      case s: SingleSearch => s.limit.map(_.limit) shouldBe Some(50)
      case other           => fail(s"expected SingleSearch via searchAsync, got $other")
    }
    client.scrolledConfig.get() shouldBe null
    truncationOf(res) shouldBe None
  }

  // ---- searchAsync-branch carve-out: no-LIMIT aggregation / empty-fields query is NOT capped ----

  behavior of "CoreDqlExtension searchAsync-branch carve-out"

  it should "NOT cap a no-LIMIT aggregation query (empty fields → searchAsync, bounded by max_result_window)" in {
    // GROUP BY ⇒ SingleSearch.fields is empty ⇒ SearchExecutor routes to searchAsync, which ES
    // bounds by index.max_result_window (≤10k ≤ quota). Capping it would mishandle aggregation
    // buckets and re-route to scroll, so the cap MUST fall through to plain execution.
    val (client, res) = run("SELECT category, count(*) FROM idx GROUP BY category", Quota.Community)

    res shouldBe a[ElasticSuccess[_]]
    // executed via searchAsync, NOT the capped scroll, and NOT truncation-flagged.
    client.searchedStatement.get() shouldBe a[SingleSearch]
    client.scrolledConfig.get() shouldBe null
    truncationOf(res) shouldBe None
  }

  // ---- issue #253: an aggregate-free GROUP BY is aggregation-shaped, so the row cap must NOT
  //      fire and the statement must NOT be re-routed to a capped scroll ----

  it should "NOT cap a no-LIMIT aggregate-free GROUP BY (issue #253)" in {
    // Pre-fix `returnsRows` was true (no aggregate anywhere ⇒ `sqlAggregations` empty), so rule (2)
    // drove a `cappedScroll` at maxDocuments = 10,000 and the caller got per-DOCUMENT rows. This is
    // the aggregate-free twin of the carve-out test above and must behave identically to it.
    val (client, res) = run("SELECT category FROM idx GROUP BY category", Quota.Community)

    res shouldBe a[ElasticSuccess[_]]
    client.scrolledConfig.get() shouldBe null
    client.scrolledStatement.get() shouldBe null
    client.searchedStatement.get() shouldBe a[SingleSearch]
    truncationOf(res) shouldBe None
  }

  it should "still reject an explicit LIMIT over quota on an aggregate-free GROUP BY (no bypass)" in {
    // Rule (1) does not key on `returnsRows`, so the 402 asymmetry is unchanged by the #253 fix.
    // Expected GREEN before the fix too -- this is a no-regression pin for the licence argument,
    // not a RED.
    val (client, res) =
      run("SELECT category FROM idx GROUP BY category LIMIT 20000", Quota.Community)

    res shouldBe a[ElasticFailure]
    res.asInstanceOf[ElasticFailure].elasticError.statusCode shouldBe Some(402)
    client.scrolledStatement.get() shouldBe null
    client.searchedStatement.get() shouldBe null
  }

  // ---- AC-4: explicit LIMIT over quota → 402 (intentional asymmetry) ----

  behavior of "CoreDqlExtension explicit LIMIT over quota"

  it should "reject an explicit LIMIT > quota with HTTP 402 (no truncation, no execution)" in {
    val (client, res) = run("SELECT a FROM idx LIMIT 20000", Quota.Community)

    res shouldBe a[ElasticFailure]
    val err = res.asInstanceOf[ElasticFailure].elasticError
    err.statusCode shouldBe Some(402)
    err.operation shouldBe Some("license")
    // never forwarded to any execution seam
    client.scrolledStatement.get() shouldBe null
    client.searchedStatement.get() shouldBe null
  }

  // ---- AC-5: Enterprise (unlimited) → uncapped ----

  behavior of "CoreDqlExtension Enterprise unlimited"

  it should "not cap a no-LIMIT query when maxQueryResults is None (Enterprise)" in {
    val (client, res) = run("SELECT a, b FROM idx", Quota.Enterprise, LicenseType.Enterprise)

    res shouldBe a[ElasticSuccess[_]]
    // no-LIMIT + unlimited quota → plain passthrough scroll with the DEFAULT config (no cap).
    client.scrolledStatement.get() shouldBe a[SingleSearch]
    client.scrolledConfig.get().maxDocuments shouldBe None
    truncationOf(res) shouldBe None
  }

  it should "not reject an arbitrarily large explicit LIMIT on Enterprise" in {
    val (client, res) =
      run("SELECT a FROM idx LIMIT 50000000", Quota.Enterprise, LicenseType.Enterprise)
    res shouldBe a[ElasticSuccess[_]]
    client.searchedStatement.get() match {
      case s: SingleSearch => s.limit.map(_.limit) shouldBe Some(50000000)
      case other           => fail(s"expected SingleSearch via searchAsync, got $other")
    }
  }

  // ---- AC (join-leg carve-out): suppress flag bypasses the cap ----

  behavior of "CoreDqlExtension join-leg suppression"

  it should "NOT cap a no-LIMIT query when ResultCapContext is suppressed (a JOIN leg)" in {
    val parsed = Parser("SELECT a, b FROM idx") match {
      case Right(s) => s
      case Left(e)  => fail(s"parse failed: ${e.msg}")
    }
    val client = new RecordingClient()
    val ext = newExtension(Quota.Community, LicenseType.Community)

    val res = ResultCapContext.suppressed {
      Await.result(ext.execute(parsed, client), 5.seconds)
    }

    res shouldBe a[ElasticSuccess[_]]
    // suppressed → falls through to the plain passthrough scroll (default config, no cap), and
    // carries NO truncation flag, so the JOIN input is not silently truncated.
    client.scrolledStatement.get() shouldBe a[SingleSearch]
    client.scrolledConfig.get().maxDocuments shouldBe None
    truncationOf(res) shouldBe None
  }

  // ---- Issue #157: cross-index JOIN must fail loudly on a join-incapable handler ----

  behavior of "CoreDqlExtension cross-index JOIN guard (#157)"

  it should "reject a cross-index JOIN with a clear 400 instead of silently executing the left table only" in {
    val (client, res) = run(
      "SELECT e.name, d.dept_name FROM emp e JOIN dept d ON e.dept_id = d.dept_id",
      Quota.Community
    )
    res shouldBe a[ElasticFailure]
    val err = res.asInstanceOf[ElasticFailure].elasticError
    err.statusCode shouldBe Some(400)
    err.operation shouldBe Some("join")
    err.message should include("softclient4es-arrow-extensions")
    // never forwarded to any execution seam — no silent left-table-only search.
    client.scrolledStatement.get() shouldBe null
    client.searchedStatement.get() shouldBe null
  }

  // `UNION ALL`, not `UNION`: the token is `Expr("UNION ALL")`, so a bare `UNION` never matched
  // the separator. Until #213 made `Parser.apply` require the whole input, this statement parsed
  // as its first leg alone and everything from `UNION` on was silently discarded — so the rejection
  // asserted below was firing on a single-leg SELECT, not on a union.
  it should "reject a UNION whose leg carries a cross-index JOIN" in {
    val (client, res) = run(
      "SELECT e.name FROM emp e JOIN dept d ON e.dept_id = d.dept_id UNION ALL SELECT name FROM others",
      Quota.Community
    )
    res shouldBe a[ElasticFailure]
    val err = res.asInstanceOf[ElasticFailure].elasticError
    err.statusCode shouldBe Some(400)
    err.operation shouldBe Some("join")
    client.scrolledStatement.get() shouldBe null
    client.searchedStatement.get() shouldBe null
  }

  it should "NOT reject a JOIN UNNEST (nested-field unnest, handled natively)" in {
    val (_, res) = run(
      "SELECT o.id, oi.quantity FROM orders o JOIN UNNEST(o.items) AS oi",
      Quota.Community
    )
    res shouldBe a[ElasticSuccess[_]]
  }

  it should "reject an INSERT ... SELECT whose inner SELECT carries a cross-index JOIN" in {
    val (client, res) = run(
      "INSERT INTO target SELECT e.name, d.dept_name FROM emp e JOIN dept d ON e.dept_id = d.dept_id",
      Quota.Community
    )
    res shouldBe a[ElasticFailure]
    val err = res.asInstanceOf[ElasticFailure].elasticError
    err.statusCode shouldBe Some(400)
    err.operation shouldBe Some("join")
    client.scrolledStatement.get() shouldBe null
    client.searchedStatement.get() shouldBe null
  }

  it should "reject a CREATE TABLE ... AS SELECT whose inner SELECT carries a cross-index JOIN" in {
    val (client, res) = run(
      "CREATE TABLE target AS SELECT e.name, d.dept_name FROM emp e JOIN dept d ON e.dept_id = d.dept_id",
      Quota.Community
    )
    res shouldBe a[ElasticFailure]
    val err = res.asInstanceOf[ElasticFailure].elasticError
    err.statusCode shouldBe Some(400)
    err.operation shouldBe Some("join")
    client.scrolledStatement.get() shouldBe null
    client.searchedStatement.get() shouldBe null
  }

  it should "claim write-with-JOIN statements in canHandle but leave join-less writes to core executors" in {
    val ext = new CoreDqlExtension()
    def parsed(sql: String) = Parser(sql) match {
      case Right(s) => s
      case Left(e)  => fail(s"parse failed: ${e.msg}")
    }
    ext.canHandle(
      parsed("INSERT INTO target SELECT e.name FROM emp e JOIN dept d ON e.dept_id = d.dept_id")
    ) shouldBe true
    ext.canHandle(
      parsed("CREATE TABLE target AS SELECT e.name FROM emp e JOIN dept d ON e.dept_id = d.dept_id")
    ) shouldBe true
    // join-less writes keep their existing routing (core DML/DDL executors).
    ext.canHandle(parsed("INSERT INTO target SELECT id, name FROM old_users")) shouldBe false
    ext.canHandle(parsed("CREATE TABLE target AS SELECT id, name FROM old_users")) shouldBe false
  }

  // ---- Story 22.1: the guard widens from "cross-index JOIN" to "relational closure" ----

  behavior of "CoreDqlExtension relational-closure guard (story 22.1)"

  /** AC 6's proof, and the reason `returnsRows` needed no change: a derived-table statement reports
    * `returnsRows == true` (it has no aggregate and no GROUP BY), yet NOTHING routes on that,
    * because the closure arm runs before `checkQuotasAndExecute`. Asserted through the
    * RecordingClient seam rather than argued.
    */
  it should "never reach scroll or searchAsync for a FROM-derived statement" in {
    val (client, res) = run("SELECT COL FROM (SELECT 1 AS COL) AS d", Quota.Community)
    res shouldBe a[ElasticFailure]
    val err = res.asInstanceOf[ElasticFailure].elasticError
    err.statusCode shouldBe Some(400)
    err.operation shouldBe Some("join")
    err.message should include("softclient4es-arrow-extensions")
    err.message should include("derived table")
    client.scrolledStatement.get() shouldBe null
    client.searchedStatement.get() shouldBe null
  }

  it should "reject a JOIN-derived statement the same way" in {
    val (client, res) = run(
      "SELECT o.id, d.cid FROM orders o JOIN (SELECT cid FROM orders) AS d ON o.id = d.cid",
      Quota.Community
    )
    res shouldBe a[ElasticFailure]
    res.asInstanceOf[ElasticFailure].elasticError.message should include("derived table")
    client.scrolledStatement.get() shouldBe null
    client.searchedStatement.get() shouldBe null
  }

  /** Story 22.3b — the CORRELATED shape reaches the SAME guard through the SAME predicate, with
    * zero edit in this extension: `relationalClosureRequired` gained one disjunct and every venue
    * inherited it. The falsifiable half is that NEITHER client seam is touched — a correlated
    * statement that leaked past the guard would have been scrolled against the OUTER index alone,
    * silently dropping the correlation (HTTP 200, wrong answer).
    */
  it should "reject a CORRELATED WHERE subquery, naming the shape, and never execute it" in {
    val (client, res) = run(
      "SELECT c.id FROM customers c WHERE EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.id)",
      Quota.Community
    )
    res shouldBe a[ElasticFailure]
    val err = res.asInstanceOf[ElasticFailure].elasticError
    err.statusCode shouldBe Some(400)
    err.message should include("A correlated subquery")
    err.message should include("softclient4es-arrow-extensions")
    client.scrolledStatement.get() shouldBe null
    client.searchedStatement.get() shouldBe null
  }

  /** Story 22.5 — a CTE statement reaches the SAME guard through the SAME predicate, with zero edit
    * in this extension: `relationalClosureRequired` gained one disjunct and every venue inherited
    * it.
    *
    * The falsifiable half is the pair of `null` seam assertions. A CTE statement reports
    * `returnsRows == true` (no aggregate in the OUTER select), so had it slipped past the closure
    * arm it would have been SCROLLED against an index named after the CTE's alias — `monthly` is
    * not an index, and the alias is what `sources` yields.
    */
  it should "reject a CTE statement, naming the WITH clause, and never reach scroll or search" in {
    val (client, res) = run(
      "WITH monthly AS (SELECT category, SUM(amount) AS total FROM bi_events GROUP BY category) " +
      "SELECT * FROM monthly",
      Quota.Community
    )
    res shouldBe a[ElasticFailure]
    val err = res.asInstanceOf[ElasticFailure].elasticError
    err.statusCode shouldBe Some(400)
    err.message should include("WITH clause")
    err.message should include("softclient4es-arrow-extensions")
    // It must be named as the construct the analyst WROTE, not as the derived table it becomes.
    err.message should not include "derived table"
    client.scrolledStatement.get() shouldBe null
    client.searchedStatement.get() shouldBe null
  }

  it should "reject a CTE statement even when no CTE is referenced" in {
    // The arrow regex classifier keys on the leading token and cannot count references; the AST
    // predicate must agree with it or the two venues disagree about who owns the statement.
    val (client, res) = run("WITH u AS (SELECT 1 AS x) SELECT a FROM t", Quota.Community)
    res shouldBe a[ElasticFailure]
    res.asInstanceOf[ElasticFailure].elasticError.message should include("WITH clause")
    client.scrolledStatement.get() shouldBe null
    client.searchedStatement.get() shouldBe null
  }

  /** Story 22.6 — a set operation reaches the SAME guard through the SAME predicate, with zero edit
    * in this extension. The falsifiable half is the pair of `null` seam assertions PLUS the `UNION
    * ALL` control below: a distinct `UNION` that leaked past the guard would have been executed as
    * an `_msearch`, i.e. as `UNION ALL` — returning DUPLICATES with HTTP 200, which is exactly the
    * silent degradation this operator family invites.
    */
  it should "reject UNION / INTERSECT / EXCEPT, naming the set operation, and never execute it" in {
    Seq(
      "SELECT a FROM t UNION SELECT a FROM u",
      "SELECT a FROM t UNION DISTINCT SELECT a FROM u",
      "SELECT a FROM t INTERSECT SELECT a FROM u",
      "SELECT a FROM t INTERSECT ALL SELECT a FROM u",
      "SELECT a FROM t EXCEPT SELECT a FROM u",
      "SELECT a FROM t EXCEPT ALL SELECT a FROM u"
    ).foreach { sql =>
      val (client, res) = run(sql, Quota.Community)
      withClue(s"[$sql] ") {
        res shouldBe a[ElasticFailure]
        val err = res.asInstanceOf[ElasticFailure].elasticError
        err.statusCode shouldBe Some(400)
        err.message should include("A set operation")
        err.message should include("softclient4es-arrow-extensions")
        client.scrolledStatement.get() shouldBe null
        client.searchedStatement.get() shouldBe null
      }
    }
  }

  /** The CONTROL. Without it the row above is satisfied by a guard that refuses every
    * `MultiSearch`, which would take the ES-native fast path down with it.
    */
  it should "still execute a plain UNION ALL (the ES-native fast path is untouched)" in {
    val (client, res) = run(
      "SELECT a FROM t LIMIT 5 UNION ALL SELECT a FROM u LIMIT 5",
      Quota.Community
    )
    res shouldBe a[ElasticSuccess[_]]
    // it reached the client, i.e. it was EXECUTED rather than refused
    client.searchedStatement.get() should not be null
  }

  // ---- story 22.6: the licensed cap moves with the routing (capUnionAll) --------------------

  /** Rule (2): the cap binds on the CONCATENATED total with a RUNNING budget.
    *
    * With `maxQueryResults = 7` and a stub serving 5 rows per leg, a per-LEG cap would return 10
    * rows (5 + 5) and a `n × quota` cap would allow 14. Seven is the only answer a running budget
    * gives — and leg 2's recorded `maxDocuments` (2, not 7) is the mechanism itself rather than a
    * proxy for it.
    */
  it should "cap a UNION ALL on the concatenated total with a running budget, and count ONE cap-hit" in {
    val collector = new TelemetryCollector
    val client = new BudgetClient(rowsPerLeg = 5)
    val ext = new CoreDqlExtension()
    ext.initialize(
      ConfigFactory.empty(),
      strategy(
        managerWithQuota(
          Quota.Community.copy(maxQueryResults = Some(7)),
          LicenseType.Community
        ),
        collector
      )
    )
    val parsed = Parser("SELECT a FROM x UNION ALL SELECT a FROM y") match {
      case Right(st) => st
      case Left(e)   => fail(s"parse failed: ${e.msg}")
    }
    val res = Await.result(ext.execute(parsed, client), 10.seconds)
    res shouldBe a[ElasticSuccess[_]]
    val rows = res.asInstanceOf[ElasticSuccess[QueryResult]].value match {
      case q: QueryRows => q
      case other        => fail(s"expected QueryRows, got $other")
    }
    rows.rows should have size 7
    rows.truncation.map(_.truncated) shouldBe Some(true)
    rows.truncation.map(_.limit) shouldBe Some(7L)
    // the running budget, observed at the client
    client.scrolls should have size 2
    // budget + ONE probe row: a leg is asked for one more than it may contribute, which is what
    // makes "exactly `max` rows exist" distinguishable from "the result was cut" without letting
    // `acc` exceed `max` (which would keep a later leg alive past a spent budget)
    client.scrolls.head._2.maxDocuments shouldBe Some(8L)
    client.scrolls(1)._2.maxDocuments shouldBe Some(3L)
    // ONE cap-hit for the STATEMENT, never one per leg
    capHits(collector)("max_query_results") shouldBe 1L
  }

  /** 🔴 THE BOUNDARY MATRIX. `truncated` and the cap-hit meter must both follow the FACT, in both
    * directions, and the budget is GLOBAL — so a probe that only looks INSIDE a leg cannot see the
    * truncation that happens AT A LEG BOUNDARY.
    *
    * An earlier draft of mine reported `truncated = false`, an empty warning and ZERO cap-hits for
    * a statement it had genuinely cut, whenever the budget was exhausted exactly at the end of a
    * leg with legs still to come. My own row picked the single sub-case where that logic is right —
    * the budget exhausting at the end of the LAST leg — so it certified the bug. Every row below
    * comes from the independent review's measurement on real ES 8.18 (3-shard indices, 5 documents
    * each); the THREE-leg rows are the ones a per-leg probe cannot pass.
    */
  it should "report truncation and the cap-hit from the FACT, at every budget boundary" in {
    val matrix = Seq(
      // legs, quota, expected rows, expected truncated
      // 🔴 budget exhausted AT a leg boundary with a leg still to come — silently false before
      (2, 5, 5, true),
      (3, 5, 5, true),
      (3, 10, 10, true),
      // the budget covers everything: nothing was cut, and the meter must stay quiet
      (2, 11, 10, false),
      (2, 10, 10, false),
      (3, 15, 15, false),
      // cut INSIDE the last leg — what the per-leg probe row covers
      (2, 9, 9, true)
    )
    matrix.foreach { case (legs, quota, expectedRows, expectedTruncated) =>
      val collector = new TelemetryCollector
      val client = new BudgetClient(rowsPerLeg = 5)
      val ext = new CoreDqlExtension()
      ext.initialize(
        ConfigFactory.empty(),
        strategy(
          managerWithQuota(
            Quota.Community.copy(maxQueryResults = Some(quota)),
            LicenseType.Community
          ),
          collector
        )
      )
      val sql = (1 to legs).map(i => s"SELECT a FROM t$i").mkString(" UNION ALL ")
      val parsed = Parser(sql) match {
        case Right(st) => st
        case Left(e)   => fail(s"parse failed: ${e.msg}")
      }
      val rows = Await.result(ext.execute(parsed, client), 10.seconds) match {
        case ElasticSuccess(q: QueryRows) => q
        case other                        => fail(s"[$sql @ $quota] expected QueryRows, got $other")
      }
      withClue(s"[$legs legs x 5 rows, quota $quota] ") {
        rows.rows should have size expectedRows.toLong
        rows.truncation.map(_.truncated) shouldBe Some(expectedTruncated)
        // the warning and the meter follow the SAME fact — they may not disagree with the flag
        rows.truncation.map(_.warning.nonEmpty) shouldBe Some(expectedTruncated)
        capHits(collector)("max_query_results") shouldBe (if (expectedTruncated) 1L else 0L)
      }
    }
  }

  /** 🔴 ISSUE #355 — truncation is a FACT about rows, not about legs.
    *
    * `cappedUnionAllRows` detects truncation in two places: inside a leg (each leg is asked for one
    * row more than it may contribute) and AT a leg boundary. The boundary bit used to be a GUESS —
    * dropping a leg was treated as truncation without asking whether that leg had any rows — so a
    * statement whose remaining legs were all EMPTY reported `truncated = true`, a non-empty warning
    * advising a `LIMIT` the analyst had often already written, and a cap-hit. Byte-identical in
    * outcome to a genuine cut, so no consumer could tell them apart.
    *
    * The trigger is not exotic: a first branch whose `LIMIT` equals the quota, or legs summing to
    * exactly the quota, followed by a branch that matches nothing.
    *
    * Both halves are asserted, because a fix that simply stopped reporting at a boundary would
    * reinstate the UNDER-report this replaced — a genuinely truncated statement answering
    * `truncated = false` with zero cap-hits, the flag and the meter agreeing and both wrong.
    */
  it should "not report truncation when every leg the budget dropped is EMPTY (#355)" in {
    val matrix = Seq(
      // rows per leg, quota, expected rows, expected truncated, clue
      (Seq(10, 0), 10, 10, false, "budget spent at the boundary, remaining leg empty"),
      (Seq(5, 5, 0), 10, 10, false, "three legs, the dropped one empty"),
      (Seq(5, 0), 5, 5, false, "two legs, the dropped one empty"),
      (Seq(5, 0, 0), 5, 5, false, "every dropped leg empty"),
      // …and the control: a dropped leg that DOES have rows is a real cut and must still say so
      (Seq(5, 0, 5), 5, 5, true, "an empty leg BEFORE a non-empty one is still a cut"),
      (Seq(10, 3), 10, 10, true, "budget spent at the boundary, remaining leg non-empty"),
      (Seq(0, 5), 5, 5, false, "a leading EMPTY leg costs no budget")
    )
    matrix.foreach { case (rows, quota, expectedRows, expectedTruncated, clue) =>
      val collector = new TelemetryCollector
      val client = new PerLegRowsClient(rows)
      val ext = new CoreDqlExtension()
      ext.initialize(
        ConfigFactory.empty(),
        strategy(
          managerWithQuota(
            Quota.Community.copy(maxQueryResults = Some(quota)),
            LicenseType.Community
          ),
          collector
        )
      )
      val sql = rows.indices.map(i => s"SELECT a FROM t${i + 1}").mkString(" UNION ALL ")
      val parsed = Parser(sql) match {
        case Right(st) => st
        case Left(e)   => fail(s"parse failed: ${e.msg}")
      }
      val result = Await.result(ext.execute(parsed, client), 10.seconds) match {
        case ElasticSuccess(q: QueryRows) => q
        case other                        => fail(s"[$sql @ $quota] expected QueryRows, got $other")
      }
      withClue(s"[$clue: legs $rows, quota $quota] ") {
        result.rows should have size expectedRows.toLong
        result.truncation.map(_.truncated) shouldBe Some(expectedTruncated)
        // the warning and the meter follow the SAME fact — they may not disagree with the flag
        result.truncation.map(_.warning.nonEmpty) shouldBe Some(expectedTruncated)
        capHits(collector)("max_query_results") shouldBe (if (expectedTruncated) 1L else 0L)
      }
    }
  }

  /** 🔴 THE MECHANISM behind the row above, which a flag alone cannot see: what the probe COSTS.
    *
    * The property "a leg the budget cannot pay for is never SCROLLED" is preserved exactly — the
    * probe is a ONE-SHOT request bounded to a single row, which `SearchExecutor` routes through
    * `searchAsync`. And it stops at the first leg that answers, because from there truncation is an
    * established fact: a three-leg statement whose second leg has rows never touches the third.
    */
  it should "probe a dropped leg with a ONE-SHOT single row, and stop at the first that answers" in {
    val client = new PerLegRowsClient(Seq(5, 3, 7))
    val res = runWith(
      "SELECT a FROM x UNION ALL SELECT a FROM y UNION ALL SELECT a FROM z",
      Quota.Community.copy(maxQueryResults = Some(5)),
      client
    )
    res shouldBe a[ElasticSuccess[_]]
    // leg 1 alone spends the whole budget …
    client.scrolls.map(_._1.sql) shouldBe Seq("SELECT a FROM x")
    // … leg 2 is PROBED, bounded to one row and never scrolled …
    client.executed.map(_.sql) shouldBe Seq("SELECT a FROM y LIMIT 1")
    // … and leg 3 is not touched at all: leg 2 already established the truncation.
    val rows = res.asInstanceOf[ElasticSuccess[QueryResult]].value match {
      case q: QueryRows => q
      case other        => fail(s"expected QueryRows, got $other")
    }
    rows.rows should have size 5L
    rows.truncation.map(_.truncated) shouldBe Some(true)
  }

  /** …and when the dropped legs are empty the probe walks them ALL before concluding — the cost the
    * exactness buys, stated rather than assumed. Still one bounded request per leg, no scroll.
    */
  it should "probe every dropped leg when each answers nothing" in {
    val client = new PerLegRowsClient(Seq(5, 0, 0))
    runWith(
      "SELECT a FROM x UNION ALL SELECT a FROM y UNION ALL SELECT a FROM z",
      Quota.Community.copy(maxQueryResults = Some(5)),
      client
    )
    client.scrolls.map(_._1.sql) shouldBe Seq("SELECT a FROM x")
    client.executed.map(_.sql) shouldBe Seq("SELECT a FROM y LIMIT 1", "SELECT a FROM z LIMIT 1")
  }

  /** 🔴 The probe must respect the DROPPED leg's own bound, or it reinstates the over-report it
    * exists to close. `LIMIT 0` contributes nothing by construction, and a `LIMIT 1` rewrite would
    * find a row in it and report a truncation nothing had truncated — deterministic, needing no
    * empty index at all.
    */
  it should "honour a dropped leg's own LIMIT when probing it (#355)" in {
    val collector = new TelemetryCollector
    val client = new PerLegRowsClient(Seq(10, 8))
    val ext = new CoreDqlExtension()
    ext.initialize(
      ConfigFactory.empty(),
      strategy(
        managerWithQuota(
          Quota.Community.copy(maxQueryResults = Some(10)),
          LicenseType.Community
        ),
        collector
      )
    )
    val parsed = Parser("SELECT a FROM x UNION ALL SELECT a FROM y LIMIT 0") match {
      case Right(st) => st
      case Left(e)   => fail(s"parse failed: ${e.msg}")
    }
    val result = Await.result(ext.execute(parsed, client), 10.seconds) match {
      case ElasticSuccess(q: QueryRows) => q
      case other                        => fail(s"expected QueryRows, got $other")
    }
    result.rows should have size 10L
    result.truncation.map(_.truncated) shouldBe Some(false)
    capHits(collector)("max_query_results") shouldBe 0L
    // the mechanism: the leg was executed AS ITSELF, its `LIMIT 0` intact
    client.executed.map(_.sql) shouldBe Seq("SELECT a FROM y LIMIT 0")
  }

  /** 🔴 "A leg the budget cannot pay for is never SCROLLED", on the shape a `returnsRows` test
    * cannot see. `SELECT amount, COUNT(*) OVER () * 2 AS m FROM y` is NOT row-shaped (a window
    * inside a calculation is no top-level window: the statement keeps an aggregation and is no
    * window row query), carries no LIMIT and projects fields, so `SearchExecutor` answers it as
    * `QueryStream(api.scroll(single))` — the probe has to bound it or it opens a scroll on a leg
    * the budget already refused. The gate is `SearchExecutor`'s own predicate for exactly that
    * reason.
    *
    * The shape that stood here before, a column beside a plain aggregate with no GROUP BY (`SELECT
    * amount, MAX(amount) AS m FROM y`), is refused by the parser now; a window written only in
    * ORDER BY whose value varies by row is refused at the UNION ALL seam. A calculation over a
    * window beside a column is the class that still reaches this arm: Elasticsearch answers it with
    * a 400 today (its `bucket_script` sits outside any aggregation), and the stub serves rows,
    * which is what makes the bound observable.
    */
  it should "bound an aggregation-BEARING dropped leg too, never scrolling it" in {
    val client = new PerLegRowsClient(Seq(5, 3))
    val res = runWith(
      "SELECT amount, category FROM x UNION ALL SELECT amount, COUNT(*) OVER () * 2 AS m FROM y",
      Quota.Community.copy(maxQueryResults = Some(5)),
      client
    )
    res shouldBe a[ElasticSuccess[_]]
    // leg 1 spent the budget and is the ONLY scroll; leg 2 was probed one-shot, bounded to a row
    client.scrolls.map(_._1.sql) shouldBe Seq("SELECT amount, category FROM x")
    client.executed.map(_.sql) should have size 1
    // the leg as written -- its window keeps its OVER in the render -- with LIMIT 1
    client.executed.head.sql should startWith("SELECT amount, ")
    client.executed.head.sql should include("COUNT(*) OVER ()")
    client.executed.head.sql should endWith("FROM y LIMIT 1")
  }

  /** …and a GROUPED dropped leg is executed as itself: its rows are BUCKETS, a `LIMIT` on it would
    * mean the `terms` size (fixed at parse time, not by a `copy`), and `searchAsync` answers it
    * one-shot because `returnsRows` is false — so it still never reaches a scroll.
    */
  it should "execute a GROUPED dropped leg unchanged, and still not scroll it" in {
    val client = new PerLegRowsClient(Seq(5, 0))
    val res = runWith(
      "SELECT a, b FROM x UNION ALL SELECT category, COUNT(*) AS n FROM y GROUP BY category",
      Quota.Community.copy(maxQueryResults = Some(5)),
      client
    )
    val rows = res.asInstanceOf[ElasticSuccess[QueryResult]].value match {
      case q: QueryRows => q
      case other        => fail(s"expected QueryRows, got $other")
    }
    client.scrolls.map(_._1.sql) shouldBe Seq("SELECT a, b FROM x")
    client.executed.map(_.sql) shouldBe
    Seq("SELECT category, COUNT(*) AS n FROM y GROUP BY category")
    // it produced no buckets, so nothing was cut
    rows.truncation.map(_.truncated) shouldBe Some(false)
  }

  /** 🔴 The loud backstop, exercised. Until this row existed, reinstating `case _ => success(acc)`
    * before the catch-all left the entire core suite green — the mutation the prior review used,
    * still surviving after the round that claimed to have re-falsified it.
    */
  it should "fail loudly when a branch answers an unexpected result variant" in {
    val res = runWith(
      "SELECT a FROM x UNION ALL SELECT a FROM y LIMIT 2",
      Quota.Community.copy(maxQueryResults = Some(50)),
      new UnexpectedVariantClient
    )
    res shouldBe a[ElasticFailure]
    val error = res.asInstanceOf[ElasticFailure].elasticError
    error.statusCode shouldBe Some(500)
    error.message should include("unexpected result variant")
    error.message should include("EmptyResult")
  }

  /** 🔴 The seam runs on the CAP path too, or AD-4's cross-branch type check is enforced on the
    * plain client and skipped on the licensed gateway — which is the surface the REPL, the JDBC
    * driver and the Flight sidecar use.
    */
  it should "consult the UNION ALL seam before executing a capped statement" in {
    val refusing = new SeamClient(refuse = true)
    val res = runWith(
      "SELECT a FROM x UNION ALL SELECT a FROM y",
      Quota.Community.copy(maxQueryResults = Some(50)),
      refusing
    )
    res shouldBe a[ElasticFailure]
    res.asInstanceOf[ElasticFailure].elasticError.message should include("branch types disagree")
    refusing.seamCalls shouldBe 1
    // …and the refusal happened BEFORE any leg ran: a guard that fires after execution has already
    // paid for the wrong answer
    refusing.scrolls shouldBe 0

    // the control: with the seam passing, the same statement executes and both legs run
    val passing = new SeamClient(refuse = false)
    runWith(
      "SELECT a FROM x UNION ALL SELECT a FROM y",
      Quota.Community.copy(maxQueryResults = Some(50)),
      passing
    ) shouldBe a[ElasticSuccess[_]]
    passing.seamCalls shouldBe 1
    passing.scrolls shouldBe 2
  }

  /** 🔴 ONE ROW CONTRACT, EVERY ROUTE. A `UNION ALL` has three execution routes — the one-shot
    * `_msearch`, the plain per-leg route, and this licensed cap fold — and a caller must not be
    * able to tell them apart from the rows. The cap fold used to concatenate leg rows with NO
    * re-keying at all, so one statement had THREE different row shapes depending on which route it
    * took, and the licensed gateway (REPL, JDBC, Flight) was the one with the ragged one.
    *
    * The comparison below is against the route the same client takes WITHOUT the extension, on the
    * same statement and the same rows — an oracle that is a real execution rather than a
    * transcribed expectation. The one-shot route shares the mechanism by construction (all three go
    * through `SearchApi.unionAllRowMappers`, one mapper per leg) and is pinned in
    * `UnionAllRoutingSpec`.
    */
  it should "produce the same row shape as the un-capped route for the same statement" in {
    implicit val ctx: ConversionContext = NativeContext
    val sql = "SELECT category, tag FROM x UNION ALL SELECT tag, category FROM y"
    val parsed = Parser(sql) match {
      case Right(st) => st
      case Left(e)   => fail(s"parse failed: ${e.msg}")
    }

    // route 2 — the plain per-leg route, no licence in the way
    val plainClient = new NamedRowsClient
    val plain = plainClient.search(SelectStatement(sql)) match {
      case ElasticSuccess(r)     => r.results
      case ElasticFailure(error) => fail(s"per-leg route refused: ${error.message}")
    }

    // route 3 — the licensed cap fold, quota far above what the fixture serves
    val cappedClient = new NamedRowsClient
    val ext = newExtension(Quota.Community.copy(maxQueryResults = Some(50)), LicenseType.Community)
    val capped = Await.result(ext.execute(parsed, cappedClient), 10.seconds) match {
      case ElasticSuccess(q: QueryRows) => q.rows
      case other                        => fail(s"expected QueryRows, got $other")
    }

    capped shouldBe plain
    // …and not vacuously: both routes really produced the re-keyed heterogeneous rows, and both
    // matched branch 2 POSITIONALLY (issue #354) — branch 2 declared `tag` first, so `tag@2` is
    // what the result's first column holds.
    capped should have size 2
    capped.map(_.keys.toSeq).distinct shouldBe Seq(Seq("category", "tag"))
    capped.map(_("category")) shouldBe Seq("category@1", "tag@2")
    capped.map(_("tag")) shouldBe Seq("tag@1", "category@2")
  }

  /** 🔴 The seam resolves the statement ONCE, and the fold executes what it resolved.
    *
    * Discarding the resolved statement was a regression: `resolveWithSchema` EXECUTES a leg's WHERE
    * subquery through `SubqueryResolver`, so checking here and letting every leg resolve again
    * inside its own `search` ran the inner query TWICE (measured on real ES 8.18: 2 executions,
    * against 1 before the seam call existed). Phase one rewrites the subquery into literals, so the
    * resolved legs have nothing left to execute.
    */
  it should "resolve a branch's WHERE subquery exactly once on the cap path" in {
    val client = new InnerSearchCountingClient
    val res = runWith(
      "SELECT a FROM x WHERE a IN (SELECT b FROM y) UNION ALL SELECT a FROM z",
      Quota.Community.copy(maxQueryResults = Some(50)),
      client
    )
    res shouldBe a[ElasticSuccess[_]]
    // ONE execution of the inner statement: the seam's.
    client.innerSearches.get() shouldBe 1
    // 🔴 …and THE MECHANISM, which is what a count alone cannot see here: the leg the fold executes
    // is the RESOLVED one, so there is no subquery left for `ScrollApi.scroll` to re-execute. This
    // stub intercepts `scroll`, so the second execution would happen inside the REAL scroll and
    // never reach the counter above — asserting only the count would have been vacuous (measured:
    // the mutation that discards the resolved statement leaves the count at 1).
    client.scrolled should have size 2
    client.scrolled.foreach { stmt =>
      withClue(s"the fold was handed an UNRESOLVED leg [${stmt.sql}]: ") {
        stmt match {
          case single: SingleSearch => single.hasWhereSubqueries shouldBe false
          case other                => fail(s"expected a SingleSearch, got $other")
        }
      }
    }
  }

  it should "never open a scroll for a leg the budget cannot pay for" in {
    val client = new BudgetClient(rowsPerLeg = 5)
    runWith(
      "SELECT a FROM x UNION ALL SELECT a FROM y UNION ALL SELECT a FROM z",
      Quota.Community.copy(maxQueryResults = Some(5)),
      client
    )
    // leg 1 alone spends the whole budget, so legs 2 and 3 are never executed at all
    client.scrolls should have size 1
  }

  /** 🔴 THE REGRESSION THIS STORY INTRODUCED, and the row that would have caught it.
    *
    * `cappedUnionAllRows` scrolled EVERY row-shaped leg, and `ScrollApi.scroll(statement, config)`
    * does not honour the statement's own `LIMIT` — so a branch's `LIMIT` was silently DROPPED.
    * MEASURED on real ES 8.18 over 30- and 24-document indices: `SELECT id FROM a LIMIT 3 UNION ALL
    * SELECT id FROM b` returned 54 rows where SQL says 27, and where `main` (with the #209
    * truncation still in place) returned 13. `QueryRows`, HTTP 200, `truncated = false`.
    *
    * The fixture is the mechanism, not a proxy: `BudgetClient.scroll` ignores the statement LIMIT
    * exactly as the real one does, so a leg that is scrolled yields `rowsPerLeg` and a leg that is
    * EXECUTED yields its own LIMIT. 5 vs 2 is what distinguishes the two routes.
    */
  it should "honour a branch's own LIMIT under the cap, never scroll a LIMITed leg" in {
    val client = new BudgetClient(rowsPerLeg = 5)
    val res = runWith(
      "SELECT a FROM x LIMIT 2 UNION ALL SELECT a FROM y",
      Quota.Community.copy(maxQueryResults = Some(50)),
      client
    )
    val rows = res.asInstanceOf[ElasticSuccess[QueryResult]].value match {
      case q: QueryRows => q.rows
      case other        => fail(s"expected QueryRows, got $other")
    }
    // 2 (the LIMITed leg, honoured) + 5 (the un-LIMITed leg, scrolled) — never 5 + 5.
    rows should have size 7L
    withClue("a LIMITed row leg must NOT be scrolled — scroll drops its LIMIT: ") {
      client.scrolls.map(_._1.sql) shouldBe Seq("SELECT a FROM y")
    }
    client.executed.map(_.sql) shouldBe Seq("SELECT a FROM x LIMIT 2")
  }

  /** 🔴 A branch that FAILS while the cap is being applied must fail the STATEMENT. Dropping its
    * rows and answering HTTP 200 with a short result is the silent-wrong-answer mode this whole
    * story exists to close, reintroduced one layer down — and a `case _ =>` in the fold is exactly
    * how it gets reintroduced.
    *
    * 🔴 An earlier version of this row could NOT fail for the reason it names: it relied on
    * `NopeClientApi`'s cluster-less executor, whose failure is an `ElasticFailure` caught by the
    * dedicated arm — so reinstating a `case _ => success(acc)` before the catch-all left the whole
    * core suite green (measured by the independent review). The failure is now INJECTED at the
    * client, and the assertions below name which arm answered.
    */
  it should "fail the whole statement when a capped UNION ALL branch fails, never truncate silently" in {
    val client = new BudgetClient(rowsPerLeg = 5, failExecute = true)
    val res = runWith(
      "SELECT a FROM x LIMIT 2 UNION ALL SELECT a FROM y",
      Quota.Community.copy(maxQueryResults = Some(50)),
      client
    )
    res shouldBe a[ElasticFailure]
    res.asInstanceOf[ElasticFailure].elasticError.message should include("branch blew up")
    // the LIMITed branch DID reach the client — so the failure comes from executing it, not from a
    // guard that refused the statement before anything ran
    client.executed.map(_.sql) shouldBe Seq("SELECT a FROM x LIMIT 2")
  }

  /** 🔴 WHICH result variants the cap fold can receive — and my earlier answer to that question was
    * WRONG, in the direction that leaves a branch unexercised.
    *
    * I recorded, in the code and in a commit message, that `dqlExecutor.execute` collects every
    * stream it opens and answers `QueryStructured`, so the `QueryStream` arm was unreachable. It is
    * not. `DqlRouterExecutor` routes a `SingleSearch` on `RowRoute.streams` (no LIMIT, fields
    * projected; `RowRouteSpec` pins it against the former door), and `fields` is empty only under
    * GROUP BY or windowing — so a leg with NO limit and non-empty fields is answered as
    * `QueryStream(api.scroll(single))`. The probe that "measured" the opposite only ever asked
    * about shapes satisfying that condition, which is why it agreed with me. The oracle here is the
    * ROUTER'S OWN CONDITION, computed per statement, so the row cannot agree with a wrong
    * expectation twice.
    */
  it should "pin which result variants the cap fold can actually receive" in {
    implicit val ctx: ConversionContext = NativeContext
    val client = new BudgetClient(rowsPerLeg = 5)
    def legOf(sql: String): SingleSearch = Parser(sql) match {
      case Right(st: SingleSearch) => st
      case other                   => fail(s"expected a SingleSearch, got $other")
    }
    def variantOf(sql: String): String =
      Await.result(client.dqlExecutor.execute(legOf(sql)), 10.seconds) match {
        case ElasticSuccess(v)     => v.getClass.getSimpleName
        case ElasticFailure(error) => fail(s"[$sql] failed: ${error.message}")
      }
    val shapes = Seq(
      "SELECT a FROM x LIMIT 2",
      "SELECT a FROM x LIMIT 20000",
      "SELECT COUNT(*) AS a FROM x",
      "SELECT a FROM x",
      "SELECT a, SUM(a) OVER () AS m FROM x",
      // 🔴 the shape my refutation never asked about: NOT row-shaped, no LIMIT, fields projected
      // (a window inside a calculation is no top-level window, so the statement keeps an
      // aggregation and is no window row query)
      "SELECT a, COUNT(*) OVER () * 2 AS m FROM x"
    )
    shapes.foreach { sql =>
      val leg = legOf(sql)
      val expected =
        if (!RowRoute.streams(leg)) "QueryStructured" else "QueryStream"
      withClue(s"[$sql] returnsRows=${leg.returnsRows} fields=${leg.fields.size}: ") {
        variantOf(sql) shouldBe expected
      }
    }
    // …and the set is not degenerate: BOTH variants really occur among these shapes, so a fold that
    // handled only one of them cannot pass this row by accident.
    shapes.map(variantOf).distinct.sorted shouldBe Seq("QueryStream", "QueryStructured")
    // the two shapes that used to stand here -- a column beside a plain aggregate, and a column
    // ordered by one, with no GROUP BY -- are refused by the parser now, naming the aggregate
    Seq("SELECT a, MAX(a) AS m FROM x", "SELECT a FROM x ORDER BY COUNT(*)").foreach { sql =>
      withClue(s"[$sql] ") {
        Parser(sql) match {
          case Left(error) => error.msg should include("cannot be selected beside the aggregate")
          case Right(st)   => fail(s"expected a refusal, got $st")
        }
      }
    }
  }

  /** …and the fold MATERIALISES that stream: bounded by the budget, normalised like every other
    * leg, never refused as an "unexpected result variant".
    *
    * 🔴 The fixture is `NamedRowsClient`, not `BudgetClient`, and that is the difference between a
    * test and a tautology: `BudgetClient` serves `"a" -> i` for EVERY statement whatever its
    * projection, so no leg could produce a second key and the row-shape assertion this row used to
    * carry held for any implementation at all — deleting the normalisation from the fold left it
    * GREEN.
    *
    * ⚠️ RECORDED, not asserted: where branch 1 declares a DUPLICATE output name (`SELECT amount,
    * amount`), `rowNormalizer` takes its legacy per-row path with a requested-name SET, and a leg's
    * extra columns — an internal aggregate key such as `max#m` included — survive into the rows;
    * measured on real ES 8.18, the three routes disagree on that shape. PRE-EXISTING, not
    * introduced by the row contract, and NOT fixed here: it belongs with the by-name normalisation
    * question in SoftClient4ES#354.
    */
  it should "materialise a QueryStream branch under the cap instead of failing it" in {
    val client = new NamedRowsClient
    val res = runWith(
      // leg 1 is row-shaped and un-LIMITed (that is what puts the statement on the cap path);
      // leg 2 is the `QueryStream` shape — not row-shaped, no LIMIT, fields projected (a window
      // inside a calculation; Elasticsearch refuses its `bucket_script` today, the stub serves it)
      "SELECT amount, category FROM x UNION ALL SELECT amount, COUNT(*) OVER () * 2 AS m FROM y",
      Quota.Community.copy(maxQueryResults = Some(50)),
      client
    )
    res shouldBe a[ElasticSuccess[_]]
    val rows = res.asInstanceOf[ElasticSuccess[QueryResult]].value match {
      case q: QueryRows => q.rows
      case other        => fail(s"expected QueryRows, got $other")
    }
    // both legs contributed — the stream leg was consumed, not refused (HTTP 500 before the fix)
    // and not dropped (HTTP 200 with half the rows)
    rows should have size 2
    // …and the row contract reached the STREAM leg's rows too: matched POSITIONALLY against the
    // first branch (issue #354), so its column 1 (`amount`) lands under `amount` and its column 2
    // (`m`) under `category` — the name the first branch gave column 2. A fold that skipped
    // `normalise` for this arm reddens here, and so does a by-name lookup (which answered
    // `category -> null` with the branch's own `m` trailing as an extra).
    rows.head shouldBe ListMap[String, Any]("amount" -> "amount@1", "category" -> "category@1")
    rows(1) shouldBe ListMap[String, Any]("amount" -> "amount@2", "category" -> "m@2")
  }

  /** …and the fold handles that variant end to end, with the branch LIMIT honoured. */
  it should "materialise a bounded branch under the cap, never refuse or drop it" in {
    val client = new BudgetClient(rowsPerLeg = 5)
    val res = runWith(
      "SELECT a FROM x LIMIT 20000 UNION ALL SELECT a FROM y",
      Quota.Community.copy(maxQueryResults = Some(50000)),
      client
    )
    res shouldBe a[ElasticSuccess[_]]
    val rows = res.asInstanceOf[ElasticSuccess[QueryResult]].value match {
      case q: QueryRows => q.rows
      case other        => fail(s"expected QueryRows, got $other")
    }
    // both branches contributed; neither was refused and neither was silently dropped
    rows should have size 10L
  }

  /** 🔴 F6 — the METER must fire only when the cap actually BIT. Incrementing before the run
    * recorded a cap-hit for every bounded `UNION ALL`, beside a `truncation` saying `truncated =
    * false` — the meter and the flag contradicting each other on one statement, which is
    * extensions#46's false-increment class.
    */
  it should "record NO cap-hit for a UNION ALL that fits inside the quota" in {
    val collector = new TelemetryCollector()
    val client = new BudgetClient(rowsPerLeg = 5)
    val ext = new CoreDqlExtension()
    ext.initialize(
      ConfigFactory.empty(),
      strategy(
        managerWithQuota(
          Quota.Community.copy(maxQueryResults = Some(10000)),
          LicenseType.Community
        ),
        collector
      )
    )
    val parsed = Parser("SELECT a FROM x UNION ALL SELECT a FROM y") match {
      case Right(st) => st
      case Left(e)   => fail(s"parse failed: ${e.msg}")
    }
    val res = Await.result(ext.execute(parsed, client), 10.seconds)
    val result = res.asInstanceOf[ElasticSuccess[QueryResult]].value match {
      case q: QueryRows => q
      case other        => fail(s"expected QueryRows, got $other")
    }
    // 10 rows against a 10 000 quota: the cap did not bite…
    result.rows should have size 10L
    result.truncation.map(_.truncated) shouldBe Some(false)
    // …so the meter must agree with the flag.
    capHits(collector)("max_query_results") shouldBe 0L
    // and the warning must not claim a capping that did not happen
    result.truncation.map(_.warning) shouldBe Some("")
  }

  /** Rule (1): an explicit LIMIT above the quota on ANY leg is a 402, not a silent cap — the same
    * asymmetry the single-statement rule encodes.
    */
  it should "reject a UNION ALL whose branch LIMIT exceeds the quota with 402" in {
    val client = new BudgetClient(rowsPerLeg = 5)
    val res = runWith(
      "SELECT a FROM x LIMIT 20 UNION ALL SELECT a FROM y",
      Quota.Community.copy(maxQueryResults = Some(10)),
      client
    )
    res shouldBe a[ElasticFailure]
    val err = res.asInstanceOf[ElasticFailure].elasticError
    err.statusCode shouldBe Some(402)
    err.message should include("20")
    err.message should include("10")
    // and NOTHING executed
    client.scrolls shouldBe empty
  }

  /** Rule (3), and the CONTROL for the two rows above: every leg bounded within quota executes
    * unchanged, uncapped and untruncated.
    */
  it should "leave a UNION ALL whose legs are all within quota alone" in {
    val (client, res) = run(
      "SELECT a FROM x LIMIT 5 UNION ALL SELECT a FROM y LIMIT 5",
      Quota.Community.copy(maxQueryResults = Some(10))
    )
    res shouldBe a[ElasticSuccess[_]]
    truncationOf(res) shouldBe None
    client.scrolledStatement.get() shouldBe null
  }

  /** 🔴 The suppressed-leg discipline: a derived leg whose BODY is a `UNION ALL` is executed by the
    * relational engine through `gateway.run` under `ResultCapContext.suppressed`. Capping it here
    * would truncate a JOIN INPUT, not a user-visible result.
    */
  it should "NOT cap a UNION ALL executed as a suppressed join leg" in {
    val collector = new TelemetryCollector
    val client = new BudgetClient(rowsPerLeg = 5)
    val ext = new CoreDqlExtension()
    ext.initialize(
      ConfigFactory.empty(),
      strategy(
        managerWithQuota(Quota.Community.copy(maxQueryResults = Some(7)), LicenseType.Community),
        collector
      )
    )
    val parsed = Parser("SELECT a FROM x UNION ALL SELECT a FROM y") match {
      case Right(st) => st
      case Left(e)   => fail(s"parse failed: ${e.msg}")
    }
    val res = ResultCapContext.suppressed {
      Await.result(ext.execute(parsed, client), 10.seconds)
    }
    res shouldBe a[ElasticSuccess[_]]
    truncationOf(res) shouldBe None
    capHits(collector)("max_query_results") shouldBe 0L
  }

  it should "reject INSERT ... SELECT and CTAS carrying a set operation, and claim them" in {
    Seq(
      "INSERT INTO target SELECT a FROM t EXCEPT SELECT a FROM u",
      "CREATE TABLE target AS SELECT a FROM t INTERSECT SELECT a FROM u"
    ).foreach { sql =>
      val (client, res) = run(sql, Quota.Community)
      withClue(s"[$sql] ") {
        res shouldBe a[ElasticFailure]
        val err = res.asInstanceOf[ElasticFailure].elasticError
        err.statusCode shouldBe Some(400)
        err.message should include("A set operation")
        client.scrolledStatement.get() shouldBe null
        client.searchedStatement.get() shouldBe null
      }
    }
  }

  it should "reject INSERT ... SELECT and CTAS carrying a derived table, and claim them" in {
    Seq(
      "INSERT INTO target SELECT COL FROM (SELECT 1 AS COL) AS d",
      "CREATE TABLE target AS SELECT COL FROM (SELECT 1 AS COL) AS d"
    ).foreach { sql =>
      val (client, res) = run(sql, Quota.Community)
      withClue(s"[$sql] ") {
        res shouldBe a[ElasticFailure]
        res.asInstanceOf[ElasticFailure].elasticError.statusCode shouldBe Some(400)
        client.scrolledStatement.get() shouldBe null
        client.searchedStatement.get() shouldBe null
      }
    }
    val ext = new CoreDqlExtension()
    def parsed(sql: String) = Parser(sql) match {
      case Right(s) => s
      case Left(e)  => fail(s"parse failed: ${e.msg}")
    }
    ext.canHandle(parsed("INSERT INTO target SELECT COL FROM (SELECT 1 AS COL) AS d")) shouldBe true
    ext.canHandle(
      parsed("CREATE TABLE target AS SELECT COL FROM (SELECT 1 AS COL) AS d")
    ) shouldBe true
  }

  it should "still execute a plain statement — the guard did not widen past closure shapes" in {
    val (client, res) = run("SELECT a FROM t LIMIT 5", Quota.Community)
    res shouldBe a[ElasticSuccess[_]]
    client.searchedStatement.get() should not be null
  }

  // ---- a failing UNION ALL branch under the licensed cap answers a handled failure ----

  /** A client whose `UNION ALL` branch fails the ways a real branch fails under the cap: the
    * branch's scroll stream fails (an Elasticsearch 4xx on a search page, a shard failure, a window
    * computation failure all arrive this way), `scroll` itself throws, or a row mapper throws while
    * the branch's rows are kept (a set-operation reader that cannot read a value). Every other
    * branch serves one row. `failedScrolls` records the failing branch's scroll with its config, so
    * each row can say WHICH arm of the fold it reached.
    */
  private class FailingBranchClient(
    failing: SingleSearch => Boolean,
    failure: () => Throwable,
    synchronously: Boolean = false,
    throwingMapper: Boolean = false,
    throwingSeam: Option[Throwable] = None
  ) extends NopeClientApi {
    override protected def logger: Logger = testLogger

    @volatile var failedScrolls: Seq[(SearchStatement, ScrollConfig)] = Seq.empty
    @volatile var seamThread: Option[Thread] = None

    /** The cross-branch seam, which the cap path calls on the CALLER's thread before any `Future`
      * exists. When `throwingSeam` is set it throws there, as a seam whose WHERE subquery fails
      * synchronously would.
      */
    override private[client] def resolveWithSchema(
      multiple: app.softnetwork.elastic.sql.query.MultiSearch
    ): ElasticResult[app.softnetwork.elastic.sql.query.MultiSearch] =
      throwingSeam match {
        case Some(t) =>
          seamThread = Some(Thread.currentThread())
          throw t
        case None => super.resolveWithSchema(multiple)
      }

    /** SCHEMA-2 (D13) -- the production routes open a stream through `scrollWithSchema`. */
    override private[client] def scrollWithSchema(
      statement: app.softnetwork.elastic.sql.query.SearchStatement,
      config: app.softnetwork.elastic.client.scroll.ScrollConfig
    )(implicit
      system: akka.actor.ActorSystem,
      context: app.softnetwork.elastic.client.ConversionContext
    ): (
      Option[app.softnetwork.elastic.client.ResultSchema],
      akka.stream.scaladsl.Source[
        (
          scala.collection.immutable.ListMap[String, Any],
          app.softnetwork.elastic.client.scroll.ScrollMetrics
        ),
        akka.NotUsed
      ]
    ) = None -> scroll(statement, config)

    override def scroll(
      statement: SearchStatement,
      config: ScrollConfig = ScrollConfig()
    )(implicit
      system: ActorSystem,
      context: ConversionContext
    ): Source[(ListMap[String, Any], ScrollMetrics), NotUsed] =
      statement match {
        case s: SingleSearch if failing(s) =>
          synchronized { failedScrolls = failedScrolls :+ ((statement, config)) }
          if (synchronously) throw failure()
          else Source.failed(failure())
        case _ =>
          Source.single((ListMap[String, Any]("a" -> 1), ScrollMetrics()))
      }

    override private[client] def unionAllRowMappers(
      multiple: app.softnetwork.elastic.sql.query.MultiSearch
    )(implicit context: ConversionContext): Seq[ListMap[String, Any] => ListMap[String, Any]] =
      if (throwingMapper)
        multiple.requests.map(_ =>
          (_: ListMap[String, Any]) =>
            throw new IllegalArgumentException("Conversion Error: Could not read 'x' as DATE")
        )
      else super.unionAllRowMappers(multiple)
  }

  private def fromY(s: SingleSearch): Boolean = s.sql.contains("FROM y")

  /** The statement's outcome under the Community cap. The `Future` must SUCCEED with an
    * `ElasticFailure`: a failed `Future`, or a throw from `execute` itself, is the escape.
    */
  private def handledFailureOf(sql: String, client: ElasticClientApi): ElasticError = {
    val parsed = Parser(sql) match {
      case Right(s) => s
      case Left(e)  => fail(s"parse failed: ${e.msg}")
    }
    val ext = newExtension(Quota.Community.copy(maxQueryResults = Some(50)), LicenseType.Community)
    scala.util.Try(Await.result(ext.execute(parsed, client), 10.seconds)) match {
      case scala.util.Success(ElasticFailure(error)) => error
      case scala.util.Success(other) => fail(s"expected a handled ElasticFailure, got $other")
      case scala.util.Failure(t) =>
        fail(s"the branch failure escaped execute: ${t.getClass.getName}: ${t.getMessage}")
    }
  }

  behavior of "CoreDqlExtension UNION ALL branch-failure boundary"

  it should "answer a handled 500 when a scrolled branch's stream fails" in {
    val client =
      new FailingBranchClient(fromY, () => new RuntimeException("boom"))
    val error = handledFailureOf("SELECT a FROM x UNION ALL SELECT a FROM y", client)
    error.statusCode shouldBe Some(500)
    error.operation shouldBe Some("dql")
    error.message should include("boom")
    error.message should startWith("UNION ALL failed: ")
    // the scroll ARM of the fold took it: the branch was scrolled bounded by the budget
    client.failedScrolls.map(_._2.maxDocuments.isDefined) shouldBe Seq(true)
  }

  /** …answered as `GatewayApi.run` answers an `ElasticError` raised by a DQL statement: its status,
    * message and cause kept, the operation relabelled `dql`.
    */
  it should "keep a status-bearing ElasticError a scrolled branch's stream fails with" in {
    val rootCause = new RuntimeException("illegal_argument_exception")
    val esError = ElasticError(
      message = "Fielddata is disabled on [v]",
      cause = Some(rootCause),
      statusCode = Some(400),
      operation = Some("search")
    )
    val client = new FailingBranchClient(fromY, () => esError)
    val error = handledFailureOf("SELECT a FROM x UNION ALL SELECT a FROM y", client)
    error.statusCode shouldBe Some(400)
    error.message shouldBe "Fielddata is disabled on [v]"
    error.cause.exists(_ eq rootCause) shouldBe true
    error.operation shouldBe Some("dql")
    client.failedScrolls should have size 1
  }

  it should "answer a handled failure when a QueryStream branch's stream fails" in {
    val client =
      new FailingBranchClient(fromY, () => new RuntimeException("window computation failed"))
    val error = handledFailureOf(
      // leg 1 is row-shaped and un-LIMITed (the cap path); leg 2 is the `QueryStream` shape: not
      // row-shaped, no LIMIT, fields projected (a window inside a calculation, whose stream
      // Elasticsearch fails today with a 400 -- this arm is where that failure lands)
      "SELECT amount, category FROM x UNION ALL SELECT amount, COUNT(*) OVER () * 2 AS m FROM y",
      client
    )
    error.statusCode shouldBe Some(500)
    error.operation shouldBe Some("dql")
    error.message should include("window computation failed")
    // the QueryStream ARM took it: the executor's own scroll, with no budget in its config
    client.failedScrolls.map(_._2.maxDocuments) shouldBe Seq(None)
  }

  it should "answer a handled failure when a row mapper throws while a branch's rows are kept" in {
    val client =
      new FailingBranchClient(_ => false, () => fail("no branch fails"), throwingMapper = true)
    val error = handledFailureOf("SELECT a FROM x UNION ALL SELECT a FROM y", client)
    error.statusCode shouldBe Some(500)
    error.operation shouldBe Some("dql")
    error.message should include("Conversion Error: Could not read")
    error.cause.map(_.getClass) shouldBe Some(classOf[IllegalArgumentException])
  }

  it should "answer a handled failure when a branch's scroll throws synchronously" in {
    val client = new FailingBranchClient(
      fromY,
      () => new IllegalStateException("scroll could not be opened"),
      synchronously = true
    )
    val error = handledFailureOf("SELECT a FROM x UNION ALL SELECT a FROM y", client)
    error.statusCode shouldBe Some(500)
    error.operation shouldBe Some("dql")
    error.message should include("scroll could not be opened")
    client.failedScrolls should have size 1
  }

  /** The SYNCHRONOUS half. Every row above fails inside a `Future` (the fold's `flatMap` captures
    * even a synchronous `scroll` throw), so the `recover` alone answers them. Here the throw
    * happens before any `Future` exists, on the thread that called `execute`: only the `catch`
    * answers it.
    */
  it should "answer a handled failure when the seam throws on the caller's thread" in {
    val seamFailure = new IllegalStateException("subquery could not be resolved")
    val client =
      new FailingBranchClient(
        _ => false,
        () => fail("no branch runs"),
        throwingSeam = Some(seamFailure)
      )
    val caller = Thread.currentThread()
    val error = handledFailureOf("SELECT a FROM x UNION ALL SELECT a FROM y", client)
    // the throw really happened before any Future: on the caller's thread, and no branch ran
    client.seamThread shouldBe Some(caller)
    client.failedScrolls shouldBe empty
    error.statusCode shouldBe Some(500)
    error.operation shouldBe Some("dql")
    error.message should include("subquery could not be resolved")
    error.cause.exists(_ eq seamFailure) shouldBe true
  }

  // ---- Story P0.6: QueryResults cap-hit recorded on BOTH reject branches ----

  behavior of "CoreDqlExtension cap-hit instrumentation (P0.6)"

  private def runWithCollector(
    sql: String,
    quota: Quota,
    tier: LicenseType,
    suppress: Boolean = false
  ): (TelemetryCollector, ElasticResult[QueryResult]) = {
    val parsed = Parser(sql) match {
      case Right(s) => s
      case Left(e)  => fail(s"parse failed: ${e.msg}")
    }
    val collector = new TelemetryCollector
    val client = new RecordingClient()
    val ext = new CoreDqlExtension()
    ext.initialize(ConfigFactory.empty(), strategy(managerWithQuota(quota, tier), collector))
    val res =
      if (suppress)
        ResultCapContext.suppressed(Await.result(ext.execute(parsed, client), 5.seconds))
      else Await.result(ext.execute(parsed, client), 5.seconds)
    (collector, res)
  }

  private def capHits(c: TelemetryCollector): Map[String, Long] =
    c.collect(MetricsApi.Noop).capHitsByKind

  it should "increment the QueryResults cap-hit on the explicit-LIMIT 402 branch" in {
    val (collector, res) =
      runWithCollector("SELECT a FROM idx LIMIT 20000", Quota.Community, LicenseType.Community)
    res shouldBe a[ElasticFailure]
    res.asInstanceOf[ElasticFailure].elasticError.statusCode shouldBe Some(402)
    capHits(collector)("max_query_results") shouldBe 1L
    // no other bucket bumped
    capHits(collector)("max_joins") shouldBe 0L
    capHits(collector)("max_clusters") shouldBe 0L
    capHits(collector)("max_materialized_views") shouldBe 0L
  }

  it should "increment the QueryResults cap-hit on the P0.5 no-LIMIT truncation branch (OQ-2)" in {
    val (collector, res) =
      runWithCollector("SELECT a, b FROM idx", Quota.Community, LicenseType.Community)
    res shouldBe a[ElasticSuccess[_]]
    truncationOf(res).map(_.truncated) shouldBe Some(true)
    capHits(collector)("max_query_results") shouldBe 1L
  }

  it should "NOT increment any cap-hit when an explicit LIMIT is within quota" in {
    val (collector, res) =
      runWithCollector("SELECT a FROM idx LIMIT 50", Quota.Community, LicenseType.Community)
    res shouldBe a[ElasticSuccess[_]]
    capHits(collector).values.toSet shouldBe Set(0L)
  }

  it should "NOT increment a cap-hit when a no-LIMIT query is a suppressed JOIN leg" in {
    val (collector, res) =
      runWithCollector(
        "SELECT a, b FROM idx",
        Quota.Community,
        LicenseType.Community,
        suppress = true
      )
    res shouldBe a[ElasticSuccess[_]]
    capHits(collector).values.toSet shouldBe Set(0L)
  }

  it should "NOT increment a cap-hit for an unlimited (Enterprise) no-LIMIT query" in {
    val (collector, res) =
      runWithCollector("SELECT a, b FROM idx", Quota.Enterprise, LicenseType.Enterprise)
    res shouldBe a[ElasticSuccess[_]]
    capHits(collector).values.toSet shouldBe Set(0L)
  }

  // ---- Story 20.9 / issue #251: FROM-less SELECT takes the no-cap arm (AC 9) ----

  behavior of "CoreDqlExtension FROM-less handshake routing (story 20.9)"

  it should "route a FromlessSelect down the structural no-cap arm — no quota, no cap-hit, never scroll" in {
    // Pinned so a future cap refactor cannot silently start metering handshakes: FromlessSelect
    // is neither SingleSearch nor SelectStatement, so checkQuotasAndExecute must fall through to
    // `case _ => client.dqlExecutor.execute(dql)` — no cap applied, no CapHitKind.QueryResults
    // increment. The INTERNAL rewrite then executes BELOW this seam as an ordinary SingleSearch
    // carrying its own LIMIT 1 (never re-capped, never re-metered, can never reach scroll).
    val parsed = Parser("SELECT 1") match {
      case Right(s) => s
      case Left(e)  => fail(s"parse failed: ${e.msg}")
    }
    val collector = new TelemetryCollector
    val client = new RecordingClient()
    val ext = new CoreDqlExtension()
    ext.initialize(
      ConfigFactory.empty(),
      strategy(managerWithQuota(Quota.Community, LicenseType.Community), collector)
    )
    val res = Await.result(ext.execute(parsed, client), 5.seconds)

    res shouldBe a[ElasticSuccess[_]] // RecordingClient's canned searchAsync answers the rewrite
    // never the scroll path — the rewrite's own LIMIT 1 keeps requiresScrollPaging false
    client.scrolledStatement.get() shouldBe null
    client.scrolledConfig.get() shouldBe null
    // what reached the search seam is the INTERNAL rewrite: handshake index, LIMIT 1 — proof the
    // statement crossed the extension seam uncapped and the rewrite was built below it
    client.searchedStatement.get() match {
      case s: SingleSearch =>
        s.from.tables.map(_.name) shouldBe Seq(GatewayApi.HandshakeIndex)
        s.limit shouldBe Some(Limit(1, None))
      case other => fail(s"expected the handshake rewrite via searchAsync, got $other")
    }
    // no cap-hit of ANY kind
    capHits(collector).values.toSet shouldBe Set(0L)
  }
}
