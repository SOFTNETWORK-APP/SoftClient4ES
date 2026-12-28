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

package app.softnetwork.elastic

import akka.actor.ActorSystem
import app.softnetwork.elastic.sql.function.aggregate._
import app.softnetwork.elastic.sql.query.{SQLAggregation, SingleSearch}
import com.typesafe.scalalogging.LazyLogging
import org.slf4j.Logger

import java.nio.charset.StandardCharsets
import java.util.Base64
import java.util.concurrent.TimeUnit
import scala.collection.immutable.ListMap
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration._
import scala.language.{implicitConversions, reflectiveCalls}

/** Created by smanciot on 30/06/2018.
  */
package object client extends SerializationApi {

  /** Type alias for JSON query
    */
  type JSONQuery = String

  /** Elastic response case class
    * @param sql
    *   - the SQL query if any
    * @param query
    *   - the JSON query
    * @param results
    *   - the results as a sequence of rows
    * @param fieldAliases
    *   - the field aliases used
    * @param aggregations
    *   - the aggregations expected
    * @param schema
    *   - the statement's result schema, declared before any row (SCHEMA-2); `None` where none is
    *     known
    */
  case class ElasticResponse(
    sql: Option[String] = None,
    query: JSONQuery,
    results: Seq[ListMap[String, Any]],
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, ClientAggregation],
    schema: Option[ResultSchema] = None
  )

  sealed trait ElasticAuthMethod {

    /** Create Authorization header value based on credentials
      * @param elasticCredentials
      *   - the elasticsearch credentials
      * @return
      *   - the Authorization header value
      */
    def createAuthHeader(elasticCredentials: ElasticCredentials): String
  }

  case object BasicAuth extends ElasticAuthMethod {

    /** Create Basic Authorization header value based on credentials
      * @param elasticCredentials
      *   - the elasticsearch credentials
      * @return
      *   - the Basic Authorization header value
      */
    def createAuthHeader(elasticCredentials: ElasticCredentials): String = {
      if (elasticCredentials.username.isEmpty || elasticCredentials.password.isEmpty) {
        throw new IllegalArgumentException(
          "Basic auth requires non-empty username and password"
        )
      }
      import elasticCredentials._
      val credentials = s"$username:$password"
      val encoded = Base64.getEncoder.encodeToString(
        credentials.getBytes(StandardCharsets.UTF_8)
      )
      s"Basic $encoded"
    }
  }

  case object ApiKeyAuth extends ElasticAuthMethod {

    /** Create API Key Authorization header value based on credentials
      * @param elasticCredentials
      *   - the elasticsearch credentials
      * @return
      *   - the API Key Authorization header value
      */
    def createAuthHeader(elasticCredentials: ElasticCredentials): String = {
      val encodedApiKey = elasticCredentials.encodedApiKey.getOrElse {
        throw new IllegalArgumentException("API Key auth requires non-empty apiKey")
      }
      s"ApiKey $encodedApiKey"
    }
  }

  case object BearerTokenAuth extends ElasticAuthMethod {

    /** Create Bearer Token Authorization header value based on credentials
      * @param elasticCredentials
      *   - the elasticsearch credentials
      * @return
      *   - the Bearer Token Authorization header value
      */
    def createAuthHeader(elasticCredentials: ElasticCredentials): String = {
      val bearerToken = elasticCredentials.bearerToken.getOrElse {
        throw new IllegalArgumentException("Bearer token auth requires non-empty bearerToken")
      }
      s"Bearer $bearerToken"
    }
  }

  case object NoAuth extends ElasticAuthMethod {

    /** Create empty Authorization header value
      * @param elasticCredentials
      *   - the elasticsearch credentials
      * @return
      *   - an empty Authorization header value
      */
    def createAuthHeader(elasticCredentials: ElasticCredentials): String = {
      ""
    }
  }

  object ElasticAuthMethod {
    def fromCredentials(credentials: ElasticCredentials): Option[ElasticAuthMethod] = {
      if (credentials.apiKey.exists(_.nonEmpty)) {
        Some(ApiKeyAuth)
      } else if (credentials.bearerToken.exists(_.nonEmpty)) {
        Some(BearerTokenAuth)
      } else if (credentials.username.nonEmpty && credentials.password.nonEmpty) {
        Some(BasicAuth)
      } else {
        None
      }
    }

    def apply(method: String): Option[ElasticAuthMethod] = method.toLowerCase match {
      case "basic"  => Some(BasicAuth)
      case "apikey" => Some(ApiKeyAuth)
      case "bearer" => Some(BearerTokenAuth)
      case "noauth" => Some(NoAuth)
      case _        => None
    }
  }

  /** Elastic connection credentials
    * @param scheme
    *   - the connection scheme (http or https)
    * @param host
    *   - the elasticsearch host
    * @param port
    *   - the elasticsearch port
    * @param method
    *   - the authentication method (basic, apikey, bearer)
    * @param username
    *   - the elasticsearch username
    * @param password
    *   - the elasticsearch password
    * @param apiKey
    *   - the elasticsearch api key
    * @param bearerToken
    *   - the elasticsearch bearer token
    */
  case class ElasticCredentials(
    scheme: String = "http",
    host: String = "localhost",
    port: Int = 9200,
    method: Option[String] = None,
    username: String = "",
    password: String = "",
    apiKey: Option[String] = None,
    bearerToken: Option[String] = None
  ) extends LazyLogging {
    lazy val url = s"$scheme://$host:$port"

    lazy val authMethod: Option[ElasticAuthMethod] = {
      method.flatMap(ElasticAuthMethod(_)).orElse {
        ElasticAuthMethod.fromCredentials(this)
      }
    }

    /** Get encoded API Key for Authorization header */
    lazy val encodedApiKey: Option[String] = {
      apiKey.map { key =>
        if (key.contains(":")) {
          // Format "id:api_key" -> encode to Base64
          Base64.getEncoder.encodeToString(key.getBytes(StandardCharsets.UTF_8))
        } else {
          // Already encoded
          key
        }
      }
    }

    def isBasicAuth: Boolean = authMethod.contains(BasicAuth)

    def isApiKeyAuth: Boolean = authMethod.contains(ApiKeyAuth)

    def isBearerTokenAuth: Boolean = authMethod.contains(BearerTokenAuth)

    /** Validate credentials based on selected auth method */
    def validate(): Either[String, Unit] = {
      authMethod match {
        case Some(BasicAuth) =>
          if (username.isEmpty || password.isEmpty) {
            Left("Basic auth requires non-empty username and password")
          } else {
            Right(())
          }
        case Some(ApiKeyAuth) =>
          if (apiKey.forall(_.isEmpty)) {
            Left("API Key auth requires non-empty apiKey")
          } else {
            Right(())
          }
        case Some(BearerTokenAuth) =>
          if (bearerToken.forall(_.isEmpty)) {
            Left("Bearer token auth requires non-empty bearerToken")
          } else {
            Right(())
          }
        case _ =>
          Right(()) // No auth needed
      }
    }

  }

  /** Elastic query wrapper
    * @param query
    *   - the elasticsearch JSON query
    * @param indices
    *   - the target indices
    * @param types
    *   - the target types @deprecated types are deprecated in ES 7+
    * @param sql
    *   - the optional SQL query for reference
    * @param explodeNested
    *   - whether to explode nested fields in the results
    */
  case class ElasticQuery(
    query: JSONQuery,
    indices: Seq[String],
    types: Seq[String] = Seq.empty,
    sql: Option[String] = None,
    explodeNested: Boolean = true
  ) {
    override def toString: String = s"""ElasticQuery:
        |  Indices: ${indices.mkString(",")}
        |  Types: ${types.mkString(",")}
        |  SQL: ${sql.getOrElse("")}
        |  Query: $query
        |  Explode Nested: $explodeNested
        |""".stripMargin
  }

  case class ElasticQueries(
    queries: List[ElasticQuery],
    sql: Option[String] = None,
    explodeNested: Boolean = true
  ) {
    val multiQuery: String = queries.map(_.query).mkString("\n")

    val sqlQuery: String = sql
      .orElse(
        Option(queries.flatMap(_.sql).mkString("\nUNION ALL\n"))
      )
      .getOrElse("")

    override def toString: String = s"""
        |ElasticQueries:
        |  SQL: ${sql.getOrElse(sqlQuery)}
        |  Multiquery: $multiQuery
        |""".stripMargin
  }

  /** What ONE branch of a `UNION ALL` needs to build ITS OWN rows, before those rows take the
    * result's column names (issue #354).
    *
    * `_msearch` answers with one response per branch, and every one of them used to be parsed with
    * the FIRST branch's aliases, projection and nested-hits mapping — so a branch that named its
    * columns differently lost its values to a by-name lookup, and a branch with its own nested
    * mapping was flattened by another branch's. The per-leg route never had that problem: it
    * executes each branch through `search(leg)`, which uses that branch's own everything by
    * construction. This carries the same four inputs to the one-shot route, so the two routes agree
    * because they do the same thing, not because one was taught to imitate the other.
    *
    * @param fieldAliases
    *   the BRANCH's `source field -> alias` map
    * @param fields
    *   the BRANCH's declared output names, in SELECT order — or, for an opaque `SELECT *` branch
    *   that declares none, the FIRST branch's names, which keeps the only matching an opaque
    *   projection admits (by name)
    * @param nestedHits
    *   the BRANCH's `JOIN UNNEST` mappings
    * @param aggregations
    *   the BRANCH's aggregations, planned from the branch's OWN SQL aggregations — the plan that
    *   built its request. A plan made once from the branches' MERGED map (which keeps the LAST
    *   branch's aggregation per name) told a branch to read an aggregation its request had merged
    *   into another, or never emitted: the column came back NULL with HTTP 200.
    * @param converters
    *   aligned with `fields`: how the BRANCH's value at each position reaches the type the result
    *   gives that column (`SetOperationValues`), `null` where it already has it -- `None` for a
    *   branch with nothing to convert, which is every branch of a statement whose columns agree
    * @param context
    *   how the BRANCH's rows are read: the context its own search reads them with (`SchemaColumns`,
    *   each value by its declared type) -- `None` for the caller's own
    */
  case class LegProjection(
    fieldAliases: ListMap[String, String],
    fields: Seq[String],
    nestedHits: Map[String, Seq[(String, String)]],
    aggregations: ListMap[String, ClientAggregation],
    converters: Option[Array[Any => Any]] = None,
    context: Option[ConversionContext] = None,
    // SCHEMA-17 (A-165 N): a leg matched BY NAME (the first branch is `SELECT *`) converts each
    // value of a column whose legs disagree to the column's type, applied to each row it builds
    rows: Option[ListMap[String, Any] => ListMap[String, Any]] = None
  )

  /** Retry configuration
    */
  case class RetryConfig(
    maxRetries: Int = 3,
    initialDelay: FiniteDuration = 1.second,
    maxDelay: FiniteDuration = 10.seconds,
    backoffFactor: Double = 2.0
  )

  /** Retry logic with exponential backoff
    */
  // Passer le scheduler en paramètre implicite
  private[client] def retryWithBackoff[T](config: RetryConfig)(
    operation: => Future[T]
  )(implicit
    system: ActorSystem,
    logger: Logger
  ): Future[T] = {
    implicit val ec: ExecutionContext = system.dispatcher
    val scheduler = system.scheduler
    def attempt(retriesLeft: Int, delay: FiniteDuration): Future[T] = {
      operation.recoverWith {
        case ex if retriesLeft > 0 && isRetriableError(ex) =>
          logger.warn(s"Retrying after failure ($retriesLeft retries left): ${ex.getMessage}")
          akka.pattern.after(delay, scheduler) {
            val nextDelay = FiniteDuration(
              (delay * config.backoffFactor).min(config.maxDelay).toMillis,
              TimeUnit.MILLISECONDS
            )
            attempt(retriesLeft - 1, nextDelay)
          }
      }
    }
    attempt(config.maxRetries, config.initialDelay)
  }

  /** Determine if an error is retriable
    */
  private[client] def isRetriableError(ex: Throwable): Boolean = ex match {
    case _: java.net.SocketTimeoutException => true
    case _: java.io.IOException             => true
    // case _: TransportException => true
    case _ => false
  }

  /** End-of-stream decision for one scroll / `search_after` page (SoftClient4ES#241, #217).
    *
    * The stream ends on the RAW page, never on the converted rows. A page that carried raw hits but
    * produced no rows is a silently dropped page: ending the stream there surfaces a truncated
    * result set as a SUCCESSFUL one — the defect class of #205 / #207 / #209 / #224 / #238.
    *
    * A non-empty `rows` always continues, so aggregation-shaped pages — which legitimately produce
    * rows with zero raw hits — are unaffected. Note this is deliberately a structural invariant
    * rather than a reproduced defect path: `ElasticConversion.jsonToRows` yields one row per hit on
    * every branch that sees a non-empty `hits.hits`, so no shape reaches the failure arm today. It
    * exists so that a future converter change — a filtering context, a per-row validation, a new
    * client — cannot re-introduce silent truncation without failing loudly first.
    *
    * The exception type is load-bearing: [[isRetriableError]] retries `IOException` /
    * `SocketTimeoutException`, and a retried page failure would re-poll a spent scroll cursor,
    * which SKIPS rows. `IllegalStateException` is not retriable and propagates to the stream.
    *
    * @param rows
    *   number of converted rows the page produced
    * @param rawHits
    *   number of raw hits the page carried
    * @param page
    *   description of the page, used in the failure message (by-name: built only on failure)
    * @return
    *   true when the page legitimately ends the stream
    */
  private[client] def endOfScrollPage(rows: Int, rawHits: Int, page: => String): Boolean =
    if (rows > 0) false
    else if (rawHits > 0)
      throw new IllegalStateException(
        s"$page carried $rawHits hit(s) but produced no rows — refusing to end the stream on a " +
        "silently dropped page"
      )
    else true

  /** Aggregation types
    */
  object AggregationType extends Enumeration {
    type AggregationType = Value
    val Count, Min, Max, Avg, Sum, FirstValue, LastValue, ArrayAgg,
    // Ranking-style window functions. Each top_hits hit gets a per-row
    // ordinal computed Scala-side by the searchWithWindowEnrichment
    // pipeline (RankingKind in function.aggregate); the ordinal is then
    // injected into the base-query row by (partitionKey, _id) lookup.
    RowNumber, Rank, DenseRank,
    // STDDEV / VARIANCE family — all back the same ES `extended_stats`
    // aggregation; the specific result key is carried separately on
    // ClientAggregation.aggResultField so extractMetrics knows which
    // field to project from the response.
    Stddev, StddevSamp, StddevPop, Variance, VarSamp, VarPop,
    // PERCENTILE_CONT / PERCENTILE_DISC — both back the ES `percentiles`
    // aggregation; the requested percentile key (e.g. "99.0") is carried on
    // ClientAggregation.aggResultField and projected from the response `values`.
    PercentileCont, PercentileDisc,
    // Arithmetic over aggregates (`MAX(x) - MIN(x) AS d`) — an ES `bucket_script` pipeline
    // aggregation whose result is a plain `value` node (issue #54, BIDC-2).
    BucketScript = Value
  }

  /** Client Aggregation
    * @param aggName
    *   - the name of the aggregation
    * @param aggType
    *   - the type of the aggregation
    * @param distinct
    *   - when the aggregation is multivalued define if its values should be returned distinct or
    *     not
    * @param sourceField
    *   - the source field of the aggregation
    * @param windowing
    *   - whether the aggregation is a window function with partitioning
    * @param bucketPath
    *   - the bucket path for pipeline aggregations
    */
  case class ClientAggregation(
    aggName: String,
    aggType: AggregationType.AggregationType,
    distinct: Boolean,
    sourceField: String,
    windowing: Boolean,
    bucketPath: String,
    bucketRoot: String,
    auxiliary: Boolean = false,
    // Response field projected from a multi-key ES aggregation (currently
    // `extended_stats` — e.g. "std_deviation_sampling", "variance"). The
    // un-suffixed "std_deviation"/"variance" keys are the population values
    // (ES 6+); the "_sampling" keys are the sample values (ES 7.7+).
    // None for plain `value`-style metrics.
    aggResultField: Option[String] = None,
    // When several percentile columns coalesce into one ES `percentiles`
    // aggregation, the delegates name the shared response node here (the owner
    // column's aggName). extractMetrics reads `values[aggResultField]` from that
    // node for the delegate column. None ⇒ this column reads its own node.
    sourceAgg: Option[String] = None,
    // A `MIN` / `MAX` that answers a date or a timestamp (`SQLAggregation.temporal`): its value is
    // the `value_as_string` Elasticsearch formats, and a group with no value answers NULL.
    temporal: Boolean = false,
    // The aggregation whose `value_count` this one's NULL is read from, when it shares the count
    // of another aggregate of the same expression (`SQLAggregation.valueCountOwner`). None ⇒ its
    // own.
    valueCountOwner: Option[String] = None,
    // TF-2d (D11) -- an `ARRAY_AGG` with no inline LIMIT (`ArrayAgg.completeList`): it answers
    // every value of its partition or group, so a `top_hits` that holds fewer than its total fails
    // loudly (`ElasticConversion.extractAllTopHitsWith`) instead of answering a truncated list.
    completeList: Boolean = false
  ) {
    def multivalued: Boolean =
      aggType == AggregationType.ArrayAgg ||
      // Ranking windows return a per-row stream from the underlying
      // top_hits sub-aggregation; the enrichment pipeline consumes the
      // list to compute ordinals (Scala-side) and look them up by _id.
      aggType == AggregationType.RowNumber ||
      aggType == AggregationType.Rank ||
      aggType == AggregationType.DenseRank
    def singleValued: Boolean = !multivalued

    /** ANSI: an aggregate computed over ZERO input rows is NULL — with two deliberate exceptions.
      *
      *   - `COUNT` is 0, never NULL. That is ANSI's own rule and it is the single most damaging
      *     thing to get backwards here, so it is stated first.
      *   - `SUM` keeps Elasticsearch's own answer, `0.0`. RECORDED DECISION (story 22.2, Winston):
      *     ANSI says NULL, but the `sum` aggregation returns `0.0` over no documents on EVERY
      *     supported major (measured on 6.8, 7.17, 8.18 and 9.0), so passing it through reports
      *     what the engine computed instead of inventing a different value; synthesising NULL would
      *     mean overriding the engine on every major and silently flipping `SUM` from `0` to NULL
      *     for every existing consumer — a far larger blast radius than the defect being fixed. The
      *     divergence from ANSI is documented rather than papered over.
      *
      * Everything else — `MIN`, `MAX`, `AVG`, the STDDEV/VARIANCE family, the percentile family and
      * `bucket_script` arithmetic over them — is unambiguous: Elasticsearch answers `null` and so
      * must we.
      */
    def nullOverEmptyInput: Boolean = aggType match {
      case AggregationType.Count | AggregationType.Sum => false
      case _                                           => singleValued
    }

    def ranking: Boolean =
      aggType == AggregationType.RowNumber ||
      aggType == AggregationType.Rank ||
      aggType == AggregationType.DenseRank
  }

  implicit def sqlAggregationToClientAggregation(agg: SQLAggregation): ClientAggregation = {
    val aggType = agg.aggType match {
      case COUNT         => AggregationType.Count
      case MIN           => AggregationType.Min
      case MAX           => AggregationType.Max
      case AVG           => AggregationType.Avg
      case SUM           => AggregationType.Sum
      case STDDEV        => AggregationType.Stddev
      case STDDEV_SAMP   => AggregationType.StddevSamp
      case STDDEV_POP    => AggregationType.StddevPop
      case VARIANCE      => AggregationType.Variance
      case VAR_SAMP      => AggregationType.VarSamp
      case VAR_POP       => AggregationType.VarPop
      case _: FirstValue => AggregationType.FirstValue
      case _: LastValue  => AggregationType.LastValue
      case _: ArrayAgg   => AggregationType.ArrayAgg
      case _: CountAgg   => AggregationType.Count
      case _: MinAgg     => AggregationType.Min
      case _: MaxAgg     => AggregationType.Max
      case _: AvgAgg     => AggregationType.Avg
      case _: SumAgg     => AggregationType.Sum
      case _: RowNumber  => AggregationType.RowNumber
      case _: Ranking    => AggregationType.Rank
      case _: DenseRank  => AggregationType.DenseRank
      case e: ExtendedStatsAgg =>
        e.kind match {
          case ExtendedStatsKind.Stddev     => AggregationType.Stddev
          case ExtendedStatsKind.StddevSamp => AggregationType.StddevSamp
          case ExtendedStatsKind.StddevPop  => AggregationType.StddevPop
          case ExtendedStatsKind.Variance   => AggregationType.Variance
          case ExtendedStatsKind.VarSamp    => AggregationType.VarSamp
          case ExtendedStatsKind.VarPop     => AggregationType.VarPop
        }
      case p: PercentileAgg =>
        if (p.cont) AggregationType.PercentileCont else AggregationType.PercentileDisc
      // The bridge has always emitted the bucket_script; this arm was the missing piece that made
      // every arithmetic-over-aggregates statement fail here, before reaching Elasticsearch.
      case _: BucketScriptAggregation => AggregationType.BucketScript
      case _ => throw new IllegalArgumentException(s"Unsupported aggregation type: ${agg.aggType}")
    }
    // `extended_stats` is multi-key — pick which one to project. Plain
    // tokens (STDDEV / STDDEV_POP / …) get a fixed key matching the SQL
    // semantic; the wrapped ExtendedStatsAgg carries it on the kind.
    val aggResultField: Option[String] = agg.aggType match {
      case STDDEV              => Some(ExtendedStatsKind.Stddev.resultField)
      case STDDEV_SAMP         => Some(ExtendedStatsKind.StddevSamp.resultField)
      case STDDEV_POP          => Some(ExtendedStatsKind.StddevPop.resultField)
      case VARIANCE            => Some(ExtendedStatsKind.Variance.resultField)
      case VAR_SAMP            => Some(ExtendedStatsKind.VarSamp.resultField)
      case VAR_POP             => Some(ExtendedStatsKind.VarPop.resultField)
      case e: ExtendedStatsAgg => Some(e.kind.resultField)
      // `percentiles` is multi-key — project the requested percentile (e.g. "99.0")
      // from the response `values` object (see extractMetrics).
      case p: PercentileAgg => Some(p.resultField)
      case _                => None
    }
    ClientAggregation(
      agg.aggName,
      aggType,
      agg.distinct,
      agg.sourceField,
      agg.aggType.isWindowing,
      agg.bucketPath,
      agg.bucketRoot,
      agg.auxiliary,
      aggResultField,
      temporal = agg.temporal,
      valueCountOwner = agg.valueCountOwner,
      completeList = agg.aggType match {
        case a: ArrayAgg => a.completeList
        case _           => false
      }
    )
  }

  sealed trait ConversionContext {

    /** The reader of each conversion of a bare UNNEST element column, keyed by its row column
      * (`ElementConversions`), applied where the row explosion places the element's value. Empty
      * for every context but the one [[SchemaColumns.of]] builds for such a statement.
      */
    private[client] def elementConversions: Map[String, Any => Any] = Map.empty

    /** TF-1e (D4) -- whether this context reads the rows a write stores ([[DocumentContext]]): THE
      * predicate of every site that builds the document plan (#292), never a test of one marker.
      */
    private[client] def document: Boolean = false
  }

  case object NativeContext extends ConversionContext

  case object EntityContext extends ConversionContext

  /** SCHEMA-12 (D13) — the marker of the rows an INSERT ... SELECT or a CREATE TABLE ... AS SELECT
    * writes as DOCUMENTS. [[SchemaColumns.of]] builds the statement's DOCUMENT plan for it
    * (`HitReading.document`): the rows the query answers, each `_source` key as stored -- a
    * document is not a SQL row, and core's ingest scripts read a dotted column as `ctx.obj?.a`, so
    * a nested source stays nested (`{"obj": {"a": 1}}`; the row's null `obj.a` cell is not written)
    * and a date keeps the text its target's format accepts --, each computed value by its type.
    *
    * TF-1e (D4) -- `targetDates` is the write's target date tree (`WriteDates.target`: each path
    * the target indexes as a date), built once per write from the target it already loads; with it,
    * `ScrollApi.scrollWithSchema` casts a text the statement did not read as a date at such a path,
    * on the final row (`WriteDates.cast`). `None` (the default) adds no stage.
    */
  private[client] final case class DocumentContext(
    targetDates: Option[HitReading.StoredDates] = None
  ) extends ConversionContext {
    override private[client] def document: Boolean = true
  }

  /** SCHEMA-2 (D3) -- the rows of a statement read natively (as [[NativeContext]]), each value by
    * its column's declared type where it is first read ([[HitReading]]), and the statement's
    * declared [[ResultSchema]] carried to the response. The ONE per-statement native context, built
    * by [[SchemaColumns.of]] around a [[NativeContext]] only.
    *
    * `doubleKeys` names the levels the statement sends as a numeric `terms` of doubles
    * (`SingleSearch.doubleKeyLevels`), whose non-finite keys a response writes as text
    * (`ElasticConversion.extractBucketKey`).
    *
    * `aggregates` (SCHEMA-2b, B1 / A-22) reads the statement's aggregation response by type: its
    * bucket keys, metrics and top_hits values ([[AggregateReading]]). Built only by
    * [[SchemaColumns.of]]; a context that does not carry it reads them as 0.24.0 did.
    */
  private[client] final case class SchemaColumns(
    reading: HitReading,
    doubleKeys: Set[String] = Set.empty
  )(
    val elements: Map[String, Any => Any] = Map.empty,
    val aggregates: AggregateReading = AggregateReading.Empty
  ) extends ConversionContext {
    override private[client] def elementConversions: Map[String, Any => Any] = elements
  }

  private[client] object SchemaColumns {

    /** `context` for the rows of `single`: [[SchemaColumns]] when it is native, or the document
      * marker ([[DocumentContext]]: the document plan, `HitReading.document`), `context` itself
      * otherwise. Its dates -- and the conversion of each bare UNNEST element column `single`
      * projects (`ElementConversions`) -- are read as the Elasticsearch `version` reads them, asked
      * only when a date is read.
      */
    def of(
      single: SingleSearch,
      context: ConversionContext,
      version: => Option[String] = None
    ): ConversionContext =
      read(single, context, version, _ => Set.empty)

    /** [[of]], the keys of the levels `instants` names read as their buckets' instants. */
    private def read(
      single: SingleSearch,
      context: ConversionContext,
      version: => Option[String],
      instants: SetOperationValues.DateReading => Set[String]
    ): ConversionContext =
      context match {
        case NativeContext | _: DocumentContext =>
          // ONE date reading per statement: each date format built once, for every reader
          val dates = SetOperationValues.DateReading(version)
          val elements = ElementConversions.of(single, dates)
          SchemaColumns(
            HitReading.of(
              single,
              dates,
              HitReading.multiValuedFor(single, dates.elasticVersion),
              elements.keySet,
              document = context.document
            ),
            single.doubleKeyLevels
          )(elements, AggregateReading.of(single, dates, instants(dates)))
        case other => other
      }

    /** SCHEMA-2b (B7 a) -- `context` for the rows of `base`, the base query of the window-enriched
      * statement `request` (`SearchApi.createBaseQuery`): [[of]] 's reading, with each plain
      * PARTITION BY column of `request` read by its type and carried through the projection
      * (`HitReading.of(carried)`), so the base row holds the partition key the window values are
      * joined on -- a column paired by instant (`PartitionKeys.instantColumns`, the set
      * [[ofWindowAggregation]] reads too) by its `epoch_millis` doc value too
      * (`HitReading.of(instants)`, which the base request asks); the document plan under
      * [[DocumentContext]]; `context` itself otherwise.
      */
    def ofWindowBase(
      request: SingleSearch,
      base: SingleSearch,
      context: ConversionContext,
      version: => Option[String]
    ): ConversionContext =
      context match {
        case NativeContext | _: DocumentContext =>
          val document = context.document
          val dates = SetOperationValues.DateReading(version)
          val elements = ElementConversions.of(base, dates)
          SchemaColumns(
            HitReading.of(
              base,
              dates,
              HitReading.multiValuedFor(base, dates.elasticVersion),
              elements.keySet,
              request.windowFunctions.flatMap(_.buckets),
              PartitionKeys.instantColumns(request, dates, document),
              document
            ),
            base.doubleKeyLevels
          )(elements)
        case other => other
      }

    /** SCHEMA-2b -- `context` for the response of `aggRequest`, the window aggregation request of
      * the window-enriched statement `request`: [[of]] 's reading, the key of each partition column
      * paired by instant (`PartitionKeys.instantColumns`, the set [[ofWindowBase]] reads too) read
      * as the bucket's instant; `context` itself when it is not native.
      */
    def ofWindowAggregation(
      request: SingleSearch,
      aggRequest: SingleSearch,
      context: ConversionContext,
      version: => Option[String]
    ): ConversionContext =
      read(
        aggRequest,
        context,
        version,
        dates => PartitionKeys.instantColumns(request, dates, context.document)
      )

    /** The partition columns' doc values the base query of a window statement read in `context`
      * asks (`PartitionKeys.withInstantDocValues`), sorted; none elsewhere.
      */
    def instantFields(context: ConversionContext): Seq[String] =
      context match {
        case s: SchemaColumns if !s.reading.instants.isEmpty =>
          s.reading.instants.keySet().toArray(new Array[String](0)).toSeq.sorted
        case _ => Nil
      }

    /** The row keys of those doc values (`PartitionKeys.instantKey`): dropped by the final
      * projection; none elsewhere.
      */
    def instantRowKeys(context: ConversionContext): Seq[String] =
      context match {
        case s: SchemaColumns if !s.reading.instants.isEmpty =>
          s.reading.instants.values().toArray(new Array[String](0)).toSeq
        case _ => Nil
      }

    /** The schema a response read in `context` carries (D13). */
    def schemaOf(context: ConversionContext): Option[ResultSchema] =
      context match {
        case s: SchemaColumns => s.reading.schema
        case _                => None
      }
  }
}
