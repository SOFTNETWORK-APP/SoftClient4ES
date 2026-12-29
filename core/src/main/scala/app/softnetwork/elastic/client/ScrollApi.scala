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
import app.softnetwork.elastic.client.result.{ElasticFailure, ElasticResult, ElasticSuccess}
import app.softnetwork.elastic.client.scroll.{
  ScrollConfig,
  ScrollMetrics,
  ScrollStrategy,
  UsePIT,
  UseScroll,
  UseSearchAfter
}
import app.softnetwork.elastic.sql.macros.SQLQueryMacros
import app.softnetwork.elastic.sql.query.{
  GroupedRowOrder,
  MultiSearch,
  SQLAggregation,
  SearchStatement,
  SelectStatement,
  SingleSearch,
  UnnestScope
}
import org.json4s.{Formats, JNothing, JValue}
import org.json4s.jackson.JsonMethods.parse

import scala.collection.immutable.ListMap
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.language.experimental.macros
import scala.util.{Failure, Success}

/** API for scrolling through search results using Akka Streams.
  *
  * ==Error Handling==
  *
  * This API handles transient errors automatically in the implementation:
  *   - Network timeouts are retried
  *   - Expired scroll contexts are handled gracefully
  *   - Elasticsearch errors are logged and recovered
  *
  * Users can add additional error handling using standard Akka Streams operators:
  *
  * {{{
  *   // Add custom recovery
  *   client.scroll(sqlQuery)
  *     .recover {
  *       case ex: MyException => handleError(ex)
  *     }
  *     .runWith(Sink.seq)
  *
  *   // Add supervision strategy
  *   implicit val decider: Supervision.Decider = {
  *     case _: TransientException => Supervision.Resume
  *     case _                     => Supervision.Stop
  *   }
  *
  *   client.scroll(sqlQuery)
  *     .withAttributes(ActorAttributes.supervisionStrategy(decider))
  *     .runWith(Sink.seq)
  * }}}
  *
  * ==Performance==
  *
  * The implementation automatically selects the most efficient strategy:
  *
  * {{{
  * ┌─────────────────┬───────────────┬──────────────────────────────────────────────────┐
  * │ ES Version      │ Aggregations  │ Strategy                                         │
  * ├─────────────────┼───────────────┼──────────────────────────────────────────────────┤
  * │ 7.15+           │ No            │ PIT + search_after, SLICED when no ORDER BY / no  │
  * │                 │               │ LIMIT: one reader per primary shard (#238)       │
  * │ 7.12+           │ No            │ PIT + search_after (recommended)                 │
  * │ 7.12+           │ Yes           │ Classic scroll                                   │
  * │ < 7.12          │ No            │ search_after                                     │
  * │ < 7.12          │ Yes           │ Classic scroll                                   │
  * └─────────────────┴───────────────┴──────────────────────────────────────────────────┘
  * }}}
  *
  * '''Sliced PIT paging''' (ES 7.15+, #238): a no-`ORDER BY`, no-`LIMIT` extraction opens ONE PIT
  * and reads `min(primary shards, max-slices)` slices of it concurrently, merged page by page into
  * the single stream the caller consumes. The slice count is resolved once per stream by
  * [[ScrollApi]] (`ScrollMetrics.slices` reports it); the ceiling comes from
  * [[ScrollConfig.maxSlices]] or, when unset, `elastic.scroll.max-slices` (`1` = sequential). Row
  * order interleaves across slices; quota-capped results are an arbitrary subset.
  *
  * [[ScrollConfig.preferSearchAfter]] ` = false` overrides the no-aggregation rows and forces
  * classic scroll on every version — an operational opt-out for clusters that restrict the PIT API.
  * Slower than the PIT path (9.55 s vs 6.15 s per 1M rows) but equally row-complete.
  *
  * '''Point In Time (PIT) + search_after''' (ES 7.12+, no aggregations):
  *   - Provides a consistent snapshot of data across pagination
  *   - No scroll context timeout issues
  *   - Better resource usage and performance
  *   - Automatic cleanup on completion
  *   - Gated at 7.12 (not 7.10, where the PIT API first appeared): the `_shard_doc` tiebreaker ES
  *     appends under a PIT only exists from 7.12, and without it a paged extraction silently drops
  *     rows across shards (#197)
  *
  * '''search_after''' (ES < 7.12, no aggregations):
  *   - Efficient pagination without server-side state
  *   - Suitable for deep pagination
  *   - Requires explicit sort fields
  *
  * '''Classic scroll''' (all versions, with aggregations):
  *   - Required for queries with aggregations
  *   - Maintains a consistent snapshot
  *   - Automatic cleanup of scroll contexts
  *   - Subject to scroll timeout (configurable via keepAlive)
  *
  * @note
  *   PIT is not supported for aggregation queries. The implementation automatically falls back to
  *   classic scroll when aggregations are detected.
  * @see
  *   [[ScrollConfig]] for configuration options
  * @see
  *   [[https://www.elastic.co/guide/en/elasticsearch/reference/7.10/point-in-time-api.html PIT API Documentation]]
  */
trait ScrollApi extends ElasticClientHelpers with SchemaCacheTtlApi {
  _: VersionApi with SearchApi with SettingsApi =>

  // ========================================================================
  // MAIN SCROLL METHODS
  // ========================================================================

  /** The scroll configuration used when a caller passes none (#238): page size from
    * `elastic.scroll.size`, slice ceiling inherited (`maxSlices = None`) from
    * [[configuredMaxSlices]]. A `def`, never a `val`: `ScrollMetrics.startTime` is a constructor
    * default and must be fresh per stream. Overridden by [[ElasticClientApi]] with the HOCON
    * values; the base keeps the historical `ScrollConfig()` defaults.
    */
  def defaultScrollConfig: ScrollConfig = ScrollConfig()

  /** The ceiling on concurrent PIT slices applied when a [[ScrollConfig]] leaves `maxSlices` unset
    * (`elastic.scroll.max-slices`, #238). `1` is a complete opt-out.
    */
  protected def configuredMaxSlices: Int = ScrollConfig.DefaultMaxSlices

  /** The primary-shard-count cache consulted by sliced PIT paging (#238), on the schema cache's
    * clock: its TTL is [[SchemaCacheTtlApi.schemaCacheTtlMsFor]], the shortest among the indices a
    * key names (story 21.8 Part D — a schema cached for an hour and a shard count re-probed every
    * five minutes was incoherent, and two hard-coded constants in two files drift). One `_settings`
    * round-trip per distinct index set per TTL instead of one per un-LIMITed row query. What is
    * cached: a positive count, and a **privilege** failure (HTTP 401 / 403 — the one failure class
    * that is deterministic), so an under-privileged user sees ONE WARN per TTL instead of one per
    * query; a transient failure (timeout, 503, index not found, unparseable payload) and an
    * expression that matches no index are NOT cached — the next extraction probes again. Staleness
    * is performance-only: a count that no longer matches the index changes how the PIT is split,
    * never which rows come back. Every schema-cache write or invalidation on this client
    * (`createIndex`, `updateSchema`, `invalidateSchema` — `DROP TABLE`, REPL `refresh`) drops the
    * counts naming that index — see [[invalidateShardCounts]] for the match rule — and
    * `invalidateAllSchemas` drops all of them; DDL issued through another client, and an entry
    * whose expression the index does not prefix, are seen after the TTL.
    */
  private val shardCountCache =
    new java.util.concurrent.ConcurrentHashMap[String, CachedShardCount]()

  /** Above this many entries a cache miss also purges the expired ones (keys are index SETS, so a
    * long-lived server over date-suffixed or per-tenant indices would otherwise grow without
    * bound).
    */
  private val shardCountCachePurgeThreshold = 256

  /** The TTL a shard-count entry for these indices is stamped with — and the ONE derivation of it.
    *
    * The key names a SET of expressions, so the shortest TTL among them governs: no member may be
    * remembered longer than it asked to be. A wildcard, or an index whose schema is not cached,
    * resolves to the default, so this is the default until the schemas that shorten it are
    * themselves loaded.
    *
    * 🔴 A `def`, called by BOTH the stamp and the message that tells an operator how long a
    * privilege failure is remembered. Re-deriving it at the message would put the two halves of a
    * coupled pair in two places again — which is the defect story 21.8 D.4 exists to close, and
    * exactly the half nobody would notice was lying.
    */
  private def shardCountTtlMs(indices: Seq[String]): Long =
    indices.distinct.map(schemaCacheTtlMsFor).reduceOption(_ min _).getOrElse(schemaCacheTtlMs)

  private def shardCountCacheable(result: ElasticResult[Int]): Boolean = result match {
    case ElasticSuccess(shards) => shards > 0
    case ElasticFailure(err)    => err.statusCode.exists(s => s == 401 || s == 403)
  }

  /** [[SettingsApi.primaryShardCount]] behind the TTL cache. Keyed by the sorted distinct index
    * expressions (an index name cannot contain `,`); resolved under the map's per-key lock
    * (`compute`), so K concurrent cold extractions of one index set issue ONE round-trip and the
    * result is stamped after the lookup. Returns the lookup result and whether it was served from
    * the cache — the caller logs a cached failure at DEBUG, a fresh one at WARN.
    */
  private[client] def cachedPrimaryShardCount(
    indices: Seq[String]
  ): (ElasticResult[Int], Boolean) = {
    val members = indices.distinct.sorted
    val key = members.mkString(",")
    val ttl = shardCountTtlMs(members)
    var result: ElasticResult[Int] = null
    var fromCache = true
    shardCountCache.compute(
      key,
      (_: String, entry: CachedShardCount) => {
        if (entry != null && !entry.isExpired(System.currentTimeMillis())) {
          result = entry.count
          entry
        } else {
          fromCache = false
          val fresh = primaryShardCount(indices)
          result = fresh
          if (shardCountCacheable(fresh)) {
            val stored = fresh match {
              case ElasticFailure(err) =>
                ElasticFailure(err.copy(cause = None)) // never pin a stack
              case success => success
            }
            CachedShardCount(stored, System.currentTimeMillis(), ttl)
          } else null // not cached: a null mapping removes the (expired) entry
        }
      }
    )
    if (!fromCache && shardCountCache.size() > shardCountCachePurgeThreshold) {
      val now = System.currentTimeMillis()
      shardCountCache
        .entrySet()
        .removeIf((e: java.util.Map.Entry[String, CachedShardCount]) => e.getValue.isExpired(now))
    }
    (result, fromCache)
  }

  /** Drop cached primary shard counts — called on every schema-cache write or invalidation.
    *
    * With an `index`, only the entries naming it are dropped: cache keys are the sorted, joined
    * FROM expressions of a statement, so the match is made **per expression** and by
    * case-insensitive PREFIX (an index name is lower-case on the wire, and a prefix catches the
    * expressions an index name is the stem of — `orders` drops `orders`, `orders_2026`, `orders*` —
    * as well as the sets containing them). Expressions that do NOT start with the index — an
    * unrelated wildcard `logs-*` that the new index nevertheless matches, or an alias — keep their
    * cached count until the TTL; that is a performance matter only (it changes how a PIT is split,
    * never which rows come back). `None` drops everything.
    */
  private[client] def invalidateShardCounts(index: Option[String] = None): Unit = index match {
    case Some(i) if i.nonEmpty =>
      val prefix = i.toLowerCase
      shardCountCache
        .keySet()
        .removeIf((k: String) => k.split(',').exists(_.toLowerCase.startsWith(prefix)))
      ()
    case _ =>
      shardCountCache.clear()
  }

  /** Create a scrolling source with automatic strategy selection
    */
  def scroll(
    statement: SearchStatement,
    config: ScrollConfig = defaultScrollConfig
  )(implicit
    system: ActorSystem,
    context: ConversionContext
  ): Source[(ListMap[String, Any], ScrollMetrics), NotUsed] =
    scrollWithSchema(statement, config)._2

  /** SCHEMA-2 (D13) -- [[scroll]] with the statement's result schema, declared before any row: the
    * resolve is synchronous, so the schema is known when the source is returned. ONE pipeline:
    * [[scroll]] is its source. A window-enriched statement's schema is the statement's as written,
    * never its base query's; `None` where no schema is known.
    *
    * The rows are the rows `run` answers: a statement is fetched by its route ([[RowRoute.of]], the
    * composition `run` applies) -- an aggregation, a LIMIT within `max_result_window` and a window
    * with such a LIMIT by ONE search (the search `run` issues), every other row statement page by
    * page, a LIMIT above the window included ([[pagedWindow]]). `INSERT ... AS SELECT` and `CREATE
    * TABLE ... AS SELECT` read their SELECT here, so a write stores what the query answers.
    */
  private[client] def scrollWithSchema(
    statement: SearchStatement,
    config: ScrollConfig = defaultScrollConfig
  )(implicit
    system: ActorSystem,
    context: ConversionContext
  ): (Option[ResultSchema], Source[(ListMap[String, Any], ScrollMetrics), NotUsed]) = {
    statement match {
      // Select statement
      case select: SelectStatement =>
        select.statement match {
          case Some(single: SingleSearch) =>
            scrollWithSchema(single.copy(score = select.score), config)

          case Some(multiple: MultiSearch) =>
            scrollWithSchema(multiple, config)

          case None =>
            // Issue #389 / F7 -- carry the parser's OWN reason. A whole family of SEMANTIC refusals
            // reaches this branch, each naming a clause and a remedy; the generic sentence threw
            // every one of them away.
            None -> Source.failed(
              new IllegalArgumentException(
                (statement match {
                  case s: SelectStatement => s.parseError
                  case _                  => None
                }).getOrElse("SQL query does not contain a valid search request")
              )
            )
        }

      // Single search
      case parsed: SingleSearch =>
        // #276 -- resolve temporal literals against the mapped `date` columns before ANY branch
        // renders the query (the window-enrichment branch derives its queries from `single`).
        //
        // The rejection is THROWN, not returned as `Source.failed` (#222 / D-1). Both consumers of
        // this method wrap the Source they receive into a SUCCESS -- `SearchExecutor`'s scroll arm
        // and `CoreDqlExtension.cappedScroll` -- so a failed Source made `run` answer
        // `ElasticSuccess` carrying a stream that only died when somebody materialised it, on the
        // plain-projection route every BI tool takes. Thrown, it takes the same path as the
        // extended-stats refusal the ES 6 client raises during translation and comes back from
        // `GatewayApi.run` as the `ElasticFailure(400)` it always was. `ElasticError extends
        // Throwable`, and every `SearchApi` call site of `resolveWithSchema` already returns
        // `ElasticResult.failure(error)` -- this is the one place that could not, because it must
        // return a `Source`.
        val single = resolveWithSchema(parsed) match {
          case ElasticSuccess(resolved) => resolved
          case ElasticFailure(error)    => throw error
        }
        val (schema, rows) = RowRoute.of(parsed, single) match {
          case RowRoute.OneSearch    => oneSearch(parsed, single, config)
          case RowRoute.WindowSearch => windowSearch(single, config)
          case RowRoute.Paged        =>
            // a LIMIT reaches this arm only above `max_result_window` (`RowRoute`): stripped,
            // bounded and kept sequential by the window helper, its offset skipped here
            val (unbounded, pagedConfig, offset) = pagedWindow(single, config)
            val (pagedSchema, pagedRows) = paged(parsed, unbounded, pagedConfig)
            pagedSchema -> (if (offset > 0L) pagedRows.drop(offset) else pagedRows)
        }
        // TF-1e (D2) -- a write's target dates: each text the statement did not read as a date,
        // at a path the target indexes as one, cast on the FINAL row of every route (the window
        // arms read through their own scrolls, never this one: no row is cast twice). Any other
        // stream, and a write with nothing to cast, is returned as is.
        context match {
          case DocumentContext(Some(target)) =>
            WriteDates.of(single, target) match {
              case Some(dates) =>
                schema -> rows.map { entry =>
                  val row = WriteDates.cast(entry._1, dates)
                  if (row eq entry._1) entry else (row, entry._2)
                }
              case None => schema -> rows
            }
          case _ => schema -> rows
        }

      // Multi search
      case _: MultiSearch =>
        None -> Source.failed(
          new UnsupportedOperationException("Scrolling is not supported for multi-search queries")
        )

      case _ =>
        None -> Source.failed(
          new IllegalArgumentException("Scrolling is only supported for SELECT statements")
        )
    }
  }

  /** [[RowRoute.OneSearch]] -- the ONE search `run` issues for `single` (`SearchApi.searchOnce`),
    * its rows read in this caller's context: a native or document plan built once here and handed
    * to `searchOnce` as is, an entity's rows as `searchAs` reads them. The request is translated
    * here, on the calling thread, so a translation refusal is thrown as on the paged route (#222);
    * the search runs when the stream is.
    */
  private def oneSearch(
    parsed: SingleSearch,
    single: SingleSearch,
    config: ScrollConfig
  )(implicit
    system: ActorSystem,
    context: ConversionContext
  ): (Option[ResultSchema], Source[(ListMap[String, Any], ScrollMetrics), NotUsed]) = {
    implicit def timestamp: Long = System.currentTimeMillis()
    val textContext: ConversionContext = SchemaColumns.of(single, context, dateDialectVersion)
    val elasticQuery =
      ElasticQuery(
        single,
        collection.immutable.Seq(single.sources: _*),
        // the statement AS WRITTEN (story 22.2, as on the paged route)
        sql = Some(parsed.sql),
        // `scrollAs` reads without the nested explosion, as `searchAs` does
        explodeNested = single.explodeNested
      )
    SchemaColumns.schemaOf(textContext) -> oneResponse(config) { () =>
      searchOnce(single, elasticQuery)(system.dispatcher, textContext)
    }
  }

  /** [[RowRoute.WindowSearch]] -- the window enrichment `run` runs for `single` (one aggregation
    * search, one base search), off the caller's thread when the stream runs; the statement's schema
    * as written.
    */
  private def windowSearch(
    single: SingleSearch,
    config: ScrollConfig
  )(implicit
    system: ActorSystem,
    context: ConversionContext
  ): (Option[ResultSchema], Source[(ListMap[String, Any], ScrollMetrics), NotUsed]) = {
    implicit def timestamp: Long = System.currentTimeMillis()
    statementSchema(single) -> oneResponse(config) { () =>
      Future(scala.concurrent.blocking(searchWithWindowEnrichment(single)))(system.dispatcher)
    }
  }

  /** [[RowRoute.Paged]] -- `single` (resolved, its LIMIT stripped by [[pagedWindow]]) page by page:
    * scroll, PIT or search_after, a window-enriched statement through its base query's pages.
    */
  private def paged(
    parsed: SingleSearch,
    single: SingleSearch,
    config: ScrollConfig
  )(implicit
    system: ActorSystem,
    context: ConversionContext
  ): (Option[ResultSchema], Source[(ListMap[String, Any], ScrollMetrics), NotUsed]) = {
    implicit def timestamp: Long = System.currentTimeMillis()
    // TF-2b (D4) -- the statement's own predicate (#292, #293): the inline copy it replaces lacked
    // `groupBy.isEmpty`, unreachable here (a GROUP BY returns no rows, so `RowRoute` never pages it)
    if (single.windowRowQuery)
      statementSchema(single) -> scrollWithWindowEnrichment(single, config)
    else {
      val requestedFields = extractOutputFieldNames(single)
      // each value of `single` read by its declared type (`SchemaColumns`), and each
      // conversion of a bare UNNEST element column by its reader, its dates as the cluster's
      // major reads them (`ElementConversions`)
      val textContext: ConversionContext = SchemaColumns.of(single, context, dateDialectVersion)
      val elasticQuery =
        ElasticQuery(
          single,
          collection.immutable.Seq(single.sources: _*),
          // Story 22.2 — the statement AS WRITTEN, not the resolved one, exactly as `search`
          // has always done (`sql = Some(query)` there). A resolved WHERE subquery carries up to
          // 65,536 literals, and this render reaches the `Row query …` INFO line and
          // `ElasticResponse.sql`.
          sql = Some(parsed.sql),
          explodeNested = single.explodeNested
        )
      // A GROUP BY never reaches this arm (`RowRoute`: its `fields` are empty and it returns no
      // rows), so its groups are ordered by `searchOnce`, not here.
      SchemaColumns.schemaOf(textContext) -> scrollWithMetrics(
        elasticQuery,
        single.fieldAliases,
        // an aggregate only the ORDER BY reads is read until the rows are sorted
        GroupedRowOrder.readAggregations(single),
        // `_id` is injected at parse time only when it will be kept — the streamed rows
        // need no per-row strip on this hot path.
        config.copy(retainDocumentId = keepsDocumentId(requestedFields)),
        single.sorts.nonEmpty,
        requestedFields,
        UnnestScope.rowExplosion(single)
      )(system, textContext)
    }
  }

  /** The rows of ONE response as a stream: run on first demand (never for a source built but not
    * run), a failure failing the stream, `config.maxDocuments` honoured, every row carrying the
    * stream's one metrics (one batch, one slice).
    */
  private def oneResponse(config: ScrollConfig)(
    response: () => Future[ElasticResult[ElasticResponse]]
  )(implicit system: ActorSystem): Source[(ListMap[String, Any], ScrollMetrics), NotUsed] = {
    implicit val ec: ExecutionContext = system.dispatcher
    Source
      .lazyFuture { () =>
        response().flatMap {
          case ElasticSuccess(r)     => Future.successful(r.results)
          case ElasticFailure(error) => Future.failed(error)
        }
      }
      .mapConcat { results =>
        val rows = config.maxDocuments match {
          case Some(max) if max < results.size.toLong => results.take(math.max(max, 0L).toInt)
          case _                                      => results
        }
        val metrics = config.metrics
          .copy(totalDocuments = rows.size.toLong, totalBatches = 1L, slices = 1)
          .complete
        rows.map(row => (row, metrics)).toList
      }
  }

  /** D4 (#224, #238) -- the ONE helper that pages a statement's LIMIT window: `single` without its
    * LIMIT (`copy` without `update()`: a row statement's LIMIT sizes no bucket), `config` bounded
    * at `offset + limit` documents and kept sequential (`maxSlices = Some(1)`: the offset is
    * skipped by the caller, which needs a deterministic `_doc` order), and that offset; `single`,
    * `config` and 0 without a LIMIT. `SearchApi.scrollRows` and the paged scroll apply it.
    */
  private[client] def pagedWindow(
    single: SingleSearch,
    config: ScrollConfig
  ): (SingleSearch, ScrollConfig, Long) =
    single.limit match {
      case Some(l) =>
        val offset = l.offset.map(_.offset.toLong).getOrElse(0L)
        val window = offset + l.limit.toLong
        (
          single.copy(limit = None),
          config.copy(
            maxDocuments = Some(config.maxDocuments.fold(window)(math.min(_, window))),
            maxSlices = Some(1)
          ),
          offset
        )
      case None => (single, config, 0L)
    }

  /** Classic scroll (works for both hits and aggregations)
    */
  private[client] def scrollClassic(
    elasticQuery: ElasticQuery,
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, SQLAggregation],
    config: ScrollConfig
  )(implicit system: ActorSystem, context: ConversionContext): Source[ListMap[String, Any], NotUsed]

  /** Search After (only for hits, more efficient)
    */
  private[client] def searchAfter(
    elasticQuery: ElasticQuery,
    fieldAliases: ListMap[String, String],
    config: ScrollConfig,
    hasSorts: Boolean = false
  )(implicit system: ActorSystem, context: ConversionContext): Source[ListMap[String, Any], NotUsed]

  private[client] def pitSearchAfter(
    elasticQuery: ElasticQuery,
    fieldAliases: ListMap[String, String],
    config: ScrollConfig,
    hasSorts: Boolean = false
  )(implicit system: ActorSystem, context: ConversionContext): Source[ListMap[String, Any], NotUsed]

  /** Typed scroll source converting results into typed entities from an SQL query
    *
    * @note
    *   This method provides compile-time SQL validation via macros. Macro applications do not
    *   support default arguments (scalac: "macro applications do not support named and/or default
    *   arguments"), so `config` must always be passed explicitly — use [[defaultScrollConfig]] (or
    *   a `.copy` of it) to keep the `elastic.scroll` settings; [[scrollAsUnchecked]] does apply it
    *   when omitted.
    *
    * @param sql
    *   - SQL query
    * @param config
    *   - Scroll configuration
    * @param system
    *   - Actor system
    * @param m
    *   - Manifest for type T
    * @param formats
    *   - JSON formats
    * @tparam T
    *   - Target type
    * @return
    *   - Source of tuples (T, ScrollMetrics)
    */
  def scrollAs[T](
    sql: String,
    config: ScrollConfig = ScrollConfig()
  )(implicit
    system: ActorSystem,
    m: Manifest[T],
    formats: Formats
  ): Source[(T, ScrollMetrics), NotUsed] =
    macro SQLQueryMacros.scrollAsImpl[T]

  /** Scroll and convert results into typed entities from an SQL query.
    *
    * @note
    *   This method is a variant of scrollAs without compile-time SQL validation.
    *
    * @param sql
    *   - SQL query
    * @param config
    *   - Scroll configuration
    * @param system
    *   - Actor system
    * @param m
    *   - Manifest for type T
    * @param formats
    *   - JSON formats
    * @tparam T
    *   - Target type
    * @return
    *   - Source of tuples (T, ScrollMetrics)
    */
  def scrollAsUnchecked[T](
    sql: SelectStatement,
    config: ScrollConfig = defaultScrollConfig
  )(implicit
    system: ActorSystem,
    m: Manifest[T],
    formats: Formats
  ): Source[(T, ScrollMetrics), NotUsed] = {
    implicit val context: ConversionContext = EntityContext
    scroll(sql.withoutNestedExplosion, config).map { row =>
      (convertTo[T](row._1)(m, formats), row._2)
    }
  }

  // ========================================================================
  // PRIVATE METHODS
  // ========================================================================

  /** The query body parsed ONCE per stream — `JNothing` when it is not valid JSON (both readers
    * treat that as "clause absent", their historical behaviour). Both the strategy decision (`aggs`
    * / `aggregations`) and the slice decision (`sort`) read this tree instead of parsing the same
    * string twice per extraction. It is a per-stream cost, not a per-page one.
    */
  private def parseQueryBody(query: String): JValue =
    try parse(query)
    catch { case _: Exception => JNothing }

  /** Determine the best scroll strategy based on the query
    */
  private[client] def determineScrollStrategy(
    elasticQuery: ElasticQuery,
    aggregations: ListMap[String, SQLAggregation],
    config: ScrollConfig,
    queryBody: JValue
  ): ScrollStrategy = {
    // If aggregations are present, use classic scrolling
    if (aggregations.nonEmpty) {
      UseScroll
    } else {
      // Check if the query contains aggregations in the JSON: `sqlAggregations` carries the METRIC
      // aggregations only, so a bucket-only GROUP BY reaches here with an empty map (load-bearing).
      if (hasAggregations(queryBody)) {
        UseScroll
      } else if (!config.preferSearchAfter) {
        // Operational opt-out (#201): classic scroll is slower than fixed PIT (9.55 s vs
        // 6.15 s per 1M rows) but works on clusters that restrict the PIT API.
        logger.info("preferSearchAfter is disabled, using classic scroll")
        UseScroll
      } else {
        // Detect version and choose implementation. SCHEMA-7 (A-63, R-85): THE once-per-client
        // version (`dateDialectVersion`, #292) -- the cluster's, else, for a user whose role is
        // denied `GET /`, the major this client module is built for -- never `version`, which a
        // `read` user cannot get: 6, 7 page by search_after, 8, 9 by PIT
        dateDialectVersion match {
          case Some(v) =>
            if (ElasticsearchVersion.supportsPit(v)) {
              logger.info(s"ES version $v supports PIT, using pitSearchAfterSource")
              UsePIT
            } else {
              logger.info(s"ES version $v does not support PIT, using classic search_after")
              UseSearchAfter
            }
          case None =>
            throw new RuntimeException(
              "Failed to get ES version: the cluster's version could not be read and this client " +
              "is built for no Elasticsearch major"
            )
        }
      }
    }
  }

  /** Scroll with metrics tracking.
    *
    * The strategy and the slice count (#238) are resolved ONCE per stream, off the caller's thread:
    * the shard lookup behind [[resolveSlices]] is blocking HTTP and `scroll(...)` is built eagerly
    * by gateway / JDBC / `Await` callers. `requested` is the caller's configuration; the resolved
    * `config` bound below is what every downstream read uses — `maxDocuments`, `scrollSize`,
    * `metrics`, `logEvery` and the zero-row metrics fallback included. A strategy / version failure
    * surfaces as a failed stream (it used to be a synchronous throw).
    */
  private def scrollWithMetrics(
    elasticQuery: ElasticQuery,
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, SQLAggregation],
    requested: ScrollConfig,
    hasSorts: Boolean = false,
    fields: Seq[String] = Seq.empty,
    nestedHits: Map[String, Seq[(String, String)]] = Map.empty
  )(implicit
    system: ActorSystem,
    context: ConversionContext
  ): Source[(ListMap[String, Any], ScrollMetrics), NotUsed] = {

    implicit val ec: ExecutionContext = system.dispatcher

    Source
      .lazyFutureSource { () =>
        // resolved on first demand (never for a source that is built but not run), inside
        // `blocking`: the version / `_settings` round-trips are blocking HTTP on the dispatcher
        Future {
          scala.concurrent.blocking {
            // ONE parse of the request body for both decisions (strategy: `aggs`; slices: `sort`)
            val queryBody = parseQueryBody(elasticQuery.query)
            val strategy = determineScrollStrategy(elasticQuery, aggregations, requested, queryBody)
            val slices = resolveSlices(elasticQuery, strategy, requested, hasSorts, queryBody)
            (
              strategy,
              requested.copy(slices = slices, metrics = requested.metrics.copy(slices = slices))
            )
          }
        }.map { case (strategy, config) =>
          val metricsPromise = Promise[ScrollMetrics]()

          scroll(
            elasticQuery,
            fieldAliases,
            aggregations,
            config,
            hasSorts,
            fields,
            nestedHits,
            strategy
          )
            .take(config.maxDocuments.getOrElse(Long.MaxValue))
            .grouped(config.scrollSize)
            .statefulMapConcat { () =>
              var metrics = config.metrics // Thread-safe as statefulMapConcat is single-threaded
              batch => {
                metrics = metrics.copy(
                  totalDocuments = metrics.totalDocuments + batch.size,
                  totalBatches = metrics.totalBatches + 1
                )

                if (metrics.totalBatches % config.logEvery == 0) {
                  logger.info(
                    s"Scroll progress: ${metrics.totalDocuments} docs, " +
                    s"${metrics.totalBatches} batches, " +
                    s"${metrics.documentsPerSecond} docs/sec"
                  )
                }
                batch.map(doc => (doc, metrics))
              }

            }
            .alsoTo(Sink.lastOption.mapMaterializedValue { lastFuture =>
              lastFuture
                .map(opt =>
                  opt.map(_._2).getOrElse(config.metrics)
                ) // Get final metrics or fallback to current
                .onComplete {
                  case Success(finalMetrics) =>
                    val completed = finalMetrics.complete
                    logger.info(
                      s"Scroll completed: ${completed.totalDocuments} docs in ${completed.duration}ms " +
                      s"(${completed.documentsPerSecond} docs/sec)"
                    )
                    metricsPromise.success(completed)
                  case Failure(ex) =>
                    logger.error("Failed to get final metrics", ex)
                    metricsPromise.failure(ex)
                }(system.dispatcher)
            })
            .mapMaterializedValue(_ => NotUsed)
        }
      }
      .mapMaterializedValue(_ => NotUsed)
  }

  private def hasAggregations(queryBody: JValue): Boolean =
    (queryBody \ "aggregations") != JNothing || (queryBody \ "aggs") != JNothing

  /** Belt and braces for the slice guard: a TOP-LEVEL `sort` in the request body.
    *
    * Redundant against today's single entry point — the bridge emits the top-level `sort` from
    * `orderBy.sorts` and from nothing else, which is exactly what the `hasSorts` flag reads from
    * the AST — so it can only agree with it. It is kept (free, now that the body is parsed once for
    * the strategy) because the failure it guards is a WRONG ANSWER, not a slowdown: a query that
    * asked for an order, sliced, comes back interleaved. Any future path that reaches
    * [[scrollWithMetrics]] with a hand-written body stays correct by construction.
    */
  private def hasSortClause(queryBody: JValue): Boolean = (queryBody \ "sort") != JNothing

  /** #238 — slices for this stream: 1 unless the strategy is [[UsePIT]], no sort is present (AST
    * and JSON), the effective ceiling is above 1 and the cluster supports PIT slicing (7.15+). One
    * per primary shard of the resolved indices, capped by the ceiling, never above the shard count.
    * The guard order is load-bearing: no `_settings` round-trip on ORDER BY / LIMIT / opt-out / ES6
    * / classic-scroll paths. The shard count comes from [[cachedPrimaryShardCount]] (one
    * `_settings` round-trip per index set per resolved schema-cache TTL); a lookup failure degrades
    * to sequential with a WARN — once per TTL for a privilege failure (DEBUG while the cached
    * failure is replayed), on every extraction for a transient one.
    */
  private[client] def resolveSlices(
    elasticQuery: ElasticQuery,
    strategy: ScrollStrategy,
    config: ScrollConfig,
    hasSorts: Boolean,
    queryBody: JValue
  ): Int = {
    val ceiling = config.maxSlices.getOrElse(configuredMaxSlices)
    if (strategy != UsePIT || hasSorts || ceiling <= 1 || hasSortClause(queryBody)) {
      logger.debug(
        s"PIT slicing not applicable (strategy $strategy, sorted $hasSorts, max-slices $ceiling); paging sequentially"
      )
      1
    } else {
      val targets = elasticQuery.indices.mkString(",")
      // SCHEMA-7 (A-63): the version the strategy was decided on (`dateDialectVersion`)
      dateDialectVersion match {
        case Some(v) if ElasticsearchVersion.supportsPitSlicing(v) =>
          val (lookup, cached) = cachedPrimaryShardCount(elasticQuery.indices)
          lookup match {
            case ElasticSuccess(shards) =>
              val n = math.max(1, math.min(shards, ceiling))
              if (n > 1) {
                logger.info(
                  s"Sliced PIT paging: $n slices over $shards primary shards (max-slices $ceiling, page ${config.scrollSize}) for $targets"
                )
              } else {
                logger.debug(s"PIT paging stays sequential: $shards primary shard(s) for $targets")
              }
              n
            case ElasticFailure(err) if cached =>
              logger.debug(
                s"Primary shard count for $targets still unresolved (cached failure: ${err.message}); paging sequentially"
              )
              1
            case ElasticFailure(err) =>
              // only a privilege failure is remembered (see cachedPrimaryShardCount); anything else
              // is probed again by the next extraction, and says so
              val why = err.statusCode match {
                case Some(s) if s == 401 || s == 403 =>
                  s"the lookup needs the view_index_metadata privilege on the indices (HTTP $s) — remembered for ${shardCountTtlMs(elasticQuery.indices) / 1000} s"
                case _ =>
                  "retried on the next extraction"
              }
              logger.warn(
                s"Could not resolve the primary shard count for $targets (${err.message}); paging sequentially — $why; set elastic.scroll.max-slices = 1 (ELASTIC_SCROLL_MAX_SLICES) to skip the lookup"
              )
              1
          }
        case Some(v) =>
          logger.debug(s"ES version $v has PIT but no PIT slicing (7.15+); paging sequentially")
          1
        case None =>
          // unreachable in practice (UsePIT implies a known version) — degrade, never throw
          logger.warn("Could not read the Elasticsearch version; paging sequentially")
          1
      }
    }
  }

  /** Create a scrolling source for JSON query with the resolved strategy
    */
  private def scroll(
    elasticQuery: ElasticQuery,
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, SQLAggregation],
    config: ScrollConfig,
    hasSorts: Boolean,
    fields: Seq[String],
    nestedHits: Map[String, Seq[(String, String)]],
    strategy: ScrollStrategy
  )(implicit
    system: ActorSystem,
    context: ConversionContext
  ): Source[ListMap[String, Any], NotUsed] = {
    logger.info(
      s"Using scroll strategy: $strategy for query \n$elasticQuery"
    )

    val source = strategy match {
      case UseScroll =>
        logger.info("Using classic scroll (supports aggregations)")
        scrollClassic(elasticQuery, fieldAliases, aggregations, config)

      case UseSearchAfter =>
        logger.info("Using search_after (optimized for hits only)")
        searchAfter(elasticQuery, fieldAliases, config, hasSorts)

      case UsePIT =>
        logger.info("Using PIT + search_after (optimized for hits only)")
        pitSearchAfter(elasticQuery, fieldAliases, config, hasSorts)

      case _ =>
        logger.info("Falling back to classic scroll")
        scrollClassic(elasticQuery, fieldAliases, aggregations, config)
    }

    // Normalize rows to ensure all requested fields are present (only if context is native) in the original SQL SELECT order
    // and flatten inner hits into individual rows. The normalizer is built ONCE per stream —
    // each row is walked a single time, and already-shaped rows pass through untouched (#229).
    // SCHEMA-12: an un-aliased dotted column reads its value through the nested path first
    // (`withNestedPaths`, decided once per stream; the normalizer itself when nothing qualifies).
    val normalized = if (fields.nonEmpty) {
      source.map(withNestedPaths(fields, fieldAliases, nestedHits)(rowNormalizer(fields)))
    } else {
      source
    }

    // Flatten inner hits into individual rows (only when explodeNested is enabled)
    if (nestedHits.nonEmpty && elasticQuery.explodeNested) {
      normalized.mapConcat { row =>
        flattenInnerHits(Seq(row), nestedHits)
      }
    } else {
      normalized
    }
  }

  // ========================================================================
  // WINDOW FUNCTION SEARCH
  // ========================================================================

  /** Scroll with window function enrichment
    */
  private def scrollWithWindowEnrichment(
    request: SingleSearch,
    config: ScrollConfig
  )(implicit
    system: ActorSystem,
    timestamp: Long,
    context: ConversionContext
  ): Source[(ListMap[String, Any], ScrollMetrics), NotUsed] = {

    implicit val ec: ExecutionContext = system.dispatcher

    logger.info(s"🪟 Scrolling with ${request.windowFunctions.size} window functions")

    // Translate BOTH requests on the calling thread, before any Future or Source exists (issue
    // #222): a client module's refusal (a status-bearing ElasticError raised by the translation)
    // must reach `GatewayApi.run` as an ElasticFailure, exactly as on the one-shot routes -- not
    // sit inside a lazily-built stream that only fails once someone materialises it.
    val (aggRequest, aggQuery) = windowAggregationQuery(request)

    // Create base query without window functions
    val baseQuery = createBaseQuery(request)
    val baseElasticQuery = ElasticQuery(
      baseQuery,
      collection.immutable.Seq(baseQuery.sources: _*),
      sql = Some(baseQuery.sql)
    )

    // asked only when a date or a doc value's format is read
    lazy val version: Option[String] = this match {
      case api: VersionApi => api.dateDialectVersion
      case _               => None
    }

    // TF-2a (D1) -- the statement's ONE join plan, built on the calling thread: a plan that
    // cannot be built fails the statement there, as a refused translation does
    val join: WindowJoin = windowJoin(request, aggRequest, aggQuery) match {
      case ElasticSuccess(plan)  => plan
      case ElasticFailure(error) => throw error
    }

    // SCHEMA-2b (B7 a), TF-2a (D5) -- the base rows read by the plan: each partition key under
    // its hidden key, each uncovered PARTITION BY column carried by its type
    val baseContext: ConversionContext =
      SchemaColumns.ofWindowBase(join, baseQuery, context, version)

    // Execute window aggregations first
    val windowCacheFuture: Future[ElasticResult[WindowJoin.Caches]] =
      Future(executeWindowAggregations(join, aggRequest, aggQuery))

    // Stream and enrich
    val outputFields = extractOutputFieldNames(request)

    // Determine if we should keep the document ID in the output
    val shouldKeepDocumentId = keepsDocumentId(outputFields)

    // Built once per stream — never per row (#229): the base request -- every route's one,
    // asking the source of each covered partition key -- and the final projection, which drops
    // `_id` unless it is kept (B7 d); the enrichment (the base side's partition keys, B8) once the
    // caches are in
    val enrichedBaseQuery =
      windowBaseQuery(
        baseElasticQuery,
        join,
        windowBaseSourceIncludes(join, baseQuery)
      )
    val project = windowRowProjection(request, join, baseContext)

    Source
      .futureSource(
        windowCacheFuture.map {
          case ElasticSuccess(caches) =>
            val enrich = join.enricher(caches, baseContext, logger)
            scrollWithMetrics(
              enrichedBaseQuery,
              baseQuery.fieldAliases,
              baseQuery.sqlAggregations,
              // The base rows must carry `_id`: the ordinal lookup below matches each row to
              // its per-partition rankings by document id.
              config.copy(retainDocumentId = true),
              baseQuery.sorts.nonEmpty,
              extractOutputFieldNames(baseQuery),
              baseQuery.nestedHitsMappings
            )(system, baseContext)
              .map { case (doc, metrics) =>
                (project(enrich(doc)), metrics)
              }

          case ElasticFailure(error) =>
            logger.error(s"❌ Failed to compute window functions: ${error.message}")
            // Strict by default: the fallback answers the rows WITHOUT their window values, which
            // is a wrong answer for every projected window column. Only an explicit
            // `failOnWindowError = Some(false)` restores it (see `ScrollConfig`).
            if (config.failOnWindowError.getOrElse(true)) {
              // Strict mode: propagate the error
              Source.failed(
                new RuntimeException(s"Window function computation failed: ${error.message}")
              )
            } else {
              // Fallback: return base results without enrichment
              logger.warn("⚠️ Falling back to base results without window enrichment")
              scrollWithMetrics(
                baseElasticQuery,
                baseQuery.fieldAliases,
                baseQuery.sqlAggregations,
                config.copy(retainDocumentId = shouldKeepDocumentId),
                baseQuery.sorts.nonEmpty
              )
            }
        }
      )
      .mapMaterializedValue(_ => NotUsed)
  }

}
