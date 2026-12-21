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

import app.softnetwork.elastic.sql.query.{Limit, SingleSearch}

/** How the rows of ONE statement are fetched: the one decision every row consumer reads (#292).
  *
  * `run` has always composed two choices: `SearchExecutor`'s door on the PARSED statement (a stream
  * for a projection with no LIMIT, a structured answer otherwise -- [[RowRoute.streams]]), then
  * `searchResolvedAsync`'s arms on the RESOLVED one ([[RowRoute.ofSearch]]). [[RowRoute.of]] is
  * exactly that composition, so a write (`INSERT ... AS SELECT`, `CREATE TABLE ... AS SELECT`) and
  * the public `scroll` / `scrollAs` fetch a statement's rows the way the query answers them: an
  * aggregation, a LIMIT within the result window and a window with a LIMIT by ONE search, every
  * other row statement page by page.
  */
private[client] sealed trait RowRoute

private[client] object RowRoute {

  /** One search: an aggregation, a LIMIT within `max_result_window`, a one-shot row answer. */
  case object OneSearch extends RowRoute

  /** A window-enriched ROW statement with a LIMIT within `max_result_window`: the window values of
    * one aggregation search joined to the rows of one base search
    * (`SearchApi.searchWithWindowEnrichment`).
    */
  case object WindowSearch extends RowRoute

  /** Page by page (scroll / PIT / search_after): no LIMIT, or a LIMIT above the result window. */
  case object Paged extends RowRoute

  /** `SearchExecutor`'s door: the parsed statement `parsed` is answered as a STREAM -- a projection
    * of document fields (`SingleSearch.fields`, empty under a GROUP BY, a window or a computed-only
    * SELECT) with no LIMIT. Read on the PARSED statement, as `SearchExecutor` reads it.
    */
  def streams(parsed: SingleSearch): Boolean =
    parsed.limit.isEmpty && parsed.fields.nonEmpty

  /** `searchResolvedAsync`'s arms on the resolved statement `resolved`: a row statement with no
    * LIMIT, or a LIMIT above the one-shot window, is paged (#209, #224); a window row statement
    * within the window is answered by the window enrichment; every other statement by one search.
    */
  def ofSearch(resolved: SingleSearch): RowRoute =
    if (resolved.returnsRows && requiresScrollPaging(resolved.limit)) Paged
    else if (resolved.windowRowQuery) WindowSearch
    else OneSearch

  /** The route of a statement: [[Paged]] where `SearchExecutor` streams it, [[ofSearch]] of its
    * resolved form otherwise -- the composition `run` applies.
    */
  def of(parsed: SingleSearch, resolved: SingleSearch): RowRoute =
    if (streams(parsed)) Paged else ofSearch(resolved)

  /** Whether a row statement with `limit` must be paged rather than answered by one search:
    *
    *   - no `LIMIT` at all (#209): a one-shot search cannot honor "no LIMIT means every row" --
    *     with no `size` Elasticsearch returns its default 10 hits;
    *   - an explicit `LIMIT` whose window (`offset + limit`) exceeds
    *     [[SearchApi.DefaultMaxResultWindow]] (#224): Elasticsearch rejects a one-shot search
    *     whenever `from + size > index.max_result_window` (default 10,000). The window is per-index
    *     and not probed; on an index tuned HIGHER the statement pages unnecessarily but stays
    *     correct.
    */
  def requiresScrollPaging(limit: Option[Limit]): Boolean =
    limit match {
      case None => true
      case Some(l) =>
        l.limit.toLong + l.offset.map(_.offset.toLong).getOrElse(0L) >
          SearchApi.DefaultMaxResultWindow
    }
}
