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
import app.softnetwork.elastic.client.result.{
  ElasticError,
  ElasticFailure,
  ElasticResult,
  ElasticSuccess
}
import app.softnetwork.elastic.client.scroll.ScrollConfig
import app.softnetwork.elastic.sql.PainlessContextType
import app.softnetwork.elastic.sql.function.aggregate.{PercentileAgg, RankingWindow}
import app.softnetwork.elastic.sql.macros.SQLQueryMacros
import app.softnetwork.elastic.sql.query.{
  Bucket,
  Field,
  GroupedRowOrder,
  MultiSearch,
  SQLAggregation,
  SearchStatement,
  SelectStatement,
  SingleSearch,
  SubqueryScope,
  UnnestScope
}
import app.softnetwork.elastic.sql.`type`.SQLType
import app.softnetwork.elastic.sql.schema.Schema
import app.softnetwork.elastic.sql.query.TemporalLiterals
import com.fasterxml.jackson.databind.JsonNode
import com.typesafe.config.ConfigFactory
import org.json4s.Formats

import scala.collection.immutable.ListMap
import scala.concurrent.duration.Duration
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.jdk.CollectionConverters._
import scala.language.experimental.macros
import scala.reflect.{classTag, ClassTag}
import scala.util.{Failure, Success, Try}

//format:off
/** Elasticsearch search API with unified error handling via ElasticResult.
  *
  * @example
  * {{{
  *   class MyClient extends SearchApi {
  *     // Implementation of abstract methods
  *   }
  *
  *   val client = new MyClient()
  *   val result = client.searchAs[User]("SELECT * FROM users WHERE age > 30")
  * }}}
  */
//format:on
trait SearchApi extends ElasticConversion with ElasticClientHelpers with SchemaCacheTtlApi {

  /** Extract output field names from a SingleSearch in SQL SELECT order. For each field, uses the
    * alias if present, otherwise the source field name. Returns empty Seq for SELECT * queries.
    */
  protected def extractOutputFieldNames(single: SingleSearch): Seq[String] = {
    val fields = single.select.fieldsWithComputedAliases
    // `Field.outputName` is the SHARED definition: `SingleSearch.rowInvariantProjection` keys a
    // projected constant off the very same expression, so the column this asks for and the column
    // that supplies its value are the same string by construction (#253 FOLD-IN 1).
    if (fields.size == 1 && fields.head.identifier.identifierName == "*") Seq.empty
    else fields.map(_.outputName)
  }

  /** Attach the index schema to the AST, and resolve the string literals a WHERE clause compares
    * against `date`-mapped columns (issue #276; see [[TemporalLiterals]]) -- both BEFORE the
    * statement is rendered into an Elasticsearch query. Runs ONCE per statement, on the AST --
    * never per hit.
    *
    * Covered entry points: every `SingleSearch -> ElasticQuery` seam -- [[search]] /
    * [[searchAsync]] (the single statement and each `UNION ALL` request), the inner-hits search and
    * `ScrollApi.scroll` -- hence `GatewayApi.run` (REPL, JDBC driver, Flight SQL sidecar and its
    * cross-index JOIN legs, which re-enter `gateway.run`) transitively.
    *
    * 🔴 The attach arrived with issue #306 (see the body); it is why this method is named for the
    * schema rather than for the literals, and why the lookup is NO LONGER skipped for a statement
    * without a temporal candidate — `baseType` is needed for every statement, and skipping would
    * have left the attach dead for nearly every query. Cost: one lookup per index per cache TTL.
    *
    * Schema-absent path = verbatim (#276 AD-S4-1.2): the lookup is skipped when this client is not
    * an [[IndicesApi]]; no schema is attached when it cannot be loaded (unknown index without a
    * template, cluster error or a thrown lookup) -- the literal is then forwarded exactly as
    * before, and no TYPE is refused: Elasticsearch answers. A field the indices of a `*` pattern, a
    * list of sources, or an alias or a data stream over several indices disagree on is attached
    * untyped, with the same effect for that field alone. The schema comes from
    * [[IndicesApi.loadQuerySchema]] 's cache (5 minutes by default; a pattern's, an alias's or a
    * data stream's over several indices merged, SCHEMA-17 A-161), so a miss costs one `GET <index>`
    * per index -- or per pattern -- per TTL. A literal that cannot be a date under a
    * fully-understood mapping format is a `400` that names the literal and the field, instead of
    * Elasticsearch's `search_phase_execution_exception`.
    *
    * SCHEMA-17 (A-163) -- where no schema is found, the answer is decided here, in the mode of the
    * call: a source of `*` parts only (exclusions after them included, `e*,-e1`) that matches no
    * index is typed as an EMPTY table in both modes (`run` answers 0 rows); in `describe`'s mode
    * (`executeSubqueries = false`) an unknown concrete source is its 404 and any other lookup
    * failure keeps its status (`operation = "describe"`); `run` sends the statement verbatim.
    *
    * The cache keeps successes only, so a source it cannot resolve -- an unknown index without a
    * template -- would otherwise cost one failed lookup (two round trips + WARN lines) per
    * statement. [[schemaMisses]] remembers a 404 miss for [[schemaMissTtlMs]] and `run` skips the
    * lookup while it stands; the literal is verbatim either way. `describe` reads the source again
    * (R-169, [[lookupSchema]]): another client may have created it since. A NON-404 failure (a
    * transient 5xx, a thrown lookup) is never remembered, so a cluster blip cannot disable the
    * resolution for the TTL.
    *
    * `private[client]`: `IndicesApi` reuses it for the DELETE / UPDATE by-query search bodies.
    *
    * ==Cost==
    * MEASURED (Apple silicon, JDK 11; medians over warmed runs) — two costs, different profiles:
    *
    *   - the LOAD is amortised by the schema cache: a HIT is `0.1 us`. A MISS additionally costs
    *     one `GET <index>` round trip plus the mapping parse, which scales with mapping WIDTH — `74
    *     us` at 5 fields, `170 us` at 50, `962 us` at 300 — once per index per TTL. Concurrent
    *     first-touch queries do not stampede: `loadSchema` populates under `compute`.
    *   - the ATTACH (`update(Some(schema))`) never amortises. It scales with STATEMENT size, not
    *     mapping width: `1-2 us` trivial, `7-11 us` for several scripted fields plus a CASE. It
    *     runs ONCE per statement, TWICE for an un-LIMITed row query (`search` -> `scrollRows` ->
    *     `ScrollApi.scroll` resolves again) — and NOT per page, so a 10M-row extraction pays it
    *     twice in total. Verified by counting resolutions: 1 for a LIMITed statement, 2 for a
    *     scroll-routed one.
    *
    * Steady-state overhead is therefore ~1-25 us per statement against millisecond-scale statement
    * latency — under 0.1%. That is why resolution is UNCONDITIONAL rather than filtered on
    * statement content. Documented for operators in `documentation/client/search.md`.
    *
    * SCHEMA-17 (R-159, A-191) -- `describe(statement)` alone skips the attach on a repeat: the SAME
    * statement instance over the SAME cached schema instance answers from [[describeAnswers]]
    * (successes only, never a statement with a WHERE subquery, never `describe(sql)`). `run` never
    * reads it.
    *
    * 🔴 If a filter is ever revisited, the predicate must NOT be "the statement contains a cast":
    * `coerce` also serves FunctionN argument and CASE branch coercion, so a cast-scoped attach
    * would make `UPPER(col)` emit differently depending on whether a cast happened to appear
    * ELSEWHERE in the same statement — a #205-family inconsistency driven by incidental content
    * (AD-17). The only self-consistent predicate is "this statement emits Painless over a column",
    * i.e. `shouldBeScripted` across the clauses.
    */
  private[client] def resolveWithSchema(single: SingleSearch): ElasticResult[SingleSearch] =
    resolveWithSchema(single, executeSubqueries = true)

  /** [[resolveWithSchema]] over its ONE body, below (SCHEMA-2, D14): `executeSubqueries = false` --
    * what `GatewayApi.describe` runs -- replaces phase one's execution by its pre-execution checks
    * (`SubqueryResolver.resolve(_, _, executes = false)`), every other step -- the attach, the
    * explicit path's reload (D10), every refusal -- unchanged. No memo.
    */
  private[client] def resolveWithSchema(
    single: SingleSearch,
    executeSubqueries: Boolean
  ): ElasticResult[SingleSearch] =
    resolveWithSchema(single, executeSubqueries, Option.empty[StatementAnswers[SingleSearch]])(
      identity
    )

  /** SCHEMA-17 (R-159, A-191) -- the answers `describe(statement)` computed, per statement instance
    * and schema instance ([[StatementAnswers]]); bounded as the schema cache is.
    */
  private[client] lazy val describeAnswers: StatementAnswers[Option[ResultSchema]] =
    new StatementAnswers[Option[ResultSchema]](256)

  /** Current size of [[describeAnswers]] (tests). */
  private[client] def describeAnswerCount: Int = describeAnswers.size

  /** [[resolveWithSchema]] 's ONE body, followed by `next` over the resolved statement.
    *
    * `answers` (`describe(statement)` alone, A-191): on the cached-schema arm, the answer stored
    * for this very statement over the very schema instance the lookup -- and an explicit path's
    * reload (D10), which still runs on every call -- returned is answered without the attach; any
    * other stored answer is a miss, recomputed and stored in its place. Never for a statement with
    * a WHERE subquery, never a refusal (A-192), never under a TTL of 0 (each lookup reads a new
    * schema, so it could never hit). The key is every input of the answer: the statement, the
    * schema attached, and this client's fixed date dialect; an extension's routing runs before.
    */
  private[client] def resolveWithSchema[A](
    single: SingleSearch,
    executeSubqueries: Boolean,
    answers: Option[StatementAnswers[A]]
  )(next: SingleSearch => A): ElasticResult[A] = {
    // Story 22.1 (epic 22 AD-5) — THE seam. Every direct-API path crosses it BEFORE routing
    // (`search`, `searchAsync`, `searchWithInnerHits`, `ScrollApi.scroll`, and `IndicesApi`'s
    // by-query DELETE/UPDATE bodies through `resolveDmlWithSchema`), and none of them passes
    // through `CoreDqlExtension` — so a guard placed here cannot be bypassed by a routing
    // decision, and two guards would be two places for it to go missing.
    //
    // A derived table has no index to resolve a schema against and `single.sources` yields its
    // ALIAS; a cross-index JOIN resolves only its FIRST table. MEASURED on `origin/main` before
    // this story: `client.search("SELECT o.id, c.name FROM orders o JOIN customers c ON …")`
    // returned `ElasticSuccess` over index list `[orders]` with a `match_all` body — the JOIN leg
    // silently dropped, HTTP 200, wrong answer. That is the #157 residual on the raw client API
    // (no sibling production code calls this API — every one goes through `gateway.run` — which is
    // why it survived), and the lead's ruling for this story is to close it here rather than file
    // it.
    if (single.relationalClosureRequired)
      return ElasticResult.failure(
        RelationalClosureGuard.rejection(single, operation = "search")
      )
    // TF-2b (A-11) -- a sort key that is a window varying by row is computed by no row read here:
    // refused by name on every direct-API path, before any request (never in `validate()`, so
    // arrow's JOIN planner keeps DuckDB's answer for the JOIN form)
    single.rowVaryingWindowSort match {
      case Some(reason) =>
        return ElasticResult.failure(
          ElasticError(message = reason, statusCode = Some(400), operation = Some("search"))
        )
      case None =>
    }
    // Story 22.2 — PHASE ONE. Every UNCORRELATED WHERE subquery is executed and its predicate is
    // rewritten into the literal form Elasticsearch already runs (`terms` / a literal comparison /
    // `match_all` / `match_none`) BEFORE the schema attach and the temporal resolution below, so
    // the values it injects get EXACTLY the treatment a hand-written literal list gets (an ISO-8601
    // instant string is normalised against the OUTER column's mapped format, custom formats
    // included). It runs for EVERY source shape — the single-concrete-source guard below is about
    // the OUTER schema, not about this, and `FROM a, b WHERE x IN (SELECT …)` must be rewritten too.
    // `hasWhereSubqueries` is ONE boolean per statement: zero cost for every statement without one.
    val phaseOne: SingleSearch =
      if (!single.hasWhereSubqueries) single
      else
        SubqueryResolver.resolve(single, this, executes = executeSubqueries) match {
          case ElasticSuccess(rewritten) => rewritten
          case ElasticFailure(error)     => return ElasticResult.failure(error)
        }
    // #306 -- this used to return early for a statement whose WHERE carried no temporal literal.
    // That was correct while the only job was rewriting those literals, and is WRONG now that the
    // schema is also attached to the AST: almost no statement carries a temporal WHERE literal,
    // so the lookup would be skipped for almost every query and `baseType` would stay `Any`.
    // An index PATTERN or a comma list -- `FROM logs-*`, `FROM a, b` (several sources searched as
    // one) -- answers like the single index: the schema of the indices it matches, merged field by
    // field (`IndicesApi.loadPatternSchema`), one mapping read per list, cached. Before, it attached
    // NO schema, so `FROM zwild_*` typed every column `Any` and answered `MAX(d) - MIN(d)` in
    // milliseconds where the single index answered days.
    // SCHEMA-17 (A-191) -- the schema instance the answer is stored under, on a memo miss
    var storeUnder: Option[Schema] = None
    val typed: ElasticResult[SingleSearch] = phaseOne.sources.distinct match {
      case sources if sources.nonEmpty =>
        val source = sources.mkString(",")
        // the statement typed by `schema`: the temporal literals resolved, the schema attached,
        // the resolved statement's rules checked
        def attach(schema: Schema): ElasticResult[SingleSearch] =
          TemporalLiterals(phaseOne, schema) match {
            case Right(literalsResolved) =>
              // #306 -- ATTACH the schema to the AST. `GenericIdentifier.baseType` is
              // `col.map(_.dataType)` and `col` is populated only here, inside `update`, from
              // `request.schema`; until this call existed the ONLY production caller of
              // `update(Some(schema))` was `Table.mergeWithSearch` (CTAS column inference,
              // which returns a Table rather than a statement to execute), so every executing
              // query reached `SQLTypeUtils.coerce` with `baseType = SQLTypes.Any` and NO cast
              // over a column ever emitted a conversion -- for any source type.
              //
              // Unconditional within this method's precondition, deliberately NOT scoped to
              // statements that contain a cast: `coerce` also serves `FunctionN` argument
              // coercion and CASE branch coercion, so a cast-scoped attach would make
              // `UPPER(col)` emit differently depending on whether the SAME statement
              // happened to carry a cast elsewhere -- a #205-family inconsistency that
              // depends on incidental statement content.
              //
              // Idempotent by necessity, not by luck: `SearchApi.search` resolves and then
              // routes a row query through `scrollRows` -> `ScrollApi.scroll`, which resolves
              // AGAIN, so this runs twice on that path (pinned in SchemaAttachSpec).
              val resolved = literalsResolved.update(Some(schema))
              if (resolved ne phaseOne)
                logger.debug(
                  s"Temporal literals resolved against the mapping of '$source':${resolved.where
                    .map(_.sql)
                    .getOrElse("")}"
                )
              // 🔴 Issue #384 — the rules that need the SCHEMA are checked HERE, because this
              // is the only place a resolved statement exists. `Parser.apply` validates the
              // statement it parsed, where every column is `Any`, so a TIME compared with a
              // TIMESTAMP is indistinguishable from a legal comparison at parse time. Without
              // this the mismatch reaches Elasticsearch and fails the shard with
              // `Cannot cast java.time.ZonedDateTime to java.time.LocalTime`, naming neither
              // the column nor the SQL. NOT a second `validate()` — see `validateResolved`.
              resolved.validateResolved() match {
                case Left(reason) =>
                  logger.error(s"❌ $reason")
                  ElasticResult.failure(
                    ElasticError(
                      message = reason,
                      statusCode = Some(400),
                      index = Some(source),
                      operation = Some("search")
                    )
                  )
                case Right(_) => ElasticResult.success(resolved)
              }
            case Left(reason) =>
              logger.error(s"❌ $reason")
              ElasticResult.failure(
                ElasticError(
                  message = reason,
                  statusCode = Some(400),
                  index = Some(source),
                  operation = Some("search")
                )
              )
          }
        // SCHEMA-17 (A-163) -- no schema found: what `run` does with the statement, decided here
        def noSchema(error: ElasticError): ElasticResult[SingleSearch] =
          if (
            error.statusCode.contains(404) && IndicesApi.wildcardsOnly(source) &&
            source
              .split(",")
              .forall(part => validateIndexName(part.trim.stripPrefix("-"), pattern = true).isEmpty)
          )
            // (b) a source of `*` parts only -- exclusions after them included (`e*,-e1`) -- that
            // matches no index (Elasticsearch's `allow_no_indices`: 0 rows, never a 404) is typed
            // as an EMPTY table, in both modes: `*` has no column, a named column no type
            attach(app.softnetwork.elastic.sql.schema.Table(source, columns = Nil).update())
          else if (!executeSubqueries)
            // (a) / (c) describe answers what run would: a concrete source Elasticsearch does not
            // know is its 404; any other lookup failure keeps its status -- a transient 5xx is no
            // reason to type a column ANY, the consumer retries
            ElasticResult.failure(
              error.copy(
                message =
                  if (error.statusCode.contains(404)) s"no such index [$source]" else error.message,
                index = error.index.orElse(Some(source)),
                operation = Some("describe")
              )
            )
          else unresolved(phaseOne, Some(source))
        // R-169 -- the lookup in the mode of the call ([[lookupSchema]]): `describe` reads a
        // remembered miss again, `run` skips it
        val describing = !executeSubqueries
        lookupSchema(sources, describing) match {
          case Some(lookup) =>
            // `run` records what it read here; `describe`'s lookup recorded itself
            if (!describing) recordLookup(source, lookup)
            lookup match {
              case Success(ElasticSuccess(cached)) =>
                // SCHEMA-2 (D10) -- an explicitly selected path the cached mapping lacks reloads it
                // ONCE per TTL (memoized), so a field mapped since is read by its type
                val schema = reloadedFor(phaseOne, sources, cached, describing)
                // SCHEMA-17 (A-191) -- this statement over this very schema: answered from memory
                answers match {
                  case Some(memo) if !single.hasWhereSubqueries =>
                    memo.get(single, schema) match {
                      case Some(answer) => return ElasticResult.success(answer)
                      case None => if (schemaCacheTtlMsFor(source) > 0) storeUnder = Some(schema)
                    }
                  case _ =>
                }
                attach(schema)
              case Success(ElasticFailure(error)) =>
                logger.debug(
                  s"Schema of '$source' unavailable (${error.message}) - temporal literals forwarded verbatim"
                )
                noSchema(error)
              case Failure(e) =>
                logger.debug(
                  s"Schema lookup for '$source' failed with ${e.getClass.getName} - temporal literals forwarded verbatim"
                )
                noSchema(
                  ElasticError(
                    message = s"Schema lookup for '$source' failed: ${e.getMessage}",
                    cause = Some(e),
                    statusCode = Some(500),
                    index = Some(source)
                  )
                )
            }
          // `run`'s remembered miss: the 404 it remembers (`describe` never skips its lookup)
          case None if schemaMissed(source) =>
            noSchema(ElasticError.notFound(index = source, operation = "describe"))
          case None => unresolved(phaseOne, Some(source))
        }
      case _ => unresolved(phaseOne, None)
    }
    val answered = typed.map(next)
    // `storeUnder` is set only with `answers`; a success only (A-192): a refusal is recomputed, and
    // keeps its log line
    storeUnder.foreach { schema =>
      answered match {
        case ElasticSuccess(answer) => answers.foreach(_.put(single, schema, answer))
        case _                      =>
      }
    }
    answered
  }

  /** The ONE exit of [[resolveWithSchema]] that sends a statement WITHOUT a resolved schema: a
    * mapping that could not be read, a remembered miss, a client that is not an [[IndicesApi]], no
    * index source. Every column is `Any` there, and the rules a statement must still pass are
    * `SingleSearch.validateUnresolved`'s -- refused with the 400 the resolved branch gives.
    */
  private def unresolved(
    statement: SingleSearch,
    source: Option[String]
  ): ElasticResult[SingleSearch] =
    statement.validateUnresolved() match {
      case Left(reason) =>
        logger.error(s"❌ $reason")
        ElasticResult.failure(
          ElasticError(
            message = reason,
            statusCode = Some(400),
            index = source,
            operation = Some("search")
          )
        )
      case Right(_) => ElasticResult.success(statement)
    }

  /** SCHEMA-2 (D10) -- the (source, path) pairs whose mapping was reloaded for an explicitly
    * selected path it lacked, and when: another statement selecting that path within the source's
    * TTL reads no mapping.
    *
    * Keys are caller-supplied names, so the memo is bounded the way [[schemaMisses]] is: above
    * [[schemaPathReloadPurgeThreshold]] entries an insert also drops the expired ones (each by its
    * source's TTL), and if it is STILL above four times the threshold (a client selecting thousands
    * of distinct unmapped names inside one TTL) it keeps only the insert's own entries -- the worst
    * case is then one mapping read per statement selecting such a name, never unbounded memory.
    */
  private[this] lazy val schemaPathReloads =
    new java.util.concurrent.ConcurrentHashMap[(String, String), java.lang.Long]()

  private val schemaPathReloadPurgeThreshold = 256

  /** Current size of the D10 reload memo (tests). */
  private[client] def schemaPathReloadCount: Int = schemaPathReloads.size()

  /** Remember that `source`'s mapping was reloaded at `now` for `paths` (D10), bounded. */
  private def rememberPathReloads(source: String, paths: Seq[String], now: Long): Unit = {
    paths.foreach(p => schemaPathReloads.put((source, p), java.lang.Long.valueOf(now)))
    if (schemaPathReloads.size() > schemaPathReloadPurgeThreshold) {
      schemaPathReloads
        .entrySet()
        .removeIf((e: java.util.Map.Entry[(String, String), java.lang.Long]) =>
          now - e.getValue >= schemaCacheTtlMsFor(e.getKey._1)
        )
      if (schemaPathReloads.size() > schemaPathReloadPurgeThreshold * 4) {
        schemaPathReloads.clear()
        paths.foreach(p => schemaPathReloads.put((source, p), java.lang.Long.valueOf(now)))
      }
    }
  }

  /** The paths `statement` selects explicitly (a bare column, not `*`, not a function, not an
    * UNNEST element, not a metadata field), among the items `of` keeps (SCHEMA-15: one JOIN leg's).
    */
  private def explicitPaths(
    statement: SingleSearch,
    of: Field => Boolean = _ => true
  ): Seq[String] =
    statement.select.fields.collect {
      case f
          if f.identifier.functions.isEmpty && !f.identifier.nested &&
            f.identifier.name.nonEmpty && f.identifier.name != "*" &&
            !f.identifier.name.startsWith("_") && of(f) =>
        f.identifier.name
    }.distinct

  /** [[reloadedFor]] over the paths `statement` selects explicitly. */
  private def reloadedFor(
    statement: SingleSearch,
    sources: Seq[String],
    schema: Schema,
    describing: Boolean
  ): Schema =
    reloadedFor(explicitPaths(statement), sources, schema, describing)

  /** `schema`, or -- when `paths` holds a path it lacks on ONE concrete source, not reloaded for
    * that path within the source's TTL -- the source's mapping read again
    * (`IndicesApi.invalidateSchema`, then [[lookupSchema]] in the caller's mode); `schema` when the
    * reload fails. `paths` is by name: read only for a concrete source.
    */
  private def reloadedFor(
    paths: => Seq[String],
    sources: Seq[String],
    schema: Schema,
    describing: Boolean
  ): Schema =
    this match {
      case indices: IndicesApi
          if sources.size == 1 && !sources.head.contains("*") && !sources.head.contains(",") =>
        val source = sources.head
        val missing = paths.filter(p => schema.find(p).isEmpty)
        if (missing.isEmpty) schema
        else {
          val now = System.currentTimeMillis()
          val ttl = schemaCacheTtlMsFor(source)
          val fresh = missing.filter { p =>
            Option(schemaPathReloads.get((source, p))).forall(at => now - at >= ttl)
          }
          if (fresh.isEmpty) schema
          else {
            rememberPathReloads(source, fresh, now)
            logger.debug(
              s"Mapping of '$source' reloaded for ${fresh.mkString(", ")}, absent from its cached schema"
            )
            indices.invalidateSchema(source)
            lookupSchema(sources, describing) match {
              case Some(Success(ElasticSuccess(reloaded))) => reloaded
              case _                                       => schema
            }
          }
        }
      case _ => schema
    }

  /** THE schema lookup for a statement's sources, for every consumer -- the attach
    * ([[resolveWithSchema]]) and the scope of a subquery ([[resolvedSchema]]) alike (#292): ONE
    * concrete index reads its own mapping; an index PATTERN, a comma list or several sources read
    * the mapping of every index they match, merged field by field, under the key the miss is
    * remembered by -- the sources joined with commas; a user who may not read a mapping is typed
    * from `_field_caps` ([[IndicesApi.loadQuerySchema]], SCHEMA-7 D7).
    *
    * R-169 -- and THE rule every reader of a remembered miss ([[schemaMisses]]) applies, in the
    * mode of its call (#292):
    *   - `run` (`describing = false`: the attach of an executing statement, a subquery's scope
    *     check and its inner column's type while it executes): a remembered miss skips the lookup,
    *     so the statement runs untyped while it stands; the caller records what it reads, as
    *     before;
    *   - `describe` (`describing = true`: `describe`'s attach, its pre-execution scope check,
    *     [[resolvePerTable]] 's legs, [[attachDerived]] 's sources): the source is read AGAIN,
    *     since another client may have created it since (an ingest that auto-creates it, a raw
    *     `PUT`), and the outcome is recorded here ([[recordLookup]]): found, the miss is forgotten,
    *     so the next `run` is typed; a 404, it is remembered afresh. `describe` answers what `run`
    *     answers once it reads the mapping.
    *
    * Cost: no negative caching on `describe`'s path -- a source that is still absent is looked up
    * on every describe that reads it (an error path); `run`'s negative cache is unchanged.
    *
    * `None` when no lookup is made: a client that is not an [[IndicesApi]], or a remembered miss in
    * `run`'s mode.
    */
  private def lookupSchema(
    sources: Seq[String],
    describing: Boolean
  ): Option[Try[ElasticResult[Schema]]] = {
    val source = sources.mkString(",")
    this match {
      // SCHEMA-7 (D7): ONE seam for both origins -- the mapping, or `_field_caps` where the mapping
      // is refused (`IndicesApi.loadQuerySchema`)
      case indices: IndicesApi if describing || !schemaMissed(source) =>
        val lookup = Try(indices.loadQuerySchema(source))
        if (describing) recordLookup(source, lookup)
        Some(lookup)
      case _ => None
    }
  }

  /** What a lookup of `source` -- [[lookupSchema]] 's key -- tells [[schemaMisses]]: found, the
    * miss is forgotten; a 404, it is remembered from now; any other failure is never remembered.
    */
  private def recordLookup(source: String, lookup: Try[ElasticResult[Schema]]): Unit =
    lookup match {
      case Success(ElasticSuccess(_)) => forgetSchemaMiss(source)
      case Success(ElasticFailure(error)) if error.statusCode.contains(404) =>
        rememberSchemaMiss(source)
      case _ =>
    }

  /** SCHEMA-6 (D11) -- `single` with each derived table and CTE reference typed from its body
    * (`DerivedTable.attach`), every index source by [[lookupSchema]] (cached: one read per index
    * per TTL): the typing API of the relational engine, which types the statements core refuses to
    * run. It executes nothing, routes nothing and guards nothing -- the gateway's closure refusal
    * and [[resolveWithSchema]] keep their order. A refused `UNION ALL` body fails with its refusal
    * (400).
    */
  private[elastic] def attachDerived(single: SingleSearch): ElasticResult[SingleSearch] =
    app.softnetwork.elastic.sql.query.DerivedTable.attach(single, derivedLookup) match {
      case Right(attached) => ElasticSuccess(attached)
      case Left(refusal) =>
        ElasticFailure(
          ElasticError(message = refusal, statusCode = Some(400), operation = Some("search"))
        )
    }

  /** [[attachDerived]] of each branch of `multiple`. */
  private[elastic] def attachDerived(multiple: MultiSearch): ElasticResult[MultiSearch] =
    multiple.requests
      .foldLeft[ElasticResult[Vector[SingleSearch]]](ElasticSuccess(Vector.empty)) {
        case (ElasticSuccess(done), branch) => attachDerived(branch).map(done :+ _)
        case (failure, _)                   => failure
      }
      .map(branches => multiple.copy(requests = branches))

  /** The schema of an index source for [[attachDerived]], a typing API that runs nothing:
    * [[lookupSchema]] 's in `describe`'s mode (R-169), `None` when unknown.
    */
  private def derivedLookup(sources: Seq[String]): Option[Schema] =
    lookupSchema(sources, describing = true) match {
      case Some(Success(ElasticSuccess(schema))) => Some(schema)
      case _                                     => None
    }

  /** SCHEMA-15 (D5, D6, D7) -- `single`, a cross-index JOIN body (one FROM table, standard JOIN
    * legs over indices), with every leg typed from its OWN index, by the typing single-table
    * `describe` attaches: [[attachDerived]] 's `DerivedTable.attach`, then `validateResolved`. It
    * executes nothing and guards nothing (the caller chose the body).
    *
    * `ElasticSuccess(None)`, before any read, when a key no leg registers would resolve against the
    * main table (one index name under two qualifiers, an UNNEST alias), or an item is a star (the
    * main table's columns only would be a short schema); after the reads, when any leg's schema is
    * unknown -- every leg is read first, then all or none, so a joined column never takes the main
    * table's same-named column. A type error is a 400 with `validateResolved`'s reason.
    *
    * Cost: one [[lookupSchema]] per leg (the 5-minute cache `run` shares), one attach, one
    * validation; a leg's explicitly selected path its cached mapping lacks reloads it once per TTL
    * ([[reloadedFor]], the memo `run` shares).
    */
  private[client] def resolvePerTable(single: SingleSearch): ElasticResult[Option[SingleSearch]] = {
    val from = single.from
    val main = from.mainTable.name
    val legs = (main +: from.joinedTables).distinct
    if (
      from.unnests.nonEmpty || !from.aliasesToTable.values.forall(legs.contains) ||
      single.select.fields.exists(HitReading.isStar)
    ) ElasticResult.success(None)
    else {
      // every leg read (a 404 remembered) before any is used
      val read = legs.map { leg =>
        leg -> legSchema(leg, explicitPaths(single, _.identifier.table.getOrElse(main) == leg))
      }
      if (read.exists(_._2.isEmpty)) ElasticResult.success(None)
      else {
        val schemas = read.collect { case (leg, Some(schema)) => leg -> schema }.toMap
        def refused(reason: String): ElasticResult[Option[SingleSearch]] = {
          logger.error(s"❌ $reason")
          ElasticResult.failure(
            ElasticError(
              message = reason,
              statusCode = Some(400),
              index = Some(legs.mkString(",")),
              operation = Some("describe")
            )
          )
        }
        app.softnetwork.elastic.sql.query.DerivedTable
          .attach(single, sources => schemas.get(sources.mkString(","))) match {
          case Left(refusal) => refused(refusal)
          case Right(attached) =>
            attached.validateResolved() match {
              case Left(reason) => refused(reason)
              case Right(_)     => ElasticResult.success(Some(attached))
            }
        }
      }
    }
  }

  /** One leg of [[resolvePerTable]]: [[lookupSchema]] 's schema in `describe`'s mode (a remembered
    * miss read again, the outcome recorded there, R-169), reloaded for the `paths` it lacks
    * ([[reloadedFor]]); `None` when unknown.
    */
  private def legSchema(leg: String, paths: => Seq[String]): Option[Schema] =
    lookupSchema(Seq(leg), describing = true) match {
      case Some(Success(ElasticSuccess(cached))) =>
        Some(reloadedFor(paths, Seq(leg), cached, describing = true))
      case _ => None
    }

  /** The mapped type of a column PROJECTED BY AN INNER STATEMENT, when it can be known for free
    * (story 22.2).
    *
    * `None` for a client that is not an `IndicesApi`, a remembered miss, a failed or absent schema;
    * an index pattern or a list of sources answers from its merged schema, the one
    * [[resolveWithSchema]] attaches (a field its indices disagree on is `Any`, which declines
    * nothing). The caller (`SubqueryResolver`) reads it for ONE decision: a `text` column cannot
    * carry a terms aggregation, so mode P is declined for it. An unknown mapping therefore keeps
    * the cheap default, and an Elasticsearch refusal propagates loudly with the inner statement's
    * own message. Read by `run` alone -- mode P is chosen only for a subquery that executes -- so
    * in `run`'s mode ([[lookupSchema]]).
    */
  private[client] def innerColumnType(inner: SingleSearch, name: String): Option[SQLType] =
    resolvedSchema(inner, describing = false).flatMap(_.find(name).map(_.dataType))

  /** Story 22.3 (AD-3) — the SCHEMA-aware SCOPE check, generalised from story 22.2's
    * `bareNameCorrelation`. Reached only for a statement the closure guard did NOT already route to
    * the relational engine, so it answers the two questions parse time provably cannot:
    *
    *   1. a BARE name the inner index does not map while the outer one DOES. SQL resolves a bare
    *      name innermost-first, so `cid` inside the subquery is the INNER column whenever the inner
    *      index has it — the right reading in the overwhelming majority of statements — but when
    *      BOTH mappings are in hand the other case is a correlated reference beyond reasonable
    *      doubt, and executing it as uncorrelated would send an unknown field to Elasticsearch and
    *      answer zero rows with HTTP 200. It is refused with the remedy that makes it EXECUTABLE
    *      since story 22.3b: qualify it, and the statement routes. 2. a QUALIFIED name that
    *      resolves in NO scope of the chain and is not a mapped object field of the inner index
    *      either. At parse time those two are indistinguishable (story 22.2's PD-2 assumes the
    *      object path, which is why no arm rejects it there); with the mapping in hand they are
    *      not, and the message NAMES every scope it searched.
    *
    * Any schema-absent condition answers `None` (assume inner — PD-2's documented boundary), so
    * this never turns a schema outage into a rejection.
    */
  private[client] def scopeCorrelation(
    outer: SingleSearch,
    inner: SingleSearch
  ): Option[String] =
    scopeCorrelation(outer, inner, describing = false)

  /** [[scopeCorrelation]] in the mode of the call (R-169, [[lookupSchema]]): `describing` --
    * `GatewayApi.describe`'s pre-execution checks (`SubqueryResolver.resolve(_, _, executes =
    * false)`) -- reads a remembered miss again, as describe's attach does; `run` skips it.
    */
  private[client] def scopeCorrelation(
    outer: SingleSearch,
    inner: SingleSearch,
    describing: Boolean
  ): Option[String] =
    bareNameCorrelation(outer, inner, describing)
      .orElse(unresolvedQualifier(outer, inner, describing))

  /** Question 2 of [[scopeCorrelation]]. `Schema.find(head)` answers for an OBJECT field too (it
    * returns the object column itself), so one lookup separates `address.city` from a typo.
    */
  private def unresolvedQualifier(
    outer: SingleSearch,
    inner: SingleSearch,
    describing: Boolean
  ): Option[String] =
    // 🔴 An EMPTY mapping is a mapping GAP, never evidence that a name does not exist: an index
    // created but not yet written to, or one whose dynamic mapping has not caught up, would
    // otherwise turn every dotted object path in a subquery body into a 400. Same posture as the
    // schema-absent conditions in `resolvedSchema` — a mapping we do not have must never become a
    // rejection.
    resolvedSchema(inner, describing).filter(_.columns.nonEmpty).flatMap { innerMapping =>
      val chain = SubqueryScope.chain(inner, Seq(outer))
      inner.referencedIdentifiers.iterator
        .filter(id =>
          id.tableAlias.isEmpty && id.table.isEmpty && !id.nested && id.name.contains(".")
        )
        .flatMap { id =>
          SubqueryScope.resolve(id, chain) match {
            // 🔴 The resolver sees a name the DETECTOR did not report. That is possible because the
            // two used to read different maps, and it is exactly the shape that answers HTTP 200
            // with zero rows if it executes: Elasticsearch reads `o.region` as an object path.
            // `correlationNames` now derives from `scopeOf`, so this should be unreachable —
            // it is the belt for the day the two drift again, and it fails LOUD, never silent.
            case SubqueryScope.Resolved(depth, _, _) if depth >= 1 =>
              Some(
                SubqueryScope.bareCorrelatedMessage(
                  id.name,
                  inner.sources.headOption.getOrElse("the subquery's table"),
                  outer.sources.headOption.getOrElse("the outer table")
                )
              )
            // Unresolved: a typo, or an object path. Only the mapping can tell, and it does.
            case SubqueryScope.Unresolved
                if innerMapping.find(id.name.split("\\.", 2)(0)).isEmpty =>
              Some(SubqueryScope.unresolvedMessage(id, chain, inner.sql))
            case _ => None
          }
        }
        .toSeq
        .headOption
    }

  private def bareNameCorrelation(
    outer: SingleSearch,
    inner: SingleSearch,
    describing: Boolean
  ): Option[String] =
    for {
      innerMapping <- resolvedSchema(inner, describing)
      outerMapping <- resolvedSchema(outer, describing)
      // 🔴 A name the INNER SELECT list defines as an alias is an inner name, whatever the mappings
      // say: `IN (SELECT id AS cid FROM customers ORDER BY cid)` references `cid`, which no mapping
      // carries — and rejecting it because the OUTER index happens to have a `cid` column would
      // refuse a perfectly self-contained subquery. `referencedIdentifiers` covers ORDER BY and
      // GROUP BY, which is exactly where such an alias is referenced.
      innerAliases = inner.select.fieldAliases.values.toSet
      offender <- inner.referencedIdentifiers.find { id =>
        id.tableAlias.isEmpty && !id.nested && !id.name.contains(".") &&
        id.functions.isEmpty && id.name.nonEmpty && id.name != "*" &&
        !innerAliases.contains(id.name) &&
        innerMapping.find(id.name).isEmpty && outerMapping.find(id.name).isDefined
      }
    } yield SubqueryScope.bareCorrelatedMessage(
      offender.name,
      innerMapping.name,
      outerMapping.name
    )

  /** The schema of a statement's sources, when it can be read: [[lookupSchema]] in the caller's
    * mode, the one the attach reads -- an index pattern or a list of sources included (their merged
    * schema), so a subquery over `logs-*` is scoped as one over a single index is.
    */
  private def resolvedSchema(s: SingleSearch, describing: Boolean): Option[Schema] =
    s.sources.distinct match {
      case sources if sources.nonEmpty =>
        lookupSchema(sources, describing).flatMap {
          case Success(ElasticSuccess(schema)) => Some(schema)
          case _                               => None
        }
      case _ => None
    }

  /** Sources whose schema answered 404, with the time of the miss (see [[resolveWithSchema]]). Per
    * client instance, like the schema cache it shadows. Keys are caller-supplied FROM names, so the
    * map is bounded the way #238's `shardCountCache` is: above [[schemaMissPurgeThreshold]] entries
    * an insert also purges the expired ones, and if it is STILL above four times the threshold (a
    * client probing thousands of distinct unknown names inside one TTL) it is cleared -- the worst
    * case is then today's cost, one failed lookup per statement, never unbounded memory.
    *
    * An elasticsql DDL statement through this client forgets the misses it makes stale, wherever it
    * refreshes or drops a schema-cache entry ([[forgetSchemaMissesOf]]).
    */
  private val schemaMisses =
    new java.util.concurrent.ConcurrentHashMap[String, java.lang.Long]()

  private val schemaMissPurgeThreshold = 256

  /** How long a failed schema lookup is remembered: the schema cache's DEFAULT TTL
    * (`elastic.schema-cache.ttl`), never longer than the built-in five minutes.
    *
    * 🔴 Deliberately the default and never a per-index value (story 21.8 D.3.2): this map records a
    * MISS. There is no metadata to read a TTL from, because there was no schema — an index that
    * does not exist cannot ask to be forgotten sooner.
    *
    * 🔴 And deliberately CAPPED, which the two positive caches are not. A miss is cleared by a
    * later successful load, which `run` does not even attempt while one stands, or by an elasticsql
    * DDL statement through THIS client ([[forgetSchemaMissesOf]]). An index created any other way —
    * another client, a raw `PUT`, an ingest that auto-creates it — is not seen by `run`, so a miss
    * remembered for an operator-chosen hour would leave every statement against it running with NO
    * schema attached for that hour — no `SQLTypeUtils.coerce`, no temporal-literal resolution,
    * silently (#306's skip conditions). Shortening the TTL still shortens this; making the knob
    * able to LENGTHEN it would turn a five-minute nuisance into an unbounded one.
    *
    * R-169 -- `describe` never reads this TTL: it looks a remembered miss up again on every call
    * ([[lookupSchema]]), and its successful lookup clears the miss, so the next `run` is typed.
    */
  protected def schemaMissTtlMs: Long =
    math.min(schemaCacheTtlMs, SchemaCacheSettings.DefaultTtlMs)

  /** Current size of the negative cache (tests). */
  private[client] def schemaMissCount: Int = schemaMisses.size()

  private def schemaMissed(source: String): Boolean =
    Option(schemaMisses.get(source)).exists { missedAt =>
      System.currentTimeMillis() - missedAt < schemaMissTtlMs
    }

  /** Remember a 404 miss on `source` -- an index, an alias, or the comma-joined sources of a
    * pattern or list ([[lookupSchema]]'s key) -- for [[schemaMissTtlMs]].
    *
    * `private[client]`: it is also the testkit's way to put a statement on the UNTYPED path -- the
    * one an unreadable mapping takes -- over an index that exists. Arming a miss by querying the
    * index before it exists no longer holds once the fixture is created through the same client,
    * since that DDL forgets the miss ([[forgetSchemaMissesOf]]).
    */
  private[client] def rememberSchemaMiss(source: String): Unit = {
    val now = System.currentTimeMillis()
    schemaMisses.put(source, now)
    if (schemaMisses.size() > schemaMissPurgeThreshold) {
      val ttl = schemaMissTtlMs
      schemaMisses
        .entrySet()
        .removeIf((e: java.util.Map.Entry[String, java.lang.Long]) => now - e.getValue >= ttl)
      if (schemaMisses.size() > schemaMissPurgeThreshold * 4)
        schemaMisses.clear()
    }
  }

  /** Forget the remembered miss on `key` -- an index, an alias -- if there is one. */
  private[client] def forgetSchemaMiss(key: String): Unit = {
    val _ = schemaMisses.remove(key)
  }

  /** Forget every remembered miss `index` answers now: its own, and every PATTERN or LIST key that
    * matches it ([[IndicesApi.patternKeysReading]] -- the rule the schema cache drops its pattern
    * entries by, #292). `IndicesApi` calls it wherever an elasticsql DDL statement refreshes or
    * drops `index`'s schema-cache entry -- `createIndex`, `updateSchema` (ALTER TABLE),
    * `invalidateSchema` (DROP TABLE, `deleteIndex`, the REPL `refresh`) -- and the gateway after a
    * partitioned CREATE TABLE's template, which answers the table's lookup: a miss that outlived
    * the statement would skip the lookup that now finds the mapping, and every statement over the
    * new table would run with no schema until the miss expired.
    */
  private[client] def forgetSchemaMissesOf(index: String): Unit = {
    forgetSchemaMiss(index)
    IndicesApi.patternKeysReading(schemaMisses.keySet().asScala, index).foreach(forgetSchemaMiss)
  }

  /** Forget every remembered miss (`invalidateAllSchemas`, the REPL `refresh` with no index). */
  private[client] def forgetAllSchemaMisses(): Unit = schemaMisses.clear()

  /** [[resolveWithSchema]] over every request of a `UNION ALL`; the first rejection wins. */
  private[client] def resolveWithSchema(multiple: MultiSearch): ElasticResult[MultiSearch] =
    resolveWithSchema(multiple, executeSubqueries = true)

  /** [[resolveWithSchema]] over every request, each through the single statement's ONE body. */
  private[client] def resolveWithSchema(
    multiple: MultiSearch,
    executeSubqueries: Boolean
  ): ElasticResult[MultiSearch] = {
    // Story 22.6 — only `UNION ALL` is an Elasticsearch `_msearch`; UNION (de-duplicating),
    // UNION DISTINCT, INTERSECT [ALL] and EXCEPT [ALL] all need the relational engine. Refuse HERE,
    // before any branch is resolved or any request is built: this is the ONE seam every direct-API
    // path crosses, so a de-duplicating UNION can never degrade into a UNION ALL that returns
    // duplicates with HTTP 200 — the silent-wrong-answer mode this operator family invites.
    if (!multiple.isUnionAllOnly)
      return ElasticResult.failure(
        RelationalClosureGuard.rejection(multiple, operation = "search")
      )
    val zero: ElasticResult[Seq[SingleSearch]] = ElasticResult.success(Seq.empty)
    multiple.requests.foldLeft(zero) {
      case (ElasticSuccess(acc), request) =>
        (if (executeSubqueries) resolveWithSchema(request)
         else resolveWithSchema(request, executeSubqueries = false)) match {
          case ElasticSuccess(resolved) => ElasticResult.success(acc :+ resolved)
          case ElasticFailure(error)    => ElasticResult.failure(error)
        }
      case (failure, _) => failure
    } match {
      case ElasticSuccess(resolved) =>
        // Story 22.6 — with each branch's schema attached, bare columns are TYPED: this is where
        // the pairwise compatibility check is asked. This is the only type guard the family has —
        // DuckDB casts implicitly across branches, so the relational engine is never a backstop
        // either.
        //
        // 🔴 The lead's ruling of 2026-10-05: no TYPE refusal before the column types are known.
        // Parsing no longer asks it at all, and with NO schema attached to any branch (a client
        // that is not an `IndicesApi`, mappings that cannot be read or that disagree) nothing is
        // refused on types: Elasticsearch answers, exactly as for a single statement. A branch
        // without a schema keeps its bare columns `Any`, which pass.
        //
        // The OPERATORS go with the branches: the one verdict the relational engine's caller asks
        // too, typed over the operator tree (only `UNION ALL` reaches this line today). It refuses
        // only what fails when the statement runs: a date beside a number, a nested type beside
        // another.
        //
        // SCHEMA-17 (A-165): the `SELECT *` legs typed from their mappings, as their rows are built,
        // are typed by the same lattice -- a date beside a number under one name refused (#420)
        (if (resolved.exists(_.schema.isDefined))
           MultiSearch.branchTypes(resolved, multiple.resolvedOperators).flatMap { _ =>
             MultiSearch.starUnion(resolved) match {
               case Some(Left(reason)) => Left(reason)
               case _                  => Right(())
             }
           }
         else Right(())) match {
          case Left(reason) =>
            ElasticResult.failure(
              ElasticError(
                message = reason,
                statusCode = Some(400),
                operation = Some("search")
              )
            )
          case Right(()) =>
            val unchanged = resolved.zip(multiple.requests).forall { case (a, b) => a eq b }
            ElasticResult.success(if (unchanged) multiple else multiple.copy(requests = resolved))
        }
      case ElasticFailure(error) => ElasticResult.failure(error)
    }
  }

  // ========================================================================
  // PUBLIC METHODS
  // ========================================================================

  /** The client's refusal for a statement that did not parse -- WITH the parser's own reason when
    * there is one (issue #389 / F7).
    *
    * 🔴 `SelectStatement.statement` is an `Option`, so a rejection arriving through it used to be
    * reported as the generic sentence below and the reason -- computed, formatted, and naming the
    * clause and its remedy -- was thrown away. Tolerable while the rejections were syntax errors
    * the user can see; a whole family of SEMANTIC refusals now lands here.
    */
  private def invalidSearchRequest(statement: SearchStatement, query: String): String =
    (statement match {
      case s: SelectStatement => s.parseError
      case _                  => None
    }).getOrElse(s"SQL query does not contain a valid search request\n$query")

  /** Search for documents / aggregations matching the SQL query.
    *
    * @param statement
    *   the SQL query to execute
    * @return
    *   the Elasticsearch response
    */
  def search(
    statement: SearchStatement
  )(implicit context: ConversionContext): ElasticResult[ElasticResponse] = {
    implicit def timestamp: Long = System.currentTimeMillis()
    val query = statement.sql
    statement match {
      case select: SelectStatement =>
        select.statement match {
          case Some(statement: SingleSearch) =>
            search(statement.copy(score = select.score))
          case Some(statement: MultiSearch) =>
            search(statement)
          case None =>
            logger.error(
              s"❌ Failed to execute search for query \n${statement.sql}"
            )
            ElasticResult.failure(
              ElasticError(
                message = invalidSearchRequest(statement, query),
                operation = Some("search")
              )
            )
        }
      case parsed: SingleSearch =>
        // #276 -- resolve temporal literals against the mapped `date` columns BEFORE rendering
        resolveWithSchema(parsed) match {
          case ElasticSuccess(single) => searchResolved(single, query)
          case ElasticFailure(error)  => ElasticResult.failure(error)
        }

      case parsed: MultiSearch =>
        val multiple = resolveWithSchema(parsed) match {
          case ElasticSuccess(resolved) => resolved
          case ElasticFailure(error)    => return ElasticResult.failure(error)
        }
        // Story 22.6 — an `_msearch` leg is ONE-SHOT: a row-shaped leg with no bounding LIMIT
        // gets Elasticsearch's default 10 hits with HTTP 200. That is issue #209's family, one
        // venue over, and this story pins this path as "the fast path" — pinning a silently
        // truncating request byte-for-byte would pin a defect as a contract. Such a leg is
        // executed through `search(leg)`, which routes it through scroll/PIT exactly as the same
        // statement executes on its own, and the legs are concatenated IN ORDER. Every other
        // shape (every leg LIMITed within `max_result_window`, or aggregation-shaped) keeps the
        // single `_msearch`, byte-for-byte the request emitted before this story.
        if (unionAllNeedsPerLeg(multiple))
          return unionAllByLeg(multiple, query)
        val legs = unionAllLegRequests(
          multiple,
          multiple.requests.map { query =>
            ElasticQuery(
              query,
              collection.immutable.Seq(query.sources: _*),
              explodeNested = multiple.explodeNested
            )
          }
        )
        val elasticQueries = ElasticQueries(
          legs.map(_._1).toList,
          sql = Some(query),
          explodeNested = multiple.explodeNested
        )
        multiSearch(
          elasticQueries,
          multiple.fieldAliases,
          multiple.sqlAggregations,
          // The result's column NAMES come from the FIRST leg (SQL-92 §7.10). Everything a leg
          // needs to build its OWN rows — aliases, projection, nested-hits mapping — travels
          // per leg below, as do the row-invariant CONSTANTS (#253 FOLD-IN 1).
          unionAllOutputFieldNames(multiple),
          multiple.requests.headOption.map(_.nestedHitsMappings).getOrElse(Map.empty),
          multiple.requests.map(rowInvariantsOf),
          unionAllLegProjections(multiple, legs.map(_._2.order))
        ) match {
          // a leg whose first groups its page does not hold, or cannot be asked: each leg as it
          // answers on its own
          case ElasticFailure(error)
              if HiddenGroups.in(error).isDefined || legs.exists(_._2.placed) =>
            unionAllByLeg(multiple.update(), query)
          case result => result.map(_.copy(schema = unionAllSchema(multiple)))
        }

      case _ =>
        logger.error(
          s"❌ Failed to execute search for query \n${statement.sql}"
        )
        ElasticResult.failure(
          ElasticError(
            message = invalidSearchRequest(statement, query),
            operation = Some("search")
          )
        )
    }
  }

  /** Convert SELECT aggregations to ClientAggregations, applying percentile coalescing: columns
    * sharing a value column / `cont` flag / partition become delegates of the first (owner) column
    * and read their value from the owner's shared ES `percentiles` response node. Mirrors the
    * bridge's percent-merge (both call [[PercentileAgg.coalescePlan]] on the same SELECT-ordered
    * items, so they always pick the same owner).
    */
  private def toClientAggregations(
    aggregations: ListMap[String, SQLAggregation]
  ): ListMap[String, ClientAggregation] = {
    val aggs0 = aggregations.map(kv => kv._1 -> implicitly[ClientAggregation](kv._2))
    val percentileItems = aggregations.toSeq.collect {
      case (name, sa) if sa.aggType.isInstanceOf[PercentileAgg] =>
        name -> sa.aggType.asInstanceOf[PercentileAgg]
    }
    if (percentileItems.size < 2) aggs0
    else {
      val plan = PercentileAgg.coalescePlan(percentileItems)
      aggs0.map { case (name, ca) =>
        name -> (if (plan.isDelegate(name)) ca.copy(sourceAgg = plan.ownerOf.get(name)) else ca)
      }
    }
  }

  /** The ROW-INVARIANT constants a statement contributes to its own rows (#253 FOLD-IN 1).
    *
    * Handed to the parse layer as ordinary statement-derived data, exactly like `fieldAliases` and
    * the output `fields`, and SEEDED into `parseAggregations`' `parentContext` so each constant is
    * placed once as the rows are built rather than by a second pass over them.
    *
    * No `returnsRows` guard is needed: `parseAggregations` IS the aggregation path by construction,
    * so a row-shaped statement never reaches the seed. The empty default is what every scroll-page
    * caller gets.
    */
  private def rowInvariantsOf(single: SingleSearch): ListMap[String, Any] =
    single.rowInvariantProjection

  /** Search for documents / aggregations matching the Elasticsearch query.
    *
    * @param elasticQuery
    *   the Elasticsearch query
    * @param fieldAliases
    *   the field aliases
    * @param aggregations
    *   the SQL aggregations
    * @return
    *   the Elasticsearch response
    */
  def singleSearch(
    elasticQuery: ElasticQuery,
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, SQLAggregation],
    fields: Seq[String] = Seq.empty,
    nestedHits: Map[String, Seq[(String, String)]] = Map.empty,
    rowInvariants: ListMap[String, Any] = ListMap.empty
  )(implicit context: ConversionContext): ElasticResult[ElasticResponse] =
    singleSearchInternal(
      elasticQuery,
      fieldAliases,
      aggregations,
      fields,
      nestedHits,
      rowInvariants
    )

  /** [[singleSearch]] with an explicit document-id retention decision. `retainDocumentId = true` is
    * reserved for the window-enrichment base query, which matches rows to their ranking ordinals by
    * document id AFTER parsing (the id is stripped again after enrichment).
    *
    * `order` is the order, the OFFSET and the LIMIT of a GROUP BY's rows
    * ([[ElasticConversion.groupedRows]]), read beside the response they come from. A response that
    * does not tell the statement's first groups is a failure caused by [[HiddenGroups]], which
    * [[groupsOf]] answers.
    *
    * `wholePage`: the request is one of those that must tell the first groups, an earlier page
    * having hidden some ([[GroupsRequest]]). It is never answered without its NULL groups (R-2c-1),
    * which may be among them.
    */
  private[client] def singleSearchInternal(
    elasticQuery: ElasticQuery,
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, SQLAggregation],
    fields: Seq[String] = Seq.empty,
    nestedHits: Map[String, Seq[(String, String)]] = Map.empty,
    rowInvariants: ListMap[String, Any] = ListMap.empty,
    retainDocumentId: Boolean = false,
    order: Option[GroupedRowOrder] = None,
    wholePage: Boolean = false
  )(implicit context: ConversionContext): ElasticResult[ElasticResponse] = {
    val sql = elasticQuery.sql
    val query = elasticQuery.query
    val indices = elasticQuery.indices.mkString(",")

    searchTreeAsSent(elasticQuery, wholePage) match {
      case ElasticSuccess((sent, response)) =>
        val aggs = toClientAggregations(aggregations)
        parsedRows(
          parseResponseTree(
            response,
            fieldAliases,
            aggs,
            fields,
            nestedHits,
            elasticQuery.explodeNested,
            retainDocumentId,
            Seq(rowInvariants)
          ).map(rows => order.fold(rows)(groupedRows(response, rows, _)))
        ) match {
          case ElasticFailure(error) if HiddenGroups.in(error).isDefined =>
            ElasticResult.failure(error)
          case success @ ElasticSuccess(_) =>
            logger.info(
              s"✅ Successfully parsed search results for query \n$elasticQuery\nin indices '$indices'"
            )
            ElasticResult.success(
              ElasticResponse(
                sql,
                // the body that answered: without its NULL groups after R-2c-1's one retry
                sent.query,
                success.value,
                fieldAliases,
                aggs,
                SchemaColumns.schemaOf(context)
              )
            )
          case ElasticFailure(error) =>
            logger.error(
              s"❌ Failed to parse search results for query \n${sql
                .getOrElse(query)}\nin indices '$indices' -> ${error.message}"
            )
            ElasticResult.failure(
              error.copy(
                operation = Some("search"),
                index = Some(elasticQuery.indices.mkString(","))
              )
            )
        }
      case ElasticFailure(error) => ElasticResult.failure(error)
    }

  }

  /** TF-2b (D8) -- the rows a response was read to, as a result: a failure the reading raised with
    * a message and a status of its own (an [[ElasticError]]: the internal error of a statement's
    * mixed response, `ElasticConversion.mixedRowsRefusal`) keeps them; any other failure is
    * `ElasticResult.fromTry`'s, as before.
    */
  private def parsedRows[T](parsed: Try[T]): ElasticResult[T] =
    parsed match {
      case scala.util.Failure(named: ElasticError) => ElasticFailure(named)
      case other                                   => ElasticResult.fromTry(other)
    }

  /** The response of ONE search, as Elasticsearch answers it: the body validated, a failed shard a
    * failure (`failedShardsAsFailure`), each error mapped as every search maps it. The one
    * execution of [[singleSearchInternal]] and of a window statement's aggregation search, which
    * reads the response per root (TF-2a, D6).
    */
  private def searchTree(elasticQuery: ElasticQuery): ElasticResult[JsonNode] =
    searchTreeAsSent(elasticQuery).map(_._2)

  /** [[searchTree]], with the request that answered: `elasticQuery`, or the same request without
    * its NULL groups after R-2c-1's one retry ([[executeSingleSearchOrWithoutNullGroups]]), unless
    * it must tell a `wholePage`.
    */
  private def searchTreeAsSent(
    elasticQuery: ElasticQuery,
    wholePage: Boolean = false
  ): ElasticResult[(ElasticQuery, JsonNode)] = {
    validateJson("search", elasticQuery.query) match {
      case Some(error) =>
        return ElasticResult.failure(
          error.copy(
            message = s"Invalid query: ${error.message}",
            statusCode = Some(400),
            index = Some(elasticQuery.indices.mkString(",")),
            operation = Some("search")
          )
        )
      case None => // continue
    }

    val sql = elasticQuery.sql
    val query = elasticQuery.query
    val indices = elasticQuery.indices.mkString(",")

    logger.info(
      s"🔍 Searching with query \n$elasticQuery\nin indices '$indices'"
    )

    executeSingleSearchOrWithoutNullGroups(elasticQuery, indices, wholePage) match {
      case (sent, ElasticSuccess(Some(response))) =>
        logger.info(
          s"✅ Successfully executed search for query \n$sent\nin indices '$indices'"
        )
        ElasticResult.success((sent, response))
      case (_, ElasticSuccess(_)) =>
        val error =
          ElasticError(
            message = s"Failed to execute search for query \n$elasticQuery\nin indices '$indices'",
            index = Some(indices),
            operation = Some("search")
          )
        logger.error(s"❌ ${error.message}")
        ElasticResult.failure(error)
      case (_, ElasticFailure(error)) =>
        logger.error(
          s"❌ Failed to execute search for query \n${sql
            .getOrElse(query)}\nin indices '$indices' -> ${error.message}"
        )
        ElasticResult.failure(
          enrichBoundError(error).copy(
            operation = Some("search"),
            index = Some(elasticQuery.indices.mkString(","))
          )
        )
    }
  }

  /** TF-2c (R-2c-1) -- `elasticQuery` executed, with the request that answered it: `elasticQuery`
    * itself, or -- when its body carries NULL groups ([[NullGroupBodies.carries]]) and
    * Elasticsearch refuses it with `search.max_buckets` (`SubqueryResolver.mentionsTooManyBuckets`,
    * the ONE predicate, #292) -- the same request without them, sent ONCE and answered as 0.25.0
    * answers it, with one WARN naming the setting once it has answered ([[answeredWithout]]). Only
    * that failure pays the second request, and never one that must tell a `wholePage`: the refusal
    * is then the answer.
    */
  private def executeSingleSearchOrWithoutNullGroups(
    elasticQuery: ElasticQuery,
    indices: String,
    wholePage: Boolean
  ): (ElasticQuery, ElasticResult[Option[JsonNode]]) =
    failedShardsAsFailure(executeSingleSearch(elasticQuery), Some(indices)) match {
      case ElasticFailure(error)
          if !wholePage && refusedForItsNullGroups(elasticQuery.query, error) =>
        val without = withoutNullGroups(elasticQuery)
        answeredWithout(
          without,
          failedShardsAsFailure(executeSingleSearch(without), Some(indices)),
          indices
        )
      case result => (elasticQuery, result)
    }

  /** The async twin of [[executeSingleSearchOrWithoutNullGroups]]. A client that fails the future
    * rather than answering an `ElasticFailure` (#224) is read the same way; any other failed future
    * is left to the caller's own recovery.
    */
  private def executeSingleSearchAsyncOrWithoutNullGroups(
    elasticQuery: ElasticQuery,
    indices: String,
    wholePage: Boolean
  )(implicit ec: ExecutionContext): Future[(ElasticQuery, ElasticResult[Option[JsonNode]])] = {
    def retry(): Future[(ElasticQuery, ElasticResult[Option[JsonNode]])] = {
      val without = withoutNullGroups(elasticQuery)
      executeSingleSearchAsync(without).map(r =>
        answeredWithout(without, failedShardsAsFailure(r, Some(indices)), indices)
      )
    }
    executeSingleSearchAsync(elasticQuery)
      .map(failedShardsAsFailure(_, Some(indices)))
      .transformWith {
        case Success(ElasticFailure(error))
            if !wholePage && refusedForItsNullGroups(elasticQuery.query, error) =>
          retry()
        case Success(result) => Future.successful((elasticQuery, result))
        case Failure(t)
            if !wholePage && refusedForItsNullGroups(
              elasticQuery.query,
              ElasticError(message = t.getMessage, cause = Some(t))
            ) =>
          retry()
        case Failure(t) => Future.failed(t)
      }
  }

  /** Did Elasticsearch refuse `body` for the buckets its NULL groups add (R-2c-1)? */
  private def refusedForItsNullGroups(body: String, error: ElasticError): Boolean =
    NullGroupBodies.carries(body) && SubqueryResolver.mentionsTooManyBuckets(error)

  /** `elasticQuery` without its NULL groups: the request 0.25.0 sent. */
  private def withoutNullGroups(elasticQuery: ElasticQuery): ElasticQuery =
    elasticQuery.copy(query = NullGroupBodies.without(elasticQuery.query))

  /** `sent` -- the request without its NULL groups -- with its `result`, and R-2c-1's ONE WARN once
    * that request has ANSWERED (R0-5): a retry refused too answers the refusal, with no WARN
    * claiming an answer. An `_msearch` item refused as a whole (`ShardFailures.itemErrors`) is no
    * answer either.
    */
  private def answeredWithout[Q](
    sent: Q,
    result: ElasticResult[Option[JsonNode]],
    indices: String
  ): (Q, ElasticResult[Option[JsonNode]]) = {
    result match {
      case ElasticSuccess(Some(tree)) if ShardFailures.itemErrors(tree).isEmpty =>
        logger.warn(NullGroupBodies.warning(indices))
      case _ =>
    }
    (sent, result)
  }

  /** The multi-search twin of [[executeSingleSearchOrWithoutNullGroups]]: an `_msearch` a leg of
    * which carries NULL groups, refused with `search.max_buckets`, is sent ONCE more, every leg
    * without them. Elasticsearch refuses it as a whole (an `ElasticFailure`), or -- the usual case
    * -- refuses one of its ITEMS inside an answered `_msearch`: the item's `error`, which
    * `failedShardsAsFailure` does not read (`_shards` only) and the response parser would answer as
    * `Elasticsearch errors in multi-search` ([[refusedForItsNullGroups]] reads both).
    */
  private def executeMultiSearchOrWithoutNullGroups(
    elasticQueries: ElasticQueries
  ): (ElasticQueries, ElasticResult[Option[JsonNode]]) = {
    val indices = elasticQueries.queries.flatMap(_.indices).distinct.mkString(",")
    val result = failedShardsAsFailure(executeMultiSearch(elasticQueries), Some(indices))
    if (refusedForItsNullGroups(elasticQueries, result)) {
      val without = withoutNullGroups(elasticQueries)
      answeredWithout(
        without,
        failedShardsAsFailure(executeMultiSearch(without), Some(indices)),
        indices
      )
    } else (elasticQueries, result)
  }

  /** The async twin of [[executeMultiSearchOrWithoutNullGroups]]. A client that fails the future
    * rather than answering an `ElasticFailure` (#224) is read the same way; any other failed future
    * is left to the caller's own recovery.
    */
  private def executeMultiSearchAsyncOrWithoutNullGroups(
    elasticQueries: ElasticQueries
  )(implicit ec: ExecutionContext): Future[(ElasticQueries, ElasticResult[Option[JsonNode]])] = {
    val indices = elasticQueries.queries.flatMap(_.indices).distinct.mkString(",")
    def retry(): Future[(ElasticQueries, ElasticResult[Option[JsonNode]])] = {
      val without = withoutNullGroups(elasticQueries)
      executeMultiSearchAsync(without).map(r =>
        answeredWithout(without, failedShardsAsFailure(r, Some(indices)), indices)
      )
    }
    executeMultiSearchAsync(elasticQueries)
      .map(failedShardsAsFailure(_, Some(indices)))
      .transformWith {
        case Success(result) if refusedForItsNullGroups(elasticQueries, result) => retry()
        case Success(result) => Future.successful((elasticQueries, result))
        case Failure(t)
            if refusedForItsNullGroups(
              elasticQueries,
              ElasticFailure(ElasticError(message = t.getMessage, cause = Some(t)))
            ) =>
          retry()
        case Failure(t) => Future.failed(t)
      }
  }

  /** Every leg of `elasticQueries` without its NULL groups: the `_msearch` 0.25.0 sent. */
  private def withoutNullGroups(elasticQueries: ElasticQueries): ElasticQueries =
    elasticQueries.copy(queries = elasticQueries.queries.map { q =>
      if (NullGroupBodies.carries(q.query)) q.copy(query = NullGroupBodies.without(q.query)) else q
    })

  /** Did Elasticsearch refuse `elasticQueries` -- as a whole, or one of its items -- for the
    * buckets the NULL groups of its legs add (R-2c-1)? The refusal first (an answered `_msearch`
    * with no failed item costs one look at each item), then whether a leg carries NULL groups.
    */
  private def refusedForItsNullGroups(
    elasticQueries: ElasticQueries,
    result: ElasticResult[Option[JsonNode]]
  ): Boolean = {
    val refused = result match {
      case ElasticFailure(error) => SubqueryResolver.mentionsTooManyBuckets(error)
      case ElasticSuccess(Some(tree)) =>
        ShardFailures.itemErrors(tree).exists(SubqueryResolver.mentionsTooManyBuckets)
      case _ => false
    }
    refused && elasticQueries.queries.exists(q => NullGroupBodies.carries(q.query))
  }

  /** Multi-search with Elasticsearch queries.
    *
    * @param elasticQueries
    *   Elasticsearch queries
    * @param fieldAliases
    *   field aliases
    * @param aggregations
    *   SQL aggregations
    * @return
    *   the combined Elasticsearch response
    */
  def multiSearch(
    elasticQueries: ElasticQueries,
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, SQLAggregation],
    fields: Seq[String] = Seq.empty,
    nestedHits: Map[String, Seq[(String, String)]] = Map.empty,
    rowInvariants: Seq[ListMap[String, Any]] = Seq.empty,
    legProjections: Seq[LegProjection] = Seq.empty
  )(implicit context: ConversionContext): ElasticResult[ElasticResponse] = {
    elasticQueries.queries.flatMap { elasticQuery =>
      validateJson("search", elasticQuery.query).map(error =>
        elasticQuery.indices.mkString(",") -> error.message
      )
    } match {
      case Nil => // continue
      case errors =>
        return ElasticResult.failure(
          ElasticError(
            message = s"Invalid queries: ${errors.map(_._2).mkString(",")}",
            statusCode = Some(400),
            index = Some(errors.map(_._1).mkString(",")),
            operation = Some("multiSearch")
          )
        )
    }

    val sql = elasticQueries.sql.orElse(
      Option(elasticQueries.queries.flatMap(_.sql).mkString("\nUNION ALL\n"))
    )

    logger.debug(
      s"🔍 Multi-searching with query \n$elasticQueries"
    )

    executeMultiSearchOrWithoutNullGroups(elasticQueries) match {
      case (sent, ElasticSuccess(Some(response))) =>
        logger.info(
          s"✅ Successfully executed multi-search for query \n$elasticQueries"
        )
        val aggs = toClientAggregations(aggregations)
        parsedRows(
          parseResponseTree(
            response,
            fieldAliases,
            aggs,
            fields,
            nestedHits,
            elasticQueries.explodeNested,
            rowInvariants = rowInvariants,
            legProjections = legProjections
          )
        ) match {
          case success @ ElasticSuccess(_) =>
            logger.info(
              s"✅ Successfully parsed multi-search results for query '$elasticQueries'"
            )
            ElasticResult.success(
              ElasticResponse(
                sql,
                // the bodies that answered: without their NULL groups after R-2c-1's one retry
                sent.multiQuery,
                success.value,
                fieldAliases,
                aggs
              )
            )
          case ElasticFailure(error) if HiddenGroups.in(error).isDefined =>
            ElasticResult.failure(error)
          case ElasticFailure(error) =>
            logger.error(
              s"❌ Failed to parse multi-search results for query \n$elasticQueries\n -> ${error.message}"
            )
            ElasticResult.failure(
              error.copy(
                operation = Some("multiSearch")
              )
            )
        }
      case (_, ElasticSuccess(_)) =>
        val error =
          ElasticError(
            message = s"Failed to execute multi-search for query \n$elasticQueries",
            operation = Some("multiSearch")
          )
        logger.error(s"❌ ${error.message}")
        ElasticResult.failure(error)
      case (_, ElasticFailure(error)) =>
        logger.error(
          s"❌ Failed to execute multi-search for query \n$elasticQueries\n -> ${error.message}"
        )
        ElasticResult.failure(
          enrichBoundError(error).copy(
            operation = Some("multiSearch")
          )
        )
    }
  }

  // ========================================================================
  // ASYNCHRONOUS SEARCH METHODS
  // ========================================================================

  /** Asynchronous search for documents / aggregations matching the SQL query.
    *
    * @param sqlQuery
    *   the SQL query
    * @return
    *   a Future containing the Elasticsearch response
    */
  def searchAsync(
    statement: SearchStatement
  )(implicit
    ec: ExecutionContext,
    context: ConversionContext
  ): Future[ElasticResult[ElasticResponse]] = {
    implicit def timestamp: Long = System.currentTimeMillis()
    statement match {
      case select: SelectStatement =>
        select.statement match {
          case Some(statement: SingleSearch) =>
            searchAsync(statement.copy(score = select.score))
          case Some(statement: MultiSearch) =>
            searchAsync(statement)
          case None =>
            logger.error(
              s"❌ Failed to execute asynchronous search for query '${statement.sql}'"
            )
            Future.successful(
              ElasticResult.failure(
                ElasticError(
                  message = invalidSearchRequest(statement, statement.sql),
                  operation = Some("searchAsync")
                )
              )
            )
        }

      case parsed: SingleSearch =>
        // #276 -- resolve temporal literals against the mapped `date` columns BEFORE rendering
        resolveWithSchema(parsed) match {
          case ElasticSuccess(single) => searchResolvedAsync(single)
          case ElasticFailure(error)  => Future.successful(ElasticResult.failure(error))
        }

      case parsed: MultiSearch =>
        val multiple = resolveWithSchema(parsed) match {
          case ElasticSuccess(resolved) => resolved
          case ElasticFailure(error)    => return Future.successful(ElasticResult.failure(error))
        }
        // Story 22.6 — the async twin of the per-leg route; see `search`'s arm.
        if (unionAllNeedsPerLeg(multiple))
          return unionAllByLegAsync(multiple, statement.sql)
        val legs = unionAllLegRequests(
          multiple,
          multiple.requests.map { query =>
            ElasticQuery(
              query,
              collection.immutable.Seq(query.sources: _*)
            )
          }
        )
        val elasticQueries = ElasticQueries(legs.map(_._1).toList)
        multiSearchAsync(
          elasticQueries,
          multiple.fieldAliases,
          multiple.sqlAggregations,
          // See `search`'s arm: first leg names the columns, every leg builds its own rows.
          unionAllOutputFieldNames(multiple),
          multiple.requests.headOption.map(_.nestedHitsMappings).getOrElse(Map.empty),
          multiple.requests.map(rowInvariantsOf),
          unionAllLegProjections(multiple, legs.map(_._2.order))
        ).flatMap {
          // the async twin: see `search`'s arm
          case ElasticFailure(error)
              if HiddenGroups.in(error).isDefined || legs.exists(_._2.placed) =>
            unionAllByLegAsync(multiple.update(), statement.sql)
          case result =>
            Future.successful(result.map(_.copy(schema = unionAllSchema(multiple))))
        }

      case _ =>
        val query = statement.sql
        logger.error(
          s"❌ Failed to execute asynchronous search for query '$query'"
        )
        Future.successful(
          ElasticResult.failure(
            ElasticError(
              message = invalidSearchRequest(statement, query),
              operation = Some("searchAsync")
            )
          )
        )
    }
  }

  /** Asynchronous search for documents / aggregations matching the Elasticsearch query.
    *
    * @param elasticQuery
    *   the Elasticsearch query
    * @param fieldAliases
    *   the field aliases
    * @param aggregations
    *   the SQL aggregations
    * @return
    *   a Future containing the Elasticsearch response
    */
  def singleSearchAsync(
    elasticQuery: ElasticQuery,
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, SQLAggregation],
    fields: Seq[String] = Seq.empty,
    nestedHits: Map[String, Seq[(String, String)]] = Map.empty,
    rowInvariants: ListMap[String, Any] = ListMap.empty
  )(implicit
    ec: ExecutionContext,
    context: ConversionContext
  ): Future[ElasticResult[ElasticResponse]] =
    singleSearchAsyncInternal(
      elasticQuery,
      fieldAliases,
      aggregations,
      fields,
      nestedHits,
      rowInvariants
    )

  /** [[singleSearchAsync]] with the `order` of a GROUP BY's rows: the async twin of
    * [[singleSearchInternal]].
    */
  private[client] def singleSearchAsyncInternal(
    elasticQuery: ElasticQuery,
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, SQLAggregation],
    fields: Seq[String] = Seq.empty,
    nestedHits: Map[String, Seq[(String, String)]] = Map.empty,
    rowInvariants: ListMap[String, Any] = ListMap.empty,
    order: Option[GroupedRowOrder] = None,
    wholePage: Boolean = false
  )(implicit
    ec: ExecutionContext,
    context: ConversionContext
  ): Future[ElasticResult[ElasticResponse]] = {
    val sql = elasticQuery.sql
    val query = elasticQuery.query
    val indices = elasticQuery.indices.mkString(",")
    executeSingleSearchAsyncOrWithoutNullGroups(elasticQuery, indices, wholePage)
      .flatMap {
        case (sent, ElasticSuccess(Some(response))) =>
          logger.info(
            s"✅ Successfully executed asynchronous search for query \n$sent\nin indices '$indices'"
          )
          val aggs = toClientAggregations(aggregations)
          parsedRows(
            parseResponseTree(
              response,
              fieldAliases,
              aggs,
              fields,
              nestedHits,
              elasticQuery.explodeNested,
              rowInvariants = Seq(rowInvariants)
            ).map(rows => order.fold(rows)(groupedRows(response, rows, _)))
          ) match {
            case ElasticFailure(error) if HiddenGroups.in(error).isDefined =>
              Future.successful(ElasticResult.failure(error))
            case success @ ElasticSuccess(_) =>
              logger.info(
                s"✅ Successfully parsed search results for query \n$elasticQuery\nin indices '$indices'"
              )
              Future.successful(
                ElasticResult.success(
                  ElasticResponse(
                    sql,
                    // the body that answered: without its NULL groups after R-2c-1's one retry
                    sent.query,
                    success.value,
                    fieldAliases,
                    aggs,
                    SchemaColumns.schemaOf(context)
                  )
                )
              )
            case ElasticFailure(error) =>
              logger.error(
                s"❌ Failed to parse search results for query \n${sql
                  .getOrElse(query)}\nin indices '$indices' -> ${error.message}"
              )
              Future.successful(
                ElasticResult.failure(
                  error.copy(
                    operation = Some("searchAsync"),
                    index = Some(indices)
                  )
                )
              )
          }
        case (_, ElasticSuccess(_)) =>
          val error =
            ElasticError(
              message =
                s"Failed to execute asynchronous search for query \n$elasticQuery\nin indices '$indices'",
              index = Some(elasticQuery.indices.mkString(",")),
              operation = Some("searchAsync")
            )
          logger.error(s"❌ ${error.message}")
          Future.successful(ElasticResult.failure(error))
        case (_, ElasticFailure(error)) =>
          logger.error(
            s"❌ Failed to execute asynchronous search for query \n${sql
              .getOrElse(query)}\nin indices '$indices' -> ${error.message}"
          )
          Future.successful(
            ElasticResult.failure(
              enrichBoundError(error).copy(
                operation = Some("searchAsync"),
                index = Some(elasticQuery.indices.mkString(","))
              )
            )
          )
      }
      .recover {
        // Issue #224 — some client implementations surface an execution failure as a FAILED future
        // rather than an ElasticFailure; without this recover the raw Throwable propagates to the
        // consumer, which typically flattens it into an opaque generic error. Honor the
        // ElasticResult contract here (and translate a max_result_window rejection on the way).
        case t: Throwable =>
          logger.error(
            s"❌ Failed to execute asynchronous search for query \n${sql
              .getOrElse(query)}\nin indices '$indices' -> ${t.getMessage}"
          )
          ElasticResult.failure(
            enrichBoundError(
              ElasticError(
                message = s"Failed to execute search: ${t.getMessage}",
                cause = Some(t),
                operation = Some("searchAsync"),
                index = Some(indices)
              )
            )
          )
      }
  }

  /** Asynchronous multi-search with Elasticsearch queries.
    *
    * @param elasticQueries
    *   the Elasticsearch queries
    * @param fieldAliases
    *   the field aliases
    * @param aggregations
    *   the SQL aggregations
    * @return
    *   a Future containing the combined Elasticsearch response
    */
  def multiSearchAsync(
    elasticQueries: ElasticQueries,
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, SQLAggregation],
    fields: Seq[String] = Seq.empty,
    nestedHits: Map[String, Seq[(String, String)]] = Map.empty,
    rowInvariants: Seq[ListMap[String, Any]] = Seq.empty,
    legProjections: Seq[LegProjection] = Seq.empty
  )(implicit
    ec: ExecutionContext,
    context: ConversionContext
  ): Future[ElasticResult[ElasticResponse]] = {
    val sql = elasticQueries.sql.orElse(
      Option(elasticQueries.queries.flatMap(_.sql).mkString("\nUNION ALL\n"))
    )

    executeMultiSearchAsyncOrWithoutNullGroups(elasticQueries)
      .flatMap {
        case (sent, ElasticSuccess(Some(response))) =>
          logger.info(
            s"✅ Successfully executed asynchronous multi-search for query \n$elasticQueries"
          )
          val aggs = toClientAggregations(aggregations)
          parsedRows(
            parseResponseTree(
              response,
              fieldAliases,
              aggs,
              fields,
              nestedHits,
              elasticQueries.explodeNested,
              rowInvariants = rowInvariants,
              legProjections = legProjections
            )
          ) match {
            case success @ ElasticSuccess(_) =>
              logger.info(
                s"✅ Successfully parsed multi-search results for query '$elasticQueries'"
              )
              Future.successful(
                ElasticResult.success(
                  ElasticResponse(
                    sql,
                    // the bodies that answered: without their NULL groups after R-2c-1's one retry
                    sent.multiQuery,
                    success.value,
                    fieldAliases,
                    aggs
                  )
                )
              )
            case ElasticFailure(error) if HiddenGroups.in(error).isDefined =>
              Future.successful(ElasticResult.failure(error))
            case ElasticFailure(error) =>
              logger.error(
                s"❌ Failed to parse multi-search results for query \n$elasticQueries\n -> ${error.message}"
              )
              Future.successful(
                ElasticResult.failure(
                  error.copy(
                    operation = Some("multiSearchAsync")
                  )
                )
              )
          }
        case (_, ElasticSuccess(_)) =>
          val error =
            ElasticError(
              message = s"Failed to execute asynchronous multi-search for query \n$elasticQueries",
              operation = Some("multiSearchAsync")
            )
          logger.error(s"❌ ${error.message}")
          Future.successful(ElasticResult.failure(error))
        case (_, ElasticFailure(error)) =>
          logger.error(
            s"❌ Failed to execute asynchronous multi-search for query \n$elasticQueries\n -> ${error.message}"
          )
          Future.successful(
            ElasticResult.failure(
              enrichBoundError(error).copy(
                operation = Some("multiSearchAsync")
              )
            )
          )
      }
      .recover {
        // Issue #224 — same contract repair as singleSearchAsync: a client implementation may fail
        // the future instead of returning an ElasticFailure.
        case t: Throwable =>
          logger.error(
            s"❌ Failed to execute asynchronous multi-search for query \n$elasticQueries\n -> ${t.getMessage}"
          )
          ElasticResult.failure(
            enrichBoundError(
              ElasticError(
                message = s"Failed to execute multi-search: ${t.getMessage}",
                cause = Some(t),
                operation = Some("multiSearchAsync")
              )
            )
          )
      }
  }

  // ========================================================================
  // SEARCH METHODS WITH CONVERSION
  // ========================================================================

  /** Searches and converts results into typed entities from an SQL query.
    *
    * @note
    *   This method uses compile-time macros to validate the SQL query against the type U.
    *
    * @param query
    *   the SQL query containing fieldAliases and aggregations
    * @tparam U
    *   the type of entities to return
    * @return
    *   the entities matching the query
    */
  def searchAs[U](
    query: String
  )(implicit m: Manifest[U], formats: Formats): ElasticResult[Seq[U]] =
    macro SQLQueryMacros.searchAsImpl[U]

  /** Searches and converts results into typed entities from an SQL query.
    *
    * @note
    *   This method is a variant of searchAs without compile-time SQL validation.
    *
    * @param sqlQuery
    *   the SQL query containing fieldAliases and aggregations
    * @tparam U
    *   the type of entities to return
    * @return
    *   the entities matching the query
    */
  def searchAsUnchecked[U](
    sqlQuery: SelectStatement
  )(implicit m: Manifest[U], formats: Formats): ElasticResult[Seq[U]] = {
    implicit val context: ConversionContext = EntityContext
    for {
      response <- search(sqlQuery.withoutNestedExplosion)
      entities <- convertToEntities[U](response)
    } yield entities
  }

  /** Searches and converts results into typed entities.
    *
    * @param elasticQuery
    *   the Elasticsearch query
    * @param fieldAliases
    *   the field aliases
    * @param aggregations
    *   the SQL aggregations
    * @tparam U
    *   the type of entities to return
    * @return
    *   the entities matching the query
    */
  def singleSearchAs[U](
    elasticQuery: ElasticQuery,
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, SQLAggregation]
  )(implicit
    m: Manifest[U],
    formats: Formats
  ): ElasticResult[Seq[U]] = {
    implicit val context: ConversionContext = EntityContext
    for {
      response <- singleSearch(elasticQuery, fieldAliases, aggregations)
      entities <- convertToEntities[U](response)
    } yield entities
  }

  /** Multi-search with conversion to typed entities.
    *
    * @param elasticQueries
    *   the Elasticsearch queries
    * @param fieldAliases
    *   the field aliases
    * @param aggregations
    *   the SQL aggregations
    * @tparam U
    *   the type of entities to return
    * @return
    *   the entities matching the queries
    */
  def multisearchAs[U](
    elasticQueries: ElasticQueries,
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, SQLAggregation]
  )(implicit m: Manifest[U], formats: Formats): ElasticResult[Seq[U]] = {
    implicit val context: ConversionContext = EntityContext
    for {
      response <- multiSearch(elasticQueries, fieldAliases, aggregations)
      entities <- convertToEntities[U](response)
    } yield entities
  }

  // ========================================================================
  // ASYNCHRONOUS SEARCH METHODS WITH CONVERSION
  // ========================================================================

  /** Asynchronous search with conversion to typed entities.
    *
    * @note
    *   This method uses compile-time macros to validate the SQL query against the type U.
    *
    * @param query
    *   the SQL query
    * @tparam U
    *   the type of entities to return
    * @return
    *   a Future containing the entities
    */
  def searchAsyncAs[U](
    query: String
  )(implicit
    m: Manifest[U],
    ec: ExecutionContext,
    formats: Formats
  ): Future[ElasticResult[Seq[U]]] =
    macro SQLQueryMacros.searchAsyncAsImpl[U]

  /** Asynchronous search with conversion to typed entities.
    *
    * @note
    *   This method is a variant of searchAsyncAs without compile-time SQL validation.
    *
    * @param sqlQuery
    *   the SQL query
    * @tparam U
    *   the type of entities to return
    * @return
    *   a Future containing the entities
    */
  def searchAsyncAsUnchecked[U](
    sqlQuery: SelectStatement
  )(implicit
    m: Manifest[U],
    ec: ExecutionContext,
    formats: Formats
  ): Future[ElasticResult[Seq[U]]] = {
    implicit val context: ConversionContext = EntityContext
    searchAsync(sqlQuery.withoutNestedExplosion).flatMap {
      case ElasticFailure(error) =>
        logger.error(
          s"❌ Failed to execute asynchronous search for query '${sqlQuery.query}': ${error.message}"
        )
        Future.successful(ElasticResult.failure(error))
      case ElasticSuccess(response) =>
        logger.info(
          s"✅ Successfully executed asynchronous search for query '${sqlQuery.query}'"
        )
        Future.successful(convertToEntities[U](response))
    }
  }

  /** Asynchronous search with conversion to typed entities.
    *
    * @param elasticQuery
    *   the Elasticsearch query
    * @param fieldAliases
    *   the field aliases
    * @param aggregations
    *   the SQL aggregations
    * @tparam U
    *   the type of entities to return
    * @return
    *   a Future containing the entities
    */
  def singleSearchAsyncAs[U](
    elasticQuery: ElasticQuery,
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, SQLAggregation]
  )(implicit
    m: Manifest[U],
    ec: ExecutionContext,
    formats: Formats
  ): Future[ElasticResult[Seq[U]]] = {
    implicit val context: ConversionContext = EntityContext
    singleSearchAsync(elasticQuery, fieldAliases, aggregations).flatMap {
      case ElasticFailure(error) =>
        logger.error(
          s"❌ Failed to execute asynchronous search for query '${elasticQuery.query}': ${error.message}"
        )
        Future.successful(ElasticResult.failure(error))
      case ElasticSuccess(response) =>
        logger.info(
          s"✅ Successfully executed asynchronous search for query '${elasticQuery.query}'"
        )
        Future.successful(convertToEntities[U](response))
    }
  }

  /** Asynchronous multi-search with conversion to typed entities.
    *
    * @param elasticQueries
    *   the Elasticsearch queries
    * @param fieldAliases
    *   the field aliases
    * @param aggregations
    *   the SQL aggregations
    * @tparam U
    *   the type of entities to return
    * @return
    *   a Future containing the entities
    */
  def multiSearchAsyncAs[U](
    elasticQueries: ElasticQueries,
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, SQLAggregation]
  )(implicit
    m: Manifest[U],
    ec: ExecutionContext,
    formats: Formats
  ): Future[ElasticResult[Seq[U]]] = {
    implicit val context: ConversionContext = EntityContext
    multiSearchAsync(elasticQueries, fieldAliases, aggregations).flatMap {
      case ElasticFailure(error) =>
        logger.error(
          s"❌ Failed to execute asynchronous multi-search with ${elasticQueries.queries.size} queries: ${error.message}"
        )
        Future.successful(ElasticResult.failure(error))
      case ElasticSuccess(response) =>
        logger.info(
          s"✅ Successfully executed asynchronous multi-search with ${elasticQueries.queries.size} queries"
        )
        Future.successful(convertToEntities[U](response))
    }
  }

  // ========================================================================
  // SEARCH METHODS WITH INNER HITS
  // ========================================================================

  @deprecated("Use `search` instead.", "v0.10")
  /** Search with inner hits from an SQL query.
    *
    * @deprecated
    *   Use `search` instead.
    * @param sql
    *   the SQL query
    * @param innerField
    *   the field for inner hits
    * @tparam U
    *   the type of the main entity
    * @tparam I
    *   the type of inner hits
    * @return
    *   tuples (main entity, inner hits)
    */
  def searchWithInnerHits[U: Manifest: ClassTag, I: Manifest: ClassTag](
    sql: SelectStatement,
    innerField: String
  )(implicit
    formats: Formats
  ): ElasticResult[Seq[(U, Seq[I])]] = {
    implicit def timestamp: Long = System.currentTimeMillis()
    sql.statement match {
      case Some(parsed: SingleSearch) =>
        val single = resolveWithSchema(parsed) match {
          case ElasticSuccess(resolved) => resolved
          case ElasticFailure(error)    => return ElasticResult.failure(error)
        }
        val elasticQuery = ElasticQuery(
          single,
          collection.immutable.Seq(single.sources: _*)
        )
        singleSearchWithInnerHits[U, I](elasticQuery, innerField)

      case Some(parsed: MultiSearch) =>
        val multiple = resolveWithSchema(parsed) match {
          case ElasticSuccess(resolved) => resolved
          case ElasticFailure(error)    => return ElasticResult.failure(error)
        }
        val elasticQueries = ElasticQueries(
          multiple.requests.map { query =>
            ElasticQuery(
              query,
              collection.immutable.Seq(query.sources: _*)
            )
          }.toList
        )
        multisearchWithInnerHits[U, I](elasticQueries, innerField)

      case None =>
        logger.error(
          s"❌ Failed to execute search with inner hits for query '${sql.query}'"
        )
        ElasticResult.failure(
          ElasticError(
            message = invalidSearchRequest(sql, sql.query),
            operation = Some("searchWithInnerHits")
          )
        )
    }
  }

  @deprecated("Use `search` instead.", "v0.10")
  /** Search with inner hits from an Elasticsearch query.
    *
    * @deprecated
    *   Use `search` instead.
    * @param elasticQuery
    *   the Elasticsearch query
    * @param innerField
    *   the field for inner hits
    * @tparam U
    *   the type of the main entity
    * @tparam I
    *   the type of inner hits
    * @return
    *   tuples (main entity, inner hits)
    */
  def singleSearchWithInnerHits[U: Manifest: ClassTag, I: Manifest: ClassTag](
    elasticQuery: ElasticQuery,
    innerField: String
  )(implicit
    formats: Formats
  ): ElasticResult[Seq[(U, Seq[I])]] = {
    validateJson("search", elasticQuery.query) match {
      case Some(error) =>
        return ElasticResult.failure(
          error.copy(
            message = s"Invalid query: ${error.message}",
            statusCode = Some(400),
            index = Some(elasticQuery.indices.mkString(",")),
            operation = Some("singleSearchWithInnerHits")
          )
        )
      case None => // continue
    }

    logger.debug(
      s"🔍 Searching inner hits with query '${elasticQuery.query}' in indices '${elasticQuery.indices
        .mkString(",")}'"
    )

    failedShardsAsFailure(
      executeSingleSearch(elasticQuery),
      Some(elasticQuery.indices.mkString(","))
    ) match {
      case ElasticSuccess(Some(response)) =>
        logger.info(
          s"✅ Successfully executed search with inner hits in indices '${elasticQuery.indices.mkString(",")}'"
        )
        ElasticResult.attempt(parseInnerHits[U, I](response, innerField)) match {
          case ElasticFailure(error) =>
            logger.error(
              s"❌ Failed to parse Elasticsearch response for search with inner hits in indices '${elasticQuery.indices
                .mkString(",")}': ${error.message}"
            )
            ElasticResult.failure(
              error.copy(
                operation = Some("singleSearchWithInnerHits"),
                index = Some(elasticQuery.indices.mkString(","))
              )
            )
          case success => success
        }
      case ElasticSuccess(_) =>
        val error =
          ElasticError(
            message =
              s"Failed to execute search with inner hits in indices '${elasticQuery.indices.mkString(",")}'",
            index = Some(elasticQuery.indices.mkString(",")),
            operation = Some("singleSearchWithInnerHits")
          )
        logger.error(s"❌ ${error.message}")
        ElasticResult.failure(error)
      case ElasticFailure(error) =>
        logger.error(
          s"❌ Failed to execute search with inner hits in indices '${elasticQuery.indices
            .mkString(",")}': ${error.message}"
        )
        ElasticResult.failure(
          error.copy(
            operation = Some("singleSearchWithInnerHits"),
            index = Some(elasticQuery.indices.mkString(","))
          )
        )
    }
  }

  @deprecated("Use `multisearch` instead.", "v0.10")
  /** Multisearch with inner hits from Elasticsearch queries.
    *
    * @deprecated
    *   Use `multisearch` instead.
    * @param elasticQueries
    *   the Elasticsearch queries
    * @param innerField
    *   the field for inner hits
    * @tparam U
    *   the type of the main entity
    * @tparam I
    *   the type of inner hits
    * @return
    *   a sequence of results with inner hits
    */
  def multisearchWithInnerHits[U: Manifest: ClassTag, I: Manifest: ClassTag](
    elasticQueries: ElasticQueries,
    innerField: String
  )(implicit
    formats: Formats
  ): ElasticResult[Seq[(U, Seq[I])]] = {
    elasticQueries.queries.flatMap { elasticQuery =>
      validateJson("search", elasticQuery.query).map(error =>
        elasticQuery.indices.mkString(",") -> error.message
      )
    } match {
      case Nil => // continue
      case errors =>
        return ElasticResult.failure(
          ElasticError(
            message = s"Invalid queries: ${errors.map(_._2).mkString(",")}",
            statusCode = Some(400),
            index = Some(errors.map(_._1).mkString(",")),
            operation = Some("multisearchWithInnerHits")
          )
        )
    }

    logger.debug(
      s"🔍 Multi-searching inner hits with ${elasticQueries.queries.size} queries"
    )

    failedShardsAsFailure(
      executeMultiSearch(elasticQueries),
      Some(elasticQueries.queries.flatMap(_.indices).distinct.mkString(","))
    ) match {
      case ElasticSuccess(Some(response)) =>
        logger.info(
          s"✅ Successfully executed multi-search inner hits with ${elasticQueries.queries.size} queries"
        )
        ElasticResult.attempt(parseInnerHits[U, I](response, innerField)) match {
          case ElasticFailure(error) =>
            logger.error(
              s"❌ Failed to parse Elasticsearch response for multi-search inner hits with ${elasticQueries.queries.size} queries: ${error.message}"
            )
            ElasticResult.failure(
              error.copy(
                operation = Some("multisearchWithInnerHits")
              )
            )
          case success => success
        }
      case ElasticSuccess(_) =>
        val error =
          ElasticError(
            message =
              s"Failed to execute multi-search inner hits with ${elasticQueries.queries.size} queries",
            operation = Some("multisearchWithInnerHits")
          )
        logger.error(s"❌ ${error.message}")
        ElasticResult.failure(error)
      case ElasticFailure(error) =>
        logger.error(
          s"❌ Failed to execute multi-search inner hits with ${elasticQueries.queries.size} queries: ${error.message}"
        )
        ElasticResult.failure(
          error.copy(
            operation = Some("multisearchWithInnerHits")
          )
        )
    }
  }

  /** A one-shot search on which SOME shards failed answers an error, not partial rows.
    *
    * Elasticsearch answers such a search with HTTP 200 and the hits / buckets of the shards that
    * succeeded only; every one-shot door reads `_shards` here (per `responses[i]` for a multi
    * search, see [[ShardFailures.error]]) and reports it through its own failure arm. The scroll /
    * PIT doors check every page in the clients.
    */
  private def failedShardsAsFailure(
    result: ElasticResult[Option[JsonNode]],
    index: Option[String]
  ): ElasticResult[Option[JsonNode]] =
    result match {
      case ElasticSuccess(Some(tree)) =>
        ShardFailures.error(tree) match {
          case Some(error) => ElasticResult.failure(error.copy(index = index))
          case None        => result
        }
      case other => other
    }

  // ========================================================================
  // METHODS TO IMPLEMENT
  // ========================================================================

  /** Execute the search and hand back the response as an already-parsed Jackson tree (#228).
    *
    * The tree contract kills the historical double parse: implementations must materialize the
    * Elasticsearch response as the Jackson tree core consumes — parsing the raw response bytes
    * exactly once, or re-parenting `_source` trees the transport already parsed — never by
    * serializing a typed response back to a JSON String for core to re-parse.
    */
  private[client] def executeSingleSearch(
    elasticQuery: ElasticQuery
  ): ElasticResult[Option[JsonNode]]

  /** @see [[executeSingleSearch]] for the single-parse tree contract (#228). */
  private[client] def executeMultiSearch(
    elasticQueries: ElasticQueries
  ): ElasticResult[Option[JsonNode]]

  /** @see [[executeSingleSearch]] for the single-parse tree contract (#228). */
  private[client] def executeSingleSearchAsync(
    elasticQuery: ElasticQuery
  )(implicit
    ec: ExecutionContext
  ): Future[ElasticResult[Option[JsonNode]]]

  /** @see [[executeSingleSearch]] for the single-parse tree contract (#228). */
  private[client] def executeMultiSearchAsync(
    elasticQueries: ElasticQueries
  )(implicit
    ec: ExecutionContext
  ): Future[ElasticResult[Option[JsonNode]]]

  // ================================================================================
  // IMPLICIT CONVERSIONS
  // ================================================================================

  /** Implicit conversion of an SQL query to Elasticsearch JSON. Used for query serialization.
    *
    * @param sqlSearch
    *   the SQL search request to convert
    * @return
    *   JSON string representation of the query
    */
  private[client] implicit def singleSearchToJsonQuery(sqlSearch: SingleSearch)(implicit
    timestamp: Long,
    contextType: PainlessContextType = PainlessContextType.Query
  ): String

  private def parseInnerHits[M: Manifest: ClassTag, I: Manifest: ClassTag](
    searchResult: JsonNode,
    innerField: String
  )(implicit formats: Formats): Seq[(M, Seq[I])] = {
    val mManifest = implicitly[Manifest[M]]
    val iManifest = implicitly[Manifest[I]]
    val mClass = classTag[M].runtimeClass
    val iClass = classTag[I].runtimeClass

    logger.info(
      s"🔍 Processing inner hits with types: M=${mClass.getSimpleName}, I=${iClass.getSimpleName}"
    )

    def innerHits(result: JsonNode): Iterator[JsonNode] = {
      val hits = result
        .path("inner_hits")
        .path(innerField)
        .path("hits")
        .path("hits")
      if (!hits.isArray) {
        throw new IllegalStateException(
          s"No inner hits found for field '$innerField' in search response"
        )
      }
      hits.elements().asScala
    }

    val hits = searchResult.path("hits").path("hits")
    if (!hits.isArray) {
      throw new IllegalStateException("No hits found in search response")
    }

    (for (result <- hits.elements().asScala)
      yield (
        result match {
          case obj if obj.isObject =>
            Try {
              val source = mapper.writeValueAsString(obj.get("_source"))
              logger.debug(
                s"Deserializing main entity ${mClass.getSimpleName} from source: $source"
              )
              serialization.read[M](source)(formats, mManifest)
            } match {
              case Success(s) => s
              case Failure(f) =>
                logger.error(s"❌ Failed to deserialize main entity: ${f.getMessage}", f)
                throw f
            }
          case other => serialization.read[M](other.asText())(formats, mManifest)
        },
        (for (innerHit <- innerHits(result)) yield innerHit match {
          case obj if obj.isObject =>
            Try {
              val source = mapper.writeValueAsString(obj.get("_source"))
              logger.debug(
                s"Deserializing inner hit entity ${iClass.getSimpleName} from source: $source"
              )
              serialization.read[I](source)(formats, iManifest)
            } match {
              case Success(s) => s
              case Failure(f) =>
                logger.error(s"❌ Failed to deserialize inner hit entity: ${f.getMessage}")
                throw f
            }
          case other => serialization.read[I](other.asText())(formats, iManifest)
        }).toList
      )).toList
  }

  // ========================================================================
  // PRIVATE HELPERS
  // ========================================================================

  /** Converts an Elasticsearch response to typed entities.
    *
    * @param response
    *   the Elasticsearch response
    * @tparam U
    *   the type of entities to convert to
    * @return
    *   ElasticResult containing the entities or an error
    */
  private def convertToEntities[U](
    response: ElasticResponse
  )(implicit m: Manifest[U], formats: Formats): ElasticResult[Seq[U]] = {
    val results = ElasticResult.fromTry(convertTo[U](response))
    results
      .fold(
        onFailure = error => {
          logger.error(
            s"❌ Conversion to entities failed: ${error.message} with query \n${response.query}\n and results:\n ${response.results}"
          )
          ElasticResult.failure(
            ElasticError(
              message = s"Failed to convert search results to ${m.runtimeClass.getSimpleName}",
              cause = error.cause,
              operation = Some("convertToEntities")
            )
          )
        },
        onSuccess = entities => ElasticResult.success(entities)
      )
  }

  // ========================================================================
  // WINDOW FUNCTION SEARCH
  // ========================================================================

  /** Search with window function enrichment
    * {{{
    * Strategy:
    *   1. Translate the window aggregation, then build the statement's join plan (`WindowJoin`)
    *   2. Execute the window aggregation: one cache per partition path
    *   3. Execute the main query (without window functions), asking each partition key's source
    *   4. Enrich results with window values
    * }}}
    */
  private[client] def searchWithWindowEnrichment(
    request: SingleSearch
  )(implicit timestamp: Long, context: ConversionContext): ElasticResult[ElasticResponse] = {

    logger.info(s"🪟 Detected ${request.windowFunctions.size} window functions")

    // TF-2a (D1) -- the window aggregation translated FIRST, as the scroll route does (a client
    // module's refusal is raised by the translation), then the statement's ONE join plan, which
    // the base reading and the cache reading both derive from
    val (aggRequest, aggQuery) = windowAggregationQuery(request)
    val baseQuery = createBaseQuery(request)

    windowJoin(request, aggRequest, aggQuery).flatMap { join =>
      // the base rows read by the plan: each partition key under its hidden key, each uncovered
      // PARTITION BY column carried by its type
      val baseContext = SchemaColumns.ofWindowBase(join, baseQuery, context, setOperationVersion)

      for {
        // Step 1: Execute window aggregations
        caches <- executeWindowAggregations(join, aggRequest, aggQuery)

        // Step 2: Execute base query (without window functions)
        baseResponse <- executeBaseQuery(
          baseQuery,
          join,
          windowBaseSourceIncludes(join, baseQuery)
        )(timestamp, baseContext)

        // Step 3: Enrich results
        enrichedResponse <- enrichResponseWithWindowValues(
          baseResponse,
          caches,
          request,
          join,
          baseContext
        )

      } yield enrichedResponse.copy(schema = statementSchema(request))
    }
  }

  // ========================================================================
  // WINDOW AGGREGATION EXECUTION
  // ========================================================================

  /** TF-2a (D1) -- the join plan of the window statement `request`, whose window aggregation is
    * `aggRequest` translated to `aggQuery` ([[windowAggregationQuery]]), its rows read in the
    * caller's context: built ONCE per statement, every route's. A plan that cannot be built (two
    * scripted partitions of one name holding different scripts) fails the statement.
    */
  private[client] def windowJoin(
    request: SingleSearch,
    aggRequest: SingleSearch,
    aggQuery: ElasticQuery
  )(implicit context: ConversionContext): ElasticResult[WindowJoin] =
    Try(WindowJoin.of(request, aggRequest, aggQuery.query, context, setOperationVersion)) match {
      case Success(join) => ElasticResult.success(join)
      case Failure(e) =>
        logger.error(s"❌ Failed to plan the window functions of \n${request.sql}: ${e.getMessage}")
        ElasticResult.failure(
          ElasticError(
            message = e.getMessage,
            cause = Some(e),
            index = Some(aggQuery.indices.mkString(",")),
            operation = Some("search")
          )
        )
    }

  /** The window-aggregation request of `request` and its TRANSLATION to an Elasticsearch body.
    *
    * Kept separate from the execution (issue #222): the translation is where a client module may
    * REFUSE the statement (a status-bearing `ElasticError`, e.g. STDDEV / VARIANCE over a
    * transformed expression on ES 6 / ES 7), and a refusal known at translation time must be
    * answered at `GatewayApi.run` -- so a caller that executes asynchronously translates here
    * FIRST, on the calling thread, and only then schedules the execution.
    */
  private[client] def windowAggregationQuery(
    request: SingleSearch
  )(implicit timestamp: Long): (SingleSearch, ElasticQuery) = {
    val aggRequest = buildWindowAggregationRequest(request)
    val elasticQuery = ElasticQuery(
      aggRequest,
      collection.immutable.Seq(aggRequest.sources: _*),
      sql = Some(aggRequest.sql)
    )
    (aggRequest, elasticQuery)
  }

  /** Execute an already-translated window-aggregation request -- see [[windowAggregationQuery]] --
    * into the cache of each partition path of `join` (TF-2a, D6): ONE search, read per root
    * aggregation in the plan's aggregation reading (`ElasticConversion.parseAggregationRoots`),
    * before the roots are cross-joined.
    */
  private[client] def executeWindowAggregations(
    join: WindowJoin,
    aggRequest: SingleSearch,
    elasticQuery: ElasticQuery
  ): ElasticResult[WindowJoin.Caches] = {

    logger.info(
      s"🔍 Executing window aggregation query:\n${aggRequest.sql}"
    )

    val indices = elasticQuery.indices.mkString(",")

    searchTree(elasticQuery).flatMap { response =>
      val aggregations = toClientAggregations(aggRequest.sqlAggregations)
      ElasticResult.fromTry(
        Try(
          parseAggregationRoots(response, aggRequest.fieldAliases, aggregations)(
            join.aggregationContext
          )
        )
      ) match {
        case ElasticSuccess((roots, global)) =>
          val caches =
            join.caches(
              roots,
              global,
              aggregations,
              (row, windows) => extractRankings(row, windows)
            )
          logger.info(s"✅ Parsed ${caches.size} window partitions")
          ElasticResult.success(caches)
        case ElasticFailure(error) =>
          logger.error(
            s"❌ Failed to parse window aggregation results for query \n${elasticQuery.sql
              .getOrElse(elasticQuery.query)}\nin indices '$indices' -> ${error.message}"
          )
          ElasticResult.failure(
            error.copy(operation = Some("search"), index = Some(indices))
          )
      }
    }
  }

  /** Build aggregation request for window functions
    */
  private def buildWindowAggregationRequest(
    request: SingleSearch
  ): SingleSearch = {

    // Create modified request with:
    // - Only window buckets in GROUP BY
    // - Only window aggregations in SELECT
    // - No LIMIT (need all partitions)
    // - Same WHERE clause (to match base query filtering)
    request
      .copy(
        select = request.select.copy(fields = request.windowFields.map(_.update(request))),
        groupBy = None, //request.groupBy.map(_.copy(buckets = request.windowBuckets)),
        orderBy = None, // Not needed for aggregations
        limit = None // Need all buckets
      )
      .update()
  }

  /** Read each ranking window's top_hits results from the parsed aggregation row, compute ordinals
    * via the window's `assignOrdinals` (per its tie rule), and return a `fieldAlias -> (rowId ->
    * rank)` map per partition.
    *
    * Each `(name, rw)` pair carries the SELECT-field alias (the key under which the top_hits
    * sub-agg surfaces in `row`) and the ranking window itself.
    */
  /** Resolve an OVER ORDER BY column value from a top_hits inner-source map. The inner-source map
    * keeps nested objects un-flattened, so a dotted column (e.g. `address.salary`) is not a
    * top-level key. Fall back to walking the dotted path into nested maps.
    *
    * SCHEMA-12 (A-3): the row path's one precedence rule, so the key follows the value the row
    * shows — a NON-NULL flat key wins (`flatValue`), and a flat `null` beside the nested value
    * reads the nested one, as Elasticsearch does.
    */
  private def resolveSortKey(h: Map[String, Any], col: String): Any =
    flatValue(h, col)
      .orElse(findKeyValue(col, h))
      // SCHEMA-6 (A-26): a path under a list of objects holds the values its elements hold, as
      // Elasticsearch indexes -- and sorts -- it, never a NULL key
      .orElse(ElasticConversion.collectedValue(col.split("\\."), h))
      .orNull

  private def extractRankings(
    row: ListMap[String, Any],
    rankingWindows: Seq[(String, RankingWindow)]
  ): Map[String, Map[String, Long]] = {
    if (rankingWindows.isEmpty) Map.empty
    else {
      rankingWindows.flatMap { case (name, rw) =>
        val orderByCols: Seq[String] =
          rw.orderBy.toSeq.flatMap(_.sorts.map(_.field.name))
        val hits: Seq[Map[String, Any]] = row.get(name) match {
          case Some(l: List[_]) =>
            l.collect { case m: Map[_, _] =>
              m.asInstanceOf[Map[String, Any]]
            }
          case _ => Seq.empty
        }
        if (hits.isEmpty) None
        else {
          val ordered: Seq[(String, Seq[Any])] = hits.map { h =>
            val rowId = h.getOrElse("_id", "").toString
            val key = orderByCols.map(c => resolveSortKey(h, c))
            rowId -> key
          }
          Some(name -> rw.assignOrdinals(ordered).toMap)
        }
      }.toMap
    }
  }

  // ========================================================================
  // BASE QUERY EXECUTION
  // ========================================================================

  /** Execute the base query (the statement without its window functions, `createBaseQuery`), its
    * rows read in `context` (`SchemaColumns.ofWindowBase`), its request asking what `join` reads
    * (`WindowJoin.baseRequest`).
    */
  private def executeBaseQuery(
    baseQuery: SingleSearch,
    join: WindowJoin,
    sourceIncludes: Seq[String]
  )(implicit timestamp: Long, context: ConversionContext): ElasticResult[ElasticResponse] = {

    logger.info(s"🔍 Executing base query without window functions ${baseQuery.sql}")

    // Retain `_id` on the parsed rows: the enrichment step matches each base row to its
    // ranking ordinals by document id. The id is stripped after enrichment.
    singleSearchInternal(
      windowBaseQuery(
        ElasticQuery(
          baseQuery,
          collection.immutable.Seq(baseQuery.sources: _*),
          sql = Some(baseQuery.sql)
        ),
        join,
        sourceIncludes
      ),
      baseQuery.fieldAliases,
      baseQuery.sqlAggregations,
      extractOutputFieldNames(baseQuery),
      baseQuery.nestedHitsMappings,
      retainDocumentId = true
    )
  }

  /** The search of a window statement's base query (`base`, as translated): every route's ONE
    * request (one-shot, async, scroll), which also asks the source of each partition key its join
    * plan covers -- a doc value, or a hidden script field -- and, for a computed-only base, the
    * `_source` of its uncovered partition columns (`sourceIncludes`, [[windowBaseSourceIncludes]])
    * -- in one parse (`WindowJoin.baseRequest`, TF-2a D4); `base` itself when neither is. Built
    * once per statement.
    */
  private[client] def windowBaseQuery(
    base: ElasticQuery,
    join: WindowJoin,
    sourceIncludes: Seq[String] = Nil
  ): ElasticQuery = {
    val query = join.baseRequest(base.query, sourceIncludes)
    if (query eq base.query) base else base.copy(query = query)
  }

  /** D4 -- the `_source` paths the base request of a window statement asks: the PARTITION BY
    * columns its join plan does not cover (`WindowJoin.sourceColumns`, TF-2a D9) of a COMPUTED-ONLY
    * base (`SingleSearch.sourceless`, the one predicate both bridges' source filter reads), which
    * its rows read from `_source` (B10) and which a sourceless request would not fetch. `Nil` for a
    * base with a plain column, `*` or `_id` (its own includes, as on main) and where every
    * partition is covered (`_source: false` kept).
    */
  private[client] def windowBaseSourceIncludes(
    join: WindowJoin,
    baseQuery: SingleSearch
  ): Seq[String] =
    if (baseQuery.sourceless) join.sourceColumns else Nil

  /** Create base query by removing window functions from SELECT: `SingleSearch.withoutWindows`, the
    * ONE derivation the parse-time UNNEST rule judges too (`UnnestScope`), so the statement that is
    * judged and the statement that runs cannot diverge.
    */
  protected def createBaseQuery(
    request: SingleSearch
  ): SingleSearch = request.withoutWindows

  // ========================================================================
  // RESULT ENRICHMENT
  // ========================================================================

  /** Enrich response with window values
    */
  private def enrichResponseWithWindowValues(
    response: ElasticResponse,
    caches: WindowJoin.Caches,
    request: SingleSearch,
    join: WindowJoin,
    baseContext: ConversionContext
  ): ElasticResult[ElasticResponse] = {

    val baseRows = response.results

    // Built once for the whole result set — never per row (#229): the base side's partition keys
    // (B8), within the plan's enrichment, and the final projection (B7 d)
    val enrich = join.enricher(caches, baseContext, logger)
    val project = windowRowProjection(request, join, baseContext)

    // Enrich each row with window values, then project it. The base rows carry their `_id` (see
    // singleSearchInternal with retainDocumentId = true) for the ordinal lookup — the projection
    // drops it unless the document-id column is enabled or `_id` is selected.
    val enrichedRows = baseRows.map(row => project(enrich(row)))

    ElasticResult.success(response.copy(results = enrichedRows))
  }

  /** SCHEMA-2b (B7 d) -- the final projection of a window-enriched statement's rows, built once per
    * statement: under its schema, STRICT over the statement as written (D9), `_id` kept only where
    * the statement keeps it, so the partition columns its base rows carried are dropped after the
    * join, in the projection's one rebuild; elsewhere today's normalization, then `_id` stripped --
    * and the hidden partition keys of the join plan (`WindowJoin.hiddenKeys`, TF-2a D5), wherever
    * the rows hold them.
    *
    * The rows a write stores (the document plan, `HitReading.document`) take the non-strict arm,
    * which keeps a dotted column's nested shape (`{"obj": {"a": 1}}`): it also drops the `_source`
    * key of each uncovered PARTITION BY path the statement does not output
    * ([[unselectedPartitionKeys]]; none under `*`), which a computed-only base fetches for the join
    * and the strict arm drops.
    */
  private[client] def windowRowProjection(
    request: SingleSearch,
    join: WindowJoin,
    baseContext: ConversionContext
  ): ListMap[String, Any] => ListMap[String, Any] = {
    val outputFields = extractOutputFieldNames(request)
    val keepId = keepsDocumentId(outputFields)
    baseContext match {
      case s: SchemaColumns
          if !s.reading.document && s.reading.schema.isDefined && outputFields.nonEmpty &&
            !request.select.fieldsWithComputedAliases.exists(HitReading.isStar) =>
        rowNormalizer(outputFields)(
          SchemaColumns(
            HitReading.projection(
              if (keepId) Set(ElasticConversion.DocumentIdField) else Set.empty
            )
          )()
        )
      case _ =>
        val normalize = rowNormalizer(outputFields)(baseContext)
        // the internal keys: the hidden partition keys and, in the document plan, the `_source`
        // keys of the unselected uncovered partition paths (`*` outputs every key, so it drops
        // none)
        val dropped = join.hiddenKeys ++ (baseContext match {
          case s: SchemaColumns
              if s.reading.document &&
                !request.select.fieldsWithComputedAliases.exists(HitReading.isStar) =>
            unselectedPartitionKeys(join, outputFields)
          case _ => Nil
        })
        if (dropped.isEmpty) {
          if (keepId) normalize
          else row => normalize(row) - ElasticConversion.DocumentIdField
        } else {
          val internal = if (keepId) dropped else ElasticConversion.DocumentIdField +: dropped
          row => normalize(row) -- internal
        }
    }
  }

  /** The top-level `_source` keys a window statement's base rows may hold for its uncovered
    * PARTITION BY paths -- each path `WindowJoin.sourceColumns` names, the ONE list a computed-only
    * base fetches ([[windowBaseSourceIncludes]]), so a partition naming none (`UPPER(g)`) brings no
    * key -- that no output column of the statement is, nor lies under (`obj.b` keeps `obj`): what
    * the rows a write stores drop, as the strict projection drops them for the query. Built once
    * per statement; empty when every such path is output.
    */
  private def unselectedPartitionKeys(
    join: WindowJoin,
    outputFields: Seq[String]
  ): Seq[String] =
    join.sourceColumns
      .map(path => path.takeWhile(_ != '.'))
      .filter(_.nonEmpty)
      .distinct
      .filterNot(top => outputFields.exists(o => o == top || o.startsWith(top + ".")))

  // ========================================================================
  // ROW COMPLETENESS — SCROLL ROUTING (issues #209 / #224): `RowRoute`
  // ========================================================================

  /** Story 22.6 — true when at least one leg of a `UNION ALL` cannot be answered one-shot.
    *
    * `_msearch` sends every leg as its own one-shot request, so a row-shaped leg with no bounding
    * LIMIT silently comes back with Elasticsearch's default 10 hits. Aggregation-shaped legs and
    * legs bounded within `max_result_window` are unaffected and keep the single `_msearch`.
    *
    * ONE boolean per statement, decided on the AST: a bounded `UNION ALL` pays nothing.
    */
  private def unionAllNeedsPerLeg(multiple: MultiSearch): Boolean =
    (this.isInstanceOf[ScrollApi] &&
    multiple.requests.exists(r => RowRoute.ofSearch(r) == RowRoute.Paged)) ||
    multiple.requests.exists(legNeedsRowWork)

  /** True when core works on the PARSED rows of `leg` before they are its answer, as it does for
    * the same statement on its own ([[searchResolved]]): the order, the skip and the cut of a GROUP
    * BY's groups of SEVERAL levels (`GroupedRowOrder.ofSeveralLevels`), or one row per element of
    * an UNNEST its WHERE filters and no column reads (`UnnestScope.rowExplosion`). Such a leg is
    * executed through the per-leg route, which applies them by construction: the one-shot
    * `_msearch` parse applied neither, so a leg's `LIMIT 2 OFFSET 1` over its groups answered every
    * group, and an UNNEST leg one row per parent plus the raw inner hits.
    *
    * TF-2c (A-9): the order of ONE level -- its OFFSET, or the place of its NULL group under a
    * LIMIT or an aggregate ORDER BY -- is applied by the one-shot parse itself
    * (`LegProjection.order`), so such a leg keeps its `_msearch`. A leg that ranks its groups does
    * not: its ranking is placed once the rows are read, after the conversion of each column to the
    * type the result gives it, which the per-leg route applies to the leg's finished rows. Nor does
    * a leg whose LIMIT asks for no group: it is answered without a search ([[answerOf]]).
    *
    * The columns a leg declares VARCHAR are no such work: they are how the rows are READ, and every
    * leg carries its own reading into the one-shot parse ([[unionAllLegProjections]]), so a `UNION
    * ALL` over a VARCHAR column keeps its single `_msearch`. Decided on the AST, once per
    * statement.
    */
  private def legNeedsRowWork(leg: SingleSearch): Boolean =
    leg.ranksGroups || GroupedRowOrder.asksNoGroup(leg) ||
    GroupedRowOrder.ofSeveralLevels(leg).isDefined ||
    UnnestScope.rowExplosion(leg).keySet != leg.nestedHitsMappings.keySet

  /** Story 22.6 — sequential per-leg execution of a `UNION ALL` whose legs cannot all be one-shot.
    *
    * Rows are concatenated in LEG ORDER (the `_msearch` order). Output names come from the first
    * leg — the pre-existing simplification of the one-shot path, kept so the two routes agree. Each
    * leg's response is whatever `search(leg)` produces, so the schema attach, the temporal
    * literals, the scroll routing and the #224 error translation all apply per leg BY CONSTRUCTION
    * rather than by a second copy of any of them.
    *
    * SEQUENTIAL, not parallel, and that is a memory decision: N un-LIMITed legs in parallel would
    * open N scrolls and hold N partial results for a consumer that concatenates them anyway.
    *
    * ⚠️ Within a leg, row ORDER may differ from the one-shot order — an un-ordered extraction is
    * interleaved across sliced PIT readers (issue #238). Release-noted.
    */
  private def unionAllByLeg(multiple: MultiSearch, sql: String)(implicit
    context: ConversionContext
  ): ElasticResult[ElasticResponse] = {
    val zero: ElasticResult[Seq[ElasticResponse]] = ElasticResult.success(Seq.empty)
    multiple.requests
      .foldLeft(zero) {
        case (ElasticSuccess(acc), leg) =>
          // 🔴 [[searchResolved]], not `search` — the legs arrive ALREADY resolved from the seam
          // in `search`, and `resolveWithSchema` is not a pure check: a leg carrying a WHERE
          // subquery has its inner statement EXECUTED against Elasticsearch by
          // `SubqueryResolver`, uncached. Re-entering `search` here resolved every leg a second
          // time (issue #355); the licensed cap path was repaired the same way in story 22.6 and
          // this route still had it.
          searchResolved(leg, leg.sql) match {
            case ElasticSuccess(r)     => ElasticResult.success(acc :+ r)
            case ElasticFailure(error) => ElasticResult.failure(error)
          }
        case (failure, _) => failure
      }
      .map(mergeLegResponses(multiple, sql, _))
  }

  /** Execute a SingleSearch whose schema and temporal literals are ALREADY resolved.
    *
    * The body `search`'s `SingleSearch` arm used to inline, lifted so that a caller holding a
    * resolved statement can execute it without paying for — or re-running — the resolution (issue
    * #355). `search` reaches it through `resolveWithSchema`; `unionAllByLeg` reaches it with the
    * legs that seam already resolved.
    */
  private def searchResolved(single: SingleSearch, sql: String)(implicit
    context: ConversionContext
  ): ElasticResult[ElasticResponse] = {
    implicit def timestamp: Long = System.currentTimeMillis()
    val elasticQuery = ElasticQuery(
      single,
      collection.immutable.Seq(single.sources: _*),
      sql = Some(sql),
      explodeNested = single.explodeNested
    )
    this match {
      case scrollApi: ScrollApi if RowRoute.ofSearch(single) == RowRoute.Paged =>
        // A row query is data-bound, not time-bound: every page request below
        // carries its own timeout, so the stream always terminates.
        Await.result(
          scrollRows(scrollApi, single, elasticQuery),
          Duration.Inf
        )
      case _ =>
        if (single.windowRowQuery)
          searchWithWindowEnrichment(single)
        else
          groupsOf(single, elasticQuery)
    }
  }

  /** The search of `single`, the groups of a GROUP BY in the order, past the offset and to the
    * count the statement asks for ([[ElasticConversion.groupedRows]]): ONE request, and another
    * only when its page does not tell the statement's first groups ([[HiddenGroups]]), until one
    * does or none can ([[GroupsRequest.next]]).
    */
  private def groupsOf(single: SingleSearch, elasticQuery: ElasticQuery)(implicit
    context: ConversionContext
  ): ElasticResult[ElasticResponse] = {
    val order = GroupedRowOrder.of(single)
    // an aggregate only the ORDER BY reads is read until the rows are sorted
    val aggregations = GroupedRowOrder.readAggregations(single)
    val reading = SchemaColumns.of(single, context, setOperationVersion)
    val answered = answerOf(single, elasticQuery, aggregations, reading) _
    def answer(asked: GroupsRequest): ElasticResult[ElasticResponse] =
      singleSearchInternal(
        elasticQuery.copy(query = asked.body),
        single.fieldAliases,
        aggregations,
        extractOutputFieldNames(single),
        UnnestScope.rowExplosion(single),
        rowInvariantsOf(single),
        order = asked.order,
        wholePage = asked.told.isDefined
      )(reading) match {
        case ElasticFailure(error) =>
          afterHiddenGroups(single, elasticQuery, order, asked, error)(answered) match {
            case Right(next)  => answer(next)
            case Left(result) => result
          }
        case success => success
      }
    if (GroupedRowOrder.asksNoGroup(single)) answered(Seq.empty)
    else answer(GroupsRequest.first(single, order, elasticQuery.query))
  }

  /** The answer of a GROUP BY whose `rows` are known, no response being left to read: none where
    * its LIMIT asks for no group -- a level of no group is a request Elasticsearch refuses, so it
    * is not searched --, or those of a page no other response completes ([[HiddenGroups.page]]).
    */
  private def answerOf(
    single: SingleSearch,
    elasticQuery: ElasticQuery,
    aggregations: ListMap[String, SQLAggregation],
    reading: ConversionContext
  )(rows: Seq[ListMap[String, Any]]): ElasticResult[ElasticResponse] =
    ElasticResult.success(
      ElasticResponse(
        elasticQuery.sql,
        elasticQuery.query,
        rows,
        single.fieldAliases,
        toClientAggregations(aggregations),
        SchemaColumns.schemaOf(reading)
      )
    )

  /** What follows `error`, the answer to `asked`, a request of the groups of `single`, which
    * `query` and `order` are the request and the order of as it is written.
    *   - Its page did not tell the statement's first groups ([[HiddenGroups]]): the next request
    *     (`Right`, [[GroupsRequest.next]]).
    *   - No request tells more -- every group was asked and a level was cut all the same, or the
    *     buckets pass `search.max_buckets`: the result (`Left`). A statement with a HAVING is
    *     `answered` the last page that was read ([[HiddenGroups.page]]): this one, or the one
    *     before it where Elasticsearch refused this request; with ONE WARN. Any other is refused,
    *     by name.
    *   - Elasticsearch refused the script that places the groups with no value: every group.
    *   - Any other failure of a request after the first one, a timeout for one, is no failure of a
    *     statement whose last page is an answer: that page, with the WARN.
    *   - Any other error is itself.
    */
  private def afterHiddenGroups(
    single: SingleSearch,
    query: ElasticQuery,
    order: Option[GroupedRowOrder],
    asked: GroupsRequest,
    error: ElasticError
  )(
    answered: Seq[ListMap[String, Any]] => ElasticResult[ElasticResponse]
  ): Either[ElasticResult[ElasticResponse], GroupsRequest] = {
    val indices = query.indices.mkString(",")
    def leftOut(hidden: HiddenGroups, bound: Int): ElasticResult[ElasticResponse] =
      hidden.page match {
        case Some(rows) =>
          logger.warn(GroupedRowOrder.hiddenGroupsWarning(single, indices, bound))
          answered(rows)
        case None =>
          ElasticResult.failure(
            ElasticError(
              message = GroupedRowOrder.hiddenGroupsRefusal(single, hidden.why, bound),
              statusCode = Some(400),
              index = Some(indices),
              operation = Some("search")
            )
          )
      }
    def again(next: GroupsRequest): Either[ElasticResult[ElasticResponse], GroupsRequest] = {
      val what =
        if (next.every) "every group is asked"
        else if (next.grown > asked.grown) "more groups are asked"
        else "asked again, those with no value in their place"
      logger.info(s"🔁 The first groups of this GROUP BY on '$indices' are not told: $what")
      Right(next)
    }
    HiddenGroups.in(error) match {
      case Some(hidden) =>
        GroupsRequest
          .next(single, asked, hidden)
          .fold[Either[ElasticResult[ElasticResponse], GroupsRequest]](
            Left(leftOut(hidden, Bucket.DefaultSize))
          )(again)
      case None =>
        asked.told match {
          case Some(hidden) if SubqueryResolver.mentionsTooManyBuckets(error) =>
            val bound = SubqueryResolver
              .maxBucketsOf(error)
              .flatMap(n => Try(n.toInt).toOption)
              .getOrElse(Bucket.DefaultSize)
            Left(leftOut(hidden, bound))
          case Some(hidden) =>
            GroupsRequest.withoutPlacing(asked, error, order, query.query) match {
              case Some(next) => again(next)
              case None =>
                hidden.page match {
                  case Some(rows) =>
                    logger.warn(GroupedRowOrder.unreadGroupsWarning(indices, error.message))
                    Left(answered(rows))
                  case None => Left(ElasticResult.failure(error))
                }
            }
          case None => Left(ElasticResult.failure(error))
        }
    }
  }

  /** The async twin of [[searchResolved]]. */
  private def searchResolvedAsync(single: SingleSearch)(implicit
    ec: ExecutionContext,
    context: ConversionContext
  ): Future[ElasticResult[ElasticResponse]] = {
    implicit def timestamp: Long = System.currentTimeMillis()
    val elasticQuery = ElasticQuery(
      single,
      collection.immutable.Seq(single.sources: _*)
    )
    this match {
      case scrollApi: ScrollApi if RowRoute.ofSearch(single) == RowRoute.Paged =>
        scrollRows(scrollApi, single, elasticQuery)
      case _ =>
        if (single.windowRowQuery)
          Future.successful(searchWithWindowEnrichment(single))
        else
          searchOnce(single, elasticQuery)
    }
  }

  /** The ONE search of a statement answered by one search ([[RowRoute.OneSearch]]): its rows read
    * in `context` -- by the statement's plan where `context` is native or the document marker
    * (`SchemaColumns.of`, which hands a plan back unchanged, so a caller holding the plan builds it
    * once) -- and the groups of a GROUP BY in the order, past the offset and to the count the
    * statement asks for. Shared by `run`'s async route and by `ScrollApi.scrollWithSchema`, so a
    * write and the public scroll read the rows the query answers (#293: one body).
    */
  private[client] def searchOnce(single: SingleSearch, elasticQuery: ElasticQuery)(implicit
    ec: ExecutionContext,
    context: ConversionContext
  ): Future[ElasticResult[ElasticResponse]] = {
    // the async twin of `groupsOf`
    val order = GroupedRowOrder.of(single)
    // an aggregate only the ORDER BY reads is read until the rows are sorted
    val aggregations = GroupedRowOrder.readAggregations(single)
    val reading = SchemaColumns.of(single, context, setOperationVersion)
    val answered = answerOf(single, elasticQuery, aggregations, reading) _
    def answer(asked: GroupsRequest): Future[ElasticResult[ElasticResponse]] =
      singleSearchAsyncInternal(
        elasticQuery.copy(query = asked.body),
        single.fieldAliases,
        aggregations,
        extractOutputFieldNames(single),
        UnnestScope.rowExplosion(single),
        rowInvariantsOf(single),
        order = asked.order,
        wholePage = asked.told.isDefined
      )(ec, reading).flatMap {
        case ElasticFailure(error) =>
          afterHiddenGroups(single, elasticQuery, order, asked, error)(answered) match {
            case Right(next)  => answer(next)
            case Left(result) => Future.successful(result)
          }
        case success => Future.successful(success)
      }
    if (GroupedRowOrder.asksNoGroup(single)) Future.successful(answered(Seq.empty))
    else answer(GroupsRequest.first(single, order, elasticQuery.query))
  }

  /** The async twin. Sequential futures — same shape, same memory argument. */
  private def unionAllByLegAsync(multiple: MultiSearch, sql: String)(implicit
    ec: ExecutionContext,
    context: ConversionContext
  ): Future[ElasticResult[ElasticResponse]] = {
    val zero: Future[ElasticResult[Seq[ElasticResponse]]] =
      Future.successful(ElasticResult.success(Seq.empty))
    multiple.requests
      .foldLeft(zero) { (accF, leg) =>
        accF.flatMap {
          case ElasticSuccess(acc) =>
            // Already resolved by the seam — see `unionAllByLeg` (issue #355).
            searchResolvedAsync(leg).map {
              case ElasticSuccess(r)     => ElasticResult.success(acc :+ r)
              case ElasticFailure(error) => ElasticResult.failure(error)
            }
          case failure => Future.successful(failure)
        }
      }
      .map(_.map(mergeLegResponses(multiple, sql, _)))
  }

  /** THE row contract of a `UNION ALL`, in one place, for every route that concatenates legs.
    *
    * A `UNION ALL` has three execution routes — the one-shot `_msearch`, the per-leg route above,
    * and `CoreDqlExtension`'s licensed cap fold — and a caller must not be able to tell them apart
    * from the rows.
    *
    * 🔴 SQL-92 §7.10 matches set-operation branches BY ORDINAL POSITION, never by name: the
    * branches must agree on DEGREE and on the type of the i-th column, and the result takes the
    * FIRST branch's names. `CORRESPONDING` — the optional clause that asks for name-based matching
    * — is the proof, because nobody adds an opt-in for the behaviour they already have (almost
    * nobody implements it; DuckDB went the other way and added a non-standard `UNION BY NAME`).
    *
    * Every route used to look the first branch's names up IN THE LEG'S ROW, which is the path of
    * least resistance from a wire format that is a name → value map — and a wrong answer with HTTP
    * 200 (issue #354). MEASURED on real ES 8.18:
    *
    *   - `SELECT a, b FROM x UNION ALL SELECT a, a FROM y` — both parse-time guards admit it (same
    *     degree, same types) and column 2 of branch 2 came back NULL;
    *   - `SELECT id AS x FROM l UNION ALL SELECT id AS y FROM r` — `MultiSearch.fieldAliases`
    *     merges the branches' maps keyed by SOURCE field, so one of `x`/`y` survived and EVERY row,
    *     branch 1's own included, answered `{x -> null, y -> …}`.
    *
    * 🔴 The trap in the fix, and the reason this takes a NAME LIST rather than a row: "position"
    * means the index into the branch's DECLARED projection, never an index into whatever order the
    * row map happens to enumerate. A story-22.6 draft derived it from `row.keys` and put values
    * under the wrong column names — HTTP 200 again, and strictly harder to detect than the
    * raggedness it replaced, because the column names looked right.
    *
    * Two shapes are therefore left matched BY NAME on purpose, not by omission:
    *
    *   - a FIRST branch of `SELECT *` yields no names, so there is nothing to match against and
    *     every leg keeps its OWN projection (its own names, its own aliases — never the merged map,
    *     see [[unionAllLegProjections]]), which is what that leg would answer on its own;
    *   - an OPAQUE leg (`SELECT *` past the first branch) declares no projection of its own —
    *     `MultiSearch.declared` is `None` for it and the arity/type guards exempt it — so its rows
    *     arrive in `_source` order and a positional `zip` would put the id under the first branch's
    *     first column and DROP everything past its width. It keeps the first branch's names, looked
    *     up by name, which is the only matching an opaque projection admits.
    *
    * The returned functions hoist every stream-constant decision (the name arrays, the index, the
    * context) ONCE per statement; one is applied per row on the un-LIMITed extraction path, where
    * "per row" can mean millions (`feedback_no_per_row_hot_path_work`). Where the branches agree on
    * their column names — the overwhelmingly common case — every mapper is `rowNormalizer` itself,
    * fast path and all, so a `UNION ALL` of homogeneous branches pays exactly what it paid before.
    *
    * @return
    *   ONE mapper per leg, in leg order.
    */
  private[client] def unionAllRowMappers(
    multiple: MultiSearch
  )(implicit context: ConversionContext): Seq[ListMap[String, Any] => ListMap[String, Any]] = {
    val outputFields = unionAllOutputFieldNames(multiple)
    if (outputFields.isEmpty)
      // SCHEMA-17 (A-165 N): rows by name, each leg's own, each value of a column whose legs
      // disagree converted to the column's type (`SetOperationValues.byNameConverters`)
      SetOperationValues
        .byNameConverters(multiple, setOperationVersion)
        .map(_.getOrElse(identity[ListMap[String, Any]] _))
    else {
      // ...and each column in the ONE type the result gives it, converted as the row is rebuilt
      // (`SetOperationValues`); `None` for every leg of a statement whose columns agree
      val converters = SetOperationValues.converters(multiple, setOperationVersion)
      multiple.requests.zip(converters).map { case (leg, convert) =>
        rowProjector(unionAllLegFieldNames(leg, outputFields), outputFields, convert.orNull)
      }
    }
  }

  /** The Elasticsearch version the statement reads dates as (`VersionApi.dateDialectVersion`, asked
    * once per client): a set operation reads a date field's values as THAT major reads the field's
    * mapping format (`SetOperationValues.converters`, which asks for it at most once per statement,
    * and only when a position reads a date field: a converting position, or one whose branches
    * agree and hold a date field with a mapping format of its own). For a user denied `GET /`, the
    * major the client module is built for; `None` for a client that can tell neither. The reader of
    * an UNNEST element conversion reads its dates as that version reads them too
    * (`ElementConversions`).
    */
  private def setOperationVersion: Option[String] =
    this match {
      case api: VersionApi => api.dateDialectVersion
      case _               => None
    }

  /** The names the result's columns take: the FIRST branch's, SQL-92 §7.10. */
  private def unionAllOutputFieldNames(multiple: MultiSearch): Seq[String] =
    multiple.requests.headOption.map(extractOutputFieldNames).getOrElse(Seq.empty)

  /** The projection a leg's rows are BUILT from — its own, or the result's names when the leg is an
    * opaque `SELECT *` that declares none (see [[unionAllRowMappers]]).
    */
  private def unionAllLegFieldNames(leg: SingleSearch, outputFields: Seq[String]): Seq[String] = {
    val own = extractOutputFieldNames(leg)
    if (own.isEmpty) outputFields else own
  }

  /** Everything each leg of a one-shot `_msearch` needs to build ITS OWN rows (issue #354).
    *
    * 🔴 Emitted even when the FIRST branch declares no projection, and that is not cosmetic: with
    * no projections `parseMultiSearchResponse` falls back to `multiple.fieldAliases`, which merges
    * the branches' maps keyed by the SOURCE field — so `SELECT * FROM t UNION ALL SELECT id AS x
    * FROM l UNION ALL SELECT id AS y FROM r` kept ONE of `x`/`y` and renamed BOTH later legs with
    * it. That is #354 case 2's exact mechanism, surviving behind an opaque first branch. There is
    * still nothing to RENAME to (the result has no declared names), so each leg simply keeps its
    * own — which is precisely what `search(leg)` gives the per-leg route, so the two agree.
    */
  private def unionAllLegProjections(
    multiple: MultiSearch,
    orders: Seq[Option[GroupedRowOrder]]
  )(implicit context: ConversionContext): Seq[LegProjection] = {
    val outputFields = unionAllOutputFieldNames(multiple)
    // with no declared names there is no column to type, as for the other routes
    // (`unionAllRowMappers`)
    val converters =
      if (outputFields.isEmpty) multiple.requests.map(_ => None)
      else SetOperationValues.converters(multiple, setOperationVersion)
    // SCHEMA-17 (A-165 N): with no declared names, the rows by name, converted per name
    val byName =
      if (outputFields.isEmpty) SetOperationValues.byNameConverters(multiple, setOperationVersion)
      else multiple.requests.map(_ => None)
    val read = byName.zip(orders)
    multiple.requests.zip(converters).zip(read).map { case ((leg, convert), (rows, order)) =>
      LegProjection(
        leg.fieldAliases,
        unionAllLegFieldNames(leg, outputFields),
        leg.nestedHitsMappings,
        // the plan that built THIS leg's request -- never one made from the merged map -- read as
        // the leg's own search reads it: an aggregate only its ORDER BY reads is read until its
        // rows are sorted (TF-2c, A-9)
        toClientAggregations(GroupedRowOrder.readAggregations(leg)),
        convert,
        // ...read as THIS leg reads its rows on its own: each value by its declared type
        Some(SchemaColumns.of(leg, context, setOperationVersion)),
        rows,
        // ...and its groups ordered and cut as its own search orders them (TF-2c, A-9): the order
        // of ONE level, or the cut of its NULL groups alone (`nullGroupCut`), which sorts and skips
        // nothing -- a leg whose rows of several levels must be sorted or skipped takes the per-leg
        // route (`legNeedsRowWork`). The order its own request is read in ([[unionAllLegRequests]])
        order
      )
    }
  }

  /** The request of each leg of a one-shot `_msearch`, `queries` being the ones they are rendered
    * as, with the order its rows are read in: the first one the leg's own search sends
    * ([[GroupsRequest.first]]).
    */
  private def unionAllLegRequests(
    multiple: MultiSearch,
    queries: Seq[ElasticQuery]
  ): Seq[(ElasticQuery, GroupsRequest)] =
    multiple.requests.zip(queries).map { case (leg, query) =>
      val first = GroupsRequest.first(leg, GroupedRowOrder.of(leg), query.query)
      query.copy(query = first.body) -> first
    }

  /** ONE merge, two callers; the row contract is [[unionAllRowMappers]]'s. */
  private def mergeLegResponses(
    multiple: MultiSearch,
    sql: String,
    responses: Seq[ElasticResponse]
  )(implicit context: ConversionContext): ElasticResponse = {
    val mappers = unionAllRowMappers(multiple)
    ElasticResponse(
      Some(sql),
      responses.map(_.query).mkString("\n"),
      responses.zipWithIndex.flatMap { case (response, leg) =>
        val normalise = mappers.applyOrElse(leg, (_: Int) => identity[ListMap[String, Any]] _)
        response.results.map(normalise)
      },
      multiple.fieldAliases,
      toClientAggregations(multiple.sqlAggregations),
      unionAllSchema(multiple)
    )
  }

  /** SCHEMA-2 (D12) -- a `UNION ALL`'s result schema, typed as its converters type its columns. */
  private[client] def unionAllSchema(multiple: MultiSearch): Option[ResultSchema] =
    ResultSchemas.of(multiple, SetOperationValues.DateReading(setOperationVersion))

  /** SCHEMA-2 (D13) -- the schema of `single` as written, read before any row: what a
    * window-enriched statement's response carries (never its base query's).
    */
  private[client] def statementSchema(single: SingleSearch): Option[ResultSchema] =
    ResultSchemas.of(single, SetOperationValues.DateReading(setOperationVersion))

  /** Issue #224 — a one-shot search whose `from + size` exceeds `index.max_result_window` is
    * rejected by Elasticsearch with an `illegal_argument_exception` that names neither the SQL
    * `LIMIT` that produced the `size` nor the remedy — and downstream consumers often flatten it
    * further. An index tuned BELOW the routing threshold of [[SearchApi.DefaultMaxResultWindow]]
    * can still surface the rejection despite the scroll routing, so translate it into an actionable
    * message here; every other error passes through unchanged.
    */
  private[client] def enrichBoundError(error: ElasticError): ElasticError =
    enrichMaxTermsCountError(enrichMaxResultWindowError(error))

  /** Story 22.2 (AD-9) — the residual Elasticsearch-side bound, translated exactly as
    * `index.max_result_window` was by #224.
    *
    * An index tuned BELOW the default (`index.max_terms_count = 100`) rejects a larger `terms`
    * query with a shard-level `illegal_argument_exception` that names neither the subquery that
    * produced the list nor the remedy; and mode P's own overflow on ES >= 7.10 is a
    * `too_many_buckets_exception` against `search.max_buckets`. Both are the SAME bound from the
    * analyst's point of view, so both become the SAME message `SubqueryResolver.tooMany` emits —
    * one text whichever side hit the limit first. Every other error passes through unchanged.
    */
  private def enrichMaxTermsCountError(error: ElasticError): ElasticError = {
    def mentionsTerms(message: String): Boolean =
      message != null && message.contains("max_terms_count")
    // The REST high-level clients (ES 6/7) surface the per-shard root cause as SUPPRESSED
    // exceptions on an "all shards failed" wrapper, so the scan walks both chains (bounded).
    def throwableMentionsTerms(t: Throwable, depth: Int = 10): Boolean =
      t != null && depth > 0 &&
      (mentionsTerms(t.getMessage) ||
      t.getSuppressed.exists(x => throwableMentionsTerms(x, depth - 1)) ||
      throwableMentionsTerms(t.getCause, depth - 1))
    // TF-2c (R-2c-1, #292) -- `search.max_buckets` by the ONE predicate the subquery resolver and
    // the NULL-group retry ask
    if (
      mentionsTerms(error.message) || error.cause.exists(t => throwableMentionsTerms(t)) ||
      SubqueryResolver.mentionsTooManyBuckets(error)
    )
      error.copy(
        // 🔴 The scan is TEXTUAL and this helper now sits on EVERY search path, so the wording has
        // to fit BOTH causes: a plain high-cardinality `GROUP BY` is the commonest way to exceed
        // `search.max_buckets`, and it must not be told it wrote a subquery it did not write.
        message = "This query exceeded an Elasticsearch cardinality bound: a `terms` query may " +
          "carry at most `index.max_terms_count` values (default 65536) and an aggregation at " +
          "most `search.max_buckets` buckets. Narrow the grouping, or the subquery that produced " +
          "the values, raise the setting on the index, or - for a subquery - rewrite the " +
          "statement as a JOIN (executed by the relational engine, " +
          s"softclient4es-arrow-extensions). Elasticsearch said: ${error.message}",
        statusCode = error.statusCode.orElse(Some(400))
      )
    else error
  }

  private def enrichMaxResultWindowError(error: ElasticError): ElasticError = {
    def mentionsWindow(message: String): Boolean =
      message != null &&
      (message.contains("max_result_window") || message.contains("Result window is too large"))
    // The REST high-level clients (ES 6/7) surface the per-shard root cause as SUPPRESSED
    // exceptions on an "all shards failed" wrapper, so the scan walks both chains (bounded —
    // exception graphs can be cyclic in theory).
    def throwableMentionsWindow(t: Throwable, depth: Int = 10): Boolean =
      t != null && depth > 0 &&
      (mentionsWindow(t.getMessage) ||
      t.getSuppressed.exists(s => throwableMentionsWindow(s, depth - 1)) ||
      throwableMentionsWindow(t.getCause, depth - 1))
    if (mentionsWindow(error.message) || error.cause.exists(t => throwableMentionsWindow(t)))
      error.copy(
        message =
          "LIMIT/OFFSET exceeds the index's `index.max_result_window` for a single search: " +
          "lower LIMIT/OFFSET so `offset + limit` fits within the window, raise " +
          "`index.max_result_window` on the index, or drop the LIMIT to page through every row. " +
          s"Elasticsearch said: ${error.message}",
        statusCode = error.statusCode.orElse(Some(400))
      )
    else error
  }

  /** Collect the rows of a row-shaped query through the scroll path.
    *
    * The scroll path pages completely (PIT / search_after) and already handles window enrichment
    * and script fields, so `search` / `searchAsync` route here every row query
    * [[RowRoute.ofSearch]] pages ([[RowRoute.Paged]]): with no LIMIT the stream is unbounded (every
    * matching row, #209); with an explicit LIMIT above the one-shot window (#224) the stream is
    * bounded by `maxDocuments = offset + limit` (enforced by ScrollApi's `.take`) and the first
    * `offset` rows are dropped client-side — scroll contexts reject `from`, and per-page `size` is
    * the scroll batch size, so the statement's LIMIT is stripped before translation
    * (`ScrollApi.pagedWindow`, the ONE helper the paged scroll applies too). Aggregation-shaped
    * queries must never be routed — their result is the aggregation itself, already bounded by an
    * explicit `terms` size.
    */
  private[client] def scrollRows(
    scrollApi: ScrollApi,
    single: SingleSearch,
    elasticQuery: ElasticQuery
  )(implicit context: ConversionContext): Future[ElasticResult[ElasticResponse]] = {
    implicit val system: ActorSystem = SearchApi.scrollRoutingSystem
    implicit val ec: ExecutionContext = system.dispatcher
    val sql = elasticQuery.sql.orElse(Option(single.sql))
    // #238 — an explicit LIMIT keeps the sequential PIT path (the `.drop(offset)` below needs a
    // deterministic `_doc` order); the statement's LIMIT is stripped, so ScrollApi's paging never
    // sees it and the window helper clamps the slices here. The no-LIMIT branch inherits the
    // configured ceiling (`maxSlices = None`) and pages every row (`maxDocuments = None`).
    val (statement, config, offset) =
      scrollApi.pagedWindow(
        single,
        scrollApi.defaultScrollConfig.copy(maxDocuments = None, maxSlices = None)
      )
    // not `maxDocuments`: on Scala 2.12 a local of a named argument's name above makes the
    // destructuring val recursive
    val limitWindow = if (single.limit.isDefined) config.maxDocuments else None
    logger.info(
      s"▶ Row query ${limitWindow.fold("without LIMIT")(max => s"with LIMIT window $max above ${SearchApi.DefaultMaxResultWindow}")} — routing through scroll for row completeness:\n${sql
        .getOrElse(elasticQuery.query)}"
    )
    val (schema, source) = scrollApi.scrollWithSchema(statement, config)
    source
      .map(_._1)
      .drop(offset)
      .runWith(Sink.seq)
      .map { rows =>
        logger.info(s"✅ Scroll-routed search returned ${rows.size} rows")
        ElasticResult.success(
          ElasticResponse(
            sql,
            elasticQuery.query,
            rows,
            single.fieldAliases,
            ListMap.empty,
            schema
          )
        )
      }
      .recover { case t =>
        logger.error(
          s"❌ Scroll-routed search failed for query \n${sql.getOrElse(elasticQuery.query)} -> ${t.getMessage}"
        )
        ElasticResult.failure(
          ElasticError(
            message = s"Scroll-routed search failed: ${t.getMessage}",
            cause = Some(t),
            index = Some(elasticQuery.indices.mkString(",")),
            operation = Some("searchAsync")
          )
        )
      }
  }

}

object SearchApi {

  /** Elasticsearch's default `index.max_result_window`: the ceiling on `from + size` for a one-shot
    * search, identical across ES 6/7/8/9. Row queries whose explicit LIMIT window exceeds it are
    * routed through scroll (#224) — see [[RowRoute.requiresScrollPaging]]. The actual per-index
    * setting is deliberately NOT probed; an index tuned higher just pages, an index tuned lower
    * keeps its (translated) one-shot rejection below this threshold.
    */
  val DefaultMaxResultWindow: Long = 10000L

  /** JVM-shared materializer for [[SearchApi.scrollRows]]. Daemonic so an un-terminated system can
    * never keep the JVM alive — clients don't own it, so no `close()` reaches it.
    */
  private[client] lazy val scrollRoutingSystem: ActorSystem =
    ActorSystem(
      "softclient4es-scroll-routing",
      ConfigFactory.parseString("akka.daemonic = on")
    )
}
