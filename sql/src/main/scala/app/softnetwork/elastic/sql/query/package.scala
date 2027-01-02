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

import app.softnetwork.elastic.sql.`type`.{
  SQLArray,
  SQLLiteral,
  SQLReal,
  SQLType,
  SQLTypeUtils,
  SQLTypes
}
import app.softnetwork.elastic.sql.operator.{
  AND,
  ComparisonOperator,
  DIFF,
  EQ,
  IN,
  IS_NOT_NULL,
  IS_NULL,
  LIKE,
  NE,
  OR,
  RLIKE,
  SetOperator,
  UNION,
  UNION_DISTINCT
}
import app.softnetwork.elastic.sql.operator.math.ArithmeticExpression
import app.softnetwork.elastic.sql.schema.{
  artificialKey,
  declaredSettings,
  keyFamily,
  mixedMappings,
  nestedArrayRefusal,
  validateScriptReferences,
  Column,
  CompositeKey,
  IngestPipeline,
  IngestPipelineType,
  IngestProcessor,
  IngestProcessorType,
  MappingsRules,
  PartitionDate,
  RemoveProcessor,
  RenameProcessor,
  ScriptProcessor,
  SetProcessor,
  SettingsRules,
  Table => Schema,
  TableType
}
import app.softnetwork.elastic.sql.function.{BinaryFunction, FunctionChain, FunctionUtils}
import app.softnetwork.elastic.sql.function.cond.{functionsOf, Case, NumericReducer}
import app.softnetwork.elastic.sql.function.aggregate.{ArrayAgg, RankingWindow, WindowFunction}
import app.softnetwork.elastic.sql.function.time.DateDiff
import app.softnetwork.elastic.sql.policy.{EnrichPolicy, EnrichPolicyType}
import app.softnetwork.elastic.sql.serialization._
import app.softnetwork.elastic.sql.transform.{
  AggregateConversion,
  BucketScriptTransformAggregation,
  Delay,
  Frequency,
  TransformTimeInterval,
  TransformTimeUnit
}
import app.softnetwork.elastic.sql.watcher.{
  Watcher,
  WatcherAction,
  WatcherCondition,
  WatcherInput,
  WatcherTrigger
}
import com.fasterxml.jackson.databind.JsonNode

import java.time.{Duration, Instant}
import scala.collection.immutable.ListMap
import scala.util.Try

package object query {

  /** Every TYPE refusal of the functions reachable from `chain` (`functionsOf`), each one's own
    * `Validation.typeError`, an arithmetic nested directly in another included -- it is an operand,
    * not a chain, so `functionsOf` does not reach it.
    *
    * 🔴 Asked of a SCHEMA-RESOLVED expression only: the lead's ruling of 2026-10-05, no refusal
    * before the column types are known. ONE walk for every function rule moved off `validate()`
    * (`ArithmeticExpression`, `NULLIF`, `CASE`, `GREATEST` / `LEAST`, the `INTERVAL` family).
    */
  private[elastic] def chainTypeErrors(chain: FunctionChain): Seq[String] = {
    def arithmetic(a: ArithmeticExpression): Seq[String] =
      a.typeError.toSeq ++ a.args.flatMap {
        case nested: ArithmeticExpression => arithmetic(nested)
        case _                            => Nil
      }
    functionsOf(chain).flatMap {
      case a: ArithmeticExpression => arithmetic(a)
      case f                       => f.typeError.toSeq
    }.distinct
  }

  /** The `SingleSearch`es a statement EMBEDS — the ONE place these arms are spelled.
    *
    * Every closure-shaped question ("does this statement need the relational engine?", "does it
    * carry a derived table?") is a fold over this, never a second `match`: a second list of arms is
    * the desync class story 21.3 paid for. `Delete`, `CreateMaterializedView` and the watcher are
    * deliberately NOT arms — they reject closure shapes in the grammar or in `validate()`, so they
    * never reach a router carrying one.
    */
  def closureSearches(statement: Statement): Seq[SingleSearch] =
    embeddedSearchStatements(statement).flatMap {
      case s: SingleSearch => Seq(s)
      case m: MultiSearch  => m.requests
      case _               => Nil
    }

  /** The `SearchStatement`s a statement EMBEDS, AS WRITTEN — a `MultiSearch` stays whole here.
    *
    * 🔴 This is where the arms live; [[closureSearches]] derives from it by flattening a set
    * operation into its branches. Story 22.6 needs BOTH views and neither may be a second `match`:
    * the operator list is a property of the `MultiSearch` itself, invisible once it is flattened,
    * while every per-branch question (a derived table, a CTE, a correlated subquery) reads the
    * branches.
    */
  private def embeddedSearchStatements(statement: Statement): Seq[SearchStatement] =
    statement match {
      case s: SingleSearch      => Seq(s)
      case m: MultiSearch       => Seq(m)
      case sel: SelectStatement => sel.statement.toSeq.flatMap(embeddedSearchStatements)
      case ins: Insert          => ins.values.left.toOption.toSeq.flatMap(embeddedSearchStatements)
      case ct: CreateTable      => ct.ddl.left.toOption.toSeq.flatMap(embeddedSearchStatements)
      case _                    => Nil
    }

  /** Epic 22 AD-4 — the statement needs the relational engine (a cross-index JOIN, a derived table,
    * a CTE, a correlated subquery, or — story 22.6 — a set operator other than `UNION ALL`).
    *
    * 🔴 Reads the SET-OPERATION level, not only the branches: `SELECT a FROM t UNION SELECT a FROM
    * u` needs the engine although every branch alone is plain Elasticsearch, and flattening through
    * [[closureSearches]] would lose exactly that.
    */
  def relationalClosureRequired(statement: Statement): Boolean =
    embeddedSearchStatements(statement).exists {
      case s: SingleSearch => s.relationalClosureRequired
      case m: MultiSearch  => m.relationalClosureRequired
      case _               => false
    }

  /** Story 22.6 — a set operation other than `UNION ALL` is present. Read by the rejection message
    * (the shape the analyst wrote) and by the MATERIALIZED VIEW guard; routing reads
    * [[relationalClosureRequired]] only.
    */
  def setOperationsPresent(statement: Statement): Boolean =
    embeddedSearchStatements(statement).exists {
      case m: MultiSearch => !m.isUnionAllOnly
      case _              => false
    }

  /** Narrower than [[relationalClosureRequired]]: a derived table specifically. Read by the
    * rejection message (the remedy differs — a JOIN can be rewritten by hand, a derived table is
    * usually emitted by a BI tool the user does not control) and by the MATERIALIZED VIEW guard.
    */
  def derivedTablesPresent(statement: Statement): Boolean =
    closureSearches(statement).exists(_.hasDerivedTables)

  /** Story 22.5 — the statement carries a `WITH` clause. Narrower than
    * [[relationalClosureRequired]] and read for the SAME reason as [[derivedTablesPresent]]: the
    * rejection message names the shape the user actually wrote, and the remedy differs.
    */
  def ctesPresent(statement: Statement): Boolean =
    closureSearches(statement).exists(_.hasCtes)

  /** Story 22.2 — the statement carries a WHERE subquery somewhere. Read by the MATERIALIZED VIEW
    * and WATCHER guards, which must refuse one: both render the SELECT into an Elasticsearch
    * artefact (a transform, a watcher input) WITHOUT crossing `SearchApi.resolveWithSchema`, so the
    * two-phase rewrite never runs for them and an unresolved node would reach the query builder.
    */
  def whereSubqueriesPresent(statement: Statement): Boolean =
    closureSearches(statement).exists(_.hasWhereSubqueries)

  /** Why a `HAVING` an ordinary search expresses cannot be materialized, or `None` when the
    * Elasticsearch transform a view deploys can express it.
    *
    * 🔴 MATERIALIZED-VIEW ONLY, and that is the whole point. Every shape refused here is CORRECT in
    * a search: the engine has FIVE mechanisms for a `HAVING` and a transform's pivot offers only
    * one of them, the `bucket_selector`. Read by [[CreateMaterializedView.validate]] alone; a
    * watcher renders its SELECT into a SEARCH body and therefore keeps all five, so it deliberately
    * does NOT read this.
    *
    * SEVEN rules. Each was MEASURED at RENDER level (the generated `TransformConfig`) either
    * silently dropping the clause or deploying a `bucket_selector` that cannot run, before it was
    * refused. They are stated as paragraphs rather than a numbered list because the formatter
    * rewraps list items into the previous item's prose.
    *
    * RULE 1 -- NO `GROUP BY`. A transform's pivot is built from the GROUP BY alone, and with no
    * pivot there is nothing for a `bucket_selector` to hang on: the clause was never even
    * attempted. (A search has its own whole-table mechanism and is unaffected.)
    *
    * RULE 2 -- a condition on a GROUPING KEY. A search applies one through the `terms`
    * aggregation's `include` / `exclude` list; a transform's `group_by` has no such channel, since
    * `TermsGroupBy` emits `{"terms":{"field":…}}` and nothing else. With a metric conjunct beside
    * it only the KEY half vanished, which is worse: a partial filter that answers 200 with the
    * wrong groups.
    *
    * RULE 3 -- an aggregate a view's transform cannot compute at all.
    * `AggregateConversion.toTransformAggregation` has arms for MIN / MAX / SUM / AVG / COUNT and
    * answers `None` for every other aggregate; `Stage.buildAggregations()` `flatMap`s that `None`
    * away, so the filter would read an aggregation that is never created. MEASURED: `STDDEV`,
    * `VARIANCE` and `PERCENTILE_CONT` in the SELECT list AND the HAVING produced a `buckets_path`
    * naming an aggregation the transform never creates.
    *
    * RULE 4 -- a SELECT `bucket_script` alias (`MAX(x) - MIN(x) AS d … HAVING d > 3`) the view's
    * per-group calculation channel does not serve. A view computes such an item with the
    * `bucket_script` of [[SingleSearch.transformBucketScripts]], and its filter reads it by name
    * like any other metric. Not served: an item one of whose operands no transform computes (it is
    * never created), and a condition whose rendering reads the item's operands rather than `d`
    * (`ISNULL(d)`, [[SingleSearch.bucketScriptServed]]).
    *
    * RULE 6 -- an aggregate a transform COULD compute but the SELECT list does not publish, in the
    * spelling the HAVING uses. The selector would read a metric the view never creates: either
    * `buckets_path` comes back empty and the whole clause is dropped, or -- with a published metric
    * beside it -- the path is PARTIAL and the script reads a `params.*` the path never declares.
    *
    * RELATIONS -- a `NESTED` / `CHILD` / `PARENT` predicate. A view's filter is a `bucket_selector`
    * over the pivot's own aggregations, and a relation predicate has no form there: beside a metric
    * conjunct the selector reads the metric alone -- a PARTIAL filter answering 200 with the wrong
    * groups.
    *
    * RULE 7 -- THE BACKSTOP: a metric the `HAVING` reads that the pivot does not create. The view's
    * filter declares exactly `Having.metricNames` -- every metric the clause reads, the value side
    * of a comparison and a function's arguments included (`Criteria.bucketMetrics`, #292) -- and
    * the pivot names each aggregation after its SELECT alias ([[transformAggregationNames]]), so
    * every name must be one of them. Its commonest family: an aggregate with NO SELECT alias.
    * `Select.fieldAliases` mints a generated internal alias and `Identifier.update` copies it, so
    * the script reads THAT name, while `RequiredField.apply` names the aggregation
    * `fieldAlias.getOrElse(sourceField)` -- the USER alias only. The two never match, and the
    * clause would be SILENTLY DROPPED; MEASURED invariant across every computable aggregate, every
    * connective, one and two grouping keys, and a JOIN body.
    *
    * 🔴 Two aggregates in one condition -- `MAX(x) > MIN(y)`, `COALESCE(MAX(x), MIN(y)) > 1`,
    * `MAX(x) > COALESCE(MIN(y), 1)` -- need no rule of their own. They used to (the old rule 5
    * refused an aggregate on the value side of a comparison, and the backstop named only each
    * leaf's left identifier) because the view's filter declared only the left-hand metric of each
    * comparison. With the filter declaring `Having.metricNames`, every metric the script reads is
    * declared, and the backstop asks the same question of every one of them.
    *
    * 🔴 The backstop is LAST, and the rule set is deliberately NOT collapsed into it. It subsumes
    * rules 3 and 4 and, in part, 6, so deleting them is tempting -- do not. Those rules exist for
    * their SPECIFIC REMEDIES (filter the key in WHERE; this aggregate exists in no view; publish it
    * under an alias), and a single generic "names no aggregation this view creates" would lose
    * every one of them. Specific first, backstop behind.
    *
    * 🔴 Every remedy that puts an aggregate in the SELECT list says `AS <alias>`, and that is not
    * politeness: a view's HAVING can only read an aggregate that carries a SELECT alias, so *"spell
    * it exactly as the HAVING spells it"* was -- on its own -- the instruction that produced the
    * broken artefact, because a HAVING never spells an alias. Applying each remedy literally is a
    * test.
    *
    * 🔴 Rule 3 runs BEFORE rule 6 deliberately, and the reason is measured rather than aesthetic.
    * Rule 6's remedy is *"add it to the SELECT list"*, and for the population rule 3 carries,
    * applying it LANDS SOMEWHERE WORSE: adding `STDDEV(amount)` produces the broken `buckets_path`
    * rule 3 refuses. A refusal whose remedy makes things worse is the issue-#389 trap ("verify the
    * remedy a message prescribes, the same way you verify the defect").
    *
    * 🔴 Rule 3 asks the real thing, never a copy of it: it calls `toTransformAggregation` ITSELF
    * rather than matching a list of function names. A name list would be a second derivation of
    * what the transform emitter does and would drift the first time that mapping changed -- the
    * same reason [[SingleSearch.notPublishedBySelect]] is hoisted rather than copied.
    *
    * ⚠️ Attribution: these are limitations of THIS ENGINE's transform model, not of Elasticsearch.
    * A `bucket_selector` demonstrably reaches a transform pivot -- `TransformPivot` carries one --
    * and MIN/MAX/SUM/AVG/COUNT is `toTransformAggregation`'s arm set, not Elasticsearch's
    * capability list. The messages say so, because a user told *"Elasticsearch cannot"* will never
    * ask us for the feature.
    *
    * 🔴 There is deliberately NO rule relaying `Having.unrepresentable`. This function runs only
    * AFTER `dql.validate()` has succeeded, and `SingleSearch.validate()` already refuses every
    * un-expressible `HAVING` unconditionally -- so such an arm would be unsatisfiable for every
    * possible input, which is dead code beside live code (the defect story 21.2 had to reduce). It
    * is not an omission; do not add it.
    */
  private[query] def materializedViewHavingRefusal(statement: Statement): Option[String] =
    statement match {
      case search: SingleSearch if search.having.flatMap(_.criteria).isDefined =>
        if (search.groupBy.isEmpty)
          Some(
            "MATERIALIZED VIEW with a HAVING but no GROUP BY is not supported: a materialized " +
            "view's transform filters groups with a bucket_selector on its pivot, and a view " +
            "with no " +
            "GROUP BY has no pivot, so the condition would be silently ignored. Add a GROUP BY " +
            "and give every aggregate the HAVING reads a SELECT alias (SUM(x) AS s), or " +
            "materialize the aggregate without the condition and apply the condition when " +
            "querying the view."
          )
        else
          search.havingLeaves
            .find(e => search.havingScopeOf(e) == search.HavingScope.GroupKey)
            .map { e =>
              // 🔴 "grouping key", not "GROUP BY key". `buckets` is `bucketTree.allBuckets`, which
              // also carries every window `PARTITION BY` key -- MEASURED: `… MAX(amount) OVER
              // (PARTITION BY status) … GROUP BY city HAVING status = 'a'` reaches this arm, and
              // `status` is not a GROUP BY key. The refusal is right (a transform expresses
              // neither channel); only the noun was.
              s"MATERIALIZED VIEW cannot filter on a grouping key in HAVING (${e.sql}): " +
              (if (search.keepsEveryGroup(e))
                 "a materialized view's transform group_by has no key filter, so the condition " +
                 "would be silently dropped. "
               else
                 "a search applies that condition through the terms aggregation's include / " +
                 "exclude list, and a materialized view's transform group_by has no such " +
                 "channel, so the condition would be silently dropped. ") +
              "Filter on the key in the view's WHERE clause, keeping a SELECT alias on every " +
              "aggregate the HAVING reads (SUM(x) AS s)."
            }
            .orElse {
              search.havingAggsNoTransformCanCompute.headOption.map { f =>
                s"MATERIALIZED VIEW cannot filter on ${f.identifier.sql} in HAVING: a " +
                "materialized view's transform computes only MIN, MAX, SUM, AVG and COUNT " +
                "(including COUNT DISTINCT), so this aggregate exists in no materialized view " +
                "and the group filter would read a metric that is never created. Apply the " +
                "condition when querying the view."
              }
            }
            .orElse {
              search.havingBucketScriptRefs
                .collectFirst {
                  case (leaf, id) if !search.bucketScriptServed(leaf, id) => (leaf, id)
                }
                .map { case (leaf, id) =>
                  val alias = id.metricPathKey
                  val item = search.select.fields.find(_.fieldAlias.exists(_.alias == alias))
                  item.flatMap(search.bucketScriptOperandNoTransformComputes) match {
                    case Some(operand) =>
                      s"MATERIALIZED VIEW cannot filter on $alias in HAVING: it is an expression " +
                        s"over aggregates (${item.map(_.identifier.sql).getOrElse(id.sql)}), which a " +
                        "materialized view computes with a bucket_script over the aggregations its " +
                        s"transform creates, and ${operand.sql} is not one a transform can create, " +
                        "so the condition would read a value that is never computed. Apply the " +
                        "condition when querying the view."
                    case None =>
                      s"MATERIALIZED VIEW cannot filter on ${leaf.sql} in HAVING: it reads $alias, " +
                        "an expression over aggregates which a materialized view computes with a " +
                        s"bucket_script, through its operands rather than as $alias, and the view's " +
                        s"group filter declares only $alias. Compare $alias itself (HAVING $alias > " +
                        "10), or apply the condition when querying the view."
                  }
                }
            }
            .orElse {
              search.havingOnlyAggs.headOption.map { f =>
                // ⚠️ The aggregate is rendered in the HAVING's OWN spelling, which can differ from
                // the SELECT's (`SELECT COUNT(id) AS c … HAVING COUNT(`id`)` renders
                // `COUNT("id")`). The refusal is right -- the two spellings really do build two
                // different metrics, and the selector really is dropped -- but a bare "add it"
                // would read as nonsense, so the message says what to compare instead.
                s"MATERIALIZED VIEW cannot filter on ${f.identifier.sql} in HAVING: a " +
                "materialized view's transform computes only the aggregations the SELECT list " +
                "publishes, so the group filter would read a metric the view does not compute " +
                s"and the condition would be silently dropped. Add ${f.identifier.sql} AS " +
                "<alias> to the SELECT list, spelling the aggregate exactly as the HAVING " +
                "spells it -- a view's HAVING can only read an aggregate that carries a SELECT " +
                "alias."
              }
            }
            .orElse {
              search.havingRelation.map { relation =>
                s"MATERIALIZED VIEW cannot filter on ${relation.sql} in HAVING: a materialized " +
                "view's transform filters groups with a bucket_selector over the aggregations " +
                "its pivot creates, and a nested, child or parent predicate has no form there, " +
                "so the group filter would be applied only in part. Apply the condition when " +
                "querying the view."
              }
            }
            .orElse {
              // 🔴 THE BACKSTOP. Last on purpose; see the rule list above.
              search.havingMetricNotCreated.map { metric =>
                val created = search.transformAggregationNames.toSeq.sorted
                val names =
                  if (created.isEmpty) "this view creates none"
                  else created.mkString(", ")
                s"MATERIALIZED VIEW cannot filter on ${metric.sql} in HAVING: a materialized " +
                "view's transform names each aggregation after its SELECT alias, and " +
                s"${metric.sql} matches none of the aggregations this view creates ($names), so " +
                "the group filter would be silently dropped or applied only in part. Every " +
                "aggregate a view's HAVING reads must be written in the SELECT list with an " +
                "alias (SUM(x) AS s)."
              }
            }
      case _ => None
    }

  /** Where an identifier of `SingleSearch.referencedIdentifiersBySite` was written. */
  sealed trait ReferenceSite

  object ReferenceSite {

    /** The SELECT item at `index` (0-based), or an argument of its function chain. */
    final case class SelectItem(index: Int) extends ReferenceSite
    case object InWhere extends ReferenceSite
    case object InHaving extends ReferenceSite
    case object InGroupBy extends ReferenceSite
    case object InOrderBy extends ReferenceSite
    case object InJoinOn extends ReferenceSite
  }

  sealed trait Statement extends Token

  sealed trait DqlStatement extends Statement

  sealed trait SearchStatement extends DqlStatement {
    def explodeNested: Boolean
    def withoutNestedExplosion: SearchStatement
  }

  /** Select Statement wrapper
    * @param query
    *   - the SQL query
    * @param score
    *   - optional minimum score for the elasticsearch query
    */
  case class SelectStatement(
    query: SQL,
    score: Option[Double] = None,
    explodeNested: Boolean = true
  ) extends SearchStatement {
    import app.softnetwork.elastic.sql.SQLImplicits._

    override def withoutNestedExplosion: SelectStatement = this.copy(explodeNested = false)

    /** ONE parse. `statement` and [[parseError]] are two readings of it, so asking for the reason
      * costs nothing and cannot disagree with the verdict.
      */
    private lazy val parsed: Either[parser.ParserError, Statement] = parser.Parser(query)

    lazy val statement: Option[SearchStatement] = parsed match {
      case Right(s: SearchStatement) => Some(if (!explodeNested) s.withoutNestedExplosion else s)
      case _                         => None
    }

    /** Why this statement did not parse, when it did not (issue #389 / F7).
      *
      * 🔴 `statement` is an `Option`, so every rejection reaching a caller through it used to be
      * reported as the client's generic "SQL query does not contain a valid search request" -- the
      * reason was computed, formatted and then thrown away. That was tolerable while the rejections
      * were syntax errors the user could see for themselves; a whole family of SEMANTIC refusals
      * now lands here, each naming a clause and a remedy, and none of them could reach the caller.
      */
    lazy val parseError: Option[String] = parsed.left.toOption.map(_.msg)

    override def sql: SQL =
      statement match {
        case Some(value) => value.sql
        case None        => query
      }

    def minScore(score: Double): SelectStatement = this.copy(score = Some(score))
  }

  /** Story IDENT-4 -- one bucket as [[SingleSearch.bucketFor]] indexes it.
    *
    * A plain class on purpose: it is never compared, only searched, and a case class's structural
    * `equals` would reach `Identifier.equals` through the bucket -- the collapse this story must
    * not depend on.
    *
    * @param bucket
    *   the lookup copy -- qualifier-RESOLVED when it is a GROUP BY key
    * @param keys
    *   every spelling it is looked up by, in the order `bucketNames` has always used
    * @param aliasKeys
    *   the subset of `keys` that are ALIASES (they name the bucket by definition)
    * @param groupByKey
    *   a GROUP BY key (`eq` membership), not a window PARTITION BY bucket
    * @param identity
    *   (correlation as written, grouped expression) -- `None` for a nameless or a nested key, which
    *   keeps the spelling lookup
    */
  private[query] final class KeyedBucket(
    val bucket: Bucket,
    val keys: Seq[String],
    val aliasKeys: Set[String],
    val groupByKey: Boolean,
    val identity: Option[(Option[String], String)]
  )

  case class SingleSearch(
    select: Select = Select(),
    from: From,
    where: Option[Where],
    groupBy: Option[GroupBy] = None,
    having: Option[Having] = None,
    orderBy: Option[OrderBy] = None,
    limit: Option[Limit] = None,
    score: Option[Double] = None,
    deleteByQuery: Boolean = false,
    updateByQuery: Boolean = false,
    onConflict: Option[OnConflict] = None,
    schema: Option[Schema] = None,
    explodeNested: Boolean = true,
    schemas: Map[String, Schema] = Map.empty,
    /** Story 22.5 — the statement's WITH list, in order, each body already resolved against the
      * CTEs before it. Carried for the RENDER (`sql` re-emits it), for `validate()` (an
      * UNREFERENCED CTE's body is still validated) and for the routing predicate
      * ([[relationalClosureRequired]]). The FROM/JOIN tree carries the REFERENCES as marked derived
      * tables (`DerivedTable.cte`), substituted ONCE at parse time by [[CteSubstitution]] — never
      * here, never in `update()`.
      *
      * For a `UNION ALL` statement the list lives on the FIRST branch only (the WITH clause is
      * textually attached to the first SELECT and `MultiSearch.sql` concatenates branch renders);
      * every branch's tree carries the substituted references. `MultiSearch`'s arity is unchanged.
      */
    ctes: Seq[Cte] = Nil
  ) extends SearchStatement {

    /** The rendered `WITH` prefix, or `""` (story 22.5). Split out of [[sql]] so story 22.6's
      * parenthesised set-operation render can HOIST it: `(WITH x AS (…) SELECT …) UNION (…)` cannot
      * parse, because a set-operation branch is a `single` and `single` has no `WITH`. ONE
      * derivation — [[sql]] is `ctePrefix + sqlWithoutCtes`.
      */
    lazy val ctePrefix: String = ArithmeticExpression.outsideRelational {
      if (ctes.isEmpty) "" else ctes.map(_.sql).mkString("WITH ", ", ", " ")
    }

    /** This statement rendered WITHOUT its `WITH` prefix — the body a parenthesised set-operation
      * branch renders as. Identical to [[sql]] whenever `ctes` is empty.
      *
      * Memoised, so always in core's syntax (`ArithmeticExpression.outsideRelational`): a
      * subquery's or a derived table's body first rendered inside a relational fragment is still
      * the statement core runs.
      */
    lazy val sqlWithoutCtes: String = ArithmeticExpression.outsideRelational {
      s"$select$from${asString(where)}${asString(groupBy)}${asString(having)}${asString(
        orderBy
      )}${asString(limit)}${asString(onConflict)}"
    }

    override def sql: String = ctePrefix + sqlWithoutCtes

    override def withoutNestedExplosion: SingleSearch = this.copy(explodeNested = false)

    lazy val fieldAliases: ListMap[String, String] = select.fieldAliases
    lazy val tableAliases: ListMap[String, String] = from.tableAliases

    /** correlation name -> derived table (story 22.1). */
    lazy val derivedTables: ListMap[String, DerivedTable] = from.derivedTables

    /** Read THIS, not `from.hasDerivedTables`, for the same reason as
      * [[relationalClosureRequired]]: story 22.5 makes a CTE reference a derived table that a
      * `From` alone cannot see.
      */
    lazy val hasDerivedTables: Boolean = derivedTables.nonEmpty

    /** Epic 22 AD-4 — THE predicate every venue routes on. Read THIS, never `from.` directly: it
      * carries constructs a `From` cannot see (story 22.3's correlated subqueries; story 22.5's
      * CTEs next) and a consumer reading the FROM member would silently miss them.
      *
      * 🔴 The predicate family, stated ONCE for whoever lands last of 22.3 / 22.5 / 22.6: each
      * story adds exactly ONE disjunct HERE, the package function `relationalClosureRequired` reads
      * THIS member, and `MultiSearch` folds its branches through it. Any spec that re-derives the
      * disjunction somewhere else is the story-21.3 desync class.
      */
    lazy val relationalClosureRequired: Boolean =
      from.relationalClosureRequired || hasCorrelatedSubqueries || ctes.nonEmpty

    /** Story 22.5 — `ctes.nonEmpty` is a disjunct of [[relationalClosureRequired]] even when NO CTE
      * is referenced, and that is deliberate rather than lazy: the regex classifier
      * (`JoinDetector.CtePattern`, arrow) keys on the statement's leading token and CANNOT count
      * references, while `JoinDetectorSpec`'s anti-drift property asserts that the classifier and
      * this AST predicate agree on every row. A statement whose CTEs are all unreferenced plans at
      * the engine as ONE plain leg — correct, and rare enough that a second rule would cost more
      * than the round trip it saves.
      */
    lazy val hasCtes: Boolean = ctes.nonEmpty

    /** Every WHERE-subquery node this statement carries, in statement order (story 22.2).
      *
      * 🔴 NOT part of [[relationalClosureRequired]], and that is the epic's routing rule, not an
      * oversight: an UNCORRELATED WHERE subquery executes ES-natively in core at EVERY venue (lead
      * ruling OQ-1), so such a statement is PASSTHROUGH — `relationalClosureRequired == false` and
      * `hasWhereSubqueries == true`. Story 22.3 widens the closure predicate with the CORRELATED
      * ones only.
      */
    lazy val whereSubqueries: Seq[SubqueryCriteria] =
      where.flatMap(_.criteria).map(_.subqueries).getOrElse(Nil)

    /** The ONE boolean `SearchApi.resolveWithSchema` tests per statement: decided once, on the AST,
      * so a statement without a subquery pays nothing (`feedback_no_per_row_hot_path_work`).
      */
    lazy val hasWhereSubqueries: Boolean = whereSubqueries.nonEmpty

    /** The TOP-LEVEL WHERE-subquery nodes whose subtree reads an enclosing scope (story 22.3).
      *
      * 🔴 Read what `correlatedRefs` MEANS, not its name (AD-2): story 22.2's walk recurses into a
      * body's own subqueries with the scopes ACCUMULATED, so a reference from the innermost body to
      * the MIDDLE body's alias — not correlated to THIS statement at all — is still reported on the
      * top-level node. `correlatedRefs.nonEmpty` therefore means "this node's SUBTREE reads outside
      * its own body", which is exactly the routing question: a middle body whose inner is
      * correlated to it cannot run ES-natively either.
      */
    lazy val correlatedSubqueries: Seq[SubqueryCriteria] =
      whereSubqueries.filter(_.correlatedRefs.nonEmpty)

    /** DEEP (story 22.3 AC 5): any WHERE-subquery node at any nesting depth whose subtree reads an
      * enclosing scope. A correlated body two levels down makes the MIDDLE body un-executable
      * ES-natively, so the WHOLE statement routes to the relational engine.
      *
      * The `s.inner.exists(...)` half is redundant with the accumulated walk described above and is
      * kept deliberately: it costs one already-computed boolean and it does not depend on the
      * walk's reach staying what it is today.
      */
    lazy val hasCorrelatedSubqueries: Boolean =
      whereSubqueries.exists(s =>
        s.correlatedRefs.nonEmpty || s.inner.exists(_.hasCorrelatedSubqueries)
      )

    /** Every identifier this statement NAMES, across every clause that can carry one — the SELECT
      * list (through each item's function chain), WHERE, HAVING, GROUP BY, ORDER BY and each
      * standard JOIN's ON.
      *
      * ONE list, several consumers (`derivedScopeCheck` here, `SubqueryScope`'s correlation walk,
      * story 22.2's subquery detector): a second enumeration of the clauses is the
      * one-key-two-derivations drift story 21.3 paid for four times.
      */
    lazy val referencedIdentifiers: Seq[Identifier] = referencedIdentifiersBySite.map(_._2)

    /** [[referencedIdentifiers]], each with the place it was written — THE enumeration, of which
      * the list above is the projection, so the clauses are walked once. `derivedScopeCheck` needs
      * the place: an outer SELECT alias may be named in every clause, but not by the SELECT item
      * that defines it.
      */
    lazy val referencedIdentifiersBySite: Seq[(ReferenceSite, Identifier)] =
      select.fields.zipWithIndex.flatMap { case (f, i) =>
        FunctionUtils.funIdentifiers(f.identifier).map(ReferenceSite.SelectItem(i) -> _)
      } ++
      where
        .flatMap(_.criteria)
        .map(_.referencedIdentifiers)
        .getOrElse(Nil)
        .map(ReferenceSite.InWhere -> _) ++
      having
        .flatMap(_.criteria)
        .map(_.referencedIdentifiers)
        .getOrElse(Nil)
        .map(ReferenceSite.InHaving -> _) ++
      groupBy.map(_.buckets.map(_.identifier)).getOrElse(Nil).map(ReferenceSite.InGroupBy -> _) ++
      orderBy.map(_.sorts.map(_.field)).getOrElse(Nil).map(ReferenceSite.InOrderBy -> _) ++
      from.joins
        .collect { case sj: StandardJoin => sj }
        .flatMap(_.on.toSeq)
        .flatMap(_.criteria.referencedIdentifiers)
        .map(ReferenceSite.InJoinOn -> _)

    /** alias -> table KEY, lossless (story BIDC-8): the map to consult when resolving a qualifier.
      * `tableAliases` (table -> alias) cannot hold two aliases of one table.
      */
    lazy val aliasesToTable: ListMap[String, String] = from.aliasesToTable
    lazy val unnestAliases: ListMap[String, (String, Option[Limit])] = from.unnestAliases

    /** Bucket lookup, keyed by EVERY spelling a bucket can be referenced with.
      *
      * Two consumers, and they ask different questions, which is why the map is DUAL-keyed:
      *   - `Identifier.update` builds the `BucketPath` by looking each GROUP BY bucket up under the
      *     spelling the statement WROTE (`b.identifier.identifierName` -- `"1"` for an ordinal,
      *     `"pays"` for an alias);
      *   - every SELECT / ORDER BY identifier looks its own bucket up under the RESOLVED column
      *     name (`request.bucketNames.get(identifierName)`).
      *
      * 🔴 OBLIGATION, not a reassurance: anything that looks a bucket up in this map must speak one
      * of those two key languages. Adding a resolution rule here (the ordinal and alias arms below)
      * without indexing BOTH spellings silently disables one of the two lookups -- which is exactly
      * how `GROUP BY pays` came to emit `terms { field: "pays" }` on a non-existent field. Its
      * consumers are the `BucketPath` of `Identifier.update` (VALUES) and `WindowFunction.update`
      * (KEYS). The five attachment sites of `Identifier.update` ask [[bucketFor]] instead, which
      * reads [[keyedBuckets]], the list this map is derived from.
      *
      * Issue #253's companion defect: ordinal-ness used to be sniffed with `"\\d+".r.findFirstIn`
      * on the RENDERED name, guarded only by "the name contains no space", so ANY name carrying a
      * digit was a candidate -- `GROUP BY city2` indexed `select.fields(1)` on a one-column SELECT
      * and crashed `Parser.apply` with `IndexOutOfBoundsException`. This method is ON THE PARSE
      * PATH (`Identifier.update` forces it unconditionally whenever a GROUP BY is present) and it
      * runs BEFORE `Bucket.update`, so it -- not `Bucket.update`'s bounds check -- is what actually
      * crashed `GROUP BY 0` and `GROUP BY 99`. Ordinal-ness is now `Bucket.ordinalOf` on the AST,
      * and an out-of-range position is left unresolved for `Bucket.validate` to reject.
      *
      * ⚠️ The resolved identifier is deliberately NOT `.update(this)`-d: `Identifier.update` forces
      * `bucketNames` itself, so updating here would recurse into this very lazy val. `bucketNames`
      * builds LOOKUP KEYS; `Bucket.update` owns the resolution that reaches the emitted query, and
      * both route through `Bucket.selectItem` / `Bucket.aliasItem` so they cannot disagree.
      */
    lazy val bucketNames: ListMap[String, Bucket] =
      ListMap(keyedBuckets.flatMap(k => k.keys.map(_ -> k.bucket)): _*)

    /** Story IDENT-4 -- every bucket as the lookups index it, in `buckets` order, NEVER collapsed:
      * one entry per bucket instance. Nothing here is a `Map`, a `Set` or a `distinct` over
      * buckets, so two buckets that print alike -- a self-join's `o.category` and `p.category`,
      * both named `category` after one resolution -- stay two entries. (A `ListMap` keyed by name
      * cannot be the search set: after one resolution it holds one of the two.)
      *
      * `keys` / the copy are exactly what [[bucketNames]] held before, with ONE change: a GROUP BY
      * key's copy is qualifier-RESOLVED ([[tableQualifierOf]], the rule `GenericIdentifier.update`
      * applies), so a copy made from the parsed spelling (`a.category`) carries the alias and the
      * column its resolved level carries (`a` / `category`). That is what lets an attachment
      * recorded at the FIRST resolution be compared with the level it addresses, and what puts a
      * qualified key's metrics on their level after ONE resolution (the `BucketPath` reads these
      * copies).
      *
      * ⚠️ Still NOT `.update(this)`-d, for the reason [[bucketNames]] gives: `Identifier.update`
      * forces this very value.
      */
    private[query] lazy val keyedBuckets: Seq[KeyedBucket] = buckets.map { b =>
      val name = b.identifier.identifierName
      val groupByKey = groupBy.exists(_.buckets.exists(_ eq b))
      val resolved: Option[Identifier] =
        (b.ordinal match {
          case Some(position) => Bucket.selectItem(position, this)
          case None           => Bucket.aliasItem(b.identifier, this)
        }).map(_.identifier)
      val (updated, keys, aliasKeys) = resolved match {
        case Some(identifier) =>
          val resolvedName = identifier.identifierName
          // Carry the SELECT alias so this copy's `name` equals the real bucket's -- see the
          // OBLIGATION on `bucketNames`; `Identifier.update` reads the same `fieldAliases` map.
          val display = fieldAliases.get(resolvedName)
          val named = identifier match {
            case g: GenericIdentifier => g.copy(fieldAlias = display.orElse(g.fieldAlias))
            case other                => other
          }
          (
            b.copy(identifier = named),
            // the spelling the statement was written with, the resolved column name, and the
            // OUTPUT name a HAVING or WHERE would use
            (Seq(name, resolvedName) ++ display).distinct,
            Set(name) ++ display
          )
        case None =>
          // The bucket was NOT substituted -- but it still has to be named the way the real bucket
          // is, or `Expression.includes` (which compares by DISPLAY name) stops matching and a
          // HAVING is silently dropped. `SELECT category AS cat ... GROUP BY category HAVING cat
          // <> 'x'` lost its `exclude` for exactly this reason: the copy was named `category` while
          // the bucket that reaches Elasticsearch is named `cat`.
          val display = fieldAliases.get(name)
          val named = b.identifier match {
            case g: GenericIdentifier => g.copy(fieldAlias = display.orElse(g.fieldAlias))
            case other                => other
          }
          (b.copy(identifier = named), (Seq(name) ++ display).distinct, display.toSet)
      }
      val bucket = if (groupByKey) withTableQualifierResolved(updated) else updated
      new KeyedBucket(bucket, keys, aliasKeys, groupByKey, keyIdentityOf(bucket.identifier))
    }

    /** Story IDENT-4 -- THE decision "which bucket does this identifier name?", asked by every
      * `GenericIdentifier.update` branch and recorded in its `bucket` attachment: emission holds
      * only a `Criteria` and a `Bucket` and can decide nothing later.
      *
      * It used to be `bucketNames.get(identifierName)`, a lookup by SPELLING, which (1) missed a
      * qualified key spelled differently from its bucket (`HAVING a.category` against `GROUP BY
      * category`, or the reverse), so the qualified spelling was refused; and (2) after one
      * resolution, when a self-join's two buckets are both spelled `category`, answered the LAST
      * one for either correlation.
      *
      * Three rules, in order; each keeps `today` (the spelling lookup) unless it is provably the
      * wrong column:
      *   - R-a: `today` stands when the identifier named it by an ALIAS -- which keeps `SELECT
      *     o.category AS cat ... GROUP BY cat HAVING cat = 'x'` exactly as it is;
      *   - R-b: otherwise the GROUP BY key with the SAME identity, else the one it is
      *     main-equivalent to (an unqualified name is the main table's column, as everywhere in
      *     `update`). GROUP BY keys only: a window PARTITION BY bucket never takes this route;
      *   - R-c: otherwise `today`, when its identity is absent or compatible; else nothing -- the
      *     predicate names no grouping key, and the HAVING rules refuse it by name.
      *
      * An identifier with no identity (nameless, nested, an UNNEST column) keeps `today`. When
      * neither the identifier nor any key is qualified, `today` is returned directly: its answer
      * cannot move, and it costs nothing more.
      *
      * Strings and `eq` only -- nothing here reads `Identifier.equals`.
      */
    private[sql] def bucketFor(identifier: Identifier): Option[Bucket] =
      keyedBucketFor(identifier).map(_.bucket)

    /** [[bucketFor]] 's decision with the bucket's kind: a GROUP BY key or a window level (SCHEMA-6
      * A-27 reads it to type a GROUP BY key item).
      */
    private[query] def keyedBucketFor(identifier: Identifier): Option[KeyedBucket] =
      if (keyedBuckets.isEmpty) None
      else {
        val spelling = identifier.identifierName
        // the last entry wins -- exactly what `bucketNames.get(spelling)` answered
        val today = keyedBuckets.reverseIterator.find(_.keys.contains(spelling))
        val chosen =
          if (!carriesQualifier && !isQualified(identifier)) today
          else
            keyIdentityOf(identifier) match {
              case None => today
              case Some(leaf) =>
                today
                  .filter(_.aliasKeys.contains(spelling))
                  .orElse(identityRoute(leaf))
                  .orElse(today.filter(_.identity.forall(compatible(_, leaf))))
            }
        chosen
      }

    /** Story IDENT-4 -- the identity of a column reference for the bucket lookup: its CORRELATION
      * as written (the table alias; `None` when unqualified) and the grouped EXPRESSION spelled
      * over the bare column. `None` when there is nothing to compare: a nameless carrier (a
      * constant, a string / math / CASE call) or a nested (UNNEST) column. It reads the parsed
      * spelling (`a.d`, no alias yet) and the resolved one (`d`, alias `a`) alike -- which is what
      * makes the two resolutions agree.
      *
      * 🔴 The correlation, never the INDEX (`Identifier.table`): both legs of a self-join resolve
      * to one index, and only the alias tells them apart.
      */
    private[query] def keyIdentityOf(identifier: Identifier): Option[(Option[String], String)] =
      if (identifier.name.isEmpty || identifier.nested) None
      else
        identifier.tableAlias match {
          case Some(alias) => Some(Some(alias) -> identifier.identifierName)
          case None =>
            if (unnestQualified(identifier.name)) None
            else
              tableQualifierOf(identifier.name) match {
                case Some((alias, column, _)) => Some(Some(alias) -> identifier.toSQL(column))
                case None                     => Some(None -> identifier.identifierName)
              }
        }

    /** Story IDENT-4 -- `(alias, column, table key)` when a dotted name starts with a correlation
      * this FROM declares, exactly as `GenericIdentifier.update`'s qualified-plain branch splits it
      * (first dot; the qualifier looked up in [[aliasesToTable]]; the rest is the column). An
      * UNNEST alias is excluded: `update` sends that name down its nested branches. A table's own
      * name is no qualifier once the table is aliased (it is not in `aliasesToTable`).
      *
      * ⚠️ A MIRROR of `update`'s rule, which cannot be called from here (it forces
      * [[bucketNames]]): `QualifiedGroupKeySpec` compares the two over a derived name population.
      */
    private[query] def tableQualifierOf(name: String): Option[(String, String, String)] = {
      val dot = name.indexOf('.')
      if (dot <= 0 || dot == name.length - 1) None
      else {
        val qualifier = name.substring(0, dot)
        if (unnestAliases.contains(qualifier)) None
        else aliasesToTable.get(qualifier).map(key => (qualifier, name.substring(dot + 1), key))
      }
    }

    private[this] def withTableQualifierResolved(b: Bucket): Bucket =
      b.identifier match {
        case g: GenericIdentifier if !g.nested && g.tableAlias.isEmpty =>
          tableQualifierOf(g.name) match {
            case Some((alias, column, key)) =>
              b.copy(identifier =
                g.copy(name = column, tableAlias = Some(alias), table = Some(key))
              )
            case None => b
          }
        case _ => b
      }

    private[this] def identityRoute(leaf: (Option[String], String)): Option[KeyedBucket] = {
      val keys = keyedBuckets.filter(_.groupByKey)
      keys
        .find(_.identity.contains(leaf))
        .orElse(keys.find(_.identity.exists(compatible(_, leaf))))
    }

    private[this] def compatible(
      a: (Option[String], String),
      b: (Option[String], String)
    ): Boolean =
      a._2 == b._2 &&
      a._1.getOrElse(from.mainTableCorrelation) == b._1.getOrElse(from.mainTableCorrelation)

    private[this] def unnestQualified(name: String): Boolean = {
      val dot = name.indexOf('.')
      dot > 0 && unnestAliases.contains(name.substring(0, dot))
    }

    private[this] def isQualified(identifier: Identifier): Boolean =
      identifier.tableAlias.isDefined || tableQualifierOf(identifier.name).isDefined

    private[this] lazy val carriesQualifier: Boolean =
      keyedBuckets.exists(_.identity.exists(_._1.isDefined))

    var unnests: scala.collection.mutable.Map[String, Unnest] = {
      val map = from.unnests.map(u => u.alias.map(_.alias).getOrElse(u.name) -> u).toMap
      scala.collection.mutable.Map(map.toSeq: _*)
    }

    lazy val nestedFields: Map[String, Seq[Field]] =
      select.fields
        .filterNot(_.isAggregation)
        .filter(_.nested)
        .groupBy(_.identifier.innerHitsName.getOrElse(""))
    lazy val nested: Seq[NestedElement] =
      from.unnests.map(toNestedElement).groupBy(_.path).map(_._2.head).toList
    private[this] lazy val nestedFieldsWithoutCriteria: Map[String, Seq[Field]] = {
      val innerHitsWithCriteria = (where.map(_.nestedElements).getOrElse(Seq.empty) ++
        having.map(_.nestedElements).getOrElse(Seq.empty) ++
        groupBy.map(_.nestedElements).getOrElse(Seq.empty))
        .groupBy(_.path)
        .map(_._2.head)
        .toList
        .map(_.innerHitsName)
      val ret = nestedFields.filterNot { case (innerHitsName, _) =>
        innerHitsWithCriteria.contains(innerHitsName)
      }
      ret
    }
    // nested fields that are not part of where, having or group by clauses
    lazy val nestedElementsWithoutCriteria: Seq[NestedElement] =
      nested.filter(n => nestedFieldsWithoutCriteria.keys.toSeq.contains(n.innerHitsName))

    /** Mapping from inner hit name to (subFieldName, outputFieldName) pairs. Used to flatten inner
      * hits into individual rows (UNNEST row explosion).
      */
    lazy val nestedHitsMappings: Map[String, Seq[(String, String)]] = {
      val computedAliasMap = select.fieldsWithComputedAliases
        .flatMap(f => f.fieldAlias.map(a => f.identifier.identifierName -> a.alias))
        .toMap
      nestedFields.map { case (innerHitsName, fields) =>
        innerHitsName -> fields.map { f =>
          val subField = f.sourceField.stripPrefix(innerHitsName + ".")
          val outputName = f.fieldAlias
            .map(_.alias)
            .orElse(computedAliasMap.get(f.identifier.identifierName))
            .getOrElse(f.sourceField)
          (subField, outputName)
        }
      }
    }

    /** The inner hits whose ELEMENTS become rows (the UNNEST row explosion,
      * `UnnestScope.rowExplosion`): each UNNEST a non-aggregated SELECT column reads, each UNNEST a
      * row statement's WHERE filters per element, and every UNNEST either is nested in — a parent's
      * inner hits carry its children's, so a parent left at Elasticsearch's default would cap them
      * too.
      *
      * 🔴 The row explosion is the ONE answer to "which elements are rows", read by the reader and
      * here. `… JOIN UNNEST(t.items) AS i WHERE i.sku = 's1'`, no column of `i` projected, answers
      * one row per matching element; its inner hits were left at Elasticsearch's default size of 3,
      * so a parent with five matching elements answered three rows, HTTP 200.
      */
    private[this] lazy val rowSourceInnerHits: Set[String] = {
      def withAncestors(u: Unnest): Seq[String] =
        u.innerHitsName +: u.parent.toSeq.flatMap(withAncestors)
      UnnestScope
        .rowExplosion(this)
        .keys
        .toSeq
        .flatMap(k => unnests.get(k).toSeq.flatMap(withAncestors))
        .toSet
    }

    def toNestedElement(u: Unnest): NestedElement = {
      val updated = unnests.getOrElse(u.alias.map(_.alias).getOrElse(u.name), u)
      val parent = updated.parent.map(toNestedElement)
      NestedElement(
        path = updated.path,
        innerHitsName = updated.innerHitsName,
        // The statement's LIMIT when it has one (unchanged). Without it, an UNNEST whose elements
        // are rows ([[rowSourceInnerHits]]) asks for `NestedElements.innerHitsSize` elements per
        // parent (100, or the index's own lower `index.max_inner_result_window`) instead of
        // inner_hits' own default of 3; a nested filter or aggregate whose elements are not rows
        // keeps the default.
        size = limit
          .map(_.limit)
          .orElse(
            if (rowSourceInnerHits.contains(updated.innerHitsName))
              Some(NestedElements.innerHitsSize(schema))
            else None
          ),
        children = Nil,
        sources = nestedFields
          .get(updated.innerHitsName)
          .map(_.map(_.identifier.name.split('.').tail.mkString(".")))
          .getOrElse(Nil),
        parent = parent,
        mappedAsNested = NestedElements.mappedAsNested(schema, updated.path)
      )
    }

    lazy val sorts: ListMap[String, SortOrder] =
      ListMap(orderBy.map { _.sorts.map(s => s.name -> s.direction) }.getOrElse(Seq.empty): _*)

    /** The first DATEDIFF / DATE_DIFF / TIMESTAMPDIFF call of this statement with a window function
      * as an operand (`MAX(d) OVER (PARTITION BY g)`, `FIRST_VALUE(d) OVER (ORDER BY d)`), as (the
      * call, the operand): the SELECT list, WHERE, HAVING and ORDER BY ([[scriptedExpressions]]),
      * at any depth of each. Read by the window rule in `validate()`.
      *
      * A metric aggregate written `OVER ()` is such a window too (TF-2b D2): its value is computed
      * by the window aggregation and merged into every row, so a call over it has no group to run
      * in either.
      */
    private[query] lazy val dateDiffOverWindow: Option[(Identifier, Identifier)] =
      scriptedExpressions.iterator
        .flatMap(FunctionUtils.funIdentifiers(_))
        .flatMap { call =>
          call.functions
            .collect { case dateDiff: DateDiff => dateDiff }
            .flatMap(_.args.collect {
              case operand: Identifier if operand.windows.exists(_.isWindowing) => call -> operand
            })
        }
        .collectFirst { case found => found }

    /** TF-2b (D6, R4; D-TF-6) -- the refusal of a PLAIN aggregate selected beside a column with no
      * GROUP BY (`SELECT id, SUM(n) AS s FROM t`), or `None`: its reason, up to `without GROUP BY`,
      * and the aggregate written as a window. They are apart because the remedy is not the same
      * everywhere (TF-5): a materialized view refuses the window too, so [[validate]] offers it to
      * a query only.
      *
      * Standard SQL has no such statement -- the aggregate is one value of the whole table, the
      * column one value per row, and DuckDB refuses it -- and the engine answered it two silent
      * ways: a NULL beside an internal key (`sum#s`) on Elasticsearch 7+, the whole table's value
      * on every row on 6.8 (`jsonToRows` Case 4). It fires when all hold:
      *   - no GROUP BY;
      *   - a SELECT item or an ORDER BY key holds, at any depth (`Identifier.referencedAggregates`,
      *     #389: inside COALESCE, CASE, arithmetic), an aggregate that is not a window
      *     (`isWindowing`, the one predicate, #292) -- never `hasAggregation` (blind inside a
      *     function's arguments), never `hasOver` (LAST_VALUE without OVER is a window,
      *     documented), never `hasWindow` (every metric aggregate is a `WindowFunction`);
      *   - some SELECT item holds no aggregate (`*` included) and reads a row value
      *     ([[SingleSearch.readsRowValue]]): an item naming no column and no row-variant value -- a
      *     literal, `CURRENT_DATE`, `1 + 1` -- is excused (A-3's fallback, T0-13: arrow's JOIN
      *     planner answers those statements right through DuckDB). An item holding only windows is
      *     neither kind (R4f, LV0).
      *
      * Each SELECT item and ORDER BY key is read by [[SingleSearch.firstPlainAggregate]], which
      * decides the common items -- a column, one aggregate over a column, a window included --
      * without walking them (COST AC10 f).
      */
    private[query] lazy val plainAggregateBesideRows: Option[(String, String)] =
      if (groupBy.isDefined) None
      else
        select.fields.iterator
          .map(f => SingleSearch.firstPlainAggregate(f.identifier))
          .collectFirst { case Some(aggregate) => aggregate }
          .orElse(
            orderBy.flatMap(
              _.sorts.iterator
                .map(s => SingleSearch.firstPlainAggregate(s.field))
                .collectFirst { case Some(aggregate) => aggregate }
            )
          )
          .flatMap { aggregate =>
            val columns = select.fields.filter { f =>
              val id = f.identifier
              if (id.functions.isEmpty) id.name.nonEmpty
              else
                !id.isAggregation && !id.referencedAggregatesWalk.hasNext &&
                SingleSearch.readsRowValue(id)
            }
            if (columns.isEmpty) None
            else {
              val named = aggregate.sql
              val reason =
                s"Non-aggregated fields ${columns.map(_.sql).mkString(", ")} cannot be selected " +
                s"beside the aggregate $named without GROUP BY"
              Some(reason -> s"$named OVER ()")
            }
          }

    /** TF-2b (A-11, lead 12-28) -- the refusal of an ORDER BY key that IS a window function whose
      * value varies by row (a partitioned aggregate or FIRST_VALUE, LAST_VALUE, ARRAY_AGG, a
      * ranking), with no GROUP BY: `SELECT id FROM t ORDER BY SUM(n) OVER (PARTITION BY pz)`,
      * selected or not -- the window written again in ORDER BY, or its position (`ORDER BY 2`,
      * which `FieldSort.update` resolves to the selected window before this is read).
      *
      * Such a key is computed by no row the engine reads: it became an auxiliary aggregation, no
      * sort was sent and the rows came back in index order beside a whole-table value (`jsonToRows`
      * Case 4, now the internal error that guards UNENUMERATED producers). A SELECTED window gives
      * no exception: its per-row value is joined onto the rows AFTER Elasticsearch has paged and
      * sorted them, so the sort cannot read it either. A key constant over the result is dropped by
      * the parser instead ([[SingleSearch.withoutWholeResultSorts]]). The alias of a selected
      * window (`ORDER BY s`) holds no window: Elasticsearch refuses the sort on a field it does not
      * hold, with its own 400 (out of family, recorded).
      *
      * Raised by core where it runs a statement on Elasticsearch, before any request -- NEVER in
      * `validate()`: arrow's JOIN planner parses with the validated parser and answers the JOIN
      * form through DuckDB. A body whose order nobody can see -- a write's SELECT, a derived
      * table's, a CTE's, a WHERE subquery's, with no LIMIT -- never reaches it with such a key: the
      * parser drops the key there ([[withoutRowVaryingWindowSorts]]).
      *
      * Read on EVERY statement core runs on Elasticsearch, so a `def` (no lazy-val initialisation
      * per statement; one reader).
      */
    def rowVaryingWindowSort: Option[String] =
      orderBy match {
        case Some(ob) =>
          ob.sorts
            .find(isRowVaryingWindowKey)
            .map(sort =>
              s"ORDER BY ${sort.field.sql} is not supported: a window function whose value " +
              "varies by row cannot be a sort key. Remove it from ORDER BY."
            )
        case None => None
      }

    /** TF-2b (A-11, NF-1) -- whether `sort` is a window function whose value varies by row, as a
      * sort key of this statement with no GROUP BY: the window written in ORDER BY, or a selected
      * one named by its position (`FieldSort.update` resolves `ORDER BY 2` to the item first). A
      * window over the whole result never gets here (the parser dropped it,
      * [[SingleSearch.withoutWholeResultSorts]]), and the alias of a selected window holds no
      * function (OB1: Elasticsearch's own 400).
      *
      * The ONE predicate (#292) of the refusal ([[rowVaryingWindowSort]]) and of the drop where no
      * order can be seen ([[withoutRowVaryingWindowSorts]]). A key with no function -- a column,
      * the usual sort key -- is decided by one field read, without initialising its `windows` memo.
      */
    private def isRowVaryingWindowKey(sort: FieldSort): Boolean =
      groupBy.isEmpty && sort.field.functions.nonEmpty && sort.field.isWindowing

    /** TF-2b (NF-1) -- this statement as a BODY whose rows' order nobody can see: without each sort
      * key A-11 refuses ([[isRowVaryingWindowKey]]), an ORDER BY left empty being `None`; `this`
      * when it has none, or when it has a LIMIT (OFFSET and TOP included), whose rows depend on the
      * order.
      *
      * The parser applies it where it builds such a body ([[SingleSearch.unordered]]): the SELECT
      * of `INSERT INTO ... AS SELECT` and of `CREATE [OR REPLACE] TABLE ... AS SELECT` (its rows
      * are written as documents, a set), and the body of a derived table, of a CTE and of a WHERE
      * subquery (the statement around it reads its rows as a relation, in no order). There the key
      * orders nothing anyone can see, so dropping it is exact: the body answers what it answers
      * with no ORDER BY. A-11's refusal there turned writes that stored the right rows into a 400
      * (a CTAS sorted by `ROW_NUMBER()`), and keeping the key is no answer either: it becomes an
      * auxiliary aggregation (an extra `sum#s` column written, or `jsonToRows` Case 4). Dropped at
      * parse, before a CTAS renders its SELECT again as `INSERT INTO t AS <select>`, so the
      * position form (`ORDER BY 3`, rendered as the window's alias) is gone from that text too. The
      * statement's own ORDER BY, at the top, is still refused (A-11).
      */
    def withoutRowVaryingWindowSorts: SingleSearch =
      orderBy match {
        case Some(ob) if limit.isEmpty && ob.sorts.exists(isRowVaryingWindowKey) =>
          val kept = ob.sorts.filterNot(isRowVaryingWindowKey)
          this.copy(orderBy = if (kept.isEmpty) None else Some(ob.copy(sorts = kept)))
        case _ => this
      }

    /** This statement with `original` resolved as its WHERE, against this statement ([[update]]).
      *
      * 🔴 An UNNEST element's `inner_hits` size depends on whether its elements are rows
      * ([[rowSourceInnerHits]]), and a WHERE that filters an UNNEST per element makes them rows
      * (`UnnestScope.rowExplosion`) — which only the RESOLVED WHERE shows, its columns carrying
      * their element. Resolved against a statement whose WHERE is not resolved yet (the parse-time
      * pass), the element kept Elasticsearch's default size of 3. So when resolving the WHERE makes
      * more elements rows than before, it is resolved once more, against the statement that shows
      * them. Only a statement with an UNNEST, a WHERE and no LIMIT asks.
      */
    private def withWhereResolved(original: Option[Where]): SingleSearch = {
      val resolved = this.copy(where = original.map(_.update(this)))
      if (
        limit.isEmpty && original.isDefined && from.unnests.nonEmpty &&
        UnnestScope.rowExplosion(resolved).keySet != UnnestScope.rowExplosion(this).keySet
      ) this.copy(where = original.map(_.update(resolved)))
      else resolved
    }

    def update(schema: Option[Schema] = None): SingleSearch = {
      schema match {
        case Some(s) => return this.copy(schema = Some(s)).update()
        case None    => // continue
      }
      (for {
        from <- Option(this.copy(from = from.update(this)))
        select <- Option(
          from.copy(
            select = select.update(from),
            groupBy = groupBy.map(_.update(from)),
            having = having.map(_.update(from))
          )
        )
        where   <- Option(select.withWhereResolved(where))
        updated <- Option(where.copy(orderBy = orderBy.map(_.update(where))))
      } yield updated.withFractionalIntegerKeysFolded).getOrElse(
        throw new IllegalStateException("Failed to update SQLSearchRequest")
      )
    }

    /** Resolves this statement against ONE SCHEMA PER TABLE, so every JOIN leg's columns can be
      * typed — not just the main table's.
      *
      * 🔴 `schemas` is keyed the way [[From.tableAliases]] keys it: the INDEX NAME (through
      * `aliasKey`, story 21.2 AD-6), never the SQL alias. `GenericIdentifier.update` looks it up
      * with `Identifier.table`, which IS that key. A map keyed by alias resolves NOTHING, and does
      * it silently — a miss leaves `baseType = Any`, which reads as "no conversion needed" rather
      * than as an error.
      *
      * No default: `updateAll()` with no schemas would be an expensive way to call [[update]], and
      * a silent no-op is the failure mode this whole area keeps producing. Callers with a single
      * schema want `update(Some(schema))`.
      */
    def updateAll(schemas: Map[String, Schema]): SingleSearch = {
      this.copy(schemas = schemas).update()
    }

    /** The schema of the table a column reads: `table` is the column's `Identifier.table` (the key
      * [[schemas]] is keyed by), `None` for a column of the main table.
      *
      * 🔴 The ONE lookup of a column's schema (story TF-3, DS-6, #292): identifier resolution
      * (`GenericIdentifier.update`) and the implicit nested wrapping (`ImplicitNested`) both read
      * it. The wrapping read [[schema]] alone, which a statement typed with [[updateAll]] does not
      * set: a condition on a nested column of the main table was sent unwrapped there and matched
      * no document, where the same statement typed with its one schema wraps it in its `nested`
      * query.
      *
      * Keyed on the table, never on the SQL alias: [[schemas]] is keyed the way
      * [[From.tableAliases]] keys it -- the index name via `aliasKey` (story 21.2 AD-6) -- which is
      * also how softclient4es-extensions builds its map; the alias (`c`) misses for every aliased
      * JOIN. A known-but-absent leg does NOT fall back to the main table's entry of [[schemas]]:
      * attributing a joined column to the main table's mapping resolves it against the wrong
      * mapping, which is worse than not resolving it at all.
      */
    def columnSchema(table: Option[String]): Option[Schema] =
      table match {
        case Some(key) => schemas.get(key).orElse(schema)
        case None      => schemas.get(from.mainTable.name).orElse(schema)
      }

    /** This statement's WHERE, resolved again with every column `key` answers for read under that
      * key: the column `c` for which `key` answers `Some("k")` becomes the column `k` of the
      * document (no table, no table alias), with its resolved type (`col`), its functions and its
      * nullability. `key` is asked for every column the WHERE reads, at every depth, once resolved
      * (its `table`, `tableAlias` and `name` set); a nested column is never renamed. `_ => None`
      * answers the WHERE as resolved.
      *
      * 🔴 Story TF-3 (A-2): a materialized view filters an ENRICHED stage, which holds a joined
      * column under its output name (`s.code AS c` is the field `c`), while the statement's WHERE
      * reads the joined index's own name (`code`). The rename is resolution's own walk
      * (`Where.update`), the one walk that reaches and rebuilds every column a WHERE reads, at any
      * depth: a node it missed would be untyped in the query too. The rendering then reads the
      * stage's field the query's way (`bridge.transformSourceNode`); no rendering reads the keys.
      *
      * Pure: resolution only, nothing is stored on this statement. Call it on a statement already
      * resolved ([[update]] / [[updateAll]]): re-resolving its WHERE answers its bytes (T0-8).
      */
    def whereWithColumnKeys(key: Identifier => Option[String]): Option[Criteria] =
      where.flatMap(w => ColumnKeys.withKeys(key)(w.update(this)).criteria)

    lazy val scriptFields: Seq[Field] = {
      // A GROUP BY emits `"size": 0`, so NO hit is ever returned and a `script_fields` block can
      // never be fetched -- Elasticsearch would still parse and compile every Painless script in it
      // on each query. It used to be emitted whenever the statement carried no metric aggregate,
      // which is exactly the aggregate-free GROUP BY shape issue #253 makes common. The VALUES that
      // block used to be asked for now come from `rowInvariantProjection` on the result side.
      if (aggregates.nonEmpty || groupBy.isDefined)
        Seq.empty
      else {
        // ONE conversion of a bare UNNEST element column is answered by the READER
        // (`UnnestScope.elementConversions`): a script is evaluated once per PARENT, where the
        // element is not visible, and answered NULL under the element's raw value
        val byReader = UnnestScope.elementConversions(this).map(_.output).toSet
        select.fieldsWithComputedAliases
          .filter(_.isScriptField)
          .filterNot(f => byReader.contains(f.outputName))
      }
    }

    lazy val fields: Seq[String] = {
      if (groupBy.isEmpty && !windowFunctions.exists(_.isWindowing))
        select.fields
          .filterNot(_.isScriptField)
          .filterNot(_.nested)
          .filterNot(_.isAggregation)
          // a calculation over aggregates (`MAX(n) - MIN(n)`) is a metric of the whole table, never
          // a document field: listing it made the statement fetch documents and page through them
          // as a ROW query (issue #413) -- see `wholeTableCalculation`
          .filterNot(_.isBucketScript)
          .map(_.sourceField)
          .filterNot(f => excludes.contains(f))
          .distinct
      else
        Seq.empty
    }

    /** A ROW statement whose rows read no `_source` key: every SELECT item is computed (#418 part
      * 2). Its script fields read doc values, so Elasticsearch is asked `"_source": false` and the
      * rows hold only the selected columns, on every path.
      *
      * 🔴 ONE predicate (#292): both bridges' source filter, core's window base request and the
      * INSERT … SELECT key check read it. `scriptFields.nonEmpty` rules out an aggregate, a GROUP
      * BY and a window (they empty it); `*`, `_id` and every plain column are in `fields`; a nested
      * item or an UNNEST row explosion reads its inner hits' `_source`.
      */
    lazy val sourceless: Boolean =
      !deleteByQuery && !updateByQuery && fields.isEmpty && scriptFields.nonEmpty &&
      !select.fields.exists(_.identifier.nested) && nestedHitsMappings.isEmpty &&
      UnnestScope.rowExplosion(this).isEmpty

    /** SCHEMA-7 (D5) -- the columns this ROW statement reads from their DOC VALUE rather than from
      * `_source`: the selected (or `*`'s) top-level columns mapped `constant_keyword`, whose value
      * is in the mapping and never in a document -- minus any name a computed item outputs, which
      * the hit's `fields` already answers under it.
      *
      * 🔴 ONE predicate (#292): both bridges ask these as `docvalue_fields` beside the source
      * filter, and `HitReading.of` reads them from the hit's `fields`, never from `_source`. Empty
      * without a schema, for an aggregation, a window or a sourceless statement (no plain column),
      * and on Elasticsearch 6.8 (no `constant_keyword`).
      */
    lazy val indexedColumns: Seq[String] =
      schema match {
        case Some(table) if fields.nonEmpty =>
          // the table's `constant_keyword` columns first, in one pass: an index usually has none,
          // and then nothing else is computed (D12 (a): a statement reading no such column pays one
          // pass over the columns, never a lookup per selected name)
          val constants =
            table.columns.collect {
              case c if c.mappingType == "constant_keyword" => c.name
            }.toSet
          if (constants.isEmpty) Nil
          else {
            val selected =
              if (fields.contains("*")) table.columns.map(_.name)
              else fields.filter(_.indexOf('.') < 0)
            val computed =
              select.fieldsWithComputedAliases
                .filter(f => f.identifier.functions.nonEmpty || f.isScriptField)
                .map(_.outputName)
                .toSet
            selected.distinct.filter(name => constants.contains(name) && !computed.contains(name))
          }
        case _ => Nil
      }

    /** The row-invariant SELECT items and their values, keyed by OUTPUT column name (FOLD-IN 1).
      *
      * An aggregation response has no hits, so `script_fields` -- which is how a constant is
      * emitted -- is never fetched (`"size": 0`) and the column came back NULL on every row,
      * MEASURED on real Elasticsearch. The value is therefore taken from the AST and merged into
      * each aggregation row on the RESULT side: the constant is presentation, not something
      * Elasticsearch should be asked to compute. (The rejected alternative was rewriting it into
      * the GROUP BY as an extra scripted `terms` level -- it works, but it costs a Painless bucket
      * level per constant on the aggregation hot path.)
      *
      * The key is [[Field.outputName]] over `fieldsWithComputedAliases` -- the SAME expression
      * `SearchApi.extractOutputFieldNames` uses, so the projected key and the requested column are
      * the same string by construction. Row-VARIANT and unbound shapes are excluded by
      * [[SingleSearch.isRowInvariantLiteral]] -- a projected `?` would be a NULL column by another
      * route, which is the very thing this fixes.
      */
    lazy val rowInvariantProjection: ListMap[String, Any] = {
      // 🔴 A constant is NOT declared for a name some other SELECT item owns, and this guard is
      // load-bearing rather than belt-and-braces. Seeding makes Elasticsearch win only when it
      // actually EMITS a value: `extractMetrics` writes no entry for a null-valued metric, so
      // nothing lands on the right of `++` and the constant would survive. MEASURED against a
      // response whose `m` is `{"value": null}`, `SELECT category, 2 AS m, MAX(amount) AS m ...
      // GROUP BY category` returned `m = 2` where SQL says NULL. Precedence at the merge is
      // therefore necessary but not sufficient; the collision is excluded HERE, where the statement
      // is known, so the merge never has to arbitrate it.
      val claimedElsewhere =
        select.fieldsWithComputedAliases
          .filterNot(f => SingleSearch.isRowInvariantLiteral(f.identifier))
          .map(_.outputName)
          .toSet
      ListMap(
        select.fieldsWithComputedAliases
          .filter(f => SingleSearch.isRowInvariantLiteral(f.identifier))
          .filterNot(f => claimedElsewhere.contains(f.outputName))
          .map { f =>
            val value = f.identifier.functions.headOption match {
              case Some(v: Value[_]) => v.value
              case _                 => null
            }
            f.outputName -> value
          }: _*
      )
    }

    lazy val windowFields: Seq[Field] =
      select.fieldsWithComputedAliases.filter(_.identifier.hasWindow)

    lazy val windowFunctions: Seq[WindowFunction] = windowFields.flatMap(_.identifier.windows)

    /** Is this a GROUP BY whose every window is a ranking (`RANK`, `DENSE_RANK`, `ROW_NUMBER`)? SQL
      * computes a window over the GROUPS, which Elasticsearch cannot rank (a `top_hits` ranks the
      * documents of a bucket): core ranks the rows (`RankedGroups`), so the request carries neither
      * the rankings ([[sentAggregates]]) nor their partitions ([[bucketTree]]).
      */
    lazy val ranksGroups: Boolean =
      groupBy.isDefined && !relationalClosureRequired && {
        val windows = windowFunctions.filter(_.isWindowing)
        windows.nonEmpty && windows.forall(_.isInstanceOf[RankingWindow])
      }

    /** Window-enriched ROW query: window functions present, no GROUP BY, and the SELECT projects at
      * least one non-aggregation column (or computes script fields). The canonical dispatch
      * condition shared by the search and scroll paths.
      */
    lazy val windowRowQuery: Boolean =
      windowFunctions.exists(_.isWindowing) && groupBy.isEmpty &&
      (!select.fields.forall(_.isAggregation) || scriptFields.nonEmpty)

    /** The statement a window-enriched ROW query ([[windowRowQuery]]) executes for its ROWS: this
      * one with the window functions removed from the SELECT list, updated. The window values are
      * computed by a separate aggregation query and merged into those rows client-side.
      *
      * ONE derivation, two readers that must agree: core's `createBaseQuery` EXECUTES it and
      * `UnnestScope` JUDGES the script fields it evaluates. This statement's own `scriptFields` is
      * empty whenever a window is present (a window counts as an aggregate), so a rule reading it
      * would judge a query that never runs -- MEASURED at RUN on Elasticsearch 6.8.23: a function
      * over an UNNEST column projected beside a window was accepted and answered per parent
      * document (NULL, or the raw nested value).
      *
      * A `def`, never a `lazy val`: rendering a statement is not idempotent (a second render of the
      * same object drops `SAFE_CAST`'s `try` -- MEASURED), so every caller builds its own copy, as
      * `createBaseQuery` always did.
      *
      * Each kept item leaves the bucket its first resolution attached (`GenericIdentifier.bucket`,
      * `bucketFor`): a window row statement has no GROUP BY, so every such bucket is a window
      * partition's, which the base statement does not have. An item computing a partition column
      * (`CONCAT(pz, '') AS pz` beside `OVER (PARTITION BY pz)`) is then a script field of the base,
      * as it is without the window. Only an item that carries a bucket is copied.
      */
    def withoutWindows: SingleSearch =
      this
        .copy(select = select.copy(fields = select.fields.filterNot(_.identifier.hasWindow).map {
          field =>
            field.identifier match {
              case g: GenericIdentifier if g.bucket.isDefined =>
                field.copy(identifier = g.copy(bucket = None).withNullable(g.nullable))
              case _ => field
            }
        }))
        .update()

    /** Response shape: true when the query returns DOCUMENT ROWS (plain, script-field or
      * window-enriched projections), false when it returns aggregation results (GROUP BY /
      * metric-only SELECT). A row query with no LIMIT means EVERY matching row (issue #209) —
      * consumers use this to route such queries through a paging-complete path.
      *
      * An explicit GROUP BY is aggregation-shaped WHATEVER the SELECT list contains (issue #253).
      * With no aggregate anywhere — `SELECT category FROM t GROUP BY category`, the SQL-standard
      * spelling of DISTINCT, and 22 of the 99 captured BI statements — `sqlAggregations` is empty,
      * which used to make the statement report itself as a row query: it was then routed to the
      * scroll path (`SearchApi.search`/`searchAsync`) or to the licensed row cap
      * (`CoreDqlExtension` rule 2) and came back as per-document rows instead of one row per group.
      * The scaladoc above already promised `false` here; the expression, not the contract, was the
      * bug.
      *
      * The guard sits on the aggregation arm ONLY because `windowRowQuery` already carries
      * `groupBy.isEmpty`, so hoisting it out would be equivalent today and would make correctness
      * depend on that internal. Do not "simplify" it.
      *
      * 🔴 Story 22.1 — for a statement whose FROM is [[relationalClosureRequired]] (a cross-index
      * JOIN or a derived table) this value describes the OUTER shape only: what the relational
      * engine's result will look like once story 22.4 executes it. It is NOT a routing licence. No
      * core router may act on it for such a statement, because every one of them runs BEHIND a
      * guard that fires first — `SearchApi.resolveWithSchema` precedes the `this match` on both the
      * sync and async search paths, and `CoreDqlExtension`'s closure arm precedes
      * `checkQuotasAndExecute`. `RelationalClosureGuardSpec` proves it rather than asserting it.
      * The EXPRESSION is deliberately untouched.
      */
    lazy val returnsRows: Boolean = windowRowQuery || (sqlAggregations.isEmpty && groupBy.isEmpty)

    /** `HAVING` with NO `GROUP BY`: standard SQL says the whole table is ONE implicit group, so the
      * predicate is evaluated once, over that group, and the statement returns either the single
      * aggregate row or NO row at all.
      *
      * 🔴 Before this discriminator existed the predicate EVAPORATED. A whole-table aggregation has
      * no buckets, so the `bucket_selector` the GROUP BY path attaches to each bucket had nothing
      * to attach to, and `buildBuckets` returned `Nil` with the criteria silently unused: MEASURED
      * on real Elasticsearch 8.18 over a 703-document index, `... HAVING COUNT(*) > 10000` returned
      * 703 and `... HAVING SUM(amount) > 99999` returned the unfiltered sum -- HTTP 200, wrong
      * answer, the #205/#209/#224/#253 family. Four of the 99 captured BI statements are this
      * shape: it is Tableau's data-source row-existence probe.
      *
      * When this is true the bridge wraps the root metric aggregations in a single-bucket keyed
      * `filters` aggregation named [[SingleSearch.WholeTableHavingAgg]] and hangs the SAME
      * `having_filter` `bucket_selector` off it. That is deliberately the one existing mechanism
      * rather than a second, engine-side evaluation of `HAVING`: the predicate then means exactly
      * what it means under a `GROUP BY` -- same script, same `buckets_path`, same null-guard
      * contract -- by construction rather than by agreement between two implementations.
      *
      * Shapes this does NOT cover are REFUSED by `validate()`, never silently dropped: a `HAVING`
      * naming a non-aggregated column, a SELECT list carrying one, and (the catch-all) any
      * remaining row-shaped statement.
      */
    lazy val wholeTableHaving: Boolean =
      groupBy.isEmpty && having.flatMap(_.criteria).isDefined && !returnsRows

    /** A calculation over aggregates with NO `GROUP BY` -- `SELECT MAX(n) - MIN(n) FROM t`,
      * `COUNT(*) * 2`, `MAX(d) + 1`, `DATEDIFF(MAX(d), MIN(d))` (issue #413): the whole table is
      * ONE implicit group, and the statement answers ONE row.
      *
      * The calculation is a `bucket_script`, which Elasticsearch accepts only inside a multi-bucket
      * aggregation -- at the top level of `aggs` it refused the search on every major (MEASURED on
      * 6.8.23, 7.17.29 and 8.18.3). So the bridge gives it the parent [[wholeTableHaving]] already
      * uses: the root aggregations move inside the single-bucket keyed `filters` aggregation named
      * [[SingleSearch.WholeTableHavingAgg]], whose one bucket is the whole table. The calculation
      * then means exactly what it means per group -- same script, same `buckets_path`, same NULL
      * contract
      * -- by construction rather than by a second, client-side evaluation of the expression.
      *
      * Only when EVERY SELECT item is an aggregate, a calculation over aggregates or a
      * row-invariant literal: an item naming a column has no value for the whole table (`SELECT id,
      * MAX(n) - MIN(n) FROM t`), and such a statement keeps the answer it had.
      */
    lazy val wholeTableCalculation: Boolean =
      groupBy.isEmpty && !windowFunctions.exists(_.isWindowing) &&
      select.fields.exists(_.isBucketScript) &&
      select.fields.forall(f =>
        f.hasAggregation || SingleSearch.isRowInvariantLiteral(f.identifier)
      )

    private lazy val selectAggs: Seq[Field] =
      select.fieldsWithComputedAliases
        .filter(f => f.isAggregation || f.isBucketScript)
        .filterNot(_.identifier.hasWindow) ++ windowFields

    /** The members of `fields` the SELECT list does NOT already publish.
      *
      * Dedup against SELECT by EXPRESSION only. Matching by alias too let a user alias hijack a
      * derived metric name -- `SELECT MIN(x) AS max_x ... HAVING MAX(x) > 3` read MIN under
      * `params.max_x`; such a collision is now rejected by `validate()` instead.
      *
      * 🔴 ONE derivation, hoisted so it has two readers and cannot drift: [[auxiliaryAggs]], which
      * CREATES an aggregation for everything a SEARCH needs and the SELECT does not publish, and
      * [[havingOnlyAggs]], which NAMES those same aggregates for the materialized-view refusal --
      * because a TRANSFORM creates no such aggregation. Two copies of this rule would be the
      * story-21.3 desync class.
      */
    private[query] def notPublishedBySelect(fields: Seq[Field]): Seq[Field] = {
      val selectAggNames = selectAggs.map(_.identifier.identifierName).toSet
      fields.filterNot(f => selectAggNames.contains(f.identifier.identifierName))
    }

    /** The aggregates this statement's `HAVING` reads that the SELECT list does NOT publish.
      *
      * A SEARCH creates each of them as an auxiliary aggregation (see [[auxiliaryAggs]]); an
      * Elasticsearch TRANSFORM computes only the aggregations the SELECT list carries, so a
      * materialized view whose `HAVING` names one of these cannot express the filter at all.
      */
    private[query] lazy val havingOnlyAggs: Seq[Field] =
      notPublishedBySelect(
        having.flatMap(_.criteria).map(_.extractAggregationFields).getOrElse(Seq.empty)
      )

    /** The aggregates this statement's `HAVING` reads that NO Elasticsearch transform can compute.
      *
      * 🔴 Asked of `AggregateConversion.toTransformAggregation` ITSELF -- the function the
      * transform emitter calls -- never of a list of function names. A name list would be a second
      * derivation of the same mapping and would drift the first time it gained an entry, which is
      * the desync class this file keeps paying for. Today that mapping answers `Some` for MIN / MAX
      * / SUM / AVG / COUNT (cardinality included) and `None` for everything else, and
      * `Stage.buildAggregations()` DROPS a `None` while `Stage.extractAggregatePaths` still names
      * the field -- so a view over such an aggregate deploys a `buckets_path` pointing at an
      * aggregation that does not exist.
      */
    private[query] lazy val havingAggsNoTransformCanCompute: Seq[Field] =
      having
        .flatMap(_.criteria)
        .map(_.extractAggregationFields)
        .getOrElse(Seq.empty)
        .filter(_.identifier.aggregateFunction.flatMap(_.toTransformAggregation).isEmpty)

    /** The `HAVING` references that are an EXPRESSION over aggregates rather than an aggregate --
      * what a search emits as a `bucket_script` (`MAX(x) - MIN(x) AS d ... HAVING d > 3`, resolved
      * to its SELECT item by `Having.resolveAggregateAliases`) -- each with the leaf reading it.
      *
      * A view computes such an item with the `bucket_script` [[transformBucketScripts]] derives,
      * and its HAVING reads that aggregation by name. Rule 4 refuses the references that channel
      * does not serve.
      *
      * The predicate is the one `SingleSearch.validate()` already uses to find inline arithmetic
      * over aggregates, minus its `fieldAlias.isEmpty` guard -- there it refuses the UNALIASED form
      * for every venue; here the ALIASED form is the one the channel must serve.
      */
    private[query] lazy val havingBucketScriptRefs: Seq[(Criteria, Identifier)] = {
      def walk(c: Criteria): Seq[(Criteria, Identifier)] = c match {
        case p: Predicate              => walk(p.leftCriteria) ++ walk(p.rightCriteria)
        case relation: ElasticRelation => walk(relation.criteria)
        case leaf =>
          leaf.referencedIdentifiers
            .filter(SingleSearch.readsPerGroupCalculation)
            .map(leaf -> _)
      }
      having.flatMap(_.criteria).toSeq.flatMap(walk)
    }

    /** The per-group calculation channel of a materialized view: the `bucket_script` its pivot
      * computes for each SELECT item that is arithmetic over aggregates (`MAX(a) - MIN(b) AS d`),
      * keyed by the item's SELECT alias -- the name the pivot gives it, and the name a HAVING over
      * `d` reads it by.
      *
      * The script is the item's own bucket-pipeline rendering, the one a search's `bucket_script`
      * runs: it reads each operand aggregate as `params.<metricPathKey>`. `bucketsPath` maps that
      * key to the pivot aggregation computing the operand -- the SELECT item that publishes it
      * (named after its alias), or else the auxiliary aggregation of
      * [[transformBucketScriptOperands]], named after the key itself.
      *
      * Served only when every operand is an aggregate a transform computes
      * (`toTransformAggregation`, asked itself) and the item carries a SELECT alias to be named
      * after. An item it does not serve is never computed by a view; rule 4 refuses a HAVING over
      * one.
      *
      * 🔴 PUBLIC for `softclient4es-extensions`, whose pivot emits each entry under its key, beside
      * the aggregations of [[transformBucketScriptOperands]], and binds each of its `params`.
      */
    lazy val transformBucketScripts: ListMap[String, BucketScriptTransformAggregation] =
      ListMap(select.fields.flatMap { f =>
        f.fieldAlias.map(_.alias) match {
          case Some(alias)
              if f.isBucketScript && bucketScriptOperandNoTransformComputes(f).isEmpty =>
            // the rendering a search's `bucket_script` runs; one that cannot be rendered is not
            // served, never an internal error
            Try(f.identifier.painless(None)).toOption.map { script =>
              val bucketsPath = ListMap(f.identifier.referencedAggregates.map { op =>
                op.metricPathKey -> publisherOf(op).map(_.outputName).getOrElse(op.metricPathKey)
              }: _*)
              alias -> BucketScriptTransformAggregation(
                expression = f.identifier.sql,
                bucketsPath = bucketsPath,
                script = script,
                // what the script reads beyond its bucket paths (`__now__`), for the pivot to bind
                params = MetricSelectorScript.paramsRead(script).filterNot(bucketsPath.contains)
              )
            }
          case _ => None
        }
      }: _*)

    /** The operand aggregates of [[transformBucketScripts]] the SELECT list does not publish, each
      * aliased by the key its script reads it under -- the auxiliary aggregations a view's pivot
      * must create for them, as a search creates them for its own `bucket_script`.
      *
      * 🔴 PUBLIC for `softclient4es-extensions`: the pivot computes each as it computes a SELECT
      * aggregate, under its alias.
      */
    lazy val transformBucketScriptOperands: Seq[Field] =
      select.fields
        .filter(f => f.fieldAlias.exists(a => transformBucketScripts.contains(a.alias)))
        .flatMap(_.identifier.referencedAggregates)
        .filter(op => publisherOf(op).isEmpty)
        .foldLeft(Seq.empty[Field]) { (acc, op) =>
          if (acc.exists(_.identifier.metricPathKey == op.metricPathKey)) acc
          else acc :+ Field(op, Some(Alias(op.metricPathKey)))
        }

    /** The SELECT aggregate that publishes `operand`, matched by expression like
      * [[notPublishedBySelect]].
      */
    private def publisherOf(operand: Identifier): Option[Field] =
      select.fields.find(f =>
        f.isAggregation && f.identifier.identifierName == operand.identifierName
      )

    /** Does the view's per-group calculation channel serve this `HAVING` leaf's reference to a
      * SELECT `bucket_script` item? The item is created ([[transformBucketScripts]]), and the
      * leaf's filter reads it as the metric its alias names -- nothing but the metrics the leaf
      * declares, so `Having.metricNames` covers every parameter the view's filter reads.
      *
      * 🔴 Asked of the RENDERING, because the reference alone cannot answer it: a null test over
      * the alias (`ISNULL(d)`) references the item itself, yet renders over its OPERANDS
      * (`params.max_a - params.min_b == null`) behind a guard on `params.d`, so its filter would
      * read parameters the view never declares. `d > 1` reads `params.d` alone and is served.
      */
    private[query] def bucketScriptServed(leaf: Criteria, ref: Identifier): Boolean =
      transformBucketScripts.contains(ref.metricPathKey) &&
      Try(MetricSelectorScript.nullAwareSelectorScript(leaf)).toOption.exists(
        _.forall(script =>
          MetricSelectorScript
            .metricsRead(script)
            .subsetOf(leaf.bucketMetrics.map(_.metricPathKey).toSet)
        )
      )

    /** The first operand of a SELECT `bucket_script` item no transform computes, if any. */
    private[query] def bucketScriptOperandNoTransformComputes(item: Field): Option[Identifier] =
      item.identifier.referencedAggregates.find(
        _.aggregateFunction.flatMap(_.toTransformAggregation).isEmpty
      )

    /** The aggregation NAMES a materialized view's pivot actually creates for its SELECT list.
      *
      * `Stage.buildAggregations()` keeps a SELECT aggregate only when
      * `AggregateConversion.toTransformAggregation` answers `Some`, and `RequiredField.apply` names
      * it `field.fieldAlias.map(_.alias).getOrElse(field.sourceField)` -- which is
      * [[Field.outputName]] character for character, so core's own derivation is used rather than a
      * copy of the consumer's formula (verified: writing either spells the same set). A SELECT item
      * that is arithmetic over aggregates is created under its alias by [[transformBucketScripts]].
      *
      * 🔴 What matters is the INPUT, not the formula: `select.fields`, RAW. The generated alias
      * `select.fieldsWithComputedAliases` mints for an unaliased item never reaches the consumer,
      * while the HAVING script DOES read it -- and that disagreement is the whole of rule 7's first
      * family.
      *
      * ⚠️ The `toTransformAggregation` filter is unreachable from SQL, because rule 3 refuses an
      * un-computable aggregate in a HAVING before the backstop runs; it is kept so the set is
      * honestly "what the pivot creates" for a `SingleSearch` assembled in code.
      */
    private[query] lazy val transformAggregationNames: Set[String] =
      select.fields.flatMap { f =>
        f.aggregateFunction.flatMap(_.toTransformAggregation).map(_ => f.outputName)
      }.toSet ++ transformBucketScripts.keySet

    /** The first metric this statement's `HAVING` reads that the view's pivot does not create, or
      * `None` -- rule 7, THE BACKSTOP: every name of `Having.metricNames` must be one of
      * [[transformAggregationNames]], because those names are the `buckets_path` the view's filter
      * declares. ONE derivation (`Criteria.bucketMetrics`) for the names the filter reads, the
      * names it declares and this check (#292), so a metric on the value side of a comparison or
      * inside a function argument is checked like the left-hand one.
      */
    private[query] lazy val havingMetricNotCreated: Option[Identifier] =
      having
        .flatMap(_.criteria)
        .toSeq
        .flatMap(_.bucketMetrics)
        .find(m => !transformAggregationNames.contains(m.metricPathKey))

    /** The first relation predicate (`NESTED` / `CHILD` / `PARENT`) of this statement's `HAVING`
      * that carries a condition reading no metric -- a document-level condition (`CHILD(c.x = 1)`).
      *
      * A view's filter is a `bucket_selector` over the pivot's own aggregations: such a condition
      * has no form there, and a selector built beside it reads the metric conjunct alone -- a
      * PARTIAL filter answering 200 with the wrong groups.
      *
      * ⚠️ A relation whose every condition reads a metric is not one: `update` wraps a condition on
      * an UNNEST aggregate in `ElasticNested` itself, and that condition reads its metric like any
      * other, so rule 7 checks its name -- the verdict it always had.
      */
    private[query] lazy val havingRelation: Option[ElasticRelation] = {
      def readsNoMetric(c: Criteria): Boolean = c match {
        case p: Predicate => readsNoMetric(p.leftCriteria) || readsNoMetric(p.rightCriteria)
        case relation: ElasticRelation => readsNoMetric(relation.criteria)
        case other                     => other.bucketMetrics.isEmpty
      }
      def find(c: Criteria): Option[ElasticRelation] = c match {
        case p: Predicate => find(p.leftCriteria).orElse(find(p.rightCriteria))
        case relation: ElasticRelation if readsNoMetric(relation.criteria) => Some(relation)
        case _                                                             => None
      }
      having.flatMap(_.criteria).flatMap(find)
    }

    // Aggregations referenced only in HAVING, WHERE, or ORDER BY clauses (not in SELECT)
    private lazy val auxiliaryAggs: Seq[Field] = {
      val havingAggs = having
        .flatMap(_.criteria)
        .map(_.extractAggregationFields)
        .getOrElse(Seq.empty)
      val whereAggs = where
        .flatMap(_.criteria)
        .map(_.extractAggregationFields)
        .getOrElse(Seq.empty)
      val orderByAggs = orderBy
        .map(_.sorts.flatMap(_.extractAggregationFields))
        .getOrElse(Seq.empty)
      // Aggregates nested inside a SELECT bucket script (`MAX(x) - MIN(x) AS d`): the script reads
      // each as `params.<metricName>`, so each must exist as its own aggregation. None was ever
      // created -- the bucket_script shipped with a self-referencing buckets_path and its operands
      // collapsed onto one name (issue #54). The wrapper identifier itself (its head is the
      // arithmetic expression, not an aggregate) is excluded by `isAggregation`; an operand that is
      // also a SELECT item is excluded below like any other auxiliary candidate.
      val bucketScriptAggs = selectAggs
        .filter(_.isBucketScript)
        .flatMap(f => FunctionUtils.funIdentifiers(f.identifier))
        .filter(_.isAggregation)
        .flatMap(id => id.metricName.map(name => Field(id, Some(Alias(name)))))
      // Aggregates only the OVER of a ranking of the groups reads (`RANK() OVER (ORDER BY SUM(n))`)
      val rankingAggs =
        if (!ranksGroups) Nil
        else
          windowFunctions
            .flatMap(w => w.orderBy.toSeq.flatMap(_.sorts) ++ w.partitionBy.map(FieldSort(_, None)))
            .flatMap(_.extractAggregationFields)
      // Dedup by name, keeping the first occurrence IN ORDER -- a `groupBy` here hashed the order,
      // so the emitted `aggs` shuffled between runs and could not be pinned.
      notPublishedBySelect(
        havingAggs ++ whereAggs ++ orderByAggs ++ bucketScriptAggs ++ rankingAggs
      ).foldLeft(Seq.empty[Field]) { (acc, f) =>
        if (acc.exists(_.fieldAlias.map(_.alias) == f.fieldAlias.map(_.alias))) acc else acc :+ f
      }
    }

    lazy val aggregates: Seq[Field] = selectAggs ++ auxiliaryAggs

    /** [[aggregates]] as both bridges send them: without the rankings of the groups
      * ([[ranksGroups]]).
      */
    lazy val sentAggregates: Seq[Field] =
      if (ranksGroups)
        aggregates.filterNot(_.identifier.windows.exists(_.isInstanceOf[RankingWindow]))
      else aggregates

    lazy val sqlAggregations: ListMap[String, SQLAggregation] = {
      val auxiliaryAggNames = auxiliaryAggs
        .flatMap(f => SQLAggregation.fromField(f, this))
        .map(_.aggName)
        .toSet
      ListMap(
        SQLAggregation
          .sharingValueCounts(
            aggregates.flatMap(f => SQLAggregation.fromField(f, this).map(f -> _))
          )
          .map { a =>
            a.aggName -> (if (auxiliaryAggNames.contains(a.aggName)) a.copy(auxiliary = true)
                          else a)
          }: _*
      )
    }

    /** Where a `HAVING` leaf predicate can be evaluated (issue #389).
      *
      * 🔴 ROUND 3 -- the DOCUMENT push-down this used to authorise is GONE. Its licence was "a
      * function of the GROUP BY key is constant within a bucket, so filtering the documents keeps
      * whole buckets", and that is false twice over, both MEASURED on Elasticsearch 8.18.3:
      *
      *   - the key can be a FUNCTION of the column, and the predicate can read the COLUMN. Over
      *     `2024-01-03, 2024-02-03, 2025-03-03, 2025-04-05`: `GROUP BY DAY(d)` -> dd=3 c=3 · dd=5
      *     c=1 `GROUP BY DAY(d) HAVING YEAR(d) = 2025` -> dd=3 c=1 · dd=5 c=1 HTTP 200 A SURVIVING
      *     bucket's count changed -- the exact wrong answer the push-down was supposed to be immune
      *     to.
      *   - a MULTI-VALUED field puts one document in several buckets, and a document filter keeps
      *     or drops it WHOLE. Over `tags = ["a","b"], ["b"], ["c"], ["a"]`: `GROUP BY tags HAVING
      *     UPPER(tags) = 'A'` kept bucket `b`, which fails the predicate. The `terms` `include`
      *     path answers `a` alone, so the push-down was strictly LESS sound than the mechanism it
      *     was meant to generalise.
      *
      * A key predicate is therefore honoured at the BUCKET level or not at all.
      */
    private[query] sealed trait HavingScope
    private[query] object HavingScope {

      /** Reads an aggregate: the `bucket_selector` population. */
      case object Metric extends HavingScope

      /** Reads only GROUP BY keys. Honoured by [[keyPredicateOutcome]], never by a document filter.
        */
      case object GroupKey extends HavingScope

      /** Neither -- it names a column that is not a grouping key, so it is not constant within a
        * bucket and NO mechanism can honour it. Refused; it used to be silently dropped.
        */
      case object Unscoped extends HavingScope
    }

    /** How a GROUP BY key predicate is honoured -- the ONE classifier both emission paths read.
      *
      * 🔴 Two mechanisms for one feature is two derivations that can disagree
      * (`project_self_join_alias_resolution`), so neither emission path re-decides: they read this
      * value. `TermsFilter` means "the `terms` `include` / `exclude` path already expresses it" and
      * is answered by the REAL `Expression.includes` / `excludes`, never by a copy of their rules.
      */
    private[query] sealed trait KeyPredicateOutcome
    private[query] object KeyPredicateOutcome {

      /** The `terms` `include` / `exclude` filter expresses this predicate -- or the predicate is
        * TRUE on every bucket the level builds and needs no filter ([[keepsEveryGroup]]). Emission
        * is unchanged: the bridge's existing include/exclude call is what applies it.
        */
      case object TermsFilter extends KeyPredicateOutcome

      /** Neither bucket-level mechanism can express it, so the statement is refused by name.
        *
        * ⚠️ The lead's round-3 ruling specifies a THIRD outcome here -- a scripted `terms` source
        * whose script returns only the key values satisfying the predicate, which is correct on a
        * multi-valued field and on a function-of-column key by construction. It is NOT BUILT: see
        * `§10.A.3` of the story artifact for the design, the Painless it must emit (verified
        * running on a real cluster) and what remains. Until it exists this arm carries that
        * population, so the predicate is REFUSED rather than silently dropped or wrongly applied.
        */
      case class Refused(reason: String) extends KeyPredicateOutcome
    }

    /** How [[keyLevelOf]] reached the level a HAVING leaf addresses. */
    private[query] sealed trait KeyRoute
    private[query] object KeyRoute {

      /** Every route that existed before the nameless-parent one: the level the leaf was attached
        * to, a level with the leaf's name, or -- for an argument of a nameless key -- a level with
        * the argument's name (a companion level, a JOIN's other correlation).
        */
      case object Direct extends KeyRoute

      /** An ARGUMENT of a nameless GROUP BY key (`UPPER(s)`, `LENGTH(s)`, `n + 1`, `COALESCE(s,
        * 'x')`) that no level is named like: it addresses that key's own level. Gated at the final
        * seams by [[namelessKeyRouteRefusal]].
        */
      case object NamelessParent extends KeyRoute
    }

    private[query] def keyBucketOf(leaf: Identifier): Option[Bucket] = keyLevelOf(leaf).map(_._1)

    /** The level a HAVING leaf addresses, and how it was reached ([[KeyRoute]]). */
    private[query] def keyLevelOf(leaf: Identifier): Option[(Bucket, KeyRoute)] = {
      // Story IDENT-4 -- the decision `bucketFor` recorded FIRST (the level the leaf was attached
      // to, found by `Bucket.sameKeyAs`), then a level with the leaf's name AND correlation. It used
      // to ask the NAME first, which answered the FIRST of two same-named levels -- a self-join's
      // `o.category` / `p.category`, or `YEAR(d)` / `MONTH(d)` -- for either leaf.
      //
      // 🔴 Resolve through THIS statement's bucket list, never through `Identifier.bucket` itself,
      // which is a COPY attached during `update()` and deliberately NOT re-updated (the story-21.3
      // / #253 desync class) -- MEASURED reporting `nestedElement = None` for a bucket the
      // statement lists as nested.
      def named(b: Bucket): Boolean = b.identifier.name.nonEmpty && b.identifier.name == leaf.name
      leaf.bucket
        .flatMap(attached => buckets.find(_.sameKeyAs(attached)))
        .orElse(
          buckets.find(b =>
            named(b) &&
            b.identifier.tableAlias.getOrElse(from.mainTableCorrelation) ==
              leaf.tableAlias.getOrElse(from.mainTableCorrelation)
          )
        )
        // ⚠️ The ONE exception, here so that every reader sees it: an ARGUMENT of a NAMELESS
        // GROUP BY key (`UPPER(b.category)`, `CONCAT(a.category, b.category)`) keeps the
        // correlation-free name match it always had. Such a key has no identity to attach its
        // arguments to, so without it `GROUP BY a.category, UPPER(b.category) HAVING
        // UPPER(b.category) = 'X'` -- accepted until now and evaluated after the join -- would be
        // refused as reading neither a key nor an aggregate.
        .orElse(
          namelessKeyArguments
            .collectFirst { case (argument, _) if argument eq leaf => () }
            .flatMap(_ => buckets.find(named))
        )
        .map(_ -> (KeyRoute.Direct: KeyRoute))
        // ... and when no level is named like it, the argument addresses its nameless key's OWN
        // level: `GROUP BY UPPER(s) HAVING UPPER(s) = 'A'` filters the UPPER level, as it did until
        // the scope rule (a) read only the arguments' names and refused it as neither a key nor an
        // aggregate. Appended AFTER the name match, so every answer above is unchanged.
        .orElse(
          namelessKeyArguments.collectFirst {
            case (argument, level) if argument eq leaf =>
              level -> (KeyRoute.NamelessParent: KeyRoute)
          }
        )
    }

    /** The column ARGUMENTS of every HAVING expression that is itself a NAMELESS GROUP BY key --
      * one attached to a GROUP BY level -- the instances [[namedLeavesOf]] hands out (`eq`), each
      * with the level of the key it is an argument of.
      */
    private[this] lazy val namelessKeyArguments: Seq[(Identifier, Bucket)] = {
      val keys = groupBy.map(_.buckets).getOrElse(Nil)
      having
        .flatMap(_.criteria)
        .toSeq
        .flatMap(_.referencedIdentifiers)
        .filter(_.name.isEmpty)
        .flatMap(c => c.bucket.flatMap(a => keys.find(_.sameKeyAs(a))).map(c -> _))
        .flatMap { case (c, level) =>
          FunctionUtils.funIdentifiers(c).filter(_.name.nonEmpty).map(_ -> level)
        }
    }

    /** Every named column a HAVING expression reads, once each.
      *
      * Story IDENT-4 -- deduplicated by `(param, tableAlias)`, spelled out: two copies of one
      * column through two correlations (`o.category`, `p.category`) are TWO leaves, and
      * [[keyBucketOf]] answers them differently, so a dedup that collapsed them would decide a
      * verdict.
      */
    private[query] def namedLeavesOf(e: Expression): Seq[Identifier] = {
      val seen = scala.collection.mutable.HashSet.empty[(String, Option[String])]
      e.referencedIdentifiers
        .flatMap(id => FunctionUtils.funIdentifiers(id))
        .filter(_.name.nonEmpty)
        .filter(id => seen.add((id.param, id.tableAlias)))
    }

    /** Why a HAVING leaf that QUALIFIES a SELECT-list alias with a table alias (`HAVING
      * d.avg_salary > 1` over `AVG(e.salary) AS avg_salary`) cannot be filtered on, or `None` when
      * `leaf` is not one.
      *
      * Such a leaf IS neither a GROUP BY key nor an aggregate (rule (a) in `validate()` is right to
      * refuse it), but the rule's own remedy, "move it to WHERE", sends the user the wrong way. The
      * reason names the alias and what it aliases, the way the relational engine names the same
      * mistake in ORDER BY and GROUP BY.
      *
      * Only where `q.n` cannot be `q`'s own column, the three cases that engine's check exempts:
      * the alias names a COMPUTED value or a RENAMED column of `q` itself -- not `q.n` (the alias
      * of that very column) and not another table's plain column (which `q` may own too) -- and the
      * statement writes `q.n` as a column nowhere else (a SELECT item's source, WHERE, GROUP BY, a
      * JOIN's ON). Everywhere else the leaf may be a real column, and the generic reason stands.
      */
    private[query] def qualifiedSelectAlias(leaf: Identifier): Option[String] =
      leaf.tableAlias.filter(_ => leaf.name.nonEmpty && !leaf.name.contains(".")).flatMap { q =>
        val writtenAsColumn = referencedIdentifiersBySite.exists {
          case (ReferenceSite.InHaving | ReferenceSite.InOrderBy, _) => false
          case (_, id) =>
            id.tableAlias.exists(_.equalsIgnoreCase(q)) && id.name.equalsIgnoreCase(leaf.name)
        }
        select.fields
          .find(_.fieldAlias.exists(_.alias.equalsIgnoreCase(leaf.name)))
          .filterNot(_ => writtenAsColumn)
          .flatMap { f =>
            val source = f.identifier
            val computed = source.functions.nonEmpty || source.name.isEmpty
            val renamed = !computed && source.tableAlias.exists(_.equalsIgnoreCase(q)) &&
              !source.name.equalsIgnoreCase(leaf.name)
            if (!computed && !renamed) None
            else
              Some(
                s"In HAVING, '$q.${leaf.name}' qualifies the SELECT-list alias '${leaf.name}' " +
                s"with table alias '$q', but that alias names " +
                (if (computed) "a computed value" else s"a renamed column (${source.sql})") +
                s", not a column of '$q'. Write it bare, or reference what it aliases " +
                s"(${source.sql}); if '$q' really has a column named '${leaf.name}', rename the " +
                "alias."
              )
          }
      }

    private[query] def havingScopeOf(e: Expression): HavingScope =
      if (e.referencedIdentifiers.exists(_.bucketMetrics.nonEmpty)) HavingScope.Metric
      else {
        val leaves = namedLeavesOf(e)
        if (leaves.nonEmpty && leaves.forall(l => keyBucketOf(l).isDefined)) HavingScope.GroupKey
        else HavingScope.Unscoped
      }

    /** Does the `terms` `include` / `exclude` path express this key predicate?
      *
      * 🔴 Asked of the REAL function, never of a copy of its rules -- a second derivation of "which
      * key predicates the terms filter can spell" is the story-21.3 desync class and would silently
      * change every shipped `HAVING <key> = <value>` the first time the two disagreed.
      */
    private[query] def keyExpressibleByTerms(e: Expression): Boolean = {
      val empty = BucketIncludesExcludes()
      buckets.exists(b =>
        e.includes(b, not = false, empty) != empty || e.excludes(b, not = false, empty) != empty
      )
    }

    /** The level whose OWN key a HAVING `IS NULL` / `IS NOT NULL` tests, with `true` for `IS NOT
      * NULL` -- or `None` when `e` is no such test. The operand must be the key itself, a column or
      * a function key, attached to the level the way a comparison feeding the level's lists is
      * (`Expression.includes`): `ISNOTNULL(UPPER(s))` over `GROUP BY s` tests no key.
      */
    private[query] def keyNullTestOf(e: Expression): Option[(Bucket, Boolean)] =
      (e.operator match {
        case IS_NOT_NULL => Some(true)
        case IS_NULL     => Some(false)
        case _           => None
      }).flatMap { notNull =>
        keyBucketOf(e.identifier)
          .filter(level => e.identifier.bucket.exists(_.sameKeyAs(level)))
          .map(_ -> notNull)
      }

    /** The flat HAVING leaves a `NOT` applies to: the RIGHT operand of a negated predicate, the
      * only place the grammar puts one (`k = 1 AND NOT ISNULL(k)`).
      */
    private[this] lazy val negatedHavingLeaves: Seq[Expression] = {
      def walk(c: Criteria, negated: Boolean): Seq[Expression] = c match {
        case p @ Predicate(left, _, right, _, _) =>
          walk(left, negated) ++ walk(right, negated != p.includePolarityOfRight(not = false))
        case relation: ElasticRelation => walk(relation.criteria, negated)
        case m: MultiMatchCriteria     => walk(m.criteria, negated)
        case e: Expression             => if (negated) Seq(e) else Nil
        case _                         => Nil
      }
      having.flatMap(_.criteria).toSeq.flatMap(walk(_, negated = false))
    }

    /** TF-2c (D6) -- whether each GROUP BY level answers its NULL group, by `Bucket.name`: ONE
      * decision per level, read by both bridges' emission, the HAVING rules ([[keepsEveryGroup]],
      * [[keyFilterExactly]]) and the row order (`GroupedRowOrder`) (#292).
      *
      *   - a window aggregation request (no GROUP BY): every level [[NullGroup.Keep]] -- a NULL
      *     partition is a partition;
      *   - [[NullGroup.Drop]] where a top-level WHERE conjunct on the bare key rejects a NULL key
      *     (a comparison, IN, LIKE, BETWEEN, `IS NOT NULL`): no document of the group is left, so a
      *     missed one costs an empty bucket, never a row;
      *   - [[NullGroup.Drop]] where a HAVING leaf filters the level's key: a comparison, IN, LIKE
      *     or `<>` is UNKNOWN on a NULL key, `IS NOT NULL` FALSE. The NULL group's `filters`
      *     aggregation carries no key filter, so a key leaf never keeps it: `<key> IS NULL` stays
      *     refused, with the text it had;
      *   - [[NullGroup.Keep]] otherwise: an aggregate-only HAVING filters the NULL group by the
      *     `having_filter` it carries, and a key filter on another level leaves this one as it is.
      *
      * Levels of one name (a self-join's `o.category` / `p.category`) share one decision: Drop when
      * either is. One walk, once per instance.
      */
    lazy val nullGroups: Map[String, NullGroup] = {
      val levels = buckets
      if (levels.isEmpty) Map.empty
      else if (groupBy.isEmpty) levels.map(_.name -> (NullGroup.Keep: NullGroup)).toMap
      else {
        def conjuncts(c: Criteria): Seq[Criteria] = c match {
          case Predicate(l, AND, r, None, _) => conjuncts(l) ++ conjuncts(r)
          case other                         => Seq(other)
        }
        val whereConjuncts = where.flatMap(_.criteria).toSeq.flatMap(conjuncts)
        val correlation = from.mainTableCorrelation
        // the bare key, as WHERE reads it: the level's column, by name and correlation
        def rejectsNullOf(c: Criteria, level: Bucket): Boolean = c match {
          case e: Expression if !e.nested =>
            val id = e.identifier
            val rejects = e.operator match {
              case IS_NULL               => e.maybeNot.isDefined
              case IS_NOT_NULL           => e.maybeNot.isEmpty
              case _: ComparisonOperator => true
              case _                     => false
            }
            rejects && id.functions.isEmpty && level.identifier.functions.isEmpty &&
            id.name.nonEmpty && id.name == level.identifier.name &&
            id.tableAlias.getOrElse(correlation) ==
              level.identifier.tableAlias.getOrElse(correlation)
          case _ => false
        }
        // the levels whose key a HAVING leaf filters (never an aggregate's)
        val havingKeys: Seq[Bucket] =
          having.flatMap(_.criteria).toSeq.flatMap(leavesUnder).flatMap { e =>
            if (
              e.referencedIdentifiers
                .exists(_.bucketMetrics.nonEmpty) || e.identifier.hasAggregation
            )
              Nil
            else (e.identifier +: namedLeavesOf(e)).flatMap(keyBucketOf)
          }
        levels.foldLeft(Map.empty[String, NullGroup]) { (acc, level) =>
          val dropped = acc.get(level.name).contains(NullGroup.Drop) ||
            havingKeys.exists(_.sameKeyAs(level)) ||
            (!level.nested && whereConjuncts.exists(rejectsNullOf(_, level)))
          acc.updated(level.name, if (dropped) NullGroup.Drop else NullGroup.Keep)
        }
      }
    }

    /** [[nullGroups]] of `level`: [[NullGroup.Drop]] for a level the statement does not list. */
    def nullGroupOf(level: Bucket): NullGroup = nullGroups.getOrElse(level.name, NullGroup.Drop)

    /** Is this HAVING leaf TRUE on every group its level builds? `<key> IS NOT NULL`, `ISNOTNULL(
      * <key>)` and a negated `ISNULL(<key>)` / `<key> IS NULL` are, on a level whose NULL group the
      * statement drops ([[nullGroupOf]]: TF-2c, the leaf itself drops it), so the only group SQL
      * would remove is one Elasticsearch is not asked for. Such a leaf needs no filter and sends no
      * list; [[keyFilterExactly]] evaluates it as TRUE. `<key> IS NULL` keeps only the NULL group,
      * which the leaf's level drops, so it stays refused.
      *
      * On any level when no condition sends the level a value or a pattern; beside one, only on a
      * level of a proven kind ([[keyNullTestDecided]]), so that the combination is decided on lists
      * whose matching is proven. On a level of another kind such a combination is refused by rule
      * (b), as before.
      */
    private[query] def keepsEveryGroup(e: Expression, kindsKnown: Boolean = false): Boolean =
      keyNullTestOf(e).exists { case (level, notNull) =>
        keyNullTestDecided(level, kindsKnown) && nullGroupOf(level) == NullGroup.Drop &&
          notNull != negatedHavingLeaves.exists(_ eq e)
      }

    /** Is a test of `level`'s key for NULL decided as TRUE / FALSE on every bucket? Alone it is, on
      * any level, since it sends no list: its level is not asked for its NULL group. Beside a VALUE
      * or a pattern of the same key, the two are decided together on the lists, which only a level
      * of a proven kind is ([[exactKeyKind]]).
      */
    private[query] def keyNullTestDecided(level: Bucket, kindsKnown: Boolean): Boolean =
      exactKeyKind(level, kindsKnown) || !filtersKey(level)

    /** Does a HAVING condition send `level` a key filter -- a value or a pattern? */
    private[query] def filtersKey(level: Bucket): Boolean = {
      val empty = BucketIncludesExcludes()
      havingLeaves.exists { e =>
        e.includes(level, not = false, empty) != empty ||
        e.excludes(level, not = false, empty) != empty
      }
    }

    /** Is `level` read as a key of a proven kind ([[Bucket.isExactKeyKind]])? With `kindsKnown`, at
      * a FINAL seam ([[validateResolved]], [[validateUnresolved]]), the kind is the one the mapping
      * gives, and with no mapping no kind is proven. At parse, where no column has a type yet,
      * every level is read so PROVISIONALLY: the final seams ask the same rules again on the kinds
      * ([[keyKindRefusal]]), and a level of another kind is judged there as before.
      */
    private[query] def exactKeyKind(level: Bucket, kindsKnown: Boolean): Boolean =
      !kindsKnown || level.isExactKeyKind

    private[query] def keyPredicateOutcome(
      e: Expression,
      kindsKnown: Boolean = false
    ): KeyPredicateOutcome =
      if (keepsEveryGroup(e, kindsKnown)) KeyPredicateOutcome.TermsFilter
      else
        dateHistogramLevelOf(e)
          .map(level => dateHistogramReason(e, level))
          .orElse(temporalScriptLevelOf(e).map(level => temporalScriptReason(e, level))) match {
          case Some(reason) => KeyPredicateOutcome.Refused(reason)
          case None =>
            if (keyExpressibleByTerms(e)) KeyPredicateOutcome.TermsFilter
            else if (readsNestedKey(e))
              KeyPredicateOutcome.Refused(
                s"HAVING cannot filter on ${e.sql}: the grouping key is a nested object, and a bucket " +
                "filter over it is not expressible. Filter it in WHERE, or group by a field of the parent."
              )
            else
              KeyPredicateOutcome.Refused(
                s"HAVING cannot filter on ${e.sql}: a condition over the GROUP BY key is applied by the " +
                "terms filter, which can only express a direct comparison of the key (=, <>, LIKE, IN). " +
                "Compare the key itself, or filter in WHERE."
              )
        }

    /** Story IDENT-4 -- the level a key predicate addresses when that level is a `date_histogram`:
      * asked of the REAL `includes` / `excludes` (as [[keyExpressibleByTerms]] is) and of
      * [[Bucket.isDateHistogram]] (as both bridges are). Only a `DATE_TRUNC` key is one, at every
      * resolution, so the predicate is refused at parse. Any other key whose function returns a
      * date is a `terms` level on its script: its key filter is refused by
      * [[temporalScriptLevelOf]], for a different reason.
      *
      * Structural, not a type rule: the level the bridges EMIT for such a key is a date histogram,
      * whatever the column's mapping turns out to be, and a date histogram has no include / exclude
      * -- the key filter has no channel.
      *
      * Read only through rule (b), which does not run in a statement the RELATIONAL engine
      * evaluates ([[relationalClosureRequired]]): no date histogram is built there.
      */
    private[query] def dateHistogramLevelOf(e: Expression): Option[Bucket] = {
      val empty = BucketIncludesExcludes()
      buckets.find(b =>
        b.isDateHistogram &&
        (e.includes(b, not = false, empty) != empty || e.excludes(b, not = false, empty) != empty)
      )
    }

    /** The level a key predicate addresses when that level's key is a temporal SCRIPT key
      * ([[Bucket.isTemporalScriptKey]]): asked of the REAL `includes` / `excludes`, as
      * [[dateHistogramLevelOf]] is. Such a level is a `terms` aggregation and carries the filter,
      * but Elasticsearch compares it with the text the script's value prints, which a date literal
      * does not match: `=` / `IN` would keep no group and `<>` every group, HTTP 200.
      *
      * Asked at the two seams that see the key's type: at parse, through rule (b)
      * ([[keyPredicateOutcome]]), where a function's own output type is known (`LAST_DAY`,
      * `DATE_ADD`, `TO_DATE`, `CAST(… AS DATE)`); and on the resolved statement
      * ([[validateResolved]]), for a key whose type only the mapping gives (`COALESCE(d, d)`, `CASE
      * … THEN d …`).
      */
    private[query] def temporalScriptLevelOf(e: Expression): Option[Bucket] = {
      val empty = BucketIncludesExcludes()
      buckets.find(b =>
        b.isTemporalScriptKey &&
        (e.includes(b, not = false, empty) != empty || e.excludes(b, not = false, empty) != empty)
      )
    }

    /** Why a key filter on a temporal script key is refused, with the same stable lead as
      * [[dateHistogramReason]]. The remedy names the level's KEY EXPRESSION, never the HAVING
      * spelling: a SELECT alias written in HAVING is no column in WHERE.
      */
    private[query] def temporalScriptReason(e: Expression, level: Bucket): String =
      s"HAVING cannot filter a DATE grouping level: ${e.sql} addresses the GROUP BY key " +
      s"${level.identifier}, which Elasticsearch computes with a script and compares with the " +
      "condition as text, and a date literal does not match that text. Restrict the rows in " +
      s"WHERE instead, with the same condition on ${level.identifier}."

    /** Every flat HAVING leaf that reads only GROUP BY keys, in a statement whose key filters
      * Elasticsearch applies: the population of rule (b) in `validate()` and of the key-filter
      * rules [[validateResolved]] asks again.
      */
    private[query] def keyFilterLeaves: Seq[Expression] =
      havingLeaves.filter(e =>
        groupBy.isDefined && !relationalClosureRequired &&
        havingScopeOf(e) == HavingScope.GroupKey
      )

    /** The first key filter [[temporalScriptLevelOf]] refuses on the RESOLVED statement, as its
      * reason. See [[validateResolved]].
      */
    private[query] def temporalScriptKeyFilter: Option[String] =
      keyFilterLeaves.view
        .flatMap(e => temporalScriptLevelOf(e).map(level => temporalScriptReason(e, level)))
        .headOption

    /** Is the [[KeyRoute.NamelessParent]] route open at a FINAL seam? The first key filter it
      * carries that is not, as the reason -- or `None`.
      *
      * A nameless key is a scripted `terms` level, a string `terms`: Elasticsearch compares each
      * `include` / `exclude` value with the TEXT of the value the script returns, and that text is
      * whatever the Java object prints. The route is open only where that text is known to be the
      * condition's spelling, read on THIS statement:
      *   - every column the key reads has a known type, and it is not a date (the column's own
      *     `baseType`): with no mapping every column is `Any`, and a date prints in its own form
      *     (`"2024-01-03T00:00Z"`);
      *   - a key of a proven kind ([[Bucket.isExactKeyKind]]) is open: a number is sent in every
      *     text the key may print it as (`Bucket.keyFilterTexts`, the lists' one writer), `1` and
      *     `1.0` for one, whatever the key's Java class, so a whole-number key (`LENGTH(s)`) and a
      *     decimal one (`ABS(n)`, `SQRT(n)`) match it alike;
      *   - a key of any other kind is judged as before, on the literal's own text, which is what
      *     the lists hold there: it is open where it renders a string or a BOOLEAN, or a whole
      *     number whose every whole value the filter sends is written as the integer it prints as
      *     (`1`, never `1.0`); a decimal key over a REAL column (`ABS(r)`, `r * 10`) prints `1.0`
      *     or `1` depending on the column's Java type, and is computed in double where DuckDB
      *     computes in REAL, so it is closed.
      *
      * Asked by [[validateResolved]] and [[validateUnresolved]], never at parse: there the route is
      * open, and rules (a), (b), (b2) and (c) of `validate()` apply to it as to any key. The named
      * and companion routes ([[KeyRoute.Direct]]) are not gated.
      */
    private[query] def namelessKeyRouteRefusal: Option[String] =
      keyFilterLeaves.view.flatMap { e =>
        namedLeavesOf(e)
          .flatMap(keyLevelOf)
          .collect { case (level, KeyRoute.NamelessParent) => level }
          .distinct
          .flatMap(level => namelessKeyRouteReason(e, level))
      }.headOption

    private[query] def namelessKeyRouteReason(e: Expression, level: Bucket): Option[String] = {
      val key = level.identifier
      val lead = s"HAVING cannot filter the GROUP BY key $key: "
      val asText =
        "Elasticsearch compares this key with the condition as the text of the value its script " +
        "returns"
      val columns = level.keyColumns
      columns
        .find(c => Bucket.columnType(c).isUnknown)
        .map(c =>
          lead + s"the type of its column ${c.name} is not known, because no mapping of the " +
          s"source could be read for it, and $asText."
        )
        .orElse(
          columns
            .find(c => Bucket.columnType(c).isTemporal)
            .map(c =>
              lead + s"it reads the date column ${c.name}, and $asText, which spells a date in " +
              "its own form."
            )
        )
        .orElse {
          val rendered = renderedTypeOf(key)
          if (level.isExactKeyKind || rendered.isText || rendered.isBoolean) None
          else if (NumericReducer.wholeNumber(rendered)) {
            val empty = BucketIncludesExcludes()
            (e.includes(level, not = false, empty).values ++
            e.excludes(level, not = false, empty).values).toSeq.sorted.view
              .flatMap(v => SingleSearch.wholeNumberRespelling(v).map(v -> _))
              .headOption
              .map { case (value, whole) =>
                lead + s"$asText, and a whole number is written $whole there, never $value. " +
                  s"Compare it with $whole."
              }
          } else if (rendered.isNumber)
            Some(
              lead + s"it is a $rendered value, and $asText, which writes such a number as 1 or " +
              "as 1.0 depending on the column's type."
            )
          else Some(lead + s"its type ($rendered) has no text a condition is known to spell.")
        }
    }

    /** The rules a statement sent WITHOUT a resolved schema must still pass: the gate on the
      * nameless-key route ([[namelessKeyRouteRefusal]]), where every column is `Any`, and the key
      * filter rules asked on the levels' kinds ([[keyKindRefusal]]): with no mapping no key kind is
      * proven, so they judge every level as before. No type rule runs here (the lead's ruling of
      * 2026-10-05). `SearchApi.resolveWithSchema` calls it at every exit that sends the statement
      * unresolved.
      */
    def validateUnresolved(): Either[String, Unit] =
      namelessKeyRouteRefusal.orElse(keyKindRefusal).map(Left(_)).getOrElse(Right(()))

    /** Rules (b) and (b2) of `validate()`, asked again at a FINAL seam on the levels' KINDS
      * ([[Bucket.isExactKeyKind]]), which parse cannot read: at parse every level is read
      * provisionally as a proven kind ([[exactKeyKind]]). On a level of another kind -- one the
      * mapping types as `float`, `half_float`, a date, `ip`…, or any level of a statement sent
      * without a mapping -- a key `IS NOT NULL` beside the level's values is refused by rule (b),
      * and a combination is judged by the shape rules, as before; on a numeric field level a value
      * names a number (`Bucket.keyOf`).
      */
    private[query] def keyKindRefusal: Option[String] =
      keyFilterLeaves.view
        .filter(keyNullTestOf(_).isDefined)
        .map(keyPredicateOutcome(_, kindsKnown = true))
        .collectFirst { case KeyPredicateOutcome.Refused(reason) => reason }
        .orElse(if (relationalClosureRequired) None else keyChannelConflict(kindsKnown = true))

    /** The stable phrase leads: `GatewayApi.run` relays a parse refusal as its first 120
      * characters, an ellipsis and its last 77.
      */
    private[query] def dateHistogramReason(e: Expression, level: Bucket): String =
      s"HAVING cannot filter a DATE grouping level: ${e.sql} addresses the GROUP BY key " +
      s"${level.sql}, which Elasticsearch groups with a date histogram, and a date histogram has " +
      "no key filter. Restrict the rows in WHERE instead (for one month of a date column d: " +
      "WHERE d >= '2024-01-01' AND d < '2024-02-01')."

    /** The first `HAVING` combination whose halves cannot BOTH reach the `terms` filter, or `None`
      * when every combination is a union the channel expresses. See rule (b2) in `validate()`.
      *
      * The analysis is per bucket and follows `Criteria.includes` exactly -- same polarity
      * threading, same contribution test, both senses:
      *   - the INCLUDE list is a union, so it expresses a DISJUNCTION. Two halves that both
      *     contribute includes under a conjunction are not expressible.
      *   - the EXCLUDE list is a union of negations, so it expresses a CONJUNCTION. Anything
      *     excluded under a disjunction is not expressible -- including the mixed shape `= 'a' OR
      *     <> 'b'`, where the emission would AND an include with an exclude.
      *
      * The polarity is still threaded, because a `NOT` before a LEAF decides which channel that
      * leaf feeds -- `= 'a' AND NOT = 'b'` is an include and an exclude, and expressible.
      *
      * These are rules on the SHAPE, and a shape does not say whether the emitted lists keep the
      * groups SQL keeps for THESE values. So [[keyFilterExactly]] decides that first, per level: a
      * combination it proves exact is accepted whatever its shape, one it proves inexact is refused
      * (with the reason of the shape rule it trips, else the union reason), and only a tree it
      * cannot decide is left to the shape rules.
      */
    private[query] def keyChannelConflict(kindsKnown: Boolean = false): Option[String] = {
      val empty = BucketIncludesExcludes()
      def unionOnlyReason(c: Criteria): String =
        s"HAVING cannot combine the conditions in ${c.sql} on one GROUP BY key: Elasticsearch " +
        "applies one list of kept values and one list of removed values, and each is a union, " +
        "so this combination would be executed as a different one. Split the query, or restate " +
        "it as an OR of equalities or an AND of inequalities."
      def conflict(c: Criteria, bucket: Bucket, not: Boolean): Option[(Criteria, String)] =
        c match {
          case p @ Predicate(left, op, right, _, _) =>
            // ONE derivation of the polarity, shared with `Criteria.includes` -- see
            // `Predicate.includePolarityOfRight`.
            val rightNot = p.includePolarityOfRight(not)
            val leftIncludes = left.includes(bucket, not, empty)
            val leftExcludes = left.excludes(bucket, not, empty)
            val rightIncludes = right.includes(bucket, rightNot, empty)
            val rightExcludes = right.excludes(bucket, rightNot, empty)
            // 🔴 No De Morgan arm here, and that is MEASURED, not assumed: `Predicate.maybeNot`
            // negates the RIGHT OPERAND only, and `NOT ( … )` around a group is rejected by the
            // grammar (`end of input expected`, on this branch and on `455433ae`). So no `Predicate`
            // is ever reached with a flipped polarity -- probed over the parseable shapes -- and an
            // arm dualising `op` would be unreachable for every possible input. Round 3 shipped
            // exactly such an arm and had to delete it; one is enough.
            val leftContributes = leftIncludes != empty || leftExcludes != empty
            val rightContributes = rightIncludes != empty || rightExcludes != empty
            // 🔴 A channel holds ONE list of values and ONE pattern, and the emission keeps the
            // PATTERN and discards the values (`ElasticAggregation`, both bridges), while a second
            // pattern is lost to `orElse`. So two contributors COLLIDE whenever a pattern meets
            // anything else in the same channel -- whatever the operator, and even where the
            // combination itself is a union. MEASURED on ES 8.18.3 over `a`, `b1`, `c`:
            //   `HAVING status = 'a' OR status LIKE 'b%'` -> `include:"b.*"` -> ['b1'], and the
            //   SQL means ['a','b1'].
            // ⚠️ This is the claim an earlier draft of §12.F got wrong: `= 'a' OR LIKE 'b%'` IS an
            // OR of two kept-value contributions -- the row the documentation blesses -- so
            // "the kept list is a union" is not sufficient on its own.
            def collides(a: BucketIncludesExcludes, b: BucketIncludesExcludes): Boolean =
              (a.regex.nonEmpty && b.regex.nonEmpty && a.regex != b.regex) ||
              (a.regex.nonEmpty && b.values.nonEmpty) ||
              (b.regex.nonEmpty && a.values.nonEmpty)
            val here =
              if (collides(leftIncludes, rightIncludes) || collides(leftExcludes, rightExcludes))
                Some(
                  (p: Criteria) ->
                  (s"HAVING cannot combine the conditions in ${p.sql} on one GROUP BY key: a key " +
                  "filter carries one list of values and one pattern, and a pattern replaces the " +
                  "list, so one side would be silently dropped. Use a single RLIKE that covers " +
                  "both, or split the query.")
                )
              else if (op == AND && leftIncludes != empty && rightIncludes != empty)
                Some((p: Criteria) -> unionOnlyReason(p))
              else if (
                op == OR && leftContributes && rightContributes &&
                (leftExcludes != empty || rightExcludes != empty)
              ) Some((p: Criteria) -> unionOnlyReason(p))
              else None
            here
              .orElse(conflict(left, bucket, not))
              .orElse(conflict(right, bucket, rightNot))
          case relation: ElasticRelation => conflict(relation.criteria, bucket, not)
          case _                         => None
        }
      // the leaves of the conjuncts that read `bucket` alone
      def ownLeaves(criteria: Criteria, bucket: Bucket): Seq[Expression] =
        levelConjuncts(criteria, bucket).toSeq.flatten.flatMap { case (c, _) => leavesUnder(c) }
      def keptEverywhere(criteria: Criteria, bucket: Bucket): Option[Expression] =
        ownLeaves(criteria, bucket).find(keyNullTestOf(_).exists(_._1.sameKeyAs(bucket)))
      // A condition TRUE on every group (a key IS NOT NULL) sends no list, so the lists can keep
      // only the groups the OTHER conditions name.
      def everyGroupReason(c: Criteria, leaf: Expression): String =
        s"HAVING cannot combine the conditions in ${c.sql} on one GROUP BY key: ${leaf.sql} holds " +
        "for every group, and the key filter can keep or remove only the groups the other " +
        "conditions name, so this combination would be executed as a different one. Anything " +
        s"ORed with ${leaf.sql} keeps every group, so that OR can be removed; otherwise split " +
        "the query."
      def rlikeReason(c: Criteria, leaf: Expression): String =
        s"HAVING cannot combine the conditions in ${c.sql} on one GROUP BY key: ${leaf.sql} is a " +
        "regular expression the key filter matches against the whole key, and whether that is " +
        "its reading in this combination is not decided. Write it as LIKE, or split the query."
      having.flatMap(_.criteria).flatMap { criteria =>
        buckets.view.flatMap { bucket =>
          keyFilterExactly(criteria, bucket, kindsKnown = kindsKnown) match {
            case Some(true) => None
            case Some(false) =>
              conflict(criteria, bucket, not = false)
                .map { case (_, reason) => reason }
                .orElse(keptEverywhere(criteria, bucket).map(everyGroupReason(criteria, _)))
                .orElse(Some(unionOnlyReason(criteria)))
            case None =>
              // No shape rule sees a leaf that sends no list: `k IS NOT NULL OR k RLIKE 'a.*'`
              // would be sent as the pattern alone. Undecided, such a combination is refused. One
              // that also reads another stage is left to rule (c), which refuses the OR.
              conflict(criteria, bucket, not = false)
                .map { case (_, reason) => reason }
                .orElse(keptEverywhere(criteria, bucket).map { leaf =>
                  ownLeaves(criteria, bucket)
                    .find(_.operator == RLIKE)
                    .map(rlikeReason(criteria, _))
                    .getOrElse(everyGroupReason(criteria, leaf))
                })
          }
        }.headOption
      }
    }

    /** Rule (b2)'s EXACT decision for one level: do the two lists both bridges send for `bucket` --
      * `Criteria.includes` / `excludes` of the whole HAVING, the very calls the emission makes --
      * keep exactly the groups SQL's reading of the condition keeps? `Some(true)` they do, for
      * every key; `Some(false)` some key is kept by one and not by the other; `None` the decision
      * is not taken here, and the shape rules of [[keyChannelConflict]] judge the tree.
      *
      * A top-level AND conjunct that reads only this level is applied by its two lists. A conjunct
      * on another level or on an aggregate is another stage of the request, ANDed with this one
      * (rule (c) refuses an OR across stages), so the decision is taken on the conjuncts that read
      * this level alone; it is `None` when a conjunct mixes this level with anything else.
      *
      * A bucket holds ONE key, and each condition on it compares the key with values (`=`, `<>`,
      * `IN`, each possibly negated) or with a LIKE pattern. So the truth of the condition depends
      * only on which named value the key is, if any, and on which patterns it matches. Both
      * readings are evaluated on one key of every such region:
      *   - each value a list holds, its pattern memberships computed by matching it;
      *   - every membership vector over the distinct patterns -- the conditions' and the lists' --
      *     for a key no condition names. SQL's reading is the tree, with each condition's sense
      *     taken from its own `includes` / `excludes`. Elasticsearch's reading is the lists' as
      *     both bridges send them: each list is its pattern when it holds one (the pattern replaces
      *     the values, and a second pattern is lost), else its values, and an empty kept list keeps
      *     every key; a key is kept when the kept list holds it and the removed list does not.
      *     MEASURED: `s = 'axb' AND s IN ('a','b') OR s LIKE 'a%'` is sent as `include:"a.*"` --
      *     the values are dropped -- and that is exactly SQL's answer, since the conjunction holds
      *     for no key; `s = 'a' OR s LIKE 'b%'` is sent the same way and drops `a`, so it stays
      *     refused.
      *
      * A key is a value as Elasticsearch reads it on the level (`Bucket.keyOf`): its text, except
      * on a numeric FIELD level, where `5` and `5.0` are one number.
      *
      * Decided so only on a level of a PROVEN kind ([[Bucket.isExactKeyKind]], read through
      * [[exactKeyKind]]: provisionally at parse, on the mapping's kinds at the final seams). On a
      * level of any other kind the decision is the one taken before, and only that one: equalities
      * of the bare key (`=`, `<>`, `IN`, each possibly negated) joined by AND and OR together, read
      * as texts, are accepted when their lists keep exactly SQL's groups; every other tree is
      * `None`, and the shape rules judge it.
      *
      * SOUND, NOT COMPLETE. A region no key falls in can only make it refuse. More than
      * [[SingleSearch.MaxDecidedKeyPatterns]] patterns, a MATCH, a relation, or an RLIKE (whether
      * it matches the whole key or part of it is not settled: see
      * [[SingleSearch.HavingRLikeIsFullMatch]]) is `None`.
      */
    private[query] def keyFilterExactly(
      criteria: Criteria,
      bucket: Bucket,
      rlikeFullMatch: Boolean = SingleSearch.HavingRLikeIsFullMatch,
      kindsKnown: Boolean = false
    ): Option[Boolean] = {
      val exact = exactKeyKind(bucket, kindsKnown)
      val decidedNullTest = keyNullTestDecided(bucket, kindsKnown)
      val empty = BucketIncludesExcludes()
      def kept(c: Criteria): BucketIncludesExcludes = c.includes(bucket, not = false, empty)
      def removed(c: Criteria): BucketIncludesExcludes = c.excludes(bucket, not = false, empty)
      // `own`: the conjuncts that read this level alone, each with its NOT
      def decide(own: Seq[(Criteria, Boolean)]): Option[Boolean] = {
        val ownLeaves = own.flatMap { case (c, _) => leavesUnder(c) }
        val (keptList, removedList) = (kept(criteria), removed(criteria))
        val patterns = (ownLeaves.flatMap(e => kept(e).regex.toSeq ++ removed(e).regex.toSeq) ++
          keptList.regex.toSeq ++ removedList.regex.toSeq).distinct
        val compiled = patterns.map(SingleSearch.keyPatternAsJava)
        // a numeric field level compares numbers, not texts (`Bucket.keyOf`): no pattern there;
        // nor on a level of another kind
        if (
          patterns.size > SingleSearch.MaxDecidedKeyPatterns || compiled.exists(_.isEmpty) ||
          ((bucket.comparesNumbers || !exact) && patterns.nonEmpty)
        ) None
        else {
          val bit = patterns.zipWithIndex.toMap
          // each value as the key Elasticsearch reads it on this level
          def keys(values: Set[String]): Set[String] = values.map(bucket.keyOf)
          // a key: the value a list names (`None`: one no condition names), and the patterns it
          // matches, one bit each
          type Key = (Option[String], Int)
          def matches(key: Key, pattern: String): Boolean = ((key._2 >> bit(pattern)) & 1) == 1
          // `negated`: whether an odd number of NOTs applies to the leaf
          def leafTruth(e: Expression, negated: Boolean): Option[Key => Boolean] =
            keyNullTestOf(e) match {
              // TRUE on every bucket, as an IS NOT NULL; an IS NULL under a NOT is FALSE, and its
              // NOT makes it TRUE. One that keeps the NULL group is not decided.
              case Some((level, notNull)) if level.sameKeyAs(bucket) =>
                if (decidedNullTest && nullGroupOf(level) == NullGroup.Drop && notNull != negated)
                  Some(_ => notNull)
                else None
              case _ => comparisonTruth(e)
            }
          def comparisonTruth(e: Expression): Option[Key => Boolean] = {
            val decided = e.operator match {
              case EQ | NE | DIFF | IN | LIKE => true
              case RLIKE                      => rlikeFullMatch
              case _                          => false
            }
            if (!decided) None
            else
              (kept(e), removed(e)) match {
                case (BucketIncludesExcludes(values, None), `empty`) if values.nonEmpty =>
                  val named = keys(values)
                  Some(key => key._1.exists(named))
                case (`empty`, BucketIncludesExcludes(values, None)) if values.nonEmpty =>
                  val named = keys(values)
                  Some(key => !key._1.exists(named))
                case (BucketIncludesExcludes(values, Some(pattern)), `empty`) if values.isEmpty =>
                  Some(key => matches(key, pattern))
                case (`empty`, BucketIncludesExcludes(values, Some(pattern))) if values.isEmpty =>
                  Some(key => !matches(key, pattern))
                case _ => None
              }
          }
          def truth(c: Criteria, negated: Boolean): Option[Key => Boolean] = c match {
            case p @ Predicate(left, op, right, _, _) =>
              // the predicate's NOT, on its RIGHT operand, as the lists themselves read it
              val negatedRight = p.includePolarityOfRight(not = false)
              for {
                l <- truth(left, negated)
                r <- truth(right, negated != negatedRight)
              } yield { (key: Key) =>
                val rightHolds = r(key) != negatedRight
                if (op == AND) l(key) && rightHolds else l(key) || rightHolds
              }
            case e: Expression => leafTruth(e, negated)
            case _             => None
          }
          val holds = own.map { case (c, negated) =>
            truth(c, negated).map(t => (key: Key) => t(key) != negated)
          }
          if (holds.exists(_.isEmpty)) None
          else {
            val conditions = holds.flatten
            val regexes = compiled.flatten.zipWithIndex
            val (keptKeys, removedKeys) = (keys(keptList.values), keys(removedList.values))
            val named: Seq[Key] =
              keys(
                (ownLeaves.flatMap(e => kept(e).values ++ removed(e).values) ++ keptList.values ++
                removedList.values).toSet
              ).toSeq.map { value =>
                Some(value) -> regexes.foldLeft(0) { case (bits, (regex, i)) =>
                  if (regex.matcher(value).matches()) bits | (1 << i) else bits
                }
              }
            val unnamed: Seq[Key] = (0 until (1 << patterns.size)).map(bits => (None, bits))
            def keptByElasticsearch(key: Key): Boolean = {
              val in = keptList.regex
                .filter(_.nonEmpty)
                .map(matches(key, _))
                .getOrElse(keptList.values.isEmpty || key._1.exists(keptKeys))
              val out = removedList.regex
                .filter(_.nonEmpty)
                .map(matches(key, _))
                .getOrElse(key._1.exists(removedKeys))
              in && !out
            }
            Some(
              (named ++ unnamed).forall(key =>
                conditions.forall(_(key)) == keptByElasticsearch(key)
              )
            )
          }
        }
      }
      val decision =
        levelConjuncts(criteria, bucket).flatMap(own =>
          if (own.isEmpty) Some(true) else decide(own)
        )
      // with no value or pattern sent to the level, only its key's NULL tests read it
      if (exact || !filtersKey(bucket)) decision
      else {
        // the decision taken on a level of another kind: equalities of the bare key, joined by AND
        // and OR together, every one of them on this level
        def equality(c: Criteria): Boolean = c match {
          case Predicate(left, _, right, _, _) => equality(left) && equality(right)
          case e: Expression =>
            e.identifier.functions.isEmpty && ((kept(e), removed(e)) match {
              case (BucketIncludesExcludes(values, None), `empty`) => values.nonEmpty
              case (`empty`, BucketIncludesExcludes(values, None)) => values.nonEmpty
              case _                                               => false
            })
          case _ => false
        }
        def joins(c: Criteria): List[Boolean] = c match {
          case Predicate(left, op, right, _, _) => (op == AND) :: joins(left) ::: joins(right)
          case _                                => Nil
        }
        val ops = joins(criteria)
        if (ops.contains(true) && ops.contains(false) && equality(criteria))
          decision.filter(identity)
        else None
      }
    }

    /** The top-level AND conjuncts of `criteria` that read `bucket` alone, each with the NOT its
      * predicate puts on it -- the scope of [[keyFilterExactly]]. A conjunct that reads no key of
      * this level is another stage of the request and is left out; `None` when a conjunct reads
      * this level AND something else (an OR across stages, which rule (c) refuses).
      *
      * A conjunct reads the level when one of its leaves feeds the level's lists, or tests the
      * NULL-ness of its key ([[keyNullTestOf]]), which sends no list.
      */
    private[query] def levelConjuncts(
      criteria: Criteria,
      bucket: Bucket
    ): Option[Seq[(Criteria, Boolean)]] = {
      val empty = BucketIncludesExcludes()
      def readsLevel(e: Expression): Boolean =
        e.includes(bucket, not = false, empty) != empty ||
        e.excludes(bucket, not = false, empty) != empty ||
        keyNullTestOf(e).exists(_._1.sameKeyAs(bucket))
      def conjuncts(c: Criteria, negated: Boolean): Seq[(Criteria, Boolean)] = c match {
        case p @ Predicate(left, AND, right, _, _) if !negated =>
          conjuncts(left, negated = false) ++
            conjuncts(right, negated = p.includePolarityOfRight(not = false))
        case other => Seq(other -> negated)
      }
      val reading = conjuncts(criteria, negated = false).map { case (c, negated) =>
        val leaves = leavesUnder(c)
        val count = leaves.count(readsLevel)
        (
          c -> negated,
          if (count == 0) Some(false) else if (count == leaves.size) Some(true) else None
        )
      }
      if (reading.exists(_._2.isEmpty)) None
      else Some(reading.collect { case (conjunct, Some(true)) => conjunct })
    }

    /** Does this key predicate read a NESTED bucket? Asked of the bucket the leaf RESOLVES to. */
    private[query] def readsNestedKey(e: Expression): Boolean =
      e.nested || namedLeavesOf(e).exists(l => keyBucketOf(l).exists(_.nestedElement.isDefined))

    /** Every leaf `Expression` of the FLAT part of the HAVING tree, in statement order.
      *
      * 🔴 A predicate scoped to a NESTED relation is deliberately NOT here, the same boundary the
      * whole-table block below draws: it has its OWN mechanism (`requestToNestedFilterAggregation`
      * turns it into a `filter` aggregation scoped to the inner-hits path). MEASURED: without this
      * exclusion the repo's own "complex query" fixture is refused. HAVING has FIVE mechanisms --
      * the `bucket_selector`, the `terms` include/exclude, this nested filter, the extensions'
      * materialized-view transform (see `Having.script`), and the scripted `terms` source that the
      * round-3 ruling specifies and that is not built yet.
      *
      * A `lazy val`: three validation rules and the key logic all walk it (review LOW-9).
      */
    private[query] lazy val havingLeaves: Seq[Expression] = {
      def leaves(c: Criteria): Seq[Expression] = c match {
        case Predicate(l, _, r, _, _) => leaves(l) ++ leaves(r)
        case _: ElasticRelation       => Nil
        // Story IDENT-4 -- a MATCH is a leaf too: `Criteria.includes` descends it (its `criteria`
        // is the OR of one `MatchCriteria` per column), so every rule must see what the key filter
        // applies.
        case m: MultiMatchCriteria => leaves(m.criteria)
        case e: Expression         => Seq(e).filterNot(_.nested)
        case _                     => Nil
      }
      having.flatMap(_.criteria).toSeq.flatMap(leaves)
    }

    /** Every leaf `Expression` under `c`, the ones scoped to a relation INCLUDED -- which is what
      * sets it apart from [[havingLeaves]]. Rule (c) of `validate()` and
      * [[fractionalIntegerKeyComparison]] read it: a leaf inside a nested relation needs a stage,
      * and compares with a value, just as a flat one does.
      */
    private[query] def leavesUnder(c: Criteria): Seq[Expression] = c match {
      case Predicate(l, _, r, _, _)  => leavesUnder(l) ++ leavesUnder(r)
      case relation: ElasticRelation => leavesUnder(relation.criteria)
      case m: MultiMatchCriteria     => leavesUnder(m.criteria)
      case e: Expression             => Seq(e)
      case _                         => Nil
    }

    /** The first HAVING key filter comparing an INTEGER grouping key with a number that has a
      * fractional part, as the reason it is refused -- or `None`.
      *
      * Every Elasticsearch major reads a `terms` include / exclude value on an integer field with
      * `DocValueFormat.RAW.parseLong`: `Long.parseLong`, and for anything else
      * `Math.round(Math.floor(Double.parseDouble(value)))` (the same in the 6.8.23 and 8.18.3
      * sources). So `HAVING n = 1.5` keeps the group 1 and `HAVING n <> 1.5` removes it, HTTP 200
      * -- a comparison no integer satisfies, answered with the floored value instead.
      *
      * The values judged are the ones the key filter SENDS -- the real `includes` / `excludes`,
      * never a copy of their rules -- and each is read the way Elasticsearch reads it, whatever the
      * literal's class: `n = 2.0` is exact and passes; `n = 1.5`, `n = PI` and a string that spells
      * a fraction (`'1.5'`, `'NaN'`, `'Infinity'`: no integer equals them) are refused. A string
      * that is not a number at all is left to Elasticsearch, which fails on it as it always has.
      *
      * The key's type is read from the BUCKET the leaf resolves to ([[keyBucketOf]], the derivation
      * [[havingScopeOf]] uses), never from the leaf: a leaf spelled as the SELECT alias (`SELECT n
      * AS k ... GROUP BY k HAVING k = 1.5`) carries no column, while the bucket is bound to the
      * aliased column. It needs the MAPPING -- every column is `Any` at parse time -- so it is
      * asked by [[validateResolved]] only, and a statement resolved without one is not covered.
      */
    private[query] def fractionalIntegerKeyComparison: Option[String] =
      if (groupBy.isEmpty) None
      else {
        val empty = BucketIncludesExcludes()
        having
          .flatMap(_.criteria)
          .toSeq
          .flatMap(leavesUnder)
          .view
          .flatMap { e =>
            // The bucket's type first: a keyword key -- the commonest -- is answered by one lookup,
            // and no value is parsed.
            keyBucketOf(e.identifier)
              .filter(b =>
                e.identifier.functions.isEmpty && b.identifier.functions.isEmpty &&
                NumericReducer.wholeNumber(b.identifier.out)
              )
              .flatMap { b =>
                (e.includes(b, not = false, empty)
                  .values ++ e.excludes(b, not = false, empty).values)
                  .flatMap(v => SingleSearch.fractionalReading(v).map(v -> _))
                  .headOption
              }
              .map { case (value, d) =>
                s"HAVING cannot compare the integer GROUP BY key ${e.identifier.sql} with $value: no " +
                  "integer is equal to it, and Elasticsearch would compare the key with " +
                  s"${math.round(math.floor(d))} instead. Compare it with a whole number."
              }
          }
          .headOption
      }

    /** The first HAVING key filter comparing a `float` (REAL) grouping key with a number a float
      * does not hold exactly, as the reason it is refused -- or `None`.
      *
      * Elasticsearch prints a `float` key as the float WIDENED to a double (`0.10000000149011612`)
      * and reads an include / exclude value with `Double.parseDouble`, so `HAVING r = 0.1` keeps no
      * group and `r <> 0.1` removes none, HTTP 200, where DuckDB 1.5.5 casts `0.1` to the key's
      * FLOAT and keeps the group 0.1 (measured). A value a float holds exactly (`0.5`, `0.25`, `3`)
      * is compared exactly, and passes. The values judged are the ones the key filter SENDS, read
      * as Elasticsearch reads them; a value that spells no number is left to Elasticsearch. Asked
      * of a bare FIELD key, once the mapping types it: a computed REAL key is judged by the
      * nameless-key gate.
      *
      * A `half_float` key is not judged here: the mapping gives such a column no SQL type, so it
      * cannot be told from a `scaled_float` key, whose filter compares exactly.
      */
    private[query] def inexactFloatKeyComparison: Option[String] =
      if (groupBy.isEmpty) None
      else {
        val empty = BucketIncludesExcludes()
        havingLeaves.view.flatMap { e =>
          keyBucketOf(e.identifier)
            .filter(b =>
              e.identifier.functions.isEmpty && b.identifier.functions.isEmpty &&
              b.identifier.out.isInstanceOf[SQLReal]
            )
            .flatMap { b =>
              (e.includes(b, not = false, empty).values ++ e.excludes(b, not = false, empty).values)
                .flatMap(v =>
                  Try(java.lang.Double.parseDouble(v.trim)).toOption
                    .filter(d => d.toFloat.toDouble != d)
                    .map(d => v -> d.toFloat.toDouble)
                )
                .headOption
            }
            .map { case (value, widened) =>
              s"HAVING cannot compare the float GROUP BY key ${e.identifier.sql} with $value: " +
                "Elasticsearch compares the key as the double its float widens to " +
                s"($widened for the float nearest $value), so the condition would not compare " +
                "the value SQL compares. Filter the rows in WHERE, where Elasticsearch reads the " +
                "value as a float, or compare the key with a value a float holds exactly."
            }
        }.headOption
      }

    /** This statement with every HAVING key filter that compares an INTEGER grouping key with a
      * number that has a fractional part answered as SQL answers it: no integer is equal to such a
      * number, as DuckDB 1.5.5 and v0.23.0 answer. `k = 1.5` and `k IN (1.5, 2.5)` are FALSE for
      * every group, `k <> 1.5` and `k NOT IN (1.5)` TRUE; a list holding whole numbers too keeps
      * them alone. Each constant is folded into the tree around it, so a HAVING that is FALSE keeps
      * no group -- the statement filters no document in (`MatchNoneCriteria` in its WHERE) -- and
      * one that is TRUE keeps every group.
      *
      * Elasticsearch reads such a value on an integer field as its floor
      * ([[fractionalIntegerKeyComparison]]), so sent as it is it answered the group 1 for `k =
      * 1.5`. Comparisons the terms filter cannot express (`k < 1.5`) are refused as they were; a
      * leaf in a relation, or one the fold cannot place, keeps the refusal. It needs the MAPPING,
      * read once the schema is attached ([[update]]): without one every column is `Any`, and
      * nothing folds. Idempotent: a folded statement holds no such leaf.
      */
    private[query] def withFractionalIntegerKeysFolded: SingleSearch =
      if (groupBy.isEmpty) this
      else
        having.flatMap(_.criteria) match {
          case Some(criteria) =>
            foldFractionalIntegerKeys(criteria) match {
              case Right(same) if same eq criteria => this
              case Right(folded)                   => withNullGroupsKept(Some(folded))
              case Left(true)                      => withNullGroupsKept(None)
              case Left(false) =>
                val none: Criteria = MatchNoneCriteria()
                this.copy(
                  having = None,
                  where = Some(
                    Where(Some(where.flatMap(_.criteria).fold(none)(Predicate(_, AND, none))))
                  )
                )
            }
          case None => this
        }

    /** TF-2c (D6) -- this statement with its HAVING replaced by the `folded` one, each level whose
      * NULL group a folded-away key leaf dropped still dropping it. `k <> 1.5` folds to TRUE for a
      * group of a value, but on the NULL group it is UNKNOWN, so SQL drops that group (DuckDB
      * 1.5.5); with the leaf gone [[nullGroups]] read the level as kept and answered it (MEASURED
      * on Elasticsearch 8.18.3: `GROUP BY k HAVING k <> 1.5` answered a NULL row). Each such level
      * keeps `<key> IS NOT NULL`, which [[keepsEveryGroup]] answers TRUE without a filter, so the
      * request is the one sent without the NULL group.
      */
    private[this] def withNullGroupsKept(folded: Option[Criteria]): SingleSearch = {
      val candidate =
        if (folded.isEmpty) this.copy(having = None)
        else this.copy(having = having.map(_.copy(criteria = folded)))
      val kept: Seq[Criteria] = buckets
        .filter(level =>
          nullGroupOf(level) == NullGroup.Drop && candidate.nullGroupOf(level) == NullGroup.Keep
        )
        .flatMap(level =>
          havingLeaves
            .find(e => keyBucketOf(e.identifier).exists(_.sameKeyAs(level)))
            .map(e => IsNotNullExpr(e.identifier): Criteria)
        )
        .distinct
      if (kept.isEmpty) candidate
      else {
        val criteria = (folded.toSeq ++ kept).reduceLeft((l, r) => Predicate(l, AND, r): Criteria)
        candidate.copy(having = Some(Having(Some(criteria))))
      }
    }

    /** [[withFractionalIntegerKeysFolded]]'s fold of one criteria tree: a constant, or the tree. */
    private[query] def foldFractionalIntegerKeys(c: Criteria): Either[Boolean, Criteria] =
      c match {
        case p @ Predicate(left, op, right, not, _) =>
          val l = foldFractionalIntegerKeys(left)
          // the predicate's NOT binds its RIGHT operand
          val r = foldFractionalIntegerKeys(right) match {
            case Left(b) if not.isDefined => Left(!b)
            case other                    => other
          }
          (op, l, r) match {
            case (AND, Left(false), _) | (AND, _, Left(false)) => Left(false)
            case (OR, Left(true), _) | (OR, _, Left(true))     => Left(true)
            case (_, Left(_), Left(b))                         => Left(b)
            case (_, Left(_), Right(rc)) =>
              if (not.isEmpty) Right(rc) else rc.negated.map(Right(_)).getOrElse(Right(p))
            case (_, Right(lc), Left(_)) => Right(lc)
            case (_, Right(lc), Right(rc)) =>
              if ((lc eq left) && (rc eq right)) Right(p)
              else Right(p.copy(leftCriteria = lc, rightCriteria = rc))
          }
        case e: Expression => fractionalIntegerKeyLeaf(e).getOrElse(Right(e))
        case other         => Right(other)
      }

    /** A HAVING leaf comparing a bare INTEGER grouping key with numbers that have a fractional
      * part, as SQL answers it: FALSE where it keeps them (`=`, `IN`), TRUE where it removes them
      * (`<>`, `NOT IN`), or the IN list of its whole numbers alone. `None` for any other leaf, and
      * for one the fold does not rebuild (it keeps the refusal). The values are the ones the key
      * filter SENDS, read as [[fractionalIntegerKeyComparison]] reads them.
      */
    private[query] def fractionalIntegerKeyLeaf(e: Expression): Option[Either[Boolean, Criteria]] =
      keyBucketOf(e.identifier)
        .filter(b =>
          !e.nested && e.identifier.functions.isEmpty && b.identifier.functions.isEmpty &&
          NumericReducer.wholeNumber(b.identifier.out)
        )
        .flatMap { b =>
          val empty = BucketIncludesExcludes()
          val kept = e.includes(b, not = false, empty).values
          val removed = e.excludes(b, not = false, empty).values
          def fractional(v: Any): Boolean =
            SingleSearch.fractionalReading(String.valueOf(v)).isDefined
          // an element is judged by what its key filter SENDS (`Bucket.keyFilterTexts`): a quoted
          // `'1.5'` beside the integer key is sent as the 2 it rounds to (R-54) and is kept
          def sendsFractional(v: Any): Boolean = b.keyFilterTexts(v).exists(fractional)
          val values = kept ++ removed
          if (!values.exists(fractional)) None
          else if (values.forall(fractional)) Some(Left(removed.nonEmpty))
          else
            e match {
              case in: InExpr[_, _] =>
                val whole: Option[Criteria] = in.values match {
                  case DoubleValues(vs) =>
                    Some(
                      InExpr(
                        in.identifier,
                        DoubleValues(vs.filterNot(v => sendsFractional(v.value))),
                        in.maybeNot
                      )
                    )
                  case FloatValues(vs) =>
                    Some(
                      InExpr(
                        in.identifier,
                        FloatValues(vs.filterNot(v => sendsFractional(v.value))),
                        in.maybeNot
                      )
                    )
                  case StringValues(vs) =>
                    Some(
                      InExpr(
                        in.identifier,
                        StringValues(vs.filterNot(v => sendsFractional(v.value))),
                        in.maybeNot
                      )
                    )
                  case _ => None
                }
                whole.map(Right(_))
              case _ => None
            }
        }

    lazy val excludes: Seq[String] = select.except.map(_.fields.map(_.sourceField)).getOrElse(Nil)

    lazy val sources: Seq[String] = from.tables.map(_.name)

    lazy val bucketTree: BucketTree = BucketTree.fromBuckets(
      Seq(groupBy.map(_.buckets).getOrElse(Seq.empty)) ++ (
        if (ranksGroups) Nil else windowFunctions.map(_.buckets)
      )
    )

    lazy val buckets: Seq[Bucket] = bucketTree.allBuckets.flatten

    /** The names of the levels this statement sends as a numeric `terms` of DOUBLE values: the
      * `value_type` each level's key is sent with beside the include / exclude its HAVING writes
      * (`Bucket.scriptedKeyValueTypeBeside`), as both bridges decide it for a level at the root.
      *
      * Read by the client's response parser (`TextColumns.of`): JSON has no number for a non-finite
      * double, so such a level's `Infinity` / `-Infinity` / `NaN` key comes back as that text.
      */
    lazy val doubleKeyLevels: Set[String] = {
      val criteria = having.flatMap(_.criteria)
      buckets
        .filter { bucket =>
          val (include, exclude) = criteria match {
            case Some(c) =>
              (
                c.includes(bucket, not = false, BucketIncludesExcludes()),
                c.excludes(bucket, not = false, BucketIncludesExcludes())
              )
            case None => (BucketIncludesExcludes(), BucketIncludesExcludes())
          }
          bucket.scriptedKeyValueTypeBeside(include, exclude).contains("double")
        }
        .map(_.name)
        .toSet
    }

    /** The fields the key of the GROUP BY level `bucket` reads that the mapping this statement was
      * resolved against does not map: each column of its key ([[Bucket.keyColumns]]) the attached
      * schema has no column for. None without a schema, where nothing is known.
      *
      * Both bridges guard these in the level's key script (`PainlessContext.readingUnmapped`): a
      * script reading `doc['sd']` of a field no mapping holds fails on every shard ("No field found
      * for [sd] in mapping", MEASURED on Elasticsearch 8.18.3 and 6.8.23), where DuckDB reads the
      * column NULL in every row.
      */
    def unmappedKeyFields(bucket: Bucket): Set[String] =
      if (schema.isEmpty && schemas.isEmpty) Set.empty
      else
        bucket.keyColumns.collect {
          case column: GenericIdentifier if column.col.isEmpty && column.path.nonEmpty =>
            column.path
        }.toSet

    /** Story 22.1 AD-4 — an OUTER reference into a derived table must name a column the derived
      * table PROJECTS (its `outputNames`: the SELECT alias when there is one, else the bare column,
      * so `SELECT amount AS total` exposes `total`, NOT `amount`).
      *
      * Checked HERE, not in `Identifier.update`: `update` runs inside `Parser.single`'s combinator
      * action and cannot report. That is the house pattern — record in `update`, format in
      * `validate` — and this arm needs no recording, because everything it reads survives on the
      * AST.
      *
      * Scope rules, deliberately narrow (epic 22: never guess a field):
      *   - a QUALIFIED reference (`d.x`) is checked against the derived table `d` names —
      *     `Identifier.table` is the alias-map key and for a derived table that key IS the alias;
      *   - an UN-QUALIFIED reference is checked ONLY when the FROM has exactly ONE source and it is
      *     a derived table (Tableau's `SELECT COL FROM (SELECT 1 AS COL) AS SUBQUERY`). With
      *     several sources a bare name is ambiguous today for plain tables too, and resolving it is
      *     story 22.3's scope model, not this story's;
      *   - an outer SELECT alias (`SELECT COL AS c … ORDER BY c`) is not a derived-table reference
      *     where a clause may name one (WHERE, GROUP BY, HAVING, ORDER BY, ON, another SELECT item)
      *     — in the item that defines it, the name is checked as a column;
      *   - a dotted name whose head is no source (`item.product`) is checked against a LONE derived
      *     source's projection, and refused with the names it does project -- unless its head is a
      *     correlation name of an ENCLOSING statement (`c.id` in `WHERE EXISTS (SELECT 1 FROM (…) d
      *     WHERE d.a = c.id)`): that is a correlated reference, or a LATERAL one `lateralCheck`
      *     refuses by name, never a column of this statement's derived table;
      *   - an ordinal or literal (empty `name`), `*` and `COUNT(*)` are never derived-table
      *     references;
      *   - a derived table whose projection is OPAQUE (`outputNames == None`, i.e. a bare `SELECT
      *     *`) accepts EVERY reference: rejecting one would mean inventing the schema, and DuckDB's
      *     binder rejects a wrong one loudly once story 22.4 executes it.
      *
      * A dotted remainder (`d.items.name`) is struct/nested access INTO a projected column, so the
      * HEAD segment is what is compared, never the whole path.
      */
    private def derivedScopeCheck(enclosing: Seq[SingleSearch]): Either[String, Unit] = {
      val scopes = from.derivedTables
      if (scopes.isEmpty) Right(())
      else {
        // Story 22.3 (AD-1) — resolution goes through the ONE resolver, so this check and the
        // planner's cannot drift. It also retires the stale-`Identifier.table` fallback story 22.5
        // would otherwise have had to add: `SubqueryScope.resolve` reads `tableAlias` FIRST and
        // falls back to `table`, absorbing the re-`update()` staleness where every other consumer
        // already keys on the alias.
        val here = Seq(SubqueryScope.scopeOf(this))
        // The outer SELECT aliases, item by item. `fieldsWithComputedAliases` also holds the
        // synthetic `__cN` names — harmless here, since no real column is spelled that way.
        val itemAliases: Seq[Option[String]] =
          select.fieldsWithComputedAliases.map(_.fieldAlias.map(_.alias))
        val outerAliases: Set[String] = itemAliases.flatten.toSet
        // An OUTER SELECT alias (`SELECT COL AS c … ORDER BY c`) is not a derived-table reference;
        // it names a projection of THIS statement — in WHERE (the relational engine resolves a
        // SELECT alias there: `SELECT id * 10 AS x FROM (…) d WHERE x = 20` answers), GROUP BY,
        // HAVING, ORDER BY, a JOIN's ON, and a SELECT item naming ANOTHER item's alias. Never in the
        // item that defines it: there the name is a COLUMN, and exempting it let `SELECT
        // UPPER(product) AS product …` through over a derived table that projects no `product`.
        def aliasesNameableAt(site: ReferenceSite): Set[String] = site match {
          case ReferenceSite.SelectItem(i) =>
            itemAliases.zipWithIndex.collect { case (Some(a), j) if j != i => a }.toSet
          case _ => outerAliases
        }
        // A DOTTED name whose head is no source of this FROM (`item.product`: the body's own UNNEST
        // alias, invisible out here) resolves to nothing. Over a LONE derived source it can only be
        // a path into one of that source's columns, so it is checked against its projection — by
        // the head, as a qualified path is, or whole (a projected name may itself hold a dot). With
        // several sources it stays unchecked: which one it reads is not known without a mapping.
        //
        // 🔴 ...unless the head names a source of an ENCLOSING statement. In `WHERE EXISTS (SELECT 1
        // FROM (SELECT a FROM x) d WHERE d.a = c.id)` the body cannot resolve `c`, and without its
        // enclosing statements it refused the valid correlated `c.id` as a column `d` does not
        // project, preempting the relational engine's own reason. The test is the one the router
        // makes (`SubqueryScope.readsEnclosingScope`), with the names every enclosing statement
        // declares minus this one's own, which shadow them: what it calls correlated routes as
        // correlated, and a derived body naming an outer alias is still refused, by
        // `lateralCheck`, as LATERAL. Computed only when an unresolved dotted name needs it.
        lazy val enclosingOnly: Set[String] =
          enclosing.flatMap(SubqueryScope.correlationNames).toSet --
          SubqueryScope.correlationNames(this)
        val lone: Option[DerivedTable] =
          here.head.sources.filterNot(_.isInstanceOf[SubqueryScope.UnnestSource]) match {
            case Seq(src: SubqueryScope.DerivedSource) => scopes.get(src.alias)
            case _                                     => None
          }
        // A SELECT item also reads what `funIdentifiers` does not reach — a CASE's WHEN conditions,
        // DISTANCE's operands (`UnnestScope.readsOf`, THE walk of what an expression reads) — and a
        // window's PARTITION BY / ORDER BY keys. Added HERE rather than to `referencedIdentifiers`,
        // whose other readers (the correlation walk, core's subquery seam, the relational planner)
        // were not asked to change.
        val selectReads: Seq[(ReferenceSite, Identifier)] =
          select.fields.zipWithIndex.flatMap { case (f, i) =>
            (UnnestScope.readsOf(f.identifier) ++ f.identifier.windows.toSeq.flatMap { w =>
              w.partitionBy ++ w.orderBy.toSeq.flatMap(_.sorts.map(_.field))
            }).map(ReferenceSite.SelectItem(i) -> _)
          }
        (referencedIdentifiersBySite.iterator ++ selectReads.iterator)
          .filter { case (_, id) => id.name.nonEmpty && id.name != "*" }
          .filterNot { case (site, id) =>
            id.tableAlias.isEmpty && id.table.isEmpty && !id.name.contains(".") &&
              aliasesNameableAt(site).contains(id.name)
          }
          .flatMap { case (_, id) =>
            // 🔴 The column comes FROM the resolution, never re-derived from `id.name`: `resolve`
            // has already stripped whatever qualifier it matched, and splitting the name again
            // here would compare the QUALIFIER (`D` of `D.total`, which `resolve` matches
            // case-insensitively) against the projection and refuse a statement it just resolved.
            // One derivation, two readers — the story 21.3 lesson.
            val scope: Option[(DerivedTable, Seq[String])] = SubqueryScope.resolve(id, here) match {
              case SubqueryScope.Resolved(0, src: SubqueryScope.DerivedSource, column) =>
                scopes.get(src.alias).map(_ -> Seq(column.split("\\.", 2)(0)))
              case SubqueryScope.Unresolved
                  if id.tableAlias.isEmpty && id.table.isEmpty && id.name.contains(".") &&
                    !SubqueryScope.readsEnclosingScope(id, enclosingOnly) =>
                lone.map(_ -> Seq(id.name.split("\\.", 2)(0), id.name))
              case _ => None // Ambiguous / an enclosing scope: never guessed at
            }
            scope.flatMap { case (d, candidates) =>
              // Case-INSENSITIVE, the same match `SubqueryScope.resolve` makes when it decides
              // WHICH source projects the name: an SQL identifier is case-insensitive, and the two
              // halves disagreeing is exactly what made `SELECT Total … AS total` fail.
              d.outputNames
                .filterNot(names => candidates.exists(c => SubqueryScope.projects(Some(names), c)))
                .map(names => (id, d, names))
            }
          }
          .toSeq
          .headOption match {
          case Some((id, d, names)) =>
            Left(
              s"Column '${id.name}' is not projected by derived table '${d.name}' " +
              s"(it projects: ${names.mkString(", ")})"
            )
          case None => Right(())
        }
      }
    }

    /** Story 22.1 (amendment from story 22.3's review) — a derived body that reads an ENCLOSING
      * correlation name is SQL:1999 `LATERAL`, which this dialect does not support. Without this
      * arm the shape parses `Right` and story 22.4 would execute the body as written: the outer
      * qualifier reaches Elasticsearch as an object path and the statement answers ZERO rows with
      * HTTP 200. The detector is `SubqueryScope`, shared with stories 22.2 / 22.3.
      */
    private lazy val lateralCheck: Either[String, Unit] =
      // Story 22.3 — `hasWhereSubqueries` joins the guard because the walk now descends into
      // WHERE-subquery bodies: a statement whose OWN FROM carries no derived table can still hold
      // one inside a subquery body, and that shape is LATERAL just the same.
      if (!from.hasDerivedTables && !hasWhereSubqueries) Right(())
      else
        SubqueryScope.lateralOffenders(this).headOption match {
          // The offender is carried WITH the derived table whose body names it, so the message can
          // never name the wrong alias (or, worse, an empty one) for a reference two levels in.
          case Some((alias, id)) => Left(SubqueryScope.lateralMessage(id, alias))
          case None              => Right(())
        }

    /** Story 22.5 — a bare single-part FROM/JOIN reference that names one of THIS statement's CTEs
      * but is not a marked derived table can only come from a PROGRAMMATIC construction that
      * bypassed [[CteSubstitution]] (the grammar always substitutes). It would execute against an
      * INDEX of the CTE's name — silently. Reject it by name.
      *
      * It walks the SAME surface the substitution walks — FROM/JOIN, literal derived bodies, and
      * every statement embedded in a WHERE / HAVING / ON criteria — because it IS
      * `CteSubstitution.referencedNames`, so the check and the rewrite cannot disagree about where
      * a reference may hide. (`referencedNames` already skips marked derived tables and qualified
      * references, so a substituted statement reports NO name: that is the invariant checked here.)
      */
    private lazy val unsubstitutedCteReference: Either[String, Unit] = {
      val names = ctes.map(_.name.value).toSet
      if (names.isEmpty) Right(())
      else
        CteSubstitution.referencedNames(this).find(names.contains) match {
          case Some(n) =>
            Left(
              s"CTE '$n' is referenced but was not substituted: build the statement through " +
              "Parser or CteSubstitution"
            )
          case None => Right(())
        }
    }

    /** The rules that can only be checked once a SCHEMA has been attached (issue #384).
      *
      * 🔴 Deliberately NOT part of [[validate]]. `Parser.apply` validates the statement it just
      * parsed, where every column's type is `Any`; the types these rules read exist only after
      * `update(Some(schema))`. Core calls this at the ONE seam that produces a resolved statement
      * (`SearchApi.resolveWithSchema`), which is the same seam #306 uses to attach the schema in
      * the first place.
      *
      * ⚠️ It is NOT a second `validate()`: `validate()` checks syntax and structure only, and this
      * method asks the TYPE rules ([[typeErrors]]). Each of them reads the type an operand RENDERS
      * (`renderedTypeOf`: the chain's, or an aggregate's own output type), never a column's
      * declared type alone -- `CAST(ts AS TIME) = CAST('07:00:00' AS TIME)` compares a TIME with a
      * TIME -- and each one names the shape it refuses.
      */
    def validateResolved(): Either[String, Unit] =
      // 🔴 Issue #389 / F4 -- the representability gate runs AGAIN here, on the RESOLVED statement.
      // `validate()` runs schema-less inside `Parser.apply`, and `update(Some(schema))` CAN change
      // what a HAVING renders (measured divergence on three shapes, e.g.
      // `COALESCE(MAX(d), CURRENT_DATE) > CURRENT_DATE` gains `.atStartOfDay(ZoneId.of('Z'))`).
      // No shape was found that trips a disqualifier only after resolution, so this is latent
      // rather than demonstrated -- and it is closed the cheap way: re-asking the question at the
      // ONE seam that produces a resolved statement turns any such divergence into the same 400
      // every other refusal takes. The alternative (letting `MetricSelectorScript.metricSelector`'s
      // `IllegalStateException` escape into the bridge) would surface a 500 with no clause named,
      // which is issue #250's family. That throw stays as the last-resort invariant; this is what
      // makes it unreachable in practice.
      //
      // A key filter on a temporal SCRIPT key is asked again here too: a key whose type only the
      // mapping gives (`COALESCE(d, d)`, `CASE … THEN d …`) is `Any` at parse and a TIMESTAMP once
      // resolved, and rule (b) could not see it (`temporalScriptLevelOf`).
      having.map(_.unrepresentable).getOrElse(Nil).headOption.map(u => Left(u.message)).getOrElse {
        typeErrors.headOption
          // TF-2d (D4, R6) -- an ARRAY_AGG's inline LIMIT above what the source returns
          .orElse(windowLimitRefusal)
          // TF-2d (D5, D6; R1, R2) -- a window PARTITION BY level with no faithful key
          .orElse(partitionKeyRefusal)
          .orElse(fractionalIntegerKeyComparison)
          .orElse(temporalScriptKeyFilter)
          .orElse(namelessKeyRouteRefusal)
          // Rules (b) and (b2) again, on the levels' kinds, which only the mapping gives: a
          // level of another kind is judged as before, and a key-filter value names a NUMBER on a
          // numeric field level (`Bucket.keyOf`).
          .orElse(keyKindRefusal)
          // a key filter the rules above accept, on a float key, with a value no float equals
          .orElse(inexactFloatKeyComparison)
          // a WHERE condition over a nested column that no nested query can test
          .orElse(where.flatMap(_.criteria).flatMap(ImplicitNested.refusal(_, this)))
          // a conversion of an UNNEST element its column's type decides (DuckDB's refusals)
          .orElse(UnnestScope.elementConversionRefusal(this))
          .map(Left(_))
          .getOrElse(Right(()))
      }

    /** TF-2d (D4, R6; lead A-2, A-7, A-9) -- the first `ARRAY_AGG` whose inline `LIMIT n` asks for
      * more values than Elasticsearch returns from this statement's source: its
      * `index.max_inner_result_window` (`NestedElements.maxInnerResultWindow`, raised or lowered),
      * else 100. Elasticsearch refuses such a `top_hits` at the first fetch.
      *
      * Only once the schema is attached -- the setting is the source's -- and never over a
      * `_field_caps` source, whose settings are unknown (A-9): its first fetch decides. A
      * statement's LIMIT is never a list's (D1), so it is never refused here.
      */
    private def windowLimitRefusal: Option[String] =
      schema.filterNot(_.tableType == TableType.FieldCapabilities).flatMap { table =>
        val ceiling = table.innerResultWindow.getOrElse(NestedElements.DefaultInnerHitsSize)
        windowFunctions.iterator
          .collect { case a: ArrayAgg => a }
          .collectFirst { case a if a.limit.exists(_.limit > ceiling) => a -> a.limit.get.limit }
          .map { case (a, n) =>
            s"ARRAY_AGG(${a.identifier.sql}) OVER (… LIMIT $n) asks for more than $ceiling " +
              s"values per partition, the most Elasticsearch returns for ${table.name} " +
              s"(index.${NestedElements.MaxInnerResultWindowSetting})."
          }
      }

    /** TF-2d (D4; lead A-3, A-10) -- an `ARRAY_AGG` whose inline `LIMIT n` asks for fewer than one
      * value (`LIMIT 0`, `LIMIT -1`): refused when the statement is parsed, as no type decides it.
      * A ranking window's LIMIT is not judged here (it answers its default).
      */
    private lazy val limitBelowOne: Either[String, Unit] =
      windowFunctions.iterator
        .collect { case a: ArrayAgg => a }
        .collectFirst { case a if a.limit.exists(_.limit < 1) => a -> a.limit.get.limit } match {
        case Some((a, n)) =>
          Left(
            s"ARRAY_AGG(${a.identifier.sql}) OVER (… LIMIT $n) must ask for at least 1 value per " +
            "partition. Write LIMIT 1 or more, or remove the LIMIT."
          )
        case None => Right(())
      }

    /** TF-2d (D5, D6; R1, R2) -- the first window `PARTITION BY` level of this RESOLVED statement
      * that has no faithful Elasticsearch partition key, as the 400 that names it:
      *   - R1: its key is a list as projected -- a column declared `ARRAY`
      *     (`MultiSearch.arrayLevel`) or a field under a list of objects
      *     (`MultiSearch.listedPath`): Elasticsearch puts a document in the partition of each of
      *     its values, where SQL partitions it by the whole list (`MultiSearch.listLevelRefusal`);
      *   - R2: the indices of its source map its column in more than one family of `terms` keys
      *     (`schema.keyFamily`: number, `ip`, string), which Elasticsearch does not merge into one
      *     key (`schema.mixedMappings`, written by the merge of a pattern's members).
      *
      * Not judged: a GROUP BY level (A-27, element grouping), a function over the column (its key
      * is the function's), an UNNEST element field (one element per row), and any statement with no
      * schema attached (the lead's rule 4).
      */
    private[elastic] def partitionKeyRefusal: Option[String] =
      schema.flatMap { table =>
        windowFunctions.iterator
          .flatMap(_.buckets)
          .map(b => MultiSearch.listLevelRefusal(b).orElse(mixedLevelRefusal(table, b)))
          .collectFirst { case Some(reason) => reason }
      }

    /** R2 ([[partitionKeyRefusal]]) on the window level `b` over `table`. */
    private def mixedLevelRefusal(table: Schema, b: Bucket): Option[String] =
      b.identifier match {
        // a single index, or members that agree on every type, carry no mixed path: nothing read
        case _ if table.mergedMappingTypes.isEmpty => None
        case g: GenericIdentifier if g.functions.isEmpty && !g.nested =>
          g.col.flatMap { c =>
            val types = mixedMappings(table, MultiSearch.fullPath(c))
            if (types.iterator.map(keyFamily).toSet.size > 1) {
              val sorted = types.toSeq.sorted
              val listed =
                if (sorted.size == 1) sorted.head
                else s"${sorted.init.mkString(", ")} and ${sorted.last}"
              Some(
                s"PARTITION BY ${g.sql} is not supported over '${table.name}': its indices map " +
                s"the column as $listed, so Elasticsearch has no single partition key for it. " +
                "Partition by another column, or query the indices separately."
              )
            } else None
          }
        case _ => None
      }

    /** Every TYPE refusal of this RESOLVED statement, by name, in clause order.
      *
      * 🔴 The lead's ruling of 2026-10-05: no refusal before the column types are known. Every TYPE
      * rule that `validate()` used to apply when the statement was parsed -- where every column is
      * `Any` -- is asked here instead, on the real types, alongside the rules that always needed
      * them: a comparison's ([[Criteria.typeErrors]]: TIME against a date, the operand match, `IN`,
      * `BETWEEN`), and every function's ([[chainTypeErrors]]: date arithmetic and the operand
      * match, `NULLIF`, `CASE`, `GREATEST` / `LEAST`, `INTERVAL`).
      *
      * With NO schema attached nothing calls this, and nothing is refused on types: Elasticsearch
      * answers. `SearchApi.resolveWithSchema` calls it through [[validateResolved]]; so does a
      * `CREATE TABLE ... AS SELECT` before it creates -- or, with `OR REPLACE`, deletes -- its
      * target.
      */
    def typeErrors: Seq[String] =
      // A WHERE / HAVING clause's own comparison may be a QUERY on a column's mapping; a CASE
      // condition is always a script (`Criteria.typeErrors`).
      ((where.flatMap(_.criteria).toSeq ++ having.flatMap(_.criteria).toSeq)
        .flatMap(_.typeErrors(scripted = false)) ++
        (select.fields.flatMap(f => Case.conditionsOf(f.identifier)) ++
        orderBy.toSeq.flatMap(_.sorts.flatMap(s => Case.conditionsOf(s.field))) ++
        groupBy.toSeq.flatMap(_.buckets.flatMap(b => Case.conditionsOf(b.identifier))))
          .flatMap(_.typeErrors(scripted = true)) ++
        scriptedExpressions.flatMap(chainTypeErrors)).distinct

    /** The DATE-ARITHMETIC refusals of this RESOLVED statement, by name, in clause order -- core's
      * messages -- and no other type rule: [[ArithmeticExpression.typeErrorsOf]] over the surface
      * [[typeErrors]] walks -- [[scriptedExpressions]], and the operands of every `CASE` condition
      * among them, at any depth (`Case.conditionsOf`).
      *
      * For an engine that renders core's date arithmetic in its own SQL
      * (`ArithmeticExpression.renderingRelational`) and answers every other shape itself: the rest
      * of [[typeErrors]] is not its rule, and would refuse shapes it answers.
      */
    private[elastic] def dateArithmeticErrors: Seq[String] = {
      // a CASE condition's operands too, at any depth, as `typeErrors` walks them
      def of(chain: FunctionChain): Seq[String] =
        ArithmeticExpression.typeErrorsOf(chain) ++
        Case.conditionsOf(chain).flatMap(_.referencedIdentifiers).flatMap(of)
      scriptedExpressions.flatMap(of).distinct
    }

    /** Every expression of this statement that can be emitted as Painless, as the chain it is.
      *
      * The SELECT list, both operands of every WHERE / HAVING criterion (`referencedIdentifiers`,
      * which is what carries `NULLIF(a, b) > 1`'s left side), every ORDER BY sort and every GROUP
      * BY bucket -- the SAME surface the temporal rule above walks, so a rule added to one cannot
      * quietly cover less ground than the other. A WHERE subquery's own body is NOT walked: it
      * crosses the resolution seam as a statement of its own (story 22.2).
      */
    private def scriptedExpressions: Seq[FunctionChain] =
      select.fields.map(_.identifier) ++
      (where.flatMap(_.criteria).toSeq ++ having.flatMap(_.criteria).toSeq)
        .flatMap(_.referencedIdentifiers) ++
      orderBy.toSeq.flatMap(_.sorts.map(_.field)) ++
      groupBy.toSeq.flatMap(_.buckets.map(_.identifier))

    /** Validates this statement INSIDE the statements that enclose it (`SubqueryScope.enclosing`,
      * empty for a statement validated on its own), and every statement nested in it -- a WHERE
      * subquery's body, a derived table's, a CTE's -- inside this one: the derived-scope check
      * reads them to tell a correlated reference from a column its derived table does not project.
      */
    override def validate(): Either[String, Unit] = {
      val enclosing = SubqueryScope.enclosing
      SubqueryScope.validatingInside(this)(validateWithin(enclosing))
    }

    private def validateWithin(enclosing: Seq[SingleSearch]): Either[String, Unit] = {
      for {
        // Story 22.5 — an UNREFERENCED CTE's body reaches `DerivedTable.validate()` through no
        // path at all (nothing in the FROM tree points at it), so its own GROUP BY / HAVING rules
        // would be silently skipped. A REFERENCED body is validated twice (here and through
        // `Table.validate` -> `d.validate()`), which is idempotent and cheap.
        _ <- ctes.map(_.validate()).collectFirst { case l @ Left(_) => l }.getOrElse(Right(()))
        _ <- unsubstitutedCteReference
        _ <- from.validate()
        // AFTER `from.validate()` so a derived table's OWN body is validated first, and BEFORE
        // every clause rule so the scope message wins over a downstream symptom.
        _ <- derivedScopeCheck(enclosing)
        _ <- lateralCheck
        _ <- select.validate()
        _ <- where.map(_.validate()).getOrElse(Right(()))
        _ <- groupBy.map(_.validate()).getOrElse(Right(()))
        _ <- having.map(_.validate()).getOrElse(Right(()))
        _ <- orderBy.map(_.validate()).getOrElse(Right(()))
        _ <- limit.map(_.validate()).getOrElse(Right(()))
        // TF-2d (A-3, A-10) -- an ARRAY_AGG's inline LIMIT below 1: no type decides it
        _ <- limitBelowOne
        // Story IDENT-5 -- a function over an UNNEST column that Elasticsearch evaluates against a
        // document that does not hold the column (a SELECT script field, a WHERE leaf with no
        // nested carrier) answered HTTP 200 with the RAW value, a NULL or zero rows. Refused here,
        // FIRST among the statement-level rules and after every clause-level one, so a type error
        // in the clause is reported before it. ONE derivation, in `UnnestScope`.
        _ <- UnnestScope.refusal(this).map(Left(_)).getOrElse(Right(()))
        // (An aggregate in WHERE is rejected by Where.validate() itself -- run above through
        // `where.map(_.validate())` -- so DELETE / UPDATE are covered too; see there.)
        _ <- {
          // Arithmetic over aggregates written INLINE in HAVING (`HAVING MAX(x) - MIN(x) > 3`) has no
          // aggregation to read from and was silently dropped. Alias it in SELECT and reference the
          // alias (`... AS d ... HAVING d > 3`), which IS supported (Having.resolveAggregateAliases).
          // `GREATEST` / `LEAST` inline are no arithmetic (`SingleSearch.readsPerGroupCalculation`).
          having
            .flatMap(_.criteria)
            .map(_.referencedIdentifiers)
            .getOrElse(Nil)
            .find(id => id.fieldAlias.isEmpty && SingleSearch.readsPerGroupCalculation(id)) match {
            case Some(id) =>
              Left(
                s"HAVING cannot combine aggregates arithmetically inline (${id.sql}); alias the expression in SELECT and reference the alias"
              )
            case None => Right(())
          }
        }
        _ <- {
          // 🔴 Issue #389 -- a HAVING over a FUNCTION of an aggregate must FILTER, or FAIL. It used
          // to VANISH: a function never looks inside its own arguments, so `ABS(COUNT(*)) > 1` was
          // invisible to the bucket-metric detection, the selector degenerated to `1 == 1` and
          // every group came back with HTTP 200 (the #205 / #209 / #253 silent-wrong-answer
          // family). Everything the engine can express is now emitted; everything it cannot is
          // refused HERE, inside `Parser.apply`, so every venue sees it -- the REPL, JDBC, Flight,
          // the materialized-view extension and the bridge's own emission path alike.
          //
          // ⚠️ A PARTIAL emission counts as a wrong answer: one un-expressible conjunct refuses the
          // whole statement rather than silently filtering on the other half.
          having.map(_.unrepresentable).getOrElse(Nil).headOption match {
            case Some(u) => Left(u.message)
            case None    => Right(())
          }
        }
        _ <- {
          // The residual of the rule above, and the reason it needs the STATEMENT rather than the
          // clause: a function of a SELECT aggregate's ALIAS where `Having.resolveAggregateAliases`
          // leaves the alias in place -- a relation predicate or a MATCH, which it does not touch
          // (`HAVING NESTED(ABS(c) > 1)`), and a SELECT `bucket_script` alias among the arguments
          // of a COALESCE / GREATEST / LEAST (`COALESCE(d, 0)`) or under a conversion (`CAST(d AS
          // DOUBLE)`), which no group filter answers right (see there). There `c` stays a bare
          // column, the predicate references
          // no aggregate at all, and the rule above cannot see it -- it renders a context parameter
          // no bucket pipeline binds (MEASURED before #389: dropped silently). Everywhere else the
          // substitution reaches every depth (`NULLIF(c, 0)` IS `NULLIF(COUNT(*), 0)`), so no
          // alias is left for this rule to find.
          //
          // ⚠️ The alias set is read from `Having.aggregateAliases`, the SAME map the substitution
          // uses, so the two cannot disagree about which bare names are aggregate references. A
          // COLUMN that happens to share a SELECT aggregate's alias is therefore refused here for
          // exactly the reason it is SUBSTITUTED there -- one ambiguity, one reading.
          having.flatMap(_.criteria) match {
            case None => Right(())
            case Some(criteria) =>
              val aliases = Having.aggregateAliases(this).keySet
              criteria.referencedIdentifiers
                .filter(id => id.functions.nonEmpty && id.bucketMetrics.isEmpty)
                .flatMap(id =>
                  FunctionUtils.funIdentifiers(id).map(_.name).filter(aliases.contains).map(id -> _)
                )
                .headOption match {
                case Some((id, alias)) =>
                  Left(
                    s"HAVING cannot apply a function to the aggregate alias '$alias' (${id.sql}); " +
                    "compare the aggregate itself"
                  )
                case None => Right(())
              }
          }
        }
        _ <- {
          // F2 -- a full-text MATCH in HAVING over an aggregate (`HAVING MATCH (MAX(title))
          // AGAINST ('x')`) or over a column that is neither an aggregate nor a GROUP BY key
          // (`GROUP BY g HAVING MATCH (title) AGAINST ('x')`) has no group-level form: the group
          // filter has no MATCH, the key filter reads only the key, and such a column is not
          // constant within a group. The condition was DROPPED and every group came back, HTTP
          // 200. Refused by name: the aggregate written inline or named by its SELECT alias (the
          // same alias map the substitution above reads), the column classified by the same
          // `keyBucketOf` as rule (a) below. Left as they are: a MATCH over the GROUP BY key, and
          // a MATCH the nested filter emits -- inside a relation, or over nested columns only,
          // exactly the predicates `havingLeaves` leaves to that filter.
          def matchesOf(c: Criteria, nestedFilter: Boolean): Seq[(MultiMatchCriteria, Boolean)] =
            c match {
              case Predicate(l, _, r, _, _) =>
                matchesOf(l, nestedFilter) ++ matchesOf(r, nestedFilter)
              case relation: ElasticRelation => matchesOf(relation.criteria, nestedFilter = true)
              case m: MultiMatchCriteria     => Seq(m -> (nestedFilter || m.nested))
              case _                         => Nil
            }
          val allMatches = having.flatMap(_.criteria).toSeq.flatMap(matchesOf(_, false))
          val matches = allMatches.map(_._1)
          lazy val aliases = Having.aggregateAliases(this)
          // An aggregate is named first, wherever it stands among the MATCH's columns.
          def overAggregate: Option[String] = matches.view.flatMap { m =>
            m.identifiers.collect {
              // `bucketMetrics`, not `hasAggregation`: a function never looks inside its own
              // arguments, so `MATCH (UPPER(MAX(t)))` hides its aggregate from the latter (#389)
              case id if id.bucketMetrics.nonEmpty =>
                s"the aggregate ${id.bucketMetrics.head.sql} in ${m.sql}: a full-text match " +
                  "reads documents, and HAVING filters groups."
              case id if id.functions.isEmpty && aliases.contains(id.name) =>
                s"the aggregate ${id.name} (${aliases(id.name).sql}) in ${m.sql}: a full-text " +
                  "match reads documents, and HAVING filters groups."
            }
          }.headOption
          def overColumn: Option[String] = allMatches.view
            .collect { case (m, false) =>
              m
            }
            .flatMap { m =>
              m.identifiers
                .flatMap(FunctionUtils.funIdentifiers(_))
                .filter(_.name.nonEmpty)
                .find(keyBucketOf(_).isEmpty)
                .map(column =>
                  s"the column ${column.name} in ${m.sql}: ${column.name} is neither an aggregate " +
                  "nor a GROUP BY key, and HAVING filters groups."
                )
            }
            .headOption
          overAggregate.orElse(overColumn) match {
            case Some(reason) =>
              Left(s"HAVING cannot apply MATCH to $reason Put the MATCH in WHERE.")
            case None => Right(())
          }
        }
        _ <- {
          // 🔴 Issue #389 -- (a) a predicate that reads neither an aggregate NOR a grouping key is
          // not constant within a bucket, so NO mechanism can honour it: the terms filter cannot
          // spell it, the selector cannot read a document, and filtering documents would silently
          // change every metric of every surviving group. MEASURED as a silent wrong answer on
          // `main` and refused since.
          //
          // ⚠️ NOT gated on `groupBy.isDefined` (review MEDIUM-4). With no GROUP BY there are no
          // buckets, so every named leaf is `Unscoped` and every aggregate leaf is `Metric` -- the
          // whole-table block below refuses a BARE column (`HAVING status = 'a'`) but its
          // `filter(_.name.nonEmpty)` probe cannot see a FUNCTION of one, which is S8's original
          // hole. MEASURED: `SELECT COUNT(*) AS c FROM t HAVING UPPER(status) = 'A'` answered
          // `{"c":{"value":4}}` with the predicate gone.
          //
          // ⚠️ It applies to a statement the relational engine evaluates too, and that is MEASURED,
          // not assumed: there DuckDB refuses the same column (`column ... must appear in the
          // GROUP BY clause`), but only after every leg has run, behind "Attempting to execute an
          // unsuccessful or closed pending query result". What was wrong for such a statement is
          // the REMEDY when the leaf qualifies a SELECT-list alias (`HAVING d.avg_salary > 1`):
          // "move it to WHERE" preempted the engine's precise reason, so the rule gives that
          // reason itself (`qualifiedSelectAlias`).
          havingLeaves.filter(e => havingScopeOf(e) == HavingScope.Unscoped).headOption match {
            case Some(e) =>
              Left(
                namedLeavesOf(e)
                  .map(qualifiedSelectAlias)
                  .collectFirst { case Some(reason) => reason }
                  .getOrElse(
                    s"HAVING can only filter on a GROUP BY key or on an aggregate; ${e.sql} is " +
                    "neither. Move it to WHERE, or add its column to the GROUP BY."
                  )
              )
            case None => Right(())
          }
        }
        _ <- {
          // (b) ... and a key predicate neither bucket-level mechanism can express is refused by
          // the ONE classifier both emission paths read.
          //
          // Story IDENT-4 -- NOT in a statement the RELATIONAL engine evaluates: no terms filter is
          // built there, and the engine evaluates the condition after the join.
          keyFilterLeaves
            .map(keyPredicateOutcome(_))
            .collectFirst { case KeyPredicateOutcome.Refused(reason) => Left(reason) }
            .getOrElse(Right(()))
        }
        _ <- {
          // (b2) 🔴 The `terms` filter carries ONE include list and ONE exclude list, and each is a
          // UNION of its members. So the channel can express a union and NEVER an intersection --
          // and which of the two a combination needs depends on the OPERATOR *and* on the
          // POLARITY, because `excludes` IS `includes(bucket, !not, …)`: the same method, read in
          // the other sense.
          //
          // MEASURED on `455433ae` and on real ES 8.18.3:
          //   `HAVING city <> 'Paris' AND city <> 'Lyon'` -> `exclude:["Lyon","Paris"]`, CORRECT:
          //      NOT-in-A and NOT-in-B is NOT-in-(A∪B).
          //   `HAVING city <> 'Paris' OR  city <> 'Lyon'` -> the SAME `exclude:["Lyon","Paris"]`,
          //      a SILENT WRONG ANSWER: the disjunction is true for every bucket, and two are
          //      dropped. HTTP 200.
          //   `HAVING city = 'a' AND city = 'b'` -> `include:["a","b"]`, also a silent wrong
          //      answer: the include list means `a OR b`, the SQL means no bucket at all.
          //   `HAVING city = 'a' OR city = 'b'` -> `include:["a","b"]`, CORRECT.
          //
          // Decided exactly first, never by shape: a combination whose two lists keep exactly the
          // groups SQL keeps is accepted, whatever its shape (`keyFilterExactly`).
          //
          // 🔴 This rule is ONE derivation that asks BOTH methods about BOTH sides. The defect it
          // replaces (a round-5 regression, reverted with the rest of that work) was a rule
          // written for the include sense only and applied by a method that is also the exclude
          // sense -- so it inverted every `<>`. A rule about these two channels that consults only
          // one of them is wrong by construction.
          //
          // Story IDENT-4 -- not in a statement the RELATIONAL engine evaluates, as rule (b).
          if (relationalClosureRequired) Right(())
          else keyChannelConflict().map(Left(_)).getOrElse(Right(()))
        }
        _ <- {
          // (c) 🔴 An OR is honoured by ONE mechanism or by none: a `bucket_selector` script cannot
          // read the bucket KEY, the `terms` filter cannot read a metric, and the nested filter
          // aggregation is a third scope entirely. An OR whose branches need different mechanisms
          // is therefore EXECUTED AS AN AND -- measured on `main` over a 4-document fixture,
          // `HAVING COUNT(*) > 1 OR status = 'b'` returned NO buckets where the disjunction is two
          // of them, because the key became a terms `include` (removing one) and the metric a
          // `bucket_selector` (removing the other).
          //
          // ⚠️ Review MEDIUM-5: the rule is stated as HOMOGENEITY, and its message names the real
          // cause. It used to say "cannot OR a GROUP BY key with an aggregate" even when no
          // aggregate was present. An OR of key predicates the terms filter UNIONS
          // (`status = 'a' OR status = 'b'` -> `include: [a, b]`) is supported; an OR mixing a
          // TermsFilter key with a scripted-or-refused one is not, because only the first is a
          // union.
          //
          // ⚠️ Relation-scoped leaves are counted HERE, unlike everywhere else: an OR spanning the
          // nested filter and any other mechanism has exactly the same defect, and excluding them
          // would leave `HAVING COUNT(*) > 1 OR <nested predicate>` executing as an AND.
          def mechanismOf(e: Expression): String =
            if (e.nested) "nested"
            else
              havingScopeOf(e) match {
                case HavingScope.Metric   => "metric"
                case HavingScope.Unscoped => "unscoped"
                // 🔴 Every GroupKey leaf reaching here is a `TermsFilter`: rule (b) above refuses
                // the rest before this rule runs. Distinguishing them was DEAD -- deleting the
                // distinction reddened nothing (round-3 mutation T5, and the same mutation was
                // green in round 2).
                case HavingScope.GroupKey => "key"
              }
          // 🔴 The STAGE, not just the mechanism. `mechanismOf` collapses every grouping level
          // to the single label "key", so an OR across TWO GROUP BY keys looked homogeneous --
          // and Elasticsearch NESTS the two `terms` aggregations, which IS the conjunction this
          // rule exists to catch. MEASURED on ES 8.18.3 over (a,a) (a,b) (x,b) (x,y):
          //   `GROUP BY status, city HAVING status = 'a' OR city = 'b'`
          //     -> terms status include:["a"] > terms city include:["b"] -> ONE group (a,b),
          //        and the SQL means THREE.
          // A leaf's stage is its mechanism PLUS, for a key predicate, the bucket it addresses.
          // 🔴 No `e.nested ||` guard here, and its removal is DELIBERATE (final review F4). It
          // made two leaves on DIFFERENT nested grouping levels collapse to one stage while two
          // flat levels are refused -- the very asymmetry this rule exists to remove -- and it was
          // unobservable: with no schema attached, `GROUP BY e.name` under `JOIN UNNEST` emits no
          // `terms` at all, on this tree or on `455433ae`. An unobservable, unpinnable guard in a
          // symmetry rule is worse than no guard, so the rule is symmetric by construction
          // instead. A leaf that is not a GROUP BY key still has no level, which is what the
          // second half says.
          //
          // Story IDENT-4 -- a level is its GROUP BY rendering (`o.category`, `YEAR(d)`, or the
          // alias of a substituted bucket), not its display name: a self-join's two levels, and two
          // functions of one column, share a display name and were one "stage", so an OR across
          // them -- which Elasticsearch NESTS, i.e. runs as an AND -- was accepted. And no level at
          // all in a statement the RELATIONAL engine evaluates: nothing nests there, and the engine
          // evaluates the OR after the join -- the level half exists because Elasticsearch nests.
          def levelOf(e: Expression): String =
            if (relationalClosureRequired || havingScopeOf(e) != HavingScope.GroupKey) ""
            else namedLeavesOf(e).flatMap(keyBucketOf).map(_.sql).distinct.sorted.mkString(",")
          def firstMixedOr(c: Criteria): Option[(Criteria, Seq[String], Boolean)] = c match {
            case p @ Predicate(l, op, r, _, _) =>
              val here =
                if (op == OR) {
                  val leaves = leavesUnder(p)
                  val kinds = leaves.map(mechanismOf).distinct
                  val stages = leaves.map(e => (mechanismOf(e), levelOf(e))).distinct
                  if (stages.size > 1)
                    Some(
                      (
                        p: Criteria,
                        if (kinds.size > 1) kinds.sorted else stages.map(_._2).sorted,
                        kinds.size > 1
                      )
                    )
                  else None
                } else None
              here.orElse(firstMixedOr(l)).orElse(firstMixedOr(r))
            case relation: ElasticRelation => firstMixedOr(relation.criteria)
            case m: MultiMatchCriteria =>
              firstMixedOr(m.criteria).map { case (_, names, mechanisms) =>
                (m, names, mechanisms)
              }
            case _ => None
          }
          having.flatMap(_.criteria).filter(_ => groupBy.isDefined).flatMap(firstMixedOr) match {
            case Some((p, names, differentMechanisms)) =>
              Left(
                if (differentMechanisms)
                  s"HAVING cannot OR conditions that Elasticsearch applies with different " +
                  s"mechanisms (${p.sql} mixes ${names.mkString(" and ")}): a group filter, a key " +
                  "filter and a nested filter are separate stages, so their disjunction would be " +
                  "executed as a conjunction. Split the query, or restate the condition as an AND."
                else
                  s"HAVING cannot OR conditions on DIFFERENT GROUP BY keys (${p.sql} spans " +
                  s"${names.mkString(" and ")}): Elasticsearch nests one grouping level inside " +
                  "the other, so filtering both would be executed as a conjunction. Split the " +
                  "query, or restate the condition as an AND."
              )
            case None => Right(())
          }
        }
        _ <- {
          // 🔴 Issue #389 / F5 -- a representable HAVING that NO bucket level can address still
          // vanished. MEASURED on the branch:
          //
          //   SELECT e.name FROM t JOIN UNNEST(t.emails) AS e GROUP BY e.name
          //   HAVING COALESCE(MAX(amount), 0) > 1
          //     -> {"size":0,"_source":false,"aggs":{"max_amount":{"max":{"field":"amount"}}}}
          //        HTTP 200, no `having_filter` -- and the GROUP BY itself is gone.
          //
          // The metric is computed at the ROOT while the bucket lives inside the `nested`
          // aggregation, so `resolveBucketMetric` answers `OutOfScope` at every level, every
          // condition is filtered out, and `metricSelectorForBucket` returns the `""` that means
          // "nothing to filter". That is the issue's SECOND conflation site.
          //
          // The vanished GROUP BY is a SEPARATE pre-existing defect on a different mechanism (the
          // control answers `{"query":{"match_all":{}},"_source":true}` -- raw documents -- for the
          // same statement) and is deliberately NOT fixed here. What this rule guarantees is the
          // contract: the statement no longer answers HTTP 200 with a silently unfiltered result.
          //
          // A metric that DOES share the bucket's nesting level keeps working
          // (`... GROUP BY e.name HAVING COUNT(e.address) > 1` emits the full nested tree).
          val innermostNested = buckets.lastOption.flatMap(_.nestedElement).map(_.innerHitsName)
          val strandedMetric = havingLeaves
            .filter(e => havingScopeOf(e) == HavingScope.Metric)
            .flatMap(_.bucketMetrics)
            .find(m => innermostNested.isDefined && m.innerHitsName != innermostNested)
          strandedMetric match {
            case Some(m) if groupBy.isDefined =>
              Left(
                s"HAVING cannot filter on ${m.sql}: it is computed outside the nested grouping " +
                s"'${innermostNested.getOrElse("")}', so no level of the aggregation can read it. " +
                "Aggregate a field of the nested object, or group by a field of the parent."
              )
            case _ => Right(())
          }
        }
        _ <- {
          // A HAVING / ORDER BY aggregate whose derived name equals a SELECT alias of a DIFFERENT
          // aggregate (`SELECT MIN(x) AS max_x ... HAVING MAX(x) > 3`) would read the wrong metric
          // under that name -- reject instead of colliding.
          val selectAliases = selectAggs.flatMap(_.fieldAlias.map(_.alias)).toSet
          auxiliaryAggs.flatMap(_.fieldAlias.map(_.alias)).find(selectAliases.contains) match {
            case Some(alias) =>
              Left(
                s"Alias '$alias' names a SELECT aggregate and a different aggregate referenced in HAVING or ORDER BY; rename one of them"
              )
            case None => Right(())
          }
        }
        /*_ <- {
          // validate that having clauses are only applied when group by is present
          if (having.isDefined && groupBy.isEmpty) {
            Left("HAVING clauses can only be applied when GROUP BY is present")
          } else {
            Right(())
          }
        }*/
        _ <- {
          // validate that non-aggregated fields are not present when group by is present
          if (groupBy.isDefined) {
            val nonAggregatedFields =
              select.fields.filterNot(f => f.hasAggregation)
            val invalidFields = nonAggregatedFields
              .filterNot(f => buckets.exists(_.name == f.outputName))
              // FOLD-IN 1: a ROW-INVARIANT literal is legal beside a GROUP BY in standard SQL --
              // it cannot vary within a group, so it needs no bucket. It is not merely accepted:
              // `rowInvariantProjection` carries its VALUE into every aggregation row, because a
              // column that parses and then comes back NULL is the silent wrong answer this story
              // exists to close.
              .filterNot(f => SingleSearch.isRowInvariantLiteral(f.identifier))
            if (invalidFields.nonEmpty) {
              Left(
                s"Non-aggregated fields ${invalidFields.map(_.sql).mkString(", ")} cannot be selected when GROUP BY is present"
              )
            } else {
              Right(())
            }
          } else {
            Right(())
          }
        }
        _ <- {
          // HAVING with NO GROUP BY -- standard SQL's implicit whole-table group. It is HONOURED
          // (see `wholeTableHaving`), and every shape that cannot be honoured is REFUSED here.
          // Nothing may fall through silently: a dropped predicate returns the UNFILTERED
          // aggregate with HTTP 200, which is the failure mode this whole family exists to close.
          having.flatMap(_.criteria) match {
            // A HAVING that reaches into a NESTED relation is out of scope, and deliberately so:
            // it has its OWN long-standing mechanism (`requestToNestedFilterAggregation` turns it
            // into a `filter` aggregation scoped to the inner-hits path), it is exercised by the
            // bridge fixtures, and it is not discarded. The rules below are about the FLAT
            // whole-table group.
            case Some(criteria) if groupBy.isEmpty && criteria.nestedElements.isEmpty =>
              // (a) With no GROUP BY there are no grouping keys, so every column the predicate
              //     names must be aggregated -- `HAVING category = 'x'` is not a filter over a
              //     group, it is a WHERE written in the wrong clause.
              val nonAggregated = criteria.referencedIdentifiers
                .filterNot(_.hasAggregation)
                .filter(_.name.nonEmpty)
                .map(_.identifierName)
                .distinct
              // (b) ... and so must every SELECT item, for the same reason the GROUP BY branch
              //     above rejects one: there is no key it could be grouped by. A row-invariant
              //     literal is excused there and is excused here, identically.
              val invalidFields = select.fields
                .filterNot(_.hasAggregation)
                .filterNot(f => SingleSearch.isRowInvariantLiteral(f.identifier))
              if (nonAggregated.nonEmpty)
                Left(
                  s"Non-aggregated fields ${nonAggregated.mkString(", ")} cannot be used in " +
                  "HAVING when GROUP BY is absent; use WHERE, or add a GROUP BY"
                )
              else if (invalidFields.nonEmpty)
                Left(
                  s"Non-aggregated fields ${invalidFields.map(_.sql).mkString(", ")} cannot be " +
                  "selected when HAVING is present without a GROUP BY"
                )
              else if (!wholeTableHaving)
                // (c) The catch-all. `wholeTableHaving` is what makes the bridge emit the
                //     predicate; anything reaching here is row-shaped (a windowed projection, say)
                //     and would have had its HAVING discarded. Refusing is the contract.
                Left(
                  "HAVING without GROUP BY is only supported for an aggregate query over the " +
                  "whole table; this statement returns document rows"
                )
              else Right(())
            case _ => Right(())
          }
        }
        // TF-2b (R4, D6) -- a plain aggregate beside a column without GROUP BY: AFTER the HAVING
        // rule, which keeps its own message for the HAVING form (R4q)
        _ <- plainAggregateBesideRows match {
          case Some((reason, window)) =>
            // the client shows at most 200 characters of a reason, the last 77 included
            // (`GatewayApi.excerpt`): the view's remedy fits in them
            val where =
              if (SubqueryScope.inMaterializedView) "in a query on the view" else s"($window)"
            Left(s"$reason: add a GROUP BY, or write the aggregate as a window $where")
          case None => Right(())
        }
        _ <- {
          // A `terms` aggregation has no `missing` parameter, so a GROUP BY's groups are ordered in
          // core once they are rows (`GroupedRowOrder`), NULLs where the statement says; what core
          // does not order -- a window beside it, a sort key it cannot read -- is refused, never
          // silently dropped.
          if (aggregates.nonEmpty || buckets.nonEmpty)
            GroupedRowOrder.nullOrderingRefusal(this).map(Left(_)).getOrElse(Right(()))
          else Right(())
        }
        // A ranking of the groups by anything else than their keys and aggregates. A view's body
        // keeps the verdict it has.
        _ <-
          if (SubqueryScope.inMaterializedView) Right(())
          else RankedGroups.refusal(this).map(Left(_)).getOrElse(Right(()))
        _ <- {
          // OFFSET under a GROUP BY never reaches Elasticsearch: the aggregation path emits
          // `size 0 fetchSource false` for every GROUP BY, so no `from` carries it. The groups are
          // skipped in core instead, once the rows are flattened (`GroupedRowOrder`: each level
          // holds LIMIT + OFFSET buckets); an OFFSET the rows cannot skip in the order the
          // statement asks for is refused, by name.
          GroupedRowOrder.offsetRefusal(this).map(Left(_)).getOrElse(Right(()))
        }
        _ <- {
          // A DATEDIFF-family call over a WINDOW function with no GROUP BY
          // (`SELECT g, DATEDIFF(MAX(d) OVER (PARTITION BY g), '2024-01-01') AS x FROM t`): the
          // window's values come from an aggregation of their own, merged into the rows, while the
          // call over them is a per-group calculation with no group to run in. MEASURED on ES
          // 8.18.3: every such statement failed in Elasticsearch ("bucket_script aggregation [x]
          // must be declared inside of another aggregation"). Refused by name, as a window function
          // under ISNULL is (the function-chain rule). With a GROUP BY it is computed per group,
          // unchanged.
          if (groupBy.isDefined) Right(())
          else
            dateDiffOverWindow match {
              case Some((call, window)) =>
                Left(
                  "DATEDIFF, DATE_DIFF and TIMESTAMPDIFF over a window function are not supported " +
                  s"yet (${window.sql} in ${call.sql}); select the window function on its own"
                )
              case None => Right(())
            }
        }
        // An aggregate whose DISTINCT Elasticsearch would drop (`AVG(DISTINCT x)`): it was
        // computed over every value on every release. Refused by name, wherever it is written.
        _ <- UnanswerableAggregate.droppedDistinct(this).map(Left(_)).getOrElse(Right(()))
        // GREATEST / LEAST over an aggregate that can be NULL, in a calculation over aggregates:
        // Elasticsearch skips the calculation of a group where the aggregate has no value, and the
        // group answered NULL where SQL answers the other arguments' largest / smallest.
        _ <- UnanswerableAggregate.nullSkippingOverNullable(this).map(Left(_)).getOrElse(Right(()))
      } yield ()
    }

  }

  object SingleSearch {

    /** Whether an RLIKE in a HAVING key filter is read as a match of the WHOLE key. The engine
      * applies it so everywhere (a `regexp` query in WHERE, a Lucene pattern in the key filter),
      * while DuckDB, MySQL and PostgreSQL match part of the string. Until that reading is settled,
      * `false`: [[keyFilterExactly]] does not decide a combination holding an RLIKE, and the shape
      * rules judge it as before.
      */
    private[query] val HavingRLikeIsFullMatch: Boolean = false

    /** The most patterns [[keyFilterExactly]] decides a combination over: it evaluates one key per
      * membership vector, `2^n` of them.
      */
    private[query] val MaxDecidedKeyPatterns: Int = 8

    /** A key-filter pattern as the `java.util.regex` pattern that full-matches the keys Lucene's
      * reading of it full-matches, or `None` where the two engines may read it differently:
      *   - a character Lucene reads as an operator and Java as a literal, or the reverse, written
      *     unescaped: `@ & ~ # < > " ^ $`;
      *   - a backslash before a letter or a digit (`\d` is a digit class in Java, `d` in Lucene);
      *   - `(?`, a Java group construct;
      *   - a quantifier followed by `?` or `+` (lazy or possessive in Java, another quantifier in
      *     Lucene). A LIKE pattern always passes: the shared `toRegex` escapes every one of those
      *     characters. `.` matches any character in Lucene, so the pattern is compiled with
      *     `DOTALL`.
      */
    private[query] def keyPatternAsJava(pattern: String): Option[java.util.regex.Pattern] = {
      var i = 0
      var portable = true
      var afterQuantifier = false
      while (portable && i < pattern.length) {
        val c = pattern.charAt(i)
        if (c == '\\') {
          portable = i + 1 < pattern.length && !pattern.charAt(i + 1).isLetterOrDigit
          afterQuantifier = false
          i += 2
        } else {
          portable = LuceneOnlyOperators.indexOf(c.toInt) < 0 &&
            !(c == '(' && i + 1 < pattern.length && pattern.charAt(i + 1) == '?') &&
            !(afterQuantifier && (c == '?' || c == '+'))
          afterQuantifier = "*+?}".indexOf(c.toInt) >= 0
          i += 1
        }
      }
      if (!portable) None
      else
        Try(
          java.util.regex.Pattern.compile(pattern, java.util.regex.Pattern.DOTALL)
        ).toOption
    }

    private val LuceneOnlyOperators: String = "@&~#<>\"^$"

    /** The number a `terms` key-filter value spells, when it has a fractional part, read the way
      * Elasticsearch's `DocValueFormat.RAW.parseLong` reads it: `Long.parseLong` first (a whole
      * number: `None`), then `Double.parseDouble`. NaN and the infinities are fractional here -- no
      * integer equals them, and Elasticsearch turns them into 0 and the extreme longs. `None` too
      * for a text that is no number at all: Elasticsearch fails on it, as it always has.
      */
    private[query] def fractionalReading(value: String): Option[Double] =
      if (!maySpellNumber(value)) None
      else
        Try(java.lang.Long.parseLong(value)).toOption match {
          case Some(_) => None
          case None =>
            Try(java.lang.Double.parseDouble(value)).toOption
              .filter(d => d.isNaN || d.isInfinite || d != math.floor(d))
        }

    /** The integer a text that spells a WHOLE number prints as, when the text is not already that
      * spelling (`"1.0"`, `"1e0"`, `"+1"` -> `"1"`) -- or `None`: the text is the integer itself, a
      * fraction, or no number at all. Read by `namelessKeyRouteReason` on a key of a kind that is
      * not proven, whose filter sends the literal's own text: a whole-number script key prints as
      * the integer, and the key filter compares texts.
      */
    private[query] def wholeNumberRespelling(value: String): Option[String] =
      if (!maySpellNumber(value)) None
      else
        Try(BigDecimal(value.trim)).toOption
          .filter(_.isWhole)
          .map(_.toBigInt.toString)
          .filter(_ != value)

    /** Can `s` spell a number `Double.parseDouble` reads? Every such text holds a digit, or is NaN
      * or an infinity -- a text with neither is not worth a parse that would throw.
      */
    private def maySpellNumber(s: String): Boolean =
      s.exists(_.isDigit) || s.contains("NaN") || s.contains("Infinity")

    /** Does a HAVING reference read a per-group calculation the way an arithmetic over aggregates
      * is read? The ONE predicate the inline-arithmetic refusal (`validate()`) and a materialized
      * view's rule 4 (`havingBucketScriptRefs`) share (#292).
      *
      *   - ALIASED (`SELECT GREATEST(MAX(a), MAX(b)) AS m ... HAVING m > 1`, once
      *     `Having.resolveAggregateAliases` has put the item in place), it reads the SELECT item's
      *     `bucket_script` by name: any expression over aggregates, `GREATEST` / `LEAST` over them
      *     included.
      *   - INLINE, it is an ARITHMETIC over aggregates, the shape the group filter cannot read.
      *     `GREATEST` / `LEAST` report the aggregates of their arguments
      *     (`NumericReducer.hasAggregation`, so that a SELECT computes them per group), but inline
      *     they are a function over aggregates, which the group filter reads through its operands
      *     (issue #389) -- alone or under an arithmetic, exactly as before they reported any.
      */
    private[query] def readsPerGroupCalculation(id: Identifier): Boolean = {
      def carriesAggregate(token: Token): Boolean = token match {
        case _: NumericReducer => false
        case binary: BinaryFunction[_, _, _] =>
          carriesAggregate(binary.left) || carriesAggregate(binary.right)
        case i: Identifier => i.isAggregation || i.functions.exists(carriesAggregate)
        case other         => other.hasAggregation
      }
      !id.isAggregation &&
      (if (id.fieldAlias.isDefined) id.hasAggregation else id.functions.exists(carriesAggregate))
    }

    /** Name of the synthetic single-bucket aggregation the bridge emits for a `HAVING` with no
      * `GROUP BY` (see [[SingleSearch.wholeTableHaving]]). It exists only so that the
      * `bucket_selector` has a multi-bucket parent to hang from -- Elasticsearch rejects one inside
      * a single-bucket `filter` aggregation with a `class_cast_exception` (MEASURED on 8.18.3),
      * while a keyed `filters` aggregation with a single `match_all` accepts it and drops the whole
      * bucket when the predicate is false.
      *
      * The name is RESERVED and shared: the bridge emits it, and `ElasticConversion` treats a
      * bucket aggregation carrying it as TRANSPARENT -- it contributes no key column to the result
      * row (`rowNormalizer` appends unrequested keys rather than dropping them, so without this the
      * synthetic bucket key would surface as an extra column). One constant, two readers, so the
      * two cannot drift.
      */
    val WholeTableHavingAgg: String = "__whole_table_having__"

    /** The key of the single bucket inside [[WholeTableHavingAgg]]. */
    val WholeTableHavingBucket: String = "_all"

    /** A bare ROW-INVARIANT literal: an empty name carrying exactly one scalar constant `Value` --
      * the shape the parser builds for `2 AS COL2` (`GenericIdentifier("", List(LongValue(2)))`).
      * Such an item is the same for every document in a group.
      *
      * THREE production consumers. The first two are the halves of one feature (issue #253, FOLD-IN
      * 1 -- "a constant is legal beside a GROUP BY"):
      *   - `SingleSearch.validate()` excuses such a field from the non-aggregated-field check, so
      *     `SELECT category, 2 AS flag FROM t GROUP BY category` parses;
      *   - `SingleSearch.rowInvariantProjection` carries its VALUE, which `SearchApi` merges into
      *     each aggregation row -- without that the column parses and then comes back NULL, because
      *     an aggregation response has no hits and the `script_fields` entry a constant is emitted
      *     as is never fetched under `"size": 0`.
      *
      * The third is [[app.softnetwork.elastic.sql.function.aggregate.CountAgg.rowCountingOperand]]:
      * `COUNT(<non-null literal>)` is `COUNT(*)` in ANSI SQL, so the parser rewrites such an
      * operand to `*`. That consumer carves out exactly one member of this allow-list -- `Null`,
      * because `COUNT(NULL)` is 0, not a row count -- and it is the only carve-out anywhere.
      *
      * It does NOT decide whether a BUCKET must be scripted: that rule is `identifier.name.isEmpty`
      * (a bucket with no field name has nothing to name), which covers every nameless `Value` and
      * not merely the row-invariant ones.
      *
      * 🔴 It is an ALLOW-list on purpose, not a deny-list. A deny-list ("everything but
      * `RandomValue`/`ParamValue`/...") defaults to ACCEPT, so it silently widens the moment a
      * `Value` subclass is added -- and it would already admit `Values` (array literals, which
      * extend `Value[Seq[T]]`) unmeasured. Keeping `ParamValue` / `RandomValue` / `IdValue` /
      * `IngestTimestampValue` / `Values` OUT is load-bearing: they are row-variant or unbound, and
      * a projected `?` would be a NULL column by another route -- the very thing this fixes. `Null`
      * IS included: it is a constant, and excluding it would be an exception with no principle
      * behind it (a projected SQL `NULL` column is correct, though indistinguishable downstream
      * from one that failed to project, since `rowNormalizer` null-fills identically). `CharValue`
      * / `EValue` are not reachable from today's grammar (`value =
      * literal|pi|random|double|long|boolean|null|param|array`); they are classified with their
      * peers rather than left to the reject arm by accident.
      */
    def isRowInvariantLiteral(identifier: Identifier): Boolean =
      identifier.name.isEmpty && (identifier.functions match {
        case (v: Value[_]) :: Nil =>
          v match {
            case _: NumericValue[_] => true // LongValue, DoubleValue
            case _: StringValue     => true
            case _: CharValue       => true
            case _: BooleanValue    => true
            case PiValue | EValue   => true
            case Null               => true
            case _                  => false
          }
        case _ => false
      })

    /** TF-2b -- every identifier `identifier` reads, at any depth: itself, the arguments of every
      * function in it (`FunctionUtils.funIdentifiers`) and the conditions of every CASE in it
      * (`Case.conditionsOf`, which `funIdentifiers` does not see), each read the same way.
      */
    private def readOperands(identifier: Identifier): Seq[Identifier] =
      FunctionUtils.funIdentifiers(identifier) ++
      Case.conditionsOf(identifier).flatMap(_.referencedIdentifiers).flatMap(readOperands)

    /** A value that varies by row or is not bound when the statement is translated: a `?`, RANDOM,
      * `_id`, the ingest time (the members [[isRowInvariantLiteral]] keeps out on purpose).
      */
    private def rowVariantValue(f: function.Function): Boolean =
      f match {
        case ParamValue | RandomValue | IdValue | IngestTimestampValue => true
        case _                                                         => false
      }

    /** TF-2b -- whether `identifier` reads only the columns `columns` accepts and no row-variant
      * value: ONE walk for the two rules that ask it (#292) --
      *   - R4's excusal ([[readsRowValue]], A-3's fallback): an item reading no column and no
      *     row-variant value is one value per statement;
      *   - R3's inert ORDER BY (A-2, T0-14): a window key reading only its plain PARTITION BY
      *     columns is constant in its partition.
      */
    def readsOnly(identifier: Identifier, columns: String => Boolean): Boolean =
      readOperands(identifier).forall { operand =>
        (operand.name.isEmpty || columns(operand.name)) &&
        !operand.functions.exists(rowVariantValue)
      }

    /** TF-2b (R4, A-3's fallback) -- whether `identifier` reads a column (`*` included) or a
      * row-variant value. Its complement -- a literal, `CURRENT_DATE`, `1 + 1`, `CAST(1 AS INT)`,
      * `UPPER('x')` -- is one value per statement, which R4 excuses beside an aggregate.
      */
    def readsRowValue(identifier: Identifier): Boolean = !readsOnly(identifier, _ => false)

    /** TF-2b (R4) -- whether `id`'s own aggregate is a plain one: an aggregate that is not a window
      * (`isWindowing`, the one predicate, #292).
      */
    private[query] def isPlainAggregate(id: Identifier): Boolean =
      id.aggregateFunction.exists(!_.isWindowing)

    /** TF-2b (R4) -- the first plain aggregate ([[isPlainAggregate]]) `id` holds at any depth, or
      * `None`: what the walk behind `referencedAggregates` (`Identifier.referencedAggregatesWalk`)
      * finds first, its common shapes decided without the walk (COST AC10 f), each exactly:
      *   - an item with no function is a column, `*` or nothing: it holds no aggregate;
      *   - an item whose chain is ONE aggregate over a column with no function (`SUM(n)`, `COUNT(*)
      *     OVER ()`, `SUM(n) OVER (PARTITION BY pz)`): its walk yields the item itself and that
      *     column (`FunctionUtils.funIdentifiers`), which has no function and so no aggregate, and
      *     no CASE condition (the chain holds no CASE). The item is a plain aggregate iff its
      *     aggregate is not a window; a window item is decided by one test, never walked;
      *   - any other item whose own aggregate is plain: the walk yields the item itself first.
      *     Every other item reads the walk and stops at its first plain aggregate, so it never
      *     derives the metric names `referencedAggregates`' deduplication compares. A unit spec
      *     pins every shape decided without the walk to the walk's own answer: a change to the walk
      *     that this reading does not follow fails there.
      */
    private[query] def firstPlainAggregate(id: Identifier): Option[Identifier] =
      id.functions match {
        case Nil => None
        case (aggregate: WindowFunction) :: Nil if aggregate.identifier.functions.isEmpty =>
          if (aggregate.isWindowing) None else Some(id)
        case _ =>
          if (isPlainAggregate(id)) Some(id)
          else id.referencedAggregatesWalk.find(isPlainAggregate)
      }

    /** TF-2b (D11, A-1) -- `orderBy` without each sort that is, or names, a window answering one
      * value on every row of the result (`WindowFunction.wholeResult`: a metric aggregate with
      * `OVER ()`, FIRST_VALUE with no PARTITION BY): such a key orders nothing, so dropping it is
      * exact (`ORDER BY c, id` IS `ORDER BY id`); an ORDER BY left empty is `None`.
      *
      * A sort names a SELECT item by its explicit alias (a bare name, no function) or by its
      * position (`Bucket.ordinalOf` / `Bucket.selectItem`, the ONE definition of "position n"). The
      * explicit alias, never `Field.outputName`: an UN-aliased window's output name is the column
      * it reads (`SUM(n) OVER ()` -> `n`), so `ORDER BY n` -- a sort on the column -- was dropped
      * as if it named the window, and the rows came back unsorted (200, no warning). An un-aliased
      * window is still dropped when the sort IS the window or names its position. Applied by the
      * parser where the statement is built (`Parser.single`), so every reader of `orderBy` -- the
      * auxiliary aggregations, both bridges' sort arm, `withoutWindows`, `GroupedRowOrder`, the
      * render -- sees one AST (#292). Without it the window became an auxiliary aggregation with no
      * sort sent, or a sort on a field nobody holds (OB1's cause). A partitioned window,
      * LAST_VALUE, ARRAY_AGG, a ranking and a window in a calculation vary by row and are kept.
      */
    def withoutWholeResultSorts(select: Select, orderBy: Option[OrderBy]): Option[OrderBy] =
      orderBy.flatMap { ob =>
        def wholeResult(id: Identifier): Boolean = id.windows.exists(_.wholeResult)
        // a key that NAMES an item (alias, position) can only name such a window when the SELECT
        // list holds one: usually it does not, and the key is decided without reading any name
        lazy val selectsWholeResult = select.fields.exists(f => wholeResult(f.identifier))
        def constant(sort: FieldSort): Boolean =
          wholeResult(sort.field) || (selectsWholeResult && (Bucket.ordinalOf(sort.field) match {
            case Some(position) =>
              Bucket.selectItem(position, select.fields).exists(f => wholeResult(f.identifier))
            case None =>
              sort.field.functions.isEmpty && sort.field.name.nonEmpty &&
                select.fields.exists(f =>
                  wholeResult(f.identifier) && f.fieldAlias.exists(_.alias == sort.field.name)
                )
          }))
        if (!ob.sorts.exists(constant)) Some(ob)
        else {
          val kept = ob.sorts.filterNot(constant)
          if (kept.isEmpty) None else Some(ob.copy(sorts = kept))
        }
      }

    /** TF-2b (NF-1) -- `body` as the parser builds a body whose rows' order nobody can see (the
      * SELECT of a write, the body of a derived table, a CTE or a WHERE subquery): each SELECT of
      * it without the row-varying window sort keys its order would need
      * ([[SingleSearch.withoutRowVaryingWindowSorts]]), each branch of a set operation alike (such
      * a body is a relation as a whole). `body` itself when nothing is dropped: every other
      * statement keeps its very AST.
      */
    def unordered(body: SearchStatement): SearchStatement =
      body match {
        case single: SingleSearch => single.withoutRowVaryingWindowSorts
        case multi: MultiSearch =>
          val requests = multi.requests.map(_.withoutRowVaryingWindowSorts)
          if (requests.corresponds(multi.requests)(_ eq _)) multi
          else multi.copy(requests = requests)
        case other => other
      }
  }

  /** Two or more `SELECT` branches combined by set operators (story 22.6; before it, `UNION ALL`
    * only).
    *
    * The list is FLAT and in TEXT order: `operators(i)` sits between `requests(i)` and `requests(i
    * + 1)`. `Nil` — the default, and what every pre-22.6 construction produces — means "every
    * operator is [[app.softnetwork.elastic.sql.operator.UNION]] ", i.e. `UNION ALL`, so
    * `MultiSearch(branches)` keeps its historical meaning and every positional construction in
    * core/macros/tests keeps compiling.
    *
    * 🔴 `Nil` is the CANONICAL form, not merely a default: the parser stores `Nil` whenever every
    * operator is `UNION` ([[app.softnetwork.elastic.sql.parser.Parser.searchStatement]]). Without
    * that normalisation a programmatic `MultiSearch(reqs)` and its own re-parse would render to the
    * same text and compare UNEQUAL (`Nil` vs `Seq(UNION)`), so `Parser(stmt.sql) == Right(stmt)` —
    * the house fixed point — would fail for the one shape that pre-dates this story. Readers
    * consult [[resolvedOperators]], never the raw field.
    *
    * Precedence (`INTERSECT` before `UNION`/`EXCEPT`, otherwise left to right, SQL-92 §7.10) is a
    * DERIVED view ([[tree]]), never stored: the flat list re-renders to the flat text, so the
    * render fixed point holds by construction and no parenthesisation has to be remembered. A
    * user-written grouping that DIFFERS from precedence — `(a UNION b) INTERSECT c` — is rejected
    * in the grammar and is written as a derived table instead.
    *
    * Binary-incompatible for a downstream that CONSTRUCTS or DESTRUCTURES `MultiSearch` (arity
    * 2→3); release note.
    */
  case class MultiSearch(
    requests: Seq[SingleSearch],
    explodeNested: Boolean = true,
    operators: Seq[SetOperator] = Nil
  ) extends SearchStatement {

    /** [[operators]] with the legacy `Nil` expanded — the ONE list every reader consults. */
    lazy val resolvedOperators: Seq[SetOperator] =
      if (operators.isEmpty) Seq.fill(math.max(requests.size - 1, 0))(UNION) else operators

    /** The historical shape: `UNION ALL` between every pair. Only this shape may reach
      * Elasticsearch's `_msearch`; every other operator needs the relational engine.
      */
    lazy val isUnionAllOnly: Boolean = resolvedOperators.forall(_ == UNION)

    /** Epic 22 AD-4, lifted to the set operation: true when the OPERATOR LIST needs the engine
      * (anything but `UNION ALL`) or when any branch does.
      *
      * 🔴 Reads the branch's STATEMENT-level member [[SingleSearch.relationalClosureRequired]],
      * never `_.from.…`: story 22.3 widened that member with `hasCorrelatedSubqueries` and 22.5
      * with `ctes.nonEmpty`, and a set operation over a correlated or CTE-bearing branch must route
      * exactly as that branch would alone. One member, every widening inherited.
      */
    lazy val relationalClosureRequired: Boolean =
      !isUnionAllOnly || requests.exists(_.relationalClosureRequired)

    /** SQL-92 precedence as a binary tree over branch INDICES (0-based). Left-associative within a
      * precedence level; `INTERSECT [ALL]` groups first. Consumed by the DuckDB render in
      * softclient4es-arrow and by nothing in core.
      */
    lazy val tree: SetOpNode =
      MultiSearch.precedenceTree(requests.indices.toList, resolvedOperators.toList)

    /** The WITH prefix this statement renders, hoisted from branch 0 (story 22.5 keeps the list
      * there and `MultiSearch` gains no `ctes` field of its own).
      */
    private lazy val ctePrefix: String = requests.headOption.map(_.ctePrefix).getOrElse("")

    /** `UNION ALL`-only renders BYTE-FOR-BYTE as before story 22.6 (epic AC 4). Any other operator
      * list renders every branch parenthesised: a branch carrying its own `ORDER BY` / `LIMIT`
      * would otherwise re-parse under the trailing-clause rejection, and the parenthesised form is
      * accepted for every operator, so the fixed point holds for every shape with ONE rule.
      *
      * 🔴 Branch 0's `WITH` prefix is hoisted OUT of the parentheses and emitted once, ahead of the
      * whole operation: `(WITH x AS (…) SELECT …) UNION (…)` cannot parse, because a set-operation
      * branch is a `single` and `single` has no `WITH`. `validate()` refuses a WITH list on any
      * OTHER branch, which the grammar cannot produce and whose render could not re-parse.
      */
    override def sql: String =
      if (isUnionAllOnly) requests.map(_.sql).mkString(" UNION ALL ")
      else {
        val rendered = requests.zipWithIndex.map {
          case (r, 0) => s"(${r.sqlWithoutCtes})"
          case (r, _) => s"(${r.sql})"
        }
        ctePrefix + rendered
          .zipAll(resolvedOperators.map(op => s" ${op.sql} "), "", "")
          .map { case (branch, op) => branch + op }
          .mkString
      }

    override def withoutNestedExplosion: MultiSearch = {
      this.copy(explodeNested = false, requests = requests.map(_.withoutNestedExplosion))
    }

    def update(): MultiSearch = this.copy(requests = requests.map(_.update()))

    override def validate(): Either[String, Unit] = {
      for {
        _ <- requests.map(_.validate()).filter(_.isLeft) match {
          case Nil    => Right(())
          case errors => Left(errors.map { case Left(err) => err }.mkString("\n"))
        }
        _ <-
          if (operators.isEmpty || operators.size == requests.size - 1) Right(())
          else
            Left(
              s"A set operation over ${requests.size} branches needs ${requests.size - 1} " +
              s"operators, got ${operators.size}"
            )
        // The grammar attaches a WITH clause to the FIRST SELECT only, so this can be reached by a
        // programmatic construction alone -- and it is refused rather than rendered, because the
        // parenthesised render would hoist branch 0's prefix and silently DROP this one.
        _ <- requests.zipWithIndex.drop(1).collectFirst { case (r, i) if r.hasCtes => i } match {
          case Some(i) =>
            Left(
              s"A WITH clause must precede the FIRST branch of a set operation; branch ${i + 1} " +
              "carries one. Move the common table expressions in front of the first SELECT."
            )
          case None => Right(())
        }
        _ <- MultiSearch.branchArity(requests)
        // ⚠️ No `branchTypes` here: it is a TYPE rule, asked once each branch's schema is attached
        // (`SearchApi.resolveWithSchema(MultiSearch)`), never when the statement is parsed (the
        // lead's ruling of 2026-10-05).
      } yield ()
    }

    lazy val sqlAggregations: ListMap[String, SQLAggregation] =
      ListMap(requests.flatMap(_.sqlAggregations).distinct: _*)

    lazy val fieldAliases: ListMap[String, String] =
      ListMap(requests.flatMap(_.fieldAliases).distinct: _*)
  }

  /** A node of [[MultiSearch.tree]]. Leaves are branch INDICES into `MultiSearch.requests`. */
  sealed trait SetOpNode

  case class SetOpLeaf(branch: Int) extends SetOpNode

  case class SetOpBranch(left: SetOpNode, operator: SetOperator, right: SetOpNode) extends SetOpNode

  object MultiSearch {

    /** Fold the flat list into the precedence tree: first every `INTERSECT [ALL]` pair, left to
      * right, then the remaining `UNION`/`EXCEPT` operators, left to right. Pure, total,
      * index-based.
      */
    private[query] def precedenceTree(branches: List[Int], ops: List[SetOperator]): SetOpNode = {
      val (nodes1, ops1) = ops
        .zip(branches.tail)
        .foldLeft((List[SetOpNode](SetOpLeaf(branches.head)), List[SetOperator]())) {
          case ((nodes, kept), (op, b)) if op.bindsTighter =>
            (nodes.init :+ SetOpBranch(nodes.last, op, SetOpLeaf(b)), kept)
          case ((nodes, kept), (op, b)) => (nodes :+ SetOpLeaf(b), kept :+ op)
        }
      ops1.zip(nodes1.tail).foldLeft(nodes1.head) { case (acc, (op, n)) => SetOpBranch(acc, op, n) }
    }

    /** The projection a branch DECLARES — `None` for a bare `SELECT *` (OPAQUE: its width is the
      * index mapping's, unknown here, and is never guessed).
      */
    private def declared(s: SingleSearch): Option[Seq[Field]] =
      if (s.select.fields.exists(f => f.identifier.name == "*" && f.identifier.functions.isEmpty))
        None
      else Some(s.select.fields)

    /** SQL-92 §7.10: every branch must project the same number of columns. Checked between the
      * DECLARING branches only.
      */
    private[query] def branchArity(requests: Seq[SingleSearch]): Either[String, Unit] = {
      val known = requests.zipWithIndex.flatMap { case (r, i) => declared(r).map(f => (i, f)) }
      known.headOption match {
        case None => Right(())
        case Some((i0, f0)) =>
          known.find(_._2.size != f0.size) match {
            case Some((i, f)) =>
              Left(
                s"Set operation branches must project the same number of columns: branch " +
                s"${i0 + 1} projects ${f0.size} (${f0.map(_.outputName).mkString(", ")}), branch " +
                s"${i + 1} projects ${f.size} (${f.map(_.outputName).mkString(", ")})"
              )
            case None => Right(())
          }
      }
    }

    /** The type of ONE position of a set operation -- a column, a field of a struct, the element of
      * a list -- as the relational engine types it: ONE rule at every depth ([[typeNode]], the
      * lead's rules of 2026-10-07).
      *
      * @param sqlType
      *   the position's type, the families DuckDB does not tell apart folded (`KEYWORD`, `TEXT` and
      *   `CHAR` are `VARCHAR`, a `DATETIME` a `TIMESTAMP`); a list's is `ARRAY<its element's
      *   type>`; `ANY` where it is not known (no schema), `NULL` for a `NULL` literal, `NUMERIC` /
      *   `TEMPORAL` for a number / a temporal of unknown width
      * @param fields
      *   a `STRUCT`'s or a `GEO_POINT`'s fields, in DuckDB's order ([[StructField]]) -- a
      *   `GEO_POINT` is `STRUCT(lat DOUBLE, lon DOUBLE)`; empty for any other type, and for a
      *   `STRUCT` whose fields are not known, whose values are then answered as read
      * @param element
      *   a list's element type -- a list of objects' carrying their fields; `None` for any other
      *   type
      * @param format
      *   a BRANCH's date FIELD's mapping `format` -- its own (`yyyy/MM/dd`, `epoch_second`, ...),
      *   else Elasticsearch's default ([[TemporalLiterals.DefaultDateFormat]]) -- by which core
      *   reads its values where they convert, as the Elasticsearch major reads them; `None` for a
      *   computed value, for any other type, and on a column's [[SetOperationColumn.result]], which
      *   no field decides
      */
    final case class SetOperationType(
      sqlType: SQLType,
      fields: Seq[StructField] = Nil,
      element: Option[SetOperationType] = None,
      format: Option[String] = None
    )

    object SetOperationType {

      /** A `GEO_POINT` to the relational engine: `STRUCT(lat DOUBLE, lon DOUBLE)`. */
      lazy val GeoPoint: SetOperationType =
        SetOperationType(SQLTypes.GeoPoint, StructField.GeoPoint)
    }

    /** One field of a `STRUCT` or a `GEO_POINT` position: its name and its type, at every depth. */
    final case class StructField(name: String, valueType: SetOperationType) {
      def sqlType: SQLType = valueType.sqlType
      def fields: Seq[StructField] = valueType.fields
    }

    object StructField {

      /** A field of a scalar type. */
      def apply(name: String, sqlType: SQLType): StructField =
        StructField(name, SetOperationType(sqlType))

      /** A `GEO_POINT`'s fields: `lat` and `lon`, two `DOUBLE`s. */
      lazy val GeoPoint: Seq[StructField] =
        Seq(StructField("lat", SQLTypes.Double), StructField("lon", SQLTypes.Double))
    }

    /** One column of a set operation, typed by the lead's rules of 2026-10-07 ([[typeNode]]) -- the
      * type DuckDB 1.5.5 gives it where DuckDB gives one, the relational engine that runs `UNION`,
      * `INTERSECT` and `EXCEPT` being DuckDB; `VARCHAR` where it gives none; a refusal only where
      * the relational engine fails -- at the column and at every depth inside it. The contract read
      * by core's `UNION ALL` and by the relational engine (arrow):
      *
      * @param result
      *   the column's type, at every depth ([[SetOperationType]])
      * @param branches
      *   each branch's type at this column, by branch index, at every depth; `None` for a branch
      *   that projects `*`, which declares no projection
      */
    final case class SetOperationColumn(
      result: SetOperationType,
      branches: Seq[Option[SetOperationType]]
    ) {

      def resultType: SQLType = result.sqlType

      def branchTypes: Seq[Option[SQLType]] = branches.map(_.map(_.sqlType))

      def fields: Seq[StructField] = result.fields

      /** Whether the branches' values change class to reach [[result]]: when a branch's type
        * differs from it at the column or anywhere inside ([[SetOperationColumn.converts]]) --
        * never for a column whose branches already agree (a `NULL` literal aside), the
        * overwhelmingly common case, which pays nothing; never for a type that is not known, nor
        * beside a `SELECT *` branch, whose values are not typed here. A column of points always
        * converts: every point, stored as an object, a text, an array, a geohash or a WKT `POINT`,
        * becomes `{lat, lon}`.
        */
      lazy val converts: Boolean =
        branches.forall(_.isDefined) && (result.sqlType == SQLTypes.GeoPoint ||
        SetOperationColumn.converts(result, branches.flatten))
    }

    object SetOperationColumn {

      /** The scalar types a value is converted to: every one a position can REACH from branches of
        * different types. `DATE`, `TIME` and `BOOLEAN` are reached only by branches of that same
        * type (a `NULL` aside), so a value never needs converting to them.
        */
      private[query] val Converted: Set[SQLType] = Set(
        SQLTypes.Varchar,
        SQLTypes.Double,
        SQLTypes.Real,
        SQLTypes.BigInt,
        SQLTypes.Int,
        SQLTypes.SmallInt,
        SQLTypes.TinyInt,
        SQLTypes.Timestamp,
        SQLTypes.VarBinary
      )

      /** Whether the values at ONE position -- a column, a field, an element -- convert: when a
        * branch's type there differs from `result`, at that position or inside it. Then EVERY
        * branch's value there is converted, recursively; a position whose branches all agree keeps
        * its values as read. A point is a point: two `GEO_POINT`s agree.
        */
      def converts(result: SetOperationType, branches: Seq[SetOperationType]): Boolean =
        branches.exists(differs(_, result))

      private def differs(branch: SetOperationType, result: SetOperationType): Boolean =
        if (branch.sqlType == SQLTypes.Null) false
        else
          result.sqlType match {
            case SQLTypes.Any | SQLTypes.GeoPoint => false
            case SQLTypes.Struct =>
              result.fields.nonEmpty && (branch.sqlType == SQLTypes.GeoPoint ||
              branch.fields.map(_.name) != result.fields.map(_.name) ||
              branch.fields.zip(result.fields).exists { case (b, r) =>
                differs(b.valueType, r.valueType)
              })
            case SQLTypes.Array(_) =>
              (branch.element, result.element) match {
                case (Some(b), Some(r)) => differs(b, r)
                case _                  => false
              }
            case scalar => branch.sqlType != scalar && Converted.contains(scalar)
          }

      /** Each branch's type at the field `name` of a struct position, matched whatever its case --
        * `None` for a branch that has no such field, whose value there is NULL.
        */
      def fieldTypes(
        branches: Seq[Option[SetOperationType]],
        name: String
      ): Seq[Option[SetOperationType]] =
        branches.map(_.flatMap(_.fields.find(_.name.equalsIgnoreCase(name)).map(_.valueType)))

      /** Each branch's element type at a list position. */
      def elementTypes(branches: Seq[Option[SetOperationType]]): Seq[Option[SetOperationType]] =
        branches.map(_.flatMap(_.element))
    }

    /** One NODE of a set operation as DuckDB types it ([[columnTree]]): a run of one union kind, or
      * the two sides of an `INTERSECT [ALL]` or an `EXCEPT [ALL]`, with the type it gives each
      * column. The contract read by the relational engine (arrow), which types each node of its own
      * statement the same way:
      *
      * @param operator
      *   the node's operator: the run's union kind (`UNION` is `UNION ALL`, `UNION_DISTINCT`
      *   `UNION`), or `INTERSECT [ALL]` / `EXCEPT [ALL]`
      * @param operands
      *   the node's operands in text order: `Left(i)` the branch of index `i`, `Right(node)` a
      *   subtree -- a run holds every one of its operands, an `INTERSECT` or an `EXCEPT` its two
      *   sides
      * @param columns
      *   the type the node gives each column, at every depth and with no date format, as
      *   [[SetOperationColumn.result]] holds it: a `STRUCT`'s merged fields in DuckDB's order;
      *   `ANY` where it is not known, and for a column no branch under the node declares
      * @param untyped
      *   per column: whether DuckDB 1.5.5 gives the node NO type there, at the column or at any
      *   field or element inside it -- a `VARBINARY` beside a number, a temporal or a `BOOLEAN`,
      *   with a text or not, a `TIME` beside a date or a number -- which the rules answer as
      *   `VARCHAR` ([[typeNode]]): the relational engine then casts each operand of the node to
      *   [[columns]] itself, since DuckDB would fail on it
      */
    final case class SetOperationNode(
      operator: SetOperator,
      operands: Seq[Either[Int, SetOperationNode]],
      columns: Seq[SetOperationType],
      untyped: Seq[Boolean]
    )

    /** DuckDB's numeric lattice over core's types: a `BOOLEAN` reads as 1 / 0 beside any number,
      * and the wider type wins (`INTEGER` with `BIGINT` is `BIGINT`, with `REAL` is `REAL`, with
      * `DOUBLE` is `DOUBLE`). MEASURED on DuckDB 1.5.5, every pair.
      */
    private val numberRank: Map[SQLType, Int] = Map(
      SQLTypes.Boolean  -> 0,
      SQLTypes.TinyInt  -> 1,
      SQLTypes.SmallInt -> 2,
      SQLTypes.Int      -> 3,
      SQLTypes.BigInt   -> 4,
      SQLTypes.Real     -> 5,
      SQLTypes.Double   -> 6
    )

    /** A `DATE` or a `TIMESTAMP`: the types rule 1 refuses beside a number ([[typeNode]]). */
    private def dateCarrying(t: SQLType): Boolean = t == SQLTypes.Date || t == SQLTypes.Timestamp

    /** A number of any width -- `NUMERIC`, a number of unknown width, included -- or a `BOOLEAN`,
      * the bottom of DuckDB's numeric lattice.
      */
    private def numberOrBoolean(t: SQLType): Boolean =
      t == SQLTypes.Numeric || numberRank.contains(t)

    /** An `ARRAY`, a `STRUCT` or a `GEO_POINT` (a `STRUCT` to the relational engine): a type no
      * other type is cast to ([[typeNode]]).
      */
    private def nested(t: SQLType): Boolean =
      t match {
        case SQLTypes.Array(_) | SQLTypes.Struct | SQLTypes.GeoPoint => true
        case _                                                       => false
      }

    /** The type a branch's column has for a set operation, before the text types fold to `VARCHAR`:
      * the type the item is DECLARED with (`ComparisonRule.declaredTypeOf`: a `DATE` column is a
      * `DATE` although Painless reads a `TIMESTAMP`), with DuckDB's reading of a whole number
      * literal -- an `INTEGER` when it fits one, as `SELECT 1` is.
      */
    private def declaredOperandType(field: Field): SQLType =
      declaredOperandType(field.identifier)

    private def declaredOperandType(id: Identifier): SQLType = {
      if (id.name.isEmpty)
        id.functions match {
          case (l: LongValue) :: Nil if l.value.isValidInt => SQLTypes.Int
          case _                                           => ComparisonRule.declaredTypeOf(id)
        }
      else ComparisonRule.declaredTypeOf(id)
    }

    /** A scalar declared type with the type families DuckDB does not tell apart folded: `KEYWORD`,
      * `TEXT` and `CHAR` are `VARCHAR`, a `DATETIME` is a `TIMESTAMP`.
      */
    private def unionOperandType(declared: SQLType): SQLType =
      declared match {
        case t if t.isText     => SQLTypes.Varchar
        case SQLTypes.Char     => SQLTypes.Varchar
        case SQLTypes.DateTime => SQLTypes.Timestamp
        case other             => other
      }

    /** The type DuckDB 1.5.5 gives two non-NULL, non-text, non-nested branch types together, or
      * `None` when it gives them none: a temporal beside a number or a `BOOLEAN`, a `TIME` beside a
      * `DATE` or a `TIMESTAMP`, a `VARBINARY` beside another type. `NUMERIC` and `TEMPORAL` (a
      * number or a temporal of unknown width) join their own family.
      */
    private def joinTypes(a: SQLType, b: SQLType): Option[SQLType] =
      if (a == b) Some(a)
      else
        (numberRank.get(a), numberRank.get(b)) match {
          case (Some(x), Some(y)) => Some(if (x >= y) a else b)
          case _ =>
            if (numberOrBoolean(a) && numberOrBoolean(b))
              // a number of unknown width is a DOUBLE beside a DOUBLE, the top of the lattice
              Some(
                if (a == SQLTypes.Double || b == SQLTypes.Double) SQLTypes.Double
                else SQLTypes.Numeric
              )
            else if (
              (a == SQLTypes.Temporal && b.isTemporal) || (b == SQLTypes.Temporal && a.isTemporal)
            )
              // a temporal of unknown kind is never refused beside another temporal
              Some(SQLTypes.Temporal)
            else if (dateCarrying(a) && dateCarrying(b)) Some(SQLTypes.Timestamp)
            else None
        }

    /** One operand of a node at one position: a branch, or a subtree of the operator tree -- the
      * branch that decides its type, the one a refusal names, with the item and the type it is
      * declared with -- and its type THERE: the column's, or, inside, a field's or an element's.
      */
    private final case class Operand(
      branch: Int,
      field: Field,
      declared: SQLType,
      valueType: SetOperationType
    ) {
      def folded: SQLType = valueType.sqlType
      def at(t: SetOperationType): Operand = copy(valueType = t)
    }

    private def operandOf(branch: Int, field: Field): Operand =
      Operand(
        branch,
        field,
        projectedType(field.identifier, declaredOperandType(field)),
        identifierType(field.identifier)
      )

    /** SCHEMA-17 (A-181) -- whether the projection item `id` is a sub-path under a list of objects:
      * a bare column (no function, no UNNEST element field) some ancestor of which is declared
      * `ARRAY<STRUCT>` (`Column.underListOfObjects`), mapped `object` or `nested` alike. Its cell
      * holds the values the list's objects hold -- Elasticsearch's `obj.a` = [5, 50] for `obj: [{a:
      * 5}, {a: 50}]` --, so the item is typed AND read as a list ([[projectedType]]). THE one
      * decision: the result schema, the set-operation positions, a derived table's columns and the
      * hit reader (`HitReading`) read it, never a second rule. A GROUP BY key, a filter operand and
      * an UNNEST element field (`i.p`) stay scalar: they never read it.
      */
    private[elastic] def listedPath(id: Identifier): Boolean =
      id match {
        case g: GenericIdentifier =>
          g.functions.isEmpty && !g.nested && g.col.exists(_.underListOfObjects)
        case _ => false
      }

    /** SCHEMA-17 (A-181) -- the type the projection item `id`, declared `declared`, holds: a list
      * of its type where it is a sub-path under a list of objects ([[listedPath]]), flattened as
      * Elasticsearch indexes the path -- a leaf declared `ARRAY<X>` stays `ARRAY<X>`, never a list
      * of lists --; `declared` anywhere else.
      */
    private def projectedType(id: Identifier, declared: SQLType): SQLType =
      if (!listedPath(id)) declared
      else
        declared match {
          case list: SQLArray => list
          case one            => SQLTypes.Array(one)
        }

    /** The operand of `field`, an item of the statement `s` (SCHEMA-6 A-27): a GROUP BY key of `s`
      * is typed by its key's type ([[bucketType]]: X for an `ARRAY<X>` column, Elasticsearch
      * buckets the elements), declared and value type alike; every other item as [[operandOf]].
      */
    private def operandOf(branch: Int, field: Field, s: SingleSearch): Operand =
      if (isGroupByKey(s, field)) {
        val key = identifierType(field.identifier, element = true)
        Operand(branch, field, SQLTypeUtils.operandType(declaredOperandType(field)), key)
      } else operandOf(branch, field)

    /** Whether `field` is a GROUP BY key of `s` (SCHEMA-6 A-27): the bucket its identifier resolves
      * to ([[SingleSearch.keyedBucketFor]], the lookup that attaches it) is a GROUP BY level --
      * never a window's PARTITION BY level, an aggregate or a window item.
      */
    private def isGroupByKey(s: SingleSearch, field: Field): Boolean =
      s.groupBy.isDefined && !field.isAggregation && !field.identifier.hasWindow &&
      s.keyedBucketFor(field.identifier).exists(_.groupByKey)

    /** The type of ONE identifier as a set operation types a projection item of it: its declared
      * type ([[declaredOperandType]]) at every depth, a bare column's date format included
      * ([[positionType]]); a sub-path under a list of objects a list of it (SCHEMA-17 A-181,
      * [[projectedType]]). An aggregation level's key (`element`) is the element a terms
      * aggregation buckets, never a list.
      */
    private def identifierType(id: Identifier, element: Boolean = false): SetOperationType = {
      val column = id match {
        case g: GenericIdentifier if g.functions.isEmpty => g.col
        case _                                           => None
      }
      val declared = declaredOperandType(id)
      positionType(
        if (element) SQLTypeUtils.operandType(declared) else projectedType(id, declared),
        column
      )
    }

    /** SCHEMA-2b (B2) -- the type of the key of the aggregation level `b` (a GROUP BY level, a
      * window's PARTITION BY): the type a projection item of its identifier has ([[fieldType]]), so
      * the key of a selected level and its column are typed by ONE rule (#292).
      *
      * SCHEMA-6 (D7): an `ARRAY<X>` column's key is an X -- a terms aggregation buckets each
      * element -- and a GROUP BY key item is typed by this rule (A-27). A window level reads
      * [[partitionType]].
      */
    private[elastic] def bucketType(b: Bucket): SetOperationType =
      identifierType(b.identifier, element = true)

    /** The type of the key of a window's PARTITION BY level `b`, read by every window-level
      * consumer: [[bucketType]]. TF-2d (D5, A-1, A-5) -- a level whose column is declared `ARRAY`
      * (SCHEMA-6 A-28 read it as read, `ANY`) is refused by `SingleSearch.validateResolved`
      * ([[listLevelRefusal]]) before any reader runs, and with no schema attached no column is
      * declared one.
      */
    private[elastic] def partitionType(b: Bucket): SetOperationType = bucketType(b)

    /** Whether the column of the aggregation level `b` is declared `ARRAY` (SCHEMA-6 A-28): R1's
      * decision for a declared list ([[listLevelRefusal]]).
      */
    private[elastic] def arrayLevel(b: Bucket): Boolean =
      declaredOperandType(b.identifier).isInstanceOf[SQLArray]

    /** TF-2d (D5, R1; reverses SCHEMA-6 A-28) -- why the window PARTITION BY level `b` has no
      * faithful Elasticsearch key, when its key is a LIST as projected: Elasticsearch puts a
      * document in the partition of each of its values, where SQL partitions it by the whole list.
      *   - a column declared `ARRAY` ([[arrayLevel]], refused by declaration, A-5);
      *   - a field under a list of objects ([[listedPath]], `object` or `nested` alike, A-181),
      *     which [[arrayLevel]] does not see. `None` for any other level. The 400 names the level
      *     and its declaration.
      */
    private[elastic] def listLevelRefusal(b: Bucket): Option[String] = {
      val id = b.identifier
      // built only for a refused level
      def partition = s"PARTITION BY ${id.sql} is not supported"
      def why =
        "and Elasticsearch partitions a document by each of its values where SQL partitions it " +
        "by the whole list."
      if (arrayLevel(b))
        Some(
          s"$partition: the column is declared ${declaredOperandType(id).typeId}, $why Partition " +
          s"by a scalar column, or group the elements with GROUP BY ${id.sql}."
        )
      else if (listedPath(id)) {
        val list = id match {
          case g: GenericIdentifier => g.col.flatMap(listAncestorOf).map(fullPath)
          case _                    => None
        }
        Some(
          s"$partition: the column is a field of the list of objects ${list.getOrElse(id.sql)}, " +
          s"$why Partition by a scalar column."
        )
      } else None
    }

    /** The nearest ancestor of `c` that is a list of objects (`Column.listOfObjects`). */
    private def listAncestorOf(c: Column): Option[Column] =
      c.struct.flatMap(p => if (p.listOfObjects) Some(p) else listAncestorOf(p))

    /** The dotted path of `c` from its table's top level, through the ancestors `update` links. */
    private[elastic] def fullPath(c: Column): String =
      c.struct.fold(c.name)(p => s"${fullPath(p)}.${c.name}")

    /** The key type of the aggregation level `b` of `s`: a GROUP BY level's [[bucketType]], a
      * window level's [[partitionType]] (SCHEMA-6 A-28).
      */
    private[elastic] def levelType(s: SingleSearch, b: Bucket): SetOperationType =
      if (s.groupBy.exists(_.buckets.exists(_ eq b))) bucketType(b) else partitionType(b)

    /** SCHEMA-2 (D1) -- the type of ONE projection item, as a set operation types its position
      * ([[positionType]]): the result schema of a statement and the typing of its set-operation
      * positions are this one rule (#292), never two. An item of no statement (a FROM-less one).
      */
    private[elastic] def fieldType(field: Field): SetOperationType =
      operandOf(0, field).valueType

    /** [[fieldType]] of an item of the statement `s`: a GROUP BY key of `s` has its key's type
      * (SCHEMA-6 A-27).
      */
    private[elastic] def fieldType(field: Field, s: SingleSearch): SetOperationType =
      operandOf(0, field, s).valueType

    /** SCHEMA-2 (D1) -- each item a statement DECLARES with its type ([[fieldType]]); `None` for a
      * statement that projects a bare `*`, whose width is its mapping's.
      */
    private[elastic] def projectionTypes(s: SingleSearch): Option[Seq[(Field, SetOperationType)]] =
      declared(s).map(_ => s.select.fieldsWithComputedAliases.map(f => f -> fieldType(f, s)))

    /** SCHEMA-2 (D1) -- a mapped column's type, as [[positionType]] types it: `SELECT *`'s columns.
      */
    private[elastic] def columnType(c: Column): SetOperationType =
      positionType(c.dataType, Some(c))

    /** SCHEMA-6 (D10) -- the column `name` of type `t`: the inverse of [[columnType]]
      * (`columnType(columnOf(n, t)) == t`), so a derived table's column -- typed by the projection
      * item of its body ([[fieldType]]) -- types an outer reference to it by the same rule. A
      * `STRUCT`'s fields and a list of objects' element fields are its sub-fields, a temporal's
      * date format its `format` option; a temporal of no format (an aggregate's) reads
      * Elasticsearch's default one, as a mapped date does.
      */
    private[elastic] def columnOf(name: String, t: SetOperationType): Column = {
      def formatted(of: SetOperationType): ListMap[String, Value[_]] =
        of.format.fold(ListMap.empty[String, Value[_]])(spec =>
          ListMap("format" -> StringValue(spec))
        )
      t.sqlType match {
        case SQLTypes.GeoPoint => Column(name, SQLTypes.GeoPoint)
        case SQLTypes.Struct =>
          Column(
            name,
            SQLTypes.Struct,
            multiFields = t.fields.map(f => columnOf(f.name, f.valueType)).toList
          )
        case array: SQLArray =>
          val element = t.element.getOrElse(SetOperationType(array.elementType))
          Column(
            name,
            array,
            multiFields = element.fields
              .filterNot(_ => element.sqlType == SQLTypes.GeoPoint)
              .map(f => columnOf(f.name, f.valueType))
              .toList,
            options = formatted(element)
          )
        case scalar => Column(name, scalar, options = formatted(t))
      }
    }

    /** A declared type as a set operation types it, built once at every depth: a scalar folded
      * ([[unionOperandType]]); a list with its element's type; a `STRUCT` with its fields -- its
      * column's, read from the schema, in the column's order ([[fieldsOf]]) -- a list of objects'
      * element too; a `GEO_POINT` as `{lat, lon}`. A `STRUCT` whose column is not known has no
      * fields.
      */
    private def positionType(declared: SQLType, column: Option[Column]): SetOperationType =
      declared match {
        case SQLTypes.GeoPoint => SetOperationType.GeoPoint
        case SQLTypes.Struct   => SetOperationType(SQLTypes.Struct, fieldsOf(column))
        case SQLTypes.Array(element) =>
          val e = positionType(element, column)
          SetOperationType(SQLTypes.Array(e.sqlType), element = Some(e))
        case scalar =>
          SetOperationType(
            unionOperandType(scalar),
            format =
              if (scalar.isTemporal)
                column.map(
                  app.softnetwork.elastic.sql.query.TemporalLiterals.FieldFormat.of(_).spec
                )
              else None
          )
      }

    /** A type as a column's RESULT holds it: no field decides it, so no date format. */
    private def resultOf(t: SetOperationType): SetOperationType =
      t.copy(
        fields = t.fields.map(f => f.copy(valueType = resultOf(f.valueType))),
        element = t.element.map(resultOf),
        format = None
      )

    /** A `STRUCT` column's fields in its column's order (SCHEMA-6 D9): the order it DECLARED them
      * in when it carries `_meta.field_order`, else its mapping's (`IndexField.apply`).
      */
    private def fieldsOf(column: Option[Column]): Seq[StructField] =
      column.toSeq.flatMap(_.multiFields).map { c =>
        StructField(c.name, positionType(c.dataType, Some(c)))
      }

    /** Two operands a node refuses, in branch order, at one position: `path` names it -- empty for
      * the column, the field's path inside it (`p.c` for the field `c` of the field `p`).
      */
    private final case class Conflict(a: Operand, b: Operand, path: Seq[String])

    private def conflict(a: Operand, b: Operand, path: Seq[String]): Conflict =
      if (a.branch <= b.branch) Conflict(a, b, path) else Conflict(b, a, path)

    /** The type of one node at one position ([[typeNode]]): the operand that decides it, and
      * whether DuckDB 1.5.5 gives the node NO type there -- at the position or at any field or
      * element inside it -- which the rules answer as `VARCHAR`.
      */
    private final case class NodeType(operand: Operand, untyped: Boolean)

    private def typed(operand: Operand): NodeType = NodeType(operand, untyped = false)

    /** Nested operands -- lists, structs, points -- typed together, every operand of a node at
      * once, by the SAME rule as a column ([[typeNode]]): lists by their elements; structs and
      * points by their fields, merged as DuckDB 1.5.5 merges them (MEASURED): every field of every
      * operand in the order it first appears (`STRUCT(lat, lon)` beside `STRUCT(a, b)` is
      * `STRUCT(lat, lon, a, b)`), a field several of them have, matched whatever its case, keeping
      * its first name and typed over all of them at once; points alone stay a `GEO_POINT`. A list
      * beside a struct is refused, as a list's element or a field the rule refuses is -- an element
      * named by its lists.
      */
    private def nestedNode(
      operands: Seq[Operand],
      path: Seq[String]
    ): Either[Conflict, NodeType] = {
      val (lists, structs) = operands.partition(o => !structLike(o.folded))
      if (lists.nonEmpty && structs.nonEmpty) Left(conflict(lists.head, structs.head, path))
      else if (structs.isEmpty) {
        val elements =
          lists.map(o => o.at(o.valueType.element.getOrElse(SetOperationType(SQLTypes.Any))))
        typeNode(elements, path) match {
          case Right(NodeType(e, untyped)) =>
            Right(
              NodeType(
                lists.head
                  .at(SetOperationType(SQLTypes.Array(e.folded), element = Some(e.valueType))),
                untyped
              )
            )
          case Left(Conflict(a, b, at)) if at == path =>
            // a list's elements refused: the lists are named, with their types
            def list(o: Operand) = lists.find(_.branch == o.branch).getOrElse(o)
            Left(conflict(list(a), list(b), path))
          case Left(refused) => Left(refused)
        }
      } else if (structs.forall(_.folded == SQLTypes.GeoPoint)) Right(typed(structs.head))
      // a STRUCT whose fields are not known has nothing to merge: the position's fields are not
      // known either
      else if (structs.exists(_.valueType.fields.isEmpty))
        Right(typed(structs.head.at(SetOperationType(SQLTypes.Struct))))
      else {
        val names = structs.flatMap(_.valueType.fields.map(_.name)).foldLeft(Vector.empty[String]) {
          (seen, name) => if (seen.exists(_.equalsIgnoreCase(name))) seen else seen :+ name
        }
        names
          .foldLeft[Either[Conflict, (Vector[StructField], Boolean)]](
            Right((Vector.empty, false))
          ) {
            case (Right((merged, untyped)), name) =>
              val having = structs.flatMap { o =>
                o.valueType.fields.find(_.name.equalsIgnoreCase(name)).map(f => o.at(f.valueType))
              }
              typeNode(having, path :+ name).map(t =>
                (merged :+ StructField(name, t.operand.valueType), untyped || t.untyped)
              )
            case (refused, _) => refused
          }
          .map { case (fields, untyped) =>
            NodeType(structs.head.at(SetOperationType(SQLTypes.Struct, fields)), untyped)
          }
      }
    }

    private def structLike(t: SQLType): Boolean = t == SQLTypes.Struct || t == SQLTypes.GeoPoint

    /** The type of ONE node at ONE position -- every operand of a `UNION ALL`, of a run of one
      * union kind, or the two sides of an `INTERSECT` or an `EXCEPT`, at a column, a struct's field
      * or a list's element alike: ONE rule at every depth -- as the operand that decides it, its
      * type the node's; or, `Left`, the two operands the node refuses, at `path`.
      *
      * The lead's rules of 2026-10-07, which refuse only what fails when the statement runs
      * (MEASURED through arrow, the relational engine, statement by statement):
      *
      *   - REFUSED, a NESTED type beside another type: an `ARRAY`, a `STRUCT` or a `GEO_POINT`
      *     beside a type other than its own -- text included, which the relational engine casts to
      *     a list or a struct only when it spells one. Lists are typed by their elements, structs
      *     and points by their fields, each by this same rule ([[nestedNode]]).
      *   - REFUSED, a DATE beside a NUMBER: a `DATE` or a `TIMESTAMP` beside a `BOOLEAN` or a
      *     number of any width, in either order (DuckDB's `Unimplemented type for cast (INTEGER ->
      *     DATE)`), in a node with neither a text nor a `VARBINARY` operand: either makes the node
      *     text, a `VARBINARY` being its base64 text to the relational engine.
      *   - ANSWERED, everything else: the type DuckDB gives the node where it gives one (the widest
      *     number, a `TIMESTAMP` for a `DATE` beside a `TIMESTAMP`, `VARCHAR` beside text,
      *     `VARBINARY` for a `VARBINARY` beside text only, the type every operand shares), and
      *     `VARCHAR` where it gives none -- a `VARBINARY` beside a number, a temporal or a
      *     `BOOLEAN`, a `TIME` beside a date or a number -- every value then spelled as text.
      *
      * The type does not depend on the operands' order. A node whose type is not known (`ANY`)
      * refuses nothing; a `NULL` literal takes the others' type. The answer says, beside the type,
      * whether DuckDB gives the node none there, at the position or at any field or element inside
      * ([[NodeType.untyped]]): every `VARCHAR` of the last rule where DuckDB gives none -- also a
      * text beside a `VARBINARY` and another type, which DuckDB makes a `BLOB` it then cannot cast
      * the other type to.
      */
    private def typeNode(operands: Seq[Operand], path: Seq[String]): Either[Conflict, NodeType] =
      operands.find(_.folded == SQLTypes.Any) match {
        case Some(unknown) => Right(typed(unknown))
        case None =>
          val valued = operands.filterNot(_.folded == SQLTypes.Null)
          valued.headOption match {
            case None => Right(typed(operands.head))
            case Some(first) =>
              valued.find(o => nested(o.folded)) match {
                case Some(list) =>
                  // a nested type beside its own family only
                  valued.find(o => !nested(o.folded)) match {
                    case Some(other) => Left(conflict(list, other, path))
                    case None        => nestedNode(valued, path)
                  }
                case None =>
                  valued.find(_.folded == SQLTypes.Varchar) match {
                    case Some(text) =>
                      // DuckDB: a BLOB beside text is a BLOB, each text value cast to bytes; text
                      // beside any other mix is VARCHAR
                      val others = valued.filterNot(_.folded == SQLTypes.Varchar)
                      if (others.nonEmpty && others.forall(_.folded == SQLTypes.VarBinary))
                        Right(typed(others.head))
                      else
                        // a BLOB beside another type besides the text: DuckDB gives the node no
                        // type (MEASURED), VARCHAR untyped
                        Right(
                          NodeType(
                            text,
                            untyped = others.exists(_.folded == SQLTypes.VarBinary)
                          )
                        )
                    case None =>
                      val binary = valued.exists(_.folded == SQLTypes.VarBinary)
                      (
                        if (binary) None
                        else commonType(valued.filter(o => dateCarrying(o.folded))),
                        commonType(valued.filter(o => numberOrBoolean(o.folded)))
                      ) match {
                        case (Some(date), Some(number)) => Left(conflict(date, number, path))
                        case _                          =>
                          // every pair must have a common type, so the order cannot change it
                          val joined =
                            if (
                              valued
                                .combinations(2)
                                .forall(pair =>
                                  joinTypes(pair.head.folded, pair(1).folded).isDefined
                                )
                            ) commonType(valued)
                            else None
                          // DuckDB gives the node no type: VARCHAR, the node UNTYPED
                          Right(
                            joined.fold(
                              NodeType(first.at(SetOperationType(SQLTypes.Varchar)), untyped = true)
                            )(typed)
                          )
                      }
                  }
              }
          }
      }

    /** DuckDB's common type of non-NULL, non-text `operands`, as the operand that decides it -- the
      * first one with the widest type -- or `None` when two of them have none ([[joinTypes]]).
      */
    private def commonType(operands: Seq[Operand]): Option[Operand] =
      operands.headOption.flatMap { first =>
        operands.tail.foldLeft[Option[Operand]](Some(first)) {
          case (Some(acc), e) =>
            joinTypes(acc.folded, e.folded).map(joined =>
              (if (joined == acc.folded) acc else e).at(SetOperationType(joined))
            )
          case (none, _) => none
        }
      }

    /** SCHEMA-7 (D6) -- the type the set-operation lattice ([[typeNode]], ONE node of every member,
      * the #420 rules) gives values of the types `members` together, for the merge of an index
      * pattern's fields (`schema.mergedSchema`): the index of the member that decides it and the
      * type -- the node's RESULT, a VARCHAR DuckDB gives no type to included --; `None` when the
      * lattice refuses them. No second lattice: the merge and the set operations read this one.
      */
    private[elastic] def latticeType(
      members: Seq[SetOperationType]
    ): Option[(Int, SetOperationType)] =
      if (members.isEmpty) None
      else
        typeNode(
          members.zipWithIndex.map { case (t, i) =>
            Operand(i, Field(Identifier(s"member$i")), t.sqlType, t)
          },
          Nil
        ).toOption.map(node => (node.operand.branch, node.operand.valueType))

    /** SCHEMA-7 (D6) -- whether the plain hit reader reads every value of a field of type `member`
      * as a value of type `merged`: the conversions it performs, no other -- any scalar but a
      * `VARBINARY` to a VARCHAR (its text), a number to a number at least as wide (never a BOOLEAN:
      * kept as stored under a number), a DATE to a TIMESTAMP, a type to itself; a date only under
      * the SAME format, the one the merged field is read by.
      */
    private[elastic] def readsInto(member: SetOperationType, merged: SetOperationType): Boolean =
      (member.sqlType, merged.sqlType) match {
        case (SQLTypes.VarBinary, SQLTypes.Varchar) => false
        case (m, SQLTypes.Varchar)                  => !nested(m) && m != SQLTypes.Any
        case (m, t) if m.isTemporal || t.isTemporal =>
          (m == t || (m == SQLTypes.Date && t == SQLTypes.Timestamp)) &&
            member.format == merged.format
        case (m, t) if m == t => member.fields == merged.fields && member.element == merged.element
        case (m, t) =>
          (numberRank.get(m), numberRank.get(t)) match {
            case (Some(a), Some(b)) => m != SQLTypes.Boolean && a <= b
            case _                  => false
          }
      }

    /** The refusal of column `position`, naming the two operands a node refuses there: at the
      * column, by the type each is declared with; inside it, by the field's path and its type
      * there.
      */
    private def refusal(position: Int, refused: Conflict): String = {
      val Conflict(a, b, path) = refused
      def side(o: Operand): String =
        if (path.isEmpty) s"branch ${o.branch + 1} '${o.field.outputName}' is ${o.declared.typeId}"
        else
          s"branch ${o.branch + 1} '${o.field.outputName}' field '${path.mkString(".")}' is " +
          o.folded.typeId
      s"Set operation branches must project compatible types at column ${position + 1}: " +
      side(a) + ", " + side(b)
    }

    /** The type of each column of a `UNION ALL`, position by position over the declaring branches
      * -- every branch one node ([[typeNode]]): `columnTypes(requests, operators)` with `UNION ALL`
      * everywhere -- or, `Left`, the column refused and why, by name.
      *
      * DuckDB's types, MEASURED pair by pair over core's types: a column takes the WIDEST type of
      * its branches in the numeric lattice (`BOOLEAN` < `TINYINT` < `SMALLINT` < `INTEGER` <
      * `BIGINT` < `REAL` < `DOUBLE`); a `DATE` beside a `TIMESTAMP` is a `TIMESTAMP`; a text branch
      * makes the column `VARCHAR` whatever the others are, even two the column could not otherwise
      * combine (`d UNION ALL n UNION ALL '1'`); a `VARBINARY` beside text makes a `VARBINARY`
      * column (DuckDB's `BLOB`); a `NULL` literal takes the others' type. Where DuckDB gives no
      * type, the column is `VARCHAR` -- and a date beside a number, or a nested type beside
      * another, is refused ([[typeNode]]). Each branch's value is then converted from ITS type to
      * the column's, never through an intermediate one: `d UNION ALL ts UNION ALL 'x'` spells `d`
      * as a date, not as a midnight timestamp.
      */
    private[elastic] def columnTypes(
      requests: Seq[SingleSearch]
    ): Either[String, Seq[SetOperationColumn]] =
      columnTypes(requests, Nil)

    /** The operator tree as DuckDB types it: [[precedenceTree]] -- `INTERSECT [ALL]` first, then
      * left to right -- with every run of ONE union kind (`UNION ALL` after `UNION ALL`, or `UNION`
      * after `UNION`) typed as one node, and every other operator typing its two sides.
      */
    private sealed trait TypingNode
    private final case class TypingLeaf(branch: Int) extends TypingNode
    private final case class TypingRun(operator: SetOperator, children: Seq[TypingNode])
        extends TypingNode

    private def typingTree(node: SetOpNode): TypingNode =
      node match {
        case SetOpLeaf(branch) => TypingLeaf(branch)
        case SetOpBranch(left, operator, right) =>
          def flattened(child: SetOpNode): Seq[TypingNode] =
            child match {
              case SetOpBranch(l, inner, r)
                  if inner == operator && (operator == UNION || operator == UNION_DISTINCT) =>
                flattened(l) ++ flattened(r)
              case other => Seq(typingTree(other))
            }
          TypingRun(operator, flattened(left) ++ flattened(right))
      }

    /** A node of the operator tree typed at one column: the operand it folds to -- `None` when no
      * branch under it declares one (`SELECT *`) -- whether DuckDB gives it no type there
      * ([[NodeType.untyped]]), and, for a run, each child typed the same way, in text order.
      */
    private final case class TypedNode(
      result: Option[Operand],
      untyped: Boolean,
      children: Seq[TypedNode]
    )

    /** A node of the tree typed at one column ([[TypedNode]]), or the two operands refused under
      * it.
      */
    private def typeOf(
      node: TypingNode,
      operand: Int => Option[Operand]
    ): Either[Conflict, TypedNode] =
      node match {
        case TypingLeaf(branch) => Right(TypedNode(operand(branch), untyped = false, Nil))
        case TypingRun(_, children) =>
          children
            .foldLeft[Either[Conflict, Vector[TypedNode]]](Right(Vector.empty)) {
              case (Right(typed), child) => typeOf(child, operand).map(typed :+ _)
              case (conflict, _)         => conflict
            }
            .flatMap { typedChildren =>
              val operands = typedChildren.flatMap(_.result)
              if (operands.isEmpty) Right(TypedNode(None, untyped = false, typedChildren))
              else
                typeNode(operands, Nil).map(t =>
                  TypedNode(Some(t.operand), t.untyped, typedChildren)
                )
            }
      }

    /** The type of each column of a set operation whose branches are joined by `operators`, or the
      * column refused and why, by name. See `branchTypes(requests, operators)` for the contract.
      *
      * The statement is typed as a TREE, as DuckDB types it (MEASURED on 18,000 chains of two to
      * five branches over the six operators): SQL precedence (`INTERSECT [ALL]` binds first, then
      * left to right), a run of ONE union kind typed as one node -- so `n UNION d UNION s` is
      * `VARCHAR` -- and every other node typed over its two sides -- so `n EXCEPT d UNION ALL s` is
      * refused, `n` and `d` being one node. EACH node is typed by the rules of [[typeNode]], and a
      * subtree is an operand of its parent with the subtree's type. Each column comes with the type
      * each branch projects there and, for a `STRUCT` or a `GEO_POINT` column, its fields and each
      * branch's ([[SetOperationColumn]]).
      */
    private[elastic] def columnTypes(
      requests: Seq[SingleSearch],
      operators: Seq[SetOperator]
    ): Either[String, Seq[SetOperationColumn]] =
      typedColumns(requests, operators).map(_.map(_._1))

    /** SCHEMA-17 (A-165) -- the columns of core's `UNION ALL` whose `SELECT *` legs are typed from
      * their mappings, exactly as their rows are built: `names`, the result's columns in order,
      * each typed ([[SetOperationColumn]], its branches the legs' types there, `None` for a leg
      * that does not carry it), and whether the rows are matched `byName`.
      */
    private[elastic] final case class StarUnion(
      names: Seq[String],
      columns: Seq[SetOperationColumn],
      byName: Boolean
    )

    /** A branch projecting exactly a bare `*`: its rows are its mapping's columns. */
    private def bareStar(s: SingleSearch): Boolean =
      s.select.fields match {
        case Seq(f) => f.identifier.name == "*" && f.identifier.functions.isEmpty
        case _      => false
      }

    /** SCHEMA-17 (A-165) -- core's `UNION ALL` (`requests`, `UNION ALL` between every branch) with
      * its `SELECT *` legs typed from their mappings, as `SearchApi.unionAllRowMappers` builds
      * their rows -- `None` when no leg is a bare `*`, when a `*` leg has no schema (its columns
      * are not known) or when a leg mixes `*` with other items: [[columnTypes]] then types the
      * statement, as before. `Left`, by name, a column the lattice refuses (a date beside a
      * number).
      *
      *   - P, the first branch declares items: the result's columns are its names, in order, and a
      *     later `*` leg's rows are read by them; that leg's branch at position i is its mapping's
      *     column named as position i, a NULL branch where it has none.
      *   - N, the first branch is `*`: rows are matched by name, each leg's its own; the columns
      *     are the legs' row names in first-seen order -- a `*` leg's mapping columns in table
      *     order, an explicit leg's output names -- each typed over the legs that carry it, as
      *     DuckDB types `UNION ALL BY NAME`.
      *
      * The declaring legs' opacity for [[branchArity]] is unchanged: no new width refusal.
      */
    private[elastic] def starUnion(
      requests: Seq[SingleSearch]
    ): Option[Either[String, StarUnion]] =
      if (
        requests.isEmpty || !requests.exists(bareStar) ||
        requests.exists(r => declared(r).isEmpty && (!bareStar(r) || r.schema.isEmpty))
      ) None
      else {
        val byName = bareStar(requests.head)
        val tree = typingTree(
          precedenceTree(requests.indices.toList, joinsOf(requests, Nil).toList)
        )
        def starColumns(r: SingleSearch): Seq[Column] = r.schema.fold(Seq.empty[Column])(_.columns)
        val names: Seq[String] =
          if (byName)
            requests.flatMap { r =>
              if (bareStar(r)) starColumns(r).map(_.name)
              else r.select.fieldsWithComputedAliases.map(_.outputName)
            }.distinct
          else requests.head.select.fieldsWithComputedAliases.map(_.outputName)
        def starOperand(branch: Int, name: String, r: SingleSearch): Option[Operand] =
          starColumns(r).find(_.name == name) match {
            case Some(c) =>
              Some(Operand(branch, Field(Identifier(c.name)), c.dataType, columnType(c)))
            // P: a name the leg's mapping lacks reads NULL in its rows
            case None if !byName =>
              Some(
                Operand(
                  branch,
                  Field(Identifier(name)),
                  SQLTypes.Null,
                  SetOperationType(SQLTypes.Null)
                )
              )
            case None => None
          }
        val starTyped: Either[String, Vector[SetOperationColumn]] = names.indices
          .foldLeft[Either[String, Vector[SetOperationColumn]]](Right(Vector.empty)) {
            case (Right(columns), pos) =>
              val name = names(pos)
              val leaves: Seq[Option[Operand]] = requests.indices.map { branch =>
                val r = requests(branch)
                if (bareStar(r)) starOperand(branch, name, r)
                else if (byName)
                  r.select.fieldsWithComputedAliases
                    .find(_.outputName == name)
                    .map(f => operandOf(branch, f, r))
                else declared(r).flatMap(_.lift(pos)).map(f => operandOf(branch, f, r))
              }
              typeOf(tree, leaves) match {
                case Right(typed) =>
                  Right(
                    columns :+ SetOperationColumn(
                      typed.result.fold(SetOperationType(SQLTypes.Any))(r => resultOf(r.valueType)),
                      leaves.map(_.map(_.valueType))
                    )
                  )
                case Left(refused) => Left(refusal(pos, refused))
              }
            case (refused, _) => refused
          }
        Some(starTyped.map(columns => StarUnion(names, columns, byName)))
      }

    /** The operators between the branches: `Nil` is `UNION ALL` everywhere. */
    private def joinsOf(
      requests: Seq[SingleSearch],
      operators: Seq[SetOperator]
    ): Seq[SetOperator] =
      if (operators.isEmpty) Seq.fill(math.max(requests.size - 1, 0))(UNION) else operators

    private def operatorCount(requests: Seq[SingleSearch], joins: Seq[SetOperator]): String =
      s"A set operation over ${requests.size} branches needs ${requests.size - 1} operators, " +
      s"got ${joins.size}"

    /** Each column of a set operation ([[SetOperationColumn]]) with the operator tree typed at it
      * ([[TypedNode]]), or the column refused and why -- what [[columnTypes]] and [[columnTree]]
      * both read, so the two cannot type a statement differently.
      */
    private def typedColumns(
      requests: Seq[SingleSearch],
      operators: Seq[SetOperator]
    ): Either[String, Seq[(SetOperationColumn, TypedNode)]] = {
      val joins = joinsOf(requests, operators)
      val known = requests.map(declared).zipWithIndex.collect { case (Some(f), i) => (i, f) }
      if (known.isEmpty) Right(Nil)
      else if (joins.size != requests.size - 1) Left(operatorCount(requests, joins))
      else {
        val tree = typingTree(precedenceTree(requests.indices.toList, joins.toList))
        val byBranch = known.toMap
        val width = known.map(_._2.size).min
        (0 until width).foldLeft[Either[String, Vector[(SetOperationColumn, TypedNode)]]](
          Right(Vector.empty)
        ) {
          case (Right(columns), pos) =>
            val leaves = requests.indices.map(branch =>
              byBranch.get(branch).map(f => operandOf(branch, f(pos), requests(branch)))
            )
            typeOf(tree, leaves) match {
              case Right(typed) =>
                Right(
                  columns :+ (SetOperationColumn(
                    typed.result.fold(SetOperationType(SQLTypes.Any))(r => resultOf(r.valueType)),
                    leaves.map(_.map(_.valueType))
                  ) -> typed)
                )
              case Left(refused) => Left(refusal(pos, refused))
            }
          case (refused, _) => refused
        }
      }
    }

    /** The NODES of a set operation whose branches are joined by `operators`, as DuckDB 1.5.5 types
      * them -- the tree [[columnTypes]] types the statement over, its root the statement's -- or,
      * `Left`, the refusal, the message of [[branchTypes]] word for word: `Left` exactly where
      * [[branchTypes]] refuses.
      *
      * THE CONTRACT read by the relational engine (arrow, `app.softnetwork.elastic.arrow`), which
      * types each node of the statement it runs and must give it the SAME type as core
      * ([[SetOperationNode]]): the same inputs as [[branchTypes]] -- the branches in text order,
      * each with its schema attached, and `MultiSearch.resolvedOperators` (`Nil` is `UNION ALL`
      * everywhere); a run of one union kind is one node, every other operator a node over its two
      * sides, `INTERSECT [ALL]` binding first. Each node gives each column the type the rules give
      * it ([[typeNode]]), and says where DuckDB gives it none ([[SetOperationNode.untyped]]). The
      * root's [[SetOperationNode.columns]] are the results of [[columnTypes]]. A set operation has
      * two branches at least.
      *
      * Where no branch declares a column (every one a `SELECT *`), there is nothing to type, and
      * [[branchTypes]] checks nothing, not even the number of operators: the nodes have no column,
      * and an operator list of another length -- which `MultiSearch.validate()` refuses -- is read
      * as `UNION ALL` past its end, an operator past the last branch ignored.
      */
    private[elastic] def columnTree(
      requests: Seq[SingleSearch],
      operators: Seq[SetOperator]
    ): Either[String, SetOperationNode] = {
      val tooFew = s"A set operation needs two branches at least, got ${requests.size}"
      if (requests.size < 2) Left(tooFew)
      else
        // `typedColumns` refuses what `branchTypes` refuses, the operator count included where a
        // branch declares a column; elsewhere the tree has no column to type
        typedColumns(requests, operators).flatMap { columns =>
          val joins =
            joinsOf(requests, operators).padTo(requests.size - 1, UNION).take(requests.size - 1)
          treeOperand(
            typingTree(precedenceTree(requests.indices.toList, joins.toList)),
            columns.map(_._2)
          ) match {
            case Right(root) => Right(root)
            case Left(_)     => Left(tooFew)
          }
        }
    }

    /** A node of the tree as an operand of its parent: a branch's index, or the run as a
      * [[SetOperationNode]], from the run typed at each column.
      */
    private def treeOperand(
      node: TypingNode,
      typed: Seq[TypedNode]
    ): Either[Int, SetOperationNode] =
      node match {
        case TypingLeaf(branch) => Left(branch)
        case TypingRun(operator, children) =>
          Right(
            SetOperationNode(
              operator,
              children.zipWithIndex.map { case (child, i) =>
                treeOperand(child, typed.map(_.children(i)))
              },
              typed.map(_.result.fold(SetOperationType(SQLTypes.Any))(r => resultOf(r.valueType))),
              typed.map(_.untyped)
            )
          )
      }

    /** Whether the branches of a set operation, joined by `operators`, may run, column by column,
      * once each branch's schema is attached -- `Right(())` -- or the refusal, by name.
      *
      * THE CONTRACT, shared by core (`SearchApi.resolveWithSchema(MultiSearch)`, for `UNION ALL`)
      * and softclient4es-arrow (`app.softnetwork.elastic.arrow`, for the operators it runs on
      * DuckDB), which is why it is `private[elastic]`:
      *
      *   - INPUT: the branches, in text order, each with its schema ATTACHED
      *     (`SingleSearch.update(Some(schema))`), and the operators between them, in text order
      *     (`MultiSearch.resolvedOperators`; `Nil` is `UNION ALL` everywhere). A bare column of a
      *     branch without a schema is `ANY` and passes -- nothing is refused before the column
      *     types are known (the lead's ruling of 2026-10-05) -- and a `SELECT *` branch declares
      *     nothing and is skipped.
      *   - TYPING: the operator tree (`columnTypes(requests, operators)`): `INTERSECT [ALL]` binds
      *     first, a run of one union kind is typed as one node, every other operator types its two
      *     sides; each node, at every depth, by the lead's rules of 2026-10-07 ([[typeNode]]).
      *   - REFUSED, and only these, each because the relational engine fails on it when the
      *     statement runs: an `ARRAY`, a `STRUCT` or a `GEO_POINT` beside a type of another family
      *     (`ARRAY`s, structs or points as DuckDB 1.5.5 types them, every element and every field
      *     over all the operands of the node at once); a `DATE` or a `TIMESTAMP` beside a `BOOLEAN`
      *     or a number, in one node with neither a text nor a `VARBINARY` operand. `Left(message)`:
      *     `Set operation branches must project compatible types at column <n>: branch <i> '<name>'
      *     is <type>, branch <j> '<name>' is <type>` -- the two operands (a subtree is named by the
      *     branch that decides its type), `<type>` being what the item is declared as (`DATE` for a
      *     `DATE` column, `INT` for a whole number literal); for two structs that collide on a
      *     field, `branch <i> '<name>' field '<path>' is <type>, branch <j> '<name>' field '<path>'
      *     is <type>`, `<path>` the field (`a`, or `p.c` inside a field `p`) and `<type>` its type
      *     as DuckDB reads it (`INT`, `DATE`, `VARCHAR` for a `KEYWORD`); or `A set operation over
      *     <n> branches needs <n - 1> operators, got <m>`.
      *   - `Right(())`: the statement may run. Every other node answers: the type DuckDB 1.5.5
      *     gives it -- a `STRUCT` beside a `STRUCT` or a `GEO_POINT` its merged struct, a
      *     `GEO_POINT` beside a `GEO_POINT` a `GEO_POINT` -- or `VARCHAR` where DuckDB gives none
      *     (a `VARBINARY` beside a number, a temporal or a `BOOLEAN`; a `TIME` beside a date or a
      *     number), every value spelled as text.
      *
      * The branch WIDTH is `branchArity`'s rule, asked by `validate()`; column NAMES are not
      * checked: SQL takes the first branch's.
      */
    private[elastic] def branchTypes(
      requests: Seq[SingleSearch],
      operators: Seq[SetOperator]
    ): Either[String, Unit] =
      columnTypes(requests, operators).map(_ => ())

    /** `branchTypes(requests, operators)` with `UNION ALL` between every branch: one run, typed as
      * `columnTypes(requests)` types it.
      */
    private[elastic] def branchTypes(requests: Seq[SingleSearch]): Either[String, Unit] =
      branchTypes(requests, Nil)
  }

  /** FROM-less SELECT of constant scalar expressions — the connection/health idiom of the
    * JDBC/SQLAlchemy ecosystem (issue #251): Tableau re-issues `SELECT 1` on every interaction,
    * Superset's connect test sends `SELECT 1` and its engine probe `SELECT 1 LIMIT 100`.
    *
    * EXECUTED AGAINST ELASTICSEARCH (lead direction 2026-09-02): the select-list is rewritten to a
    * SingleSearch over the dedicated handshake index and rides the existing SQL to Painless
    * translation as script_fields — a locally-answered handshake would report "connected" against a
    * dead cluster. Deliberately NOT a SearchStatement: the PUBLIC statement must never reach
    * SearchApi / the scroll machinery or the SingleSearch quota arm; only the INTERNAL rewrite
    * (toSingleSearch, always LIMIT 1) executes, below those seams.
    */
  case class FromlessSelect(
    // NO default for `select`: Select()'s own default is `SELECT *`
    // (fields = Seq(Field(Identifier("*"))), query/Select.scala) — a no-arg
    // FromlessSelect() would construct exactly the statement this class rejects.
    select: Select,
    limit: Option[Limit] = None
  ) extends DqlStatement {

    override def sql: String = s"$select${asString(limit)}"

    /** Output column names, SELECT-list order: explicit alias, else the rendered expression
      * (`SELECT 1` -> "1") — the convention hosts already accept (19.4 shim, MySQL family). The
      * internal `__cN` computed aliases (Select.fieldsWithComputedAliases) name the ES script
      * fields only; result assembly maps them back to these names.
      */
    lazy val columnNames: Seq[String] =
      select.fields.map(f => f.fieldAlias.map(_.alias).getOrElse(f.identifier.identifierName))

    /** The execution rewrite: exactly what the parser's `single` production would build for `SELECT
      * <items> FROM <dummyIndex> LIMIT 1` (Parser.single maps through .update(); programmatic
      * SingleSearch(...).update() is the established #212 pattern). ALWAYS `LIMIT 1`: the
      * statement's own LIMIT/OFFSET are applied on the assembled row by the executor (AD-12) and
      * must never leak here — a host's LIMIT 11000 would otherwise flip `requiresScrollPaging` and
      * route a handshake into scroll/PIT.
      */
    def toSingleSearch(dummyIndex: String): SingleSearch =
      SingleSearch(
        select = select,
        // `parts` is spelled out rather than left at its `Nil` default so this rewrite really is
        // the AST `FromParser.table` would build for the same text — otherwise the "generated SQL
        // is a fixed point" test compares a `Table` with no parts against a parsed one that has
        // them and fails on a rendering that is byte-identical (story 21.2).
        from = From(Seq(Table(dummyIndex, parts = Seq(NamePart(dummyIndex, quoted = false))))),
        where = None,
        limit = Some(Limit(1, None))
      ).update()

    /** ListMap rows silently collapse duplicate keys (PD-3). */
    private def checkDuplicateColumns(): Either[String, Unit] = {
      val dupes = columnNames.diff(columnNames.distinct).distinct
      if (dupes.nonEmpty)
        Left(
          s"Duplicate column name(s) ${dupes.mkString(", ")} in FROM-less SELECT: " +
          "alias each expression distinctly"
        )
      else Right(())
    }

    /** `Limit.validate()` is the Validation-trait default no-op and the `long` regex accepts a
      * sign, so `LIMIT -5` (and a negatively-wrapping Int overflow like `LIMIT 4294967291`,
      * LimitParser's `.toInt`) would silently yield zero rows through `take(negative)` — reject
      * loudly instead (AD-8). Honest bound: an overflow that wraps POSITIVE is indistinguishable
      * from that literal once Limit holds an Int — pre-existing LimitParser behaviour, every
      * statement kind.
      */
    private def checkLimit(): Either[String, Unit] =
      limit match {
        case Some(l) if l.limit < 0 || l.offset.exists(_.offset < 0) =>
          Left(s"LIMIT/OFFSET must be non-negative in FROM-less SELECT, got${l.sql}")
        case _ => Right(())
      }

    /** One field's acceptance guard — the lead's rule: literals or Painless-translatable scalars
      * with NO document-field reference; no window functions; no aggregations. ORDER IS
      * LOAD-BEARING: hasWindow FIRST (WindowFunction extends AggregateFunction,
      * function/aggregate/package.scala — aggregation-first makes the window reject dead code and
      * mislabels it); then aggregation; then `*`; then the field's OWN name (a bare
      * `Identifier("col")` has empty `functions` so its `dependencies` is EMPTY —
      * Function.dependencies filters on the walked identifiers, not the root); then `dependencies`
      * for names embedded through functions (`UPPER(col)`, `COALESCE(col,1)`); then the placeholder
      * walk.
      */
    private def checkField(f: Field): Either[String, Unit] =
      if (f.identifier.hasWindow)
        Left(s"Window function '${f.identifier.identifierName}' requires a FROM clause")
      else if (f.hasAggregation)
        Left(s"Aggregation '${f.identifier.identifierName}' requires a FROM clause")
      else if (f.identifier.name == "*")
        Left("SELECT * requires a FROM clause")
      else if (f.identifier.name.nonEmpty)
        Left(s"Column reference '${f.identifier.name}' requires a FROM clause")
      else
        f.identifier.dependencies.headOption match {
          case Some(dep) => Left(s"Column reference '${dep.name}' requires a FROM clause")
          case None      => FromlessSelect.checkPlaceholders(f.identifier)
        }

    override def validate(): Either[String, Unit] =
      for {
        _ <- select.except match {
          case Some(_) => Left("EXCEPT(...) requires a FROM clause")
          case None    => Right(())
        }
        _ <- checkLimit()
        _ <- checkDuplicateColumns()
        _ <- select.fields.foldLeft[Either[String, Unit]](Right(())) { (acc, f) =>
          acc.flatMap(_ => checkField(f))
        }
      } yield ()
  }

  object FromlessSelect {

    /** Reject non-constant placeholder Values ANYWHERE in the expression tree (walk shape mirrors
      * FunctionUtils.funIdentifiers / aggregateFunctions, function/package.scala):
      *   - ParamValue renders `params.paramValue`; a nested unbound `?` reads as painless NULL at
      *     ES — the silent-NULL #253 class, re-closed here for the ES path. (Top-level `SELECT ?`
      *     is the only host-reachable shape — JDBC substitutes `?` textually before core sees the
      *     SQL — but raw gateway.run callers can nest it.)
      *   - IdValue / IngestTimestampValue render moustache `{{...}}` templates — not query-context
      *     painless (programmatic-only; no select-position production).
      *   - Values (array literals) render multi-element painless lists, defeating the 1-element
      *     script_fields unwrap contract (AD-11). Every arm verified against the real classes;
      *     extend deliberately when a new container production appears — never by falling through.
      *     Arm ORDER is load-bearing: Conversion embeds its operand and overrides `args` to empty
      *     (before FunctionN); Identifier extends FunctionChain (before FunctionChain).
      */
    private[query] def checkPlaceholders(f: function.Function): Either[String, Unit] =
      f match {
        case ParamValue =>
          Left("Unbound parameter '?' is not supported without a FROM clause")
        case IdValue | IngestTimestampValue =>
          Left("Ingest placeholder is not supported without a FROM clause")
        case vs: Values[_, _] =>
          Left(s"Array literal ${vs.sql} is not supported without a FROM clause")
        case c: function.convert.Conversion =>
          // Conversion EMBEDS its operand (value: PainlessScript) and its args are empty
          c.value match {
            case g: function.Function => checkPlaceholders(g)
            case _                    => Right(())
          }
        case id: Identifier =>
          id.functions.foldLeft[Either[String, Unit]](Right(())) { (acc, g) =>
            acc.flatMap(_ => checkPlaceholders(g))
          }
        case fn: function.FunctionN[_, _] =>
          // covers BinaryFunction (args = List(left, right)), hence ArithmeticExpression
          // operands, COALESCE/NULLIF/GREATEST/LEAST args, ...
          fn.args.foldLeft[Either[String, Unit]](Right(())) { (acc, a) =>
            a match {
              case g: function.Function => acc.flatMap(_ => checkPlaceholders(g))
              case _                    => acc
            }
          }
        case fwi: function.FunctionWithIdentifier => checkPlaceholders(fwi.identifier)
        case fc: function.FunctionChain =>
          fc.functions.foldLeft[Either[String, Unit]](Right(())) { (acc, g) =>
            acc.flatMap(_ => checkPlaceholders(g))
          }
        case _ => Right(())
      }
  }

  sealed trait DmlStatement extends Statement

  case class OnConflict(target: Option[Seq[String]], doUpdate: Boolean) extends Token {
    override def sql: String = {
      val targetSql =
        target match {
          case Some(t) =>
            if (t.isEmpty) " () " else s" (${t.map(renderColumnName).mkString(", ")}) "
          case None => " "
        }
      val actionSql = if (doUpdate) "DO UPDATE" else "DO NOTHING"
      s" ON CONFLICT$targetSql$actionSql"
    }
  }

  case class Insert(
    table: String,
    cols: Seq[String],
    values: Either[SearchStatement, Seq[Seq[Value[_]]]],
    onConflict: Option[OnConflict] = None,
    /** The reference as the ordered part list the statement wrote — never split, never
      * role-assigned, never dropped (#85, story 21.2 AD-1; extended to every DDL/DML statement by
      * story 21.7). `Nil` for a programmatic construction AND for a single bare part, which IS the
      * name — so the AST of every bare-spelled statement is byte-identical to what it was before
      * story 21.7. Read by the render only; `name` stays what every consumer reads.
      */
    parts: Seq[NamePart] = Nil
  ) extends DmlStatement {
    lazy val conflictTarget: Option[Seq[String]] = onConflict.flatMap(_.target)

    lazy val doUpdate: Boolean = onConflict.exists(_.doUpdate)

    private def valueToSql(value: Value[_]): String = value match {
      case v if v.isInstanceOf[ObjectValues] =>
        v.asInstanceOf[ObjectValues]
          .values
          .map(valueToSql)
          .mkString("[", ", ", "]")
      case v if v.isInstanceOf[ObjectValue] =>
        v.asInstanceOf[ObjectValue]
          .value
          .map { case (k, v) =>
            v match {
              case IdValue | IngestTimestampValue => s"""$k = "${v.ddl}""""
              case _                              => s"""$k = ${v.ddl}"""
            }
          }
          .mkString("{", ", ", "}")
      case v => s"${v.ddl}"
    }

    private def rowToSql(row: Seq[Value[_]]): String = {
      val rowSql = row
        .map(valueToSql)
        .mkString(", ")
      s"($rowSql)"
    }

    override def sql: String = {
      val target = renderName(parts, table)
      values match {
        case Left(query) if cols.isEmpty =>
          s"INSERT INTO $target ${query.sql}${asString(onConflict)}"
        case Left(query) =>
          s"INSERT INTO $target (${cols.map(renderColumnName).mkString(",")}) ${query.sql}${asString(onConflict)}"
        case Right(rows) =>
          val valuesSql = rows
            .map(rowToSql)
            .mkString(", ")
          s"INSERT INTO $target (${cols.map(renderColumnName).mkString(",")}) VALUES $valuesSql${asString(onConflict)}"
      }
    }

    override def validate(): Either[String, Unit] = {
      for {
        _ <- values match {
          case Left(query) => query.validate()
          case Right(rows) =>
            val invalidRows = rows.filter(_.size != cols.size)
            if (invalidRows.nonEmpty)
              Left(
                s"Some rows have invalid number of values: ${invalidRows
                  .map(r => s"(${r.map(_.value).mkString(",")})")
                  .mkString("; ")}"
              )
            else Right(())
          case _ =>
            Right(())
        }
        _ <- conflictTarget match {
          case Some(target) =>
            values match {
              case Left(query: SingleSearch) =>
                val queryFields =
                  query.select.fields.map(f => f.fieldAlias.map(_.alias).getOrElse(f.sourceField))
                if (!target.forall(queryFields.contains))
                  Left(
                    s"Conflict target columns (${target.mkString(",")}) must be part of the inserted columns from SELECT (${queryFields
                      .mkString(",")})"
                  )
                else Right(())
              case _ =>
                if (!target.forall(cols.contains))
                  Left(
                    s"Conflict target columns (${target.mkString(",")}) must be part of the inserted columns (${cols
                      .mkString(",")})"
                  )
                else Right(())

            }
          case _ => Right(())
        }
      } yield ()
    }

    def toJson: Option[JsonNode] = {
      values match {
        case Right(rows) =>
          val maps: Seq[ObjectValue] =
            for (row <- rows) yield {
              val map: ListMap[String, Value[_]] =
                ListMap(
                  cols
                    .zip(row)
                    .map { case (k, v) =>
                      k -> v
                    }: _*
                )
              ObjectValue(map)
            }
          val json: JsonNode = ObjectValues(maps)
          Some(json)
        case _ => None
      }
    }
  }

  case class Update(
    table: String,
    values: ListMap[String, PainlessScript],
    where: Option[Where],
    /** The reference as the ordered part list the statement wrote — never split, never
      * role-assigned, never dropped (#85, story 21.2 AD-1; extended to every DDL/DML statement by
      * story 21.7). `Nil` for a programmatic construction AND for a single bare part, which IS the
      * name — so the AST of every bare-spelled statement is byte-identical to what it was before
      * story 21.7. Read by the render only; `name` stays what every consumer reads.
      */
    parts: Seq[NamePart] = Nil
  ) extends DmlStatement {
    // Uses `value.sql` (not `value.value`) for the literal branch so the rendered string is
    // re-parseable into the same AST. `value.value` loses the syntactic shape of string
    // literals (`'USA'` becomes `USA`), and any downstream consumer that re-parses this output
    // — e.g. GatewayApi.run → api.updateByQuery(table, update.sql) before it was changed to
    // accept the AST directly — would mis-parse the bare token as an Identifier and silently
    // null the column via a broken painless script.
    override def sql: String = s"UPDATE ${renderName(parts, table)} SET ${values
      .map { case (k, v) =>
        val key = renderColumnName(k)
        v match {
          case value: Value[_] => s"$key = ${value.sql}"
          case painlessScript  => s"$key = ${painlessScript.sql}"
        }
      }
      .mkString(", ")}${where.map(w => s"${w.sql}").getOrElse("")}"

    // The parse path validates every statement kind; without this, an aggregate in a DML WHERE
    // (`UPDATE t SET ... WHERE COUNT(x) > 5`) slipped through as `match_all` and touched EVERY
    // document (BIDC-2 review, S2-2).
    override def validate(): Either[String, Unit] = where.map(_.validate()).getOrElse(Right(()))

    /** The pipeline of the SET clause, each script processor writing the type its script writes. */
    lazy val customPipeline: IngestPipeline = pipelineWith(Map.empty)

    /** The SET columns whose script writes a TEXT, read where the assignment cast reads it
      * (`SQLTypeUtils.writtenType`, after the render, #292; D-TF-37): the only ones whose DECLARED
      * type an UPDATE's pipeline reads (story TF-1c, D-TF-35). Empty for a SET of literals and of
      * non-text scripts.
      */
    lazy val textSetColumns: Set[String] =
      customPipeline.processors.collect {
        case p: ScriptProcessor
            if p.expr.exists(e => SQLTypeUtils.writtenType(e).isInstanceOf[SQLLiteral]) =>
          p.column
      }.toSet

    /** [[customPipeline]] with the declared types `schema` gives the SET columns that write a text
      * ([[textSetColumns]]): each is cast to its column's type, as SQL's UPDATE assigns it (story
      * TF-1c, D-TF-35; `IngestScript.render`, the one seam), so a TIMESTAMP text written into a
      * TIMESTAMP column is stored as the instant it spells rather than refused by its `date`
      * mapping. [[customPipeline]] itself when no such column is in `schema`.
      */
    def customPipelineFor(schema: Schema): IngestPipeline = {
      val declared =
        textSetColumns.iterator.flatMap(k => schema.find(k).map(c => k -> c)).toMap
      if (declared.isEmpty) customPipeline else pipelineWith(declared)
    }

    /** @param declared
      *   the SET columns `schema` declares: their type, and whether a text written into them is
      *   stored as it is written (`Column.keepsWrittenText`, A-10 / A-11: its own date `format`, a
      *   mapping that is not a date)
      */
    private[this] def pipelineWith(declared: Map[String, Column]): IngestPipeline =
      IngestPipeline(
        s"update-$table-${Instant.now.toEpochMilli}",
        IngestPipelineType.Custom,
        values.map { case (k, v) =>
          v match {
            case value: Value[_] =>
              SetProcessor(
                pipelineType = IngestPipelineType.Custom,
                column = k,
                value = value
              )
            case script =>
              val column = declared.get(k)
              ScriptProcessor.fromScript(
                k,
                script,
                column.map(_.dataType),
                pipelineType = IngestPipelineType.Custom,
                keepsWrittenText = column.exists(_.keepsWrittenText)
              )
          }
        }.toSeq
      )

  }

  case class Delete(table: Table, where: Option[Where]) extends DmlStatement {
    // `Table.render`, not `table.name`: DELETE routes through `FromParser.table` (widened from a
    // bare `ident` for #213), so it can carry a quoted qualifier — and `table.name` is the BARE
    // index, which would delete the qualifier from the rendering and break the `Parser(stmt.sql)
    // == Right(stmt)` fixed point. It is deliberately not `table.sql`: a DELETE has no alias and
    // no joins to render (story 21.2).
    override def sql: String =
      s"DELETE FROM ${Table.render(table.parts, table.name)}${asString(where)}"

    // `DELETE FROM t WHERE COUNT(x) > 5` used to become `match_all` and WIPE the index (S2-2).
    override def validate(): Either[String, Unit] =
      // Story 22.1 — the grammar already rejects `DELETE FROM (SELECT …) d`, but that is a PARSER
      // guard: `GatewayApi.run(statement: Statement)` accepts a programmatically built `Delete`,
      // and `Table.validate()`'s AD-1 arm is SATISFIED by a well-formed derived table. Without
      // this the delete-by-query would target an index named after the subquery's alias — or, if
      // one of that name happens to exist, the wrong index entirely. Every other AD-1 invariant in
      // this story is enforced in `validate()`; this is the same belt for the DML side.
      if (table.derived.isDefined)
        Left(
          "DELETE cannot target a derived table (subquery in FROM): Elasticsearch deletes by " +
          "query over an index."
        )
      else where.map(_.validate()).getOrElse(Right(()))
  }

  sealed trait FileFormat extends Token {
    def name: String

    override def sql: SQL = s" FILE_FORMAT = $name"
  }

  case object Parquet extends FileFormat {
    override def name: String = "PARQUET"
  }

  case object Json extends FileFormat {
    override def name: String = "JSON"
  }

  case object JsonArray extends FileFormat {
    override def name: String = "JSON_ARRAY"
  }

  case object Delta extends FileFormat {
    override def name: String = "DELTA_LAKE"
  }

  case object Unknown extends FileFormat {
    override def name: String = "UNKNOWN"
  }

  object FileFormat {
    def apply(format: String): FileFormat = {
      format.toUpperCase match {
        case "PARQUET"    => Parquet
        case "JSON"       => Json
        case "JSON_ARRAY" => JsonArray
        case "DELTA_LAKE" => Delta
        case _            => Unknown
      }
    }
  }

  case class CopyInto(
    source: String,
    targetTable: String,
    fileFormat: Option[FileFormat] = None,
    onConflict: Option[OnConflict] = None,
    /** The reference as the ordered part list the statement wrote — never split, never
      * role-assigned, never dropped (#85, story 21.2 AD-1; extended to every DDL/DML statement by
      * story 21.7). `Nil` for a programmatic construction AND for a single bare part, which IS the
      * name — so the AST of every bare-spelled statement is byte-identical to what it was before
      * story 21.7. Read by the render only; `name` stays what every consumer reads.
      */
    parts: Seq[NamePart] = Nil
  ) extends DmlStatement {
    override def sql: String = {
      // The grammar only accepts a quoted source literal, so render one — an unquoted path
      // (`FROM /tmp/data.json`) is not valid SQL and cannot survive a re-parse. The escape rule has
      // ONE owner (`escapeStringLiteral`); this site used to inline a byte-identical fourth copy,
      // which is how a rule and its reverse drift apart.
      val quoted = s"'${escapeStringLiteral(source)}'"
      s"COPY INTO ${renderName(parts, targetTable)} FROM $quoted${asString(fileFormat)}${asString(
        onConflict
      )}"
    }
  }

  sealed trait DdlStatement extends Statement

  sealed trait PipelineStatement extends Statement

  case class CreatePipeline(
    name: String,
    pipelineType: IngestPipelineType,
    ifNotExists: Boolean = false,
    orReplace: Boolean = false,
    processors: Seq[IngestProcessor],
    /** The reference as the ordered part list the statement wrote — never split, never
      * role-assigned, never dropped (#85, story 21.2 AD-1; extended to every DDL/DML statement by
      * story 21.7). `Nil` for a programmatic construction AND for a single bare part, which IS the
      * name — so the AST of every bare-spelled statement is byte-identical to what it was before
      * story 21.7. Read by the render only; `name` stays what every consumer reads.
      */
    parts: Seq[NamePart] = Nil
  ) extends PipelineStatement
      with DdlStatement {
    override def sql: String = {
      val processorsDdl = processors.map(_.ddl).mkString(", ")
      val replaceClause = if (orReplace) " OR REPLACE" else ""
      val ineClause = if (!orReplace && ifNotExists) " IF NOT EXISTS" else ""
      s"CREATE$replaceClause PIPELINE$ineClause ${renderName(parts, name)} WITH PROCESSORS ($processorsDdl)"
    }

    lazy val ddlPipeline: IngestPipeline =
      IngestPipeline(name, pipelineType, processors)
  }

  sealed trait AlterPipelineStatement extends AlterTableStatement

  case class AddPipelineProcessor(processor: IngestProcessor) extends AlterPipelineStatement {
    override def sql: String = s"ADD PROCESSOR ${processor.ddl}"
    override def ddlProcessor: Option[IngestProcessor] = Some(processor)
  }
  case class DropPipelineProcessor(processorType: IngestProcessorType, column: String)
      extends AlterPipelineStatement {
    override def sql: String =
      s"DROP PROCESSOR ${processorType.name.toUpperCase}(${renderColumnName(column)})"
  }
  case class AlterPipelineProcessor(processor: IngestProcessor) extends AlterPipelineStatement {
    override def sql: String = s"ALTER PROCESSOR ${processor.ddl}"
    override def ddlProcessor: Option[IngestProcessor] = Some(processor)
  }

  case class AlterPipeline(
    name: String,
    ifExists: Boolean,
    statements: List[AlterPipelineStatement],
    /** See `Table.parts` / story 21.7: `Nil` unless the reference carries a qualifier or quoting.
      */
    parts: Seq[NamePart] = Nil
  ) extends PipelineStatement
      with DdlStatement {
    override def sql: String = {
      val ifExistsClause = if (ifExists) " IF EXISTS" else ""
      val parenthesesNeeded = statements.size > 1
      val statementsSql = if (parenthesesNeeded) {
        statements.map(_.sql).mkString("(\n\t", ",\n\t", "\n)")
      } else {
        statements.map(_.sql).mkString("")
      }
      s"ALTER PIPELINE$ifExistsClause ${renderName(parts, name)} $statementsSql"
    }

    lazy val ddlProcessors: Seq[IngestProcessor] = statements.flatMap(_.ddlProcessor)

    lazy val pipeline: IngestPipeline =
      IngestPipeline(
        s"alter-pipeline-$name-${Instant.now}",
        IngestPipelineType.Custom,
        ddlProcessors
      )
  }

  case class DropPipeline(name: String, ifExists: Boolean = false, parts: Seq[NamePart] = Nil)
      extends PipelineStatement
      with DdlStatement {
    override def sql: String = {
      val ifExistsClause = if (ifExists) "IF EXISTS " else ""
      s"DROP PIPELINE $ifExistsClause${renderName(parts, name)}"
    }
  }

  case class ShowPipeline(name: String, parts: Seq[NamePart] = Nil)
      extends PipelineStatement
      with DqlStatement {
    override def sql: String = s"SHOW PIPELINE ${renderName(parts, name)}"
  }

  case class ShowCreatePipeline(name: String, parts: Seq[NamePart] = Nil)
      extends PipelineStatement
      with DqlStatement {
    override def sql: String = s"SHOW CREATE PIPELINE ${renderName(parts, name)}"
  }

  case class DescribePipeline(name: String, parts: Seq[NamePart] = Nil)
      extends PipelineStatement
      with DqlStatement {
    override def sql: String = s"DESCRIBE PIPELINE ${renderName(parts, name)}"
  }

  case object ShowPipelines extends PipelineStatement with DqlStatement {
    override def sql: String = s"SHOW PIPELINES"
  }

  sealed trait TableStatement extends Statement

  sealed trait MaterializedViewStatement extends TableStatement

  case class CreateMaterializedView(
    view: String,
    dql: DqlStatement,
    ifNotExists: Boolean = false,
    orReplace: Boolean = false,
    frequency: Option[Frequency] = None,
    options: ListMap[String, Value[_]] = ListMap.empty,
    /** See `Table.parts` / story 21.7: `Nil` unless the reference carries a qualifier or quoting.
      */
    parts: Seq[NamePart] = Nil
  ) extends MaterializedViewStatement
      with DdlStatement {

    /** Same reasoning as `CreateTable.validate()` (story BIDC-8): the view's query is validated by
      * the rules that govern any SELECT — this statement used to inherit the no-op default.
      *
      * Story 22.1 adds the derived-table refusal, and it is ordered FIRST so the DERIVED message
      * wins whenever both apply. A materialized view is an Elasticsearch TRANSFORM, and the
      * extension that plans it (`MaterializedViewExtension`, softclient4es-extensions) keys on
      * `from.tables` by INDEX NAME: a derived table's name is its ALIAS, so the transform would be
      * planned over an index that does not exist — silently (the extensions#45/#46 class). A
      * cross-index JOIN in a materialized view IS supported by that extension, so the guard is on
      * the derived half only.
      */
    override def validate(): Either[String, Unit] =
      // Story 22.6 — FIRST, and it narrows nothing: `search` (below) THROWS
      // `IllegalArgumentException("Materialized view must be a single search")` for EVERY
      // non-`SingleSearch` body, `UNION ALL` included, and `MaterializedViewExtension` reads
      // `create.search`. So every set operation already failed here; what changes is that it now
      // fails as a parse-time 400 carrying a reason instead of a caught throwable.
      if (dql.isInstanceOf[MultiSearch])
        Left(
          "MATERIALIZED VIEW over a set operation is not supported: UNION ALL, UNION, INTERSECT " +
          "and EXCEPT are not materializable, because an Elasticsearch transform reads indices " +
          "and cannot combine or de-duplicate across sources. Materialize each branch as its own " +
          "view."
        )
      else if (derivedTablesPresent(dql))
        Left(
          "MATERIALIZED VIEW over a derived table (subquery in FROM/JOIN) is not supported: an " +
          "Elasticsearch transform reads indices. Materialize the subquery as its own view and " +
          "reference it."
        )
      else if (whereSubqueriesPresent(dql))
        Left(
          "MATERIALIZED VIEW over a WHERE subquery (IN (SELECT ...), EXISTS (SELECT ...), a " +
          "scalar or quantified subquery) is not supported: an Elasticsearch transform cannot run " +
          "the inner query. Materialize the subquery's values first and reference them."
        )
      else
        // The three arms above are structural: they refuse a BODY SHAPE, so they run first and the
        // DERIVED / set-operation message keeps winning whenever both apply. What follows is a
        // different species -- ADDITIONAL constraints on an otherwise VALID select -- so
        // `dql.validate()` runs first and `materializedViewHavingRefusal` only ever sees a
        // statement every ordinary rule already accepted. That ordering is also what makes a
        // materialized-view arm for `Having.unrepresentable` unreachable; see there.
        for {
          // TF-5 -- a refused body is validated once more AS a view's, for the wording alone: the
          // same rule refuses it, with the remedy a view accepts, in the body or in a statement
          // nested in it (a subquery in a JOIN's ON, which no arm above refuses). An accepted body
          // is validated once, as before.
          _ <- dql.validate() match {
            case Left(_)  => SubqueryScope.validatingMaterializedView(dql.validate())
            case accepted => accepted
          }
          _ <- materializedViewHavingRefusal(dql).map(Left(_)).getOrElse(Right(()))
        } yield ()

    override def sql: String = {
      // The leading space belongs HERE, not to `Frequency.sql`: `TransformConfig` renders the same
      // value on a line of its own and supplies its own indentation. Without it the render read
      // `... MATERIALIZED VIEW mvREFRESH EVERY 8 SECONDS ...`, which re-parses as a view literally
      // named `mvREFRESH` and then fails - so `SHOW CREATE MATERIALIZED VIEW` emitted a statement
      // no parser accepts whenever the view carried a `REFRESH EVERY` clause (story HELP-1b).
      val frequencySql = frequency match {
        case Some(freq) => s" ${freq.sql}"
        case None       => ""
      }
      val optionsSql = if (options.nonEmpty) {
        s" WITH (${options
          .map { case (k, v) => s"$k = $v" }
          .mkString(", ")})"
      } else {
        ""
      }
      val replaceClause = if (orReplace) " OR REPLACE" else ""
      val ineClause = if (!orReplace && ifNotExists) " IF NOT EXISTS" else ""
      s"CREATE$replaceClause MATERIALIZED VIEW$ineClause ${renderName(
        parts,
        view
      )}$frequencySql$optionsSql AS ${dql.sql}"
    }

    lazy val search: SingleSearch = dql match {
      case s: SingleSearch => s
      case _ => throw new IllegalArgumentException("Materialized view must be a single search")
    }

    lazy val userLatency: Option[Duration] = options.get("user_latency") match {
      case Some(value) =>
        value match {
          case s: StringValue =>
            TransformTimeInterval(s.value).map(t => Duration.ofSeconds(t.toSeconds))
          case i: LongValue => Some(Duration.ofSeconds(i.value))
          case _            => None
        }
      case None => None
    }

    lazy val delay: Option[Delay] = options.get("delay") match {
      case Some(value) =>
        value match {
          case s: StringValue => TransformTimeInterval(s.value)
          case i: LongValue   => Some(Delay(TransformTimeUnit.Seconds, i.value))
          case _              => None
        }
      case None => None
    }
  }

  case class DropMaterializedView(
    name: String,
    ifExists: Boolean = false,
    parts: Seq[NamePart] = Nil
  ) extends MaterializedViewStatement
      with DdlStatement {
    override def sql: String = {
      val ifExistsClause = if (ifExists) "IF EXISTS " else ""
      s"DROP MATERIALIZED VIEW $ifExistsClause${renderName(parts, name)}"
    }
  }

  case class RefreshMaterializedView(
    name: String,
    ifExists: Boolean,
    scheduleNow: Boolean,
    parts: Seq[NamePart] = Nil
  ) extends MaterializedViewStatement
      with DdlStatement {
    override def sql: String = {
      val ifExistsClause = if (ifExists) "IF EXISTS " else ""
      val scheduleNowClause = if (scheduleNow) " WITH SCHEDULE NOW" else ""
      s"REFRESH MATERIALIZED VIEW $ifExistsClause${renderName(parts, name)}$scheduleNowClause"
    }
  }

  case object ShowMaterializedViews extends MaterializedViewStatement with DqlStatement {
    override def sql: String = s"SHOW MATERIALIZED VIEWS"
  }

  case class ShowMaterializedView(name: String, parts: Seq[NamePart] = Nil)
      extends MaterializedViewStatement
      with DqlStatement {
    override def sql: String = s"SHOW MATERIALIZED VIEW ${renderName(parts, name)}"
  }

  case class ShowMaterializedViewStatus(name: String, parts: Seq[NamePart] = Nil)
      extends MaterializedViewStatement
      with DqlStatement {
    override def sql: String = s"SHOW MATERIALIZED VIEW STATUS ${renderName(parts, name)}"
  }

  case class ShowCreateMaterializedView(name: String, parts: Seq[NamePart] = Nil)
      extends MaterializedViewStatement
      with DqlStatement {
    override def sql: String = s"SHOW CREATE MATERIALIZED VIEW ${renderName(parts, name)}"
  }

  case class DescribeMaterializedView(name: String, parts: Seq[NamePart] = Nil)
      extends MaterializedViewStatement
      with DqlStatement {
    override def sql: String = s"DESCRIBE MATERIALIZED VIEW ${renderName(parts, name)}"
  }

  /** Does this column, or any of its sub-fields, carry a `SCRIPT AS (…)`? Sub-fields count: a
    * computed column can be declared inside a `STRUCT`, and `validateScriptReferences` recurses.
    */
  private def hasScript(column: Column): Boolean =
    column.script.isDefined || column.multiFields.exists(hasScript)

  /** The entries of a CREATE TABLE's `OPTIONS (...)`: no table reads an option of another name. */
  private val tableOptions: Set[String] =
    Set("mappings", "settings", "aliases", "materialized_views")

  case class CreateTable(
    table: String,
    ddl: Either[SearchStatement, List[Column]],
    ifNotExists: Boolean = false,
    orReplace: Boolean = false,
    primaryKey: List[String] = Nil,
    partitionBy: Option[PartitionDate] = None,
    options: ListMap[String, Value[_]] = ListMap.empty,
    /** See `Table.parts` / story 21.7: `Nil` unless the reference carries a qualifier or quoting.
      */
    parts: Seq[NamePart] = Nil
  ) extends TableStatement
      with DdlStatement {

    lazy val partitioned: Boolean = partitionBy.isDefined

    /** The AS-SELECT is a full `SearchStatement` and every rule `SingleSearch.validate()` enforces
      * applies to it unchanged; before story BIDC-8 this statement inherited the no-op default, so
      * a CTAS carried its query past `Parser.apply` UNVALIDATED (measured: `CREATE TABLE t AS
      * SELECT a.x, b.y FROM t a, t b` was accepted while the bare SELECT was rejected). The column
      * form keeps its previous acceptance — nothing validated it before and nothing new does now.
      */
    override def validate(): Either[String, Unit] =
      ddl match {
        case Left(select) => select.validate()
        // 🔴 Validated through `schema`, i.e. on the RESOLVED table, not on the parsed column list.
        // `schema` is a memoised `lazy val` ending in `Table.update()`, which settles every path
        // and re-derives every `SCRIPT AS (…)` against the final column list -- so a forward
        // reference (`CREATE TABLE t (c INTEGER SCRIPT AS (n + 1), n INTEGER)`) resolves and is
        // accepted, where validating the parsed columns would reject it. It costs nothing: every
        // caller that goes on to execute this statement forces the same `lazy val`.
        // 🔴 The guard is the OPTIMISATION, and it reads the PARSED columns so it costs nothing:
        // a table with no computed column has nothing to validate, and this way it never forces
        // the `schema` lazy val (`Table.update()`) during a parse that would not otherwise have
        // done so. Measured interleaved, 3 rounds: plain DDL 53.5-55.5 us control vs 55.4-56.4 us
        // branch -- overlapping, no signal; only `SCRIPT AS` DDL pays (204.6-208.4 -> 222.3-236.3).
        // SCHEMA-6 (D2): a list of lists is refused before anything else, naming the column
        case Right(cols) if cols.exists(nestedArrayRefusal(_).isDefined) =>
          Left(cols.flatMap(nestedArrayRefusal).head)
        case Right(cols) if cols.exists(hasScript) => validateScriptReferences(schema)
        case Right(_)                              => Right(())
      }

    override def sql: String = {
      val replaceClause = if (orReplace) " OR REPLACE" else ""
      val ineClause = if (!orReplace && ifNotExists) " IF NOT EXISTS" else ""
      val target = renderName(parts, table)
      ddl match {
        case Left(select) =>
          s"CREATE$replaceClause TABLE$ineClause $target AS ${select.sql}"
        case Right(columns) =>
          val colsSql = columns.map(_.sql).mkString(",\n ")
          val primaryKeyClause =
            if (primaryKey.nonEmpty)
              s",\n PRIMARY KEY (${primaryKey.map(renderColumnName).mkString(", ")})"
            else
              ""
          val partitionClause = partitionBy match {
            case Some(partition) => partition.sql
            case None            => ""
          }
          val optionsClause =
            if (options.nonEmpty)
              s" OPTIONS ${ObjectValue(options).ddl}"
            else
              ""
          s"CREATE$replaceClause TABLE$ineClause $target (\n $colsSql$primaryKeyClause\n)$partitionClause$optionsClause"
      }
    }

    private val artificialPkColumnName: String = artificialKey(table)

    lazy val columns: Seq[Column] = {
      val artificialPkColumn = if (primaryKey.isEmpty) {
        Seq(
          Column(
            name = artificialPkColumnName,
            dataType = SQLTypes.Keyword,
            defaultValue = Some(IdValue),
            comment = Some("Artificial primary key column")
          )
        )
      } else {
        Nil
      }
      (ddl match {
        case Left(select) =>
          select match {
            case s: SingleSearch =>
              s.select.fields.map(f => Column(f.identifier.aliasOrName, f.out))
            case m: MultiSearch =>
              m.requests.headOption
                .map { req =>
                  req.select.fields.map(f => Column(f.identifier.aliasOrName, f.out))
                }
                .getOrElse(Nil)
            case _ => Nil
          }
        case Right(cols) => cols
      }).filterNot(_.name == artificialPkColumnName) ++ artificialPkColumn
    }

    lazy val mappings: ListMap[String, Value[_]] = options.get("mappings") match {
      case Some(value) =>
        value match {
          case o: ObjectValue => o.value
          case _              => ListMap.empty
        }
      case None => ListMap.empty
    }

    lazy val settings: ListMap[String, Value[_]] = options.get("settings") match {
      case Some(value) =>
        value match {
          case o: ObjectValue => declaredSettings(o.value)
          case _              => ListMap.empty
        }
      case None => ListMap.empty
    }

    lazy val aliases: ListMap[String, Value[_]] = options.get("aliases") match {
      case Some(value) =>
        value match {
          case o: ObjectValue => o.value
          case _              => ListMap.empty
        }
      case None => ListMap.empty
    }

    lazy val materializedViews: List[String] = options.get("materialized_views") match {
      case Some(value) =>
        value match {
          case ov: StringValues =>
            ov.values.flatMap {
              case o: StringValue =>
                Some(o.value)
              case _ => None
            }.toList
          case _ => Nil
        }
      case None => Nil
    }

    /** An option no table reads, as entries of the `OPTIONS` that are: their paths and values. */
    private def readEntries(name: String, value: Value[_]): List[(String, Value[_])] = {
      def settingsOf(declared: ListMap[String, Value[_]]): List[(String, Value[_])] =
        declaredSettings(declared).toList.map { case (key, setting) =>
          (s"settings.$key", setting: Value[_])
        }
      (name.toLowerCase(java.util.Locale.ROOT), value) match {
        case ("settings", ObjectValue(declared))        => settingsOf(declared)
        case (entry, _) if tableOptions.contains(entry) => List((entry, value))
        case _ if MappingsRules.isRootParameter(name)   => List((s"mappings.$name", value))
        case _ => settingsOf(ListMap[String, Value[_]](name -> value))
      }
    }

    /** What the answer of the statement says of it: the options no table reads, an index setting
      * outside `settings` being the usual one, and the form in which they are applied. Not for
      * `default_pipeline`: a table runs its own, and the setting only names it.
      */
    private[elastic] lazy val warnings: Seq[String] = {
      val pipeline = "settings.default_pipeline"
      val ignored = options.toList
        .filterNot { case (name, _) => tableOptions.contains(name) }
        .map { case (name, value) => (name, readEntries(name, value)) }
      val written = ignored
        .map { case (name, entries) => (name, entries.filterNot(_._1 == pipeline)) }
        .filter(_._2.nonEmpty)
      val form = written.flatMap(_._2).foldLeft(ObjectValue.empty) { case (all, (path, value)) =>
        all.set(path, value)
      }
      // Elasticsearch refuses a setting it does not have
      val unknown = written
        .flatMap(_._2.map(_._1))
        .filter(_.startsWith("settings."))
        .map(_.stripPrefix("settings."))
        .filterNot(SettingsRules.isKnown)
      val condition = unknown match {
        case Nil                    => ""
        case _ if written.size == 1 => " if it is an index setting"
        case setting :: Nil         => s" if $setting is an index setting"
        case settings               => s" if ${settings.mkString(", ")} are index settings"
      }
      val applied = written.map(_._1) match {
        case Nil => Nil
        case name :: Nil =>
          List(s"Option $name was ignored. Write it as OPTIONS ${form.ddl}$condition")
        case names =>
          List(
            s"Options ${names.mkString(", ")} were ignored. Write them as OPTIONS ${form.ddl}$condition"
          )
      }
      if (ignored.exists(_._2.exists(_._1 == pipeline)))
        applied :+
        s"Option default_pipeline was ignored: $table runs its own pipeline. Use ALTER PIPELINE " +
        s"${defaultPipeline.name} ADD PROCESSOR to add your processors to it"
      else applied
    }

    lazy val tableType: TableType = (mappings.get("_meta") match {
      case Some(meta) =>
        meta match {
          case o: ObjectValue =>
            o.value.get("type") match {
              case Some(s: StringValue) => Some(TableType(s.value))
              case _                    => None
            }
          case _ => None
        }
      case None => None
    }).getOrElse(TableType.Regular)

    lazy val schema: Schema = Schema(
      name = table,
      columns = columns.toList,
      primaryKey = primaryKey,
      partitionBy = partitionBy,
      mappings = mappings,
      settings = settings,
      // TF-2c (A-15) -- the NULL-aware `_id` the text declares (`_meta`), the ONE reader
      processors = CompositeKey.declaredNullAware(mappings, primaryKey).toSeq,
      aliases = aliases,
      materializedViews = materializedViews,
      tableType = tableType
    ).update()

    lazy val defaultPipeline: IngestPipeline = schema.defaultPipeline

  }

  case class AlterTable(
    table: String,
    ifExists: Boolean,
    statements: List[AlterTableStatement],
    /** See `Table.parts` / story 21.7: `Nil` unless the reference carries a qualifier or quoting.
      */
    parts: Seq[NamePart] = Nil
  ) extends TableStatement
      with DdlStatement {
    override def sql: String = {
      val ifExistsClause = if (ifExists) " IF EXISTS" else ""
      val parenthesesNeeded = statements.size > 1
      val statementsSql = if (parenthesesNeeded) {
        statements.map(_.sql).mkString("(\n\t", ",\n\t", "\n)")
      } else {
        statements.map(_.sql).mkString("")
      }
      s"ALTER TABLE$ifExistsClause ${renderName(parts, table)} $statementsSql"
    }

    lazy val processors: Seq[IngestProcessor] = statements.flatMap(_.ddlProcessor)

    lazy val pipeline: IngestPipeline =
      IngestPipeline(s"alter-$table-${Instant.now}", IngestPipelineType.Custom, processors)

    /** SCHEMA-6 (D2): a column, a new type or a sub-field declared a list of lists is refused,
      * naming the column -- `ADD COLUMN`, `SET DATA TYPE`, `SET FIELD` and `SET FIELDS` alike.
      */
    override def validate(): Either[String, Unit] =
      statements.iterator
        .flatMap {
          case AddColumn(column, _)              => nestedArrayRefusal(column)
          case AlterColumnType(name, newType, _) => nestedArrayRefusal(Column(name, newType))
          case AlterColumnField(name, field, _) =>
            nestedArrayRefusal(field).map(refusal => s"$name.$refusal")
          case AlterColumnFields(name, fields, _) =>
            fields.iterator
              .flatMap(nestedArrayRefusal(_))
              .map(refusal => s"$name.$refusal")
              .toList
              .headOption
          case _ => None
        }
        .toList
        .headOption
        .toLeft(())
  }

  sealed trait AlterTableStatement extends Token {
    def ddlProcessor: Option[IngestProcessor] = None
  }
  case class AddColumn(column: Column, ifNotExists: Boolean = false) extends AlterTableStatement {
    override def sql: String = {
      val ifNotExistsClause = if (ifNotExists) " IF NOT EXISTS" else ""
      s"ADD COLUMN$ifNotExistsClause ${column.sql}"
    }
  }
  case class DropColumn(columnName: String, ifExists: Boolean = false) extends AlterTableStatement {
    override def sql: String = {
      val ifExistsClause = if (ifExists) " IF EXISTS" else ""
      s"DROP COLUMN$ifExistsClause ${renderColumnName(columnName)}"
    }
    override def ddlProcessor: Option[IngestProcessor] = Some(
      RemoveProcessor(column = columnName)
    )
  }
  case class RenameColumn(oldName: String, newName: String) extends AlterTableStatement {
    override def sql: String =
      s"RENAME COLUMN ${renderColumnName(oldName)} TO ${renderColumnName(newName)}"
    override def ddlProcessor: Option[IngestProcessor] = Some(
      RenameProcessor(column = oldName, newName = newName)
    )
  }
  case class AlterColumnOptions(
    columnName: String,
    options: ListMap[String, Value[_]],
    ifExists: Boolean = false
  ) extends AlterTableStatement {
    override def sql: String = {
      val ifExistsClause = if (ifExists) " IF EXISTS" else ""
      s"ALTER COLUMN$ifExistsClause ${renderColumnName(columnName)} SET OPTIONS (${options
        .map { case (k, v) => s"$k = $v" }
        .mkString(", ")})"
    }
  }
  case class AlterColumnOption(
    columnName: String,
    optionKey: String,
    optionValue: Value[_],
    ifExists: Boolean = false
  ) extends AlterTableStatement {
    override def sql: String = {
      val ifExistsClause = if (ifExists) " IF EXISTS" else ""
      s"ALTER COLUMN$ifExistsClause ${renderColumnName(columnName)} SET OPTION ($optionKey = $optionValue)"
    }
  }
  case class DropColumnOption(
    columnName: String,
    optionKey: String,
    ifExists: Boolean = false
  ) extends AlterTableStatement {
    override def sql: String = {
      val ifExistsClause = if (ifExists) " IF EXISTS" else ""
      s"ALTER COLUMN$ifExistsClause ${renderColumnName(columnName)} DROP OPTION $optionKey"
    }
  }
  case class AlterColumnType(columnName: String, newType: SQLType, ifExists: Boolean = false)
      extends AlterTableStatement {
    override def sql: String = {
      val ifExistsClause = if (ifExists) " IF EXISTS" else ""
      s"ALTER COLUMN$ifExistsClause ${renderColumnName(columnName)} SET DATA TYPE $newType"
    }
  }
  case class AlterColumnScript(
    columnName: String,
    newScript: ScriptProcessor,
    ifExists: Boolean = false
  ) extends AlterTableStatement {
    override def sql: String = {
      val ifExistsClause = if (ifExists) " IF EXISTS" else ""
      s"ALTER COLUMN$ifExistsClause ${renderColumnName(columnName)} SET SCRIPT AS (${newScript.script})"
    }
  }
  case class DropColumnScript(columnName: String, ifExists: Boolean = false)
      extends AlterTableStatement {
    override def sql: String = {
      val ifExistsClause = if (ifExists) " IF EXISTS" else ""
      s"ALTER COLUMN$ifExistsClause ${renderColumnName(columnName)} DROP SCRIPT"
    }
  }
  case class AlterColumnDefault(
    columnName: String,
    defaultValue: Value[_],
    ifExists: Boolean = false
  ) extends AlterTableStatement {
    override def sql: String = {
      val ifExistsClause = if (ifExists) " IF EXISTS" else ""
      s"ALTER COLUMN$ifExistsClause ${renderColumnName(columnName)} SET DEFAULT $defaultValue"
    }
    override def ddlProcessor: Option[IngestProcessor] =
      Some(
        SetProcessor(
          column = columnName,
          value = defaultValue
        )
      )
  }
  case class DropColumnDefault(columnName: String, ifExists: Boolean = false)
      extends AlterTableStatement {
    override def sql: String = {
      val ifExistsClause = if (ifExists) " IF EXISTS" else ""
      s"ALTER COLUMN$ifExistsClause ${renderColumnName(columnName)} DROP DEFAULT"
    }
  }
  case class AlterColumnComment(
    columnName: String,
    comment: String,
    ifExists: Boolean = false
  ) extends AlterTableStatement {
    override def sql: String = {
      val ifExistsClause = if (ifExists) " IF EXISTS" else ""
      s"ALTER COLUMN$ifExistsClause ${renderColumnName(columnName)} SET COMMENT '${escapeStringLiteral(comment)}'"
    }
  }
  case class DropColumnComment(columnName: String, ifExists: Boolean = false)
      extends AlterTableStatement {
    override def sql: String = {
      val ifExistsClause = if (ifExists) " IF EXISTS" else ""
      s"ALTER COLUMN$ifExistsClause ${renderColumnName(columnName)} DROP COMMENT"
    }
  }
  case class AlterColumnNotNull(columnName: String, ifExists: Boolean = false)
      extends AlterTableStatement {
    override def sql: String = {
      val ifExistsClause = if (ifExists) " IF EXISTS" else ""
      s"ALTER COLUMN$ifExistsClause ${renderColumnName(columnName)} SET NOT NULL"
    }
  }
  case class DropColumnNotNull(columnName: String, ifExists: Boolean = false)
      extends AlterTableStatement {
    override def sql: String = {
      val ifExistsClause = if (ifExists) " IF EXISTS" else ""
      s"ALTER COLUMN$ifExistsClause ${renderColumnName(columnName)} DROP NOT NULL"
    }
  }
  case class AlterColumnFields(
    columnName: String,
    fields: Seq[Column],
    ifExists: Boolean = false
  ) extends AlterTableStatement {
    override def sql: String = {
      val ifExistsClause = if (ifExists) " IF EXISTS" else ""
      val fieldsSql = fields.map(_.sql).mkString("(\n\t\t", ",\n\t\t", "\n\t)")
      s"ALTER COLUMN$ifExistsClause ${renderColumnName(columnName)} SET FIELDS $fieldsSql"
    }
  }
  case class AlterColumnField(
    columnName: String,
    field: Column,
    ifExists: Boolean = false
  ) extends AlterTableStatement {
    override def sql: String = {
      val ifExistsClause = if (ifExists) " IF EXISTS" else ""
      s"ALTER COLUMN$ifExistsClause ${renderColumnName(columnName)} SET FIELD ${field.sql}"
    }
  }
  case class DropColumnField(
    columnName: String,
    fieldName: String,
    ifExists: Boolean = false
  ) extends AlterTableStatement {
    override def sql: String = {
      val ifExistsClause = if (ifExists) " IF EXISTS" else ""
      s"ALTER COLUMN$ifExistsClause ${renderColumnName(columnName)} DROP FIELD $fieldName"
    }
  }
  case class AlterTableMapping(optionKey: String, optionValue: Value[_])
      extends AlterTableStatement {
    override def sql: String =
      s"SET MAPPING $optionKey = ${optionValue.ddl}"
  }
  case class DropTableMapping(optionKey: String) extends AlterTableStatement {
    override def sql: String =
      s"DROP MAPPING $optionKey"
  }
  case class AlterTableSetting(optionKey: String, optionValue: Value[_])
      extends AlterTableStatement {
    override def sql: String =
      s"SET SETTING $optionKey = ${optionValue.ddl}"
  }
  case class DropTableSetting(optionKey: String) extends AlterTableStatement {
    override def sql: String =
      s"DROP SETTING $optionKey"
  }
  case class AlterTableAlias(optionKey: String, optionValue: Value[_]) extends AlterTableStatement {
    override def sql: String =
      s"SET ALIAS $optionKey = ${optionValue.ddl}"
  }
  case class DropTableAlias(optionKey: String) extends AlterTableStatement {
    override def sql: String =
      s"DROP ALIAS $optionKey"
  }

  case class DropTable(
    table: String,
    ifExists: Boolean = false,
    cascade: Boolean = false,
    parts: Seq[NamePart] = Nil
  ) extends TableStatement
      with DdlStatement {
    override def sql: String = {
      val ifExistsClause = if (ifExists) "IF EXISTS " else ""
      val cascadeClause = if (cascade) " CASCADE" else ""
      s"DROP TABLE $ifExistsClause${renderName(parts, table)}$cascadeClause"
    }
  }

  case class TruncateTable(table: String, parts: Seq[NamePart] = Nil)
      extends TableStatement
      with DdlStatement {
    override def sql: String = s"TRUNCATE TABLE ${renderName(parts, table)}"
  }

  case class ShowTable(table: String, parts: Seq[NamePart] = Nil)
      extends TableStatement
      with DqlStatement {
    override def sql: String = s"SHOW TABLE ${renderName(parts, table)}"
  }

  case class ShowTables(indices: Seq[String] = Seq.empty) extends TableStatement with DqlStatement {
    override def sql: String = {
      if (indices.nonEmpty) {
        s"SHOW TABLES LIKE ${indices.mkString("'", "', '", "'")}"
      } else "SHOW TABLES"
    }
  }

  case class ShowCreateTable(table: String, parts: Seq[NamePart] = Nil)
      extends TableStatement
      with DqlStatement {
    override def sql: String = s"SHOW CREATE TABLE ${renderName(parts, table)}"
  }

  case class DescribeTable(table: String, parts: Seq[NamePart] = Nil)
      extends TableStatement
      with DqlStatement {
    override def sql: String = s"DESCRIBE TABLE ${renderName(parts, table)}"
  }

  sealed trait WatcherStatement extends Statement

  case class CreateWatcher(
    name: String,
    orReplace: Boolean = false,
    ifNotExists: Boolean = false,
    condition: WatcherCondition, // e.g., WHEN condition
    trigger: WatcherTrigger,
    actions: ListMap[String, WatcherAction],
    input: WatcherInput,
    options: ListMap[String, Value[_]] = ListMap.empty
  ) extends WatcherStatement
      with DdlStatement {

    lazy val watcher: Watcher = Watcher(
      id = name,
      condition = condition,
      trigger = trigger,
      actions = actions,
      input = input,
      throttlePeriod = options.get("throttle_period") match {
        case Some(value) =>
          value match {
            case s: StringValue => TransformTimeInterval(s.value)
            case i: LongValue   => Some(Delay(TransformTimeUnit.Seconds, i.value))
            case _              => None
          }
        case None => None
      },
      metadata = options.get("metadata") match {
        case Some(value) =>
          value match {
            case o: ObjectValue => Some(o)
            case _              => None
          }
        case _ => None
      }
    )

    override def sql: String = watcher.sql
  }

  case class ShowWatcherStatus(name: String, parts: Seq[NamePart] = Nil)
      extends WatcherStatement
      with DqlStatement {
    override def sql: String = s"SHOW WATCHER STATUS ${renderName(parts, name)}"
  }

  case class DropWatcher(name: String, ifExists: Boolean = false, parts: Seq[NamePart] = Nil)
      extends WatcherStatement
      with DdlStatement {
    override def sql: String = {
      val ifExistsClause = if (ifExists) "IF EXISTS " else ""
      s"DROP WATCHER $ifExistsClause${renderName(parts, name)}"
    }
  }

  case object ShowWatchers extends WatcherStatement with DqlStatement {
    override def sql: String = s"SHOW WATCHERS"
  }

  sealed trait EnrichPolicyStatement extends Statement

  case class CreateEnrichPolicy(
    name: String,
    policyType: EnrichPolicyType,
    from: Seq[String],
    on: String,
    enrichFields: List[String],
    where: Option[Where] = None,
    orReplace: Boolean = false,
    ifNotExists: Boolean = false,
    /** See `Table.parts` / story 21.7: `Nil` unless the reference carries a qualifier or quoting.
      */
    parts: Seq[NamePart] = Nil
  ) extends EnrichPolicyStatement
      with DdlStatement {
    override def sql: String = {
      val ineClause = if (ifNotExists) " IF NOT EXISTS" else ""
      val replaceClause = if (orReplace) " OR REPLACE" else ""
      val whereClause = this.where.map(w => s" $w").getOrElse("")
      s"CREATE$replaceClause ENRICH POLICY$ineClause ${renderName(
        parts,
        name
      )} TYPE ${policyType.name.toUpperCase} FROM ${from
        .map(renderColumnName)
        .mkString(",")} ON ${renderColumnName(on)} ENRICH ${enrichFields
        .map(renderColumnName)
        .mkString(", ")}$whereClause"
    }

    lazy val policy: EnrichPolicy = EnrichPolicy(
      name = name,
      policyType = policyType,
      indices = from,
      matchField = on,
      enrichFields = enrichFields,
      criteria = where.flatMap(_.criteria)
    )

    override def validate(): Either[SQL, Unit] = {
      if (from.isEmpty) {
        Left("Source indices cannot be empty")
      } else if (on.isEmpty) {
        Left("Match field cannot be empty")
      } else if (enrichFields.isEmpty) {
        Left("Enrich fields cannot be empty")
      } else {
        // The source WHERE is a document-level filter: an aggregate in it is dropped by
        // ElasticCriteria and the policy would enrich from EVERY source document (match_all).
        where.map(_.validate()).getOrElse(Right(()))
      }
    }
  }

  case class ExecuteEnrichPolicy(name: String, parts: Seq[NamePart] = Nil)
      extends EnrichPolicyStatement
      with DdlStatement {
    override def sql: String = s"EXECUTE ENRICH POLICY ${renderName(parts, name)}"
  }

  case class DropEnrichPolicy(name: String, ifExists: Boolean = false, parts: Seq[NamePart] = Nil)
      extends EnrichPolicyStatement
      with DdlStatement {
    override def sql: String = {
      val ifExistsClause = if (ifExists) "IF EXISTS " else ""
      s"DROP ENRICH POLICY $ifExistsClause${renderName(parts, name)}"
    }
  }

  case class ShowEnrichPolicy(name: String, parts: Seq[NamePart] = Nil)
      extends EnrichPolicyStatement
      with DqlStatement {
    override def sql: String = s"SHOW ENRICH POLICY ${renderName(parts, name)}"
  }

  case object ShowEnrichPolicies extends EnrichPolicyStatement with DqlStatement {
    override def sql: String = s"SHOW ENRICH POLICIES"
  }

  // ========================================================================
  // Cluster statements
  // ========================================================================

  sealed trait ClusterStatement extends Statement

  case object ShowClusterName extends ClusterStatement with DqlStatement {
    override def sql: String = "SHOW CLUSTER NAME"
  }

  // ========================================================================
  // License statements
  // ========================================================================

  sealed trait LicenseStatement extends Statement with DqlStatement

  case object ShowLicense extends LicenseStatement {
    override def sql: String = "SHOW LICENSE"
  }

  case object RefreshLicense extends LicenseStatement {
    override def sql: String = "REFRESH LICENSE"
  }
}
