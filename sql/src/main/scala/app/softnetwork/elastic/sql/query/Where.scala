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

package app.softnetwork.elastic.sql.query

import app.softnetwork.elastic.sql.`type`.{
  SQLAny,
  SQLArray,
  SQLNumeric,
  SQLTemporal,
  SQLType,
  SQLTypeUtils,
  SQLTypes
}
import app.softnetwork.elastic.sql.function.cond.Case
import app.softnetwork.elastic.sql.function._
import app.softnetwork.elastic.sql.function.cond.{
  Coalesce,
  ConditionalFunction,
  IsNotNull,
  IsNull,
  NumericReducer
}
import app.softnetwork.elastic.sql.function.convert.Conversion
import app.softnetwork.elastic.sql.function.geo.Distance
import app.softnetwork.elastic.sql.operator._
import app.softnetwork.elastic.sql.operator.math.ArithmeticExpression
import app.softnetwork.elastic.sql.schema.Schema
import app.softnetwork.elastic.sql._

import scala.annotation.tailrec

case object Where extends Expr("WHERE") with TokenRegex

sealed trait Criteria extends Updateable with PainlessScript {
  def operator: Operator

  /** This criterion with its own `NOT` flipped, when it can carry one.
    *
    * 🔴 Story BIDC-8 (review B-2/M-5). `WhereParser.predicate` is `criteria ~ (and|or) ~ not.? ~
    * criteria`, so a `NOT` written AFTER a predicate operator lands on the PREDICATE, and the
    * predicate used to emit it two different ways: `asFilter` wrapped the UN-negated right
    * criterion in an Elasticsearch `must_not` (which MATCHES a document that lacks the field,
    * inverting the per-predicate `false` collapse), while `painless` rendered `!(left && right)`
    * (which negates the WHOLE composite). MEASURED on live ES 8.18.3 over docs A / B /
    * field-absent: `WHERE NOT UPPER(x) = 'A' AND a = 1` returned `[2]` while the mirror order
    * `WHERE a = 1 AND NOT UPPER(x) = 'A'` returned `[2, 3]` — the same predicate, different rows by
    * writing order. Folding the NOT into the criterion it actually qualifies makes both paths agree
    * and puts the negation where `check` can fold it into the operator.
    */
  def negated: Option[Criteria] = None

  /** Comparisons whose two operands render `java.time` types that ANSI does not compare — today
    * exactly TIME against a date-carrying temporal (issue #384).
    *
    * 🔴 Asked of a SCHEMA-RESOLVED statement and of nothing else. Without a schema a bare column's
    * type is `Any`, so `CAST(ts AS TIME) > ts` is a TIME against an UNKNOWN and there is nothing to
    * reject — MEASURED: `Parser` validates the unresolved AST, where every such comparison is
    * indistinguishable from a legal one. That is why this is a separate method rather than an arm
    * of `validate()`: `validate()` runs at parse time, where the answer is not knowable yet.
    *
    * Recursive in ONE place, the way `dependencies` above already is, so a new `Criteria` subtype
    * cannot silently opt out of it.
    */
  def temporalComparisonErrors: Seq[String] = (this match {
    case Predicate(left, _, right, _, _) =>
      left.temporalComparisonErrors ++ right.temporalComparisonErrors
    case e: Expression             => e.temporalComparisonError.toSeq
    case relation: ElasticRelation => relation.criteria.temporalComparisonErrors
    case _                         => Nil
    // 🔴 ...and a CASE nested in an OPERAND is the same comparison again. `WHERE CASE WHEN
    // CAST(ts AS TIME) > ts THEN 1 ELSE 0 END = 1` puts the offending predicate inside the LEFT
    // operand of an equality, where the arm above sees only the equality itself. Found by review.
  }) ++ referencedIdentifiers.flatMap(Case.conditionsOf).flatMap(_.temporalComparisonErrors)

  /** Every TYPE refusal of this criteria tree once the column types are known: each comparison's
    * own rules ([[temporalComparisonErrors]]' TIME rule, then `Validation.typeError`), and every
    * type rule of the functions its operands apply (`chainTypeErrors`), a CASE nested in an operand
    * included.
    *
    * 🔴 Asked of a SCHEMA-RESOLVED statement only (`SingleSearch.validateResolved`): the lead's
    * ruling of 2026-10-05 -- no refusal before the column types are known. The same walk as
    * [[temporalComparisonErrors]], so a criteria type that one reaches, this one reaches too.
    *
    * `scripted`: whether every comparison of this tree runs as a SCRIPT -- a CASE condition does,
    * wherever the CASE sits. A `WHERE` / `HAVING` clause's own comparison of a BARE column with a
    * literal runs as a query on the column's mapping instead, which Elasticsearch judges itself
    * (`Expression.comparisonError`).
    */
  def typeErrors: Seq[String] = typeErrors(scripted = false)

  def typeErrors(scripted: Boolean): Seq[String] = ((this match {
    case Predicate(left, _, right, _, _) => left.typeErrors(scripted) ++ right.typeErrors(scripted)
    case e: Expression =>
      e.temporalComparisonError.toSeq ++ e.comparisonError(scripted).toSeq
    case relation: ElasticRelation => relation.criteria.typeErrors(scripted)
    case _                         => Nil
  }) ++ referencedIdentifiers.flatMap(chainTypeErrors) ++
    referencedIdentifiers
      .flatMap(Case.conditionsOf)
      .flatMap(_.typeErrors(scripted = true))).distinct

  def dependencies: Seq[Identifier] = this match {
    case Predicate(left, _, right, _, _) => left.dependencies ++ right.dependencies
    case c: Expression                   => c.dependencies
    case relation: ElasticRelation       => relation.criteria.dependencies
    case m: MultiMatchCriteria           => m.dependencies
    // Story 22.2 — a subquery node's LEFT operand is an ordinary outer identifier and must not be
    // hidden by the `case _` default below.
    case s: SubqueryCriteria => s.outerIdentifiers.flatMap(_.dependencies)
    case _                   => Nil
  }

  /** Every identifier this criteria names directly — both operands of an equality included.
    * Distinct from [[dependencies]], which returns the identifiers reached *through* an
    * identifier's functions and so is empty for a plain `a = 1`.
    */
  def referencedIdentifiers: Seq[Identifier] = this match {
    case Predicate(left, _, right, _, _) =>
      left.referencedIdentifiers ++ right.referencedIdentifiers
    case e: Expression =>
      e.identifier +: (e.maybeValue match {
        case Some(id: Identifier) => Seq(id)
        case _                    => Nil
      })
    case relation: ElasticRelation => relation.criteria.referencedIdentifiers
    case m: MultiMatchCriteria     => m.identifiers
    // Story 22.2 — the OUTER operand only. A subquery's own body is a separate scope; walking into
    // it here would make `derivedScopeCheck` and `SubqueryScope` read inner columns as outer ones.
    case s: SubqueryCriteria => s.outerIdentifiers
    case _                   => Nil
  }

  /** Every WHERE-subquery node of this criteria tree, in statement order (story 22.2).
    *
    * Relation wrappers and predicates recurse; a subquery's OWN body is NOT walked here — an inner
    * subquery is resolved when the inner statement crosses the seam itself (`api.search(inner)` ->
    * `resolveWithSchema(inner)`), which is what makes the recursion depth-unbounded without this
    * walker having to know about it.
    */
  def subqueries: Seq[SubqueryCriteria] = this match {
    case Predicate(left, _, right, _, _) => left.subqueries ++ right.subqueries
    case relation: ElasticRelation       => relation.criteria.subqueries
    case s: SubqueryCriteria             => Seq(s)
    case _                               => Nil
  }

  /** Story 22.5 -- every statement this criteria EMBEDS, in statement order.
    *
    * DERIVED from [[subqueries]] rather than written as a second `this match`: the two would be arm
    * lists over the SAME sealed hierarchy and could silently disagree about where a statement can
    * hide -- the one-key-two-derivations drift story 21.3 paid for four times. `subqueries` already
    * recurses through `Predicate` and the three `ElasticRelation`s and stops AT a subquery node
    * (its own body is a separate scope, walked by whoever owns that scope), which is exactly the
    * boundary [[CteSubstitution.referencedNames]] wants.
    */
  final def embeddedStatements: Seq[DqlStatement] = subqueries.map(_.query)

  /** The WRITE half of [[embeddedStatements]]: rebuild this criteria with `f` applied to every
    * statement it embeds. `eq`-preserving -- a subtree in which nothing changed is returned AS IS,
    * which is what makes [[CteSubstitution]] 's "never touch a body that references no CTE" test
    * meaningful.
    *
    * The structural arms are the same three shapes `subqueries` recurses through; the leaf arm
    * delegates to [[SubqueryCriteria.withQuery]], which is ABSTRACT.
    *
    * 🔴 What that buys, stated exactly: a new `SubqueryCriteria` cannot forget to take part -- the
    * compiler refuses it. It does NOT extend to a new `Criteria` subtype that is not a
    * `SubqueryCriteria`; such a type falls to `case _ => this` SILENTLY, and if it ever carries a
    * statement the failure mode is a CTE name inside `IN (SELECT ... FROM cte)` read as an INDEX
    * (`index_not_found` when absent, a wrong answer with HTTP 200 when an index of that name
    * exists). `Criteria` is sealed, so that would be an edit to THIS file -- which is the whole of
    * the protection, and it is a convention rather than a compiler guarantee.
    */
  def mapEmbeddedStatements(f: DqlStatement => DqlStatement): Criteria = this match {
    case p: Predicate =>
      val l = p.leftCriteria.mapEmbeddedStatements(f)
      val r = p.rightCriteria.mapEmbeddedStatements(f)
      if ((l eq p.leftCriteria) && (r eq p.rightCriteria)) p
      else p.copy(leftCriteria = l, rightCriteria = r)
    case n: ElasticNested =>
      val c = n.criteria.mapEmbeddedStatements(f)
      if (c eq n.criteria) n else n.copy(criteria = c)
    case c: ElasticChild =>
      val x = c.criteria.mapEmbeddedStatements(f)
      if (x eq c.criteria) c else c.copy(criteria = x)
    case p: ElasticParent =>
      val x = p.criteria.mapEmbeddedStatements(f)
      if (x eq p.criteria) p else p.copy(criteria = x)
    case s: SubqueryCriteria =>
      val q = f(s.query)
      if (q eq s.query) s else s.withQuery(q)
    case _ => this
  }

  def nested: Boolean = false

  def nestedElement: Option[NestedElement]

  def nestedElements: Seq[NestedElement] =
    this match {
      case p: Predicate          => p.nestedElements
      case r: ElasticRelation    => r.criteria.nestedElements
      case e: Expression         => e.nestedElement.toSeq
      case m: MultiMatchCriteria => m.criteria.nestedElements
      case _                     => Nil
    }

  def nestedCriteria(innerHitsName: String): Seq[Criteria] = {
    this match {
      case e: ElasticNested => e.criteria.nestedCriteria(innerHitsName)
      case _ =>
        nestedElements
          .find(n => n.innerHitsName == innerHitsName)
          .map(_ => this)
          .toSeq
    }
  }

  /** Every metric a bucket pipeline reading this criteria tree addresses, in statement order,
    * deduplicated by `metricPathKey`: what the `bucket_selector` script reads, what `buckets_path`
    * publishes, and -- for a materialized view -- the SELECT aliases its pivot must create.
    *
    * 🔴 ONE function for every consumer (#292): [[extractAllMetricsPath]] (the search bridges'
    * `buckets_path`), `MetricSelectorScript.nullAwareSelectorScript` (which of the metrics it reads
    * as SELECT returns them), `Having.metricNames` and the materialized-view rules all read it, so
    * the parameters a filter reads and the ones its path declares cannot drift apart. It walks both
    * operands of every leaf through `Expression.leafBucketMetrics`, so an aggregate on the value
    * side of a comparison, or inside a function argument, is never missed.
    */
  def bucketMetrics: Seq[Identifier] = {
    val all: Seq[Identifier] = this match {
      case Predicate(left, _, right, _, _) => left.bucketMetrics ++ right.bucketMetrics
      case relation: ElasticRelation       => relation.criteria.bucketMetrics
      case e: Expression                   => e.leafBucketMetrics
      case _                               => Nil
    }
    all.foldLeft(Seq.empty[Identifier]) { (acc, id) =>
      if (acc.exists(_.metricPathKey == id.metricPathKey)) acc else acc :+ id
    }
  }

  /** The `buckets_path` of a bucket pipeline reading this criteria tree: each metric of
    * [[bucketMetrics]] under its own key.
    */
  def extractAllMetricsPath: Map[String, String] =
    bucketMetrics.map(m => m.metricPathKey -> m.metricPathKey).toMap

  /** Extracts aggregation fields from criteria expressions (e.g. HAVING COUNT(*) > 1). Used to
    * ensure aggregations referenced only in HAVING/WHERE are included in the query. Note: returned
    * Fields are not updated against SingleSearch — they carry only the identifier and a computed
    * alias (metricName), which is sufficient for metric aggregation creation via
    * SQLAggregation.fromField.
    */
  def extractAggregationFields: Seq[Field] =
    this match {
      case Predicate(left, _, right, _, _) =>
        left.extractAggregationFields ++ right.extractAggregationFields
      case relation: ElasticRelation => relation.criteria.extractAggregationFields
      // 🔴 Issue #389 -- `bucketMetrics`, not `aggregations.nonEmpty` + `metricName`. An aggregate
      // written inside a function ARGUMENT (`HAVING ABS(COUNT(*)) > 1`) is not the identifier's own
      // aggregate, so `metricName` was `None` and NO aggregation was created for it: the selector
      // had no `params.count_all` to read even once it was taught to read one. It is also the
      // aggregate on the RIGHT of the comparison (`HAVING COUNT(*) > ABS(MAX(x))` emitted a script
      // reading `params.max_x` with no `max_x` aggregation anywhere -- MEASURED on `main`).
      case e: Expression =>
        (Seq(e.identifier) ++ e.maybeValue.collect { case id: Identifier => id })
          .flatMap(_.bucketMetrics)
          .flatMap { id =>
            id.metricName.map(name => Field(id, Some(Alias(name))))
          }
      // Story 22.2 — so `COUNT(x) IN (SELECT …)` is rejected by `Where.validate` exactly like any
      // other aggregate written in a WHERE clause.
      case s: SubqueryCriteria =>
        s.outerIdentifiers
          .filter(_.aggregations.nonEmpty)
          .flatMap(id => id.metricName.map(name => Field(id, Some(Alias(name)))))
      case _ => Seq.empty
    }

  def includes(
    bucket: Bucket,
    not: Boolean,
    bucketIncludesExcludes: BucketIncludesExcludes
  ): BucketIncludesExcludes =
    this match {
      case p @ Predicate(left, _, right, _, _) =>
        right.includes(
          bucket,
          p.includePolarityOfRight(not),
          left.includes(bucket, not, bucketIncludesExcludes)
        )
      case relation: ElasticRelation =>
        relation.criteria.includes(bucket, not, bucketIncludesExcludes)
      case m: MultiMatchCriteria => m.criteria.includes(bucket, not, bucketIncludesExcludes)
      case e: Expression         => e.includes(bucket, not, bucketIncludesExcludes)
      case _                     => bucketIncludesExcludes
    }

  def excludes(
    bucket: Bucket,
    not: Boolean,
    bucketIncludesExcludes: BucketIncludesExcludes
  ): BucketIncludesExcludes =
    includes(bucket, !not, bucketIncludesExcludes)

  def limit: Option[Limit] = None

  def update(request: SingleSearch): Criteria

  def group: Boolean

  def matchCriteria: Boolean = false

  lazy val boolQuery: ElasticBoolQuery =
    ElasticBoolQuery(group = group, matchCriteria = matchCriteria)

  def asFilter(currentQuery: Option[ElasticBoolQuery]): ElasticFilter

  def asBoolQuery(currentQuery: Option[ElasticBoolQuery]): ElasticBoolQuery = {
    currentQuery match {
      case Some(q) if q.group && !group => q
      case Some(q)                      => boolQuery.copy(filtered = q.filtered && !matchCriteria)
      case _                            => boolQuery // FIXME should never be the case
    }
  }

  private[this] def asGroup(script: String): String = if (group) s"($script)" else script

  override def out: SQLType = SQLTypes.Boolean

  /** A criterion's Painless is a comparison, so the value it emits is a BOOLEAN — and `baseType` is
    * what every `SQLTypeUtils.coerce` call site reads to learn the type of the string it was handed
    * (`coerce(in, to, ctx)` takes `expr = in.painless(ctx)` and `from = in.baseType`).
    *
    * Without this override an `Expression` inherits `FunctionChain.baseType`, which walks the
    * IDENTIFIER's function chain: `1 = 1` reported `BIGINT` (the left operand), `descr = 'x'`
    * reported the column's type. That has always been wrong, but it was INERT while no `(_,
    * BOOLEAN)` arm existed in `coerce` — every such pair fell to the identity fallback and the
    * comparison was emitted untouched, which happened to be right.
    *
    * 🔴 Story 21.8 part A added the `-> BOOLEAN` arms, and the lie became live. `CASE WHEN 1 = 1`
    * coerced an already-boolean comparison FROM `BIGINT`, so the numeric arm fired AND — because
    * the arm returns a primitive — the end-of-method null guard wrapped it, emitting
    *
    * {{{def param1 = (1 == 1 != null ? (def)((1 == 1 != 0)) : null); param1 ? "a" : "b"}}}
    *
    * which Elasticsearch refuses to compile. All five clients emitted that same script and were
    * rejected with `search_phase_execution_exception: all shards failed; compile error` (HTTP 400);
    * the REST-high-level legs' raw response carries the detail — `script_exception: compile error`
    * with the pointer at offset 14 and `caused_by class_cast_exception: "Cannot cast from [boolean]
    * to [java.lang.Object]."`. So every `CASE WHEN <comparison>` failed on every ES major — the
    * shape Superset and Tableau generate constantly, and the connection handshake's own `SELECT
    * CASE WHEN 1 = 1 …` probe, which is what caught it.
    *
    * Fixing it inside `coerce` is not possible: by the time an arm matches, a genuine `CAST(1 AS
    * BOOLEAN)` and this comparison are the same `(BIGINT, BOOLEAN)` pair. The source type has to be
    * right before `coerce` is called.
    *
    * `out` above already fixes the OUTPUT type to boolean for exactly this reason; the two facts
    * were simply never stated together. `Criteria` is the one place both belong, and `baseType`
    * here overrides `FunctionChain`'s by linearization for `Expression` (`Criteria` is its last
    * mixin).
    */
  override def baseType: SQLType = SQLTypes.Boolean

  override def painless(context: Option[PainlessContext]): String = this match {
    case p @ Predicate(left, op, _, maybeNot, group) =>
      // The same fold as `asFilter` (B-2): `A AND NOT B` renders as `A && <negated B>`, never as
      // `!(A && B)` — which negates the whole composite and, for an absent field, flipped a CASE
      // condition into its THEN branch where ANSI takes ELSE (review B-2 C2, measured).
      val right = p.emittedRight
      val notHandled = maybeNot.isEmpty || p.notConsumed
      // 🔴 Story BIDC-8 AD-9 — each operand is PARENTHESISED. An operand that carries a null guard
      // renders as a ternary, and `?:` has the LOWEST precedence in Painless, so the unparenthesised
      // composition `a == null ? false : (x) && b == null ? false : (y)` parses as
      // `a == null ? false : (((x) && b == null) ? false : (y))` — the second predicate silently
      // became part of the first one's condition. MEASURED at the baseline on `WHERE UPPER(status) =
      // 'A' AND id = 1` and on the all-bare-column twin; a filter cannot be composed from ternaries
      // without parentheses.
      val leftStr = s"(${left.painless(context)})"
      val rightStr = s"(${right.painless(context)})"
      val opStr = op match {
        case AND | OR => op.painless(context)
        case _        => throw new IllegalArgumentException(s"Unsupported logical operator: $op")
      }
      val not = maybeNot.nonEmpty && !notHandled
      if (group || not)
        s"${if (not) maybeNot.map(_.painless(context)).getOrElse("") else ""}($leftStr $opStr $rightStr)"
      else
        s"$leftStr $opStr $rightStr"
    case relation: ElasticRelation => asGroup(relation.criteria.painless(context))
    case m: MultiMatchCriteria     => asGroup(m.criteria.painless(context))
    case expr: Expression          => asGroup(expr.painless(context))
    case _ => throw new IllegalArgumentException(s"Unsupported criteria: $this")
  }
}

case class Predicate(
  leftCriteria: Criteria,
  operator: PredicateOperator,
  rightCriteria: Criteria,
  not: Option[NOT.type] = None,
  group: Boolean = false
) extends Criteria {

  /** Parenthesised where the user wrote parentheses (`group`), and wherever an operand binds LOOSER
    * than this predicate -- an `OR` under an `AND` -- whatever its flag, so the text always
    * re-parses to this tree under SQL precedence: a tree built by the parser never needs the second
    * rule, a tree rebuilt later (a relation wrapper stripped by `update`, a rewrite) may.
    */
  override def sql: String = {
    def operand(c: Criteria): String =
      if (PredicatePrecedence.bindsLooserThan(c, operator)) s"(${c.sql})" else c.sql
    val body =
      s"${operand(leftCriteria)} $operator${not.map(_ => " NOT").getOrElse("")} ${operand(rightCriteria)}"
    if (group) s"($body)" else body
  }

  /** The polarity the RIGHT criterion inherits when a `terms` include/exclude traversal walks this
    * predicate. The predicate's own `NOT` binds the RIGHT operand, and this IS its fold: the
    * criterion is evaluated over the same bucket with the sense flipped, so `notConsumed` holds by
    * construction and nothing downstream has to negate it again.
    *
    * 🔴 Named because it has TWO readers -- `Criteria.includes` and
    * `SingleSearch.keyChannelConflict` -- and the round-5 regression this replaces was exactly one
    * derivation written for one of two call sites that are the same function.
    */
  private[query] def includePolarityOfRight(not: Boolean): Boolean =
    (!not && this.not.isDefined) || (not && this.not.isEmpty)

  override def update(request: SingleSearch): Criteria = {
    val updatedPredicate = this.copy(
      leftCriteria = leftCriteria.update(request),
      rightCriteria = rightCriteria.update(request)
    )
    if (updatedPredicate.nested) {
      val unnested = unnest(updatedPredicate)
      ElasticNested(unnested, unnested.limit)
    } else
      updatedPredicate
  }

  override lazy val limit: Option[Limit] = leftCriteria.limit.orElse(rightCriteria.limit)

  private[this] def unnest(criteria: Criteria): Criteria = criteria match {
    case p: Predicate =>
      p.copy(
        leftCriteria = unnest(p.leftCriteria),
        rightCriteria = unnest(p.rightCriteria)
      )
    case r: ElasticNested => r.criteria
    case _                => criteria
  }

  /** The right criterion as it must be EMITTED, with this predicate's own `NOT` folded into it when
    * the criterion can carry one (story BIDC-8, review B-2). `sql` keeps rendering the `NOT` where
    * the user wrote it; only emission changes. When the criterion cannot carry a `NOT` (a nested
    * group, a relation) the old routing stands and `notConsumed` stays false, so nothing silently
    * changes shape.
    */
  /** 🔴 EVERY CONSUMER OF `Predicate.not`, ENUMERATED (round 10, LOW-1). Nothing listed them, which
    * is why BLOCKING-1 (a missing `negated` override) and LOW-1 (a site still reading
    * `rightCriteria` + `not`) both slipped through a round that was specifically about this fold:
    *
    *   1. `Criteria.painless`'s `Predicate` arm (`Where.scala`, ~:227) — the script form;
    *   1. `Predicate.asFilter` (just below) — the query-DSL form;
    *   1. `MetricSelectorScript.metricSelector` (`GroupBy.scala`, ~:378) — HAVING, via
    *      `right.negated`; it kept its OWN copy of the negation table until round 10 collapsed it
    *      into `Criteria.negated`, and that copy already had the `BetweenExpr` arm the shared one
    *      was missing — two tables, one right, one wrong;
    *   1. `ElasticBridge`'s nested/relation arm (`ElasticBridge.scala`, ~:135, and the es6 copy) —
    *      which deliberately does NOT fold, and that is the point of enumerating them.
    *
    * 🔴 THE FOLD IS NOT UNIFORM, and round 10 MEASURED why. It is valid exactly where the negated
    * criterion is evaluated over the SAME document. Under a NESTED relation the criterion runs over
    * a CHILD document inside an EXISTENTIAL, so `NOT` outside and `NOT` inside ask different
    * questions: `AND NOT replies.lastUpdated < d` means "no reply is before d" (a blog with no
    * replies qualifies), while the folded form asks "some reply is not before d" (it does not).
    * Aligning that fourth site by folding was tried and reverted; `SQLQuerySpec`'s "predicate with
    * distinct nested" fixture is what caught the flip, turning `must_not[nested] + filter` into
    * `must[nested, nested(… == false)]`.
    *
    * So the first three fold and the fourth does not, each for a stated reason.
    * `PainlessNullSurvivalSpec`'s source scan fails if a consumer appears that states NEITHER —
    * silence is the failure mode both round-10 defects had in common.
    *
    * What the four consumers can meet is set by the reducer (`WhereParser.reduceChain`): it builds
    * `Predicate.not` only where the scanner put it, on a right operand that is ONE condition. At
    * the head of an AND run after an OR (`a OR NOT b AND c`) that condition becomes a LEFT operand,
    * so the reducer folds the `NOT` into it through `negated` -- the criterion the grammar builds
    * for the same text at a condition's start -- and refuses by name a condition that cannot carry
    * its own `NOT`. The four consumers are unchanged.
    */
  private[query] lazy val (emittedRight: Criteria, notConsumed: Boolean) =
    not match {
      case Some(_) => rightCriteria.negated.map(_ -> true).getOrElse(rightCriteria -> false)
      case None    => rightCriteria -> false
    }

  override def asFilter(currentQuery: Option[ElasticBoolQuery]): ElasticFilter = {
    val query = asBoolQuery(currentQuery)
    // A folded NOT is part of the right criterion now, so it must NOT be wrapped in `must_not`:
    // `must_not` over a script MATCHES documents the script rejects, including those that lack the
    // field, which is the opposite of the three-valued reading the criterion itself emits (B-2).
    val negate = not.isDefined && !notConsumed
    // A child predicate writes into THIS bool only when it joins its operands with the same
    // operator (AND in `filter`, OR in `should`: associative, so flattening is exact). An operator
    // change opens a bool of its own, as a written group always did: shared, an OR under an AND put
    // its `should` clauses next to `filter` clauses, where Elasticsearch treats them as optional
    // (`minimum_should_match` defaults to 0 once a `filter` or `must` clause is present).
    def filterOf(c: Criteria): ElasticFilter = c match {
      case p: Predicate if !p.group && p.operator != operator =>
        p.copy(group = true).asFilter(Option(query))
      case other => other.asFilter(Option(query))
    }
    operator match {
      case AND =>
        (if (negate) query.not(filterOf(emittedRight)) else query.filter(filterOf(emittedRight)))
          .filter(filterOf(leftCriteria))
      case OR =>
        // 🔴 Under OR a negation that cannot fold into its criterion (a MATCH, a relation, a
        // group) is ONE of the alternatives: a `bool { must_not }` inside the `should`. Put in
        // this bool's own `must_not`, beside the `should` clauses, it was required of EVERY
        // document: `x = 50 OR NOT MATCH(k) AGAINST ('a')` answered `x = 50 AND NOT MATCH(…)`.
        // The negated MATCH keeps the documents where its columns have a value (the bridge's
        // `negationOnAll`), as SQL reads NOT over a NULL.
        (if (negate) query.should(ElasticBoolQuery(group = true).not(filterOf(emittedRight)))
         else query.should(filterOf(emittedRight)))
          .should(filterOf(leftCriteria))
    }
  }

  def nestedElement: Option[NestedElement] = None

  override def nestedElements: Seq[NestedElement] = {
    leftCriteria.nestedElements ++ rightCriteria.nestedElements
  }

  override def nested: Boolean =
    leftCriteria.nested && rightCriteria.nested

  override def matchCriteria: Boolean = leftCriteria.matchCriteria || rightCriteria.matchCriteria

  override def validate(): Either[String, Unit] =
    for {
      _ <- leftCriteria.validate()
      _ <- rightCriteria.validate()
    } yield ()

  override def nestedCriteria(innerHitsName: String): Seq[Criteria] =
    leftCriteria.nestedCriteria(innerHitsName) ++ rightCriteria.nestedCriteria(innerHitsName)
}

/** SQL precedence for the renderings of a criteria tree (`Predicate.sql`, `MetricSelectorScript`).
  * NOT a companion of `Predicate`: an explicit companion would drop the synthetic one's `Function5`
  * parent -- a binary change for no reason.
  */
private[query] object PredicatePrecedence {

  /** Does `operand`, as an operand of a predicate joined by `parent`, bind LOOSER than it -- an
    * `OR` under an `AND`, not written in parentheses? Then its text needs parentheses to keep its
    * meaning (SQL and Painless both bind AND tighter than OR). The transparent wrapper `update`
    * puts around a nested operand renders bare, so it is looked through; a written relation renders
    * its own.
    */
  private[query] def bindsLooserThan(operand: Criteria, parent: PredicateOperator): Boolean =
    operand match {
      case p: Predicate                       => !p.group && orUnderAnd(p, parent)
      case n: ElasticNested if n.fromCriteria => bindsLooserThan(n.criteria, parent)
      case _                                  => false
    }

  /** Is `operand` -- a predicate, seen through any relation -- joined by OR while its parent joins
    * by AND? Asked by `MetricSelectorScript`, whose Painless for a written group parenthesises the
    * group's OPERANDS and not the group itself, so the parent must parenthesise it, flag or not.
    */
  private[query] def orUnderAnd(operand: Criteria, parent: PredicateOperator): Boolean =
    operand match {
      case p: Predicate       => p.operator == OR && parent == AND
      case r: ElasticRelation => orUnderAnd(r.criteria, parent)
      case _                  => false
    }
}

/** A function that decides what a NULL argument means, and its arguments -- read by the group
  * filter's null guard (`Expression.bucketPipelineGuard`). `COALESCE` takes the first argument that
  * is not NULL, `GREATEST` / `LEAST` skip every NULL one: each is NULL only when every argument is.
  */
private[query] object NullDecider {
  def unapply(f: Function): Option[List[PainlessScript]] = f match {
    case coalesce: Coalesce      => Some(coalesce.values)
    case reducer: NumericReducer => Some(reducer.values)
    case _                       => None
  }
}

sealed trait ElasticFilter

case class ElasticBoolQuery(
  var innerFilters: Seq[ElasticFilter] = Nil,
  var mustFilters: Seq[ElasticFilter] = Nil,
  var notFilters: Seq[ElasticFilter] = Nil,
  var shouldFilters: Seq[ElasticFilter] = Nil,
  group: Boolean = false,
  filtered: Boolean = true,
  matchCriteria: Boolean = false
) extends ElasticFilter {
  def filter(filter: ElasticFilter): ElasticBoolQuery = {
    if (!filtered) {
      must(filter)
    } else if (filter != this)
      innerFilters = filter +: innerFilters
    this
  }

  def must(filter: ElasticFilter): ElasticBoolQuery = {
    if (filter != this)
      mustFilters = filter +: mustFilters
    this
  }

  def not(filter: ElasticFilter): ElasticBoolQuery = {
    if (filter != this)
      notFilters = filter +: notFilters
    this
  }

  def should(filter: ElasticFilter): ElasticBoolQuery = {
    if (filter != this)
      shouldFilters = filter +: shouldFilters
    this
  }

  def unfilteredMatchCriteria(): ElasticBoolQuery = {
    val query = ElasticBoolQuery().copy(
      mustFilters = this.mustFilters,
      notFilters = this.notFilters,
      shouldFilters = this.shouldFilters
    )
    // A MATCH-bearing bool that holds `should` clauses is ONE condition: an OR group
    // (`c = 1 AND (MATCH (t) AGAINST ('x') OR d = 1)`), or a MATCH over several columns. Spread into
    // this bool beside any other clause, its `should` clauses would turn optional (Elasticsearch
    // requires one only while the bool holds no `filter` / `must` clause) or merge with another
    // group's. So it is spread only when it is the whole condition, and kept whole otherwise, as
    // one scoring `must` clause.
    val whole =
      innerFilters.size == 1 && mustFilters.isEmpty && notFilters.isEmpty && shouldFilters.isEmpty
    innerFilters.reverse.map {
      case b: ElasticBoolQuery if b.matchCriteria && b.shouldFilters.nonEmpty && !whole =>
        query.must(b)
      case b: ElasticBoolQuery if b.matchCriteria =>
        b.innerFilters.reverse.foreach(query.must)
        b.mustFilters.reverse.foreach(query.must)
        b.notFilters.reverse.foreach(query.not)
        b.shouldFilters.reverse.foreach(query.should)
      case filter => query.filter(filter)
    }
    query
  }

}

sealed trait Expression extends FunctionChain with ElasticFilter with Criteria { // to fix output type as Boolean
  def identifier: Identifier
  def nestedElement: Option[NestedElement] = identifier.nestedElement
  override def nested: Boolean = identifier.nested
  override def group: Boolean = false
  override lazy val limit: Option[Limit] = identifier.limit
  override val functions: List[Function] = identifier.functions
  def maybeValue: Option[Token]
  def maybeNot: Option[NOT.type]
  def notAsString: String = maybeNot.map(v => s"$v ").getOrElse("")

  def valueAsString: String = maybeValue.map(v => s" $v").getOrElse("")

  /** A `NOT` on `=`, `<>`, `!=`, `<`, `<=`, `>`, `>=` is written BEFORE the column (`NOT c = 1`),
    * the only place the grammar reads it (`WhereParser.equality` / `comparison`): `c NOT = 1` does
    * not parse. LIKE and RLIKE -- `ComparisonOperator`s too -- read theirs AFTER the column only
    * (`c NOT LIKE 'x%'`), so the operator is matched by NAME, never by its trait.
    */
  override def sql: String = operator match {
    case EQ | NE | DIFF | GE | GT | LE | LT if maybeNot.isDefined =>
      s"$NOT $identifier $operator$valueAsString"
    case _ => s"$identifier $notAsString$operator$valueAsString"
  }

  override lazy val dependencies: Seq[Identifier] =
    maybeValue match {
      case Some(id: Identifier) => identifier.dependencies ++ id.dependencies
      case _                    => identifier.dependencies
    }

  override def includes(
    bucket: Bucket,
    not: Boolean,
    bucketIncludesExcludes: BucketIncludesExcludes
  ): BucketIncludesExcludes = {
    // Story IDENT-4 -- the SAME grouping key, not merely the same display name (`Bucket.sameKeyAs`):
    // a display name is shared by a self-join's two levels and by two functions of one column.
    identifier.bucket.find(_.sameKeyAs(bucket)) match {
      case Some(_) =>
        operator match {
          // These feed the ES `terms` include/exclude and its regex form, so they need the value
          // itself, never its SQL rendering: `.sql` carries the quote delimiters (which used to be
          // stripped for EQ/NE but not for LIKE/RLIKE, embedding `'` in the regex) and, since
          // string literals are escaped, would also carry `\\` for a value holding one backslash.
          // A value is written by `Bucket.keyFilterTexts`, the one writer of a key-filter value: a
          // number on a scripted key is sent in every text the key may print it as.
          case EQ =>
            if ((!not && maybeNot.isEmpty) || (not && maybeNot.isDefined))
              maybeValue match {
                case Some(v: Value[_]) if v.value.toString.nonEmpty =>
                  bucketIncludesExcludes.copy(values =
                    bucketIncludesExcludes.values ++ bucket.keyFilterTexts(v.value)
                  )
                case _ => bucketIncludesExcludes
              }
            else bucketIncludesExcludes
          case NE | DIFF =>
            if ((not && maybeNot.isEmpty) || (!not && maybeNot.isDefined))
              maybeValue match {
                case Some(v: Value[_]) if v.value.toString.nonEmpty =>
                  bucketIncludesExcludes.copy(values =
                    bucketIncludesExcludes.values ++ bucket.keyFilterTexts(v.value)
                  )
                case _ => bucketIncludesExcludes
              }
            else bucketIncludesExcludes
          case LIKE =>
            if ((!not && maybeNot.isEmpty) || (not && maybeNot.isDefined))
              maybeValue match {
                case Some(v: StringValue) if v.value.nonEmpty =>
                  // 🔴 The SHARED `toRegex`, not a third private translation. This line used to
                  // read `v.value.replaceAll("%", ".*")`, which neither translates `_` nor escapes
                  // a regex metacharacter -- while `metricSelector`'s scaladoc asserts the shared
                  // one is used and the query-DSL path really does use it. MEASURED on ES 8.18.3
                  // over the buckets `a.bZ`, `axbZ`, `ab`, `a1`:
                  //   `status LIKE 'a_'`   WHERE -> [a1, ab]   HAVING -> NO BUCKETS
                  //   `status LIKE 'a.b%'` WHERE -> [a.bZ]     HAVING -> [a.bZ, axbZ]
                  // Pre-existing and byte-identical to `455433ae`, so not a regression -- but a
                  // silent wrong answer found while working on this very channel.
                  // ⚠️ `RLIKE` below is RAW regex by definition and must NOT be translated.
                  bucketIncludesExcludes.copy(regex =
                    bucketIncludesExcludes.regex.orElse(Option(toRegex(v.value)))
                  )
                case _ => bucketIncludesExcludes
              }
            else bucketIncludesExcludes
          case RLIKE =>
            if ((!not && maybeNot.isEmpty) || (not && maybeNot.isDefined))
              maybeValue match {
                case Some(v: StringValue) if v.value.nonEmpty =>
                  bucketIncludesExcludes.copy(regex =
                    bucketIncludesExcludes.regex.orElse(Option(v.value))
                  )
                case _ => bucketIncludesExcludes
              }
            else bucketIncludesExcludes
          case _ =>
            bucketIncludesExcludes
        }
      case _ => bucketIncludesExcludes
    }
  }

  override lazy val isAggregation: Boolean = maybeValue match {
    case Some(v) => identifier.isAggregation || v.isAggregation
    case _       => identifier.isAggregation
  }

  override lazy val hasAggregation: Boolean = maybeValue match {
    case Some(v) => identifier.hasAggregation || v.hasAggregation
    case _       => identifier.hasAggregation
  }

  def hasBucket: Boolean = identifier.hasBucket || maybeValue.exists {
    case v: Identifier => v.hasBucket
    case v: Expression => v.hasBucket
    case _             => false
  }

  /** This predicate's operator with its own `NOT` folded in, where the operator set HAS a negated
    * spelling for it. `NOT x = 1` becomes `x != 1`; `NOT x LIKE 'a%'` stays `LIKE` and the negation
    * is rendered by [[painlessNot]] instead (review M-6). One derivation, so `check`, `painlessOp`
    * and the bridge cannot disagree about which operator is actually being emitted.
    */
  protected def effectiveOperator: Operator = operator match {
    case o: ComparisonOperator if maybeNot.isDefined => o.maybeNegated.getOrElse(o)
    case o                                           => o
  }

  /** The `!` to render in front of the check, if any.
    *
    * A comparison normally folds its NOT into the operator, so there is nothing left to render --
    * UNLESS the operator has no negated spelling (`LIKE`, `RLIKE`, `IN`, `BETWEEN`, `MATCH`), in
    * which case the whole check is negated here. The `!` lands INSIDE the null guard `painless`
    * emits, so an absent field still collapses to `false` instead of being inverted into a match:
    * ANSI three-valued logic, not `must_not` semantics.
    */
  def painlessNot: String = operator match {
    case o: ComparisonOperator if o.maybeNegated.isDefined => ""
    case _ => maybeNot.map(_.painless(None)).getOrElse("")
  }

  def painlessOp: String = effectiveOperator.painless(None)

  def painlessValue(context: Option[PainlessContext]): String =
    maybeValue match {
      case Some(value) => readingPainless(literalReading, value, context)
      case None        => ""
    }

  /** One operand as it is compared: a string literal by what the comparison reads it as
    * ([[literalReading]] -- the number, the boolean, or the temporal it spells, the last converted
    * exactly as `CAST('…' AS DATE)` / `CAST('…' AS TIMESTAMP)` converts it), anything else as it
    * renders.
    */
  protected def readingPainless(
    reading: Option[ComparisonRule.Reading],
    token: Token,
    context: Option[PainlessContext]
  ): String =
    reading match {
      case Some(t: ComparisonRule.TemporalReading) =>
        SQLTypeUtils.coerce(
          s""""${t.text}"""",
          SQLTypes.Varchar,
          t.sqlType,
          nullable = false,
          context
        )
      case Some(scalar) =>
        ComparisonRule.scalarPainless(scalar).getOrElse(painlessOperand(token, context))
      case None => painlessOperand(token, context)
    }

  /** One operand's Painless rendering. A `Token` that is not a [[PainlessScript]] has only its SQL
    * spelling to offer -- which is why `BetweenExpr` must go through this and not `toString`: a
    * `StringValue` renders `'A'` in SQL and `"A"` in Painless, and the SQL form is a syntax error
    * in a script.
    */
  protected def painlessOperand(token: Token, context: Option[PainlessContext]): String =
    token match {
      case v: PainlessScript => v.painless(context)
      case v                 => v.sql
    }

  /** `<param> LIKE '<pattern>'` (or RLIKE) as Painless.
    *
    * 🔴 Story BIDC-8 (review L-10). The generic `$param $painlessOp $value` fallback emitted `left1
    * .matches "A%"`, which is not Painless at all -- MEASURED on live ES 8.18.3: `invalid sequence
    * of tokens near ['"A%"']`. Two further spellings were MEASURED and REFUTED before this one:
    * `left1.matches("A.*")` gives `dynamic method [java.lang.String, matches/1] not found`, and
    * `java.util.regex.Pattern.compile("A.*").matcher(left1).matches()` gives `static method
    * [java.util.regex.Pattern, compile/1] not found` -- Painless deliberately whitelists NO
    * `Pattern.compile`, so a regex may only enter through a `/.../` literal. (⚠️ That refutation
    * also condemns `REGEXP_LIKE`'s emission at `function/string/package.scala:469`, which uses
    * `Pattern.compile` -- PRE-EXISTING, untouched here, recorded for the lead.)
    *
    * So the common patterns -- which is what a BI tool emits -- decompose into whitelisted `String`
    * methods, and only a pattern that genuinely needs a regex falls back to the literal. The regex
    * itself comes from the SHARED `toRegex`, the same translation the query-DSL path feeds to
    * `regexQuery` (`bridge/package.scala:825-827`), so the scripted and non-scripted spellings of
    * one SQL pattern read the same PATTERN -- a claim that was false until round 10 escaped the
    * regex metacharacters there. ⚠️ It is a claim about the pattern, not about the whole predicate:
    * on a MULTI-VALUED field the two routes still differ, because the native query matches if ANY
    * value matches while the script reads `doc['x'].value`. That is orthogonal to this method and
    * is recorded, not fixed.
    *
    * 🔴 THE EXACT RULE, because "only `%` patterns are safe" was MEASURED WRONG (round 10, HIGH-1):
    * the string-method fast path is taken when the pattern has NO `_` and `%` appears ONLY at the
    * ends. Everything else compiles to a Painless regex literal -- including patterns made only of
    * `%`, such as `'A%B'`. A regex literal needs `script.painless.regex.enabled`, which stock **ES
    * 6.8** leaves at `false`: there, `UPPER(status) LIKE 'A%B'` answers `illegal_state_exception:
    * Regexes are disabled` while `LIKE 'A%'` returns 200 on the same cluster.
    *
    * 📌 FUTURE IMPROVEMENT (recorded, not a defect; no issue filed). This decomposition is reached
    * ONLY for a function-wrapped identifier. A plain `LIKE` / `RLIKE` / `NOT LIKE` never enters
    * Painless at all -- it becomes a native `regexp` query (`bridge/package.scala:825-827`) -- and
    * the script path is chosen at `bridge/package.scala:657-697` (the identifier carries functions,
    * the single geo-`Distance` case excepted). For the case-folding functions, `UPPER(x)` /
    * `LOWER(x)` over a PLAIN column, the predicate is really a case-insensitive match, and
    * Elasticsearch has supported `case_insensitive: true` on `regexp` and `wildcard` queries since
    * **7.10**: that would be native, index-accelerated and free of the Painless whitelist entirely.
    * It is not available on ES 6.8, which would still need this decomposition or a loud rejection.
    * And it replaces nothing: a genuinely computed operand (`SUBSTRING(x, 1, 3) LIKE 'AB%'`,
    * `CONCAT`, `TRIM`, arithmetic) cannot be expressed as a native query at all, so the scripted
    * path and this decomposition are required for the general case. The improvement is an
    * optimisation for a recognisable subset.
    */
  private def likePainless(param: String, rawPattern: String, sqlWildcards: Boolean): String = {
    def lit(value: String): String = s""""${escapePainlessString(value)}""""
    // 🔴 Round 11 (M-2). `%%` means exactly what `%` means, but the fast-path test strips only ONE
    // leading and ONE trailing `%`, so `'%%A'` fell through to a regex — and the rule this method
    // documents ("no `_`, `%` only at the ends") was then false as written. MEASURED on live ES
    // 8.18.3, `UPPER(status) LIKE '%%A'` answered
    // `circuit_breaking_exception: Regular expression considered too many characters`, and on 6.8 it
    // is `Regexes are disabled`. Collapsing the runs first makes the documented rule TRUE and keeps
    // more patterns off the regex path on every version. The collapse is identity for LIKE.
    val pattern = if (sqlWildcards) rawPattern.replaceAll("%+", "%") else rawPattern
    if (sqlWildcards && !pattern.contains("_")) {
      val core = pattern.stripPrefix("%").stripSuffix("%")
      // 🔴 Round 10 (MEDIUM-1): NO `core.nonEmpty` precondition. `LIKE ''` fell through to the
      // regex branch and emitted `left1 ==~ //`, where `//` opens a Painless COMMENT —
      // `unexpected character [//))))]` on live ES 8.18.3, while the native `status LIKE ''`
      // answers `[]`. An empty core is meaningful in all four shapes: `''` is `equals("")`,
      // `'%'` is `endsWith("")` and `'%%'` is `contains("")`, both true for any non-null value.
      if (!core.contains("%")) {
        val leading = pattern.startsWith("%")
        val trailing = pattern.endsWith("%") && pattern.length > 1
        return (leading, trailing) match {
          case (false, false) => s"$param.equals(${lit(core)})"
          case (false, true)  => s"$param.startsWith(${lit(core)})"
          case (true, false)  => s"$param.endsWith(${lit(core)})"
          case (true, true)   => s"$param.contains(${lit(core)})"
        }
      }
    }
    val regex = if (sqlWildcards) toRegex(pattern) else pattern
    s"($param ==~ /${regex.replace("/", "\\/")}/)"
  } /*{
      operator match {
        case IsNull | IsNotNull => "null"
        case _                  => ""
      }
    }*/

  /** True when the right-hand side READS A DOCUMENT FIELD, i.e. renders a doc-value rather than a
    * literal.
    *
    * 🔴 It decides whether the narrowing below may fire. `.toLocalDate()` exists so that a
    * comparison against a DATE LITERAL types: the literal renders as `LocalDate.parse(…)`, so the
    * doc-value has to be narrowed to meet it. A date COLUMN on the other side renders a
    * `ZonedDateTime` and gets no such step, so narrowing only the left operand made the two sides
    * different Java types — MEASURED on ES 8.18, `WHERE LAST_DAY(d) = LAST_DAY(ts)` answered
    * `class_cast_exception: Cannot cast java.time.ZonedDateTime to
    * java.time.chrono.ChronoLocalDate`. Both sides or neither; a document field on the right means
    * neither.
    */
  protected def valueReadsDocumentField: Boolean =
    maybeValue.exists {
      case id: Identifier => id.name.trim.nonEmpty
      case _              => false
    }

  /** The type of the value the RIGHT-hand side RENDERS — the same question `Identifier.chainType`
    * answers for the left operand, asked on the right.
    *
    * 🔴 Issue #367, second half. `out` on a function-wrapped identifier is its COLUMN's type, so a
    * predicate with a function on BOTH sides chose its comparison from the wrong one and coerced
    * the left operand towards the wrong target. MEASURED on ES 8.18:
    *
    *   - `WHERE YEAR(d) = YEAR(ts)` emitted `left1.isEqual(param2)` over two `int`s and answered
    *     `dynamic method [java.lang.Integer, isEqual/1] not found`;
    *   - `WHERE DATE_FORMAT(d,'yyyy') = DATE_FORMAT(ts,'yyyy')` did the same over two `String`s;
    *   - `WHERE CAST(num AS INT) = CAST(other AS INT)` wrapped the LEFT in `String.valueOf(…)` —
    *     because the common supertype of INT and the right-hand COLUMN's KEYWORD is a string — and
    *     compared `"7"` with `7`: zero rows, HTTP 200, for documents that match.
    *
    * The fix that made the left operand honest is the fix here, at the two places that read the
    * right-hand type: this predicate's target type, and `check`'s per-type dispatch.
    */
  protected def valueType: SQLType =
    literalReading
      .map(_.sqlType)
      .getOrElse(maybeValue match {
        case Some(id: Identifier)    => id.chainType
        case Some(v: PainlessScript) => v.out
        case Some(other)             => other.out
        case None                    => SQLTypes.Any
      })

  /** What a STRING literal on the right is READ as -- the ONE comparison rule
    * (`ComparisonRule.readingOf`), against the type the left operand is DECLARED with: `COALESCE(n,
    * 0) = '3'` compares a number with the number 3, `d + 1 > '2024-01-01'` a date with a date, as
    * SQL engines read an untyped literal by what it is compared with.
    *
    * A temporal is rendered by the very `<string> -> <temporal>` conversion a `CAST` uses
    * ([[painlessValue]]) and reconciled with the left operand like any typed temporal; a number or
    * a boolean renders as one.
    *
    * It decides only what a SCRIPT renders: a bare column compared with a literal in a `WHERE` runs
    * as a query on the column's mapping, which never renders this comparison.
    *
    * A comparison that reads an AGGREGATE is a group filter, and a group filter reads every metric
    * as a NUMBER -- a date metric as epoch milliseconds -- so while the metric's type is still
    * unknown (before the schema is attached, or when none ever is) a literal is read there as the
    * number or the instant it spells: nothing else can be compared with a metric. `HAVING MAX(n) >
    * '4'` therefore renders the same comparison before and after resolution; the type rule judges
    * it once the type is known.
    *
    * Computed ONCE per comparison and memoised (`ComparisonRule` says why with no lock): the type
    * rule and every type question of the rendering ([[valueType]], [[comparisonTargetType]],
    * `check`'s dispatch) ask it, and a reading is a parse. Attaching the schema COPIES the
    * comparison (`update`), so the reading a resolved statement holds is read against the resolved
    * types.
    */
  protected def literalReading: Option[ComparisonRule.Reading] =
    _literalReading(maybeValue.flatMap(readingFor))

  private[this] val _literalReading = new SQLTypeUtils.PerScope[Option[ComparisonRule.Reading]]

  /** What a STRING literal on the LEFT is read as, beside the right-hand side -- the one comparison
    * rule's reading (`ComparisonRule.readingOf`) against the type the right-hand side is DECLARED
    * with, the reading the type rule judges ([[mismatchWith]]): `'1.5' < COALESCE(n, 0)` compares
    * the whole number 2 with a number, `'2024-01-01' < d` a date with a date, `'true' = b` a
    * boolean with a boolean, exactly as their mirrors `COALESCE(n, 0) > '1.5'`, `d > '2024-01-01'`
    * and `b = 'true'` do. The rendering reads it too ([[leftOperand]], [[operandRenderedType]]), so
    * what is judged is what runs: the literal used to render as its TEXT (`"3" == param1`), which
    * Painless compares with a number as never equal -- `WHERE '3' = n` answered no row and `<>`
    * every row (measured on Elasticsearch 8.18.3), `'2' < n` failed the shard.
    *
    * A comparison of one operand and one value only (`GenericExpression`, `Comparison`): an IN or a
    * BETWEEN with a literal on its left keeps its rendering. No reading -- a literal that spells no
    * value of the other's type, an operand of unknown type -- keeps the literal's bytes. Computed
    * ONCE per comparison and memoised like [[literalReading]].
    */
  protected def leftLiteralReading: Option[ComparisonRule.Reading] =
    _leftLiteralReading(this match {
      case _: GenericExpression | _: Comparison
          if ComparisonRule.stringLiteral(identifier).isDefined =>
        maybeValue.flatMap(value =>
          ComparisonRule.readingOf(identifier, ComparisonRule.declaredTypeOf(value))
        )
      case _ => None
    })

  private[this] val _leftLiteralReading =
    new SQLTypeUtils.PerScope[Option[ComparisonRule.Reading]]

  /** The type the left operand is DECLARED with (`ComparisonRule.declaredTypeOf`), which every
    * literal of this comparison is read against and the type rule judges: computed ONCE, and
    * memoised like [[literalReading]].
    *
    * 🔴 A declared type may answer differently while a computed column is validated than in a query
    * (a conditional over an `ARRAY<X>` arm is VARCHAR there and INT in a query, SCHEMA-5b), and
    * outside a query than in one (a conditional holding a literal read as a date is text there,
    * A-92): this type and every reading read against it ([[literalReading]],
    * [[leftLiteralReading]], an IN's and a BETWEEN's) keep one answer per scope
    * (`SQLTypeUtils.PerScope`, A-95), and no scope reads another's.
    */
  protected def operandDeclaredType: SQLType =
    _operandDeclaredType(ComparisonRule.declaredTypeOf(identifier))

  private[this] val _operandDeclaredType = new SQLTypeUtils.PerScope[SQLType]

  /** What `value` -- the right-hand side, a `BETWEEN` bound, an `IN` element -- is read as against
    * this comparison's left operand ([[literalReading]]).
    */
  protected def readingFor(value: Token): Option[ComparisonRule.Reading] =
    ComparisonRule.stringLiteral(value).flatMap { text =>
      val declared = operandDeclaredType
      ComparisonRule.readingOf(value, declared).orElse {
        if (identifier.hasAggregation && declared.isUnknown)
          ComparisonRule.numberOf(text).orElse(ComparisonRule.temporalOf(text, SQLTypes.Timestamp))
        else None
      }
    }

  /** What a BARE column's query sends for the string literal `value`, read as `reading`, when the
    * one comparison rule ROUNDED it (R-54): beside a whole-declared column, the whole number a
    * fractional or exponent text rounds to (`'1.5'` -> `2`, `'1.0'` -> `1`, `'1e3'` -> `1000`), so
    * Elasticsearch compares what the type rule and every scripted rendering compare. `None` -- the
    * literal's own text, its bytes kept -- for a whole-number text, a text that reads as no number,
    * a column of another or of no known type (no schema).
    */
  protected def queryTextOf(
    value: Token,
    reading: Option[ComparisonRule.Reading]
  ): Option[String] =
    reading match {
      // an `ARRAY<X>` column is its element X, as the reading judges it (SCHEMA-6 D7: a term or a
      // range query matches each element; `ComparisonRule.readingOf` reads `operandType` too)
      case Some(ComparisonRule.NumberReading(painless, false))
          if ComparisonRule.wholeNumberType(SQLTypeUtils.operandType(operandDeclaredType)) =>
        ComparisonRule
          .stringLiteral(value)
          .filterNot(ComparisonRule.spellsWholeNumber)
          .map(_ => painless.stripSuffix("L"))
      case _ => None
    }

  /** What a bare column's query sends for the right-hand side `value` ([[queryTextOf]] over
    * [[literalReading]]): both bridges' comparison arms read it; LIKE / RLIKE keep the text.
    */
  private[sql] def queryText(value: Token): Option[String] =
    if (maybeValue.exists(_ eq value)) queryTextOf(value, literalReading)
    else queryTextOf(value, readingFor(value))

  /** The JAVA type the RIGHT-hand side renders — what `Identifier.renderedType` answers for the
    * left operand, asked on the right (issue #384).
    *
    * [[valueType]] stays the SQL type because that is what `check`'s per-type dispatch needs: it
    * picks the comparison SPELLING (`isBefore` / `compareTo` / `==`), which follows the SQL type.
    * This one decides what the two sides must be CONVERTED to, which follows the Java type, and the
    * two questions had one answer for as long as only the left operand was ever converted.
    *
    * A non-identifier value is its own producer — a DATE literal renders `LocalDate.parse(…)` — so
    * `out` is already the Java type for it.
    */
  protected def valueRenderedType: SQLType =
    maybeValue match {
      case Some(id: Identifier) => id.renderedType
      case _                    => valueType
    }

  /** Can the doc-value of this identifier be a TEMPORAL at run time? `Any` means the column's type
    * is UNKNOWN — no schema was attached — and the narrowing below has always been applied there,
    * which the no-schema bridge fixtures pin; only a column KNOWN to be something else may skip it.
    * Issue #367: "not known to be temporal" and "known not to be temporal" are different answers,
    * and confusing them dropped `.toLocalDate()` from three fixtures that need it.
    */
  private def mayBeTemporal(identifier: Identifier): Boolean =
    identifier.baseType == SQLTypes.Any || identifier.baseType.isInstanceOf[SQLTemporal]

  /** The JAVA type the LEFT operand renders — `Identifier.renderedType`, plus the one thing that
    * derivation cannot see (issue #384).
    *
    * 🔴 [[leftOperand]] INJECTS a narrowing onto the operand when the right-hand side is a DATE (or
    * TIME) LITERAL: the literal renders `LocalDate.parse(…)`, so the doc-value is given
    * `.toLocalDate()` to meet it. That injection happens AFTER the type is computed and changes
    * what the operand renders, so asking the chain alone answers TIMESTAMP for something that
    * renders a `LocalDate`.
    *
    * Getting this wrong is not theoretical: the first version of this fix promoted the LITERAL of
    * `DATE_ADD(d, INTERVAL 1 DAY) = CAST('2025-01-31' AS DATE)` to a `ZonedDateTime` while the
    * narrowed operand stayed a `LocalDate` — caught by `PredicateTransformSurvivalSpec`'s interval
    * pin, which exists for exactly this class of mistake.
    *
    * The condition is the injection's own, stated once so the two cannot drift.
    */
  protected def operandRenderedType: SQLType =
    leftLiteralReading match {
      // a literal on the left renders what it is read as ([[leftLiteralReading]], A-42)
      case Some(reading) => reading.sqlType
      case None          => if (narrowsToValueType) valueType else identifier.renderedType
    }

  /** Will [[leftOperand]] narrow the operand to the right-hand side's DATE/TIME type? The same
    * predicate the injection uses — `originalType == Any` says this identifier NAMES a column, the
    * column may be temporal, and the right side is a LITERAL (a document field on the other side
    * renders a `ZonedDateTime` of its own and gets no narrowing: both sides or neither).
    */
  private def narrowsToValueType: Boolean =
    identifier.originalType == SQLTypes.Any && mayBeTemporal(identifier) &&
    !valueReadsDocumentField &&
    (valueType == SQLTypes.Time || valueType == SQLTypes.Date && !reportsTimeOfDay)

  /** Does the left operand carry a time of day -- it REPORTS a TIMESTAMP or a DATETIME, read from a
    * column DECLARED as one -- so that a DATE beside it is compared as its UTC midnight, as DuckDB
    * compares it, and the operand is never narrowed to its day? `ts > CASE … END` over two DATE
    * arms narrowed `ts` to `.toLocalDate()` and kept no document of the DATE's own day:
    * `2024-01-31T10:30Z` was not after `2024-01-31`. The DATE side is promoted instead
    * (`comparisonTargetType`, `promotedRight`).
    *
    * A chain over a DATE column keeps its narrowing: `DATE_TRUNC(d, MONTH)` reports a TIMESTAMP at
    * a midnight, its day. A column whose type is unknown (no schema) carries none, and keeps the
    * narrowing the no-schema fixtures pin. Asked in a query only: an ingest processor and a
    * transform keep their bytes.
    */
  private def reportsTimeOfDay: Boolean = {
    def timeOfDay(t: SQLType) = t == SQLTypes.Timestamp || t == SQLTypes.DateTime
    !SQLTypeUtils.rendersOutsideQuery && timeOfDay(identifier.reportedType) &&
    timeOfDay(identifier.declaredType)
  }

  /** The type BOTH operands are reconciled to before they are compared.
    *
    * 🔴 Extracted so there is ONE answer (issue #384). It used to be computed inside
    * [[leftOperand]], where only the left operand could see it, and the right one was rendered raw
    * by [[painlessValue]] — which is the whole defect: `ts > CAST(d AS DATE)` promoted the side
    * that was already a `ZonedDateTime` and left the `LocalDate` alone.
    */
  protected def comparisonTargetType: SQLType =
    implicitComparisonTarget.getOrElse(renderedTargetType)

  /** [[comparisonTargetType]] of a pair main compares: from what both sides render. */
  private def renderedTargetType: SQLType = {
    val operandType = operandRenderedType
    maybeValue match {
      // 🔴 Two numbers are compared as numbers, with NO widening. Painless compares boxed numerics
      // numerically (MEASURED on ES 8.18 for `==`, `>`, `contains` and a BETWEEN pair, across
      // Integer/long/double mixes), and the parameter shortcut in [[painless]] has always emitted
      // the comparison with no conversion at all — so skipping it here is what keeps the two paths
      // agreeing rather than a shortcut of its own.
      //
      // It is also the difference between working and a 400: a widening renders as the PRIMITIVE
      // cast `((long) <operand>)`, and the operand of a function chain is a null-guarded ternary,
      // which Painless types as `Object` — `CAST(num AS INT) = 9` compiled to
      // `(def)(((long) (param1 != null ? … : null)))` and Elasticsearch answered `script_exception:
      // compile error` (MEASURED). That is the same unification rule as story 21.8's
      // method-inside-the-guard: a conversion may not wrap a guarded ternary.
      case Some(_) if operandType.isInstanceOf[SQLNumeric] && valueType.isInstanceOf[SQLNumeric] =>
        operandType
      // 🔴 Issue #384 — the common super type is computed from what BOTH sides RENDER. Reading the
      // right side's SQL type here made `CAST(d AS DATE) > DATE_TRUNC(ts, MONTH)` ask for
      // `leastCommonSuperType(DATE, TEMPORAL)`, which is DATE, and a DATE target then told the
      // left operand it was already there — while the right was rendering a `ZonedDateTime`.
      case Some(_) => SQLTypeUtils.leastCommonSuperType(List(operandType, valueRenderedType))
      case None    => operandType
    }
  }

  /** ANSI SQL defines no comparison between a TIME and a date-carrying temporal: a `LocalTime` has
    * no date, so promoting it to a `ZonedDateTime` would have to invent one (issue #384, lead
    * decision D-2 — reject, do not guess).
    *
    * Without this the two sides reach Painless as different types and Elasticsearch fails the shard
    * with `Cannot cast java.time.ZonedDateTime to java.time.LocalTime` — loud, but naming neither
    * the column nor the SQL that produced it. `SQLTypeUtils.coerce` has no `(Time, _)` SOURCE arm
    * and is not given one: there is no correct value to emit.
    *
    * ⚠️ TIME against TIME is legal and untouched — `CAST(ts AS TIME) = CAST('07:00:00' AS TIME)`
    * compares two `LocalTime`s and works.
    *
    * ⚠️ Comparison operators only. `BETWEEN` and `IN` carry a pair / a list rather than one
    * comparable operand, and `BETWEEN` belongs to issue #381.
    */
  def temporalComparisonError: Option[String] = {
    def dateCarrying(t: SQLType): Boolean =
      t == SQLTypes.Date || t == SQLTypes.DateTime || t == SQLTypes.Timestamp
    val l = operandRenderedType
    val r = valueRenderedType
    if (!operator.isInstanceOf[ComparisonOperator]) None
    else if ((l == SQLTypes.Time && dateCarrying(r)) || (r == SQLTypes.Time && dateCarrying(l)))
      Some(
        s"Type mismatch: a TIME value cannot be compared with a ${if (l == SQLTypes.Time) r.typeId
        else l.typeId} value in expression: $this"
      )
    else None
  }

  /** Do the two operands render DIFFERENT `java.time` types, so that the right one has to be moved
    * to meet the left (issue #384)?
    *
    * 🔴 NEVER in a PROCESSOR context, and this is not a precaution — it is a measured regression
    * the first version shipped. In an ingest script the operand is not a doc-value: a DATE column
    * renders `(ctx.d instanceof String ? LocalDate.parse(…).atStartOfDay(Z) : Instant.ofEpochMilli(
    * ctx.d).atZone(Z))`, already a `ZonedDateTime`, so `.atStartOfDay(…)` is `dynamic method
    * [java.time.ZonedDateTime, atStartOfDay/1] not found` — #368's rule again. And the failure is
    * INVISIBLE: `ScriptProcessor` sets `ignore_failure = true`, so `CREATE TABLE t (… c INT SCRIPT
    * AS (CASE WHEN ts > CAST(d AS DATE) THEN 1 ELSE 0 END))` indexed documents with no `c` at all.
    * MEASURED on real ES 8.18.3 through the DDL path, for both the string and the epoch-millis
    * document shapes. The LEFT operand has always had this guard (it routes through
    * `processorTemporal` rather than `coerce`); the right one needs the same.
    *
    * ⚠️ The TRANSFORM (materialized-view) context is NOT excluded and must not be: it reads
    * `doc['x'].value`, so its operands are the same `java.time` objects a query's are.
    *
    * 🔴 TEMPORAL mismatches only (lead decision D-3). Full symmetry would also convert string and
    * numeric right-hand sides, which are compared today with no conversion on either side; keeping
    * the condition here is what makes "every non-temporal predicate is byte-identical" a property
    * of the code rather than a claim about a test run.
    *
    * ⚠️ It says the two RENDERINGS disagree, not that `coerce` has an arm for the pair. Where it
    * has none the promotion is the identity and only the binding below remains — visible today only
    * for a TIME source, which [[temporalComparisonError]] refuses before it can execute.
    */
  /** In an INGEST script, does this operand still render the RAW `ctx.<field>` — so that it is the
    * one that has to be PARSED (issue #384, item 3)?
    *
    * 🔴 The parse belongs to the BARE column read and to nothing else. A chain has ALREADY had it
    * inserted, inside itself, by `coerce`'s own processor arm — `DATE_TRUNC(d, MONTH)` renders
    * `(ctx.d instanceof String ? … : Instant.ofEpochMilli(ctx.d)…).withDayOfMonth(1)`. Applying it
    * again to THAT hands `Instant.ofEpochMilli` a `ZonedDateTime`, which throws, and
    * `ignore_failure = true` turns the throw into a computed column that is simply ABSENT.
    *
    * MEASURED on real ES 8.18.3 via `_ingest/pipeline/_simulate`, for both the string and the
    * epoch-millis document shapes, over `CASE WHEN <cmp> THEN 1 ELSE 0 END`: **8 of 12 comparison
    * shapes produced no column**, byte-identical on `origin/main`, so all of it is pre-existing.
    * The exact split, re-counted after review challenged a looser one: **5** are this double parse
    * (`CAST(d AS DATE) > ts`, `DATE_TRUNC(d, MONTH) > ts`, `LAST_DAY(d) > ts`, `DATE_ADD(ts,
    * INTERVAL 1 DAY) > ts`, `CAST(d AS DATE) > CAST(ts AS TIMESTAMP)`), **2** are the right operand
    * never being parsed (`d > ts`, `ts > d`), and the **1** remaining (`d > CAST('2025-01-01' AS
    * DATE)`) is the parameter shortcut in [[painless]] discarding the coercion — a separate cause,
    * NOT fixed here.
    *
    * ⚠️ And 7 of the 8 are SILENT, not 8: `LAST_DAY(d) > ts` emits Painless that does not compile,
    * so Elasticsearch refuses the pipeline and the DDL fails loudly. The other seven are swallowed
    * by `ignore_failure = true`.
    *
    * The previous guard asked whether the CHAIN TYPE was temporal, which a chain that has already
    * parsed itself answers YES to — that is #373 item 7's guard, one level too coarse. Asking
    * whether any function has been applied is what separates the two, and it is the same shape as
    * #367's rule 1: the operand may be treated as the raw column only while it still IS the raw
    * column.
    */
  protected def parsesAsBareColumn(id: Identifier): Boolean =
    id.functions.isEmpty &&
    (id.chainType == SQLTypes.Any || id.chainType.isInstanceOf[SQLTemporal])

  /** Does an ingest processor read the LEFT operand as the parse of a bare temporal column
    * ([[leftOperand]]'s `processorTemporal`, story TF-1c Q4)? Then the operand is no longer the
    * parameter, and the parameter shortcut of `comparisonPainless` must not compare the latter.
    */
  private def processorParsesBareColumn(ctx: PainlessContext): Boolean =
    ctx.isProcessor && leftLiteralReading.isEmpty && identifier.originalType == SQLTypes.Any &&
    parsesAsBareColumn(identifier) && SQLTypeUtils.parsesInProcessor(identifier.declaredType)

  /** The RIGHT operand's ingest-script parse — the symmetric half of [[parsesAsBareColumn]] (issue
    * #384, item 3).
    *
    * Only the LEFT operand was ever parsed, so `CASE WHEN d > ts …` compared a parsed
    * `ZonedDateTime` with the raw `ctx.ts` and the column vanished. A right operand carrying a
    * chain is left alone for exactly the reason the left one is: it has already parsed itself.
    */
  protected def processorParsedRight(ref: String, context: Option[PainlessContext]): String =
    maybeValue match {
      case Some(id: Identifier)
          if context.exists(_.isProcessor) && id.originalType == SQLTypes.Any &&
            parsesAsBareColumn(id) =>
        SQLTypeUtils.processorTemporal(ref, id.declaredType).getOrElse(ref)
      case _ => ref
    }

  protected def rightNeedsTemporalPromotion(context: Option[PainlessContext]): Boolean = {
    val from = valueRenderedType
    val to = comparisonTargetType
    from != to && from.isInstanceOf[SQLTemporal] && to.isInstanceOf[SQLTemporal] &&
    !context.exists(_.isProcessor)
  }

  /** The RIGHT operand, promoted to [[comparisonTargetType]] (issue #384).
    *
    * ⚠️ NOT applied inside `check`: `bucketPipelineCheck` calls that with `params.<metric>`
    * operands, which are epoch-millis doubles and have no `java.time` type to reconcile. The five
    * call sites are all in [[painless]].
    */
  protected def promotedRight(ref: String, context: Option[PainlessContext]): String =
    implicitComparisonTarget match {
      // SCHEMA-5b D6 / D7: the right side of an implicit cast, converted to the type the pair is
      // compared in; it is never NULL here (every route below tests it first)
      case Some(target) =>
        SQLTypeUtils.implicitCast(ref, valueRenderedType, target, nullable = false, context)
      case None => promotedRendered(ref, context)
    }

  private def promotedRendered(ref: String, context: Option[PainlessContext]): String =
    if (rightNeedsTemporalPromotion(context))
      SQLTypeUtils.coerce(ref, valueRenderedType, comparisonTargetType, nullable = false, context)
    else processorParsedRight(ref, context)

  /** The operand of this criterion, rendered ONCE, as `(chain, coerced)` — see the note at the
    * bottom of the method.
    */
  protected def leftOperand(context: Option[PainlessContext]): (String, String) = {
    // 🔴 Issue #367 — BOTH the target and the source of the coercion are read from the type the
    // operand's RENDERING really has, not from the column's. With `identifier.out` here,
    // `WEEKDAY(d) = 0` asked for the common supertype of TIMESTAMP and BIGINT and then converted
    // the extracted `int` as though it were a date. Issue #384 moved those two derivations up to
    // `operandRenderedType` / `comparisonTargetType`, where the RIGHT operand can read them too.

    /** 🔴 The coercion arms are keyed on the JAVA type of the string that was rendered, and a
      * TEMPORAL chain over a TEMPORAL column does not change it: `doc['d'].value` is a
      * `ZonedDateTime` and every adjuster in the family returns the RECEIVER's own type
      * (`with(TemporalAdjusters…)`, `truncatedTo`, `plus`) — #368's rule, restated. So the chain's
      * SQL type can say DATE while the value is still a `ZonedDateTime`, and coercing DATE ->
      * TIMESTAMP then emits `.atStartOfDay(…)`, which is declared on `LocalDate` alone. MEASURED on
      * ES 8.18: `WHERE LAST_DAY(d) = ts` answered `dynamic method [java.time.ZonedDateTime,
      * atStartOfDay/1] not found`, where the same query WORKED before that fix — found by review,
      * and pinned by `PredicateTransformSurvivalSpec` plus an executed row in
      * `PredicateFunctionResultSpec`.
      *
      * The exception is the narrowing the block below injects: when the target really is DATE (or
      * TIME) the operand is given `.toLocalDate()` / `.toLocalTime()` first, so the two types agree
      * again.
      *
      * A chain whose BASE is not temporal is untouched by any of this: `DATE_PARSE(name, …)`
      * renders `LocalDate.parse(…)`, a genuine `LocalDate`, so DATE -> TIMESTAMP is correct there.
      */
    // 🔴 Issue #384 — ONE derivation, `Identifier.renderedType`, replaces the four-clause override
    // and the `convertsToLocal` predicate that used to sit here. That predicate enumerated the
    // producers BY CLASS (`case c: Conversion if targetType == Date`) and so could not see
    // `DATE_PARSE`, could not see a `CAST` with a preserving function above it, and excluded TIME.
    // `renderedType` asks the FUNCTION instead (`producesOutputJavaType`), which is the only place
    // the answer is knowable — see there for why it is not `foldsOntoOperand`.
    val operandType = operandRenderedType
    val targetedType = comparisonTargetType
    context match {
      case Some(ctx) =>
        ctx.addParam(identifier) match {
          case Some(_) =>
            // 🔴 `originalType == Any` means "this identifier NAMES a column", NOT "that column is
            // temporal" — so this narrowing fired for any column at all, and `DATE_PARSE(iso,
            // 'yyyy-MM-dd') = CAST('2025-01-06' AS DATE)` over a KEYWORD column emitted
            // `doc['iso'].value.toLocalDate()`: `.toLocalDate()` on a `String`, which fails the
            // shard. MEASURED on ES 8.18, before and after this fix — the narrowing predates it —
            // and it is the last reason a `DATE_PARSE` predicate could not work. The doc-value is a
            // temporal only when the COLUMN is, which `baseType` is the thing that knows. The
            // condition is `narrowsToValueType`'s, which the types of this comparison read (#292).
            // ...but never the RAW `ctx` value an ingest processor parses (story TF-1c, Q4): its
            // parse is narrowed instead, inside its NULL test (`coerced` below)
            if (narrowsToValueType && !processorParsesBareColumn(ctx))
              valueType match {
                case SQLTypes.Date =>
                  identifier.addPainlessMethod(".toLocalDate()")
                case SQLTypes.Time =>
                  identifier.addPainlessMethod(".toLocalTime()")
                case _ =>
              }
          case _ => // do nothing
        }
      case _ => // do nothing
    }
    // 🔴 ONE render, and the pair is what the caller needs (issue #367): `chain` is the operand as its
    // function chain renders it, `coerced` is that with the target-type conversion on top. The
    // shortcut in `painless` is sound exactly when the parameter IS the chain, so it must compare
    // against `chain` and not against `coerced` — a numeric widening is not a chain that failed to
    // fold.
    //
    // 🔴 It is ONE render because a render is not idempotent, MEASURED twice: a repeat render after
    // the right-hand side registered its parameter RE-RESOLVES onto it (`DATE_ADD(d, INTERVAL 1 DAY)
    // = CAST(…)` appended `.plus(1, ChronoUnit.DAYS)` to the LITERAL, adding a day to both sides),
    // and a repeat render of a `TRY_CAST` hoists a SECOND `safe` local, leaving the first one dead
    // and the predicate reading the wrong name. Both are pinned in
    // `PredicateTransformSurvivalSpec`.
    //
    // Calling the STRING form of `coerce` is what makes one render possible, so the two things its
    // identifier form does first are done here instead: the `Any` method injection (for the TARGET
    // type as well as the value's — `coerce` keyed on the first, this method on the second, and both
    // ran before) and, in a PROCESSOR context, the temporal parse it returns in place of a coercion.
    val chain: String = leftLiteralReading match {
      // A-42 -- a string literal on the left renders what the rule reads it as, by the very
      // rendering a right-hand literal gets ([[readingPainless]]): `2L`, the date's conversion,
      // `true`
      case reading @ Some(_) => readingPainless(reading, identifier, context)
      case None =>
        context match {
          // The same temporal guard as the injection above, and for the same measured reason: a
          // `.toLocalDate()` on a KEYWORD column's doc-value is a `String` receiver and fails the
          // shard.
          case Some(ctx)
              if identifier.originalType == SQLTypes.Any && !ctx.isProcessor &&
                mayBeTemporal(identifier) && !valueReadsDocumentField =>
            targetedType match {
              case SQLTypes.Date => identifier.addPainlessMethod(".toLocalDate()")
              case SQLTypes.Time => identifier.addPainlessMethod(".toLocalTime()")
              case _             =>
            }
          case _ =>
        }
        identifier.painless(context)
    }
    val coerced =
      context match {
        // 🔴 `originalType == Any` says this identifier NAMES a column -- it does NOT say the
        // operand still RENDERS that column (issue #373, item 7). Where the chain has already
        // produced something else, the processor's own parse was applied to it a SECOND time:
        // `SCRIPT AS (CASE WHEN YEAR(d) > MONTH(d) …)` emitted
        // `(param2 instanceof String ? LocalDate.parse(param2 …) : Instant.ofEpochMilli(param2)…)`
        // with `param2` an extracted `int`. That is what kept item 6's split from RUNNING.
        // `chainType` (#367) is what says whether the rendering is still a temporal.
        case Some(ctx)
            if identifier.originalType == SQLTypes.Any && ctx.isProcessor &&
              parsesAsBareColumn(identifier) =>
          // beside a DATE or a TIME literal the parse is read as that literal's class, as a query
          // narrows its doc value above (story TF-1c, Q4)
          SQLTypeUtils
            .processorTemporalAs(
              chain,
              identifier.declaredType,
              if (narrowsToValueType && processorParsesBareColumn(ctx)) valueType
              else SQLTypes.Timestamp
            )
            .getOrElse(
              convertedLeft(chain, operandType, targetedType, identifier.nullable, context)
            )
        // 🔴 A temporal chain in a PROCESSOR needs no coercion at all, because story 21.8's rule 3
        // has already collapsed it: every temporal value in an ingest script is a `ZonedDateTime`,
        // whatever its SQL type says. Coercing it emitted `.atStartOfDay(…)` — a `LocalDate`
        // method — onto the `ZonedDateTime` the CAST had just produced, so
        // `CASE WHEN CAST(d AS DATE) > ts …` threw and the computed column was ABSENT (measured on
        // 8.18.3, both document shapes, and identically broken on `origin/main` for a different
        // reason: there the same operand was parsed TWICE).
        case Some(ctx) if ctx.isProcessor && identifier.chainType.isInstanceOf[SQLTemporal] =>
          chain
        // 🔴 The conversion applies to the WHOLE operand, inside its NULL guard. A conditional's
        // nameless identifier answers `nullable = false`, so `GREATEST(d, d2) > d` appended its
        // DATE's midnight to the GREATEST's own guard -- `(lv3 == null ? null : …).atStartOfDay(…)`
        // -- and a document missing both dates failed the statement (MEASURED on Elasticsearch
        // 8.18.3 and 9.0.3); appended to a CASE (`p3 ? a : b`), it converted the last branch only.
        // `mayRenderNull` is the one answer every converting consumer reads: `coerce` binds an
        // operand that can be NULL once, and guards it; one that cannot is converted as ONE value. A
        // rendering the conversion leaves alone keeps its bytes.
        case _ =>
          val nullable = SQLTypeUtils.mayRenderNull(identifier, context)
          val operand = if (nullable) chain else SQLTypeUtils.asOneValue(chain)
          val converted = convertedLeft(operand, operandType, targetedType, nullable, context)
          if (converted == operand) chain else converted
      }
    (chain, coerced)
  }

  /** The left operand converted to the type the comparison reads it as: an implicit cast's
    * conversion (SCHEMA-5b D7, `SQLTypeUtils.implicitCast`), else [[SQLTypeUtils.coerce]], as
    * before.
    */
  private def convertedLeft(
    operand: String,
    from: SQLType,
    to: SQLType,
    nullable: Boolean,
    context: Option[PainlessContext]
  ): String =
    if (implicitComparisonTarget.isDefined)
      SQLTypeUtils.implicitCast(operand, from, to, nullable, context)
    else SQLTypeUtils.coerce(operand, from, to, nullable, context)

  /** The operand with its target-type coercion — [[leftOperand]] 's second element, for the callers
    * that do not need the chain rendering apart from it.
    */
  protected def left(context: Option[PainlessContext]): String = leftOperand(context)._2

  protected def check(context: Option[PainlessContext], param: String): String =
    check(context, param, painlessValue(context))

  /** `param <operator> value` in the operator's Painless spelling. `value` is the already-rendered
    * right-hand side, so a caller may adapt it first (the bucket-pipeline rendering converts a
    * temporal literal to epoch millis, the unit a date metric arrives in).
    */
  protected def check(context: Option[PainlessContext], param: String, value: String): String =
    check(context, param, value, effectiveOperator)

  /** Same, for an EXPLICIT operator. `BetweenExpr` renders as two comparisons and needs the `GE` /
    * `LE` per-type dispatch (`compareTo` for strings, `isBefore` / `isAfter` for temporals) that
    * this method owns -- duplicating it there is how the two spellings drift apart.
    */
  protected def check(
    context: Option[PainlessContext],
    param: String,
    value: String,
    op: Operator
  ): String = {
    // A bucket pipeline reads every metric as a NUMBER -- a date aggregate, and the alias of a
    // per-group date calculation (`MAX(d) + 1 AS x ... HAVING x > ...`), arrive as epoch
    // milliseconds -- and [[bucketPipelineCheck]] converts a temporal value to the same unit, so the
    // two are compared as numbers. The `java.time` methods below would be called on a `Double`
    // (`dynamic method [java.lang.Double, isAfter/1] not found`).
    //
    // Story IDENT-4 -- NOT "the column is a GROUP BY key" (`hasBucket`): a WHERE comparison reads
    // documents, never a bucket key, so it took the numeric fallback (a raw `>` on two dates,
    // which Painless refuses) whenever its column happened to be grouped, and only then.
    val readsMetric =
      isAggregation || (context.isEmpty && (referencesBucketMetric || reducesDateMetrics))
    op match {
      // SCHEMA-5b D6: both sides of an implicit cast are values of its target -- a number or a
      // boolean -- whatever type the right-hand side was declared with
      case _: ComparisonOperator if implicitComparisonTarget.isDefined =>
        s"$param ${op.painless(None)} $value"
      case _: ComparisonOperator =>
        // 🔴 Story BIDC-8 AD-9 — dispatch on the EFFECTIVE operator, i.e. with a `NOT` folded in,
        // exactly as `painlessOp` does for the generic fallback below. Each arm here returns a
        // HARD-CODED spelling (`compareTo(...) == 0`, `isEqual(...)`, …) chosen from the RAW
        // operator, so `WHERE NOT status = 'A'` and `WHERE NOT UPPER(status) = 'A'` both emitted
        // the same Painless as their un-negated twins and the NOT was silently lost — a wrong
        // answer, not an error (MEASURED at the baseline: `maybeNot = Some(NOT)` on the AST,
        // `compareTo("A") == 0` in the script).
        val comparison = op
        comparison match {
          case LIKE | RLIKE =>
            maybeValue match {
              case Some(sv: StringValue) =>
                return likePainless(param, sv.value, sqlWildcards = comparison == LIKE)
              case _ =>
            }
          case LT =>
            valueType match {
              case SQLTypes.Varchar =>
                return s"$param.compareTo($value) < 0"
              case _: SQLTemporal if !readsMetric =>
                return s"$param.isBefore($value)"
              case _ =>
            }
          case GT =>
            valueType match {
              case SQLTypes.Varchar =>
                return s"$param.compareTo($value) > 0"
              case _: SQLTemporal if !readsMetric =>
                return s"$param.isAfter($value)"
              case _ =>
            }
          case EQ =>
            valueType match {
              // 🔴 `java.time.LocalTime` is the ONE temporal with no `isEqual` (issue #373): the
              // other three have it -- `LocalDate` and `LocalDateTime` declare it, `ZonedDateTime`
              // inherits it from `ChronoZonedDateTime`. MEASURED on ES 8.18: `CAST(d AS TIME) =
              // CAST('00:00:00' AS TIME)` answered `dynamic method [java.time.LocalTime,
              // isEqual/1] not found`, a shard failure.
              //
              // 🔴 `compareTo(…) == 0` and NOT `equals`, and the difference is the whole point.
              // This dispatch reads `valueType`, the type of the RIGHT operand, while the receiver
              // is the LEFT one -- so a mismatched pair reaches here too (`WHERE name =
              // CAST('00:00:00' AS TIME)` inside a CASE, a `String` receiver). `equals` takes an
              // `Object` and answers FALSE for a mismatch: a loud shard failure would have become
              // a silent wrong answer, and `<>` would have matched every document. MEASURED on ES
              // 8.18, all three: `equals` -> `[false,false,false]`; `compareTo` ->
              // `class_cast_exception`; `isEqual` (main) -> `dynamic method … not found`. The two
              // spellings are otherwise identical for a `LocalTime`, nanoseconds included.
              case SQLTypes.Varchar | SQLTypes.Time =>
                return s"$param.compareTo($value) == 0"
              case _: SQLTemporal if !readsMetric =>
                return s"$param.isEqual($value)"
              case _ =>
            }
          case NE | DIFF =>
            valueType match {
              case SQLTypes.Varchar | SQLTypes.Time =>
                return s"$param.compareTo($value) != 0"
              case _: SQLTemporal if !readsMetric =>
                return s"$param.isEqual($value) == false"
              case _ =>
            }
          case GE =>
            valueType match {
              case SQLTypes.Varchar =>
                return s"$param.compareTo($value) >= 0"
              case _: SQLTemporal if !readsMetric =>
                return s"$param.isBefore($value) == false"
              case _ =>
            }
          case LE =>
            valueType match {
              case SQLTypes.Varchar =>
                return s"$param.compareTo($value) <= 0"
              case _: SQLTemporal if !readsMetric =>
                return s"$param.isAfter($value) == false"
              case _ =>
            }
          case _ =>
        }
        s"$param ${op.painless(None)} $value"
      case _ => s"$param${op.painless(None)}($value)"
    }
  }

  /** The rendering of an aggregate predicate for a bucket pipeline (`bucket_selector` for HAVING).
    * There is no document here, only the metrics Elasticsearch already computed, read as
    * `params.<metricName>` (issue #223: the old rendering read `doc[...]` and re-applied the
    * transform the metric aggregation had already applied). The whole predicate is ONE
    * parenthesised expression whose first act is to null-guard every metric it compares -- lead
    * directive, BIDC-2 AC 4b: no emitted Painless compares a possibly-null value unguarded. An
    * expression (not a `def left = ...;` statement) is what composes under the `&&` / `||` the
    * HAVING tree is joined with: `? :` binds looser than `||`, so an unparenthesised guard would
    * swallow the right-hand side of an OR. A temporal literal on the right is converted to epoch
    * millis, which is what a date metric arrives in.
    */
  protected def bucketPipelinePainless: String = {
    val param = identifier.metricParam
    operator match {
      // A null test IS the guard -- guarding it again would render the contradiction
      // `(p == null ? false : (p == null))`. Unreachable from SQL (`IS NULL` over an aggregate is
      // `ISNULL`'s criteria), kept total so a grammar widening cannot ship it.
      case op if PainlessNullLogic.isNullTest(op) => PainlessNullLogic.nullTest(param, op)
      case _                                      =>
        // Never empty: the left operand is a metric, and nothing here handles its NULL.
        val guard = bucketPipelineGuard(None).mkString(" || ")
        s"(${PainlessNullLogic.unknownIsFalse(guard, s"$painlessNot(${bucketPipelineCheck(param)})")})"
    }
  }

  /** Every metric THIS predicate reads, left operand and right operand alike, in order -- the leaf
    * arm of `Criteria.bucketMetrics`, which deduplicates it. What [[bucketPipelineGuard]] guards,
    * and the same derivation `Criteria.extractAggregationFields` creates the aggregations from and
    * `extractAllMetricsPath` publishes.
    *
    * 🔴 It used to be `identifier +: maybeValue.collect { case id if id.isAggregation }`, which
    * misses an aggregate reached through a function: `HAVING COUNT(*) > ABS(MAX(x))` emitted
    * `params.max_x` UNGUARDED (issue #389, measured on `main` -- `Math.abs(null)` fails the
    * search).
    */
  private[query] def leafBucketMetrics: Seq[Identifier] =
    identifier.bucketMetrics ++ maybeValue.toSeq
      .collect { case id: Identifier =>
        id
      }
      .flatMap(_.bucketMetrics)

  /** The bucket-pipeline rendering of a predicate that reads an aggregate through a FUNCTION
    * (`HAVING COALESCE(COUNT(*), 0) > 1`, issue #389).
    *
    * Unlike [[bucketPipelinePainless]] there is no `params.<metric>` to compare directly: the
    * aggregate is an operand of a function, and the CONTEXT-FREE rendering of that function already
    * reads it as `params.<metric>` (measured: `ABS(COUNT(*)) > 1` renders
    * `Double.valueOf(Math.abs(params.c)) > 1`). So the rendering IS the script -- once it has been
    * proved to be a single boolean expression ([[MetricSelectorScript.representable]]) and once
    * every metric it dereferences is null-guarded.
    *
    * 🔴 The guard is the one [[bucketPipelineGuard]] derives: a metric the rendering does not
    * already test, and a `COALESCE` on its RESULT, never on its arguments. `COALESCE` exists
    * precisely to decide what a null means, and forcing `false` on it would make `COALESCE(MAX(x),
    * 99) > 1` answer `false` where SQL says `true`. A rendering that does NOT test the metric
    * (`Math.abs(params.c)`) would throw on a null instead, and SQL's answer for it is UNKNOWN --
    * which is the `false` this guard supplies, exactly as `bucketPipelinePainless` supplies it for
    * a bare aggregate.
    */
  private[query] def functionBucketPipelinePainless: String = {
    val rendering = painless(None)
    val guard = bucketPipelineGuard(Some(rendering))
    if (guard.isEmpty) rendering
    else s"(${guard.mkString(" || ")} ? false : ($rendering))"
  }

  /** The terms of THIS predicate's null guard, in order. The bucket-pipeline rendering is `(<terms>
    * ? false : (<comparison>))`, the terms joined by `||`, so the comparison is UNKNOWN -- `false`
    * to a group filter -- as soon as one term holds. The ONE derivation behind
    * [[bucketPipelinePainless]] and [[functionBucketPipelinePainless]].
    *
    * A metric is guarded on ITSELF, `params.<metric> == null`: its NULL makes the comparison
    * UNKNOWN, and a rendering that dereferences it (`Math.abs(params.c)`) would throw on it. Given
    * the context-free `rendering` the guard is placed around, a term that rendering already carries
    * is not added again: `ISNULL(MAX(x))` IS the test of its metric, and the rendering of a
    * predicate with an aggregate on its left is the one [[bucketPipelinePainless]] renders, guarded
    * already.
    *
    * 🔴 A `COALESCE` is guarded on its RESULT ([[nullGuardTerms]]). It decides what a NULL argument
    * means, so the comparison is UNKNOWN only when its VALUE is NULL -- when every argument is.
    * Guarding an argument instead made `HAVING COALESCE(MAX(a), MIN(b)) > 1` drop a group whose
    * documents all lack `b` although `MAX(a)` is 5 (MEASURED on Elasticsearch 8.18.3, once such a
    * group's `MIN(b)` read as NULL): the guard landed on the argument the rendering does not test,
    * the last one. `GREATEST` and `LEAST` decide it too -- they skip every NULL argument, and are
    * NULL only when every argument is -- so they are guarded the same way, and their rendering
    * skips a NULL metric (`NumericReducer`). Every other predicate keeps exactly the guard it had.
    */
  private[query] def bucketPipelineGuard(rendering: Option[String]): Seq[String] = {
    val operands = identifier +: maybeValue.toSeq.collect { case id: Identifier => id }
    if (operands.exists(readsNullDecider)) {
      val nullTest = PainlessNullLogic.isNullTest(operator)
      val terms = operands.zipWithIndex.flatMap { case (operand, i) =>
        // a null test reads its operand's value, NULL included
        nullGuardTerms(operand, nullHandled = nullTest && i == 0)
      }.distinct
      rendering.fold(terms)(r => terms.filterNot(r.contains))
    } else
      rendering
        .fold(bucketMetrics)(r =>
          bucketMetrics.filterNot { id =>
            r.contains(s"${id.metricParam} == null") || r.contains(s"${id.metricParam} != null")
          }
        )
        .map(id => s"${id.metricParam} == null")
  }

  /** The guard terms of ONE operand of the comparison.
    *
    * `nullHandled`: what surrounds the operand decides what its NULL means -- an enclosing
    * `COALESCE`, `GREATEST` or `LEAST`, or the null test it is the operand of -- so its NULL is not
    * guarded, only what would make it unreadable. A metric is always readable (a missing one reads
    * as `null`); a function of one dereferences it.
    *
    * A function that decides what a NULL argument means ([[NullDecider]]) guards its arguments as
    * `nullHandled` and adds the test of its own value, `<rendering> == null`, which holds exactly
    * when every argument is NULL -- unless it cannot be NULL at all (a literal other than `NULL`
    * among its arguments), or what surrounds it handles its NULL in turn. A function OF one
    * (`SIGN(COALESCE(...))`) propagates or dereferences that value, so its arguments are guarded as
    * values. Anything else keeps the guard of every metric it reads.
    */
  private def nullGuardTerms(operand: Identifier, nullHandled: Boolean): Seq[String] =
    operand.functions match {
      case List(NullDecider(values)) if !isMetric(operand) =>
        values match {
          // `COALESCE(x)` IS `x`, and so are `GREATEST(x)` and `LEAST(x)`
          case List(single: Identifier) => nullGuardTerms(single, nullHandled)
          case _ =>
            val arguments = values
              .collect { case argument: Identifier => argument }
              .flatMap(nullGuardTerms(_, nullHandled = true))
            val result =
              if (nullHandled || values.exists(nonNullLiteral)) Nil
              else Seq(s"${operand.painless(None)} == null")
            arguments ++ result
        }
      case List(f: FunctionN[_, _]) if readsNullDecider(operand) =>
        f.args
          .collect { case argument: Identifier => argument }
          .flatMap(nullGuardTerms(_, nullHandled = false))
      case _ if nullHandled && isMetric(operand) => Nil
      case _ => operand.bucketMetrics.map(m => s"${m.metricParam} == null")
    }

  /** An operand a bucket pipeline reads as ONE `params.<name>`: an aggregate, or the alias of a
    * SELECT `bucket_script` item.
    */
  private def isMetric(operand: Identifier): Boolean = operand.bucketMetrics match {
    case Seq(metric) => metric eq operand
    case _           => false
  }

  /** Does this operand read a [[NullDecider]] -- its own, or one among its functions' arguments? */
  private def readsNullDecider(operand: Identifier): Boolean =
    !isMetric(operand) && operand.functions.exists {
      case NullDecider(_) => true
      case f: FunctionN[_, _] =>
        f.args.exists {
          case argument: Identifier => readsNullDecider(argument)
          case _                    => false
        }
      case _ => false
    }

  /** A [[NullDecider]] argument that is a literal other than `NULL`: that function is never NULL.
    */
  private def nonNullLiteral(argument: PainlessScript): Boolean = argument match {
    case literal: Value[_] => !literal.nullable
    case wrapped: Identifier if wrapped.name.isEmpty && !isMetric(wrapped) =>
      wrapped.functions match {
        case List(literal: Value[_]) => !literal.nullable
        case _                       => false
      }
    case _ => false
  }

  /** The comparison body of the bucket-pipeline rendering, `param` (= `params.<metric>`) against
    * the right-hand side. BETWEEN and IN, whose `painless` never goes through `check`, override it.
    */
  protected def bucketPipelineCheck(param: String): String =
    check(None, param, bucketPipelineValue)

  /** The right-hand side as a group filter compares it with a metric: a NUMBER, epoch milliseconds
    * for a temporal -- the unit a date metric arrives in.
    */
  protected def bucketPipelineValue: String = literalReading match {
    // a string literal read as a date or a timestamp ([[literalReading]]): its instant, computed
    // once, here, rather than parsed per bucket
    case Some(t: ComparisonRule.TemporalReading) => s"${t.epochMillis}L"
    case _                                       => bucketPipelineOperand
  }

  private def bucketPipelineOperand: String = {
    val rhs = painlessValue(None)
    maybeValue match {
      // A date-arithmetic value already renders epoch milliseconds here, the number a per-group
      // date is (`HAVING MAX(d) > CAST('2024-03-01' AS DATE) - 30`): it is compared as it stands.
      case Some(v)
          if operator.isInstanceOf[ComparisonOperator] && !v.isAggregation &&
            !Expression.carriesArithmetic(v) =>
        v.out match {
          // 🔴 A DATE value is read through `getLong(ChronoField.EPOCH_DAY)`, which every
          // `java.time` value with a date answers, whatever it renders: a `LocalDate`
          // (`CAST('2024-01-01' AS DATE)`), which has neither `truncatedTo` nor `toInstant` --
          // `HAVING MAX(d) > CAST('2024-01-01' AS DATE)` failed to compile in Elasticsearch
          // (`member method [java.time.LocalDate, truncatedTo/1] not found`, MEASURED on 8.18.3)
          // -- or a UTC `ZonedDateTime` (date arithmetic, the clock). No `instanceof` and no NULL
          // arm: the group-filter gate refuses both, and the value is a literal or the clock,
          // never NULL. A TIMESTAMP value (a `ZonedDateTime`) was compared with the metric's
          // number as it stood; it is converted like a DATETIME.
          case SQLTypes.Date => s"(($rhs).getLong(ChronoField.EPOCH_DAY) * 86400000L)"
          case SQLTypes.Time => s"$rhs.truncatedTo(ChronoUnit.SECONDS).toInstant().toEpochMilli()"
          case SQLTypes.DateTime  => s"$rhs.toInstant().toEpochMilli()"
          case SQLTypes.Timestamp => s"($rhs).toInstant().toEpochMilli()"
          case _                  => rhs
        }
      case _ => rhs
    }
  }

  /** True when this predicate reads a bucket-pipeline metric: an aggregate, or the alias of a
    * SELECT `bucket_script` item (`MAX(x) - MIN(x) AS d ... HAVING d > 3` -- the alias is resolved
    * by `Having.resolveAggregateAliases`, so the identifier is the arithmetic wrapper carrying `d`
    * as its alias; Elasticsearch lets a `bucket_selector` read a sibling pipeline aggregation by
    * name).
    */
  def referencesBucketMetric: Boolean =
    identifier.isAggregation || (identifier.hasAggregation && identifier.fieldAlias.isDefined)

  /** `GREATEST` / `LEAST` over date AGGREGATES, inline in a group filter (`HAVING GREATEST(MAX(d),
    * MAX(d2)) > CAST('2024-02-01' AS DATE)`): per group they render the epoch milliseconds of the
    * date that wins (`NumericReducer`), the number a date aggregate is there, so they are compared
    * as one -- the value converted to the same unit ([[bucketPipelineCheck]]). Compared as a
    * `java.time` value, the group filter called `isAfter` on a `Double`.
    */
  private def reducesDateMetrics: Boolean =
    NumericReducer.overDates(identifier) && identifier.hasAggregation

  /** A comparison is an entry point of a rendering (`SQLTypeUtils.renderingIn`): in an ingest
    * processor or a transform, the types it reads to reconcile its operands are the ones its
    * operands render there. Read outside that scope, a transform's `COALESCE(d2, d) > ts` took the
    * query's DATE for a conditional whose arms render their doc values there, and appended
    * `.atStartOfDay(…)` to a `ZonedDateTime`.
    *
    * The scope is entered BEFORE [[literalsInPlace]] is asked, which reads it (A-98 α applies in a
    * query only): asked first, a processor or a transform entering `COALESCE('2024-01-15', d) = k`
    * read the query's literal in place of the `COALESCE`, where its bytes are the comparison's.
    */
  override def painless(context: Option[PainlessContext]): String =
    SQLTypeUtils.renderingIn(context) {
      literalsInPlace match {
        case Some(mapped) => mapped.painless(context)
        case None         => comparisonPainless(context)
      }
    }

  /** 🔴 This EQUALITY (`=`, `<>`, `!=`) with each side that `ComparisonRule.literalInPlaceOf` maps
    * in place of its literal (SCHEMA-5b A-98 α, R-119): `COALESCE('2024-01-15', d) = k` is
    * `'2024-01-15' = k`, the text comparison 0.24.0 ran, right on every row. Read by the type rule
    * ([[comparisonError]]) and the rendering ([[painless]]) alike, so what is judged is what runs;
    * every reader below (the declared type, the implicit target, the target type, both operands)
    * reads the mapped comparison. `None` for every other comparison, in a query or not.
    */
  protected def literalsInPlace: Option[Expression] = None

  private def comparisonPainless(context: Option[PainlessContext]): String = {
    // A context-free rendering of an aggregate predicate is a bucket-pipeline rendering.
    if (context.isEmpty && referencesBucketMetric) return bucketPipelinePainless
    if (context.isEmpty && reducesDateMetrics)
      return s"$painlessNot(${bucketPipelineCheck(identifier.painless(None))})"
    // 🔴 A null test returns BEFORE any guard and before its operand renders: it is never UNKNOWN,
    // so the guards below -- which collapse an UNKNOWN comparison to `false` -- must not wrap it.
    // Wrapped, `n IS NULL` rendered `p == null ? false : (p == null)`, false on every row, so
    // `CASE WHEN n IS NULL …` never matched in a script field, a filter, a sort, a terms key, a
    // metric, a HAVING, an ingest processor or a transform. Its rendering is `ISNULL(x)`'s
    // ([[nullTestPainless]]): `x::T IS NULL` tests `x`, a cast keeping NULL and never making one.
    // `effectiveOperator`: a NOT folds into the operator (IS NULL <-> IS NOT NULL).
    if (PainlessNullLogic.isNullTest(effectiveOperator))
      return nullTestPainless(effectiveOperator, context)
    val (chainRendering, innerLeft) = leftOperand(context)

    // The right-hand side is rendered ONCE: `painlessValue` can register a parameter on the context,
    // so calling it twice would declare it twice (review H-4).
    val innerRight = painlessValue(context)

    /** The same rendering, promoted to the comparison's target type when the two sides render
      * different `java.time` types (issue #384). `innerRight` is atomic on every route that uses
      * this one — the parameter shortcut requires `!rightNullable`, and the two tail returns are
      * reached only when the right side needs no local — so the promotion lands where a method may
      * legally be appended. The guarded route below promotes `rightRef` instead, which is the bound
      * local.
      */
    lazy val rightPromoted = promotedRight(innerRight, context)

    /** Does this rendering carry a conditional, i.e. is it a guarded ternary rather than a name, a
      * literal or a call chain? A `?` can only be the ternary operator here — a Painless string
      * literal is the one place it could appear otherwise, and DOUBLE-quoted ones are skipped.
      * (Single-quoted forms such as `ZoneId.of('Z')` are not skipped and do not need to be: no
      * emission in this tree puts a `?` inside one.)
      */
    def carriesConditional(rendered: String): Boolean = {
      var inString = false
      var i = 0
      var found = false
      while (i < rendered.length && !found) {
        val c = rendered.charAt(i)
        if (inString) {
          if (c == '\\') i += 1
          else if (c == '"') inString = false
        } else if (c == '"') inString = true
        else if (c == '?') found = true
        i += 1
      }
      found
    }

    /** An operand of a comparison must be ATOMIC. A rendering that is not a bare name carries
      * operators whose precedence swallows what is appended to it — `param2 ? 1 : 0` with `== 1`
      * appended parses as `param2 ? 1 : (0 == 1)` (review L-9, measured: `Cannot cast from [int] to
      * [java.lang.Object]`), and a null-guarded function rendering has the same shape (AD-9).
      *
      * What makes a rendering dangerous is an operator at PAREN DEPTH 0, so that is exactly what
      * this asks: a name, a literal and a method CHAIN (`p.toLocalDate().get(X)`) are all atomic --
      * every operator inside them is already bracketed -- while a null-guarded ternary is not. Two
      * pins measure both sides of that line: `BooleanCastSpec`'s 21.8 restoration pin fails if the
      * literal of `CASE WHEN 1 = 1` is bound to a local, and `SQLQuerySpec`'s `LAST_DAY` fixture
      * fails if the method chain is.
      */
    def atomic(rendered: String): Boolean = {
      var depth = 0
      var inString = false
      var i = 0
      var result = true
      while (i < rendered.length && result) {
        val c = rendered.charAt(i)
        if (inString) {
          if (c == '\\') i += 1
          else if (c == '"') inString = false
        } else
          c match {
            case '"'                                                 => inString = true
            case '(' | '['                                           => depth += 1
            case ')' | ']'                                           => depth -= 1
            case _ if depth == 0 && "?:+-*/%<>=!&|,".indexOf(c) >= 0 => result = false
            case _                                                   =>
          }
        i += 1
      }
      result
    }

    /** Can this rendering evaluate to NULL at run time? A document field can be missing; a literal
      * cannot. MEASURED over the real parser: a bare column reports `nullable = true`; a
      * function-wrapped column reports `nullable = false` with `dependencies = [status]`; a literal
      * (`CASE WHEN 1 = 1`, an identifier with an empty name and a one-element function chain —
      * story 20.9) reports neither, which is why `functions.nonEmpty` is the wrong test and broke
      * `BooleanCastSpec`'s 21.8 restoration pin.
      */
    def readsDocumentField(token: Option[Token]): Boolean = token match {
      case Some(id: Identifier) =>
        // 🔴 Round 11 (M-1) — `id.functions.exists(_.nullable)` is the third disjunct, and it is
        // what makes a `CASE … END` with no `ELSE` guardable. SQL says the missing branch is NULL,
        // `Case.nullable` reports that faithfully, but the wrapping identifier reports neither
        // `nullable` nor dependencies for it, so the operand reached the comparison unguarded.
        // MEASURED on live ES 8.18.3: `= 1` survived only because Painless tolerates `null == 1`,
        // while `> 0` gave `Cannot invoke "Object.getClass()" because "leftObject" is null` and a
        // string `=` gave `cannot access method/field [compareTo] from a null def reference`.
        // This does NOT re-open the `functions.nonEmpty` trap round 9 measured: a `CASE` WITH an
        // `ELSE` reports `nullable = false`, so the literal shapes `BooleanCastSpec` pins stay
        // unguarded and byte-identical.
        id.nullable || id.dependencies.nonEmpty || id.functions.exists(_.nullable)
      case _ => false
    }

    val leftNullable = readsDocumentField(Some(identifier))
    val rightNullable = readsDocumentField(maybeValue)

    /** 🔴 Elasticsearch 6.8 hands a QUERY script a `date` doc value as a
      * `JodaCompatibleZonedDateTime`, and its `isBefore` / `isAfter` / `isEqual` against a genuine
      * `ZonedDateTime` -- which every function, every literal and date arithmetic produce -- fail
      * the shard with `Class.cast` (MEASURED on 6.8.23, in both directions: `d > d2 - 1` and
      * `CURRENT_DATE > d`). So each operand that READS a document and is compared as an instant is
      * normalised to the `ZonedDateTime` it denotes, in UTC -- the conversion `DateDiff.utcInstant`
      * already relies on (`withZoneSameInstant`), a no-op on a `ZonedDateTime` already in UTC.
      *
      * Only where the comparison is between INSTANTS (`comparisonTargetType` TIMESTAMP): an operand
      * narrowed to a `LocalDate` or a `LocalTime` has no zone, and normalising one is what broke
      * five comparisons in the first attempt at this. Only a QUERY script (a view's source query is
      * one): an ingest processor parses its operands into `ZonedDateTime`s itself. The operand is a
      * name or a call chain here, so the conversion is appended to it; it is never NULL there
      * -- every route below tests it against NULL first.
      *
      * Only for Elasticsearch 6.8 ([[PainlessTarget.jodaCompatibleDates]], the major the client
      * module gives the bridge): 7 and up hand a genuine `ZonedDateTime`, and there the conversion
      * cost 2 to 4% of a per-document filter for nothing (MEASURED on 8.18.3), so the scripts of
      * those majors stay what they were.
      */
    val utcComparison: Boolean =
      context.exists(c => !c.isProcessor && c.target.jodaCompatibleDates) &&
      valueType.isInstanceOf[SQLTemporal] && !isAggregation &&
      comparisonTargetType == SQLTypes.Timestamp
    def instantOperand(rendered: SQLType, readsDocument: Boolean): Boolean =
      utcComparison && readsDocument &&
      (rendered == SQLTypes.Timestamp || rendered == SQLTypes.Date)
    val leftUtc = instantOperand(operandRenderedType, leftNullable)
    val rightUtc = instantOperand(valueRenderedType, rightNullable)
    def utc(operand: String, normalise: Boolean): String =
      if (normalise) s"$operand.withZoneSameInstant(ZoneId.of('Z'))" else operand

    context match {
      case Some(ctx) =>
        ctx.get(identifier) match {
          // 🔴 Issue #367 — the shortcut compares the PARAMETER NAME, so it is correct ONLY where
          // the parameter IS the whole operand, i.e. where the function chain folded entirely into
          // the parameter's own declaration (`YEAR(d)` becomes `def param1 = doc['d']…
          // .get(ChronoField.YEAR)` and `innerLeft` is then literally `param1`). Whenever the chain
          // renders as an EXPRESSION instead -- `WEEKDAY(d)` is `(param1 == null) ? null :
          // (param1.get(ChronoField.DAY_OF_WEEK) + 6) % 7`, because arithmetic cannot be appended to
          // a parameter as a method -- the parameter holds the UNTRANSFORMED doc value, and
          // comparing it here SILENTLY DROPPED the function: `WHERE WEEKDAY(d) = 0` emitted
          // `param1 == null ? false : (param1 == 0)`, a `ZonedDateTime` against an `int`.
          //
          // MEASURED on real Elasticsearch 8.18: that comparison is not an error, it is FALSE, so
          // `=` and `IN` answered ZERO rows with HTTP 200 and `NOT IN` answered EVERY row (the
          // #205 / #253 silent-wrong-answer family), while `>` / `BETWEEN` / a string `compareTo`
          // failed the shard loudly. The SELECT list was correct all along -- a `script_field`
          // renders the operand itself and never enters this method -- which is why it survived.
          //
          // The population is every function whose Painless is not a suffix method chain, and it is
          // wider than the six the issue names: `WEEKDAY`/`DAYOFWEEK`, `LAST_DAY`, `DATE_FORMAT`,
          // `DATETIME_FORMAT`, `DATE_PARSE`, `DATETIME_PARSE` (with their aliases), plus every
          // `CAST`/`CONVERT`/`TRY_CAST`/`SAFE_CAST` and `ISNULL`/`ISNOTNULL`. Guarded by
          // `PredicateTransformSurvivalSpec`, which derives that population from
          // `SQLKeywords.functionWords` rather than listing it.
          //
          // ⚠️ The test is deliberately `p == chainRendering` and not `identifier.functions.isEmpty`
          // or a per-function property: what makes the shortcut sound is that the parameter and the
          // chain are the SAME STRING, and asking exactly that keeps every already-correct emission
          // byte-identical while sending everything else to the general path below, which binds the
          // operand to a local (`bindLocal`) and guards it -- the machinery `UPPER(status)` and
          // `ABS(amount)` already used, and the reason those were never affected.
          //
          // 🔴 ...and never in an ingest processor over a bare temporal column (story TF-1c, Q4): the
          // parameter there is the RAW `ctx` value, while the operand is its parse (`leftOperand`),
          // so `CASE WHEN ts > '2025-01-10' THEN 1 ELSE 0 END` compared the raw value, threw, and a
          // computed column's `ignore_failure: true` stored NOTHING on every valued row (MEASURED on
          // Elasticsearch 8.18.3), where SQL answers 1 or 0.
          case Some(p)
              if !rightNullable && p == chainRendering &&
                (implicitComparisonTarget.isEmpty || innerLeft == chainRendering) &&
                !processorParsesBareColumn(ctx) =>
            if (identifier.nullable)
              return PainlessNullLogic.unknownIsFalse(
                PainlessNullLogic.anyNull(p),
                s"$painlessNot(${check(context, utc(p, leftUtc), utc(rightPromoted, rightUtc))})"
              )
            else
              return s"$painlessNot(${check(context, utc(p, leftUtc), utc(rightPromoted, rightUtc))})"
          case _ =>
        }
      case _ =>
    }

    // 🔴 Story BIDC-8 AD-9 — an operand that can be NULL is bound to a local so the comparison lands
    // INSIDE the guard, and the guard collapses to `false` exactly once, at the top of THIS
    // predicate.
    //
    // MEASURED at the baseline: `WHERE UPPER(status) <> 'ZZZ'` emitted
    // `(param1 == null) ? null : param1.toUpperCase().compareTo("ZZZ") != 0` — the function's own
    // null guard with the comparison appended OUTSIDE it. `?:` binds loosest, so the ternary's
    // branches became `null` (Object) and a primitive `boolean`, and Elasticsearch refused the whole
    // query at COMPILE time: `class_cast_exception: Cannot cast from [boolean] to
    // [java.lang.Object]` (live ES 8.18.3, data-independent — it fails on an empty index). The
    // numeric family failed identically; the date family escaped only because `YEAR(...)` folds into
    // the parameter assignment and reports `nullable`.
    //
    // 🔴 BOTH sides are guarded (review H-4): `WHERE UPPER(status) = UPPER(other)` over a document
    // carrying `status` but NOT `other` used to reach `left.compareTo(null)` and fail the shard with
    // `null_pointer_exception`.
    //
    // 🔴 WHY THE `false` COLLAPSE IS THE RIGHT ANSWER HERE, IN EVERY CONTEXT: an `Expression` IS a
    // boolean — it is consumed as a condition, never projected as a value. Its three consumers are
    // the filter script (`bridge/package.scala`, `scriptQuery`), a CASE condition
    // (`function/cond/package.scala`, which captures this rendering into `paramN` and uses it as
    // `paramN ? … : …`) and HAVING (`bucketPipelinePainless`, which returns above). A `null` in any
    // of them is not a value, it is a condition that does not hold — and in a CASE it does not even
    // compile (`def paramN = <Object>; paramN ? 1 : 0`). MEASURED: `SELECT CASE WHEN UPPER(status) =
    // 'A' THEN 1 ELSE 0 END` now returns 1/0/0/1 over docs A/B/absent/A, which is ANSI. What keeps
    // its `null` is the rendering of an IDENTIFIER or a FUNCTION (`SELECT UPPER(status) AS u`, a
    // sort key, a `terms` script) — a different code path that this method never enters, and which
    // still emits `(param1 == null) ? null : …` (measured: `u` is `null` for the absent row).
    // That is the 21.8 Part C rule, preserved.
    //
    // 🔴 The ONE predicate that is never UNKNOWN is the null test (`IS [NOT] NULL`): it decides
    // NULL itself, so it returned above, before any of these guards (story TF-1b). Every guard
    // here is spelled by `PainlessNullLogic` (`anyNull` + `unknownIsFalse`), the rule's one owner.
    val needsLeftLocal = leftNullable || !atomic(innerLeft)
    val leftRef =
      if (needsLeftLocal) context.map(_.bindLocal(innerLeft)).getOrElse(innerLeft) else innerLeft
    // Issue #384 — a rendering carrying a CONDITIONAL is bound before a promotion is appended to
    // it, even though `atomic` accepts it: `atomic` asks whether an OPERATOR may be appended, which
    // a parenthesised ternary allows because every operator inside it is already bracketed.
    //
    // ⚠️ This is about ONE EVALUATION, not about correctness on ES 8. The unbound form
    // `(param2 != null ? … : null).atStartOfDay(…)` was MEASURED on real ES 8.18.3 and it WORKS and
    // returns the right rows — `param2` is a `def`, so the ternary is `def`-typed and the call
    // dispatches dynamically. Story 21.8 rule 2 (`member method [java.lang.Object, …] not found`)
    // describes a differently-typed operand, and assuming it applied here was wrong until it was
    // executed. What the binding buys is real but smaller: the null guard and the comparison read
    // the SAME local instead of evaluating the guarded conversion twice, the emission matches what
    // the LEFT operand already does, and no claim is being made about Painless on ES 6.8 / 7.17,
    // where this shape has not been measured.
    val rightRef =
      if (
        (rightNullable && !atomic(innerRight)) ||
        (rightNeedsTemporalPromotion(context) && carriesConditional(innerRight))
      )
        context.map(_.bindLocal(innerRight, "right")).getOrElse(innerRight)
      else innerRight
    val guarded =
      Seq(
        if (leftNullable) Some(leftRef) else None,
        if (rightNullable) Some(rightRef) else None
      ).flatten
    if (guarded.nonEmpty && context.nonEmpty)
      return "(" + PainlessNullLogic.unknownIsFalse(
        PainlessNullLogic.anyNull(guarded),
        s"($painlessNot(${check(context, utc(leftRef, leftUtc), utc(promotedRight(rightRef, context), rightUtc))}))"
      ) + ")"
    // 🔴 INVARIANT (story BIDC-8, review L-11): a statement sequence is legal ONLY with no
    // `PainlessContext`. `Criteria.painless` is spliced into larger expressions -- a `Predicate`
    // joins two renderings with `&&`/`||`, and a `CASE` condition captures one as
    // `def paramN = <rendering>;` -- so a `def x = …;` in an operand is a compile-time 400. With a
    // context the binding belongs in the PROLOGUE (`PainlessContext.bindLocal`). The context-free
    // route is the HAVING / bucket-pipeline one, which is never spliced. Gated by
    // `PainlessOperandFormSpec`, which FAILS (14 shapes) if `bindLocal` stops hoisting.
    if (identifier.nullable)
      return s"def left = $leftRef; " + PainlessNullLogic.unknownIsFalse(
        PainlessNullLogic.anyNull("left"),
        s"$painlessNot(${check(context, utc("left", leftUtc), utc(rightPromoted, rightUtc))})"
      )
    s"$painlessNot${check(context, utc(leftRef, leftUtc), utc(rightPromoted, rightUtc))}"
  }

  /** The null test `<operand> IS [NOT] NULL` (`op` = [[IS_NULL]] / [[IS_NOT_NULL]]), the ONE
    * derivation behind `x IS NULL` and `ISNULL(x)` alike (#292): both read the same operand, so
    * they cannot answer differently.
    *
    * The operand is the column itself -- under a context, the parameter that reads it
    * (`ctx.addParam(identifier)`, the first registration a comparison makes too, so a bare column
    * keeps every `paramN`). For `x::T` that is the cast's INPUT: a `::` keeps a NULL and never
    * makes one (`CastOperator.safe = false`), so `x::T IS NULL` is `x IS NULL` -- what
    * `ISNULL(x::T)` and `WHERE x::T IS NULL` (`must_not exists(x)`) already answered. The cast's
    * chain is not rendered: it is never read, and in an ingest processor a date cast's parse would
    * throw on the very NULL the test is asking about.
    *
    * 🔴 Not under a `TRY_CAST`, which makes a NULL of a value it cannot convert
    * (`Identifier.nullOnlyInScript`): there the operand is rendered and its VALUE is tested.
    * `ISNULL(TRY_CAST(s AS DOUBLE))` read `s`, so `'abc'` answered false.
    *
    * A nameless operand (no parameter answers) is bound once and tested: hoisted to the prologue
    * under a context, a `def left = …;` statement without one -- legal only there (the L-11
    * invariant above). An aggregate of a group filter is read as `params.<metric>`, a name: a
    * `bucket_selector` takes no statement, and `AVG(TRY_CAST(s AS DOUBLE)) IS NULL` is a test.
    */
  protected final def nullTestPainless(
    op: Operator,
    context: Option[PainlessContext]
  ): String = {
    context match {
      case Some(ctx) if !identifier.nullOnlyInScript =>
        ctx.addParam(identifier) match {
          case Some(p) => return PainlessNullLogic.nullTest(p, op)
          case _       =>
        }
      case _ =>
    }
    if (context.isEmpty && identifier.isAggregation && isMetric(identifier))
      return PainlessNullLogic.nullTest(identifier.metricParam, op)
    if (identifier.nullable) {
      // See the L-11 invariant on `comparisonPainless`: the statement form is legal only with no
      // context, so the binding is hoisted when there is one.
      val rendered = left(context)
      return context match {
        case Some(ctx) => PainlessNullLogic.nullTest(ctx.bindLocal(rendered), op)
        case None      => s"def left = $rendered; ${PainlessNullLogic.nullTest("left", op)}"
      }
    }
    // ONE value: a nameless operand can render `c ? a : b`, which the test would split
    PainlessNullLogic.nullTest(SQLTypeUtils.asOneValue(left(context)), op)
  }

  /** STRUCTURE only: the two operands. The TYPE rule is [[typeError]], asked once the column types
    * are known (the lead's ruling of 2026-10-05).
    */
  override def validate(): Either[String, Unit] =
    for {
      _ <- identifier.validate()
      _ <- maybeValue match {
        case Some(v) => v.validate().left.map(err => s"$err in expression: $this")
        case _       => Right(())
      }
    } yield ()

  /** The comparison's TYPE rule, asked once the column types are known, as a `WHERE` / `HAVING`
    * clause asks it ([[comparisonError]]).
    */
  override def typeError: Option[String] = comparisonError(scripted = false)

  /** The comparison's TYPE rule -- the ONE comparison rule (`ComparisonRule`, the lead's ruling of
    * 2026-10-05) -- asked once the column types are known.
    *
    * 🔴 It used to run when the statement was PARSED, where every column is `Any`: it refused `d +
    * 7 > CURRENT_DATE` as BIGINT against DATE before `d` had a type, and could not see `s = n` at
    * all. Asked after resolution it reads the types the two operands are DECLARED with, and
    * accepts:
    *   - two matching types, and a DATE against a TIMESTAMP, judged on their declarations, never on
    *     the runtime collapse of every temporal to TIMESTAMP (`SQLTypeUtils.comparableTemporals`; a
    *     comparison RECONCILES them, issue #384);
    *   - a STRING literal read by what it is compared with: `COALESCE(n, 0) = '3'` is a number
    *     against 3, `d + 1 > '2024-01-01'` a date against a date (`ComparisonRule.readingOf`);
    *   - in a `WHERE` or `HAVING` clause's own comparison (`scripted = false`), any LITERAL against
    *     a BARE column: that comparison is a query Elasticsearch runs against the column's mapping,
    *     which coerces the literal (`n = '5'`, `d >= '2024-01-01'`) or refuses it itself, as it
    *     always has. A CASE condition is a script, so the rule judges it like any other comparison.
    */
  def comparisonError(scripted: Boolean): Option[String] =
    literalsInPlace match {
      case Some(mapped) => mapped.comparisonError(scripted)
      case None         => ownComparisonError(scripted)
    }

  private def ownComparisonError(scripted: Boolean): Option[String] =
    maybeValue.flatMap { value =>
      if (!scripted && Expression.literalAgainstBareColumn(identifier, value)) None
      else
        mismatchWith(value, literalReading).map { case (left, right) =>
          s"Type mismatch: '${left.typeId}' is not compatible with '${right.typeId}' in expression: $this"
        }
    }

  /** The ONE comparison rule (`ComparisonRule.mismatch`) between the left operand and `value` --
    * the right-hand side, a `BETWEEN` bound, an `IN` element -- judged with what this comparison
    * already holds: `value`'s reading (`reading`, computed once) and the left operand's declared
    * type ([[operandDeclaredType]]), so a literal is never read a second time to be judged.
    */
  protected def mismatchWith(
    value: Token,
    reading: Option[ComparisonRule.Reading]
  ): Option[(SQLType, SQLType)] = {
    // the left operand is itself a string literal only in `'2024-01-01' < d`: then it is read
    // beside `value`, as `value` is beside it -- the reading the rendering reads too
    // ([[leftLiteralReading]], A-42); an IN element or a BETWEEN bound is read beside the operand
    val left =
      if (ComparisonRule.stringLiteral(identifier).isEmpty) operandDeclaredType
      else
        (if (maybeValue.exists(_ eq value)) leftLiteralReading
         else ComparisonRule.readingOf(identifier, ComparisonRule.declaredTypeOf(value)))
          .map(_.sqlType)
          .getOrElse(operandDeclaredType)
    val right = ComparisonRule.comparedType(reading, value)
    if (implicitAllowed(value, left, right))
      ComparisonRule.mismatch(left, right, equalityComparison)
    else ComparisonRule.mismatch(left, right)
  }

  /** Is this comparison an EQUALITY (`=`, `<>`, `!=`, IN) for the implicit-cast table
    * (`ComparisonRule.implicitTarget`, SCHEMA-5b D6)?
    */
  protected def equalityComparison: Boolean = effectiveOperator match {
    case EQ | NE | DIFF => true
    case _              => false
  }

  /** May the implicit-cast table (SCHEMA-5b D6) judge the left operand against `value`, whose types
    * are `left` and `right`? Neither side is a string literal (a literal is READ by what it is
    * compared with, `ComparisonRule.readingOf`) or NULL; a text side reads no aggregate -- a group
    * filter reads every metric as a number, converts nothing, and Elasticsearch's `max` / `min`
    * read no keyword (T0-4).
    */
  protected def implicitAllowed(value: Token, left: SQLType, right: SQLType): Boolean =
    (effectiveOperator match {
      // the comparisons DuckDB's table binds; LIKE, RLIKE, MATCH and the null tests keep main's rule
      case EQ | NE | DIFF | LT | LE | GT | GE | IN | BETWEEN => true
      case _                                                 => false
    }) && tableSide(identifier) && tableSide(value) && {
      val text =
        ComparisonRule.textType(SQLTypeUtils.operandType(left)) ||
        ComparisonRule.textType(SQLTypeUtils.operandType(right))
      !(text && (identifier.hasAggregation || (value match {
        case p: PainlessScript => p.hasAggregation
        case _                 => false
      })))
    }

  /** A side of the implicit-cast table: neither a string literal nor NULL. */
  protected def tableSide(token: Token): Boolean =
    ComparisonRule.stringLiteral(token).isEmpty && !(token match {
      case p: PainlessScript => ArithmeticExpression.nullLiteral(p)
      case _                 => false
    })

  /** 🔴 The type this comparison's two sides are compared IN by the implicit-cast table (SCHEMA-5b
    * D6, `ComparisonRule.implicitTarget`), for a pair main's rule refuses; `None` -- every other
    * comparison keeps main's rendering, byte for byte. The type rule ([[mismatchWith]]) reads the
    * same table, so what is judged is what runs. The table's text rows depend on the scope (A-82),
    * so it is computed ONCE PER SCOPE and memoised like [[literalReading]]: every renderer of the
    * comparison asks it, several times each.
    */
  protected final def implicitComparisonTarget: Option[SQLType] =
    _implicitComparisonTarget(computeImplicitComparisonTarget)

  private[this] val _implicitComparisonTarget = new SQLTypeUtils.PerScope[Option[SQLType]]

  /** What [[implicitComparisonTarget]] computes; `InExpr` and `BetweenExpr` read their own sides.
    */
  protected def computeImplicitComparisonTarget: Option[SQLType] =
    maybeValue.flatMap { value =>
      val left = operandDeclaredType
      val right = ComparisonRule.comparedType(literalReading, value)
      if (
        ComparisonRule.stringLiteral(identifier).isDefined ||
        !implicitAllowed(value, left, right) || ComparisonRule.mismatch(left, right).isEmpty
      ) None
      else ComparisonRule.implicitTarget(left, right, equalityComparison)
    }
}

object Expression {

  /** Does a value carry arithmetic -- itself, or as a function of its chain? In a bucket pipeline,
    * date arithmetic renders the epoch milliseconds a per-group date is.
    */
  private[query] def carriesArithmetic(value: Token): Boolean = value match {
    case _: ArithmeticExpression => true
    case i: Identifier           => i.functions.exists(_.isInstanceOf[ArithmeticExpression])
    case _                       => false
  }

  /** A column named with no function applied to it. */
  private[query] def bareColumn(token: Token): Boolean = token match {
    case i: Identifier => i.name.trim.nonEmpty && i.functions.isEmpty
    case _             => false
  }

  /** A literal value, bare or as the one function of a nameless identifier. */
  private[query] def literal(token: Token): Boolean = token match {
    case _: Value[_] => true
    case i: Identifier =>
      i.name.trim.isEmpty && (i.functions match {
        case (_: Value[_]) :: Nil => true
        case _                    => false
      })
    case _ => false
  }

  /** A LITERAL against a BARE column, on either side: the comparison runs as a query on the
    * column's own mapping, and Elasticsearch coerces the literal or refuses it -- core never
    * refused it, column types or not.
    */
  private[query] def literalAgainstBareColumn(left: Token, right: Token): Boolean =
    (bareColumn(left) && literal(right)) || (literal(left) && bareColumn(right))

  /** The two sides of an equality as SCHEMA-5b A-98 α reads them
    * (`ComparisonRule.literalInPlaceOf`, R-119): each side a `COALESCE` whose literal it reads in
    * place of it becomes that literal, a fresh one rendering its quoted text; `None` where neither
    * side does.
    */
  private[query] def literalsInPlace(
    equality: Boolean,
    left: Identifier,
    right: Token
  ): Option[(Identifier, Token)] =
    if (!equality) None
    else {
      def literal(arm: PainlessScript): Option[Identifier] =
        ComparisonRule.stringLiteral(arm).map(text => Identifier(StringValue(text)))
      val l = ComparisonRule.literalInPlaceOf(left, right).flatMap(literal)
      val r = ComparisonRule.literalInPlaceOf(right, left).flatMap(literal)
      if (l.isEmpty && r.isEmpty) None
      else Some((l.getOrElse(left), r.getOrElse(right)))
    }
}

case class GenericExpression(
  identifier: Identifier,
  operator: ExpressionOperator,
  value: Token,
  maybeNot: Option[NOT.type] = None
) extends Expression {
  override def maybeValue: Option[Token] = Option(value)

  override protected def literalsInPlace: Option[Expression] =
    Expression.literalsInPlace(equalityComparison, identifier, value).map { case (l, r) =>
      copy(identifier = l, value = r)
    }

  override def negated: Option[Criteria] =
    Some(this.copy(maybeNot = if (maybeNot.isDefined) None else Some(NOT)))

  override def update(request: SingleSearch): Criteria = {
    val updated =
      value match {
        case id: Identifier =>
          this.copy(identifier = identifier.update(request), value = id.update(request))
        case _ => this.copy(identifier = identifier.update(request))
      }
    if (updated.nested) {
      ElasticNested(updated, limit)
    } else
      updated
  }

  override def asFilter(currentQuery: Option[ElasticBoolQuery]): ElasticFilter = this
}

case class Comparison(
  identifier: Identifier,
  operator: ComparisonOperator,
  value: PainlessScript,
  maybeNot: Option[NOT.type] = None
) extends Expression {
  override def maybeValue: Option[Token] = Option(value)

  override protected def literalsInPlace: Option[Expression] =
    Expression.literalsInPlace(equalityComparison, identifier, value).map {
      case (l, r: PainlessScript) => copy(identifier = l, value = r)
      case (l, _)                 => copy(identifier = l)
    }

  override def negated: Option[Criteria] =
    Some(this.copy(maybeNot = if (maybeNot.isDefined) None else Some(NOT)))

  override def update(request: SingleSearch): Criteria = {
    val updated = this.copy(identifier = identifier.update(request))
    if (updated.nested) {
      ElasticNested(updated, limit)
    } else
      updated
  }

  override def asFilter(currentQuery: Option[ElasticBoolQuery]): ElasticFilter = this
}

case class IsNullExpr(identifier: Identifier) extends Expression {
  override val operator: Operator = IS_NULL

  override def maybeValue: Option[Token] = None

  override def maybeNot: Option[NOT.type] = None

  override def negated: Option[Criteria] = Some(IsNotNullExpr(identifier))

  override def update(request: SingleSearch): Criteria = {
    val updated = this.copy(identifier = identifier.update(request))
    if (updated.nested) {
      ElasticNested(updated, limit)
    } else
      updated
  }

  override def asFilter(currentQuery: Option[ElasticBoolQuery]): ElasticFilter = this
}

case class IsNotNullExpr(identifier: Identifier) extends Expression {
  override val operator: Operator = IS_NOT_NULL

  override def maybeValue: Option[Token] = None

  override def maybeNot: Option[NOT.type] = None

  override def negated: Option[Criteria] = Some(IsNullExpr(identifier))

  override def update(request: SingleSearch): Criteria = {
    val updated = this.copy(identifier = identifier.update(request))
    if (updated.nested) {
      ElasticNested(updated, limit)
    } else
      updated
  }

  override def asFilter(currentQuery: Option[ElasticBoolQuery]): ElasticFilter = this
}

sealed trait CriteriaWithConditionalFunction[In <: SQLType] extends Expression {
  def conditionalFunction: ConditionalFunction[In]
  override def maybeValue: Option[Token] = None
  override def maybeNot: Option[NOT.type] = None
  override def asFilter(currentQuery: Option[ElasticBoolQuery]): ElasticFilter = this
  override val functions: List[Function] = List(conditionalFunction)
  override def sql: String = conditionalFunction.sql
}

object ConditionalFunctionAsCriteria {
  def unapply(f: ConditionalFunction[_]): Option[Criteria] = f match {
    case IsNull(id)    => Some(IsNullCriteria(id))
    case IsNotNull(id) => Some(IsNotNullCriteria(id))
    case _             => None
  }
}

case class IsNullCriteria(identifier: Identifier) extends CriteriaWithConditionalFunction[SQLAny] {
  override val conditionalFunction: ConditionalFunction[SQLAny] = IsNull(identifier)
  override val operator: Operator = IS_NULL

  /** `NOT ISNULL(x)` is `ISNOTNULL(x)`, exactly as `NOT x IS NULL` is `x IS NOT NULL`: the function
    * forms emit the same `exists` query and the same `== null` / `!= null` test as the operator
    * forms, which carry their negation the same way.
    */
  override def negated: Option[Criteria] = Some(IsNotNullCriteria(identifier))

  override def update(request: SingleSearch): Criteria = {
    val updated = this.copy(identifier = identifier.update(request))
    if (updated.nested) {
      ElasticNested(updated, limit)
    } else
      updated
  }

  /** The null test `x IS NULL` renders too ([[Expression.nullTestPainless]], #292). */
  override def painless(context: Option[PainlessContext]): String =
    nullTestPainless(IS_NULL, context)

}

case class IsNotNullCriteria(identifier: Identifier)
    extends CriteriaWithConditionalFunction[SQLAny] {
  override lazy val conditionalFunction: ConditionalFunction[SQLAny] = IsNotNull(
    identifier
  )
  override val operator: Operator = IS_NOT_NULL

  /** `NOT ISNOTNULL(x)` is `ISNULL(x)` -- see [[IsNullCriteria.negated]]. */
  override def negated: Option[Criteria] = Some(IsNullCriteria(identifier))

  override def update(request: SingleSearch): Criteria = {
    val updated = this.copy(identifier = identifier.update(request))
    if (updated.nested) {
      ElasticNested(updated, limit)
    } else
      updated
  }

  /** The null test `x IS NOT NULL` renders too ([[Expression.nullTestPainless]], #292). */
  override def painless(context: Option[PainlessContext]): String =
    nullTestPainless(IS_NOT_NULL, context)

}

case class InExpr[R, +T <: Value[R]](
  identifier: Identifier,
  values: Values[R, T],
  maybeNot: Option[NOT.type] = None
) extends Expression { this: InExpr[R, T] =>

  override def negated: Option[Criteria] =
    Some(this.copy(maybeNot = if (maybeNot.isDefined) None else Some(NOT)))

  /** 🔴 `$identifier`, NOT a re-application of its head function (issue #365).
    *
    * `Identifier.sql` ALREADY renders the function chain — `Identifier` is sealed with a single
    * implementation that never overrides `sql`, and `Expression.functions` IS
    * `identifier.functions` — so wrapping it again emitted the operand twice. How that looked
    * depended on the function's own `toString`: one that carries its operand gave the malformed
    * `ABS(a)(ABS(a))`, a bare token gave `YEAR(YEAR(a))`.
    *
    * ⚠️ MEASURED, because the obvious reading of that second case is wrong. `YEAR(YEAR(a))` is
    * legal SQL, but it does NOT execute differently: the temporal emission collapses a repeated
    * extractor, so its Painless is byte-identical to `YEAR(a)`, across every statement whose render
    * moved. The extractors rendered wrongly and still ANSWERED correctly; the functions that broke
    * LOUDLY are the ones that cost something.
    *
    * And the loud half does not self-heal. It is not cosmetic: `MaterializedViewExtension` PERSISTS
    * this render and re-runs `client.run(alter.sql)`, `SHOW CREATE MATERIALIZED VIEW` echoes it and
    * `SCRIPT AS` stores it beside the Painless — so a view authored before this fix still holds
    * `ABS(a)(ABS(a)) IN (…)` and keeps failing until it is re-created.
    *
    * Every sibling render here already did the right thing — the comparison arm and `BETWEEN` both
    * interpolate `$identifier` — so this is a return to the house form, not a new convention.
    */
  override def sql =
    s"$identifier $notAsString$operator $values"
  override def operator: Operator = IN
  override def update(request: SingleSearch): Criteria = {
    val updated = this.copy(identifier = identifier.update(request))
    if (updated.nested) {
      ElasticNested(updated, limit)
    } else
      updated
  }

  override def maybeValue: Option[Token] = Some(values)

  override def includes(
    bucket: Bucket,
    not: Boolean,
    bucketIncludesExcludes: BucketIncludesExcludes
  ): BucketIncludesExcludes = {
    identifier.bucket.find(_.sameKeyAs(bucket)) match {
      case Some(_) =>
        if ((!not && maybeNot.isEmpty) || (not && maybeNot.isDefined))
          // The VALUE, never its SQL rendering -- the rule `Expression.includes` states on its EQ
          // arm. `.sql` escapes a backslash and an apostrophe, and stripping only the quote
          // delimiters left both escapes behind: `IN ('a\b')` sent `a\\b` and `IN ('it''s')` sent
          // `it\s`, which keep no group. The IN grammar admits string, long and double literals
          // only, so no element is null. Each value in every text the level's key may print it
          // as (`Bucket.keyFilterTexts`).
          bucketIncludesExcludes.copy(values =
            bucketIncludesExcludes.values ++ values.values.flatMap(v =>
              bucket.keyFilterTexts(v.value)
            )
          )
        else bucketIncludesExcludes
      case _ => bucketIncludesExcludes
    }
  }

  override def asFilter(currentQuery: Option[ElasticBoolQuery]): ElasticFilter = this

  // `<expr> IN (v1, v2)` compares the element with the list's ELEMENT type. The shared
  // Expression.validate compared `identifier.out` with the list's ARRAY type, which rejected
  // `COUNT(x) IN (1, 2)` (`BIGINT` vs `ARRAY<BIGINT>`) while the untyped `MAX(x) IN (…)` passed
  // through `Any` -- loud, but misleading.
  override def validate(): Either[String, Unit] =
    for {
      _ <- identifier.validate()
      _ <- values.validate()
    } yield ()

  /** Each element against the operand, by the ONE comparison rule (`ComparisonRule`), asked once
    * the column types are known (the lead's ruling of 2026-10-05): `x IN (a, b)` is `x = a OR x =
    * b`, so `COALESCE(n, 0) IN ('3', '10')` compares a number with two numbers, and `COALESCE(d,
    * d2) IN ('2024-01-31', '2024-02-01')` a date with two dates. Judged on the operand's DECLARED
    * type: `CAST(s AS INT) IN (1, 2)` over a KEYWORD `s` compares numbers.
    *
    * In a `WHERE` / `HAVING` clause's own IN over a BARE column (`scripted = false`), a `terms`
    * query on the column's own mapping, which coerces the list or refuses it itself, as it always
    * has.
    */
  override def comparisonError(scripted: Boolean): Option[String] =
    if (!scripted && Expression.bareColumn(identifier)) None
    else
      values.values
        .zip(readings)
        .flatMap { case (element, reading) => mismatchWith(element, reading) }
        .headOption
        .map { case (left, right) =>
          s"Type mismatch: '${left.typeId}' is not compatible with '${right.typeId}' in expression: $this"
        }

  /** `x IN (a, b)` is `x = a OR x = b`: an equality for the implicit-cast table (SCHEMA-5b D6). */
  override protected def equalityComparison: Boolean = true

  /** The implicit-cast table reads an IN whose elements are all NUMBER literals (`k IN (1, 2)`, `b
    * IN (1, 0)`); a list holding a string literal keeps main's rule, its literals read by the
    * operand (`readingFor`).
    */
  override protected def implicitAllowed(value: Token, left: SQLType, right: SQLType): Boolean =
    values.values.nonEmpty &&
    values.values.forall(v => ComparisonRule.stringLiteral(v).isEmpty) &&
    super.implicitAllowed(value, left, right)

  /** The type the operand and the elements are compared IN (SCHEMA-5b D6): each element's implicit
    * target against the operand, when every element needs one -- their common supertype (`k IN (1,
    * 1.5)` is compared as DOUBLE).
    */
  override protected def computeImplicitComparisonTarget: Option[SQLType] =
    if (ComparisonRule.stringLiteral(identifier).isDefined) None
    else {
      val left = operandDeclaredType
      val targets = values.values.map { v =>
        val right = ComparisonRule.comparedType(None, v)
        if (!implicitAllowed(v, left, right) || ComparisonRule.mismatch(left, right).isEmpty) None
        else ComparisonRule.implicitTarget(left, right, equality = true)
      }
      if (targets.nonEmpty && targets.forall(_.isDefined))
        Some(SQLTypeUtils.leastCommonSuperType(targets.flatten.toList))
      else None
    }

  /** What each element is READ as (`readingFor`), computed ONCE per IN and memoised (like
    * `literalReading`): the type rule, the type questions, both renderings and the group filter all
    * ask it.
    */
  private def readings: Seq[Option[ComparisonRule.Reading]] =
    _readings(values.values.map(readingFor))

  private[this] val _readings = new SQLTypeUtils.PerScope[Seq[Option[ComparisonRule.Reading]]]

  /** The values a bare column's `terms` query sends: each element's own value, or the whole number
    * the one comparison rule rounded a quoted one to beside a whole-declared column (`queryTextOf`,
    * R-54).
    */
  private[sql] def queryValues: Seq[Any] =
    values.values.zip(readings).map { case (element, reading) =>
      queryTextOf(element, reading).getOrElse(element.value)
    }

  /** What every element is READ as (`readingFor`), when each one is a string literal the operand
    * reads -- the list is then the numbers, the dates, the timestamps or the booleans they spell.
    */
  private def elementReadings: Option[Seq[ComparisonRule.Reading]] =
    _elementReadings(
      if (values.values.isEmpty) None
      else if (readings.forall(_.isDefined)) Some(readings.flatten)
      else None
    )

  private[this] val _elementReadings =
    new SQLTypeUtils.PerScope[Option[Seq[ComparisonRule.Reading]]]

  /** The type the list is compared IN when its elements are read ([[elementReadings]]), as the
    * right-hand side of a single comparison is; the list's own type otherwise, as it always was.
    */
  override protected def valueType: SQLType =
    elementReadings
      .map(rs => SQLTypeUtils.leastCommonSuperType(rs.map(_.sqlType).toList))
      .getOrElse(super.valueType)

  /** `[v1, v2].contains(<param>)` -- the LIST owns `contains`, not the element.
    *
    * 🔴 Story BIDC-8 (review L-8). The old override rendered
    * `${identifier.painless}$painlessOp(${values})` = `left.contains(["A","B"])`, which asks a
    * String whether it contains a List. It also bypassed [[Expression.painless]] entirely, so a
    * function-wrapped operand got NO null guard, and `painlessNot` was "" for `IN` so `NOT IN` lost
    * its negation in the document form. Overriding `check` instead puts IN on the ONE guarded
    * emission path: `painless` binds the operand, collapses an absent field to `false`, and
    * `painlessNot` renders the `!` (`IN` has no negated operator -- see
    * `ComparisonOperator.maybeNegated`).
    */
  override protected def check(
    context: Option[PainlessContext],
    param: String,
    value: String,
    op: Operator
  ): String =
    // 🔴 A NUMERIC list is compared with `==`, exactly as [[bucketPipelineCheck]] already does, and
    // for the same measured reason: `List.contains` is Java `equals`, which is FALSE across boxed
    // numeric types. MEASURED on ES 8.18 over a keyword column holding "6"/"9"/"12":
    // `[9,12].contains(<Integer>)` matched, `[9,12].contains(<Long>)` and
    // `[9,12].contains(<Double>)` both returned ZERO rows, while `== 9` matched in all three. So
    // `CAST(num AS BIGINT) IN (9, 12)` and `EPOCHDAY(d) IN (…)` (which renders `getLong`) answered
    // nothing, silently — the #205 family again. `==` promotes numerics, and issue #367 is what
    // makes these operands reach a document at all: before it, the conversion was dropped.
    //
    // A non-numeric list keeps `contains`: for strings `equals` is what IN means, and the rendering
    // is one term rather than N.
    //
    // A list of string literals the operand READS (`elementReadings`) is compared element by
    // element, as the single comparison `x = <element>` compares: numbers and booleans with `==`,
    // temporals through the shared per-type dispatch (`isEqual`), each element brought to the
    // operand's java.time type first. `contains` asked a `ZonedDateTime` whether it EQUALS the
    // string "2024-01-31" -- never, so `COALESCE(d, d2) IN ('2024-01-31', …)` matched no row.
    elementReadings match {
      case Some(readings) =>
        values.values
          .zip(readings)
          .map {
            case (literal, t: ComparisonRule.TemporalReading) =>
              val rendered = readingPainless(Some(t), literal, context)
              val target = comparisonTargetType
              val element =
                if (
                  t.sqlType != target && target.isInstanceOf[SQLTemporal] &&
                  !context.exists(_.isProcessor)
                )
                  SQLTypeUtils.coerce(rendered, t.sqlType, target, nullable = false, context)
                else rendered
              super.check(context, param, element, EQ)
            case (element, reading) =>
              s"$param == ${readingPainless(Some(reading), element, context)}"
          }
          .mkString("(", " || ", ")")
      case None if numericList =>
        values.values.map(v => s"$param == ${v.painless(context)}").mkString("(", " || ", ")")
      case None => s"$value.contains($param)"
    }

  /** True when every element of the list is a number — the case `List.contains` gets wrong. */
  private def numericList: Boolean =
    values.values.nonEmpty && values.values.forall(_.out.isInstanceOf[SQLNumeric])

  // `params.<metric> == v1 || params.<metric> == v2` -- the guarded bucket form of
  // `<aggregate> IN (v1, v2)`. NOT `[v1,v2].contains(p)`: a buckets_path value arrives as a boxed
  // Double and the literals are Integers, so `List.contains` (Java `equals`) never matched --
  // measured live, `MAX(age) IN (40, 50)` returned no bucket. Painless `==` promotes numerics and
  // uses `equals` for strings. The NOT is NOT rendered here: `IN` has no negated operator, so
  // `painlessNot` renders the `!` for it (review M-6) and `bucketPipelinePainless` already wraps
  // this call in it -- negating twice was a double negation. A string element is the number, or
  // the epoch milliseconds, it is read as -- a metric is a number (`readingFor`).
  override protected def bucketPipelineCheck(param: String): String =
    values.values
      .zip(readings)
      .map { case (v, reading) =>
        val element = reading match {
          case Some(t: ComparisonRule.TemporalReading) => s"${t.epochMillis}L"
          case Some(scalar) =>
            ComparisonRule.scalarPainless(scalar).getOrElse(v.painless(None))
          case None => v.painless(None)
        }
        s"$param == $element"
      }
      .mkString(" || ")

}

/** A WHERE predicate whose right-hand side is a SUBQUERY (story 22.2 — ANSI-92 `<in predicate>` /
  * `<exists predicate>` / `<comparison predicate>` with a `<scalar subquery>` / `<quantified
  * comparison predicate>`).
  *
  * It has NO Elasticsearch form of its own. The inner statement is executed FIRST, at the ONE
  * `SingleSearch -> ElasticQuery` seam (`SearchApi.resolveWithSchema`, epic 22 AD-2), and the node
  * is REPLACED by a literal criteria the bridges already translate — an `InExpr` over the inner
  * column's distinct values, a `GenericExpression` over a literal, or [[MatchAllCriteria]] /
  * [[MatchNoneCriteria]]. A node that reaches a bridge unresolved is a programming error and fails
  * LOUDLY there (`ElasticBridge.query`), never silently.
  *
  * Extends `Criteria` directly rather than `Expression`: `Expression` is keyed on an `identifier`
  * and a `maybeValue: Option[Token]` and its `validate()` compares `identifier.out` with the
  * value's type — a subquery has no value type until it has run, and `EXISTS` has no identifier at
  * all.
  *
  * `correlatedRefs` is RECORDED in `update(outer)` (the house pattern: record in update, format in
  * validate — `FieldSort.bareTableAlias`), because `update` runs inside `Parser.single`'s action
  * and cannot report, and because the OUTER scope is only known one level up. See
  * [[SubqueryScope]].
  */
sealed trait SubqueryCriteria extends Criteria with ElasticFilter {
  def query: DqlStatement
  def maybeNot: Option[NOT.type]
  def correlatedRefs: Seq[Identifier]

  /** This node carrying a REWRITTEN body (story 22.5) — the write half of
    * [[Criteria.embeddedStatements]], which `Criteria.mapEmbeddedStatements` dispatches to.
    *
    * ABSTRACT on purpose. A defaulted `this` would let a new subquery kind silently opt out of
    * every rewrite that descends through criteria (today: the CTE substitution), and the failure
    * mode is a CTE name inside `IN (SELECT ... FROM cte)` resolved as an INDEX — `index_not_found`
    * when absent, a WRONG ANSWER with HTTP 200 when an index of that name exists. Declared here,
    * the compiler refuses the omission.
    */
  def withQuery(q: DqlStatement): SubqueryCriteria

  /** The identifiers of the OUTER statement this node names directly (its left operand) — what
    * `referencedIdentifiers` / `derivedScopeCheck` / the aggregate-in-WHERE rejection must see.
    * `EXISTS` names none.
    */
  def outerIdentifiers: Seq[Identifier]

  /** The body as a `SingleSearch` when it is one — the only body kind this story EXECUTES (PD-7).
    */
  final def inner: Option[SingleSearch] = query match {
    case s: SingleSearch => Some(s)
    case _               => None
  }

  override def group: Boolean = false

  override def nestedElement: Option[NestedElement] = None

  override def asFilter(currentQuery: Option[ElasticBoolQuery]): ElasticFilter = this

  /** A subquery has no Painless: it is never a script predicate (WHERE only — AD-6). Reachable only
    * through a CASE-WHEN condition that `Case.validate()` did not catch, so it is the LAST line of
    * defence rather than the rejection — loud and named either way.
    */
  override def painless(context: Option[PainlessContext]): String =
    throw new IllegalArgumentException(
      s"A WHERE subquery has no Painless form and cannot appear in a CASE / HAVING / script " +
      s"context: $sql"
    )

  protected def notAsString: String = maybeNot.map(_ => "NOT ").getOrElse("")

  /** Shared validation, in order: a body kind this story executes, then the body's OWN rules
    * (`Parser.apply` validates the TOP level only — story 22.1's trap, one clause over).
    *
    * 🔴 Story 22.3b DELETED the third arm — the `correlatedRefs.headOption => Left` rejection. That
    * single deletion, plus ONE widened disjunct in `SingleSearch.relationalClosureRequired`, IS the
    * rejection-to-routing flip: a correlated subquery now PARSES and routes to the relational
    * engine, and every venue WITHOUT the engine refuses it loudly at `SearchApi.resolveWithSchema`
    * / `CoreDqlExtension` through `RelationalClosureGuard`. Nothing else in `sql` moved.
    * `correlatedRefs` stays RECORDED on the node — it is what the planner reads to build the
    * correlated leg.
    */
  protected def commonChecks: Either[String, Unit] =
    for {
      _ <- query match {
        case s: SingleSearch => s.validate()
        // 🔴 Story 22.6 — name the operator the analyst WROTE. This message hard-coded `UNION
        // ALL`, and until 22.6 that was the only spelling the grammar accepted, so it was always
        // right. It is now reachable for five more, and MEASURED naming `UNION ALL` for a
        // statement whose author wrote `UNION` — the one spelling they did not use.
        case m: MultiSearch =>
          Left(
            s"${m.resolvedOperators.map(_.sql).distinct.mkString(" / ")} inside a WHERE subquery " +
            s"is not supported yet: $sql. Write one subquery per branch."
          )
        case _: FromlessSelect =>
          Left(
            s"A WHERE subquery must read a table: $sql. " +
            "For constant values write the literal list (IN ('a', 'b')) or the literal itself."
          )
        case other =>
          Left(s"A WHERE subquery body must be a SELECT, got ${other.getClass.getSimpleName}")
      }
    } yield ()

  /** The projected column of the inner statement — exactly ONE, never `*` — for IN / quantified /
    * scalar. `identifierName` is the SAME test `SearchApi.extractOutputFieldNames` makes: ONE
    * spelling of "is this a SELECT *" (the story 21.3 two-derivations lesson).
    */
  protected def singleColumnCheck(position: String): Either[String, Unit] =
    inner.map(_.select.fields) match {
      case Some(Seq(f)) if f.identifier.identifierName == "*" =>
        Left(s"A subquery in $position position must project exactly one column, not *: $sql")
      case Some(Seq(_)) => Right(())
      case Some(fs) =>
        Left(
          s"A subquery in $position position must project exactly one column, got ${fs.size}: $sql"
        )
      case None => Right(()) // the body KIND was already rejected by commonChecks
    }
}

/** `<identifier> [NOT] IN (<subquery>)` — also what `= ANY|SOME (…)` and `<> ALL (…)` / `!= ALL
  * (…)` reduce to AT PARSE TIME (PD-3): the SAME node, so the rewrite, the correlation rule and the
  * render have ONE implementation. The render is the canonical `IN` spelling — `x = ANY (SELECT …)`
  * re-parses as `x IN (SELECT …)`, an equal AST by construction (the fixed point holds on the
  * CANONICAL text, as `LEFT OUTER JOIN` -> `LEFT JOIN` already does).
  */
case class InSubquery(
  identifier: Identifier,
  query: DqlStatement,
  maybeNot: Option[NOT.type] = None,
  correlatedRefs: Seq[Identifier] = Nil
) extends SubqueryCriteria {
  override def withQuery(q: DqlStatement): InSubquery = this.copy(query = q)

  override def operator: Operator = IN
  override def sql: String = s"$identifier $notAsString$operator (${query.sql})"

  /** 🔴 Required by `PainlessOperandFormSpec`, and it is not bookkeeping: without it a `NOT`
    * written AFTER a predicate operator (`a = 1 AND NOT <this>`) falls back to wrapping the
    * UN-negated criterion in an Elasticsearch `must_not`, which MATCHES a document lacking the
    * field - the story BIDC-8 defect. Folding the NOT into `maybeNot` hands the negation to the
    * RESOLVER, which is the only place that knows the ANSI three-valued answer (an `ALL` form over
    * a NULL-bearing set stays `MatchNone` under a NOT, an empty `ANY` flips to `MatchAll`).
    */
  override def negated: Option[Criteria] =
    Some(this.copy(maybeNot = if (maybeNot.isDefined) None else Some(NOT)))
  override def outerIdentifiers: Seq[Identifier] = Seq(identifier)
  override def nested: Boolean = identifier.nested
  override def nestedElement: Option[NestedElement] = identifier.nestedElement
  override lazy val limit: Option[Limit] = identifier.limit

  override def update(request: SingleSearch): Criteria = {
    val updated = this.copy(
      identifier = identifier.update(request),
      correlatedRefs = SubqueryScope.correlatedReferences(query, request)
    )
    // the same shape as InExpr.update: a nested (UNNEST) left operand is wrapped like any other
    if (updated.nested) ElasticNested(updated, limit) else updated
  }

  override def validate(): Either[String, Unit] =
    for {
      _ <- identifier.validate()
      _ <- commonChecks
      _ <- singleColumnCheck("IN")
    } yield ()
}

/** `[NOT] EXISTS (<subquery>)` — true iff the inner statement returns at least one row. */
case class ExistsSubquery(
  query: DqlStatement,
  maybeNot: Option[NOT.type] = None,
  correlatedRefs: Seq[Identifier] = Nil
) extends SubqueryCriteria {
  override def withQuery(q: DqlStatement): ExistsSubquery = this.copy(query = q)

  override def operator: Operator = EXISTS
  override def sql: String = s"$notAsString$operator (${query.sql})"

  /** 🔴 Required by `PainlessOperandFormSpec`, and it is not bookkeeping: without it a `NOT`
    * written AFTER a predicate operator (`a = 1 AND NOT <this>`) falls back to wrapping the
    * UN-negated criterion in an Elasticsearch `must_not`, which MATCHES a document lacking the
    * field - the story BIDC-8 defect. Folding the NOT into `maybeNot` hands the negation to the
    * RESOLVER, which is the only place that knows the ANSI three-valued answer (an `ALL` form over
    * a NULL-bearing set stays `MatchNone` under a NOT, an empty `ANY` flips to `MatchAll`).
    */
  override def negated: Option[Criteria] =
    Some(this.copy(maybeNot = if (maybeNot.isDefined) None else Some(NOT)))
  override def outerIdentifiers: Seq[Identifier] = Nil
  override def update(request: SingleSearch): Criteria =
    this.copy(correlatedRefs = SubqueryScope.correlatedReferences(query, request))
  override def validate(): Either[String, Unit] = commonChecks
}

/** `<identifier> <op> (<subquery>)` where the subquery yields ONE row, ONE column (ANSI `<scalar
  * subquery>`). Statically enforced as "an aggregate with no GROUP BY, or LIMIT 1"; the RUN-TIME
  * row count is re-checked by the resolver (0 rows = NULL = no match; > 1 = 400, ANSI cardinality
  * violation).
  */
case class ScalarSubquery(
  identifier: Identifier,
  operator: ComparisonOperator,
  query: DqlStatement,
  maybeNot: Option[NOT.type] = None,
  correlatedRefs: Seq[Identifier] = Nil
) extends SubqueryCriteria {
  override def withQuery(q: DqlStatement): ScalarSubquery = this.copy(query = q)

  override def sql: String = s"$notAsString$identifier $operator (${query.sql})"

  /** 🔴 Required by `PainlessOperandFormSpec`, and it is not bookkeeping: without it a `NOT`
    * written AFTER a predicate operator (`a = 1 AND NOT <this>`) falls back to wrapping the
    * UN-negated criterion in an Elasticsearch `must_not`, which MATCHES a document lacking the
    * field - the story BIDC-8 defect. Folding the NOT into `maybeNot` hands the negation to the
    * RESOLVER, which is the only place that knows the ANSI three-valued answer (an `ALL` form over
    * a NULL-bearing set stays `MatchNone` under a NOT, an empty `ANY` flips to `MatchAll`).
    */
  override def negated: Option[Criteria] =
    Some(this.copy(maybeNot = if (maybeNot.isDefined) None else Some(NOT)))
  override def outerIdentifiers: Seq[Identifier] = Seq(identifier)
  override def nested: Boolean = identifier.nested
  override def nestedElement: Option[NestedElement] = identifier.nestedElement
  override lazy val limit: Option[Limit] = identifier.limit

  override def update(request: SingleSearch): Criteria = {
    val updated = this.copy(
      identifier = identifier.update(request),
      correlatedRefs = SubqueryScope.correlatedReferences(query, request)
    )
    if (updated.nested) ElasticNested(updated, limit) else updated
  }

  override def validate(): Either[String, Unit] =
    for {
      _ <- identifier.validate()
      _ <- commonChecks
      _ <- singleColumnCheck("scalar")
      _ <- inner match {
        case Some(s) if (!s.returnsRows && s.groupBy.isEmpty) || s.limit.exists(_.limit == 1) =>
          Right(())
        case Some(_) =>
          Left(
            s"A scalar subquery must return a single row: $sql. " +
            "Use an aggregate with no GROUP BY (MAX, MIN, AVG, SUM, COUNT ...) or add LIMIT 1."
          )
        case None => Right(())
      }
    } yield ()
}

/** `<identifier> <op> ANY|SOME|ALL (<subquery>)` for the TEN combinations that are not already the
  * `IN` machinery (lead ruling OQ-4, 2026-09-14 — this REVERSES the spec's PD-1, which rejected
  * them with a MIN/MAX rewrite message).
  *
  * 🔴 The body resolves EXACTLY as [[InSubquery]] 's does — a bounded value LIST (mode P / mode W,
  * the same typing, the same 65,536 bound) — and the quantifier is reduced IN THE RESOLVER from
  * that list (`SubqueryResolver.reduceQuantified`). The rejected alternative, rewriting the body to
  * `MIN(…)` / `MAX(…)` at parse time, cannot wrap a body that already carries `GROUP BY` / `HAVING`
  * / `LIMIT` (that needs 22.4's derived tables), needs TWO aggregates for `= ALL` and `<> ANY`, and
  * would have to recover the ANSI empty-set rule from a NULL aggregate result — the `rowNormalizer`
  * null-vs-absent trap this story's own review flagged.
  *
  * It is a [[SubqueryCriteria]] sibling and NOT a [[ScalarSubquery]] variant precisely because its
  * body yields a LIST where a scalar subquery's yields one cell.
  *
  * `SOME` is CANONICALISED to `ANY` (they are synonyms in ANSI SQL), the same canonical-render rule
  * PD-3 applies to `= ANY` -> `IN`: `x > SOME (S)` renders `x > ANY (S)` and re-parses to an EQUAL
  * AST.
  */
case class QuantifiedSubquery(
  identifier: Identifier,
  operator: ComparisonOperator,
  quantifier: Quantifier,
  query: DqlStatement,
  maybeNot: Option[NOT.type] = None,
  correlatedRefs: Seq[Identifier] = Nil
) extends SubqueryCriteria {
  override def withQuery(q: DqlStatement): QuantifiedSubquery = this.copy(query = q)

  override def sql: String =
    s"$notAsString$identifier $operator $quantifier (${query.sql})"

  /** 🔴 Required by `PainlessOperandFormSpec`, and it is not bookkeeping: without it a `NOT`
    * written AFTER a predicate operator (`a = 1 AND NOT <this>`) falls back to wrapping the
    * UN-negated criterion in an Elasticsearch `must_not`, which MATCHES a document lacking the
    * field - the story BIDC-8 defect. Folding the NOT into `maybeNot` hands the negation to the
    * RESOLVER, which is the only place that knows the ANSI three-valued answer (an `ALL` form over
    * a NULL-bearing set stays `MatchNone` under a NOT, an empty `ANY` flips to `MatchAll`).
    */
  override def negated: Option[Criteria] =
    Some(this.copy(maybeNot = if (maybeNot.isDefined) None else Some(NOT)))
  override def outerIdentifiers: Seq[Identifier] = Seq(identifier)
  override def nested: Boolean = identifier.nested
  override def nestedElement: Option[NestedElement] = identifier.nestedElement
  override lazy val limit: Option[Limit] = identifier.limit

  /** `true` for `ALL`, `false` for `ANY` / `SOME` — the ONE place the two families are told apart,
    * so the resolver's opposite empty-set rules cannot be keyed off two different tests.
    */
  def universal: Boolean = quantifier == ALL

  override def update(request: SingleSearch): Criteria = {
    val updated = this.copy(
      identifier = identifier.update(request),
      correlatedRefs = SubqueryScope.correlatedReferences(query, request)
    )
    if (updated.nested) ElasticNested(updated, limit) else updated
  }

  override def validate(): Either[String, Unit] =
    for {
      _ <- identifier.validate()
      _ <- commonChecks
      _ <- singleColumnCheck(s"$operator $quantifier")
    } yield ()
}

/** The two RESOLVED sentinels (story 22.2). Produced ONLY by `SubqueryResolver`, never by the
  * parser; their `sql` renders (`1 = 1` / `1 = 0`) exist so a resolved statement still logs and
  * re-parses as a `SingleSearch` — they are not a fixed point of THESE classes (the re-parse yields
  * a `GenericExpression`), which is fine: nothing persists a RESOLVED statement
  * (`MaterializedViewExtension` persists the PARSED one, and a MV carrying a WHERE subquery is
  * refused at `validate()`).
  */
case class MatchAllCriteria() extends Criteria with ElasticFilter {
  override def operator: Operator = EQ
  override def sql: String = "1 = 1"
  override def group: Boolean = false
  override def nestedElement: Option[NestedElement] = None
  override def update(request: SingleSearch): Criteria = this
  override def asFilter(currentQuery: Option[ElasticBoolQuery]): ElasticFilter = this
  override def painless(context: Option[PainlessContext]): String = "true"
}

case class MatchNoneCriteria() extends Criteria with ElasticFilter {
  override def operator: Operator = EQ
  override def sql: String = "1 = 0"
  override def group: Boolean = false
  override def nestedElement: Option[NestedElement] = None
  override def update(request: SingleSearch): Criteria = this
  override def asFilter(currentQuery: Option[ElasticBoolQuery]): ElasticFilter = this
  override def painless(context: Option[PainlessContext]): String = "false"
}

case class BetweenExpr(
  identifier: Identifier,
  fromTo: FromTo,
  maybeNot: Option[NOT.type]
) extends Expression {

  /** 🔴 Story BIDC-8 (round 10, BLOCKING-1). Without this override `Predicate.emittedRight` fell
    * back to wrapping the UN-negated criterion in an Elasticsearch `must_not`, whose semantics
    * INCLUDE a document lacking the field — so the guarded script's `false` was inverted into a
    * match. MEASURED on live ES 8.18.3 over a document carrying `status` but NO `amount`: `WHERE
    * status = 'A' AND NOT ABS(amount) BETWEEN 1 AND 10` returned `[8]` while the mirror `WHERE
    * ABS(amount) NOT BETWEEN 1 AND 10 AND status = 'A'` returned `[]` — the same predicate,
    * different rows by writing order, and the row it added is the one ANSI excludes. It is the
    * defect `Criteria.negated` exists to prevent, and it survived because the round-9 pins only
    * exercised `GenericExpression`, the one class that already had the override.
    */
  override def negated: Option[Criteria] =
    Some(this.copy(maybeNot = if (maybeNot.isDefined) None else Some(NOT)))

  override def sql = s"$identifier $notAsString$operator $fromTo"
  override def operator: Operator = BETWEEN
  override def update(request: SingleSearch): Criteria = {
    val updated = this.copy(identifier = identifier.update(request))
    if (updated.nested) {
      ElasticNested(updated, limit)
    } else
      updated
  }

  override def maybeValue: Option[Token] = Some(fromTo)

  override def asFilter(currentQuery: Option[ElasticBoolQuery]): ElasticFilter = this

  override def validate(): Either[String, Unit] = {
    for {
      _ <- identifier.validate()
      _ <- fromTo.validate()
    } yield ()
  }

  /** Each bound against the operand, by the ONE comparison rule (`ComparisonRule`), asked once the
    * column types are known (the lead's ruling of 2026-10-05): `x BETWEEN a AND b` is `x >= a AND x
    * <= b`, so a bound is compared with the operand, never with the other bound -- `COALESCE(d, d2)
    * BETWEEN '2024-01-01' AND '2024-02-01'` compares a date with two dates, and `d BETWEEN CAST(…
    * AS DATE) AND CAST(… AS TIMESTAMP)` a date with a date and a timestamp.
    *
    * In a `WHERE` / `HAVING` clause's own BETWEEN over a BARE column (`scripted = false`), a
    * `range` query on the column's own mapping, which coerces the bounds or refuses them itself, as
    * it always has: only the bounds' own match is asked there.
    */
  override def comparisonError(scripted: Boolean): Option[String] =
    if (!scripted && Expression.bareColumn(identifier)) fromTo.typeError
    else
      Seq(fromTo.from, fromTo.to)
        .flatMap(bound => mismatchWith(bound, boundReading(bound)))
        .headOption
        .map { case (left, right) =>
          s"Type mismatch: output '${left.typeId}' is not compatible with input '${right.typeId}'"
        }

  /** What each bound is READ as (`readingFor`), computed ONCE per BETWEEN and memoised (like
    * `literalReading`): the type rule, the type questions, both renderings and the group filter all
    * ask it.
    */
  private def boundReadings: (Option[ComparisonRule.Reading], Option[ComparisonRule.Reading]) =
    _boundReadings((readingFor(fromTo.from), readingFor(fromTo.to)))

  private[this] val _boundReadings =
    new SQLTypeUtils.PerScope[(Option[ComparisonRule.Reading], Option[ComparisonRule.Reading])]

  private def boundReading(bound: Token): Option[ComparisonRule.Reading] =
    if (bound eq fromTo.from) boundReadings._1
    else if (bound eq fromTo.to) boundReadings._2
    else readingFor(bound)

  /** The type the operand and the bounds are compared IN (SCHEMA-5b D6): BETWEEN is no equality, so
    * the table binds a BOOLEAN beside a whole number only (`b BETWEEN 0 AND 1`, `n BETWEEN b AND
    * 5`). A bound main compares keeps its type; every other bound needs the table, or none applies.
    */
  override protected def computeImplicitComparisonTarget: Option[SQLType] =
    if (ComparisonRule.stringLiteral(identifier).isDefined) None
    else {
      val left = operandDeclaredType
      val perBound = Seq(fromTo.from, fromTo.to).map { b =>
        val right = ComparisonRule.comparedType(boundReading(b), b)
        if (ComparisonRule.mismatch(left, right).isEmpty) Some(None)
        else if (!implicitAllowed(b, left, right)) None
        else ComparisonRule.implicitTarget(left, right, equality = false).map(Some(_))
      }
      if (perBound.exists(_.isEmpty)) None
      else
        perBound.flatten.flatten match {
          case Nil     => None
          case targets => Some(SQLTypeUtils.leastCommonSuperType(targets.toList))
        }
    }

  /** What a bare column's `range` query sends for `bound`: the whole number the one comparison rule
    * rounded a quoted bound to beside a whole-declared column (`queryTextOf`, R-54), else `None` --
    * its own text.
    */
  private[sql] def boundQueryText(bound: Token): Option[String] =
    queryTextOf(bound, boundReading(bound))

  /** The SQL type of a bound as it is compared: its reading, or its own type -- the question
    * `valueType` answers for the right-hand side of a single comparison.
    */
  private def boundType(bound: Token): SQLType =
    boundReading(bound)
      .map(_.sqlType)
      .getOrElse(bound match {
        case id: Identifier => id.chainType
        case other          => other.out
      })

  /** The JAVA type a bound renders -- the question `valueRenderedType` answers for a single one. */
  private def boundRenderedType(bound: Token): SQLType =
    boundReading(bound)
      .map(_.sqlType)
      .getOrElse(bound match {
        case id: Identifier => id.renderedType
        case other          => other.out
      })

  /** The type the bounds are compared IN -- what the shared dispatch ([[check]]) and the operand's
    * target type ([[comparisonTargetType]]) read for the right-hand side of a single comparison.
    */
  override protected def valueType: SQLType =
    SQLTypeUtils.leastCommonSuperType(List(boundType(fromTo.from), boundType(fromTo.to)))

  override protected def valueRenderedType: SQLType =
    SQLTypeUtils.leastCommonSuperType(
      List(boundRenderedType(fromTo.from), boundRenderedType(fromTo.to))
    )

  /** Two comparisons, `param >= from && param <= to`, each rendered by the SHARED per-type
    * dispatch.
    *
    * 🔴 Story BIDC-8 (review L-8). The old override emitted three things Painless rejects.
    * `${fromTo.from}` is `Token.toString` = the SQL spelling, so a string bound rendered `'A'` -- a
    * syntax error in a script; the un-parameterised branch emitted the CHAINED `a <= left <= b`,
    * which Painless refuses (`boolean <= int`) exactly as this class's own `bucketPipelineCheck`
    * comment already recorded; and a temporal bound needs `isBefore` / `isAfter`, which only
    * [[Expression.check]] knows. Overriding `check` puts BETWEEN on the ONE guarded emission path
    * and reuses that dispatch via the explicit `GE` / `LE` operators. The NOT is rendered by
    * `painlessNot` (`BETWEEN` has no negated operator).
    *
    * Each bound is rendered as the comparison reads it (a string literal by its reading: the
    * number, or the temporal, it spells) and, like the right-hand side of a single comparison,
    * brought to the operand's java.time type when the two differ: a DATE bound beside a TIMESTAMP
    * operand is the instant its day starts at. Compared as rendered, a string bound was compared as
    * TEXT (`String.valueOf(<date>).compareTo("2024-02-01")`, right only while the two spellings
    * happened to sort alike) and a `LocalDate` bound failed against a `ZonedDateTime`.
    */
  override protected def check(
    context: Option[PainlessContext],
    param: String,
    value: String,
    op: Operator
  ): String = {
    def bound(b: Token): String = {
      val rendered = readingPainless(boundReading(b), b, context)
      val from = boundRenderedType(b)
      val to = comparisonTargetType
      // SCHEMA-5b D6 / D7: a BOOLEAN bound beside a whole operand is the number it is compared as
      if (implicitComparisonTarget.isDefined)
        SQLTypeUtils.implicitCast(
          rendered,
          from,
          to,
          b match {
            case p: PainlessScript => SQLTypeUtils.mayRenderNull(p, context)
            case _                 => false
          },
          context
        )
      else if (
        from != to && from.isInstanceOf[SQLTemporal] && to.isInstanceOf[SQLTemporal] &&
        !context.exists(_.isProcessor)
      )
        SQLTypeUtils.coerce(rendered, from, to, nullable = false, context)
      else rendered
    }
    val from = bound(fromTo.from)
    val to = bound(fromTo.to)
    s"(${super.check(context, param, from, GE)} && ${super.check(context, param, to, LE)})"
  }

  // The guarded bucket form of `<aggregate> BETWEEN a AND b` -- two comparisons, not a chained
  // `a <= p <= b` (Painless rejects `boolean <= int`). The NOT is NOT rendered here: `BETWEEN` has
  // no negated operator, so `painlessNot` renders the `!` (review M-6) and
  // `bucketPipelinePainless` already wraps this call in it. A string bound is the number, or the
  // epoch milliseconds, it is read as -- a metric is a number (`readingFor`).
  override protected def bucketPipelineCheck(param: String): String = {
    def bound(b: Token): String = boundReading(b) match {
      case Some(t: ComparisonRule.TemporalReading) => s"${t.epochMillis}L"
      case Some(scalar) => ComparisonRule.scalarPainless(scalar).getOrElse(b.toString)
      case None         => b.toString
    }
    s"$param >= ${bound(fromTo.from)} && $param <= ${bound(fromTo.to)}"
  }

}

case class DistanceCriteria(
  distance: Distance,
  operator: ComparisonOperator,
  geoDistance: GeoDistance
) extends Expression {

  override def identifier: Identifier = Identifier(distance)

  override def sql = s"$distance $operator $geoDistance"

  override def update(request: SingleSearch): DistanceCriteria =
    this.copy(distance = distance.update(request))

  override def maybeValue: Option[Token] = Some(geoDistance)

  override def maybeNot: Option[NOT.type] = None

  override def asFilter(currentQuery: Option[ElasticBoolQuery]): ElasticFilter = this
}

case class MultiMatchCriteria(
  identifiers: Seq[Identifier],
  value: StringValue,
  nestedElement: Option[NestedElement] = None
) extends Criteria { // FIXME map to multi_match
  override def sql: String =
    s"$operator (${identifiers.mkString(",")}) $AGAINST ($value)"
  override def operator: Operator = MATCH
  override def update(request: SingleSearch): Criteria =
    this.copy(identifiers = identifiers.map(_.update(request)))

  override def dependencies: Seq[Identifier] = identifiers.flatMap(_.dependencies)

  override lazy val nested: Boolean = identifiers.forall(_.nested)

  @tailrec
  private[this] def toCriteria(matches: List[MatchCriteria], curr: Criteria): Criteria =
    matches match {
      case Nil           => curr
      case single :: Nil => Predicate(curr, OR, single)
      case first :: rest => toCriteria(rest, Predicate(curr, OR, first))
    }

  lazy val criteria: Criteria =
    (identifiers.map(id => MatchCriteria(id, value, None)) match {
      case Nil           => throw new IllegalArgumentException("No identifiers for MATCH")
      case single :: Nil => single
      case first :: rest => toCriteria(rest, first)
    }) match {
      case p: Predicate => p.copy(group = true)
      case other        => other
    }

  override def asFilter(currentQuery: Option[ElasticBoolQuery]): ElasticFilter = criteria match {
    case predicate: Predicate => predicate.copy(group = true).asFilter(currentQuery)
    case _                    => criteria.asFilter(currentQuery)
  }

  override def matchCriteria: Boolean = true

  override def group: Boolean = false
}

case class MatchCriteria(
  identifier: Identifier,
  value: StringValue,
  options: Option[String]
) extends Expression {
  override def sql: String =
    s"$operator($identifier,$value${options.map(o => s""","$o"""").getOrElse("")})"
  override def operator: Operator = MATCH
  override def update(request: SingleSearch): Criteria =
    this.copy(identifier = identifier.update(request))

  override def maybeValue: Option[Token] = Some(value)

  override def maybeNot: Option[NOT.type] = None

  override def asFilter(currentQuery: Option[ElasticBoolQuery]): ElasticFilter = this

  override def includes(
    bucket: Bucket,
    not: Boolean,
    bucketIncludesExcludes: BucketIncludesExcludes
  ): BucketIncludesExcludes = {
    identifier.bucket.find(_.sameKeyAs(bucket)) match {
      case Some(_) =>
        if ((!not && maybeNot.isEmpty) || (not && maybeNot.isDefined))
          // The value, not its rendering — see the include/exclude note above.
          bucketIncludesExcludes.copy(regex =
            bucketIncludesExcludes.regex.orElse(Option(value.value.toString))
          )
        else bucketIncludesExcludes
      case _ => bucketIncludesExcludes
    }
  }

  override def matchCriteria: Boolean = true

  override def painless(context: Option[PainlessContext]): String =
    s"$painlessNot${identifier.painless(context)}$painlessOp(${painlessValue(context)})"

}

sealed abstract class ElasticRelation(val criteria: Criteria, val operator: ElasticOperator)
    extends Criteria
    with ElasticFilter {
  override def sql = s"$operator($criteria)"

  private[this] def rtype(criteria: Criteria): Option[String] = criteria match {
    case Predicate(left, _, right, _, _) => rtype(left).orElse(rtype(right))
    case c: Expression =>
      c.identifier.nestedElement
        .map(_.innerHitsName)
        .orElse(c.identifier.name.split('.').headOption)
    case relation: ElasticRelation => relation.relationType
    case _                         => None
  }

  lazy val relationType: Option[String] = rtype(criteria)

  override def asFilter(currentQuery: Option[ElasticBoolQuery]): ElasticFilter = this

  override def group: Boolean = criteria.group

  /** 🔴 Story 22.2 (independent review, H2). Without this override a relation inherits
    * `Validator`'s no-op `validate()` and NEVER recurses into the criteria it wraps — so EVERY rule
    * that lives in a leaf's `validate()` is skipped inside `NESTED(…)` / `CHILD(…)` / `PARENT(…)`,
    * and inside the `ElasticNested` wrapper the subquery nodes put THEMSELVES in when their left
    * operand is nested (`InSubquery.update` and friends).
    *
    * Measured consequence for this story: `WHERE items.sku IN (SELECT a, b FROM u)` skipped the
    * single-column check and silently resolved against the FIRST of two projected columns, and a
    * CORRELATED body inside a relation ran as if it were uncorrelated. `Criteria.subqueries` DOES
    * walk relations, so the resolver executed the node either way — validation was the only thing
    * missing. The fix is not subquery-specific: `InExpr`'s and `Expression`'s own type checks were
    * being skipped in the same position.
    */
  override def validate(): Either[String, Unit] = criteria.validate()

}

object ElasticRelation {

  /** Whether some join field of `schema` holds `relation` in this role: as a parent (a key of its
    * `relations`) for `PARENT(…)`, as a child (one of their values) for `CHILD(…)`. Holding the
    * relation is required, not only having a join field: an index without the field holds no
    * relation, so its `has_child` / `has_parent` may then tolerate it (`ignore_unmapped`), but the
    * same key would also silence a relation no index holds (a typo), which must keep failing.
    * Without a schema, `false`.
    */
  private[sql] def joinHolds(schema: Option[Schema], relation: String, asParent: Boolean): Boolean =
    schema.exists(_.columns.exists(_.options.get("relations") match {
      case Some(ObjectValue(rels)) =>
        if (asParent) rels.contains(relation)
        else
          rels.values.exists {
            case StringValue(child) => child == relation
            case vs: Values[_, _]   => vs.values.exists(_.value == relation)
            case _                  => false
          }
      case _ => false
    }))
}

case class ElasticNested(
  override val criteria: Criteria,
  override val limit: Option[Limit],
  fromCriteria: Boolean = true
) extends ElasticRelation(criteria, Nested) {
  override def sql: String =
    if (!fromCriteria) s"$operator($criteria)"
    else s"$criteria"

  def nestedElement: Option[NestedElement] = None

  override def update(request: SingleSearch): ElasticNested =
    this.copy(criteria = criteria.update(request))

  override def nested: Boolean = true

  private[this] def name(criteria: Criteria): Option[String] = criteria match {
    case Predicate(left, _, right, _, _) => name(left).orElse(name(right))
    case c: Expression =>
      c.identifier.innerHitsName.orElse(c.identifier.name.split('.').headOption)
    case n: ElasticNested => name(n.criteria)
    case _                => None
  }

  lazy val innerHitsName: Option[String] = name(criteria)
}

case class ElasticChild(
  override val criteria: Criteria,
  joinRelationKnown: Boolean = false
) extends ElasticRelation(criteria, Child) {
  def nestedElement: Option[NestedElement] = None

  /** `ignore_unmapped` of this `has_child`: only when a join field of the schema holds the relation
    * as a child.
    */
  lazy val ignoreUnmapped: Option[Boolean] = if (joinRelationKnown) Some(true) else None

  override def update(request: SingleSearch): ElasticChild = {
    val updated = this.copy(criteria = criteria.update(request))
    updated.copy(joinRelationKnown =
      updated.relationType.exists(ElasticRelation.joinHolds(request.schema, _, asParent = false))
    )
  }
}

case class ElasticParent(
  override val criteria: Criteria,
  joinRelationKnown: Boolean = false
) extends ElasticRelation(criteria, Parent) {
  def nestedElement: Option[NestedElement] = None

  /** `ignore_unmapped` of this `has_parent`: only when a join field of the schema holds the
    * relation as a parent.
    */
  lazy val ignoreUnmapped: Option[Boolean] = if (joinRelationKnown) Some(true) else None

  override def update(request: SingleSearch): ElasticParent = {
    val updated = this.copy(criteria = criteria.update(request))
    updated.copy(joinRelationKnown =
      updated.relationType.exists(ElasticRelation.joinHolds(request.schema, _, asParent = true))
    )
  }
}

/** 🔴 A WHERE condition over a column of a NESTED path that no JOIN UNNEST and no `NESTED(…)`
  * declares -- `WHERE items.sku = 's1'` -- is the nested query over that path: the documents one of
  * whose elements satisfies it, as `NESTED(items.sku = 's1')` answers and as DuckDB answers `EXISTS
  * (SELECT 1 FROM unnest(items) AS e WHERE e.sku = 's1')`. Sent as it was, the condition queried
  * the ROOT document, which holds no field of a nested path: no document matched, HTTP 200.
  *
  * The condition is wrapped in the `ElasticNested` relation the bridge renders for a `NESTED(…)` no
  * JOIN UNNEST declares (its path is the column's first segment). Conditions over the same path,
  * joined by AND or OR, are ONE wrapper and test the same element, as a JOIN UNNEST does
  * (`items.sku = 's2' AND items.qty > 2`); conditions over different paths test each its own.
  *
  * Read from the schema core attaches (`SingleSearch.update(Some(schema))`): without one a
  * condition is sent as before. A condition that cannot be wrapped -- reading two nested paths, a
  * nested column and a column of the document, or a column under a nested path that is not its
  * first segment -- is refused by name before any request ([[refusal]],
  * `SingleSearch.validateResolved`).
  */
private[sql] object ImplicitNested {

  /** Where a condition's columns lie. */
  sealed trait Reading
  case object OnDocument extends Reading
  final case class OnPath(path: String) extends Reading
  final case class Unwrappable(reason: String) extends Reading

  /** The schema of `column`'s table: the lookup identifier resolution reads (story TF-3, DS-6). */
  private def schemaOf(column: Identifier, request: SingleSearch): Option[Schema] =
    request.columnSchema(column.table)

  /** The proper prefixes of `name` the schema maps as `nested`, outermost first. */
  private def nestedPrefixes(name: String, schema: Option[Schema]): List[String] = {
    val parts = name.split('.').toList
    (1 until parts.size).toList
      .map(i => parts.take(i).mkString("."))
      .filter(NestedElements.mappedAsNested(schema, _))
  }

  /** The columns a condition reads: its operand's, and its value's when that is a column. */
  private[sql] def columnsOf(e: Expression): Seq[Identifier] =
    (e.identifier +: e.maybeValue.toSeq.collect { case column: Identifier => column })
      .flatMap(FunctionUtils.funIdentifiers(_))
      .filter(_.name.trim.nonEmpty)
      .distinct

  def readingOf(e: Expression, request: SingleSearch): Reading = {
    val columns = columnsOf(e)
    // a condition reading a JOIN UNNEST column, at any depth (`COALESCE(t.name, i.s) = 'x'`), is
    // the UNNEST's: its own wrapping and its own scope rules (`UnnestScope`) apply
    if (
      e.nestedElement.isDefined || e.identifier.nested ||
      columns.exists(c => c.nested || c.nestedElement.isDefined)
    ) OnDocument
    else {
      val placed: Seq[Either[String, Option[String]]] = columns.map { column =>
        val head = column.name.split('.').head
        nestedPrefixes(column.name, schemaOf(column, request)) match {
          case Nil                         => Right(None)
          case only :: Nil if only == head => Right(Some(head))
          case paths =>
            Left(s"the column ${column.name}, under the nested path ${paths.last}")
        }
      }
      placed.collectFirst { case Left(reason) => reason } match {
        case Some(reason) => Unwrappable(reason)
        case None =>
          placed.collect { case Right(Some(path)) => path }.distinct.toList match {
            case Nil => OnDocument
            case path :: Nil if placed.contains(Right(None)) =>
              Unwrappable(s"a column of the nested path $path and a column of the document")
            case path :: Nil => OnPath(path)
            case paths       => Unwrappable(s"the nested paths ${paths.mkString(", ")}")
          }
      }
    }
  }

  /** The one nested path an implicit wrapper ([[wrap]]) tests, if `criteria` is one. */
  private def pathOf(criteria: Criteria, request: SingleSearch): Option[String] = {
    def leaves(c: Criteria): Seq[Reading] = c match {
      case p: Predicate  => leaves(p.leftCriteria) ++ leaves(p.rightCriteria)
      case e: Expression => Seq(readingOf(e, request))
      case _             => Seq(OnDocument)
    }
    criteria match {
      case n: ElasticNested if n.fromCriteria && n.criteria.nestedElements.isEmpty =>
        leaves(n.criteria).distinct match {
          case Seq(OnPath(path)) => Some(path)
          case _                 => None
        }
      case _ => None
    }
  }

  /** The first segment of every dotted column `criteria` reads, through its relations: the nested
    * path a `NESTED(…)` no JOIN UNNEST declares tests, as the bridge renders it. The ONE
    * derivation, read by [[wrap]] and by the bridge: read off the operand's NAME alone, it missed a
    * column under a function (`UPPER(items.sku)`, whose operand is a nameless wrapper).
    */
  def nestedPathsOf(criteria: Criteria): List[String] = criteria match {
    case p: Predicate => nestedPathsOf(p.leftCriteria) ++ nestedPathsOf(p.rightCriteria)
    case relation: ElasticRelation => nestedPathsOf(relation.criteria)
    case m: MultiMatchCriteria     => nestedPathsOf(m.criteria)
    case e: Expression =>
      columnsOf(e).toList.flatMap(_.name.split('.').toList match {
        case path :: _ :: _ => List(path)
        case _              => Nil
      })
    case _ => Nil
  }

  /** `criteria`, its conditions over a nested path wrapped in the nested query over it. */
  def wrap(criteria: Criteria, request: SingleSearch): Criteria =
    if (request.schema.isEmpty && request.schemas.isEmpty) criteria else wrapped(criteria, request)

  private def wrapped(criteria: Criteria, request: SingleSearch): Criteria = criteria match {
    case p: Predicate =>
      val left = wrapped(p.leftCriteria, request)
      val right = wrapped(p.rightCriteria, request)
      def unwrapped(c: Criteria): Criteria = c match {
        case n: ElasticNested => n.criteria
        case other            => other
      }
      (pathOf(left, request), pathOf(right, request)) match {
        // the same path: one element satisfies both, as over a JOIN UNNEST
        case (Some(l), Some(r)) if l == r =>
          val joined = p.copy(leftCriteria = unwrapped(left), rightCriteria = unwrapped(right))
          ElasticNested(joined, joined.limit)
        case _ => p.copy(leftCriteria = left, rightCriteria = right)
      }
    case e: Expression =>
      readingOf(e, request) match {
        case OnPath(_) => ElasticNested(e, e.limit)
        case _         => e
      }
    // `MATCH (c1, …) AGAINST (…)`, one MATCH per column: wrapped when every column lies on one path
    case m: MultiMatchCriteria if pathOf(ElasticNested(m.criteria, None), request).isDefined =>
      ElasticNested(m, None)
    // a later resolution (`update(Some(schema))` again, as core resolves a scrolled search) merges
    // two wrappers into one (`Predicate.update`): over several paths, each path is its own again,
    // so the statement renders as it did once resolved
    case n: ElasticNested
        if n.fromCriteria && n.criteria.nestedElements.isEmpty &&
          n.criteria.isInstanceOf[Predicate] && pathOf(n, request).isEmpty &&
          nestedPathsOf(n.criteria).distinct.size > 1 =>
      wrapped(n.criteria, request)
    case other => other
  }

  /** The refusal of the first condition of `criteria` that reads a nested path and cannot be
    * wrapped, through `NESTED(…)` too, which renders the same nested query.
    */
  def refusal(criteria: Criteria, request: SingleSearch): Option[String] = {
    def first(c: Criteria): Option[String] = c match {
      case p: Predicate     => first(p.leftCriteria).orElse(first(p.rightCriteria))
      case n: ElasticNested => first(n.criteria)
      case e: Expression =>
        readingOf(e, request) match {
          case Unwrappable(reason) =>
            Some(
              s"WHERE ${e.sql} reads $reason: a condition over a nested column is tested on one " +
              "element of one nested path. Write it over a JOIN UNNEST of that path, or one " +
              "condition per path."
            )
          case _ => None
        }
      case _ => None
    }
    first(criteria)
  }
}

case class Where(criteria: Option[Criteria]) extends Updateable {
  override def sql: String = criteria match {
    case Some(c) => s" $Where $c"
    case _       => ""
  }
  def update(request: SingleSearch): Where =
    this.copy(criteria = criteria.map(c => ImplicitNested.wrap(c.update(request), request)))

  override def validate(): Either[String, Unit] = criteria match {
    case Some(c) =>
      // An aggregate has no document-level query form: the bridge rendered it as `match_all` and
      // the predicate was silently DROPPED -- a wrong group set for a SELECT, EVERY document for a
      // DELETE or UPDATE (#280 family). Checked here, not in SingleSearch.validate(), so every
      // statement kind that carries a WHERE is covered: SELECT, DELETE, UPDATE and CREATE ENRICH
      // POLICY's source WHERE. Lead-confirmed 2026-09-06 (reject, rather than rewriting it as a
      // HAVING under a GROUP BY).
      c.extractAggregationFields.headOption match {
        case Some(f) =>
          Left(
            s"Aggregate functions are not allowed in WHERE (found ${f.identifier.sql}); use HAVING"
          )
        case None => c.validate()
      }
    case _ => Right(())
  }

  def nestedElements: Seq[NestedElement] = criteria match {
    case Some(c) => c.nestedElements.groupBy(_.path).map(_._2.head).toList
    case _       => Nil
  }
}
