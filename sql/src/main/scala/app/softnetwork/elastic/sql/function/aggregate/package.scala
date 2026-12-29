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

package app.softnetwork.elastic.sql.function

import app.softnetwork.elastic.sql.`type`.{SQLType, SQLTypeUtils, SQLTypes}
import app.softnetwork.elastic.sql.query.{
  Bucket,
  BucketPath,
  Field,
  Limit,
  NestedElements,
  OrderBy,
  SingleSearch
}
import app.softnetwork.elastic.sql.{Expr, Identifier, Null, TokenRegex, Updateable}

package object aggregate {

  sealed trait AggregateFunction extends Function {
    def multivalued: Boolean = false

    override def isAggregation: Boolean = true

    override def hasAggregation: Boolean = true

    def isBucketScript: Boolean = false

    /** Indicates whether this aggregation is a windowing function with partitioning or not
      */
    def isWindowing: Boolean = false

    def bucketPath: String = ""

  }

  object AggregateFunction {

    /** The type an AGGREGATE produces -- the metric Elasticsearch computes for a group -- as
      * opposed to the type of the column it aggregates, which is what the aggregate identifier's
      * `out` reports.
      *
      * 🔴 ONE derivation for every consumer (#292): the date-arithmetic rules (`COUNT(d) - 1` is a
      * number, never a date), the coercion a per-group calculation applies to a metric
      * (`params.count_d` is a count, so it is never read as an instant), and the type rules that
      * compare a metric once the column types are known (`HAVING COUNT(d) > 1`). Reading the
      * column's type instead is what rendered `params.count_d.toInstant()`. It is also what an
      * aggregate identifier's `reportedType` answers, so a `CREATE TABLE … AS SELECT` or
      * materialized-view column over an aggregate, and a function over one (`COALESCE(VAR_POP(x),
      * 0)`), declare this type as well.
      *
      *   - `COUNT` counts: BIGINT, whatever it counts.
      *   - `AVG` averages: DOUBLE.
      *   - `SUM` adds, as DuckDB widens a sum: a `BIGINT` over any whole column (`TINYINT` to
      *     `BIGINT`) -- DuckDB's `HUGEINT`, of which a `BIGINT` holds every whole sum Elasticsearch
      *     computes below 2^63 --, a `DOUBLE` over a `REAL` or a `DOUBLE`; a sum of anything else
      *     is the DOUBLE Elasticsearch answers -- a sum of dates is not a date. The column's own
      *     width overflowed (`SUM(n)` of three integers of 2,000,000,000 is not an `INT`), and a
      *     `REAL` sum is computed by Elasticsearch as a double.
      *   - `MIN`, `MAX`, `FIRST_VALUE`, `LAST_VALUE` return one of the values they aggregate: the
      *     REPORTED type of the aggregated chain, so a DATE stays a DATE and `MAX(CAST(ts AS
      *     DATE))` is a DATE.
      *   - every other aggregate answers its own declared type when it has one (STDDEV and the
      *     percentiles are DOUBLE, the ranking windows BIGINT), else the aggregated chain's.
      *   - `ARRAY_AGG` collects the values it aggregates: `ARRAY<X>` of the aggregated chain's
      *     REPORTED type (SCHEMA-6 D8, A-21); a chain whose type is unknown stays unknown (R-7).
      *
      * A metric (`MIN`, `MAX`, `SUM`, every statistic) is computed by Elasticsearch over each
      * ELEMENT of a list field, so over an `ARRAY<X>` column it reads X (SCHEMA-6 D7,
      * `SQLTypeUtils.operandType`); `FIRST_VALUE`, `LAST_VALUE` and `ARRAY_AGG` return the top
      * hits' `_source` values, the declared type.
      *
      * `None` when `aggregate` aggregates nothing.
      */
    def outputTypeOf(aggregate: Identifier): Option[SQLType] =
      aggregate.aggregateFunction.map { function =>
        def aggregated: SQLType =
          aggregate
            .withFunctions(aggregate.functions.filterNot(_.isInstanceOf[AggregateFunction]))
            .reportedType
        def aggregatedElement: SQLType = SQLTypeUtils.operandType(aggregated)
        function match {
          case COUNT | _: CountAgg => SQLTypes.BigInt
          case AVG | _: AvgAgg     => SQLTypes.Double
          case SUM | _: SumAgg =>
            aggregatedElement match {
              case SQLTypes.TinyInt | SQLTypes.SmallInt | SQLTypes.Int | SQLTypes.BigInt =>
                SQLTypes.BigInt
              case _ => SQLTypes.Double
            }
          case MIN | MAX | _: MinAgg | _: MaxAgg => aggregatedElement
          case _: FirstValue | _: LastValue      => aggregated
          case _: ArrayAgg =>
            aggregated match {
              case unknown if unknown.isUnknown => unknown
              case element                      => SQLTypes.Array(element)
            }
          case other =>
            Some(other.out)
              .filterNot(t => t.isUnknown || t == SQLTypes.Null)
              .getOrElse(aggregatedElement)
        }
      }
  }

  case object COUNT extends Expr("COUNT") with AggregateFunction with Window

  case object MIN extends Expr("MIN") with AggregateFunction with Window

  case object MAX extends Expr("MAX") with AggregateFunction with Window

  case object AVG extends Expr("AVG") with AggregateFunction with Window

  case object SUM extends Expr("SUM") with AggregateFunction with Window

  // STDDEV / VARIANCE family — all translate to the same ES `extended_stats`
  // aggregation; the SQL token is preserved for round-trip and used to pick
  // the response key (`std_deviation` vs `std_deviation_population`, etc.).
  case object STDDEV extends Expr("STDDEV") with AggregateFunction with Window
  case object STDDEV_POP extends Expr("STDDEV_POP") with AggregateFunction with Window
  case object STDDEV_SAMP extends Expr("STDDEV_SAMP") with AggregateFunction with Window
  case object VARIANCE extends Expr("VARIANCE") with AggregateFunction with Window
  case object VAR_POP extends Expr("VAR_POP") with AggregateFunction with Window
  case object VAR_SAMP extends Expr("VAR_SAMP") with AggregateFunction with Window

  // PERCENTILE_CONT / PERCENTILE_DISC — both translate to the ES `percentiles`
  // aggregation (TDigest). See `PercentileAgg`.
  case object PERCENTILE_CONT extends Expr("PERCENTILE_CONT") with AggregateFunction with Window
  case object PERCENTILE_DISC extends Expr("PERCENTILE_DISC") with AggregateFunction with Window

  sealed trait Window extends TokenRegex

  case object FIRST_VALUE extends Expr("FIRST_VALUE") with Window {
    override val words: List[String] = List(sql, "FIRST")
  }

  case object LAST_VALUE extends Expr("LAST_VALUE") with Window {
    override val words: List[String] = List(sql, "LAST")
  }

  case object ARRAY_AGG extends Expr("ARRAY_AGG") with Window {
    override val words: List[String] = List(sql, "ARRAY")
  }

  case object ROW_NUMBER extends Expr("ROW_NUMBER") with Window
  case object RANK extends Expr("RANK") with Window
  case object DENSE_RANK extends Expr("DENSE_RANK") with Window

  case object OVER extends Expr("OVER") with TokenRegex

  case object PARTITION_BY extends Expr("PARTITION BY") with TokenRegex

  case class BucketScriptAggregation(
    identifier: Identifier,
    params: Map[String, String] = Map.empty
  ) extends AggregateFunction
      with FunctionWithIdentifier
      with Updateable {
    override def sql: String = identifier.sql

    override def hasAggregation: Boolean = true

    override def shouldBeScripted: Boolean = true

    override def isBucketScript: Boolean = true

    lazy val aggregations: Seq[AggregateFunction] = FunctionUtils.aggregateFunctions(identifier)

    // Get the longest bucket path among the aggregations involved in the bucket script
    // TODO we should check that all bucket paths among the aggregations belong to the same buckets tree
    override lazy val bucketPath: String =
      aggregations.map(_.bucketPath).distinct.sortBy(_.length).reverse.headOption.getOrElse("")

    override def update(request: SingleSearch): BucketScriptAggregation = {
      val identifiers = FunctionUtils.funIdentifiers(identifier)
      // Only the AGGREGATE operands are metrics. `funIdentifiers` also yields the script's own
      // identifier (the arithmetic wrapper, no metricName), which used to register itself through
      // its alias (`d -> d`) -- a self-referencing buckets_path entry (issue #54).
      val params = identifiers.flatMap { operand =>
        operand.metricName.map { name =>
          name -> request.fieldAliases.getOrElse(operand.identifierName, name)
        } // TODO may be be a path
      }.toMap
      this.copy(params = params)
    }

    override def toString: String = "bucket_script"
  }

  sealed trait WindowFunction
      extends AggregateFunction
      with FunctionWithIdentifier
      with Updateable {
    def partitionBy: Seq[Identifier]
    def withPartitionBy(partitionBy: Seq[Identifier]): WindowFunction
    def orderBy: Option[OrderBy]
    def window: Window
    def limit: Option[Limit]

    /** TF-2b (D1) -- whether an OVER clause is written on this metric aggregate, `OVER ()`
      * included: the one fact `OVER ()` carries, which a missing OVER does not. The parser sets it
      * on the seven metric aggregates only ([[CountAgg]], [[MinAgg]], [[MaxAgg]], [[AvgAgg]],
      * [[SumAgg]], [[ExtendedStatsAgg]], [[PercentileAgg]]), never on a percentile whose OVER holds
      * only its value column's ORDER BY (the WITHIN GROUP spelling, D7). FIRST_VALUE, LAST_VALUE,
      * ARRAY_AGG and the rankings answer [[isWindowing]] by their ORDER BY, so they never need it.
      */
    def hasOver: Boolean = false

    /** THE "is a window" predicate (TF-2b D2, #292): an aggregate written with OVER, partitioned or
      * not, or one carrying an ORDER BY (FIRST_VALUE, LAST_VALUE, ARRAY_AGG). Every consumer reads
      * it -- the row route, both bridges, the writes, the refusals, the downstream readers -- so an
      * `OVER ()` aggregate is a window everywhere, its value merged into every row.
      */
    override def isWindowing: Boolean = hasOver || buckets.nonEmpty || orderBy.isDefined

    /** TF-2b (D11) -- whether this window answers ONE value on every row of the result under
      * DuckDB's default frame: a metric aggregate written `OVER ()` (its value is the whole
      * result's). A sort key that is, or names, such a window orders nothing, so the parser drops
      * it (`SingleSearch.withoutWholeResultSorts`). FIRST_VALUE overrides it (the frame's first row
      * is the partition's first row); LAST_VALUE, ARRAY_AGG and the rankings vary by row and keep
      * it false.
      */
    def wholeResult: Boolean = hasOver && partitionBy.isEmpty

    // Partition buckets never pass Bucket.update (no LIMIT applies to the partition
    // count), so the explicit size must be set here — without it the partition terms
    // falls back to Elasticsearch's default 10 buckets and every partition beyond the
    // tenth silently loses its window values (issue #207).
    lazy val buckets: Seq[Bucket] =
      partitionBy.map(identifier => Bucket(identifier, Some(Bucket.DefaultSize)))

    override lazy val bucketPath: String = BucketPath(buckets).path

    lazy val bucketNames: Map[String, Bucket] = buckets.map { b =>
      b.identifier.identifierName -> b
    }.toMap

    /** Window subclasses that should emit `LIMIT N` inside their OVER clause when round-tripping to
      * SQL. Defaults to false so the windows with no inline LIMIT of their own (FIRST_VALUE /
      * LAST_VALUE, whose limit is always 1, and the aggregate-style ones) keep the bare round-trip;
      * ranking windows and ARRAY_AGG (TF-2d, #247) override to true so the LIMIT they were written
      * with is preserved.
      */
    protected def emitsLimitInOver: Boolean = false

    override def sql: String = {
      (partitionBy, orderBy) match {
        // TF-2b (D3) -- `OVER ()` is rendered: a dropped one re-parsed as the plain aggregate, which
        // a materialized view stores and arrow's JOIN planner hands to DuckDB
        case (Nil, None) =>
          if (hasOver) s"$window($identifier) $OVER ()" else s"$window($identifier)"
        case _ =>
          // OrderBy.sql carries a leading space — strip it when there is
          // no PARTITION BY ahead so the OVER clause does not start with
          // `OVER ( ORDER BY ...)`.
          val orderByStr =
            orderBy
              .map(_.sql)
              .map(s => if (partitionBy.isEmpty) s.stripPrefix(" ") else s)
              .getOrElse("")
          val partitionByStr =
            if (partitionBy.nonEmpty) s"$PARTITION_BY ${partitionBy.mkString(", ")}"
            else ""
          val limitStr =
            if (emitsLimitInOver) limit.map(_.sql).getOrElse("") else ""
          s"$window($identifier) $OVER ($partitionByStr$orderByStr$limitStr)"
      }
    }

    override def toSQL(base: String): String = sql

    def fields: Seq[Field]

    def withFields(fields: Seq[Field]): WindowFunction

    def update(request: SingleSearch): WindowFunction = {
      val updated = this
        .withPartitionBy(partitionBy = partitionBy.map(_.update(request)))
      updated.withFields(
        fields = request.select.fields
          .filterNot(field =>
            field.isAggregation || request.bucketNames.keys.toSeq
              .contains(field.identifier.identifierName)
          )
          .filterNot(field =>
            updated.bucketNames.keys.toSeq
              .contains(field.identifier.identifierName)
          )
          .filterNot(f => request.excludes.contains(f.sourceField))
      )
    }
  }

  case class FirstValue(
    identifier: Identifier,
    partitionBy: Seq[Identifier] = Seq.empty,
    orderBy: Option[OrderBy],
    fields: Seq[Field] = Seq.empty
  ) extends WindowFunction {
    override def limit: Option[Limit] = Some(Limit(1, None))
    override def window: Window = FIRST_VALUE
    // TF-2b (D11) -- the first row of every frame is its partition's first row
    override def wholeResult: Boolean = partitionBy.isEmpty
    override def withPartitionBy(partitionBy: Seq[Identifier]): WindowFunction =
      this.copy(partitionBy = partitionBy)
    override def withFields(fields: Seq[Field]): WindowFunction = this.copy(fields = fields)
    override def update(request: SingleSearch): WindowFunction = super
      .update(request)
      .asInstanceOf[FirstValue]
      .copy(
        identifier = identifier.update(request),
        orderBy = orderBy.map(_.update(request))
      )
  }

  case class LastValue(
    identifier: Identifier,
    partitionBy: Seq[Identifier] = Seq.empty,
    orderBy: Option[OrderBy],
    fields: Seq[Field] = Seq.empty
  ) extends WindowFunction {
    override def limit: Option[Limit] = Some(Limit(1, None))
    override def window: Window = LAST_VALUE
    override def withPartitionBy(partitionBy: Seq[Identifier]): WindowFunction =
      this.copy(partitionBy = partitionBy)
    override def withFields(fields: Seq[Field]): WindowFunction = this.copy(fields = fields)
    override def update(request: SingleSearch): WindowFunction = super
      .update(request)
      .asInstanceOf[LastValue]
      .copy(
        identifier = identifier.update(request),
        orderBy = orderBy.map(_.update(request))
      )
  }

  /** `ARRAY_AGG(x) [OVER (… [LIMIT n])]`: every value of its partition or group, as one list.
    *
    * @param limit
    *   the `LIMIT n` written inside its OVER clause, and only that one: a statement's LIMIT bounds
    *   its rows or groups, never a list (TF-2d D1).
    * @param defaultSize
    *   the values a list without its own LIMIT asks Elasticsearch for (TF-2d D2, A-2, A-8): the
    *   source's `index.max_inner_result_window` (`NestedElements.maxInnerResultWindow`, raised or
    *   lowered), else Elasticsearch's default of 100. Set by [[update]] from the schema core
    *   attaches; 100 with none.
    */
  case class ArrayAgg(
    identifier: Identifier,
    partitionBy: Seq[Identifier] = Seq.empty,
    orderBy: Option[OrderBy],
    fields: Seq[Field] = Seq.empty,
    limit: Option[Limit] = None,
    defaultSize: Int = NestedElements.DefaultInnerHitsSize
  ) extends WindowFunction {
    override def window: Window = ARRAY_AGG
    override def withPartitionBy(partitionBy: Seq[Identifier]): WindowFunction =
      this.copy(partitionBy = partitionBy)
    override def withFields(fields: Seq[Field]): WindowFunction = this

    /** TF-2d (#247) -- the inline `LIMIT n` is part of the window: rendered, it parses back with
      * the same limit (the REPL, a JOIN leg), where a dropped one would turn into [[defaultSize]].
      */
    override protected def emitsLimitInOver: Boolean = true

    /** The `size` of this list's `top_hits` (TF-2d D2): its inline `LIMIT n`, else [[defaultSize]].
      * THE one size function: both bridges read it (#292).
      */
    def topHitsSize: Int = limit.map(_.limit).getOrElse(defaultSize)

    /** Whether this list asks for every value of its partition or group: it has no inline LIMIT
      * (TF-2d D11). Such a list that Elasticsearch truncates fails loudly in core.
      */
    def completeList: Boolean = limit.isEmpty

    override def update(request: SingleSearch): WindowFunction = super
      .update(request)
      .asInstanceOf[ArrayAgg]
      .copy(
        identifier = identifier.update(request),
        orderBy = orderBy.map(_.update(request)),
        // TF-2d D1 -- the window's own LIMIT, never the statement's (`limit.orElse(request.limit)`
        // handed `LIMIT 2` to every list, and a `LIMIT 150` drew Elasticsearch's 400)
        defaultSize = NestedElements
          .maxInnerResultWindow(request.schema)
          .getOrElse(NestedElements.DefaultInnerHitsSize)
      )
    override def multivalued: Boolean = true
  }

  case class CountAgg(
    identifier: Identifier,
    partitionBy: Seq[Identifier] = Seq.empty,
    fields: Seq[Field] = Seq.empty,
    override val hasOver: Boolean = false
  ) extends WindowFunction {
    override def baseType: SQLType = SQLTypes.BigInt

    def isCardinality: Boolean = identifier.distinct

    override def limit: Option[Limit] = None

    override def orderBy: Option[OrderBy] = None

    override def window: Window = COUNT

    override def withPartitionBy(partitionBy: Seq[Identifier]): WindowFunction =
      this.copy(partitionBy = partitionBy)

    override def withFields(fields: Seq[Field]): WindowFunction = this.copy(fields = fields)

    override def update(request: SingleSearch): WindowFunction = super
      .update(request)
      .asInstanceOf[CountAgg]
      .copy(
        identifier = identifier.update(request)
      )
  }

  object CountAgg {

    /** `COUNT(<non-null literal>)` IS `COUNT(*)`.
      *
      * ANSI SQL (ISO/IEC 9075-2, `<general set function>`) defines `COUNT(<expr>)` as the number of
      * rows for which `<expr>` is not null, so a constant, non-null operand counts every row. Every
      * BI tool relies on it: Tableau's data-source row-existence probe is literally `SELECT SUM(1)
      * AS <col> FROM <table> HAVING (COUNT(1) > 0)`.
      *
      * The operand is REWRITTEN to `*` rather than given its own emission arm, so the statement
      * takes exactly the path `COUNT(*)` already takes -- one mechanism, not two. Everything keyed
      * off the operand follows for free: `metricName` is `count_all`, the bridge's `sourceField ==
      * "*"` arm maps it to `_index`, and the render is `COUNT(*)`, which re-parses to this same AST
      * (a fixed point). Before this rewrite `COUNT(1)` reached Elasticsearch as a `value_count`
      * with an EMPTY field and no script, which every ES major rejects with
      * `illegal_argument_exception: Required one of fields [field, script], but none were
      * specified`.
      *
      * 🔴 `COUNT(NULL)` is deliberately NOT rewritten. It is not a row count -- ANSI gives it 0 --
      * so folding it into `COUNT(*)` would turn a loud failure into a wrong answer. It keeps
      * today's behaviour (an aggregation over no field, rejected by Elasticsearch), which is the
      * safe direction; `Null` is excluded here and only here, the one carve-out from
      * [[SingleSearch.isRowInvariantLiteral]] 's allow-list.
      *
      * `COUNT(DISTINCT <literal>)` does not parse at all (`DISTINCT` is followed by the identifier
      * regex, which rejects a bare literal), so it needs no arm: it stays a parse error.
      */
    def rowCountingOperand(identifier: Identifier): Identifier =
      if (
        SingleSearch.isRowInvariantLiteral(identifier) &&
        !identifier.functions.headOption.contains(Null)
      )
        Identifier("*")
      else identifier
  }

  case class MinAgg(
    identifier: Identifier,
    partitionBy: Seq[Identifier] = Seq.empty,
    fields: Seq[Field] = Seq.empty,
    override val hasOver: Boolean = false
  ) extends WindowFunction {
    override def limit: Option[Limit] = None

    override def orderBy: Option[OrderBy] = None

    override def window: Window = MIN

    override def withPartitionBy(partitionBy: Seq[Identifier]): WindowFunction =
      this.copy(partitionBy = partitionBy)

    override def withFields(fields: Seq[Field]): WindowFunction = this.copy(fields = fields)

    override def update(request: SingleSearch): WindowFunction = super
      .update(request)
      .asInstanceOf[MinAgg]
      .copy(
        identifier = identifier.update(request)
      )
  }

  case class MaxAgg(
    identifier: Identifier,
    partitionBy: Seq[Identifier] = Seq.empty,
    fields: Seq[Field] = Seq.empty,
    override val hasOver: Boolean = false
  ) extends WindowFunction {
    override def limit: Option[Limit] = None

    override def orderBy: Option[OrderBy] = None

    override def window: Window = MAX

    override def withPartitionBy(partitionBy: Seq[Identifier]): WindowFunction =
      this.copy(partitionBy = partitionBy)

    override def withFields(fields: Seq[Field]): WindowFunction = this.copy(fields = fields)

    override def update(request: SingleSearch): WindowFunction = super
      .update(request)
      .asInstanceOf[MaxAgg]
      .copy(
        identifier = identifier.update(request)
      )
  }

  case class AvgAgg(
    identifier: Identifier,
    partitionBy: Seq[Identifier] = Seq.empty,
    fields: Seq[Field] = Seq.empty,
    override val hasOver: Boolean = false
  ) extends WindowFunction {
    override def limit: Option[Limit] = None

    override def orderBy: Option[OrderBy] = None

    override def window: Window = AVG

    override def withPartitionBy(partitionBy: Seq[Identifier]): WindowFunction =
      this.copy(partitionBy = partitionBy)

    override def withFields(fields: Seq[Field]): WindowFunction = this.copy(fields = fields)

    override def update(request: SingleSearch): WindowFunction = super
      .update(request)
      .asInstanceOf[AvgAgg]
      .copy(
        identifier = identifier.update(request)
      )
  }

  case class SumAgg(
    identifier: Identifier,
    partitionBy: Seq[Identifier] = Seq.empty,
    fields: Seq[Field] = Seq.empty,
    override val hasOver: Boolean = false
  ) extends WindowFunction {
    override def limit: Option[Limit] = None

    override def orderBy: Option[OrderBy] = None

    override def window: Window = SUM

    override def withPartitionBy(partitionBy: Seq[Identifier]): WindowFunction =
      this.copy(partitionBy = partitionBy)

    override def withFields(fields: Seq[Field]): WindowFunction = this.copy(fields = fields)

    override def update(request: SingleSearch): WindowFunction = super
      .update(request)
      .asInstanceOf[SumAgg]
      .copy(
        identifier = identifier.update(request)
      )
  }

  /** STDDEV / VARIANCE family. All six SQL functions translate to a single ES `extended_stats`
    * aggregation; the bridge emits one aggregation per call and the `kind` here drives result-field
    * projection during response extraction (`std_deviation`, `variance`, etc.).
    *
    * `STDDEV` ≡ `STDDEV_SAMP` and `VARIANCE` ≡ `VAR_SAMP` (ANSI defaults to sample — matches
    * PostgreSQL and Snowflake). The two pairs carry distinct kinds so the SQL form round-trips
    * faithfully through `WindowFunction.sql`.
    */
  sealed trait ExtendedStatsKind extends Product with Serializable {
    def window: Window
    def resultField: String
  }

  object ExtendedStatsKind {
    // ES `extended_stats` quirk: the un-suffixed `std_deviation` / `variance`
    // fields are the POPULATION values (kept for backwards compatibility
    // with the pre-7.7 response shape). The explicit sample values live
    // under the `_sampling` keys, which were introduced in ES 7.7 — so SQL
    // SAMP variants (default for ANSI STDDEV / VARIANCE) require ES 7.7+.
    // POP variants work on ES 6+ via the un-suffixed keys.
    case object Stddev extends ExtendedStatsKind {
      val window: Window = STDDEV
      val resultField: String = "std_deviation_sampling"
    }
    case object StddevSamp extends ExtendedStatsKind {
      val window: Window = STDDEV_SAMP
      val resultField: String = "std_deviation_sampling"
    }
    case object StddevPop extends ExtendedStatsKind {
      val window: Window = STDDEV_POP
      val resultField: String = "std_deviation"
    }
    case object Variance extends ExtendedStatsKind {
      val window: Window = VARIANCE
      val resultField: String = "variance_sampling"
    }
    case object VarSamp extends ExtendedStatsKind {
      val window: Window = VAR_SAMP
      val resultField: String = "variance_sampling"
    }
    case object VarPop extends ExtendedStatsKind {
      val window: Window = VAR_POP
      val resultField: String = "variance"
    }
  }

  case class ExtendedStatsAgg(
    identifier: Identifier,
    kind: ExtendedStatsKind,
    partitionBy: Seq[Identifier] = Seq.empty,
    fields: Seq[Field] = Seq.empty,
    override val hasOver: Boolean = false
  ) extends WindowFunction {
    override def baseType: SQLType = SQLTypes.Double

    override def limit: Option[Limit] = None

    override def orderBy: Option[OrderBy] = None

    override def window: Window = kind.window

    override def withPartitionBy(partitionBy: Seq[Identifier]): WindowFunction =
      this.copy(partitionBy = partitionBy)

    override def withFields(fields: Seq[Field]): WindowFunction = this.copy(fields = fields)

    override def update(request: SingleSearch): WindowFunction = super
      .update(request)
      .asInstanceOf[ExtendedStatsAgg]
      .copy(
        identifier = identifier.update(request)
      )
  }

  /** PERCENTILE_CONT / PERCENTILE_DISC. Both translate to a single ES `percentiles` aggregation
    * (TDigest, continuous/interpolated). `identifier` is the VALUE COLUMN (sourced by the parser
    * from the WITHIN GROUP / OVER `ORDER BY` clause, or the `(col, p)` shorthand's first argument).
    * `cont` round-trips the SQL token.
    *
    * `resultField` is the response `values` key projected during extraction: ES renders the
    * percentile as a Double, so 0.99 → percent 99.0 → key "99.0", 0.5 → "50.0". `orderBy` is None
    * on purpose — the ORDER BY designates the value column and is consumed by the parser, not
    * retained as a window-frame order.
    */
  case class PercentileAgg(
    identifier: Identifier,
    cont: Boolean,
    p: Double,
    partitionBy: Seq[Identifier] = Seq.empty,
    fields: Seq[Field] = Seq.empty,
    override val hasOver: Boolean = false
  ) extends WindowFunction {
    override def baseType: SQLType = SQLTypes.Double

    override def limit: Option[Limit] = None

    override def orderBy: Option[OrderBy] = None

    override def window: Window = if (cont) PERCENTILE_CONT else PERCENTILE_DISC

    /** ES `values` key for this percentile, e.g. 0.99 → "99.0". */
    def resultField: String = PercentileAgg.percentLabel(p)

    /** The percent passed to ES `percents`, e.g. 0.99 → 99.0. */
    def percent: Double = p * 100.0

    override def withPartitionBy(partitionBy: Seq[Identifier]): WindowFunction =
      this.copy(partitionBy = partitionBy)

    override def withFields(fields: Seq[Field]): WindowFunction = this.copy(fields = fields)

    override def update(request: SingleSearch): WindowFunction = super
      .update(request)
      .asInstanceOf[PercentileAgg]
      .copy(
        identifier = identifier.update(request)
      )

    /** All five input forms normalize to a single canonical round-trip form.
      *
      * 🔴 The value column and the partitions render through `Identifier.sql` -- the spelling every
      * other window already renders with (`WindowFunction.sql` interpolates `$identifier`) -- never
      * through `identifierName`, which drops the table qualifier AND the quoting (story IDENT-1).
      * MEASURED before: `PARTITION BY c.city` in a JOIN rendered `PARTITION BY city`, which
      * re-parses as the MAIN table's column; and a column that needs quoting (`"my col"`,
      * `"order"`) rendered SQL the parser rejects. Both reach a PERSISTED text: a materialized view
      * stores this render.
      */
    override def sql: String = {
      val fn = if (cont) PERCENTILE_CONT else PERCENTILE_DISC
      val base = s"$fn($p) WITHIN GROUP (ORDER BY ${identifier.sql})"
      if (partitionBy.nonEmpty)
        s"$base $OVER ($PARTITION_BY ${partitionBy.map(_.sql).mkString(", ")})"
      // TF-2b (D3, D7) -- the whole-table window keeps its `OVER ()`; a percentile written
      // `OVER (ORDER BY col)` alone is the WITHIN GROUP spelling (no OVER) and renders as such
      else if (hasOver) s"$base $OVER ()"
      else base
    }
  }

  object PercentileAgg {

    /** Format the percentile the way ES labels it in the response `values` object. percent = p *
      * 100, rendered via `Double.toString` — locale-independent (always a `.` decimal separator,
      * never `,`) and identical to the value serialized into the ES request, so whole values become
      * "50.0"/"99.0" and fractional ones keep their digits ("99.9"). Do NOT use `String.format`/the
      * `f` interpolator here: they honour the default locale and would emit "50,0" under e.g. a
      * French locale, breaking the response lookup.
      */
    def percentLabel(p: Double): String = (p * 100.0).toString

    /** Coalescing plan: percentile aggregations that share the same value column, `cont` flag and
      * partition are merged into ONE ES `percentiles` aggregation owned by the FIRST of them in
      * SELECT order. `ownerOf` maps every percentile aggName to its owning aggName (an owner maps
      * to itself); `mergedPercents` maps each owner aggName to the sorted distinct percents of its
      * group. Built identically on the query side (bridge) and the response side (SearchApi) so
      * both agree on which node is shared.
      *
      * A merge is invisible to every reader of a merged percentile: the response side reads it from
      * its owner's `values`, and a bucket pipeline or a terms `order` reads it BY KEY on its
      * owner's node (`<node>[<percent>]`, the bridges' `ElasticAggregation.valuePath`) -- a bare
      * name cannot address one percent of a `percentiles` node, merged or not.
      *
      * @param items
      *   percentile `(aggName, PercentileAgg)` pairs in SELECT order.
      */
    def coalescePlan(items: Seq[(String, PercentileAgg)]): PercentileCoalescePlan = {
      val groups = items.groupBy { case (_, pa) =>
        (pa.identifier.identifierName, pa.cont, pa.partitionBy.map(_.identifierName))
      }
      val ownerOf = groups.values.flatMap { g =>
        val owner = g.head._1
        g.map { case (name, _) => name -> owner }
      }.toMap
      val mergedPercents = groups.values.map { g =>
        g.head._1 -> g.map(_._2.percent).distinct.sorted
      }.toMap
      PercentileCoalescePlan(ownerOf, mergedPercents)
    }
  }

  /** Result of [[PercentileAgg.coalescePlan]] — see there. */
  final case class PercentileCoalescePlan(
    ownerOf: Map[String, String],
    mergedPercents: Map[String, Seq[Double]]
  ) {
    def isOwner(aggName: String): Boolean = ownerOf.get(aggName).contains(aggName)
    def isDelegate(aggName: String): Boolean = ownerOf.get(aggName).exists(_ != aggName)
  }

  /** ROW_NUMBER / RANK / DENSE_RANK — ranking-style windows.
    *
    * ANSI requires `ORDER BY` inside the `OVER (...)` clause for ranking functions; the parser
    * enforces this so the AST always carries an `Option[OrderBy]` that is `Some(...)`. PARTITION BY
    * is optional — when absent the whole result set is one partition.
    *
    * Distinct from the other `WindowFunction` shapes because the result is one value per ROW within
    * partition, not one value per partition. The `searchWithWindowEnrichment` pipeline branches on
    * this trait via pattern matching: ranking windows produce a per-row ordinal injected by lookup
    * on `(partitionKey, _id)`.
    */
  sealed trait RankingWindow extends WindowFunction {
    override def isWindowing: Boolean = true
    // Ranking windows surface their `LIMIT N` clause in the SQL round-trip
    // so the top-N push-down syntax is preserved through Updateable.update.
    override protected def emitsLimitInOver: Boolean = true

    /** Apply this window's tie rule to an ordered `(rowId, sortKey)` sequence.
      *
      *   - ROW_NUMBER: sequential, no ties (1, 2, 3, 4, …)
      *   - RANK: ties share rank, next rank skips (1, 2, 2, 4, …)
      *   - DENSE_RANK: ties share rank, next rank does not skip (1, 2, 2, 3, …)
      *
      * Tie detection is value-equality on the full OVER ORDER BY tuple.
      */
    def assignOrdinals(ordered: Seq[(String, Seq[Any])]): Seq[(String, Long)]
  }

  case class RowNumber(
    partitionBy: Seq[Identifier] = Seq.empty,
    orderBy: Option[OrderBy],
    fields: Seq[Field] = Seq.empty,
    limit: Option[Limit] = None
  ) extends RankingWindow {
    override def identifier: Identifier = Identifier()
    override def window: Window = ROW_NUMBER
    override def baseType: SQLType = SQLTypes.BigInt

    override def assignOrdinals(ordered: Seq[(String, Seq[Any])]): Seq[(String, Long)] =
      ordered.zipWithIndex.map { case ((rowId, _), i) => rowId -> (i + 1L) }

    override def withPartitionBy(pb: Seq[Identifier]): WindowFunction =
      this.copy(partitionBy = pb)

    override def withFields(fs: Seq[Field]): WindowFunction = this.copy(fields = fs)

    override def update(request: SingleSearch): WindowFunction = super
      .update(request)
      .asInstanceOf[RowNumber]
      .copy(
        orderBy = orderBy.map(_.update(request))
        // NB: ranking windows intentionally do NOT fall back to the outer
        // query LIMIT — top-N push-down comes solely from the inline `LIMIT N`
        // inside OVER. Standard SQL computes window functions before LIMIT, so
        // the outer LIMIT must not shrink the per-partition ranked set.
      )
  }

  case class Ranking(
    partitionBy: Seq[Identifier] = Seq.empty,
    orderBy: Option[OrderBy],
    fields: Seq[Field] = Seq.empty,
    limit: Option[Limit] = None
  ) extends RankingWindow {
    override def identifier: Identifier = Identifier()
    override def window: Window = RANK
    override def baseType: SQLType = SQLTypes.BigInt

    override def assignOrdinals(ordered: Seq[(String, Seq[Any])]): Seq[(String, Long)] = {
      var lastKey: Seq[Any] = null
      var lastRank = 0L
      ordered.zipWithIndex.map { case ((rowId, key), i) =>
        if (key != lastKey) { lastRank = (i + 1).toLong; lastKey = key }
        rowId -> lastRank
      }
    }

    override def withPartitionBy(pb: Seq[Identifier]): WindowFunction =
      this.copy(partitionBy = pb)

    override def withFields(fs: Seq[Field]): WindowFunction = this.copy(fields = fs)

    override def update(request: SingleSearch): WindowFunction = super
      .update(request)
      .asInstanceOf[Ranking]
      .copy(
        orderBy = orderBy.map(_.update(request))
        // NB: ranking windows intentionally do NOT fall back to the outer
        // query LIMIT — top-N push-down comes solely from the inline `LIMIT N`
        // inside OVER. Standard SQL computes window functions before LIMIT, so
        // the outer LIMIT must not shrink the per-partition ranked set.
      )
  }

  case class DenseRank(
    partitionBy: Seq[Identifier] = Seq.empty,
    orderBy: Option[OrderBy],
    fields: Seq[Field] = Seq.empty,
    limit: Option[Limit] = None
  ) extends RankingWindow {
    override def identifier: Identifier = Identifier()
    override def window: Window = DENSE_RANK
    override def baseType: SQLType = SQLTypes.BigInt

    override def assignOrdinals(ordered: Seq[(String, Seq[Any])]): Seq[(String, Long)] = {
      var lastKey: Seq[Any] = null
      var dense = 0L
      ordered.map { case (rowId, key) =>
        if (key != lastKey) { dense += 1; lastKey = key }
        rowId -> dense
      }
    }

    override def withPartitionBy(pb: Seq[Identifier]): WindowFunction =
      this.copy(partitionBy = pb)

    override def withFields(fs: Seq[Field]): WindowFunction = this.copy(fields = fs)

    override def update(request: SingleSearch): WindowFunction = super
      .update(request)
      .asInstanceOf[DenseRank]
      .copy(
        orderBy = orderBy.map(_.update(request))
        // NB: ranking windows intentionally do NOT fall back to the outer
        // query LIMIT — top-N push-down comes solely from the inline `LIMIT N`
        // inside OVER. Standard SQL computes window functions before LIMIT, so
        // the outer LIMIT must not shrink the per-partition ranked set.
      )
  }
}
