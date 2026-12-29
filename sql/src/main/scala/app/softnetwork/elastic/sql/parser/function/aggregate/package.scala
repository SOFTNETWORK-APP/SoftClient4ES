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

package app.softnetwork.elastic.sql.parser.function

import app.softnetwork.elastic.sql.Identifier
import app.softnetwork.elastic.sql.function.aggregate._
import app.softnetwork.elastic.sql.parser.{LimitParser, OrderByParser, Parser}
import app.softnetwork.elastic.sql.query.{
  Asc,
  Desc,
  FieldSort,
  Limit,
  NullsFirst,
  OrderBy,
  SingleSearch
}

package object aggregate {

  /** TF-2b (D5) -- the OVER clause written on a metric aggregate (COUNT, MIN, MAX, AVG, SUM, the
    * STDDEV / VARIANCE family, PERCENTILE_CONT / PERCENTILE_DISC), as parsed: its PARTITION BY,
    * ORDER BY, frame (`ROWS` / `RANGE` / `GROUPS` ...) and LIMIT. [[AggregateOver.resolve]] decides
    * what of it the aggregate keeps.
    */
  final case class AggregateOver(
    partitionBy: Seq[Identifier],
    orderBy: Option[OrderBy],
    frame: Option[String],
    limit: Option[Limit]
  ) {

    /** The clause as the refusals quote it: `PARTITION BY pz ORDER BY id ASC LIMIT 2`. */
    private[aggregate] def text: String =
      Seq(
        if (partitionBy.nonEmpty) Some(s"$PARTITION_BY ${partitionBy.map(_.sql).mkString(", ")}")
        else None,
        orderBy.map(_.sql.trim),
        frame.map(_.trim),
        limit.map(_.sql.trim)
      ).flatten.mkString(" ")
  }

  object AggregateOver {

    /** TF-2b (D5, R3; A-2, T0-14) -- THE decision on a metric aggregate's OVER clause: the
      * PARTITION BY it keeps, or R3's refusal.
      *
      * An aggregate window takes PARTITION BY only: its value is the whole partition's, the value
      * DuckDB answers under its default frame only when every row of the partition is a peer. So an
      * ORDER BY is admitted -- and dropped, the aggregate keeping `hasOver` -- only where it
      * changes nothing (A-2):
      *   - a key constant in its partition (it reads only plain PARTITION BY columns, or equals a
      *     PARTITION BY expression, and no row-variant value -- `SingleSearch.readsOnly`) makes
      *     every row a peer (R3e, R3q);
      *   - what is left is inert when it is empty, or led by the aggregate's own column DESC for
      *     MAX, ASC for MIN, not NULLS FIRST: the extreme sorts first, so every frame holds it
      *     (R3c, R3d, R3o, R3p, R3r). Any other ORDER BY, a frame, or a LIMIT is refused (`err`): a
      *     running total, a frame or a row limit the engine does not compute would be answered as
      *     the whole partition's value. Before TF-2b they were parsed and silently dropped (X1 ran
      *     as `SUM(n)`).
      *
      * @param fn
      *   the aggregate (`COUNT`, `MAX`, ...)
      * @param argument
      *   its argument as written (`x` of `MAX(x)`)
      * @param over
      *   the OVER clause written, if any
      */
    def resolve(
      fn: AggregateFunction,
      argument: Identifier,
      over: Option[AggregateOver]
    ): Either[String, Seq[Identifier]] =
      over match {
        case None                                              => Right(Seq.empty)
        case Some(o) if o.limit.isDefined || o.frame.isDefined => Left(refusal(fn, argument, o))
        case Some(o) =>
          o.orderBy match {
            case None => Right(o.partitionBy)
            case Some(orderBy) =>
              val plainPartitionColumns =
                o.partitionBy.filter(_.functions.isEmpty).map(_.name).toSet
              val partitionExpressions = o.partitionBy.map(_.identifierName).toSet
              val rest = orderBy.sorts.filterNot { sort =>
                partitionExpressions.contains(sort.field.identifierName) ||
                SingleSearch.readsOnly(sort.field, plainPartitionColumns.contains)
              }
              if (inert(fn, argument, rest)) Right(o.partitionBy)
              else Left(refusal(fn, argument, o))
          }
      }

    private[this] def inert(fn: AggregateFunction, argument: Identifier, rest: Seq[FieldSort]) =
      rest.headOption match {
        case None => true
        case Some(lead) =>
          val ownColumn =
            lead.field.functions.isEmpty && argument.functions.isEmpty &&
            argument.name.nonEmpty && lead.field.name == argument.name
          ownColumn && !lead.nullOrdering.contains(NullsFirst) && (fn match {
            case MAX => lead.direction == Desc
            case MIN => lead.direction == Asc
            case _   => false
          })
      }

    /** R3's message (D5): new text, no work-item id. */
    def refusal(fn: AggregateFunction, argument: Identifier, over: AggregateOver): String =
      s"$fn($argument) $OVER (${over.text}) is not supported: an aggregate window takes " +
      "PARTITION BY only and its value is the whole partition's (no running total is computed). " +
      "Remove ORDER BY / LIMIT from the OVER clause; FIRST_VALUE, LAST_VALUE and ARRAY_AGG " +
      "accept them."

    /** R3's message for a percentile (A-4): its OVER's ORDER BY names its value column, so only a
      * LIMIT (or a frame) is refused.
      */
    def percentileRefusal(fn: AggregateFunction, p: Double, over: AggregateOver): String =
      s"$fn($p) $OVER (${over.text}) is not supported: a percentile window takes PARTITION BY " +
      "and the ORDER BY of its value column only, and its value is the whole partition's. Remove " +
      (if (over.frame.isDefined) "the frame and any LIMIT" else "LIMIT") +
      " from the OVER clause."
  }

  trait AggregateParser { self: Parser with OrderByParser with LimitParser =>

    lazy val count: PackratParser[AggregateFunction] = COUNT.regex ^^ (_ => COUNT)

    lazy val min: PackratParser[AggregateFunction] = MIN.regex ^^ (_ => MIN)

    lazy val max: PackratParser[AggregateFunction] = MAX.regex ^^ (_ => MAX)

    lazy val avg: PackratParser[AggregateFunction] = AVG.regex ^^ (_ => AVG)

    lazy val sum: PackratParser[AggregateFunction] = SUM.regex ^^ (_ => SUM)

    lazy val stddev: PackratParser[AggregateFunction] = STDDEV.regex ^^ (_ => STDDEV)

    lazy val stddev_pop: PackratParser[AggregateFunction] = STDDEV_POP.regex ^^ (_ => STDDEV_POP)

    lazy val stddev_samp: PackratParser[AggregateFunction] = STDDEV_SAMP.regex ^^ (_ => STDDEV_SAMP)

    lazy val variance: PackratParser[AggregateFunction] = VARIANCE.regex ^^ (_ => VARIANCE)

    lazy val var_pop: PackratParser[AggregateFunction] = VAR_POP.regex ^^ (_ => VAR_POP)

    lazy val var_samp: PackratParser[AggregateFunction] = VAR_SAMP.regex ^^ (_ => VAR_SAMP)

    // Longest-prefix alternation: STDDEV_POP / STDDEV_SAMP / VAR_POP / VAR_SAMP must be tried
    // before the bare STDDEV / VARIANCE so the suffixed forms are not shadowed.
    lazy val aggregate_function: PackratParser[AggregateFunction] =
      count | min | max | avg | sum |
      stddev_pop | stddev_samp | stddev |
      var_pop | var_samp | variance

    lazy val aggWithFunction: PackratParser[Identifier] =
      identifierWithArithmeticExpression |
      identifierWithTransformation |
      identifierWithIntervalFunction |
      identifierWithFunction |
      identifier

    lazy val identifierWithAggregation: PackratParser[Identifier] =
      aggregate_function ~ start ~ aggWithFunction ~ end ^^ { case a ~ _ ~ i ~ _ =>
        i.withFunctions(a +: i.functions)
      }

    lazy val partition_by: PackratParser[Seq[Identifier]] =
      PARTITION_BY.regex ~> rep1sep(identifierWithTransformation | identifier, separator)

    private[this] def over: Parser[(Seq[Identifier], Option[OrderBy], Option[Limit])] =
      OVER.regex ~> start ~ partition_by.? ~ orderBy.? ~ limit.? <~ end ^^ { case _ ~ pb ~ ob ~ l =>
        (pb.getOrElse(Seq.empty), ob, l)
      }

    private[this] def window_function(
      windowId: PackratParser[Identifier] = identifier
    ): PackratParser[(Identifier, Seq[Identifier], Option[OrderBy], Option[Limit])] =
      start ~ windowId ~ end ~ over.? ^^ { case _ ~ id ~ _ ~ o =>
        o match {
          case Some((pb, ob, l)) => (id, pb, ob, l)
          case None              => (id, Seq.empty, None, None)
        }
      }

    lazy val first_value: PackratParser[WindowFunction] =
      FIRST_VALUE.regex ~ window_function() ^^ { case _ ~ top =>
        FirstValue(
          top._1,
          top._2,
          top._3.orElse(Option(OrderBy(Seq(FieldSort(top._1, order = None)))))
        )
      }

    lazy val last_value: PackratParser[WindowFunction] =
      LAST_VALUE.regex ~ window_function() ^^ { case _ ~ top =>
        LastValue(
          top._1,
          top._2,
          top._3.orElse(Option(OrderBy(Seq(FieldSort(top._1, order = None)))))
        )
      }

    lazy val array_agg: PackratParser[WindowFunction] =
      ARRAY_AGG.regex ~ window_function() ^^ { case _ ~ top =>
        ArrayAgg(
          top._1,
          top._2,
          top._3.orElse(Option(OrderBy(Seq(FieldSort(top._1, order = None))))),
          limit = top._4
        )
      }

    /** TF-2b (D5) -- the OVER clause of the seven metric aggregates: `OVER ()`, PARTITION BY, and
      * -- so that [[AggregateOver.resolve]] can refuse them by name rather than drop them (X1) or
      * fail the parse (PO8) -- an ORDER BY, a frame and a LIMIT. Nullary, so a `lazy val`: one memo
      * per parser instance (memory `project_packrat_memoisation_lazy_val`).
      */
    lazy val aggregate_over: PackratParser[AggregateOver] =
      OVER.regex ~> start ~ partition_by.? ~ orderBy.? ~ window_frame.? ~ limit.? <~ end ^^ {
        case _ ~ pb ~ ob ~ fr ~ l => AggregateOver(pb.getOrElse(Seq.empty), ob, fr, l)
      }

    /** A window frame (`ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`, `RANGE ...`), read up to
      * the closing parenthesis: only ever refused (R3), so its text is all it needs.
      */
    private[this] lazy val window_frame: PackratParser[String] =
      """(?i)\b(rows|range|groups)\b[^()]*""".r ^^ (_.trim)

    /** `(<argument>) [OVER (...)]` of a metric aggregate. */
    private[this] def metric_window(
      windowId: PackratParser[Identifier]
    ): PackratParser[(Identifier, Option[AggregateOver])] =
      start ~ windowId ~ end ~ aggregate_over.? ^^ { case _ ~ id ~ _ ~ o => (id, o) }

    /** The aggregate `build` makes from the partition [[AggregateOver.resolve]] keeps and whether
      * an OVER clause was written (`hasOver`, D1), or R3's refusal (`err`: it stops the
      * alternation, memory `project_parser_rejection_semantics`).
      */
    private[this] def resolvedOver(
      fn: AggregateFunction,
      argument: Identifier,
      over: Option[AggregateOver]
    )(build: (Seq[Identifier], Boolean) => WindowFunction): Parser[WindowFunction] =
      AggregateOver.resolve(fn, argument, over) match {
        case Right(partitionBy) => success(build(partitionBy, over.isDefined))
        case Left(refusal)      => err(refusal)
      }

    /** The operand is normalised by [[CountAgg.rowCountingOperand]]: `COUNT(<non-null literal>)` is
      * `COUNT(*)` (ANSI), so it is rewritten here -- before the operand becomes BOTH the
      * `CountAgg`'s identifier and, via `identifierWithWindowFunction`, the outer identifier -- and
      * from then on it is indistinguishable from a `COUNT(*)` the user typed.
      */
    lazy val count_agg: PackratParser[WindowFunction] =
      count ~ metric_window(aggWithFunction) >> { case fn ~ ((argument, over)) =>
        resolvedOver(fn, argument, over)((pb, ho) =>
          CountAgg(CountAgg.rowCountingOperand(argument), pb, hasOver = ho)
        )
      }

    lazy val min_agg: PackratParser[WindowFunction] =
      min ~ metric_window(aggWithFunction) >> { case fn ~ ((argument, over)) =>
        resolvedOver(fn, argument, over)((pb, ho) => MinAgg(argument, pb, hasOver = ho))
      }

    lazy val max_agg: PackratParser[WindowFunction] =
      max ~ metric_window(aggWithFunction) >> { case fn ~ ((argument, over)) =>
        resolvedOver(fn, argument, over)((pb, ho) => MaxAgg(argument, pb, hasOver = ho))
      }

    lazy val avg_agg: PackratParser[WindowFunction] =
      avg ~ metric_window(aggWithFunction) >> { case fn ~ ((argument, over)) =>
        resolvedOver(fn, argument, over)((pb, ho) => AvgAgg(argument, pb, hasOver = ho))
      }

    lazy val sum_agg: PackratParser[WindowFunction] =
      sum ~ metric_window(aggWithFunction) >> { case fn ~ ((argument, over)) =>
        resolvedOver(fn, argument, over)((pb, ho) => SumAgg(argument, pb, hasOver = ho))
      }

    lazy val stddev_agg: PackratParser[WindowFunction] =
      (stddev_pop | stddev_samp | stddev) ~ metric_window(aggWithFunction) >> {
        case fn ~ ((argument, over)) =>
          val kind = fn match {
            case STDDEV_POP  => ExtendedStatsKind.StddevPop
            case STDDEV_SAMP => ExtendedStatsKind.StddevSamp
            case _           => ExtendedStatsKind.Stddev
          }
          resolvedOver(fn, argument, over)((pb, ho) =>
            ExtendedStatsAgg(argument, kind, pb, hasOver = ho)
          )
      }

    lazy val variance_agg: PackratParser[WindowFunction] =
      (var_pop | var_samp | variance) ~ metric_window(aggWithFunction) >> {
        case fn ~ ((argument, over)) =>
          val kind = fn match {
            case VAR_POP  => ExtendedStatsKind.VarPop
            case VAR_SAMP => ExtendedStatsKind.VarSamp
            case _        => ExtendedStatsKind.Variance
          }
          resolvedOver(fn, argument, over)((pb, ho) =>
            ExtendedStatsAgg(argument, kind, pb, hasOver = ho)
          )
      }

    lazy val percentile_cont: PackratParser[AggregateFunction] =
      PERCENTILE_CONT.regex ^^ (_ => PERCENTILE_CONT)

    lazy val percentile_disc: PackratParser[AggregateFunction] =
      PERCENTILE_DISC.regex ^^ (_ => PERCENTILE_DISC)

    // Numeric percentile literal in [0,1] — accepts decimals (0.99) and whole 0/1.
    private[this] lazy val percentile_literal: PackratParser[Double] =
      (double ^^ (_.value)) | (long ^^ (_.value.toDouble))

    // (col, p) shorthand  OR  (p)
    private[this] lazy val percentile_args: PackratParser[(Option[Identifier], Double)] =
      (start ~> aggWithFunction ~ (separator ~> percentile_literal) <~ end ^^ { case id ~ p =>
        (Some(id), p)
      }) |
      (start ~> percentile_literal <~ end ^^ (p => (None, p)))

    // WITHIN GROUP ( ORDER BY <col> ) -> value column(s). A percentile takes a
    // SINGLE value column; a multi-column ORDER BY is rejected in `percentile_agg`
    // (the full sort list is surfaced here so the guard can count columns).
    private[this] lazy val percentile_within_group: PackratParser[Seq[Identifier]] =
      """(?i)\bwithin\b""".r ~> """(?i)\bgroup\b""".r ~> start ~> orderBy <~ end ^^ (_.sorts.map(
        _.field
      ))

    // value column(s) from OVER's ORDER BY, if present
    private[this] def percentileOverValueCols(ov: Option[AggregateOver]): Seq[Identifier] =
      ov.flatMap(_.orderBy).map(_.sorts.map(_.field)).getOrElse(Seq.empty)

    /** PERCENTILE_CONT / PERCENTILE_DISC — five forms, all normalizing to
      * `PercentileAgg(valueColumn, cont, p, partitionBy)`. The value column comes from exactly one
      * of: the `(col, p)` shorthand, `WITHIN GROUP (ORDER BY col)`, or `OVER (... ORDER BY col)`.
      * The `^?` guard rejects (parse failure) when there is no value column, more than one source,
      * or `p` outside `[0,1]`.
      *
      * TF-2b -- the OVER clause is the metric aggregates' ([[aggregate_over]]): its ORDER BY names
      * the value column (A-4), a LIMIT or a frame is refused by name (R3, dropped silently before),
      * and `hasOver` is set when an OVER is written, except `OVER (ORDER BY col)` alone, which is
      * the WITHIN GROUP spelling (D7, dql_statements.md: the four spellings are equivalent).
      */
    lazy val percentile_agg: PackratParser[WindowFunction] =
      (((percentile_cont | percentile_disc) ~ percentile_args ~
      percentile_within_group.? ~ aggregate_over.?) ^? ({
        case fn ~ ((shorthandCol, p)) ~ wg ~ ov if {
              // exactly one value-column SOURCE, and that source names exactly ONE
              // column (rejects no source, conflicting sources, and a multi-column
              // WITHIN GROUP / OVER ORDER BY value list).
              val sources =
                Seq(shorthandCol.toSeq, wg.getOrElse(Seq.empty), percentileOverValueCols(ov))
                  .filter(_.nonEmpty)
              sources.size == 1 && sources.head.size == 1 && p >= 0.0 && p <= 1.0
            } =>
          val valueCol =
            Seq(shorthandCol.toSeq, wg.getOrElse(Seq.empty), percentileOverValueCols(ov))
              .filter(_.nonEmpty)
              .head
              .head
          (fn, valueCol, p, ov)
      }, { _ =>
        "PERCENTILE_CONT/DISC requires a literal percentile in [0,1] and exactly one value " +
        "column (a single column via (column, p), WITHIN GROUP (ORDER BY col), or " +
        "OVER (... ORDER BY col))"
      })) >> { case (fn, valueCol, p, ov) =>
        ov match {
          case Some(o) if o.limit.isDefined || o.frame.isDefined =>
            err(AggregateOver.percentileRefusal(fn, p, o))
          case _ =>
            success(
              PercentileAgg(
                valueCol,
                cont = fn == PERCENTILE_CONT,
                p,
                ov.map(_.partitionBy).getOrElse(Seq.empty),
                hasOver = ov.exists(o => o.partitionBy.nonEmpty || o.orderBy.isEmpty)
              ): WindowFunction
            )
        }
      }

    /** OVER clause variant used by ranking windows: ORDER BY is REQUIRED (ANSI). Falling through to
      * the optional-orderBy parser would let `ROW_NUMBER() OVER (PARTITION BY d)` parse and then
      * break at execution; rejecting at parse time is preferable.
      */
    private[this] def ranking_over: Parser[(Seq[Identifier], OrderBy, Option[Limit])] =
      OVER.regex ~> start ~ partition_by.? ~ orderBy ~ limit.? <~ end ^^ { case _ ~ pb ~ ob ~ l =>
        (pb.getOrElse(Seq.empty), ob, l)
      }

    lazy val row_number: PackratParser[WindowFunction] =
      ROW_NUMBER.regex ~ start ~ end ~ ranking_over ^^ { case _ ~ _ ~ _ ~ ((pb, ob, l)) =>
        RowNumber(partitionBy = pb, orderBy = Some(ob), limit = l)
      }

    lazy val rank: PackratParser[WindowFunction] =
      RANK.regex ~ start ~ end ~ ranking_over ^^ { case _ ~ _ ~ _ ~ ((pb, ob, l)) =>
        Ranking(partitionBy = pb, orderBy = Some(ob), limit = l)
      }

    lazy val dense_rank: PackratParser[WindowFunction] =
      DENSE_RANK.regex ~ start ~ end ~ ranking_over ^^ { case _ ~ _ ~ _ ~ ((pb, ob, l)) =>
        DenseRank(partitionBy = pb, orderBy = Some(ob), limit = l)
      }

    lazy val identifierWithWindowFunction: PackratParser[Identifier] =
      (first_value | last_value | array_agg | count_agg | min_agg | max_agg | avg_agg | sum_agg |
      stddev_agg | variance_agg | percentile_agg |
      row_number | rank | dense_rank) ^^ { th =>
        th.identifier.withFunctions(th +: th.identifier.functions)
      }

  }

}
