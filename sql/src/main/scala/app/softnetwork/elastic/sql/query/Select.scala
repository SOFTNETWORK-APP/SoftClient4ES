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

import app.softnetwork.elastic.sql.function.aggregate.{
  AVG,
  AggregateFunction,
  AvgAgg,
  BucketScriptAggregation,
  COUNT,
  MAX,
  MIN,
  MaxAgg,
  MinAgg,
  WindowFunction
}
import app.softnetwork.elastic.sql.function.{Function, FunctionChain, FunctionUtils}
import app.softnetwork.elastic.sql.{
  asString,
  Alias,
  AliasUtils,
  DateMathScript,
  Expr,
  Identifier,
  PainlessContext,
  PainlessScript,
  TokenRegex,
  Updateable
}

import scala.collection.immutable.ListMap

case object Select extends Expr("SELECT") with TokenRegex

case class Field(
  identifier: Identifier,
  fieldAlias: Option[Alias] = None
) extends Updateable
    with FunctionChain
    with PainlessScript
    with DateMathScript {

  /** The name this SELECT item appears under in a result row -- its alias when it has one, else its
    * source field.
    *
    * 🔴 Introduced because places that MUST agree about it did not: `SearchApi`'s requested-output
    * names (which drive `rowNormalizer`, and therefore which columns exist and in what order),
    * `SingleSearch.rowInvariantProjection` (which supplies the VALUE of a constant column), the
    * non-aggregated-field validator, the ranking-window alias maps and `scriptName` (the bridge's
    * `script_fields` key). Keying the projection off `identifierName` instead put `SELECT category,
    * 2 FROM t GROUP BY category` under `2` while the row wanted `__c2`, so the requested column
    * came back NULL and a bogus `2` column was invented beside it.
    *
    * ⚠️ NOT yet the only definition in the codebase: the same expression is still written out in
    * `schema/package.scala`, `IndicesApi`, `HandshakeEvaluator` and extensions' `RequiredField` --
    * a follow-up, not a claim. `FromlessSelect.columnNames` is deliberately different and must stay
    * so. Route any NEW consumer through this rather than re-deriving it: every key-desync defect in
    * issue #253's story was one expression with two spellings.
    */
  lazy val outputName: String = fieldAlias.map(_.alias).getOrElse(sourceField)

  def tableAlias: Option[String] = identifier.tableAlias
  def table: Option[String] = identifier.table
  def isScriptField: Boolean = identifier.painlessScriptRequired
  override def sql: String = s"$identifier${asString(fieldAlias)}"

  override lazy val dependencies: Seq[Identifier] = identifier.dependencies

  lazy val sourceField: String = {
    if (identifier.nested) {
      tableAlias
        .orElse(fieldAlias.map(_.alias))
        .map(a => s"$a.")
        .getOrElse("") + identifier.name
        .replace("(", "")
        .replace(")", "")
        .split("\\.")
        .tail
        .mkString(".")
    } else if (identifier.name.nonEmpty) {
      identifier.name
        .replace("(", "")
        .replace(")", "")
    } else {
      AliasUtils.normalize(identifier.identifierName)
    }
  }

  override def functions: List[Function] = identifier.functions

  def update(request: SingleSearch): Field = {
    identifier.windows match {
      case Some(th) =>
        val windowFunction = th.update(request)
        val windowed = windowFunction.identifier
        // A field's chain is `<applied after the window> :: window :: <applied before it>`, and
        // both ends were being lost. The trailing end went first: this dropped the HEAD of the
        // WINDOW's identifier — a leftover from when the trimmed list was the field's own, whose
        // head IS the window function. Once the source became the window's identifier the head
        // stopped being the window and became the innermost transform, so
        // `MAX(YEAR(DATE_TRUNC(x, MINUTE)))` silently lost `YEAR` and emitted a painless script
        // without `.get(ChronoField.YEAR)`. The leading end was lost too, because rebuilding from
        // the window's identifier alone cannot express anything wrapping the window: a postfix
        // cast parses to `CastOperator :: MaxAgg :: …`, and `MAX(salary)::STRING` came back
        // un-cast, the round trip quietly shorter than the statement.
        val outer = identifier.updateFunctions(request).takeWhile {
          case _: WindowFunction => false
          case _                 => true
        }
        this.copy(identifier =
          windowed.withFunctions(functions = outer ++ (windowFunction +: windowed.functions))
        )
      case None => this.copy(identifier = identifier.update(request))
    }
  }

  def painless(context: Option[PainlessContext]): String = identifier.painless(context)

  def script: Option[String] = identifier.script

  // The bridge's `script_fields` key -- the OTHER half of the coupling `outputName` exists to
  // single-source. It kept a byte-identical second definition of the same expression 61 lines away;
  // they agreed only by coincidence.
  lazy val scriptName: String = outputName

  override def validate(): Either[String, Unit] = identifier.validate()

  def nestedElement: Option[NestedElement] =
    identifier.nestedElement
      .orElse(
        identifier.functionNestedElement
      )
      .orElse(this.functionNestedElement)

  lazy val nested: Boolean = nestedElement.isDefined

  lazy val path: String = identifier.path

  def isBucketScript: Boolean = !isAggregation && hasAggregation

  def isObject: Boolean = identifier.isObject
}

case object Except extends Expr("except") with TokenRegex

/** `SELECT TOP n` (T-SQL; Tableau emits it in its SQL-92 dialect, e.g. `SELECT TOP 1 *`).
  *
  * It is a SPELLING of the row bound, not a second bound: `SelectParser.select` hands it to
  * `Parser.single`, which stores it in the statement's `limit` and renders `LIMIT n`. So there is
  * exactly ONE owner of the row bound in the AST, and the render re-parses.
  */
case object Top extends Expr("TOP") with TokenRegex

case class Except(fields: Seq[Field]) extends Updateable {
  override def sql: String = s" $Except(${fields.mkString(",")})"
  def update(request: SingleSearch): Except =
    this.copy(fields = fields.map(_.update(request)))
}

case class Select(
  fields: Seq[Field] = Seq(Field(identifier = Identifier("*"))),
  except: Option[Except] = None
) extends Updateable {
  override def sql: String =
    s"$Select ${fields.mkString(", ")}${except.getOrElse("")}"
  lazy val fieldsWithComputedAliases: Seq[Field] = fields.zipWithIndex.map {
    case (f, i) if f.fieldAlias.isEmpty && f.identifier.functions.nonEmpty =>
      f.copy(fieldAlias = Some(Alias(s"__c${i + 1}")))
    case (f, _) => f
  }
  lazy val fieldAliases: ListMap[String, String] = ListMap(
    fieldsWithComputedAliases.flatMap { field =>
      field.fieldAlias.map(a => field.identifier.identifierName -> a.alias)
    }: _*
  )
  lazy val aliasesToMap: ListMap[String, String] = fieldAliases.map(_.swap)
  def update(request: SingleSearch): Select =
    this.copy(fields = fields.map(_.update(request)), except = except.map(_.update(request)))

  override def validate(): Either[String, Unit] =
    if (fields.isEmpty) {
      Left("At least one field is required in SELECT clause")
    } else {
      fields.map(_.validate()).filter(_.isLeft) match {
        case Nil    => Right(())
        case errors => Left(errors.map { case Left(err) => err }.mkString("\n"))
      }
    }
}

case class SQLAggregation(
  aggName: String,
  field: String,
  sourceField: String,
  distinct: Boolean = false,
  auxiliary: Boolean = false,
  aggType: AggregateFunction,
  direction: Option[SortOrder] = None,
  nestedElement: Option[NestedElement] = None,
  bucketPath: String = "",
  /** The aggregate answers a date or a timestamp: a `MIN` / `MAX` of a temporal column. Its value
    * is read from the `value_as_string` Elasticsearch formats it as, never from the epoch
    * milliseconds of `value`.
    */
  temporal: Boolean = false,
  /** The aggregation whose `value_count` this one's NULL is read from ([[readsValueCount]]): the
    * first aggregate of the same expression at the same place, which the MIN, the MAX and the AVG
    * of that expression share ([[SQLAggregation.sharingValueCounts]]). `None` for an aggregate that
    * reads its own, or none.
    */
  valueCountOwner: Option[String] = None
) {
  val nested: Boolean = nestedElement.nonEmpty
  val multivalued: Boolean = aggType.multivalued
  val isGlobalMetric: Boolean =
    distinct && (aggType match {
      case COUNT => true
      case _     => false
    })
  val bucketRoot: String =
    bucketPath.split(">").toSeq match {
      case Nil => ""
      case seq => seq.head
    }

  /** The aggregate is a `MIN` / `MAX` that answers a number, or an `AVG`: where the client reads a
    * metric's `null` as `0.0` (`PainlessTarget.readsNullMetricAsZero`), its value cannot tell a
    * group with no value of the field from a value of 0, and the group's document count cannot
    * either. The count of the values it computes over can: the bridge sends that `value_count`
    * beside it, under [[SQLAggregation.valueCountName]], and the response parser answers NULL when
    * it is 0. A temporal `MIN` / `MAX` tells it by its `value_as_string`, a STDDEV / VARIANCE by
    * its own `count`.
    */
  lazy val readsValueCount: Boolean =
    !temporal && (aggType match {
      case MIN | MAX | AVG | _: MinAgg | _: MaxAgg | _: AvgAgg => true
      case _                                                   => false
    })
}

object SQLAggregation {

  private val ValueCountSuffix = "__value_count"

  /** The name of the `value_count` sent beside the aggregation named `name` (its name in the
    * request and in the response: the last segment of its path) -- see
    * [[SQLAggregation.readsValueCount]]. The one spelling the bridge emits and the response parser
    * reads.
    */
  def valueCountName(name: String): String = name + ValueCountSuffix

  /** Is `name` the name of a `value_count` sent beside an aggregation ([[valueCountName]])? */
  def isValueCountName(name: String): Boolean = name.endsWith(ValueCountSuffix)

  private val HasValueSuffix = "__has_value"

  /** The name of the aggregation sent beside the one named `name` to order its level by: 1 over a
    * group with a value, none over another (`GroupedRowOrder.PlacedKey.valued`).
    */
  def hasValueName(name: String): String = name + HasValueSuffix

  /** Is `name` the name of an aggregation sent beside another one, which no statement asked: a
    * count of its values ([[valueCountName]]), or whether it has one ([[hasValueName]])?
    */
  def isCompanionName(name: String): Boolean =
    isValueCountName(name) || name.endsWith(HasValueSuffix)

  /** The aggregations of `fields` (each with the aggregation built from it), where the aggregates
    * that read a value count ([[SQLAggregation.readsValueCount]]) of ONE expression at ONE place --
    * the same column or script, the same bucket path, outside any nested scope and any window --
    * read the count of the first of them ([[SQLAggregation.valueCountOwner]]), so `MIN(x)`,
    * `MAX(x)` and `AVG(x)` send one `value_count` of `x`, and a scripted one runs its script once
    * for the three counts there were.
    */
  def sharingValueCounts(fields: Seq[(Field, SQLAggregation)]): Seq[SQLAggregation] = {
    def expression(field: Field): String =
      field.identifier.withFunctions(FunctionUtils.transformFunctions(field.identifier)).sql
    // a plain aggregate is a window function with no window (`MinAgg` ...): a window function
    // that partitions or orders is left out
    val eligible = fields.filter { case (_, a) =>
      a.readsValueCount && a.nestedElement.isEmpty && !a.aggType.isWindowing
    }
    val first = eligible.foldLeft(Map.empty[(String, String), String]) { case (acc, (field, a)) =>
      val key = (expression(field), a.bucketPath)
      if (acc.contains(key)) acc else acc + (key -> a.aggName)
    }
    val owners: Map[String, String] = eligible.flatMap { case (field, a) =>
      first.get((expression(field), a.bucketPath)).filter(_ != a.aggName).map(a.aggName -> _)
    }.toMap
    fields.map { case (_, a) =>
      owners.get(a.aggName).fold(a)(owner => a.copy(valueCountOwner = Some(owner)))
    }
  }

  def fromField(field: Field, request: SingleSearch): Option[SQLAggregation] = {
    import field._

    val aggType = aggregateFunction match {
      case Some(agg) => agg
      case None if field.isBucketScript =>
        BucketScriptAggregation(identifier).update(request)
      case _ => return None
    }

    val sourceField = identifier.path

    val direction = request.sorts.get(identifier.identifierName)

    val _field = fieldAlias match {
      case Some(alias) => alias.alias
      case _           => sourceField
    }

    val distinct = identifier.distinct

    val aggName = {
      if (fieldAlias.isDefined)
        _field
      else if (distinct)
        s"${aggType}_distinct_${sourceField.replace(".", "_")}"
      else {
        aggType match {
          case th: WindowFunction =>
            s"${th.window.sql.toLowerCase}_${sourceField.replace(".", "_")}"
          case _ =>
            s"${aggType}_${sourceField.replace(".", "_")}"

        }
      }
    }

    var aggPath = Seq[String]()

    val (aggFuncs, _) = FunctionUtils.aggregateAndTransformFunctions(identifier)

    if (!isBucketScript)
      require(aggFuncs.size == 1, s"Multiple aggregate functions not supported: $aggFuncs")

    val nestedElement = identifier.nestedElement

    val nestedElements: Seq[NestedElement] =
      nestedElement.map(n => NestedElements.buildNestedTrees(Seq(n))).getOrElse(Nil)

    nestedElements match {
      case Nil =>
        aggPath ++= Seq(aggName)
      case nestedElements =>
        def buildNested(n: NestedElement): Unit = {
          aggPath ++= Seq(n.innerHitsName)
          val children = n.children
          if (children.nonEmpty) {
            children.map(buildNested)
          }
        }
        val root = nestedElements.head
        buildNested(root)
        request.having match {
          case Some(_) => aggPath ++= Seq("filtered_agg")
          case _       =>
        }
        aggPath ++= Seq(aggName)
    }

    val bucketPath =
      aggType.bucketPath match {
        case paths if paths.isEmpty => identifier.bucketPath
        case other                  => other
      }

    Some(
      SQLAggregation(
        aggPath.mkString("."),
        _field,
        sourceField,
        distinct = distinct,
        aggType = aggType,
        direction = direction,
        nestedElement = identifier.nestedElement,
        bucketPath = bucketPath,
        temporal = aggType match {
          case MIN | MAX | _: MinAgg | _: MaxAgg =>
            AggregateFunction.outputTypeOf(identifier).exists(_.isTemporal)
          case _ => false
        }
      )
    )
  }
}
