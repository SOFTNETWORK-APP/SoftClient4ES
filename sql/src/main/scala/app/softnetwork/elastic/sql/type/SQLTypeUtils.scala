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

package app.softnetwork.elastic.sql.`type`

import app.softnetwork.elastic.sql.{
  painlessUtcLocalDate,
  painlessUtcLocalTime,
  painlessUtcZonedDateTime,
  ComparisonRule,
  Identifier,
  LiteralParam,
  PainlessContext,
  PainlessScript
}
import app.softnetwork.elastic.sql.`type`.SQLTypes._
import app.softnetwork.elastic.sql.function.{Function, FunctionUtils, TransformFunction}
import app.softnetwork.elastic.sql.function.cond.{
  AnswersArms,
  Case,
  Coalesce,
  NullIf,
  NumericReducer
}
import app.softnetwork.elastic.sql.function.time.{DateDiff, IntervalFunction}

object SQLTypeUtils {

  def painlessType(sqlType: SQLType): String = sqlType match {
    case TinyInt   => "byte"
    case SmallInt  => "short"
    case Int       => "int"
    case BigInt    => "long"
    case Double    => "double"
    case Real      => "float"
    case Numeric   => "java.math.BigDecimal"
    case Varchar   => "String"
    case Boolean   => "boolean"
    case Date      => "LocalDate"
    case Time      => "LocalTime"
    case DateTime  => "LocalDateTime"
    case Timestamp => "ZonedDateTime"
    case Temporal  => "ZonedDateTime"
    case Array(inner) =>
      inner match {
        case TinyInt  => "byte[]"
        case SmallInt => "short[]"
        case Int      => "int[]"
        case BigInt   => "long[]"
        case Double   => "double[]"
        case Real     => "float[]"
        case Boolean  => "boolean[]"
        case _        => s"java.util.List<${painlessType(inner)}>"
      }
    case Struct => "Map<String, Object>"
    case Any    => "Object"
    case Null   => "Object"
    case _      => "Object"
  }

  def elasticType(sqlType: SQLType): String = sqlType match {
    case Null                       => "null"
    case TinyInt | Array(TinyInt)   => "byte"
    case SmallInt | Array(SmallInt) => "short"
    case Int | Array(Int)           => "integer"
    case BigInt | Array(BigInt)     => "long"
    case Double | Array(Double)     => "double"
    case Real | Array(Real)         => "float"
    case Numeric | Array(Numeric)   => "scaled_float"
    // `Char` joins `Varchar`, not `Keyword`: `text` is what the DDL documentation already promises
    // for a character column. Without this arm `Char` fell to `case _ => "object"`, so
    // `CREATE TABLE t (c CHAR)` silently created an OBJECT-typed Elasticsearch field. That was
    // nearly unreachable while bare `CHAR` was the only spelling; story 21.5 accepts `CHAR(n)`,
    // which is the spelling everybody writes, so advertising it without this arm would route new
    // traffic into a persisted wrong mapping.
    case Varchar | Text | Char                      => "text"
    case Array(Varchar) | Array(Text) | Array(Char) => "text"
    case Keyword | Array(Keyword)                   => "keyword"
    case Boolean | Array(Boolean)                   => "boolean"
    case Date                                       => "date"
    case Time                                       => "date"
    case DateTime                                   => "date"
    case Timestamp                                  => "date"
    case Temporal                                   => "date"
    case Array(Date) | Array(Time) | Array(DateTime) | Array(Timestamp) | Array(Temporal) =>
      "date"
    case GeoPoint | Array(GeoPoint) => "geo_point"
    case Array(Struct)              => "nested"
    case Struct                     => "object"
    // Elasticsearch indexes a list of base64 values into a `binary` field as it indexes one
    // (SCHEMA-6 D2): an `ARRAY<VARBINARY>` is a `binary` field, not the `object` it fell to
    case VarBinary | Array(VarBinary) => "binary"
    case _                            => "object"
  }

  /** The type Elasticsearch works with PER ELEMENT for a column declared `t` (SCHEMA-6 D7): X for
    * an `ARRAY<X>` of a scalar X -- a term or range query matches any element, a metric aggregates
    * the elements, a terms aggregation buckets them, Painless reads one (`doc['f'].value`) -- else
    * `t` itself. A list of objects or of lists is no scalar, and keeps its type.
    *
    * Read where a value is used ONE element at a time (comparisons, function arguments, Painless,
    * metric aggregations, GROUP BY keys); never where a column is DECLARED (the schema, DESCRIBE,
    * CTAS, a set-operation position, the top hits FIRST / LAST / ARRAY_AGG return).
    *
    * 🔴 Never while a script that reads the WHOLE value is rendered or validated
    * ([[readsWholeValues]]): an ingest processor reads `ctx.<c>`, the list itself, not one element,
    * so there an `ARRAY<X>` column is its declared type and the script keeps 0.24.0's bytes and
    * verdict. Read as the element there, `CAST(arrk AS INT)` parsed the list as one number and a
    * CASE arm cast it to `long`: the processor failed on `["7"]` and `[5]`, and `ignore_failure`
    * stored NULL.
    */
  def operandType(t: SQLType): SQLType = t match {
    case Array(element) if isScalarElement(element) && !readsWholeValues => element
    case other                                                           => other
  }

  private def isScalarElement(t: SQLType): Boolean = t match {
    case _: SQLArray | Struct => false
    case _                    => true
  }

  /** The Elasticsearch types a field sort may name as its `unmapped_type`: each one sorts without
    * any mapping parameter of its own.
    */
  private[this] val sortableUnmappedTypes: Set[String] =
    Set("keyword", "boolean", "byte", "short", "integer", "long", "float", "double", "date")

  /** The `unmapped_type` a field sort over a column of type `t` carries, so that an index of a
    * pattern or list that does not map the column sorts its documents as having no value instead of
    * failing its shards (`No mapping found for [c] in order to sort on`).
    *
    * Defined only for a SCALAR type whose Elasticsearch type sorts without a parameter. `None` for
    * `Any` (no schema: the request keeps its bytes, and a column nobody maps still fails loudly),
    * for character types (`text` has no doc values), for `Numeric` (`scaled_float` needs its
    * `scaling_factor`), for `Struct`, nested, `GeoPoint`, `VarBinary` and every `Array`.
    */
  def sortUnmappedType(t: SQLType): Option[String] = t match {
    case _: SQLArray => None
    case _ =>
      Some(elasticType(t)).filter(sortableUnmappedTypes.contains)
  }

  /** The type a column's value has AT RUNTIME, as opposed to the type the user DECLARED.
    *
    * 🔴 These are two different facts, and story 21.5 spent a long night proving that one field
    * cannot carry both. `Column.dataType` is the DECLARED type: it is what the user wrote, what
    * `_meta.columns.<c>.data_type` persists, what `SHOW CREATE TABLE` prints and what `Column.diff`
    * compares. The RUNTIME type is what Elasticsearch hands Painless for that column, and it is
    * coarser, because Elasticsearch stores less than SQL can express.
    *
    * The temporal family is the whole of the difference. DATE, TIME, DATETIME, TIMESTAMP and the
    * abstract TEMPORAL all map to the single Elasticsearch type `date` (see `elasticType`), which
    * is a millisecond instant — so `doc['f'].value` yields a `ZonedDateTime` (a
    * `JodaCompatibleZonedDateTime` on ES 6.8) no matter which of them was declared. Claiming a
    * `LocalDate` for a column declared DATE is what produced HIGH-1 (`CAST(<date col> AS
    * TIMESTAMP)` emitting `.atStartOfDay(...)` on a `ZonedDateTime` — measured on ES 8.18 as `all
    * shards failed`) and HIGH-2 (`CAST(<date col> AS DATE)` hitting the identity arm and returning
    * the un-truncated timestamp — a silent wrong answer, and the date-truncation idiom Superset and
    * Tableau emit constantly).
    *
    * Everything else is returned unchanged: a KEYWORD is a `String` at runtime too, an INT is an
    * int. An `ARRAY<X>` of a scalar X is ONE element at runtime (SCHEMA-6 D7): `doc['f'].value`
    * reads one value of the field, an X -- a `ZonedDateTime` for an `ARRAY<DATE>` -- so it is X's
    * runtime type ([[operandType]]); a list of objects keeps its type. An ingest processor reads
    * `ctx.<c>`, the whole list, and keeps the declared `ARRAY<X>` there ([[readsWholeValues]]).
    *
    * `date_nanos` needs no arm: `SQLTypes.apply` maps it to `Timestamp` (SCHEMA-7 D1, ending
    * BIDC-4's exclusion), and `doc['f'].value` over it is a `ZonedDateTime` too, its nanoseconds
    * kept.
    *
    * Applied at exactly ONE site — `GenericIdentifier.baseType` — because every consumer of
    * `baseType` is Painless emission or `coerce`; the DDL, `_meta` and diff paths read
    * `Column.dataType` and are untouched. That separation is the fix: it removes the need for the
    * `date` -> `Timestamp` remap in `SQLTypes.apply(IndexField)`, and with it the spurious
    * `_meta.columns` diff, the `_meta.columns` diff exclusion, the unparseable ES 6.8 ALTER that
    * exclusion exposed, and the materialized-view slowdown it caused.
    */
  def runtimeType(declared: SQLType): SQLType = declared match {
    case SQLTypes.Date | SQLTypes.Time | SQLTypes.DateTime | SQLTypes.Timestamp |
        SQLTypes.Temporal =>
      SQLTypes.Timestamp
    // SCHEMA-6 (D7): `doc['f'].value` over an `ARRAY<X>` field is ONE element, an X
    case array @ Array(_) if operandType(array) ne array => runtimeType(operandType(array))
    case other                                           => other
  }

  def matches(out: SQLType, in: SQLType): Boolean =
    out.typeId == in.typeId ||
    (out.typeId == Temporal.typeId && Set(
      Date.typeId,
      DateTime.typeId,
      Time.typeId,
      Timestamp.typeId
    ).contains(
      in.typeId
    )) ||
    (in.typeId == Temporal.typeId && Set(
      Date.typeId,
      DateTime.typeId,
      Time.typeId,
      Timestamp.typeId
    ).contains(
      out.typeId
    )) ||
    (Set(DateTime.typeId, Timestamp.typeId)
      .contains(out.typeId) && Set(DateTime.typeId, Timestamp.typeId).contains(
      in.typeId
    )) ||
    (out.typeId == Numeric.typeId && Set(
      TinyInt.typeId,
      SmallInt.typeId,
      Int.typeId,
      BigInt.typeId,
      Double.typeId,
      Real.typeId
    )
      .contains(
        in.typeId
      )) ||
    (in.typeId == Numeric.typeId && Set(
      TinyInt.typeId,
      SmallInt.typeId,
      Int.typeId,
      BigInt.typeId,
      Double.typeId,
      Real.typeId
    )
      .contains(
        out.typeId
      )) ||
    (out.isInstanceOf[SQLNumeric] && in.isInstanceOf[SQLNumeric]) ||
    (Set(Varchar.typeId, Text.typeId, Keyword.typeId)
      .contains(out.typeId) && Set(Varchar.typeId, Text.typeId, Keyword.typeId).contains(
      in.typeId
    )) ||
    (out.typeId == Boolean.typeId && in.typeId == Boolean.typeId) ||
    out.typeId == Any.typeId || in.typeId == Any.typeId ||
    out.typeId == Null.typeId || in.typeId == Null.typeId

  /** Are these two types comparable BY A COMPARISON OPERATOR, over and above [[matches]]?
    *
    * 🔴 Issue #384 — the DATE-CARRYING temporals are mutually comparable, DATE included, and
    * `matches` leaves DATE out of its own {DATETIME, TIMESTAMP} set. So `CAST(d AS DATE) > CAST(ts
    * AS TIMESTAMP)` was REJECTED at parse while `CAST(d AS DATE) > ts` was accepted and promoted —
    * the same pair, two answers, decided by whether the right side happened to wear a cast.
    *
    * MEASURED against two engines rather than argued from the standard: DuckDB 0.10.1 and
    * PostgreSQL 17.7 both ACCEPT `DATE > TIMESTAMP` (the DATE is promoted, which is exactly what
    * `coerce`'s `.atStartOfDay(…)` arm does here) and both REJECT `TIME > TIMESTAMP` and `TIME >
    * DATE` (`Cannot compare values of type TIME and type TIMESTAMP` / `operator does not exist:
    * time without time zone > timestamp without time zone`). MySQL 8.4.5 is the outlier — it
    * answers `1` for both TIME pairs by coercion, the silent-coercion mode this engine exists to
    * avoid — so the DuckDB/PostgreSQL line is the one taken, and
    * `Expression.temporalComparisonError` refuses the TIME pair by name.
    *
    * 🔴 DELIBERATELY NOT FOLDED INTO [[matches]], and that is the whole point of it being a
    * separate predicate. `matches` also answers for `BETWEEN`'s from/to pair, `NULLIF` / `CASE`
    * branch reconciliation and arithmetic operands — and NONE of those promote. Widening the shared
    * function was implemented, measured and REVERTED after review executed the result: `CAST(d AS
    * DATE) BETWEEN CAST('2025-01-01' AS DATE) AND CAST('…' AS TIMESTAMP)`, `NULLIF(CAST(d AS DATE),
    * CAST(ts AS TIMESTAMP))` and `CAST(d AS DATE) - CAST(ts AS TIMESTAMP)` each turned a clean
    * parse rejection into `all shards failed` on ES 8.18.3. A comparison is the one caller that
    * RECONCILES its operands (`Expression.comparisonTargetType` / `promotedRight`), so it is the
    * one caller that may accept the pair.
    */
  def comparableTemporals(out: SQLType, in: SQLType): Boolean = {
    val dateCarrying = Set(Date.typeId, DateTime.typeId, Timestamp.typeId)
    dateCarrying.contains(out.typeId) && dateCarrying.contains(in.typeId)
  }

  def leastCommonSuperType(types: List[SQLType]): SQLType = {
    val distinct = types.distinct
    if (distinct.size == 1) return distinct.head

    // 1. String
    // `exists(_.isInstanceOf[SQLVarchar])`, not `contains(Varchar)`: the case-object form missed
    // `Text` and `Keyword`, which is what EVERY Elasticsearch string field maps to — the same
    // case-object-equality hole this file carried in `coerce`'s source arms, 100 lines down. It
    // became REACHABLE when story 21.5 made `CAST(x AS TEXT)` / `AS KEYWORD` legal targets, so
    // `COALESCE(CAST(a AS TEXT), CAST(b AS KEYWORD))` fell through every branch to `SQLTypes.Any`.
    //
    // `Varchar` is returned rather than the encountered subtype on purpose: this is the LEAST
    // COMMON super type of a mixed set, and `SQLVarchar` is exactly what Text and Keyword share.
    if (distinct.exists(_.isInstanceOf[SQLVarchar])) return SQLTypes.Varchar

    // 2. Number
    if (distinct.contains(SQLTypes.Double)) return SQLTypes.Double
    if (distinct.contains(SQLTypes.Real)) return SQLTypes.Real
    if (distinct.contains(SQLTypes.BigInt)) return SQLTypes.BigInt
    if (distinct.contains(SQLTypes.Int)) return SQLTypes.Int
    if (distinct.contains(SQLTypes.SmallInt)) return SQLTypes.SmallInt
    if (distinct.contains(SQLTypes.TinyInt)) return SQLTypes.TinyInt
    if (distinct.contains(SQLTypes.Numeric)) return SQLTypes.Numeric

    // 3. Temporal
    if (distinct.contains(SQLTypes.Timestamp)) return SQLTypes.Timestamp
    if (distinct.contains(SQLTypes.DateTime)) return SQLTypes.DateTime

    // mixed case DATE + TIME → DATETIME
    if (distinct.contains(SQLTypes.Date) && distinct.contains(SQLTypes.Time))
      return SQLTypes.DateTime

    if (distinct.contains(SQLTypes.Date)) return SQLTypes.Date
    if (distinct.contains(SQLTypes.Time)) return SQLTypes.Time
    if (distinct.contains(SQLTypes.Temporal)) return SQLTypes.Timestamp

    // 4. Null or Any
    if (distinct.contains(SQLTypes.Null)) return SQLTypes.Any
    if (distinct.contains(SQLTypes.Any)) return SQLTypes.Any

    // 5. Fallback
    SQLTypes.Any
  }

  /** The type a conditional REPORTS over the types its arms report -- `COALESCE`'s arguments, a
    * `CASE`'s results, `GREATEST` / `LEAST`'s arguments: [[leastCommonSuperType]], with one guard
    * before its temporal step.
    *
    * 🔴 An arm whose type is still UNKNOWN (`Any`: a `date_nanos` column, a column no schema types)
    * beside a DATE arm makes the node a TIMESTAMP, as DuckDB 1.5.5 types a DATE beside a nanosecond
    * timestamp (`TIMESTAMP_NS`, measured): such an arm renders its doc value, a timestamp with a
    * time of day, and the DATE arm is not converted to it either (`armsType` leaves a node with an
    * unknown arm as it renders). `leastCommonSuperType` reads the DATE first and reported DATE over
    * rows that are timestamps, so a reader of the type (arrow, JDBC) dropped their time. A NULL arm
    * is no type, and a DATE beside it stays a DATE.
    *
    * The reported type only: a node with an unknown arm renders as it did, and the other readers of
    * [[leastCommonSuperType]] (a comparison's operands, BETWEEN's bounds, arithmetic) keep theirs.
    *
    * Each arm is read as Painless reads it ([[operandType]], SCHEMA-6 D7): an `ARRAY<X>` column is
    * one X element, so `COALESCE(arr, 0)` over an `ARRAY<INT>` is an INT, never a list.
    */
  def armsReportedType(arms: List[SQLType]): SQLType = {
    val types = arms.map(operandType)
    val distinct = types.distinct
    val unknownBesideDate =
      distinct.contains(SQLTypes.Date) &&
      distinct.exists(t => t.isUnknown && t != SQLTypes.Null) &&
      !distinct.exists(t => t.isInstanceOf[SQLVarchar] || t.isNumber)
    if (unknownBesideDate) SQLTypes.Timestamp else leastCommonSuperType(types)
  }

  /** What the string-literal arms of a conditional are READ as (SCHEMA-5b, D1 / D2): the `target`
    * -- the type the other arms report ([[armsReportedType]] over the arms that are neither a
    * string literal nor NULL) -- each string literal's reading beside it, by its position among the
    * arms, and whether a whole reading falls outside the target's whole range (`widened`: the read
    * literals are then BIGINTs, as `GREATEST(t, '200')` over a TINYINT `t` is 200).
    */
  final case class ArmReadings(
    target: SQLType,
    readings: Map[Int, ComparisonRule.Reading],
    widened: Boolean
  ) {

    /** The type every read literal takes: the target's, DuckDB's label, or BIGINT when widened. */
    def literalType: SQLType = if (widened) SQLTypes.BigInt else target
  }

  /** 🔴 The ONE reading of a conditional's string-literal arms (SCHEMA-5b D1, #292), as DuckDB
    * 1.5.5 types a string literal by the arguments beside it: `GREATEST(n, '1.5')` over an INT `n`
    * is 2, an INTEGER; `COALESCE(d, '2024-01-15')` a DATE. Each string literal is read by the ONE
    * comparison rule (`ComparisonRule.readingOf`) beside the type the other arms report: R-54's
    * DuckDB cast beside a number (`'1.5'` is 2 beside a whole type), a date or a timestamp beside a
    * temporal, a boolean beside a BOOLEAN.
    *
    * Defined only when at least one arm is typed, every typed arm's type is known, and EVERY string
    * arm reads. Otherwise `None`, and the whole node keeps the verdict, the type and the bytes it
    * had: `COALESCE(n, 'abc')` answers its text, `GREATEST(n, 'abc')` stays refused, a literal
    * beside text stays text. All or nothing, so nothing answered becomes refused.
    *
    * Memoised per node and per scope (`AnswersArms.armReadings`).
    */
  def armReadings(arms: List[PainlessScript]): Option[ArmReadings] = {
    val literals = arms.zipWithIndex.filter(a => ComparisonRule.stringLiteral(a._1).isDefined)
    if (literals.isEmpty) None
    else {
      val typed = arms
        .filterNot(a => ComparisonRule.stringLiteral(a).isDefined)
        .map(a => operandType(a.reportedType))
        .filterNot(_ == SQLTypes.Null)
      if (typed.isEmpty || typed.exists(_.isUnknown)) None
      else {
        val target = armsReportedType(typed)
        if (target.isUnknown) None
        else {
          val read = literals.map { case (arm, i) => i -> ComparisonRule.readingOf(arm, target) }
          if (read.exists(_._2.isEmpty)) None
          else {
            val readings = read.collect { case (i, Some(r)) => i -> r }.toMap
            Some(
              ArmReadings(target, readings, readings.values.exists(outsideWholeRange(_, target)))
            )
          }
        }
      }
    }
  }

  /** Is `reading` a whole number the whole type `target` cannot hold (D2)? */
  private def outsideWholeRange(reading: ComparisonRule.Reading, target: SQLType): Boolean =
    reading match {
      case ComparisonRule.NumberReading(painless, false) =>
        val v = scala.util.Try(painless.stripSuffix("L").toLong).toOption
        def outside(min: Long, max: Long): Boolean = v.exists(n => n < min || n > max)
        target match {
          case _: SQLTinyInt  => outside(scala.Byte.MinValue.toLong, scala.Byte.MaxValue.toLong)
          case _: SQLSmallInt => outside(scala.Short.MinValue.toLong, scala.Short.MaxValue.toLong)
          case _: SQLInt      => outside(scala.Int.MinValue.toLong, scala.Int.MaxValue.toLong)
          case _              => false
        }
      case _ => false
    }

  /** The type each arm of a conditional is read as (SCHEMA-5b D2 / D5), the ONE list every reader
    * of an arm's type reads (#292): a read literal is its [[ArmReadings.literalType]]; a BOOLEAN
    * arm beside whole-number arms only -- no fractional, temporal, text or unknown arm, and no
    * aggregate
    * -- is their type, as DuckDB types `COALESCE(b, t)` a TINYINT; in a query, a read-moved arm
    * whose own reading alone makes the arms mix is the VARCHAR 0.24.0 typed it
    * ([[readMovedArmsAsText]], A-97); every other arm is the type it reports.
    */
  def armTypesOf(arms: List[PainlessScript], readings: Option[ArmReadings]): List[SQLType] = {
    val read = arms.zipWithIndex.map { case (a, i) =>
      readings.filter(_.readings.contains(i)).map(_.literalType).getOrElse(a.reportedType)
    }
    readMovedArmsAsText(arms, read).getOrElse {
      val elements = read.map(operandType)
      val others = elements.filterNot(t => t == SQLTypes.Null || t == SQLTypes.Boolean)
      if (
        elements.contains(SQLTypes.Boolean) && others.nonEmpty &&
        others.forall(ComparisonRule.wholeNumberType) && !arms.exists(_.hasAggregation)
      ) {
        val whole = leastCommonSuperType(others)
        read.zip(elements).map { case (t, e) => if (e == SQLTypes.Boolean) whole else t }
      } else read
    }
  }

  /** 🔴 The arm types of a conditional nested beside text, in a QUERY (SCHEMA-5b A-97): where the
    * arms `read` as they are read MIX ([[mixedArmTypes]]) but stop mixing once every READ-MOVED arm
    * ([[readMoved]]) is put back at its 0.24.0 type, VARCHAR, those arms are VARCHAR. The node then
    * keeps 0.24.0's verdict and its VARCHAR type, and converts each such arm to the text of the
    * value it is read as (`convertArm`): `COALESCE(COALESCE(n, '1.5'), k)` answers `'2'` on a NULL
    * `n` (0.24.0: `'1.5'`), where the nested reading refused the statement (`Cannot mix values of
    * type INT and KEYWORD`) that 0.24.0 answered as text, never failing.
    *
    * `None` everywhere else, so the arms keep their types: outside a query ([[readsWholeValues]]: a
    * processor, a computed column's validation), arms that do not mix, arms that still mix at
    * 0.24.0's types (`COALESCE(COALESCE(n, '3'), d)` keeps its refusal and its message), and arms
    * none of which is read-moved. Read only where the arms mix, so a node that does not mix scans
    * nothing.
    */
  private def readMovedArmsAsText(
    arms: List[PainlessScript],
    read: List[SQLType]
  ): Option[List[SQLType]] =
    if (readsWholeValues || mixedArmTypes(arms, read).isEmpty) None
    else {
      val moved = arms.map(readMoved)
      if (!moved.contains(true)) None
      else {
        val text = read.zip(moved).map { case (t, m) => if (m) SQLTypes.Varchar else t }
        if (mixedArmTypes(arms, text).isEmpty) Some(text) else None
      }
    }

  /** Is `arm` READ-MOVED (SCHEMA-5b A-97): a conditional ([[conditionalNode]]) whose quoted
    * arguments are read beside its other arms (`AnswersArms.armReadings`) -- a type 0.24.0 reported
    * as VARCHAR -- or one that answers such an arm: a nested answered arm, or a `NULLIF`'s value
    * (its one answered arm)? Also read by `NullIf.answeredByFirst` (A-98 β).
    */
  private[sql] def readMoved(arm: PainlessScript): Boolean = conditionalNode(arm) match {
    case c: AnswersArms => c.armReadings.isDefined || c.answeredArms.exists(readMoved)
    case _              => false
  }

  /** 🔴 The ONE family rule of a conditional's arms (SCHEMA-5b A-97, D3 (6), #292), DuckDB 1.5.5's
    * refusal of arms with NO common type: the first two of `types` -- the type each of `arms` is
    * read as, position by position (`AnswersArms.armTypes`) -- whose families differ. A date (DATE,
    * TIMESTAMP) or a TIME beside a number, a date beside a TIME, text beside a number or a date, a
    * BOOLEAN beside a date. A BOOLEAN and a number have a common type, INTEGER.
    *
    * Left out, as DuckDB reads them by the other arms: a string literal (read as the type beside
    * it), a NULL, an arm of a type still unknown (no schema, `date_nanos`); and every arm of a node
    * holding an aggregate, whose per-group value Elasticsearch computes. Each arm is read as
    * Painless reads it ([[operandType]]: an `ARRAY<X>` arm is one X element).
    *
    * Read by the refusal (`mixedArmsError`) and by [[armTypesOf]] 's text rule, so the two never
    * disagree on whether arms mix.
    */
  def mixedArmTypes(
    arms: List[PainlessScript],
    types: List[SQLType]
  ): Option[(SQLType, SQLType)] = {
    def family(t: SQLType): Int =
      if (t.isNumber) 0
      else if (t == SQLTypes.Boolean) 1
      else if (
        t == SQLTypes.Date || t == SQLTypes.DateTime || t == SQLTypes.Timestamp ||
        t == SQLTypes.Temporal
      ) 2
      else if (t == SQLTypes.Time) 3
      else if (t.isText) 4
      else -1
    // a BOOLEAN and a number have a common type, INTEGER
    def common(a: Int, b: Int): Boolean = a == b || Set(a, b) == Set(0, 1)
    if (arms.exists(_.hasAggregation)) None
    else {
      val typed = arms
        .zip(types)
        .filterNot(a => ComparisonRule.stringLiteral(a._1).isDefined)
        .map(a => operandType(a._2))
        .filterNot(t => t == SQLTypes.Null || t.isUnknown)
        .filter(family(_) >= 0)
      typed.headOption.flatMap { first =>
        typed.tail.find(t => !common(family(first), family(t))).map(first -> _)
      }
    }
  }

  /** The conditional an operand IS: the operand itself, or the one function of the nameless
    * identifier the parser wraps an operand in (`COALESCE(COALESCE(n, '3'), k)`'s first arm). Read
    * by [[textTypeOutsideQuery]] and [[readMoved]], which see the same nested node.
    */
  def conditionalNode(operand: PainlessScript): PainlessScript = operand match {
    case i: Identifier if i.name.trim.isEmpty =>
      i.functions match {
        case (f: PainlessScript) :: Nil => f
        case _                          => operand
      }
    case other => other
  }

  /** The Painless a READ literal arm renders (SCHEMA-5b D3 (4)): the value it is read as, a literal
    * of the type `as` it takes -- `2` beside an INT, `2L` beside a BIGINT, `((byte) 2)` beside a
    * TINYINT, `2.0` beside a DOUBLE -- never the text, which the arm used to answer (`COALESCE`) or
    * which Painless refused to compare with a number (`GREATEST`). A date or a timestamp is the
    * value it denotes (`ComparisonRule.temporalPainless`) in a query; outside one (an ingest
    * processor, whose `ctx` holds JSON values) it is its ISO text, which an Elasticsearch `date`
    * field and the date parsers of 0.24.0's consumers read (A-92).
    */
  def readPainless(
    reading: ComparisonRule.Reading,
    as: SQLType,
    context: Option[PainlessContext]
  ): String =
    reading match {
      case ComparisonRule.NumberReading(painless, fractional) =>
        val whole =
          if (fractional) None else scala.util.Try(painless.stripSuffix("L").toLong).toOption
        (as, whole) match {
          case (_: SQLTinyInt, Some(v))  => s"((byte) $v)"
          case (_: SQLSmallInt, Some(v)) => s"((short) $v)"
          case (_: SQLInt, Some(v))      => s"$v"
          case (_: SQLBigInt, Some(v))   => s"${v}L"
          case (_: SQLDouble, Some(v))   => s"$v.0"
          case (_: SQLDouble, None)      => painless
          case (_: SQLReal, Some(v))     => s"((float) $v.0)"
          case (_: SQLReal, None)        => s"((float) $painless)"
          case _                         => painless
        }
      // outside a query (a processor: [[rendersOutsideQuery]]; the node keeps its
      // text type there and while its computed column is validated, A-92 / A-96) the ISO text,
      // which the parsers there read
      case t: ComparisonRule.TemporalReading =>
        if (rendersOutsideQuery) "\"" + t.text + "\""
        else ComparisonRule.temporalPainless(t)
      case ComparisonRule.BooleanReading(value) => value.toString
    }

  /** Does the BOOLEAN arm at `index` of `node` take the whole type beside it (SCHEMA-5b D5)? */
  def booleanBesideWhole(node: AnswersArms, index: Int): Boolean =
    node.answeredArms.lift(index).exists(a => operandType(a.reportedType) == SQLTypes.Boolean) &&
    node.armTypes.lift(index).exists(ComparisonRule.wholeNumberType)

  /** A BOOLEAN read in an INGEST processor as Elasticsearch reads a boolean `_source` (SCHEMA-5b D5
    * / R-107): `true` / `"true"` are true, `false` / `"false"` / `""` false. `name` is a bound,
    * non-NULL value.
    */
  def processorBoolean(name: String): String =
    s"($name instanceof Boolean ? (boolean) $name : 'true'.equals($name))"

  /** 🔴 The ONE runtime conversion of an implicit comparison cast (SCHEMA-5b D7), beside [[coerce]]
    * and not inside it: `CAST` keeps its own strict parses (A-83, PD-1). `rendered` is the side of
    * a comparison the table (`ComparisonRule.implicitTarget`) converts, read as `from`, to the type
    * `to` it is compared in:
    *   - a TEXT to a whole number: the whole number it rounds to, half away from zero -- the
    *     Painless twin of `ComparisonRule.roundedWhole` (`' 1 '` is 1, `'1.5'` 2, `'-2.5'` -3,
    *     `'.5'` 1), the BIGINT bounds compared BEFORE any rescale (an unbounded `setScale` spent
    *     8.7 s on `'1e30000000'`);
    *   - a TEXT to a DOUBLE: `Double.parseDouble` of the checked text, +/-Infinity past DOUBLE's
    *     range, DuckDB's value (A-93), where the literal rule (`numberOf`) reads nothing;
    *   - a TEXT to a BOOLEAN: `booleanOf`'s rule, the trimmed text in lower case equal to one of
    *     its words (A-81).
    *
    * A text is checked against `numberOf`'s grammar (`DecimalNumber`, ASCII digits) by a character
    * scan -- Painless regexes are off by default on 6.8 -- and anything else THROWS, as DuckDB
    * fails converting it (`'abc'`, `''`, `'1,5'`, `'NaN'`, `'0x10'`). Each text form is a prologue
    * statement (`PainlessContext.bindLocalWith`), inside the operand's NULL guard: a NULL stays
    * NULL. A text form needs a context; without one (a group filter, which converts nothing) the
    * rendering is [[coerce]] 's.
    *   - a BOOLEAN to a number: [[coerce]] 's BOOLEAN -> NUMERIC arm (1 / 0), its operand read in
    *     an ingest processor as Elasticsearch reads a boolean `_source` ([[processorBoolean]]).
    *
    * Two numbers, and a side already of the target's family, are compared as they stand: Painless
    * compares boxed numerics numerically.
    */
  def implicitCast(
    rendered: String,
    from: SQLType,
    to: SQLType,
    nullable: Boolean,
    context: Option[PainlessContext]
  ): String = {
    val source = operandType(from)
    if (ComparisonRule.textType(source) && (to.isNumber || to == SQLTypes.Boolean))
      context match {
        case Some(ctx) => textCast(rendered, to, ctx)
        case None      => coerce(rendered, source, to, nullable, context)
      }
    else if (source == SQLTypes.Boolean && to.isNumber)
      context match {
        case Some(ctx) =>
          val raw = rendered.trim
          val name =
            if (boundName(raw)) raw else ctx.bindLocal(asOneValue(raw), "lv")
          val operand = if (ctx.isProcessor) processorBoolean(name) else name
          val converted = coerce(operand, SQLTypes.Boolean, to, nullable = false, context)
          if (nullable || ctx.isProcessor) s"($name == null ? null : (def)($converted))"
          else converted
        case None => coerce(rendered, SQLTypes.Boolean, to, nullable, context)
      }
    else rendered
  }

  /** Is `operand` a conditional -- a `CASE`, a `COALESCE`, a `NULLIF`, a `GREATEST` / `LEAST` --
    * bare, or the one function of the nameless identifier the parser wraps an operand in? Read by
    * the string functions' receiver rule (R-109).
    */
  def conditional(operand: PainlessScript): Boolean = operand match {
    case _: AnswersArms | _: NullIf => true
    case i: Identifier if i.name.trim.isEmpty =>
      i.functions match {
        case (_: AnswersArms | _: NullIf) :: Nil => true
        case _                                   => false
      }
    case _ => false
  }

  /** 🔴 The TEXT type a `COALESCE` or a `CASE` holding a literal read as a DATE or a TIMESTAMP
    * (`AnswersArms.readsAsTextOutsideQuery`) is DECLARED with outside a query -- in an ingest
    * processor, where its value is text (`ctx` holds JSON, and the literal renders its ISO text,
    * A-92): the type 0.24.0 reported for it, each such literal keeping the type it reports itself,
    * and a conditional of this kind nested as an arm (or as a `NULLIF`'s value) keeping its own.
    * `None` in a query, and for every other operand.
    *
    * Asked where a script reads whole values ([[readsWholeValues]]), so the validation of a
    * computed column types the node as the processor it installs does (A-96, #292): with the node
    * DATE there, NULLIF's type rule refused `NULLIF(COALESCE(d, '2024-01-15'), k)` -- which 0.24.0
    * accepts, and every ALTER re-judges -- and accepted `NULLIF(COALESCE(d, '2024-01-15'), d2)`
    * over a processor comparing a String with a date. `Coalesce`, `Case` and `NullIf` answer their
    * legacy `baseType` wherever it is defined.
    *
    * The comparison rule reads it (`ComparisonRule.declaredTypeOf`), so a comparison, an IN, a
    * BETWEEN, a `NULLIF` and a `CASE x WHEN` compare that text as 0.24.0 does: reading its literal
    * as a date over the text, `CASE WHEN COALESCE(d, '2024-01-15') = '2024-01-15'` rendered
    * `left1.isEqual(LocalDate.parse(…))` on a String -- CREATE and ALTER were accepted, every
    * document failed, and `ignore_failure` dropped the column silently (SCHEMA-5b R1-1). `GREATEST`
    * / `LEAST` over dates answer an instant in every scope (`overDatesPainless`), not text, and
    * keep their reported type.
    */
  def textTypeOutsideQuery(operand: PainlessScript): Option[SQLType] =
    if (!readsWholeValues) None
    else {
      conditionalNode(operand) match {
        case n: NullIf => textTypeOutsideQuery(n.expr1)
        case c @ (_: Coalesce | _: Case) =>
          val conditional = c.asInstanceOf[AnswersArms]
          val arms = conditional.answeredArms
          val texts = arms.indices.map { i =>
            if (conditional.readsAsTextOutsideQuery(i)) Some(arms(i).reportedType)
            else textTypeOutsideQuery(arms(i))
          }.toList
          if (texts.forall(_.isEmpty)) None
          else
            Some(armsReportedType(texts.zip(conditional.armTypes).map { case (text, t) =>
              text.getOrElse(t)
            }))
        case _ => None
      }
    }

  /** Is `raw` a NAME (a parameter or a local), which a conversion may read twice? */
  private def boundName(raw: String): Boolean =
    raw.nonEmpty && (raw.head.isLetter || raw.head == '_') &&
    raw.forall(c => c.isLetterOrDigit || c == '_')

  /** D7's text forms: a prologue statement that reads `rendered` -- bound once -- as `to`, NULL for
    * a NULL, and throws on a text that spells no value of `to`.
    */
  private def textCast(rendered: String, to: SQLType, ctx: PainlessContext): String = {
    val raw = rendered.trim
    val x = if (boundName(raw)) raw else ctx.bindLocal(asOneValue(raw), "lv")
    ctx.bindLocalWith("nv") { v =>
      val s = s"${v}s"
      val body =
        if (to == SQLTypes.Boolean)
          // `booleanOf`'s exact rule: the trimmed text in lower case, equal to one of its words.
          // Never `equalsIgnoreCase`, which folds U+017F 'ſ' to 's' ('yeſ' read true where the
          // literal rule reads nothing, R0-2); none of the words holds an 'i', so the default
          // locale's lower case reads them as Scala's does
          s"String $s = String.valueOf($x).trim().toLowerCase(); " +
          s"if ($s.equals('t') || $s.equals('true') || $s.equals('y') || " +
          s"$s.equals('yes') || $s.equals('on') || $s.equals('1')) { $v = true; } " +
          s"else if ($s.equals('f') || $s.equals('false') || $s.equals('n') || " +
          s"$s.equals('no') || $s.equals('off') || $s.equals('0')) { $v = false; } " +
          s"else { throw new IllegalArgumentException('Conversion Error: could not convert string [' + String.valueOf($x).trim() + '] to BOOLEAN'); }"
        else {
          val scan = decimalScan(x, v, to)
          if (ComparisonRule.wholeNumberType(to))
            scan +
            s"BigDecimal ${v}x = new BigDecimal($s); " +
            s"if (${v}x.compareTo(new BigDecimal('9223372036854775807.5')) >= 0 || " +
            s"${v}x.compareTo(new BigDecimal('-9223372036854775808.5')) <= 0) { " +
            s"throw new ArithmeticException('Conversion Error: string [' + $s + '] is out of BIGINT range'); } " +
            s"if (${v}x.abs().compareTo(BigDecimal.ONE) < 0) { " +
            s"$v = ${v}x.abs().compareTo(new BigDecimal('0.5')) >= 0 ? (long) ${v}x.signum() : 0L; } " +
            s"else { $v = ${v}x.setScale(0, RoundingMode.HALF_UP).longValueExact(); }"
          else scan + s"$v = Double.parseDouble($s);"
        }
      s"def $v = null; if ($x != null) { $body } "
    }
  }

  /** The character scan of `numberOf`'s grammar (`[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?`, ASCII
    * digits) over the trimmed text of `x`, into `<v>s`: statements that throw unless it holds.
    */
  private def decimalScan(x: String, v: String, to: SQLType): String = {
    val s = s"${v}s"
    val n = s"${v}n"
    val i = s"${v}i"
    def digit = s"($s.charAt($i) >= 48 && $s.charAt($i) <= 57)"
    def sign = s"($s.charAt($i) == 43 || $s.charAt($i) == 45)"
    s"String $s = String.valueOf($x).trim(); int $n = $s.length(); int $i = 0; " +
    s"if ($i < $n && $sign) { $i++; } " +
    s"int ${v}a = $i; while ($i < $n && $digit) { $i++; } int ${v}d = $i - ${v}a; " +
    s"if ($i < $n && $s.charAt($i) == 46) { $i++; int ${v}b = $i; while ($i < $n && $digit) { $i++; } ${v}d += $i - ${v}b; } " +
    s"boolean ${v}ok = ${v}d > 0; " +
    s"if (${v}ok && $i < $n && ($s.charAt($i) == 101 || $s.charAt($i) == 69)) { $i++; " +
    s"if ($i < $n && $sign) { $i++; } int ${v}e = $i; while ($i < $n && $digit) { $i++; } ${v}ok = $i > ${v}e; } " +
    s"if (!${v}ok || $i != $n) { throw new IllegalArgumentException('Conversion Error: could not convert string [' + $s + '] to ${to.typeId}'); } "
  }

  def coerce(in: PainlessScript, to: SQLType, context: Option[PainlessContext]): String =
    coerce(in, renderedSourceType(in, context), to, context)

  /** [[coerce]] converting FROM a type the caller names rather than [[renderedSourceType]].
    *
    * A `CASE` converts its operand and its `WHEN` values from their `baseType` to the type they are
    * compared in, as 0.23.0 did; its results are converted from what they render to the type it
    * reports ([[convertArm]]), and from their `baseType` only where the CASE keeps its old
    * conversion (an ingest processor, arms with no common type).
    *
    * `from` is by-name: it is read after `in` renders, where the form above reads its own.
    *
    * A CONVERSION: to a text type, a temporal operand prints the text of the type it REPORTS
    * ([[coerceOperand]], story TF-1c DS-4). A side of a comparison takes [[coerceCompared]].
    */
  def coerce(
    in: PainlessScript,
    from: => SQLType,
    to: SQLType,
    context: Option[PainlessContext]
  ): String = coerceIn(in, from, to, context, compared = false)

  /** [[coerce]] for a side of a COMPARISON (a simple `CASE`'s operand and `WHEN` values): the
    * TYPING form, `reported = from`, which reads no reported type (story TF-1c, A-6).
    *
    * 🔴 The text rule is a conversion rule. An ingest processor reads a date-literal conditional as
    * text (A-96) beside a raw text, so printing one side of the comparison only turned `CASE
    * COALESCE(ts, '2024-01-15') WHEN '2024-01-15'` from 1 to 0 over a NULL `ts` (MEASURED on
    * Elasticsearch 8.18.3). The comparisons `Where` renders read none either (#292).
    */
  def coerceCompared(
    in: PainlessScript,
    from: => SQLType,
    to: SQLType,
    context: Option[PainlessContext]
  ): String = coerceIn(in, from, to, context, compared = true)

  /** The one body of [[coerce]] and [[coerceCompared]]: they differ at its last line only. */
  private def coerceIn(
    in: PainlessScript,
    from: => SQLType,
    to: SQLType,
    context: Option[PainlessContext],
    compared: Boolean
  ): String = {
    context match {
      case Some(ctx) =>
        in match {
          case identifier: Identifier =>
            identifier.originalType match {
              case SQLTypes.Any if !ctx.isProcessor => // in painless context, Any is ZonedDateTime
                to match {
                  case SQLTypes.Date =>
                    identifier.addPainlessMethod(".toLocalDate()")
                  case SQLTypes.Time =>
                    identifier.addPainlessMethod(".toLocalTime()")
                  case _ => // do nothing
                }
              // Same rule as the two other `processorTemporal` sites (issue #373, item 7): the
              // operand may no longer RENDER the column `originalType` names.
              case SQLTypes.Any
                  if ctx.isProcessor && (identifier.chainType == SQLTypes.Any ||
                  identifier.chainType.isInstanceOf[SQLTemporal]) =>
                processorTemporal(identifier.painless(context), identifier.declaredType) match {
                  case Some(parsed) => return parsed
                  case None         => // do nothing
                }
              case _ => // do nothing
            }
          case _ => // do nothing
        }
      case _ => // do nothing
    }
    val expr = in.painless(context)
    if (compared) coerce(expr, from, to, in.nullable, context)
    else coerceOperand(in, expr, from, to, in.nullable, context)
  }

  /** The type `coerce` converts FROM: what the operand's rendering IS, not what its column was.
    *
    * A schema-resolved identifier reports its COLUMN's runtime type as `baseType` (TIMESTAMP for
    * every `date` field) whatever functions wrap it, so over `CAST(d AS DATE)` the consumer
    * converted TIMESTAMP -> DATE a second time, onto the `LocalDate` the cast had already produced
    * (`param2.toInstant()` on a `LocalDate`: the shard fails). `DATE_FORMAT(CAST(d AS DATE), …)`
    * and `LAST_DAY(CAST(d AS DATE))` failed at a concrete index, and at a pattern or a list once
    * those resolve a mapping too.
    *
    * The answer is [[Identifier.renderedType]] only where the chain holds a temporal PRODUCER (the
    * #384 scan, [[Identifier.temporalProducerType]]) and renders a temporal value; everything else
    * keeps `baseType`, byte for byte. An INGEST script keeps it too: there the operand is the raw
    * `ctx.<field>`, whose conversion follows the declared type (see `isProcessorContext` below).
    */
  def renderedSourceType(in: PainlessScript, context: Option[PainlessContext]): SQLType =
    in match {
      case identifier: Identifier
          if identifier.functions.nonEmpty && !identifier.isAggregation &&
            !context.exists(_.isProcessor) && identifier.temporalProducerType.isDefined &&
            identifier.renderedType.isInstanceOf[SQLTemporal] =>
        identifier.renderedType
      case _ => in.baseType
    }

  /** Is `context` a QUERY script, the one context the arm conversion ([[convertArm]]) applies in? A
    * view's source query is one (story TF-3): it filters the source index's documents as the
    * statement's query does.
    *
    * 🔴 An INGEST processor's source is persisted (SCRIPT AS columns, CTAS pipelines, materialized
    * view computed fields) and diffed by `ALTER`, so its bytes do not move: rendering it
    * differently re-creates a processor nobody changed. Its operand is the raw `ctx.<field>`, which
    * a processor reads by its runtime class already: it renders no `doc[...]` value's class, so it
    * is not converted. A per-group calculation has no context, and is not converted either.
    */
  def convertsArms(context: Option[PainlessContext]): Boolean =
    context.exists(c => !c.isProcessor)

  /** Is a script OTHER than a query rendering on this thread -- an ingest processor
    * ([[convertsArms]])? Set for the duration of that rendering by [[renderingIn]].
    *
    * 🔴 A type is a context-free answer, and a conditional's type is what its arms are converted
    * to, which only a query does. So a `CASE` of two DATE arms answers DATE in a query and renders
    * the arms' doc values (TIMESTAMP) in an ingest processor, whose bytes do not move (the
    * ALTER-churn rule). Every consumer reads the type (`DATE_TRUNC` decides on it whether to
    * truncate the time, a `CAST` what to convert from): answering DATE there moved 500 processor
    * renders of the 13,000-statement corpus, and some of them to a wrong answer --
    * `CAST(COALESCE(CAST(d AS DATE), …) AS BIGINT)` lost its epoch milliseconds. While such a
    * script renders, a conditional and `LAST_DAY` answer the type they rendered before, and every
    * consumer of the rendering reads it.
    */
  private[this] val outsideQuery = new scala.util.DynamicVariable[Boolean](false)

  def rendersOutsideQuery: Boolean = outsideQuery.value

  /** Renders `body` in the scope of `context`: a processor script sets [[rendersOutsideQuery]] for
    * its whole rendering. The entry points of a rendering call it (`Identifier.painless`,
    * `FunctionN.painless`, `Case.painless`, `ScriptProcessor.fromScript`).
    */
  def renderingIn[T](context: Option[PainlessContext])(body: => T): T =
    if (!outsideQuery.value && context.exists(_.isProcessor))
      outsideQuery.withValue(true)(body)
    else body

  /** A value a node computes ONCE PER SCOPE, in one of three slots picked by ONE partition of the
    * scopes:
    *   - a script rendered outside a query ([[rendersOutsideQuery]], an ingest processor), whether
    *     or not a computed column is being validated;
    *   - else the validation of a computed column ([[validatingComputedColumns]]), which reads
    *     whole values ([[readsWholeValues]]: D7's element view is off there);
    *   - else a query.
    *
    * 🔴 Every per-node memo that reads a DECLARED type keeps its answer here (#292). A type may
    * depend on the scope (`DATE_TRUNC` over a date reports TIMESTAMP in a query only, a conditional
    * answers its legacy type outside one, and a conditional over an `ARRAY<X>` arm reports VARCHAR
    * under a computed column's validation and INT in a query), and a memo with one slot let the
    * first scope to ask decide for the others on a shared node: a query rendered first moved the
    * ingest processor's bytes (`DATE_TRUNC(CAST(ts AS DATE), DAY) - d` in fractional days), a
    * processor rendered first moved the query's type (BIGINT where a fresh query reports DOUBLE), a
    * validation first made a query render `Long.parseLong("yes")` (SCHEMA-5b). With one slot per
    * scope each scope reads what it reads on a fresh node, whatever order they run in, and each
    * computes it once: computed live under the validation instead, nested conditionals made a
    * `CREATE TABLE` exponential (SCHEMA-5b, A-95).
    *
    * No lock, as the memos it replaces: the value is pure and immutable, so a race can only compute
    * it twice. `null` is "not computed yet", so `T` is never null itself (an `Option`, a type, a
    * tuple).
    */
  final class PerScope[T <: AnyRef] {
    private[this] var inQuery: T = _
    private[this] var validation: T = _
    private[this] var outside: T = _

    def apply(compute: => T): T =
      if (outsideQuery.value) {
        var value = outside
        if (value eq null) {
          value = compute
          outside = value
        }
        value
      } else if (computedColumnValidation.value) {
        var value = validation
        if (value eq null) {
          value = compute
          validation = value
        }
        value
      } else {
        var value = inQuery
        if (value eq null) {
          value = compute
          inQuery = value
        }
        value
      }
  }

  /** Is the validation of a computed column (`SCRIPT AS`) running on this thread? Set by
    * [[validatingComputedColumns]].
    */
  private[this] val computedColumnValidation = new scala.util.DynamicVariable[Boolean](false)

  /** Does the script being rendered or validated on this thread read a document's WHOLE value
    * (`ctx.<c>`), and not one element of it (`doc['f'].value`)? An ingest processor while it
    * renders ([[rendersOutsideQuery]]), and a computed column while it is validated
    * ([[validatingComputedColumns]]): its verdict is about the processor it installs.
    *
    * 🔴 SCHEMA-6 (lead R-66): ONE scope for D7's element view ([[operandType]]), which is off in
    * it. Every reader of the element view goes through `operandType`, so the processor's bytes and
    * the validation's verdict are 0.24.0's for an `ARRAY<X>` column, and A-30's refusal of a
    * NUMERIC or TEMPORAL input over it (`acceptableOperand`, the declared type) stays. The text
    * type of a conditional holding a literal read as a date ([[textTypeOutsideQuery]], A-96) and
    * the implicit-cast table's text rows (`ComparisonRule.implicitTarget`, A-82) read it too.
    */
  def readsWholeValues: Boolean = outsideQuery.value || computedColumnValidation.value

  /** Runs `body`, the validation of computed columns, in the scope of [[readsWholeValues]]. The
    * readers of that scope ([[operandType]]'s element view, a date-reading conditional's text type,
    * the table's text rows) answer there as in the processor the column installs; the rest of the
    * validation reads the types it read before (a conditional answers its query type,
    * [[rendersOutsideQuery]] stays false).
    */
  def validatingComputedColumns[T](body: => T): T =
    if (computedColumnValidation.value) body
    else computedColumnValidation.withValue(true)(body)

  /** The type an INGEST PROCESSOR writes for `expr`: its `out`, read in the scope that script
    * renders in ([[renderingIn]]), the type it rendered before a conditional answered its reported
    * type in a query.
    *
    * 🔴 Every reader of a type that serves a processor reads it HERE (#292): read after the render
    * had closed, the type was the QUERY's, while the processor wrote the legacy bytes --
    * `COALESCE(CAST(n AS DOUBLE), 2)` declared DOUBLE over a script writing a BIGINT, and the
    * description of an UPDATE's pipeline (`c NUMERIC SCRIPT AS (LEAST(NULL, n))`) moved to `c ANY
    * SCRIPT AS …`. `ScriptProcessor.fromScript` and a materialized view's scripted fields read it.
    */
  def processorType(expr: PainlessScript): SQLType =
    if (outsideQuery.value) expr.out else outsideQuery.withValue(true)(expr.out)

  /** 🔴 Story TF-1c (D-TF-37): the type of the value an ingest script WRITES, as written -- its
    * outer expression's type, so `CAST(ts AS VARCHAR)` writes a VARCHAR. The one reading of the
    * assignment cast's condition ([[assignmentCast]]), and of nothing else (#292): its producers
    * (`IngestScript.render`, an UPDATE's `textSetColumns`) read it here.
    *
    * Not [[processorType]] alone: a schema-resolved identifier's `out` is its COLUMN's runtime type
    * whatever functions wrap it (#367), so `CAST(ts AS VARCHAR)` over a TIMESTAMP column answered
    * TIMESTAMP there, and the text it writes (`2025-01-06 10:30:00`) went uncast into the `date`
    * mapping, which refuses it. A non-aggregate identifier with functions answers its chain's type
    * ([[Identifier.renderedType]]), read in the processor scope as [[processorType]] reads its own
    * -- the reading [[renderedSourceType]] and `Identifier.reportedType`'s #382 fallback already
    * make; anything else answers [[processorType]].
    *
    * [[processorType]] keeps its answer for its other readers (the type a processor declares for
    * its column, A-3's whole-value test, a materialized view's field type): recorded on #367.
    */
  private[sql] def writtenType(script: PainlessScript): SQLType =
    script match {
      case identifier: Identifier if identifier.functions.nonEmpty && !identifier.isAggregation =>
        if (outsideQuery.value) identifier.renderedType
        else outsideQuery.withValue(true)(identifier.renderedType)
      case _ => processorType(script)
    }

  /** The type the ARMS of a conditional answer once each is converted to it ([[convertArm]]): the
    * node's reported type `reported`, DuckDB's common type of what the arms report -- DATE + DATE =
    * DATE, DATE + TIMESTAMP = TIMESTAMP, INT + DOUBLE = DOUBLE -- when the arms have one.
    *
    * `None` when they have none, and the node renders as it always did: numbers beside dates, text
    * beside numbers, a TIME beside a date (DuckDB refuses all three: `Cannot mix values of type
    * …`), an arm that is an aggregate (its value is the metric Elasticsearch computed, per group),
    * or an arm whose type is still unknown (no schema attached, a `date_nanos`, `ip` or unmapped
    * column): its common type with the others is unknown too -- DuckDB types a DATE beside a
    * nanosecond timestamp a TIMESTAMP, which converting it to the DATE beside it would truncate. A
    * NULL arm has no type and is left out.
    */
  def armsType(node: AnswersArms, reported: SQLType): Option[SQLType] = {
    val arms = node.answeredArms
    // an `ARRAY<X>` arm renders one X element (SCHEMA-6 D7, [[operandType]]); a read literal and a
    // BOOLEAN beside whole numbers are the type they are read as (SCHEMA-5b, `armTypes`)
    val known = node.armTypes.map(operandType).filterNot(_ == SQLTypes.Null)
    def all(family: SQLType => Boolean): Boolean = known.forall(family)
    def dateCarrying(t: SQLType): Boolean =
      t == SQLTypes.Date || t == SQLTypes.DateTime || t == SQLTypes.Timestamp ||
      t == SQLTypes.Temporal
    if (
      known.isEmpty || known.exists(_.isUnknown) || reported.isUnknown ||
      arms.exists(_.hasAggregation)
    ) None
    else if (
      all(_.isNumber) || all(dateCarrying) || all(_ == SQLTypes.Time) || all(_.isText) ||
      all(_.isBoolean)
    ) Some(reported)
    else None
  }

  /** The type a conditional answers in EVERY row, once each arm it answers is converted to it
    * ([[convertArm]]): [[armsType]] over those arms, when none of them is still of an unknown type
    * -- such an arm is left as it renders, and the node renders no single class. A NULL arm renders
    * NULL. `None` for a function that is no conditional.
    *
    * 🔴 The ONE arm decision a consumer of a conditional reads (#292): the arms are the
    * conditional's own (`AnswersArms.answeredArms`), the decision [[armsType]], which the
    * conditional converts its arms by.
    */
  def armsAnswer(f: Function): Option[SQLType] = f match {
    case c: AnswersArms =>
      val arms = c.answeredArms
      armsType(c, f.reportedType).filterNot(_ =>
        arms.exists(a => a.reportedType != SQLTypes.Null && armTypeUnknown(a))
      )
    case _ => None
  }

  /** What a chain of functions (outermost first) RENDERS, read from the chain itself -- never from
    * an `out` (a cast over it sets it to its target) nor a `baseType` (a schema-resolved operand's
    * is its column's type whatever function it wears):
    *   - a conditional renders the type it answers in every row ([[armsAnswer]]), and nothing
    *     single otherwise (`Any`);
    *   - a function that only adjusts a date (`DATE_ADD`, `DATE_TRUNC`, an interval) renders its
    *     receiver's class (#368): the function under it decides;
    *   - any other function renders its own type: a cast its target, `CURRENT_DATE` and `LAST_DAY`
    *     a DATE, `DATETIME_ADD` a date-time, `DATE_FORMAT` a string;
    *   - a bare column renders its doc value (`Any` here).
    *
    * 🔴 The one derivation (#292) of the consumers that must know whether their operand is a
    * `LocalDate`: a cast to BIGINT / TIME, a time-of-day part (`HOUR`, `OFFSET_SECONDS`, …) and a
    * sub-day interval ([[operandRendersDate]]).
    */
  def chainRendered(functions: List[Function]): SQLType = functions match {
    case (c: AnswersArms) :: _ => armsAnswer(c).map(_ => c.baseType).getOrElse(SQLTypes.Any)
    case f :: receiver if movesItsReceiver(f) => chainRendered(receiver)
    case f :: _                               => f.baseType
    case Nil                                  => SQLTypes.Any
  }

  /** Does `f` only adjust the date it is applied to (`DATE_ADD`, `DATE_TRUNC`, an interval), whose
    * class it renders (#368)?
    */
  private def movesItsReceiver(f: Function): Boolean = f match {
    case _: AnswersArms => false
    case t: TransformFunction[_, _] =>
      !t.producesOutputJavaType &&
        (t.baseType == SQLTypes.Date || t.baseType == SQLTypes.Temporal)
    case _ => false
  }

  /** The functions under `f` in its chain, outermost first: its operand's chain. */
  private def operandChain(f: Function): List[Function] = f.expr match {
    case _: Identifier => Nil
    case g: Function   => g :: operandChain(g)
    case _             => Nil
  }

  /** Does the OPERAND of `f` render a DATE, a `java.time.LocalDate` ([[chainRendered]])? */
  def operandRendersDate(f: Function): Boolean =
    chainRendered(operandChain(f)) == SQLTypes.Date

  /** The type the OPERAND of `f` has in the script of `context`: in a query the class its chain
    * renders, where that says one ([[chainRendered]]); else the type it declares. `DATE_ADD`
    * declares a DATE and answers the date-time it moves: what reads the declaration calls a method
    * of a `LocalDate` on it, or keeps its time of day. Over a column it moves the value of the
    * column, a date-time whatever the column is, but where a comparison with a DATE has narrowed
    * the parameter of the column to a `LocalDate` (`rendersLocalDate`).
    */
  def operandTypeIn(f: Function, context: Option[PainlessContext]): SQLType = {
    val chain = operandChain(f)
    val rendered = if (convertsArms(context)) chainRendered(chain) else SQLTypes.Any
    def movedColumn: Option[SQLType] =
      if (!convertsArms(context) || !chain.forall(movesItsReceiver)) None
      else
        chain.lastOption.map(_.expr).collect {
          case column: Identifier
              if column.name.trim.nonEmpty &&
                Set[SQLType](SQLTypes.Date, SQLTypes.DateTime, SQLTypes.Timestamp)
                  .contains(column.baseType) =>
            val narrowed =
              context.flatMap(c => c.get(column).flatMap(c.find)).exists(_.rendersLocalDate)
            if (narrowed) SQLTypes.Date else SQLTypes.Timestamp
        }
    if (rendered == SQLTypes.Any || rendered == SQLTypes.Temporal)
      movedColumn.getOrElse(f.expr.baseType)
    else rendered
  }

  /** What an ARM renders -- a `THEN` / `ELSE` result of a `CASE`, an argument of `COALESCE`, the
    * value `NULLIF` answers, the date `GREATEST` / `LEAST` choose, the receiver of `LAST_DAY` --
    * once it has rendered as `rendered`.
    *
    *   - A parameter whose methods have already narrowed it to a `LocalDate` / `LocalTime` (a
    *     comparison against a DATE literal narrows it) renders that: converting it again from its
    *     column's type would call `toInstant()` on a `LocalDate`.
    *   - An expression renders what its chain renders ([[Identifier.renderedType]]): a cast its
    *     target, `CAST(d AS DATE)` a `LocalDate` over a TIMESTAMP-typed column, `CAST(n AS DOUBLE)`
    *     a double over an INT one, a nested conditional the type it answers. [[renderedSourceType]]
    *     answers the column's type there for everything but a temporal producer, which is right for
    *     the consumers that read it and wrong for an arm, whose class is the question.
    *   - A bare column renders its doc value: its column's runtime type (TIMESTAMP for every
    *     `date`), or `Any` when no schema says ([[armTypeUnknown]]).
    *   - A nameless chain whose outermost functions only adjust their receiver (`DATE_TRUNC(CASE …
    *     END, MONTH)`) declares the un-narrowed TEMPORAL (#368): it renders what the first function
    *     under them that does not preserve its receiver renders -- a producer its output type, a
    *     conditional the type it answers.
    *
    * An aggregate keeps its `baseType`: per group it is the metric Elasticsearch computed.
    */
  def armSourceType(
    arm: PainlessScript,
    rendered: String,
    context: Option[PainlessContext]
  ): SQLType = {
    val param = context.flatMap(_.find(rendered.trim))
    if (param.exists(_.rendersLocalDate)) SQLTypes.Date
    else if (param.exists(_.rendersLocalTime)) SQLTypes.Time
    else
      arm match {
        case i: Identifier if i.functions.nonEmpty && !i.isAggregation =>
          val chain = i.renderedType
          if (chain != SQLTypes.Temporal) chain
          else
            FunctionUtils
              .transformFunctions(i)
              .collectFirst {
                case f: TransformFunction[_, _]
                    if f.producesOutputJavaType && f.outputType.isInstanceOf[SQLTemporal] =>
                  f.outputType
                case c @ (_: Case | _: Coalesce | _: NullIf | _: NumericReducer) => c.baseType
              }
              .getOrElse(chain)
        case other => other.baseType
      }
  }

  /** The ONE conversion of an arm to the type its node REPORTS (#292): FROM what the arm renders
    * ([[armSourceType]]), TO `to`, exactly once. `CASE`, `COALESCE`, `NULLIF`, `GREATEST` / `LEAST`
    * over dates and `LAST_DAY`'s receiver all convert through it, in a QUERY script
    * ([[convertsArms]]).
    *
    * 🔴 FROM what the arm RENDERS, never from its column's type: a schema-resolved identifier's
    * `baseType` is its column's runtime type whatever function it wears, so `CAST(d AS DATE)` was
    * converted from TIMESTAMP (nothing to do, it stayed a `LocalDate`) beside a bare `d` (a
    * `ZonedDateTime`, converted from TIMESTAMP to TIMESTAMP: nothing either), and a column typed
    * DATE answered two classes.
    *
    * 🔴 The string overload of [[coerce]], NOT the one over a [[PainlessScript]]: that one appends
    * `.toLocalDate()` to any named column's parameter OBJECT on its way to a DATE (the no-schema
    * rule, "an untyped column is a `ZonedDateTime`") before the conversion from a TIMESTAMP appends
    * `.toInstant()…toLocalDate()` onto that `LocalDate` -- two conversions, and the shard fails. It
    * also drops the UTC normalisation Elasticsearch 6.8's `JodaCompatibleZonedDateTime` needs,
    * which the TIMESTAMP -> DATE arm keeps (`painlessUtcLocalDate`). An arm whose type is still
    * unknown is left as it renders ([[armTypeUnknown]]).
    */
  def convertArm(arm: PainlessScript, to: SQLType, context: Option[PainlessContext]): String = {
    val rendered = arm.painless(context)
    convertRendered(
      rendered,
      armSourceType(arm, rendered, context),
      to,
      mayRenderNull(arm, context),
      context
    )
  }

  /** Can what `operand` renders be NULL where a conversion is applied to it?
    *
    * Its own nullability, or -- in a query ([[convertsArms]]) -- its function's: the nameless
    * identifier the parser wraps a `CASE`, a `COALESCE`, a `NULLIF`, a `GREATEST` or a `LEAST` in
    * answers `nullable = false` whatever its arguments hold. Read off that identifier alone, a
    * conversion was appended to the conditional's own NULL guard rather than placed inside one, and
    * ran on its NULL: `GREATEST(d, d2) > d` rendered `(lv3 == null ? null :
    * …toLocalDate()).atStartOfDay(…)` and every document missing both dates failed the statement
    * (MEASURED on Elasticsearch 8.18.3 and 9.0.3). Told the truth, [[coerce]] binds the operand
    * once and converts it inside its guard.
    *
    * The ONE answer every converting consumer reads -- a comparison's operand, an arm, a NULLIF's
    * answer, a reducer's argument, `LAST_DAY`'s receiver. An ingest processor keeps its bytes.
    */
  def mayRenderNull(operand: PainlessScript, context: Option[PainlessContext]): Boolean =
    operand.nullable || (convertsArms(context) && (operand match {
      case identifier: Identifier => identifier.functions.headOption.exists(_.nullable)
      case _                      => false
    }))

  /** Is what `arm` renders still unknown (`Any`: no schema attached, a `date_nanos` or unmapped
    * column)? Such an arm is NOT converted ([[convertArm]] leaves it as it renders): converting it
    * would guess its class, and the guess the no-schema path makes (`.toLocalDate()` on an untyped
    * column) drops the UTC normalisation a date doc value needs and a `date_nanos` value's time. A
    * node converts it as it did before.
    */
  def armTypeUnknown(arm: PainlessScript): Boolean = armSourceType(arm, "", None).isUnknown

  /** [[convertArm]] of an arm the caller has rendered already (a function's argument, `rendered`);
    * `nullable` is whether that rendering can be NULL where it is converted.
    */
  def convertArm(
    arm: PainlessScript,
    rendered: String,
    to: SQLType,
    nullable: Boolean,
    context: Option[PainlessContext]
  ): String =
    convertRendered(rendered, armSourceType(arm, rendered, context), to, nullable, context)

  /** [[convertArm]] for a rendering whose type the caller knows: the instant `GREATEST` / `LEAST`
    * over dates renders, a UTC `ZonedDateTime` whatever its arguments were. A rendering of unknown
    * type is left as it is, and so is a text one meant as another text type.
    *
    * 🔴 A COMPOUND rendering is converted as ONE operand: a conversion is appended to it
    * (`….toInstant()…`), and appended to an unparenthesised conditional (`p3 ? p2 : p4`) it
    * converted the last branch only. A rendering the conversion leaves alone keeps its bytes.
    */
  def convertRendered(
    rendered: String,
    from: SQLType,
    to: SQLType,
    nullable: Boolean,
    context: Option[PainlessContext]
  ): String =
    // a string is a `String` whatever its text type: `String.valueOf` would only cost a call
    if (from.isUnknown || (from.isText && to.isText)) rendered
    else {
      val operand = asOneValue(rendered)
      val converted = coerce(operand, from, to, nullable, context)
      if (converted == operand) rendered else converted
    }

  /** `rendered` as ONE value a method can be appended to: itself when it is a name, a literal, one
    * parenthesised group (`NumericReducer.oneValue`) or a chain of calls on one (`p.toInstant()…`:
    * an operator stands between spaces outside any parenthesis, a call does not), parenthesised
    * otherwise.
    */
  def asOneValue(rendered: String): String = {
    val r = rendered.trim
    if (NumericReducer.oneValue(r) || !hasTopLevelSpace(r)) r else s"($r)"
  }

  /** Does `r` hold a space outside every parenthesis, bracket and string literal? */
  private def hasTopLevelSpace(r: String): Boolean = {
    var depth = 0
    var quote: Char = 0
    var i = 0
    var found = false
    while (!found && i < r.length) {
      val c = r.charAt(i)
      if (quote != 0) {
        if (c == '\\') i += 1
        else if (c == quote) quote = 0
      } else
        c match {
          case '"' | '\'' => quote = c
          case '(' | '['  => depth += 1
          case ')' | ']'  => depth -= 1
          case ' '        => found = depth == 0
          case _          =>
        }
      i += 1
    }
    found
  }

  /** 🔴 An explicit conversion (`CAST`, `CONVERT`, `TRY_CAST`) of a TEMPORAL operand -- a function
    * that only adjusts its receiver (`DATE_TRUNC`, `DATE_ADD`) over a CASE or a COALESCE whose arms
    * are a DATE and a date-time -- to a DATE or a BIGINT, decided per row from the runtime class,
    * as the conversion to a TIME is ([[coerce]]'s TEMPORAL arm): to a DATE, the value's date part,
    * as DuckDB's `CAST(<timestamp> AS DATE)` (a `LocalDate` is itself, a `LocalDateTime` its date,
    * a zoned doc value its UTC date); to a BIGINT, the epoch milliseconds of the instant, a DATE's
    * of its UTC midnight (the rule `Conversion` follows for a DATE operand). Before, no conversion
    * matched and the cast answered the value itself under its label.
    *
    * Only an explicit conversion asks, not every [[coerce]]: a DATE-input function over a TEMPORAL
    * chain (`DATE_FORMAT(DATE_TRUNC(…), '%H')`) or an arm of a conditional keeps what it rendered.
    * In a query only ([[convertsArms]]), the operand bound once, and NULL answers NULL; `None` for
    * any other conversion, the operand then left unrendered (`expr` is read only when it applies).
    */
  def temporalByRuntimeClass(
    expr: => String,
    to: SQLType,
    context: Option[PainlessContext]
  ): Option[String] =
    to match {
      case SQLTypes.Date | SQLTypes.BigInt if convertsArms(context) =>
        Some(byRuntimeClass(expr, to, context))
      case _ => None
    }

  /** The conversions [[byRuntimeClass]] spells: those of a temporal that SQL has. */
  private[sql] def convertsByRuntimeClass(to: SQLType): Boolean =
    isTextTemporal(to) || to == SQLTypes.BigInt

  /** The temporal `expr` converted to the DATE, TIME, DATETIME, TIMESTAMP or BIGINT `to` from the
    * class its value HAS, in UTC: a `LocalDate` is the midnight it starts, a `LocalDateTime` is
    * read as it is, any other temporal by its instant. The operand is bound once, and NULL stays
    * NULL. A value that holds no date (a `LocalTime`) throws, as no conversion makes one of it.
    */
  private[sql] def byRuntimeClass(
    expr: String,
    to: SQLType,
    context: Option[PainlessContext]
  ): String = {
    val one = asOneValue(expr)
    val x = context.flatMap(_.addParam(LiteralParam(one))).getOrElse(one)
    val utc = "ZoneId.of('Z')"
    def choice(date: String, dateTime: String, instant: String): String =
      s"$x instanceof LocalDate ? $date : $x instanceof LocalDateTime ? $dateTime : $instant"
    val converted = to match {
      case SQLTypes.Date => choice(x, s"$x.toLocalDate()", s"$x$painlessUtcLocalDate")
      case SQLTypes.Time =>
        choice(
          s"$x.atStartOfDay($utc).toLocalTime()",
          s"$x.toLocalTime()",
          s"$x$painlessUtcLocalTime"
        )
      case SQLTypes.BigInt =>
        val millis = ".toInstant().toEpochMilli()"
        s"(def) (${choice(s"$x.atStartOfDay($utc)$millis", s"$x.atZone($utc)$millis", s"$x$millis")})"
      // a DATETIME made of a text is a `LocalDateTime`, and stays one
      case SQLTypes.DateTime => choice(s"$x.atStartOfDay($utc)", x, x)
      case _ =>
        choice(s"$x.atStartOfDay($utc)", s"$x.atZone($utc)", s"$x$painlessUtcZonedDateTime")
    }
    s"($x == null ? null : $converted)"
  }

  /** [[coerce]] with `reported = from`: the text of a temporal is read by the type the operand is
    * converted from. A caller that holds the operand passes the type it REPORTS instead
    * ([[coerceOperand]]).
    */
  def coerce(
    expr: String,
    from: SQLType,
    to: SQLType,
    nullable: Boolean,
    context: Option[PainlessContext]
  ): String = coerce(expr, from, from, to, nullable, context)

  /** `expr`, rendered from `from`, converted to `to`; `reported` is the type the operand REPORTS,
    * which a conversion to text prints by ([[temporalText]], story TF-1c DS-3).
    *
    * 🔴 The text rule is asked FIRST, before the conversions below: an ingest processor reads a
    * conditional over a date as text (`from` VARCHAR, A-96), and the identity arm would return its
    * raw `ctx` value -- `2025-01-31T22:30:00+02:00` where SQL prints `2025-01-31`.
    */
  def coerce(
    expr: String,
    from: SQLType,
    reported: SQLType,
    to: SQLType,
    nullable: Boolean,
    context: Option[PainlessContext]
  ): String = {
    val text =
      if (from == SQLTypes.Null || !to.isInstanceOf[SQLLiteral]) None
      else temporalText(expr, from, reported, context)
    text.getOrElse(conversion(expr, from, to, nullable, context))
  }

  private def conversion(
    expr: String,
    from: SQLType,
    to: SQLType,
    nullable: Boolean,
    context: Option[PainlessContext]
  ): String = {
    // A NULL converted to any type is NULL (SQL's `CAST(NULL AS <type>)`). The NULL literal is not
    // `nullable` (literals never are), so without this it reached the VARCHAR arm below unguarded
    // and `CAST(NULL AS VARCHAR)` answered `String.valueOf(null)`: the TEXT "null", measured on
    // Elasticsearch 8.18.3 in a projection, beside other columns and alone.
    if (from == SQLTypes.Null) return "null"

    // a text read as a DATE, a TIME or a date-time is bound as a parameter of the script: parsed once
    // per document however often it is read, its NULL test inside it (a parameter is evaluated where
    // it is declared, before any test of its name)
    if (readsTextAsTemporal(from, to)) {
      val read = textToTemporal(expr, to, nullable, context)
      return context.flatMap(_.addParam(LiteralParam(read))).getOrElse(read)
    }

    /** 🔴 The UTC normalisation belongs to a QUERY script and only to one.
      *
      * In a query, the operand of a temporal conversion is what Elasticsearch hands Painless for a
      * `date` field — a `ZonedDateTime` on ES 7+, a `JodaCompatibleZonedDateTime` on 6.8 — so it
      * must be normalised through `painlessUtcZonedDateTime` (see there for the measurement).
      *
      * In a PROCESSOR (ingest pipeline) script it is `ctx.<field>`: the raw JSON scalar of the
      * document being indexed, before Elasticsearch has parsed it into anything. `toInstant()` is
      * not defined on it, and emitting the chain there both breaks the script and — because the
      * rendered processor no longer matches the stored one — makes `ALTER` re-create a processor
      * nobody changed (recorded as `local-21.8-alter-churns-unchanged-pipeline-processor.md`).
      *
      * 🔴 The rule, at the precision it actually holds — it is about RUNTIME TYPE, not context.
      *
      * The mapped type describes what `doc['f'].value` hands a QUERY script. In an INGEST script
      * the operand is `ctx.<field>`: the raw JSON value of the document being indexed, so its
      * runtime type is the JSON type, not what Elasticsearch would have parsed it into.
      *
      *   - a `keyword` is a `String` in BOTH — so `CAST(code AS BIGINT)` emits `Long.parseLong` in
      *     either context and is deliberately NOT guarded here;
      *   - a `date` is a temporal object in a query and a raw string/number in `ctx` — so an arm
      *     keyed on a TIMESTAMP SOURCE must not fire in ingest context.
      *
      * So the guard is not "ingest ignores the mapped type". It is narrower: an arm whose SOURCE
      * type has a different JSON representation — the temporal ones — must not fire in ingest
      * context. Every other arm is untouched.
      *
      * This is the SAME discriminator `function/package.scala` already guards its own date-method
      * injection with (`case SQLTypes.Any if !ctx.isProcessor`), and it is reused rather than
      * re-derived: one key, one derivation.
      *
      * 🔴 The guard makes the arms NOT MATCH in a processor context, so the conversion falls to the
      * identity arm at the bottom of the match. That is deliberate and it is the whole point: it
      * restores the emission BYTE-FOR-BYTE to what it was before #306 made this column resolve to
      * `Timestamp`. Verified at `d1eef583`, where `profile.join_date` read back as `Date`, so
      * `(Date, Date)` matched no temporal arm and returned `expr` untouched. Emitting
      * `.toLocalDate()` here instead would ALSO differ from what is stored, and the ALTER churn
      * would survive — the ingest script is unchanged, so its render must be unchanged too.
      *
      * The rule, stated once: **#306's mapped type governs QUERY scripts; an ingest script keeps
      * the DECLARED-type behaviour**, because `ctx.<field>` is the raw document value, whose shape
      * follows what the user declared rather than what the mapping hands a query.
      */
    val isProcessorContext: Boolean = context.exists(_.isProcessor)

    val ret = {
      (from, to) match {
        // ---- DATE & TIME ----
        case (SQLTypes.Date, SQLTypes.DateTime | SQLTypes.Timestamp) =>
          s"$expr.atStartOfDay(ZoneId.of('Z'))"
        // 🔴 TIMESTAMP and DATETIME are split, and the split is the rule rather than an exception.
        // A TIMESTAMP-typed operand is what an Elasticsearch `date` field resolves to (#306), so it
        // is whatever ES hands Painless — a `ZonedDateTime` on 7/8/9, a
        // `JodaCompatibleZonedDateTime` on 6.8 — and every conversion over it normalises through
        // `painlessUtcZonedDateTime` first. BOTH conversions, not just the one that happened to
        // fail: `toLocalDate()` exists on the 6.8 class and `toLocalTime()` does not, and a rule
        // that follows that accident is a rule with an "except" in it.
        //
        // A DATETIME-typed operand must NOT be normalised: `coerce`'s `(varchar, DateTime)` arm
        // emits `LocalDateTime.parse(...)`, and `LocalDateTime` has no zero-argument `toInstant()`,
        // so the chain would be a compile error inside Elasticsearch. `toLocalDate()` /
        // `toLocalTime()` work directly on it.
        case (SQLTypes.Timestamp, SQLTypes.Date) if !isProcessorContext =>
          s"$expr$painlessUtcLocalDate"
        case (SQLTypes.Timestamp, SQLTypes.Time) if !isProcessorContext =>
          s"$expr$painlessUtcLocalTime"
        case (SQLTypes.DateTime, SQLTypes.Date) =>
          s"$expr.toLocalDate()"
        case (SQLTypes.DateTime, SQLTypes.Time) =>
          s"$expr.toLocalTime()"
        // 🔴 A TEMPORAL operand -- a function that only adjusts its receiver (`DATE_TRUNC`,
        // `DATE_ADD`) over a CASE or a COALESCE whose arms are a DATE and a date-time -- renders
        // whichever class its row's arm has, so the conversion to a TIME is decided per row, from
        // the runtime class, as `LAST_DAY` decides its receiver's date (`LastDayOfMonth.dateOf`): a
        // `LocalDate` is its UTC midnight, a `LocalDateTime` its time, any other temporal (a zoned
        // doc value) its UTC time of day. Before, no arm matched and the cast answered the value
        // itself under TIME (`2024-03-01T00:00Z`). In a query only: an ingest processor keeps its
        // bytes. The operand is bound once, and NULL answers NULL.
        case (SQLTypes.Temporal, SQLTypes.Time) if convertsArms(context) =>
          return byRuntimeClass(expr, SQLTypes.Time, context)

        // ---- NUMERIQUES ----
        case (SQLTypes.Int, SQLTypes.BigInt) =>
          s"((long) $expr)"
        case (SQLTypes.Int, SQLTypes.Double) =>
          s"((double) $expr)"
        case (SQLTypes.BigInt, SQLTypes.Double) =>
          s"((double) $expr)"

        // ---- NUMERIC NARROWING ----
        // There were WIDENING arms only, so every narrowing pair fell to the identity fallback at
        // the bottom of this match: `CAST(1.9 AS INT)` emitted `1.9` and `CAST(<double col> AS
        // BIGINT)` emitted the raw doc value. A cast that silently does nothing.
        //
        // Rank-guarded rather than thirteen enumerated pairs, and deliberately so: the thing an
        // enumeration would spell out a SECOND time is "the Painless primitive of a numeric
        // SQLType", which `painlessType` already IS. One key, one derivation — the defect that
        // recurred four times in story 21.3. `numericRank` already encodes exactly this lattice
        // (TinyInt 1 ... Double 6, Java's widening order), so a new numeric type joins both halves
        // at once instead of silently missing the narrowing half.
        //
        // Semantics: EXACTLY Java/Painless cast semantics (the lead-approved rule), which are TWO
        // different behaviours and must not be glossed as one:
        //   - float/double -> integral TRUNCATES TOWARD ZERO: `(int) 1.9` is `1`, `(int) -1.9` is
        //     `-1`;
        //   - integral -> narrower integral DISCARDS THE HIGH-ORDER BITS, i.e. it WRAPS:
        //     `(byte) 300` is `44`, `(short) 70000` is `4464`. It does NOT clamp and does not raise.
        // The real divergence to document is therefore the second one: an engine that clamps an
        // out-of-range narrowing to the target's bounds, or rejects it, disagrees with this one.
        // Recorded in functions_type_conversion.md rather than hidden.
        //
        // (An earlier revision of this comment said "truncation toward zero" for BOTH cases. That
        // is true only of the float case; the implementation was always right, the gloss was not.)
        //
        // `painlessType`'s `case _ => "Object"` default is unreachable from here by construction:
        // the guard admits only types `numericRankOf` knows, and every one of those has a
        // primitive arm.
        case (f, t) if isNumericNarrowing(f, t) =>
          s"((${painlessType(t)}) $expr)"

        // ---- NUMERIC <-> TEMPORAL ----
        // A number cast to a TIMESTAMP is the instant that many milliseconds from the epoch --
        // core's rule, and it holds for EVERY numeric source, not only a BIGINT one: with the
        // BIGINT arm alone `CAST(x AS TIMESTAMP)` over a DOUBLE, and `(ts - ts2)::TIMESTAMP` (a
        // DOUBLE number of days), fell to the identity fallback and answered the number itself --
        // a cast that silently did nothing. A fractional number of milliseconds is truncated, as
        // every other fractional-to-integral cast here is.
        case (SQLTypes.BigInt, SQLTypes.Timestamp | SQLTypes.DateTime) =>
          s"Instant.ofEpochMilli($expr).atZone(ZoneId.of('Z'))"
        case (
              SQLTypes.TinyInt | SQLTypes.SmallInt | SQLTypes.Int,
              SQLTypes.Timestamp | SQLTypes.DateTime
            ) =>
          s"Instant.ofEpochMilli(((long) $expr)).atZone(ZoneId.of('Z'))"
        case (
              SQLTypes.Double | SQLTypes.Real | SQLTypes.Numeric,
              SQLTypes.Timestamp | SQLTypes.DateTime
            ) =>
          s"Instant.ofEpochMilli(((long) $expr)).atZone(ZoneId.of('Z'))"
        case (SQLTypes.Timestamp | SQLTypes.DateTime, SQLTypes.BigInt) =>
          s"$expr.toInstant().toEpochMilli()"

        // ---- BOOLEAN -> NUMERIC ----
        case (SQLTypes.Boolean, numeric) if booleanNumerals(numeric).isDefined =>
          val BooleanNumerals(one, zero, narrowing) = booleanNumerals(numeric).get
          s"${narrowing.getOrElse("")}($expr ? $one : $zero)"

        // ---- -> BOOLEAN ----
        // 🔴 There were seven arms FROM boolean and NONE to it, so every `(_, Boolean)` pair fell
        // to the identity fallback at the bottom of this match and `CAST(1 AS BOOLEAN)` emitted
        // `1`, `CAST('true' AS BOOLEAN)` emitted `"true"` — a cast that silently did nothing, the
        // #205 family. Recorded as `local-21.8-cast-to-boolean-is-a-no-op.md`.
        //
        // Semantics are the lead's PD-1 ruling (story 21.8): C-STYLE, i.e. what MySQL and SQLite do
        // and what a BI tool generating `CAST(flag AS BOOLEAN)` expects. It never raises, so no
        // statement that runs today starts failing — it starts returning the right answer.
        //
        //   - numeric: zero is false, anything else true. `!= 0` compares fine against a `double`
        //     or a `float` too, so the whole numeric lattice is one arm.
        //   - string: `Boolean.parseBoolean`, i.e. case-insensitive `"true"` is true and EVERY
        //     other string — `"1"`, `"yes"`, `"T"` — is false. That is the documented sharp edge of
        //     the C-style ruling and it is written down in functions_type_conversion.md rather than
        //     hidden: a numeric STRING does not go through the numeric rule.
        //
        // The sources are ENUMERATED rather than matched with a wildcard so that `(Boolean,
        // Boolean)` still reaches the identity arm below, and so a temporal or struct source keeps
        // falling through instead of being silently coerced.
        case (
              SQLTypes.Numeric | SQLTypes.Int | SQLTypes.BigInt | SQLTypes.Double | SQLTypes.Real |
              SQLTypes.SmallInt | SQLTypes.TinyInt,
              SQLTypes.Boolean
            ) =>
          s"($expr != 0)"
        case (_: SQLVarchar, SQLTypes.Boolean) =>
          s"Boolean.parseBoolean($expr)"

        // ---- LITERAL (VARCHAR / TEXT / KEYWORD) -> NUMERIC ----
        // 🔴 These arms matched the `SQLTypes.Varchar` case OBJECT, and no Elasticsearch mapping
        // ever reports VARCHAR — `SQLTypes.apply(String)` maps every string field to `Text` or
        // `Keyword`. So the one arm that worked was unreachable from a real index and
        // `CAST(name AS BIGINT)` fell to the identity fallback below, emitting the RAW STRING: a
        // cast that silently did nothing. `_: SQLVarchar` covers Varchar/Text/Keyword and nothing
        // else — `SQLChar` deliberately stays out, because no ES mapping produces it.
        case (_: SQLVarchar, SQLTypes.Int) =>
          s"Integer.parseInt($expr).intValue()"
        case (_: SQLVarchar, SQLTypes.BigInt) =>
          s"Long.parseLong($expr).longValue()"
        case (_: SQLVarchar, SQLTypes.Double) =>
          s"Double.parseDouble($expr).doubleValue()"
        case (_: SQLVarchar, SQLTypes.Real) =>
          s"Float.parseFloat($expr).floatValue()"
        case (_: SQLVarchar, SQLTypes.SmallInt) =>
          s"Short.parseShort($expr).shortValue()"
        case (_: SQLVarchar, SQLTypes.TinyInt) =>
          s"Byte.parseByte($expr).byteValue()"

        // ---- IDENTITY ----
        case (_, _) if from == to =>
          return expr

        // ---- Any -> VARCHAR / CHAR / TEXT / KEYWORD ----
        // Was `case (_, SQLTypes.Varchar)` — case-object equality, so CHAR fell through to the
        // identity fallback and `CAST(1 AS CHAR)` emitted the number `1` where a string was asked
        // for. `SQLLiteral`'s complete implementor set is {SQLVarchar, SQLChar} plus EsqlText and
        // EsqlKeyword (which extend SQLVarchar) — no temporal, numeric, boolean, array, struct or
        // binary type mixes it in — so the widening is tight, and the identity arm above still
        // keeps `Varchar -> Varchar` an identity.
        //
        // Not optional: story 21.5 makes CHAR/TEXT/KEYWORD newly REACHABLE from a DQL cast, and
        // widening the door without fixing the room behind it routes new traffic into a silent
        // wrong answer (the #218 lesson — a parse fix can upgrade a loud failure into a silent
        // corruption).
        case (_, _: SQLLiteral) =>
          s"String.valueOf($expr)"

        // ---- PAR DEFAUT ----
        case _ =>
          return expr // fallback
      }
    }
    if (!nullable)
      return ret
    // 🔴 `(def)` is load-bearing, and issue #306 is what made it necessary. Painless must unify the
    // two branches of a ternary, and MOST conversion arms produce a PRIMITIVE — `((long) x)`,
    // `Long.parseLong(x).longValue()`, `Integer.parseInt(x).intValue()`. A primitive cannot unify
    // with `null`, so `(x != null ? ((long) x) : null)` is a script COMPILE ERROR:
    //
    //   class_cast_exception: Cannot cast from [long] to [java.lang.Object].
    //
    // (measured on real Elasticsearch 8.18). Casting to `def` boxes the primitive and the branches
    // unify. It is a no-op for the arms that already return a reference (`LocalDate.parse(...)`,
    // `String.valueOf(...)`).
    //
    // This was LATENT and unreachable before #306: `nullable` is true only for an identifier
    // operand, and until the schema reached the execution path every identifier arrived with
    // `baseType = Any`, so NO arm fired for a column and the ternary never wrapped a primitive.
    // Literal operands are `nullable = false` and take the `return ret` above, which is why every
    // literal case passed both before and after.
    // Boxed ONLY when the arm produced a PRIMITIVE, which is exactly when the target is a ranked
    // numeric: `Integer.parseInt(x).intValue()`, `((long) x)`, `.toEpochMilli()`. The temporal and
    // literal arms already return references (`LocalDate.parse(...)`, `String.valueOf(...)`) and
    // must stay BYTE-IDENTICAL — a blanket `(def)` moved a bridge pin that was never broken, which
    // is churn, not a correction.
    //
    // 🔴 The operand is BOUND ONCE when it is a compound expression (issue #373). `ret` is built
    // by interpolating `expr`, and this wrapper tests `expr` again, so a chained operand was
    // rendered TWICE and every function in it ran twice per document:
    // `DATE_ADD(DATE_PARSE(name, …), INTERVAL 1 DAY) > d` emitted
    // `((param2 == null) ? null : (def)(param2.plus(1, …)) != null ? (param2 == null) ? null :
    // (def)(param2.plus(1, …)).atStartOfDay(…) : null)`. It is CORRECT -- executed on ES 8.18, it
    // returns the right row -- so this is cost, not a wrong answer.
    //
    // The substitution is exact rather than textual luck: every occurrence of `expr` inside `ret`
    // is this operand, because `ret` was interpolated from it. A bare parameter name is left
    // alone: binding it would declare a second name for one that already exists.
    // ⚠️ No "is it already a name?" test: `addParam` returns the EXISTING name when the literal
    // it is given is one (`_values.indexOf`), so binding a bare `param2` is already a no-op. A
    // guard here would be belt-and-braces that no mutation can redden -- measured.
    val guardOperand: String =
      context.flatMap(_.addParam(LiteralParam(expr))).getOrElse(expr)
    val guarded = if (guardOperand == expr) ret else ret.replace(expr, guardOperand)
    if (producesPainlessPrimitive(to)) s"($guardOperand != null ? (def)($guarded) : null)"
    else s"($guardOperand != null ? $guarded : null)"
  }

  /** Does converting `from` to `to` read a text as a DATE, a TIME or a date-time
    * ([[textToTemporal]])? `_: SQLVarchar` is VARCHAR, TEXT and KEYWORD: no mapping reports
    * VARCHAR.
    */
  private[sql] def readsTextAsTemporal(from: SQLType, to: SQLType): Boolean =
    from.isInstanceOf[SQLVarchar] && isTextTemporal(to)

  /** The text `expr` read as the DATE, TIME, DATETIME or TIMESTAMP `to`: the ONE reading of a text
    * as a temporal, whoever converts it.
    *
    * 🔴 An expression, never bound here. [[conversion]] binds it as a parameter of the script; a
    * `TRY_CAST` places it inside its `try` (`Conversion.toPainless`): bound, it runs BEFORE the
    * `try`, and one text that does not convert fails the whole search instead of answering NULL.
    *
    * The spellings are DuckDB 1.5.5's ([[spelledTemporal]]); a text that spells no date throws, and
    * so does a day the month does not have (`2025-02-30`). A day-first date (`10/01/2025`) is
    * refused too: guessing between the day and the month is how a date silently becomes another.
    *
    * `safe`, the reading of a `TRY_CAST`: a text that is no date or no time from its first
    * characters ([[maySpell]]) is NULL before any parse. A column such a cast reads is mostly made
    * of these, and each would cost an exception and its stack trace.
    *
    * Two operands keep the strict ISO reading ([[isoTemporal]]), one parse of a known text:
    *   - a literal that spells one, decided when the script is rendered ([[isoLiteral]]);
    *   - a rendering without a context, which has no prologue to bind the text in. An ingest
    *     processor reads the value of a temporal column so ([[processorTemporalParse]]), a text its
    *     mapping accepts.
    */
  private[sql] def textToTemporal(
    expr: String,
    to: SQLType,
    nullable: Boolean,
    context: Option[PainlessContext],
    safe: Boolean = false
  ): String =
    context match {
      case None =>
        val read = isoTemporal(expr, to)
        if (nullable) s"($expr != null ? $read : null)" else read
      case Some(ctx) =>
        isoLiteral(expr, to) match {
          // a zone the literal names is the only thing that keeps it out of UTC
          case Some(iso) if to == SQLTypes.Timestamp && iso.contains("[") =>
            isoTemporal(iso, to) + sameInstantInUtc
          case Some(iso) => isoTemporal(iso, to)
          case None =>
            def bound(value: String): String = ctx.addParam(LiteralParam(value)).getOrElse(value)
            val x = bound(expr)
            // the text without the spaces around it, bound once: every test of a position and every
            // parse reads it. A JSON number of an ingest document is read as its text.
            val t = bound(expr match {
              case StringLiteral(text) => "\"" + text.trim + "\""
              case _                   => s"($x == null ? null : String.valueOf($x).trim())"
            })
            val known = if (safe) s"$t != null && ${maySpell(t, to)}" else s"$t != null"
            // `(def)`: Painless types `c ? <LocalDate> : null` as `Object`, on which no method of a
            // date resolves, and the next function of a chain appends its own to this value
            s"($known ? (def)${spelledTemporal(x, t, to)} : null)"
        }
    }

  /** The literal `expr` as [[isoTemporal]] reads it, when it does: a date alone is completed to the
    * midnight it starts for a date-time. Read with the formatters the script uses.
    */
  private def isoLiteral(expr: String, to: SQLType): Option[String] =
    expr match {
      case StringLiteral(text) =>
        val iso =
          if (text.length == 10 && (to == SQLTypes.Timestamp || to == SQLTypes.DateTime))
            text + "T00:00:00"
          else text
        scala.util
          .Try(to match {
            case SQLTypes.Date => java.time.LocalDate.parse(iso.replace("/", "-"))
            case SQLTypes.Time => java.time.LocalTime.parse(iso)
            case _ => java.time.format.DateTimeFormatter.ISO_DATE_TIME.parse(iso.replace(" ", "T"))
          })
          .toOption
          .map(_ => "\"" + iso + "\"")
      case _ => None
    }

  /** The strict ISO reading of `text`: `yyyy-MM-dd` (a `/` for the `-`), `HH:mm[:ss[.f]]`, an ISO
    * date-time (a space for the `T`), in UTC unless it names a zone.
    *
    * The operand is parenthesised because it is an arbitrary expression: `a + b.replace(...)` and
    * `(a + b).replace(...)` are different scripts, and only the second is this one.
    */
  private def isoTemporal(text: String, to: SQLType): String =
    to match {
      case SQLTypes.Date =>
        s"""LocalDate.parse(($text).replace("/", "-"), DateTimeFormatter.ofPattern("yyyy-MM-dd"))"""
      case SQLTypes.Time =>
        s"LocalTime.parse($text, DateTimeFormatter.ISO_LOCAL_TIME)"
      case SQLTypes.DateTime =>
        s"""LocalDateTime.parse(($text).replace(" ", "T"), DateTimeFormatter.ISO_DATE_TIME)"""
      case _ =>
        s"""ZonedDateTime.parse(($text).replace(" ", "T"), """ +
          "DateTimeFormatter.ISO_DATE_TIME.withZone(ZoneId.of('Z')))"
    }

  /** May `t`, a text without spaces around it, spell a DATE or a date-time -- a TIME when `to` is
    * one? Read from a few characters, without a parse nor a formatter: it refuses an empty text, a
    * word, a number, a day-first date, a text of another length, and it accepts every spelling
    * [[spelledTemporal]] lists, whose parse decides the rest (`2025-02-30`).
    *   - a date: four characters, `-` (45) or `/` (47), then a month and its own separator, which
    *     sorts before every digit (48); past ten characters it holds a time, so a `:`;
    *   - a time: a `:` after one or more digits, or after a date.
    */
  private def maySpell(t: String, to: SQLType): String = {
    val year = s"($t.charAt(4) == 45 || $t.charAt(4) == 47)"
    to match {
      case SQLTypes.Time =>
        s"""$t.indexOf(":") > 0 && $t.charAt(0) < 58 && ($t.indexOf(":") < 8 || $year)"""
      case _ =>
        s"$t.length() > 7 && $year && ($t.charAt(6) < 48 || $t.charAt(7) < 48) && " +
          s"""($t.length() < 11 || $t.indexOf(":") > 9)"""
    }
  }

  /** The text `t`, not NULL, read as `to` in the spellings DuckDB 1.5.5 converts; `x` is the same
    * text with the spaces around it:
    *   - a date alone: `2025-01-10`, `2025/01/10`, `2025-1-5`. A date-time starts at that day's
    *     midnight, UTC, and refuses a date followed by a space, as DuckDB does;
    *   - a date and a time, one space or a `T` between them, each part with or without its leading
    *     zeros, the seconds and their fraction optional, then nothing, a `Z`, an offset (`+02:00`,
    *     `+0200`, `+02`) or an offset and a zone. A DATE or a TIME is the one the text names; a
    *     TIMESTAMP is the instant, in UTC whatever the text names: one instant is one value, so one
    *     GROUP BY key. The parse answers it in UTC under an offset (the formatter's zone is the
    *     result's) but keeps a zone the text names (`[Europe/Paris]`);
    *   - a time alone: `9:05`, `10:30:00.123`.
    *
    * It runs once per document, so the common spellings are read by the JDK's constant formatters
    * and only another one builds its own. A text longer than ten characters holds a time, and its
    * first `:` is at 13 when the date and the hour are padded: then the constant reads it, unless
    * it ends with a short offset -- a sign, which sorts before every digit and the `:` (45 is `-`),
    * three characters from the end (`+02`) or five (`+0200`). No regex: Painless has them off by
    * default on 6.8.
    */
  private def spelledTemporal(x: String, t: String, to: SQLType): String = {
    val day =
      s"""LocalDate.parse($t.replace("/", "-"), ($t.length() == 10 ? """ +
      """DateTimeFormatter.ISO_LOCAL_DATE : DateTimeFormatter.ofPattern("uuuu-M-d")""" +
      ".withResolverStyle(ResolverStyle.STRICT)))"
    val text = s"""($t.charAt(4) == (char) "/" ? $t.replace("/", "-") : $t).replace(" ", "T")"""
    val format =
      s"""($t.indexOf(":") == 13 && $t.charAt($t.length() - 3) > 45 && """ +
      s"""$t.charAt($t.length() - 5) > 45 ? DateTimeFormatter.ISO_DATE_TIME : """ +
      """new DateTimeFormatterBuilder().appendPattern("uuuu-M-d'T'H:m[:s]")""" +
      ".appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true)" +
      """.appendPattern("[XXX][X]['['VV']']").toFormatter()""" +
      ".withResolverStyle(ResolverStyle.STRICT))"
    val local = s"LocalDateTime.parse($text, $format)"
    // a date followed by a space is refused by the parse of the text as written; a literal without
    // spaces around it is its own trimmed text
    val midnightOf = if (x == t) day else s"($x.endsWith($t) ? $day : LocalDate.parse($x))"
    to match {
      case SQLTypes.Date => s"($t.length() < 11 ? $day : $local.toLocalDate())"
      case SQLTypes.Time =>
        s"""($t.indexOf(":") > 7 ? $local.toLocalTime() : LocalTime.parse(""" +
          s"""($t.indexOf(":") == 1 ? "0" + $t : $t), DateTimeFormatter.ISO_LOCAL_TIME))"""
      case SQLTypes.DateTime => s"($t.length() < 11 ? $midnightOf.atStartOfDay() : $local)"
      case _ =>
        s"($t.length() < 11 ? $midnightOf.atStartOfDay(ZoneId.of('Z')) : " +
          s"ZonedDateTime.parse($text, $format.withZone(ZoneId.of('Z')))$sameInstantInUtc)"
    }
  }

  private val sameInstantInUtc = ".withZoneSameInstant(ZoneId.of('Z'))"

  /** A double-quoted Painless string literal with no escape in it, and its text. */
  private val StringLiteral = "\"([^\"\\\\]*)\"".r

  private val numericRank: Map[Class[_], Int] = Map(
    classOf[SQLTinyInt]  -> 1,
    classOf[SQLSmallInt] -> 2,
    classOf[SQLInt]      -> 3,
    classOf[SQLBigInt]   -> 4,
    classOf[SQLReal]     -> 5,
    classOf[SQLDouble]   -> 6
  )

  /** Does an arm targeting `to` return a PAINLESS PRIMITIVE, and therefore need boxing before the
    * null guard wraps it?
    *
    * This is the property that actually matters — a primitive cannot unify with `null` in a ternary
    * — so it is asked directly rather than through the `numericRankOf(to).isDefined` proxy the
    * first version used. The proxy was keyed by CLASS, so `SQLTypes.Numeric` fell outside it while
    * the `Boolean -> Numeric | Int` arm returns a primitive `int`: a shape the review could not
    * reach through a nullable operand today, but one a future arm could.
    *
    * `painlessType` is the single existing derivation of "the Painless type of an SQLType", so the
    * question is asked of it rather than by re-listing the primitives here.
    */
  /** The runtime shape of `ctx.<field>` in an INGEST script, resolved at RUNTIME rather than
    * guessed.
    *
    * 🔴 In a query the operand of a temporal function is what Elasticsearch hands Painless for a
    * `date` field — a temporal object. In an ingest script it is `ctx.<field>`: the RAW JSON value
    * of the document being indexed, so `String` has no `get(ChronoField)`, no `plus`, no
    * `withDayOfMonth`. The script threw, `ignore_failure: true` swallowed it, and the computed
    * column was simply ABSENT from the stored document — measured on real Elasticsearch 8.18.3 for
    * `YEAR`, `MONTH`, `DATE_TRUNC`, `DATE_ADD`/`DATE_SUB` and `DATE_DIFF`, the last of which is a
    * PUBLISHED example (`documentation/sql/ddl_statements.md`).
    *
    * ⚠️ The previous code answered the shape question one way, without a test: it hard-coded `from
    * = BigInt`, i.e. it ASSUMED epoch millis and emitted `Instant.ofEpochMilli(...)`, which throws
    * for a document written with an ISO string — and ISO strings are what every documented example
    * ingests. It also covered only `DateTime`/`Timestamp` targets, so `YEAR`, `MONTH` and
    * `DATE_TRUNC` (whose input is `Temporal`/`Date`) got no coercion at all.
    *
    * Elasticsearch accepts BOTH shapes into a `date` field, so neither guess is right and the
    * decision belongs at runtime (the lead's ruling, story 21.8 Part C). `instanceof` costs one
    * type check per document and removes a whole class of silently-missing columns. Verified on
    * real ingest pipelines against `"2025-01-10"`, `"2025-01-10 14:30:00"`,
    * `"2025-01-10T14:30:00Z"` and `1736467200000`.
    *
    * The DECLARED type chooses the temporal the value becomes, and the string branch is the strict
    * ISO reading of a text ([[isoTemporal]]): the value of a temporal column is a text its mapping
    * accepts, where a `CAST` reads whatever a text column holds ([[spelledTemporal]]).
    *
    * Returns `None` — leaving the emission byte-identical — for any non-temporal declared type: a
    * `keyword` is a `String` in BOTH contexts, which is why `UPPER(a)` and `CAST(zip AS BIGINT)`
    * always worked and must not move.
    *
    * 🔴 A NULL or missing value is NULL (story TF-1c, C5): the parse is behind its own NULL test
    * ([[processorNullGuard]]). It ran on the NULL -- `Instant.ofEpochMilli(null)` -- and threw, and
    * a computed column's `ignore_failure: true` stored NOTHING where SQL answers a value: `CASE d
    * WHEN d THEN 1 ELSE 0 END` and `COALESCE(DATE_FORMAT(d, '%Y'), 'none')` store 0 and `none` over
    * a NULL `d` (DuckDB 1.5.5), and stored nothing (MEASURED on Elasticsearch 8.18.3).
    */
  private[sql] def processorTemporal(expr: String, declared: SQLType): Option[String] =
    processorTemporalAs(expr, declared, SQLTypes.Timestamp)

  /** [[processorTemporal]], read as the class a comparison with a DATE or a TIME literal reads
    * (story TF-1c, Q4): the parse's UTC day (`LocalDate`) or time of day (`LocalTime`), INSIDE its
    * NULL test. Any other `to` is the parse itself.
    *
    * 🔴 Never the raw value narrowed: a query narrows its doc value (`.toLocalDate()`), and in an
    * ingest processor that narrowing landed on `ctx.<c>` itself -- a `String` or a `Long` -- so
    * `CASE WHEN d > '2025-01-10' THEN 1 ELSE 0 END` over a DATE column threw on every valued row
    * and a computed column's `ignore_failure: true` stored NOTHING (MEASURED on Elasticsearch
    * 8.18.3), where SQL answers 1 or 0.
    */
  private[sql] def processorTemporalAs(
    expr: String,
    declared: SQLType,
    to: SQLType
  ): Option[String] = {
    val narrowing = to match {
      case SQLTypes.Date => ".withZoneSameInstant(ZoneId.of('Z')).toLocalDate()"
      case SQLTypes.Time => ".withZoneSameInstant(ZoneId.of('Z')).toLocalTime()"
      case _             => ""
    }
    processorTemporalParse(expr, declared).map(p => processorNullGuard(expr, p + narrowing))
  }

  /** The one NULL spelling of an ingest operand `ref` (#292): NULL when it is, else `value`.
    * [[processorTemporal]], [[processorInstant]] and the parsed base of a temporal column a chain
    * folds onto (`ProcessorTemporalParam`) read it.
    */
  private[sql] def processorNullGuard(ref: String, value: String): String =
    s"($ref == null ? null : $value)"

  /** Does an ingest processor parse a column DECLARED `declared` into a temporal
    * ([[processorTemporalParse]])? A DATE, a DATETIME, a TIMESTAMP or a TEMPORAL; never a TIME.
    */
  private[sql] def parsesInProcessor(declared: SQLType): Boolean =
    declared == SQLTypes.Date || declared == SQLTypes.DateTime ||
    declared == SQLTypes.Timestamp || declared == SQLTypes.Temporal

  /** [[processorTemporal]] WITHOUT its NULL test: the parse of a value known not to be NULL. The
    * parsed base of a temporal column (`ProcessorTemporalParam`) puts the methods a chain folds
    * onto it inside that test itself.
    */
  private[sql] def processorTemporalParse(expr: String, declared: SQLType): Option[String] = {
    val epoch = s"Instant.ofEpochMilli($expr).atZone(ZoneId.of('Z'))"
    val parsed = declared match {
      // A DATE is written date-only, and `ZonedDateTime.parse` REFUSES a date with no time
      // (measured), so it is parsed as a `LocalDate` and then given the UTC start of day.
      //
      // 🔴 ...unless it is longer than a date: Elasticsearch accepts a date-time string into a
      // `date` field declared DATE, and the strict `yyyy-MM-dd` parse threw on it -- which a
      // computed column's `ignore_failure: true` stored as NULL (`CASE WHEN .. THEN d ELSE d2 END -
      // d`, MEASURED on Elasticsearch 8.18.3). Such a value is the instant it spells, given its UTC
      // day, as `processorInstant` reads it and as the query venue's doc value is.
      case SQLTypes.Date =>
        val dateTime = coerce(expr, SQLTypes.Varchar, SQLTypes.Timestamp, nullable = false, None)
        Some(
          s"($expr.length() > 10 ? $dateTime.withZoneSameInstant(ZoneId.of('Z'))" +
          ".truncatedTo(ChronoUnit.DAYS) : " +
          coerce(expr, SQLTypes.Varchar, SQLTypes.Date, nullable = false, None) +
          ".atStartOfDay(ZoneId.of('Z')))"
        )
      // 🔴 TIME is deliberately absent: Elasticsearch has no time-of-day type, so no column is
      // ever declared one from a real mapping, and inventing an emission for it would be a guess
      // of exactly the kind this method exists to remove.
      case _ if parsesInProcessor(declared) =>
        Some(coerce(expr, SQLTypes.Varchar, SQLTypes.Timestamp, nullable = false, None))
      case _ => None
    }
    parsed.map(p => s"($expr instanceof String ? $p : $epoch)")
  }

  /** An INGEST operand as the UTC instant it denotes, decided by its RUNTIME class: a string is
    * parsed by its shape -- a date at the start of its UTC day, a date-time as the instant it
    * spells, by the strict ISO reading ([[isoTemporal]]) -- a number is epoch milliseconds, and
    * anything else is a temporal a function already made (`DateDiff.utcInstant`).
    *
    * 🔴 Found by review, measured on Elasticsearch 8.18.3: an operand that is not a bare column
    * (`COALESCE(d, d2) - d2`, `NULLIF(d, d2) - d2`) holds the raw JSON string, and reading it as a
    * temporal threw on every document -- which a computed column's `ignore_failure: true` stored as
    * NULL on every row. And a DATE column holding a date-time string (Elasticsearch accepts one)
    * failed the strict `yyyy-MM-dd` parse the same way. Both now read the instant the value spells,
    * as the query venue's doc value does, and a DATE operand is then floored to its UTC day.
    *
    * `ref` is read up to five times: it is a name.
    */
  private[sql] def processorInstant(ref: String): String =
    processorNullGuard(ref, processorInstantOf(ref))

  /** [[processorInstant]] WITHOUT its NULL test, for a `ref` known not to be NULL: the ternary
    * alone, a method may be appended to it once it is parenthesised.
    */
  private def processorInstantOf(ref: String): String = processorInstantParts.mkString(ref)

  /** [[processorInstantOf]] 's text around its operand: the text is a constant but for `ref`, which
    * a context-free conversion only places, so it is built ONCE and `ref` is put between its parts
    * (story TF-1c, A-7): rebuilt per call -- two conversions and their interpolations -- it cost ≈
    * 1.2 µs a render (MEASURED). Same bytes. `ref` is a name or `ctx.<field>`, never `hole`.
    */
  private lazy val processorInstantParts: scala.Array[String] = {
    val hole = "\u0000"
    val dateTime = coerce(hole, SQLTypes.Varchar, SQLTypes.Timestamp, nullable = false, None)
    val date =
      coerce(hole, SQLTypes.Varchar, SQLTypes.Date, nullable = false, None) +
      ".atStartOfDay(ZoneId.of('Z'))"
    (s"$hole instanceof String ? ($hole.length() > 10 ? $dateTime : $date) : " +
    s"$hole instanceof Number ? Instant.ofEpochMilli($hole).atZone(ZoneId.of('Z')) : " +
    DateDiff.utcInstant(hole)).split(hole, -1)
  }

  /** 🔴 Story TF-1c (DS-2): a DATE, TIME, TIMESTAMP or DATETIME converted to TEXT prints DuckDB
    * 1.5.5's text of the type the operand REPORTS (`reported`), its value read in UTC -- the text
    * core's `TemporalText` gives a value of the same type (one answer across venues):
    *   - DATE `2025-01-06`; TIME `10:30:00[.f]`; TIMESTAMP / DATETIME `2025-01-06 10:30:00[.f]`,
    *     the fraction's trailing zeros trimmed (`ISO_LOCAL_TIME`).
    *
    * `String.valueOf` printed `java.time`'s own text instead -- `2025-01-06T00:00Z` for a DATE,
    * `2025-01-06T10:30Z` for a TIMESTAMP, MEASURED on Elasticsearch 8.18.3 in a script field, a
    * filter, a terms key and an ingest processor -- so `d::VARCHAR = '2025-01-06'` matched no row.
    *
    * In a QUERY (DS-5) the operand is read by its RUNTIME class, never by `from`: a chain renders a
    * `LocalDate` while its column says TIMESTAMP, and a conversion keyed on that type fails the
    * shard (#370). A `LocalDate` / `LocalDateTime` / `LocalTime` is read as it is, anything else is
    * a zoned doc value -- a `JodaCompatibleZonedDateTime` on 6.8 / 7.x, which has `toInstant()` --
    * read in UTC ([[painlessUtcZonedDateTime]]). An operand that renders a `LocalDate` and reports
    * DATE (`from` DATE, [[coerceOperand]]) keeps `String.valueOf`, which is its SQL text already.
    *
    * In an ingest PROCESSOR (DS-6) the operand is the raw `ctx` value, or a temporal a function
    * made of it: it is read as the instant it denotes ([[processorInstant]]), then narrowed. A TIME
    * is a time-of-day text (`10:30:00`, its first `:` at index 2; a date-time has it at 13, an
    * epoch none) or the UTC time of day of the instant it denotes.
    *
    * NULL is NULL, never the text "null": the operand is bound once and tested. A context-free
    * rendering keeps its bytes (`None`, DS-7), and so does any `reported` type that is no DATE,
    * TIME, TIMESTAMP or DATETIME.
    */
  private[sql] def temporalText(
    expr: String,
    from: SQLType,
    reported: SQLType,
    context: Option[PainlessContext]
  ): Option[String] =
    context match {
      case Some(ctx) if isTextTemporal(reported) =>
        if (!ctx.isProcessor && reported == SQLTypes.Date && from == SQLTypes.Date) None
        else {
          val one = asOneValue(expr)
          val x = ctx.addParam(LiteralParam(one)).getOrElse(one)
          Some(
            if (ctx.isProcessor) processorTemporalText(x, reported, ctx)
            else queryTemporalText(x, reported)
          )
        }
      case _ => None
    }

  /** Is `t` a type [[temporalText]] prints: DATE, TIME, TIMESTAMP or DATETIME? */
  private def isTextTemporal(t: SQLType): Boolean =
    t == SQLTypes.Date || t == SQLTypes.Time || t == SQLTypes.Timestamp || t == SQLTypes.DateTime

  /** [[temporalText]] in a query: the bound value `x` by its runtime class (DS-5). */
  private def queryTemporalText(x: String, reported: SQLType): String = {
    val iso = "DateTimeFormatter.ISO_LOCAL_"
    reported match {
      case SQLTypes.Date =>
        s"($x == null ? null : String.valueOf($x instanceof LocalDate ? $x : " +
          s"$x instanceof LocalDateTime ? $x.toLocalDate() : $x$painlessUtcLocalDate))"
      case SQLTypes.Time =>
        s"($x == null ? null : ($x instanceof LocalTime ? $x : " +
          s"$x instanceof LocalDateTime ? $x.toLocalTime() : " +
          s"$x instanceof LocalDate ? $x.atStartOfDay().toLocalTime() : " +
          s"$x$painlessUtcLocalTime).format(${iso}TIME))"
      case _ =>
        s"($x == null ? null : ($x instanceof LocalDateTime ? $x : " +
          s"$x instanceof LocalDate ? $x.atStartOfDay() : " +
          s"$x$painlessUtcZonedDateTime.toLocalDateTime()).format(${iso}DATE_TIME)" +
          ".replace(\"T\", \" \"))"
    }
  }

  /** [[temporalText]] in an ingest processor: the bound value `x` as the instant it denotes,
    * [[processorInstant]], read in UTC (DS-6).
    *
    * A TIME is read inline, under the one NULL test of `x`: a time-of-day text is no instant, and a
    * parameter holding [[processorInstant]] of it would parse it in the prologue, and throw. A
    * `LocalTime` a function made is read as it is.
    */
  private def processorTemporalText(x: String, reported: SQLType, ctx: PainlessContext): String = {
    val utc = ".withZoneSameInstant(ZoneId.of('Z'))"
    reported match {
      case SQLTypes.Time =>
        processorNullGuard(
          x,
          s"($x instanceof LocalTime ? $x : $x instanceof String && $x.indexOf(':') == 2 ? " +
          s"LocalTime.parse($x) : (${processorInstantOf(x)})$utc.toLocalTime())" +
          ".format(DateTimeFormatter.ISO_LOCAL_TIME)"
        )
      case _ =>
        val instant = processorInstant(x)
        val v = ctx.addParam(LiteralParam(instant)).getOrElse(instant)
        val text =
          if (reported == SQLTypes.Date) s"String.valueOf($v$utc.toLocalDate())"
          else
            s"$v$utc.toLocalDateTime().format(DateTimeFormatter.ISO_LOCAL_DATE_TIME)" +
            ".replace(\"T\", \" \")"
        processorNullGuard(v, text)
    }
  }

  /** 🔴 Story TF-1c (A-9): the ASSIGNMENT CAST of an ingest script's value to the column it is
    * written into -- SQL's `INSERT INTO t (c TIMESTAMP) SELECT <text>` stores the TIMESTAMP the
    * text spells, and so does a computed column. The inverse of [[temporalText]] 's spellings.
    *
    * A script whose WRITTEN type ([[writtenType]], #292) is a text and whose column is DECLARED
    * DATE, TIME, TIMESTAMP or DATETIME with no date `format` of its own -- a `date` field, whose
    * default format is `strict_date_optional_time||epoch_millis` on every major -- writes SQL's own
    * texts in the form that format reads:
    *   - a TIMESTAMP text `2025-01-06 10:30:00[.f]` (its first `:` at 13, a space at 10) as the UTC
    *     instant it spells, `2025-01-06T10:30:00[.f]Z`; into a DATE column, its day `2025-01-06`;
    *   - into a TIME column, a TIME text `10:30:00[.f]` (its first `:` at 2) as
    *     `1970-01-01T10:30:00[.f]Z`, the time of day a TIME column reads back.
    *
    * The text rule printed SQL's text where `String.valueOf` printed `java.time`'s
    * (`2025-01-06T10:30Z`), which the mapping takes, so `c TIMESTAMP SCRIPT AS (CAST(ts AS
    * VARCHAR))` would have been refused at index on every valued document (MEASURED on
    * Elasticsearch 8.18.3) where it stored the right instant.
    *
    * Every other value is written as it is, and the mapping decides, as before: NULL (`null
    * instanceof String` is false), a number, an ISO text, a `yyyy-MM-dd`, any other text. No parse,
    * so nothing throws under the processor's `ignore_failure` (#382). Any other written or declared
    * type emits nothing: its source keeps its bytes. The value is bound once (DS-8). `written` is
    * read only for a column of one of those four types.
    *
    * 🔴 A column that keeps the text as written (`keepsWrittenText`, `Column.keepsWrittenText`)
    * emits nothing either:
    *   - one with its OWN date `format` (A-10): its format, not `strict_date_optional_time`, reads
    *     the text, and the cast's spelling is one it may refuse. `c TIMESTAMP SCRIPT AS (k) OPTIONS
    *     (format = 'yyyy-MM-dd HH:mm:ss')` took `2025-01-06 10:30:00` as written, and refused the
    *     whole document once it was cast to `2025-01-06T10:30:00Z` (MEASURED on Elasticsearch
    *     8.18.3, the same for DATETIME, DATE and a TIME declared `format = 'HH:mm:ss'`);
    *   - one not mapped as a date (A-11): `c TIMESTAMP SCRIPT AS (k) OPTIONS (type = 'keyword')`
    *     stores the text itself, and the cast changed the stored keyword from `2025-01-06 10:30:00`
    *     to `2025-01-06T10:30:00Z` (MEASURED on Elasticsearch 8.18.3). Such a column receives the
    *     text as written, as before.
    */
  private[sql] def assignmentCast(
    expr: String,
    written: => SQLType,
    declared: SQLType,
    keepsWrittenText: Boolean,
    context: PainlessContext
  ): String =
    if (keepsWrittenText || !isTextTemporal(declared) || !written.isInstanceOf[SQLLiteral]) expr
    else {
      val one = asOneValue(expr)
      val x = context.addParam(LiteralParam(one)).getOrElse(one)
      // one scan (its first `:`), then the character at 10: with a second `indexOf` scan the cast
      // cost +155 ns per document over its VARCHAR twin, +40 ns this way (MEASURED on Elasticsearch
      // 8.18.3; story TF-1c's ceiling for it is +60 ns)
      val timestampText =
        s"""$x instanceof String && $x.indexOf(":") == 13 && $x.charAt(10) == (char) """ + "\" \""
      val instant = x + ".substring(0, 10) + \"T\" + " + x + ".substring(11) + \"Z\""
      declared match {
        case SQLTypes.Date => s"($timestampText ? $x.substring(0, 10) : $x)"
        case SQLTypes.Time =>
          s"""($x instanceof String && $x.indexOf(":") == 2 ? "1970-01-01T" + $x + "Z" : """ +
            s"$timestampText ? $instant : $x)"
        case _ => s"($timestampText ? $instant : $x)"
      }
    }

  /** 🔴 The type an operand converted to text REPORTS (story TF-1c, DS-4), the one helper every
    * caller of the text rule reads: the outermost temporal PRODUCER of its chain
    * ([[Identifier.temporalProducerType]]), else its `reportedType`.
    *
    * Not `reportedType` alone: a conversion sets its operand's `out` to its target
    * (`value.cast(targetType)`), so the operand of `d::DATE::VARCHAR` reported VARCHAR; a
    * producer's own output type is not moved by it. Read only where the chain renders a temporal or
    * a value of unknown type ([[chainRendered]]): the producer scan skips a producer of no
    * temporal, so `YEAR(CAST(d AS DATE))` -- a number -- would have read as a DATE. Under intervals
    * the type is carried through their typing rule ([[throughIntervals]]), and an `ARRAY<X>` column
    * is its element X ([[operandType]], SCHEMA-6 D7), as a query reads it.
    *
    * Read in the QUERY's scope (the `PerScope` query slot), whatever is rendering: by A-TF3 a
    * processor prints what a query prints, and only reads the value differently. In a processor's
    * own scope `DATE_TRUNC` over a DATE reports DATE and `LAST_DAY` its receiver's TIMESTAMP. The
    * type a processor WRITES stays [[processorType]] 's. A pure type read: nothing renders.
    */
  private[sql] def reportedOperandType(in: PainlessScript): SQLType =
    inQueryScope(operandTypes(in).reported)

  /** `body` in the QUERY's scope: the scope flags are set aside only where one is set. */
  private def inQueryScope[T](body: => T): T =
    if (outsideQuery.value || computedColumnValidation.value)
      outsideQuery.withValue(false)(computedColumnValidation.withValue(false)(body))
    else body

  /** The type an operand reports ([[reportedOperandType]]), and what its chain renders
    * ([[chainRendered]]), read in the scope this runs in. What the chain renders is read only where
    * an answer needs it, and at most once: it decides the reported type only under a temporal
    * producer, and the text of a DATE ([[rendersLocalDate]]) only for a DATE.
    */
  private final class OperandTypes(in: PainlessScript) {
    private[this] lazy val chain: Option[SQLType] = in match {
      case i: Identifier if !i.isAggregation && i.functions.nonEmpty =>
        Some(chainRendered(i.functions))
      case _ => None
    }

    // an `ARRAY<X>` column is read ONE element at a time in a query (SCHEMA-6 D7): it prints as its
    // X twin does
    lazy val reported: SQLType = operandType(in match {
      case i: Identifier if !i.isAggregation && i.functions.nonEmpty =>
        throughIntervals(i).getOrElse(i.temporalProducerType match {
          case Some(produced) if chain.exists(r => r.isTemporal || r.isUnknown) => produced
          case _                                                                => i.reportedType
        })
      case other => other.reportedType
    })

    /** [[rendersLocalDate]], from the same read: a bare column renders its doc value. */
    def rendersLocalDate: Boolean = chain.contains(SQLTypes.Date)
  }

  private def operandTypes(in: PainlessScript): OperandTypes = new OperandTypes(in)

  /** The type a chain whose OUTERMOST functions are intervals (`d + INTERVAL 1 DAY`, `DATE_ADD(ts,
    * INTERVAL 1 HOUR)`) reports: the type under them -- the column's own, or the output of the
    * producer right under them -- carried through each interval's typing rule
    * (`TimeInterval.checkType`, the rule `IntervalFunction.reportedOverDate` reads): a DATE plus
    * whole days is a DATE, plus hours a TIMESTAMP, any other temporal keeps its type. `None` when
    * the outermost function is no interval, when what is under the intervals is neither, or when
    * the rule does not type it (a column of unknown type).
    *
    * 🔴 Not the interval's own type: an interval adjusts its receiver (#368), so it reports through
    * its `out`, which a conversion over it sets to its TARGET (`value.cast`): the operand of
    * `CAST(ts + INTERVAL 1 DAY AS VARCHAR)` reported VARCHAR, and its text was `java.time`'s.
    */
  private def throughIntervals(i: Identifier): Option[SQLType] = {
    val (intervals, under) = i.functions.span {
      case _: IntervalFunction[_] => true
      case _                      => false
    }
    val base: Option[SQLType] =
      if (intervals.isEmpty) None
      else
        under match {
          case Nil => Some(i.reportedLeafType)
          case (f: TransformFunction[_, _]) :: _
              if f.producesOutputJavaType && f.outputType.isInstanceOf[SQLTemporal] =>
            Some(f.outputType)
          case _ => None
        }
    // a type the rule does not know (no schema: `Any`) answers nothing here, and the operand reports
    // as it did before
    intervals.reverse.foldLeft(base.map(operandType)) {
      case (Some(t), interval: IntervalFunction[_]) => interval.interval.checkType(t).toOption
      case (t, _)                                   => t
    }
  }

  /** Does `in` render a `java.time.LocalDate` in a query ([[chainRendered]], the derivation
    * `Conversion.rendersDate` reads)? Its SQL text is `String.valueOf` of it (DS-5).
    */
  private def rendersLocalDate(in: PainlessScript): Boolean = in match {
    case i: Identifier if !i.isAggregation => chainRendered(i.functions) == SQLTypes.Date
    case _                                 => false
  }

  /** [[coerce]] of the operand `in`, rendered `expr` from `from`: a conversion to text reads the
    * type `in` reports ([[reportedOperandType]]) -- the ONE derivation every caller holding the
    * operand goes through (story TF-1c, DS-4).
    *
    * In a query, `from` tells the text rule what the operand renders: DATE when its chain renders a
    * `LocalDate` ([[rendersLocalDate]]), which prints as it is; otherwise not DATE, so the value is
    * read by its runtime class. Neither choice moves a non-temporal conversion: to a text type,
    * `from` only names the operand. In an ingest processor an operand the processor reads as an
    * ARRAY or a STRUCT ([[processorType]]) is no temporal (A-3).
    */
  def coerceOperand(
    in: PainlessScript,
    expr: String,
    from: SQLType,
    to: SQLType,
    nullable: Boolean,
    context: Option[PainlessContext]
  ): String =
    context match {
      case Some(ctx) if from != SQLTypes.Null && to.isInstanceOf[SQLLiteral] =>
        if (ctx.isProcessor) coerce(expr, from, processorReported(in, from), to, nullable, context)
        else {
          // In a query's own scope -- no flag set -- one read answers both questions; under a flag
          // the reported type is read in the query's scope and the rendered class in this one.
          val queryScope = !outsideQuery.value && !computedColumnValidation.value
          val types = if (queryScope) Some(operandTypes(in)) else None
          val reported = types.fold(reportedOperandType(in))(_.reported)
          // `from` only names a DATE's operand: what it renders (DS-5) decides its text, and the
          // text of any other temporal is read by the value's runtime class
          val source =
            if (reported != SQLTypes.Date) from
            else if (types.fold(rendersLocalDate(in))(_.rendersLocalDate)) SQLTypes.Date
            else if (from == SQLTypes.Date) SQLTypes.Temporal
            else from
          coerce(expr, source, reported, to, nullable, context)
        }
      case _ => coerce(expr, from, to, nullable, context)
    }

  /** The type an ingest processor prints `in`'s text by ([[coerceOperand]]): the type it REPORTS
    * ([[reportedOperandType]]), or `from` for an operand the processor reads as an ARRAY or a
    * STRUCT (A-3).
    */
  private def processorReported(in: PainlessScript, from: SQLType): SQLType =
    if (wholeValueComposite(in)) from else reportedOperandType(in)

  /** 🔴 Story TF-1c (D-TF-38): the SQL text of the operand `in` (rendered `expr`, from `from`) a
    * string function converts to the text type `to` in an ingest PROCESSOR, bound ONCE to a name --
    * the ONE seam of its two consumers: a string function's receiver (`overReceiver`) and its text
    * argument (`FunctionN`). `None` where the text rule prints nothing (a query, no temporal): the
    * caller keeps its bytes.
    *
    * The text of a NULL is NULL ([[temporalText]]), and Painless types `x == null ? null : X` as
    * `Object` when `X` is static: a DATE's `String.valueOf(…)` with `.indexOf(…)` or
    * `.toUpperCase()` appended did not compile, so the CREATE of `POSITION('-', CASE WHEN n > 0
    * THEN d ELSE '2024-01-15' END, 1)` was refused, where 0.25.0 stored a value (RENDER; the rule
    * is MEASURED on Elasticsearch 8.18.3). Read through a name -- a `def` -- the call compiles, and
    * its caller lands it inside the name's NULL test: `(txt1 == null ? null :
    * (def)(txt1.indexOf(…)))`.
    *
    * A name this function bound is returned as it is: its text is never parsed and printed again.
    * Converted twice -- the argument first, then the receiver -- the text was printed, parsed back
    * into the instant it spells, and printed again, on every document.
    */
  private[sql] def processorText(
    in: PainlessScript,
    expr: String,
    from: SQLType,
    to: SQLType,
    context: Option[PainlessContext]
  ): Option[String] =
    context match {
      case Some(ctx) if ctx.isProcessor && to.isInstanceOf[SQLLiteral] =>
        val r = expr.trim
        if (boundText(r)) Some(r)
        else if (from == SQLTypes.Null) None
        else
          temporalText(expr, from, processorReported(in, from), context).map(
            ctx.bindLocal(_, boundTextPrefix)
          )
      case _ => None
    }

  /** The prefix of the locals [[processorText]] binds; no other binding uses it. */
  private final val boundTextPrefix = "txt"

  /** Is `name` a text [[processorText]] bound? */
  private[sql] def boundText(name: String): Boolean =
    name.length > boundTextPrefix.length && name.startsWith(boundTextPrefix) &&
    name.substring(boundTextPrefix.length).forall(_.isDigit)

  /** Is `in`, as an ingest processor reads it, an ARRAY or a STRUCT (A-3)? */
  private def wholeValueComposite(in: PainlessScript): Boolean =
    processorType(in) match {
      case _: SQLArray | _: SQLStruct => true
      case _                          => false
    }

  private val painlessPrimitives: Set[String] =
    Set("byte", "short", "int", "long", "float", "double", "boolean", "char")

  private def producesPainlessPrimitive(to: SQLType): Boolean =
    painlessPrimitives.contains(painlessType(to))

  private def numericRankOf(t: SQLType): Option[Int] =
    numericRank.collectFirst { case (cls, rank) if cls.isInstance(t) => rank }

  /** True when both sides are ranked numerics and the target is STRICTLY lower in the lattice.
    *
    * 🔴 Used by `coerce` only. `canConvert`'s step 3 asks a different question about the same ranks
    * — whether a SCHEMA EVOLUTION may change a column's type — and its "expansion only" rule must
    * NOT be relaxed to match: loosening it would silently legalise narrowing column-type changes in
    * an ALTER diff (`schema/TableDiff.scala` is its only production consumer). The two rules share
    * the lattice and nothing else.
    */
  private def isNumericNarrowing(from: SQLType, to: SQLType): Boolean =
    (numericRankOf(from), numericRankOf(to)) match {
      case (Some(r1), Some(r2)) => r2 < r1
      case _                    => false
    }

  /** What a BOOLEAN is as a number of type `to`: TRUE's numeral, FALSE's, and the narrowing cast
    * the type needs, if any.
    */
  private final case class BooleanNumerals(one: String, zero: String, narrowing: Option[String])

  /** ONE table for both renderings of a BOOLEAN as a number: the one `coerce` renders, which tests
    * the value on every document, and the one [[booleanConstant]] renders, which folds a constant.
    * `None` for a type that is not a number.
    */
  private def booleanNumerals(to: SQLType): Option[BooleanNumerals] = to match {
    case SQLTypes.Numeric | SQLTypes.Int => Some(BooleanNumerals("1", "0", None))
    case SQLTypes.BigInt                 => Some(BooleanNumerals("1L", "0L", None))
    case SQLTypes.Double                 => Some(BooleanNumerals("1.0", "0.0", None))
    case SQLTypes.Real                   => Some(BooleanNumerals("1.0f", "0.0f", None))
    case SQLTypes.SmallInt               => Some(BooleanNumerals("1", "0", Some("(short)")))
    case SQLTypes.TinyInt                => Some(BooleanNumerals("1", "0", Some("(byte)")))
    case _                               => None
  }

  /** A boolean CONSTANT as a number of type `to` -- `1L` / `0L` for a BIGINT -- or `None` for a
    * type that is not a number.
    *
    * 🔴 Not `coerce`'s `(true ? 1L : 0L)`: Elasticsearch 6.8's Painless refuses a conditional whose
    * condition is a constant ("Extraneous conditional statement"), so a simple `CASE b WHEN '1'`
    * (or `WHEN TRUE`) failed to compile there.
    */
  private[sql] def booleanConstant(value: Boolean, to: SQLType): Option[String] =
    booleanNumerals(to).map { case BooleanNumerals(one, zero, narrowing) =>
      s"${narrowing.getOrElse("")}${if (value) one else zero}"
    }

  def canConvert(from: SQLType, to: SQLType): Boolean = {

    // 1. Identity
    if (from.typeId == to.typeId) return true

    // 2. ANY / NULL
    if (to.isInstanceOf[SQLAny]) return true
    if (from.isInstanceOf[SQLNull]) return true

    // 3. Numerics
    (numericRankOf(from), numericRankOf(to)) match {
      case (Some(r1), Some(r2)) =>
        return r1 <= r2 // expansion only
      case _ =>
    }

    // 4. Literals (VARCHAR, CHAR, TEXT, KEYWORD)
    if (from.isInstanceOf[SQLLiteral] && to.isInstanceOf[SQLLiteral])
      return true

    // 5. Booleans
    if (from.isInstanceOf[SQLBool] && to.isInstanceOf[SQLBool])
      return true

    // 6. Temporals
    if (from.isInstanceOf[SQLTemporal] && to.isInstanceOf[SQLTemporal])
      return true

    // 7. Arrays
    (from, to) match {
      case (f: SQLArray, t: SQLArray) =>
        canConvert(f.elementType, t.elementType)
      case _ =>
    }

    // 8. Structs
    (from, to) match {
      case (f: SQLStruct, t: SQLStruct) =>
        structConvertible(f, t)
      case _ =>
    }

    false
  }

  private def structConvertible(from: SQLStruct, to: SQLStruct): Boolean = {
    // TODO To be refined according to our definition of SQLStruct
    true
  }
}
