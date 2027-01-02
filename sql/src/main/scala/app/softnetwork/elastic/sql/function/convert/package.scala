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

import app.softnetwork.elastic.sql.{
  query,
  renderedTypeOf,
  Alias,
  ComparisonRule,
  DateMathRounding,
  Expr,
  Identifier,
  LiteralParam,
  PainlessContext,
  PainlessScript,
  TokenRegex,
  Updateable
}
import app.softnetwork.elastic.sql.`type`.{SQLLiteral, SQLType, SQLTypeUtils, SQLTypes}
import app.softnetwork.elastic.sql.function.cond.{
  functionsOf,
  Case,
  Coalesce,
  IsNotNull,
  IsNull,
  NullIf,
  NumericReducer
}
import app.softnetwork.elastic.sql.operator.math.ArithmeticExpression

package object convert {

  sealed trait Conversion extends TransformFunction[SQLType, SQLType] with DateMathRounding {
    override def toSQL(base: String): String = sql

    def value: PainlessScript
    def targetType: SQLType
    def safe: Boolean

    override def inputType: SQLType = value.baseType
    override def outputType: SQLType = targetType

    override def args: List[PainlessScript] = List.empty

    //override def nullable: Boolean = value.nullable

    override def painless(context: Option[PainlessContext] = None): String =
      if (perGroupTemporal(context)) perGroupTemporalOf(value.painless(context))
      else if (convertsDate(context)) dateAtMidnight(value.painless(context), context)
      else
        byRuntimeClass(value.painless(context), sourceType, context)
          .getOrElse(SQLTypeUtils.coerce(value, targetType, context))

    /** A conversion renders as an expression -- EXCEPT the one case `toPainless` below folds: an
      * un-typed (no schema) identifier narrowed to DATE or TIME gets `.toLocalDate()` /
      * `.toLocalTime()` appended to its parameter OBJECT. The default test reads `painless(None)`,
      * an expression, and said "never" -- so `CAST(x AS DATE) - INTERVAL 3 DAY` keyed to the raw
      * column, collapsed with a bare `x` in the same script, and `THEN x` returned `x - 3 days`
      * (issue #370, found by review). Same predicate as the fold, stated once.
      */
    override def foldsOntoOperand: Boolean =
      value.isInstanceOf[Identifier] && inputType == SQLTypes.Any &&
      (outputType == SQLTypes.Date || outputType == SQLTypes.Time)

    /** A conversion is the definition of PRODUCING a type: `CAST(d AS DATE)` renders a `LocalDate`
      * whatever its receiver was. Unconditional, and deliberately NOT restricted to DATE/TIME the
      * way `foldsOntoOperand` above is — `CAST(d AS TIMESTAMP)` produces a `ZonedDateTime` just as
      * definitely, it merely happens to coincide with a date column's own rendering (issue #384).
      */
    override def producesOutputJavaType: Boolean = true

    /** A SAFE conversion turns a non-null operand into a null when the conversion fails: the
      * hoisted local stays at its initial `null` and nothing throws. That is a nullability source
      * the raw column parameter does not carry, and `FunctionN.painless` guards on it (issue #382).
      * A plain `CAST` throws instead, so it does not qualify.
      */
    override def rendersNullOnFailure: Boolean = safe

    override def toPainless(base: String, idx: Int, context: Option[PainlessContext]): String = {
      val date = convertsDate(context)
      context match {
        case Some(ctx) if !date =>
          // 🔴 A receiver that ALREADY renders a `LocalDate` must not be narrowed again (issue
          // #370, found by review). A comparison against a DATE literal appends `.toLocalDate()`
          // to the column's parameter object before this chain renders; re-coercing it as
          // TIMESTAMP -> DATE emitted `param1.toInstant()…` onto a `LocalDate` and failed the
          // shard -- for the plain BI filter `CAST(d AS DATE) = CAST('2025-01-05' AS DATE)` on
          // `main` already (the old interval fold DISCARDED this coercion, which is the only
          // reason `CAST(d AS DATE) - INTERVAL 3 DAY = …` worked there). The receiver is what
          // its parameter's methods have rendered it into -- `rendersLocalDate`, the same rule
          // `DateTrunc` reads -- and when it is already the target, the conversion is identity.
          // ...and the same for TIME: `CAST(ts AS TIME) + INTERVAL 1 HOUR > CAST('07:00:00' AS
          // TIME)` was right on `main` for the same accidental reason and re-narrowed a
          // `LocalTime` here (review).
          val receiver = ctx.find(base)
          if (outputType == SQLTypes.Date && receiver.exists(_.rendersLocalDate)) return base
          if (outputType == SQLTypes.Time && receiver.exists(_.rendersLocalTime)) return base
          value match {
            case _: Identifier =>
              inputType match {
                case SQLTypes.Any =>
                  ctx.find(base) match {
                    case Some(identifier) =>
                      outputType match {
                        case SQLTypes.Date =>
                          identifier.addPainlessMethod(".toLocalDate()")
                        case SQLTypes.Time =>
                          identifier.addPainlessMethod(".toLocalTime()")
                        case _ => // do nothing
                      }
                    case _ => // do nothing
                  }
                case _ => // do nothing
              }
            case _ => // do nothing
          }
        case _ => // do nothing
      }
      if (perGroupTemporal(context)) return perGroupTemporalOf(base)
      val from = sourceType
      // a SAFE conversion of a text to a DATE, a TIME or a date-time: its parse is the one
      // conversion that is otherwise a parameter of the script, which runs before the `try`
      val textInTry = safe && SQLTypeUtils.readsTextAsTemporal(from, targetType)

      /** The operand, rendered `operand`, converted to the target. */
      def converted(operand: String, nullable: Boolean): String =
        if (textInTry)
          SQLTypeUtils.textToTemporal(operand, targetType, nullable, context, safe = true)
        else
          // to a text type, the operand prints by the type it REPORTS (story TF-1c, DS-4)
          SQLTypeUtils.coerceOperand(value, operand, from, targetType, nullable, context)
      lazy val ofItsClass = byRuntimeClass(base, from, context)
      val ret =
        if (date) dateAtMidnight(base, context)
        else if (ofItsClass.isDefined) ofItsClass.get
        else if (caseOperand(context)) {
          // 🔴 A CASE renders an unparenthesised `p ? a : b`: the conversion appended to it
          // converted the ELSE branch only, and `String.valueOf(…)` around it answered the text
          // "null" for its NULL rows. In a query it is converted as ONE value, bound once and
          // guarded, every branch alike; a conversion that leaves it alone keeps its bytes.
          val operand = SQLTypeUtils.asOneValue(base)
          val one = converted(operand, nullable = true)
          if (one == operand) base else one
        } else converted(base, sourceNullable(context))
      val bloc = ret.startsWith("{") && ret.endsWith("}")
      val retWithBrackets = if (bloc) ret else s"{ $ret }"
      if (!safe) ret
      else
        context match {
          // 🔴 Issue #367 — a safe cast is a `try`/`catch` STATEMENT, because Painless has no
          // expression-level try. As the tail of a whole script that is fine (a `script_fields`
          // projection of `TRY_CAST(num AS INT)` returns 6/9/12 on real ES 8.18), but an OPERAND
          // cannot host a statement: once a predicate stopped dropping the conversion, `WHERE
          // TRY_CAST(num AS INT) = 6` emitted `def left1 = try { … };` and Elasticsearch answered
          // `script_exception: compile error`. With a context the statements are hoisted into the
          // script PROLOGUE and the operand is a plain name, so EVERY venue gets an expression.
          //
          // ⚠️ `return null` cannot travel to the prologue — it would leave the whole script — so
          // the hoisted form leaves the local at its initial `null`, which is the same answer for
          // every consumer: a failed safe cast is NULL.
          //
          // 🔴 THE BOUNDARY IS "IS THERE A PROLOGUE", AND NOTHING ELSE (issue #382).
          //
          // A context-free rendering keeps the statement form byte-for-byte: there is nowhere to
          // hoist to, it is only ever the tail of a whole script, and `ConversionTargetTypeSpec` /
          // `NarrowingCastSpec` pin it. Every CONTEXT has a prologue, so every context hoists.
          //
          // ⚠️ #367 restricted this to QUERY on the ground that a PROCESSOR (ingest) or TRANSFORM
          // (materialized-view) script is PERSISTED and diffed — `ScriptProcessor.source` is read
          // back from `_meta` and compared — so "nothing is gained by moving those bytes". That
          // argument expired with #382: it held only while a safe cast in a computed column was
          // broken anyway, and #382 is the repair. No stored processor can churn under this change,
          // because a table whose computed column used `TRY_CAST` could never be CREATED — the
          // assignment landed inside the `catch` and Elasticsearch answered `compile error`.
          case Some(ctx) if !bloc =>
            def hoisted(name: String): String =
              s"def $name = null; try { $name = $ret; } catch (Exception e) {} "
            // the parse of a text runs once per document however often the script reads it, as the
            // parameter a plain `CAST` binds does
            if (textInTry) ctx.bindLocalOnce("safe", ret)(hoisted)
            else ctx.bindLocalWith("safe")(hoisted)
          case _ => s"try $retWithBrackets catch (Exception e) { return null; }"
        }
    }

    /** The arithmetic this conversion converts, when its operand IS one: `(n + x)::BIGINT`, whose
      * operand is the nameless identifier carrying that one arithmetic.
      */
    private def arithmetic: Option[ArithmeticExpression] = value match {
      case a: ArithmeticExpression => Some(a)
      case i: Identifier if i.name.trim.isEmpty =>
        i.functions match {
          case (a: ArithmeticExpression) :: Nil => Some(a)
          case _                                => None
        }
      case _ => None
    }

    /** The type the conversion converts FROM: what an arithmetic operand COMPUTES (its own type,
      * which a cast no longer overwrites -- `ArithmeticExpression.cast`), or the operand's type.
      *
      * 🔴 The nameless identifier around an arithmetic folds its chain from the arithmetic's INPUT
      * type, so it answered NUMERIC for `(n + x)`, and `NUMERIC -> BIGINT` has no conversion arm:
      * the cast was silently ignored (`(n + x)::BIGINT` answered 3.25 on main).
      *
      * 🔴 A resolved column answers its own type whatever function it wears: over a TEXT column, a
      * date or a number a function made of the text is converted from what it is ([[madeOfText]]).
      * To a text, the operand prints by the type it reports whatever this answers
      * (`SQLTypeUtils.coerceOperand`).
      */
    private def sourceType: SQLType =
      arithmetic.map(_.out).orElse(madeOfText).getOrElse(value.baseType)

    /** What the functions of the operand make of a TEXT column -- or, in a query, a temporal they
      * make of a NUMBER (`CAST(DATE_ADD(CAST(n AS TIMESTAMP), INTERVAL 1 DAY) AS DATE)`, which has
      * no conversion from a number and came out as the date-time) -- when it is a value this
      * conversion converts: a number, a boolean, a temporal. Read as a text, `CAST(DATE_PARSE(s, …)
      * AS TIMESTAMP)` and `CAST(CAST(s AS INT) AS DOUBLE)` fail on every row, and a `TRY_CAST`
      * answers NULL for every row. `None` for the text itself, whatever text type a function gives
      * it (`CAST(CAST(s AS CHAR(10)) AS INT)`, `CAST(TRIM(s) AS INT)`), and for a conversion SQL
      * does not have (a date to an INT), which fails as a text that spells no such value does.
      *
      * 🔴 A temporal is TEMPORAL, converted from the class its value HAS ([[byRuntimeClass]]),
      * never from the type the function declares: `DATE_ADD` declares a DATE and answers what it is
      * applied to, `DATETIME_PARSE` a DATETIME and answers a zoned date-time, `DATE_PARSE` a DATE
      * and answers a zoned date-time in an ingest processor.
      */
    private def madeOfText: Option[SQLType] =
      value match {
        case i: Identifier
            if i.functions.nonEmpty && !targetType.isInstanceOf[SQLLiteral] &&
              (i.baseType.isText ||
              // a column: with none, the type is the one this conversion makes (`CAST(NOW() AS
              // BIGINT)`)
              (i.name.trim.nonEmpty && i.baseType.isNumber && convertedType.isTemporal &&
              !SQLTypeUtils.rendersOutsideQuery)) =>
          convertedType match {
            case made if made.isTemporal =>
              if (
                targetType == SQLTypes.Time &&
                SQLTypeUtils.chainRendered(i.functions) == SQLTypes.Time
              ) Some(SQLTypes.Time)
              else if (SQLTypeUtils.convertsByRuntimeClass(targetType)) Some(SQLTypes.Temporal)
              else None
            case made if made.isBoolean || (made.isNumber && targetType != SQLTypes.Time) =>
              Some(made)
            case _ => None
          }
        case _ => None
      }

    /** The conversion of a temporal whose class only its value says (`from` TEMPORAL), `rendered`:
      * of what a function made of a text, to every temporal type and in every context; of any other
      * operand, `SQLTypeUtils.temporalByRuntimeClass`. Per group, a metric has no such class.
      */
    private def byRuntimeClass(
      rendered: => String,
      from: SQLType,
      context: Option[PainlessContext]
    ): Option[String] =
      if (from != SQLTypes.Temporal) None
      else if (!value.hasAggregation && madeOfText.isDefined)
        Some(SQLTypeUtils.byRuntimeClass(rendered, targetType, context))
      else SQLTypeUtils.temporalByRuntimeClass(rendered, targetType, context)

    /** 🔴 A DATE converted to a BIGINT is the epoch milliseconds of its UTC midnight, and to a TIME
      * that midnight (`00:00:00`), whatever renders the DATE: a cast to DATE, `CURRENT_DATE`, a
      * DATE literal, `LAST_DAY`, or a CASE, COALESCE, NULLIF, GREATEST or LEAST that answers a
      * DATE.
      *
      * Neither conversion had an arm, so the `LocalDate` answered itself under a BIGINT / TIME
      * label (`CAST(CURRENT_DATE AS BIGINT)`), or the conversion from the operand's column type
      * called `toInstant()` on it and failed the shard (`CAST(CAST(ts AS DATE) AS BIGINT)`, and a
      * DATE conditional under a cast to BIGINT or TIME).
      *
      * A DATE column is not one of these: it renders its doc value, an instant, and keeps the
      * TIMESTAMP conversions (`CAST(d AS BIGINT)` is that instant's epoch milliseconds).
      *
      * In a query only ([[SQLTypeUtils.convertsArms]]): an ingest processor and a transform keep
      * their bytes.
      */
    private def convertsDate(context: Option[PainlessContext]): Boolean =
      (targetType == SQLTypes.BigInt || targetType == SQLTypes.Time) &&
      SQLTypeUtils.convertsArms(context) && rendersDate

    /** Does the operand render a DATE, a `java.time.LocalDate`?
      *
      * Read from the operand's own chain (`SQLTypeUtils.chainRendered`, the one derivation the
      * time-of-day parts and a sub-day interval read too), never from its `out` nor its `baseType`:
      * this conversion's constructor sets the operand's `out` to the TARGET
      * (`value.cast(targetType)`), and a schema-resolved operand's `baseType` is its column's type
      * whatever function it wears. A conditional counts once it converts every arm it answers to
      * the type it reports (`SQLTypeUtils.armsAnswer`, its own decision): arms with no common type,
      * or of a type still unknown (no schema, `date_nanos`), are left as they render, and the cast
      * keeps its conversion. A bare column renders its doc value.
      */
    private def rendersDate: Boolean =
      value match {
        case i: Identifier if !i.isAggregation =>
          SQLTypeUtils.chainRendered(i.functions) == SQLTypes.Date
        case _ => false
      }

    /** The conversion of the DATE `rendered` ([[convertsDate]]), as ONE value
      * (`SQLTypeUtils.asOneValue`), bound once and guarded here. A DATE conditional answers NULL
      * without being `nullable` (`CASE WHEN … THEN NULL ELSE CAST(d AS DATE) END`), and a method
      * appended to an unparenthesised `p ? a : b` converts `b` only.
      */
    private def dateAtMidnight(rendered: String, context: Option[PainlessContext]): String = {
      val operand = SQLTypeUtils.asOneValue(rendered)
      val date = context.flatMap(_.addParam(LiteralParam(operand))).getOrElse(operand)
      val midnight = s"$date.atStartOfDay(ZoneId.of('Z'))"
      if (targetType == SQLTypes.BigInt)
        s"($date != null ? (def)($midnight.toInstant().toEpochMilli()) : null)"
      else s"($date != null ? $midnight.toLocalTime() : null)"
    }

    /** A temporal converted PER GROUP to a `DATE` or a `TIMESTAMP`, as in `(MAX(d) + 1)::DATE` or
      * `GREATEST(MAX(d), MAX(d2))::TIMESTAMP`.
      *
      * Per group (no context: a `bucket_script`, a `bucket_selector`, and the per-group calculation
      * a view's pivot runs, `SingleSearch.transformBucketScripts`, which is the same rendering)
      * there is no document, and a temporal is the number of milliseconds Elasticsearch stores a
      * `date` in: the metric it computed (`MAX(d)`) or a date calculation over it, handed back in
      * milliseconds (`ArithmeticExpression.dateArithmeticPainless`), which is also what a
      * `bucket_script` must return. The document-level conversion renders a `java.time` value
      * instead (`.toInstant()…toLocalDate()`), and Elasticsearch failed the search on the number:
      * `member method [double, toInstant/0] not found`. Converted in milliseconds, a `DATE` is the
      * start of its UTC day (DuckDB's `CAST(TIMESTAMP AS DATE)` keeps the date part) and a
      * `TIMESTAMP` the instant itself (a `DATE` is already its day's start).
      */
    private def perGroupTemporal(context: Option[PainlessContext]): Boolean =
      context.isEmpty && value.hasAggregation && sourceType.isTemporal &&
      (targetType == SQLTypes.Date || targetType == SQLTypes.Timestamp ||
      targetType == SQLTypes.DateTime)

    /** [[perGroupTemporal]]'s conversion of the per-group value `base`, in milliseconds. */
    private def perGroupTemporalOf(base: String): String =
      if (targetType == SQLTypes.Date) s"(Math.floor($base / 86400000.0) * 86400000.0)" else base

    /** Is the operand a CASE, converted in a query as one value under one NULL guard
      * ([[toPainless]])? A CASE answers NULL without being `nullable` (`CASE WHEN … THEN NULL ELSE
      * CAST(d AS DATE) END`, a CASE with no ELSE), so the guard does not ask.
      */
    private def caseOperand(context: Option[PainlessContext]): Boolean =
      SQLTypeUtils.convertsArms(context) && (value match {
        case i: Identifier if i.name.trim.isEmpty =>
          i.functions.headOption.exists(_.isInstanceOf[Case])
        case _ => false
      })

    /** Is the operand `ISNULL(…)` or `ISNOTNULL(…)`? */
    private def nullTest(operand: Identifier): Boolean =
      operand.functions.headOption.exists {
        case _: IsNull | _: IsNotNull => true
        case _                        => false
      }

    /** Can the value converted be NULL? Asked of the chain's innermost PRODUCER: the nameless
      * identifier around an arithmetic or a function answers `false` whatever its operands hold, so
      * the conversion was emitted unguarded -- `((long) <null>)` failed with `Cannot cast null to a
      * primitive type`, `Double.parseDouble(<null>)` with a null pointer, `String.valueOf(<null>)`
      * answered the text "null", and `<null> != 0` answered TRUE. Guarded, the value is bound once
      * and the conversion applies to it when it is not NULL (`SQLTypeUtils.coerce`'s nullable
      * form): `(v == null ? null : conversion)`.
      */
    private def sourceNullable(context: Option[PainlessContext]): Boolean =
      // a failed safe conversion inside the operand is a NULL whatever the operand reads
      value.nullable || argRendersNullOnFailure(value) || (value match {
        case i: Identifier if i.name.trim.isEmpty =>
          i.functions.lastOption.exists {
            case a: ArithmeticExpression => a.nullable
            // a conditional answers NULL, and it renders as a name or an expression of its own
            // (`NULLIF(ts, NULL)` is `ts`), which the conversion must guard -- in a query
            case c @ (_: Coalesce | _: NullIf | _: NumericReducer)
                if !SQLTypeUtils.rendersOutsideQuery =>
              c.nullable
            // ... and so does a call for a NULL argument (`REPLACE(s, ',', '.')`, `LENGTH(s)`; never
            // `CONCAT`), and a CASE whatever its arms are ([[caseOperand]]); a null test of one is
            // never NULL
            case f: FunctionN[_, _] if SQLTypeUtils.convertsArms(context) && !nullTest(i) =>
              f.isInstanceOf[Case] || f.checkIfNullable
            case _ => false
          }
        case a: ArithmeticExpression => a.nullable
        case _                       => false
      })

    override def roundingScript: Option[String] = DateMathRounding(targetType)

    override def dateMathScript: Boolean = isTemporal

    /** A NUMBER converted to a DATE is refused by name, as PostgreSQL refuses it (`cannot cast type
      * integer to date`) -- `(d - d2)::DATE`, `CAST(n AS DATE)`, `CAST(YEAR(d) AS DATE)`. A number
      * is no date, and no conversion makes it one: the number used to pass through unconverted
      * under a DATE label (`(d - d2)::DATE` answered -1, 2 and 0).
      *
      * Decided on what the operand RENDERS ([[convertedType]]): `YEAR(d)` is a number although its
      * column is a date. Asked once the column types are known, like every type rule; an operand
      * whose type is still unknown is accepted. A number cast to a TIMESTAMP keeps core's
      * epoch-millisecond conversion.
      *
      * A BOOLEAN converted to a DATE, a TIME or a TIMESTAMP is refused too, in every scope, as
      * DuckDB refuses it (lead ruling R-110, SCHEMA-5b): no conversion makes a boolean a temporal,
      * and the value used to pass through unconverted under the temporal's label (`CAST(b AS DATE)`
      * answered `true`), or to fail on every row once its text was parsed (`CAST(COALESCE(b,
      * 'true') AS DATE)`).
      */
    override def typeError: Option[String] =
      targetType match {
        case SQLTypes.Date | SQLTypes.Time | SQLTypes.Timestamp | SQLTypes.DateTime
            if convertedType == SQLTypes.Boolean =>
          Some(
            s"Type mismatch: cannot cast BOOLEAN to ${targetType.typeId} in expression: $sql; a " +
            "boolean is not a date or a time"
          )
        case SQLTypes.Date =>
          val source = convertedType
          if (!source.isNumber) None
          else
            Some(
              s"Type mismatch: cannot cast ${source.typeId} to DATE in expression: $sql; a number " +
              "is not a date: add a number of days to a date instead"
            )
        case _ => None
      }

    /** The type of the value converted, as it renders: its outermost function's own type -- never
      * that function's `out`, which this conversion's constructor sets to the TARGET type
      * (`value.cast(targetType)`), so that `CAST(1 AS DATE)` and `CAST(YEAR(d) AS DATE)` would read
      * as dates -- an aggregate's metric, or the column's type.
      */
    private def convertedType: SQLType = value match {
      case i: Identifier if !i.isAggregation && i.functions.nonEmpty => i.functions.head.baseType
      case other                                                     => renderedTypeOf(other)
    }
  }

  /** Every conversion type error in an expression ([[Conversion.typeError]]), wherever a conversion
    * sits in it -- the walk a computed column's resolved table asks, as it asks the date-arithmetic
    * rules (`ArithmeticExpression.typeErrorsOf`).
    */
  def typeErrorsOf(chain: FunctionChain): Seq[String] =
    functionsOf(chain).collect { case c: Conversion => c }.flatMap(_.typeError).distinct

  case object Cast extends Expr("CAST") with TokenRegex

  case object TryCast extends Expr("TRY_CAST") with TokenRegex {
    override def words: List[String] = List(sql, "SAFE_CAST")
  }

  case class Cast(
    value: PainlessScript,
    targetType: SQLType,
    as: Boolean = true,
    safe: Boolean = false
  ) extends Conversion {
    override def sql: String = {
      val ret = s"${value.sql} ${if (as) s"$Alias " else ""}$targetType"
      if (safe) s"$TryCast($ret)"
      else s"$Cast($ret)"
    }
    // a literal converts itself to the type it is cast to, and a text to a date is then a parameter
    // of the script, which runs before the `try`: under a TRY_CAST it stays the text it is, which
    // the conversion reads
    if (!safe || ComparisonRule.stringLiteral(value).isEmpty) value.cast(targetType)

    override def update(request: query.SingleSearch): Conversion = {
      value match {
        case updatable: Updateable =>
          this.copy(value = updatable.update(request).asInstanceOf[PainlessScript])
        case _ => this
      }
    }
  }

  case object CastOperator extends Expr("\\:\\:") with TokenRegex

  case class CastOperator(value: PainlessScript, targetType: SQLType) extends Conversion {
    override def sql: String = s"${value.sql}::$targetType"

    override def safe: Boolean = false

    value.cast(targetType)

    override def update(request: query.SingleSearch): CastOperator = {
      value match {
        case updatable: Updateable =>
          this.copy(value = updatable.update(request).asInstanceOf[PainlessScript])
        case _ => this
      }
    }
  }

  case object Convert extends Expr("CONVERT") with TokenRegex

  case class Convert(value: PainlessScript, targetType: SQLType, transactSql: Boolean = false)
      extends Conversion {
    override def sql: String = {
      if (transactSql) s"$Convert($targetType, ${value.sql})"
      else s"$Convert(${value.sql}, $targetType)"
    }

    override def safe: Boolean = false

    value.cast(targetType)

    override def update(request: query.SingleSearch): Convert = {
      value match {
        case updatable: Updateable =>
          this.copy(value = updatable.update(request).asInstanceOf[PainlessScript])
        case _ => this
      }
    }
  }
}
