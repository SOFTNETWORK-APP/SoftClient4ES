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

import app.softnetwork.elastic.sql.`type`.{SQLType, SQLTypeUtils, SQLTypes}
import app.softnetwork.elastic.sql.function.aggregate.AggregateFunction
import app.softnetwork.elastic.sql.function.time.CurrentFunction
import app.softnetwork.elastic.sql.operator.math.ArithmeticExpression
import app.softnetwork.elastic.sql.parser.Validator
import app.softnetwork.elastic.sql.query.{NestedElement, SingleSearch}

package object function {

  trait Function extends TokenRegex {
    def toSQL(base: String): String = if (base.nonEmpty) s"$sql($base)" else sql
    def applyType(in: SQLType): SQLType = out
    private[this] var _expr: Token = Null
    def expr_=(e: Token): Unit = {
      _expr = e
    }
    def expr: Token = _expr
    override def nullable: Boolean = expr.nullable
    def functionNestedElement: Option[NestedElement] = None
    def dependencies: Seq[Identifier] = FunctionUtils.funIdentifiers(this).filterNot(_.name.isEmpty)
    def usesCurrentTimeFunction: Boolean = this match {
      case _: CurrentFunction => true
      case _                  => false
    }

    /** Can this function turn a NON-null operand into a null (issue #382, the lead's Ruling B)?
      *
      * Only a SAFE conversion does: `TRY_CAST` / `SAFE_CAST` hoist `def safe1 = null; try { safe1
      * = …; } catch (Exception e) {}` into the prologue, so the value the call reads is null
      * exactly when the conversion FAILED — while the column it came from is perfectly non-null.
      * Every other function either propagates its operand's null or throws.
      *
      * Declared HERE rather than pattern-matched on `convert.Conversion` in [[FunctionN.painless]]:
      * the package object that hosts `FunctionN` is the PARENT of `function.convert`, and a parent
      * reaching into a child for a type test is the kind of coupling that gets copied. The one
      * implementor overrides it with its own `safe` flag.
      */
    def rendersNullOnFailure: Boolean = false
  }

  /** A function whose whole-number width date arithmetic reads in a QUERY only: `DATEDIFF` (its
    * BIGINT) and `ROUND` (its operand's whole type). Outside a query -- an ingest processor, a
    * transform -- `ArithmeticExpression` reads such an operand as the NUMERIC these functions
    * declared before they reported a width: a fractional number of days.
    *
    * 🔴 The ALTER-churn rule (`SQLTypeUtils.convertsArms`): a processor's source is persisted and
    * diffed, and `d + DATEDIFF(d, d2)` moved from `Math.round(lv1 * 86400000.0)` to `lv1 *
    * 86400000L`, the same value for a whole number of days, so `ALTER` would re-create a processor
    * nobody changed. Only the date-arithmetic reading is held back: `reportedType` itself answers
    * the width in every scope, so a quoted number beside these functions is still the whole number
    * it rounds to in a processor (R-54).
    */
  trait WholeDaysInQueryOnly extends Function

  trait FunctionWithIdentifier extends Function with Updateable {
    def identifier: Identifier

    override def functionNestedElement: Option[NestedElement] =
      identifier.nestedElement.orElse(identifier.functionNestedElement)

    override def shouldBeScripted: Boolean = identifier.shouldBeScripted
  }

  trait FunctionWithValue[+T] extends Function with TokenValue {
    def value: T
  }

  object FunctionUtils {
    def aggregateAndTransformFunctions(
      chain: FunctionChain
    ): (List[Function], List[Function]) = {
      chain.functions.partition {
        case _: AggregateFunction => true
        case _                    => false
      }
    }

    def transformFunctions(chain: FunctionChain): List[Function] = {
      aggregateAndTransformFunctions(chain)._2
    }

    def aggregateFunctions(
      fun: Function,
      acc: Seq[AggregateFunction] = Seq.empty
    ): Seq[AggregateFunction] = {
      fun match {
        case fwi: FunctionWithIdentifier => aggregateFunctions(fwi.identifier, acc)
        case fc: FunctionChain =>
          fc.functions.foldLeft(acc) {
            case (innerAcc, af: AggregateFunction) => innerAcc :+ af
            case (innerAcc, i: FunctionWithIdentifier) =>
              aggregateFunctions(i.identifier, innerAcc)
            case (innerAcc, fc: FunctionChain)          => aggregateFunctions(fc, innerAcc)
            case (innerAcc, b: BinaryFunction[_, _, _]) => aggregateFunctions(b, innerAcc)
            case (innerAcc, _)                          => innerAcc
          }
        case b: BinaryFunction[_, _, _] =>
          val leftAcc = b.left match {
            case f: Function => aggregateFunctions(f, acc)
            case _           => acc
          }
          b.right match {
            case f: Function => aggregateFunctions(f, leftAcc)
            case _           => leftAcc
          }
        case _ => acc
      }
    }

    def funIdentifiers(
      fun: Function,
      acc: Seq[Identifier] = Seq.empty
    ): Seq[Identifier] = {
      fun match {
        case id: Identifier =>
          id.functions.foldLeft(acc :+ id) { case (innerAcc, fun: Function) =>
            funIdentifiers(fun, innerAcc)
          }
        case fn: FunctionN[_, _] =>
          fn.args
            .collect { case f: Function =>
              f
            }
            .foldLeft(acc) { (innerAcc, f) =>
              funIdentifiers(f, innerAcc)
            }
        case fc: FunctionChain =>
          fc.functions.foldLeft(acc) { case (innerAcc, fun: Function) =>
            funIdentifiers(fun, innerAcc)
          }
        case fwi: FunctionWithIdentifier => funIdentifiers(fwi.identifier, acc :+ fwi.identifier)
        case _                           => acc
      }
    }
  }

  trait FunctionChain extends Function {
    def functions: List[Function]

    override def validate(): Either[String, Unit] = {
      if (aggregations.size > 1) {
        Left("Only one aggregation function is allowed in a function chain")
      } else if (aggregations.size == 1 && !functions.head.isInstanceOf[AggregateFunction]) {
        Left("Aggregation function must be the first function in the chain")
      } else {
        Validator.validateChain(functions)
      }
    }

    override def toSQL(base: String): String =
      functions.reverse.foldLeft(base)((expr, fun) => {
        fun.toSQL(expr)
      })

    override def system: Boolean = functions.lastOption.exists(_.system)

    def applyTo(expr: Token): Unit = {
      this.expr = expr
      functions.reverse.foldLeft(expr) { (currentExpr, fun) =>
        fun.expr = currentExpr
        fun
      }
    }

    private[this] lazy val aggregations = functions.collect { case af: AggregateFunction =>
      af
    }

    lazy val aggregateFunction: Option[AggregateFunction] = aggregations.headOption

    override def isAggregation: Boolean = aggregateFunction.isDefined

    override def hasAggregation: Boolean = functions.exists(_.hasAggregation)

    override def in: SQLType = functions.lastOption.map(_.in).getOrElse(super.in)

    override def baseType: SQLType = {
      val baseType = functions.lastOption.map(_.in).getOrElse(super.baseType)
      functions.reverse.foldLeft(baseType) { (currentType, fun) =>
        fun.applyType(currentType)
      }
    }

    def arithmetic: Boolean = functions.nonEmpty && functions.forall {
      case _: ArithmeticExpression => true
      case _                       => false
    }

    override def cast(targetType: SQLType): SQLType = {
      functions.headOption match {
        case Some(f) =>
          f.cast(targetType)
        case None =>
          this.baseType
      }
    }

    def find(function: Function): Option[Function] = {
      functions.find(_ == function)
    }

    def contains(function: Function): Boolean = {
      functions.contains(function)
    }

    def indexOf(function: Function): Int = {
      functions.indexOf(function)
    }

    def updateFunctions(request: SingleSearch): List[Function] = {
      functions.map {
        case f: Updateable =>
          f.update(request).asInstanceOf[Function]
        case f => f
      }
    }

    override def shouldBeScripted: Boolean = functions.exists(_.shouldBeScripted)

    /** 🔴 ARGUMENTS as well as the chain's own functions (issue #382, found by review). A safe cast
      * one `FunctionN` deeper -- `CONCAT(NULLIF(TRY_CAST(s AS BIGINT), 0), 'x')`,
      * `ABS(GREATEST(TRY_CAST(s AS BIGINT), 1))` -- is not in `functions`, so the null guard that
      * Ruling B added stood down and the failure reached the call exactly as it did before the
      * ruling: the literal text `"nullx"` stored for the string family, and an NPE that
      * `ignore_failure` swallows into an ABSENT column for the numeric one. The same shape
      * `ConditionalOp.functionsOf` already walks for the post-resolution rules.
      */
    override def rendersNullOnFailure: Boolean =
      functions.exists {
        case n: FunctionN[_, _] =>
          n.rendersNullOnFailure || n.args.exists {
            case c: FunctionChain => c.rendersNullOnFailure
            case f: Function      => f.rendersNullOnFailure
            case _                => false
          }
        case f => f.rendersNullOnFailure
      }

    override def functionNestedElement: Option[NestedElement] =
      functions.flatMap(_.functionNestedElement).headOption

    override def usesCurrentTimeFunction: Boolean = {
      functions.exists { _.usesCurrentTimeFunction }
    }

    override lazy val dependencies: Seq[Identifier] = functions
      .foldLeft(Seq.empty[Identifier]) { case (acc, fun) =>
        acc ++ FunctionUtils.funIdentifiers(fun)
      }
      .filterNot(_.name.isEmpty)
  }

  object FunctionN {

    /** Is `rendered` a bare Painless identifier, i.e. something a `== null` may be written against?
      * Used by the null guard (issue #382) to decline a rendered EXPRESSION.
      */
    private[function] def isName(rendered: String): Boolean =
      rendered.nonEmpty && (rendered.charAt(0).isLetter || rendered.charAt(0) == '_') &&
      rendered.forall(c => c.isLetterOrDigit || c == '_')
  }

  /** Does an ARGUMENT render `null` when its own conversion fails, however deeply it sits?
    *
    * A `PainlessScript` is not necessarily a `Function`, and a safe cast may be nested inside a
    * further `FunctionN`, so both shapes are asked. `FunctionChain.rendersNullOnFailure` does the
    * descent for a chain; this covers the bare cases at an argument position.
    *
    * ⚠️ A package-level function, NOT a member of [[FunctionN]]: as a trait member it is mixed into
    * every implementor and scalac 2.13.16 fails with `AssertionError: List(object
    * package$FunctionN, object package$FunctionN)` during `mixin`. It needs no `this`, so nothing
    * is lost.
    */
  private[sql] def argRendersNullOnFailure(a: PainlessScript): Boolean = a match {
    case c: FunctionChain => c.rendersNullOnFailure
    case f: Function      => f.rendersNullOnFailure
    case _                => false
  }

  trait FunctionN[In <: SQLType, Out <: SQLType]
      extends Function
      with PainlessScript
      with Updateable {
    def fun: Option[PainlessScript] = None

    def args: List[PainlessScript]

    def argTypes: List[SQLType] = args.map(_.out)

    /** [[argTypes]] 's counterpart for [[PainlessScript.reportedType]]: each argument's REPORTED
      * type, so a function that derives its own from its arguments can do so without the runtime
      * collapse leaking in from the leaves.
      *
      * An argument is read as Painless reads it (SCHEMA-6 D7, `SQLTypeUtils.operandType`): an
      * `ARRAY<X>` column passed to a scalar function is one X element (`doc['f'].value`), so
      * `NULLIF(arr, 0)` over an `ARRAY<INT>` reports INT and its value is never wrapped in a list.
      */
    def reportedArgTypes: List[SQLType] =
      args.map(a => app.softnetwork.elastic.sql.`type`.SQLTypeUtils.operandType(a.reportedType))

    def argsSeparator: String = ", "

    def inputType: In
    def outputType: Out

    override def in: SQLType = inputType
    override def baseType: SQLType = outputType

    override def applyType(in: SQLType): SQLType = baseType

    override def sql: String =
      s"${fun.map(_.sql).getOrElse("")}(${args.map(_.sql).mkString(argsSeparator)})"

    override def toSQL(base: String): String = s"$base$sql"

    /** 🔴 `|| exists(argRendersNullOnFailure)` (issue #382, Ruling B, found by review). This
      * predicate GATES the whole null-guard block below, so asking only about `nullable` meant the
      * guard was never even attempted when NO argument was nullable -- and a failing safe cast over
      * a LITERAL or a NOT NULL column is exactly that case. `CONCAT(TRY_CAST('abc' AS BIGINT),
      * 'x')` stored the literal text `"nullx"`, and `ABS(TRY_CAST('abc' AS DOUBLE))` threw an NPE
      * that `ignore_failure` swallowed into an absent column, both AFTER the ruling that was meant
      * to close them. It fires only where a safe cast is present, which is the population the
      * ruling names.
      */
    def checkIfNullable: Boolean =
      args.exists(_.nullable) || args.exists(argRendersNullOnFailure)

    /** The Painless of the argument at `index` when this function renders it ITSELF, in place of
      * the conversion [[painless]] gives an argument with no parameter of its own (a literal) --
      * which, with a context, BINDS that conversion to `argTypes(index)` as a parameter of the
      * script, evaluated on every document. `None`, the default, leaves the argument to it.
      *
      * `NULLIF` renders this way a string literal it reads as a date or a timestamp: from its
      * READING, never through a per-document parse of the literal's text (see `NullIf`).
      */
    protected def ownArgumentPainless(
      index: Int,
      context: Option[PainlessContext]
    ): Option[String] =
      None

    /** Does this function COMPARE its arguments (`NULLIF`)? Then each is converted to the type the
      * two are compared in by the TYPING form, which reads no reported type: a side of a comparison
      * is no conversion to text (story TF-1c, A-6).
      */
    protected def comparesArguments: Boolean = false

    /** Does this function call a METHOD on its TEXT arguments, or pass them to one -- a string
      * function? Then, in an ingest processor, the SQL text of such an argument is bound ONCE to a
      * name (`SQLTypeUtils.processorText`), which the call reads, inside its NULL test where
      * [[guardsTextArguments]] (story TF-1c, D-TF-38).
      */
    protected def bindsTextArguments: Boolean = false

    /** Does this function answer NULL for a NULL text argument [[bindsTextArguments]] bound? Not
      * `CONCAT`, which skips it.
      */
    protected def guardsTextArguments: Boolean = bindsTextArguments

    /** The argument `a` at `index`, rendered and converted to `argTypes(index)`: the ONE rendering
      * of an argument with no parameter of its own, in the prologue and in the call alike (#292). A
      * conversion to text prints a temporal by the type it REPORTS (story TF-1c, DS-4), bound once
      * where [[bindsTextArguments]] (D-TF-38).
      */
    private[this] def argumentPainless(
      a: PainlessScript,
      index: Int,
      context: Option[PainlessContext]
    ): String = {
      val expr = a.painless(context)
      if (comparesArguments)
        SQLTypeUtils.coerce(expr, a.baseType, argTypes(index), nullable = false, context)
      else
        (if (bindsTextArguments)
           SQLTypeUtils.processorText(a, expr, a.baseType, argTypes(index), context)
         else None).getOrElse(
          SQLTypeUtils
            .coerceOperand(a, expr, a.baseType, argTypes(index), nullable = false, context)
        )
    }

    override def painless(context: Option[PainlessContext]): String =
      SQLTypeUtils.renderingIn(context)(functionPainless(context))

    private[this] def functionPainless(context: Option[PainlessContext]): String = {
      context match {
        case Some(ctx) =>
          args.foreach(arg => ctx.addParam(arg)) // ensure all args are added to the context
        case _ =>
      }

      val assignments =
        args.zipWithIndex
          .filter(_._1.nullable)
          .map { case (a, i) =>
            context
              .flatMap(ctx => ctx.get(a).map(_ => ""))
              .getOrElse(s"def arg$i = ${argumentPainless(a, i, context)};")
          }
          .mkString(" ")
          .trim

      val callArgs = args.zipWithIndex
        .map { case (a, i) =>
          (context match {
            case Some(ctx) =>
              ctx.get(a) match {
                case Some(paramName) =>
                  a match {
                    case chain: FunctionChain if chain.functions.nonEmpty =>
                      val ret = SQLTypeUtils
                        .coerce(
                          a,
                          in,
                          context
                        )
                      if (ret.startsWith(".")) {
                        // apply methods
                        ctx.find(paramName) match {
                          case Some(p) =>
                            p.addPainlessMethod(ret)
                          case _ =>
                        }
                        Option(paramName)
                      } else if (ret == paramName)
                        Option(paramName)
                      else {
                        ctx.addParam(LiteralParam(ret))
                      }
                    case identifier: Identifier =>
                      identifier.originalType match {
                        case SQLTypes.Any if !ctx.isProcessor =>
                          in match {
                            case SQLTypes.DateTime | SQLTypes.Timestamp =>
                              identifier.addPainlessMethod(painlessUtcZonedDateTime)
                            case SQLTypes.Date =>
                              identifier.addPainlessMethod(painlessUtcLocalDate)
                            case SQLTypes.Time =>
                              identifier.addPainlessMethod(painlessUtcLocalTime)
                            case _ =>
                          }
                          Option(paramName)
                        case SQLTypes.Any if ctx.isProcessor =>
                          in match {
                            // Every temporal target, not just two. `DATE_FORMAT` (input DATE) and
                            // the `Temporal`-input functions matched nothing here, so they got no
                            // coercion at all and formatted the raw JSON scalar.
                            case SQLTypes.Date | SQLTypes.Time | SQLTypes.DateTime |
                                SQLTypes.Timestamp | SQLTypes.Temporal =>
                              val param = SQLTypeUtils
                                .coerce(
                                  a,
                                  in,
                                  context
                                )
                              ctx.addParam(LiteralParam(param))
                            case _ => Option(paramName)
                          }
                        case _ => Option(paramName)
                      }
                    case _ =>
                      Option(paramName)
                  }
                case _ => None
              }
            case _ => None
          }).getOrElse {
            if (a.nullable) s"arg$i"
            else
              ownArgumentPainless(i, context).getOrElse(argumentPainless(a, i, context))
          }
        }

      /** 🔴 A SAFE cast is a nullability source the raw parameter does not carry (issue #382, the
        * lead's Ruling B), so the guard must also test the reference the CALL reads.
        *
        * `TRY_CAST(s AS BIGINT)` hoists its `try`/`catch` into the prologue and the call reads a
        * parameter derived from that local, which is NULL exactly when the conversion failed —
        * while `ctx.s` is non-null. Guarding only `ctx.s` let the null through, and MEASURED on
        * real Elasticsearch 8.18.3 over `s = 'abc'`:
        *
        *   - `CONCAT(TRY_CAST(s AS BIGINT), 'x')` stored the literal text `"nullx"` (Painless
        *     `String.valueOf(null)`) — a wrong VALUE, not an absent column;
        *   - `ABS`, `ROUND`, `SUBSTRING`, `TRIM`, `LOWER`, `REPLACE`, `LENGTH` over the same
        *     operand threw an NPE, which `ignore_failure: true` swallows — the column is absent by
        *     a swallowed exception rather than by a decision.
        *
        * The semantics chosen are the engine's OWN, not a third set: `CONCAT(s, 'x')` over a null
        * `s` already emits `(param1 == null) ? null : …` — ANSI, a NULL operand makes the whole
        * call NULL. A failed safe cast IS a null operand, so it answers the same way. (The dialects
        * that SKIP a null fragment were considered and rejected: this engine has one rule for a
        * null operand and a second one would have to be explained at every venue.)
        *
        * 🔴 The raw parameter is KEPT alongside it, and that is not belt-and-braces. A prologue
        * declaration is evaluated UNCONDITIONALLY, so a derived reference cannot stand in for its
        * source wherever the derivation itself would throw on a null — the ingest temporal base
        * (`param1 instanceof String ? LocalDate.parse(param1, …) : Instant.ofEpochMilli(param1)`)
        * is exactly that: it NPEs on a null `param1` before any guard is reached. Replacing the
        * reference rather than adding to it reddened `IngestTemporalSpec` and
        * `DateDocValueEmissionSpec` (measured), which is why the extra test is scoped to
        * `rendersNullOnFailure` and every other shape stays byte-identical.
        */
      val nullCheck =
        if (checkIfNullable) {
          // 🔴 `nullable || rendersNullOnFailure`, not `nullable` alone (issue #382, Ruling B).
          // A safe cast is a nullability source the OPERAND does not carry -- that is the whole
          // premise of the ruling -- so a non-nullable argument (a literal, a NOT NULL column)
          // was dropped here before anything could ask, and `CONCAT(TRY_CAST('abc' AS BIGINT),
          // 'x')` stored `"nullx"` exactly as it did before the fix.
          args.zipWithIndex
            .filter { case (a, _) => a.nullable || argRendersNullOnFailure(a) }
            .flatMap { case (a, i) =>
              val base = context.flatMap(ctx => ctx.get(a)).getOrElse(s"arg$i")
              // `callArgs(i)` is a NAME for a nullable argument -- a `paramN` the context minted
              // or the `argN` the context-free path declares -- so it can be compared with null.
              // Anything else (a rendered expression) is left to the raw parameter alone.
              val rendered = callArgs(i)
              val rendersNullOnFailure = argRendersNullOnFailure(a)
              val extra =
                if (rendersNullOnFailure && rendered != base && FunctionN.isName(rendered))
                  List(rendered)
                else Nil
              (base :: extra).map(ref => s"$ref == null")
            }
            .mkString(" || ")
        } else
          ""

      // a text argument bound once (`argumentPainless`, D-TF-38) is NULL where its operand is: the
      // call lands inside its NULL test, `(txt1 == null ? null : (def)(txt1.indexOf(…) + 1))`
      val boundTexts =
        if (guardsTextArguments) callArgs.map(_.trim).filter(SQLTypeUtils.boundText).distinct
        else Nil

      val painlessCall = {
        val call = toPainlessCall(callArgs, context)
        if (boundTexts.isEmpty) call
        else s"(${boundTexts.map(t => s"$t == null").mkString(" || ")} ? null : (def)($call))"
      }

      if (checkIfNullable) {
        if (assignments.nonEmpty)
          s"$assignments ($nullCheck) ? $nullValue : $painlessCall"
        else s"($nullCheck) ? $nullValue : $painlessCall"
      } else
        s"$painlessCall"
    }

    def toPainlessCall(callArgs: List[String], context: Option[PainlessContext]): String =
      if (callArgs.nonEmpty)
        s"${fun.map(_.painless(context)).getOrElse("")}(${callArgs.mkString(argsSeparator)})"
      else
        fun.map(_.painless(context)).getOrElse("")

    override def usesCurrentTimeFunction: Boolean = this.args.exists {
      case f: Function => f.usesCurrentTimeFunction
      case _           => false
    }
  }

  trait BinaryFunction[In1 <: SQLType, In2 <: SQLType, Out <: SQLType] extends FunctionN[In2, Out] {
    self: Function =>

    def left: PainlessScript
    def right: PainlessScript

    override def args: List[PainlessScript] = List(left, right)

    override def nullable: Boolean = left.nullable || right.nullable

    override def hasAggregation: Boolean = left.hasAggregation || right.hasAggregation

    override def shouldBeScripted: Boolean = true
  }

  trait TransformFunction[In <: SQLType, Out <: SQLType] extends FunctionN[In, Out] {

    /** Whether `toPainless` FOLDS this function onto its operand's parameter as a `.method(...)`
      * suffix (`addPainlessMethod`), as opposed to rendering an expression around the operand or
      * binding a parameter of its own. It is the same `startsWith(".")` test `toPainless` folds on,
      * taken context-free so it has no side effect; a function whose context-bearing rendering
      * decides differently overrides it at the site that knows (`DateTrunc` for `QUARTER`). Read by
      * `Identifier.foldedFunctions` to key parameter identity (issue #370).
      */
    def foldsOntoOperand: Boolean =
      scala.util.Try(painless(None)).toOption.exists(_.startsWith("."))

    /** Does this function's rendering PRODUCE a value of `outputType`'s own Java type, rather than
      * PRESERVING the Java type of the operand it is applied to? (issue #384)
      *
      * 🔴 This is NOT [[foldsOntoOperand]], and the two disagree in both directions — using that
      * one here was measured wrong at the design gate. `Conversion` OVERRIDES `foldsOntoOperand` to
      * TRUE on the no-schema path (a `CAST(d AS DATE)` folds `.toLocalDate()` onto the parameter)
      * while still replacing the type; `DATE_TRUNC … QUARTER` overrides it to FALSE while still
      * preserving it. `foldsOntoOperand` answers *how is this rendered*, which is what parameter
      * IDENTITY needs (#370). This answers *what does it render into*.
      *
      * The default is PRESERVE, and it is the honest default for the temporal family: every
      * adjuster in it returns its receiver's own type — `with(TemporalAdjusters…)`, `truncatedTo`,
      * `plus`, `withDayOfMonth` (#368's rule). So `DATE_ADD(ts, INTERVAL 1 DAY)` reports DATE as a
      * SQL type while rendering a `ZonedDateTime`, and only a function that says otherwise here
      * changes the answer.
      *
      * Read by `Identifier.renderedType`, which is what decides whether a comparison's two sides
      * need reconciling. Declaring it on the FUNCTION rather than deriving it at the call site is
      * #368's `TimeField.accessor` rule: the thing that knows owns the answer, so the next such
      * function gets it by construction instead of by someone remembering.
      */
    def producesOutputJavaType: Boolean = false

    /** 🔴 What the equality below asks, read from the source (story IDENT-1). `this` is never
      * inside its own operand's chain -- the parser builds the carrier as `i.withFunctions(f +:
      * i.functions)` and hands `f` the operand `i` -- so `equals` holds only by STRUCTURAL
      * coincidence: the operand's innermost function is a same-class call with equal fields (a
      * repeated call, `LAST_DAY(LAST_DAY(LAST_DAY(d)))`), or a `DayOfWeek`, whose inherited
      * `Extract` equality compares only its field. Reference identity (`eq`) flips that answer
      * (MEASURED: the repeated chain goes from true to false), so it is NOT a safe rewrite.
      * Identifier equality (doc access and correlation) does not move it: a `DayOfWeek` compares by
      * its field alone, and every other function holding a copy of the column either shares this
      * one's correlation or reads a different doc access (`IdentifierEqualitySpec`, the lemma).
      * Reached only when `super.checkIfNullable` holds -- never for `DATE_TRUNC`, whose only
      * argument is its unit.
      */
    override def checkIfNullable: Boolean =
      super.checkIfNullable && (this match {
        case f: FunctionWithIdentifier
            if f.identifier.functions.size > 1 && f.identifier.functions.reverse.headOption.exists(
              !_.equals(this)
            ) =>
          false
        case _ =>
          true
      })

    def toPainless(base: String, idx: Int, context: Option[PainlessContext]): String = {
      context match {
        case Some(ctx) =>
          val p = painless(context)
          if (p.startsWith(".") && base.nonEmpty) { // method call
            ctx.find(base) match {
              // 🔴 A BOUND expression that can be NULL (`COALESCE(CAST(d AS DATE), NULL)` folds to
              // the cast's parameter, `(param1 != null ? … : null)`): a method appended to it lands
              // OUTSIDE the guard inside it, so it is guarded here, as a compound operand is below.
              // A column's parameter guards an appended method itself (`checkNotNull`). In a query.
              case Some(_: LiteralParam) if nullable && SQLTypeUtils.convertsArms(context) =>
                s"($base == null) ? null : (def)($base$p)"
              case Some(param) =>
                param.addPainlessMethod(p)
                base
              case _ =>
                // 🔴 `base` is a COMPOUND expression, not a parameter name, so the method cannot be
                // pushed inside a parameter's own null guard the way the branch above does. Simply
                // appending it put the method OUTSIDE the guard the previous function emitted:
                //
                //   (param1 == null) ? null : LocalDate.parse(param1, F).get(ChronoField.YEAR)
                //
                // MEASURED on real Elasticsearch 8.18.3, that is a script COMPILE error --
                // `class_cast_exception: Cannot cast from [int] to [java.lang.Object]` -- because
                // `.get(...)` returns a PRIMITIVE and Painless cannot unify a primitive with the
                // `null` branch. `YEAR(DATE_PARSE(col, fmt))` and `MONTH(...)` failed on every
                // client. It is the same unification rule `SQLTypeUtils.coerce` already answers
                // with `(def)`, and the same answer is given here.
                //
                // 🔴 The cast is UNCONDITIONAL, and that is deliberate rather than lazy. The
                // obvious guard is `producesPainlessPrimitive(out)` -- but `out` describes the SQL
                // type, not the Painless expression: `Extract.outputType` is `Numeric`, whose
                // `painlessType` is `java.math.BigDecimal`, a reference, while `.get(ChronoField)`
                // really returns `int`. Keying on it would have left `YEAR` broken while looking
                // correct. `(def)` on a value that is already a reference is a no-op, so the rule
                // holds with no exception -- and this branch emitted nothing that ran before it
                // existed, so no working emission moves because of it.
                //
                // ⚠️ Boxing alone does NOT fix it and neither does the null-safe `?.`: measured,
                // Painless types `cond ? null : X` as `Object`, so `(…)?.get(…)` and
                // `((…)).get(…)` both fail with `member method [java.lang.Object, get/1] not
                // found`. The method has to land INSIDE the guard, which means binding the guarded
                // expression to a name first -- the shape `DateTrunc`'s QUARTERS branch already
                // uses, reused rather than re-invented.
                //
                // 🔴 The guarded result is returned INLINE and deliberately not bound as a
                // parameter of its own. Binding it makes it findable, and the next function in the
                // chain would then take the `addPainlessMethod` branch above and append to a
                // parameter whose value is a guarded ternary — landing outside the guard again,
                // one level up. MEASURED on the three-function chain
                // `YEAR(DATE_TRUNC(DATETIME_PARSE(col, fmt), MINUTE))`, which produced
                // `(param2 == null) ? null : (def)(param2.truncatedTo(…)).get(ChronoField.YEAR)`.
                // Left inline, the next function finds nothing, binds THIS expression, and guards
                // again — so a chain of any length composes by the same rule.
                //
                // ⚠️ Scoped to a NULLABLE operand, because that is exactly when the previous
                // function emitted a guard for the method to land outside of. A non-nullable
                // operand produces no ternary, appending was always correct there, and re-binding
                // it would move working bytes for nothing (`LAST_DAY(...)` in a HAVING is the
                // case that caught it).
                val guarded =
                  nullable || (SQLTypeUtils.convertsArms(context) && (expr match {
                    // a TRY_CAST of a literal is NULL when it fails (`YEAR(TRY_CAST('x' AS DATE))`)
                    case operand: PainlessScript => argRendersNullOnFailure(operand)
                    case _                       => false
                  }))
                if (!guarded) s"$base$p" // no guard to land outside of: append, as before
                else
                  ctx.addParam(LiteralParam(base)) match {
                    case Some(bound) =>
                      s"($bound == null) ? null : (def)($bound$p)"
                    case None =>
                      s"$base$p"
                  }
            }
          } else
            p
        case None =>
          val p = painless(context)
          // 🔴 The operand is a PREFIX only when the call is CHAINED onto it, i.e. when it
          // starts with `.`. A STANDALONE call -- `LocalDate.parse(<operand>, ...)`,
          // `ZonedDateTime.parse(<operand>, ...)`, `DateTimeFormatter.ofPattern(f).format(<operand>)`
          // -- already carries the operand in its own arguments, so prefixing `base` emitted it
          // TWICE and fused two tokens with no operator between them:
          //
          //   DATE_PARSE('2025-01-10','yyyy-MM-dd') -> "2025-01-10"LocalDate.parse("2025-01-10", ...)
          //   DATE_PARSE(name,'yyyy-MM-dd')         -> ... e0 != null ? e0def arg0 = (doc['name']...
          //
          // Painless that cannot compile, for a literal operand and a column operand alike.
          //
          // The decision is taken HERE, at the assembly, and not in the four `toPainlessCall`s that
          // happen to be standalone today: each of those is correct in isolation, and encoding the
          // assembly's assumption into them would leave the next standalone-call function broken on
          // arrival. It is also the same decision the context-bearing branch above already makes
          // with its `else p` -- one rule, one place, so the two renderings cannot drift.
          // Guarded family-wide by `StandaloneCallAssemblySpec`.
          if (base.nonEmpty && !p.startsWith(".")) p
          else if (checkIfNullable && base.nonEmpty)
            s"(def e$idx = $base; e$idx != null ? e$idx$p : null)"
          else
            s"$base$p"
      }
    }

    override def shouldBeScripted: Boolean = true
  }

}
