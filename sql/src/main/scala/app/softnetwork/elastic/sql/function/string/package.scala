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
  ComparisonRule,
  Expr,
  IntValue,
  LiteralParam,
  PainlessContext,
  PainlessScript,
  ParamValue,
  RegexLiteral,
  StringValue,
  TokenRegex,
  UnreadablePattern,
  Updateable,
  Value
}
import app.softnetwork.elastic.sql.operator.math.ArithmeticExpression
import app.softnetwork.elastic.sql.`type`.{
  SQLBigInt,
  SQLBool,
  SQLTemporal,
  SQLType,
  SQLTypeUtils,
  SQLTypes,
  SQLVarchar
}

package object string {

  sealed trait StringOp extends PainlessScript with TokenRegex {
    override def painless(context: Option[PainlessContext]): String = s".${sql.toLowerCase()}()"
  }

  case object Concat extends Expr("CONCAT") with StringOp {
    override def painless(context: Option[PainlessContext]): String = " + "
  }
  case object Pipe extends Expr("\\|\\|") with StringOp {
    override def painless(context: Option[PainlessContext]): String = " + "
  }
  case object Lower extends Expr("LOWER") with StringOp {
    override lazy val words: List[String] = List(sql, "LCASE")

    override def painless(context: Option[PainlessContext]): String = s".toLowerCase()"
  }
  case object Upper extends Expr("UPPER") with StringOp {
    override lazy val words: List[String] = List(sql, "UCASE")

    override def painless(context: Option[PainlessContext]): String = s".toUpperCase()"
  }
  case object Trim extends Expr("TRIM") with StringOp
  case object Ltrim extends Expr("LTRIM") with StringOp {
    override def painless(context: Option[PainlessContext]): String =
      ".replaceAll(\"^\\\\s+\",\"\")"
  }
  case object Rtrim extends Expr("RTRIM") with StringOp {
    override def painless(context: Option[PainlessContext]): String =
      ".replaceAll(\"\\\\s+$\",\"\")"
  }
  case object Substring extends Expr("SUBSTRING") with StringOp {
    override def painless(context: Option[PainlessContext]): String = ".substring"
    override lazy val words: List[String] = List(sql, "SUBSTR")
  }
  case object LeftOp extends Expr("LEFT") with StringOp
  case object RightOp extends Expr("RIGHT") with StringOp
  case object For extends Expr("FOR") with TokenRegex

  /** `CHAR_LENGTH`/`CHARACTER_LENGTH` are the SQL-92 spellings a BI tool emits for its `LEN()`
    * calculated field. They are aliases, so the render normalises to `LENGTH` and re-parses.
    *
    * Order is NOT load-bearing here, and an earlier draft of this comment claimed it was:
    * `TokenRegex.regex` appends `\b`, so `LEN` cannot match the prefix of `LENGTH` whatever the
    * order, and neither `CHAR_LENGTH` nor `CHARACTER_LENGTH` is a prefix of the other. Longest
    * first is kept as house style only — the real rule lives on `TokenRegex.regex`.
    */
  case object Length extends Expr("LENGTH") with StringOp {
    override lazy val words: List[String] = List(sql, "CHARACTER_LENGTH", "CHAR_LENGTH", "LEN")
  }
  case object Replace extends Expr("REPLACE") with StringOp {
    override lazy val words: List[String] = List(sql, "STR_REPLACE")
    override def painless(context: Option[PainlessContext]): String = ".replace"
  }
  case object Reverse extends Expr("REVERSE") with StringOp
  case object Position extends Expr("POSITION") with StringOp {
    override lazy val words: List[String] = List(sql, "STRPOS", "LOCATE")
    override def painless(context: Option[PainlessContext]): String = ".indexOf"
  }

  case object RegexpLike extends Expr("REGEXP_LIKE") with StringOp {
    override lazy val words: List[String] = List(sql, "REGEXP")
  }

  /** The third argument of `REGEXP_LIKE`: `i` any case, `c` this case only (the default; of the two
    * the last one wins, as in MySQL and Oracle), `n` or `s` a `.` that matches a line end too, `m`
    * a `^` and a `$` that match at each line.
    */
  case class MatchFlags(flags: String) extends PainlessScript {
    override def sql: String = StringValue(flags).sql

    /** The flags of a Painless regular expression. `u` beside `i`: without it Java knows the case
      * of the ASCII letters only, and `É` is not `é`.
      */
    override def painless(context: Option[PainlessContext]): String = {
      val anyCase = flags.filter(f => f == 'i' || f == 'c').lastOption.contains('i')
      val dotAll = flags.exists(f => f == 'n' || f == 's')
      val multiLine = flags.exists(_ == 'm')
      (if (anyCase) "iu" else "") + (if (dotAll) "s" else "") + (if (multiLine) "m" else "")
    }

    override def nullable: Boolean = false

    override def validate(): Either[String, Unit] =
      flags.find(f => "cimns".indexOf(f.toInt) < 0) match {
        case Some(f) =>
          Left(
            s"REGEXP_LIKE does not read the flag '$f': its flags are i (any case), c (this case, " +
            "the default), n or s (. matches a line end too) and m (^ and $ match at each line)"
          )
        case None => Right(())
      }
  }

  sealed trait StringFunction[Out <: SQLType] extends TransformFunction[SQLVarchar, Out] {
    override def inputType: SQLVarchar = SQLTypes.Varchar

    override def outputType: Out

    def stringOp: StringOp

    override def toSQL(base: String): String =
      if (base.nonEmpty) s"$sql($base)"
      else sql

    override def sql: String =
      if (args.isEmpty)
        s"${fun.map(_.sql).getOrElse("")}"
      else
        s"$stringOp(${args.map(_.sql).mkString(argsSeparator)})"

    override def toPainlessCall(
      callArgs: List[String],
      context: Option[PainlessContext]
    ): String = {
      callArgs match {
        case List(str) => overReceiver(str, context)(r => s"$r${stringOp.painless(context)}")
        case _         => throw new IllegalArgumentException(s"${stringOp.sql} requires 1 argument")
      }
    }

    /** 🔴 The call `call` over this function's RECEIVER -- its first argument, rendered `rendered`
      * -- read as a text (lead ruling R-109, SCHEMA-5b):
      *   - a receiver of a known type that is no text (a number, a boolean; a date or a timestamp a
      *     conditional answers, which a query converts to its `java.time` value) is its text,
      *     `String.valueOf(…)`: `UPPER(n)`, `LENGTH(n)` called `toUpperCase` / `length` on a `Long`
      *     and failed the query (MEASURED on Elasticsearch 8.18.3). A bare date column keeps its
      *     bytes: its doc value would print as a `ZonedDateTime`, not as the date;
      *   - a CONDITIONAL receiver (a `CASE`, a `COALESCE`, a `NULLIF`, a `GREATEST` / `LEAST`) is
      *     ONE value, in parentheses: `param2 ? param1 : "3"` with `.toUpperCase()` appended called
      *     it on the last arm alone. A conditional that can answer NULL is bound once and guarded,
      *     so its NULL is NULL, never the text `"null"` nor a NullPointerException.
      *
      * Every other receiver -- a text, a type still unknown (no schema), a function over a text --
      * keeps its bytes.
      */
    protected final def overReceiver(rendered: String, context: Option[PainlessContext])(
      call: String => String
    ): String =
      args.headOption match {
        case Some(receiver) =>
          val conditional = SQLTypeUtils.conditional(receiver)
          val nonText =
            Receivers.nonText(SQLTypeUtils.operandType(receiver.reportedType), conditional)
          val one = SQLTypeUtils.asOneValue(rendered)
          // its text is `String.valueOf`, the converting arm FROM a type the receiver does not name
          // (`SQLTypes.Any`): a temporal one prints by the type it REPORTS (story TF-1c, DS-4)
          def text(r: String): String =
            if (nonText)
              SQLTypeUtils
                .coerceOperand(
                  receiver,
                  r,
                  SQLTypes.Any,
                  SQLTypes.Varchar,
                  nullable = false,
                  context
                )
            else r
          if (!nonText && (!conditional || one == rendered)) call(rendered)
          else
            (if (nonText)
               SQLTypeUtils.processorText(receiver, one, SQLTypes.Any, SQLTypes.Varchar, context)
             else None) match {
              // in an ingest processor, a temporal receiver's SQL text bound ONCE to a name, and the
              // call inside its NULL test (story TF-1c, D-TF-38): appended to the text's own NULL
              // test, a method did not compile. Bound already -- the argument conversion bound it --
              // it is read as it is, under `FunctionN`'s test
              case Some(name) if name == one => call(name)
              case Some(name)                => s"($name == null ? null : (def)(${call(name)}))"
              case None =>
                context match {
                  case Some(ctx) if conditional && SQLTypeUtils.mayRenderNull(receiver, context) =>
                    val value = ctx.bindLocal(rendered, "lv")
                    s"($value == null ? null : (def)(${call(text(value))}))"
                  // a call over a non-text receiver is typed `def`, as main's doc-value receiver
                  // typed it: `LENGTH(n)`'s `int` beside its NULL guard's `null` does not compile in
                  // Painless ("Cannot cast from [int] to [java.lang.Object]", MEASURED on
                  // Elasticsearch 8.18.3)
                  case _ if nonText => s"((def)(${call(text(one))}))"
                  case _            => call(one)
                }
            }
        case None => call(rendered)
      }

    /** A string function calls a method on its text arguments, and every one but `CONCAT` answers
      * NULL for a NULL one (story TF-1c, D-TF-38).
      */
    override protected def bindsTextArguments: Boolean = true
  }

  private[string] object Receivers {

    /** Is `t` a KNOWN type whose value is no text: a number, a boolean -- or a temporal, when a
      * conditional answers it?
      */
    def nonText(t: SQLType, conditional: Boolean): Boolean =
      t.isNumber || t == SQLTypes.Boolean || (conditional && t.isInstanceOf[SQLTemporal])
  }

  case class StringFunctionWithOp(str: PainlessScript, stringOp: StringOp)
      extends StringFunction[SQLVarchar] {
    override def outputType: SQLVarchar = SQLTypes.Varchar
    override def args: List[PainlessScript] = List(str)
    override def update(request: query.SingleSearch): StringFunctionWithOp = {
      str match {
        case u: Updateable => this.copy(str = u.update(request).asInstanceOf[PainlessScript])
        case _             => this
      }
    }
  }

  case class Substring(str: PainlessScript, start: Int, length: Option[Int])
      extends StringFunction[SQLVarchar] {
    override def outputType: SQLVarchar = SQLTypes.Varchar
    override def stringOp: StringOp = Substring

    override def args: List[PainlessScript] =
      List(str, IntValue(start)) ++ length.map(l => IntValue(l)).toList

    override def nullable: Boolean = str.nullable

    override def toPainlessCall(
      callArgs: List[String],
      context: Option[PainlessContext]
    ): String = {
      callArgs match {
        // SUBSTRING(expr, start, length)
        case List(str, _, _) =>
          overReceiver(str, context) { arg0 =>
            s"((String)$arg0).substring(${start - 1}, (int)Math.min(${start - 1 + length.get}, ((String)$arg0).length()))"
          }

        // SUBSTRING(expr, start)
        case List(str, _) =>
          overReceiver(str, context) { arg0 =>
            s"((String)$arg0).substring((int)Math.min(${start - 1}, ((String)$arg0).length() - 1))"
          }

        case _ => throw new IllegalArgumentException("SUBSTRING requires 2 or 3 arguments")
      }
    }

    override def validate(): Either[String, Unit] =
      if (start < 1)
        Left("SUBSTRING start position must be greater than or equal to 1 (SQL is 1-based)")
      else if (length.exists(_ < 0))
        Left("SUBSTRING length must be non-negative")
      else
        str.validate()

    override def toSQL(base: String): String = sql

    override def update(request: query.SingleSearch): Substring = {
      str match {
        case u: Updateable => this.copy(str = u.update(request).asInstanceOf[PainlessScript])
        case _             => this
      }
    }
  }

  /** What `Concat.toPainlessCall` reads of its arguments. */
  private[string] object ConcatNulls {

    /** A literal value, bare or as the one function of a nameless identifier (the parser wraps an
      * operand in one): never NULL.
      */
    def literal(value: PainlessScript): Boolean = value match {
      case _: Value[_] => true
      case i: app.softnetwork.elastic.sql.Identifier =>
        i.name.trim.isEmpty && (i.functions match {
          case (_: Value[_]) :: Nil => true
          case _                    => false
        })
      case _ => false
    }
  }

  case class Concat(values: List[PainlessScript]) extends StringFunction[SQLVarchar] {
    override def outputType: SQLVarchar = SQLTypes.Varchar
    override def stringOp: StringOp = Concat

    override def args: List[PainlessScript] = values

    override def nullable: Boolean = values.exists(_.nullable)

    override def update(request: query.SingleSearch): Concat = {
      values.map {
        case u: Updateable => u.update(request).asInstanceOf[PainlessScript]
        case v             => v
      } match {
        case updatedValues => this.copy(values = updatedValues)
        case _             => this
      }
    }

    /** 🔴 `CONCAT` skips a NULL argument, as DuckDB 1.5.5 does (`concat(NULL, 'x')` is `'x'`,
      * `concat(NULL, NULL)` is `''`, measured): each argument that can be NULL renders `""` when it
      * is, and the call itself is never NULL, so it takes no NULL guard of its own. ONE rule, in a
      * query, an ingest processor and a transform alike: a view's computed column answers what the
      * same expression answers in a SELECT.
      *
      * Before, in a query, an argument whose NULL nothing flagged -- the `NULL` literal, a
      * `COALESCE`, a `CASE` or a `GREATEST` answering NULL -- reached `String.valueOf(null)` and
      * the row read the text `"nullx"`, while a NULL column made the whole call NULL. An ingest
      * processor and a transform kept that rule (#382 Ruling B, overturned by the lead's ruling of
      * 2026-10-23): their bytes move, so a pipeline holding a CONCAT is re-created by `ALTER`.
      */
    override def checkIfNullable: Boolean = false

    /** A NULL argument is skipped here, so a text argument bound once (D-TF-38) takes no NULL test
      * of `FunctionN`'s.
      */
    override protected def guardsTextArguments: Boolean = false

    override def toPainlessCall(
      callArgs: List[String],
      context: Option[PainlessContext]
    ): String = {
      if (callArgs.isEmpty)
        throw new IllegalArgumentException("CONCAT requires at least one argument")
      else {
        val parts = callArgs.zipWithIndex.map { case (arg, idx) =>
          val value = values(idx)
          // a temporal argument prints by the type it REPORTS (story TF-1c, DS-4); a text the
          // argument conversion bound already (D-TF-38) is read as it is, never printed again
          def text(of: String): String =
            if (SQLTypeUtils.boundText(of.trim)) of
            else
              SQLTypeUtils
                .coerceOperand(
                  value,
                  of,
                  value.baseType,
                  SQLTypes.Varchar,
                  nullable = false,
                  context
                )
          if (ArithmeticExpression.nullLiteral(value) || arg.trim == "null") "\"\""
          // a literal is never NULL
          else if (ConcatNulls.literal(value)) text(arg)
          else {
            // the argument, bound once: it is read by the NULL test and by its text
            val one = SQLTypeUtils.asOneValue(arg)
            val x =
              if (FunctionN.isName(one)) one
              else context.flatMap(_.addParam(LiteralParam(one))).getOrElse(one)
            s"""($x == null ? "" : ${text(x)})"""
          }
        }
        // ONE value: a method a function over it appends applies to the whole text
        s"(${parts.mkString(stringOp.painless(context))})"
      }
    }

    override def validate(): Either[String, Unit] =
      if (values.isEmpty) Left("CONCAT requires at least one argument")
      else
        values.map(_.validate()).filter(_.isLeft) match {
          case Nil    => Right(())
          case errors => Left(errors.map { case Left(err) => err }.mkString("\n"))
        }

    override def toSQL(base: String): String = sql
  }

  case class Length(str: PainlessScript) extends StringFunction[SQLBigInt] {
    override def outputType: SQLBigInt = SQLTypes.BigInt
    override def stringOp: StringOp = Length
    override def args: List[PainlessScript] = List(str)
    override def update(request: query.SingleSearch): Length = {
      str match {
        case u: Updateable => this.copy(str = u.update(request).asInstanceOf[PainlessScript])
        case _             => this
      }
    }
  }

  case class LeftFunction(str: PainlessScript, length: Int) extends StringFunction[SQLVarchar] {
    override def outputType: SQLVarchar = SQLTypes.Varchar
    override def stringOp: StringOp = LeftOp

    override def args: List[PainlessScript] = List(str, IntValue(length))

    override def nullable: Boolean = str.nullable

    override def toPainlessCall(
      callArgs: List[String],
      context: Option[PainlessContext]
    ): String = {
      callArgs match {
        case List(str, arg1) =>
          overReceiver(str, context) { arg0 =>
            s"((String)$arg0).substring(0, (int)Math.min($arg1, ((String)$arg0).length()))"
          }
        case _ => throw new IllegalArgumentException("LEFT requires 2 arguments")
      }
    }

    override def validate(): Either[String, Unit] =
      if (length < 0)
        Left("LEFT length must be non-negative")
      else
        str.validate()

    override def toSQL(base: String): String = sql

    override def update(request: query.SingleSearch): LeftFunction = {
      str match {
        case u: Updateable => this.copy(str = u.update(request).asInstanceOf[PainlessScript])
        case _             => this
      }
    }
  }

  case class RightFunction(str: PainlessScript, length: Int) extends StringFunction[SQLVarchar] {
    override def outputType: SQLVarchar = SQLTypes.Varchar
    override def stringOp: StringOp = RightOp

    override def args: List[PainlessScript] = List(str, IntValue(length))

    override def nullable: Boolean = str.nullable

    override def toPainlessCall(
      callArgs: List[String],
      context: Option[PainlessContext]
    ): String = {
      callArgs match {
        case List(str, arg1) =>
          if (length == 0) ""
          else
            overReceiver(str, context) { arg0 =>
              s"""((String)$arg0).substring(((String)$arg0).length() - (int)Math.min($arg1, ((String)$arg0).length()))"""
            }
        case _ => throw new IllegalArgumentException("RIGHT requires 2 arguments")
      }
    }

    override def validate(): Either[String, Unit] =
      if (length < 0)
        Left("RIGHT length must be non-negative")
      else
        str.validate()

    override def toSQL(base: String): String = sql

    override def update(request: query.SingleSearch): RightFunction = {
      str match {
        case u: Updateable => this.copy(str = u.update(request).asInstanceOf[PainlessScript])
        case _             => this
      }
    }
  }

  case class Replace(str: PainlessScript, search: PainlessScript, replace: PainlessScript)
      extends StringFunction[SQLVarchar] {
    override def outputType: SQLVarchar = SQLTypes.Varchar
    override def stringOp: StringOp = Replace

    override def args: List[PainlessScript] = List(str, search, replace)

    override def nullable: Boolean = str.nullable || search.nullable || replace.nullable

    override def toPainlessCall(
      callArgs: List[String],
      context: Option[PainlessContext]
    ): String = {
      callArgs match {
        case List(str, arg1, arg2) =>
          overReceiver(str, context)(arg0 => s"$arg0.replace($arg1, $arg2)")
        case _ => throw new IllegalArgumentException("REPLACE requires 3 arguments")
      }
    }

    override def validate(): Either[String, Unit] =
      args.map(_.validate()).filter(_.isLeft) match {
        case Nil    => Right(())
        case errors => Left(errors.map { case Left(err) => err }.mkString("\n"))
      }

    override def toSQL(base: String): String = sql

    override def update(request: query.SingleSearch): Replace = {
      List(str, search, replace).map {
        case u: Updateable => u.update(request).asInstanceOf[PainlessScript]
        case v             => v
      } match {
        case List(updatedStr, updatedSearch, updatedReplace) =>
          this.copy(
            str = updatedStr,
            search = updatedSearch,
            replace = updatedReplace
          )
        case _ => this
      }
    }
  }

  case class Reverse(str: PainlessScript) extends StringFunction[SQLVarchar] {
    override def outputType: SQLVarchar = SQLTypes.Varchar
    override def stringOp: StringOp = Reverse

    override def args: List[PainlessScript] = List(str)

    override def nullable: Boolean = str.nullable

    override def toPainlessCall(
      callArgs: List[String],
      context: Option[PainlessContext]
    ): String = {
      callArgs match {
        case List(str) =>
          overReceiver(str, context)(arg0 => s"new StringBuilder($arg0).reverse().toString()")
        case _ => throw new IllegalArgumentException("REVERSE requires 1 argument")
      }
    }

    override def validate(): Either[String, Unit] =
      str.validate()

    override def toSQL(base: String): String = sql

    override def update(request: query.SingleSearch): Reverse = {
      str match {
        case u: Updateable => this.copy(str = u.update(request).asInstanceOf[PainlessScript])
        case _             => this
      }
    }
  }

  case class Position(substr: PainlessScript, str: PainlessScript, start: Int)
      extends StringFunction[SQLBigInt] {
    override def outputType: SQLBigInt = SQLTypes.BigInt
    override def stringOp: StringOp = Position

    override def args: List[PainlessScript] = List(substr, str, IntValue(start))

    override def nullable: Boolean = substr.nullable || str.nullable

    override def toPainlessCall(
      callArgs: List[String],
      context: Option[PainlessContext]
    ): String = {
      callArgs match {
        case List(arg0, arg1, _) => s"$arg1.indexOf($arg0, ${start - 1}) + 1"
        case _ => throw new IllegalArgumentException("POSITION requires 3 arguments")
      }
    }

    override def validate(): Either[String, Unit] =
      if (start < 1)
        Left("POSITION start must be greater than or equal to 1 (SQL is 1-based)")
      else {
        for {
          _ <- str.validate()
          _ <- substr.validate()
        } yield ()
      }

    override def toSQL(base: String): String = sql

    override def update(request: query.SingleSearch): Position = {
      List(substr, str).map {
        case u: Updateable => u.update(request).asInstanceOf[PainlessScript]
        case v             => v
      } match {
        case List(updatedSubstr, updatedStr) =>
          this.copy(
            substr = updatedSubstr,
            str = updatedStr
          )
        case _ => this
      }
    }
  }

  /** `REGEXP_LIKE(text, pattern[, flags])`: does `pattern`, a Java regular expression, match a PART
    * of `text`? NULL when either is NULL.
    *
    * 🔴 Painless compiles a regular expression with the script, from a `/…/` literal and from
    * nothing else, so the pattern is a constant, and each distinct one is a distinct script, that
    * Elasticsearch compiles and caches. [[RegexLiteral.find]] writes it, and says why it is refused
    * when it is: the parser asks it ([[validate]]) wherever the call stands.
    */
  case class RegexpLike(
    str: PainlessScript,
    pattern: PainlessScript,
    matchFlags: Option[MatchFlags] = None
  ) extends StringFunction[SQLBool] {
    override def outputType: SQLBool = SQLTypes.Boolean

    override def stringOp: StringOp = RegexpLike

    override def args: List[PainlessScript] = List(str, pattern) ++ matchFlags.toList

    /** A NULL literal as the text or as the pattern. */
    private[this] def alwaysNull: Boolean =
      ArithmeticExpression.nullLiteral(str) || ArithmeticExpression.nullLiteral(pattern)

    /** A `?` a prepared statement has not bound yet: accepted, as everywhere, until it runs. */
    private[this] def unbound: Boolean = pattern match {
      case ParamValue => true
      case i: app.softnetwork.elastic.sql.Identifier =>
        i.name.trim.isEmpty && i.functions == List(ParamValue)
      case _ => false
    }

    private[this] def literalText: Boolean = ComparisonRule.stringLiteral(str).isDefined

    override def nullable: Boolean = alwaysNull || !literalText

    /** The `/…/` literal of the pattern and its flags, or why the pattern is refused. */
    private[this] lazy val patternLiteral: Either[String, String] =
      ComparisonRule.stringLiteral(pattern) match {
        case Some(text) =>
          RegexLiteral
            .find(text, matchFlags.map(_.painless(None)).getOrElse(""))
            .left
            .map(reason => s"REGEXP_LIKE cannot read the pattern '$text': $reason")
        case None =>
          Left(
            s"REGEXP_LIKE takes its pattern from a string literal, not from ${pattern.sql}: " +
            "Elasticsearch compiles a regular expression before it reads a document. Write the " +
            "pattern between single quotes, or, to find the text a column holds, " +
            s"POSITION(${pattern.sql} IN ${str.sql}) > 0"
          )
      }

    override def painless(context: Option[PainlessContext]): String =
      if (alwaysNull) "null" else super.painless(context)

    /** Only the text is a value of the script: the pattern and the flags are its literal. */
    override protected def ownArgumentPainless(
      index: Int,
      context: Option[PainlessContext]
    ): Option[String] =
      if (index == 0) None else Some("")

    /** Can the text be NULL with no NULL test around this call? [[FunctionN.painless]] tests a
      * column; the value of a function over one (`UPPER(a)`, `COALESCE(a, b)`) stands in a nameless
      * identifier that does not say it can be NULL.
      */
    private[this] def untested(text: String): Boolean =
      !str.nullable && !literalText && !SQLTypeUtils.boundText(text)

    override def toPainlessCall(
      callArgs: List[String],
      context: Option[PainlessContext]
    ): String = {
      val literal = patternLiteral match {
        case Right(l)     => l
        case Left(reason) => throw new UnreadablePattern(reason)
      }
      // `(def)`: beside the `null` of a NULL test, a `boolean` does not compile
      def find(text: String): String = s"(def)($text =~ $literal)"
      callArgs.headOption.map(_.trim) match {
        case Some(text) if untested(text) =>
          val value = context match {
            case Some(ctx) if !FunctionN.isName(text) => ctx.bindLocal(text, "lv")
            case _                                    => SQLTypeUtils.asOneValue(text)
          }
          s"($value == null ? null : ${overReceiver(value, context)(find)})"
        case Some(text) => overReceiver(text, context)(find)
        case None => throw new IllegalArgumentException("REGEXP_LIKE requires 2 or 3 arguments")
      }
    }

    override def validate(): Either[String, Unit] =
      args.map(_.validate()).filter(_.isLeft) match {
        case Nil if alwaysNull || unbound => Right(())
        case Nil                          => patternLiteral.map(_ => ())
        case errors => Left(errors.map { case Left(err) => err }.mkString("\n"))
      }

    override def toSQL(base: String): String = sql

    override def update(request: query.SingleSearch): RegexpLike = {
      List(str, pattern).map {
        case u: Updateable => u.update(request).asInstanceOf[PainlessScript]
        case v             => v
      } match {
        case List(updatedStr, updatedPattern) =>
          this.copy(
            str = updatedStr,
            pattern = updatedPattern,
            matchFlags = matchFlags
          )
        case _ => this
      }
    }
  }
}
