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
import app.softnetwork.elastic.sql.`type`.{SQLBigInt, SQLBool, SQLVarchar}
import app.softnetwork.elastic.sql.function.string._
import app.softnetwork.elastic.sql.operator.IN
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.From

package object string {

  trait StringParser { self: Parser =>

    lazy val concat: PackratParser[StringFunction[SQLVarchar]] =
      Concat.regex ~ start ~ rep1sep(valueExpr, separator) ~ end ^^ { case _ ~ _ ~ vs ~ _ =>
        Concat(vs)
      }

    lazy val substr: PackratParser[StringFunction[SQLVarchar]] =
      Substring.regex ~ start ~ valueExpr ~ (From.regex | separator) ~ long ~ ((For.regex | separator) ~ long).? ~ end ^^ {
        case _ ~ _ ~ v ~ _ ~ s ~ eOpt ~ _ =>
          Substring(v, s.value.toInt, eOpt.map { case _ ~ e => e.value.toInt })
      }

    lazy val left: PackratParser[StringFunction[SQLVarchar]] =
      LeftOp.regex ~ start ~ valueExpr ~ (For.regex | separator) ~ long ~ end ^^ {
        case _ ~ _ ~ v ~ _ ~ l ~ _ =>
          LeftFunction(v, l.value.toInt)
      }

    lazy val right: PackratParser[StringFunction[SQLVarchar]] =
      RightOp.regex ~ start ~ valueExpr ~ (For.regex | separator) ~ long ~ end ^^ {
        case _ ~ _ ~ v ~ _ ~ l ~ _ =>
          RightFunction(v, l.value.toInt)
      }

    lazy val replace: PackratParser[StringFunction[SQLVarchar]] =
      Replace.regex ~ start ~ valueExpr ~ separator ~ valueExpr ~ separator ~ valueExpr ~ end ^^ {
        case _ ~ _ ~ v ~ _ ~ f ~ _ ~ r ~ _ =>
          Replace(v, f, r)
      }

    lazy val reverse: PackratParser[StringFunction[SQLVarchar]] =
      Reverse.regex ~ start ~ valueExpr ~ end ^^ { case _ ~ _ ~ v ~ _ =>
        Reverse(v)
      }

    lazy val position: PackratParser[StringFunction[SQLBigInt]] =
      Position.regex ~ start ~ valueExpr ~ (separator | IN.regex) ~ valueExpr ~ ((separator | From.regex) ~ long).? ~ end ^^ {
        case _ ~ _ ~ sub ~ _ ~ str ~ from ~ _ =>
          Position(sub, str, from.map { case _ ~ f => f.value.toInt }.getOrElse(1))
      }

    /** A pattern or a flag `REGEXP_LIKE` cannot read is refused here, wherever the call stands: a
      * `CASE`, a `COALESCE` or a computed column asks no validation of what it holds.
      */
    lazy val regexp: PackratParser[StringFunction[SQLBool]] =
      RegexpLike.regex ~ start ~ valueExpr ~ separator ~ valueExpr ~ (separator ~> literal).? ~ end >> {
        case _ ~ _ ~ str ~ _ ~ pattern ~ flags ~ _ =>
          val call = RegexpLike(str, pattern, flags.map(f => MatchFlags(f.value)))
          call.validate() match {
            case Left(reason) => err(reason)
            case Right(_)     => success(call)
          }
      }

    lazy val length: PackratParser[StringFunction[SQLBigInt]] =
      Length.regex ~ start ~ valueExpr ~ end ^^ { case _ ~ _ ~ v ~ _ =>
        Length(v)
      }

    lazy val lower: PackratParser[StringFunction[SQLVarchar]] =
      Lower.regex ~ start ~ valueExpr ~ end ^^ { case _ ~ _ ~ v ~ _ =>
        StringFunctionWithOp(v, Lower)
      }

    lazy val upper: PackratParser[StringFunction[SQLVarchar]] =
      Upper.regex ~ start ~ valueExpr ~ end ^^ { case _ ~ _ ~ v ~ _ =>
        StringFunctionWithOp(v, Upper)
      }

    lazy val trim: PackratParser[StringFunction[SQLVarchar]] =
      Trim.regex ~ start ~ valueExpr ~ end ^^ { case _ ~ _ ~ v ~ _ =>
        StringFunctionWithOp(v, Trim)
      }

    lazy val ltrim: PackratParser[StringFunction[SQLVarchar]] =
      Ltrim.regex ~ start ~ valueExpr ~ end ^^ { case _ ~ _ ~ v ~ _ =>
        StringFunctionWithOp(v, Ltrim)
      }

    lazy val rtrim: PackratParser[StringFunction[SQLVarchar]] =
      Rtrim.regex ~ start ~ valueExpr ~ end ^^ { case _ ~ _ ~ v ~ _ =>
        StringFunctionWithOp(v, Rtrim)
      }

    lazy val stringFunctionWithIdentifier: PackratParser[Identifier] =
      (concat |
      substr |
      left |
      right |
      replace |
      reverse |
      position |
      regexp |
      length |
      lower |
      upper |
      trim |
      ltrim |
      rtrim) ^^ { sf =>
        Identifier(sf)
      }

  }
}
