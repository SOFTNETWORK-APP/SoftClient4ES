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

import app.softnetwork.elastic.sql.operator.{IS_NOT_NULL, IS_NULL, Operator}

/** SQL three-valued logic, spelled in Painless: the ONE place that writes a null test, the guard
  * that collapses an UNKNOWN comparison to `false`, and the guard that lets an equality compare
  * known operands only.
  *
  * Operands arrive already ACCESSED -- a parameter (`paramN`), a bound local (`leftN`), a document
  * read: how a context reads a column (`doc['n']`, `ctx.n`) is decided before this object is
  * reached, so the rules below are the same in every context (a query script, an ingest processor,
  * a transform).
  *
  * 🔴 Why one object: three sites spelled the rule themselves and forked. A null test placed under
  * its own operand's guard -- `p == null ? false : (p == null)` -- is `false` on every row, so
  * `CASE WHEN n IS NULL` never matched; and the numeric arm of a simple `CASE` compared with
  * Painless's `==`, for which `null == null` is TRUE, where SQL's `NULL = NULL` is UNKNOWN.
  */
object PainlessNullLogic {

  // The two spellings of a null test; every method below writes one of them (bytes pinned).
  private[this] final val IsNull = " == null"
  private[this] final val IsNotNull = " != null"

  /** A null test (`IS NULL`, `IS NOT NULL`) is never UNKNOWN: it decides NULL itself, so it is
    * never placed under a null guard.
    */
  def isNullTest(op: Operator): Boolean = op == IS_NULL || op == IS_NOT_NULL

  /** `x == null` for `IS NULL`, `x != null` for `IS NOT NULL`. Any other operator is not a null
    * test, and asking for one is a programming error.
    */
  def nullTest(operand: String, op: Operator): String = op match {
    case IS_NULL     => operand + IsNull
    case IS_NOT_NULL => operand + IsNotNull
    case other =>
      throw new IllegalArgumentException(s"$other is not a null test")
  }

  // The one- and two-operand forms below are what the render path calls (once per comparison, once
  // per CASE arm): they build no collection. Spelled through `Seq(…).map(…).mkString`, the guard of
  // a `CASE` arm cost ~200 ns where the inline string it replaced cost ~30 ns (story TF-1b's render
  // budget).

  /** `a == null`: the comparison of this one nullable operand is UNKNOWN. */
  def anyNull(operand: String): String = operand + IsNull

  /** `a == null || b == null`: holds as soon as one operand is NULL, i.e. when a comparison of
    * these operands is UNKNOWN.
    */
  def anyNull(operands: Seq[String]): String = spell(operands, IsNull, " || ")

  /** `a != null`: this one operand is known. It must be a REFERENCE (a bound `def`): a primitive
    * literal under `!= null` does not compile.
    */
  def allKnown(operand: String): String = operand + IsNotNull

  /** `a != null && b != null`, the guard of an equality between two references. */
  def allKnown(first: String, second: String): String =
    first + IsNotNull + " && " + second + IsNotNull

  /** `a != null && b != null`: every operand is known, so an equality between them answers what SQL
    * answers. Each operand must be a REFERENCE (a bound `def`): a primitive literal under `!= null`
    * does not compile.
    */
  def allKnown(operands: Seq[String]): String = spell(operands, IsNotNull, " && ")

  private[this] def spell(operands: Seq[String], test: String, separator: String): String = {
    val sb = new java.lang.StringBuilder
    val it = operands.iterator
    var first = true
    while (it.hasNext) {
      if (!first) sb.append(separator)
      sb.append(it.next()).append(test)
      first = false
    }
    sb.toString
  }

  /** A boolean that is UNKNOWN when `unknownWhen` holds, collapsed to `false`: a condition that
    * does not hold (a filter keeps no row for it, a `CASE` takes its next branch).
    */
  def unknownIsFalse(unknownWhen: String, body: String): String = s"$unknownWhen ? false : $body"
}
