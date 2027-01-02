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

import app.softnetwork.elastic.sql.operator.{IS_NOT_NULL, IS_NULL, Operator}
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.schema.{ScriptProcessor, Table => SchemaTable}
import app.softnetwork.elastic.sql.{PainlessContext, PainlessContextType, PainlessNullLogic}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Story TF-1b -- SQL's NULL rules in every Painless context, through ONE helper
  * ([[PainlessNullLogic]], A-TF4).
  *
  *   - A null test (`IS [NOT] NULL`) is never UNKNOWN, so it is never placed under a null guard: `p
  * == null ? false : (p == null)` was `false` on every row (C3).
  *   - Every arm of a simple `CASE e WHEN c` compares KNOWN operands only: Painless answers `null
  * == null` TRUE where SQL's `NULL = NULL` is UNKNOWN (C4).
  *   - Contexts differ in how they ACCESS a column, never in the rule (A-TF3): `x IS NULL` renders
  *     what `ISNULL(x)` renders, bare or cast, with no context and under a query and an ingest
  *     processor (a view's source query is a query, story TF-3: `TransformSourceQuerySpec`).
  *
  * The population is DERIVED, not listed: every null-test shape x every operand `IS NULL` tests by
  * its column (a bare name, over each type, and a `::` cast) x every context; every simple-CASE
  * shape x every context. The executed rows (DuckDB's answers on a real cluster) live in the
  * testkit's `NullSemanticsPainlessSpec`.
  */
class NullLogicContextSpec extends AnyFlatSpec with Matchers {

  private val columns =
    "id KEYWORD, k KEYWORD, n INT, m INT, x DOUBLE, d DATE, f KEYWORD, c KEYWORD, " +
    "b BOOLEAN, b2 BOOLEAN, o STRUCT FIELDS(p INT)"

  private val table = "tf1b_src"

  private lazy val schema: SchemaTable = Parser(s"CREATE TABLE $table ($columns)") match {
    case Right(ct: CreateTable) => ct.schema
    case other                  => fail(s"expected a CreateTable, got $other")
  }

  private def single(sql: String): SingleSearch = Parser(sql) match {
    case Right(s: SingleSearch) => s.update(Some(schema))
    case other                  => fail(s"[$sql] expected a SingleSearch, got $other")
  }

  // ---------------------------------------------------------------------------- the renderings

  /** The three places a rule can be rendered in. `None` is the context-free rendering (HAVING's).
    */
  private val contexts: Seq[Option[PainlessContextType]] = Seq(
    None,
    Some(PainlessContextType.Query),
    Some(PainlessContextType.Processor)
  )

  private def label(t: Option[PainlessContextType]): String = t.fold("none")(_.toString)

  /** The WHERE criteria of `sql` rendered in `t` as ONE script, prologue included -- what a filter
    * script (`bridge.scriptQueryOf`) deploys. The body is rendered FIRST: it is what registers the
    * parameters.
    */
  private def criteria(sql: String, t: Option[PainlessContextType]): String = {
    val where = single(sql).where.flatMap(_.criteria).getOrElse(fail(s"[$sql] has no WHERE"))
    t match {
      case None => where.painless(None)
      case Some(tpe) =>
        val ctx = PainlessContext(tpe)
        val body = where.painless(Some(ctx))
        s"$ctx$body"
    }
  }

  /** The body alone of [[criteria]], without the parameter declarations. */
  private def criteriaBody(sql: String, tpe: PainlessContextType): String =
    single(sql).where
      .flatMap(_.criteria)
      .getOrElse(fail(s"[$sql] has no WHERE"))
      .painless(Some(PainlessContext(tpe)))

  /** The script of `SELECT id, <expr> AS out FROM t` in a query (a script field, a sort, a terms
    * key and a metric script render the expression the same way).
    */
  private def field(expr: String, tpe: PainlessContextType): String = {
    val ctx = PainlessContext(tpe)
    val body = single(s"SELECT id, $expr AS out FROM $table").select.fields
      .find(_.outputName == "out")
      .getOrElse(fail(s"no out column for [$expr]"))
      .painless(Some(ctx))
    s"$ctx$body"
  }

  /** The ingest processor of `out <decl> SCRIPT AS (<expr>)`, through the production seam. */
  private def processor(expr: String, decl: String = "VARCHAR"): String =
    Parser(s"CREATE TABLE tf1b_p ($columns, out $decl SCRIPT AS ($expr), PRIMARY KEY (id))") match {
      case Right(ct: CreateTable) =>
        ct.schema.defaultPipeline.processors
          .collectFirst { case p: ScriptProcessor if p.column == "out" => p.source }
          .getOrElse(fail(s"no processor for [$expr]"))
      case other => fail(s"[$expr] expected a CreateTable, got $other")
    }

  // ------------------------------------------------------------------------------ the population

  /** Every operand `IS NULL` tests by its column (`identifier` = `qualifiedName >> cast`): a bare
    * name over each type, and a `::` cast. The others are [[functionOperands]].
    */
  private val bareOperands = Seq("n", "x", "d", "f", "b", "o.p")
  private val castOperands =
    Seq("n::VARCHAR", "d::VARCHAR", "d::DATE", "d::TIME", "x::BIGINT", "f::VARCHAR", "b::INT")
  private val operands = bareOperands ++ castOperands

  /** The null tests of `o` as a CASE condition: alone, negated, under AND / OR, beside a WHEN. */
  private def nullTestShapes(o: String): Seq[String] = Seq(
    s"CASE WHEN $o IS NULL THEN 'n' ELSE 'v' END",
    s"CASE WHEN $o IS NOT NULL THEN 'v' ELSE 'n' END",
    s"CASE WHEN $o IS NULL AND m IS NOT NULL THEN 'y' ELSE 'z' END",
    s"CASE WHEN $o IS NULL OR m IS NULL THEN 'n' ELSE 'v' END",
    s"CASE WHEN $o IS NULL THEN 'n' WHEN m > 3 THEN 'big' ELSE 'small' END"
  )

  /** Every rendering of the null-test population, `(where, script)`. */
  private lazy val nullTestRenderings: Seq[(String, String)] =
    operands.flatMap { o =>
      val shapes = nullTestShapes(o)
      val fields = for {
        shape <- shapes
        tpe   <- Seq(PainlessContextType.Query)
      } yield s"$tpe field [$shape]" -> field(shape, tpe)
      val filters = for {
        shape <- shapes
        tpe   <- Seq(PainlessContextType.Query)
      } yield {
        val sql = s"SELECT id FROM $table WHERE $shape = 'n'"
        s"$tpe filter [$sql]" -> criteria(sql, Some(tpe))
      }
      val processors = shapes.map(shape => s"processor [$shape]" -> processor(shape))
      val tests = for {
        op <- Seq("IS NULL", "IS NOT NULL")
        t  <- contexts
      } yield {
        val sql = s"SELECT id FROM $table WHERE $o $op OR m > 3"
        s"${label(t)} criteria [$sql]" -> criteria(sql, t)
      }
      fields ++ filters ++ processors ++ tests
    } ++ bareOperands.flatMap { o =>
      // `NOT x IS NULL` after a predicate operator: the NOT folds into the operator
      val sql = s"SELECT id FROM $table WHERE m = 1 OR NOT $o IS NULL"
      contexts.map(t => s"${label(t)} criteria [$sql]" -> criteria(sql, t))
    }

  /** A null test inside a guard of the SAME operand: `p == null ? false : (p == null)` and every
    * parenthesisation of it, the guard's other terms allowed. Zero tolerance, no allow-list: a
    * legitimate guard (`param1 == null ? false : (param1 > 3)`) does not match.
    */
  private val guardedNullTest =
    """(\w+) == null( \|\| [^?]*)? \? false : \(+\1 *[=!]= null""".r

  "a null test" should "never be guarded, in any context" in {
    nullTestRenderings should not be empty
    val guarded = nullTestRenderings.collect {
      case (where, script) if guardedNullTest.findFirstIn(script).isDefined =>
        s"$where -> $script"
    }
    withClue(guarded.mkString("\n", "\n", "\n")) {
      guarded shouldBe empty
    }
  }

  it should "render PainlessNullLogic.nullTest of the parameter that reads its operand" in {
    for {
      o           <- operands
      (sqlOp, op) <- Seq[(String, Operator)]("IS NULL" -> IS_NULL, "IS NOT NULL" -> IS_NOT_NULL)
      tpe <- Seq(
        PainlessContextType.Query,
        PainlessContextType.Processor
      )
    } {
      val sql = s"SELECT id FROM $table WHERE $o $sqlOp"
      withClue(s"$tpe [$sql]: ") {
        // the first parameter is the operand's: the same registration a comparison makes first
        criteriaBody(sql, tpe) shouldBe PainlessNullLogic.nullTest("param1", op)
      }
    }
    // with no context, the operand is bound by the statement form (L-11) and tested
    for {
      o           <- operands
      (sqlOp, op) <- Seq[(String, Operator)]("IS NULL" -> IS_NULL, "IS NOT NULL" -> IS_NOT_NULL)
    } {
      val sql = s"SELECT id FROM $table WHERE $o $sqlOp"
      withClue(s"none [$sql]: ") {
        val rendered = criteria(sql, None)
        rendered should startWith("def left = ")
        rendered should endWith(s"; ${PainlessNullLogic.nullTest("left", op)}")
      }
    }
  }

  "IS NULL" should "render what ISNULL() renders, bare or cast, in every context" in {
    for {
      o               <- operands
      (sqlOp, fnName) <- Seq("IS NULL" -> "ISNULL", "IS NOT NULL" -> "ISNOTNULL")
      t               <- contexts
    } {
      val operator = s"SELECT id FROM $table WHERE $o $sqlOp"
      val function = s"SELECT id FROM $table WHERE $fnName($o)"
      withClue(s"${label(t)} [$operator] vs [$function]: ") {
        criteria(operator, t) shouldBe criteria(function, t)
      }
    }
    // the pins of the function form, which the operator form now shares (T0-1 `N.fisnull.*`,
    // T0-3 Q.c1f) -- v0.25.0 bytes
    criteria(s"SELECT id FROM $table WHERE ISNULL(n)", None) shouldBe
    "def left = (doc['n'].size() == 0 ? null : doc['n'].value); left == null"
    criteriaBody(s"SELECT id FROM $table WHERE ISNULL(n)", PainlessContextType.Query) shouldBe
    "param1 == null"
    criteriaBody(s"SELECT id FROM $table WHERE ISNULL(n)", PainlessContextType.Processor) shouldBe
    "param1 == null"
    criteriaBody(
      s"SELECT id FROM $table WHERE ISNULL(n::VARCHAR)",
      PainlessContextType.Query
    ) shouldBe "param1 == null"
  }

  /** The operands `ISNULL(…)` reads that are no bare column: `f(x) IS NULL` is its criteria. */
  private val functionOperands = Seq(
    "TRY_CAST(f AS DOUBLE)",
    "CAST(f AS DOUBLE)",
    "TRY_CAST(f AS DATE)::TIMESTAMP",
    "UPPER(f)",
    "YEAR(d)",
    "COALESCE(f, c)",
    "NULLIF(n, 0)",
    "CASE WHEN n > 0 THEN f END",
    "d + INTERVAL 1 DAY"
  )

  it should "be read over a function as ISNULL() is, in every clause and context" in {
    for {
      o               <- functionOperands
      (sqlOp, fnName) <- Seq("IS NULL" -> "ISNULL", "IS NOT NULL" -> "ISNOTNULL")
    } {
      val operator = s"SELECT id FROM $table WHERE $o $sqlOp"
      val function = s"SELECT id FROM $table WHERE $fnName($o)"
      withClue(s"[$operator] vs [$function]: ") {
        // one criteria, which renders as a statement the grammar reads back
        single(operator).sql shouldBe single(function).sql
        single(single(operator).sql).sql shouldBe single(operator).sql
        // a CASE renders in a context only
        contexts
          .filterNot(t => t.isEmpty && o.startsWith("CASE"))
          .foreach(t => criteria(operator, t) shouldBe criteria(function, t))
        // after an operator, under a NOT, in a CASE of a query and of an ingest processor
        criteria(s"$operator OR m > 3", Some(PainlessContextType.Query)) shouldBe
        criteria(s"$function OR m > 3", Some(PainlessContextType.Query))
        criteria(
          s"SELECT id FROM $table WHERE m = 1 AND NOT $o $sqlOp",
          Some(PainlessContextType.Query)
        ) shouldBe criteria(
          s"SELECT id FROM $table WHERE m = 1 AND NOT $fnName($o)",
          Some(PainlessContextType.Query)
        )
        field(s"CASE WHEN $o $sqlOp THEN 'n' ELSE 'v' END", PainlessContextType.Query) shouldBe
        field(s"CASE WHEN $fnName($o) THEN 'n' ELSE 'v' END", PainlessContextType.Query)
        processor(s"CASE WHEN $o $sqlOp THEN 'n' ELSE 'v' END") shouldBe
        processor(s"CASE WHEN $fnName($o) THEN 'n' ELSE 'v' END")
      }
    }
  }

  // ------------------------------------------------------------------------------ simple CASE

  /** `CASE e WHEN c`: column = column, self, multi-WHEN with a literal arm, DOUBLE, BOOLEAN, a
    * literal candidate; and the arms that were guarded already (VARCHAR, instants, numbers compared
    * as numbers).
    */
  private val simpleCases = Seq(
    "CASE n WHEN m THEN 1 ELSE 0 END",
    "CASE n WHEN n THEN 1 ELSE 0 END",
    "CASE n WHEN m THEN 1 WHEN 4 THEN 2 ELSE 0 END",
    "CASE x WHEN x THEN 1 ELSE 0 END",
    "CASE b WHEN b2 THEN 1 ELSE 0 END",
    "CASE n WHEN 4 THEN 1 ELSE 0 END",
    "CASE f WHEN c THEN 1 ELSE 0 END",
    "CASE d WHEN d THEN 1 ELSE 0 END",
    "CASE d WHEN '2025-01-06' THEN 1 ELSE 0 END",
    "CASE n WHEN m THEN 'eq' ELSE 'ne' END"
  )

  private lazy val simpleCaseRenderings: Seq[(String, String)] =
    simpleCases.flatMap { e =>
      val decl = if (e.contains("'eq'")) "VARCHAR" else "INT"
      val filter = s"SELECT id FROM $table WHERE $e = ${if (decl == "INT") "1" else "'eq'"}"
      Seq(
        s"query field [$e]"       -> field(e, PainlessContextType.Query),
        s"query filter [$filter]" -> criteria(filter, Some(PainlessContextType.Query)),
        s"processor [$e]"         -> processor(e, decl)
      )
    }

  /** An arm's equality: `a == b ?`, `a.compareTo(b) == 0 ?`, `a.isEqual(b) ?`. */
  private val arms = Seq(
    """(\w+) == (\w+) \?""".r,
    """(\w+)\.compareTo\((\w+)\) == 0 \?""".r,
    """(\w+)\.isEqual\((\w+)\) \?""".r
  )

  /** A BOUND operand -- a parameter or a local -- is a `def` reference; a literal is not. */
  private def bound(operand: String): Boolean = operand.matches("(param|left)\\d+")

  "every simple-CASE arm" should "compare known operands only, in every context" in {
    simpleCaseRenderings should not be empty
    val offences = simpleCaseRenderings.flatMap { case (where, script) =>
      val found = arms.flatMap(_.findAllMatchIn(script)).filterNot { m =>
        m.group(1) == "null" || m.group(2) == "null"
      }
      if (found.isEmpty) Seq(s"$where: no arm found in $script")
      else
        found.flatMap { m =>
          val operands = Seq(m.group(1), m.group(2)).filter(bound)
          val guard = s"${PainlessNullLogic.allKnown(operands)} && "
          if (operands.nonEmpty && script.substring(0, m.start).endsWith(guard)) None
          else Some(s"$where: [${m.matched}] not preceded by [$guard] in $script")
        }
    }
    withClue(offences.mkString("\n", "\n", "\n")) {
      offences shouldBe empty
    }
  }

  // ------------------------------------------------------------------------------ contexts

  "the Processor render of a null test" should "differ from the Query render only in the declaration" in {
    bareOperands.foreach { o =>
      Seq("IS NULL", "IS NOT NULL").foreach { op =>
        val sql = s"SELECT id FROM $table WHERE $o $op"
        withClue(s"[$sql]: ") {
          criteriaBody(sql, PainlessContextType.Processor) shouldBe
          criteriaBody(sql, PainlessContextType.Query)
        }
      }
    }
  }

  // ------------------------------------------------------------------------------ pins

  /** The shapes this story fixes, before (the v0.25.0 bytes, quoted) -> after. */
  "the C3 / C4 shapes" should "render the bare null test and the guarded arm" in {
    val n = "def param1 = (doc['n'].size() == 0 ? null : doc['n'].value); "
    val m = "def param2 = (doc['m'].size() == 0 ? null : doc['m'].value); "
    val nLong = "def param2 = (param1 != null ? (def)(((long) param1)) : null); "
    val mLong =
      "def param3 = (doc['m'].size() == 0 ? null : doc['m'].value); " +
      "def param4 = (param3 != null ? (def)(((long) param3)) : null); "
    // Q.e1 -- was `def param2 = param1 == null ? false : (param1  == null ); …`
    field("CASE WHEN n IS NULL THEN 'n' ELSE 'v' END", PainlessContextType.Query) shouldBe
    n + "def param2 = param1 == null; param2 ? \"n\" : \"v\""
    // Q.e2 -- was `def param2 = param1 == null ? false : (param1  != null ); …`
    field("CASE WHEN n IS NOT NULL THEN 'v' ELSE 'n' END", PainlessContextType.Query) shouldBe
    n + "def param2 = param1 != null; param2 ? \"v\" : \"n\""
    // Q.e4
    field(
      "CASE WHEN n IS NULL OR m IS NULL THEN 'n' ELSE 'v' END",
      PainlessContextType.Query
    ) shouldBe
    n + m + "def param3 = (param1 == null) || (param2 == null); param3 ? \"n\" : \"v\""
    // F1 -- was `def param2 = param1 == null ? false : (param1  == null ); …`
    criteria(
      s"SELECT id FROM $table WHERE CASE WHEN n IS NULL THEN 1 ELSE 0 END = 1",
      Some(PainlessContextType.Query)
    ) shouldBe n + "def param2 = param1 == null; def left1 = param2 ? 1 : 0; left1 == 1"
    // P.e1 -- the bytes T0-1 `A.drift1` ran in ingest on ES 8.18.3: 'n' for a NULL and a missing n
    processor("CASE WHEN n IS NULL THEN 'n' ELSE 'v' END") shouldBe
    "def param1 = ctx.n; def param2 = param1 == null; ctx.out = param2 ? \"n\" : \"v\""
    // Q.e5 -- was `… param2 == param4 ? 1 : 0`
    field("CASE n WHEN m THEN 1 ELSE 0 END", PainlessContextType.Query) shouldBe
    n + nLong + mLong + "param2 != null && param4 != null && param2 == param4 ? 1 : 0"
    // P.e5
    processor("CASE n WHEN m THEN 1 ELSE 0 END", "INT") shouldBe
    "def param1 = ctx.n; def param2 = (param1 != null ? (def)(((long) param1)) : null); " +
    "def param3 = ctx.m; def param4 = (param3 != null ? (def)(((long) param3)) : null); " +
    "ctx.out = param2 != null && param4 != null && param2 == param4 ? 1 : 0"
    // Q.r3 -- was `… param2 == param4 ? 1 : param2 == param5 ? 2 : 0`
    field("CASE n WHEN m THEN 1 WHEN 4 THEN 2 ELSE 0 END", PainlessContextType.Query) shouldBe
    n + nLong + mLong + "def param5 = 4; " +
    "param2 != null && param4 != null && param2 == param4 ? 1 : " +
    "param2 != null && param5 != null && param2 == param5 ? 2 : 0"
  }

  /** What this story must NOT move: the bytes v0.25.0 renders for the same statements. */
  "the controls" should "render their v0.25.0 bytes" in {
    val n = "def param1 = (doc['n'].size() == 0 ? null : doc['n'].value); "
    val q = PainlessContextType.Query
    // Q.e3 / P.e3 -- ISNULL
    field("CASE WHEN ISNULL(n) THEN 'n' ELSE 'v' END", q) shouldBe
    n + "param1 == null ? \"n\" : \"v\""
    processor("CASE WHEN ISNULL(n) THEN 'n' ELSE 'v' END") shouldBe
    "def param1 = ctx.n; ctx.out = param1 == null ? \"n\" : \"v\""
    // Q.e7 / P.e7 -- the varchar arm, already guarded
    field("CASE f WHEN c THEN 1 ELSE 0 END", q) shouldBe
    "def param1 = (doc['f'].size() == 0 ? null : doc['f'].value); " +
    "def param2 = (param1 != null ? String.valueOf(param1) : null); " +
    "def param3 = (doc['c'].size() == 0 ? null : doc['c'].value); " +
    "def param4 = (param3 != null ? String.valueOf(param3) : null); " +
    "param2 != null && param4 != null && param2.compareTo(param4) == 0 ? 1 : 0"
    processor("CASE f WHEN c THEN 1 ELSE 0 END", "INT") shouldBe
    "def param1 = ctx.f; def param2 = (param1 != null ? String.valueOf(param1) : null); " +
    "def param3 = ctx.c; def param4 = (param3 != null ? String.valueOf(param3) : null); " +
    "ctx.out = param2 != null && param4 != null && param2.compareTo(param4) == 0 ? 1 : 0"
    // Q.e8 / P.e8, Q.e9 / P.e9 -- the searched `=`
    field("CASE WHEN n = m THEN 1 ELSE 0 END", q) shouldBe
    n + "def param2 = (doc['m'].size() == 0 ? null : doc['m'].value); def left1 = param1; " +
    "def param3 = (left1 == null || param2 == null ? false : ((left1 == param2))); param3 ? 1 : 0"
    processor("CASE WHEN n = m THEN 1 ELSE 0 END", "INT") shouldBe
    "def param1 = ctx.n; def param2 = ctx.m; def left1 = param1; " +
    "def param3 = (left1 == null || param2 == null ? false : ((left1 == param2))); " +
    "ctx.out = param3 ? 1 : 0"
    field("CASE WHEN n = n THEN 1 ELSE 0 END", q) shouldBe
    n + "def left1 = param1; " +
    "def param2 = (left1 == null || param1 == null ? false : ((left1 == param1))); param2 ? 1 : 0"
    processor("CASE WHEN n = n THEN 1 ELSE 0 END", "INT") shouldBe
    "def param1 = ctx.n; def left1 = param1; " +
    "def param2 = (left1 == null || param1 == null ? false : ((left1 == param1))); " +
    "ctx.out = param2 ? 1 : 0"
    // Q.e17 / P.e17 -- a guarded comparison
    field("CASE WHEN n > 1 THEN 'g' ELSE 'l' END", q) shouldBe
    n + "def param2 = param1 == null ? false : (param1 > 1); param2 ? \"g\" : \"l\""
    processor("CASE WHEN n > 1 THEN 'g' ELSE 'l' END") shouldBe
    "def param1 = ctx.n; def param2 = param1 == null ? false : (param1 > 1); " +
    "ctx.out = param2 ? \"g\" : \"l\""
    // F2 -- the ISNULL filter
    criteria(
      s"SELECT id FROM $table WHERE CASE WHEN ISNULL(n) THEN 1 ELSE 0 END = 1",
      Some(q)
    ) shouldBe n + "def left1 = param1 == null ? 1 : 0; left1 == 1"
    // Q.r8 -- WhenInstants, guarded already. `d` is declared DATE here, so the instant is taken at
    // its UTC midnight (a column mapped `date` and read as a TIMESTAMP renders no floor).
    field("CASE d WHEN d THEN 1 ELSE 0 END", q) shouldBe
    "def param1 = (doc['d'].size() == 0 ? null : doc['d'].value); " +
    "def param2 = (param1 != null ? " +
    "(def)(Math.floor(param1.toInstant().toEpochMilli() / 86400000.0) * 86400000.0) : null); " +
    "param2 != null && param2 != null && param2 == param2 ? 1 : 0"
    // Q.r12 / P.r12 -- WhenNumbers in a query, the varchar arm in a processor
    field("CASE n WHEN m THEN 'eq' ELSE 'ne' END", q) shouldBe
    n + "def param2 = (doc['m'].size() == 0 ? null : doc['m'].value); " +
    "param1 != null && param2 != null && param1 == param2 ? \"eq\" : \"ne\""
    processor("CASE n WHEN m THEN 'eq' ELSE 'ne' END") shouldBe
    "def param1 = ctx.n; def param2 = (param1 != null ? String.valueOf(param1) : null); " +
    "def param3 = ctx.m; def param4 = (param3 != null ? String.valueOf(param3) : null); " +
    "ctx.out = param2 != null && param4 != null && param2.compareTo(param4) == 0 ? \"eq\" : \"ne\""
  }

  "PainlessNullLogic" should "spell the rule" in {
    PainlessNullLogic.isNullTest(IS_NULL) shouldBe true
    PainlessNullLogic.isNullTest(IS_NOT_NULL) shouldBe true
    PainlessNullLogic.isNullTest(app.softnetwork.elastic.sql.operator.EQ) shouldBe false
    PainlessNullLogic.nullTest("p", IS_NULL) shouldBe "p == null"
    PainlessNullLogic.nullTest("p", IS_NOT_NULL) shouldBe "p != null"
    an[IllegalArgumentException] should be thrownBy
    PainlessNullLogic.nullTest("p", app.softnetwork.elastic.sql.operator.EQ)
    PainlessNullLogic.anyNull(Seq("a", "b")) shouldBe "a == null || b == null"
    PainlessNullLogic.allKnown(Seq("a", "b")) shouldBe "a != null && b != null"
    // the one- and two-operand forms the render path calls spell what the sequence form spells
    PainlessNullLogic.anyNull("a") shouldBe "a == null"
    PainlessNullLogic.anyNull(Seq("a")) shouldBe "a == null"
    PainlessNullLogic.allKnown("a") shouldBe "a != null"
    PainlessNullLogic.allKnown(Seq("a")) shouldBe "a != null"
    PainlessNullLogic.allKnown("a", "b") shouldBe PainlessNullLogic.allKnown(Seq("a", "b"))
    PainlessNullLogic.unknownIsFalse("a == null", "(a > 1)") shouldBe "a == null ? false : (a > 1)"
    // the census instrument: it flags the defect's shape and spares a legitimate guard
    guardedNullTest.findFirstIn("def param2 = param1 == null ? false : (param1  == null ); ") should
    not be empty
    guardedNullTest.findFirstIn(
      "(left1 == null || param2 == null ? false : ((left1  != null )))"
    ) should
    not be empty
    guardedNullTest.findFirstIn(
      "def param3 = param1 == null ? false : (param1 > 3); "
    ) shouldBe empty
  }
}
