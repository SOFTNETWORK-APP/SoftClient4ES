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

import app.softnetwork.elastic.sql.function.aggregate.WindowFunction
import app.softnetwork.elastic.sql.parser.Parser
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** TF-2b (R4, D6, AC4) -- a plain aggregate beside a column, with no GROUP BY, is refused by
  * `validate()`: the column has no value for the whole table. Before, Elasticsearch 7+ answered a
  * NULL beside an internal key (`sum#s`) and 6.8 the whole table's value on every row; DuckDB
  * refuses every one of these statements.
  *
  * Kept: an aggregate-only SELECT, a GROUP BY, a window (`OVER ()` included), a HAVING form (its
  * own rule's message), and -- A-3's fallback (T0-13) -- an item naming no column and no
  * row-variant value (a literal, `CURRENT_DATE`, `1 + 1`).
  *
  * TF-5: a materialized view refuses the window form too, so its refusal does not offer it.
  */
class PlainAggregateBesideRowsSpec extends AnyFlatSpec with Matchers {

  private val R4 = "cannot be selected beside the aggregate"

  private val Having = "cannot be selected when HAVING is present without a GROUP BY"

  /** The remedies, as a query and a materialized view read them (TF-5). */
  private val QueryRemedy =
    "without GROUP BY: add a GROUP BY, or write the aggregate as a window ("

  private val ViewRemedy =
    "without GROUP BY: add a GROUP BY. A materialized view stores no window function: compute the " +
    "window in a query on the view"

  private val CreateView = Seq(
    "CREATE MATERIALIZED VIEW v AS",
    "CREATE MATERIALIZED VIEW IF NOT EXISTS v AS",
    "CREATE OR REPLACE MATERIALIZED VIEW v AS",
    "CREATE OR REPLACE MATERIALIZED VIEW v REFRESH EVERY 30 SECONDS WITH (delay = '1s') AS"
  )

  private def refusal(sql: String): String = Parser(sql) match {
    case Left(error) => error.msg
    case Right(stmt) => fail(s"[$sql] expected a refusal, got ${stmt.sql}")
  }

  "a plain aggregate beside a column without GROUP BY" should "be refused by name (AC4)" in {
    Seq(
      "SELECT id, SUM(n) AS s FROM t"               -> ("id", "SUM(n)"),
      "SELECT id, COUNT(*) AS c FROM t LIMIT 3"     -> ("id", "COUNT(*)"),
      "SELECT UPPER(id) AS u, COUNT(*) AS c FROM t" -> ("UPPER(id)", "COUNT(*)"),
      "SELECT id, MAX(n) - MIN(n) AS r FROM t"      -> ("id", "aggregate M"),
      "SELECT id, COUNT(*) AS c, SUM(n) OVER (PARTITION BY pz) AS s FROM t" -> ("id", "COUNT(*)"),
      "SELECT *, COUNT(*) AS c FROM t"                                      -> ("*", "COUNT(*)"),
      "SELECT id, COUNT(DISTINCT pz) AS cd FROM t" -> ("id", "COUNT(DISTINCT pz)"),
      "SELECT id FROM t ORDER BY COUNT(*)"         -> ("id", "COUNT(*)"),
      "SELECT id, COALESCE(SUM(n), 0) AS s FROM t" -> ("id", "SUM(n)"),
      "SELECT id, CASE WHEN COUNT(*) > 1 THEN 1 ELSE 0 END AS k FROM t" -> ("id", "COUNT(*)"),
      "SELECT n * 2 AS n2, SUM(n) AS s FROM t"                          -> ("n", "SUM(n)"),
      "SELECT id, SUM(n) AS s FROM t WHERE pz = 'a'"                    -> ("id", "SUM(n)"),
      "SELECT id, DATEDIFF(MAX(d), MIN(d)) AS dd FROM t"                -> ("id", "aggregate M"),
      // the WITHIN GROUP spelling (D7): a plain aggregate
      "SELECT id, PERCENTILE_CONT(0.5) OVER (ORDER BY n) AS p FROM t" -> ("id", "PERCENTILE_CONT"),
      // a row-variant value is not excused (A-3)
      "SELECT _id, COUNT(*) AS c FROM t" -> ("_id", "COUNT(*)")
    ).foreach { case (sql, (column, aggregate)) =>
      withClue(s"[$sql] ") {
        val message = refusal(sql)
        message should startWith("Non-aggregated fields ")
        message should include(R4)
        message should include(column)
        message should include(aggregate)
        message should include(
          "without GROUP BY: add a GROUP BY, or write the aggregate as a window"
        )
        message should include("OVER ())")
        message should not include "TF-"
        message should not include "R4"
      }
    }
  }

  it should "be refused at every nesting the HAVING rule reaches, a view and a CTAS body included" in {
    Seq(
      // derived table (PO6), CTE, UNION ALL branch, IN subquery, JOIN leg
      "SELECT * FROM (SELECT id, SUM(n) AS s FROM t) d",
      "WITH c AS (SELECT id, SUM(n) AS s FROM t) SELECT id FROM c",
      "SELECT id, n FROM t UNION ALL SELECT id, SUM(n) AS s FROM u",
      "SELECT id FROM t WHERE id IN (SELECT id FROM u ORDER BY COUNT(*))",
      "SELECT a.id FROM t a JOIN (SELECT id, SUM(n) AS s FROM u) b ON a.id = b.id",
      // a materialized view's body, a CREATE TABLE ... AS body (D10)
      "CREATE MATERIALIZED VIEW v AS SELECT id, SUM(n) AS s FROM t",
      "CREATE TABLE dest AS SELECT id, SUM(n) AS s FROM t"
    ).foreach(sql => withClue(s"[$sql] ")(refusal(sql) should include(R4)))
    // the HAVING rule keeps its reach and its message at each of them (PO23..PO27)
    Seq(
      "SELECT * FROM (SELECT id, n FROM t HAVING COUNT(*) > 0) d",
      "WITH c AS (SELECT id, n FROM t HAVING COUNT(*) > 0) SELECT id FROM c",
      "SELECT id FROM t UNION ALL SELECT id FROM u HAVING COUNT(*) > 0",
      "SELECT id FROM t WHERE id IN (SELECT id FROM u HAVING COUNT(*) > 0)",
      "SELECT a.id FROM t a JOIN (SELECT id, n FROM u HAVING COUNT(*) > 0) b ON a.id = b.id"
    ).foreach { sql =>
      withClue(s"[$sql] ") {
        val message = refusal(sql)
        message should include(Having)
        message should not include R4
      }
    }
  }

  it should "offer a materialized view no window, created or replaced (TF-5)" in {
    CreateView.foreach { create =>
      withClue(s"[$create] ") {
        refusal(s"$create SELECT id, SUM(n) AS s FROM t") shouldBe
        "Non-aggregated fields id cannot be selected beside the aggregate SUM(n) without GROUP " +
        "BY: add a GROUP BY. A materialized view stores no window function: compute the window " +
        "in a query on the view"
        refusal(s"$create SELECT id FROM t ORDER BY COUNT(*)") should endWith(ViewRemedy)
        refusal(s"$create SELECT a.id, COUNT(b.id) AS c FROM t a JOIN u b ON a.id = b.id") should
        endWith(ViewRemedy)
      }
    }
  }

  it should "offer a view no window for a statement nested in its body either (TF-5)" in {
    // a JOIN's ON is the one place of a view's body whose subquery no refusal of the body's shape
    // stops first; the second one refuses a derived table's body, one level deeper
    Seq(
      "SELECT a.id FROM t a JOIN u b ON a.id = b.id AND a.id IN (SELECT id FROM w ORDER BY COUNT(*))",
      "SELECT a.id FROM t a JOIN u b ON a.id IN (SELECT d.id FROM (SELECT id, SUM(n) AS s FROM w) d)"
    ).foreach { body =>
      withClue(s"[$body] ") {
        refusal(body) should include(QueryRemedy)
        CreateView.foreach { create =>
          val message = refusal(s"$create $body")
          message should endWith(ViewRemedy)
          message should not include "OVER ("
        }
      }
    }
  }

  it should "keep the refusal of a view's shape first, which offers no window (TF-5)" in {
    Seq(
      "SELECT id, SUM(n) AS s FROM t UNION ALL SELECT id, n FROM u" -> "a set operation",
      "SELECT id, n FROM t UNION SELECT id, SUM(n) AS s FROM u"     -> "a set operation",
      "SELECT * FROM (SELECT id, SUM(n) AS s FROM t) d"             -> "a derived table",
      "SELECT a.id FROM t a JOIN (SELECT id, SUM(n) AS s FROM u) b ON a.id = b.id" ->
      "a derived table",
      "SELECT id FROM t WHERE id IN (SELECT id FROM u ORDER BY COUNT(*))" -> "a WHERE subquery"
    ).foreach { case (body, shape) =>
      CreateView.foreach { create =>
        withClue(s"[$create $body] ") {
          val message = refusal(s"$create $body")
          message should startWith(s"MATERIALIZED VIEW over $shape")
          message should not include "OVER ("
        }
      }
    }
  }

  it should "keep a query's and a CTAS's remedy, byte for byte (TF-5)" in {
    Seq(
      "SELECT id, SUM(n) AS s FROM t",
      "CREATE TABLE dest AS SELECT id, SUM(n) AS s FROM t",
      "CREATE OR REPLACE TABLE dest AS SELECT id, SUM(n) AS s FROM t"
    ).foreach { sql =>
      withClue(s"[$sql] ") {
        // right after a view's refusal, on the same thread: its wording does not outlive it
        refusal(s"${CreateView.head} SELECT id, SUM(n) AS s FROM t") should endWith(ViewRemedy)
        refusal(sql) shouldBe
        "Non-aggregated fields id cannot be selected beside the aggregate SUM(n) without GROUP " +
        "BY: add a GROUP BY, or write the aggregate as a window (SUM(n) OVER ())"
      }
    }
    // one statement, read as a view's body and as a query: neither wording is memoised
    Parser.parseUnvalidated(s"${CreateView.head} SELECT id, SUM(n) AS s FROM t") match {
      case Right(view: CreateMaterializedView) =>
        def asView = view.validate().swap.getOrElse("accepted")
        def asQuery = view.search.validate().swap.getOrElse("accepted")
        asView should endWith(ViewRemedy)
        asQuery should include(QueryRemedy)
        asView should endWith(ViewRemedy)
      case other => fail(s"expected a materialized view, got $other")
    }
  }

  it should "leave a view's other refusals and its accepted bodies as they are (TF-5)" in {
    Seq(
      // the HAVING rule, a rule of the grouped statement
      "SELECT id, n FROM t HAVING COUNT(*) > 0",
      "SELECT id, n, COUNT(*) AS c FROM t GROUP BY id"
    ).foreach { body =>
      withClue(s"[$body] ")(refusal(s"${CreateView.head} $body") shouldBe refusal(body))
    }
    Seq(
      "SELECT id, n FROM t",
      "SELECT pz, COUNT(*) AS c FROM t GROUP BY pz",
      "SELECT COUNT(*) AS c FROM t"
    ).foreach { body =>
      withClue(s"[$body] ")(Parser(s"${CreateView.head} $body").isRight shouldBe true)
    }
  }

  it should "leave the HAVING form its own rule's message (R4q, PO22)" in {
    refusal("SELECT id, n FROM t HAVING COUNT(*) > 0") shouldBe
    s"Non-aggregated fields id, n $Having"
    refusal("SELECT id, SUM(n) OVER (PARTITION BY pz) AS s FROM t HAVING SUM(n) > 1") should
    include(Having)
  }

  "a statement R4 does not cover" should "parse as before (AC4)" in {
    Seq(
      // aggregate-only, literals and computed constants beside an aggregate (A-3's fallback)
      "SELECT 1 AS one, COUNT(*) AS c FROM t",
      "SELECT NULL AS k, COUNT(*) AS c FROM t",
      "SELECT COUNT(*) AS c, MAX(n) - MIN(n) AS r FROM t",
      "SELECT 'x' AS k, SUM(n) AS s FROM t",
      "SELECT COUNT(*) AS c FROM t HAVING COUNT(*) > 0",
      "SELECT SUM(1) AS x FROM t HAVING COUNT(1) > 0",
      "SELECT ARRAY_AGG(id) AS l FROM t",
      "SELECT CURRENT_DATE AS d0, COUNT(*) AS c FROM t",
      "SELECT COUNT(*) AS c FROM t",
      "SELECT COALESCE(SUM(n), 0) AS s FROM t",
      "SELECT SUM(n) AS s, COUNT(*) AS c FROM t WHERE pz = 'a'",
      "SELECT CAST(1 AS INT) AS one, COUNT(*) AS c FROM t",
      "SELECT UPPER('x') AS k, COUNT(*) AS c FROM t",
      "SELECT 1 + 1 AS two, COUNT(*) AS c FROM t",
      "SELECT DATEDIFF(MAX(d), MIN(d)) AS dd FROM t",
      // GROUP BY
      "SELECT pz, COUNT(*) AS c FROM t WHERE pz IS NOT NULL GROUP BY pz",
      "SELECT pz, n, COUNT(*) AS c FROM t GROUP BY pz, n ORDER BY c DESC",
      // windows beside a column: no plain aggregate
      "SELECT id, COUNT(*) OVER () AS c FROM t",
      "SELECT id, SUM(n) OVER (PARTITION BY pz) AS s FROM t",
      "SELECT id, LAST_VALUE(n) AS l FROM t",
      "SELECT id, ARRAY_AGG(pk) AS l FROM t",
      "SELECT id, FIRST_VALUE(n) AS f FROM t",
      // an all-aggregate SELECT holding a window (R4f)
      "SELECT COUNT(*) AS c, COUNT(*) OVER () AS w FROM t",
      // an aggregate in a scalar subquery: the outer statement holds no aggregate (PO5)
      "SELECT id FROM t WHERE n > (SELECT AVG(n) FROM u)",
      // a plain row query
      "SELECT id, n FROM t"
    ).foreach { sql =>
      withClue(s"[$sql] ") {
        Parser(sql) match {
          case Right(_)    => succeed
          case Left(error) => fail(s"refused: ${error.msg}")
        }
      }
    }
    // a scalar subquery in SELECT (PO4) is not this rule's, whatever its own verdict
    Parser("SELECT id, (SELECT COUNT(*) FROM u) AS c FROM t").swap.toOption.map(_.msg) match {
      case Some(msg) => msg should not include R4
      case None      => succeed
    }
  }

  "the rule" should "name the first plain aggregate and every column item" in {
    val message = refusal("SELECT id, n, UPPER(pz) AS u, 1 AS one, SUM(n) AS s, MAX(x) AS m FROM t")
    message should include("Non-aggregated fields id, n, UPPER(pz) AS u cannot be selected")
    message should include("beside the aggregate SUM(n)")
    message should not include "1 AS one"
  }

  "the rule's reading of an item" should "answer what the walk answers, on every shape" in {
    // every SELECT item and ORDER BY key below: the shapes `firstPlainAggregate` decides without
    // walking (a column, `*`, ONE aggregate over a column -- windows included --, a chain whose own
    // aggregate is plain) and those it still walks (an aggregate inside a function, a CASE, an
    // arithmetic, a window in a calculation)
    val statements = Seq(
      "SELECT id, SUM(n) AS s FROM t",
      "SELECT id, COUNT(*) AS c FROM t LIMIT 3",
      "SELECT UPPER(id) AS u, COUNT(*) AS c FROM t",
      "SELECT id, MAX(n) - MIN(n) AS r FROM t",
      "SELECT id, COUNT(*) AS c, SUM(n) OVER (PARTITION BY pz) AS s FROM t",
      "SELECT *, COUNT(*) AS c FROM t",
      "SELECT id, COUNT(DISTINCT pz) AS cd FROM t",
      "SELECT id FROM t ORDER BY COUNT(*)",
      "SELECT id, COALESCE(SUM(n), 0) AS s FROM t",
      "SELECT id, CASE WHEN COUNT(*) > 1 THEN 1 ELSE 0 END AS k FROM t",
      "SELECT n * 2 AS n2, SUM(n) AS s FROM t",
      "SELECT id, DATEDIFF(MAX(d), MIN(d)) AS dd FROM t",
      "SELECT id, PERCENTILE_CONT(0.5) OVER (ORDER BY n) AS p FROM t",
      "SELECT 1 AS one, COUNT(*) AS c FROM t",
      "SELECT CURRENT_DATE AS d0, COUNT(*) AS c FROM t",
      "SELECT id, COUNT(*) OVER () AS c FROM t",
      "SELECT id, COUNT(*) OVER () AS c, SUM(n) OVER () AS s, MAX(x) OVER () AS m FROM t",
      "SELECT id, SUM(n) OVER (PARTITION BY pz) AS s FROM t",
      "SELECT id, LAST_VALUE(n) AS l FROM t",
      "SELECT id, ARRAY_AGG(pk) AS l FROM t",
      "SELECT id, FIRST_VALUE(n) AS f FROM t",
      "SELECT COUNT(*) AS c, COUNT(*) OVER () AS w FROM t",
      "SELECT id, COUNT(*) OVER () * 2 AS m FROM t",
      "SELECT id, n FROM t"
    )
    var windowsByOneTest = 0
    var walked = 0
    statements.foreach { sql =>
      val statement = Parser.parseUnvalidated(sql) match {
        case Right(s: SingleSearch) => s
        case other                  => fail(s"[$sql] $other")
      }
      val items =
        statement.select.fields.map(_.identifier) ++
        statement.orderBy.toSeq.flatMap(_.sorts.map(_.field))
      items.foreach { id =>
        id.functions match {
          case (w: WindowFunction) :: Nil if w.identifier.functions.isEmpty && w.isWindowing =>
            windowsByOneTest += 1
          case Nil                                     =>
          case _ if !SingleSearch.isPlainAggregate(id) => walked += 1
          case _                                       =>
        }
        withClue(s"[$sql] ${id.sql}: ") {
          SingleSearch.firstPlainAggregate(id) shouldBe
          id.referencedAggregatesWalk.find(SingleSearch.isPlainAggregate)
        }
      }
    }
    // canary: both sides are reached -- every OVER window above over a bare column (I2's three
    // included) is decided by one test, and the nested shapes still walk
    windowsByOneTest should be >= 7
    walked should be >= 5
  }
}
