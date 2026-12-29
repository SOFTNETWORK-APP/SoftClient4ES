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

package app.softnetwork.elastic.sql.parser

import app.softnetwork.elastic.sql.function.aggregate._
import app.softnetwork.elastic.sql.query.{CreateTable, Insert, MultiSearch, SingleSearch}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** TF-2b -- a metric aggregate keeps its OVER clause.
  *
  *   - `hasOver` records an OVER written on COUNT, MIN, MAX, AVG, SUM, the STDDEV / VARIANCE family
  *     and the percentiles; `isWindowing = hasOver || buckets.nonEmpty || orderBy.isDefined` is the
  *     ONE predicate (D1, D2, AC5) -- `SUM(n) OVER ()` is a window, `SUM(n)` is not.
  *   - The render keeps `OVER ()`, so a statement is a fixed point of parse ∘ render (D3, AC6).
  *   - An ORDER BY, a frame or a LIMIT inside a metric aggregate's OVER is refused by name (R3,
  *     D5), except an ORDER BY that changes nothing, which is dropped (A-2, T0-14).
  *   - `PERCENTILE_CONT(p) OVER (ORDER BY col)` alone is the WITHIN GROUP spelling (D7).
  *   - A sort key constant over the result (a window over the whole result, the window itself, its
  *     alias or its position) is dropped where the statement is built (D11); a window varying by
  *     row as a sort key -- the window itself or its position, selected or not -- is named for the
  *     client to refuse (A-11), except in a body whose order nobody can see (a write's SELECT, a
  *     derived table, a CTE, a WHERE subquery) with no LIMIT, where it is dropped (NF-1).
  */
class AggregateWindowOverSpec extends AnyFlatSpec with Matchers {

  private def single(sql: String): SingleSearch = Parser(sql) match {
    case Right(s: SingleSearch) => s
    case other                  => fail(s"[$sql] expected a SingleSearch, got $other")
  }

  /** The window function of the statement's LAST select item. */
  private def fnOf(sql: String): WindowFunction =
    single(sql).select.fields.last.identifier.windows
      .getOrElse(fail(s"[$sql] holds no window function"))

  private def refusal(sql: String): String = Parser(sql) match {
    case Left(error) => error.msg
    case Right(stmt) => fail(s"[$sql] expected a refusal, got ${stmt.sql}")
  }

  private def sortNames(sql: String): Option[Seq[String]] =
    single(sql).orderBy.map(_.sorts.map(_.field.identifierName))

  private def sortCount(sql: String): Option[Int] = single(sql).orderBy.map(_.sorts.size)

  private val metrics: Seq[(String, Class[_])] = Seq(
    "COUNT(n)"   -> classOf[CountAgg],
    "MIN(n)"     -> classOf[MinAgg],
    "MAX(n)"     -> classOf[MaxAgg],
    "AVG(n)"     -> classOf[AvgAgg],
    "SUM(n)"     -> classOf[SumAgg],
    "STDDEV(n)"  -> classOf[ExtendedStatsAgg],
    "VAR_POP(n)" -> classOf[ExtendedStatsAgg]
  )

  // ---- AC5: one "has OVER" predicate ---------------------------------------------------------

  "a metric aggregate" should "be a window exactly when an OVER is written (AC5)" in {
    metrics.foreach { case (agg, cls) =>
      withClue(s"[$agg] ") {
        val plain = fnOf(s"SELECT $agg AS v FROM t")
        plain.getClass shouldBe cls
        plain.hasOver shouldBe false
        plain.isWindowing shouldBe false
        plain.wholeResult shouldBe false

        val whole = fnOf(s"SELECT id, $agg OVER () AS v FROM t")
        whole.getClass shouldBe cls
        whole.hasOver shouldBe true
        whole.isWindowing shouldBe true
        whole.partitionBy shouldBe empty
        whole.wholeResult shouldBe true

        val partitioned = fnOf(s"SELECT id, $agg OVER (PARTITION BY p) AS v FROM t")
        partitioned.hasOver shouldBe true
        partitioned.isWindowing shouldBe true
        partitioned.partitionBy.map(_.name) shouldBe Seq("p")
        partitioned.wholeResult shouldBe false
      }
    }
  }

  it should "hold for the percentiles, OVER (ORDER BY col) alone being the WITHIN GROUP spelling (D7)" in {
    Seq("PERCENTILE_CONT", "PERCENTILE_DISC").foreach { fn =>
      withClue(s"[$fn] ") {
        val withinGroup = fnOf(s"SELECT $fn(0.5) WITHIN GROUP (ORDER BY n) AS v FROM t")
        withinGroup shouldBe a[PercentileAgg]
        withinGroup.hasOver shouldBe false
        withinGroup.isWindowing shouldBe false

        val orderedOver = fnOf(s"SELECT $fn(0.5) OVER (ORDER BY n) AS v FROM t")
        orderedOver.hasOver shouldBe false
        orderedOver.isWindowing shouldBe false
        orderedOver shouldBe withinGroup

        val whole = fnOf(s"SELECT id, $fn(0.5) WITHIN GROUP (ORDER BY n) OVER () AS v FROM t")
        whole.hasOver shouldBe true
        whole.isWindowing shouldBe true
        whole.wholeResult shouldBe true

        val shorthand = fnOf(s"SELECT id, $fn(n, 0.5) OVER () AS v FROM t")
        shorthand.hasOver shouldBe true
        shorthand.isWindowing shouldBe true

        val partitioned = fnOf(s"SELECT id, $fn(0.5) OVER (PARTITION BY p ORDER BY n) AS v FROM t")
        partitioned.hasOver shouldBe true
        partitioned.isWindowing shouldBe true
        partitioned.partitionBy.map(_.name) shouldBe Seq("p")
      }
    }
    // the GROUP BY forms answer as their WITHIN GROUP twins (GP1-GP4)
    Seq[(String, String)](
      (
        "SELECT pz, PERCENTILE_CONT(0.5) OVER (ORDER BY n) AS p FROM t GROUP BY pz",
        "SELECT pz, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY n) AS p FROM t GROUP BY pz"
      ),
      (
        "SELECT pz, g, PERCENTILE_CONT(0.5) OVER (ORDER BY n) AS p FROM t GROUP BY pz, g " +
        "ORDER BY p DESC, pz, g LIMIT 2",
        "SELECT pz, g, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY n) AS p FROM t GROUP BY pz, g " +
        "ORDER BY p DESC, pz, g LIMIT 2"
      ),
      (
        "SELECT pz, PERCENTILE_CONT(0.5) OVER (ORDER BY n) AS p FROM t GROUP BY pz ORDER BY pz " +
        "LIMIT 2 OFFSET 1",
        "SELECT pz, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY n) AS p FROM t GROUP BY pz " +
        "ORDER BY pz LIMIT 2 OFFSET 1"
      ),
      (
        "SELECT PERCENTILE_CONT(0.5) OVER (ORDER BY n) AS p FROM t",
        "SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY n) AS p FROM t"
      )
    ).foreach { case (over, twin) =>
      withClue(s"[$over] ")(single(over).sql shouldBe single(twin).sql)
    }
  }

  "FIRST_VALUE, LAST_VALUE and ARRAY_AGG" should "stay windows without an OVER, with no OVER recorded (AC5)" in {
    Seq(
      "SELECT id, FIRST_VALUE(n) AS f FROM t",
      "SELECT id, LAST_VALUE(n) AS l FROM t",
      "SELECT ARRAY_AGG(id) AS l FROM t"
    ).foreach { sql =>
      withClue(s"[$sql] ") {
        val fn = fnOf(sql)
        fn.isWindowing shouldBe true
        fn.hasOver shouldBe false
      }
    }
  }

  "an identifier" should "read its window's isWindowing, the one predicate (D4)" in {
    single(
      "SELECT id, SUM(n) OVER () AS v FROM t"
    ).select.fields.last.identifier.isWindowing shouldBe
    true
    single("SELECT SUM(n) AS v FROM t").select.fields.last.identifier.isWindowing shouldBe false
    single("SELECT id, SUM(n) OVER () AS v FROM t").windowRowQuery shouldBe true
    single("SELECT id, SUM(n) OVER () AS v FROM t").fields shouldBe empty
  }

  // ---- AC6: the render keeps OVER --------------------------------------------------------------

  private def fixedPoint(sql: String): Unit = {
    val parsed = Parser(sql)
    withClue(s"did not parse: [$sql] -> $parsed ") { parsed.isRight shouldBe true }
    val stmt = parsed.toOption.get
    withClue(s"rendering of [$sql] was [${stmt.sql}] which ") {
      Parser(stmt.sql) shouldBe Right(stmt)
      Parser(stmt.sql).map(_.sql) shouldBe Right(stmt.sql)
    }
    ()
  }

  "the render" should "keep OVER () and PARTITION BY, a fixed point of parse and render (AC6)" in {
    val aggregates = Seq(
      "COUNT(*)",
      "COUNT(n)",
      "COUNT(DISTINCT n)",
      "SUM(n)",
      "MIN(n)",
      "MAX(n)",
      "AVG(n)",
      "STDDEV(n)",
      "STDDEV_POP(n)",
      "STDDEV_SAMP(n)",
      "VARIANCE(n)",
      "VAR_POP(n)",
      "VAR_SAMP(n)"
    )
    aggregates.foreach { agg =>
      fixedPoint(s"SELECT $agg AS v FROM t")
      fixedPoint(s"SELECT id, $agg OVER () AS v FROM t")
      fixedPoint(s"SELECT id, $agg OVER (PARTITION BY p) AS v FROM t")
      withClue(s"[$agg] ") {
        single(s"SELECT id, $agg OVER () AS v FROM t").sql should include("OVER ()")
        single(
          s"SELECT id, $agg OVER () AS v FROM t"
        ).select.fields.last.identifier.isWindowing shouldBe
        true
        single(s"SELECT $agg AS v FROM t").sql should not include "OVER"
      }
    }
    Seq("PERCENTILE_CONT", "PERCENTILE_DISC").foreach { fn =>
      fixedPoint(s"SELECT $fn(0.5) WITHIN GROUP (ORDER BY n) AS v FROM t")
      fixedPoint(s"SELECT $fn(n, 0.5) AS v FROM t")
      fixedPoint(s"SELECT $fn(0.5) OVER (ORDER BY n) AS v FROM t")
      fixedPoint(s"SELECT id, $fn(0.5) WITHIN GROUP (ORDER BY n) OVER () AS v FROM t")
      fixedPoint(s"SELECT id, $fn(n, 0.5) OVER () AS v FROM t")
      fixedPoint(s"SELECT id, $fn(0.5) OVER (PARTITION BY p ORDER BY n) AS v FROM t")
      withClue(s"[$fn] ") {
        single(s"SELECT id, $fn(0.5) WITHIN GROUP (ORDER BY n) OVER () AS v FROM t").sql should
        include(s"$fn(0.5) WITHIN GROUP (ORDER BY n) OVER ()")
        // the canonical form of the WITHIN GROUP spelling (D7)
        single(s"SELECT $fn(0.5) OVER (ORDER BY n) AS v FROM t").sql should not include "OVER"
      }
    }
  }

  // ---- AC3: R3 -- ORDER BY, a frame or LIMIT in a metric aggregate's OVER ---------------------

  "an ORDER BY, a frame or a LIMIT in a metric aggregate's OVER" should "be refused by name (AC3, R3)" in {
    val metric = "is not supported: an aggregate window takes PARTITION BY only"
    Seq(
      "SELECT id, n, SUM(n) OVER (ORDER BY id) AS s FROM t" -> "SUM(n) OVER (ORDER BY id",
      "SELECT id, pz, COUNT(*) OVER (PARTITION BY pz ORDER BY id) AS c FROM t" -> "PARTITION BY pz ORDER BY id",
      "SELECT id, pz, SUM(n) OVER (PARTITION BY pz LIMIT 2) AS s FROM t" -> "LIMIT 2",
      "SELECT id, AVG(n) OVER (ORDER BY id LIMIT 3) AS a FROM t" -> "AVG(n) OVER (ORDER BY id",
      "SELECT id, VAR_POP(n) OVER (ORDER BY id) AS v FROM t"     -> "OVER (ORDER BY id",
      "SELECT id, MAX(x) OVER (ORDER BY x DESC NULLS FIRST) AS m FROM t" -> "MAX(x) OVER (ORDER BY x DESC",
      "SELECT id, n, COUNT(*) OVER (ORDER BY n) AS c FROM t" -> "OVER (ORDER BY n",
      "SELECT id, n, SUM(n) OVER (PARTITION BY pz ORDER BY id) AS s FROM t" -> "PARTITION BY pz ORDER BY id",
      "SELECT id, STDDEV(n) OVER (ORDER BY id) AS sd FROM t" -> "OVER (ORDER BY id",
      "SELECT id, MIN(x) OVER (ORDER BY x DESC) AS m FROM t" -> "MIN(x) OVER (ORDER BY x DESC",
      "SELECT id, MAX(x) OVER (ORDER BY id) AS m FROM t"     -> "MAX(x) OVER (ORDER BY id",
      "WITH c AS (SELECT id, SUM(n) OVER (ORDER BY id) AS s FROM t) SELECT id, s FROM c" -> "SUM(n) OVER (ORDER BY id",
      "SELECT id, SUM(n) OVER (ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS s FROM t" ->
      "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW",
      "SELECT id, SUM(n) OVER (PARTITION BY pz ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s FROM t" ->
      "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW"
    ).foreach { case (sql, clause) =>
      withClue(s"[$sql] ") {
        val message = refusal(sql)
        message should include(metric)
        message should include(clause)
        message should include("FIRST_VALUE, LAST_VALUE and ARRAY_AGG accept them")
        message should not include "TF-"
        message should not include "R3"
      }
    }
  }

  it should "refuse a percentile's LIMIT or frame, never its value column's ORDER BY (AC3, A-4)" in {
    val percentile =
      "is not supported: a percentile window takes PARTITION BY and the ORDER BY of its value column only"
    refusal("SELECT id, PERCENTILE_CONT(0.5) OVER (ORDER BY n LIMIT 2) AS p FROM t") should (
      include(percentile) and include("Remove LIMIT from the OVER clause")
    )
    refusal(
      "SELECT id, PERCENTILE_DISC(0.5) OVER (PARTITION BY pz ORDER BY n " +
      "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS p FROM t"
    ) should (include(percentile) and include("Remove the frame and any LIMIT"))
  }

  it should "admit an ORDER BY that changes nothing, and drop it (A-2, T0-14)" in {
    Seq(
      // the aggregate's own column, DESC for MAX, ASC for MIN: the extreme sorts first
      "SELECT id, MAX(x) OVER (ORDER BY x DESC) AS m FROM t"            -> Nil,
      "SELECT id, MIN(x) OVER (ORDER BY x) AS mi FROM t"                -> Nil,
      "SELECT id, MIN(x) OVER (ORDER BY x ASC NULLS LAST) AS mi FROM t" -> Nil,
      // a key constant in its partition: every row is a peer
      "SELECT id, pz, SUM(n) OVER (PARTITION BY pz ORDER BY pz) AS s FROM t"         -> Seq("pz"),
      "SELECT id, pz, SUM(n) OVER (PARTITION BY pz ORDER BY UPPER(pz)) AS s FROM t"  -> Seq("pz"),
      "SELECT id, pz, MAX(x) OVER (PARTITION BY pz ORDER BY x DESC) AS m FROM t"     -> Seq("pz"),
      "SELECT id, pz, MIN(x) OVER (PARTITION BY pz ORDER BY x) AS mi FROM t"         -> Seq("pz"),
      "SELECT id, pz, MAX(x) OVER (PARTITION BY pz ORDER BY x DESC, id) AS m FROM t" -> Seq("pz"),
      "SELECT id, pz, COUNT(*) OVER (PARTITION BY pz ORDER BY pz DESC) AS c FROM t"  -> Seq("pz")
    ).foreach { case (sql, partition) =>
      withClue(s"[$sql] ") {
        val fn = fnOf(sql)
        fn.orderBy shouldBe None
        fn.limit shouldBe None
        fn.hasOver shouldBe true
        fn.isWindowing shouldBe true
        fn.partitionBy.map(_.name) shouldBe partition
        // and the render is the window the engine computes, a fixed point
        single(sql).sql should not include "ORDER BY"
        fixedPoint(sql)
      }
    }
  }

  "FIRST_VALUE, LAST_VALUE, ARRAY_AGG, a ranking and a partitioned percentile" should "keep their ORDER BY and LIMIT (AC3)" in {
    Seq(
      "SELECT id, n, FIRST_VALUE(n) OVER (ORDER BY id) AS f FROM t",
      "SELECT UPPER(id) AS u, FIRST_VALUE(n) OVER (ORDER BY id) AS f FROM t",
      "SELECT FIRST_VALUE(n) OVER (ORDER BY id) AS f FROM t",
      "SELECT id, LAST_VALUE(n) OVER (PARTITION BY pz ORDER BY id) AS l FROM t",
      "SELECT id, pz, ARRAY_AGG(id) OVER (PARTITION BY pz ORDER BY id LIMIT 2) AS l FROM t",
      "SELECT id, ROW_NUMBER() OVER (PARTITION BY pz ORDER BY id) AS r FROM t",
      "SELECT id, pz, PERCENTILE_CONT(0.5) OVER (PARTITION BY pz ORDER BY n) AS p FROM t"
    ).foreach { sql =>
      withClue(s"[$sql] ") {
        val fn = fnOf(sql)
        fn.isWindowing shouldBe true
        fn match {
          case _: PercentileAgg => fn.partitionBy.map(_.name) shouldBe Seq("pz")
          case _                => fn.orderBy should not be empty
        }
      }
    }
    fnOf(
      "SELECT id, pz, ARRAY_AGG(id) OVER (PARTITION BY pz ORDER BY id LIMIT 2) AS l FROM t"
    ).limit
      .map(_.limit) shouldBe Some(2)
  }

  // ---- D11: a sort key constant over the result is dropped (R-8) ----------------------------

  "a sort key that is, or names, a window over the whole result" should "be dropped where the statement is built (D11)" in {
    // OB2, OB2o: by output name, by position
    sortNames("SELECT id, COUNT(*) OVER () AS c FROM t ORDER BY c, id LIMIT 3") shouldBe Some(
      Seq("id")
    )
    sortNames("SELECT id, COUNT(*) OVER () AS c FROM t ORDER BY 2, id LIMIT 3") shouldBe Some(
      Seq("id")
    )
    // OB3, OB5: the window itself, written only in ORDER BY
    sortNames("SELECT id FROM t ORDER BY COUNT(*) OVER ()") shouldBe None
    sortNames("SELECT id, n FROM t ORDER BY COUNT(*) OVER (), id LIMIT 3") shouldBe Some(Seq("id"))
    // FIRST_VALUE over the whole result: one value
    sortNames(
      "SELECT id, FIRST_VALUE(n) OVER (ORDER BY id) AS f FROM t ORDER BY f DESC, id"
    ) shouldBe
    Some(Seq("id"))
    // an UN-aliased window: by the window itself and by its position
    sortNames("SELECT id, SUM(n) OVER () FROM t ORDER BY SUM(n) OVER (), id") shouldBe
    Some(Seq("id"))
    sortNames("SELECT id, n, SUM(n) OVER () FROM t ORDER BY 3, id") shouldBe Some(Seq("id"))
    // an alias that is also a column's name names the output (SQL's ORDER BY resolution)
    sortNames("SELECT id, COUNT(*) OVER () AS n FROM t ORDER BY n") shouldBe None
    // nothing aggregates the dropped key any more (no auxiliary aggregation, no Case 4)
    single("SELECT id FROM t ORDER BY COUNT(*) OVER ()").sqlAggregations shouldBe empty
    single("SELECT id FROM t ORDER BY COUNT(*) OVER ()").sql should not include "ORDER BY"
    single("SELECT id, COUNT(*) OVER () AS c FROM t ORDER BY c, id LIMIT 3").sql should include(
      "ORDER BY id"
    )
  }

  it should "keep every other key (R-8)" in {
    // G7g, a column, a column whose name is not a whole-result output
    sortNames("SELECT id, n, SUM(n) OVER () AS s FROM t ORDER BY id LIMIT 3") shouldBe Some(
      Seq("id")
    )
    sortNames("SELECT c, COUNT(*) OVER () AS w FROM t ORDER BY c") shouldBe Some(Seq("c"))
    // the column an UN-aliased window reads is a column, not the window: its output name (`n`)
    // names nothing the sort can mean (CS1, CS2 -- both used to come back unsorted)
    sortNames("SELECT id, n, SUM(n) OVER () FROM t ORDER BY n") shouldBe Some(Seq("n"))
    sortNames("SELECT id, SUM(n) OVER () FROM t ORDER BY n") shouldBe Some(Seq("n"))
    sortNames("SELECT id, n, SUM(n) OVER () FROM t ORDER BY n DESC LIMIT 3") shouldBe Some(Seq("n"))
    sortNames("SELECT id, COUNT(id) OVER () FROM t ORDER BY id") shouldBe Some(Seq("id"))
    // a window in a calculation varies by row
    sortCount("SELECT id, n FROM t ORDER BY COUNT(*) OVER () + id") shouldBe Some(1)
    // ARRAY_AGG, partitioned FIRST_VALUE: their key or alias varies by row
    sortCount("SELECT id FROM t ORDER BY ARRAY_AGG(pk) OVER (PARTITION BY pz ORDER BY id)") shouldBe
    Some(1)
    sortNames(
      "SELECT id, pz, ARRAY_AGG(pk) OVER (PARTITION BY pz ORDER BY id) AS l FROM t ORDER BY l"
    ) shouldBe Some(Seq("l"))
    sortNames("SELECT id, ARRAY_AGG(pk) AS l FROM t ORDER BY l") shouldBe Some(Seq("l"))
    sortNames(
      "SELECT id, pz, FIRST_VALUE(n) OVER (PARTITION BY pz ORDER BY id) AS f FROM t ORDER BY f"
    ) shouldBe Some(Seq("f"))
    // OB1: a partitioned window's output; a ranking, LAST_VALUE: their value varies by row
    sortCount(
      "SELECT id, n, SUM(n) OVER (PARTITION BY pz) AS s FROM t ORDER BY s DESC, id LIMIT 3"
    ) shouldBe Some(2)
    sortCount("SELECT id, ROW_NUMBER() OVER (ORDER BY n) AS r FROM t ORDER BY r") shouldBe Some(1)
    sortCount("SELECT id, LAST_VALUE(n) OVER (ORDER BY id) AS l FROM t ORDER BY l") shouldBe Some(1)
    // OB4, OB6: a window varying by row written only in ORDER BY -- kept, for the client to refuse
    sortCount(
      "SELECT id FROM t WHERE pz IS NOT NULL ORDER BY SUM(n) OVER (PARTITION BY pz) DESC, id LIMIT 2"
    ) shouldBe Some(2)
    sortCount("SELECT id FROM t ORDER BY LAST_VALUE(n) OVER (ORDER BY id) DESC LIMIT 3") shouldBe
    Some(1)
    // a GROUP BY statement's sorts are not this rule's
    sortCount("SELECT k, COUNT(*) AS c FROM t GROUP BY k ORDER BY c DESC") shouldBe Some(1)
  }

  // ---- A-11: a window varying by row written only in ORDER BY --------------------------------

  "a window varying by row as a sort key" should "be named for the client to refuse, selected or not (A-11)" in {
    Seq(
      // OB4, OB6: written only in ORDER BY
      "SELECT id FROM t WHERE pz IS NOT NULL ORDER BY SUM(n) OVER (PARTITION BY pz) DESC, id LIMIT 2",
      "SELECT id FROM t ORDER BY LAST_VALUE(n) OVER (ORDER BY id) DESC LIMIT 3",
      // selected, and written again in ORDER BY (A11sel, its paged form, un-aliased)
      "SELECT id, SUM(n) OVER (PARTITION BY pz) AS s FROM t ORDER BY SUM(n) OVER (PARTITION BY pz) DESC, id LIMIT 3",
      "SELECT id, SUM(n) OVER (PARTITION BY pz) AS s FROM t ORDER BY SUM(n) OVER (PARTITION BY pz)",
      "SELECT id, SUM(n) OVER (PARTITION BY pz) FROM t ORDER BY SUM(n) OVER (PARTITION BY pz)",
      "SELECT id, n, ROW_NUMBER() OVER (ORDER BY n) AS r FROM t ORDER BY ROW_NUMBER() OVER (ORDER BY n)",
      "SELECT id, pz, FIRST_VALUE(n) OVER (PARTITION BY pz ORDER BY id) AS f FROM t " +
      "ORDER BY FIRST_VALUE(n) OVER (PARTITION BY pz ORDER BY id) DESC, id"
    ).foreach { sql =>
      withClue(s"[$sql] ") {
        // valid at parse: arrow's JOIN planner answers the JOIN form through DuckDB
        val stmt = single(sql)
        val message = stmt.rowVaryingWindowSort.getOrElse(fail("not named"))
        message should include("cannot be a sort key")
        message should startWith("ORDER BY ")
        message should not include "TF-"
      }
    }
    // selected, sorted by its position (A11selo): the position resolves to the window it names
    Seq(
      "SELECT id, SUM(n) OVER (PARTITION BY pz) AS s FROM t ORDER BY 2 DESC, id LIMIT 3" ->
      "SUM(n) OVER (PARTITION BY pz)",
      "SELECT id, LAST_VALUE(n) OVER (ORDER BY id) AS l FROM t ORDER BY 2" -> "LAST_VALUE(n) OVER",
      "SELECT id, n, ROW_NUMBER() OVER (ORDER BY n) AS r FROM t ORDER BY 3 DESC" -> "ROW_NUMBER()"
    ).foreach { case (sql, window) =>
      withClue(s"[$sql] ") {
        val message = single(sql).rowVaryingWindowSort.getOrElse(fail("not named"))
        message should startWith(s"ORDER BY $window")
        message should include("cannot be a sort key")
      }
    }
    Seq(
      // the alias of a selected window holds no window: Elasticsearch's own 400 (OB1, D-TF-7)
      "SELECT id, SUM(n) OVER (PARTITION BY pz) AS s FROM t ORDER BY s",
      "SELECT id FROM t ORDER BY id",
      "SELECT id, n, SUM(n) OVER () FROM t ORDER BY n",
      "SELECT id FROM t ORDER BY COUNT(*) OVER ()",
      "SELECT pz, COUNT(*) AS c FROM t GROUP BY pz ORDER BY c",
      "SELECT pz, COUNT(*) AS c FROM t GROUP BY pz ORDER BY 2"
    ).foreach(sql => withClue(s"[$sql] ")(single(sql).rowVaryingWindowSort shouldBe None))
  }

  // ---- NF-1: a body whose order nobody can see drops the key A-11 refuses ---------------------

  /** The ONE body of `sql`: the SELECT of an INSERT or a CTAS, else the first derived table (a CTE
    * reference included), else the first WHERE subquery.
    */
  private def bodyOf(sql: String): SingleSearch = {
    val body = Parser(sql) match {
      case Right(insert: Insert)      => insert.values.left.toOption
      case Right(create: CreateTable) => create.ddl.left.toOption
      case Right(s: SingleSearch) =>
        s.from.tables
          .flatMap(_.derived)
          .headOption
          .map(_.query)
          .orElse(s.whereSubqueries.headOption.map(_.query))
      case other => fail(s"[$sql] expected a statement with a body, got $other")
    }
    body match {
      case Some(b: SingleSearch) => b
      case other                 => fail(s"[$sql] expected a SELECT body, got $other")
    }
  }

  private def bodySorts(sql: String): Option[Seq[String]] =
    bodyOf(sql).orderBy.map(_.sorts.map(_.field.identifierName))

  private val sumBody = "SELECT id, SUM(n) OVER (PARTITION BY pz) AS s FROM t WHERE pz IS NOT NULL"

  private val rnBody =
    "SELECT id, n, ROW_NUMBER() OVER (ORDER BY n) AS r FROM t WHERE n IS NOT NULL"

  private val fvBody =
    "SELECT id, pz, FIRST_VALUE(n) OVER (PARTITION BY pz ORDER BY id) AS f FROM t WHERE pz IS NOT NULL"

  "a window varying by row as a sort key of a body whose order nobody can see" should "be dropped where the body is built, with no LIMIT (NF-1)" in {
    Seq(
      // writes: INSERT ... AS SELECT (WI1, WI1o, the AS-less spelling), CTAS (WCR1e, WCR1, WCF1)
      s"INSERT INTO u (id, s) AS $sumBody ORDER BY SUM(n) OVER (PARTITION BY pz) DESC" -> None,
      s"INSERT INTO u (id, s) AS $sumBody ORDER BY 2 DESC"                             -> None,
      s"INSERT INTO u (id, s) $sumBody ORDER BY 2 DESC"                                -> None,
      s"CREATE TABLE u AS $rnBody ORDER BY ROW_NUMBER() OVER (ORDER BY n) DESC"        -> None,
      s"CREATE TABLE u AS $rnBody ORDER BY 3 DESC"                                     -> None,
      s"CREATE OR REPLACE TABLE u AS $rnBody ORDER BY 3 DESC"                          -> None,
      s"CREATE TABLE u AS $fvBody ORDER BY 3 DESC, id" -> Some(Seq("id")),
      // a derived table, the window selected or written only in ORDER BY
      s"SELECT d.id, d.s FROM ($sumBody ORDER BY 2 DESC) d"                          -> None,
      "SELECT d.id FROM (SELECT id FROM t ORDER BY SUM(n) OVER (PARTITION BY pz)) d" -> None,
      // a CTE (its references are derived tables)
      "WITH c AS (SELECT id FROM t ORDER BY LAST_VALUE(n) OVER (ORDER BY id) DESC) SELECT id FROM c" ->
      None,
      // a WHERE subquery
      "SELECT id FROM t WHERE id IN (SELECT id FROM t ORDER BY SUM(n) OVER (PARTITION BY pz) DESC, id)" ->
      Some(Seq("id")),
      "SELECT id FROM t WHERE EXISTS (SELECT id FROM t ORDER BY ROW_NUMBER() OVER (ORDER BY n))" -> None
    ).foreach { case (sql, kept) =>
      withClue(s"[$sql] ") {
        val body = bodyOf(sql)
        body.orderBy.map(_.sorts.map(_.field.identifierName)) shouldBe kept
        body.rowVaryingWindowSort shouldBe None
      }
    }
    // CTAS renders its SELECT again as `INSERT INTO t AS <select>` (GatewayApi): the position form
    // (`ORDER BY 3`, rendered as the alias `r`, which Elasticsearch cannot sort on) is gone first, so
    // the text is the very text of the control (the same body with no ORDER BY, WCRc); the window's own
    // `OVER (ORDER BY n)` stays
    def ctasText(sql: String): String =
      s"INSERT INTO u AS ${bodyOf(sql).sql} ON CONFLICT DO NOTHING"
    val control = ctasText(s"CREATE TABLE u AS $rnBody")
    control should include("OVER (ORDER BY n ASC)")
    Seq(
      s"CREATE TABLE u AS $rnBody ORDER BY 3 DESC",
      s"CREATE TABLE u AS $rnBody ORDER BY ROW_NUMBER() OVER (ORDER BY n) DESC"
    ).foreach { sql =>
      withClue(s"[$sql] ") {
        val rendered = ctasText(sql)
        rendered shouldBe control
        bodySorts(rendered) shouldBe None
      }
    }
    // a set operation as a body: each branch alike; at the top, its branch keeps the key (A-11)
    Parser(
      "SELECT id FROM t ORDER BY SUM(n) OVER (PARTITION BY pz) UNION ALL SELECT id FROM u"
    ) match {
      case Right(top: MultiSearch) =>
        top.requests.head.rowVaryingWindowSort.isDefined shouldBe true
        SingleSearch.unordered(top) match {
          case body: MultiSearch =>
            body.requests.map(_.orderBy) shouldBe Seq(None, None)
            body.requests.last should be theSameInstanceAs top.requests.last
          case other => fail(s"expected a MultiSearch, got $other")
        }
      case other => fail(s"expected a MultiSearch, got $other")
    }
  }

  it should "keep it where the order is seen -- at the top, or with a LIMIT -- for the client to refuse (A-11)" in {
    Seq(
      s"INSERT INTO u (id, s) AS $sumBody ORDER BY 2 DESC LIMIT 3",
      s"CREATE TABLE u AS $rnBody ORDER BY ROW_NUMBER() OVER (ORDER BY n) DESC LIMIT 3",
      s"SELECT d.id FROM ($sumBody ORDER BY 2 DESC LIMIT 3) d",
      "SELECT id FROM t WHERE id IN (SELECT id FROM t ORDER BY SUM(n) OVER (PARTITION BY pz) LIMIT 2)"
    ).foreach { sql =>
      withClue(s"[$sql] ") {
        bodyOf(sql).rowVaryingWindowSort.getOrElse(fail("dropped")) should include(
          "cannot be a sort key"
        )
      }
    }
    // at the top of a statement (OB4s, A11selp's paged form): unchanged
    single(s"$sumBody ORDER BY 2 DESC").rowVaryingWindowSort.isDefined shouldBe true
    single(
      "SELECT id FROM t ORDER BY SUM(n) OVER (PARTITION BY pz)"
    ).rowVaryingWindowSort.isDefined shouldBe
    true
  }

  it should "leave every other body's sorts, and its very AST, as they were" in {
    // the alias of a selected window holds no window (OB1: Elasticsearch's own 400), a column, a
    // GROUP BY body, a window over the whole result (dropped by D11 already)
    bodySorts(s"INSERT INTO u (id, s) AS $sumBody ORDER BY s DESC") shouldBe Some(Seq("s"))
    bodySorts("SELECT d.id FROM (SELECT id FROM t ORDER BY id) d") shouldBe Some(Seq("id"))
    bodySorts(
      "CREATE TABLE u AS SELECT pz, COUNT(*) AS c FROM t GROUP BY pz ORDER BY c DESC"
    ) shouldBe
    Some(Seq("c"))
    bodySorts("SELECT d.id FROM (SELECT id FROM t ORDER BY COUNT(*) OVER (), id) d") shouldBe
    Some(Seq("id"))
    Seq(
      "SELECT id FROM t ORDER BY id",
      s"$sumBody ORDER BY s DESC",
      s"$sumBody ORDER BY 2 DESC LIMIT 3",
      "SELECT pz, COUNT(*) AS c FROM t GROUP BY pz ORDER BY 2",
      "SELECT id FROM t"
    ).foreach { sql =>
      withClue(s"[$sql] ") {
        val stmt = single(sql)
        SingleSearch.unordered(stmt) should be theSameInstanceAs stmt
      }
    }
  }
}
