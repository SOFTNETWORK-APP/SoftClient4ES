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

package app.softnetwork.elastic.client

import app.softnetwork.elastic.client.result.ElasticError
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.{CreateTable, GroupedRowOrder, NullGroup, SingleSearch}
import app.softnetwork.elastic.sql.schema.PrimaryKeyProcessor
import com.fasterxml.jackson.databind.ObjectMapper
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.collection.immutable.ListMap

/** TF-2c (D4, D5, F1, R7, A-3, R-2c-1) -- how a response's NULL groups are read: a level's
  * `NullGroup.siblingOf` aggregation is the level's row under the key NULL (Scala `null`, never the
  * text "null"), after the level's buckets, an empty one answering no row; a root guard
  * (`NullGroup.guardOf`) is merged into the levels it copies, by key; a window response's roots
  * group a NULL group with its level (F1); a NULL group inside a `nested` wrapper is read (R7).
  * Also the bodies a `too_many_buckets` refusal is resent without (R-2c-1) and A-3's key check.
  * Network-free (canned responses).
  */
class NullGroupReadingSpec extends AnyFlatSpec with Matchers with ElasticConversion {

  implicit val context: ConversionContext = NativeContext

  private val json = new ObjectMapper()

  /** A JSON string literal: a NULL group's NUL escaped, as Elasticsearch answers its name. */
  private def q(text: String): String = json.writeValueAsString(text)

  private def single(sql: String): SingleSearch =
    Parser(sql) match {
      case Right(s: SingleSearch) => s
      case other                  => fail(s"[$sql] expected a SingleSearch, got $other")
    }

  private def clientAggregations(ss: SingleSearch): ListMap[String, ClientAggregation] =
    ListMap(ss.sqlAggregations.toSeq.map { case (k, v) =>
      k -> sqlAggregationToClientAggregation(v)
    }: _*)

  private def response(aggs: String): String =
    s"""{"hits": {"total": {"value": 9, "relation": "eq"}, "hits": []}, "aggregations": {$aggs}}"""

  private def rows(sql: String, aggs: String): Seq[ListMap[String, Any]] = {
    val ss = single(sql)
    parseResponse(response(aggs), ss.fieldAliases, clientAggregations(ss)).get
  }

  /** A level's NULL group: its keyed `filters` aggregation, one bucket `null`. */
  private def nullGroup(level: String, bucket: String): String =
    s"""${q(NullGroup.siblingOf(level))}: {"buckets": {"null": $bucket}}"""

  private def number(v: Any): Double = v.toString.toDouble

  private val onePz = "SELECT pz, SUM(n) AS s FROM t GROUP BY pz"

  private val pzBuckets =
    """"pz": {"buckets": [{"key": "a", "doc_count": 1, "s": {"value": 1.0}},
      | {"key": "b", "doc_count": 1, "s": {"value": 2.0}}]}""".stripMargin

  // ------------------------------------------------------------------------------ one level (D4)

  "A level's NULL group" should "read as the level's row under a NULL key, after the level's buckets" in {
    // the NULL group first in the response object: the row is read last all the same
    val read =
      rows(onePz, nullGroup("pz", """{"doc_count": 2, "s": {"value": 5.0}}""") + ", " + pzBuckets)
    read.map(_.getOrElse("pz", "absent")) shouldBe Seq("a", "b", null)
    number(read.last("s")) shouldBe 5.0
    read.last.keySet shouldBe read.head.keySet
  }

  it should "answer no row when it holds no document" in {
    rows(onePz, pzBuckets + ", " + nullGroup("pz", """{"doc_count": 0, "s": {"value": 0.0}}"""))
      .map(_("pz")) shouldBe Seq("a", "b")
  }

  it should "be the only row of a GROUP BY every document of which has no key" in {
    val read = rows(
      onePz,
      """"pz": {"buckets": []}, """ + nullGroup("pz", """{"doc_count": 3, "s": {"value": 7.0}}""")
    )
    read should have size 1
    read.head("pz") shouldBe (null: Any)
  }

  // ------------------------------------------------------------------- the root guard (D1, D4)

  "A root guard" should "merge its chain into the levels it copies, by key, each NULL row last in its parent" in {
    val guard =
      s"""${q(NullGroup.guardOf("g"))}: {"buckets": {"null": {"doc_count": 4,
         | "g": {"buckets": [
         |   {"key": "x", "doc_count": 1, "pz": {"buckets": []},
         |    ${nullGroup("pz", """{"doc_count": 1, "s": {"value": 2.0}}""")}},
         |   {"key": "y", "doc_count": 1, "pz": {"buckets": []},
         |    ${nullGroup("pz", """{"doc_count": 1, "s": {"value": 6.0}}""")}}]},
         | ${nullGroup(
        "g",
        s"""{"doc_count": 2,
           | "pz": {"buckets": [{"key": "a", "doc_count": 1, "s": {"value": 3.0}}]},
           | ${nullGroup("pz", """{"doc_count": 1, "s": {"value": 4.0}}""")}}""".stripMargin
      )}}}}""".stripMargin
    val main =
      """"g": {"buckets": [{"key": "x", "doc_count": 2,
        | "pz": {"buckets": [{"key": "a", "doc_count": 1, "s": {"value": 1.0}}]}}]}""".stripMargin
    val read = rows("SELECT g, pz, SUM(n) AS s FROM t GROUP BY g, pz", main + ", " + guard)
    read.map(r => (r("g"), r("pz"), number(r("s")))) shouldBe Seq(
      ("x", "a", 1.0),
      ("x", null, 2.0),
      ("y", null, 6.0),
      (null, "a", 3.0),
      (null, null, 4.0)
    )
  }

  it should "leave a response without a NULL group as it is" in {
    val node = json.readTree(s"{$pzBuckets}")
    withNullGuardsMerged(node) should be theSameInstanceAs node
  }

  // ---------------------------------------------------------------- per root (F1), nested (R7)

  "A window response read per root" should "hold a level's NULL partition in the level's root (F1)" in {
    val (roots, _) = parseAggregationRoots(
      json.readTree(
        response(
          nullGroup("pz", """{"doc_count": 1, "s": {"value": 5.0}}""") + ", " + pzBuckets +
          """, "pk": {"buckets": [{"key": "x", "doc_count": 3, "s": {"value": 7.0}}]}"""
        )
      ),
      ListMap.empty,
      ListMap.empty
    )
    roots.keys.toSeq shouldBe Seq("pz", "pk")
    roots("pz").map(_("pz")) shouldBe Seq("a", "b", null)
    roots("pk").map(_("pk")) shouldBe Seq("x")
  }

  it should "hold a guard in the root of the level it copies (F1)" in {
    val (roots, _) = parseAggregationRoots(
      json.readTree(
        response(
          """"g": {"buckets": [{"key": "x", "doc_count": 1, "pz": {"buckets": [{"key": "a", "doc_count": 1}]}}]}, """ +
          s"""${q(NullGroup.guardOf("g"))}: {"buckets": {"null": {"doc_count": 1, "g": {"buckets": []},
             | ${nullGroup(
            "g",
            """{"doc_count": 1, "pz": {"buckets": [{"key": "b", "doc_count": 1}]}}"""
          )}}}}""".stripMargin
        )
      ),
      ListMap.empty,
      ListMap.empty
    )
    roots.keys.toSeq shouldBe Seq("g")
    roots("g").map(r => (r("g"), r("pz"))) shouldBe Seq(("x", "a"), (null, "b"))
  }

  it should "read a NULL group inside a nested wrapper, never as a wrapper itself (R7)" in {
    val (roots, _) = parseAggregationRoots(
      json.readTree(
        response(
          s""""nest": {"doc_count": 3, "lvl": {"buckets": [{"key": "k1", "doc_count": 2}]},
             | ${nullGroup("lvl", """{"doc_count": 1}""")}}""".stripMargin
        )
      ),
      ListMap.empty,
      ListMap.empty
    )
    roots.keys.toSeq shouldBe Seq("nest")
    roots("nest").map(_("lvl")) shouldBe Seq("k1", null)
  }

  // ------------------------------------------------------------------------- the row order (D5)

  "ONE level whose NULL group is kept" should "place its NULL row by its aggregate and cut it with the others" in {
    val sql = "SELECT pz, SUM(n) AS s FROM t GROUP BY pz ORDER BY s DESC LIMIT 2"
    val order = GroupedRowOrder.of(single(sql))
    order should not be empty
    // the buckets as Elasticsearch sends them, ordered by the level's terms `order` (s DESC)
    val bySumDesc =
      """"pz": {"buckets": [{"key": "b", "doc_count": 1, "s": {"value": 2.0}},
        | {"key": "a", "doc_count": 1, "s": {"value": 1.0}}]}""".stripMargin
    val read =
      rows(sql, bySumDesc + ", " + nullGroup("pz", """{"doc_count": 2, "s": {"value": 9.0}}"""))
    orderGroupedRows(read, order.get)(identity).map(withoutCarried(order.get)).map(_("pz")) shouldBe
    Seq(null, "b")
  }

  it should "keep its NULL row last under a DESC key order" in {
    val sql = "SELECT pz, SUM(n) AS s FROM t GROUP BY pz ORDER BY pz DESC LIMIT 3"
    val order = GroupedRowOrder.of(single(sql))
    order should not be empty
    val desc =
      """"pz": {"buckets": [{"key": "b", "doc_count": 1, "s": {"value": 2.0}},
        | {"key": "a", "doc_count": 1, "s": {"value": 1.0}}]}""".stripMargin
    val read = rows(sql, desc + ", " + nullGroup("pz", """{"doc_count": 2, "s": {"value": 9.0}}"""))
    orderGroupedRows(read, order.get)(identity).map(_("pz")) shouldBe Seq("b", "a", null)
  }

  // ------------------------------------------------- placing the NULL row alone (D5, AC10f, A-14)

  private val placedPz: GroupedRowOrder.Presorted = GroupedRowOrder.Presorted.Placed("pz")

  private def orderOf(sql: String): GroupedRowOrder = {
    val order = GroupedRowOrder.of(single(sql)).getOrElse(fail(s"[$sql] no order"))
    withClue(s"[$sql] ")(order.presorted shouldBe placedPz)
    order
  }

  /** ONE level's rows as Elasticsearch sends them (keys ascending, so its ties too), then the row
    * of its NULL group, which the reader appends last.
    */
  private def levelRows(
    column: String,
    values: Seq[Any],
    nullValue: Any
  ): Seq[ListMap[String, Any]] =
    values.zipWithIndex.map { case (v, i) =>
      ListMap[String, Any]("pz" -> f"k$i%02d", column -> v)
    } :+
    ListMap[String, Any]("pz" -> null, column -> nullValue)

  /** The rows `order` answers over rows Elasticsearch sends in the ORDER BY's order: the answer of
    * sorting every row (`Presorted.Sorted`), by the same comparison.
    */
  private def placed(order: GroupedRowOrder, rows: Seq[ListMap[String, Any]]): Seq[Any] = {
    val answer = orderGroupedRows(rows, order)(identity)
    answer shouldBe
    orderGroupedRows(rows, order.copy(presorted = GroupedRowOrder.Presorted.Sorted(Seq("pz"))))(
      identity
    )
    answer.map(_("pz"))
  }

  /** The rows `order` answers over rows Elasticsearch sends in ANOTHER order: by the rule, the
    * others kept as they come, the NULL row between a row it does not sort before and one it sorts
    * strictly before (`neighbours`).
    */
  private def byTheRule(
    order: GroupedRowOrder,
    rows: Seq[ListMap[String, Any]]
  ): Seq[ListMap[String, Any]] = {
    val answer = orderGroupedRows(rows, order)(identity)
    withClue("the others kept as they come: ")(
      answer.filterNot(_("pz") == null) shouldBe
      rows.init.take(answer.size - 1)
    )
    answer
  }

  "The NULL row of ONE level" should "be placed where sorting every row puts it, the other rows kept in their order (AC10f)" in {
    val sumDesc = orderOf("SELECT pz, SUM(n) AS s FROM t GROUP BY pz ORDER BY s DESC")
    // flat values: above them, among them (after its ties), below them
    val flat = Seq(3.0, 3.0, 3.0, 3.0, 3.0)
    placed(sumDesc, levelRows("s", flat, 5.0)).indexOf(null) shouldBe 0
    placed(sumDesc, levelRows("s", flat, 3.0)).indexOf(null) shouldBe 5
    placed(sumDesc, levelRows("s", flat, 1.0)).indexOf(null) shouldBe 5
    // distinct values, descending as Elasticsearch orders them
    val distinct = Seq(10.0, 8.0, 6.0, 4.0, 2.0)
    placed(sumDesc, levelRows("s", distinct, 11.0)).indexOf(null) shouldBe 0
    placed(sumDesc, levelRows("s", distinct, 7.0)) shouldBe
    Seq("k00", "k01", null, "k02", "k03", "k04")
    placed(sumDesc, levelRows("s", distinct, 6.0)).indexOf(null) shouldBe 3
    placed(sumDesc, levelRows("s", distinct, 1.0)).indexOf(null) shouldBe 5
    // ties: after the rows it ties with, which keep Elasticsearch's order (by key)
    placed(sumDesc, levelRows("s", Seq(5.0, 5.0, 3.0, 3.0, 1.0), 3.0)) shouldBe
    Seq("k00", "k01", "k02", "k03", null, "k04")
    // a number of another class: compared as a number
    placed(sumDesc, levelRows("s", Seq(9L, 4L, 2L), 5.5)).indexOf(null) shouldBe 1
  }

  it should "be placed among groups with no value as Elasticsearch orders them, its own NULL value last (A-14)" in {
    val minAsc = orderOf("SELECT pz, MIN(n) AS m FROM t GROUP BY pz ORDER BY m ASC")
    // another group's MIN with no value keeps 0.25.0's place, +Infinity: last ascending, first
    // descending
    placed(minAsc, levelRows("m", Seq(1.0, 2.0, 3.0, null), 2.0)).indexOf(null) shouldBe 2
    placed(minAsc, levelRows("m", Seq(1.0, 2.0, 3.0, null), null)) shouldBe
    Seq("k00", "k01", "k02", "k03", null)
    val minDesc = orderOf("SELECT pz, MIN(n) AS m FROM t GROUP BY pz ORDER BY m DESC")
    placed(minDesc, levelRows("m", Seq(null, 3.0, 2.0, 1.0), 2.5)).indexOf(null) shouldBe 2
    // the NULL group's own NULL value: last under DESC too, as DuckDB places it
    placed(minDesc, levelRows("m", Seq(null, 3.0, 2.0, 1.0), null)).indexOf(null) shouldBe 4
    placed(minDesc, levelRows("m", Seq(3.0, 2.0, 1.0), null)).indexOf(null) shouldBe 3
    // ...so a LIMIT answers the groups with a value first (0.25.0's, DuckDB's)
    placed(
      orderOf("SELECT pz, MIN(n) AS m FROM t GROUP BY pz ORDER BY m DESC LIMIT 1"),
      levelRows("m", Seq(3.0, 2.0, 1.0), null)
    ) shouldBe Seq("k00")
    // another group's MAX with no value keeps 0.25.0's place, -Infinity (`lowNulls`): first
    // ascending, last descending
    val maxDesc = orderOf("SELECT pz, MAX(n) AS m FROM t GROUP BY pz ORDER BY m DESC")
    maxDesc.lowNulls shouldBe Set("m")
    placed(maxDesc, levelRows("m", Seq(9.0, 5.0, 1.0, null), null)).indexOf(null) shouldBe 4
    placed(maxDesc, levelRows("m", Seq(9.0, 5.0, 1.0, null), 6.0)).indexOf(null) shouldBe 1
    val maxAsc = orderOf("SELECT pz, MAX(n) AS m FROM t GROUP BY pz ORDER BY m ASC")
    placed(maxAsc, levelRows("m", Seq(null, 1.0, 5.0, 9.0), null)).indexOf(null) shouldBe 4
    placed(maxAsc, levelRows("m", Seq(1.0, 5.0, 9.0), null)).indexOf(null) shouldBe 3
    placed(maxAsc, levelRows("m", Seq(null, 1.0, 5.0, 9.0), 7.0)).indexOf(null) shouldBe 3
    val avgDesc = orderOf("SELECT pz, AVG(n) AS a FROM t GROUP BY pz ORDER BY a DESC")
    placed(avgDesc, levelRows("a", Seq(9.0, 3.0), null)).indexOf(null) shouldBe 2
  }

  it should "be skipped and cut with the others" in {
    val order =
      orderOf("SELECT pz, SUM(n) AS s FROM t GROUP BY pz ORDER BY s DESC LIMIT 2 OFFSET 1")
    (order.limit, order.offset) shouldBe ((Some(2), Some(1)))
    val distinct = Seq(10.0, 8.0, 6.0, 4.0, 2.0)
    placed(order, levelRows("s", distinct, 7.0)) shouldBe Seq("k01", null)
    placed(order, levelRows("s", distinct, 11.0)) shouldBe Seq("k00", "k01")
    placed(order, levelRows("s", distinct, 1.0)) shouldBe Seq("k01", "k02")
    placed(order.copy(offset = Some(5)), levelRows("s", distinct, 7.0)) shouldBe Seq("k04")
    placed(order.copy(offset = Some(10)), levelRows("s", distinct, 7.0)) shouldBe empty
    placed(order.copy(limit = Some(0)), levelRows("s", distinct, 7.0)) shouldBe empty
    placed(
      order.copy(offset = None, limit = None),
      levelRows("s", distinct, 7.0)
    ) should have size 6
    // one row, or none
    placed(order.copy(offset = None), levelRows("s", Nil, 7.0)) shouldBe Seq(null)
    orderGroupedRows(Seq.empty[ListMap[String, Any]], order)(identity) shouldBe empty
  }

  it should "be placed among rows Elasticsearch orders otherwise, which keep that order (A-14)" in {
    // a group with no value sent LAST (an AVG's NaN, as Elasticsearch 6.8 may order it): that
    // block is left out, the NULL row placed by value among the others
    val avgDesc = orderOf("SELECT pz, AVG(n) AS a FROM t GROUP BY pz ORDER BY a DESC")
    byTheRule(avgDesc, levelRows("a", Seq(9.0, 3.0, null), 5.0)).map(_("pz")) shouldBe
    Seq("k00", null, "k01", "k02")
    // ...or FIRST (Elasticsearch 8): after that block
    byTheRule(avgDesc, levelRows("a", Seq(null, 9.0, 3.0), 5.0)).map(_("pz")) shouldBe
    Seq("k00", "k01", null, "k02")
    byTheRule(avgDesc, levelRows("a", Seq(null, null, 9.0, 3.0), 10.0)).map(_("pz")) shouldBe
    Seq("k00", "k01", null, "k02", "k03")
    // the key first: Elasticsearch orders the level by the aggregate; the NULL row stays last
    val keyFirst = orderOf("SELECT pz, COUNT(*) AS c FROM t GROUP BY pz ORDER BY pz ASC, c DESC")
    val byCount = Seq("b" -> 5L, "a" -> 3L, "c" -> 1L, (null: String) -> 4L).map { case (k, c) =>
      ListMap[String, Any]("pz" -> k, "c" -> c)
    }
    byTheRule(keyFirst, byCount).map(_("pz")) shouldBe Seq("b", "a", "c", null)
    // ties by key DESC, which Elasticsearch breaks by key ASC: kept; the NULL row after its ties
    val tiesDesc =
      orderOf("SELECT pz, COUNT(*) AS c FROM t GROUP BY pz ORDER BY c DESC, pz DESC")
    val ties = Seq("a" -> 5L, "b" -> 3L, "c" -> 3L, "d" -> 1L)
    def counted(nullCount: Long): Seq[ListMap[String, Any]] =
      (ties :+ ((null: String) -> nullCount)).map { case (k, c) =>
        ListMap[String, Any]("pz" -> k, "c" -> c)
      }
    byTheRule(tiesDesc, counted(3L)).map(_("pz")) shouldBe Seq("a", "b", "c", null, "d")
    byTheRule(tiesDesc, counted(4L)).map(_("pz")) shouldBe Seq("a", null, "b", "c", "d")
    // two aggregates in the ORDER BY's order, as Elasticsearch orders them: the full sort's place
    val inOrder =
      orderOf("SELECT pz, COUNT(*) AS c, SUM(n) AS s FROM t GROUP BY pz ORDER BY c DESC, s DESC")
    def twoAggregates(rows: Seq[(Long, Double)], nullRow: (Long, Double)) =
      rows.zipWithIndex.map { case ((c, s), i) =>
        ListMap[String, Any]("pz" -> f"k$i%02d", "c" -> c, "s" -> s)
      } :+ ListMap[String, Any]("pz" -> null, "c" -> nullRow._1, "s" -> nullRow._2)
    placed(
      inOrder,
      twoAggregates(Seq(5L -> 10.0, 3L -> 9.0, 3L -> 2.0, 1L -> 7.0), 3L -> 5.0)
    ) shouldBe
    Seq("k00", "k01", null, "k02", "k03")
    // ...in another order (Elasticsearch orders by the SELECT's: s, then c): between neighbours
    val outOfOrder =
      orderOf("SELECT pz, SUM(n) AS s, COUNT(*) AS c FROM t GROUP BY pz ORDER BY c DESC, s DESC")
    val bySum = twoAggregates(Seq(1L -> 10.0, 3L -> 9.0, 5L -> 7.0, 3L -> 2.0), 3L -> 5.0)
    val answer = byTheRule(outOfOrder, bySum)
    answer.map(_("pz")) shouldBe Seq("k00", "k01", "k02", null, "k03")
    neighbours(outOfOrder, answer)
    // a date histogram under an aggregate ORDER BY (its buckets by key): between neighbours
    val months = GroupedRowOrder
      .of(
        single(
          "SELECT DATE_TRUNC(d, MONTH) AS k, COUNT(*) AS c FROM t GROUP BY DATE_TRUNC(d, MONTH) " +
          "ORDER BY c DESC"
        )
      )
      .getOrElse(fail("no order"))
    val level = months.presorted match {
      case GroupedRowOrder.Presorted.Placed(column) => column
      case other                                    => fail(s"$other")
    }
    val byMonth = (Seq(3L, 9L, 1L, 7L).zipWithIndex.map { case (c, i) =>
      ListMap[String, Any](level -> s"2024-0${i + 1}-01", "c" -> c)
    } :+ ListMap[String, Any](level -> null, "c" -> 5L)).map(r => r + ("pz" -> r(level)))
    val placedMonth = byTheRule(months, byMonth)
    placedMonth.map(_("c")) shouldBe Seq(3L, 9L, 5L, 1L, 7L)
    neighbours(months, placedMonth)
    // a last row that is no NULL group's (its group dropped, or empty): every row as it comes
    val keyed = levelRows("s", Seq(10.0, 8.0, 6.0), 0.0).init :+
      ListMap[String, Any]("pz" -> "k03", "s" -> 11.0)
    val sumDesc = orderOf("SELECT pz, SUM(n) AS s FROM t GROUP BY pz ORDER BY s DESC LIMIT 3")
    orderGroupedRows(keyed, sumDesc)(identity) shouldBe keyed.take(3)
    orderGroupedRows(keyed, sumDesc.copy(limit = None))(identity) shouldBe keyed
  }

  /** The NULL row of `answer` sits between a row it does not sort before and one it sorts strictly
    * before, by `order`'s sort keys (each a number here, all DESC).
    */
  private def neighbours(order: GroupedRowOrder, answer: Seq[ListMap[String, Any]]): Unit = {
    val i = answer.indexWhere(_("pz") == null)
    def key(r: ListMap[String, Any]): Seq[Double] =
      order.sortKeys.map { case (column, _) => number(r(column)) }
    def before(a: Seq[Double], b: Seq[Double]): Boolean =
      a.zip(b).find { case (x, y) => x != y }.exists { case (x, y) => x > y }
    val mine = key(answer(i))
    if (i > 0)
      withClue("after a row it does not sort before: ")(
        before(mine, key(answer(i - 1))) shouldBe false
      )
    if (i < answer.size - 1)
      withClue("before a row it sorts strictly before: ")(
        before(mine, key(answer(i + 1))) shouldBe true
      )
  }

  it should "read the cells of about log2(n) rows to place it, of every row to sort them" in {
    def reads(
      rows: Seq[ListMap[String, Any]],
      order: GroupedRowOrder
    ): (Int, Seq[ListMap[String, Any]]) = {
      var n = 0
      val answer = orderGroupedRows(rows, order) { r => n += 1; r }
      (n, answer)
    }
    val order = orderOf("SELECT pz, SUM(n) AS s FROM t GROUP BY pz ORDER BY s DESC LIMIT 1000")
    // 1,000 rows in the order, the NULL row in the middle
    val rows = levelRows("s", (1000 to 1 by -1).map(_.toDouble), 500.5)
    val (placing, answer) = reads(rows, order)
    placing should be <= 14
    answer should have size 1000
    answer.indexWhere(_("pz") == null) shouldBe 500
    val (sorting, sorted) =
      reads(rows, order.copy(presorted = GroupedRowOrder.Presorted.Sorted(Seq("pz"))))
    sorting shouldBe 1001
    sorted shouldBe answer
    // 990 values in no order (a date histogram under an aggregate ORDER BY) after a block of 10
    // groups with no value: the block's edge, then the place, each by bisection
    val permutation =
      Seq.fill[Any](10)(null) ++ (0 until 990).map(i => ((i * 7919L) % 990 + 1).toDouble)
    val shuffled = levelRows("s", permutation, 500.5)
    val (permuting, permuted) = reads(shuffled, order)
    permuting should be <= 24
    permuted should have size 1000
    val at = permuted.indexWhere(_("pz") == null)
    at should be > 10
    permuted.filterNot(_("pz") == null) shouldBe shuffled.init.take(999)
    neighbours(order, permuted.drop(10))
  }

  it should "be placed in a UNION ALL leg by the one-shot parse, by the leg's own key column" in {
    val sql = "SELECT pz, SUM(n) AS s FROM t GROUP BY pz ORDER BY s DESC LIMIT 2"
    val ss = single(sql)
    val order = orderOf(sql)
    // a second leg whose key is named otherwise: its rows are renamed to the first branch's
    // columns, its order's key column with them
    val other = single("SELECT qz, SUM(n) AS s FROM u GROUP BY qz ORDER BY s DESC LIMIT 2")
    GroupedRowOrder.of(other).map(_.presorted) shouldBe Some(GroupedRowOrder.Presorted.Placed("qz"))
    def leg(level: String, buckets: Seq[(String, Double)], nullSum: Double): String =
      response(
        s""""$level": {"buckets": [${buckets
          .map { case (k, s) => s"""{"key": "$k", "doc_count": 1, "s": {"value": $s}}""" }
          .mkString(", ")}]}, """ +
        nullGroup(level, s"""{"doc_count": 2, "s": {"value": $nullSum}}""")
      )
    def projection(of: SingleSearch, fields: Seq[String], o: GroupedRowOrder): LegProjection =
      LegProjection(of.fieldAliases, fields, Map.empty, clientAggregations(of), order = Some(o))
    def union(legs: String, second: LegProjection, o: GroupedRowOrder): Seq[ListMap[String, Any]] =
      parseResponseTree(
        json.readTree(legs),
        ss.fieldAliases,
        clientAggregations(ss),
        Seq("pz", "s"),
        legProjections = Seq(projection(ss, Seq("pz", "s"), o), second)
      ).get
    val same = s"""{"responses": [${leg("pz", Seq("b" -> 2.0, "a" -> 1.0), 9.0)}, ${leg(
      "pz",
      Seq("d" -> 5.0, "c" -> 4.0),
      1.0
    )}]}"""
    val answer = union(same, projection(ss, Seq("pz", "s"), order), order)
    answer.map(_("pz")) shouldBe Seq(null, "b", "d", "c")
    val sorted = order.copy(presorted = GroupedRowOrder.Presorted.Sorted(Seq("pz")))
    answer shouldBe union(same, projection(ss, Seq("pz", "s"), sorted), sorted)
    val renamed = s"""{"responses": [${leg("pz", Seq("b" -> 2.0, "a" -> 1.0), 9.0)}, ${leg(
      "qz",
      Seq("d" -> 5.0, "c" -> 4.0),
      4.5
    )}]}"""
    val otherOrder = GroupedRowOrder.of(other).getOrElse(fail("no order"))
    union(renamed, projection(other, Seq("qz", "s"), otherOrder), order).map(_("pz")) shouldBe
    Seq(null, "b", "d", null)
  }

  "The rows of several levels" should "place a NULL group's NULL value last under both directions, any other NULL where 0.25.0 did (A-14)" in {
    def ordered(sql: String, rows: Seq[(String, String, Any)]): Seq[(String, String)] = {
      val order = GroupedRowOrder.of(single(sql)).getOrElse(fail(s"[$sql] no order"))
      order.presorted shouldBe GroupedRowOrder.Presorted.Sorted(Seq("g", "pz"))
      orderGroupedRows(
        rows.map { case (g, pz, m) => ListMap[String, Any]("g" -> g, "pz" -> pz, "m" -> m) },
        order
      )(identity).map(r => (String.valueOf(r("g")), String.valueOf(r("pz"))))
    }
    // a NULL group's MIN with no value: below every value under DESC (was above: LIMIT 1 answered it)
    val mins = Seq(("x", "a", 3.0), ("x", null, null), ("y", "b", 5.0), ("y", null, 2.0))
    ordered(
      "SELECT g, pz, MIN(n) AS m FROM t GROUP BY g, pz ORDER BY m DESC LIMIT 1",
      mins
    ) shouldBe
    Seq(("y", "b"))
    ordered("SELECT g, pz, MIN(n) AS m FROM t GROUP BY g, pz ORDER BY m DESC", mins) shouldBe
    Seq(("y", "b"), ("x", "a"), ("y", "null"), ("x", "null"))
    // another group's MIN with no value keeps 0.25.0's place: first under DESC
    ordered(
      "SELECT g, pz, MIN(n) AS m FROM t GROUP BY g, pz ORDER BY m DESC",
      mins :+ (("z", "c", null))
    ) shouldBe Seq(("z", "c"), ("y", "b"), ("x", "a"), ("y", "null"), ("x", "null"))
    // a NULL group's MAX with no value: above every value under ASC (was below)
    val maxes = Seq(("x", "a", 3.0), ("x", null, null), ("y", "b", 5.0))
    ordered(
      "SELECT g, pz, MAX(n) AS m FROM t GROUP BY g, pz ORDER BY m ASC LIMIT 1",
      maxes
    ) shouldBe
    Seq(("x", "a"))
    ordered("SELECT g, pz, MAX(n) AS m FROM t GROUP BY g, pz ORDER BY m ASC", maxes) shouldBe
    Seq(("x", "a"), ("y", "b"), ("x", "null"))
    // the outer level's NULL group too
    ordered(
      "SELECT g, pz, MAX(n) AS m FROM t GROUP BY g, pz ORDER BY m ASC",
      maxes :+ ((null, "c", null))
    ) shouldBe Seq(("x", "a"), ("y", "b"), ("x", "null"), ("null", "c"))
  }

  it should "sort a shuffled mix of NULLs and values by ONE total order, never failing the sort's contract" in {
    // 64 rows (TimSort merges runs from 32 rows on, where an inconsistent comparison throws):
    // NULL groups' rows (a NULL key) and others, each sort value a NULL or a number, two keys
    val random = new scala.util.Random(20261229L)
    val rows = (0 until 64).map { i =>
      def cell: Any =
        if (random.nextInt(4) == 0) null else java.lang.Double.valueOf(random.nextInt(5).toDouble)
      ListMap[String, Any](
        "g"  -> s"g${i % 3}",
        "pz" -> (if (random.nextInt(3) == 0) null else s"p$i"),
        "m"  -> cell,
        "c"  -> cell
      )
    }
    def rank(r: ListMap[String, Any], column: String, low: Boolean, desc: Boolean): (Int, Double) =
      r(column) match {
        // a NULL group's NULL: last
        case null if r("pz") == null || r("g") == null => (2, 0.0)
        // any other NULL: first or last as 0.25.0 placed it
        case null => if (low == desc) (2, 0.0) else (0, 0.0)
        case v    => (1, if (desc) -number(v) else number(v))
      }
    Seq(
      "SELECT g, pz, MIN(n) AS m, COUNT(*) AS c FROM t GROUP BY g, pz ORDER BY m DESC, c ASC",
      "SELECT g, pz, MAX(n) AS m, COUNT(*) AS c FROM t GROUP BY g, pz ORDER BY m DESC, c DESC",
      "SELECT g, pz, MAX(n) AS m, COUNT(*) AS c FROM t GROUP BY g, pz ORDER BY m ASC, c ASC",
      "SELECT g, pz, MIN(n) AS m, COUNT(*) AS c FROM t GROUP BY g, pz ORDER BY m ASC, c DESC"
    ).foreach { sql =>
      withClue(s"[$sql] ") {
        val order = GroupedRowOrder.of(single(sql)).getOrElse(fail("no order"))
        val sorted = orderGroupedRows(rows, order)(identity)
        sorted should have size 64
        val keys = order.sortKeys.map { case (column, direction) =>
          (
            column,
            order.lowNulls.contains(column),
            direction == app.softnetwork.elastic.sql.query.Desc
          )
        }
        def ranked(r: ListMap[String, Any]): Seq[(Int, Double)] =
          keys.map { case (column, low, desc) => rank(r, column, low, desc) }
        sorted.sliding(2).foreach { case Seq(a, b) =>
          val (ra, rb) = (ranked(a), ranked(b))
          val first = ra.zip(rb).find { case (x, y) => x != y }
          withClue(s"$a before $b: ")(first.forall { case (x, y) =>
            x._1 < y._1 || (x._1 == y._1 && x._2 < y._2)
          } shouldBe true)
        }
      }
    }
  }

  // ------------------------------------------------------------- the bodies resent (R-2c-1)

  private val sum = """{"sum": {"field": "n"}}"""

  private def siblingBody(level: String, field: String): String =
    s"""${q(NullGroup.siblingOf(level))}: {"filters": {"filters": {"null": {"bool":
       | {"must_not": [{"exists": {"field": "$field"}}]}}}}, "aggs": {"s": $sum}}""".stripMargin

  "A body with NULL groups" should "be told from one without, and resent as main's body" in {
    val main =
      s"""{"query": {"match_all": {}}, "size": 0, "aggs": {
         | "pz": {"terms": {"field": "pz", "size": 65536}, "aggs": {"s": $sum}},
         | "nest": {"nested": {"path": "items"}, "aggs": {
         |   "sku": {"terms": {"field": "items.sku"}, "aggs": {"s": $sum}}}}}}""".stripMargin
    val sent =
      s"""{"query": {"match_all": {}}, "size": 0, "aggs": {
         | "pz": {"terms": {"field": "pz", "size": 65536}, "aggs": {"s": $sum}},
         | ${siblingBody("pz", "pz")},
         | ${q(NullGroup.guardOf("pz"))}: {"filters": {"filters": {"null": {"match_all": {}}}},
         |   "aggs": {"pz": {"terms": {"field": "pz"}}}},
         | "nest": {"nested": {"path": "items"}, "aggs": {
         |   "sku": {"terms": {"field": "items.sku"}, "aggs": {"s": $sum}},
         |   ${siblingBody("sku", "items.sku")}}}}}""".stripMargin
    NullGroupBodies.carries(sent) shouldBe true
    NullGroupBodies.carries(main) shouldBe false
    val resent = NullGroupBodies.without(sent)
    json.readTree(resent) shouldBe json.readTree(main)
    NullGroupBodies.carries(resent) shouldBe false
  }

  it should "warn naming the setting that refused it" in {
    NullGroupBodies.warning("t") should include("search.max_buckets")
    NullGroupBodies.warning("t") should include("'t'")
  }

  it should "be recognised by the ONE too-many-buckets predicate, product message included" in {
    // ES 8's measured product failure: the message, without the literal `too_many_buckets`
    val product = ElasticError(
      message = "search_phase_execution_exception - ; Trying to create too many buckets. Must be " +
        "less than or equal to: [65536] but this number of buckets was exceeded.",
      statusCode = Some(400)
    )
    SubqueryResolver.mentionsTooManyBuckets(product) shouldBe true
    SubqueryResolver.mentionsTooManyBuckets(
      ElasticError(message = "x", cause = Some(new RuntimeException("too_many_buckets_exception")))
    ) shouldBe true
    SubqueryResolver.mentionsTooManyBuckets(
      ElasticError(message = "index_not_found_exception")
    ) shouldBe
    false
  }

  it should "be read from an _msearch item refused as a whole, its reason only in a cause (R0-1)" in {
    // the shape the ES 8 Java client hands back for a failed item: the phase exception's own reason
    // empty, the product message under `caused_by` -- invisible to `_shards` (`ShardFailures.error`)
    val refused =
      "Trying to create too many buckets. Must be less than or equal to: [40] but this number of " +
      "buckets was exceeded."
    val es8 = json.readTree(
      s"""{"took": 3, "responses": [
         | {"took": 1, "timed_out": false,
         |  "_shards": {"total": 1, "successful": 1, "skipped": 0, "failed": 0},
         |  "hits": {"total": {"value": 0, "relation": "eq"}, "hits": []}, "status": 200},
         | {"error": {"root_cause": [], "type": "search_phase_execution_exception", "reason": "",
         |   "phase": "fetch", "grouped": true, "failed_shards": [],
         |   "caused_by": {"type": "too_many_buckets_exception", "reason": "$refused",
         |   "max_buckets": 40}}, "status": 400}]}""".stripMargin
    )
    ShardFailures.error(es8) shouldBe None
    val items = ShardFailures.itemErrors(es8)
    items.map(_.message) shouldBe Seq(
      s"Query 2: search_phase_execution_exception; too_many_buckets_exception: $refused"
    )
    items.map(_.statusCode) shouldBe Seq(Some(400))
    items.exists(SubqueryResolver.mentionsTooManyBuckets) shouldBe true
    // the item's own type alone -- all 0.25.0's `Query 2: ` read -- is not the refusal
    SubqueryResolver.mentionsTooManyBuckets(
      ElasticError(message = "Query 2: search_phase_execution_exception")
    ) shouldBe false
  }

  it should "be read from an _msearch item whose reason is only a root cause (ES 6.8)" in {
    val refused =
      "Trying to create too many buckets. Must be less than or equal to: [40] but was [41]."
    val es6 = json.readTree(
      s"""{"responses": [{"error": {"root_cause": [{"type": "too_many_buckets_exception",
         |   "reason": "$refused", "max_buckets": 40}], "type": "search_phase_execution_exception",
         |   "reason": "all shards failed", "phase": "query", "grouped": true}, "status": 503}]}""".stripMargin
    )
    val items = ShardFailures.itemErrors(es6)
    items.map(_.message) shouldBe Seq(
      "Query 1: search_phase_execution_exception: all shards failed; too_many_buckets_exception: " +
      refused
    )
    items.exists(SubqueryResolver.mentionsTooManyBuckets) shouldBe true
  }

  it should "read no item error where no item failed, nor any refusal in another item failure" in {
    // a single search's tree, and an `_msearch` every item of which answered
    ShardFailures.itemErrors(json.readTree(response(pzBuckets))) shouldBe Nil
    ShardFailures.itemErrors(
      json.readTree(s"""{"responses": [${response(pzBuckets)}, ${response(pzBuckets)}]}""")
    ) shouldBe Nil
    // another failure: read, never taken for the refusal the retry answers
    val other = ShardFailures.itemErrors(
      json.readTree(
        """{"responses": [{"error": {"root_cause": [{"type": "index_not_found_exception",
          | "reason": "no such index [x]"}], "type": "index_not_found_exception",
          | "reason": "no such index [x]"}, "status": 404}]}""".stripMargin
      )
    )
    other.map(_.message) shouldBe Seq("Query 1: index_not_found_exception: no such index [x]")
    other.map(_.statusCode) shouldBe Seq(Some(404))
    other.exists(SubqueryResolver.mentionsTooManyBuckets) shouldBe false
  }

  // ---------------------------------------------------------------- A-3: a NULL document key

  "A primary key check" should "name the first key column a document holds no value for" in {
    val keys = Array("a", "b")
    def key(document: String): Option[String] = IndicesApi.nullKeyOf(json.readTree(document), keys)
    key("""{"a":1,"b":"x"}""") shouldBe None
    key("""{"a":2,"b":null}""") shouldBe Some("b")
    key("""{"a":null,"b":null}""") shouldBe Some("a")
    // no such field: BulkApi would build the `_id` of an absent value
    key("""{"a":1}""") shouldBe Some("b")
    // 0, false and "" are values
    key("""{"a":0,"b":""}""") shouldBe None
    key("""{"a":false,"b":0}""") shouldBe None
    // a dotted column is a top-level field of the document, else the value along its path, as the
    // `_id` reads it
    def dotted(document: String): Option[String] =
      IndicesApi.nullKeyOf(json.readTree(document), Array("a.b"))
    dotted("""{"a.b":1}""") shouldBe None
    dotted("""{"a":{"b":1}}""") shouldBe None
    dotted("""{"a":{"b":null}}""") shouldBe Some("a.b")
    dotted("""{"a":null}""") shouldBe Some("a.b")
    dotted("""{"a":[{"b":1}]}""") shouldBe Some("a.b")
  }

  it should "read the document the row is written as: a NULL cell is a NULL field" in {
    import app.softnetwork.elastic.sql.serialization._
    val keys = Array("a", "b")
    val written: com.fasterxml.jackson.databind.JsonNode =
      ListMap[String, Any]("a" -> 1, "b" -> null, "c" -> 2)
    IndicesApi.nullKeyOf(written, keys) shouldBe Some("b")
    val complete: com.fasterxml.jackson.databind.JsonNode =
      ListMap[String, Any]("a" -> 1, "b" -> "x")
    IndicesApi.nullKeyOf(complete, keys) shouldBe None
  }

  it should "check an aggregation into a template key only: a NULL-aware key stores it (U7)" in {
    val template =
      Parser("CREATE TABLE k (a KEYWORD, b KEYWORD, c BIGINT, PRIMARY KEY (a, b))") match {
        case Right(ct: CreateTable) => ct.schema
        case other                  => fail(s"expected a CREATE TABLE, got $other")
      }
    val nullAware = template.copy(processors =
      Seq(PrimaryKeyProcessor(column = "_id", value = Seq("a", "b"), nullAware = true))
    )
    template.nullAwareKey shouldBe None
    nullAware.nullAwareKey should not be empty
    val grouped = single("SELECT a, b, SUM(n) AS c FROM t GROUP BY a, b")
    IndicesApi.checksNullKeys(grouped, template) shouldBe true
    // Amendment 2: its script writes the NULL group's own `_id`, as `BulkApi` builds it
    IndicesApi.checksNullKeys(grouped, nullAware) shouldBe false
    // the counterfactual: before the amendment's conjunct, the NULL-aware key was checked too
    (nullAware.primaryKey.nonEmpty && !grouped.returnsRows) shouldBe true
    // a SELECT of hits is never checked
    IndicesApi.checksNullKeys(single("SELECT a, b, n AS c FROM t"), template) shouldBe false
  }
}
