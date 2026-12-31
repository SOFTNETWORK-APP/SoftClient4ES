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

import app.softnetwork.elastic.schema.Index
import app.softnetwork.elastic.sql.{BooleanValue, ObjectValue, StringValue, Value}
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.schema.{
  mapper,
  CompositeKey,
  IngestPipelineType,
  IngestProcessor,
  IngestProcessorType,
  PrimaryKeyProcessor,
  Table,
  TableType
}
import app.softnetwork.elastic.sql.transform.TermsGroupBy
import com.fasterxml.jackson.databind.JsonNode
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.collection.immutable.ListMap

/** TF-2c -- the ONE decision per GROUP BY level whether it answers its NULL group
  * (`SingleSearch.nullGroups`, D6), the order its rows take (`GroupedRowOrder`, D5), and the view
  * key that keeps a NULL group apart (`PrimaryKeyProcessor.nullAware`,
  * `TermsGroupBy.missingBucket`, D10).
  *
  * The D6 table was measured on both majors against DuckDB 1.5.5: a Keep level answered by the
  * counterfactual equals DuckDB; a Drop level was RIGHT at main and the counterfactual added a NULL
  * row DuckDB does not have. The refusals keep main's text.
  */
class NullGroupOfSpec extends AnyFlatSpec with Matchers {

  private def single(sql: String): SingleSearch =
    Parser(sql) match {
      case Right(ss: SingleSearch) => ss
      case other                   => fail(s"[$sql] expected a SingleSearch, got $other")
    }

  private def decisions(sql: String): Seq[(String, NullGroup)] = {
    val ss = single(sql)
    ss.buckets.map(b => b.name -> ss.nullGroupOf(b))
  }

  private val one = "SELECT pz, COUNT(*) AS c, SUM(n) AS s FROM t "
  private val two = "SELECT g, pz, COUNT(*) AS c FROM t "

  // ------------------------------------------------------------------------------- D6: the table

  "nullGroups" should "keep the NULL group of a level no condition removes" in {
    decisions(one + "GROUP BY pz") shouldBe Seq("pz" -> NullGroup.Keep)
    decisions(two + "GROUP BY g, pz") shouldBe Seq("g" -> NullGroup.Keep, "pz" -> NullGroup.Keep)
    // G12: WHERE keeps the NULL rows only
    decisions(one + "WHERE pz IS NULL GROUP BY pz") shouldBe Seq("pz" -> NullGroup.Keep)
  }

  it should "keep it under an aggregate-only HAVING, which filters the NULL group as any (H1 H8 H13)" in {
    decisions(one + "GROUP BY pz HAVING COUNT(*) > 1") shouldBe Seq("pz" -> NullGroup.Keep)
    decisions(one + "GROUP BY pz HAVING SUM(n) > 40") shouldBe Seq("pz" -> NullGroup.Keep)
    decisions(two + "GROUP BY g, pz HAVING COUNT(*) > 1") shouldBe
    Seq("g" -> NullGroup.Keep, "pz" -> NullGroup.Keep)
  }

  it should "drop it where a HAVING leaf filters the key (H2 H4 H5 H7)" in {
    Seq(
      "pz IS NOT NULL",
      "pz <> 'a'",
      "pz IN ('a', 'b')",
      "COUNT(*) > 1 AND pz <> 'a'"
    ).foreach { having =>
      withClue(having) {
        decisions(one + s"GROUP BY pz HAVING $having") shouldBe Seq("pz" -> NullGroup.Drop)
      }
    }
  }

  it should "drop only the level a HAVING key filter reads (H15 H16)" in {
    decisions(two + "GROUP BY g, pz HAVING g <> 'y'") shouldBe
    Seq("g" -> NullGroup.Drop, "pz" -> NullGroup.Keep)
    decisions(two + "GROUP BY g, pz HAVING pz IN ('a', 'b')") shouldBe
    Seq("g" -> NullGroup.Keep, "pz" -> NullGroup.Drop)
  }

  it should "drop it where a top-level WHERE conjunct rejects a NULL key (G13 H17)" in {
    Seq(
      "pz IS NOT NULL",
      "pz = 'a'",
      "pz <> 'a'",
      "pz IN ('a', 'b')",
      "pz LIKE 'a%'",
      "n > 1 AND pz IS NOT NULL"
    ).foreach { where =>
      withClue(where) {
        decisions(one + s"WHERE $where GROUP BY pz") shouldBe Seq("pz" -> NullGroup.Drop)
      }
    }
    // H17: WHERE drops the outer NULL group, the inner one is kept
    decisions(two + "WHERE g IS NOT NULL GROUP BY g, pz") shouldBe
    Seq("g" -> NullGroup.Drop, "pz" -> NullGroup.Keep)
  }

  it should "keep it where WHERE does not reject a NULL key on every row" in {
    Seq(
      // a disjunct may keep the NULL rows
      "pz = 'a' OR n > 1",
      // another column
      "n > 1",
      // a function of the key: COALESCE(pz, 'x') is 'x' on every NULL pz, so the NULL rows stay
      "COALESCE(pz, 'x') = 'x'"
    ).foreach { where =>
      withClue(where) {
        decisions(one + s"WHERE $where GROUP BY pz") shouldBe Seq("pz" -> NullGroup.Keep)
      }
    }
  }

  it should "keep every level of a window request, which has no GROUP BY" in {
    val ss = single("SELECT pz, SUM(n) OVER (PARTITION BY pz) AS w FROM t")
    ss.buckets should not be empty
    ss.buckets.foreach(b => ss.nullGroupOf(b) shouldBe NullGroup.Keep)
  }

  it should "be computed once per statement" in {
    val ss = single(two + "GROUP BY g, pz HAVING g <> 'y'")
    ss.nullGroups should be theSameInstanceAs ss.nullGroups
  }

  "a level's key" should "say whether it can be NULL: a column and a function of it can, a defaulted COALESCE cannot (D2)" in {
    single(one + "GROUP BY pz").buckets.head.keyMayBeNull shouldBe true
    // a chained function reads the key's nameless identifier: never its own `nullable`
    single(
      "SELECT UPPER(pz) AS k, COUNT(*) AS c FROM t GROUP BY UPPER(pz)"
    ).buckets.head.keyMayBeNull shouldBe true
    single(
      "SELECT ROUND(x, 1) AS k, COUNT(*) AS c FROM t GROUP BY ROUND(x, 1)"
    ).buckets.head.keyMayBeNull shouldBe true
    single(
      "SELECT COALESCE(pz, qz) AS k, COUNT(*) AS c FROM t GROUP BY COALESCE(pz, qz)"
    ).buckets.head.keyMayBeNull shouldBe true
    // a NULL test answers TRUE or FALSE
    single(
      "SELECT ISNULL(pz) AS k, COUNT(*) AS c FROM t GROUP BY ISNULL(pz)"
    ).buckets.head.keyMayBeNull shouldBe false
    single(
      "SELECT DATE_TRUNC(d, MONTH) AS k, COUNT(*) AS c FROM t GROUP BY DATE_TRUNC(d, MONTH)"
    ).buckets.head.keyMayBeNull shouldBe true
    single(
      "SELECT COALESCE(pz, 'none') AS k, COUNT(*) AS c FROM t GROUP BY COALESCE(pz, 'none')"
    ).buckets.head.keyMayBeNull shouldBe false
  }

  "a HAVING test of the key for NULL" should "keep main's refusal text (H3)" in {
    Parser(one + "GROUP BY pz HAVING pz IS NULL") match {
      case Left(error) => error.msg should startWith("HAVING cannot filter on pz IS NULL")
      case other       => fail(s"expected the refusal, got $other")
    }
  }

  // --------------------------------------------------------------------------- D5: row order

  "GroupedRowOrder" should "order ONE level whose NULL group is kept under an aggregate ORDER BY" in {
    // O13 / O12: the NULL row is placed by its aggregate, then cut with the others
    val order = GroupedRowOrder.of(single(one + "GROUP BY pz ORDER BY c DESC LIMIT 2"))
    order.map(_.sortKeys) shouldBe Some(Seq("c" -> Desc))
    order.flatMap(_.limit) shouldBe Some(2)
    // ... and keep the level's own size: its top n holds the global top n but the NULL row
    val ss = single(one + "GROUP BY pz ORDER BY c DESC LIMIT 2")
    GroupedRowOrder.levelSize(ss)(ss.buckets.head) shouldBe None
  }

  it should "cut ONE level whose NULL group is kept under a LIMIT, the NULL row last" in {
    GroupedRowOrder.of(single(one + "GROUP BY pz LIMIT 3")) shouldBe
    Some(GroupedRowOrder(Nil, Some(3)))
    GroupedRowOrder.of(single(one + "GROUP BY pz ORDER BY pz DESC LIMIT 3")) shouldBe
    Some(GroupedRowOrder(Nil, Some(3)))
  }

  it should "leave ONE level whose NULL group is dropped as main does" in {
    GroupedRowOrder.of(single(one + "WHERE pz IS NOT NULL GROUP BY pz LIMIT 3")) shouldBe None
    GroupedRowOrder.of(
      single(one + "GROUP BY pz HAVING pz <> 'a' ORDER BY c DESC LIMIT 3")
    ) shouldBe
    None
    // no LIMIT, no aggregate sort: the level's own order, the NULL row read last
    GroupedRowOrder.of(single(one + "GROUP BY pz ORDER BY pz DESC")) shouldBe None
  }

  it should "name the sort columns whose groups with no value Elasticsearch may order first" in {
    def heads(select: String, orderBy: String): Set[String] =
      GroupedRowOrder
        .of(single(s"SELECT pz, $select FROM t GROUP BY pz ORDER BY $orderBy LIMIT 2"))
        .map(_.headNulls)
        .getOrElse(fail(s"[$orderBy] no order"))
    // -Infinity for a MAX, +Infinity for a MIN, NaN for an AVG (first under DESC on 8 and 9)
    heads("MAX(n) AS m", "m ASC") shouldBe Set("m")
    heads("MAX(n) AS m", "m DESC") shouldBe empty
    heads("MIN(n) AS m", "m DESC") shouldBe Set("m")
    heads("MIN(n) AS m", "m ASC") shouldBe empty
    heads("AVG(n) AS a", "a DESC") shouldBe Set("a")
    heads("AVG(n) AS a", "a ASC") shouldBe empty
    heads("STDDEV(n) AS d", "d DESC") shouldBe Set("d")
    // 0 over no value, never NULL
    heads("COUNT(*) AS c, SUM(n) AS s", "c DESC, s DESC") shouldBe empty
    // a later key, and a key whose NULL group is a group of its own
    heads("COUNT(*) AS c, MIN(n) AS m", "c DESC, m DESC, pz DESC") shouldBe Set("m")
    GroupedRowOrder
      .of(single(two + "GROUP BY g, pz ORDER BY pz DESC LIMIT 4"))
      .map(o => (o.sortKeys, o.headNulls)) shouldBe Some((Seq("pz" -> Desc), Set.empty[String]))
  }

  it should "order ONE level with no NULL group where Elasticsearch may misplace a group with no value" in {
    val where = "WHERE pz IS NOT NULL GROUP BY pz "
    def of(select: String, rest: String): Option[GroupedRowOrder] =
      GroupedRowOrder.of(single(s"SELECT pz, $select FROM t $where$rest"))
    of("MIN(n) AS m", "ORDER BY m DESC").map(_.headNulls) shouldBe Some(Set("m"))
    of("MAX(n) AS m", "ORDER BY m ASC LIMIT 2").map(_.headNulls) shouldBe Some(Set("m"))
    // ...and only there: the level answers the others itself
    of("MIN(n) AS m", "ORDER BY m ASC LIMIT 2") shouldBe None
    of("COUNT(*) AS c", "ORDER BY c DESC, pz DESC LIMIT 2") shouldBe None
  }

  it should "order and cut the rows of ONE date histogram, which has no size and orders by its key" in {
    def months(where: String, rest: String): SingleSearch =
      single(
        s"SELECT DATE_TRUNC(d, MONTH) AS k, COUNT(*) AS c FROM t $where" +
        s"GROUP BY DATE_TRUNC(d, MONTH) $rest"
      )
    Seq("", "WHERE d IS NOT NULL ").foreach { where =>
      withClue(s"[$where] ") {
        val byCount = months(where, "ORDER BY c DESC LIMIT 3")
        val level = byCount.buckets.head.name
        GroupedRowOrder.of(byCount) shouldBe Some(
          GroupedRowOrder(
            Seq("c" -> Desc),
            Some(3),
            presorted = GroupedRowOrder.Presorted.Sorted(Seq(level))
          )
        )
        GroupedRowOrder.of(months(where, "LIMIT 3")) shouldBe Some(GroupedRowOrder(Nil, Some(3)))
        GroupedRowOrder.of(months(where, "ORDER BY k DESC LIMIT 3 OFFSET 1")) shouldBe
        Some(GroupedRowOrder(Nil, Some(3), Some(1)))
        // its key alone, and no cut: the level's own order
        GroupedRowOrder.of(months(where, "ORDER BY k DESC")) shouldBe None
      }
    }
  }

  it should "say what tells a page on the response, and nothing for a page that hides no group" in {
    def page(sql: String): Option[GroupedRowOrder.Page] =
      GroupedRowOrder.of(single(sql)).flatMap(_.page)
    page(one + "GROUP BY pz ORDER BY c DESC LIMIT 2") shouldBe None
    page(one + "GROUP BY pz ORDER BY pz LIMIT 2 OFFSET 1") shouldBe None
    page(two + "GROUP BY g, pz ORDER BY c DESC LIMIT 2") shouldBe None
    page("SELECT pz, MIN(n) AS m FROM t GROUP BY pz ORDER BY m ASC LIMIT 2") shouldBe None
    page("SELECT pz, MIN(n) AS m FROM t GROUP BY pz ORDER BY m DESC LIMIT 2 OFFSET 1") shouldBe
    Some(GroupedRowOrder.Page(3, Seq("pz")))
    page("SELECT pz, MIN(n) AS m FROM t GROUP BY pz ORDER BY m DESC") shouldBe None
    page(one + "GROUP BY pz HAVING COUNT(*) > 1 ORDER BY pz LIMIT 2") shouldBe
    Some(GroupedRowOrder.Page(2, Seq("pz"), having = 1, filtered = true))
    page(one + "GROUP BY pz HAVING MAX(n) > 1 LIMIT 2") shouldBe
    Some(GroupedRowOrder.Page(2, Seq("pz"), having = 1, filtered = true, unordered = true))
    page(two + "GROUP BY g, pz HAVING COUNT(*) > 1 ORDER BY g, pz LIMIT 2") shouldBe
    Some(GroupedRowOrder.Page(2, Seq("g", "pz"), having = 2, filtered = true))
    // a condition on the ONE level's key is applied before its size
    page(one + "GROUP BY pz HAVING pz <> 'a' ORDER BY c DESC LIMIT 3") shouldBe None
    // ...as one on the outermost level's; one on a level below leaves its parents short
    page(two + "GROUP BY g, pz HAVING g <> 'a' ORDER BY g, pz LIMIT 3") shouldBe None
    page(two + "GROUP BY g, pz HAVING pz <> 'a' ORDER BY g, pz LIMIT 3") shouldBe
    Some(GroupedRowOrder.Page(3, Seq("g", "pz"), having = 1, filtered = true))
    // the groups with no value for a later key alone may be hidden there: a HAVING all the same
    page(
      "SELECT pz, COUNT(*) AS c, MIN(n) AS m FROM t GROUP BY pz HAVING COUNT(*) >= 100 " +
      "ORDER BY c DESC, m DESC LIMIT 2"
    ) shouldBe Some(GroupedRowOrder.Page(2, Seq("pz"), filtered = true))
  }

  it should "see that a HAVING keeps the first groups of its own ORDER BY" in {
    def page(sql: String): Option[GroupedRowOrder.Page] =
      GroupedRowOrder.of(single(sql)).flatMap(_.page)
    val by = one + "GROUP BY pz HAVING "
    Seq(
      by + "COUNT(*) >= 100 ORDER BY c DESC LIMIT 10",
      by + "c > 100 ORDER BY COUNT(*) DESC, pz LIMIT 10",
      by + "NOT COUNT(*) <= 100 ORDER BY c DESC LIMIT 10",
      by + "COUNT(*) > 100 AND COUNT(*) > 200 AND pz <> 'a' ORDER BY c DESC LIMIT 10",
      by + "COUNT(*) < 4 ORDER BY c LIMIT 10",
      // no ORDER BY: Elasticsearch's own order, the groups of most documents first
      by + "COUNT(*) >= 100 LIMIT 10",
      "SELECT pz, COUNT(*) FROM t GROUP BY pz HAVING COUNT(*) > 100 ORDER BY COUNT(*) DESC LIMIT 10",
      "SELECT pz, MAX(n) AS m FROM t GROUP BY pz HAVING MAX(n) > 5 ORDER BY m DESC LIMIT 10",
      "SELECT pz, MIN(n) AS m FROM t GROUP BY pz HAVING MIN(n) <= 5 ORDER BY m LIMIT 10"
    ).foreach(sql => withClue(s"[$sql] ")(page(sql) shouldBe None))
    val short = Some(GroupedRowOrder.Page(10, Seq("pz"), having = 1, filtered = true))
    Seq(
      // the other way, another aggregate, not a bound, a bound of a function of it
      by + "COUNT(*) < 100 ORDER BY c DESC LIMIT 10",
      by + "COUNT(*) > 100 ORDER BY c LIMIT 10",
      by + "MAX(n) > 100 ORDER BY c DESC LIMIT 10",
      by + "COUNT(*) > 100 AND MAX(n) > 1 ORDER BY c DESC LIMIT 10",
      by + "COUNT(*) > 100 OR COUNT(*) < 5 ORDER BY c DESC LIMIT 10",
      by + "COUNT(*) = 100 ORDER BY c DESC LIMIT 10",
      by + "COALESCE(COUNT(*), 0) > 100 ORDER BY c DESC LIMIT 10",
      by + "COUNT(*) > MAX(n) ORDER BY c DESC LIMIT 10"
    ).foreach(sql => withClue(s"[$sql] ")(page(sql) shouldBe short))
    // the groups with no value may come first there
    page(
      "SELECT pz, AVG(n) AS a FROM t GROUP BY pz HAVING AVG(n) > 5 ORDER BY a DESC LIMIT 10"
    ) shouldBe short
    // several levels: the last one is told; a level above, by its documents where they order it
    page(two + "GROUP BY g, pz HAVING COUNT(*) > 100 ORDER BY c DESC LIMIT 10") shouldBe
    Some(
      GroupedRowOrder
        .Page(10, Seq("g", "pz"), having = 1, filtered = true, fewest = Map(0 -> 101L))
    )
    page(two + "GROUP BY g, pz HAVING COUNT(*) >= 100 ORDER BY g, c DESC LIMIT 10") shouldBe
    Some(GroupedRowOrder.Page(10, Seq("g", "pz"), having = 1, filtered = true))
  }

  it should "sort here, over every group, by an aggregate of an UNNEST the level cannot be ordered by" in {
    val unnested =
      "SELECT t.cat AS cat, MIN(i.qty) AS m FROM t JOIN UNNEST(t.items) AS i GROUP BY t.cat "
    val ss = single(unnested + "ORDER BY m DESC LIMIT 2")
    val order = GroupedRowOrder.of(ss).getOrElse(fail("no order"))
    order.sortKeys shouldBe Seq("m" -> Desc)
    order.presorted shouldBe GroupedRowOrder.Presorted.Sorted(Seq("cat"))
    order.asksEveryGroup shouldBe Some(GroupedRowOrder.Hidden(Some("m")))
    GroupedRowOrder.levelSize(ss)(ss.buckets.head) shouldBe Some(65536)
    GroupedRowOrder.hiddenGroupsRefusal(ss, GroupedRowOrder.Hidden(Some("m"))) should startWith(
      "The first 2 groups of this GROUP BY cannot be told: it holds more than 65,536 groups, and " +
      "Elasticsearch cannot order them by MIN("
    )
    // with no LIMIT too
    GroupedRowOrder.of(single(unnested + "ORDER BY m")).map(_.sortKeys) shouldBe
    Some(Seq("m" -> Asc))
    // the key first is unique: the level gives the order, and keeps its size
    val byKey = single(unnested + "ORDER BY cat, m DESC LIMIT 2")
    GroupedRowOrder.levelSize(byKey)(byKey.buckets.head) shouldBe None
    // the element's own level is sent ordered by it
    val own = single(
      "SELECT i.sku AS sku, MIN(i.qty) AS m FROM t JOIN UNNEST(t.items) AS i GROUP BY i.sku " +
      "ORDER BY m LIMIT 2"
    )
    GroupedRowOrder.levelSize(own)(own.buckets.head) shouldBe None
  }

  it should "place NULLs FIRST where the ORDER BY says so, asking every group where a page cannot show them" in {
    def size(sql: String): Option[Int] = {
      val ss = single(sql)
      GroupedRowOrder.levelSize(ss)(ss.buckets.head)
    }
    def order(sql: String): GroupedRowOrder =
      GroupedRowOrder.of(single(sql)).getOrElse(fail(s"[$sql] no order"))
    val min = "SELECT pz, MIN(n) AS m FROM t GROUP BY pz ORDER BY m "
    // LAST is the default: the same order, the same request
    GroupedRowOrder.of(single(min + "DESC NULLS LAST LIMIT 1")) shouldBe
    GroupedRowOrder.of(single(min + "DESC LIMIT 1"))
    order(one + "GROUP BY pz ORDER BY pz NULLS FIRST LIMIT 2").nullsFirst shouldBe Set("pz")
    size(one + "GROUP BY pz ORDER BY pz NULLS FIRST LIMIT 2") shouldBe None
    // every major orders a MIN with no value first under DESC: the page holds them
    order(min + "DESC NULLS FIRST LIMIT 1").headNulls shouldBe empty
    size(min + "DESC NULLS FIRST LIMIT 1") shouldBe None
    size("SELECT pz, MAX(n) AS m FROM t GROUP BY pz ORDER BY m ASC NULLS FIRST LIMIT 1") shouldBe
    None
    // ...a MIN under ASC, any AVG: last, or last on some majors
    Seq(
      min + "ASC NULLS FIRST LIMIT 1",
      "SELECT pz, AVG(n) AS a FROM t GROUP BY pz ORDER BY a ASC NULLS FIRST LIMIT 1",
      "SELECT pz, AVG(n) AS a FROM t GROUP BY pz ORDER BY a DESC NULLS FIRST LIMIT 1"
    ).foreach { sql =>
      withClue(s"[$sql] ") {
        size(sql) shouldBe Some(65536)
        order(sql).asksEveryGroup.flatMap(_.column) should not be empty
        order(sql).presorted shouldBe GroupedRowOrder.Presorted.Sorted(Seq("pz"))
      }
    }
    // a COUNT is never NULL
    size(one + "GROUP BY pz ORDER BY c DESC NULLS FIRST LIMIT 1") shouldBe None
  }

  /** The request that places the groups with no value. */
  private def placed(sql: String): Option[GroupedRowOrder.Placed] =
    GroupedRowOrder.placed(single(sql))

  private def levelsOf(sql: String): Seq[GroupedRowOrder.PlacedLevel] =
    placed(sql).map(_.levels).getOrElse(fail(s"[$sql] not placed"))

  it should "say the request whose page holds its first groups, wherever those with no value are" in {
    import GroupedRowOrder.{PlacedKey, PlacedLevel}
    val min = "SELECT pz, MIN(n) AS m FROM t GROUP BY pz "
    levelsOf(min + "ORDER BY m DESC LIMIT 2 OFFSET 1") shouldBe
    Seq(PlacedLevel("pz", Some(3), Seq(PlacedKey("m", Desc, Some(Desc)))))
    levelsOf(min + "ORDER BY m NULLS FIRST LIMIT 2") shouldBe
    Seq(PlacedLevel("pz", Some(2), Seq(PlacedKey("m", Asc, Some(Asc)))))
    // a level above the first key's own is asked whole, the others their n + m first groups
    val pairs = "SELECT g, pz, AVG(n) AS a, COUNT(*) AS c FROM t GROUP BY g, pz "
    levelsOf(pairs + "ORDER BY c DESC, a DESC, g, pz DESC LIMIT 2") shouldBe Seq(
      PlacedLevel("g", None, Nil),
      PlacedLevel(
        "pz",
        Some(2),
        Seq(PlacedKey("c", Desc), PlacedKey("a", Desc, Some(Desc)), PlacedKey("_key", Desc))
      )
    )
    levelsOf(pairs + "ORDER BY g DESC, a DESC, pz LIMIT 2") shouldBe Seq(
      PlacedLevel("g", Some(2), Seq(PlacedKey("_key", Desc))),
      PlacedLevel("pz", Some(2), Seq(PlacedKey("a", Desc, Some(Desc))))
    )
    // the page read then: no group with no value comes first, a bound on the aggregate that leads
    // the order leaves no level short, and no group is needed that is not asked
    val avg = "SELECT pz, AVG(n) AS a FROM t GROUP BY pz HAVING AVG(n) > 5 ORDER BY a DESC "
    val bounded = avg + "LIMIT 9"
    GroupedRowOrder.of(single(bounded)).flatMap(_.page).map(_.having) shouldBe Some(1)
    placed(bounded).map(_.order.headNulls) shouldBe Some(Set.empty[String])
    placed(bounded).flatMap(_.order.page).map(_.having) shouldBe Some(0)
    // ...unless those with no value are first by the statement: they all fail the bound
    placed(avg + "NULLS FIRST LIMIT 9").flatMap(_.order.page).map(_.having) shouldBe Some(1)
    val first = placed(min + "ORDER BY m NULLS FIRST LIMIT 2").map(_.order)
    first.map(_.nullsFirst) shouldBe Some(Set("m"))
    first.flatMap(_.asksEveryGroup) shouldBe None
    placed("SELECT g, pz, MIN(n) AS m FROM t GROUP BY g, pz ORDER BY m NULLS FIRST LIMIT 2")
      .flatMap(_.order.page)
      .map(_.whole) shouldBe Some(Set(0))
  }

  it should "say it for a ranking whose first groups carry their ranks" in {
    import GroupedRowOrder.{PlacedKey, PlacedLevel}
    def ranked(over: String, rest: String, function: String = "RANK"): String =
      s"SELECT pz, COUNT(*) AS c, MIN(n) AS m, $function() OVER ($over) AS r FROM t GROUP BY pz $rest"
    val by = "ORDER BY COUNT(*) DESC"
    levelsOf(ranked(by, "ORDER BY r, pz DESC LIMIT 3")) shouldBe
    Seq(PlacedLevel("pz", Some(3), Seq(PlacedKey("c", Desc), PlacedKey("_key", Desc))))
    placed(ranked(by, "ORDER BY r, pz DESC LIMIT 3")).map(_.order.sortKeys) shouldBe
    Some(Seq("c" -> Desc, "pz" -> Desc))
    levelsOf(ranked("ORDER BY m DESC, pz", "ORDER BY m DESC LIMIT 3")) shouldBe
    Seq(PlacedLevel("pz", Some(3), Seq(PlacedKey("m", Desc, Some(Desc)))))
    levelsOf(ranked(by, "ORDER BY r, pz DESC LIMIT 3", "ROW_NUMBER")) shouldBe
    Seq(PlacedLevel("pz", Some(3), Seq(PlacedKey("c", Desc))))
    levelsOf(ranked(by, "LIMIT 3")) shouldBe
    Seq(PlacedLevel("pz", Some(3), Seq(PlacedKey("c", Desc))))
    Seq(
      ranked("PARTITION BY m " + by, "ORDER BY r LIMIT 3"),
      ranked(by, "ORDER BY pz LIMIT 3"),
      ranked(by, "ORDER BY r DESC LIMIT 3"),
      ranked(by, "ORDER BY c, r LIMIT 3"),
      ranked(by, "ORDER BY LENGTH(pz) LIMIT 3"),
      ranked(by, "ORDER BY r")
    ).foreach(sql => withClue(s"[$sql] ")(placed(sql) shouldBe None))
  }

  it should "say none where no order of the levels gives it" in {
    Seq(
      // no LIMIT, nothing to tell, no order
      "SELECT pz, MIN(n) AS m FROM t GROUP BY pz ORDER BY m DESC",
      one + "GROUP BY pz ORDER BY c DESC LIMIT 2",
      one + "GROUP BY pz HAVING MAX(n) > 1 LIMIT 2",
      // a key that is no column, an aggregate of the elements of an UNNEST the level is no key of
      one + "GROUP BY pz HAVING MAX(n) > 1 ORDER BY LENGTH(pz) LIMIT 2",
      "SELECT t.cat AS cat, MIN(i.qty) AS m FROM t JOIN UNNEST(t.items) AS i GROUP BY t.cat " +
      "ORDER BY m DESC LIMIT 2"
    ).foreach(sql => withClue(s"[$sql] ")(placed(sql) shouldBe None))
    // ...and the element's own level is one
    levelsOf(
      "SELECT i.sku AS sku, MIN(i.qty) AS m FROM t JOIN UNNEST(t.items) AS i GROUP BY i.sku " +
      "ORDER BY m DESC LIMIT 2"
    ).flatMap(_.keys.map(_.path)) shouldBe Seq("m")
  }

  it should "refuse a NULLS clause it cannot honour, by name" in {
    def refused(sql: String): String = Parser(sql) match {
      case Left(error) => error.msg
      case other       => fail(s"[$sql] expected a refusal, got $other")
    }
    refused(one + "GROUP BY pz ORDER BY LENGTH(pz) NULLS FIRST") should include(
      "NULLS FIRST / NULLS LAST is not supported on ORDER BY over an expression that is neither a " +
      "GROUP BY key nor an aggregate (offending sort: "
    )
    refused(
      "SELECT pz, RANK() OVER (ORDER BY COUNT(*) DESC) AS r FROM t GROUP BY pz ORDER BY pz " +
      "NULLS FIRST"
    ) should include(
      "NULLS FIRST / NULLS LAST is not supported on ORDER BY beside a window function (offending " +
      "sort: "
    )
    refused(
      "SELECT t.cat AS cat, i.sku AS sku, COUNT(*) AS c FROM t JOIN UNNEST(t.items) AS i " +
      "GROUP BY t.cat, i.sku ORDER BY cat NULLS FIRST"
    ) should include(
      "NULLS FIRST / NULLS LAST is not supported on ORDER BY when a GROUP BY key is over an UNNEST " +
      "element (offending sort: "
    )
    // the whole table is one row, which every order answers
    single("SELECT COUNT(*) AS c FROM t ORDER BY c NULLS FIRST").orderBy should not be empty
  }

  it should "rank the groups by their keys and aggregates, over every group" in {
    val sql =
      "SELECT pz, COUNT(*) AS c, RANK() OVER (PARTITION BY g ORDER BY SUM(n) DESC, pz NULLS FIRST) " +
      "AS r FROM t GROUP BY g, pz ORDER BY r LIMIT 2"
    val ss = single(sql)
    ss.ranksGroups shouldBe true
    // neither the ranking nor its partition reaches the request; the SUM only it reads does
    ss.buckets.map(_.name) shouldBe Seq("g", "pz")
    ss.sentAggregates.flatMap(_.fieldAlias.map(_.alias)) should contain("c")
    ss.sentAggregates.flatMap(_.fieldAlias.map(_.alias)) should not contain "r"
    ss.sentAggregates should have size 2
    val order = GroupedRowOrder.of(ss).getOrElse(fail("no order"))
    order.sortKeys.map(_._1) shouldBe Seq("r")
    order.ranks.map(r => (r.column, r.partitionBy, r.nullsFirst)) shouldBe
    Seq(("r", Seq("g"), Set("pz")))
    order.ranks.head.sortKeys.map(_._1).last shouldBe "pz"
    order.carried shouldBe Set(order.ranks.head.sortKeys.head._1)
    GroupedRowOrder.readAggregations(ss).values.filter(_.auxiliary) shouldBe empty
    ss.buckets.foreach(level => GroupedRowOrder.levelSize(ss)(level) shouldBe Some(65536))
    // an OFFSET is skipped in the ranked rows
    GroupedRowOrder
      .of(
        single(
          "SELECT pz, RANK() OVER (ORDER BY COUNT(*) DESC) AS r FROM t GROUP BY pz LIMIT 2 OFFSET 1"
        )
      )
      .flatMap(_.offset) shouldBe Some(1)
    // a window that ranks nothing beside it: as before
    single(
      "SELECT pz, SUM(n) OVER (PARTITION BY pz) AS s FROM t GROUP BY pz"
    ).ranksGroups shouldBe false
  }

  it should "refuse to rank the groups by anything else, by name" in {
    def refused(over: String, rest: String = ""): String = {
      val sql = s"SELECT pz, COUNT(*) AS c, RANK() OVER ($over)$rest AS r FROM t GROUP BY pz"
      Parser(sql) match {
        case Left(error) => error.msg
        case other       => fail(s"[$sql] expected a refusal, got $other")
      }
    }
    val only =
      "RANK() beside a GROUP BY can only be ordered or partitioned by a GROUP BY key or an " +
      "aggregate (offending: "
    refused("ORDER BY n DESC") should include(only + "n)")
    refused("PARTITION BY g ORDER BY c DESC") should include(only + "g)")
    refused("ORDER BY c DESC LIMIT 3") should include(
      "LIMIT inside OVER is not supported beside a GROUP BY"
    )
    // a HAVING filters the groups before they are ranked
    val ranked = "SELECT pz, COUNT(*) AS c, RANK() OVER (ORDER BY COUNT(*) DESC) AS r FROM t "
    Seq(
      "HAVING r <= 3",
      "HAVING COUNT(*) > 1 AND r <= 3 ORDER BY r"
    ).foreach { rest =>
      Parser(ranked + "GROUP BY pz " + rest) match {
        case Left(error) =>
          withClue(s"[$rest] ") {
            error.msg should include(
              "RANK() beside a GROUP BY cannot be read by HAVING (offending: "
            )
            error.msg should include(
              "): select it, and filter on it in the WHERE of an enclosing SELECT"
            )
          }
        case other => fail(s"[$rest] expected a refusal, got $other")
      }
    }
    single(ranked + "GROUP BY pz HAVING COUNT(*) > 1 ORDER BY r").ranksGroups shouldBe true
  }

  it should "rank the groups when the ORDER BY holds a key no row carries" in {
    val order = GroupedRowOrder
      .of(
        single(
          "SELECT pz, RANK() OVER (ORDER BY SUM(n) DESC) AS r FROM t GROUP BY pz " +
          "ORDER BY LENGTH(pz) LIMIT 2"
        )
      )
      .getOrElse(fail("no order"))
    order.sortKeys shouldBe empty
    order.limit shouldBe Some(2)
    order.ranks.map(_.column) shouldBe Seq("r")
    order.carried shouldBe order.ranks.head.sortKeys.map(_._1).toSet
    order.asksEveryGroup shouldBe Some(GroupedRowOrder.Hidden(ranked = true))
  }

  it should "leave a UNION ALL leg of one level on the one-shot parse (A-9)" in {
    GroupedRowOrder.ofSeveralLevels(single(one + "GROUP BY pz ORDER BY c DESC LIMIT 2")) shouldBe
    None
    GroupedRowOrder.ofSeveralLevels(single(two + "GROUP BY g, pz LIMIT 2")).isDefined shouldBe true
  }

  it should "place ONE level's NULL row among the others as they come, and sort several levels' rows (AC10f, A-14)" in {
    def presorted(sql: String): Option[GroupedRowOrder.Presorted] =
      GroupedRowOrder.of(single(sql)).map(_.presorted)
    // ONE level, whatever its order: the level is sent ordered by it, the NULL row is placed
    // among its rows, the level's key column naming it
    Seq(
      one + "GROUP BY pz ORDER BY c DESC LIMIT 2",
      one + "GROUP BY pz ORDER BY s ASC",
      "SELECT pz, MAX(n) AS m FROM t GROUP BY pz ORDER BY m DESC LIMIT 2",
      "SELECT pz, MIN(n) AS m FROM t GROUP BY pz ORDER BY m ASC LIMIT 2",
      // an aggregate only the ORDER BY reads
      "SELECT pz FROM t GROUP BY pz ORDER BY COUNT(*) DESC LIMIT 2",
      // an AVG, whose group with no value Elasticsearch does not place alike on every major
      "SELECT pz, AVG(n) AS a FROM t GROUP BY pz ORDER BY a DESC LIMIT 2",
      // a key after the aggregate
      one + "GROUP BY pz ORDER BY c DESC, pz DESC LIMIT 2",
      // the key first
      one + "GROUP BY pz ORDER BY pz, c DESC LIMIT 2",
      // two aggregates
      one + "GROUP BY pz ORDER BY c DESC, s ASC LIMIT 2"
    ).foreach { sql =>
      withClue(s"[$sql] ")(presorted(sql) shouldBe Some(GroupedRowOrder.Presorted.Placed("pz")))
    }
    // a date histogram, which is sent ordered by its key only: every row is sorted
    val months = single(
      "SELECT DATE_TRUNC(d, MONTH) AS k, COUNT(*) AS c FROM t GROUP BY DATE_TRUNC(d, MONTH) " +
      "ORDER BY c DESC LIMIT 2"
    )
    months.buckets.map(_.isDateHistogram) shouldBe Seq(true)
    GroupedRowOrder.of(months).map(_.presorted) shouldBe
    Some(GroupedRowOrder.Presorted.Sorted(Seq(months.buckets.head.name)))
    // several levels: every row is sorted
    presorted(two + "GROUP BY g, pz ORDER BY c DESC LIMIT 2") shouldBe
    Some(GroupedRowOrder.Presorted.Sorted(Seq("g", "pz")))
    presorted(two + "GROUP BY g, pz ORDER BY pz DESC LIMIT 4") shouldBe
    Some(GroupedRowOrder.Presorted.Sorted(Seq("g", "pz")))
    // ...and an order that sorts nothing -- a cut, a skip -- names none
    GroupedRowOrder.of(single(one + "GROUP BY pz LIMIT 3")).map(_.presorted) shouldBe
    Some(GroupedRowOrder.Presorted.No)
    GroupedRowOrder.of(single(two + "GROUP BY g, pz LIMIT 3")).map(_.presorted) shouldBe
    Some(GroupedRowOrder.Presorted.No)
    GroupedRowOrder
      .of(single(one + "WHERE pz IS NOT NULL GROUP BY pz LIMIT 3 OFFSET 1"))
      .map(_.presorted) shouldBe Some(GroupedRowOrder.Presorted.No)
    // a UNION ALL leg's rows renamed to the first branch's columns: its key column too
    GroupedRowOrder.Presorted.Placed("qz").renamed(Map("qz" -> "pz")) shouldBe
    GroupedRowOrder.Presorted.Placed("pz")
    GroupedRowOrder.Presorted
      .Sorted(Seq("g", "qz"))
      .renamed(c => if (c == "qz") "pz" else c) shouldBe
    GroupedRowOrder.Presorted.Sorted(Seq("g", "pz"))
    GroupedRowOrder.Presorted.No.renamed(_ => "x") shouldBe GroupedRowOrder.Presorted.No
  }

  it should "cut to the LIMIT the rows it gives no order, once a level keeps its NULL group (R0-2)" in {
    // Elasticsearch's `terms` size was their only cut; each NULL group comes on top of it
    Seq(
      // a sort key that is neither a level nor an aggregate (L3, L5, L6), on one level or two
      one + "GROUP BY pz ORDER BY LENGTH(pz) LIMIT 2",
      one + "GROUP BY pz ORDER BY UPPER(pz) LIMIT 2",
      one + "GROUP BY pz ORDER BY COUNT(*) + 1 DESC LIMIT 2",
      two + "GROUP BY g, pz ORDER BY LENGTH(pz) LIMIT 2",
      // a window function that ranks nothing beside the GROUP BY
      "SELECT pz, SUM(n) OVER (PARTITION BY pz) AS s FROM t GROUP BY pz LIMIT 2",
      // a level over an UNNEST element, beside a root level (L14) or alone (N3)
      "SELECT t.cat AS cat, i.sku AS sku, MIN(i.qty) AS m FROM t JOIN UNNEST(t.items) AS i " +
      "GROUP BY t.cat, i.sku LIMIT 2",
      "SELECT i.sku AS sku, MIN(i.qty) AS m FROM t JOIN UNNEST(t.items) AS i GROUP BY i.sku LIMIT 2"
    ).foreach { sql =>
      withClue(s"[$sql] ") {
        val ss = single(sql)
        GroupedRowOrder.of(ss) shouldBe Some(GroupedRowOrder(Nil, Some(2)))
        // it sorts and skips nothing: no level's size, no route, no aggregate read moves
        GroupedRowOrder.ofSeveralLevels(ss) shouldBe None
        ss.buckets.foreach(level => GroupedRowOrder.levelSize(ss)(level) shouldBe None)
        GroupedRowOrder.readAggregations(ss) shouldBe ss.sqlAggregations
      }
    }
  }

  it should "leave the rows it gives no order as main does with no NULL group kept or no LIMIT" in {
    GroupedRowOrder.of(
      single(one + "WHERE pz IS NOT NULL GROUP BY pz ORDER BY LENGTH(pz) LIMIT 2")
    ) shouldBe None
    GroupedRowOrder.of(single(one + "GROUP BY pz ORDER BY LENGTH(pz)")) shouldBe None
    GroupedRowOrder.of(
      single("SELECT i.sku AS sku, MIN(i.qty) AS m FROM t JOIN UNNEST(t.items) AS i GROUP BY i.sku")
    ) shouldBe None
    // an OFFSET the rows cannot skip in the statement's order stays refused, by main's text
    Parser(one + "GROUP BY pz ORDER BY LENGTH(pz) LIMIT 2 OFFSET 1") match {
      case Left(error) =>
        error.msg should include(
          "OFFSET is not supported with an ORDER BY over an expression that is neither a GROUP BY " +
          "key nor an aggregate"
        )
      case other => fail(s"expected the refusal, got $other")
    }
  }

  // ------------------------------------------------------------------- D10: the view key (AC9)

  private val pin =
    "String nul = Character.toString((char) 0); " +
    "String c0 = ctx['g'] == null ? nul : ctx['g'].toString(); " +
    "String c1 = ctx['kw'] == null ? nul : ctx['kw'].toString(); " +
    "ctx._id = c0 + '||' + c1;"

  "a NULL-aware view key" should "render the script measured on Elasticsearch 8.18.3" in {
    val pk = PrimaryKeyProcessor(column = "_id", value = Seq("g", "kw"), nullAware = true)
    pk.processorType shouldBe IngestProcessorType.Script
    val script = pk.node.get("script")
    script.get("source").asText() shouldBe pin
    script.get("lang").asText() shouldBe "painless"
    script.has("field") shouldBe false
    script.has("ignore_empty_value") shouldBe false
    CompositeKey.nullAwareScript(Seq("g", "kw")) shouldBe pin
    CompositeKey.NullComponent shouldBe "\u0000"
  }

  it should "read back as itself, whatever its description, with no pipeline diff" in {
    val pk = PrimaryKeyProcessor(column = "_id", value = Seq("g", "kw"), nullAware = true)
    val back = IngestProcessor(IngestPipelineType.Default, pk.node)
    back match {
      // the read-back holds the description the processor was sent with
      case p: PrimaryKeyProcessor => p.copy(description = None) shouldBe pk
      case other                  => fail(s"expected the key, got $other")
    }
    pk.diff(back) shouldBe None
    back.node shouldBe pk.node
    // Elasticsearch 6.8 keeps no description: recognised by its source
    val bare = pk.node.deepCopy()
    bare
      .get("script")
      .asInstanceOf[com.fasterxml.jackson.databind.node.ObjectNode]
      .remove("description")
    IngestProcessor(IngestPipelineType.Default, bare) match {
      case p: PrimaryKeyProcessor =>
        p.nullAware shouldBe true
        p.value shouldBe Seq("g", "kw")
      case other => fail(s"expected the key, got $other")
    }
  }

  it should "read a dotted column along its path, and back" in {
    val source = CompositeKey.nullAwareScript(Seq("a.b", "it's"))
    source should include("ctx['a']?.get('b')")
    source should include("ctx['it\\'s']")
    CompositeKey.nullAwareColumns(source) shouldBe Some(Seq("a.b", "it's"))
  }

  it should "leave every other script and the template key as they are" in {
    CompositeKey.nullAwareColumns("ctx._id = ctx.g;") shouldBe None
    CompositeKey.nullAwareColumns(pin.replace("ctx._id", "ctx.x")) shouldBe None
    val template = PrimaryKeyProcessor(column = "_id", value = Seq("g", "kw"))
    template.processorType shouldBe IngestProcessorType.Set
    template.node.get("set").get("value").asText() shouldBe "{{g}}||{{kw}}"
    IngestProcessor(IngestPipelineType.Default, template.node) match {
      case p: PrimaryKeyProcessor =>
        p.nullAware shouldBe false
        p.value shouldBe Seq("g", "kw")
      case other => fail(s"expected the key, got $other")
    }
  }

  it should "replace the template key of the table it is passed to, and no other" in {
    val table =
      Parser("CREATE TABLE v (g KEYWORD, kw KEYWORD, c BIGINT, PRIMARY KEY (g, kw))") match {
        case Right(ct: CreateTable) => ct.schema
        case other                  => fail(s"expected a CREATE TABLE, got $other")
      }
    def idProcessors(t: Table): Seq[app.softnetwork.elastic.sql.schema.IngestProcessor] =
      t.defaultPipeline.processors.filter(_.column == "_id")
    idProcessors(table).map(_.processorType) shouldBe Seq(IngestProcessorType.Set)
    val nullAware = PrimaryKeyProcessor(column = "_id", value = Seq("g", "kw"), nullAware = true)
    val view = table.copy(processors = Seq(nullAware))
    idProcessors(view) shouldBe Seq(nullAware)
    // a NULL-aware processor of another key is not this table's key
    val stale = PrimaryKeyProcessor(column = "_id", value = Seq("g"), nullAware = true)
    idProcessors(table.copy(processors = Seq(stale))).map(_.processorType) shouldBe
    Seq(IngestProcessorType.Set)
  }

  // ---------------------------- A-15: the DDL text carries the NULL-aware key (`_meta`, U1-U5)

  private def created(sql: String): CreateTable =
    Parser(sql) match {
      case Right(ct: CreateTable) => ct
      case other                  => fail(s"[$sql] expected a CREATE TABLE, got $other")
    }

  private val viewKey =
    PrimaryKeyProcessor(column = "_id", value = Seq("g", "kw"), nullAware = true)

  /** The view without its NULL-aware key: the text 0.25.0 printed. */
  private lazy val templateView: Table =
    created("CREATE TABLE v (g KEYWORD, kw KEYWORD, c BIGINT, PRIMARY KEY (g, kw))").schema
      .copy(tableType = TableType.MaterializedView)
      .update()

  /** A two-key view keeping its NULL groups, as the extension passes it to core. */
  private lazy val nullAwareView: Table = templateView.copy(processors = Seq(viewKey)).update()

  private def keyProcessors(t: Table): Seq[IngestProcessor] =
    t.defaultPipeline.processors.filter(_.column == "_id")

  private def metaOf(t: Table): ListMap[String, Value[_]] =
    t.mappings.get("_meta") match {
      case Some(ObjectValue(meta)) => meta
      case other                   => fail(s"${t.name}: no _meta, $other")
    }

  /** `_meta` holding the key alone. */
  private val keyOnly: ListMap[String, Value[_]] =
    ListMap(CompositeKey.NullAwareMetaKey -> BooleanValue(true))

  /** The key's entry as `ObjectValue.ddl` renders it inside `_meta`. */
  private val keyText: String = ObjectValue(keyOnly).ddl.stripPrefix("(").stripSuffix(")")

  private def occurrences(text: String, of: String): Int = text.split(of, -1).length - 1

  /** The table read from the mapping and settings of `mappingsOf` WITH the pipeline of `pipelineOf`
    * (the read pipeline is the truth).
    */
  private def shown(mappingsOf: Table, pipelineOf: Table): Table = {
    val mappings = mapper.createObjectNode()
    mappings.set[JsonNode]("mappings", mappingsOf.indexMappings)
    val settings = mapper.createObjectNode()
    settings.set[JsonNode]("settings", mappingsOf.indexSettings)
    Index(
      name = "v",
      mappings = mappings,
      settings = settings,
      defaultPipeline = Some(pipelineOf.defaultPipelineNode)
    ).schema
  }

  /** The table `loadSchema` reads (SHOW CREATE TABLE, a CTAS source, ALTER): `Index(v, json)` over
    * the `GET /v` document of `t`, its mapping and settings, and NO pipeline.
    */
  private def loaded(t: Table): Table = {
    val document = mapper.createObjectNode()
    document.set[JsonNode]("mappings", t.indexMappings)
    document.set[JsonNode]("settings", t.indexSettings)
    val root = mapper.createObjectNode()
    root.set[JsonNode]("v", document)
    Index("v", mapper.writeValueAsString(root)).schema
  }

  "a NULL-aware view key in the DDL text (A-15)" should "render in _meta, and nothing else (U1)" in {
    metaOf(nullAwareView).get(CompositeKey.NullAwareMetaKey) shouldBe Some(BooleanValue(true))
    nullAwareView.sql should include(s"_meta = ${ObjectValue(metaOf(nullAwareView)).ddl}")
    // right after the key's columns
    metaOf(nullAwareView).keys.take(2).toList shouldBe
    List("primary_key", CompositeKey.NullAwareMetaKey)
    // the counterfactual: the template view's text has no key, and is the view's without it
    metaOf(templateView).contains(CompositeKey.NullAwareMetaKey) shouldBe false
    templateView.sql should not include CompositeKey.NullAwareMetaKey
    nullAwareView.sql.replace(s", $keyText", "") shouldBe templateView.sql
  }

  it should "resolve from the text to the same key and pipeline, a fixed point (U2)" in {
    val back = created(nullAwareView.sql).schema
    keyProcessors(back) shouldBe Seq(viewKey)
    back.defaultPipeline.node shouldBe nullAwareView.defaultPipeline.node
    back.sql shouldBe nullAwareView.sql
    // the counterfactual: the template text resolves to the template key
    keyProcessors(created(templateView.sql).schema).map(_.processorType) shouldBe
    Seq(IngestProcessorType.Set)
  }

  it should "be read by one function, and re-derived by every update() (U3)" in {
    val declared = ListMap[String, Value[_]]("_meta" -> ObjectValue(keyOnly))
    CompositeKey.declaredNullAware(declared, List("g", "kw")) shouldBe Some(viewKey)
    // the key without a PRIMARY KEY gives nothing
    CompositeKey.declaredNullAware(declared, Nil) shouldBe None
    val keyless =
      created(s"CREATE TABLE w (g KEYWORD, c BIGINT) OPTIONS (mappings = (_meta = ($keyText)))")
    keyless.schema.nullAwareKey shouldBe None
    metaOf(keyless.schema).contains(CompositeKey.NullAwareMetaKey) shouldBe false
    // the key without a NULL-aware processor: update() drops it
    val stray: ListMap[String, Value[_]] =
      metaOf(templateView).updated(CompositeKey.NullAwareMetaKey, BooleanValue(true))
    templateView
      .copy(mappings = templateView.mappings.updated("_meta", ObjectValue(stray)))
      .update()
      .sql shouldBe templateView.sql
    // a NULL-aware processor of other columns is not this key: no key either
    templateView.copy(processors = Seq(viewKey.copy(value = Seq("g")))).update().sql shouldBe
    templateView.sql
    // a stale value gives neither the NULL-aware processor nor the key
    Seq[Value[_]](BooleanValue(false), StringValue("true")).foreach { stale =>
      val text =
        nullAwareView.sql.replace(keyText, s"${CompositeKey.NullAwareMetaKey} = ${stale.ddl}")
      val schema = created(text).schema
      withClue(s"[$text] ") {
        keyProcessors(schema).map(_.processorType) shouldBe Seq(IngestProcessorType.Set)
        schema.sql shouldBe templateView.sql
      }
    }
    // update().update() renders it once
    val twice = nullAwareView.update()
    twice.sql shouldBe nullAwareView.sql
    occurrences(twice.sql, CompositeKey.NullAwareMetaKey) shouldBe 1
  }

  it should "be read from a read pipeline, which wins over a stored _meta (U4)" in {
    // a NULL-aware pipeline under a `_meta` with no key: the key in the text, read back NULL-aware
    val nullAware = shown(templateView, nullAwareView)
    occurrences(nullAware.sql, keyText) shouldBe 1
    keyProcessors(created(nullAware.sql).schema) shouldBe Seq(viewKey)
    // the counterfactual: a template pipeline under a `_meta` holding the key gives no key
    val template = shown(nullAwareView, templateView)
    template.sql should not include CompositeKey.NullAwareMetaKey
    keyProcessors(created(template.sql).schema).map(_.processorType) shouldBe
    Seq(IngestProcessorType.Set)
  }

  it should "be read by SHOW CREATE TABLE from the stored _meta when no pipeline is read (U4b)" in {
    // `loadSchema` reads no pipeline: the key `_meta` holds, so the text the read pipeline gives
    val withKey = loaded(nullAwareView)
    occurrences(withKey.sql, keyText) shouldBe 1
    keyProcessors(withKey) shouldBe Seq(viewKey)
    keyProcessors(created(withKey.sql).schema) shouldBe Seq(viewKey)
    withKey.sql shouldBe shown(nullAwareView, nullAwareView).sql
    // the counterfactual: no key in `_meta` gives the template, byte-identical
    val withoutKey = loaded(templateView)
    withoutKey.sql should not include CompositeKey.NullAwareMetaKey
    keyProcessors(withoutKey).map(_.processorType) shouldBe Seq(IngestProcessorType.Set)
    withoutKey.sql shouldBe withKey.sql.replace(s", $keyText", "")
    withoutKey.sql shouldBe shown(templateView, templateView).sql
  }

  it should "follow a CREATE TABLE AS SELECT only when it projects the whole key (U5)" in {
    val whole = nullAwareView.mergeWithSearch(single("SELECT g, kw, c FROM v"))
    metaOf(whole).get(CompositeKey.NullAwareMetaKey) shouldBe Some(BooleanValue(true))
    keyProcessors(whole) shouldBe Seq(viewKey)
    // a subset of the key does not tell the rows apart: no key at all, nor its processor
    val subset = nullAwareView.mergeWithSearch(single("SELECT g, c FROM v"))
    metaOf(subset).contains(CompositeKey.NullAwareMetaKey) shouldBe false
    subset.primaryKey shouldBe Nil
    keyProcessors(subset) shouldBe empty
    // nor does `*`, which inherits none
    keyProcessors(nullAwareView.mergeWithSearch(single("SELECT * FROM v"))) shouldBe empty
  }

  it should "follow it from a CTAS source loaded with no pipeline (U5b)" in {
    // the source as `ctasTargetTable` loads it (`loadSchema`): `Index(v, json).schema`
    val source = loaded(nullAwareView)
    val whole = source.mergeWithSearch(single("SELECT g, kw, c FROM v"))
    metaOf(whole).get(CompositeKey.NullAwareMetaKey) shouldBe Some(BooleanValue(true))
    keyProcessors(whole) shouldBe Seq(viewKey)
    // a subset of the key: no key, nor its processor
    val subset = source.mergeWithSearch(single("SELECT g, c FROM v"))
    metaOf(subset).contains(CompositeKey.NullAwareMetaKey) shouldBe false
    keyProcessors(subset) shouldBe empty
  }

  // ------------------- Amendment 2: a write's client `_id`, as the key's pipeline writes it (U6)

  "a NULL-aware key's client _id" should "be its script's: NUL for NULL or absent (U6)" in {
    val e = "x||"
    val n = "x||\u0000"
    def nullAwareId(document: Map[String, Any], columns: String*): String =
      CompositeKey.idOf(document, columns, CompositeKey.Form.NullAware)
    nullAwareId(Map("a" -> "x", "b" -> null), "a", "b") shouldBe n
    nullAwareId(Map("a" -> "x"), "a", "b") shouldBe n
    // "" is a value, apart from NULL
    nullAwareId(Map("a" -> "x", "b" -> ""), "a", "b") shouldBe e
    // one key: its NULL is the NUL alone
    nullAwareId(Map("k" -> null), "k") shouldBe CompositeKey.NullComponent
    // a value is its text, each column in the key's order, equal values kept apart
    nullAwareId(Map("a" -> 7, "b" -> 7), "a", "b") shouldBe "7||7"
    nullAwareId(Map("a" -> "x", "b" -> "y"), "b", "a") shouldBe "y||x"
    // its script's `toString()`: nothing is escaped, and a dotted column is read along its path
    nullAwareId(Map("a" -> """DOM\bob"""), "a") shouldBe """DOM\bob"""
    nullAwareId(Map("a" -> Map("b" -> 1)), "a.b") shouldBe "1"
    nullAwareId(Map("a" -> null), "a.b") shouldBe CompositeKey.NullComponent
    // the counterfactual: the template key renders an absent column "", the `_id` of ''
    val template = CompositeKey.Form.Template("t_ddl_default_pipeline")
    CompositeKey.idOf(Map("a" -> "x"), Seq("a", "b"), template) shouldBe e
    CompositeKey.idOf(Map("a" -> "x", "b" -> ""), Seq("a", "b"), template) shouldBe e
    CompositeKey.idOf(Map("a" -> 7, "b" -> 7), Seq("a", "b"), template) shouldBe "7||7"
  }

  "a view's terms group source" should "ask for the NULL group only when it keeps one" in {
    mapper.writeValueAsString(TermsGroupBy("g").node) shouldBe """{"terms":{"field":"g"}}"""
    mapper.writeValueAsString(TermsGroupBy("g", missingBucket = true).node) shouldBe
    """{"terms":{"field":"g","missing_bucket":true}}"""
  }
}
