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

import app.softnetwork.elastic.client.result.{
  ElasticError,
  ElasticFailure,
  ElasticResult,
  ElasticSuccess
}
import app.softnetwork.elastic.client.spi.ClientLogCapture
import app.softnetwork.elastic.sql.PainlessContextType
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.{
  GroupedRowOrder,
  MultiSearch,
  NullGroup,
  SearchStatement,
  SingleSearch
}
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.ObjectNode
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.slf4j.{Logger, LoggerFactory}

import scala.collection.immutable.ListMap
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.concurrent.duration._

/** The page of a GROUP BY -- LIMIT n OFFSET m -- holds the statement's first groups, or every group
  * is asked, once; and it is refused, by name, only when Elasticsearch holds more groups than it
  * answers and the statement has no HAVING: with one, the last page read is the answer, with a
  * WARN. The stub answers each request as Elasticsearch does: the first `size` groups of a level in
  * ITS order, the documents of the others counted in `sum_other_doc_count`, then the
  * `having_filter`. It counts the requests: a right page is ONE.
  */
class GroupedPageSpec extends AnyFlatSpec with Matchers {

  private val mapper = new ObjectMapper()

  /** A group: its keys, its documents, its metric `m` (`null` over no value). */
  private case class Group(keys: Seq[String], count: Long, m: Any)

  private def group(key: String, count: Long, m: Any): Group = Group(Seq(key), count, m)

  /** @param groups
    *   the groups in the order Elasticsearch gives each level
    * @param having
    *   the `having_filter`, which runs on the groups the size left
    * @param nullGroup
    *   the documents and the metric of the level's NULL group, answered beside it when the request
    *   carries it
    * @param maxBuckets
    *   the cluster's `search.max_buckets`: a request of more is refused
    */
  private class TermsClient(
    groups: Seq[Group],
    having: Group => Boolean = _ => true,
    nullGroup: Option[(Long, Any)] = None,
    maxBuckets: Int = Int.MaxValue,
    everyGroupFails: Option[String] = None
  ) extends NopeClientApi {
    override protected def logger: Logger = LoggerFactory.getLogger(classOf[GroupedPageSpec])

    /** The sizes of the levels of each request, a leg of an `_msearch` included. */
    @volatile var asked: Seq[Seq[Int]] = Nil

    override private[client] implicit def singleSearchToJsonQuery(sqlSearch: SingleSearch)(implicit
      timestamp: Long,
      contextType: PainlessContextType = PainlessContextType.Query
    ): String = {
      val root = mapper.createObjectNode().put("size", 0)
      val size = GroupedRowOrder.levelSize(sqlSearch)
      sqlSearch.groupBy.toSeq.flatMap(_.buckets).foldLeft(root: ObjectNode) { (parent, level) =>
        val agg = parent.putObject("aggs").putObject(level.name)
        agg
          .putObject("terms")
          .put("field", level.name)
          .put("size", size(level).orElse(level.size).getOrElse(10).toInt)
        agg
      }
      nullGroup.foreach { _ =>
        val aggs = root.get("aggs").asInstanceOf[ObjectNode]
        aggs.putObject(NullGroup.siblingOf(aggs.fieldNames().next())).putObject("filters")
      }
      root.toString
    }

    /** The buckets of the answer being built. */
    private var buckets = 0

    private def metrics(bucket: ObjectNode, count: Long, m: Any): Unit = {
      bucket.putObject("c").put("value", count)
      val metric = bucket.putObject("m")
      m match {
        case null  => metric.putNull("value")
        case value => metric.put("value", value.toString.toDouble)
      }
    }

    private def level(
      parent: ObjectNode,
      names: Seq[String],
      sizes: Seq[Int],
      members: Seq[Group],
      depth: Int
    ): Unit = {
      val agg = parent.putObject(names.head)
      val keys = members.map(_.keys(depth)).distinct
      val (answered, left) = keys.splitAt(sizes.head)
      buckets += answered.size
      val out = left.toSet
      agg.put(
        "sum_other_doc_count",
        if (out.isEmpty) 0L else members.filter(g => out(g.keys(depth))).map(_.count).sum
      )
      val each = agg.putArray("buckets")
      val byKey = members.groupBy(_.keys(depth))
      answered.foreach { key =>
        val inside = byKey(key)
        if (names.size > 1 || having(inside.head)) {
          val bucket = each.addObject()
          bucket.put("key", key).put("doc_count", inside.map(_.count).sum)
          if (names.size > 1) level(bucket, names.tail, sizes.tail, inside, depth + 1)
          else metrics(bucket, inside.head.count, inside.head.m)
        }
      }
    }

    private def answer(query: ElasticQuery): JsonNode = {
      var names = Seq.empty[String]
      var sizes = Seq.empty[Int]
      val body = mapper.readTree(query.query)
      var node = body
      while (node.has("aggs")) {
        val entry = node.get("aggs").properties().iterator().next()
        names = names :+ entry.getKey
        sizes = sizes :+ entry.getValue.path("terms").path("size").asInt()
        node = entry.getValue
      }
      synchronized { asked = asked :+ sizes }
      buckets = 0
      val root = mapper.createObjectNode()
      val hits = root.putObject("hits")
      hits.putObject("total").put("value", groups.map(_.count).sum).put("relation", "eq")
      hits.putArray("hits")
      val aggs = root.putObject("aggregations")
      level(aggs, names, sizes, groups, 0)
      nullGroup.filter(_ => body.get("aggs").has(NullGroup.siblingOf(names.head))).foreach {
        case (count, m) =>
          buckets += 1
          val bucket = aggs
            .putObject(NullGroup.siblingOf(names.head))
            .putObject("buckets")
            .putObject("null")
            .put("doc_count", count)
          metrics(bucket, count, m)
      }
      root
    }

    private def single(query: ElasticQuery): ElasticResult[Option[JsonNode]] = {
      val tree = answer(query)
      if (everyGroupFails.isDefined && asked.last.last == every)
        ElasticResult.failure(ElasticError(message = everyGroupFails.get, statusCode = Some(429)))
      else if (buckets <= maxBuckets) ElasticResult.success(Some(tree))
      else
        ElasticResult.failure(
          ElasticError(
            message = "search_phase_execution_exception - ; Trying to create too many buckets. " +
              s"Must be less than or equal to: [$maxBuckets] but was [$buckets].",
            statusCode = Some(400)
          )
        )
    }

    private def answers(queries: ElasticQueries): JsonNode = {
      val root = mapper.createObjectNode()
      val responses = root.putArray("responses")
      queries.queries.foreach(q => responses.add(answer(q)))
      root
    }

    override private[client] def executeSingleSearch(
      elasticQuery: ElasticQuery
    ): ElasticResult[Option[JsonNode]] = single(elasticQuery)

    override private[client] def executeSingleSearchAsync(elasticQuery: ElasticQuery)(implicit
      ec: ExecutionContext
    ): Future[ElasticResult[Option[JsonNode]]] = Future.successful(single(elasticQuery))

    override private[client] def executeMultiSearch(
      elasticQueries: ElasticQueries
    ): ElasticResult[Option[JsonNode]] = ElasticResult.success(Some(answers(elasticQueries)))

    override private[client] def executeMultiSearchAsync(elasticQueries: ElasticQueries)(implicit
      ec: ExecutionContext
    ): Future[ElasticResult[Option[JsonNode]]] =
      Future.successful(ElasticResult.success(Some(answers(elasticQueries))))
  }

  private def statement(sql: String): SearchStatement = Parser(sql) match {
    case Right(s: SingleSearch) => s
    case Right(m: MultiSearch)  => m
    case other                  => fail(s"[$sql] $other")
  }

  /** `sql` answered by both doors, sync and async: the same rows, after the same requests. */
  private def answered(sql: String)(
    client: => TermsClient
  ): (ElasticResult[Seq[ListMap[String, Any]]], Seq[Seq[Int]]) = {
    implicit val context: ConversionContext = NativeContext
    val sync = client
    val rows = sync.search(statement(sql)).map(_.results)
    val async = client
    val twin = Await.result(
      async.searchAsync(statement(sql))(ExecutionContext.global, context),
      60.seconds
    )
    withClue(s"[$sql] sync and async: ") {
      (rows, twin) match {
        case (ElasticSuccess(a), ElasticSuccess(b)) => b.results shouldBe a
        case (ElasticFailure(a), ElasticFailure(b)) => b.message shouldBe a.message
        case (a, b)                                 => fail(s"sync $a, async $b")
      }
      async.asked shouldBe sync.asked
    }
    (rows, sync.asked)
  }

  /** [[answered]], with the WARN of each door, sync then async, on groups left out. */
  private def warned(sql: String)(
    client: => TermsClient
  ): (ElasticResult[Seq[ListMap[String, Any]]], Seq[Seq[Int]], Seq[String]) = {
    val ((rows, asked), events) = ClientLogCapture.capture(answered(sql)(client))
    val warnings = events.filter(e =>
      e.level == "WARN" && e.logger == classOf[GroupedPageSpec].getName &&
      e.message.contains("HAVING")
    )
    (rows, asked, warnings.map(_.message))
  }

  /** ONE WARN for each door. */
  private def leftOut(bound: String): Seq[String] =
    Seq.fill(2)(
      s"⚠️ The GROUP BY on 't' holds more than $bound, and its HAVING may have removed some of " +
      "the first ones: a group it keeps may be missing from the answer. Narrow it with a WHERE, " +
      "or page by key ranges."
    )

  private def above(bound: Int)(g: Group): Boolean = g.m != null && g.m.asInstanceOf[Int] > bound

  private def keys(result: ElasticResult[Seq[ListMap[String, Any]]], column: String): Seq[Any] =
    result match {
      case ElasticSuccess(rows)  => rows.map(_.getOrElse(column, null))
      case ElasticFailure(error) => fail(error.message)
    }

  private val every = 65536

  /** A MIN under DESC as every major orders it: the groups with no value first. */
  private val minDesc =
    Seq(group("c", 1, null), group("b", 2, 4), group("a", 3, 1), group("d", 1, 0))

  private def min(rest: String): String =
    s"SELECT k, COUNT(*) AS c, MIN(n) AS m FROM t WHERE k IS NOT NULL GROUP BY k $rest"

  "A right page" should "cost ONE request" in {
    val noHidden = minDesc.tail
    Seq(
      // no group with no value in the page
      (min("ORDER BY m DESC LIMIT 2"), noHidden, Seq("b", "a")),
      // every group answered: nothing is hidden
      (min("ORDER BY m DESC LIMIT 4"), minDesc, Seq("b", "a", "d", "c")),
      (min("ORDER BY m DESC LIMIT 10"), minDesc, Seq("b", "a", "d", "c")),
      // no LIMIT, no page
      (min("ORDER BY m DESC"), minDesc, Seq("b", "a", "d", "c")),
      // last by the statement and by Elasticsearch
      (min("ORDER BY m ASC LIMIT 2"), noHidden.reverse :+ minDesc.head, Seq("d", "a")),
      // a HAVING that removes none of them
      (min("HAVING COUNT(*) > 0 ORDER BY m DESC LIMIT 2"), noHidden, Seq("b", "a"))
    ).foreach { case (sql, groups, expected) =>
      val (rows, asked) = answered(sql)(new TermsClient(groups))
      withClue(s"[$sql] ") {
        keys(rows, "k") shouldBe expected
        asked should have size 1
      }
    }
  }

  it should "cost ONE request where the HAVING keeps the first groups of the ORDER BY" in {
    // a few groups above the bound, more than a level can answer below it
    val many =
      (1 to 4).map(i => group(s"big$i", 200 - i, 1)) ++
      (1 to every + 5).map(i => group(s"k$i", 1, 1))
    Seq(
      min("HAVING COUNT(*) >= 100 ORDER BY c DESC LIMIT 10"),
      min("HAVING COUNT(*) >= 100 LIMIT 10")
    ).foreach { sql =>
      val (rows, asked) = answered(sql)(new TermsClient(many, _.count >= 100))
      withClue(s"[$sql] ") {
        keys(rows, "k") shouldBe Seq("big1", "big2", "big3", "big4")
        asked shouldBe Seq(Seq(10))
      }
    }
    val few = (1 to 20).map(i => group(s"k$i", i, i))
    val (least, once) =
      answered(min("HAVING COUNT(*) < 4 ORDER BY c LIMIT 10"))(new TermsClient(few, _.count < 4))
    keys(least, "k") shouldBe Seq("k1", "k2", "k3")
    once shouldBe Seq(Seq(10))
  }

  private def in(g: String, k: String, count: Long, m: Any): Group = Group(Seq(g, k), count, m)

  private val twoLevels =
    "SELECT g, k, COUNT(*) AS c, MIN(n) AS m FROM t WHERE g IS NOT NULL AND k IS NOT NULL " +
    "GROUP BY g, k "

  it should "cost ONE request over several levels where the HAVING keeps the first groups" in {
    val sql = twoLevels + "HAVING COUNT(*) > 100 ORDER BY c DESC LIMIT 10"
    val x = (1 to 12).map(i => in("x", s"k$i", if (i <= 3) 300 - i else 2, 1))
    val y = Seq(in("y", "k1", 200, 1), in("y", "k2", 3, 1))
    val (rows, asked) = answered(sql)(new TermsClient(x ++ y, _.count > 100))
    keys(rows, "c") shouldBe Seq(299L, 298L, 297L, 200L)
    asked shouldBe Seq(Seq(every, 10))
    // more parents than a level can answer: those left out hold fewer documents than the bound
    val wide = y ++ (1 to every + 5).map(i => in(s"g$i", "k1", 1, 1))
    val (told, once) = answered(sql)(new TermsClient(wide, _.count > 100))
    keys(told, "g") shouldBe Seq("y")
    once shouldBe Seq(Seq(every, 10))
  }

  it should "cost ONE request where the levels cut short come after the page" in {
    val sql = twoLevels + "HAVING COUNT(*) > 5 ORDER BY g, k LIMIT 3"
    val a = (1 to 4).map(i => in("a", s"k$i", 9, 1))
    def b(counts: Long*): Seq[Group] =
      counts.zipWithIndex.map { case (count, i) => in("b", s"k${i + 1}", count, 1) }
    // the second parent keeps two of the three groups it answers, or none
    Seq(b(1, 9, 9, 9), b(1, 1, 1, 9)).foreach { cut =>
      val (rows, asked) = answered(sql)(new TermsClient(a ++ cut, _.count > 5))
      keys(rows, "k") shouldBe Seq("k1", "k2", "k3")
      keys(rows, "g").distinct shouldBe Seq("a")
      asked shouldBe Seq(Seq(3, 3))
    }
    // the rows sorted here: the same
    val sorted = twoLevels + "HAVING MIN(n) > 5 ORDER BY g, c DESC LIMIT 2"
    val first = (1 to 3).map(i => in("a", s"k$i", 10 - i, 9))
    Seq(Seq(1, 9, 9), Seq(1, 1, 9)).foreach { metrics =>
      val cut = metrics.zipWithIndex.map { case (m, i) => in("b", s"k$i", 10 - i, m) }
      val (rows, asked) = answered(sorted)(
        new TermsClient(first ++ cut, _.m.asInstanceOf[Int] > 5)
      )
      keys(rows, "k") shouldBe Seq("k1", "k2")
      asked shouldBe Seq(Seq(2, 2))
    }
  }

  it should "cost ONE request where a parent answers its last group with a value after the page" in {
    val sql = twoLevels + "ORDER BY m DESC LIMIT 2"
    val y = Seq(in("y", "a", 1, 9), in("y", "b", 1, 8), in("y", "c", 1, 7))
    val after = Seq(in("x", "a", 1, null), in("x", "b", 1, 3), in("x", "c", 1, 2))
    val (rows, asked) = answered(sql)(new TermsClient(after ++ y))
    keys(rows, "m") shouldBe Seq(9.0, 8.0)
    asked shouldBe Seq(Seq(every, 2))
    // before the page's last row: one it left out may be on the page
    val before = Seq(in("x", "a", 1, null), in("x", "b", 1, 10), in("x", "c", 1, 9.5))
    val (hidden, twice) = answered(sql)(new TermsClient(before ++ y))
    keys(hidden, "m") shouldBe Seq(10.0, 9.5)
    twice shouldBe Seq(Seq(every, 2), Seq(every, every))
  }

  it should "cost ONE request where a group with no value came last (an AVG on Elasticsearch 6 and 7)" in {
    val sql = "SELECT k, AVG(n) AS m FROM t WHERE k IS NOT NULL GROUP BY k ORDER BY m DESC LIMIT 3"
    val tail = Seq(group("b", 2, 4), group("a", 3, 1), group("c", 1, null), group("e", 1, null))
    val (rows, asked) = answered(sql)(new TermsClient(tail))
    keys(rows, "k") shouldBe Seq("b", "a", "c")
    asked shouldBe Seq(Seq(3))
  }

  "A page whose first groups are hidden" should "ask every group, once" in {
    // the group with no value is Elasticsearch's first, the statement's last
    val (first, asked) = answered(min("ORDER BY m DESC LIMIT 1"))(new TermsClient(minDesc))
    keys(first, "k") shouldBe Seq("b")
    asked shouldBe Seq(Seq(1), Seq(every))
    val (skipped, askedSkipped) =
      answered(min("ORDER BY m DESC LIMIT 1 OFFSET 1"))(new TermsClient(minDesc))
    keys(skipped, "k") shouldBe Seq("a")
    askedSkipped shouldBe Seq(Seq(2), Seq(every))
    // a page of groups with no value: nothing tells it from a wrong one
    val none = Seq(group("a", 1, null), group("b", 1, null), group("d", 1, null))
    val (unknown, askedUnknown) = answered(min("ORDER BY m DESC LIMIT 2"))(new TermsClient(none))
    keys(unknown, "k") shouldBe Seq("a", "b")
    askedUnknown shouldBe Seq(Seq(2), Seq(every))
  }

  it should "ask every group when a tie on the first key hides one, and only then" in {
    val sql = min("ORDER BY c DESC, m DESC LIMIT 2")
    // the cut falls inside the tie on c = 2, after a group with no value
    val inside = Seq(group("a", 3, 1), group("c", 2, null), group("b", 2, 4), group("d", 1, 0))
    val (rows, asked) = answered(sql)(new TermsClient(inside))
    keys(rows, "k") shouldBe Seq("a", "b")
    asked shouldBe Seq(Seq(2), Seq(every))
    // the tie is whole: the group with no value is in its place
    val whole = Seq(group("c", 3, null), group("a", 2, 1), group("d", 1, 0))
    val (told, once) = answered(sql)(new TermsClient(whole))
    keys(told, "k") shouldBe Seq("c", "a")
    once shouldBe Seq(Seq(2))
  }

  it should "place the NULL group among the groups known to be in their place" in {
    val sql = "SELECT k, COUNT(*) AS c, MIN(n) AS m FROM t GROUP BY k ORDER BY m DESC LIMIT 1"
    // 3 is not the first: b (4) is hidden
    val (hidden, asked) = answered(sql)(new TermsClient(minDesc, nullGroup = Some((2L, 3))))
    keys(hidden, "k") shouldBe Seq("b")
    // one bucket fewer for each level: the NULL group's
    asked shouldBe Seq(Seq(1), Seq(every - 1))
    val (first, once) =
      answered(sql)(new TermsClient(minDesc.tail, nullGroup = Some((2L, 9))))
    keys(first, "k") shouldBe Seq(null)
    once shouldBe Seq(Seq(1))
  }

  it should "keep the NULL group when more groups exist than Elasticsearch answers" in {
    val sql = "SELECT k, COUNT(*) AS c, MIN(n) AS m FROM t GROUP BY k ORDER BY m DESC LIMIT 1"
    val groups = group("none", 1, null) +: (1 to every + 5).map(i => group(s"k$i", 1, -i))
    val (rows, asked) =
      answered(sql)(new TermsClient(groups, nullGroup = Some((2L, 3)), maxBuckets = every))
    keys(rows, "k") shouldBe Seq(null)
    keys(rows, "m") shouldBe Seq(3.0)
    asked shouldBe Seq(Seq(1), Seq(every - 1))
  }

  it should "ask every group when the HAVING removed some of the first ones" in {
    val counted = (1 to 6).map(i => group(s"k$i", i, i))
    val sql = min("HAVING COUNT(*) > 3 ORDER BY k LIMIT 2")
    val (rows, asked) = answered(sql)(new TermsClient(counted, _.count > 3))
    keys(rows, "k") shouldBe Seq("k4", "k5")
    asked shouldBe Seq(Seq(2), Seq(every))
    // no order asked: any groups the HAVING keeps, as many as the LIMIT says
    val (any, askedAny) =
      answered(min("HAVING MIN(n) > 3 LIMIT 2"))(new TermsClient(counted, _.count > 3))
    keys(any, "k") should have size 2
    askedAny shouldBe Seq(Seq(2), Seq(every))
    // fewer groups than the LIMIT, and Elasticsearch holds no other
    val (few, once) = answered(min("HAVING COUNT(*) > 3 ORDER BY k LIMIT 10"))(
      new TermsClient(counted, _.count > 3)
    )
    keys(few, "k") shouldBe Seq("k4", "k5", "k6")
    once shouldBe Seq(Seq(10))
  }

  it should "ask every group when the HAVING may have removed groups with no value" in {
    def sql(bound: Int): String =
      s"SELECT k, AVG(n) AS m FROM t WHERE k IS NOT NULL GROUP BY k HAVING AVG(n) > $bound " +
      "ORDER BY m DESC LIMIT 10"
    // two groups with no value come first, removed: the page shows eight of the eleven kept. Past
    // the bound too, the second response shows ten
    Seq(20, every + 5).foreach { n =>
      val hidden =
        Seq(group("x", 1, null), group("y", 1, null)) ++
        (1 to n).map(i => group(s"k$i", 1, 100 - i))
      val (rows, asked, warnings) = warned(sql(88))(new TermsClient(hidden, above(88)))
      withClue(s"[$n groups] ") {
        keys(rows, "k") shouldBe (1 to 10).map(i => s"k$i")
        asked shouldBe Seq(Seq(10), Seq(every))
        warnings shouldBe empty
      }
    }
  }

  it should "ask every group inside each parent, for several levels" in {
    val sql = twoLevels
    val groups = Seq(
      in("x", "a", 1, null),
      in("x", "b", 1, 9),
      in("x", "c", 1, 2),
      in("y", "a", 1, 5),
      in("y", "b", 1, 1)
    )
    val (rows, asked) = answered(sql + "ORDER BY m DESC LIMIT 1")(new TermsClient(groups))
    keys(rows, "m") shouldBe Seq(9.0)
    asked shouldBe Seq(Seq(every, 1), Seq(every, every))
    // the parent whose group has no value hides none: its groups are all answered
    val whole =
      Seq(in("x", "a", 1, null), in("y", "a", 1, 5), in("y", "b", 1, 4), in("y", "c", 1, 1))
    val (told, once) = answered(sql + "ORDER BY m DESC LIMIT 2")(new TermsClient(whole))
    keys(told, "m") shouldBe Seq(5.0, 4.0)
    once shouldBe Seq(Seq(every, 2))
    // the HAVING empties the first parent
    val counted = Seq(in("x", "a", 1, 1), in("y", "a", 5, 1), in("z", "a", 6, 1))
    val (kept, askedKept) = answered(sql + "HAVING COUNT(*) > 3 ORDER BY g, k LIMIT 1")(
      new TermsClient(counted, _.count > 3)
    )
    keys(kept, "g") shouldBe Seq("y")
    askedKept shouldBe Seq(Seq(1, 1), Seq(every, every))
    // it leaves the first parent short of a group on the page
    val short = Seq(in("x", "a", 1, 1), in("x", "b", 5, 1), in("x", "c", 6, 1), in("y", "a", 7, 1))
    val (page, askedPage) = answered(sql + "HAVING COUNT(*) > 3 ORDER BY g, k LIMIT 2")(
      new TermsClient(short, _.count > 3)
    )
    keys(page, "g") shouldBe Seq("x", "x")
    keys(page, "k") shouldBe Seq("b", "c")
    askedPage shouldBe Seq(Seq(2, 2), Seq(every, every))
  }

  it should "ask every group, sorted here, for an aggregate over an UNNEST the level cannot be ordered by" in {
    // in Elasticsearch's own order, the most documents first
    val groups = Seq(group("a", 5, 1), group("b", 4, null), group("c", 3, 9), group("d", 2, 4))
    val sql =
      "SELECT t.k AS k, MIN(i.n) AS m FROM t JOIN UNNEST(t.items) AS i GROUP BY t.k ORDER BY m DESC"
    val (rows, asked) = answered(s"$sql LIMIT 2")(new TermsClient(groups))
    keys(rows, "k") shouldBe Seq("c", "d")
    asked shouldBe Seq(Seq(every))
    val (all, once) = answered(sql)(new TermsClient(groups))
    keys(all, "k") shouldBe Seq("c", "d", "a", "b")
    once shouldBe Seq(Seq(every))
  }

  "A LIMIT 0" should "answer no group, and ask nothing" in {
    Seq(
      min("LIMIT 0"),
      min("HAVING COUNT(*) > 1 ORDER BY m DESC LIMIT 0"),
      "SELECT k, RANK() OVER (ORDER BY COUNT(*) DESC) AS r, COUNT(*) AS c FROM t GROUP BY k LIMIT 0"
    ).foreach { sql =>
      val (rows, asked) = answered(sql)(new TermsClient(minDesc))
      withClue(s"[$sql] ") {
        keys(rows, "k") shouldBe empty
        asked shouldBe empty
      }
    }
    val (rows, asked) =
      answered(min("LIMIT 0") + " UNION ALL " + min("ORDER BY m LIMIT 1"))(
        new TermsClient(minDesc.reverse)
      )
    keys(rows, "k") shouldBe Seq("d")
    asked shouldBe Seq(Seq(1))
  }

  "A page whose first groups are hidden in a UNION ALL" should "be asked again leg by leg" in {
    val leg = min("ORDER BY m DESC LIMIT 1")
    val (rows, asked) = answered(s"$leg UNION ALL $leg")(new TermsClient(minDesc))
    keys(rows, "k") shouldBe Seq("b", "b")
    // the `_msearch` of both, then each leg as it answers on its own
    asked shouldBe Seq(Seq(1), Seq(1), Seq(1), Seq(every), Seq(1), Seq(every))
    val (told, once) = answered(s"$leg UNION ALL $leg")(new TermsClient(minDesc.tail))
    keys(told, "k") shouldBe Seq("b", "b")
    once shouldBe Seq(Seq(1), Seq(1))
  }

  "A HAVING over more groups than Elasticsearch answers" should "be answered, never refused, with one WARN" in {
    def check(sql: String, groups: Seq[Group], requests: Seq[Seq[Int]], expected: Seq[String])(
      having: Group => Boolean
    ): Unit = {
      val (rows, asked, warnings) = warned(sql)(new TermsClient(groups, having))
      withClue(s"[$sql] ") {
        keys(rows, "k") shouldBe expected
        asked shouldBe requests
        warnings shouldBe leftOut("65,536 groups")
      }
    }
    val avg = "SELECT k, AVG(n) AS m FROM t WHERE k IS NOT NULL GROUP BY k "
    val many = (1 to 100000).map(i => group(s"k$i", 1, 100 - i))
    // the response with every group keeps fewer than the LIMIT, and no other completes it
    check(
      avg + "HAVING AVG(n) > 95 ORDER BY AVG(n) DESC LIMIT 50000",
      many,
      Seq(Seq(50000), Seq(every)),
      Seq("k1", "k2", "k3", "k4")
    )(above(95))
    // none is kept: no row is the answer
    check(
      avg + "HAVING AVG(n) > 200 ORDER BY m DESC LIMIT 10",
      many,
      Seq(Seq(10), Seq(every)),
      Nil
    )(above(200))
    check(
      min("HAVING COUNT(*) > 1 ORDER BY k LIMIT 2"),
      many,
      Seq(Seq(2), Seq(every)),
      Nil
    )(_.count > 1)
    // the page asks every group already: there is nothing more to ask
    check(
      avg + "HAVING AVG(n) > 95 ORDER BY m DESC LIMIT 70000",
      many,
      Seq(Seq(70000)),
      Seq("k1", "k2", "k3", "k4")
    )(above(95))
    def few(n: Int, count: Long, m: Any, others: Long): Seq[Group] =
      (1 to n).map(i => group(s"big$i", count, m)) ++
      (1 to every + 5).map(i => group(s"k$i", others, 1))
    // the only two groups kept have no value for the second key
    check(
      min("HAVING COUNT(*) >= 100 ORDER BY c DESC, MIN(n) DESC LIMIT 2"),
      few(2, 150, null, others = 90),
      Seq(Seq(2), Seq(every)),
      Seq("big1", "big2")
    )(_.count >= 100)
    // a condition the ORDER BY says nothing of, beside one it does; an equality
    check(
      "SELECT k, COUNT(*) AS c, SUM(n) AS m FROM t WHERE k IS NOT NULL GROUP BY k " +
      "HAVING COUNT(*) >= 100 AND SUM(n) > 0 ORDER BY COUNT(*) DESC LIMIT 10",
      few(3, 150, 5, others = 1),
      Seq(Seq(10), Seq(every)),
      Seq("big1", "big2", "big3")
    )(g => g.count >= 100 && above(0)(g))
    check(
      min("HAVING COUNT(*) = 100 ORDER BY COUNT(*) DESC LIMIT 10"),
      few(3, 100, 1, others = 1),
      Seq(Seq(10), Seq(every)),
      Seq("big1", "big2", "big3")
    )(_.count == 100)
  }

  it should "be answered by its first page when Elasticsearch refuses the second request" in {
    val groups =
      Seq(99, 98, 3, 2).zipWithIndex.map { case (m, i) => in("x", s"k$i", 1, m) } ++
      Seq(5, 4, 3, 1).zipWithIndex.map { case (m, i) => in("y", s"k$i", 1, m) } ++
      Seq(97, 2, 1, 0).zipWithIndex.map { case (m, i) => in("z", s"k$i", 1, m) }
    // 3 parents of 3 groups each, then of 4
    val (rows, asked, warnings) = warned(twoLevels + "HAVING MIN(n) > 95 ORDER BY m DESC LIMIT 3")(
      new TermsClient(groups, above(95), maxBuckets = 12)
    )
    keys(rows, "m") shouldBe Seq(99.0, 98.0, 97.0)
    asked shouldBe Seq(Seq(every, 3), Seq(every, every))
    warnings shouldBe leftOut("12 groups over its levels")
  }

  it should "be answered by its first page when the second request fails for another reason" in {
    val many = (1 to 30).map(i => group(f"k$i%02d", i, i))
    val sql = "SELECT k, COUNT(*) AS c FROM t GROUP BY k HAVING COUNT(*) > 9 ORDER BY k LIMIT 10"
    def failing = new TermsClient(many, _.count > 9, everyGroupFails = Some("circuit breaker"))
    val (rows, asked, warnings) = warned(sql)(failing)
    keys(rows, "k") shouldBe Seq("k10")
    asked shouldBe Seq(Seq(10), Seq(every))
    warnings shouldBe Seq.fill(2)(
      "⚠️ Every group of the GROUP BY on 't' could not be read (circuit breaker), and its HAVING " +
      "may have removed some of the first ones: a group it keeps may be missing from the answer. " +
      "Narrow it with a WHERE, or page by key ranges."
    )
    // the control: without a HAVING the first page is known to be wrong
    val noValue = group("k0", 1, null) +: (1 to 3).map(i => group(s"k$i", 1, i))
    answered("SELECT k, MIN(n) AS m FROM t GROUP BY k ORDER BY m DESC LIMIT 1")(
      new TermsClient(noValue, everyGroupFails = Some("circuit breaker"))
    )._1 match {
      case ElasticFailure(error) => error.message should include("circuit breaker")
      case other                 => fail(s"expected a failure, got $other")
    }
  }

  it should "be answered so in each leg of a UNION ALL" in {
    val leg =
      "SELECT k, AVG(n) AS m FROM t WHERE k IS NOT NULL GROUP BY k HAVING AVG(n) > 97 " +
      "ORDER BY m DESC LIMIT 10"
    val many = (1 to every + 5).map(i => group(s"k$i", 1, 100 - i))
    val (rows, asked, warnings) =
      warned(s"$leg UNION ALL $leg")(new TermsClient(many, above(97)))
    keys(rows, "k") shouldBe Seq("k1", "k2", "k1", "k2")
    asked shouldBe Seq(Seq(10), Seq(10), Seq(10), Seq(every), Seq(10), Seq(every))
    warnings shouldBe leftOut("65,536 groups") ++ leftOut("65,536 groups")
  }

  "A page no answer tells" should "be refused by name" in {
    def refusal(sql: String)(client: => TermsClient): (String, Option[Int], Int) =
      answered(sql)(client) match {
        case (ElasticFailure(error), asked) => (error.message, error.statusCode, asked.size)
        case (other, _)                     => fail(s"[$sql] answered $other")
      }
    val noValue = (1 to every + 3).map(i => group(s"k$i", 1, if (i <= every) null else i))
    refusal(min("ORDER BY m DESC LIMIT 2 OFFSET 1"))(new TermsClient(noValue)) shouldBe (
      (
        "The first 3 groups of this GROUP BY cannot be told: it holds more than 65,536 groups, and " +
        "some of the first ones have no MIN(n). Narrow it with a WHERE, or page by key ranges.",
        Some(400),
        2
      )
    )
    // every group asked from the start, which no page replaces: a HAVING changes nothing
    refusal(min("HAVING COUNT(*) > 0 ORDER BY m ASC NULLS FIRST LIMIT 2"))(
      new TermsClient(noValue)
    ) shouldBe (
      (
        "The first 2 groups of this GROUP BY cannot be told: it holds more than 65,536 groups, and " +
        "some of the first ones have no MIN(n). Narrow it with a WHERE, or page by key ranges.",
        Some(400),
        1
      )
    )
    // Elasticsearch refuses the second request: the same refusal, by the bound it states, over the
    // buckets of all the levels; never a third request without the NULL group
    val levels =
      Seq(in("x", "a", 1, null), in("x", "b", 1, 9), in("x", "c", 1, 2), in("y", "a", 1, 5))
    refusal(twoLevels + "ORDER BY m DESC LIMIT 1")(
      new TermsClient(levels, maxBuckets = 5)
    ) shouldBe (
      (
        "The first 1 groups of this GROUP BY cannot be told: it holds more than 5 groups over its " +
        "levels, and some of the first ones have no MIN(n). Narrow it with a WHERE, or page by key " +
        "ranges.",
        Some(400),
        2
      )
    )
    refusal("SELECT k, COUNT(*) AS c, MIN(n) AS m FROM t GROUP BY k ORDER BY m DESC LIMIT 1")(
      new TermsClient(minDesc, nullGroup = Some((2L, 3)), maxBuckets = 4)
    ) shouldBe (
      (
        "The first 1 groups of this GROUP BY cannot be told: it holds more than 4 groups, and some " +
        "of the first ones have no MIN(n). Narrow it with a WHERE, or page by key ranges.",
        Some(400),
        2
      )
    )
    // past the bound too, a page that is told is answered
    val valued = (1 to every + 3).map(i => group(f"k$i%05d", 1, if (i == 1) null else -i))
    val (rows, asked) = answered(min("ORDER BY m DESC LIMIT 1"))(new TermsClient(valued))
    keys(rows, "k") shouldBe Seq("k00002")
    asked should have size 2
  }

  "NULLS FIRST" should "ask every group from the start where a page cannot show those with no value" in {
    val ascending = minDesc.tail.reverse :+ minDesc.head
    val (rows, asked) =
      answered(min("ORDER BY m ASC NULLS FIRST LIMIT 2"))(new TermsClient(ascending))
    keys(rows, "k") shouldBe Seq("c", "d")
    asked shouldBe Seq(Seq(every))
    // Elasticsearch orders them first itself
    val (first, once) =
      answered(min("ORDER BY m DESC NULLS FIRST LIMIT 2"))(new TermsClient(minDesc))
    keys(first, "k") shouldBe Seq("c", "b")
    once shouldBe Seq(Seq(2))
    val (last, _) = answered(min("ORDER BY m DESC NULLS LAST LIMIT 1"))(new TermsClient(minDesc))
    keys(last, "k") shouldBe Seq("b")
  }

  "A ranking of the groups" should "count every group, then take the ORDER BY and the LIMIT" in {
    val groups = Seq(group("a", 3, 3), group("b", 2, 12), group("d", 1, null), group("c", 1, 7))
    def ranked(function: String, over: String, rest: String): (Seq[(Any, Any)], Seq[Seq[Int]]) = {
      val sql =
        s"SELECT k, $function() OVER ($over) AS r, COUNT(*) AS c, MIN(n) AS m FROM t " +
        s"GROUP BY k $rest"
      val (rows, asked) = answered(sql)(new TermsClient(groups, nullGroup = Some((2L, 48))))
      rows match {
        case ElasticSuccess(answer) =>
          withClue(s"[$sql] the columns in the SELECT's order: ")(
            answer.foreach(_.keys.toSeq shouldBe Seq("k", "r", "c", "m"))
          )
          (answer.map(row => (row("k"), row("r"))), asked)
        case ElasticFailure(error) => fail(s"[$sql] ${error.message}")
      }
    }
    val (rank, asked) = ranked("RANK", "ORDER BY COUNT(*) DESC", "ORDER BY r, k")
    rank shouldBe Seq(("a", 1L), ("b", 2L), (null, 2L), ("c", 4L), ("d", 4L))
    asked shouldBe Seq(Seq(every))
    ranked("DENSE_RANK", "ORDER BY c DESC", "ORDER BY r, k")._1 shouldBe
    Seq(("a", 1L), ("b", 2L), (null, 2L), ("c", 3L), ("d", 3L))
    ranked("ROW_NUMBER", "ORDER BY c DESC, k", "ORDER BY r")._1 shouldBe
    Seq(("a", 1L), ("b", 2L), (null, 3L), ("c", 4L), ("d", 5L))
    // a NULL value last under DESC, first where the OVER says so
    ranked("RANK", "ORDER BY m DESC", "ORDER BY r LIMIT 2")._1 shouldBe
    Seq((null, 1L), ("b", 2L))
    ranked("RANK", "ORDER BY m DESC NULLS FIRST", "ORDER BY r LIMIT 2")._1 shouldBe
    Seq(("d", 1L), (null, 2L))
    // each partition on its own
    ranked("RANK", "PARTITION BY c ORDER BY k DESC", "ORDER BY k, r")._1 shouldBe
    Seq(("a", 1L), ("b", 1L), ("c", 2L), ("d", 1L), (null, 2L))
    // the LIMIT cuts ranked rows: it changes no rank
    val (page, once) =
      ranked("RANK", "ORDER BY COUNT(*) DESC", "ORDER BY r DESC, k LIMIT 1 OFFSET 1")
    page shouldBe Seq(("d", 4L))
    once shouldBe Seq(Seq(every))
    // an ORDER BY no row can be sorted by orders nothing: the ranks are there all the same
    ranked("RANK", "ORDER BY COUNT(*) DESC", "ORDER BY LENGTH(k) LIMIT 2")._1 shouldBe
    Seq(("a", 1L), ("b", 2L))
  }

  it should "be refused by name when more groups exist than Elasticsearch answers" in {
    val groups = (1 to every + 1).map(i => group(s"k$i", 1, 1))
    val sql =
      "SELECT k, RANK() OVER (ORDER BY COUNT(*) DESC) AS r, COUNT(*) AS c, MIN(n) AS m FROM t " +
      "WHERE k IS NOT NULL GROUP BY k LIMIT 2"
    answered(sql)(new TermsClient(groups)) match {
      case (ElasticFailure(error), asked) =>
        error.message shouldBe "RANK() cannot be computed over the groups of this GROUP BY: it " +
        "holds more than 65,536 groups. Narrow it with a WHERE."
        error.statusCode shouldBe Some(400)
        asked should have size 1
      case (other, _) => fail(s"answered $other")
    }
  }
}
