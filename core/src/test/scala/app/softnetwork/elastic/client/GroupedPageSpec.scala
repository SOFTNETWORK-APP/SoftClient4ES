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
import app.softnetwork.elastic.sql.function.aggregate._
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.{
  Asc,
  GroupedRowOrder,
  MultiSearch,
  NullGroup,
  SQLAggregation,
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

/** The page of a GROUP BY -- LIMIT n OFFSET m -- holds the statement's first groups, or is asked
  * again: the groups with no value in their place, or more groups, and every group last. It is
  * refused, by name, only when Elasticsearch holds more groups than it answers and no request tells
  * the first ones; with a HAVING the last page read is then the answer, with a WARN.
  *
  * The stub answers each request as Elasticsearch does: the groups of a level in the order the
  * request asks, a group with no value where that order puts it, the first `size` of them, the
  * documents of the others counted in `sum_other_doc_count`, then the `having_filter`. It counts
  * the requests: a right page is ONE, as the statement is rendered.
  */
class GroupedPageSpec extends AnyFlatSpec with Matchers {

  private val mapper = new ObjectMapper()

  /** A group: its keys, its documents, its metric `m` (`null` over no value). */
  private case class Group(keys: Seq[String], count: Long, m: Any)

  private def group(key: String, count: Long, m: Any): Group = Group(Seq(key), count, m)

  /** @param groups
    *   the groups, in Elasticsearch's own order: that of a level the request does not order, and of
    *   the groups that tie in one it does
    * @param having
    *   the `having_filter`, which runs on the groups the size left
    * @param nullGroup
    *   the documents and the metric of the level's NULL group, answered beside it when the request
    *   carries it
    * @param maxBuckets
    *   the cluster's `search.max_buckets`: a request of more is refused
    * @param failing
    *   why a request fails, by the sizes of its levels and the order of the last one
    * @param nanLast
    *   an AVG with no value comes last under DESC (Elasticsearch 6 and 7)
    */
  private class TermsClient(
    groups: Seq[Group],
    having: Group => Boolean = _ => true,
    nullGroup: Option[(Long, Any)] = None,
    maxBuckets: Int = Int.MaxValue,
    failing: (Seq[Int], String) => Option[ElasticError] = (_, _) => None,
    nanLast: Boolean = false,
    shards: Int = 1
  ) extends NopeClientApi {
    override protected def logger: Logger = LoggerFactory.getLogger(classOf[GroupedPageSpec])

    /** The sizes of the levels of each request, a leg of an `_msearch` included. */
    @volatile var asked: Seq[Seq[Int]] = Nil

    /** The order of the last level of each. */
    @volatile var orders: Seq[String] = Nil

    /** The body of each, and the one each statement is rendered as. */
    @volatile var bodies: Seq[String] = Nil
    @volatile var rendered: Seq[String] = Nil

    // as the bridges render it: the aggregates a level holds, then its order
    private def metricOf(aggregation: SQLAggregation): Option[ObjectNode] = {
      val over: Option[String] = aggregation.aggType match {
        case COUNT | _: CountAgg => Some("value_count")
        case MIN | _: MinAgg     => Some("min")
        case MAX | _: MaxAgg     => Some("max")
        case AVG | _: AvgAgg     => Some("avg")
        case SUM | _: SumAgg     => Some("sum")
        case _: RankingWindow    => None
        case _                   => Some("extended_stats")
      }
      over.map { kind =>
        val metric = mapper.createObjectNode()
        val values = metric.putObject(kind)
        // `n + q` reads no one column
        if (aggregation.sourceField.trim.nonEmpty) values.put("field", aggregation.sourceField)
        else values.putObject("script").put("lang", "painless").put("source", "doc['n'].value")
        metric
      }
    }

    override private[client] implicit def singleSearchToJsonQuery(sqlSearch: SingleSearch)(implicit
      timestamp: Long,
      contextType: PainlessContextType = PainlessContextType.Query
    ): String = {
      val root = mapper.createObjectNode().put("size", 0)
      val size = GroupedRowOrder.levelSize(sqlSearch)
      val levels = sqlSearch.groupBy.toSeq.flatMap(_.buckets)
      val sorts = sqlSearch.orderBy.toSeq.flatMap(_.sorts)
      val aggregations = sqlSearch.sqlAggregations.values.toSeq
      levels.zipWithIndex.foldLeft(root: ObjectNode) { case (parent, (level, place)) =>
        // the levels of an UNNEST element are inside its `nested`
        val inside =
          if (!level.nested) parent
          else {
            val nested = parent.putObject("aggs").putObject("items")
            nested.putObject("nested").put("path", "items")
            nested
          }
        val agg = inside.putObject("aggs").putObject(level.name)
        val terms = agg
          .putObject("terms")
          .put("field", level.name)
          .put("size", size(level).orElse(level.size).getOrElse(10).toInt)
        val held = aggregations.filter(a => a.nested == level.nested)
        val keys = sorts.flatMap { sort =>
          val way = if (sort.direction == Asc) "asc" else "desc"
          if (GroupedRowOrder.namesLevel(sort, level)) Seq("_key" -> way)
          else if (place < levels.size - 1) Nil
          else
            held
              .find(a =>
                a.field == sort.name || sqlSearch.aggregates.exists(f =>
                  f.identifier.identifierName == sort.name &&
                  f.fieldAlias.exists(_.alias == a.field)
                )
              )
              .filter(metricOf(_).isDefined)
              .map(_.field -> way)
              .toSeq
        }
        if (keys.nonEmpty) {
          val order = terms.putArray("order")
          keys.foreach { case (key, way) => order.addObject().put(key, way) }
        }
        if (place == levels.size - 1) {
          val aggs = agg.putObject("aggs")
          held.foreach(a => metricOf(a).foreach(m => aggs.set[JsonNode](a.field, m)))
          // an aggregate of the elements of an UNNEST the level is no key of
          aggregations.filter(a => a.nested && !level.nested).foreach { a =>
            val nested = aggs.putObject("items")
            nested.putObject("nested").put("path", "items")
            metricOf(a).foreach(m => nested.putObject("aggs").set[JsonNode](a.field, m))
          }
        }
        agg
      }
      nullGroup.foreach { _ =>
        val aggs = root.get("aggs").asInstanceOf[ObjectNode]
        val level = aggs.fieldNames().next()
        val filters = aggs.putObject(NullGroup.siblingOf(level))
        filters.putObject("filters")
        filters.set[JsonNode]("aggs", aggs.get(level).get("aggs").deepCopy[JsonNode]())
      }
      synchronized { rendered = rendered :+ root.toString }
      root.toString
    }

    /** The buckets of the answer being built. */
    private var buckets = 0

    /** The aggregations `aggs` of a group of `count` documents, whose metric is `m`. */
    private def metrics(bucket: ObjectNode, aggs: JsonNode, count: Long, m: Any): Unit =
      aggs.properties().forEach { entry =>
        val name = entry.getKey
        val metric = bucket.putObject(name)
        if (entry.getValue.has("nested"))
          metrics(metric.put("doc_count", count), entry.getValue.path("aggs"), count, m)
        else if (entry.getValue.has("value_count")) metric.put("value", count)
        else if (m == null) metric.putNull("value").put("count", 0)
        else if (name.endsWith("__has_value")) metric.put("value", 1.0)
        else metric.put("value", m.toString.toDouble)
        ()
      }

    /** What `terms`, a level holding `aggs`, orders `g` by under `key`: as every major does, no
      * value is +Infinity for a MIN, -Infinity for a MAX and NaN for any other.
      */
    private def compared(aggs: JsonNode, key: String, desc: Boolean, depth: Int)(
      a: Group,
      b: Group
    ): Int = {
      val c =
        if (key == "_key") a.keys(depth).compareTo(b.keys(depth))
        else {
          val metric = aggs.path(key)
          def value(g: Group): Double =
            if (metric.has("value_count")) g.count.toDouble
            else if (g.m != null) {
              if (key.endsWith("__has_value")) 1.0 else g.m.toString.toDouble
            } else if (metric.has("min")) Double.PositiveInfinity
            else if (metric.has("max")) Double.NegativeInfinity
            else if (metric.has("sum")) 0.0
            else if (desc && nanLast) Double.NegativeInfinity
            else Double.PositiveInfinity
          java.lang.Double.compare(value(a), value(b))
        }
      if (desc) -c else c
    }

    private def ordered(level: JsonNode, members: Seq[Group], depth: Int): Seq[Group] = {
      val keys = level.path("terms").path("order").elements()
      var compare: (Group, Group) => Int = (_, _) => 0
      while (keys.hasNext) {
        val key = keys.next().properties().iterator().next()
        val by =
          compared(level.path("aggs"), key.getKey, key.getValue.asText() == "desc", depth) _
        val before = compare
        compare = (a, b) => {
          val c = before(a, b)
          if (c != 0) c else by(a, b)
        }
      }
      members.sortWith((a, b) => compare(a, b) < 0)
    }

    private def answerLevel(
      parent: ObjectNode,
      levels: Seq[(String, JsonNode)],
      members: Seq[Group],
      depth: Int
    ): Unit = {
      val (name, level) = levels.head
      val last = levels.size == 1
      val agg = parent.putObject(name)
      val keys = (if (last) ordered(level, members, depth) else members).map(_.keys(depth)).distinct
      val (answered, left) = keys.splitAt(level.path("terms").path("size").asInt())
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
        if (!last || having(inside.head)) {
          val bucket = each.addObject()
          bucket.put("key", key).put("doc_count", inside.map(_.count).sum)
          if (last) metrics(bucket, level.path("aggs"), inside.head.count, inside.head.m)
          else answerLevel(bucket, levels.tail, inside, depth + 1)
        }
      }
    }

    /** The `terms` levels of `node`, outermost first. */
    private def levelsOf(node: JsonNode): Seq[(String, JsonNode)] = {
      val entries = node.path("aggs").properties().iterator()
      var found: Seq[(String, JsonNode)] = Nil
      while (found.isEmpty && entries.hasNext) {
        val entry = entries.next()
        if (entry.getValue.has("terms"))
          found = (entry.getKey -> entry.getValue) +: levelsOf(entry.getValue)
        else if (entry.getValue.has("nested")) found = levelsOf(entry.getValue)
      }
      found
    }

    private def answer(query: ElasticQuery): JsonNode = {
      val body = mapper.readTree(query.query)
      val levels = levelsOf(body)
      synchronized {
        asked = asked :+ levels.map(_._2.path("terms").path("size").asInt())
        orders = orders :+ levels.last._2.path("terms").path("order").toString
        bodies = bodies :+ query.query
      }
      buckets = 0
      val root = mapper.createObjectNode()
      root.putObject("_shards").put("total", shards).put("failed", 0)
      val hits = root.putObject("hits")
      hits.putObject("total").put("value", groups.map(_.count).sum).put("relation", "eq")
      hits.putArray("hits")
      val aggs = root.putObject("aggregations")
      val inside =
        if (!body.path("aggs").has("items")) aggs
        else aggs.putObject("items").put("doc_count", groups.map(_.count).sum)
      answerLevel(inside, levels, groups, 0)
      val sibling = NullGroup.siblingOf(levels.head._1)
      nullGroup.filter(_ => body.get("aggs").has(sibling)).foreach { case (count, m) =>
        buckets += 1
        val bucket =
          aggs.putObject(sibling).putObject("buckets").putObject("null").put("doc_count", count)
        metrics(bucket, body.get("aggs").get(sibling).path("aggs"), count, m)
      }
      root
    }

    private def single(query: ElasticQuery): ElasticResult[Option[JsonNode]] = {
      val tree = answer(query)
      failing(asked.last, orders.last) match {
        case Some(error)                   => ElasticResult.failure(error)
        case None if buckets <= maxBuckets => ElasticResult.success(Some(tree))
        case None =>
          ElasticResult.failure(
            ElasticError(
              message = "search_phase_execution_exception - ; Trying to create too many buckets. " +
                s"Must be less than or equal to: [$maxBuckets] but was [$buckets].",
              statusCode = Some(400)
            )
          )
      }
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

  /** The orders of the last level of the requests [[answered]] last sent. */
  private var orders: Seq[String] = Nil

  /** `sql` answered by both doors, sync and async: the same rows, after the same requests. A
    * statement answered by ONE request sent it as it is rendered, unless it is `placed` from the
    * start.
    */
  private def answered(sql: String, placed: Boolean = false)(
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
      async.bodies shouldBe sync.bodies
    }
    if (!placed && sync.bodies.nonEmpty)
      // a leg whose LIMIT asks for no group is rendered, never sent
      withClue(s"[$sql] the first request: ") {
        if (sync.rendered.size == 1) sync.bodies.head shouldBe sync.rendered.head
        else sync.rendered should contain(sync.bodies.head)
      }
    orders = sync.orders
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
    twice shouldBe Seq(Seq(every, 2), Seq(every, 2))
  }

  it should "cost ONE request where a group with no value came last (an AVG on Elasticsearch 6 and 7)" in {
    val sql = "SELECT k, AVG(n) AS m FROM t WHERE k IS NOT NULL GROUP BY k ORDER BY m DESC LIMIT 3"
    val tail = Seq(group("b", 2, 4), group("a", 3, 1), group("c", 1, null), group("e", 1, null))
    val (rows, asked) = answered(sql)(new TermsClient(tail, nanLast = true))
    keys(rows, "k") shouldBe Seq("b", "a", "c")
    asked shouldBe Seq(Seq(3))
  }

  /** The order of a level whose groups with no value are placed: `keys`, the first after it. */
  private def valued(name: String, way: String, keys: String*): String =
    (s"""{"${name}__has_value":"$way"}""" +: keys).mkString("[", ",", "]")

  "A page whose first groups have no value" should "ask as many again, those groups in their place" in {
    // the group with no value is Elasticsearch's first, the statement's last
    val (first, asked) = answered(min("ORDER BY m DESC LIMIT 1"))(new TermsClient(minDesc))
    keys(first, "k") shouldBe Seq("b")
    asked shouldBe Seq(Seq(1), Seq(1))
    orders shouldBe Seq("""[{"m":"desc"}]""", valued("m", "desc", """{"m":"desc"}"""))
    // the key that places them is no column
    first.toOption.get.map(_.keys.toSeq) shouldBe Seq(Seq("k", "c", "m"))
    val (skipped, askedSkipped) =
      answered(min("ORDER BY m DESC LIMIT 1 OFFSET 1"))(new TermsClient(minDesc))
    keys(skipped, "k") shouldBe Seq("a")
    askedSkipped shouldBe Seq(Seq(2), Seq(2))
    // a page of groups with no value: nothing tells it from a wrong one
    val none = Seq(group("a", 1, null), group("b", 1, null), group("d", 1, null))
    val (unknown, askedUnknown) = answered(min("ORDER BY m DESC LIMIT 2"))(new TermsClient(none))
    keys(unknown, "k") shouldBe Seq("a", "b")
    askedUnknown shouldBe Seq(Seq(2), Seq(2))
    // a MAX under ASC, an AVG under DESC
    Seq("MAX" -> "ASC", "AVG" -> "DESC").foreach { case (function, way) =>
      val sql =
        s"SELECT k, $function(n) AS m FROM t WHERE k IS NOT NULL GROUP BY k ORDER BY m $way LIMIT 1"
      val (rows, twice) = answered(sql)(new TermsClient(minDesc))
      withClue(s"[$sql] ") {
        keys(rows, "k") shouldBe Seq(if (way == "ASC") "d" else "b")
        twice shouldBe Seq(Seq(1), Seq(1))
        orders.last shouldBe valued("m", "desc", s"""{"m":"${way.toLowerCase}"}""")
      }
    }
  }

  it should "ask as many again whatever the number of groups with no value" in {
    // 20,000, then more than Elasticsearch answers
    Seq(20000, every + 5).foreach { n =>
      val groups = (1 to n).map(i => group(s"none$i", 1, null)) ++
        (1 to 30).map(i => group(s"k$i", 1, i))
      val (rows, asked) =
        answered(min("ORDER BY m DESC LIMIT 2 OFFSET 1"))(new TermsClient(groups))
      withClue(s"[$n groups] ") {
        keys(rows, "k") shouldBe Seq("k29", "k28")
        asked shouldBe Seq(Seq(3), Seq(3))
      }
    }
  }

  it should "place them by a script, where the aggregate reads no one column" in {
    val sql =
      "SELECT k, MIN(n + q) AS m FROM t WHERE k IS NOT NULL GROUP BY k ORDER BY m DESC LIMIT 1"
    val client = new TermsClient(minDesc)
    client.search(statement(sql))(NativeContext).map(_.results.map(_("k"))) shouldBe
    ElasticSuccess(Seq("b"))
    val aggs = mapper.readTree(client.bodies.last).path("aggs").path("k").path("aggs")
    aggs.path("m__has_value").toString shouldBe
    """{"max":{"script":{"lang":"painless","source":"def v(Map doc, Map params) { """ +
    """doc['n'].value } def r = v(doc, params); if (r == null || (r instanceof Number && """ +
    """!Double.isFinite(((Number) r).doubleValue()))) { return null; } return 1;"}}}"""
    // over a column: its value, whatever script reads it
    val column = new TermsClient(minDesc)
    column.search(statement(min("ORDER BY m DESC LIMIT 1")))(NativeContext).isSuccess shouldBe true
    mapper
      .readTree(column.bodies.last)
      .path("aggs")
      .path("k")
      .path("aggs")
      .path("m__has_value")
      .toString shouldBe
    """{"max":{"field":"n","script":{"lang":"painless","source":"1"}}}"""
  }

  it should "ask again when a tie on the first key hides one, and only then" in {
    val sql = min("ORDER BY c DESC, m DESC LIMIT 2")
    // the cut falls inside the tie on c = 2, after a group with no value
    val inside = Seq(group("a", 3, 1), group("c", 2, null), group("b", 2, 4), group("d", 1, 0))
    val (rows, asked) = answered(sql)(new TermsClient(inside))
    keys(rows, "k") shouldBe Seq("a", "b")
    asked shouldBe Seq(Seq(2), Seq(2))
    orders.last shouldBe """[{"c":"desc"},{"m__has_value":"desc"},{"m":"desc"}]"""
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
    asked shouldBe Seq(Seq(1), Seq(1))
    val (first, once) =
      answered(sql)(new TermsClient(minDesc.tail, nullGroup = Some((2L, 9))))
    keys(first, "k") shouldBe Seq(null)
    once shouldBe Seq(Seq(1))
    // more groups than Elasticsearch answers
    val groups = group("none", 1, null) +: (1 to every + 5).map(i => group(s"k$i", 1, -i))
    val (rows, twice) =
      answered(sql)(new TermsClient(groups, nullGroup = Some((2L, 3)), maxBuckets = every))
    keys(rows, "k") shouldBe Seq(null)
    keys(rows, "m") shouldBe Seq(3.0)
    twice shouldBe Seq(Seq(1), Seq(1))
  }

  it should "ask as many again inside each parent, for several levels" in {
    val groups = Seq(
      in("x", "a", 1, null),
      in("x", "b", 1, 9),
      in("x", "c", 1, 2),
      in("y", "a", 1, 5),
      in("y", "b", 1, 1)
    )
    val (rows, asked) = answered(twoLevels + "ORDER BY m DESC LIMIT 1")(new TermsClient(groups))
    keys(rows, "m") shouldBe Seq(9.0)
    asked shouldBe Seq(Seq(every, 1), Seq(every, 1))
    orders.last shouldBe valued("m", "desc", """{"m":"desc"}""")
    // the parent whose group has no value hides none: its groups are all answered
    val whole =
      Seq(in("x", "a", 1, null), in("y", "a", 1, 5), in("y", "b", 1, 4), in("y", "c", 1, 1))
    val (told, once) = answered(twoLevels + "ORDER BY m DESC LIMIT 2")(new TermsClient(whole))
    keys(told, "m") shouldBe Seq(5.0, 4.0)
    once shouldBe Seq(Seq(every, 2))
  }

  it should "ask as many again for the level of an UNNEST element" in {
    val sql =
      "SELECT i.sku AS sku, MIN(i.n) AS m FROM t JOIN UNNEST(t.items) AS i GROUP BY i.sku " +
      "ORDER BY m DESC LIMIT 1"
    val (rows, asked) = answered(sql)(new TermsClient(minDesc))
    keys(rows, "sku") shouldBe Seq("b")
    asked shouldBe Seq(Seq(1), Seq(1))
    orders.last shouldBe valued("m", "desc", """{"m":"desc"}""")
  }

  it should "ask more groups, then every one, where no key can place them" in {
    // NULL over one value too: a group with a value is no group with a deviation
    val sql =
      "SELECT k, STDDEV_SAMP(n) AS m FROM t WHERE k IS NOT NULL GROUP BY k ORDER BY m DESC LIMIT 1"
    val (rows, asked) = answered(sql)(new TermsClient(minDesc))
    keys(rows, "k") shouldBe Seq("b")
    asked shouldBe Seq(Seq(1), Seq(1000))
    val many = (1 to 3000).map(i => group(s"none$i", 1, null)) :+ group("a", 1, 7)
    val (last, thrice) = answered(sql)(new TermsClient(many))
    keys(last, "k") shouldBe Seq("a")
    thrice shouldBe Seq(Seq(1), Seq(1000), Seq(every))
  }

  it should "ask every group where Elasticsearch refuses the script that places them" in {
    def refused(status: Int, message: String): (Seq[Int], String) => Option[ElasticError] =
      (_, order) =>
        if (order.contains("__has_value"))
          Some(ElasticError(message = message, statusCode = Some(status)))
        else None
    val (rows, asked) = answered(min("ORDER BY m DESC LIMIT 1"))(
      new TermsClient(minDesc, failing = refused(400, "cannot execute [inline] scripts"))
    )
    keys(rows, "k") shouldBe Seq("b")
    asked shouldBe Seq(Seq(1), Seq(1), Seq(every))
    // from the start too
    val (first, twice) = answered(min("ORDER BY m ASC NULLS FIRST LIMIT 1"), placed = true)(
      new TermsClient(minDesc, failing = refused(500, "script_exception: compile error"))
    )
    keys(first, "k") shouldBe Seq("c")
    twice shouldBe Seq(Seq(1), Seq(every))
    // the order itself: a 500 on Elasticsearch 6 and 7
    val (told, again) = answered(min("ORDER BY m DESC LIMIT 1"))(
      new TermsClient(minDesc, failing = refused(500, "Invalid aggregation order path [m]"))
    )
    keys(told, "k") shouldBe Seq("b")
    again shouldBe Seq(Seq(1), Seq(1), Seq(every))
    // any other failure is the statement's: its first page is known to be wrong
    answered(min("ORDER BY m DESC LIMIT 1"))(
      new TermsClient(minDesc, failing = refused(429, "circuit breaker"))
    )._1 match {
      case ElasticFailure(error) => error.message should include("circuit breaker")
      case other                 => fail(s"expected a failure, got $other")
    }
  }

  "A page the HAVING left short" should "ask more groups, by the part of them it keeps" in {
    // one group in ten, in a hundred, in a thousand: `n` groups, by their key
    def kept(one: Int, n: Int, limit: Int): Seq[Seq[Int]] = {
      val groups = (1 to n).map(i => group(f"k$i%05d", if (i % one == 0) 2 else 1, i))
      val (rows, asked) = answered(min(s"HAVING COUNT(*) > 1 ORDER BY k LIMIT $limit"))(
        new TermsClient(groups, _.count > 1)
      )
      withClue(s"[one in $one of $n, $limit] ") {
        keys(rows, "k") shouldBe (1 to limit).map(i => f"k${i * one}%05d")
      }
      asked
    }
    kept(10, 50000, 10) shouldBe Seq(Seq(10), Seq(1000))
    // 3 x 100 x 100 / 10
    kept(10, 50000, 100) shouldBe Seq(Seq(100), Seq(3000))
    // 1 of 1,000: 3 x 1,000 x 3
    kept(1000, 50000, 3) shouldBe Seq(Seq(3), Seq(1000), Seq(9000))
    // that many would cost what every group does
    kept(1000, 50000, 10) shouldBe Seq(Seq(10), Seq(1000), Seq(every))
    // no group in the first ones, all the groups in the next
    kept(30, 900, 10) shouldBe Seq(Seq(10), Seq(1000))
  }

  it should "ask every group once more of them told nothing" in {
    // none
    val counted = (1 to 5000).map(i => group(f"k$i%05d", 1, i))
    val sql = min("HAVING COUNT(*) > 1 ORDER BY k LIMIT 10")
    val (none, asked) = answered(sql)(new TermsClient(counted, _.count > 1))
    keys(none, "k") shouldBe empty
    asked shouldBe Seq(Seq(10), Seq(1000), Seq(every))
    // the first ones only: 990 more groups gained none
    val first = (1 to 5000).map(i => group(f"k$i%05d", if (i <= 3) 2 else 1, i))
    val (few, thrice) = answered(sql)(new TermsClient(first, _.count > 1))
    keys(few, "k") should have size 3
    thrice shouldBe Seq(Seq(10), Seq(1000), Seq(every))
    // five in the first thousand, the next ones far after it: 6,000 are not enough
    val uneven = Set(100, 200, 300, 400, 500) ++ (15000 to 15010)
    val far = (1 to 20000).map(i => group(f"k$i%05d", if (uneven(i)) 2 else 1, i))
    val (last, fourth) = answered(sql)(new TermsClient(far, _.count > 1))
    keys(last, "k").last shouldBe "k15004"
    fourth shouldBe Seq(Seq(10), Seq(1000), Seq(6000), Seq(every))
  }

  it should "ask any groups the HAVING keeps where no order is asked" in {
    val counted = (1 to 6).map(i => group(s"k$i", i, i))
    val (any, askedAny) =
      answered(min("HAVING MIN(n) > 3 LIMIT 2"))(new TermsClient(counted, _.count > 3))
    keys(any, "k") should have size 2
    askedAny shouldBe Seq(Seq(2), Seq(1000))
    // fewer groups than the LIMIT, and Elasticsearch holds no other
    val (few, once) = answered(min("HAVING COUNT(*) > 3 ORDER BY k LIMIT 10"))(
      new TermsClient(counted, _.count > 3)
    )
    keys(few, "k") shouldBe Seq("k4", "k5", "k6")
    once shouldBe Seq(Seq(10))
  }

  it should "ask as many again where it removed the groups with no value that came first" in {
    def sql(bound: Int): String =
      s"SELECT k, AVG(n) AS m FROM t WHERE k IS NOT NULL GROUP BY k HAVING AVG(n) > $bound " +
      "ORDER BY m DESC LIMIT 10"
    // two groups with no value come first, removed: the page shows eight of the eleven kept. Once
    // they are last, the groups left out all fail the bound
    Seq(20, every + 5).foreach { n =>
      val hidden =
        Seq(group("x", 1, null), group("y", 1, null)) ++
        (1 to n).map(i => group(s"k$i", 1, 100 - i))
      val (rows, asked, warnings) = warned(sql(88))(new TermsClient(hidden, above(88)))
      withClue(s"[$n groups] ") {
        keys(rows, "k") shouldBe (1 to 10).map(i => s"k$i")
        asked shouldBe Seq(Seq(10), Seq(10))
        warnings shouldBe empty
      }
    }
  }

  it should "place the groups with no value and ask more groups at once, when it needs both" in {
    val sql = min("HAVING COUNT(*) > 1 ORDER BY m DESC LIMIT 2")
    val groups =
      (1 to 50).map(i => group(s"none$i", 1, null)) ++
      (1 to 5000).map(i => group(s"k$i", if (i % 10 == 0) 2 else 1, i))
    val (rows, asked) = answered(sql)(new TermsClient(groups, _.count > 1))
    keys(rows, "k") shouldBe Seq("k5000", "k4990")
    asked shouldBe Seq(Seq(2), Seq(1000))
    orders.last shouldBe valued("m", "desc", """{"m":"desc"}""")
  }

  it should "ask more groups of the levels it left short, within the buckets Elasticsearch answers" in {
    // the HAVING empties the first parent
    val counted = Seq(in("x", "a", 1, 1), in("y", "a", 5, 1), in("z", "a", 6, 1))
    val (kept, askedKept) = answered(twoLevels + "HAVING COUNT(*) > 3 ORDER BY g, k LIMIT 1")(
      new TermsClient(counted, _.count > 3)
    )
    keys(kept, "g") shouldBe Seq("y")
    askedKept shouldBe Seq(Seq(1, 1), Seq(1000, 1))
    // it leaves the first parent short of a group on the page
    val short = Seq(in("x", "a", 1, 1), in("x", "b", 5, 1), in("x", "c", 6, 1), in("y", "a", 7, 1))
    val (page, askedPage) = answered(twoLevels + "HAVING COUNT(*) > 3 ORDER BY g, k LIMIT 2")(
      new TermsClient(short, _.count > 3)
    )
    keys(page, "g") shouldBe Seq("x", "x")
    keys(page, "k") shouldBe Seq("b", "c")
    askedPage shouldBe Seq(Seq(2, 2), Seq(2, 1000))
    // 100 parents of 1,000 groups each would be more buckets than Elasticsearch answers
    val wide =
      for { g <- 1 to 100; k <- 1 to 400 } yield in(
        f"g$g%03d",
        f"k$k%04d",
        if (k == 300) 9 else 1,
        1
      )
    val (all, askedAll) = answered(twoLevels + "HAVING COUNT(*) > 3 ORDER BY k, g LIMIT 2")(
      new TermsClient(wide, _.count > 3, maxBuckets = every)
    )
    keys(all, "g") shouldBe Seq("g001", "g002")
    askedAll should have size 2
    askedAll.last.head shouldBe every
    askedAll.last.last should be > 400
    askedAll.last.last should be <= every / 100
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
    asked shouldBe Seq.fill(6)(Seq(1))
    val (told, once) = answered(s"$leg UNION ALL $leg")(new TermsClient(minDesc.tail))
    keys(told, "k") shouldBe Seq("b", "b")
    once shouldBe Seq(Seq(1), Seq(1))
    // a leg whose groups with no value come first is asked so in the `_msearch` itself
    val first = min("ORDER BY m NULLS FIRST LIMIT 1")
    val (placed, asOne) =
      answered(s"$first UNION ALL $leg", placed = true)(new TermsClient(minDesc.tail :+ minDesc(0)))
    keys(placed, "k").head shouldBe "c"
    asOne.take(2) shouldBe Seq(Seq(1), Seq(1))
    orders.head shouldBe valued("m", "asc", """{"m":"asc"}""")
  }

  it should "be asked again leg by leg where Elasticsearch refuses the script of one" in {
    val first = min("ORDER BY m NULLS FIRST LIMIT 1")
    val refusing = new TermsClient(
      minDesc,
      failing = (_, order) =>
        if (order.contains("__has_value"))
          Some(ElasticError(message = "cannot execute [inline] scripts", statusCode = Some(400)))
        else None
    ) {
      override private[client] def executeMultiSearch(
        elasticQueries: ElasticQueries
      ): ElasticResult[Option[JsonNode]] =
        ElasticResult.failure(ElasticError(message = "all shards failed", statusCode = Some(400)))
    }
    refusing
      .search(statement(s"$first UNION ALL $first"))(NativeContext)
      .map(_.results.map(_("k"))) shouldBe ElasticSuccess(Seq("c", "c"))
    refusing.asked shouldBe Seq(Seq(1), Seq(every), Seq(1), Seq(every))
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
    // the groups with no value may have come first: once they are last, those left out all fail
    // the bound, and nothing is hidden
    def exact(sql: String, limit: Int, expected: Seq[String])(having: Group => Boolean): Unit = {
      val (rows, asked, warnings) = warned(sql)(new TermsClient(many, having))
      withClue(s"[$sql] ") {
        keys(rows, "k") shouldBe expected
        asked shouldBe Seq(Seq(limit), Seq(limit))
        warnings shouldBe empty
      }
    }
    val four = Seq("k1", "k2", "k3", "k4")
    exact(avg + "HAVING AVG(n) > 95 ORDER BY AVG(n) DESC LIMIT 50000", 50000, four)(above(95))
    exact(avg + "HAVING AVG(n) > 95 ORDER BY m DESC LIMIT 70000", 70000, four)(above(95))
    exact(avg + "HAVING AVG(n) > 200 ORDER BY m DESC LIMIT 10", 10, Nil)(above(200))
    // none is kept: no row is the answer
    check(
      min("HAVING COUNT(*) > 1 ORDER BY k LIMIT 2"),
      many,
      Seq(Seq(2), Seq(1000), Seq(every)),
      Nil
    )(_.count > 1)
    // the page asks every group already: there is nothing more to ask
    check(
      min("HAVING COUNT(*) > 1 ORDER BY k LIMIT 70000"),
      many,
      Seq(Seq(70000)),
      Nil
    )(_.count > 1)
    def few(n: Int, count: Long, m: Any, others: Long): Seq[Group] =
      (1 to n).map(i => group(s"big$i", count, m)) ++
      (1 to every + 5).map(i => group(s"k$i", others, 1))
    // the only two groups kept have no value for the second key: those left out hold fewer
    // documents
    val (big, twice, none) =
      warned(min("HAVING COUNT(*) >= 100 ORDER BY c DESC, MIN(n) DESC LIMIT 2"))(
        new TermsClient(few(2, 150, null, others = 90), _.count >= 100)
      )
    keys(big, "k") shouldBe Seq("big1", "big2")
    twice shouldBe Seq(Seq(2), Seq(2))
    none shouldBe empty
    // a condition the ORDER BY says nothing of, beside one it does; an equality
    check(
      "SELECT k, COUNT(*) AS c, SUM(n) AS m FROM t WHERE k IS NOT NULL GROUP BY k " +
      "HAVING COUNT(*) >= 100 AND SUM(n) > 0 ORDER BY COUNT(*) DESC LIMIT 10",
      few(3, 150, 5, others = 1),
      Seq(Seq(10), Seq(1000), Seq(every)),
      Seq("big1", "big2", "big3")
    )(g => g.count >= 100 && above(0)(g))
    check(
      min("HAVING COUNT(*) = 100 ORDER BY COUNT(*) DESC LIMIT 10"),
      few(3, 100, 1, others = 1),
      Seq(Seq(10), Seq(1000), Seq(every)),
      Seq("big1", "big2", "big3")
    )(_.count == 100)
  }

  it should "be answered by its last page when Elasticsearch refuses the next request" in {
    val groups =
      Seq(9, 9, 1, 1).zipWithIndex.map { case (c, i) => in("x", s"k$i", c, 99 - i) } ++
      Seq(1, 1, 1, 9).zipWithIndex.map { case (c, i) => in("y", s"k$i", c, 50 - i) } ++
      Seq(9, 1, 1, 9).zipWithIndex.map { case (c, i) => in("z", s"k$i", c, 97 - i) }
    // 3 parents of 4 groups each: every one of them
    val (rows, asked, warnings) =
      warned(twoLevels + "HAVING COUNT(*) > 5 ORDER BY m DESC LIMIT 4")(
        new TermsClient(groups, _.count > 5, maxBuckets = 15)
      )
    keys(rows, "m") shouldBe Seq(99.0, 98.0, 97.0, 94.0)
    asked shouldBe Seq(Seq(every, 4))
    warnings shouldBe empty
    // of 3 each, then of all
    val (first, twice, bounded) =
      warned(twoLevels + "HAVING COUNT(*) > 5 ORDER BY m DESC LIMIT 3")(
        new TermsClient(groups, _.count > 5, maxBuckets = 12)
      )
    keys(first, "m") shouldBe Seq(99.0, 98.0, 97.0)
    twice should have size 2
    bounded shouldBe leftOut("12 groups over its levels")
  }

  it should "be answered by its last page when the next request fails for another reason" in {
    val many = (1 to 30).map(i => group(f"k$i%02d", i, i))
    val sql = "SELECT k, COUNT(*) AS c FROM t GROUP BY k HAVING COUNT(*) > 9 ORDER BY k LIMIT 10"
    val breaker = ElasticError(message = "circuit breaker", statusCode = Some(429))
    def failing = new TermsClient(
      many,
      _.count > 9,
      failing = (sizes, _) => if (sizes.last > 10) Some(breaker) else None
    )
    val (rows, asked, warnings) = warned(sql)(failing)
    keys(rows, "k") shouldBe Seq("k10")
    asked shouldBe Seq(Seq(10), Seq(1000))
    warnings shouldBe Seq.fill(2)(
      "⚠️ Every group of the GROUP BY on 't' could not be read (circuit breaker), and its HAVING " +
      "may have removed some of the first ones: a group it keeps may be missing from the answer. " +
      "Narrow it with a WHERE, or page by key ranges."
    )
  }

  it should "be answered so in each leg of a UNION ALL" in {
    val leg = min("HAVING COUNT(*) > 1 ORDER BY k LIMIT 10")
    val many = (1 to every + 5).map(i => group(f"k$i%06d", if (i <= 2) 2 else 1, i))
    val (rows, asked, warnings) =
      warned(s"$leg UNION ALL $leg")(new TermsClient(many, _.count > 1))
    keys(rows, "k") shouldBe Seq("k000001", "k000002", "k000001", "k000002")
    val each = Seq(Seq(10), Seq(1000), Seq(every))
    asked shouldBe Seq(Seq(10), Seq(10)) ++ each ++ each
    warnings shouldBe leftOut("65,536 groups") ++ leftOut("65,536 groups")
  }

  "A page no answer tells" should "be refused by name" in {
    def refusal(sql: String)(client: => TermsClient): (String, Option[Int], Int) =
      answered(sql)(client) match {
        case (ElasticFailure(error), asked) => (error.message, error.statusCode, asked.size)
        case (other, _)                     => fail(s"[$sql] answered $other")
      }
    // no key places a deviation, NULL over one value too
    val noValue = (1 to every + 3).map(i => group(s"k$i", 1, if (i <= every) null else i))
    refusal(
      "SELECT k, STDDEV_SAMP(n) AS m FROM t WHERE k IS NOT NULL GROUP BY k ORDER BY m DESC " +
      "LIMIT 2 OFFSET 1"
    )(new TermsClient(noValue)) match {
      case (message, status, requests) =>
        message should startWith(
          "The first 3 groups of this GROUP BY cannot be told: it holds more than 65,536 groups, " +
          "and some of the first ones have no STDDEV_SAMP(n)"
        )
        status shouldBe Some(400)
        requests shouldBe 3
    }
    // every group asked from the start, which no page replaces: an aggregate of the elements of an
    // UNNEST orders no level of the document
    val unnested =
      "SELECT t.k AS k, MIN(i.n) AS m FROM t JOIN UNNEST(t.items) AS i GROUP BY t.k " +
      "ORDER BY m DESC LIMIT 2"
    refusal(unnested)(new TermsClient(noValue)) match {
      case (message, status, requests) =>
        message should startWith(
          "The first 2 groups of this GROUP BY cannot be told: it holds more than 65,536 groups, " +
          "and Elasticsearch cannot order them by MIN("
        )
        status shouldBe Some(400)
        requests shouldBe 1
    }
    // more buckets than the cluster answers, over the groups of all the levels, for a request that
    // places the groups with no value from the start
    val levels =
      Seq(in("x", "a", 1, null), in("x", "b", 1, 9), in("x", "c", 1, 2), in("y", "a", 1, 5))
    answered(twoLevels + "ORDER BY m NULLS FIRST LIMIT 1", placed = true)(
      new TermsClient(levels, maxBuckets = 3)
    ) match {
      case (ElasticFailure(error), asked) =>
        error.message shouldBe
        "The first 1 groups of this GROUP BY cannot be told: it holds more than 3 groups over its " +
        "levels, and some of the first ones have no MIN(n). Narrow it with a WHERE, or page by key " +
        "ranges."
        error.statusCode shouldBe Some(400)
        asked shouldBe Seq(Seq(every, 1))
      case (other, _) => fail(s"answered $other")
    }
  }

  "NULLS FIRST" should "cost ONE request, the groups with no value first in it" in {
    val (rows, asked) =
      answered(min("ORDER BY m ASC NULLS FIRST LIMIT 2"), placed = true)(new TermsClient(minDesc))
    keys(rows, "k") shouldBe Seq("c", "d")
    asked shouldBe Seq(Seq(2))
    orders shouldBe Seq(valued("m", "asc", """{"m":"asc"}"""))
    // Elasticsearch orders them first itself: the request is the statement's
    val (first, once) =
      answered(min("ORDER BY m DESC NULLS FIRST LIMIT 2"))(new TermsClient(minDesc))
    keys(first, "k") shouldBe Seq("c", "b")
    once shouldBe Seq(Seq(2))
    val (last, _) = answered(min("ORDER BY m DESC NULLS LAST LIMIT 1"))(new TermsClient(minDesc))
    keys(last, "k") shouldBe Seq("b")
    // after another key
    val tied = Seq(group("a", 2, 1), group("b", 2, null), group("c", 1, null), group("d", 1, 9))
    val (later, one) = answered(min("ORDER BY c, m DESC NULLS FIRST, k LIMIT 3"))(
      new TermsClient(tied)
    )
    keys(later, "k") shouldBe Seq("c", "d", "b")
    one shouldBe Seq(Seq(3))
  }

  it should "cost ONE request whatever the number of groups, over several levels too" in {
    val none = (1 to every + 3).map(i => group(s"none$i", 1, null)) :+ group("a", 1, 7)
    val (rows, asked) =
      answered(min("HAVING COUNT(*) > 0 ORDER BY m ASC NULLS FIRST LIMIT 2"), placed = true)(
        new TermsClient(none)
      )
    keys(rows, "k") shouldBe Seq("none1", "none2")
    asked shouldBe Seq(Seq(2))
    val levels =
      Seq(in("x", "a", 1, 3), in("x", "b", 1, 2), in("y", "a", 1, 5), in("y", "b", 1, null))
    val (two, once) =
      answered(twoLevels + "ORDER BY m NULLS FIRST LIMIT 2", placed = true)(new TermsClient(levels))
    keys(two, "m") shouldBe Seq(null, 2.0)
    once shouldBe Seq(Seq(every, 2))
    // the first level is asked whole: one it leaves out may hold the first group
    val wide = (1 to every + 1).map(i => in(s"g$i", "a", 1, i))
    answered(twoLevels + "ORDER BY m NULLS FIRST LIMIT 2", placed = true)(
      new TermsClient(wide)
    ) match {
      case (ElasticFailure(error), requests) =>
        error.message should startWith("The first 2 groups of this GROUP BY cannot be told")
        requests should have size 1
      case (other, _) => fail(s"answered $other")
    }
  }

  it should "ask every group from the start where no key can place them" in {
    val sql =
      "SELECT k, STDDEV_SAMP(n) AS m FROM t WHERE k IS NOT NULL GROUP BY k ORDER BY m NULLS FIRST " +
      "LIMIT 1"
    val (rows, asked) = answered(sql)(new TermsClient(minDesc))
    keys(rows, "k") shouldBe Seq("c")
    asked shouldBe Seq(Seq(every))
  }

  it should "ask every group of several shards: a group may have its values on another one" in {
    def asked(rest: String, placed: Boolean): (Seq[Any], Seq[Seq[Int]]) = {
      val (rows, requests) = answered(min(rest), placed)(new TermsClient(minDesc, shards = 5))
      (keys(rows, "k"), requests)
    }
    asked("ORDER BY m ASC NULLS FIRST LIMIT 2", placed = true) shouldBe
    ((Seq("c", "d"), Seq(Seq(2), Seq(every))))
    // where Elasticsearch puts them first by itself
    asked("ORDER BY m DESC NULLS FIRST LIMIT 2", placed = false) shouldBe
    ((Seq("c", "b"), Seq(Seq(2), Seq(every))))
    // an aggregate that always has a value, then no NULLS FIRST
    asked("ORDER BY c DESC NULLS FIRST, k LIMIT 2", placed = false)._2 shouldBe Seq(Seq(2))
    asked("ORDER BY c DESC, k LIMIT 2", placed = false)._2 shouldBe Seq(Seq(2))
  }

  it should "ask of several shards the levels the aggregate orders, no other" in {
    val rest = "ORDER BY g, m DESC NULLS FIRST LIMIT 2"
    def asked(sql: String, groups: Seq[Group]): (Seq[Any], Seq[Seq[Int]]) = {
      val (rows, requests) = answered(sql)(new TermsClient(groups, shards = 5))
      (keys(rows, "k"), requests)
    }
    // the first level alone is cut, and its key orders it
    val thin =
      Seq(in("x", "a", 1, 3), in("x", "b", 1, null), in("y", "a", 1, 5), in("z", "a", 1, 1))
    asked(twoLevels + rest, thin) shouldBe ((Seq("b", "a"), Seq(Seq(2, 2))))
    // the second one is cut: it is asked whole, inside the first groups of the first
    val wide = in("x", "c", 1, 7) +: thin
    asked(twoLevels + rest, wide) shouldBe ((Seq("b", "c"), Seq(Seq(2, 2), Seq(2, every))))
    // the aggregate comes after every key: it orders nothing
    asked(min("ORDER BY k, m DESC NULLS FIRST LIMIT 2"), minDesc)._2 shouldBe Seq(Seq(2))
  }

  "A ranking of the groups" should "count every group, then take the ORDER BY and the LIMIT" in {
    val groups = Seq(group("a", 3, 3), group("b", 2, 12), group("d", 1, null), group("c", 1, 7))
    def ranked(function: String, over: String, rest: String): (Seq[(Any, Any)], Seq[Seq[Int]]) = {
      val sql =
        s"SELECT k, $function() OVER ($over) AS r, COUNT(*) AS c, MIN(n) AS m FROM t " +
        s"GROUP BY k $rest"
      val (rows, asked) =
        answered(sql, placed = true)(new TermsClient(groups, nullGroup = Some((2L, 48))))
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

  /** The ranks of `rest`, a statement that ranks its groups by `function` over `over`. */
  private def ranks(function: String, over: String, rest: String)(
    client: => TermsClient
  ): (Seq[(Any, Any)], Seq[Seq[Int]]) = {
    val sql =
      s"SELECT k, $function() OVER ($over) AS r, COUNT(*) AS c, MIN(n) AS m FROM t " +
      s"WHERE k IS NOT NULL GROUP BY k $rest"
    answered(sql, placed = true)(client) match {
      case (ElasticSuccess(rows), asked)  => (rows.map(row => (row("k"), row("r"))), asked)
      case (ElasticFailure(error), asked) => fail(s"[$sql] $asked ${error.message}")
    }
  }

  it should "cost ONE request where the first groups of the ORDER BY carry their ranks" in {
    // ties at the cut, on both sides of it
    val groups = Seq(
      group("a", 9, 5),
      group("b", 7, null),
      group("c", 7, 6),
      group("d", 7, 1),
      group("e", 2, 8)
    )
    def client = new TermsClient(groups)
    val by = "ORDER BY COUNT(*) DESC"
    val rank = Seq(("a", 1L), ("b", 2L), ("c", 2L))
    ranks("RANK", by, "ORDER BY r, k LIMIT 3")(client) shouldBe ((rank, Seq(Seq(3))))
    orders shouldBe Seq("""[{"c":"desc"}]""")
    // the statement's next keys order the groups of one rank
    ranks("RANK", by, "ORDER BY r, k DESC LIMIT 3")(client) shouldBe (
      (
        Seq(("a", 1L), ("d", 2L), ("c", 2L)),
        Seq(Seq(3))
      )
    )
    orders shouldBe Seq("""[{"c":"desc"},{"_key":"desc"}]""")
    ranks("DENSE_RANK", by, "ORDER BY r, m DESC LIMIT 2 OFFSET 1")(client) shouldBe (
      (
        Seq(("c", 2L), ("d", 2L)),
        Seq(Seq(3))
      )
    )
    orders shouldBe Seq("""[{"c":"desc"},{"m__has_value":"desc"},{"m":"desc"}]""")
    // the ranking's own keys, before others or after none
    ranks("RANK", by, "ORDER BY c DESC, k LIMIT 3")(client) shouldBe ((rank, Seq(Seq(3))))
    ranks("RANK", by + ", k DESC", "ORDER BY c DESC LIMIT 2")(client) shouldBe (
      (
        Seq(("a", 1L), ("d", 2L)),
        Seq(Seq(2))
      )
    )
    // no order asked: any groups, with their ranks
    ranks("RANK", by, "LIMIT 2")(client) shouldBe ((rank.take(2), Seq(Seq(2))))
    // the groups with no value where the OVER wants them
    ranks("RANK", "ORDER BY m DESC", "ORDER BY r LIMIT 2")(client) shouldBe (
      (
        Seq(("e", 1L), ("c", 2L)),
        Seq(Seq(2))
      )
    )
    ranks("RANK", "ORDER BY m DESC NULLS FIRST", "ORDER BY r LIMIT 2")(client) shouldBe (
      (
        Seq(("b", 1L), ("e", 2L)),
        Seq(Seq(2))
      )
    )
    // no two groups have one row number, whatever is ordered after it
    ranks("ROW_NUMBER", by, "ORDER BY r, k DESC LIMIT 3")(client) shouldBe (
      (
        Seq(("a", 1L), ("b", 2L), ("c", 3L)),
        Seq(Seq(3))
      )
    )
    // more groups than Elasticsearch answers
    val many = (1 to every + 5).map(i => group(s"k$i", if (i <= 3) 10 - i else 1, i))
    ranks("RANK", by, "ORDER BY r LIMIT 2")(new TermsClient(many)) shouldBe (
      (
        Seq(("k1", 1L), ("k2", 2L)),
        Seq(Seq(2))
      )
    )
  }

  it should "cost ONE request for several rankings only where one order gives them all" in {
    val groups = Seq(group("a", 9, 5), group("b", 7, 4), group("c", 7, 6), group("d", 1, 9))
    def both(over: String): (ElasticResult[Seq[ListMap[String, Any]]], Seq[Seq[Int]]) =
      answered(
        "SELECT k, RANK() OVER (ORDER BY COUNT(*) DESC) AS r, " +
        s"ROW_NUMBER() OVER (ORDER BY $over) AS rn FROM t WHERE k IS NOT NULL GROUP BY k " +
        "ORDER BY r, k LIMIT 3",
        placed = true
      )(new TermsClient(groups))
    val (rows, asked) = both("COUNT(*) DESC, k")
    keys(rows, "r") shouldBe Seq(1L, 2L, 2L)
    keys(rows, "rn") shouldBe Seq(1L, 2L, 3L)
    asked shouldBe Seq(Seq(3))
    val (other, all) = both("MIN(n) DESC")
    keys(other, "k") shouldBe Seq("a", "b", "c")
    keys(other, "rn") shouldBe Seq(3L, 4L, 2L)
    all shouldBe Seq(Seq(every))
  }

  it should "count the groups its HAVING keeps, asking more of them where it left some out" in {
    val groups = (1 to 3000).map(i => group(f"k$i%04d", if (i % 100 == 0) 2 else 1, i))
    ranks("RANK", "ORDER BY k", "HAVING COUNT(*) > 1 ORDER BY r LIMIT 3")(
      new TermsClient(groups, _.count > 1)
    ) shouldBe (
      (
        Seq(("k0100", 1L), ("k0200", 2L), ("k0300", 3L)),
        Seq(Seq(3), Seq(1000))
      )
    )
  }

  it should "count every group where the first ones do not carry their ranks" in {
    val groups = Seq(group("a", 9, 5), group("b", 7, 4), group("c", 7, 6), group("d", 1, 9))
    def client = new TermsClient(groups)
    val by = "ORDER BY COUNT(*) DESC"
    Seq(
      ("PARTITION BY c ORDER BY k", "ORDER BY k LIMIT 1"),
      (by, "ORDER BY k LIMIT 1"),
      (by, "ORDER BY r DESC, k LIMIT 1"),
      (by, "ORDER BY c, r LIMIT 1"),
      (by, "ORDER BY LENGTH(k) LIMIT 1"),
      (by, "ORDER BY r")
    ).foreach { case (over, rest) =>
      withClue(s"[$over] [$rest] ")(ranks("RANK", over, rest)(client)._2 shouldBe Seq(Seq(every)))
    }
  }

  it should "be refused by name when more groups exist than Elasticsearch answers" in {
    val groups = (1 to every + 1).map(i => group(s"k$i", 1, 1))
    val sql =
      "SELECT k, RANK() OVER (PARTITION BY m ORDER BY COUNT(*) DESC) AS r, COUNT(*) AS c, " +
      "MIN(n) AS m FROM t WHERE k IS NOT NULL GROUP BY k LIMIT 2"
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
