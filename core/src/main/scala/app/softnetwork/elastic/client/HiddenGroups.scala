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
import app.softnetwork.elastic.sql.query.{
  Asc,
  Bucket,
  GroupedRowOrder,
  NullGroup,
  SQLAggregation,
  SingleSearch,
  SortOrder
}
import app.softnetwork.elastic.sql.serialization.JacksonConfig
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode

import scala.collection.immutable.ListMap
import scala.jdk.CollectionConverters._
import scala.util.control.NoStackTrace

/** The response of a GROUP BY does not tell the statement's first groups: Elasticsearch left groups
  * out of a level, and one of them may belong on the page (`GroupedRowOrder.Page`). Raised by the
  * reading of the response ([[ElasticConversion.groupedRows]]), and answered by the search that
  * issued it, which asks again ([[GroupsRequest.next]]): no caller of a search sees it.
  *
  * @param page
  *   the rows of that page all the same, for a statement with a HAVING
  *   (`GroupedRowOrder.Page.filtered`): its answer when no response tells more. `None`: it is then
  *   refused
  * @param short
  *   the levels that may hide a group of the page; none: every group was needed, and one is left
  *   out
  * @param groups
  *   the groups each level answered, all its parents together
  * @param whole
  *   the place of the outermost level whose every group tells them, with those of the levels below,
  *   and nothing less (`GroupedRowOrder.Page.oneShard`)
  */
private[client] final case class HiddenGroups(
  why: GroupedRowOrder.Hidden,
  page: Option[Seq[ListMap[String, Any]]] = None,
  short: Seq[HiddenGroups.Short] = Nil,
  groups: Seq[Long] = Nil,
  whole: Option[Int] = None
) extends RuntimeException("The first groups of this GROUP BY are not told by its page")
    with NoStackTrace

private[client] object HiddenGroups {

  /** The parents in which one level may hide a group of the page, all together.
    *
    * @param level
    *   its place in the GROUP BY, 0 the outermost
    * @param parents
    *   how many they are
    * @param rows
    *   the rows of the groups it answers there: those the HAVING left
    * @param heads
    *   those of them that are first because they have no value for a sort key
    */
  final case class Short(level: Int, parents: Int, rows: Long, heads: Long)

  /** The page read for `error`, which does not tell the first groups, or `None`: another error. */
  def in(error: ElasticError): Option[HiddenGroups] =
    error.cause.collect { case hidden: HiddenGroups => hidden }
}

/** One request of the groups of a GROUP BY, and how its response is read.
  *
  * @param body
  *   the search body
  * @param order
  *   the order of its rows (`GroupedRowOrder.of`, or `GroupedRowOrder.placed`); `None`: as they
  *   come
  * @param placed
  *   its groups with no value are where the statement wants them
  * @param grown
  *   how many times its levels asked more groups than the request before
  * @param every
  *   it asks every group: none tells more
  * @param told
  *   what the response before it told, or why every group was needed from the start; `None`: the
  *   request of a statement whose page may be right
  */
private[client] final case class GroupsRequest(
  body: String,
  order: Option[GroupedRowOrder],
  placed: Boolean = false,
  grown: Int = 0,
  every: Boolean = false,
  told: Option[HiddenGroups] = None
)

/** What is asked of Elasticsearch for the groups of a statement, request after request.
  *
  * A body is rewritten, never the statement rendered again: a statement renders its scripts once (a
  * second render drops the `try` of a `SAFE_CAST`), and an order, a size and one metric are all
  * that differs.
  */
private[client] object GroupsRequest {

  /** The fewest groups a level asks once it hid some of the first ones, and the most before every
    * group is asked at once. MEASURED over 50,000 groups on 8.18.3, one shard then five: 10 groups
    * take 19 and 8 ms, 1,000 take 25 and 12, 16,000 take 83 and 94, all of them 117 and 161.
    */
  private val Fewest = 1000
  private val Most = 16000

  /** The groups asked for each one expected to be enough: those a HAVING keeps are not spread
    * evenly.
    */
  private val Margin = 3

  /** How many times more groups are asked before every group is. */
  private val Growths = 2

  /** The first request of `single`, `body` being the one it is rendered as and `order` the order of
    * its rows: `body`, unchanged, unless it asks every group because its page could not be told
    * (`GroupedRowOrder.asksEveryGroup`) and another order of its levels tells it
    * (`GroupedRowOrder.placed`).
    */
  def first(single: SingleSearch, order: Option[GroupedRowOrder], body: String): GroupsRequest =
    order.flatMap(_.asksEveryGroup) match {
      case None => GroupsRequest(body, order)
      case Some(why) =>
        val told = Some(HiddenGroups(why))
        placing(single, body) match {
          case Some((again, placed)) =>
            GroupsRequest(again, Some(placed), placed = true, told = told)
          case None => GroupsRequest(body, order, every = true, told = told)
        }
    }

  /** What to ask after `asked`, a request of the groups of `single` whose response did not tell the
    * first ones, as `hidden` says; `None`: no request tells more. The ONE decision, for a search,
    * its async twin and a `UNION ALL` leg.
    *
    *   - Groups with no value came first, or may have before the HAVING removed them: the same
    *     sizes, those groups where the statement wants them. Exact, whatever their number.
    *   - The HAVING left a level short: more groups, by the part of them it kept ([[grownSizes]])
    * -- in the same request as the point above when both hold.
    *   - Groups with no value came first, and no key can place them (a sample deviation is NULL
    *     over one value): more groups too.
    *   - Every group, when that many would cost as much, or when [[Growths]] requests for more were
    *     not enough.
    */
  def next(
    single: SingleSearch,
    asked: GroupsRequest,
    hidden: HiddenGroups
  ): Option[GroupsRequest] =
    if (asked.every) None
    else if (hidden.whole.isDefined) {
      val root = JacksonConfig.objectMapper.readTree(asked.body)
      val levels = asked.order.flatMap(_.page).toList.flatMap(_.levels)
      if (raised(root, levels.take(hidden.whole.getOrElse(0)).toSet))
        Some(
          asked.copy(
            body = JacksonConfig.objectMapper.writeValueAsString(root),
            every = true,
            told = Some(hidden)
          )
        )
      else None
    } else if (hidden.short.isEmpty) None
    else {
      val placement =
        if (asked.placed || !asked.order.exists(_.headNulls.nonEmpty)) None
        else placing(single, asked.body)
      val order = placement.map(_._2).orElse(asked.order)
      val body = placement.fold(asked.body)(_._1)
      val root = JacksonConfig.objectMapper.readTree(body)
      val again = GroupsRequest(
        body,
        order,
        placed = asked.placed || placement.isDefined,
        grown = asked.grown,
        told = Some(hidden)
      )
      def written: String = JacksonConfig.objectMapper.writeValueAsString(root)
      // no level holds more than it answers: a request that places its groups is still another one
      def everyGroup: Option[GroupsRequest] =
        if (raised(root)) Some(again.copy(body = written, every = true))
        else placement.map(_ => again.copy(every = true))
      order.flatMap(_.page) match {
        case Some(page) =>
          val sizes = sizesOf(root, page)
          // once they are placed, only a level the HAVING left short needs more groups
          val short =
            if (placement.isEmpty) hidden.short
            else
              hidden.short.filter { level =>
                level.level < page.having &&
                level.rows < sizes(level.level).toLong * level.parents
              }
          if (short.isEmpty) Some(again)
          else if (asked.grown >= Growths) everyGroup
          else {
            // the rows in their place, or those the last growth gained: what is left is like them
            def kept(level: HiddenGroups.Short): Long =
              if (placement.isEmpty) level.rows - level.heads else level.rows
            val before = if (asked.grown == 0) Nil else asked.told.toList.flatMap(_.short)
            grownSizes(
              page.groups,
              short.map { level =>
                level -> (kept(level) - before.filter(_.level == level.level).map(kept).sum)
              },
              hidden.groups,
              sizes,
              Bucket.DefaultSize - nullBuckets(root)
            ) match {
              case Some(more) =>
                levelsOf(root).foreach { case (name, level) =>
                  more.get(page.levels.indexOf(name)).foreach { size =>
                    termsOf(level).foreach(_.put("size", size))
                  }
                }
                Some(again.copy(body = written, grown = asked.grown + 1))
              case None => everyGroup
            }
          }
        case None => everyGroup
      }
    }

  /** Every group, by the request `body` the statement is rendered as, after `asked`, a request that
    * places the groups with no value and that Elasticsearch refused with `error` -- a cluster that
    * runs no inline script, or an order it does not take ("Invalid aggregation order path", a 500
    * on 6 and 7); `None`: `asked` is no such request, or `error` says nothing of it.
    */
  def withoutPlacing(
    asked: GroupsRequest,
    error: ElasticError,
    order: Option[GroupedRowOrder],
    body: String
  ): Option[GroupsRequest] =
    if (
      asked.placed && (error.statusCode.contains(400) ||
      Option(error.message).exists(m => m.contains("script") || m.contains("nvalid aggregat")))
    ) {
      val root = JacksonConfig.objectMapper.readTree(body)
      Some(
        GroupsRequest(
          if (raised(root)) JacksonConfig.objectMapper.writeValueAsString(root) else body,
          order,
          every = true,
          told = asked.told
        )
      )
    } else None

  /** The size each of the `short` levels asks next, by its place in the GROUP BY; `None`: every
    * group.
    *
    * A level that kept k rows of the s groups it asked -- the number beside it -- is expected to
    * hold the `wanted` ones in s x `wanted` / k groups: [[Margin]] times that, [[Fewest]] at least,
    * and every group past [[Most]], or once [[Fewest]] of them kept none. The buckets of several
    * levels multiply: together they stay under `bound`, the most Elasticsearch answers.
    *
    * @param groups
    *   the groups each level answered, all its parents together
    * @param sizes
    *   the groups each level asked
    */
  private def grownSizes(
    wanted: Int,
    short: Seq[(HiddenGroups.Short, Long)],
    groups: Seq[Long],
    sizes: IndexedSeq[Int],
    bound: Int
  ): Option[Map[Int, Int]] = {
    val enough: Map[Int, Double] = short.map { case (level, kept) =>
      val size = sizes(level.level)
      level.level -> (
        if (kept > 0)
          math.max(Fewest.toDouble, Margin.toDouble * size * level.parents * wanted / kept)
        else if (size < Fewest) Fewest.toDouble
        else Double.MaxValue
      )
    }.toMap
    if (enough.values.exists(_ > Most)) None
    else {
      // the buckets of the request when no level grows past `cap`
      def buckets(cap: Int): Double =
        sizes.indices
          .foldLeft((1.0, 0.0)) { case ((parents, all), level) =>
            val inEach = enough.get(level) match {
              case Some(size) => math.max(sizes(level).toDouble, math.min(size, cap.toDouble))
              case None if level == sizes.size - 1 && sizes(level) > 0 => sizes(level).toDouble
              case None                                                =>
                // as many as it answered in each parent
                val above = if (level == 0) 1L else groups(level - 1)
                math.max(1.0, math.ceil(groups(level).toDouble / math.max(1L, above)))
            }
            (parents * inEach, all + parents * inEach)
          }
          ._2
      var cap = enough.values.foldLeft(0.0)(math.max(_, _)).toInt
      if (buckets(cap) > bound) {
        var over = cap
        cap = 1
        while (over - cap > 1) {
          val middle = (cap + over) >>> 1
          if (buckets(middle) > bound) over = middle else cap = middle
        }
      }
      val more = enough.map { case (level, size) =>
        level -> math.max(sizes(level), math.min(size, cap.toDouble).toInt)
      }
      // a request for hardly more groups would tell hardly more
      if (more.forall { case (level, size) => size < 2L * sizes(level) }) None else Some(more)
    }
  }

  /** `body`, a search body of `single`, whose levels ask the first groups of the statement wherever
    * Elasticsearch puts those with no value, and the order its rows are read in
    * (`GroupedRowOrder.placed`); `None` when a key of that order is not in its level, or cannot be
    * told to have a value ([[hasValue]]).
    *
    * 🔴 The rows are read in the order their levels are said to be sent in: a level that cannot be
    * sent so -- a date histogram, which has an order of its own; a level that is cut and that no
    * key orders, whose counts several shards then approximate -- is no level to place.
    */
  private def placing(single: SingleSearch, body: String): Option[(String, GroupedRowOrder)] =
    GroupedRowOrder.placed(single).flatMap { placed =>
      val root = JacksonConfig.objectMapper.readTree(body)
      val levels = placed.levels.map(level => level.name -> level).toMap
      val sent = levelsOf(root)
      val names = sent.map(_._1).toSet
      val done = placed.levels
        .forall(level => if (level.keys.isEmpty) level.size.isEmpty else names(level.name)) &&
        sent.forall { case (name, agg) => levels.get(name).forall(place(agg, _)) }
      if (done) Some(JacksonConfig.objectMapper.writeValueAsString(root) -> placed.order)
      else None
    }

  /** Sends `agg`, a level, as `level` says; can it? */
  private def place(agg: ObjectNode, level: GroupedRowOrder.PlacedLevel): Boolean =
    termsOf(agg).forall { terms =>
      level.size.foreach(terms.put("size", _))
      if (level.keys.isEmpty) true
      else {
        val order = JacksonConfig.objectMapper.createArrayNode()
        def by(path: String, direction: SortOrder): Unit = {
          order.addObject().put(path, if (direction == Asc) "asc" else "desc")
          ()
        }
        // the aggregations known to have a value or none: two percents of one column are one
        val valued = scala.collection.mutable.Set.empty[String]
        val placed = level.keys.forall { key =>
          val name = nodeOf(key.path)
          val known = key.valued match {
            case Some(_) if valued(name) => true
            case Some(direction) =>
              val added = hasValue(agg, name)
              added.foreach(by(_, direction))
              valued += name
              added.isDefined
            case None => key.path == "_key" || metric(agg, name).exists(orders)
          }
          if (known) by(key.path, key.direction)
          known
        }
        if (placed) terms.set[JsonNode]("order", order)
        placed
      }
    }

  /** Does Elasticsearch take `metric` in the `order` of a level? It refuses a pipeline, and an
    * aggregation of several values.
    */
  private def orders(metric: ObjectNode): Boolean =
    objectIn(
      metric,
      "min",
      "max",
      "avg",
      "sum",
      "value_count",
      "cardinality",
      "percentiles"
    ).isDefined

  /** The name of the aggregation an `order` reads by `path`: one percent of a percentile's. */
  private def nodeOf(path: String): String = path.takeWhile(_ != '[')

  /** The aggregation `name` of `agg`, a level. */
  private def metric(agg: ObjectNode, name: String): Option[ObjectNode] =
    aggregationsIn(agg).flatMap(objectIn(_, name))

  /** Adds, beside the aggregation `name` of `agg`, a level, the one that is 1 over a group where it
    * has a value, and nothing over another (`SQLAggregation.hasValueName`): its name. `None` for an
    * aggregation that may have none over values -- a sample deviation is NULL over one of them.
    *
    *   - Over a field, a script or not: the field has a value there. The script runs once for each
    *     value of the field.
    *   - Over a script alone: it answers one -- and for a MIN or a MAX, not an infinite one, which
    *     Elasticsearch renders as none. The script is run in a function, as it may be several
    *     statements and return at any of them.
    */
  private def hasValue(agg: ObjectNode, name: String): Option[String] = {
    val named = SQLAggregation.hasValueName(name)
    for {
      node   <- metric(agg, name)
      values <- objectIn(node, "min", "max", "avg", "percentiles")
      script <- hasValueScript(values, extreme = node.has("min") || node.has("max"))
      level  <- aggregationsIn(agg) if !level.has(named)
    } yield {
      val max = level.putObject(named).putObject("max")
      if (values.has("field")) max.set[JsonNode]("field", values.get("field"))
      max.set[JsonNode]("script", script)
      named
    }
  }

  private def hasValueScript(values: ObjectNode, extreme: Boolean): Option[JsonNode] =
    if (values.has("field"))
      Some(
        JacksonConfig.objectMapper.createObjectNode().put("lang", "painless").put("source", "1")
      )
    else
      values.get("script") match {
        case script: ObjectNode if script.path("source").isTextual =>
          val none =
            if (extreme)
              "r == null || (r instanceof Number && !Double.isFinite(((Number) r).doubleValue()))"
            else "r == null"
          Some(
            script
              .deepCopy()
              .put(
                "source",
                s"def v(Map doc, Map params) { ${script.get("source").asText()} } " +
                s"def r = v(doc, params); if ($none) { return null; } return 1;"
              )
          )
        case _ => None
      }

  /** The first object `node` holds under one of `names`. */
  private def objectIn(node: JsonNode, names: String*): Option[ObjectNode] =
    names.iterator.map(name => node.get(name)).collectFirst { case found: ObjectNode => found }

  /** The aggregations of `node`, a search body or an aggregation, by name. */
  private def aggregationsIn(node: JsonNode): Option[ObjectNode] =
    objectIn(node, "aggs", "aggregations")

  private def termsOf(agg: JsonNode): Option[ObjectNode] = objectIn(agg, "terms")

  /** The `terms` levels of `node`, by name, at any depth: those of its NULL groups too. */
  private def levelsOf(node: JsonNode): List[(String, ObjectNode)] =
    aggregationsIn(node).toList.flatMap(_.properties().asScala.toList).flatMap { entry =>
      val own = entry.getValue match {
        case agg: ObjectNode if termsOf(agg).isDefined => List(entry.getKey -> agg)
        case _                                         => Nil
      }
      own ++ levelsOf(entry.getValue)
    }

  /** The groups each level of `page` asks, outermost first; 0 for one with no size (a date
    * histogram).
    */
  private def sizesOf(root: JsonNode, page: GroupedRowOrder.Page): IndexedSeq[Int] = {
    val sizes = levelsOf(root).map { case (name, level) =>
      name -> level.path("terms").path("size").asInt(0)
    }.toMap
    page.levels.map(sizes.getOrElse(_, 0)).toIndexedSeq
  }

  /** The NULL groups `node` carries, a root guard's own bucket included: one bucket each. */
  private def nullBuckets(node: JsonNode): Int =
    aggregationsIn(node).toList
      .flatMap(_.properties().asScala.toList)
      .map { agg =>
        (if (NullGroup.isNullGroupName(agg.getKey)) 1 else 0) + nullBuckets(agg.getValue)
      }
      .sum

  /** The levels of `root`, a search body, raised to every group; was one?
    *
    * Every group is `Bucket.DefaultSize`, the default `search.max_buckets`, less the buckets of the
    * NULL groups the body carries: with them, one level that holds more groups than that is
    * answered to its size, its NULL group beside it, never refused for one bucket too many.
    *
    * @param but
    *   the levels left as they are
    */
  private def raised(root: JsonNode, but: Set[String] = Set.empty): Boolean = {
    val size = Bucket.DefaultSize - nullBuckets(root)
    val less = levelsOf(root)
      .filterNot { case (name, _) => but(name) }
      .flatMap { case (_, level) => termsOf(level).toList }
      .filter(_.path("size").asInt(0) < size)
    less.foreach(_.put("size", size))
    less.nonEmpty
  }
}
