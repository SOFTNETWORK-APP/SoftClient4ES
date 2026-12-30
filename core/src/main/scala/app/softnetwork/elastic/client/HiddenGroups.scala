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
import app.softnetwork.elastic.sql.query.{Bucket, GroupedRowOrder, NullGroup}
import app.softnetwork.elastic.sql.serialization.JacksonConfig
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode

import scala.collection.immutable.ListMap
import scala.jdk.CollectionConverters._
import scala.util.control.NoStackTrace

/** The response of a GROUP BY does not tell the statement's first groups: Elasticsearch left groups
  * out of a level, and one of them may belong on the page (`GroupedRowOrder.Page`). Raised by the
  * reading of the response ([[ElasticConversion.groupedRows]]), and answered by the search that
  * issued it, which asks every group once: no caller of a search sees it.
  *
  * @param page
  *   the rows of that page all the same, for a statement with a HAVING
  *   (`GroupedRowOrder.Page.filtered`): its answer when no response tells more. `None`: it is then
  *   refused
  */
private[client] final case class HiddenGroups(
  why: GroupedRowOrder.Hidden,
  page: Option[Seq[ListMap[String, Any]]] = None
) extends RuntimeException("The first groups of this GROUP BY are not told by its page")
    with NoStackTrace

private[client] object HiddenGroups {

  /** The page read for `error`, which does not tell the first groups, or `None`: another error. */
  def in(error: ElasticError): Option[HiddenGroups] =
    error.cause.collect { case hidden: HiddenGroups => hidden }

  /** `body`, the search body of a GROUP BY, with each of its `terms` levels asking every group, or
    * `None` when they all do already.
    *
    * Every group is `Bucket.DefaultSize`, the default `search.max_buckets`, less the buckets of the
    * NULL groups the body carries: with them, one level that holds more groups than that is
    * answered to its size, its NULL group beside it, never refused for one bucket too many.
    *
    * The body is rewritten, not the statement rendered again: a statement renders its scripts once
    * (a second render drops the `try` of a `SAFE_CAST`), and the size is all that differs.
    */
  def askingEveryGroup(body: String): Option[String] = {
    val root = JacksonConfig.objectMapper.readTree(body)
    if (raised(root, Bucket.DefaultSize - nullBuckets(root)))
      Some(JacksonConfig.objectMapper.writeValueAsString(root))
    else None
  }

  /** The aggregations of `node`, a search body or an aggregation, by name. */
  private def aggregationsOf(node: JsonNode): Iterator[java.util.Map.Entry[String, JsonNode]] =
    Iterator(node.get("aggs"), node.get("aggregations")).flatMap {
      case aggs: ObjectNode => aggs.properties().asScala.iterator
      case _                => Iterator.empty
    }

  /** The NULL groups `node` carries, a root guard's own bucket included: one bucket each. */
  private def nullBuckets(node: JsonNode): Int =
    aggregationsOf(node).map { agg =>
      (if (NullGroup.isNullGroupName(agg.getKey)) 1 else 0) + nullBuckets(agg.getValue)
    }.sum

  /** The levels of `node` raised to `size` groups; was one? */
  private def raised(node: JsonNode, size: Int): Boolean =
    aggregationsOf(node).foldLeft(false) { (changed, agg) =>
      val level = agg.getValue.get("terms") match {
        case terms: ObjectNode if terms.path("size").asInt(0) < size =>
          terms.put("size", size)
          true
        case _ => false
      }
      raised(agg.getValue, size) || level || changed
    }
}
