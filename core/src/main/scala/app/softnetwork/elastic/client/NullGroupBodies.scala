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

import app.softnetwork.elastic.sql.query.NullGroup
import app.softnetwork.elastic.sql.serialization.JacksonConfig
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.{ArrayNode, ObjectNode}

/** TF-2c (R-2c-1) -- the search bodies that carry the NULL groups of a GROUP BY (both bridges'
  * `withNullGroups`: a `filters` aggregation beside a level, a root guard), and the same bodies
  * without them.
  *
  * Each NULL group adds buckets Elasticsearch counts against `search.max_buckets`, empty or not: a
  * GROUP BY that 0.25.0 answered within that bound by fewer buckets than its NULL groups add
  * (65,536 groups of one level at the default) is refused with `too_many_buckets`. Such a refusal
  * sends the same request again ONCE, without the NULL groups, and answers it as 0.25.0 did -- no
  * NULL group -- with one WARN naming the setting. Only that failure pays the extra request.
  */
private[client] object NullGroupBodies {

  /** Does `body` (a search body) carry NULL groups? Their names lead with a NUL, which a JSON body
    * writes as its six-character unicode escape.
    */
  def carries(body: String): Boolean = body != null && body.contains("\\u0000null")

  /** `body` without its NULL groups, at any depth: the request 0.25.0 sent. */
  def without(body: String): String = {
    val root = JacksonConfig.objectMapper.readTree(body)
    strip(root)
    JacksonConfig.objectMapper.writeValueAsString(root)
  }

  private def strip(node: JsonNode): Unit = node match {
    case obj: ObjectNode =>
      val names = obj.fieldNames()
      val fields = scala.collection.mutable.ListBuffer.empty[String]
      while (names.hasNext) fields += names.next()
      fields.foreach { name =>
        val value = obj.get(name)
        value match {
          case aggs: ObjectNode if name == "aggs" || name == "aggregations" =>
            val levels = aggs.fieldNames()
            val dropped = scala.collection.mutable.ListBuffer.empty[String]
            while (levels.hasNext) {
              val level = levels.next()
              if (NullGroup.isNullGroupName(level)) dropped += level
            }
            dropped.foreach(level => aggs.remove(level))
          case _ =>
        }
        strip(value)
      }
    case array: ArrayNode =>
      val elements = array.elements()
      while (elements.hasNext) strip(elements.next())
    case _ =>
  }

  /** The WARN a GROUP BY answered without its NULL groups logs, once per statement. */
  def warning(indices: String): String =
    s"⚠️ The NULL group of this GROUP BY on '$indices' is omitted: with it, the aggregation exceeds " +
    "the cluster's `search.max_buckets`, so it was answered without it. Raise `search.max_buckets` " +
    "to keep it."
}
