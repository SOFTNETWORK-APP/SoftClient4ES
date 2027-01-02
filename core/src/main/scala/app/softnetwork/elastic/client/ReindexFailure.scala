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
import com.fasterxml.jackson.databind.JsonNode

import scala.jdk.CollectionConverters._

/** Story TF-4 (D6) -- the ONE message of a reindex, or of an update by query, Elasticsearch refused
  * document by document (#292). Each client reads the failures its response carries (the Java
  * clients' `response.failures()`; the REST clients' and Jest's `failures` array, of a 2xx or of a
  * 4xx body) into [[ReindexFailure.Item]] s; the message names Elasticsearch's reasons, never a
  * host nor a raw response body, and the error carries the first failure's status.
  */
private[client] object ReindexFailure {

  /** One refused document: its cause's `type` and `reason`, its `caused_by`, its status. */
  final case class Item(
    causeType: String,
    reason: String,
    causedBy: Option[(String, String)],
    status: Option[Int]
  )

  /** The most groups the message names one by one. */
  val MaxGroups: Int = 3

  /** `Reindex from '<source>' to '<target>' failed: <n> document(s) refused: <type>: <reason>
    * (caused by <type>: <reason>)[; …][; and <k> more]`: the failures grouped by their cause's type
    * and its `caused_by` type, in the order they came, at most [[MaxGroups]] (the first reason of
    * each), then how many groups are left. The status is the first failure's.
    */
  def error(source: String, target: String, failures: Seq[Item]): ElasticError =
    refused(s"Reindex from '$source' to '$target'", "reindex", target, failures)

  /** [[error]] of an update by query: `Update of '<index>' failed: <n> document(s) refused: …`, and
    * what to do of a row another write changed meanwhile.
    */
  def updateError(index: String, failures: Seq[Item]): ElasticError = {
    val error = refused(s"Update of '$index'", "updateByQuery", index, failures)
    if (failures.exists(_.causeType == "version_conflict_engine_exception"))
      error.copy(message =
        s"${error.message}. Another write changed a row meanwhile. The rows already written keep " +
        "their new values: run the UPDATE again only if that gives them the same ones (SET a = 1, " +
        "not SET n = n + 1)"
      )
    else error
  }

  private def refused(
    what: String,
    operation: String,
    index: String,
    failures: Seq[Item]
  ): ElasticError = {
    val groups = failures
      .foldLeft(Vector.empty[((String, Option[String]), Item)]) { (acc, item) =>
        val key = (item.causeType, item.causedBy.map(_._1))
        if (acc.exists(_._1 == key)) acc else acc :+ (key -> item)
      }
      .map(_._2)
    val named = groups.take(MaxGroups).map { item =>
      val causedBy = item.causedBy.map { case (t, r) => s" (caused by $t: $r)" }.getOrElse("")
      s"${item.causeType}: ${item.reason}$causedBy"
    }
    val more = groups.size - named.size
    val rest = if (more > 0) s"; and $more more" else ""
    ElasticError(
      message = s"$what failed: ${failures.size} document(s) refused: ${named.mkString("; ")}$rest",
      statusCode = failures.headOption.flatMap(_.status),
      index = Some(index),
      operation = Some(operation)
    )
  }

  /** The failures of a reindex response body (`{"failures": [...]}`), as Elasticsearch writes them:
    * a refused document `{"cause": {"type", "reason", "caused_by"}, "status"}`, a search failure
    * `{"reason": {"type", "reason", "caused_by"}, "status"}`. Nothing when the body holds none, or
    * is not JSON.
    */
  def itemsOf(body: String): Seq[Item] =
    scala.util.Try(mapper.readTree(body)).toOption.map(itemsOf).getOrElse(Nil)

  /** [[itemsOf]] of a parsed body. */
  def itemsOf(body: JsonNode): Seq[Item] =
    Option(body)
      .flatMap(b => Option(b.get("failures")))
      .filter(_.isArray)
      .map(_.elements().asScala.toList.flatMap(itemOf))
      .getOrElse(Nil)

  private def text(node: JsonNode, key: String): Option[String] =
    Option(node.get(key)).filter(n => n.isValueNode && !n.isNull).map(_.asText())

  private def itemOf(failure: JsonNode): Option[Item] = {
    val cause = Option(failure.get("cause"))
      .filter(_.isObject)
      .orElse(Option(failure.get("reason")).filter(_.isObject))
    cause.map { c =>
      Item(
        causeType = text(c, "type").getOrElse("unknown"),
        reason = text(c, "reason").getOrElse(""),
        causedBy = Option(c.get("caused_by"))
          .filter(_.isObject)
          .map(cb => (text(cb, "type").getOrElse("unknown"), text(cb, "reason").getOrElse(""))),
        status = Option(failure.get("status")).filter(_.isInt).map(_.asInt())
      )
    }
  }
}
