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

import akka.NotUsed
import akka.actor.ActorSystem
import akka.stream.scaladsl.Source
import app.softnetwork.elastic.client.bulk._
import app.softnetwork.elastic.client.result.{ElasticError, ElasticFailure, ElasticResult}
import com.fasterxml.jackson.databind.JsonNode
import org.slf4j.{Logger, LoggerFactory}

import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters._

/** An Elasticsearch as an upsert reads and writes it, without Docker: `GET <index>` answers
  * `document`; a search answers the rows its `ids` (and `_index`) ask for, up to its `size`; a row
  * written is stored under the `_id` it is sent with, and found once its index is refreshed; an
  * item that only creates its row answers a 409 where its `_id` holds one.
  *
  * @param rows
  *   the rows stored before: index, `_id`, `_source`
  * @param refusal
  *   what every search is refused with
  * @param busy
  *   what the first searches are refused with, one each
  * @param partial
  *   the type of the shard failure of the first searches, one each
  * @param window
  *   `index.max_result_window`
  * @param pipelines
  *   the pipelines, by name
  * @param pipelineRefusals
  *   what the first reads of a pipeline are refused with, one each
  * @param refuses
  *   the documents the mapping refuses
  */
private[elastic] class UpsertDouble(
  document: String = UpsertDouble.document(Seq("k")),
  rows: Seq[(String, String, String)] = Nil,
  refusal: Option[ElasticError] = None,
  busy: List[Int] = Nil,
  partial: List[String] = Nil,
  window: Int = 10000,
  pipelines: Map[String, String] = Map(UpsertDouble.Pipeline -> UpsertDouble.pipeline("k")),
  pipelineRefusals: List[Int] = Nil,
  refuses: String => Boolean = _ => false
) extends NopeClientApi {

  override protected def logger: Logger = UpsertDouble.log

  /** Each search: the index expression and the body. */
  @volatile var searches: Vector[(String, String)] = Vector.empty

  /** Each pipeline read. */
  @volatile var pipelinesRead: Vector[String] = Vector.empty

  /** Each item written: its index, `_id` and document, in order. */
  @volatile var written: Vector[(String, String, String)] = Vector.empty

  def writtenIds: Seq[String] = written.map(_._2)

  /** The action of each item written. */
  @volatile var actions: Vector[BulkAction.BulkAction] = Vector.empty

  /** The `_id` of each item that found its row stored. */
  @volatile var conflicts: Vector[String] = Vector.empty

  /** The rows a search finds. */
  @volatile var held: Seq[(String, String, String)] = rows

  override private[client] def executeRefresh(index: String): ElasticResult[Boolean] = {
    held = written.filter(_._1 == index).foldLeft(held) { case (stored, (in, id, source)) =>
      stored.filterNot(row => row._1 == in && row._2 == id) :+ ((in, id, source))
    }
    ElasticResult.success(true)
  }

  override private[client] def executeGetIndex(index: String): ElasticResult[Option[String]] =
    ElasticResult.success(Some(document))

  override private[client] def executeGetPipeline(
    pipelineName: String
  ): ElasticResult[Option[String]] = synchronized {
    pipelinesRead = pipelinesRead :+ pipelineName
    pipelineRefusals.drop(pipelinesRead.size - 1).headOption match {
      case Some(status) => UpsertDouble.refused(status)
      case None         => ElasticResult.success(pipelines.get(pipelineName))
    }
  }

  override private[client] def executeSingleSearchAsync(
    elasticQuery: ElasticQuery
  )(implicit ec: ExecutionContext): Future[ElasticResult[Option[JsonNode]]] = {
    val n = synchronized {
      searches = searches :+ ((elasticQuery.indices.mkString(","), elasticQuery.query))
      searches.size - 1
    }
    val body = mapper.readTree(elasticQuery.query)
    Future.successful(
      if (refusal.isDefined) ElasticFailure(refusal.get)
      else if (n < busy.size) UpsertDouble.refused(busy(n))
      else if (body.path("size").asInt() > window) UpsertDouble.refused(400)
      else ElasticResult.success(Some(answer(body, partial.drop(n).headOption)))
    )
  }

  private def answer(body: JsonNode, failure: Option[String]): JsonNode = {
    val filters = body.path("query").path("bool").path("filter").elements().asScala.toList
    def texts(clause: String, field: String): Option[Set[String]] =
      filters
        .find(_.has(clause))
        .map(_.path(clause).path(field).elements().asScala.map(_.asText()).toSet)
    val ids = texts("ids", "values").getOrElse(throw new IllegalArgumentException(body.toString))
    val indices = texts("terms", "_index")
    val answer = mapper.createObjectNode()
    val shards = answer.putObject("_shards")
    shards.put("total", 2).put("failed", failure.size)
    failure.foreach { kind =>
      shards.putArray("failures").addObject().putObject("reason").put("type", kind)
    }
    val hits = answer.putObject("hits").putArray("hits")
    held
      .filter { case (index, id, _) => ids(id) && indices.forall(_.contains(index)) }
      .take(body.path("size").asInt())
      .foreach { case (index, id, source) =>
        val hit = hits.addObject()
        hit.put("_index", index).put("_id", id)
        hit.set[JsonNode]("_source", mapper.readTree(source))
        ()
      }
    answer
  }

  override def bulkStream(items: Source[BulkItem, NotUsed])(implicit
    bulkOptions: BulkOptions,
    system: ActorSystem
  ): Source[Either[FailedDocument, SuccessfulDocument], NotUsed] =
    items.map { item =>
      synchronized {
        val id = item.id.getOrElse("")
        def taken: Boolean =
          (held ++ written).exists { case (index, at, _) => index == item.index && at == id }
        def refused(reason: String, kind: String, status: Int) =
          Left(
            FailedDocument(
              id,
              item.index,
              item.document,
              BulkError(reason, kind, status),
              retryable = false
            )
          )
        if (BulkAction.onlyCreates(item.action) && taken) {
          conflicts = conflicts :+ id
          refused(
            s"[$id]: version conflict, document already exists (current version [1])",
            "version_conflict_engine_exception",
            409
          )
        } else if (refuses(item.document))
          refused("failed to parse field [v] of type [integer]", "mapper_parsing_exception", 400)
        else {
          written = written :+ ((item.index, item.id.orNull, item.document))
          actions = actions :+ item.action
          Right(SuccessfulDocument(id, item.index))
        }
      }
    }
}

private[elastic] object UpsertDouble {

  /** Under the logger `ClientLogCapture` opens. */
  val log: Logger = LoggerFactory.getLogger("app.softnetwork.elastic.client.UpsertDouble")

  /** The default pipeline of the tables below. */
  val Pipeline: String = "t_ddl_default_pipeline"

  /** The pipeline of a table keyed by `key`: `before`, then the processor that writes the `_id`. */
  def pipeline(key: String, before: String*): String =
    pipelineOf(before :+ s"""{"set":{"field":"_id","value":"{{$key}}"}}""": _*)

  def pipelineOf(processors: String*): String =
    processors.mkString("""{"processors":[""", ",", "]}")

  def refused(status: Int): ElasticResult[Nothing] =
    ElasticFailure(ElasticError(s"refused with a $status", statusCode = Some(status)))

  /** `GET t`, a table of columns `k`, `c`, `d`, `v` whose PRIMARY KEY is `key`. */
  def document(key: Seq[String], pipeline: Option[String] = Some(Pipeline)): String = {
    val meta =
      if (key.isEmpty) ""
      else s""""_meta":{"primary_key":${key.map(c => s""""$c"""").mkString("[", ",", "]")}},"""
    val settings = pipeline.fold("")(name => s""""default_pipeline":"$name"""")
    s"""{"t":{"aliases":{},"mappings":{$meta"properties":{"k":{"type":"keyword"},""" +
    s""""c":{"type":"keyword"},"d":{"type":"date"},"v":{"type":"integer"}}},""" +
    s""""settings":{"index":{$settings}}}}"""
  }
}
