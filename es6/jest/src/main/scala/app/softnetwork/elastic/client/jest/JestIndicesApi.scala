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

package app.softnetwork.elastic.client.jest

import app.softnetwork.elastic.client.{IndicesApi, ReindexFailure}
import app.softnetwork.elastic.client.jest.actions.{GetIndex, GetLicense, WaitForShards}
import app.softnetwork.elastic.client.result.{
  ElasticError,
  ElasticFailure,
  ElasticResult,
  ElasticSuccess
}
import app.softnetwork.elastic.sql.schema.{mapper, TableAlias}
import com.fasterxml.jackson.databind.node.ObjectNode
import io.searchbox.client.JestResult
import io.searchbox.core.{Cat, CatResult, DeleteByQuery, UpdateByQuery, UpdateByQueryResult}
import io.searchbox.indices.{CloseIndex, CreateIndex, DeleteIndex, IndicesExists, OpenIndex}
import io.searchbox.indices.reindex.Reindex

import scala.util.Try

/** Index management API for Jest (Elasticsearch HTTP Client).
  * @see
  *   [[IndicesApi]] for generic API documentation
  */
trait JestIndicesApi extends IndicesApi with JestClientHelpers {
  _: JestRefreshApi
    with JestPipelineApi
    with JestScrollApi
    with JestBulkApi
    with JestVersionApi
    with JestTemplateApi
    with JestClientCompanion =>

  /** Create an index with the given settings.
    *
    * A mapping says `include_type_name=false` where Elasticsearch must be told it is typeless
    * ([[sendsTypelessMappings]]): without it 6.8 refused every `CREATE TABLE`.
    * @see
    *   [[IndicesApi.createIndex]]
    */
  private[client] def executeCreateIndex(
    index: String,
    settings: String = defaultSettings,
    mappings: Option[String],
    aliases: Seq[TableAlias]
  ): ElasticResult[Boolean] = {
    executeJestBooleanAction(
      operation = "createIndex",
      index = Some(index),
      retryable = false // Creation can not be retried
    ) {
      val builder = new CreateIndex.Builder(index)
        .settings(settings)
      if (aliases.nonEmpty) {
        val as = mapper.createObjectNode()
        aliases.foreach { alias =>
          as.set[ObjectNode](alias.alias, alias.node)
        }
        builder.aliases(as.toString)
      }
      mappings.foreach { mapping =>
        builder.mappings(mapping)
        if (sendsTypelessMappings) builder.setParameter("include_type_name", "false")
      }
      builder.build()
    }
  }

  override private[client] def executeGetIndex(index: String): ElasticResult[Option[String]] = {
    executeJestAction[JestResult, Option[String]](
      operation = "getIndex",
      index = Some(index),
      retryable = true
    ) {
      new GetIndex.Builder(index).build()
    } { result =>
      if (result.isSucceeded) {
        Some(result.getJsonString)
      } else {
        None
      }
    }
  }

  /** SCHEMA-7 (D7) -- `GET <source>/_field_caps?fields=*`, its body as Elasticsearch answered it;
    * an error status (403 for a user who may not read it) is the failure's `statusCode`.
    */
  override private[client] def executeFieldCaps(source: String): ElasticResult[Option[String]] =
    executeJestAction[JestResult, Option[String]](
      operation = "fieldCaps",
      index = Some(source),
      retryable = true
    ) {
      app.softnetwork.elastic.client.jest.actions.FieldCaps(source)
    } { result =>
      Some(result.getJsonString)
    }

  /** Delete an index.
    *
    * @see
    *   [[IndicesApi.deleteIndex]]
    */
  private[client] def executeDeleteIndex(index: String): ElasticResult[Boolean] = {
    executeJestBooleanAction(
      operation = "deleteIndex",
      index = Some(index),
      retryable = false // Deletion can not be retried
    ) {
      new DeleteIndex.Builder(index).build()
    }
  }

  /** Close an index.
    * @see
    *   [[IndicesApi.closeIndex]]
    */
  private[client] def executeCloseIndex(index: String): ElasticResult[Boolean] = {
    executeJestBooleanAction(
      operation = "closeIndex",
      index = Some(index),
      retryable = true
    ) {
      new CloseIndex.Builder(index).build()
    }
  }

  /** Open an index and return once one of its shards is active.
    *
    * By default ES 6.8 waits for no shard on an open (`wait_for_active_shards` = 0): a read right
    * after the open answered `no_shard_available_action_exception`, and so did one right after
    * `updateSettings`, which closes and re-opens the index.
    * @see
    *   [[IndicesApi.openIndex]]
    */
  override def executeOpenIndex(index: String): ElasticResult[Boolean] = {
    executeJestBooleanAction(
      operation = "openIndex",
      index = Some(index),
      retryable = true
    ) {
      new OpenIndex.Builder(index).setParameter("wait_for_active_shards", "1").build()
    }
  }

  /** Reindex documents from a source index to a target index.
    * @see
    *   [[IndicesApi.reindex]]
    */
  private[client] def executeReindex(
    sourceIndex: String,
    targetIndex: String,
    refresh: Boolean,
    pipeline: Option[String]
  ): ElasticResult[(Boolean, Option[Long])] = {
    val indexStr = s" on index '$sourceIndex -> $targetIndex'"
    logger.debug(s"Executing operation 'reindex'$indexStr")
    tryAction {
      apply().execute(
        new Reindex.Builder(
          s"""{"index": "$sourceIndex"}""",
          s"""{"index": "$targetIndex"${pipeline
            .map(p => s""", "pipeline": "$p"""")
            .getOrElse("")}}"""
        ).build()
      )
    } match {
      case scala.util.Success(result) =>
        val status = result.getResponseCode match {
          case 0    => None // No HTTP response
          case code => Some(code)
        }
        // TF-4 (D6): the documents Elasticsearch refused, from the body, succeeded or not
        val failures = ReindexFailure.itemsOf(Option(result.getJsonString).getOrElse(""))
        if (failures.nonEmpty) {
          val error = ReindexFailure.error(sourceIndex, targetIndex, failures)
          val withStatus = error.copy(statusCode = error.statusCode.orElse(status))
          logger.error(withStatus.message)
          ElasticFailure(withStatus)
        } else if (result.isSucceeded) {
          val docsReindexed = Try {
            result.getJsonObject.get("total").getAsLong
          }.toOption
          ElasticSuccess((true, docsReindexed))
        } else {
          val error = ElasticError(
            message = Option(result.getErrorMessage).filter(_.nonEmpty).getOrElse("Unknown error"),
            cause = None,
            statusCode = status,
            operation = Some("reindex")
          )
          logError("reindex", indexStr, error)
          ElasticFailure(error)
        }
      case scala.util.Failure(ex) =>
        logger.error(s"Exception during operation 'reindex'$indexStr: ${ex.getMessage}", ex)
        ElasticFailure(
          ElasticError(
            message = s"Exception during reindex: ${ex.getMessage}",
            cause = Some(ex),
            statusCode = None,
            operation = Some("reindex")
          )
        )
    }
  }

  /** Check if an index exists.
    * @see
    *   [[IndicesApi.indexExists]]
    */
  private[client] def executeIndexExists(index: String): ElasticResult[Boolean] = {
    executeJestBooleanAction(
      operation = "indexExists",
      index = Some(index),
      retryable = true
    ) {
      new IndicesExists.Builder(index).build()
    }
  }

  private[client] def executeDeleteByQuery(
    index: String,
    jsonQuery: String,
    refresh: Boolean
  ): ElasticResult[Long] =
    executeJestAction[JestResult, Long](
      operation = "deleteByQuery",
      index = Some(index),
      retryable = true
    ) {
      val builder = new DeleteByQuery.Builder(jsonQuery)
        .addIndex(index)

      builder.setParameter("conflicts", "proceed")

      if (refresh)
        builder.setParameter("refresh", true)

      builder.build()
    } { result =>
      val deleted = Try {
        result.getJsonObject.get("deleted").getAsLong
      }.getOrElse(0L)

      deleted
    }

  override private[client] def executeIsIndexClosed(index: String): ElasticResult[Boolean] =
    executeJestAction[CatResult, Boolean](
      operation = "isIndexClosed",
      index = Some(index),
      retryable = true
    ) {
      new Cat.IndicesBuilder()
        .addIndex(index)
        .setParameter("format", "json")
        .build()
    } { result =>
      val json = result.getJsonObject
      val arr = json.getAsJsonArray("result")

      if (arr == null || arr.size() == 0)
        false
      else {
        val entry = arr.get(0).getAsJsonObject
        val status = entry.get("status").getAsString // "open" or "close"
        status == "close"
      }
    }

  override private[client] def waitForShards(
    index: String,
    status: String,
    timeout: Int
  ): ElasticResult[Unit] = {
    executeJestBooleanAction(
      operation = "waitForShards",
      index = Some(index),
      retryable = true
    ) {
      new WaitForShards.Builder(index = index, status = status, timeout = timeout).build()
    }.map(_ => ())
  }

  override private[client] def executeUpdateByQuery(
    index: String,
    jsonQuery: String,
    pipelineId: Option[String],
    refresh: Boolean
  ): ElasticResult[Long] = {
    executeJestAction[UpdateByQueryResult, Long](
      operation = "updateByQuery",
      index = Some(index),
      retryable = true
    ) {
      val builder = new UpdateByQuery.Builder(jsonQuery)
        .addIndex(index)

      if (refresh)
        builder.setParameter("refresh", true)

      pipelineId.foreach { id =>
        builder.setParameter("pipeline", id)
      }

      builder.build()
    } { result =>
      val json = result.getJsonObject
      json.get("updated").getAsLong
    }
  }
}
