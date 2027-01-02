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

package app.softnetwork.elastic.client.rest

import akka.NotUsed
import akka.actor.ActorSystem
import akka.stream.scaladsl.{Flow, Source}
import app.softnetwork.elastic.client._
import app.softnetwork.elastic.client.bulk._
import app.softnetwork.elastic.client.result.{
  ElasticError,
  ElasticFailure,
  ElasticResult,
  ElasticSuccess
}
import app.softnetwork.elastic.client.scroll._
import app.softnetwork.elastic.sql.{PainlessContextType, PainlessTarget}
import app.softnetwork.elastic.sql.query.{SQLAggregation, SingleSearch}
import app.softnetwork.elastic.sql.bridge._
import app.softnetwork.elastic.sql.policy.{EnrichPolicy, EnrichPolicyTask}
import app.softnetwork.elastic.sql.schema.TableAlias
import app.softnetwork.elastic.sql.serialization._
import app.softnetwork.elastic.sql.transform.{
  Delay,
  TransformConfig,
  TransformStats,
  TransformTimeInterval
}
import app.softnetwork.elastic.sql.watcher.{
  LoggingAction,
  Watcher,
  WatcherActivationState,
  WatcherExecutionState,
  WatcherStatus,
  WebhookAction
}
import app.softnetwork.elastic.utils.CronIntervalCalculator
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import com.google.gson.JsonParser
import org.apache.http.entity.ContentType
import org.apache.http.nio.entity.NByteArrayEntity
import org.apache.http.util.EntityUtils
import org.elasticsearch.action.admin.indices.alias.{Alias, IndicesAliasesRequest}
import org.elasticsearch.action.admin.indices.alias.IndicesAliasesRequest.AliasActions
import org.elasticsearch.action.admin.indices.alias.get.GetAliasesRequest
import org.elasticsearch.action.admin.indices.close.CloseIndexRequest
import org.elasticsearch.action.admin.indices.delete.DeleteIndexRequest
import org.elasticsearch.action.admin.indices.flush.{FlushRequest, FlushResponse}
import org.elasticsearch.action.admin.indices.open.OpenIndexRequest
import org.elasticsearch.action.admin.indices.refresh.{RefreshRequest, RefreshResponse}
import org.elasticsearch.action.admin.indices.settings.get.{GetSettingsRequest, GetSettingsResponse}
import org.elasticsearch.action.admin.indices.settings.put.UpdateSettingsRequest
import org.elasticsearch.action.admin.indices.template.delete.DeleteIndexTemplateRequest
import org.elasticsearch.action.bulk.{BulkItemResponse, BulkRequest, BulkResponse}
import org.elasticsearch.action.delete.{DeleteRequest, DeleteResponse}
import org.elasticsearch.action.get.{GetRequest, GetResponse}
import org.elasticsearch.action.index.{IndexRequest, IndexResponse}
import org.elasticsearch.action.ingest.{
  DeletePipelineRequest,
  GetPipelineRequest,
  GetPipelineResponse,
  PutPipelineRequest
}
import org.elasticsearch.action.search.ClearScrollRequest
import org.elasticsearch.action.support.{ActiveShardCount, IndicesOptions, WriteRequest}
import org.elasticsearch.action.support.master.AcknowledgedResponse
import org.elasticsearch.action.update.{UpdateRequest, UpdateResponse}
import org.elasticsearch.action.{ActionListener, DocWriteRequest, DocWriteResponse}
import org.elasticsearch.client.{GetAliasesResponse, Request, RequestOptions, Response}
import org.elasticsearch.client.core.{CountRequest, CountResponse}
import org.elasticsearch.client.indices.{
  CreateIndexRequest,
  GetIndexRequest,
  GetIndexTemplatesRequest,
  GetIndexTemplatesResponse,
  GetMappingsRequest,
  GetMappingsResponse,
  IndexTemplateMetaData,
  IndexTemplatesExistRequest,
  PutIndexTemplateRequest,
  PutMappingRequest
}
import org.elasticsearch.client.license.{
  GetLicenseRequest,
  GetLicenseResponse,
  StartBasicRequest,
  StartBasicResponse,
  StartTrialRequest,
  StartTrialResponse
}
import org.elasticsearch.client.watcher.{
  DeleteWatchRequest,
  DeleteWatchResponse,
  GetWatchRequest,
  GetWatchResponse,
  PutWatchRequest,
  PutWatchResponse
}
import org.elasticsearch.cluster.metadata.AliasMetaData
import org.elasticsearch.common.Strings
import org.elasticsearch.common.bytes.BytesArray
import org.elasticsearch.common.unit.TimeValue
import org.elasticsearch.common.xcontent.{DeprecationHandler, XContentType}
import org.elasticsearch.rest.RestStatus
import org.elasticsearch.index.query.QueryBuilders
import org.elasticsearch.search.builder.SearchSourceBuilder
import org.elasticsearch.search.sort.{FieldSortBuilder, SortOrder}
import org.json4s.DefaultFormats
import org.json4s.jackson.JsonMethods

import java.io.IOException
import java.nio.charset.StandardCharsets
import java.time.ZoneId
import java.util.Date
import scala.collection.immutable.ListMap
import scala.jdk.CollectionConverters._
import scala.concurrent.{ExecutionContext, Future, Promise}
import scala.language.implicitConversions
import scala.util.{Failure, Success, Try}

trait RestHighLevelClientApi
    extends ElasticClientApi
    with RestHighLevelClientIndicesApi
    with RestHighLevelClientAliasApi
    with RestHighLevelClientSettingsApi
    with RestHighLevelClientMappingApi
    with RestHighLevelClientRefreshApi
    with RestHighLevelClientFlushApi
    with RestHighLevelClientCountApi
    with RestHighLevelClientIndexApi
    with RestHighLevelClientUpdateApi
    with RestHighLevelClientDeleteApi
    with RestHighLevelClientGetApi
    with RestHighLevelClientSearchApi
    with RestHighLevelClientBulkApi
    with RestHighLevelClientScrollApi
    with RestHighLevelClientCompanion
    with RestHighLevelClientVersionApi
    with RestHighLevelClientClusterApi
    with RestHighLevelClientPipelineApi
    with RestHighLevelClientTemplateApi
    with RestHighLevelClientEnrichPolicyApi
    with RestHighLevelClientTransformApi
    with RestHighLevelClientWatcherApi
    with RestHighLevelClientLicenseApi

/** Version API implementation for RestHighLevelClient
  * @see
  *   [[VersionApi]] for generic API documentation
  */
trait RestHighLevelClientVersionApi extends VersionApi with RestHighLevelClientHelpers {
  _: RestHighLevelClientCompanion =>
  override private[client] def buildElasticMajor: Option[Int] = Some(
    RestClientBuildInfo.elasticMajor
  )
  override private[client] def executeVersion(): ElasticResult[String] =
    executeRestLowLevelAction[String](
      operation = "version",
      index = None,
      retryable = true
    )(
      request = new Request("GET", "/")
    )(
      transformer = resp => {
        val jsonString = EntityUtils.toString(resp.getEntity)
        implicit val formats: DefaultFormats.type = DefaultFormats
        val json = JsonMethods.parse(jsonString)
        (json \ "version" \ "number").extract[String]
      }
    )
}

trait RestHighLevelClientClusterApi extends ClusterApi with RestHighLevelClientHelpers {
  _: RestHighLevelClientCompanion =>

  override private[client] def executeGetClusterName(): ElasticResult[String] =
    executeRestLowLevelAction[String](
      operation = "cluster_name",
      index = None,
      retryable = true
    )(
      request = new Request("GET", "/")
    )(
      transformer = resp => {
        val jsonString = EntityUtils.toString(resp.getEntity)
        implicit val formats: DefaultFormats.type = DefaultFormats
        val json = JsonMethods.parse(jsonString)
        (json \ "cluster_name").extract[String]
      }
    )

  override private[client] def executeGetClusterUuid(): ElasticResult[String] =
    executeRestLowLevelAction[String](
      operation = "cluster_uuid",
      index = None,
      retryable = true
    )(
      request = new Request("GET", "/")
    )(
      transformer = resp => {
        val jsonString = EntityUtils.toString(resp.getEntity)
        implicit val formats: DefaultFormats.type = DefaultFormats
        val json = JsonMethods.parse(jsonString)
        (json \ "cluster_uuid").extract[String]
      }
    )

}

/** Indices management API for RestHighLevelClient
  * @see
  *   [[IndicesApi]] for generic API documentation
  */
trait RestHighLevelClientIndicesApi extends IndicesApi with RestHighLevelClientHelpers {
  _: RestHighLevelClientRefreshApi
    with RestHighLevelClientPipelineApi
    with RestHighLevelClientScrollApi
    with RestHighLevelClientBulkApi
    with RestHighLevelClientVersionApi
    with RestHighLevelClientTemplateApi
    with RestHighLevelClientCompanion =>
  override private[client] def executeCreateIndex(
    index: String,
    settings: String,
    mappings: Option[String],
    aliases: Seq[TableAlias]
  ): ElasticResult[Boolean] = {
    executeRestBooleanAction[CreateIndexRequest, AcknowledgedResponse](
      operation = "createIndex",
      index = Some(index),
      retryable = false
    )(request = {
      val req = new CreateIndexRequest(index)
        .settings(settings, XContentType.JSON)
        .aliases(
          aliases
            .map(alias => {
              // TF-4 (D2): from the alias's ONE render; the flag only when true
              var a = new Alias(alias.alias)
              if (alias.isWriteIndex) a = a.writeIndex(true)
              Option(alias.node.get("filter")).foreach(filter => a = a.filter(filter.toString))
              alias.routing.foreach(r => a = a.routing(r))
              alias.indexRouting.foreach(ir => a = a.indexRouting(ir))
              alias.searchRouting.foreach(sr => a = a.searchRouting(sr))
              a
            })
            .asJava
        )
      mappings match {
        case Some(m) if m.trim.startsWith("{") && m.trim.endsWith("}") =>
          req.mapping(m, XContentType.JSON)
        case _ => req
      }
    })(
      executor = req => apply().indices().create(req, RequestOptions.DEFAULT)
    )
  }

  override private[client] def executeGetIndex(index: String): ElasticResult[Option[String]] = {
    executeRestAction[Request, Response, Option[String]](
      operation = "getIndex",
      index = Some(index),
      retryable = true
    )(
      request = new Request("GET", s"/$index")
    )(
      executor = req => apply().getLowLevelClient.performRequest(req)
    )(resp => {
      resp.getStatusLine match {
        case statusLine if statusLine.getStatusCode >= 400 =>
          None
        case _ =>
          val json = scala.io.Source.fromInputStream(resp.getEntity.getContent).mkString
          Some(json)
      }
    })
  }

  /** SCHEMA-7 (D7) -- `GET <source>/_field_caps?fields=*`, its body as Elasticsearch answered it;
    * an error status (403 for a user who may not read it) is the failure's `statusCode`.
    */
  override private[client] def executeFieldCaps(source: String): ElasticResult[Option[String]] =
    executeRestLowLevelAction[Option[String]](
      operation = "fieldCaps",
      index = Some(source),
      retryable = true
    )(
      request = new Request("GET", s"/$source/_field_caps?fields=*")
    )(resp => Some(scala.io.Source.fromInputStream(resp.getEntity.getContent).mkString))

  override private[client] def executeDeleteIndex(index: String): ElasticResult[Boolean] =
    executeRestBooleanAction[DeleteIndexRequest, AcknowledgedResponse](
      operation = "deleteIndex",
      index = Some(index),
      retryable = false
    )(
      request = new DeleteIndexRequest(index)
    )(
      executor = req => apply().indices().delete(req, RequestOptions.DEFAULT)
    )

  override private[client] def executeCloseIndex(index: String): ElasticResult[Boolean] =
    executeRestBooleanAction[CloseIndexRequest, AcknowledgedResponse](
      operation = "closeIndex",
      index = Some(index),
      retryable = false
    )(
      request = new CloseIndexRequest(index)
    )(
      executor = req => apply().indices().close(req, RequestOptions.DEFAULT)
    )

  /** Open an index and return once one of its shards is active.
    *
    * By default ES 6.8 waits for no shard on an open (`wait_for_active_shards` = 0): a read right
    * after the open answered `no_shard_available_action_exception`, and so did one right after
    * `updateSettings`, which closes and re-opens the index.
    */
  override private[client] def executeOpenIndex(index: String): ElasticResult[Boolean] =
    executeRestBooleanAction[OpenIndexRequest, AcknowledgedResponse](
      operation = "openIndex",
      index = Some(index),
      retryable = false
    )(
      request = new OpenIndexRequest(index).waitForActiveShards(ActiveShardCount.ONE)
    )(
      executor = req => apply().indices().open(req, RequestOptions.DEFAULT)
    )

  override private[client] def executeReindex(
    sourceIndex: String,
    targetIndex: String,
    refresh: Boolean,
    pipeline: Option[String]
  ): ElasticResult[(Boolean, Option[Long])] =
    executeRestAction[
      Request,
      Either[org.elasticsearch.client.ResponseException, org.elasticsearch.client.Response],
      Either[ElasticError, (Boolean, Option[Long])]
    ](
      operation = "reindex",
      index = Some(s"$sourceIndex->$targetIndex"),
      retryable = false
    )(
      request = {
        val req = new Request("POST", s"/_reindex?refresh=$refresh")
        req.setJsonEntity(
          s"""
             |{
             |  "source": {
             |    "index": "$sourceIndex"
             |  },
             |  "dest": {
             |    "index": "$targetIndex"${pipeline
            .map(p => s""", "pipeline": "$p"""")
            .getOrElse("")}
             |  }
             |}
           """.stripMargin
        )
        req
      }
    )(
      // TF-4 (D6): a reindex Elasticsearch refuses document by document answers a 4xx whose body
      // holds the failures: it is read, not thrown
      executor = req =>
        try Right(apply().getLowLevelClient.performRequest(req))
        catch { case e: org.elasticsearch.client.ResponseException => Left(e) }
    )(answer => {
      def bodyOf(resp: org.elasticsearch.client.Response): String =
        Option(resp)
          .flatMap(r => Option(r.getEntity))
          .map(e => scala.io.Source.fromInputStream(e.getContent, "UTF-8").mkString)
          .getOrElse("")
      answer match {
        case Right(resp) =>
          val body = bodyOf(resp)
          val failures = ReindexFailure.itemsOf(body)
          if (failures.nonEmpty) {
            val error = ReindexFailure.error(sourceIndex, targetIndex, failures)
            Left(
              error.copy(statusCode =
                error.statusCode.orElse(Some(resp.getStatusLine.getStatusCode))
              )
            )
          } else if (resp.getStatusLine.getStatusCode >= 400) Right((false, None))
          else {
            val json = JsonParser.parseString(body).getAsJsonObject
            Right((true, Some(json.get("created").getAsLong)))
          }
        case Left(e) =>
          val status = Option(e.getResponse).map(_.getStatusLine.getStatusCode)
          val failures = scala.util.Try(bodyOf(e.getResponse)).toOption match {
            case Some(body) => ReindexFailure.itemsOf(body)
            case None       => Nil
          }
          if (failures.nonEmpty) {
            val error = ReindexFailure.error(sourceIndex, targetIndex, failures)
            Left(error.copy(statusCode = error.statusCode.orElse(status)))
          } else {
            logger.warn(s"Response exception during operation 'reindex': ${e.getMessage}")
            Left(
              ElasticError(
                message = s"HTTP error during reindex: ${e.getMessage}",
                cause = Some(e),
                statusCode = status,
                operation = Some("reindex")
              )
            )
          }
      }
    }).flatMap[(Boolean, Option[Long])] {
      case Left(error) =>
        logger.error(error.message)
        ElasticFailure(error)
      case Right(result) => ElasticSuccess(result)
    }

  override private[client] def executeIndexExists(index: String): ElasticResult[Boolean] =
    executeRestAction[GetIndexRequest, Boolean, Boolean](
      operation = "indexExists",
      index = Some(index),
      retryable = false
    )(
      request = new GetIndexRequest(index)
    )(
      executor = req => apply().indices().exists(req, RequestOptions.DEFAULT)
    )(
      identity
    )

  override private[client] def executeDeleteByQuery(
    index: String,
    jsonQuery: String,
    refresh: Boolean
  ): ElasticResult[Long] =
    executeRestAction[Request, Response, Long](
      operation = "deleteByQuery",
      index = Some(index),
      retryable = true
    )(
      request = {
        val req = new Request(
          "POST",
          s"/$index/_delete_by_query?refresh=$refresh&conflicts=proceed"
        )
        req.setJsonEntity(jsonQuery)
        req
      }
    )(
      executor = req => apply().getLowLevelClient.performRequest(req)
    )(
      transformer = resp => {
        val json = JsonParser
          .parseString(scala.io.Source.fromInputStream(resp.getEntity.getContent).mkString)
          .getAsJsonObject

        // ES6/ES7 return "deleted"
        val deleted =
          if (json.has("deleted")) json.get("deleted").getAsLong
          else 0L

        deleted
      }
    )

  override private[client] def executeIsIndexClosed(index: String): ElasticResult[Boolean] =
    executeRestAction[Request, Response, Boolean](
      operation = "isIndexClosed",
      index = Some(index),
      retryable = true
    )(
      request = {
        val req = new Request("GET", s"/_cat/indices/$index?format=json")
        req
      }
    )(
      executor = req => apply().getLowLevelClient.performRequest(req)
    )(
      transformer = resp => {
        val json = JsonParser
          .parseString(scala.io.Source.fromInputStream(resp.getEntity.getContent).mkString)
          .getAsJsonArray

        if (json.size() == 0)
          false
        else {
          val entry = json.get(0).getAsJsonObject
          val status = entry.get("status").getAsString // "open" or "close"
          status == "close"
        }
      }
    )

  override private[client] def waitForShards(
    index: String,
    status: String,
    timeout: Int
  ): ElasticResult[Unit] = {
    executeRestAction[Request, Response, Unit](
      operation = "waitForShards",
      index = Some(index),
      retryable = true
    )(
      request = {
        val req = new Request(
          "GET",
          s"/_cluster/health/${index}?wait_for_status=${status}&timeout=${timeout}s"
        )
        req
      }
    )(
      executor = req => apply().getLowLevelClient.performRequest(req)
    )(
      transformer = _ => ()
    )
  }

  override private[client] def executeUpdateByQuery(
    index: String,
    jsonQuery: String,
    pipelineId: Option[String],
    refresh: Boolean
  ): ElasticResult[Long] = {

    executeRestAction[Request, Response, Long](
      operation = "updateByQuery",
      index = Some(index),
      retryable = true
    )(
      request = {
        val req = new Request(
          "POST",
          s"/$index/_update_by_query?refresh=$refresh" +
          pipelineId.map(id => s"&pipeline=$id").getOrElse("")
        )
        req.setJsonEntity(jsonQuery)
        req
      }
    )(
      executor = req => apply().getLowLevelClient.performRequest(req)
    )(
      transformer = resp => {
        val json = JsonParser
          .parseString(
            scala.io.Source.fromInputStream(resp.getEntity.getContent).mkString
          )
          .getAsJsonObject
        json.get("updated").getAsLong
      }
    )
  }
}

/** Alias management API for RestHighLevelClient
  * @see
  *   [[AliasApi]] for generic API documentation
  */
trait RestHighLevelClientAliasApi extends AliasApi with RestHighLevelClientHelpers {
  _: RestHighLevelClientIndicesApi with RestHighLevelClientCompanion =>

  override private[client] def executeAddAlias(
    alias: TableAlias
  ): ElasticResult[Boolean] =
    executeRestBooleanAction(
      operation = "addAlias",
      index = Some(alias.table),
      retryable = false
    )(
      request = {
        val aliasAction = new AliasActions(AliasActions.Type.ADD)
          .index(alias.table)
          .alias(alias.alias)
        if (alias.isWriteIndex) {
          aliasAction.writeIndex(true)
        }
        // TF-4 (D2): the filter of the alias's ONE render
        Option(alias.node.get("filter")).foreach(filter => aliasAction.filter(filter.toString))
        alias.routing.foreach(aliasAction.routing)
        alias.indexRouting.foreach(aliasAction.indexRouting)
        alias.searchRouting.foreach(aliasAction.searchRouting)
        new IndicesAliasesRequest().addAliasAction(aliasAction)
      }
    )(
      executor = req => apply().indices().updateAliases(req, RequestOptions.DEFAULT)
    )

  override private[client] def executeRemoveAlias(
    index: String,
    alias: String
  ): ElasticResult[Boolean] =
    executeRestBooleanAction(
      operation = "removeAlias",
      index = Some(index),
      retryable = false
    )(
      request = new IndicesAliasesRequest()
        .addAliasAction(
          new AliasActions(AliasActions.Type.REMOVE)
            .index(index)
            .alias(alias)
        )
    )(
      executor = req => apply().indices().updateAliases(req, RequestOptions.DEFAULT)
    )

  override private[client] def executeAliasExists(alias: String): ElasticResult[Boolean] =
    executeRestAction[GetAliasesRequest, GetAliasesResponse, Boolean](
      operation = "aliasExists",
      index = Some(alias),
      retryable = true
    )(
      request = new GetAliasesRequest().aliases(alias)
    )(
      executor = req => apply().indices().getAlias(req, RequestOptions.DEFAULT)
    )(response => !response.getAliases.isEmpty)

  override private[client] def executeGetAliases(index: String): ElasticResult[String] =
    executeRestAction[GetAliasesRequest, GetAliasesResponse, String](
      operation = "getAliases",
      index = Some(index),
      retryable = true
    )(
      request = new GetAliasesRequest().indices(index)
    )(
      executor = req => apply().indices().getAlias(req, RequestOptions.DEFAULT)
    )(response => Strings.toString(response))

  override private[client] def executeSwapAlias(
    oldIndex: String,
    newIndex: String,
    alias: String
  ): ElasticResult[Boolean] =
    executeRestBooleanAction(
      operation = "swapAlias",
      index = Some(s"$oldIndex -> $newIndex"),
      retryable = false
    )(
      request = new IndicesAliasesRequest()
        .addAliasAction(
          new AliasActions(AliasActions.Type.REMOVE)
            .index(oldIndex)
            .alias(alias)
        )
        .addAliasAction(
          new AliasActions(AliasActions.Type.ADD)
            .index(newIndex)
            .alias(alias)
        )
    )(
      executor = req => apply().indices().updateAliases(req, RequestOptions.DEFAULT)
    )

}

/** Settings management API for RestHighLevelClient
  * @see
  *   [[SettingsApi]] for generic API documentation
  */
trait RestHighLevelClientSettingsApi extends SettingsApi with RestHighLevelClientHelpers {
  _: RestHighLevelClientIndicesApi with RestHighLevelClientCompanion =>

  override private[client] def executeUpdateSettings(
    index: String,
    settings: String
  ): ElasticResult[Boolean] =
    executeRestBooleanAction(
      operation = "updateSettings",
      index = Some(index),
      retryable = false
    )(
      request = new UpdateSettingsRequest(index)
        .settings(settings, XContentType.JSON)
    )(
      executor = req => apply().indices().putSettings(req, RequestOptions.DEFAULT)
    )

  override private[client] def executeLoadSettings(index: String): ElasticResult[String] =
    executeRestAction[GetSettingsRequest, GetSettingsResponse, String](
      operation = "loadSettings",
      index = Some(index),
      retryable = true
    )(
      request = new GetSettingsRequest().indices(index)
    )(
      executor = req => apply().indices().getSettings(req, RequestOptions.DEFAULT)
    )(response => response.toString)

}

/** Mapping API implementation for RestHighLevelClient
  * @see
  *   [[MappingApi]] for generic API documentation
  */
trait RestHighLevelClientMappingApi extends MappingApi with RestHighLevelClientHelpers {
  _: RestHighLevelClientSettingsApi
    with RestHighLevelClientIndicesApi
    with RestHighLevelClientRefreshApi
    with RestHighLevelClientVersionApi
    with RestHighLevelClientAliasApi
    with RestHighLevelClientCountApi
    with RestHighLevelClientCompanion =>
  override private[client] def executeSetMapping(
    index: String,
    mapping: String
  ): ElasticResult[Boolean] =
    executeRestBooleanAction(
      operation = "setMapping",
      index = Some(index),
      retryable = false
    )(
      request = new PutMappingRequest(index)
        .source(mapping, XContentType.JSON)
    )(
      executor = req => apply().indices().putMapping(req, RequestOptions.DEFAULT)
    )

  override private[client] def executeGetMapping(index: String): ElasticResult[String] =
    executeRestAction[
      GetMappingsRequest,
      GetMappingsResponse,
      String
    ](
      operation = "getMapping",
      index = Some(index),
      retryable = true
    )(
      request = new GetMappingsRequest().indices(index)
    )(
      executor = req => apply().indices().getMapping(req, RequestOptions.DEFAULT)
    )(response => {
      val mappings = response.mappings().asScala.get(index)
      mappings match {
        case Some(metadata) => metadata.source().toString
        case None           => s"""{"properties": {}}"""
      }
    })

  override private[client] def executeGetAllMappings(
    indices: Seq[String]
  ): ElasticResult[Map[String, String]] =
    executeRestAction[
      GetMappingsRequest,
      GetMappingsResponse,
      Map[String, String]
    ](
      operation = "getAllMappings",
      index = None,
      retryable = true
    )(
      request = new GetMappingsRequest()
        .indices(indices: _*)
        .indicesOptions(IndicesOptions.STRICT_EXPAND_OPEN_CLOSED)
    )(
      executor = req => apply().indices().getMapping(req, RequestOptions.DEFAULT)
    )(response => {
      response
        .mappings()
        .asScala
        .map { case (index, metadata) =>
          (index, metadata.source().toString)
        }
        .toMap
    })
}

/** Refresh API implementation for RestHighLevelClient
  * @see
  *   [[RefreshApi]] for generic API documentation
  */
trait RestHighLevelClientRefreshApi extends RefreshApi with RestHighLevelClientHelpers {
  _: RestHighLevelClientCompanion =>
  override private[client] def executeRefresh(index: String): ElasticResult[Boolean] =
    executeRestAction[RefreshRequest, RefreshResponse, Boolean](
      operation = "refresh",
      index = Some(index),
      retryable = true
    )(
      request = new RefreshRequest(index)
    )(
      executor = req => apply().indices().refresh(req, RequestOptions.DEFAULT)
    )(response => response.getStatus.getStatus < 400)

}

/** Flush API implementation for RestHighLevelClient
  * @see
  *   [[FlushApi]] for generic API documentation
  */
trait RestHighLevelClientFlushApi extends FlushApi with RestHighLevelClientHelpers {
  _: RestHighLevelClientCompanion =>
  override private[client] def executeFlush(
    index: String,
    force: Boolean,
    wait: Boolean
  ): ElasticResult[Boolean] =
    executeRestAction[FlushRequest, FlushResponse, Boolean](
      operation = "flush",
      index = Some(index),
      retryable = true
    )(
      request = new FlushRequest(index).force(force).waitIfOngoing(wait)
    )(
      executor = req => apply().indices().flush(req, RequestOptions.DEFAULT)
    )(response => response.getStatus == RestStatus.OK)

}

/** Count API implementation for RestHighLevelClient
  * @see
  *   [[CountApi]] for generic API documentation
  */
trait RestHighLevelClientCountApi extends CountApi with RestHighLevelClientHelpers {
  _: RestHighLevelClientCompanion =>
  private def countRequest(query: ElasticQuery): CountRequest =
    new CountRequest()
      .indices(query.indices: _*)
      .types(query.types: _*)
      .source(new SearchSourceBuilder().query(QueryBuilders.wrapperQuery(countedQuery(query))))

  override private[client] def executeCount(
    query: ElasticQuery
  ): ElasticResult[Option[Double]] =
    executeRestAction[CountRequest, CountResponse, Option[Double]](
      operation = "count",
      index = Some(query.indices.mkString(",")),
      retryable = true
    )(
      request = countRequest(query)
    )(
      executor = req => apply().count(req, RequestOptions.DEFAULT)
    )(response => completeCount(response.getCount.toDouble, response.getFailedShards))

  override private[client] def executeCountAsync(
    query: ElasticQuery
  )(implicit ec: ExecutionContext): Future[ElasticResult[Option[Double]]] = {
    executeAsyncRestAction[CountRequest, CountResponse, Option[Double]](
      operation = "countAsync",
      index = Some(query.indices.mkString(",")),
      retryable = true
    )(
      request = countRequest(query)
    )(
      executor = (req, listener) => apply().countAsync(req, RequestOptions.DEFAULT, listener)
    )(response => completeCount(response.getCount.toDouble, response.getFailedShards))
  }

}

/** Index API implementation for RestHighLevelClient
  * @see
  *   [[IndexApi]] for generic API documentation
  */
trait RestHighLevelClientIndexApi extends IndexApi with RestHighLevelClientHelpers {
  _: RestHighLevelClientSettingsApi with RestHighLevelClientCompanion =>
  override private[client] def executeIndex(
    index: String,
    id: String,
    source: String,
    wait: Boolean
  ): ElasticResult[Boolean] =
    executeRestAction[IndexRequest, IndexResponse, Boolean](
      operation = "index",
      index = Some(index),
      retryable = false
    )(request =
      new IndexRequest(index)
        .`type`("_doc")
        .id(id)
        .source(source, XContentType.JSON)
        .setRefreshPolicy(
          if (wait) WriteRequest.RefreshPolicy.WAIT_UNTIL else WriteRequest.RefreshPolicy.NONE
        )
    )(
      executor = req => apply().index(req, RequestOptions.DEFAULT)
    )(
      transformer = resp =>
        resp.getResult match {
          case DocWriteResponse.Result.CREATED | DocWriteResponse.Result.UPDATED |
              DocWriteResponse.Result.NOOP =>
            true
          case _ => false
        }
    )

  override private[client] def executeIndexAsync(
    index: String,
    id: String,
    source: String,
    wait: Boolean
  )(implicit
    ec: ExecutionContext
  ): Future[ElasticResult[Boolean]] =
    executeAsyncRestAction[IndexRequest, IndexResponse, Boolean](
      operation = "indexAsync",
      index = Some(index),
      retryable = false
    )(
      request = new IndexRequest(index)
        .`type`("_doc")
        .id(id)
        .source(source, XContentType.JSON)
        .setRefreshPolicy(
          if (wait) WriteRequest.RefreshPolicy.WAIT_UNTIL else WriteRequest.RefreshPolicy.NONE
        )
    )(
      executor = (req, listener) => apply().indexAsync(req, RequestOptions.DEFAULT, listener)
    )(
      transformer = resp =>
        resp.getResult match {
          case DocWriteResponse.Result.CREATED | DocWriteResponse.Result.UPDATED |
              DocWriteResponse.Result.NOOP =>
            true
          case _ => false
        }
    )

}

/** Update API implementation for RestHighLevelClient
  * @see
  *   [[UpdateApi]] for generic API documentation
  */
trait RestHighLevelClientUpdateApi extends UpdateApi with RestHighLevelClientHelpers {
  _: RestHighLevelClientSettingsApi with RestHighLevelClientCompanion =>
  override private[client] def executeUpdate(
    index: String,
    id: String,
    source: String,
    upsert: Boolean,
    wait: Boolean
  ): ElasticResult[Boolean] =
    executeRestAction[UpdateRequest, UpdateResponse, Boolean](
      operation = "update",
      index = Some(index),
      retryable = false
    )(
      request = new UpdateRequest(index, "_doc", id)
        .doc(source, XContentType.JSON)
        .docAsUpsert(upsert)
        .setRefreshPolicy(
          if (wait) WriteRequest.RefreshPolicy.WAIT_UNTIL else WriteRequest.RefreshPolicy.NONE
        )
    )(
      executor = req => apply().update(req, RequestOptions.DEFAULT)
    )(
      transformer = resp =>
        resp.getResult match {
          case DocWriteResponse.Result.CREATED | DocWriteResponse.Result.UPDATED |
              DocWriteResponse.Result.NOOP =>
            true
          case DocWriteResponse.Result.NOT_FOUND =>
            throw new IOException(
              s"Document with id: $id not found in index: $index"
            ) // if upsert is false
          case _ => false
        }
    )

  override private[client] def executeUpdateAsync(
    index: String,
    id: String,
    source: String,
    upsert: Boolean,
    wait: Boolean
  )(implicit ec: ExecutionContext): Future[ElasticResult[Boolean]] =
    executeAsyncRestAction[UpdateRequest, UpdateResponse, Boolean](
      operation = "updateAsync",
      index = Some(index),
      retryable = false
    )(
      request = new UpdateRequest(index, "_doc", id)
        .doc(source, XContentType.JSON)
        .docAsUpsert(upsert)
        .setRefreshPolicy(
          if (wait) WriteRequest.RefreshPolicy.WAIT_UNTIL else WriteRequest.RefreshPolicy.NONE
        )
    )(
      executor = (req, listener) => apply().updateAsync(req, RequestOptions.DEFAULT, listener)
    )(
      transformer = resp =>
        resp.getResult match {
          case DocWriteResponse.Result.CREATED | DocWriteResponse.Result.UPDATED |
              DocWriteResponse.Result.NOOP =>
            true
          case DocWriteResponse.Result.NOT_FOUND =>
            throw new IOException(
              s"Document with id: $id not found in index: $index"
            ) // if upsert is false
          case _ => false
        }
    )

}

/** Delete API implementation for RestHighLevelClient
  * @see
  *   [[DeleteApi]] for generic API documentation
  */
trait RestHighLevelClientDeleteApi extends DeleteApi with RestHighLevelClientHelpers {
  _: RestHighLevelClientSettingsApi with RestHighLevelClientCompanion =>

  override private[client] def executeDelete(
    index: String,
    id: String,
    wait: Boolean
  ): ElasticResult[Boolean] =
    executeRestAction[DeleteRequest, DeleteResponse, Boolean](
      operation = "delete",
      index = Some(index),
      retryable = false
    )(
      request = new DeleteRequest(index, "_doc", id)
        .setRefreshPolicy(
          if (wait) WriteRequest.RefreshPolicy.WAIT_UNTIL else WriteRequest.RefreshPolicy.NONE
        )
    )(
      executor = req => apply().delete(req, RequestOptions.DEFAULT)
    )(
      transformer = resp =>
        resp.getResult match {
          case DocWriteResponse.Result.DELETED | DocWriteResponse.Result.NOOP => true
          case _                                                              => false
        }
    )

  override private[client] def executeDeleteAsync(index: String, id: String, wait: Boolean)(implicit
    ec: ExecutionContext
  ): Future[ElasticResult[Boolean]] =
    executeAsyncRestAction[DeleteRequest, DeleteResponse, Boolean](
      operation = "deleteAsync",
      index = Some(index),
      retryable = false
    )(
      request = new DeleteRequest(index, "_doc", id)
        .setRefreshPolicy(
          if (wait) WriteRequest.RefreshPolicy.WAIT_UNTIL else WriteRequest.RefreshPolicy.NONE
        )
    )(
      executor = (req, listener) => apply().deleteAsync(req, RequestOptions.DEFAULT, listener)
    )(
      transformer = resp =>
        resp.getResult match {
          case DocWriteResponse.Result.DELETED | DocWriteResponse.Result.NOOP => true
          case _                                                              => false
        }
    )

}

/** Get API implementation for RestHighLevelClient
  * @see
  *   [[GetApi]] for generic API documentation
  */
trait RestHighLevelClientGetApi extends GetApi with RestHighLevelClientHelpers {
  _: RestHighLevelClientCompanion =>
  override private[client] def executeGet(
    index: String,
    id: String
  ): ElasticResult[Option[String]] =
    executeRestAction[GetRequest, GetResponse, Option[String]](
      operation = "get",
      index = Some(index),
      retryable = true
    )(
      request = new GetRequest(index, "_doc", id)
    )(
      executor = req => apply().get(req, RequestOptions.DEFAULT)
    )(response => {
      if (response.isExists) {
        Some(response.getSourceAsString)
      } else {
        None
      }
    })

  override private[client] def executeGetAsync(index: String, id: String)(implicit
    ec: ExecutionContext
  ): Future[ElasticResult[Option[String]]] =
    executeAsyncRestAction[GetRequest, GetResponse, Option[String]](
      operation = "getAsync",
      index = Some(index),
      retryable = true
    )(
      request = new GetRequest(index, "_doc", id)
    )(
      executor = (req, listener) => apply().getAsync(req, RequestOptions.DEFAULT, listener)
    )(response => {
      if (response.isExists) {
        Some(response.getSourceAsString)
      } else {
        None
      }
    })

}

/** Search API implementation for RestHighLevelClient
  * @see
  *   [[SearchApi]] for generic API documentation
  */
trait RestHighLevelClientSearchApi extends SearchApi with RestHighLevelClientHelpers {
  _: ElasticConversion with RestHighLevelClientCompanion =>

  /** Issue #222 -- the search-body serializer every `SingleSearch` conversion made from this trait
    * picks up (implicit scope of the bridge's `requestToElasticSearchRequest` /
    * `sqlQueryToAggregations`): elastic4s 6.x cannot render an `extended_stats` over a transformed
    * expression with its script, so the request is REFUSED with a named `ElasticError` before any
    * JSON exists -- never executed against the raw field. See
    * [[RestHighLevelClientSearchBodySerializer]].
    */
  implicit def searchBodySerializer: SearchBodySerializer = RestHighLevelClientSearchBodySerializer

  /** The Elasticsearch major every script made from this trait is rendered for (implicit scope of
    * the bridge's conversions, as [[searchBodySerializer]] is): see `PainlessTarget`.
    *
    * Elasticsearch 6.8 hands a query script a `date` doc value as a `JodaCompatibleZonedDateTime`,
    * so a comparison of one with any other date is normalised to UTC first.
    */
  implicit def painlessTarget: PainlessTarget = PainlessTarget(
    RestHighLevelClientSearchBodySerializer.ElasticsearchMajor
  )

  override implicit def singleSearchToJsonQuery(sqlSearch: SingleSearch)(implicit
    timestamp: Long,
    contextType: PainlessContextType = PainlessContextType.Query
  ): String =
    implicitly[ElasticSearchRequest](sqlSearch).query

  // ==========================================================================
  // Single-parse search execution (#228)
  //
  // The typed RestHighLevelClient path parsed every response three times: the
  // client parsed the HTTP response into its typed form (pass 1), the typed
  // form was re-serialized to a JSON String (pass 2) and core re-parsed that
  // String into the Jackson tree the row parser consumes (pass 3). Searches now
  // go through the low-level RestClient and the raw response entity bytes are
  // Jackson-parsed exactly once into the tree core reads — one pass total.
  // ==========================================================================

  /** `/{indices}/{types}/_search` — empty segments are skipped and each segment is percent-encoded,
    * mirroring the high-level client's endpoint building (mapping types are still first-class on
    * 6.x). Commas and wildcards stay raw; date-math characters are encoded.
    */
  private[rest] def searchEndpoint(indices: Seq[String], types: Seq[String]): String = {
    val parts =
      Seq(indices, types)
        .map(_.filter(_.nonEmpty))
        .filter(_.nonEmpty)
        .map(seq => encodePathPart(seq.mkString(",")))
    (parts :+ "_search").mkString("/", "/", "")
  }

  /** Percent-encode one path segment exactly like the high-level client's RequestConverters: the
    * segment is made absolute so a leading `-` or `:` cannot be misread, and any slash a segment
    * carries (date-math rounding, e.g. `<logs-{now/d}>`) is encoded manually since URI treats it as
    * a separator.
    */
  private def encodePathPart(part: String): String =
    new java.net.URI(null, null, null, -1, "/" + part, null, null).getRawPath
      .substring(1)
      .replaceAll("/", "%2F")

  /** Jackson-parse the raw response entity bytes — the single parse of the response. */
  private[rest] def readResponseTree(response: Response): JsonNode =
    mapper.readTree(response.getEntity.getContent)

  /** NDJSON body of a `_msearch` request. Each query body is compacted through a Jackson round-trip
    * so a formatted query cannot break the line-delimited protocol; the header carries the indices
    * (and legacy types when present).
    */
  private[rest] def msearchBody(queries: Seq[ElasticQuery]): String = {
    val body = new StringBuilder
    queries.foreach { q =>
      val header = mapper.createObjectNode()
      val indicesArray = header.putArray("index")
      q.indices.foreach(indicesArray.add)
      if (q.types.nonEmpty) {
        val typesArray = header.putArray("type")
        q.types.foreach(typesArray.add)
      }
      body.append(mapper.writeValueAsString(header)).append('\n')
      body.append(mapper.writeValueAsString(mapper.readTree(q.query))).append('\n')
    }
    body.toString
  }

  private[rest] def msearchRequest(elasticQueries: ElasticQueries): Request = {
    val req = new Request("POST", "/_msearch")
    // Exactly what the typed client sent: UTF-8 bytes with a bare `application/json` content
    // type. ES 6.x answers 406 to "application/x-ndjson; charset=UTF-8" (the charset parameter is
    // not accepted on the NDJSON mime), and the NDJSON endpoints accept the JSON content type for
    // line-delimited bodies on every version.
    req.setEntity(
      new NByteArrayEntity(
        msearchBody(elasticQueries.queries).getBytes(StandardCharsets.UTF_8),
        ContentType.create("application/json")
      )
    )
    req
  }

  private def searchRequest(elasticQuery: ElasticQuery): Request = {
    val req = new Request("POST", searchEndpoint(elasticQuery.indices, elasticQuery.types))
    req.setJsonEntity(elasticQuery.query)
    req
  }

  override private[client] def executeSingleSearch(
    elasticQuery: ElasticQuery
  ): ElasticResult[Option[JsonNode]] =
    executeRestLowLevelAction[Option[JsonNode]](
      operation = "singleSearch",
      index = Some(elasticQuery.indices.mkString(",")),
      retryable = true
    )(
      request = searchRequest(elasticQuery)
    )(
      transformer = response => Some(readResponseTree(response))
    )

  override private[client] def executeMultiSearch(
    elasticQueries: ElasticQueries
  ): ElasticResult[Option[JsonNode]] =
    executeRestLowLevelAction[Option[JsonNode]](
      operation = "multiSearch",
      index = Some(
        elasticQueries.queries
          .flatMap(_.indices)
          .distinct
          .mkString(",")
      ),
      retryable = true
    )(
      request = msearchRequest(elasticQueries)
    )(
      transformer = response => Some(readResponseTree(response))
    )

  override private[client] def executeSingleSearchAsync(
    elasticQuery: ElasticQuery
  )(implicit ec: ExecutionContext): Future[ElasticResult[Option[JsonNode]]] =
    executeAsyncRestLowLevelAction[Option[JsonNode]](
      operation = "executeSingleSearchAsync",
      index = Some(elasticQuery.indices.mkString(",")),
      retryable = true
    )(
      request = searchRequest(elasticQuery)
    )(
      transformer = response => Some(readResponseTree(response))
    )

  override private[client] def executeMultiSearchAsync(
    elasticQueries: ElasticQueries
  )(implicit ec: ExecutionContext): Future[ElasticResult[Option[JsonNode]]] =
    executeAsyncRestLowLevelAction[Option[JsonNode]](
      operation = "executeMultiSearchAsync",
      index = Some(
        elasticQueries.queries
          .flatMap(_.indices)
          .distinct
          .mkString(",")
      ),
      retryable = true
    )(
      request = msearchRequest(elasticQueries)
    )(
      transformer = response => Some(readResponseTree(response))
    )

}

/** Bulk API implementation for RestHighLevelClient
  * @see
  *   [[BulkApi]] for generic API documentation
  */
trait RestHighLevelClientBulkApi extends BulkApi with RestHighLevelClientHelpers {
  _: RestHighLevelClientRefreshApi
    with RestHighLevelClientSettingsApi
    with RestHighLevelClientIndexApi
    with RestHighLevelClientCompanion =>

  override type BulkActionType = DocWriteRequest[_]
  override type BulkResultType = BulkResponse

  override implicit def toBulkElasticAction(a: BulkActionType): BulkElasticAction = {
    new BulkElasticAction {
      override def index: String = a.index
    }
  }

  /** Basic flow for executing a bulk action. This method must be implemented by concrete classes
    * depending on the Elasticsearch version and client used.
    *
    * @param bulkOptions
    *   configuration options
    * @return
    *   Flow transforming bulk actions into results
    */
  override private[client] def bulkFlow(implicit
    bulkOptions: BulkOptions,
    system: ActorSystem
  ): Flow[Seq[BulkActionType], BulkResultType, NotUsed] = {
    val parallelism = Math.max(1, bulkOptions.balance)
    Flow[Seq[BulkActionType]]
      .named("bulk")
      .mapAsyncUnordered[R](parallelism) { items =>
        val request = new BulkRequest(bulkOptions.defaultIndex, bulkOptions.defaultType)
        items.foreach(request.add)
        val promise: Promise[R] = Promise[R]()
        apply().bulkAsync(
          request,
          RequestOptions.DEFAULT,
          new ActionListener[BulkResponse] {
            override def onResponse(response: BulkResponse): Unit = {
              // not `buildFailureMessage`, which holds a line for each row left
              val failed = response.getItems.iterator.filter(hasFailed).take(10).toList
              if (failed.nonEmpty) {
                val errorMessages = failed
                  .map(i => s"(${i.getIndex}, ${i.getId}) -> ${i.getFailureMessage}")
                  .mkString(", ")
                logger.error(s"Bulk operation failed for items: $errorMessages")
              } else {
                logger.info(s"Bulk operation succeeded with ${response.getItems.length} items.")
              }
              promise.success(response)
            }

            override def onFailure(e: Exception): Unit = {
              logger.error("Bulk operation failed", e)
              promise.failure(e)
            }
          }
        )
        promise.future
      }
  }

  private def hasFailed(item: BulkItemResponse): Boolean =
    item.isFailed && !BulkErrorAnalyzer
      .isRowLeft(item.getOpType == DocWriteRequest.OpType.CREATE, item.status().getStatus)

  /** Convert a BulkResultType into individual results. This method must extract the successes and
    * failures from the ES response.
    *
    * @param result
    *   raw result from the bulk
    * @return
    *   sequence of Right(id) for success or Left(failed) for failure, in the order of the batch
    */
  override private[client] def extractBulkResults(
    result: BulkResultType,
    originalBatch: Seq[BulkItem]
  ): Seq[Either[FailedDocument, SuccessfulDocument]] = {
    // no results at all
    if (
      originalBatch.nonEmpty &&
      (result == null || (result.getItems == null || result.getItems.isEmpty))
    ) {
      logger.error("Bulk result is null or has no items")
      return originalBatch.map { item =>
        Left(
          FailedDocument(
            id = item.id.getOrElse("unknown"),
            index = item.index,
            document = item.document,
            error = BulkError(
              message = "Null bulk result",
              `type` = "internal_error",
              status = 500
            ),
            retryable = false
          )
        )
      }
    }

    val results: Seq[Either[FailedDocument, SuccessfulDocument]] =
      result.getItems.toSeq.zipWithIndex.map { case (item, position) =>
        if (!item.isFailed)
          accepted(
            originalBatch,
            position,
            item.getIndex,
            item.getId,
            noop = item.getResponse[DocWriteResponse].getResult == DocWriteResponse.Result.NOOP
          )
        else {
          val failure = item.getFailure
          val statusCode = item.status().getStatus
          val errorType = Option(failure.getType).getOrElse("unknown")
          val errorReason = Option(failure.getMessage).getOrElse("Unknown error")

          val itemId = item.getId
          val itemIndex = item.getIndex

          val originalItemOpt = itemAt(originalBatch, position, itemIndex, itemId)

          // Determine if the error is retryable
          val isRetryable =
            originalItemOpt.isDefined && (BulkErrorAnalyzer.isRetryable(statusCode) ||
            BulkErrorAnalyzer.isRetryableByType(errorType))

          val originalItem = originalItemOpt.getOrElse(
            BulkItem(
              index = itemIndex,
              id = Some(itemId),
              document = "",
              parent = None,
              action = item.getOpType match {
                case DocWriteRequest.OpType.INDEX  => BulkAction.INDEX
                case DocWriteRequest.OpType.CREATE => BulkAction.CREATE
                case DocWriteRequest.OpType.UPDATE => BulkAction.UPDATE
                case DocWriteRequest.OpType.DELETE => BulkAction.DELETE
              }
            )
          )

          Left(
            FailedDocument(
              id = originalItem.id.getOrElse("unknown"),
              index = originalItem.index,
              document = originalItem.document,
              error = BulkError(
                message = errorReason,
                `type` = errorType,
                status = statusCode
              ),
              retryable = isRetryable
            )
          )
        }
      }

    // if no individual results but overall failure, mark all as failed
    if (results.isEmpty && originalBatch.nonEmpty) {
      val statusCode = result.status().getStatus
      val errorString = result.buildFailureMessage()
      logger.error(s"Bulk operation completed with errors: $errorString")
      val bulkError =
        BulkError(
          message = errorString,
          `type` = "unknown",
          status = statusCode
        )
      return originalBatch.map { item =>
        Left(
          FailedDocument(
            id = item.id.getOrElse("unknown"),
            index = item.index,
            document = item.document,
            error = bulkError,
            retryable = BulkErrorAnalyzer.isRetryable(statusCode)
          )
        )
      }
    }

    results
  }

  override def toBulkAction(bulkItem: BulkItem): A = {
    import bulkItem._
    val request = action match {
      case BulkAction.UPDATE =>
        val r = new UpdateRequest(bulkItem.index, null, if (id.isEmpty) null else id.get)
          .doc(document, XContentType.JSON)
          .docAsUpsert(true)
        parent.foreach(r.parent)
        r
      case BulkAction.CREATE =>
        val r = new IndexRequest(bulkItem.index)
          .source(document, XContentType.JSON)
          .id(idToCreate(id, _.nonEmpty))
          .create(true)
        parent.foreach(r.parent)
        r
      case BulkAction.CREATE_AT =>
        val r = new UpdateRequest(bulkItem.index, null, id.orNull)
          .doc("{}", XContentType.JSON)
          .upsert(document, XContentType.JSON)
        parent.foreach(r.parent)
        r
      case BulkAction.DELETE =>
        val r = new DeleteRequest(bulkItem.index).id(id.getOrElse("_all"))
        parent.foreach(r.parent)
        r
      case _ =>
        val r = new IndexRequest(bulkItem.index).source(document, XContentType.JSON)
        id.foreach(r.id)
        parent.foreach(r.parent)
        r
    }
    request
  }

  /** Conversion BulkActionType -> BulkItem */
  override private[client] def actionToBulkItem(action: BulkActionType): BulkItem = {
    action match {
      case req: IndexRequest =>
        BulkItem(
          index = req.index(),
          id = Option(req.id()),
          document = req.source().utf8ToString(),
          parent = Option(req.parent()),
          action =
            if (req.opType() == DocWriteRequest.OpType.CREATE) BulkAction.CREATE
            else BulkAction.INDEX
        )
      case req: UpdateRequest =>
        // only a CREATE_AT holds its row there
        val created = Option(req.upsertRequest())
        BulkItem(
          index = req.index(),
          id = Option(req.id()),
          document = created.getOrElse(req.doc()).source().utf8ToString(),
          parent = Option(req.parent()),
          action = if (created.isDefined) BulkAction.CREATE_AT else BulkAction.UPDATE
        )
      case req: DeleteRequest =>
        BulkItem(
          index = req.index(),
          id = Option(req.id()),
          document = "",
          parent = Option(req.parent()),
          action = BulkAction.DELETE
        )
      case _ =>
        throw new IllegalArgumentException(
          s"Unsupported BulkActionType: ${action.getClass.getName}"
        )
    }
  }

}

/** Scroll API implementation for RestHighLevelClient
  * @see
  *   [[ScrollApi]] for generic API documentation
  */
trait RestHighLevelClientScrollApi extends ScrollApi with RestHighLevelClientHelpers {
  _: RestHighLevelClientVersionApi
    with RestHighLevelClientSearchApi
    with RestHighLevelClientSettingsApi
    with RestHighLevelClientCompanion =>

  // ==========================================================================
  // Single-parse paging (#228)
  //
  // Every page used to be processed three times: the RestHighLevelClient
  // parsed the HTTP response into its typed form, `response.toString`
  // re-serialized that form via XContent, and core `parseResponse` re-parsed
  // the string into the Jackson tree the row parser consumes. Pages now go
  // through the low-level RestClient and the raw response entity bytes are
  // Jackson-parsed exactly once — the typed request builders still build the
  // request body, only the response side changed.
  // ==========================================================================

  /** Execute a paging request through the low-level client and Jackson-parse the raw response
    * entity bytes once.
    *
    * Error statuses surface as [[org.elasticsearch.client.ResponseException]] — an `IOException`,
    * which `retryWithBackoff` would retry. The typed path never retried an error status
    * (`ElasticsearchStatusException` is not retriable), so permanent client errors (4xx except
    * 408/429) fail fast, as [[pageRejection]]: Elasticsearch's status and reason; retrying
    * 408/429/5xx is a deliberate resilience gain on transient cluster conditions.
    */
  private def executeSearchPage(request: Request): JsonNode =
    try {
      readResponseTree(apply().getLowLevelClient.performRequest(request))
    } catch {
      case ex: org.elasticsearch.client.ResponseException if isNonRetriable4xx(ex) =>
        throw pageRejection(ex)
    }

  /** Convert a hit's `sort` array into the values fed back as `search_after` on the next page. */
  private def sortValuesOf(sortNode: JsonNode): Array[AnyRef] =
    sortNode
      .elements()
      .asScala
      .map { value =>
        val converted: AnyRef =
          if (value.isTextual) value.textValue()
          else if (value.isNumber) value.numberValue()
          else if (value.isBoolean) java.lang.Boolean.valueOf(value.booleanValue())
          else if (value.isNull) null
          else
            // sort values are scalars by contract; a container would corrupt the cursor
            throw new IllegalStateException(
              s"Unsupported search_after sort value of type ${value.getNodeType}: $value"
            )
        converted
      }
      .toArray

  private def scrollContinuationRequest(scrollId: String, keepAlive: String): Request = {
    val body = mapper.createObjectNode()
    body.put("scroll", keepAlive)
    body.put("scroll_id", scrollId)
    val request = new Request("POST", "/_search/scroll")
    request.setJsonEntity(mapper.writeValueAsString(body))
    request
  }

  /** Classic scroll (works for both hits and aggregations)
    */
  override private[client] def scrollClassic(
    elasticQuery: ElasticQuery,
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, SQLAggregation],
    config: ScrollConfig
  )(implicit
    system: ActorSystem,
    context: ConversionContext
  ): Source[ListMap[String, Any], NotUsed] = {
    implicit val ec: ExecutionContext = system.dispatcher
    Source
      .unfoldAsync[Option[String], Seq[ListMap[String, Any]]](None) { scrollIdOpt =>
        retryWithBackoff(config.retryConfig) {
          Future {
            scrollIdOpt match {
              case None =>
                // Initial search with scroll
                logger.info(
                  s"Starting classic scroll on indices: ${elasticQuery.indices.mkString(", ")}"
                )

                val query = elasticQuery.query
                // Create a parser for the query
                val xContentParser = XContentType.JSON
                  .xContent()
                  .createParser(
                    namedXContentRegistry,
                    DeprecationHandler.THROW_UNSUPPORTED_OPERATION,
                    query
                  )
                val sourceBuilder =
                  SearchSourceBuilder.fromXContent(xContentParser).size(config.scrollSize)

                // Validate the keep-alive eagerly, exactly as the typed request builder did
                TimeValue.parseTimeValue(config.keepAlive, "scroll_timeout")

                val request =
                  new Request("POST", searchEndpoint(elasticQuery.indices, elasticQuery.types))
                request.addParameter("scroll", config.keepAlive)
                request.setJsonEntity(Strings.toString(sourceBuilder))

                val tree = executeSearchPage(request)

                val scrollId = tree.path("_scroll_id").textValue()

                failedShardsPage("Initial scroll failed", tree)(new IOException(_)).foreach { ex =>
                  // the failed request still created a server-side scroll context — release it
                  Option(scrollId).foreach(clearScroll)
                  throw ex
                }

                if (scrollId == null) {
                  throw new IllegalStateException("Scroll ID is null in response")
                }

                val rawHits = tree.path("hits").path("hits").size()

                try {
                  // Extract both hits AND aggregations
                  val results =
                    extractAllResults(
                      tree,
                      fieldAliases,
                      aggregations,
                      config.retainDocumentId
                    )

                  logger.info(
                    s"Initial scroll returned ${results.size} results, scrollId: $scrollId"
                  )

                  // End of stream is decided on the RAW page (#241): a page that carried hits but
                  // produced no rows is a silent drop and must fail the stream, not end it.
                  if (endOfScrollPage(results.size, rawHits, s"Initial scroll page [$scrollId]")) {
                    // nothing left to read — release the context we just opened
                    clearScroll(scrollId)
                    None
                  } else {
                    Some((Some(scrollId), results))
                  }
                } catch {
                  case ex: Throwable =>
                    // `scrollIdOpt` is still None on the first page, so the stream-level recovery
                    // below cannot release the context opened just above (AD-S1-2)
                    clearScroll(scrollId)
                    throw ex
                }

              case Some(scrollId) =>
                // Subsequent scroll requests
                logger.debug(s"Fetching next scroll batch (scrollId: $scrollId)")

                val tree =
                  executeSearchPage(scrollContinuationRequest(scrollId, config.keepAlive))

                failedShardsPage("Scroll continuation failed", tree)(new IllegalStateException(_))
                  .foreach { ex =>
                    // the cursor is spent: a retry against a cleared context can only 404, and
                    // re-polling a scroll cursor skips rows — fail without retrying
                    clearScroll(scrollId)
                    throw ex
                  }

                val newScrollId = tree.path("_scroll_id").textValue()
                val rawHits = tree.path("hits").path("hits").size()

                try {
                  val results =
                    extractAllResults(
                      tree,
                      fieldAliases,
                      aggregations,
                      config.retainDocumentId
                    )

                  logger.debug(s"Scroll returned ${results.size} results")

                  if (endOfScrollPage(results.size, rawHits, s"Scroll page [$scrollId]")) {
                    clearScroll(scrollId)
                    None
                  } else {
                    Some((Some(newScrollId), results))
                  }
                } catch {
                  case ex: Throwable =>
                    // the cursor already advanced: the stream-level recovery below only releases
                    // the spent `scrollId`, so release the new one here too (AD-S1-2)
                    Option(newScrollId).filter(_ != scrollId).foreach(clearScroll)
                    throw ex
                }
            }
          }
        }(system, logger).recoverWith { case ex: Exception =>
          logger.error(s"Scroll failed after retries: ${ex.getMessage}", ex)
          scrollIdOpt.foreach(clearScroll)
          // fail the stream instead of ending it: ending here would surface a silently
          // truncated result set as a SUCCESSFUL result (#228 review; same defect class as
          // #209/#224)
          Future.failed(ex)
        }
      }
      .mapConcat(identity)
  }

  /** The `_id` sort that `search_after` pages on when the statement has no sort, and its
    * tie-breaker otherwise. On Elasticsearch 6, an index created without any mapping has no type,
    * hence no `_id` field to sort on: without `unmapped_type` every shard of such an index fails
    * the page. `_id` is mapped in every other index, where the key changes nothing.
    */
  private[this] def idSort: FieldSortBuilder =
    new FieldSortBuilder("_id").order(SortOrder.ASC).unmappedType("keyword")

  /** Search After (only for hits, more efficient)
    * @note
    *   Uses Array[Object] for searchAfter values to match RestHighLevelClient API
    */
  override private[client] def searchAfter(
    elasticQuery: ElasticQuery,
    fieldAliases: ListMap[String, String],
    config: ScrollConfig,
    hasSorts: Boolean = false
  )(implicit
    system: ActorSystem,
    context: ConversionContext
  ): Source[ListMap[String, Any], NotUsed] = {
    implicit val ec: ExecutionContext = system.dispatcher
    Source
      .unfoldAsync[Option[Array[Object]], Seq[ListMap[String, Any]]](None) { searchAfterOpt =>
        retryWithBackoff(config.retryConfig) {
          Future {
            searchAfterOpt match {
              case None =>
                logger.info(
                  s"Starting search_after on indices: ${elasticQuery.indices.mkString(", ")}"
                )
              case Some(values) =>
                logger.debug(s"Fetching next search_after batch (after: ${if (values.length > 3)
                  s"[${values.take(3).mkString(", ")}...]"
                else values.mkString(", ")})")
            }

            val query = elasticQuery.query
            // Create a parser for the query
            val xContentParser = XContentType.JSON
              .xContent()
              .createParser(
                namedXContentRegistry,
                DeprecationHandler.THROW_UNSUPPORTED_OPERATION,
                query
              )
            val sourceBuilder =
              SearchSourceBuilder.fromXContent(xContentParser).size(config.scrollSize)

            // Check if sorts already exist in the query
            if (!hasSorts && sourceBuilder.sorts() == null) {
              logger.warn(
                "No sort fields in query for search_after, adding default _id sort. " +
                "This may lead to inconsistent results if documents are updated during scroll."
              )
              sourceBuilder.sort(idSort)
            } else if (hasSorts && sourceBuilder.sorts() != null) {
              // Sorts already present, check that a tie-breaker exists
              val hasIdSort = sourceBuilder.sorts().asScala.exists { sortBuilder =>
                sortBuilder match {
                  case fieldSort: FieldSortBuilder =>
                    fieldSort.getFieldName == "_id"
                  case _ =>
                    false
                }
              }
              if (!hasIdSort) {
                // Add _id as tie-breaker
                logger.debug("Adding _id as tie-breaker to existing sorts")
                sourceBuilder.sort(idSort)
              }
            }

            // Add search_after if available
            searchAfterOpt.foreach { searchAfter =>
              sourceBuilder.searchAfter(searchAfter)
            }

            // Execute the search (single parse #228: the raw response bytes are Jackson-parsed
            // once; a non-OK status surfaces as a ResponseException)
            val request =
              new Request("POST", searchEndpoint(elasticQuery.indices, elasticQuery.types))
            request.setJsonEntity(Strings.toString(sourceBuilder))

            val tree = executeSearchPage(request)

            failedShardsPage("Search after failed", tree)(new IOException(_))
              .foreach(ex => throw ex)

            // Extract ONLY hits (no aggregations for search_after)
            val hits = extractHitsOnly(tree, fieldAliases, config.retainDocumentId)

            val hitsArray = tree.path("hits").path("hits")

            // End of stream is decided on the RAW page (#241), never on the converted rows
            if (endOfScrollPage(hits.size, hitsArray.size(), "search_after page")) {
              None
            } else {
              val lastHit = hitsArray.get(hitsArray.size() - 1)
              val lastSort = lastHit.path("sort")
              if (!lastSort.isArray || lastSort.size() == 0) {
                // paging on without a cursor would refetch the same page forever
                throw new IllegalStateException(
                  "search_after page returned hits without sort values — cannot continue paging"
                )
              }
              val nextSearchAfter = Some(sortValuesOf(lastSort))

              logger.debug(
                s"Retrieved ${hits.size} hits, next search_after: ${nextSearchAfter
                  .map(arr =>
                    if (arr.length > 3) s"[${arr.take(3).mkString(", ")}...]"
                    else arr.mkString(", ")
                  )
                  .getOrElse("None")}"
              )

              Some((nextSearchAfter, hits))
            }
          }
        }(system, logger).recoverWith { case ex: Exception =>
          logger.error(s"Search after failed after retries: ${ex.getMessage}", ex)
          Future.failed(ex)
        }
      }
      .mapConcat(identity)
  }

  override private[client] def pitSearchAfter(
    elasticQuery: ElasticQuery,
    fieldAliases: ListMap[String, String],
    config: ScrollConfig,
    hasSorts: Boolean
  )(implicit
    system: ActorSystem,
    context: ConversionContext
  ): Source[ListMap[String, Any], NotUsed] =
    throw new NotImplementedError("PIT search after not implemented for Elasticsearch 6")

  /** Extract ALL results: hits + aggregations This is crucial for queries with aggregations
    *
    * A parse failure FAILS the page (non-retriable `IllegalStateException`): returning an empty
    * page here used to read as "end of stream" and surfaced a silently truncated result as a
    * success (#241/#217, same defect class as #228 / #209 / #224).
    */
  private[client] def extractAllResults(
    json: JsonNode,
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, SQLAggregation],
    retainDocumentId: Boolean
  )(implicit context: ConversionContext): Seq[ListMap[String, Any]] = {
    parseSingleSearchResponse(
      json,
      fieldAliases,
      aggregations.map(kv => kv._1 -> implicitly[ClientAggregation](kv._2)),
      retainDocumentId = retainDocumentId
    ) match {
      case Success(rows) =>
        logger.debug(s"Parsed ${rows.size} rows from response")
        rows
      case Failure(ex) =>
        throw new IllegalStateException(s"Failed to parse scroll page: ${ex.getMessage}", ex)
    }
  }

  /** Extract ONLY hits (for search_after optimization)
    *
    * A parse failure FAILS the page (non-retriable `IllegalStateException`) — see
    * [[extractAllResults]]. ES 6 has no PIT, so this is the only deep-paging alternative to the
    * classic scroll on this client.
    */
  private[client] def extractHitsOnly(
    json: JsonNode,
    fieldAliases: ListMap[String, String],
    retainDocumentId: Boolean
  )(implicit context: ConversionContext): Seq[ListMap[String, Any]] = {
    parseSingleSearchResponse(
      json,
      fieldAliases,
      ListMap.empty,
      retainDocumentId = retainDocumentId
    ) match {
      case Success(rows) => rows
      case Failure(ex) =>
        throw new IllegalStateException(
          s"Failed to parse search_after page: ${ex.getMessage}",
          ex
        )
    }
  }

  private def clearScroll(scrollId: String): Unit = {
    Try {
      logger.debug(s"Clearing scroll: $scrollId")
      val clearScrollRequest = new ClearScrollRequest()
      clearScrollRequest.addScrollId(scrollId)
      apply().clearScroll(clearScrollRequest, RequestOptions.DEFAULT)
    }.recover { case ex: Exception =>
      logger.warn(s"Failed to clear scroll $scrollId: ${ex.getMessage}")
    }
  }
}

trait RestHighLevelClientPipelineApi extends PipelineApi with RestHighLevelClientHelpers {
  _: RestHighLevelClientVersionApi with RestHighLevelClientCompanion =>

  override private[client] def executeCreatePipeline(
    pipelineName: String,
    pipelineDefinition: String
  ): ElasticResult[Boolean] =
    executeRestBooleanAction[PutPipelineRequest, AcknowledgedResponse](
      operation = "createPipeline",
      retryable = false
    )(
      request = new PutPipelineRequest(
        pipelineName,
        new BytesArray(pipelineDefinition),
        XContentType.JSON
      )
    )(
      executor = req => apply().ingest().putPipeline(req, RequestOptions.DEFAULT)
    )

  override private[client] def executeDeletePipeline(
    pipelineName: String,
    ifExists: Boolean
  ): ElasticResult[Boolean] = {
    executeRestBooleanAction[DeletePipelineRequest, AcknowledgedResponse](
      operation = "deletePipeline",
      retryable = false
    )(
      request = new DeletePipelineRequest(pipelineName)
    )(
      executor = req => apply().ingest().deletePipeline(req, RequestOptions.DEFAULT)
    )
  }

  override private[client] def executeGetPipeline(
    pipelineName: String
  ): ElasticResult[Option[String]] = {
    executeRestAction[GetPipelineRequest, GetPipelineResponse, Option[String]](
      operation = "getPipeline",
      retryable = true
    )(
      request = new GetPipelineRequest(pipelineName)
    )(
      executor = req => apply().ingest().getPipeline(req, RequestOptions.DEFAULT)
    )(
      transformer = resp => {
        val pipelines = resp.pipelines().asScala
        if (pipelines.nonEmpty) {
          val pipeline = pipelines.head
          val config = pipeline.getConfigAsMap
          Some(mapper.writeValueAsString(config))
        } else {
          None
        }
      }
    )
  }

  override private[client] def executeListPipelines(): ElasticResult[Map[String, String]] = {
    executeRestAction[GetPipelineRequest, GetPipelineResponse, Map[String, String]](
      operation = "listPipelines",
      retryable = true
    )(
      request = new GetPipelineRequest()
    )(
      executor = req => apply().ingest().getPipeline(req, RequestOptions.DEFAULT)
    )(
      transformer = resp => {
        resp
          .pipelines()
          .asScala
          .map { pipeline =>
            val config = pipeline.getConfigAsMap
            pipeline.getId -> mapper.writeValueAsString(config)
          }
          .toMap
      }
    )
  }
}

trait RestHighLevelClientTemplateApi extends TemplateApi with RestHighLevelClientHelpers {
  _: RestHighLevelClientVersionApi with RestHighLevelClientCompanion =>

  // ==================== COMPOSABLE TEMPLATES (ES 7.8+) ====================

  override private[client] def executeCreateComposableTemplate(
    templateName: String,
    templateDefinition: String
  ): ElasticResult[Boolean] = ElasticSuccess(false)

  override private[client] def executeDeleteComposableTemplate(
    templateName: String,
    ifExists: Boolean
  ): ElasticResult[Boolean] = ElasticSuccess(false)

  override private[client] def executeGetComposableTemplate(
    templateName: String
  ): ElasticResult[Option[String]] = ElasticSuccess(None)

  override private[client] def executeListComposableTemplates()
    : ElasticResult[Map[String, String]] = ElasticSuccess(Map.empty[String, String])

  override private[client] def executeComposableTemplateExists(
    templateName: String
  ): ElasticResult[Boolean] = ElasticSuccess(false)

  // ==================== LEGACY TEMPLATES ====================

  override private[client] def executeCreateLegacyTemplate(
    templateName: String,
    templateDefinition: String
  ): ElasticResult[Boolean] = {
    executeRestBooleanAction[PutIndexTemplateRequest, AcknowledgedResponse](
      operation = "createTemplate",
      retryable = false
    )(
      request = {
        val req = new PutIndexTemplateRequest(templateName)
        req.source(new BytesArray(templateDefinition), XContentType.JSON)
        req
      }
    )(
      executor = req => apply().indices().putTemplate(req, RequestOptions.DEFAULT)
    )
  }

  override private[client] def executeDeleteLegacyTemplate(
    templateName: String,
    ifExists: Boolean
  ): ElasticResult[Boolean] = {
    if (ifExists) {
      executeLegacyTemplateExists(templateName) match {
        case ElasticSuccess(exists) =>
          if (!exists) {
            logger.debug(s"Legacy template '$templateName' does not exist, skipping deletion")
            return ElasticSuccess(false)
          }
        case failure @ ElasticFailure(_) =>
          return failure
      }
    }
    executeRestBooleanAction[DeleteIndexTemplateRequest, AcknowledgedResponse](
      operation = "deleteTemplate",
      retryable = false
    )(
      request = new DeleteIndexTemplateRequest(templateName)
    )(
      executor = req => apply().indices().deleteTemplate(req, RequestOptions.DEFAULT)
    )
  }

  override private[client] def executeGetLegacyTemplate(
    templateName: String
  ): ElasticResult[Option[String]] = {
    executeRestAction[GetIndexTemplatesRequest, GetIndexTemplatesResponse, Option[String]](
      operation = "getTemplate",
      retryable = true
    )(
      request = new GetIndexTemplatesRequest(templateName)
    )(
      executor = req => apply().indices().getIndexTemplate(req, RequestOptions.DEFAULT)
    )(
      transformer = resp => {
        val templates = resp.getIndexTemplates.asScala
        if (templates.nonEmpty) {
          val template = templates.head
          Some(legacyTemplateToJson(template))
        } else {
          None
        }
      }
    )
  }

  override private[client] def executeListLegacyTemplates(): ElasticResult[Map[String, String]] = {
    executeRestAction[GetIndexTemplatesRequest, GetIndexTemplatesResponse, Map[String, String]](
      operation = "listTemplates",
      retryable = true
    )(
      request = new GetIndexTemplatesRequest("*")
    )(
      executor = req => apply().indices().getIndexTemplate(req, RequestOptions.DEFAULT)
    )(
      transformer = resp => {
        resp.getIndexTemplates.asScala.map { template =>
          template.name() -> legacyTemplateToJson(template)
        }.toMap
      }
    )
  }

  override private[client] def executeLegacyTemplateExists(
    templateName: String
  ): ElasticResult[Boolean] = {
    executeRestAction[IndexTemplatesExistRequest, Boolean, Boolean](
      operation = "existsTemplate",
      retryable = false
    )(
      request = new IndexTemplatesExistRequest(templateName)
    )(
      executor = req => apply().indices().existsTemplate(req, RequestOptions.DEFAULT)
    )(response => response)
  }

  // ==================== CONVERSION HELPERS ====================

  private def legacyTemplateToJson(template: IndexTemplateMetaData): String = {

    val root = mapper.createObjectNode()

    // index_patterns
    val patternsArray = mapper.createArrayNode()
    template.patterns().asScala.foreach(patternsArray.add)
    root.set("index_patterns", patternsArray)

    // order
    root.put("order", template.order())

    // version
    if (template.version() != null) {
      root.put("version", template.version())
    }

    // settings
    if (template.settings() != null && !template.settings().isEmpty) {
      val settingsNode = mapper.createObjectNode()
      template.settings().keySet().asScala.foreach { key =>
        val value = template.settings().get(key)
        if (value != null) {
          settingsNode.put(key, value)
        }
      }
      root.set("settings", settingsNode)
    }

    // mappings
    if (template.mappings() != null && template.mappings().source().string().nonEmpty) {
      try {
        val mappingsNode = mapper.readTree(template.mappings().source().string())
        root.set("mappings", mappingsNode)
      } catch {
        case e: Exception =>
          logger.warn(s"Failed to parse mappings: ${e.getMessage}")
      }
    }

    // aliases
    if (template.aliases() != null && !template.aliases().isEmpty) {
      val aliasesNode = mapper.createObjectNode()

      template.aliases().keysIt().asScala.foreach { aliasName =>
        // Type explicite pour éviter l'inférence vers Nothing$
        val aliasObjectNode: ObjectNode =
          try {
            val aliasMetadata = template.aliases().get(aliasName)

            // Convert AliasMetadata to JSON
            val aliasJson = convertAliasMetadataToJson(aliasMetadata)

            // Parse and validate
            val parsedAlias = mapper.readTree(aliasJson)

            if (parsedAlias.isInstanceOf[ObjectNode]) {
              parsedAlias.asInstanceOf[ObjectNode].get(aliasName) match {
                case objNode: ObjectNode => objNode
                case _ =>
                  logger.debug(
                    s"Alias '$aliasName' does not contain an object node, creating empty object"
                  )
                  mapper.createObjectNode()
              }
            } else {
              logger.debug(
                s"Alias '$aliasName' is not an ObjectNode (type: ${parsedAlias.getClass.getName}), creating empty object"
              )
              mapper.createObjectNode()
            }

          } catch {
            case e: Exception =>
              logger.warn(s"Failed to process alias '$aliasName': ${e.getMessage}", e)
              mapper.createObjectNode()
          }

        // Set with explicit type
        aliasesNode.set[ObjectNode](aliasName, aliasObjectNode)
      }

      root.set("aliases", aliasesNode)
    }

    mapper.writeValueAsString(root)
  }

  /** Convert AliasMetadata to JSON string
    *
    * @param aliasMetadata
    *   the alias metadata
    * @return
    *   JSON string representation
    */
  private def convertAliasMetadataToJson(
    aliasMetadata: AliasMetaData
  ): String = {
    try {
      import org.elasticsearch.common.xcontent.{XContentFactory, ToXContent}

      val builder = XContentFactory.jsonBuilder()
      builder.startObject()
      aliasMetadata.toXContent(builder, ToXContent.EMPTY_PARAMS)
      builder.endObject()
      builder.close()

      org.elasticsearch.common.Strings.toString(builder)

    } catch {
      case e: Exception =>
        logger.warn(s"Failed to convert AliasMetadata to JSON: ${e.getMessage}", e)
        "{}"
    }
  }
}

// ==================== ENRICH POLICY API IMPLEMENTATION FOR REST HIGH LEVEL CLIENT ====================
trait RestHighLevelClientEnrichPolicyApi extends EnrichPolicyApi with RestHighLevelClientHelpers {
  _: RestHighLevelClientVersionApi with RestHighLevelClientCompanion =>

  override private[client] def executeCreateEnrichPolicy(
    policy: EnrichPolicy
  ): result.ElasticResult[Boolean] =
    ElasticFailure(
      result.ElasticError(
        message = "Enrich policy creation not implemented for Rest client",
        operation = Some("CreateEnrichPolicy"),
        statusCode = Some(501)
      )
    )

  override private[client] def executeDeleteEnrichPolicy(
    policyName: String
  ): result.ElasticResult[Boolean] =
    ElasticFailure(
      result.ElasticError(
        message = "Enrich policy deletion not implemented for Rest client",
        operation = Some("DeleteEnrichPolicy"),
        statusCode = Some(501)
      )
    )

  override private[client] def executeExecuteEnrichPolicy(
    policyName: String
  ): ElasticResult[EnrichPolicyTask] =
    ElasticFailure(
      result.ElasticError(
        message = "Enrich policy execution not implemented for Rest client",
        operation = Some("ExecuteEnrichPolicy"),
        statusCode = Some(501)
      )
    )

  override private[client] def executeGetEnrichPolicy(
    policyName: String
  ): ElasticResult[Option[EnrichPolicy]] =
    ElasticFailure(
      result.ElasticError(
        message = "Get enrich policy not implemented for Rest client",
        operation = Some("GetEnrichPolicy"),
        statusCode = Some(501)
      )
    )

  override private[client] def executeListEnrichPolicies(): ElasticResult[Seq[EnrichPolicy]] =
    ElasticFailure(
      result.ElasticError(
        message = "List enrich policies not implemented for Rest client",
        operation = Some("ListEnrichPolicies"),
        statusCode = Some(501)
      )
    )
}

// ==================== TRANSFORM API IMPLEMENTATION FOR REST HIGH LEVEL CLIENT ====================

trait RestHighLevelClientTransformApi extends TransformApi with RestHighLevelClientHelpers {
  _: RestHighLevelClientVersionApi with RestHighLevelClientCompanion =>

  override private[client] def executeCreateTransform(
    config: TransformConfig,
    start: Boolean
  ): result.ElasticResult[Boolean] =
    result.ElasticFailure(
      result.ElasticError(
        message = "Transform creation not implemented for Rest client",
        operation = Some("CreateTransform"),
        statusCode = Some(501)
      )
    )

  override private[client] def executeDeleteTransform(
    transformId: String,
    force: Boolean
  ): result.ElasticResult[Boolean] =
    result.ElasticFailure(
      result.ElasticError(
        message = "Transform deletion not implemented for Rest client",
        operation = Some("DeleteTransform"),
        statusCode = Some(501)
      )
    )

  override private[client] def executeStartTransform(
    transformId: String
  ): result.ElasticResult[Boolean] =
    result.ElasticFailure(
      result.ElasticError(
        message = "Transform start not implemented for Rest client",
        operation = Some("StartTransform"),
        statusCode = Some(501)
      )
    )

  override private[client] def executeStopTransform(
    transformId: String,
    force: Boolean,
    waitForCompletion: Boolean
  ): result.ElasticResult[Boolean] =
    result.ElasticFailure(
      result.ElasticError(
        message = "Transform stop not implemented for Rest client",
        operation = Some("StopTransform"),
        statusCode = Some(501)
      )
    )

  override private[client] def executeGetTransformStats(
    transformId: String
  ): result.ElasticResult[Option[TransformStats]] =
    result.ElasticFailure(
      result.ElasticError(
        message = "Get Transform stats not implemented for Rest client",
        operation = Some("GetTransformStats"),
        statusCode = Some(501)
      )
    )

  override private[client] def executeScheduleTransformNow(
    transformId: String
  ): ElasticResult[Boolean] =
    result.ElasticFailure(
      result.ElasticError(
        message = "Transform schedule now not implemented for Rest client",
        operation = Some("ScheduleNow"),
        statusCode = Some(501)
      )
    )
}

// ==================== WATCHER API IMPLEMENTATION FOR REST HIGH LEVEL CLIENT ====================

trait RestHighLevelClientWatcherApi extends WatcherApi with RestHighLevelClientHelpers {
  _: RestHighLevelClientVersionApi with RestHighLevelClientCompanion =>

  override private[client] def executeCreateWatcher(
    watcher: Watcher,
    active: Boolean
  ): result.ElasticResult[Boolean] =
    executeRestAction[PutWatchRequest, PutWatchResponse, Boolean](
      operation = "createWatcher",
      index = None,
      retryable = false
    )(
      request = {
        implicit val timestamp: Long = System.currentTimeMillis()
        val json = watcher
          .copy(actions = watcher.actions.map { case (name, action) =>
            name -> (action match {
              case l: LoggingAction =>
                l.copy(foreach = None, limit = None)
              case w: WebhookAction =>
                w.copy(foreach = None, limit = None)
              case other => other
            })
          })
          .node
        logger.info(s"Creating Watcher ${watcher.id} :\n${sanitizeWatcherJson(json)}")
        val req = new PutWatchRequest(
          watcher.id,
          new BytesArray(json),
          XContentType.JSON
        )
        req.setActive(active)
        req
      }
    )(
      executor = req => apply().watcher().putWatch(req, RequestOptions.DEFAULT)
    )(
      transformer = resp => resp.isCreated
    )

  override private[client] def executeDeleteWatcher(id: JSONQuery): ElasticResult[Boolean] =
    executeRestAction[DeleteWatchRequest, DeleteWatchResponse, Boolean](
      operation = "deleteWatcher",
      index = None,
      retryable = false
    )(
      request = new DeleteWatchRequest(id)
    )(
      executor = req => apply().watcher().deleteWatch(req, RequestOptions.DEFAULT)
    )(
      transformer = resp => resp.isFound
    )

  override private[client] def executeGetWatcherStatus(
    id: String
  ): result.ElasticResult[Option[WatcherStatus]] =
    executeRestAction[GetWatchRequest, GetWatchResponse, Option[WatcherStatus]](
      operation = "getWatcher",
      index = None,
      retryable = true
    )(
      request = new GetWatchRequest(id)
    )(
      executor = req => apply().watcher().getWatch(req, RequestOptions.DEFAULT)
    )(
      transformer = resp => {
        if (resp.isFound) {
          // extract interval
          val watchNode: JsonNode = resp.getSource.utf8ToString()
          val interval: Option[TransformTimeInterval] = {
            val triggerNode = watchNode.get("trigger")
            if (triggerNode.has("schedule")) {
              val scheduleNode = triggerNode.get("schedule")
              if (scheduleNode.has("cron")) {
                val cron = scheduleNode.get("cron").asText()
                logger.info(s"Watcher $id has cron schedule: $cron")
                CronIntervalCalculator.validateAndCalculate(cron) match {
                  case Right(interval) =>
                    val tuple = TransformTimeInterval.fromSeconds(interval._2)
                    Some(
                      Delay(
                        timeUnit = tuple._1,
                        interval = tuple._2
                      )
                    )
                  case _ =>
                    logger.warn(
                      s"Watcher [$id] has invalid cron expression: $cron"
                    )
                    None
                }
              } else if (scheduleNode.has("interval")) {
                val interval = scheduleNode.get("interval").asText()
                logger.info(s"Watcher $id has interval schedule: $interval")
                TransformTimeInterval(interval) match {
                  case Some(ti) => Some(ti)
                  case _ =>
                    logger.warn(
                      s"Watcher [$id] has invalid interval: $interval"
                    )
                    None
                }
              } else {
                logger.info(s"Watcher $id has unknown schedule")
                None
              }
            } else {
              logger.info(s"Watcher $id does not have a schedule")
              None
            }
          }

          interval match {
            case None =>
              logger.warn(s"Watcher [$id] does not have a valid schedule interval")
            case Some(t) => // valid interval
              logger.info(s"Watcher [$id] has schedule interval: $t")
          }

          Option(resp.getStatus).map { status =>
            val version = resp.getVersion
            val state = Option(status.state())
            val active = state.exists(_.isActive)
            import _root_.java.time.ZonedDateTime
            val timestamp =
              state
                .map(s =>
                  ZonedDateTime.ofInstant(
                    new Date(s.getTimestamp.toInstant.getMillis).toInstant,
                    ZoneId.of("UTC")
                  )
                )
                .getOrElse(ZonedDateTime.now())
            val activationState =
              WatcherActivationState(active = active, timestamp = timestamp)
            WatcherStatus(
              id = id,
              version = version,
              activationState = activationState,
              executionState =
                Option(status.getExecutionState).map(es => WatcherExecutionState(es.name())),
              lastChecked = Option(status.lastChecked()).map(lc =>
                ZonedDateTime
                  .ofInstant(new Date(lc.toInstant.getMillis).toInstant, ZoneId.of("UTC"))
              ),
              lastMetCondition = Option(status.lastMetCondition()).map(lmc =>
                ZonedDateTime.ofInstant(
                  new Date(lmc.toInstant.getMillis).toInstant,
                  ZoneId.of("UTC")
                )
              ),
              interval = interval
            )
          }
        } else {
          None
        }
      }
    )

  override private[client] def executeListWatchers(): ElasticResult[Seq[WatcherStatus]] =
    ElasticFailure(
      result.ElasticError(
        message = "Listing watchers not implemented for Rest client",
        operation = Some("ListWatchers"),
        statusCode = Some(501)
      )
    )
}

// ==================== LICENSE API IMPLEMENTATION FOR REST HIGH LEVEL CLIENT ====================

trait RestHighLevelClientLicenseApi extends LicenseApi with RestHighLevelClientHelpers {
  _: RestHighLevelClientCompanion =>

  override private[client] def executeLicenseInfo: ElasticResult[Option[String]] = {
    executeRestAction[GetLicenseRequest, GetLicenseResponse, Option[String]](
      operation = "licenseInfo",
      retryable = true
    )(
      request = new GetLicenseRequest()
    )(
      executor = req => apply().license().getLicense(req, RequestOptions.DEFAULT)
    )(
      transformer = resp => Option(resp.getLicenseDefinition)
    )
  }

  override private[client] def executeEnableBasicLicense(): ElasticResult[Boolean] = {
    executeRestAction[StartBasicRequest, StartBasicResponse, Boolean](
      operation = "enableBasicLicense",
      retryable = false
    )(
      request = new StartBasicRequest(true)
    )(
      executor = req => apply().license().startBasic(req, RequestOptions.DEFAULT)
    )(
      // `isBasicStarted`, not `isAcknowledged`: a refusal for want of acknowledgement is an
      // HTTP 200 whose `acknowledged` is false but whose meaning is "nothing was started"
      // (SoftClient4ES#216). State refusals are 403 and already fail.
      transformer = resp => resp.isBasicStarted
    )
  }

  override private[client] def executeEnableTrialLicense(): ElasticResult[Boolean] = {
    executeRestAction[StartTrialRequest, StartTrialResponse, Boolean](
      operation = "enableTrialLicense",
      retryable = false
    )(
      request = new StartTrialRequest(true)
    )(
      executor = req => apply().license().startTrial(req, RequestOptions.DEFAULT)
    )(
      transformer = resp => resp.isTrialWasStarted
    )
  }
}
