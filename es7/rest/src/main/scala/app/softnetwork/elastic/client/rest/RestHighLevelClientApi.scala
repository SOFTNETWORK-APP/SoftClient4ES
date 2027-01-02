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
import app.softnetwork.elastic.sql.bridge._
import app.softnetwork.elastic.sql.policy.{
  EnrichPolicy,
  EnrichPolicyTask,
  EnrichPolicyTaskStatus,
  EnrichPolicyType
}
import app.softnetwork.elastic.sql.query.{Asc, Criteria, Desc, SQLAggregation, SingleSearch}
import app.softnetwork.elastic.sql.schema.TableAlias
import app.softnetwork.elastic.sql.transform.{
  AvgTransformAggregation,
  BucketScriptTransformAggregation,
  CardinalityTransformAggregation,
  CountTransformAggregation,
  Delay,
  MaxTransformAggregation,
  MinTransformAggregation,
  SumTransformAggregation,
  TermsGroupBy,
  TopHitsTransformAggregation,
  TransformConfig,
  TransformState,
  TransformStats,
  TransformTimeInterval
}
import app.softnetwork.elastic.sql.serialization._
import app.softnetwork.elastic.sql.watcher.{
  Watcher,
  WatcherActivationState,
  WatcherExecutionState,
  WatcherStatus
}
import app.softnetwork.elastic.utils.CronIntervalCalculator
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.{ArrayNode, ObjectNode}
import com.google.gson.JsonParser
import org.apache.http.entity.ContentType
import org.apache.http.nio.entity.NByteArrayEntity
import org.apache.http.util.EntityUtils
import org.elasticsearch.action.admin.indices.alias.Alias
import org.elasticsearch.action.admin.indices.alias.IndicesAliasesRequest
import org.elasticsearch.action.admin.indices.alias.IndicesAliasesRequest.AliasActions
import org.elasticsearch.action.admin.indices.alias.get.GetAliasesRequest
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
import org.elasticsearch.action.search.{
  ClearScrollRequest,
  ClosePointInTimeRequest,
  OpenPointInTimeRequest
}
import org.elasticsearch.action.support.{IndicesOptions, WriteRequest}
import org.elasticsearch.action.support.master.AcknowledgedResponse
import org.elasticsearch.action.update.{UpdateRequest, UpdateResponse}
import org.elasticsearch.action.{ActionListener, DocWriteRequest, DocWriteResponse}
import org.elasticsearch.client.{
  GetAliasesResponse,
  Request,
  RequestOptions,
  Response,
  ResponseException,
  ResponseListener
}
import org.elasticsearch.client.core.{CountRequest, CountResponse}
import org.elasticsearch.client.enrich.{
  DeletePolicyRequest,
  ExecutePolicyRequest,
  GetPolicyRequest,
  PutPolicyRequest
}
import org.elasticsearch.client.indices.{
  CloseIndexRequest,
  ComposableIndexTemplateExistRequest,
  CreateIndexRequest,
  DeleteComposableIndexTemplateRequest,
  GetComposableIndexTemplateRequest,
  GetIndexRequest,
  GetIndexTemplatesRequest,
  GetIndexTemplatesResponse,
  GetMappingsRequest,
  IndexTemplateMetadata,
  IndexTemplatesExistRequest,
  PutComposableIndexTemplateRequest,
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
import org.elasticsearch.client.transform.transforms.latest.LatestConfig
import org.elasticsearch.client.transform.{
  DeleteTransformRequest,
  GetTransformStatsRequest,
  PutTransformRequest,
  StartTransformRequest,
  StopTransformRequest
}
import org.elasticsearch.client.transform.transforms.pivot.{
  AggregationConfig,
  GroupConfig,
  PivotConfig,
  TermsGroupSource
}
import org.elasticsearch.client.transform.transforms.{
  DestConfig,
  QueryConfig,
  SourceConfig,
  TimeSyncConfig,
  TransformConfig => ElasticTransformConfig
}
import org.elasticsearch.client.watcher.{
  DeleteWatchRequest,
  DeleteWatchResponse,
  GetWatchRequest,
  GetWatchResponse,
  PutWatchRequest,
  PutWatchResponse
}
import org.elasticsearch.cluster.metadata.{AliasMetadata, ComposableIndexTemplate}
import org.elasticsearch.common.Strings
import org.elasticsearch.common.bytes.BytesArray
import org.elasticsearch.core.TimeValue
import org.elasticsearch.index.query.{QueryBuilder, QueryBuilders}
import org.elasticsearch.xcontent.{DeprecationHandler, ToXContent, XContentFactory, XContentType}
import org.elasticsearch.rest.RestStatus
import org.elasticsearch.search.aggregations.AggregatorFactories
import org.elasticsearch.search.aggregations.metrics.{
  AvgAggregationBuilder,
  CardinalityAggregationBuilder,
  MaxAggregationBuilder,
  MinAggregationBuilder,
  SumAggregationBuilder,
  TopHitsAggregationBuilder,
  ValueCountAggregationBuilder
}
import org.elasticsearch.search.aggregations.pipeline.{
  BucketScriptPipelineAggregationBuilder,
  BucketSelectorPipelineAggregationBuilder
}
import org.elasticsearch.search.builder.{PointInTimeBuilder, SearchSourceBuilder}
import org.elasticsearch.search.slice.SliceBuilder
import org.elasticsearch.search.sort.{FieldSortBuilder, SortOrder}
import org.json4s.jackson.JsonMethods
import org.json4s.DefaultFormats

import java.io.IOException
import java.nio.charset.StandardCharsets
import java.util.concurrent.atomic.AtomicBoolean
import java.time.ZonedDateTime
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
    )(
      request = {
        val req = new CreateIndexRequest(index)
          .settings(settings, XContentType.JSON)
          .aliases(
            aliases
              .map(alias => {
                // TF-4 (D2): from the alias's ONE render; the flags only when true
                var a = new Alias(alias.alias)
                if (alias.isWriteIndex) a = a.writeIndex(true)
                if (alias.isHidden) a = a.isHidden(true)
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
      }
    )(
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

  override private[client] def executeCloneIndex(
    source: String,
    target: String,
    body: String
  ): ElasticResult[Boolean] =
    executeRestLowLevelAction[Boolean](
      operation = "cloneIndex",
      index = Some(target),
      retryable = false
    )(
      request = {
        val req = new Request(
          "PUT",
          s"/$source/_clone/$target?wait_for_active_shards=1&timeout=10s"
        )
        req.setJsonEntity(body)
        req
      }
    )(resp => {
      val answer = JsonParser
        .parseString(scala.io.Source.fromInputStream(resp.getEntity.getContent).mkString)
        .getAsJsonObject
      answer.get("acknowledged").getAsBoolean && answer.get("shards_acknowledged").getAsBoolean
    })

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

  override private[client] def executeOpenIndex(index: String): ElasticResult[Boolean] =
    executeRestBooleanAction[OpenIndexRequest, AcknowledgedResponse](
      operation = "openIndex",
      index = Some(index),
      retryable = false
    )(
      request = new OpenIndexRequest(index)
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
        if (alias.isHidden) {
          aliasAction.isHidden(true)
        }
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
      org.elasticsearch.client.indices.GetMappingsResponse,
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
      org.elasticsearch.client.indices.GetMappingsResponse,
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
        .map { case (index, mappings) =>
          (index, mappings.source().toString)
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
      request = new UpdateRequest(index, id)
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
      request = new UpdateRequest(index, id)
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
      request = new DeleteRequest(index, id)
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
      request = new DeleteRequest(index, id)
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
      request = new GetRequest(index, id)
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
      request = new GetRequest(index, id)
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
    * `sqlQueryToAggregations`): since elastic4s 7.17.26 the stock builder emits an `extended_stats`
    * script itself, so this module UNWRAPS the bridge's marker and lets it -- the statistic is
    * computed over the transform, as on ES 8 / ES 9. See
    * [[RestHighLevelClientSearchBodySerializer]].
    */
  implicit def searchBodySerializer: SearchBodySerializer = RestHighLevelClientSearchBodySerializer

  /** The Elasticsearch major every script made from this trait is rendered for (implicit scope of
    * the bridge's conversions, as [[searchBodySerializer]] is): see `PainlessTarget`.
    *
    * A `date` doc value is a `ZonedDateTime` here: scripts render as they always have.
    */
  implicit def painlessTarget: PainlessTarget = PainlessTarget(
    RestHighLevelClientSearchBodySerializer.ElasticsearchMajor
  )

  override implicit def singleSearchToJsonQuery(singleSearch: SingleSearch)(implicit
    timestamp: Long,
    contextType: PainlessContextType = PainlessContextType.Query
  ): String =
    implicitly[ElasticSearchRequest](singleSearch).query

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
    * mirroring the high-level client's endpoint building (types are legacy 6.x mapping types,
    * usually absent on 7.x). Commas and wildcards stay raw; date-math characters are encoded.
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
        val request = new BulkRequest(bulkOptions.defaultIndex)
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
        new UpdateRequest(bulkItem.index, id.orNull)
          .doc(document, XContentType.JSON)
          .docAsUpsert(true)
      case BulkAction.CREATE =>
        new IndexRequest(bulkItem.index)
          .source(document, XContentType.JSON)
          .id(id.orNull)
          .create(true)
      case BulkAction.CREATE_AT =>
        new UpdateRequest(bulkItem.index, id.orNull)
          .doc("{}", XContentType.JSON)
          .upsert(document, XContentType.JSON)
      case BulkAction.DELETE =>
        new DeleteRequest(bulkItem.index).id(id.getOrElse("_all"))
      case _ =>
        new IndexRequest(bulkItem.index).source(document, XContentType.JSON).id(id.orNull)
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
          parent = None,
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
          parent = None,
          action = if (created.isDefined) BulkAction.CREATE_AT else BulkAction.UPDATE
        )
      case req: DeleteRequest =>
        BulkItem(
          index = req.index(),
          id = Option(req.id()),
          document = "",
          parent = None,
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
  _: RestHighLevelClientSearchApi
    with RestHighLevelClientVersionApi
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
      case ex: ResponseException if isNonRetriable4xx(ex) =>
        throw pageRejection(ex)
    }

  /** Asynchronous sibling of [[executeSearchPage]] for the PIT paging path (#238): the request
    * travels through `performRequestAsync`, so no dispatcher thread blocks on the wire; the
    * (heap-buffered) entity is Jackson-parsed on `ec` — the caller's dispatcher, never the IO
    * reactor. `performRequestAsync` reports an error status through `onFailure(ResponseException)`
    * without any `CompletionException` wrapper, so retry semantics hold by construction; the same
    * 4xx-except-408/429 statuses are made non-retriable as on the synchronous path.
    */
  private def executeSearchPageAsync(request: Request)(implicit
    ec: ExecutionContext
  ): Future[JsonNode] = {
    val promise = Promise[Response]()
    apply().getLowLevelClient.performRequestAsync(
      request,
      new ResponseListener {
        override def onSuccess(response: Response): Unit = promise.trySuccess(response)
        override def onFailure(exception: Exception): Unit = promise.tryFailure(exception)
      }
    )
    promise.future
      .map(readResponseTree)
      .recoverWith {
        case re: ResponseException if isNonRetriable4xx(re) =>
          Future.failed(pageRejection(re))
        case jp: com.fasterxml.jackson.core.JsonProcessingException =>
          // an unparseable page body is an IOException subclass: a retry cannot help. Jackson's
          // original message, without the location that names the input stream's class
          Future.failed(
            new RestHighLevelClientHelpers.SearchPageFailure(
              result.ElasticError(
                message = s"Unparseable page: ${jp.getOriginalMessage}",
                cause = Some(jp),
                operation = Some("search")
              )
            )
          )
      }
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
    * tie-breaker otherwise (below 7.12 only: from 7.12 the client pages through a PIT). It carries
    * the same `unmapped_type` as the Elasticsearch 6 client's: there, an index created without any
    * mapping has no `_id` field to sort on, and every shard of such an index fails the page.
    * Whether 7.0-7.11 does the same is not measured. `_id` is mapped in every other index, where
    * the key changes nothing.
    */
  private[this] def idSort: FieldSortBuilder =
    new FieldSortBuilder("_id").order(SortOrder.ASC).unmappedType("keyword")

  /** Search After (only for hits, more efficient)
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
              SearchSourceBuilder
                .fromXContent(xContentParser)
                .size(config.scrollSize)
                // The paging path never reads hits.total — computing it costs ~30% of the
                // ES-side CPU per page (#200)
                .trackTotalHits(false)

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
          // fail the stream instead of ending it: ending here would surface a silently
          // truncated result set as a SUCCESSFUL result (#228 review; same defect class as
          // #209/#224)
          Future.failed(ex)
        }
      }
      .mapConcat(identity)
  }

  /** PIT + search_after for ES 7.12+ — sliced (one reader per primary shard, #238) from 7.15 when
    * core resolved `config.slices > 1`.
    *
    * @note
    *   Requires ES 7.12+. For ES 6.x, use searchAfterSource instead.
    */
  private[client] def pitSearchAfter(
    elasticQuery: ElasticQuery,
    fieldAliases: ListMap[String, String],
    config: ScrollConfig,
    hasSorts: Boolean = false
  )(implicit
    system: ActorSystem,
    context: ConversionContext
  ): Source[ListMap[String, Any], NotUsed] = {
    implicit val ec: ExecutionContext = system.dispatcher

    // #238 — core applied the whole slicing policy (strategy, sorts, gate, ceiling, shard count);
    // the client applies the resolved count verbatim and never re-derives it (D1).
    val sliceCount = math.max(1, config.slices)

    // The PIT is opened LAZILY — at materialization, on first demand — so a source that is
    // built but never materialized never opens a PIT. A consumer that cancels WHILE the open is
    // in flight is caught by `outerDone` below: the inner source would never be materialized
    // (its watchTermination never attached), so the PIT is closed right here instead. The
    // residual window is the ordering of two callbacks on the dispatcher — microseconds.
    val outerDone = new AtomicBoolean(false)
    Source
      .lazyFutureSource { () =>
        openPit(elasticQuery.indices, config.keepAlive).map { pitId =>
          if (outerDone.get) {
            logger.info(
              s"Stream cancelled while opening the PIT; closing PIT: ${pitId.take(20)}..."
            )
            closePit(pitId)
            Source.empty[ListMap[String, Any]]
          } else {
            logger.info(
              s"Opened PIT: ${pitId.take(20)}... for indices: ${elasticQuery.indices.mkString(", ")} ($sliceCount slice(s))"
            )

            // Set by onTerminate BEFORE the PIT is closed: every slice's next / in-flight step
            // short-circuits to end-of-stream instead of racing the close with retried requests.
            val terminated = new AtomicBoolean(false)

            /** One slice (or the whole PIT when `slice` is None) as a source of PAGES. */
            def pageSource(slice: Option[(Int, Int)]): Source[Seq[ListMap[String, Any]], NotUsed] =
              Source.unfoldAsync[Option[Array[Object]], Seq[ListMap[String, Any]]](None) {
                searchAfterOpt =>
                  retryWithBackoff(config.retryConfig) {
                    // By-name: re-evaluated on every retry, so the terminated check stops retries too.
                    if (terminated.get) Future.successful(None)
                    else {
                      // The request is built on a dispatcher thread — NOT on the stream's interpreter
                      // thread (the XContent parse per page would serialise with the graph's own
                      // processing) — and a synchronous failure stays inside the Future chain (retry /
                      // stream failure), never an escape out of unfoldAsync.
                      Future {
                        searchAfterOpt match {
                          case None if slice.isEmpty =>
                            logger.info(s"Starting PIT search_after (pitId: ${pitId.take(20)}...)")
                          case None =>
                            // per slice: DEBUG, so a sliced extraction keeps ONE INFO line (AC 12)
                            logger.debug(
                              s"Starting PIT search_after (pitId: ${pitId
                                .take(20)}...${slice.fold("")(s => s", slice ${s._1}/${s._2}")})"
                            )
                          case Some(values) =>
                            logger.debug(
                              s"Fetching next PIT search_after batch (after: ${if (values.length > 3)
                                s"[${values.take(3).mkString(", ")}...]"
                              else values.mkString(", ")})"
                            )
                        }

                        // Parse query (per page: SearchSourceBuilder is a mutable builder)
                        val xContentParser = XContentType.JSON
                          .xContent()
                          .createParser(
                            namedXContentRegistry,
                            DeprecationHandler.THROW_UNSUPPORTED_OPERATION,
                            elasticQuery.query
                          )

                        val sourceBuilder = SearchSourceBuilder
                          .fromXContent(xContentParser)
                          .size(config.scrollSize)
                          // The paging path never reads hits.total — computing it costs ~30% of
                          // the ES-side CPU per page (#200)
                          .trackTotalHits(false)

                        // Check if sorts already exist in the query
                        if (!hasSorts && sourceBuilder.sorts() == null) {
                          // _doc, NOT _shard_doc: a primary _shard_doc sort defeats the doc-id
                          // skip optimisation on ES 8 / Lucene 9 (#197); harmless but not needed
                          // on 7.x either. Under a PIT (>= 7.12) ES appends _shard_doc as an
                          // automatic tiebreaker, so _doc is a total order and row-complete
                          // across shards.
                          sourceBuilder.sort("_doc", SortOrder.ASC)
                        } else if (hasSorts && sourceBuilder.sorts() != null) {
                          // Sorts already present, check that a tie-breaker exists
                          val hasShardDocSort = sourceBuilder.sorts().asScala.exists {
                            case fieldSort: FieldSortBuilder =>
                              fieldSort.getFieldName == "_shard_doc" || fieldSort.getFieldName == "_id"
                            case _ =>
                              false
                          }

                          if (!hasShardDocSort) {
                            // Add _shard_doc as tie-breaker
                            sourceBuilder.sort("_shard_doc", SortOrder.ASC)
                          }
                        }

                        // Add search_after
                        searchAfterOpt.foreach { searchAfter =>
                          sourceBuilder.searchAfter(searchAfter)
                        }

                        // #238 — one slice of the PIT (doc-id range, split first across shards).
                        // No slice object when the count is 1: SliceBuilder rejects `max <= 1`.
                        slice.foreach { case (id, max) =>
                          sourceBuilder.slice(new SliceBuilder(id, max))
                        }

                        // Set PIT
                        val pitBuilder = new PointInTimeBuilder(pitId)
                        pitBuilder.setKeepAlive(
                          TimeValue.parseTimeValue(config.keepAlive, "pit_keep_alive")
                        )
                        sourceBuilder.pointInTimeBuilder(pitBuilder)

                        // Build request with PIT — no index in the path, the PIT owns the target
                        // (single parse #228: raw response bytes Jackson-parsed once)
                        val request = new Request("POST", "/_search")
                        request.addParameter("request_cache", "false") // Disable cache for PIT
                        request.setJsonEntity(Strings.toString(sourceBuilder))
                        request
                      }
                        .flatMap { request =>
                          // Asynchronous page fetch (#238): no dispatcher thread blocks on the wire.
                          executeSearchPageAsync(request)
                        }
                        .map { tree =>
                          failedShardsPage("PIT search_after failed", tree)(new IOException(_))
                            .foreach(ex => throw ex)

                          val hitsArray = tree.path("hits").path("hits")
                          if (!hitsArray.isArray || hitsArray.size() == 0) {
                            None // end of this slice — watchTermination owns the single PIT close (#202)
                          } else {
                            // end-of-slice is decided on the RAW hits above: a page whose hits
                            // extracted to zero rows must never read as end-of-stream
                            val hits =
                              extractHitsOnly(tree, fieldAliases, config.retainDocumentId)
                            val lastHit = hitsArray.get(hitsArray.size() - 1)
                            val lastSort = lastHit.path("sort")
                            if (!lastSort.isArray || lastSort.size() == 0) {
                              // paging on without a cursor would refetch the same page forever
                              throw new IllegalStateException(
                                "search_after page returned hits without sort values — cannot continue paging"
                              )
                            }
                            val nextSearchAfter = Some(sortValuesOf(lastSort))

                            logger.debug(s"Retrieved ${hits.size} hits, continuing with PIT")
                            Some((nextSearchAfter, hits))
                          }
                        }
                    }
                  }(system, logger).recoverWith {
                    case _ if terminated.get =>
                      // a late failure after cancel / close (search_context_missing...): the
                      // stream is already over, drop it quietly
                      logger.debug("PIT page failed after the stream terminated; ignoring")
                      Future.successful(None)
                    case ex: Exception =>
                      logger.error(s"PIT search_after failed after retries: ${ex.getMessage}", ex)
                      // fail the stream instead of ending it: ending here would surface a silently
                      // truncated result set as a SUCCESSFUL result (#228 review; same defect
                      // class as #209/#224) — watchTermination still owns the single PIT close (#202)
                      Future.failed(ex)
                  }
              }

            val pages =
              if (sliceCount <= 1) Seq(pageSource(None))
              else (0 until sliceCount).map(i => pageSource(Some((i, sliceCount))))

            // Single owner of the PIT close (#202): completion, failure and downstream cancellation
            // all land here, exactly once, whatever the slice count. Page-granular merge, ONE
            // mapConcat after it (#238 — no per-row merge traffic).
            SliceMerge(pages) { done =>
              terminated.set(true)
              done match {
                case scala.util.Success(_) =>
                  logger.info(
                    s"PIT search_after completed ($sliceCount slice(s)), closing PIT: ${pitId.take(20)}..."
                  )
                case scala.util.Failure(ex) =>
                  logger.error(
                    s"PIT search_after failed: ${ex.getMessage}, closing PIT: ${pitId.take(20)}..."
                  )
              }
              // closePit is a blocking call on the dispatcher: let the pool compensate
              scala.concurrent.blocking(closePit(pitId))
            }.mapConcat(identity)
          }
        }
      }
      .watchTermination() { (_, done) =>
        done.onComplete(_ => outerDone.set(true))
        NotUsed
      }
  }

  /** Open PIT (ES 7.10+)
    */
  private def openPit(indices: Seq[String], keepAlive: String)(implicit
    ec: ExecutionContext
  ): Future[String] = {
    Future {
      logger.debug(s"Opening PIT for indices: ${indices.mkString(", ")}")

      val openPitRequest = new OpenPointInTimeRequest(indices: _*)
        .keepAlive(TimeValue.parseTimeValue(keepAlive, "pit_keep_alive"))

      val response = apply().openPointInTime(openPitRequest, RequestOptions.DEFAULT)
      val pitId = response.getPointInTimeId

      if (pitId == null || pitId.isEmpty) {
        throw new IllegalStateException("PIT ID is null or empty")
      }

      logger.info(s"PIT opened: ${pitId.take(20)}...")
      pitId
    }.recoverWith { case ex: Exception =>
      // the high-level client keeps Elasticsearch's response as a suppressed ResponseException:
      // a 4xx (408 / 429 excepted) fails fast, with its status and reason ([[pageRejection]]), as
      // every paging door does; any other failure is retried as before
      (ex +: ex.getSuppressed.toSeq).collectFirst {
        case re: ResponseException if isNonRetriable4xx(re) => pageRejection(re)
      } match {
        case Some(rejected) => Future.failed(rejected)
        case None =>
          logger.error(s"Failed to open PIT: ${ex.getMessage}", ex)
          Future.failed(
            new IOException(s"Failed to open PIT for indices: ${indices.mkString(", ")}", ex)
          )
      }
    }
  }

  /** Close PIT
    */
  private def closePit(pitId: String): Unit = {
    Try {
      logger.debug(s"Closing PIT: ${pitId.take(20)}...")

      val closePitRequest = new ClosePointInTimeRequest(pitId)
      val response = apply().closePointInTime(closePitRequest, RequestOptions.DEFAULT)

      if (response.isSucceeded) {
        logger.info(s"PIT closed successfully: ${pitId.take(20)}...")
      } else {
        logger.warn(s"PIT close reported failure: ${pitId.take(20)}...")
      }
    }.recover { case ex: Exception =>
      logger.warn(s"Failed to close PIT ${pitId.take(20)}...: ${ex.getMessage}")
    }
  }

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
    * A parse failure FAILS the page (non-retriable `IllegalStateException`): returning an empty
    * page here used to read as "end of stream" and surfaced a silently truncated result as a
    * success (#238, same defect class as #228 / #209 / #224).
    */
  private def extractHitsOnly(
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
        throw new IllegalStateException(s"Failed to parse PIT page: ${ex.getMessage}", ex)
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
      request = {
        val req = new PutPipelineRequest(
          pipelineName,
          new BytesArray(pipelineDefinition),
          XContentType.JSON
        )
        logger.info(
          s"Creating Ingest Pipeline '$pipelineName':\n${Strings.toString(req, true, true)}"
        )
        req
      }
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
  ): ElasticResult[Boolean] = {
    executeRestBooleanAction[PutComposableIndexTemplateRequest, AcknowledgedResponse](
      operation = "createTemplate",
      retryable = false
    )(
      request = {
        val req = new PutComposableIndexTemplateRequest()
        req.name(templateName)
        req.indexTemplate(
          ComposableIndexTemplate.parse(
            org.elasticsearch.common.xcontent.XContentHelper.createParser(
              org.elasticsearch.xcontent.NamedXContentRegistry.EMPTY,
              org.elasticsearch.xcontent.DeprecationHandler.THROW_UNSUPPORTED_OPERATION,
              new BytesArray(templateDefinition),
              XContentType.JSON
            )
          )
        )
        req
      }
    )(
      executor = req => apply().indices().putIndexTemplate(req, RequestOptions.DEFAULT)
    )
  }

  override private[client] def executeDeleteComposableTemplate(
    templateName: String,
    ifExists: Boolean
  ): ElasticResult[Boolean] = {
    if (ifExists) {
      executeComposableTemplateExists(templateName) match {
        case ElasticSuccess(exists) =>
          if (!exists) {
            logger.debug(s"Composable template '$templateName' does not exist, skipping deletion")
            return ElasticSuccess(false)
          }
        case failure @ ElasticFailure(_) =>
          return failure
      }
    }
    executeRestBooleanAction[DeleteComposableIndexTemplateRequest, AcknowledgedResponse](
      operation = "deleteTemplate",
      retryable = false
    )(
      request = new DeleteComposableIndexTemplateRequest(templateName)
    )(
      executor = req => apply().indices().deleteIndexTemplate(req, RequestOptions.DEFAULT)
    )
  }

  override private[client] def executeGetComposableTemplate(
    templateName: String
  ): ElasticResult[Option[String]] = {
    executeRestAction(
      operation = "getTemplate",
      retryable = true
    )(
      request = new GetComposableIndexTemplateRequest(templateName)
    )(
      executor = req => apply().indices().getIndexTemplate(req, RequestOptions.DEFAULT)
    )(
      transformer = resp => {
        val templates = resp.getIndexTemplates
        if (templates != null && !templates.isEmpty) {
          val template = templates.get(templateName)
          if (template != null) {
            Some(composableTemplateToJson(template))
          } else {
            None
          }
        } else {
          None
        }
      }
    )
  }

  override private[client] def executeListComposableTemplates()
    : ElasticResult[Map[String, String]] = {
    executeRestAction(
      operation = "listTemplates",
      retryable = true
    )(
      request = new GetComposableIndexTemplateRequest("*")
    )(
      executor = req => apply().indices().getIndexTemplate(req, RequestOptions.DEFAULT)
    )(
      transformer = resp => {
        val templates = resp.getIndexTemplates
        if (templates != null) {
          templates.asScala.map { case (name, template) =>
            name -> composableTemplateToJson(template)
          }.toMap
        } else {
          Map.empty
        }
      }
    )
  }

  override private[client] def executeComposableTemplateExists(
    templateName: String
  ): ElasticResult[Boolean] = {
    executeRestAction[ComposableIndexTemplateExistRequest, Boolean, Boolean](
      operation = "existsTemplate",
      retryable = false
    )(
      request = new ComposableIndexTemplateExistRequest(templateName)
    )(
      executor = req => apply().indices().existsIndexTemplate(req, RequestOptions.DEFAULT)
    )(response => response)
  }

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
        val mapper = JacksonConfig.objectMapper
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

  private def composableTemplateToJson(template: ComposableIndexTemplate): String = {
    try {
      val builder = XContentFactory.jsonBuilder()
      template.toXContent(builder, ToXContent.EMPTY_PARAMS)
      builder.close()
      org.elasticsearch.common.Strings.toString(builder)
    } catch {
      case e: Exception =>
        logger.error(s"Failed to convert composable template to JSON: ${e.getMessage}", e)
        "{}"
    }
  }

  private def legacyTemplateToJson(template: IndexTemplateMetadata): String = {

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
    aliasMetadata: AliasMetadata
  ): String = {
    try {
      import org.elasticsearch.xcontent.{ToXContent, XContentFactory}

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
    executeRestAction(
      operation = "CreateEnrichPolicy",
      retryable = false
    )(
      request = {
        val req = new PutPolicyRequest(
          policy.name,
          policy.policyType.name.toLowerCase,
          policy.indices.asJava,
          policy.matchField,
          policy.enrichFields.asJava
        )
        policy.criteria.foreach { criteria =>
          implicit val timestamp: Long = System.currentTimeMillis()
          val queryJson: String = implicitly[JsonNode](criteria)
          val queryBuilder = parseQueryFromJson(queryJson)
          req.setQuery(queryBuilder)
        }
        logger.info(s"Creating Enrich Policy ${policy.name}:\n${Strings.toString(req, true, true)}")
        req
      }
    )(
      executor = req => apply().enrich().putPolicy(req, RequestOptions.DEFAULT)
    )(
      transformer = resp => resp.isAcknowledged
    )

  override private[client] def executeDeleteEnrichPolicy(
    policyName: String
  ): result.ElasticResult[Boolean] =
    executeRestAction(
      operation = "DeleteEnrichPolicy",
      retryable = false
    )(
      request = new DeletePolicyRequest(policyName)
    )(
      executor = req => apply().enrich().deletePolicy(req, RequestOptions.DEFAULT)
    )(
      transformer = resp => resp.isAcknowledged
    )

  override private[client] def executeExecuteEnrichPolicy(
    policyName: String
  ): ElasticResult[EnrichPolicyTask] = {
    val startTime = ZonedDateTime.now()
    executeRestAction(
      operation = "ExecuteEnrichPolicy",
      retryable = false
    )(
      request = {
        val req = new ExecutePolicyRequest(policyName)
        req.setWaitForCompletion(true)
        req
      }
    )(
      executor = req => apply().enrich().executePolicy(req, RequestOptions.DEFAULT)
    )(
      transformer = resp => {
        val endTime = ZonedDateTime.now()
        val status = EnrichPolicyTaskStatus(resp.getExecutionStatus.getPhase)
        logger.info(
          s"Enrich Policy '$policyName' executed in ${endTime.toInstant.toEpochMilli - startTime.toInstant.toEpochMilli} ms with status: ${status.name}"
        )
        EnrichPolicyTask(
          policyName = policyName,
          taskId = resp.getTaskId,
          status = status,
          startTime = Some(startTime),
          endTime = Some(endTime)
        )
      }
    )
  }

  override private[client] def executeGetEnrichPolicy(
    policyName: String
  ): ElasticResult[Option[EnrichPolicy]] =
    executeRestAction(
      operation = "GetEnrichPolicy",
      retryable = true
    )(
      request = new GetPolicyRequest(policyName)
    )(
      executor = req => apply().enrich().getPolicy(req, RequestOptions.DEFAULT)
    )(
      transformer = resp => {
        val policies = resp.getPolicies
        if (policies != null && !policies.isEmpty) {
          policies.asScala.find(_.getName == policyName) match {
            case Some(policy) =>
              Some(
                EnrichPolicy(
                  name = policy.getName,
                  policyType = EnrichPolicyType(policy.getType.toUpperCase),
                  indices = policy.getIndices.asScala.toSeq,
                  matchField = policy.getMatchField,
                  enrichFields = policy.getEnrichFields.asScala.toList,
                  query = Option(policy.getQuery).map(_.utf8ToString())
                )
              )
            case _ => None
          }
        } else {
          None
        }
      }
    )

  override private[client] def executeListEnrichPolicies(): ElasticResult[Seq[EnrichPolicy]] =
    executeRestAction(
      operation = "ListEnrichPolicies",
      retryable = true
    )(
      request = new GetPolicyRequest()
    )(
      executor = req => apply().enrich().getPolicy(req, RequestOptions.DEFAULT)
    )(
      transformer = resp => {
        val policies = resp.getPolicies
        if (policies != null) {
          policies.asScala.map { policy =>
            EnrichPolicy(
              name = policy.getName,
              policyType = EnrichPolicyType(policy.getType.toUpperCase),
              indices = policy.getIndices.asScala.toSeq,
              matchField = policy.getMatchField,
              enrichFields = policy.getEnrichFields.asScala.toList,
              query = Option(policy.getQuery).map(_.utf8ToString())
            )
          }.toSeq
        } else {
          Seq.empty
        }
      }
    )

  /** Parse JSON query string into QueryBuilder
    */
  private def parseQueryFromJson(queryJson: String): QueryBuilder = {
    val parser = XContentType.JSON
      .xContent()
      .createParser(
        this.namedXContentRegistry,
        DeprecationHandler.THROW_UNSUPPORTED_OPERATION,
        queryJson
      )

    try {
      parser.nextToken() // Move to first token
      org.elasticsearch.index.query.AbstractQueryBuilder.parseInnerQueryBuilder(parser)
    } finally {
      parser.close()
    }
  }
}

// ==================== TRANSFORM API IMPLEMENTATION FOR REST HIGH LEVEL CLIENT ====================

trait RestHighLevelClientTransformApi extends TransformApi with RestHighLevelClientHelpers {
  _: RestHighLevelClientVersionApi with RestHighLevelClientCompanion =>

  /** The source query of a transform, its clock bound to `timestamp`: the bridge's
    * `transformSourceNode` for this client's major (the search trait's `painlessTarget`). The ONE
    * function [[executeCreateTransform]] deploys and [[executeTransformSourceQuery]] answers with
    * (story TF-3, DS-3).
    */
  private[this] def sourceQueryOf(timestamp: Long): Criteria => JsonNode = {
    val target = PainlessTarget(RestHighLevelClientSearchBodySerializer.ElasticsearchMajor)
    criteria => transformSourceNode(criteria)(timestamp, target)
  }

  override private[client] def executeTransformSourceQuery(
    criteria: Criteria,
    timestamp: Long
  ): result.ElasticResult[JsonNode] =
    renderTransformSourceQuery(criteria)(sourceQueryOf(timestamp))

  override private[client] def executeCreateTransform(
    config: TransformConfig,
    start: Boolean
  ): result.ElasticResult[Boolean] = {
    executeRestAction(
      operation = "createTransform",
      retryable = false
    )(
      request = {
        val conf =
          convertToElasticTransformConfig(config)(sourceQueryOf(System.currentTimeMillis()))
        val req = new PutTransformRequest(conf)
        req.setDeferValidation(false)
        logger.info(s"Creating Transform ${config.id} :\n${Strings.toString(conf, true, true)}")
        req
      }
    )(
      executor = req => apply().transform().putTransform(req, RequestOptions.DEFAULT)
    )(
      transformer = resp => resp.isAcknowledged
    )
  }

  private[client] def convertToElasticTransformConfig(
    config: TransformConfig
  )(implicit criteriaToNode: Criteria => JsonNode): ElasticTransformConfig = {
    val builder = ElasticTransformConfig.builder()

    // Set ID
    builder.setId(config.id)

    // Set description
    builder.setDescription(config.description)

    // Set source
    val sourceConfig = SourceConfig
      .builder()
      .setIndex(config.source.index: _*)

    config.source.query.foreach { criteria =>
      // Convert Criteria to QueryBuilder
      val node: JsonNode = criteria
      val queryJson = mapper.writeValueAsString(node)
      sourceConfig.setQueryConfig(
        new QueryConfig(QueryBuilders.wrapperQuery(queryJson))
      )
    }
    builder.setSource(sourceConfig.build())

    // Set destination
    val destConfig = DestConfig
      .builder()
      .setIndex(config.dest.index)
    config.dest.pipeline.foreach(destConfig.setPipeline)
    builder.setDest(destConfig.build())

    // Set frequency
    builder.setFrequency(
      org.elasticsearch.core.TimeValue.parseTimeValue(
        config.frequency.toTransformFormat,
        "frequency"
      )
    )

    // Set sync (if present)
    config.sync.foreach { sync =>
      val syncConfig = TimeSyncConfig
        .builder()
        .setField(sync.time.field)
        .setDelay(
          org.elasticsearch.core.TimeValue.parseTimeValue(
            sync.time.delay.toTransformFormat,
            "delay"
          )
        )
        .build()
      builder.setSyncConfig(syncConfig)
    }

    // Set pivot (if present)
    config.pivot.foreach { pivot =>
      val pivotConfig = PivotConfig.builder()

      // Group by
      val groupConfig = GroupConfig.builder()
      pivot.groupBy.foreach { case (name, gb) =>
        gb match {
          case TermsGroupBy(field, missingBucket) =>
            groupConfig
              .groupBy(
                name,
                // TF-2c (D10): the NULL group, where the view keeps it
                TermsGroupSource.builder().setField(field).setMissingBucket(missingBucket).build()
              )
        }
      }
      pivotConfig.setGroups(groupConfig.build())

      // Aggregations
      val aggBuilder = AggregatorFactories.builder()
      pivot.aggregations.foreach { case (name, agg) =>
        agg match {
          case MaxTransformAggregation(field) =>
            aggBuilder.addAggregator(new MaxAggregationBuilder(name).field(field))
          case MinTransformAggregation(field) =>
            aggBuilder.addAggregator(new MinAggregationBuilder(name).field(field))
          case SumTransformAggregation(field) =>
            aggBuilder.addAggregator(new SumAggregationBuilder(name).field(field))
          case AvgTransformAggregation(field) =>
            aggBuilder.addAggregator(new AvgAggregationBuilder(name).field(field))
          case CountTransformAggregation(field) =>
            aggBuilder.addAggregator(new ValueCountAggregationBuilder(name).field(field))
          case CardinalityTransformAggregation(field) =>
            aggBuilder.addAggregator(new CardinalityAggregationBuilder(name).field(field))
          case TopHitsTransformAggregation(fields, size, sortFields) =>
            val topHitsBuilder = new TopHitsAggregationBuilder(name)
              .size(size)
              .fetchSource(fields.toArray, Array.empty[String])
            sortFields.foreach { sortField =>
              val sortOrder = sortField.order.getOrElse(Desc) match {
                case Asc  => SortOrder.ASC
                case Desc => SortOrder.DESC
                case _    => SortOrder.DESC
              }
              topHitsBuilder.sort(sortField.name, sortOrder)
            }
            aggBuilder.addAggregator(topHitsBuilder)
          case BucketScriptTransformAggregation(expression, bucketsPath, script, params) =>
            // the model names these parameters but carries no value for them: refuse rather
            // than send a script that reads them unbound
            if (params.nonEmpty)
              throw new UnsupportedOperationException(
                s"Unsupported aggregation: the calculation $name ($expression) reads script " +
                s"parameters the transform does not bind (${params.mkString(", ")})"
              )
            aggBuilder.addPipelineAggregator(
              new BucketScriptPipelineAggregationBuilder(
                name,
                bucketsPath.asJava,
                new org.elasticsearch.script.Script(script)
              )
            )
          case _ =>
            throw new UnsupportedOperationException(s"Unsupported aggregation: $agg")
        }
      }
      pivot.bucketSelector foreach { bs =>
        val bucketSelector = new BucketSelectorPipelineAggregationBuilder(
          bs.name,
          bs.bucketsPath.asJava,
          new org.elasticsearch.script.Script(bs.script)
        )
        aggBuilder.addPipelineAggregator(bucketSelector)
      }
      pivotConfig.setAggregationConfig(new AggregationConfig(aggBuilder))
      builder.setPivotConfig(pivotConfig.build())
    }

    config.latest.foreach { latest =>
      val latestConfig = LatestConfig
        .builder()
        .setUniqueKey(latest.uniqueKey.asJava)
        .setSort(latest.sort)
        .build()

      builder.setLatestConfig(latestConfig)
    }

    builder.setMetadata(config.metadata.asJava)

    builder.build()
  }

  override private[client] def executeDeleteTransform(
    transformId: String,
    force: Boolean
  ): result.ElasticResult[Boolean] = {
    executeRestAction(
      operation = "deleteTransform",
      retryable = false
    )(
      request = {
        val req = new DeleteTransformRequest(transformId)
        req.setForce(force)
        req
      }
    )(
      executor = req => apply().transform().deleteTransform(req, RequestOptions.DEFAULT)
    )(
      transformer = resp => resp.isAcknowledged
    )
  }

  override private[client] def executeStartTransform(
    transformId: String
  ): result.ElasticResult[Boolean] = {
    executeRestAction(
      operation = "startTransform",
      retryable = false
    )(
      request = new StartTransformRequest(transformId)
    )(
      executor = req => apply().transform().startTransform(req, RequestOptions.DEFAULT)
    )(
      transformer = resp => resp.isAcknowledged
    )
  }

  override private[client] def executeStopTransform(
    transformId: String,
    force: Boolean,
    waitForCompletion: Boolean
  ): result.ElasticResult[Boolean] = {
    executeRestAction(
      operation = "stopTransform",
      retryable = false
    )(
      request = {
        val req = new StopTransformRequest(transformId)
        req.setWaitForCheckpoint(!force)
        req.setWaitForCompletion(waitForCompletion)
        req
      }
    )(
      executor = req => apply().transform().stopTransform(req, RequestOptions.DEFAULT)
    )(
      transformer = resp => resp.isAcknowledged
    )
  }

  override private[client] def executeGetTransformStats(
    transformId: String
  ): result.ElasticResult[Option[TransformStats]] = {
    executeRestAction(
      operation = "getTransformStats",
      retryable = true
    )(
      request = new GetTransformStatsRequest(transformId)
    )(
      executor = req => apply().transform().getTransformStats(req, RequestOptions.DEFAULT)
    )(
      transformer = resp => {
        val statsArray = resp.getTransformsStats.asScala
        statsArray.headOption.map { stats =>
          TransformStats(
            id = stats.getId,
            state = TransformState(stats.getState.value()),
            documentsProcessed = stats.getIndexerStats.getDocumentsProcessed,
            documentsIndexed = stats.getIndexerStats.getDocumentsIndexed,
            indexFailures = stats.getIndexerStats.getIndexFailures,
            searchFailures = stats.getIndexerStats.getSearchFailures,
            lastCheckpoint = Option(stats.getCheckpointingInfo)
              .flatMap(c => Option(c.getLast))
              .map(_.getCheckpoint),
            operationsBehind = Option(stats.getCheckpointingInfo)
              .flatMap(info => Option(info.getOperationsBehind))
              .getOrElse(0L),
            processingTimeMs = stats.getIndexerStats.getProcessingTime
          )
        }
      }
    )
  }

  override private[client] def executeScheduleTransformNow(
    transformId: String
  ): result.ElasticResult[Boolean] = {
    executeRestAction(
      operation = "scheduleNow",
      retryable = false
    )(
      request = {
        val req = new Request(
          "POST",
          s"/_transform/$transformId/_schedule_now"
        )
        req.setJsonEntity("{}")
        req
      }
    )(
      executor = req => apply().getLowLevelClient.performRequest(req)
    )(
      transformer = resp =>
        resp.getStatusLine.getStatusCode match {
          case 200 | 201 =>
            logger.info(s"✅ Transform [$transformId] scheduled for immediate execution")
            true

          case 409 =>
            logger.warn(s"⚠️ Transform [$transformId] is already running")
            true

          case code =>
            logger.error(s"❌ Unexpected response code for [$transformId]: $code")
            false
        }
    )
  }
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
        val json = watcher.node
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
          val source = resp.getSourceAsMap
          val interval: Option[TransformTimeInterval] = {
            source.get("trigger") match {
              case triggerMap: java.util.Map[String, _] =>
                triggerMap.asScala.get("schedule") match {
                  case Some(scheduleMap: java.util.Map[String, _]) =>
                    scheduleMap.asScala.get("interval") match {
                      case Some(interval: String) =>
                        TransformTimeInterval(interval) match {
                          case Some(ti) => Some(ti)
                          case _ =>
                            logger.warn(
                              s"Watcher [$id] has invalid interval: $interval"
                            )
                            None
                        }
                      case _ =>
                        scheduleMap.asScala.get("cron") match {
                          case Some(cron: String) =>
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
                          case _ => None
                        }
                    }
                  case _ => None
                }
              case _ => None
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
            val timestamp =
              state.map(_.getTimestamp).getOrElse(ZonedDateTime.now())
            val activationState =
              WatcherActivationState(active = active, timestamp = timestamp)
            WatcherStatus(
              id = id,
              version = version,
              activationState = activationState,
              executionState =
                Option(status.getExecutionState).map(es => WatcherExecutionState(es.name())),
              lastChecked = Option(status.lastChecked()),
              lastMetCondition = Option(status.lastMetCondition()),
              interval = interval
            )
          }
        } else {
          None
        }
      }
    )

  override private[client] def executeListWatchers(): ElasticResult[Seq[WatcherStatus]] =
    executeRestLowLevelAction[Seq[WatcherStatus]](
      operation = "listWatchers",
      index = None,
      retryable = true
    )(
      request = new Request("POST", "/_watcher/_query/watches")
    )(
      transformer = resp => {
        val jsonString = EntityUtils.toString(resp.getEntity)
        val root = mapper.readTree(jsonString)
        if (root.has("watches")) {
          root.get("watches") match {
            case watchersNode: ArrayNode =>
              logger.info(s"Found ${watchersNode.size()} watchers")
              watchersNode.elements().asScala.toSeq.map { watcherNode: JsonNode =>
                val id = watcherNode.get("_id").asText()
                val watch = watcherNode.get("watch")
                val interval: Option[TransformTimeInterval] = {
                  watch.get("trigger") match {
                    case triggerNode if triggerNode.has("schedule") =>
                      val scheduleNode = triggerNode.get("schedule")
                      if (scheduleNode.has("interval")) {
                        val intervalStr = scheduleNode.get("interval").asText()
                        TransformTimeInterval(intervalStr) match {
                          case Some(ti) => Some(ti)
                          case _ =>
                            logger.warn(
                              s"Watcher [$id] has invalid interval: $intervalStr"
                            )
                            None
                        }
                      } else if (scheduleNode.has("cron")) {
                        val cronExpr = scheduleNode.get("cron").asText()
                        CronIntervalCalculator.validateAndCalculate(cronExpr) match {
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
                              s"Watcher [$id] has invalid cron expression: $cronExpr"
                            )
                            None
                        }
                      } else {
                        None
                      }
                    case _ => None
                  }
                }

                interval match {
                  case None =>
                    logger.warn(s"Watcher [$id] does not have a valid schedule interval")
                  case Some(t) => // valid interval
                    logger.info(s"Watcher [$id] has schedule interval: $t")
                }

                val status = watcherNode.get("status")
                val state = Option(status.get("state"))
                val active = state.exists(_.get("active").asBoolean())
                val timestamp = state
                  .flatMap(s => Option(s.get("timestamp")))
                  .map(_.asText())
                  .flatMap { ts =>
                    try {
                      Some(ZonedDateTime.parse(ts))
                    } catch {
                      case e: Exception =>
                        logger.warn(
                          s"Failed to parse timestamp '$ts' for watcher [$id]: ${e.getMessage}"
                        )
                        None
                    }
                  }
                val activationState = WatcherActivationState(
                  active = active,
                  timestamp = timestamp.getOrElse(ZonedDateTime.now())
                )
                val version = Option(watcherNode.get("version")).map(_.asLong()).getOrElse(-1L)
                WatcherStatus(
                  id = id,
                  version = version,
                  activationState = activationState,
                  executionState = None,
                  lastChecked = None,
                  lastMetCondition = None,
                  interval = interval
                )
              }
            case _ =>
              logger.warn(
                s"Unexpected 'watches' node type: ${root.get("watches").getClass.getName}"
              )
              Seq.empty
          }
        } else {
          Seq.empty
        }
      }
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
