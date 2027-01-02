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

package app.softnetwork.elastic.client.java

import akka.NotUsed
import akka.actor.ActorSystem
import akka.stream.scaladsl
import akka.stream.scaladsl.{Flow, Source}
import app.softnetwork.elastic.client._
import app.softnetwork.elastic.client.bulk._
import app.softnetwork.elastic.client.scroll._
import app.softnetwork.elastic.sql.bridge._
import app.softnetwork.elastic.sql.query.{Criteria, SQLAggregation, SingleSearch}
import app.softnetwork.elastic.sql.serialization._
import app.softnetwork.elastic.client.result.{
  ElasticError,
  ElasticFailure,
  ElasticResult,
  ElasticSuccess
}
import app.softnetwork.elastic.sql.policy.{
  EnrichPolicy,
  EnrichPolicyTask,
  EnrichPolicyTaskStatus,
  EnrichPolicyType
}
import app.softnetwork.elastic.sql.{PainlessContextType, PainlessTarget}
import app.softnetwork.elastic.sql.schema.TableAlias
import app.softnetwork.elastic.sql.transform.{
  Delay,
  TransformConfig,
  TransformState,
  TransformStats,
  TransformTimeInterval
}
import app.softnetwork.elastic.sql.watcher.{
  Watcher,
  WatcherActivationState,
  WatcherExecutionState,
  WatcherStatus
}
import app.softnetwork.elastic.utils.CronIntervalCalculator
import co.elastic.clients.elasticsearch._types.SlicedScroll
import co.elastic.clients.elasticsearch._types.mapping.TypeMapping
import co.elastic.clients.elasticsearch._types.{
  Conflicts,
  ExpandWildcard,
  FieldSort,
  FieldValue,
  Refresh,
  Result,
  SortOptions,
  SortOrder,
  Time
}
import co.elastic.clients.elasticsearch.cat.IndicesRequest
import co.elastic.clients.elasticsearch.core.bulk.{
  BulkOperation,
  CreateOperation,
  DeleteOperation,
  IndexOperation,
  OperationType,
  UpdateAction,
  UpdateOperation
}
import co.elastic.clients.elasticsearch.core.msearch.{
  MultisearchBody,
  MultisearchHeader,
  RequestItem
}
import co.elastic.clients.elasticsearch.core._
import co.elastic.clients.elasticsearch.core.reindex.{Destination, Source => ESSource}
import co.elastic.clients.elasticsearch.core.search.{PointInTimeReference, TrackHits}
import co.elastic.clients.elasticsearch.enrich.{
  DeletePolicyRequest,
  ExecutePolicyRequest,
  GetPolicyRequest,
  PutPolicyRequest
}
import co.elastic.clients.elasticsearch.indices.update_aliases.{Action, AddAction, RemoveAction}
import co.elastic.clients.elasticsearch.indices.{ExistsRequest => IndexExistsRequest, _}
import co.elastic.clients.elasticsearch.ingest.{
  DeletePipelineRequest,
  GetPipelineRequest,
  PutPipelineRequest
}
import co.elastic.clients.elasticsearch.license.{
  GetLicenseRequest,
  PostStartBasicRequest,
  PostStartTrialRequest
}
import co.elastic.clients.elasticsearch.transform.{
  DeleteTransformRequest,
  GetTransformStatsRequest,
  PutTransformRequest,
  ScheduleNowTransformRequest,
  StartTransformRequest,
  StopTransformRequest
}
import co.elastic.clients.elasticsearch.watcher.{
  DeleteWatchRequest,
  GetWatchRequest,
  PutWatchRequest,
  PutWatchResponse,
  Watch,
  WatchStatus
}
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import com.google.gson.JsonParser

import _root_.java.io.{IOException, StringReader}
import _root_.java.util.concurrent.atomic.AtomicBoolean
import _root_.java.util.{Map => JMap}
import scala.collection.immutable.ListMap
import scala.jdk.CollectionConverters._
import scala.concurrent.{ExecutionContext, Future}
import scala.language.implicitConversions
import scala.util.{Failure, Success, Try}

trait JavaClientApi
    extends ElasticClientApi
    with JavaClientIndicesApi
    with JavaClientAliasApi
    with JavaClientSettingsApi
    with JavaClientMappingApi
    with JavaClientRefreshApi
    with JavaClientFlushApi
    with JavaClientCountApi
    with JavaClientIndexApi
    with JavaClientUpdateApi
    with JavaClientDeleteApi
    with JavaClientGetApi
    with JavaClientSearchApi
    with JavaClientBulkApi
    with JavaClientScrollApi
    with JavaClientCompanion
    with JavaClientVersionApi
    with JavaClientClusterApi
    with JavaClientPipelineApi
    with JavaClientTemplateApi
    with JavaClientEnrichPolicyApi
    with JavaClientTransformApi
    with JavaClientWatcherApi
    with JavaClientLicenseApi

/** Elasticsearch client implementation using the Java Client
  * @see
  *   [[VersionApi]] for version information
  */
trait JavaClientVersionApi extends VersionApi with JavaClientHelpers {
  _: JavaClientCompanion =>
  override private[client] def buildElasticMajor: Option[Int] = Some(
    JavaClientBuildInfo.elasticMajor
  )
  override private[client] def executeVersion(): ElasticResult[String] =
    executeJavaAction(
      operation = "version",
      index = None,
      retryable = true
    )(
      apply().info()
    ) { response =>
      response.version().number()
    }
}

trait JavaClientClusterApi extends ClusterApi with JavaClientHelpers {
  _: JavaClientCompanion =>
  override private[client] def executeGetClusterName(): ElasticResult[String] =
    executeJavaAction(
      operation = "cluster_name",
      index = None,
      retryable = true
    )(
      apply().info()
    ) { response =>
      response.clusterName()
    }

  override private[client] def executeGetClusterUuid(): ElasticResult[String] =
    executeJavaAction(
      operation = "cluster_uuid",
      index = None,
      retryable = true
    )(
      apply().info()
    ) { response =>
      response.clusterUuid()
    }
}

/** Elasticsearch client implementation of Indices API using the Java Client
  * @see
  *   [[IndicesApi]] for index management operations
  */
trait JavaClientIndicesApi extends IndicesApi with JavaClientHelpers {
  _: JavaClientRefreshApi
    with JavaClientPipelineApi
    with JavaClientScrollApi
    with JavaClientBulkApi
    with JavaClientVersionApi
    with JavaClientTemplateApi
    with JavaClientCompanion =>
  override private[client] def executeCreateIndex(
    index: String,
    settings: String,
    mappings: Option[String],
    aliases: Seq[TableAlias]
  ): ElasticResult[Boolean] =
    executeJavaBooleanAction(
      operation = "createIndex",
      index = Some(index),
      retryable = false
    )(
      apply()
        .indices()
        .create {
          val req = new CreateIndexRequest.Builder()
            .index(index)
            .settings(new IndexSettings.Builder().withJson(new StringReader(settings)).build())
            .aliases(
              aliases
                .map(alias => {
                  // TF-4 (D2): the alias's ONE render, the `_alias` body `addAlias` sends
                  // (filter, routing, the flags only when true)
                  (
                    alias.alias,
                    new Alias.Builder().withJson(new StringReader(alias.node.toString)).build()
                  )
                })
                .toMap
                .asJava
            )
          mappings match {
            case None => req.build()
            case Some(m) =>
              req
                .mappings(
                  new TypeMapping.Builder()
                    .withJson(
                      new StringReader(m)
                    )
                    .build()
                )
                .build()
          }
        }
    )(_.acknowledged())

  override private[client] def executeGetIndex(index: String): ElasticResult[Option[String]] = {
    executeJavaAction(
      operation = "getIndex",
      index = Some(index),
      retryable = true
    )(
      apply()
        .indices()
        .get(
          new GetIndexRequest.Builder().index(index).build()
        )
    )(response => {
      val indices = response.result.asScala
      indices.get(index) match {
        case Some(value)              => Some(convertToJson(value))
        case None if indices.nonEmpty =>
          // Issue #276 -- `index` is an ALIAS: the response is keyed by the CONCRETE index names.
          // Hand the whole map to core, whose `Index.apply` resolves an alias over one index and
          // reports an alias over several as not found.
          val root = mapper.createObjectNode()
          indices.foreach { case (name, value) =>
            root.set[JsonNode](name, mapper.readTree(convertToJson(value)))
            ()
          }
          Some(root.toString)
        case None => None
      }
    })
  }

  /** SCHEMA-7 (D7) -- `GET <source>/_field_caps?fields=*`, the typed answer as JSON (as
    * `executeGetIndex` answers); an error status (403 for a user who may not read it) is the
    * failure's `statusCode`.
    */
  override private[client] def executeFieldCaps(source: String): ElasticResult[Option[String]] =
    executeJavaAction(
      operation = "fieldCaps",
      index = Some(source),
      retryable = true
    )(
      apply().fieldCaps(new FieldCapsRequest.Builder().index(source).fields("*").build())
    )(response => Some(convertToJson(response)))

  /** `body` holds JSON nulls, which reset a setting of the source ([[executeJavaPutAction]]). */
  override private[client] def executeCloneIndex(
    source: String,
    target: String,
    body: String
  ): ElasticResult[Boolean] =
    executeJavaPutAction(
      operation = "cloneIndex",
      index = target,
      endpoint = s"/$source/_clone/$target?wait_for_active_shards=1&timeout=10s",
      body = body
    )(answer =>
      answer.path("acknowledged").asBoolean() && answer.path("shards_acknowledged").asBoolean()
    )

  override private[client] def executeDeleteIndex(index: String): ElasticResult[Boolean] =
    executeJavaBooleanAction(
      operation = "deleteIndex",
      index = Some(index),
      retryable = false
    )(
      apply()
        .indices()
        .delete(new DeleteIndexRequest.Builder().index(index).build())
    )(_.acknowledged())

  override private[client] def executeCloseIndex(index: String): ElasticResult[Boolean] =
    executeJavaBooleanAction(
      operation = "closeIndex",
      index = Some(index),
      retryable = false
    )(
      apply()
        .indices()
        .close(new CloseIndexRequest.Builder().index(index).build())
    )(_.acknowledged())

  override private[client] def executeOpenIndex(index: String): ElasticResult[Boolean] =
    executeJavaBooleanAction(
      operation = "openIndex",
      index = Some(index),
      retryable = false
    )(
      apply()
        .indices()
        .open(new OpenRequest.Builder().index(index).build())
    )(_.acknowledged())

  override private[client] def executeReindex(
    sourceIndex: String,
    targetIndex: String,
    refresh: Boolean,
    pipeline: Option[String]
  ): ElasticResult[(Boolean, Option[Long])] =
    executeJavaAction(
      operation = "reindex",
      index = Some(s"$sourceIndex -> $targetIndex"),
      retryable = false
    )(
      apply()
        .reindex(
          new ReindexRequest.Builder()
            .source(new ESSource.Builder().index(sourceIndex).build())
            .dest {
              val dest = new Destination.Builder().index(targetIndex)
              pipeline.foreach(p => dest.pipeline(p))
              dest.build()
            }
            .refresh(refresh)
            .build()
        )
    ) { response =>
      // TF-4 (D6): the documents Elasticsearch refused, into the ONE message
      val failures = response.failures().asScala.toList.map { failure =>
        val cause = failure.cause()
        ReindexFailure.Item(
          causeType = Option(cause).flatMap(c => Option(c.`type`())).getOrElse("unknown"),
          reason = Option(cause).flatMap(c => Option(c.reason())).getOrElse(""),
          causedBy = Option(cause)
            .flatMap(c => Option(c.causedBy()))
            .map(cb =>
              (Option(cb.`type`()).getOrElse("unknown"), Option(cb.reason()).getOrElse(""))
            ),
          status = Some(failure.status())
        )
      }
      if (failures.nonEmpty) {
        val error = ReindexFailure.error(sourceIndex, targetIndex, failures)
        logger.error(error.message)
        Left(error)
      } else {
        val total: Option[Long] = Option(response.total()).map(t => t: Long)
        Right((true, total))
      }
    }.flatMap[(Boolean, Option[Long])] {
      case Left(error)   => ElasticFailure(error)
      case Right(result) => ElasticSuccess(result)
    }

  override private[client] def executeIndexExists(index: String): ElasticResult[Boolean] =
    executeJavaBooleanAction(
      operation = "indexExists",
      index = Some(index),
      retryable = false
    )(
      apply()
        .indices()
        .exists(
          new IndexExistsRequest.Builder().index(index).build()
        )
    )(_.value())

  override private[client] def executeDeleteByQuery(
    index: String,
    jsonQuery: String,
    refresh: Boolean
  ): ElasticResult[Long] =
    executeJavaAction(
      operation = "deleteByQuery",
      index = Some(index),
      retryable = true
    )(
      apply().deleteByQuery(
        new DeleteByQueryRequest.Builder()
          .index(index)
          .withJson(new StringReader(jsonQuery)) // JSON query as raw string
          .refresh(refresh)
          .conflicts(Conflicts.Proceed)
          .build()
      )
    )(_.deleted())

  override private[client] def executeIsIndexClosed(index: String): ElasticResult[Boolean] =
    executeJavaAction(
      operation = "isIndexClosed",
      index = Some(index),
      retryable = true
    )(
      apply()
        .cat()
        .indices(
          new IndicesRequest.Builder()
            .index(index)
            .build()
        )
    ) { response =>
      response.valueBody().asScala.headOption match {
        case Some(info) => info.status() == "close"
        case None       => false
      }
    }

  override private[client] def executeUpdateByQuery(
    index: String,
    jsonQuery: String,
    pipelineId: Option[String],
    refresh: Boolean
  ): ElasticResult[Long] = {

    executeJavaAction(
      operation = "updateByQuery",
      index = Some(index),
      retryable = true
    )(
      apply().updateByQuery(
        new UpdateByQueryRequest.Builder()
          .index(index)
          .refresh(refresh)
          .pipeline(pipelineId.orNull)
          .withJson(new StringReader(jsonQuery))
          .build()
      )
    ) { response =>
      response.updated()
    }
  }
}

/** Elasticsearch client implementation of Alias API using the Java Client
  * @see
  *   [[AliasApi]] for alias management operations
  */
trait JavaClientAliasApi extends AliasApi with JavaClientHelpers {
  _: JavaClientIndicesApi with JavaClientCompanion =>

  override private[client] def executeAddAlias(
    alias: TableAlias
  ): ElasticResult[Boolean] =
    executeJavaBooleanAction(
      operation = "addAlias",
      index = Some(alias.table),
      retryable = false
    ) {
      val node = alias.node
      node.put("index", alias.table)
      node.put("alias", alias.alias)

      val action = mapper.createObjectNode()
      action.set("add", node)

      val addAction = new Action.Builder().withJson(new StringReader(action))
      apply()
        .indices()
        .updateAliases(
          new UpdateAliasesRequest.Builder()
            .actions(
              addAction.build()
            )
            .build()
        )
    }(_.acknowledged())

  override private[client] def executeRemoveAlias(
    index: String,
    alias: String
  ): ElasticResult[Boolean] =
    executeJavaBooleanAction(
      operation = "removeAlias",
      index = Some(index),
      retryable = false
    )(
      apply()
        .indices()
        .updateAliases(
          new UpdateAliasesRequest.Builder()
            .actions(
              new Action.Builder()
                .remove(new RemoveAction.Builder().index(index).alias(alias).build())
                .build()
            )
            .build()
        )
    )(_.acknowledged())

  override private[client] def executeAliasExists(alias: String): ElasticResult[Boolean] =
    executeJavaBooleanAction(
      operation = "aliasExists",
      index = None,
      retryable = false
    )(
      apply()
        .indices()
        .existsAlias(
          new ExistsAliasRequest.Builder().name(alias).build()
        )
    )(_.value())

  override private[client] def executeGetAliases(index: String): ElasticResult[String] =
    executeJavaAction(
      operation = "getAliases",
      index = Some(index),
      retryable = false
    )(
      apply()
        .indices()
        .getAlias(
          new GetAliasRequest.Builder().index(index).build()
        )
    )(response => convertToJson(response))

  override private[client] def executeSwapAlias(
    oldIndex: String,
    newIndex: String,
    alias: String
  ): ElasticResult[Boolean] =
    executeJavaBooleanAction(
      operation = "swapAlias",
      index = Some(s"$oldIndex <-> $newIndex"),
      retryable = false
    )(
      apply()
        .indices()
        .updateAliases(
          new UpdateAliasesRequest.Builder()
            .actions(
              List(
                new Action.Builder()
                  .remove(new RemoveAction.Builder().index(oldIndex).alias(alias).build())
                  .build(),
                new Action.Builder()
                  .add(new AddAction.Builder().index(newIndex).alias(alias).build())
                  .build()
              ).asJava
            )
            .build()
        )
    )(_.acknowledged())

}

/** Elasticsearch client implementation of Settings API using the Java Client
  * @see
  *   [[SettingsApi]] for settings management operations
  */
trait JavaClientSettingsApi extends SettingsApi with JavaClientHelpers {
  _: JavaClientIndicesApi with JavaClientCompanion =>

  override private[client] def executeUpdateSettings(
    index: String,
    settings: String
  ): ElasticResult[Boolean] =
    // a null resets a setting, and the typed request drops it
    if (holdsNull(mapper.readTree(settings)))
      executeJavaPutAction(
        operation = "updateSettings",
        index = index,
        endpoint = s"/$index/_settings",
        body = settings
      )(_.path("acknowledged").asBoolean())
    else
      executeJavaBooleanAction(
        operation = "updateSettings",
        index = Some(index),
        retryable = false
      )(
        apply()
          .indices()
          .putSettings(
            new PutIndicesSettingsRequest.Builder()
              .index(index)
              .settings(new IndexSettings.Builder().withJson(new StringReader(settings)).build())
              .build()
          )
      )(_.acknowledged())

  override private[client] def executeLoadSettings(index: String): ElasticResult[String] =
    executeJavaAction(
      operation = "loadSettings",
      index = Some(index),
      retryable = true
    )(
      apply()
        .indices()
        .getSettings(
          new GetIndicesSettingsRequest.Builder().index(index).build()
        )
    )(response => convertToJson(response))

}

/** Elasticsearch client implementation of Mapping API using the Java Client
  * @see
  *   [[MappingApi]] for mapping management operations
  */
trait JavaClientMappingApi extends MappingApi with JavaClientHelpers {
  _: JavaClientSettingsApi
    with JavaClientIndicesApi
    with JavaClientRefreshApi
    with JavaClientVersionApi
    with JavaClientAliasApi
    with JavaClientCountApi
    with JavaClientCompanion =>

  override private[client] def executeSetMapping(
    index: String,
    mapping: String
  ): ElasticResult[Boolean] =
    executeJavaBooleanAction(
      operation = "setMapping",
      index = Some(index),
      retryable = false
    )(
      apply()
        .indices()
        .putMapping(
          new PutMappingRequest.Builder().index(index).withJson(new StringReader(mapping)).build()
        )
    )(_.acknowledged())

  override private[client] def executeGetMapping(index: String): ElasticResult[String] =
    executeJavaAction(
      operation = "getMapping",
      index = Some(index),
      retryable = true
    )(
      apply()
        .indices()
        .getMapping(
          new GetMappingRequest.Builder().index(index).build()
        )
    ) { response =>
      val valueOpt = response.result().asScala.get(index)
      valueOpt match {
        case Some(value) => convertToJson(value)
        case None        => """"{"properties": {}}"""
      }
    }

  /** Get the mapping properties of an index.
    *
    * @param index
    *   - the name of the index to get the mapping properties for
    * @return
    *   the mapping properties of the index as a JSON string
    */
  override def getMappingProperties(index: String): ElasticResult[String] = {
    getMapping(index).flatMap { jsonString =>
      // ✅ Extracting mapping from JSON
      ElasticResult.attempt(
        JsonParser.parseString(jsonString).getAsJsonObject
      ) match {
        case ElasticFailure(error) =>
          logger.error(s"❌ Failed to parse JSON mapping for index '$index': ${error.message}")
          return ElasticFailure(error.copy(operation = Some("getMapping"), index = Some(index)))
        case ElasticSuccess(indexObj) =>
          val settingsObj = indexObj
            .getAsJsonObject("mappings")
          ElasticSuccess(settingsObj.toString)
      }
    }
  }

  override private[client] def executeGetAllMappings(
    indices: Seq[String]
  ): ElasticResult[Map[String, String]] =
    executeJavaAction(
      operation = "getAllMappings",
      index = None,
      retryable = true
    )(
      apply()
        .indices()
        .getMapping(
          new GetMappingRequest.Builder()
            .index(indices.asJava)
            .expandWildcards(
              List(
                ExpandWildcard.Open,
                ExpandWildcard.Closed
              ).asJava
            )
            .build()
        )
    ) { response =>
      response
        .result()
        .asScala
        .map { case (index, mapping) =>
          (index, convertToJson(mapping))
        }
        .toMap
    }
}

/** Elasticsearch client implementation of Refresh API using the Java Client
  * @see
  *   [[RefreshApi]] for index refresh operations
  */
trait JavaClientRefreshApi extends RefreshApi with JavaClientHelpers {
  _: JavaClientCompanion =>

  override private[client] def executeRefresh(index: String): ElasticResult[Boolean] =
    executeJavaBooleanAction(
      operation = "refresh",
      index = Some(index),
      retryable = false
    )(
      apply()
        .indices()
        .refresh(
          new RefreshRequest.Builder().index(index).build()
        )
    )(
      _.shards()
        .failed()
        .intValue() == 0
    )

}

/** Elasticsearch client implementation of Flush API using the Java Client
  * @see
  *   [[FlushApi]] for index flush operations
  */
trait JavaClientFlushApi extends FlushApi with JavaClientHelpers {
  _: JavaClientCompanion =>

  override private[client] def executeFlush(
    index: String,
    force: Boolean,
    wait: Boolean
  ): ElasticResult[Boolean] =
    executeJavaBooleanAction(
      operation = "flush",
      index = Some(index),
      retryable = false
    )(
      apply()
        .indices()
        .flush(
          new FlushRequest.Builder().index(index).force(force).waitIfOngoing(wait).build()
        )
    )(
      _.shards()
        .failed()
        .intValue() == 0
    )

}

/** Elasticsearch client implementation of Count API using the Java Client
  * @see
  *   [[CountApi]] for count operations
  */
trait JavaClientCountApi extends CountApi with JavaClientHelpers {
  _: JavaClientCompanion =>

  private def countRequest(query: ElasticQuery): CountRequest =
    new CountRequest.Builder()
      .index(query.indices.asJava)
      .withJson(new StringReader(s"""{"query":${countedQuery(query)}}"""))
      .build()

  override private[client] def executeCount(
    query: ElasticQuery
  ): ElasticResult[Option[Double]] =
    executeJavaAction(
      operation = "count",
      index = Some(query.indices.mkString(",")),
      retryable = true
    )(
      apply()
        .count(
          countRequest(query)
        )
    ) { response =>
      completeCount(response.count().toDouble, response.shards().failed().intValue())
    }

  override private[client] def executeCountAsync(
    query: ElasticQuery
  )(implicit ec: ExecutionContext): Future[ElasticResult[Option[Double]]] =
    fromCompletableFuture(
      async()
        .count(
          countRequest(query)
        )
    ).map { response =>
      ElasticResult.attempt(
        completeCount(response.count().toDouble, response.shards().failed().intValue())
      )
    }

}

/** Elasticsearch client implementation of Index API using the Java Client
  * @see
  *   [[IndexApi]] for index operations
  */
trait JavaClientIndexApi extends IndexApi with JavaClientHelpers {
  _: JavaClientSettingsApi with JavaClientCompanion =>

  override private[client] def executeIndex(
    index: String,
    id: String,
    source: String,
    wait: Boolean
  ): ElasticResult[Boolean] =
    executeJavaBooleanAction(
      operation = "index",
      index = Some(index),
      retryable = false
    )(
      apply()
        .index(
          new IndexRequest.Builder()
            .index(index)
            .id(id)
            .withJson(new StringReader(source))
            .refresh(if (wait) Refresh.WaitFor else Refresh.False)
            .build()
        )
    )(resp =>
      resp.result() match {
        case Result.Created | Result.Updated | Result.NoOp => true
        case _                                             => false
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
    fromCompletableFuture(
      async()
        .index(
          new IndexRequest.Builder()
            .index(index)
            .id(id)
            .withJson(new StringReader(source))
            .refresh(if (wait) Refresh.WaitFor else Refresh.False)
            .build()
        )
    ).map { resp =>
      resp.result() match {
        case Result.Created | Result.Updated | Result.NoOp => ElasticSuccess(true)
        case _                                             => ElasticSuccess(false)
      }
    }
}

/** Elasticsearch client implementation of Update API using the Java Client
  * @see
  *   [[UpdateApi]] for update operations
  */
trait JavaClientUpdateApi extends UpdateApi with JavaClientHelpers {
  _: JavaClientSettingsApi with JavaClientCompanion =>

  override private[client] def executeUpdate(
    index: String,
    id: String,
    source: String,
    upsert: Boolean,
    wait: Boolean
  ): ElasticResult[Boolean] =
    executeJavaBooleanAction(
      operation = "update",
      index = Some(index),
      retryable = false
    )(
      apply()
        .update(
          new UpdateRequest.Builder[JMap[String, Object], JMap[String, Object]]()
            .index(index)
            .id(id)
            .doc(mapper.readValue(source, classOf[JMap[String, Object]]))
            .docAsUpsert(upsert)
            .refresh(if (wait) Refresh.WaitFor else Refresh.False)
            .build(),
          classOf[JMap[String, Object]]
        )
    )(resp =>
      resp.result() match {
        case Result.Created | Result.Updated | Result.NoOp => true
        case Result.NotFound =>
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
    fromCompletableFuture(
      async()
        .update(
          new UpdateRequest.Builder[JMap[String, Object], JMap[String, Object]]()
            .index(index)
            .id(id)
            .doc(mapper.readValue(source, classOf[JMap[String, Object]]))
            .docAsUpsert(upsert)
            .refresh(if (wait) Refresh.WaitFor else Refresh.False)
            .build(),
          classOf[JMap[String, Object]]
        )
    ).map { resp =>
      resp.result() match {
        case Result.Created | Result.Updated | Result.NoOp => ElasticSuccess(true)
        case Result.NotFound =>
          ElasticFailure(
            ElasticError(
              s"Document with id: $id not found in index: $index"
            ) // if upsert is false
          )
        case _ => ElasticSuccess(false)
      }
    }

}

/** Elasticsearch client implementation of Delete API using the Java Client
  * @see
  *   [[DeleteApi]] for delete operations
  */
trait JavaClientDeleteApi extends DeleteApi with JavaClientHelpers {
  _: JavaClientSettingsApi with JavaClientCompanion =>

  override private[client] def executeDelete(
    index: String,
    id: String,
    wait: Boolean
  ): ElasticResult[Boolean] =
    executeJavaBooleanAction(
      operation = "delete",
      index = Some(index),
      retryable = false
    )(
      apply()
        .delete(
          new DeleteRequest.Builder()
            .index(index)
            .id(id)
            .refresh(if (wait) Refresh.WaitFor else Refresh.False)
            .build()
        )
    )(resp =>
      resp.result() match {
        case Result.Deleted | Result.NoOp => true
        case _                            => false
      }
    )

  override private[client] def executeDeleteAsync(index: String, id: String, wait: Boolean)(implicit
    ec: ExecutionContext
  ): Future[ElasticResult[Boolean]] =
    fromCompletableFuture(
      async()
        .delete(
          new DeleteRequest.Builder()
            .index(index)
            .id(id)
            .refresh(if (wait) Refresh.WaitFor else Refresh.False)
            .build()
        )
    ).map { resp =>
      resp.result() match {
        case Result.Deleted | Result.NoOp => ElasticSuccess(true)
        case _                            => ElasticSuccess(false)
      }
    }

}

/** Elasticsearch client implementation of Get API using the Java Client
  * @see
  *   [[GetApi]] for get operations
  */
trait JavaClientGetApi extends GetApi with JavaClientHelpers {
  _: JavaClientCompanion =>

  override private[client] def executeGet(
    index: String,
    id: String
  ): ElasticResult[Option[String]] =
    executeJavaAction(
      operation = "get",
      index = Some(index),
      retryable = true
    )(
      apply()
        .get(
          new GetRequest.Builder()
            .index(index)
            .id(id)
            .build(),
          classOf[JMap[String, Object]]
        )
    ) { response =>
      if (response.found()) {
        Some(mapper.writeValueAsString(response.source()))
      } else {
        None
      }
    }

  override private[client] def executeGetAsync(index: String, id: String)(implicit
    ec: ExecutionContext
  ): Future[ElasticResult[Option[String]]] =
    fromCompletableFuture(
      async()
        .get(
          new GetRequest.Builder()
            .index(index)
            .id(id)
            .build(),
          classOf[JMap[String, Object]]
        )
    ).map { response =>
      if (response.found()) {
        ElasticSuccess(Some(mapper.writeValueAsString(response.source())))
      } else {
        ElasticSuccess(None)
      }
    }

}

/** Elasticsearch client implementation of Search API using the Java Client
  * @see
  *   [[SearchApi]] for search operations
  */
trait JavaClientSearchApi extends SearchApi with JavaClientHelpers {
  _: JavaClientCompanion =>

  /** Issue #222 -- the search-body serializer every `SingleSearch` conversion made from this trait
    * picks up (implicit scope of the bridge's `requestToElasticSearchRequest` /
    * `sqlQueryToAggregations`): elastic4s's two-argument builder with the handler that renders an
    * `extended_stats` over a transformed expression WITH its script. See
    * [[JavaClientSearchBodySerializer]].
    */
  implicit def searchBodySerializer: SearchBodySerializer = JavaClientSearchBodySerializer

  /** The Elasticsearch major every script made from this trait is rendered for (implicit scope of
    * the bridge's conversions, as [[searchBodySerializer]] is): see `PainlessTarget`.
    *
    * A `date` doc value is a `ZonedDateTime` here: scripts render as they always have.
    */
  implicit def painlessTarget: PainlessTarget = PainlessTarget(
    JavaClientSearchBodySerializer.ElasticsearchMajor
  )

  override implicit def singleSearchToJsonQuery(singleSearch: SingleSearch)(implicit
    timestamp: Long,
    contextType: PainlessContextType = PainlessContextType.Query
  ): String =
    implicitly[ElasticSearchRequest](singleSearch).query

  override private[client] def executeSingleSearch(
    elasticQuery: ElasticQuery
  ): ElasticResult[Option[JsonNode]] =
    executeJavaAction(
      operation = "singleSearch",
      index = Some(elasticQuery.indices.mkString(",")),
      retryable = true
    )(
      // Single parse (#228): document type ObjectNode materializes each _source once as the
      // Jackson tree core consumes — no typed-response-to-String round trip.
      apply()
        .search(
          new SearchRequest.Builder()
            .index(elasticQuery.indices.asJava)
            .withJson(
              new StringReader(elasticQuery.query)
            )
            .build(),
          classOf[ObjectNode]
        )
    )(resp => Some(searchResponseToTree(resp)))

  override private[client] def executeMultiSearch(
    elasticQueries: ElasticQueries
  ): ElasticResult[Option[JsonNode]] =
    executeJavaAction(
      operation = "multiSearch",
      index = Some(elasticQueries.queries.flatMap(_.indices).distinct.mkString(",")),
      retryable = true
    ) {
      val items = elasticQueries.queries.map { q =>
        new RequestItem.Builder()
          .header(new MultisearchHeader.Builder().index(q.indices.asJava).build())
          .body(new MultisearchBody.Builder().withJson(new StringReader(q.query)).build())
          .build()
      }

      val request = new MsearchRequest.Builder().searches(items.asJava).build()
      // Single parse (#228) — see executeSingleSearch
      apply().msearch(request, classOf[ObjectNode])
    }(resp => Some(msearchResponseToTree(resp)))

  override private[client] def executeSingleSearchAsync(
    elasticQuery: ElasticQuery
  )(implicit ec: ExecutionContext): Future[ElasticResult[Option[JsonNode]]] =
    fromCompletableFuture(
      // Single parse (#228) — see executeSingleSearch
      async()
        .search(
          new SearchRequest.Builder()
            .index(elasticQuery.indices.asJava)
            .withJson(new StringReader(elasticQuery.query))
            .build(),
          classOf[ObjectNode]
        )
    ).map { response =>
      ElasticSuccess(Some(searchResponseToTree(response))): ElasticResult[Option[JsonNode]]
    }.recover(
      asyncElasticFailure("singleSearch", Some(elasticQuery.indices.mkString(",")))
    )

  override private[client] def executeMultiSearchAsync(
    elasticQueries: ElasticQueries
  )(implicit ec: ExecutionContext): Future[ElasticResult[Option[JsonNode]]] =
    fromCompletableFuture {
      val items = elasticQueries.queries.map { q =>
        new RequestItem.Builder()
          .header(new MultisearchHeader.Builder().index(q.indices.asJava).build())
          .body(new MultisearchBody.Builder().withJson(new StringReader(q.query)).build())
          .build()
      }

      val request = new MsearchRequest.Builder().searches(items.asJava).build()
      // Single parse (#228) — see executeSingleSearch
      async().msearch(request, classOf[ObjectNode])
    }
      .map { response =>
        ElasticSuccess(Some(msearchResponseToTree(response))): ElasticResult[Option[JsonNode]]
      }
      .recover(
        asyncElasticFailure(
          "multiSearch",
          Some(elasticQueries.queries.flatMap(_.indices).distinct.mkString(","))
        )
      )

}

/** Elasticsearch client implementation of Bulk API using the Java Client
  * @see
  *   [[BulkApi]] for bulk operations
  */
trait JavaClientBulkApi extends BulkApi with JavaClientHelpers {
  _: JavaClientRefreshApi
    with JavaClientSettingsApi
    with JavaClientIndexApi
    with JavaClientCompanion =>
  override type BulkActionType = BulkOperation
  override type BulkResultType = BulkResponse

  override implicit private[client] def toBulkElasticAction(a: BulkOperation): BulkElasticAction =
    new BulkElasticAction {
      override def index: String = {
        a match {
          case op if op.isIndex  => op.index().index()
          case op if op.isCreate => op.create().index()
          case op if op.isDelete => op.delete().index()
          case op if op.isUpdate => op.update().index()
          case _ =>
            throw new IllegalArgumentException(s"Unsupported bulk operation type: ${a.getClass}")
        }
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
  ): Flow[Seq[A], R, NotUsed] = {
    val parallelism = Math.max(1, bulkOptions.balance)
    Flow[Seq[A]]
      .named("bulk")
      .mapAsyncUnordered[R](parallelism) { items =>
        val request =
          new BulkRequest.Builder().index(bulkOptions.defaultIndex).operations(items.asJava).build()
        Try(apply().bulk(request)) match {
          case Success(response) =>
            if (response.errors()) {
              val (rowsLeft, failedItems) =
                response.items().asScala.filter(_.status() >= 400).partition { item =>
                  BulkErrorAnalyzer
                    .isRowLeft(item.operationType() == OperationType.Create, item.status())
                }
              if (failedItems.nonEmpty) {
                val errorMessages =
                  failedItems
                    .take(10)
                    .map(i => s"(${i.index()}, ${i.id()}) -> ${i.error().reason()}")
                    .mkString(", ")
                logger.error(s"Bulk operation failed for items: $errorMessages")
              } else if (rowsLeft.isEmpty) {
                logger.warn("Bulk operation reported errors but no failed items found")
              }
            }
            Future.successful(response)
          case Failure(exception) =>
            logger.error(s"Bulk operation failed : ${exception.getMessage}")
            Future.failed(exception)
        }
      }
  }

  /** Convert a BulkResultType into individual results. This method must extract the successes and
    * failures from the ES response.
    *
    * @param result
    *   raw result from the bulk
    * @return
    *   sequence of Right(id) for success or Left(failed) for failure, in the order of the batch
    */
  override private[client] def extractBulkResults(
    result: BulkResponse,
    originalBatch: Seq[BulkItem]
  ): Seq[Either[FailedDocument, SuccessfulDocument]] = {
    // no results at all
    if (
      originalBatch.nonEmpty &&
      (result == null || (result.items() == null || result.items().isEmpty))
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
      result.items().asScala.toSeq.zipWithIndex.map { case (item, position) =>
        if (Option(item.error()).isEmpty)
          accepted(
            originalBatch,
            position,
            item.index(),
            item.id(),
            noop = item.result() == "noop"
          )
        else {
          val errorStatus = item.status()
          val errorType = item.error().`type`
          val errorReason = item.error().reason()

          val originalItemOpt = itemAt(originalBatch, position, item.index(), item.id())

          // Determine if the error is retryable
          val isRetryable =
            originalItemOpt.isDefined && (BulkErrorAnalyzer.isRetryable(errorStatus) ||
            BulkErrorAnalyzer.isRetryableByType(errorType))

          val document = originalItemOpt.map(_.document).getOrElse("")
          Left(
            FailedDocument(
              id = item.id(),
              index = item.index(),
              document = document,
              error = BulkError(
                message = errorReason,
                `type` = errorType,
                status = errorStatus
              ),
              retryable = isRetryable
            )
          )
        }
      }

    // if no individual results but overall failure, mark all as failed
    if (results.isEmpty && originalBatch.nonEmpty) {
      logger.error("Bulk operation failed with no individual item results")
      return originalBatch.map { item =>
        Left(
          FailedDocument(
            id = item.id.getOrElse("unknown"),
            index = item.index,
            document = item.document,
            error = BulkError(
              message = "Bulk operation failed with no individual item results",
              `type` = "internal_error",
              status = 500
            ),
            retryable = false
          )
        )
      }
    }

    results
  }

  override private[client] def toBulkAction(bulkItem: BulkItem): A = {
    import bulkItem._

    action match {
      case BulkAction.UPDATE =>
        val doc: JsonNode = document
        new BulkOperation.Builder()
          .update(
            new UpdateOperation.Builder()
              .index(bulkItem.index)
              .id(id.orNull)
              .action(
                new UpdateAction.Builder[JsonNode, JsonNode]()
                  .doc(doc)
                  .docAsUpsert(true)
                  .build()
              )
              .build()
          )
          .build()

      case BulkAction.CREATE_AT =>
        val row: JsonNode = document
        val unchanged: JsonNode = mapper.createObjectNode()
        new BulkOperation.Builder()
          .update(
            new UpdateOperation.Builder()
              .index(bulkItem.index)
              .id(id.orNull)
              .action(
                new UpdateAction.Builder[JsonNode, JsonNode]()
                  .doc(unchanged)
                  .upsert(row)
                  .build()
              )
              .build()
          )
          .build()

      case BulkAction.CREATE =>
        val doc: JsonNode = document
        new BulkOperation.Builder()
          .create(
            new CreateOperation.Builder[JsonNode]()
              .index(bulkItem.index)
              .id(id.orNull)
              .document(doc)
              .build()
          )
          .build()

      case BulkAction.DELETE =>
        val deleteId = id.getOrElse {
          throw new IllegalArgumentException(s"Missing id for delete on index ${bulkItem.index}")
        }
        new BulkOperation.Builder()
          .delete(new DeleteOperation.Builder().index(bulkItem.index).id(deleteId).build())
          .build()

      case _ =>
        val doc: JsonNode = document
        new BulkOperation.Builder()
          .index(
            new IndexOperation.Builder[JsonNode]()
              .index(bulkItem.index)
              .id(id.orNull)
              .document(doc)
              .build()
          )
          .build()
    }
  }

  /** Conversion BulkActionType -> BulkItem */
  override private[client] def actionToBulkItem(action: BulkActionType): BulkItem =
    action match {
      case op if op.isIndex =>
        BulkItem(
          index = op.index().index(),
          id = Option(op.index().id()),
          document = mapper.writeValueAsString(op.index().document()),
          action = BulkAction.INDEX,
          parent = None
        )
      case op if op.isCreate =>
        BulkItem(
          index = op.create().index(),
          id = Option(op.create().id()),
          document = mapper.writeValueAsString(op.create().document()),
          action = BulkAction.CREATE,
          parent = None
        )
      case op if op.isDelete =>
        BulkItem(
          index = op.delete().index(),
          id = Some(op.delete().id()),
          document = "",
          action = BulkAction.DELETE,
          parent = None
        )
      case op if op.isUpdate =>
        val update = op.update[JsonNode, JsonNode]()
        // only a CREATE_AT holds its row there
        val created = Option(update.action().upsert())
        BulkItem(
          index = update.index(),
          id = Some(update.id()),
          document = mapper.writeValueAsString(created.getOrElse(update.action().doc())),
          action = if (created.isDefined) BulkAction.CREATE_AT else BulkAction.UPDATE,
          parent = None
        )
      case _ =>
        throw new IllegalArgumentException(s"Unsupported bulk operation type: ${action.getClass}")
    }

}

/** Elasticsearch client implementation of Scroll API using the Java Client
  * @see
  *   [[ScrollApi]] for scroll operations
  */
trait JavaClientScrollApi extends ScrollApi with JavaClientHelpers {
  _: JavaClientVersionApi
    with JavaClientSearchApi
    with JavaClientSettingsApi
    with JavaClientCompanion =>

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
  ): scaladsl.Source[ListMap[String, Any], NotUsed] = {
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

                val searchRequest = new SearchRequest.Builder()
                  .index(elasticQuery.indices.asJava)
                  .withJson(new StringReader(elasticQuery.query))
                  .scroll(Time.of(t => t.time(config.keepAlive)))
                  .size(config.scrollSize)
                  .build()

                val response =
                  try apply().search(searchRequest, classOf[ObjectNode])
                  catch { case t: Throwable => throw searchPageFailure(t) }

                failedShardsPage("Initial scroll failed", response.shards())(new IOException(_))
                  .foreach(ex => throw ex)

                val scrollId = response.scrollId()

                if (scrollId == null) {
                  throw new IllegalStateException("Scroll ID is null in response")
                }

                val rawHits = response.hits().hits().size()

                try {
                  val results =
                    extractAllResults(
                      Left(response),
                      fieldAliases,
                      aggregations,
                      config.retainDocumentId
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
                // Subsequent scroll
                logger.debug(s"Fetching next scroll batch (scrollId: $scrollId)")

                val scrollRequest = new ScrollRequest.Builder()
                  .scrollId(scrollId)
                  .scroll(Time.of(t => t.time(config.keepAlive)))
                  .build()

                val response =
                  try apply().scroll(scrollRequest, classOf[ObjectNode])
                  catch { case t: Throwable => throw searchPageFailure(t) }

                // the cursor is spent: a retry against a cleared context can only 404, and
                // re-polling a scroll cursor skips rows — fail without retrying
                failedShardsPage("Scroll continuation failed", response.shards())(
                  new IllegalStateException(_)
                ).foreach { ex =>
                  clearScroll(scrollId)
                  throw ex
                }

                val newScrollId = response.scrollId()
                val rawHits = response.hits().hits().size()

                try {
                  val results =
                    extractAllResults(
                      Right(response),
                      fieldAliases,
                      aggregations,
                      config.retainDocumentId
                    )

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
  ): scaladsl.Source[ListMap[String, Any], NotUsed] = {
    pitSearchAfter(elasticQuery, fieldAliases, config, hasSorts)
  }

  /** PIT + search_after (recommended for ES 7.10+, required for ES 8+)
    *
    * Advantages:
    *   - More efficient than classic scroll (stateless)
    *   - Better for deep pagination
    *   - Can be parallelized
    *   - Lower memory footprint on ES cluster
    *
    * @note
    *   Only works for hits, not for aggregations (use scrollSourceClassic for aggregations)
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

    // Parsed ONCE per stream (it used to be once per page) and read-only from here on — shared
    // by every slice's page builder. Hoisted ABOVE openPit: nothing between a successful openPit
    // and the attachment of watchTermination may throw (#202, the single PIT owner rule).
    val queryJson = JsonParser.parseString(elasticQuery.query).getAsJsonObject
    val hasQueryClause = queryJson.has("query")
    val hasJsonSort = queryJson.has("sort")
    // Sorts already present: check ONCE whether a tie-breaker exists
    val needsTiebreaker = hasSorts && hasJsonSort && !queryJson
      .getAsJsonArray("sort")
      .asScala
      .exists { sortElem =>
        sortElem.isJsonObject && (
          sortElem.getAsJsonObject.has("_shard_doc") ||
          sortElem.getAsJsonObject.has("_id")
        )
      }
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
              Source.unfoldAsync[Option[Seq[Any]], Seq[ListMap[String, Any]]](None) {
                searchAfterOpt =>
                  retryWithBackoff(config.retryConfig) {
                    // By-name: re-evaluated on every retry, so the terminated check stops retries too.
                    if (terminated.get) Future.successful(None)
                    else {
                      // The request is built on a dispatcher thread — NOT on the stream's interpreter
                      // thread (withJson re-parses the query JSON per page, which would serialise with
                      // the graph's own processing) — and a synchronous failure stays inside the
                      // Future chain (retry / stream failure), never an escape out of unfoldAsync.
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

                        // Build search request with PIT
                        val requestBuilder = new SearchRequest.Builder()
                          .size(config.scrollSize)
                          .pit(
                            PointInTimeReference
                              .of(p =>
                                p.id(pitId).keepAlive(Time.of(t => t.time(config.keepAlive)))
                              )
                          )

                        // Query clause (not indices, they're in the PIT) — a FRESH reader per
                        // page: a StringReader is single-use
                        if (hasQueryClause) {
                          requestBuilder.withJson(new StringReader(elasticQuery.query))
                        }

                        // The paging path never reads hits.total — computing it costs ~30% of the
                        // ES-side CPU per page (#200). Set after withJson so the query cannot
                        // re-enable it.
                        requestBuilder.trackTotalHits(TrackHits.of(t => t.enabled(false)))

                        if (!hasSorts && !hasJsonSort) {
                          // _doc, NOT _shard_doc: from ES 8 / Lucene 9 a primary _shard_doc sort
                          // defeats the doc-id skip optimisation and every page re-scans the whole
                          // index (#197). Under a PIT (>= 7.12) ES appends _shard_doc as an
                          // automatic tiebreaker, so _doc is a total order and row-complete
                          // across shards.
                          requestBuilder.sort(
                            SortOptions.of { sortBuilder =>
                              sortBuilder.field(
                                FieldSort.of(fieldSortBuilder =>
                                  fieldSortBuilder.field("_doc").order(SortOrder.Asc)
                                )
                              )
                            }
                          )
                        } else if (needsTiebreaker) {
                          // Add _shard_doc as tie-breaker to the existing sorts
                          requestBuilder.sort(
                            SortOptions.of { sortBuilder =>
                              sortBuilder.field(
                                FieldSort.of(fieldSortBuilder =>
                                  fieldSortBuilder.field("_shard_doc").order(SortOrder.Asc)
                                )
                              )
                            }
                          )
                        }

                        // Add search_after if available
                        searchAfterOpt.foreach { searchAfter =>
                          requestBuilder.searchAfter(toFieldValues(searchAfter).asJava)
                        }

                        // #238 — after withJson AND trackTotalHits, so the statement JSON can
                        // never clobber it. No slice object when the count is 1: ES rejects
                        // `max <= 1`. SlicedScroll.id is a String (ES coerces numeric strings).
                        slice.foreach { case (id, max) =>
                          requestBuilder.slice(SlicedScroll.of(s => s.id(id.toString).max(max)))
                        }

                        requestBuilder.build()
                      }
                        .flatMap { request =>
                          // Asynchronous page fetch (#238): no dispatcher thread blocks on the
                          // wire. fromCompletableFuture unwraps CompletionException so a transient
                          // IOException still reaches retryWithBackoff. NOTE: the typed client
                          // decodes the page (SearchResponse[ObjectNode]) on the transport's
                          // completion thread — the RestClient IO reactor — before this future
                          // completes; only the row extraction below runs on system.dispatcher.
                          fromCompletableFuture(async().search(request, classOf[ObjectNode]))
                            .transform(response => response, searchPageFailure)
                        }
                        .map { response =>
                          // Row extraction on system.dispatcher.
                          // Check errors
                          failedShardsPage("PIT search_after failed", response.shards())(
                            new IOException(_)
                          ).foreach(ex => throw ex)

                          val rawHits = response.hits().hits()
                          if (rawHits.isEmpty) {
                            None // end of this slice — watchTermination owns the single PIT close (#202)
                          } else {
                            // end-of-slice is decided on the RAW hits above: a page whose hits
                            // extracted to zero rows must never read as end-of-stream
                            val hits =
                              extractHitsOnly(response, fieldAliases, config.retainDocumentId)
                            val sortValues = rawHits.asScala.last.sort().asScala
                            if (sortValues.isEmpty) {
                              // paging on without a cursor would refetch the same page forever
                              throw new IllegalStateException(
                                "search_after page returned hits without sort values — cannot continue paging"
                              )
                            }
                            val nextSearchAfter = Some(sortValues.map(toScalaSortValue).toSeq)

                            logger.debug(s"Retrieved ${hits.size} documents, continuing with PIT")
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

  /** `search_after` cursor values → typed `FieldValue`s for the next page request. */
  private def toFieldValues(searchAfter: Seq[Any]): Seq[FieldValue] =
    searchAfter.map {
      case null       => FieldValue.NULL
      case s: String  => FieldValue.of(s)
      case i: Int     => FieldValue.of(i.toLong)
      case l: Long    => FieldValue.of(l)
      case d: Double  => FieldValue.of(d)
      case b: Boolean => FieldValue.of(b)
      case other      => FieldValue.of(other.toString)
    }

  /** A hit's `sort` value → the Scala value fed back as `search_after`. */
  private def toScalaSortValue(fieldValue: FieldValue): Any =
    if (fieldValue.isString) fieldValue.stringValue()
    else if (fieldValue.isDouble) fieldValue.doubleValue()
    else if (fieldValue.isLong) fieldValue.longValue()
    else if (fieldValue.isBoolean) fieldValue.booleanValue()
    else if (fieldValue.isNull) null
    else fieldValue.toString

  /** Open a Point In Time
    */
  private def openPit(indices: Seq[String], keepAlive: String)(implicit
    ec: ExecutionContext
  ): Future[String] = {
    Future {
      logger.debug(s"Opening PIT for indices: ${indices.mkString(", ")} with keepAlive: $keepAlive")

      val openPitRequest = new OpenPointInTimeRequest.Builder()
        .index(indices.asJava)
        .keepAlive(Time.of(t => t.time(keepAlive)))
        .build()

      val response = apply().openPointInTime(openPitRequest)
      val pitId = response.id()

      if (pitId == null || pitId.isEmpty) {
        throw new IllegalStateException("PIT ID is null or empty in response")
      }

      logger.info(s"PIT opened successfully: ${pitId.take(20)}... (keepAlive: $keepAlive)")
      pitId
    }.recoverWith { case ex: Exception =>
      searchPageFailure(ex) match {
        // a 4xx Elasticsearch answers (408 / 429 excepted) fails fast, with its status and reason,
        // as every paging door does; any other failure is retried as before
        case rejected: JavaClientHelpers.SearchPageFailure => Future.failed(rejected)
        case _ =>
          logger.error(s"Failed to open PIT: ${ex.getMessage}", ex)
          Future.failed(
            new IOException(s"Failed to open PIT for indices: ${indices.mkString(", ")}", ex)
          )
      }
    }
  }

  /** Close a Point In Time
    */
  private def closePit(pitId: String): Unit = {
    Try {
      logger.debug(s"Closing PIT: ${pitId.take(20)}...")

      val closePitRequest = new ClosePointInTimeRequest.Builder()
        .id(pitId)
        .build()

      val response = apply().closePointInTime(closePitRequest)

      if (response.succeeded()) {
        logger.info(s"PIT closed successfully: ${pitId.take(20)}...")
      } else {
        logger.warn(s"PIT close reported failure: ${pitId.take(20)}...")
      }
    }.recover { case ex: Exception =>
      logger.warn(s"Failed to close PIT ${pitId.take(20)}...: ${ex.getMessage}")
    }
  }

  /** Extract ALL results: hits + aggregations This is crucial for queries with aggregations (GROUP
    * BY, COUNT, AVG, etc.)
    *
    * A parse failure FAILS the page (non-retriable `IllegalStateException`): returning an empty
    * page here used to read as "end of stream" and surfaced a silently truncated result as a
    * success (#241/#217, same defect class as #228 / #209 / #224).
    */
  private[client] def extractAllResults(
    response: Either[SearchResponse[ObjectNode], ScrollResponse[ObjectNode]],
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, SQLAggregation],
    retainDocumentId: Boolean
  )(implicit context: ConversionContext): Seq[ListMap[String, Any]] = {
    // Single parse (softclient4es-arrow#160): hits-only pages — the scroll hot path — reuse the
    // `_source` trees the transport already parsed; only aggregation-bearing responses (at most
    // one per query) serialize the whole envelope, and even then at token level, never a string.
    val aggs = response.fold(_.aggregations(), _.aggregations())
    val jsonNode: JsonNode =
      if (aggs != null && !aggs.isEmpty) response.fold(convertToTree(_), convertToTree(_))
      else hitsToResponseNode(response.fold(_.hits().hits(), _.hits().hits()))

    parseSingleSearchResponse(
      jsonNode,
      fieldAliases,
      aggregations.map(kv => kv._1 -> implicitly[ClientAggregation](kv._2)),
      retainDocumentId = retainDocumentId
    ) match {
      case Success(rows) =>
        logger.debug(s"Parsed ${rows.size} rows from response (hits + aggregations)")
        rows
      case Failure(ex) =>
        throw new IllegalStateException(s"Failed to parse scroll page: ${ex.getMessage}", ex)
    }
  }

  /** Extract ONLY hits (for search_after optimization) Ignores aggregations for better performance
    *
    * A parse failure FAILS the page (non-retriable `IllegalStateException`): returning an empty
    * page here used to read as "end of stream" and surfaced a silently truncated result as a
    * success (#238, same defect class as #228 / #209 / #224).
    */
  private def extractHitsOnly(
    response: SearchResponse[ObjectNode],
    fieldAliases: ListMap[String, String],
    retainDocumentId: Boolean
  )(implicit context: ConversionContext): Seq[ListMap[String, Any]] = {
    // Single parse (softclient4es-arrow#160): the `_source` trees were parsed once by the
    // transport; re-parent them into the envelope instead of serializing and re-parsing.
    parseSingleSearchResponse(
      hitsToResponseNode(response.hits().hits()),
      fieldAliases,
      ListMap.empty,
      retainDocumentId = retainDocumentId
    ) match {
      case Success(rows) =>
        logger.debug(s"Parsed ${rows.size} hits from response")
        rows
      case Failure(ex) =>
        throw new IllegalStateException(s"Failed to parse PIT page: ${ex.getMessage}", ex)
    }
  }

  /** Clear scroll context to free resources
    */
  private def clearScroll(scrollId: String): Unit = {
    Try {
      logger.debug(s"Clearing scroll: $scrollId")
      val clearRequest = new ClearScrollRequest.Builder()
        .scrollId(scrollId)
        .build()
      apply().clearScroll(clearRequest)
    }.recover { case ex: Exception =>
      logger.warn(s"Failed to clear scroll $scrollId: ${ex.getMessage}")
    }
  }
}

trait JavaClientPipelineApi extends PipelineApi with JavaClientHelpers {
  _: JavaClientVersionApi with JavaClientCompanion =>

  override private[client] def executeCreatePipeline(
    pipelineName: String,
    pipelineDefinition: String
  ): ElasticResult[Boolean] =
    executeJavaBooleanAction(
      operation = "createPipeline",
      index = None,
      retryable = false
    )(
      apply()
        .ingest()
        .putPipeline(
          new PutPipelineRequest.Builder()
            .id(pipelineName)
            .withJson(new StringReader(pipelineDefinition))
            .build()
        )
    )(resp => resp.acknowledged())

  override private[client] def executeDeletePipeline(
    pipelineName: String,
    ifExists: Boolean
  ): ElasticResult[Boolean] =
    executeJavaBooleanAction(
      operation = "deletePipeline",
      index = None,
      retryable = false
    )(
      apply()
        .ingest()
        .deletePipeline(
          new DeletePipelineRequest.Builder()
            .id(pipelineName)
            .build()
        )
    )(resp => resp.acknowledged())

  override private[client] def executeGetPipeline(
    pipelineName: String
  ): ElasticResult[Option[String]] = {
    executeJavaAction(
      operation = "getPipeline",
      index = None,
      retryable = true
    )(
      apply()
        .ingest()
        .getPipeline(
          new GetPipelineRequest.Builder()
            .id(pipelineName)
            .build()
        )
    ) { resp =>
      resp.result().asScala.get(pipelineName).map { pipeline =>
        convertToJson(pipeline)
      }
    }
  }

  override private[client] def executeListPipelines(): ElasticResult[Map[String, String]] =
    executeJavaAction(
      operation = "listPipelines",
      index = None,
      retryable = true
    )(
      apply()
        .ingest()
        .getPipeline(
          new GetPipelineRequest.Builder().build()
        )
    ) { resp =>
      resp
        .result()
        .asScala
        .map { case (id, pipeline) =>
          val json = convertToJson(pipeline)
          id -> json
        }
        .toMap
    }
}

trait JavaClientTemplateApi extends TemplateApi with JavaClientHelpers {
  _: JavaClientVersionApi with JavaClientCompanion =>

  // ==================== COMPOSABLE TEMPLATES (ES 7.8+) ====================

  override private[client] def executeCreateComposableTemplate(
    templateName: String,
    templateDefinition: String
  ): ElasticResult[Boolean] =
    executeJavaBooleanAction(
      operation = "createTemplate",
      retryable = false
    )(
      apply()
        .indices()
        .putIndexTemplate(
          PutIndexTemplateRequest.of { builder =>
            builder
              .name(templateName)
              .withJson(new StringReader(templateDefinition))
          }
        )
    )(resp => resp.acknowledged())

  override private[client] def executeDeleteComposableTemplate(
    templateName: String,
    ifExists: Boolean
  ): ElasticResult[Boolean] = {
    if (ifExists) {
      // Check existence first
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
    executeJavaBooleanAction(
      operation = "deleteTemplate",
      index = None,
      retryable = false
    )(
      apply()
        .indices()
        .deleteIndexTemplate(
          DeleteIndexTemplateRequest.of { builder =>
            builder.name(templateName)
          }
        )
    )(resp => resp.acknowledged())
  }

  override private[client] def executeGetComposableTemplate(
    templateName: String
  ): ElasticResult[Option[String]] =
    executeJavaAction(
      operation = "getTemplate",
      index = None,
      retryable = true
    )(
      apply()
        .indices()
        .getIndexTemplate(
          GetIndexTemplateRequest.of { builder =>
            builder.name(templateName)
          }
        )
    ) { resp =>
      resp.indexTemplates().asScala.headOption.map { template =>
        convertToJson(template)
      }
    }

  override private[client] def executeListComposableTemplates()
    : ElasticResult[Map[String, String]] =
    executeJavaAction(
      operation = "listTemplates",
      index = None,
      retryable = true
    )(
      apply()
        .indices()
        .getIndexTemplate(
          GetIndexTemplateRequest.of { builder =>
            builder.name("*")
          }
        )
    ) { resp =>
      resp
        .indexTemplates()
        .asScala
        .map { template =>
          template.name -> convertToJson(template)
        }
        .toMap
    }

  override private[client] def executeComposableTemplateExists(
    templateName: String
  ): ElasticResult[Boolean] =
    executeJavaBooleanAction(
      operation = "templateExists",
      index = None,
      retryable = true
    )(
      apply()
        .indices()
        .existsIndexTemplate(
          ExistsIndexTemplateRequest.of { builder =>
            builder.name(templateName)
          }
        )
    )(resp => resp.value())

  // ==================== LEGACY TEMPLATES ====================

  override private[client] def executeCreateLegacyTemplate(
    templateName: String,
    templateDefinition: String
  ): ElasticResult[Boolean] =
    executeJavaBooleanAction(
      operation = "createTemplate",
      index = None,
      retryable = false
    )(
      apply()
        .indices()
        .putTemplate(
          new PutTemplateRequest.Builder()
            .name(templateName)
            .withJson(new StringReader(templateDefinition))
            .build()
        )
    )(resp => resp.acknowledged())

  override private[client] def executeDeleteLegacyTemplate(
    templateName: String,
    ifExists: Boolean
  ): ElasticResult[Boolean] = {
    if (ifExists) {
      // Check existence first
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
    executeJavaBooleanAction(
      operation = "deleteTemplate",
      index = None,
      retryable = false
    )(
      apply()
        .indices()
        .deleteTemplate(
          new DeleteTemplateRequest.Builder()
            .name(templateName)
            .build()
        )
    )(resp => resp.acknowledged())
  }

  override private[client] def executeGetLegacyTemplate(
    templateName: String
  ): ElasticResult[Option[String]] = {
    executeJavaAction(
      operation = "getTemplate",
      index = None,
      retryable = true
    )(
      apply()
        .indices()
        .getTemplate(
          new GetTemplateRequest.Builder()
            .name(templateName)
            .build()
        )
    ) { resp =>
      resp.result().asScala.get(templateName).map { template =>
        convertToJson(template)
      }
    }
  }

  override private[client] def executeListLegacyTemplates(): ElasticResult[Map[String, String]] = {
    executeJavaAction(
      operation = "listTemplates",
      index = None,
      retryable = true
    )(
      apply()
        .indices()
        .getTemplate(
          new GetTemplateRequest.Builder()
            .name("*")
            .build()
        )
    ) { resp =>
      resp
        .result()
        .asScala
        .map { case (name, template) =>
          name -> convertToJson(template)
        }
        .toMap
    }
  }

  override private[client] def executeLegacyTemplateExists(
    templateName: String
  ): ElasticResult[Boolean] = {
    executeJavaBooleanAction(
      operation = "templateExists",
      index = None,
      retryable = true
    )(
      apply()
        .indices()
        .existsTemplate(
          new ExistsTemplateRequest.Builder()
            .name(templateName)
            .build()
        )
    )(resp => resp.value())
  }

}

// ==================== ENRICH POLICY API IMPLEMENTATION FOR JAVA CLIENT ====================

trait JavaClientEnrichPolicyApi extends EnrichPolicyApi with JavaClientHelpers {
  _: JavaClientVersionApi with JavaClientCompanion =>

  override private[client] def executeCreateEnrichPolicy(
    policy: EnrichPolicy
  ): ElasticResult[Boolean] = {
    implicit val timestamp: Long = System.currentTimeMillis()
    executeJavaBooleanAction(
      operation = "createEnrichPolicy",
      index = None,
      retryable = false
    ) {
      val json: String = policy.node
      logger.info(s"Creating enrich policy: ${policy.name} with definition:\n$json")
      val req =
        apply()
          .enrich()
          .putPolicy(
            new PutPolicyRequest.Builder()
              .name(policy.name)
              .withJson(new StringReader(json))
              .build()
          )
      req
    }(resp => resp.acknowledged())
  }

  override private[client] def executeDeleteEnrichPolicy(
    policyName: String
  ): ElasticResult[Boolean] =
    executeJavaBooleanAction(
      operation = "deleteEnrichPolicy",
      index = None,
      retryable = false
    )(
      apply()
        .enrich()
        .deletePolicy(
          new DeletePolicyRequest.Builder()
            .name(policyName)
            .build()
        )
    )(resp => resp.acknowledged())

  override private[client] def executeExecuteEnrichPolicy(
    policyName: String
  ): ElasticResult[EnrichPolicyTask] = {
    val startTime = _root_.java.time.ZonedDateTime.now()
    executeJavaAction(
      operation = "executeEnrichPolicy",
      index = None,
      retryable = false
    )(
      apply()
        .enrich()
        .executePolicy(
          new ExecutePolicyRequest.Builder()
            .name(policyName)
            .waitForCompletion(true)
            .build()
        )
    )(resp => {
      val endTime = _root_.java.time.ZonedDateTime.now()
      val status = EnrichPolicyTaskStatus(resp.status().phase().name())
      logger.info(
        s"Enrich Policy '$policyName' executed in ${endTime.toInstant.toEpochMilli - startTime.toInstant.toEpochMilli} ms with status: ${status.name}"
      )
      EnrichPolicyTask(
        policyName = policyName,
        taskId = resp.task(),
        status = status,
        startTime = Some(startTime),
        endTime = Some(endTime)
      )
    })
  }

  override private[client] def executeGetEnrichPolicy(
    policyName: String
  ): ElasticResult[Option[EnrichPolicy]] =
    executeJavaAction(
      operation = "getEnrichPolicy",
      index = None,
      retryable = true
    )(
      apply()
        .enrich()
        .getPolicy(
          new GetPolicyRequest.Builder()
            .name(policyName)
            .build()
        )
    ) { resp =>
      resp.policies().asScala.map(_.config()).find(_.value().name() == policyName).map { pair =>
        val policyType = EnrichPolicyType(pair.key().name())
        val policy = pair.value()
        EnrichPolicy(
          name = policy.name(),
          policyType = policyType,
          indices = policy.indices().asScala.toSeq,
          matchField = policy.matchField(),
          enrichFields = policy.enrichFields().asScala.toList,
          query = Option(policy.query()).map(convertToJson)
        )
      }
    }

  override private[client] def executeListEnrichPolicies(): ElasticResult[Seq[EnrichPolicy]] =
    executeJavaAction(
      operation = "listEnrichPolicies",
      index = None,
      retryable = true
    )(
      apply()
        .enrich()
        .getPolicy(
          new GetPolicyRequest.Builder()
            .build()
        )
    ) { resp =>
      resp
        .policies()
        .asScala
        .map(_.config())
        .map { pair =>
          val policyType = EnrichPolicyType(pair.key().name())
          val policy = pair.value()
          EnrichPolicy(
            name = policy.name(),
            policyType = policyType,
            indices = policy.indices().asScala.toSeq,
            matchField = policy.matchField(),
            enrichFields = policy.enrichFields().asScala.toList,
            query = Option(policy.query()).map(convertToJson)
          )
        }
        .toSeq
    }
}

// ==================== TRANSFORM API IMPLEMENTATION FOR JAVA CLIENT ====================

trait JavaClientTransformApi extends TransformApi with JavaClientHelpers {
  _: JavaClientVersionApi with JavaClientCompanion =>

  /** The source query of a transform, its clock bound to `timestamp`: the bridge's
    * `transformSourceNode` for this client's major (the search trait's `painlessTarget`). The ONE
    * function [[executeCreateTransform]] deploys and [[executeTransformSourceQuery]] answers with
    * (story TF-3, DS-3).
    */
  private[this] def sourceQueryOf(timestamp: Long): Criteria => JsonNode = {
    val target = PainlessTarget(JavaClientSearchBodySerializer.ElasticsearchMajor)
    criteria => transformSourceNode(criteria)(timestamp, target)
  }

  override private[client] def executeTransformSourceQuery(
    criteria: Criteria,
    timestamp: Long
  ): ElasticResult[JsonNode] =
    renderTransformSourceQuery(criteria)(sourceQueryOf(timestamp))

  override private[client] def executeCreateTransform(
    config: TransformConfig,
    start: Boolean
  ): ElasticResult[Boolean] =
    executeJavaBooleanAction(
      operation = "createTransform",
      index = None,
      retryable = false
    ) {
      val json: String = config.node(sourceQueryOf(System.currentTimeMillis()))
      logger.info(s"Creating transform: ${config.id} with definition:\n$json")
      apply()
        .transform()
        .putTransform(
          new PutTransformRequest.Builder()
            .transformId(config.id)
            .withJson(new StringReader(json))
            .build()
        )
    }(resp => resp.acknowledged())

  override private[client] def executeDeleteTransform(
    transformId: String,
    force: Boolean
  ): ElasticResult[Boolean] =
    executeJavaBooleanAction(
      operation = "deleteTransform",
      index = None,
      retryable = false
    )(
      apply()
        .transform()
        .deleteTransform(
          new DeleteTransformRequest.Builder()
            .transformId(transformId)
            .force(force)
            .build()
        )
    )(resp => resp.acknowledged())

  override private[client] def executeStartTransform(transformId: String): ElasticResult[Boolean] =
    executeJavaBooleanAction(
      operation = "startTransform",
      index = None,
      retryable = false
    )(
      apply()
        .transform()
        .startTransform(
          new StartTransformRequest.Builder()
            .transformId(transformId)
            .build()
        )
    )(resp => resp.acknowledged())

  override private[client] def executeStopTransform(
    transformId: String,
    force: Boolean,
    waitForCompletion: Boolean
  ): ElasticResult[Boolean] =
    executeJavaBooleanAction(
      operation = "stopTransform",
      index = None,
      retryable = false
    )(
      apply()
        .transform()
        .stopTransform(
          new StopTransformRequest.Builder()
            .transformId(transformId)
            .force(force)
            .waitForCompletion(waitForCompletion)
            .build()
        )
    )(resp => resp.acknowledged())

  override private[client] def executeGetTransformStats(
    transformId: String
  ): ElasticResult[Option[TransformStats]] =
    executeJavaAction(
      operation = "getTransformStats",
      index = None,
      retryable = true
    )(
      apply()
        .transform()
        .getTransformStats(
          new GetTransformStatsRequest.Builder()
            .transformId(transformId)
            .build()
        )
    ) { resp =>
      val statsOpt = resp.transforms().asScala.headOption.map { stats =>
        TransformStats(
          id = stats.id(),
          state = TransformState(stats.state()),
          documentsProcessed = stats.stats().documentsProcessed(),
          documentsIndexed = stats.stats().documentsIndexed(),
          indexFailures = stats.stats().indexFailures(),
          searchFailures = stats.stats().searchFailures(),
          lastCheckpoint = Option(stats.checkpointing())
            .flatMap(c => Option(c.last()))
            .map(_.checkpoint()),
          operationsBehind = Option(stats.checkpointing())
            .flatMap(info => Option(info.operationsBehind()).map(_.longValue()))
            .getOrElse(0L),
          processingTimeMs = stats.stats().processingTimeInMs()
        )
      }
      statsOpt
    }

  override private[client] def executeScheduleTransformNow(
    transformId: String
  ): ElasticResult[Boolean] =
    executeJavaBooleanAction(
      operation = "scheduleNow",
      index = None,
      retryable = false
    )(
      apply()
        .transform()
        .scheduleNowTransform(
          new ScheduleNowTransformRequest.Builder()
            .transformId(transformId)
            .build()
        )
    )(resp => resp.acknowledged())
}

// ==================== WATCHER API IMPLEMENTATION FOR JAVA CLIENT ====================

trait JavaClientWatcherApi extends WatcherApi with JavaClientHelpers {
  _: JavaClientVersionApi with JavaClientCompanion =>

  override private[client] def executeCreateWatcher(
    watcher: Watcher,
    active: Boolean
  ): result.ElasticResult[Boolean] =
    executeJavaAction[PutWatchResponse, Boolean](
      operation = "createWatcher",
      index = None,
      retryable = false
    )(
      action = {
        implicit val timestamp: Long = System.currentTimeMillis()
        val json = watcher.node
        logger.info(s"Creating Watcher ${watcher.id} :\n${sanitizeWatcherJson(json)}")
        apply()
          .watcher()
          .putWatch(
            PutWatchRequest.of(builder =>
              builder
                .id(watcher.id)
                .active(active)
                .withJson(new StringReader(json))
            )
          )
      }
    )(
      transformer = resp => resp.created()
    )

  override private[client] def executeDeleteWatcher(id: String): result.ElasticResult[Boolean] =
    executeJavaBooleanAction(
      operation = "deleteWatcher",
      index = None,
      retryable = false
    )(
      apply()
        .watcher()
        .deleteWatch(
          DeleteWatchRequest.of(builder => builder.id(id))
        )
    )(resp => resp.found())

  override private[client] def executeGetWatcherStatus(
    id: String
  ): result.ElasticResult[Option[WatcherStatus]] =
    executeJavaAction(
      operation = "getWatcherStatus",
      index = None,
      retryable = true
    )(
      apply()
        .watcher()
        .getWatch(
          GetWatchRequest.of(builder => builder.id(id))
        )
    ) { resp =>
      if (resp.found()) {
        val watch = resp.watch()
        val version = resp.version()
        val status = resp.status()
        extractWatcherStatus(
          id = id,
          watch = watch,
          version = Some(version),
          status = status
        )
      } else {
        None
      }
    }

  override private[client] def executeListWatchers(): ElasticResult[Seq[WatcherStatus]] =
    executeJavaAction(
      operation = "listWatchers",
      index = None,
      retryable = true
    )(
      apply()
        .watcher()
        .queryWatches()
    ) { resp =>
      resp.watches().asScala.toSeq.flatMap { qw =>
        val id = qw.id()
        val watch = qw.watch()
        val status = qw.status()
        extractWatcherStatus(
          id = id,
          watch = watch,
          version = None,
          status = status
        )
      }
    }

  private def extractWatcherStatus(
    id: String,
    watch: Watch,
    version: Option[Long] = None,
    status: WatchStatus
  ): Option[WatcherStatus] = {
    val trigger = watch.trigger()
    val interval: Option[TransformTimeInterval] =
      if (trigger.isSchedule) {
        val schedule = trigger.schedule()
        logger.debug(s"Watcher [$id] has schedule: $schedule")
        if (schedule.isCron) {
          val cron = schedule.cron()
          logger.debug(s"Watcher [$id] has cron schedule: $cron")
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
        } else if (schedule.isInterval) {
          val interval = schedule.interval()
          logger.debug(s"Watcher [$id] has interval schedule: $interval")
          TransformTimeInterval(interval.time()) match {
            case Some(ti) => Some(ti)
            case _ =>
              logger.warn(
                s"Watcher [$id] has invalid interval: $interval"
              )
              None
          }
        } else {
          logger.warn(s"Watcher [$id] has unknown schedule type")
          None
        }
      } else {
        logger.warn(s"Watcher [$id] does not have a schedule trigger")
        None
      }

    interval match {
      case None =>
        logger.warn(s"Watcher [$id] does not have a valid schedule interval")
      case Some(t) => // valid interval
        logger.info(s"Watcher [$id] has schedule interval: $t")
    }

    Option(status).map { status =>
      val state = Option(status.state())
      val active = state.exists(_.active())
      import _root_.java.time.ZonedDateTime
      val timestamp =
        state
          .map(_.timestamp().toZonedDateTime)
          .getOrElse(ZonedDateTime.now())
      WatcherStatus(
        id = id,
        version = version.getOrElse(status.version()),
        executionState = Option(status.executionState()).map(es => WatcherExecutionState(es)),
        activationState = WatcherActivationState(
          active = active,
          timestamp = timestamp
        ),
        lastChecked = Option(status.lastChecked())
          .map(_.toZonedDateTime),
        lastMetCondition = Option(status.lastMetCondition())
          .map(_.toZonedDateTime),
        interval = interval
      )
    }
  }

}

// ==================== LICENSE API IMPLEMENTATION FOR JAVA CLIENT ====================

trait JavaClientLicenseApi extends LicenseApi with JavaClientHelpers {
  _: JavaClientCompanion =>

  override private[client] def executeLicenseInfo: ElasticResult[Option[String]] =
    executeJavaAction(
      operation = "licenseInfo",
      index = None,
      retryable = true
    )(
      apply()
        .license()
        .get(new GetLicenseRequest.Builder().build())
    ) { resp =>
      val jsonString = convertToJson(resp)
      Some(jsonString)
    }

  override private[client] def executeEnableBasicLicense(): ElasticResult[Boolean] =
    executeJavaBooleanAction(
      operation = "enableBasicLicense",
      index = None,
      retryable = false
    )(
      apply()
        .license()
        .postStartBasic(
          PostStartBasicRequest.of(builder => builder.acknowledge(true))
        )
    )(
      // `basicWasStarted`, not `acknowledged`: a refusal for want of acknowledgement is an
      // HTTP 200 whose `acknowledged` is false but whose meaning is "nothing was started"
      // (SoftClient4ES#216). State refusals are 403 and already fail.
      resp => resp.basicWasStarted()
    )

  override private[client] def executeEnableTrialLicense(): ElasticResult[Boolean] =
    executeJavaBooleanAction(
      operation = "enableTrialLicense",
      index = None,
      retryable = false
    )(
      apply()
        .license()
        .postStartTrial(
          PostStartTrialRequest.of(builder => builder.acknowledge(true))
        )
    )(resp => resp.trialWasStarted())
}
