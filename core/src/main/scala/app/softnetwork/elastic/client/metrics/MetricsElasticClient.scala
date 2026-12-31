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

package app.softnetwork.elastic.client.metrics

import akka.NotUsed
import akka.actor.ActorSystem
import akka.stream.scaladsl.Source
import app.softnetwork.elastic.client.{
  ConversionContext,
  ElasticClientApi,
  ElasticClientDelegator,
  ElasticQueries,
  ElasticQuery,
  ElasticResponse,
  LegProjection,
  ResultSchema,
  SingleValueAggregateResult
}
import app.softnetwork.elastic.client.bulk._
import app.softnetwork.elastic.client.result._
import app.softnetwork.elastic.client.scroll._
import app.softnetwork.elastic.schema.{Index, IndexMappings}
import app.softnetwork.elastic.sql.policy.{EnrichPolicy, EnrichPolicyTask}
import app.softnetwork.elastic.sql.{query, schema}
import app.softnetwork.elastic.sql.query.{
  Delete,
  FileFormat,
  Insert,
  SQLAggregation,
  SearchStatement,
  SelectStatement,
  Update
}
import app.softnetwork.elastic.sql.schema.{CompositeKey, Schema, TableAlias}
import app.softnetwork.elastic.sql.transform.{
  TransformConfig,
  TransformCreationStatus,
  TransformStats
}
import app.softnetwork.elastic.sql.watcher.{Watcher, WatcherStatus}
import org.apache.hadoop.conf.Configuration
import org.json4s.Formats

import scala.collection.immutable.ListMap
import scala.concurrent.{ExecutionContext, Future}
import scala.language.implicitConversions
import scala.reflect.ClassTag
import scala.util.{Failure, Success}

/** Decorator that adds metrics to an existing Elasticsearch client.
  *
  * @param delegate
  *   - The Elasticsearch client to decorate
  * @param metricsCollector
  *   - The Metrics Collector
  */
class MetricsElasticClient(
  val delegate: ElasticClientApi,
  val metricsCollector: MetricsCollector
) extends ElasticClientDelegator
    with MetricsApi {

  override def metrics: MetricsApi = this

  // Helper for measuring operations
  private def measureAsync[T](operation: String, index: Option[String] = None)(
    block: => Future[T]
  )(implicit ec: ExecutionContext): Future[T] = {
    val startTime = System.currentTimeMillis()
    block.transform {
      case Success(result) =>
        val duration = System.currentTimeMillis() - startTime
        metricsCollector.recordOperation(operation, duration, success = true, index)
        Success(result)
      case Failure(ex) =>
        val duration = System.currentTimeMillis() - startTime
        metricsCollector.recordOperation(operation, duration, success = false, index)
        Failure(ex)
    }
  }

  private def measureResult[T](operation: String, index: Option[String] = None)(
    block: => ElasticResult[T]
  ): ElasticResult[T] = {
    val startTime = System.currentTimeMillis()
    val result = block
    val duration = System.currentTimeMillis() - startTime
    metricsCollector.recordOperation(operation, duration, success = result.isSuccess, index)
    result
  }

  // ==================== VersionApi ====================

  override def version: ElasticResult[String] =
    measureResult("version") {
      delegate.version
    }

  // ==================== ClusterApi ====================

  override def clusterName: ElasticResult[String] =
    measureResult("cluster_name") {
      delegate.clusterName
    }

  override def clusterUuid: ElasticResult[String] =
    measureResult("cluster_uuid") {
      delegate.clusterUuid
    }

  // ==================== IndicesApi ====================

  override def createIndex(
    index: String,
    settings: String,
    mappings: Option[String],
    aliases: Seq[TableAlias]
  ): ElasticResult[Boolean] = {
    measureResult("createIndex", Some(index)) {
      delegate.createIndex(index, settings, mappings, aliases)
    }
  }

  /** Get an index with the provided name.
    *
    * @param index
    *   - the name of the index to get
    * @return
    *   the index if it exists, None otherwise
    */
  override def getIndex(index: String): ElasticResult[Option[Index]] =
    measureResult("getIndex", Some(index)) {
      delegate.getIndex(index)
    }

  override def deleteIndex(index: String): ElasticResult[Boolean] = {
    measureResult("deleteIndex", Some(index)) {
      delegate.deleteIndex(index)
    }
  }

  override def closeIndex(index: String): ElasticResult[Boolean] = {
    measureResult("closeIndex", Some(index)) {
      delegate.closeIndex(index)
    }
  }

  override def openIndex(index: String): ElasticResult[Boolean] = {
    measureResult("openIndex", Some(index)) {
      delegate.openIndex(index)
    }
  }

  override def reindex(
    sourceIndex: String,
    targetIndex: String,
    refresh: Boolean,
    pipeline: Option[String]
  ): ElasticResult[(Boolean, Option[Long])] = {
    measureResult("reindex", Some(s"$sourceIndex->$targetIndex")) {
      delegate.reindex(sourceIndex, targetIndex, refresh, pipeline)
    }
  }

  override def indexExists(index: String, pattern: Boolean): ElasticResult[Boolean] = {
    measureResult("indexExists", Some(index)) {
      delegate.indexExists(index, pattern)
    }
  }

  /** Truncate an index by deleting all its documents.
    *
    * @param index
    *   - the name of the index to truncate
    * @return
    *   the number of documents deleted
    */
  override def truncateIndex(index: String): ElasticResult[Long] =
    measureResult("truncate", Some(index)) {
      delegate.truncateIndex(index)
    }

  /** Delete documents by query from an index.
    *
    * @param index
    *   - the name of the index to delete from
    * @param query
    *   - the query to delete documents by (can be JSON or SQL)
    * @param refresh
    *   - true to refresh the index after deletion, false otherwise
    * @return
    *   the number of documents deleted
    */
  override def deleteByQuery(index: String, query: String, refresh: Boolean): ElasticResult[Long] =
    measureResult("deleteByQuery", Some(index)) {
      delegate.deleteByQuery(index, query, refresh)
    }

  override def deleteByQuery(index: String, delete: Delete, refresh: Boolean): ElasticResult[Long] =
    measureResult("deleteByQuery", Some(index)) {
      delegate.deleteByQuery(index, delete, refresh)
    }

  override def isIndexClosed(index: String): ElasticResult[Boolean] =
    measureResult("isIndexClosed", Some(index)) {
      delegate.isIndexClosed(index)
    }

  /** Update documents by query from an index.
    *
    * @param index
    *   - the name of the index to update
    * @param query
    *   - the query to update documents by (can be JSON or SQL)
    * @param pipelineId
    *   - optional ingest pipeline id to use for the update
    * @param refresh
    *   - true to refresh the index after update, false otherwise
    * @return
    *   the number of documents updated
    */
  override def updateByQuery(
    index: String,
    query: String,
    pipelineId: Option[String],
    refresh: Boolean
  ): ElasticResult[Long] =
    measureResult("updateByQuery", Some(index)) {
      delegate.updateByQuery(index, query, pipelineId, refresh)
    }

  override def updateByQuery(
    index: String,
    update: Update,
    pipelineId: Option[String],
    refresh: Boolean
  ): ElasticResult[Long] =
    measureResult("updateByQuery", Some(index)) {
      delegate.updateByQuery(index, update, pipelineId, refresh)
    }

  /** Insert documents by query into an index.
    *
    * @param index
    *   - the name of the index to insert into
    * @param query
    *   - the query to insert documents from (can be SQL INSERT ... VALUES or INSERT ... AS SELECT)
    * @param refresh
    *   - true to refresh the index after insertion, false otherwise
    * @return
    *   the number of documents inserted
    */
  override def insertByQuery(index: String, query: String, refresh: Boolean)(implicit
    system: ActorSystem
  ): Future[ElasticResult[DmlResult]] = {
    measureAsync("insertByQuery", Some(index)) {
      delegate.insertByQuery(index, query, refresh)
    }(system.dispatcher)
  }

  override def insertByQuery(index: String, insert: Insert, refresh: Boolean)(implicit
    system: ActorSystem
  ): Future[ElasticResult[DmlResult]] = {
    measureAsync("insertByQuery", Some(index)) {
      delegate.insertByQuery(index, insert, refresh)
    }(system.dispatcher)
  }

  /** `COPY INTO` (SoftClient4ES#184).
    *
    * `ElasticClientDelegator` now forwards `copyInto` to the real client so its error handling
    * derives the HTTP status there. Before that forward existed, this wrapper ran the core
    * `IndicesApi.copyInto` body itself, and the operation was measured only INCIDENTALLY, through
    * the `getIndex` and `bulkWithResult` overrides its body happens to call on `this`. Forwarding
    * removes those incidental measurements, so `COPY INTO` would silently contribute nothing to
    * `getMetrics` / `getAggregatedMetrics` — and `MonitoredElasticClient`'s failure-rate and
    * latency alerts would stop seeing file-copy traffic entirely. Measuring it explicitly here both
    * restores the signal and improves it: one honest `copyInto` operation instead of a scattering
    * of sub-calls.
    */
  override def copyInto(
    source: String,
    target: String,
    doUpdate: Boolean,
    fileFormat: Option[FileFormat],
    hadoopConf: Option[Configuration]
  )(implicit
    system: ActorSystem
  ): Future[ElasticResult[DmlResult]] = {
    measureAsync("copyInto", Some(target)) {
      delegate.copyInto(source, target, doUpdate, fileFormat, hadoopConf)
    }(system.dispatcher)
  }

  /** Load the schema for the provided index.
    *
    * @param index
    *   - the name of the index to load the schema for
    * @return
    *   the schema if the index exists, an error otherwise
    */
  override def loadSchema(index: String): ElasticResult[Schema] =
    measureResult("loadSchema", Some(index.indices.mkString(","))) {
      delegate.loadSchema(index)
    }

  override private[client] def loadPatternSchema(pattern: String): ElasticResult[Schema] =
    measureResult("loadSchema", Some(pattern.indices.mkString(","))) {
      delegate.loadPatternSchema(pattern)
    }

  // SCHEMA-7 (D7): the delegate's query schema lookup, the mapping or `_field_caps`
  override private[client] def loadQuerySchema(source: String): ElasticResult[Schema] =
    measureResult("loadSchema", Some(source.indices.mkString(","))) {
      delegate.loadQuerySchema(source)
    }

  override def invalidateSchema(index: String): Unit = delegate.invalidateSchema(index)
  override def invalidateAllSchemas(): Unit = delegate.invalidateAllSchemas()

  // ==================== AliasApi ====================

  override def addAlias(index: String, alias: String): ElasticResult[Boolean] = {
    measureResult("addAlias", Some(index)) {
      delegate.addAlias(index, alias)
    }
  }

  override def removeAlias(index: String, alias: String): ElasticResult[Boolean] = {
    measureResult("removeAlias", Some(index)) {
      delegate.removeAlias(index, alias)
    }
  }

  /** Check if an alias exists.
    *
    * @param alias
    *   the name of the alias to check
    * @return
    *   ElasticSuccess(true) if it exists, ElasticSuccess(false) otherwise, ElasticFailure in case
    *   of error
    * @example
    * {{{
    * aliasExists("my-alias") match {
    *   case ElasticSuccess(true)  => println("Alias exists")
    *   case ElasticSuccess(false) => println("Alias does not exist")
    *   case ElasticFailure(error) => println(s"Error: ${error.message}")
    * }
    * }}}
    */
  override def aliasExists(alias: String): ElasticResult[Boolean] =
    measureResult("aliasExists") {
      delegate.aliasExists(alias)
    }

  /** Retrieve all aliases from an index.
    *
    * @param index
    *   the index name
    * @return
    *   ElasticResult with the list of aliases
    * @example
    * {{{
    * getAliases("my-index") match {
    *   case ElasticSuccess(aliases) => println(s"Aliases: ${aliases.map(_.alias).mkString(", ")}")
    *   case ElasticFailure(error)   => println(s"Error: ${error.message}")
    * }
    *
    * }}}
    */
  override def getAliases(index: String): ElasticResult[Seq[TableAlias]] =
    measureResult("getAliases", Some(index)) {
      delegate.getAliases(index)
    }

  /** Atomic swap of an alias between two indexes.
    *
    * This operation is atomic: the alias is removed from oldIndex and added to newIndex in a single
    * query, thus avoiding any period when the alias does not exist. This is the recommended
    * operation for zero-downtime deployments.
    *
    * @param oldIndex
    *   the current index pointed to by the alias
    * @param newIndex
    *   the new index that should point to the alias
    * @param alias
    *   the name of the alias to swap
    * @return
    *   ElasticSuccess(true) if swapped, ElasticFailure otherwise
    * @example
    * {{{
    * // Zero-downtime deployment
    * swapAlias(oldIndex = "products-v1", newIndex = "products-v2", alias = "products") match {
    *   case ElasticSuccess(_)     => println("✅ Alias swapped, new version deployed")
    *   case ElasticFailure(error) => println(s"❌ Error: ${error.message}")
    * }
    * }}}
    * @note
    *   This operation is atomic and therefore preferable to removeAlias + addAlias
    */
  override def swapAlias(
    oldIndex: String,
    newIndex: String,
    alias: String
  ): ElasticResult[Boolean] =
    measureResult("swapAlias", Some(s"$oldIndex->$newIndex")) {
      delegate.swapAlias(oldIndex, newIndex, alias)
    }

  /** Set the exact set of aliases for an index.
    *
    * This method ensures that the specified index has exactly the provided set of aliases. It adds
    * any missing aliases and removes any extra aliases that are not in the provided set.
    *
    * @param index
    *   the name of the index
    * @param aliases
    *   the desired set of aliases for the index
    * @return
    *   ElasticSuccess(true) if the operation was successful, ElasticFailure otherwise
    * @example
    * {{{
    * setAliases("my-index", Set("alias1", "alias2")) match {
    *   case ElasticSuccess(_)     => println("Aliases set successfully")
    *   case ElasticFailure(error) => println(s"Error: ${error.message}")
    * }
    * }}}
    */
  override def setAliases(index: String, aliases: Seq[TableAlias]): ElasticResult[Boolean] =
    measureResult("setAliases", Some(index)) {
      delegate.setAliases(index, aliases)
    }

  // ==================== SettingsApi ====================

  override def updateSettings(index: String, settings: String): ElasticResult[Boolean] = {
    measureResult("updateSettings", Some(index)) {
      delegate.updateSettings(index, settings)
    }
  }

  override def loadSettings(index: String): ElasticResult[String] = {
    measureResult("loadSettings", Some(index)) {
      delegate.loadSettings(index)
    }
  }

  /** Toggle the refresh interval of an index.
    *
    * @param index
    *   - the name of the index
    * @param enable
    *   - true to enable the refresh interval, false to disable it
    * @return
    *   true if the settings were updated successfully, false otherwise
    */
  override def toggleRefresh(index: String, enable: Boolean): ElasticResult[Boolean] =
    measureResult("toggleRefresh", Some(index)) {
      delegate.toggleRefresh(index, enable)
    }

  /** Set the number of replicas for an index.
    *
    * @param index
    *   - the name of the index
    * @param replicas
    *   - the number of replicas to set
    * @return
    *   true if the settings were updated successfully, false otherwise
    */
  override def setReplicas(index: String, replicas: Int): ElasticResult[Boolean] =
    measureResult("setReplicas", Some(index)) {
      delegate.setReplicas(index, replicas)
    }

  // ==================== MappingApi ====================

  override def setMapping(index: String, mapping: String): ElasticResult[Boolean] = {
    measureResult("setMapping", Some(index)) {
      delegate.setMapping(index, mapping)
    }
  }

  override def getMapping(index: String): ElasticResult[String] = {
    measureResult("getMapping", Some(index)) {
      delegate.getMapping(index)
    }
  }

  /** Get the mapping properties of an index.
    *
    * @param index
    *   - the name of the index to get the mapping properties for
    * @return
    *   the mapping properties of the index as a JSON string
    */
  override def getMappingProperties(index: String): ElasticResult[String] =
    measureResult("getMappingProperties", Some(index)) {
      delegate.getMappingProperties(index)
    }

  /** Check if the mapping of an index is different from the provided mapping.
    *
    * @param index
    *   - the name of the index to check
    * @param mapping
    *   - the mapping to compare with the current mapping of the index
    * @param settings
    *   - the settings a migration would create the index with
    * @return
    *   true if the mapping is different, false otherwise
    */
  override def shouldUpdateMapping(
    index: String,
    mapping: String,
    settings: String
  ): ElasticResult[Boolean] =
    measureResult("shouldUpdateMapping", Some(index)) {
      delegate.shouldUpdateMapping(index, mapping, settings)
    }

  /** Update the mapping of an index to a new mapping.
    *
    * This method handles three scenarios:
    *   1. Index doesn't exist: Create it with the new mapping 2. Index exists but mapping is
    *      outdated: Migrate to new mapping 3. Index exists and mapping is current: Do nothing
    *
    * @param index
    *   - the name of the index to migrate
    * @param mapping
    *   - the new mapping to set on the index
    * @param settings
    *   - the settings to apply to the index (default is defaultSettings)
    * @return
    *   true if the mapping was created or updated successfully, false otherwise
    */
  override def updateMapping(
    index: String,
    mapping: String,
    settings: String
  ): ElasticResult[Boolean] =
    measureResult("updateMapping", Some(index)) {
      delegate.updateMapping(index, mapping, settings)
    }

  override def allMappings(
    indices: Seq[String] = Seq.empty
  ): ElasticResult[Map[String, IndexMappings]] =
    measureResult("allMappings") {
      delegate.allMappings(indices)
    }

  // ==================== RefreshApi ====================

  override def refresh(index: String): ElasticResult[Boolean] = {
    measureResult("refresh", Some(index)) {
      delegate.refresh(index)
    }
  }

  // ==================== FlushApi ====================

  override def flush(index: String, force: Boolean, wait: Boolean): ElasticResult[Boolean] = {
    measureResult("flush", Some(index)) {
      delegate.flush(index, force, wait)
    }
  }

  // ==================== IndexApi ====================

  override def index(
    index: String,
    id: String,
    source: String,
    wait: Boolean
  ): ElasticResult[Boolean] = {
    measureResult("index", Some(index)) {
      delegate.index(index, id, source, wait)
    }
  }

  override def indexAsync(index: String, id: String, source: String, wait: Boolean)(implicit
    ec: ExecutionContext
  ): Future[ElasticResult[Boolean]] = {
    measureAsync("indexAsync", Some(index)) {
      delegate.indexAsync(index, id, source, wait)
    }
  }

  /** Index an entity in the given index.
    *
    * @param entity
    *   - the entity to index
    * @param id
    *   - the id of the entity to index
    * @param index
    *   - the name of the index to index the entity in (default is the entity type name)
    * @param maybeType
    *   - the type of the entity (default is the entity class name in lowercase)
    * @param wait
    *   - whether to wait for a refresh to happen after indexing
    * @return
    *   true if the entity was indexed successfully, false otherwise
    */
  override def indexAs[U <: AnyRef](
    entity: U,
    id: String,
    index: Option[String],
    maybeType: Option[String],
    wait: Boolean
  )(implicit u: ClassTag[U], formats: Formats): ElasticResult[Boolean] =
    measureResult("indexAs", index) {
      delegate.indexAs(entity, id, index, maybeType, wait)
    }

  /** Index an entity in the given index asynchronously.
    *
    * @param entity
    *   - the entity to index
    * @param id
    *   - the id of the entity to index
    * @param index
    *   - the name of the index to index the entity in (default is the entity type name)
    * @param maybeType
    *   - the type of the entity (default is the entity class name in lowercase)
    * @param wait
    *   - whether to wait for a refresh to happen after indexing
    * @return
    *   a Future that completes with true if the entity was indexed successfully, false otherwise
    */
  override def indexAsyncAs[U <: AnyRef](
    entity: U,
    id: String,
    index: Option[String],
    maybeType: Option[String],
    wait: Boolean
  )(implicit
    u: ClassTag[U],
    ec: ExecutionContext,
    formats: Formats
  ): Future[ElasticResult[Boolean]] =
    measureAsync("indexAsyncAs", index) {
      delegate.indexAsyncAs(entity, id, index, maybeType, wait)
    }

  // ==================== UpdateApi ====================

  override def update(
    index: String,
    id: String,
    source: String,
    upsert: Boolean,
    wait: Boolean
  ): ElasticResult[Boolean] = {
    measureResult("update", Some(index)) {
      delegate.update(index, id, source, upsert, wait)
    }
  }

  override def updateAsync(
    index: String,
    id: String,
    source: String,
    upsert: Boolean,
    wait: Boolean
  )(implicit
    ec: ExecutionContext
  ): Future[ElasticResult[Boolean]] = {
    measureAsync("updateAsync", Some(index)) {
      delegate.updateAsync(index, id, source, upsert, wait)
    }
  }

  /** Update an entity in the given index.
    *
    * @param entity
    *   - the entity to update
    * @param id
    *   - the id of the entity to update
    * @param index
    *   - the name of the index to update the entity in (default is the entity type name)
    * @param maybeType
    *   - the type of the entity (default is the entity class name in lowercase)
    * @param upsert
    *   - true to upsert the entity if it does not exist, false otherwise
    * @param wait
    *   - whether to wait for a refresh to happen after updating (default is false)
    * @return
    *   true if the entity was updated successfully, false otherwise
    */
  override def updateAs[U <: AnyRef](
    entity: U,
    id: String,
    index: Option[String],
    maybeType: Option[String],
    upsert: Boolean,
    wait: Boolean
  )(implicit u: ClassTag[U], formats: Formats): ElasticResult[Boolean] =
    measureResult("updateAs", index) {
      delegate.updateAs(entity, id, index, maybeType, upsert, wait)
    }

  /** Update an entity in the given index asynchronously.
    *
    * @param entity
    *   - the entity to update
    * @param id
    *   - the id of the entity to update
    * @param index
    *   - the name of the index to update the entity in (default is the entity type name)
    * @param maybeType
    *   - the type of the entity (default is the entity class name in lowercase)
    * @param upsert
    *   - true to upsert the entity if it does not exist, false otherwise
    * @param wait
    *   - whether to wait for a refresh to happen after updating (default is false)
    * @return
    *   a Future that completes with true if the entity was updated successfully, false otherwise
    */
  override def updateAsyncAs[U <: AnyRef](
    entity: U,
    id: String,
    index: Option[String],
    maybeType: Option[String],
    upsert: Boolean,
    wait: Boolean
  )(implicit
    u: ClassTag[U],
    ec: ExecutionContext,
    formats: Formats
  ): Future[ElasticResult[Boolean]] =
    measureAsync("updateAsyncAs", index) {
      delegate.updateAsyncAs(entity, id, index, maybeType, upsert, wait)
    }

  // ==================== DeleteApi ====================

  override def delete(id: String, index: String, wait: Boolean): ElasticResult[Boolean] = {
    measureResult("delete", Some(index)) {
      delegate.delete(id, index, wait)
    }
  }

  override def deleteAsync(id: String, index: String, wait: Boolean)(implicit
    ec: ExecutionContext
  ): Future[ElasticResult[Boolean]] = {
    measureAsync("deleteAsync", Some(index)) {
      delegate.deleteAsync(id, index, wait)
    }
  }

  // ==================== GetApi ====================

  /** Get a document by its id from the given index.
    *
    * @param id
    *   - the id of the document to get
    * @param index
    *   - the name of the index to get the document from
    * @return
    *   an Option containing the document as a JSON string if it was found, None otherwise
    */
  override def get(id: String, index: String): ElasticResult[Option[String]] =
    measureResult("get", Some(index)) {
      delegate.get(id, index)
    }

  override def getAs[U <: AnyRef](
    id: String,
    index: Option[String],
    maybeType: Option[String]
  )(implicit m: Manifest[U], formats: Formats): ElasticResult[Option[U]] = {
    measureResult("get", index) {
      delegate.getAs[U](id, index, maybeType)
    }
  }

  /** Get a document by its id from the given index asynchronously.
    *
    * @param id
    *   - the id of the document to get
    * @param index
    *   - the name of the index to get the document from
    * @return
    *   a Future that completes with an Option containing the document as a JSON string if it was
    *   found, None otherwise
    */
  override def getAsync(id: String, index: String)(implicit
    ec: ExecutionContext
  ): Future[ElasticResult[Option[String]]] =
    measureAsync("getAsync", Some(index)) {
      delegate.getAsync(id, index)
    }

  /** Get an entity by its id from the given index asynchronously.
    *
    * @param id
    *   - the id of the entity to get
    * @param index
    *   - the name of the index to get the entity from (default is the entity type name)
    * @param maybeType
    *   - the type of the entity (default is the entity class name in lowercase)
    * @return
    *   a Future that completes with an Option containing the entity if it was found, None otherwise
    */
  override def getAsyncAs[U <: AnyRef](
    id: String,
    index: Option[String],
    maybeType: Option[String]
  )(implicit
    m: Manifest[U],
    ec: ExecutionContext,
    formats: Formats
  ): Future[ElasticResult[Option[U]]] =
    measureAsync("getAsyncAs", index) {
      delegate.getAsyncAs[U](id, index, maybeType)
    }

  // ==================== CountApi ====================

  override def count(query: ElasticQuery): ElasticResult[Option[Double]] = {
    measureResult("count", Some(query.indices.mkString(","))) {
      delegate.count(query)
    }
  }

  /** Count the number of documents matching the given JSON query asynchronously.
    *
    * @param query
    *   - the query to count the documents for
    * @return
    *   the number of documents matching the query, or None if the count could not be determined
    */
  override def countAsync(
    query: ElasticQuery
  )(implicit ec: ExecutionContext): Future[ElasticResult[Option[Double]]] =
    measureAsync("countAsync", Some(query.indices.mkString(","))) {
      delegate.countAsync(query)
    }

  // ==================== AggregateApi =================

  /** Aggregate the results of the given SQL query.
    *
    * @param sqlQuery
    *   - the query to aggregate the results for
    * @return
    *   a sequence of aggregated results
    */
  override def aggregate(sqlQuery: SelectStatement)(implicit
    ec: ExecutionContext
  ): Future[ElasticResult[collection.Seq[SingleValueAggregateResult]]] =
    measureAsync("aggregate") {
      delegate.aggregate(sqlQuery)
    }

  // ==================== SearchApi ====================

  /** Search for documents / aggregations matching the SQL query.
    *
    * @param sql
    *   the SQL query to execute
    * @return
    *   the Elasticsearch response
    */
  override def search(
    statement: SearchStatement
  )(implicit context: ConversionContext): ElasticResult[ElasticResponse] =
    measureResult("search") {
      delegate.search(statement)
    }

  /** Asynchronous search for documents / aggregations matching the SQL query.
    *
    * @param sqlQuery
    *   the SQL query
    * @return
    *   a Future containing the Elasticsearch response
    */
  override def searchAsync(
    statement: SearchStatement
  )(implicit
    ec: ExecutionContext,
    context: ConversionContext
  ): Future[ElasticResult[ElasticResponse]] =
    measureAsync("searchAsync") {
      delegate.searchAsync(statement)
    }

  /** Searches and converts results into typed entities from an SQL query.
    *
    * @param sqlQuery
    *   the SQL query containing fieldAliases and aggregations
    * @tparam U
    *   the type of entities to return
    * @return
    *   the entities matching the query
    */
  override def searchAsUnchecked[U](
    sqlQuery: SelectStatement
  )(implicit m: Manifest[U], formats: Formats): ElasticResult[Seq[U]] =
    measureResult("searchAs") {
      delegate.searchAsUnchecked[U](sqlQuery)
    }

  /** Asynchronous search with conversion to typed entities.
    *
    * @note
    *   This method is a variant of searchAsyncAs without compile-time SQL validation.
    *
    * @param sqlQuery
    *   the SQL query
    * @tparam U
    *   the type of entities to return
    * @return
    *   a Future containing the entities
    */
  override def searchAsyncAsUnchecked[U](sqlQuery: SelectStatement)(implicit
    m: Manifest[U],
    ec: ExecutionContext,
    formats: Formats
  ): Future[ElasticResult[Seq[U]]] =
    measureAsync("searchAsyncAs") {
      delegate.searchAsyncAsUnchecked[U](sqlQuery)
    }

  override def singleSearch(
    elasticQuery: ElasticQuery,
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, SQLAggregation],
    fields: Seq[String] = Seq.empty,
    nestedHits: Map[String, Seq[(String, String)]] = Map.empty,
    rowInvariants: ListMap[String, Any] = ListMap.empty
  )(implicit context: ConversionContext): ElasticResult[ElasticResponse] = {
    measureResult("search", Some(elasticQuery.indices.mkString(","))) {
      delegate.singleSearch(
        elasticQuery,
        fieldAliases,
        aggregations,
        fields,
        nestedHits,
        rowInvariants
      )
    }
  }

  override def multiSearch(
    elasticQueries: ElasticQueries,
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, SQLAggregation],
    fields: Seq[String] = Seq.empty,
    nestedHits: Map[String, Seq[(String, String)]] = Map.empty,
    rowInvariants: Seq[ListMap[String, Any]] = Seq.empty,
    legProjections: Seq[LegProjection] = Seq.empty
  )(implicit context: ConversionContext): ElasticResult[ElasticResponse] = {
    measureResult("multisearch") {
      delegate.multiSearch(
        elasticQueries,
        fieldAliases,
        aggregations,
        fields,
        nestedHits,
        rowInvariants,
        legProjections
      )
    }
  }

  /** Asynchronous search for documents / aggregations matching the Elasticsearch query.
    *
    * @param elasticQuery
    *   the Elasticsearch query
    * @param fieldAliases
    *   the field aliases
    * @param aggregations
    *   the SQL aggregations
    * @return
    *   a Future containing the Elasticsearch response
    */
  override def singleSearchAsync(
    elasticQuery: ElasticQuery,
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, SQLAggregation],
    fields: Seq[String] = Seq.empty,
    nestedHits: Map[String, Seq[(String, String)]] = Map.empty,
    rowInvariants: ListMap[String, Any] = ListMap.empty
  )(implicit
    ec: ExecutionContext,
    context: ConversionContext
  ): Future[ElasticResult[ElasticResponse]] =
    measureAsync("searchAsync", Some(elasticQuery.indices.mkString(","))) {
      // Bare `.asInstanceOf` infers `Nothing` — same latent shape as the bulk-pipeline fixes in
      // [[ElasticClientDelegator]]. Project to this trait's `ElasticResponse` so the cast is a
      // no-op at runtime (both sides erase to Object) instead of `Future → Nothing$`.
      delegate
        .singleSearchAsync(
          elasticQuery,
          fieldAliases,
          aggregations,
          fields,
          nestedHits,
          rowInvariants
        )
        .asInstanceOf[Future[ElasticResult[ElasticResponse]]]
    }

  /** Asynchronous multi-search with Elasticsearch queries.
    *
    * @param elasticQueries
    *   the Elasticsearch queries
    * @param fieldAliases
    *   the field aliases
    * @param aggregations
    *   the SQL aggregations
    * @return
    *   a Future containing the combined Elasticsearch response
    */
  override def multiSearchAsync(
    elasticQueries: ElasticQueries,
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, SQLAggregation],
    fields: Seq[String] = Seq.empty,
    nestedHits: Map[String, Seq[(String, String)]] = Map.empty,
    rowInvariants: Seq[ListMap[String, Any]] = Seq.empty,
    legProjections: Seq[LegProjection] = Seq.empty
  )(implicit
    ec: ExecutionContext,
    context: ConversionContext
  ): Future[ElasticResult[ElasticResponse]] =
    measureAsync("multisearchAsync") {
      // Same latent-`Nothing`-cast fix as `singleSearchAsync` above.
      delegate
        .multiSearchAsync(
          elasticQueries,
          fieldAliases,
          aggregations,
          fields,
          nestedHits,
          rowInvariants,
          legProjections
        )
        .asInstanceOf[Future[ElasticResult[ElasticResponse]]]
    }

  /** Searches and converts results into typed entities.
    *
    * @param elasticQuery
    *   the Elasticsearch query
    * @param fieldAliases
    *   the field aliases
    * @param aggregations
    *   the SQL aggregations
    * @tparam U
    *   the type of entities to return
    * @return
    *   the entities matching the query
    */
  override def singleSearchAs[U](
    elasticQuery: ElasticQuery,
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, SQLAggregation]
  )(implicit m: Manifest[U], formats: Formats): ElasticResult[Seq[U]] =
    measureResult("searchAs", Some(elasticQuery.indices.mkString(","))) {
      delegate.singleSearchAs(elasticQuery, fieldAliases, aggregations)
    }

  /** Multi-search with conversion to typed entities.
    *
    * @param elasticQueries
    *   the Elasticsearch queries
    * @param fieldAliases
    *   the field aliases
    * @param aggregations
    *   the SQL aggregations
    * @tparam U
    *   the type of entities to return
    * @return
    *   the entities matching the queries
    */
  override def multisearchAs[U](
    elasticQueries: ElasticQueries,
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, SQLAggregation]
  )(implicit m: Manifest[U], formats: Formats): ElasticResult[Seq[U]] =
    measureResult("multisearchAs") {
      delegate.multisearchAs(elasticQueries, fieldAliases, aggregations)
    }

  /** Asynchronous search with conversion to typed entities.
    *
    * @param elasticQuery
    *   the Elasticsearch query
    * @param fieldAliases
    *   the field aliases
    * @param aggregations
    *   the SQL aggregations
    * @tparam U
    *   the type of entities to return
    * @return
    *   a Future containing the entities
    */
  override def singleSearchAsyncAs[U](
    elasticQuery: ElasticQuery,
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, SQLAggregation]
  )(implicit
    m: Manifest[U],
    ec: ExecutionContext,
    formats: Formats
  ): Future[ElasticResult[Seq[U]]] =
    measureAsync("searchAsyncAs", Some(elasticQuery.indices.mkString(","))) {
      delegate.singleSearchAsyncAs(elasticQuery, fieldAliases, aggregations)
    }

  /** Asynchronous multi-search with conversion to typed entities.
    *
    * @param elasticQueries
    *   the Elasticsearch queries
    * @param fieldAliases
    *   the field aliases
    * @param aggregations
    *   the SQL aggregations
    * @tparam U
    *   the type of entities to return
    * @return
    *   a Future containing the entities
    */
  override def multiSearchAsyncAs[U](
    elasticQueries: ElasticQueries,
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, SQLAggregation]
  )(implicit
    m: Manifest[U],
    ec: ExecutionContext,
    formats: Formats
  ): Future[ElasticResult[Seq[U]]] =
    measureAsync("multisearchAsyncAs") {
      delegate.multiSearchAsyncAs(elasticQueries, fieldAliases, aggregations)
    }

  override def searchWithInnerHits[U: Manifest: ClassTag, I: Manifest: ClassTag](
    sql: SelectStatement,
    innerField: String
  )(implicit
    formats: Formats
  ): ElasticResult[Seq[(U, Seq[I])]] =
    measureResult("searchWithInnerHits") {
      delegate.searchWithInnerHits[U, I](sql, innerField)
    }

  override def singleSearchWithInnerHits[U: Manifest: ClassTag, I: Manifest: ClassTag](
    elasticQuery: ElasticQuery,
    innerField: String
  )(implicit
    formats: Formats
  ): ElasticResult[Seq[(U, Seq[I])]] =
    measureResult("searchWithInnerHits", Some(elasticQuery.indices.mkString(","))) {
      delegate.singleSearchWithInnerHits[U, I](elasticQuery, innerField)
    }

  override def multisearchWithInnerHits[U: Manifest: ClassTag, I: Manifest: ClassTag](
    elasticQueries: ElasticQueries,
    innerField: String
  )(implicit
    formats: Formats
  ): ElasticResult[Seq[(U, Seq[I])]] =
    measureResult("multisearchWithInnerHits") {
      delegate.multisearchWithInnerHits[U, I](elasticQueries, innerField)
    }

  // ==================== ScrollApi ====================

  /** Create a scrolling source with automatic strategy selection
    */
  override def scroll(statement: SearchStatement, config: ScrollConfig)(implicit
    system: ActorSystem,
    context: ConversionContext
  ): Source[(ListMap[String, Any], ScrollMetrics), NotUsed] =
    scrollWithSchema(statement, config)._2

  /** SCHEMA-2 (D13) -- recorded as `scroll`: [[scroll]] is its source, so no metric is lost or
    * counted twice.
    */
  override private[client] def scrollWithSchema(statement: SearchStatement, config: ScrollConfig)(
    implicit
    system: ActorSystem,
    context: ConversionContext
  ): (Option[ResultSchema], Source[(ListMap[String, Any], ScrollMetrics), NotUsed]) = {
    // Note: For streams, we measure at the beginning but not every element
    val startTime = System.currentTimeMillis()
    val (schema, source) = delegate.scrollWithSchema(statement, config)

    schema -> source.watchTermination() { (_, done) =>
      done.onComplete { result =>
        val duration = System.currentTimeMillis() - startTime
        val success = result.isSuccess
        metricsCollector.recordOperation(
          "scroll",
          duration,
          success
        )
      }(system.dispatcher)
      NotUsed
    }

  }

  /** Scroll and convert results into typed entities from an SQL query.
    *
    * @note
    *   This method is a variant of scrollAs without compile-time SQL validation.
    * @param sql
    *   - SQL query
    * @param config
    *   - Scroll configuration
    * @param system
    *   - Actor system
    * @param m
    *   - Manifest for type T
    * @param formats
    *   - JSON formats
    * @tparam T
    *   - Target type
    * @return
    *   - Source of tuples (T, ScrollMetrics)
    */
  override def scrollAsUnchecked[T](sql: SelectStatement, config: ScrollConfig)(implicit
    system: ActorSystem,
    m: Manifest[T],
    formats: Formats
  ): Source[(T, ScrollMetrics), NotUsed] = {
    // Note: For streams, we measure at the beginning but not every element
    val startTime = System.currentTimeMillis()
    val source = delegate.scrollAsUnchecked[T](sql, config)

    source.watchTermination() { (_, done) =>
      done.onComplete { result =>
        val duration = System.currentTimeMillis() - startTime
        val success = result.isSuccess
        metricsCollector.recordOperation(
          "scrollAs",
          duration,
          success
        )
      }(system.dispatcher)
      NotUsed
    }
  }

  // ==================== BulkApi ====================

  override def bulkWithResult[D](
    items: Source[D, NotUsed],
    toDocument: D => String,
    indexKey: Option[String] = None,
    idKey: Option[Set[String]] = None,
    suffixDateKey: Option[String] = None,
    suffixDatePattern: Option[String] = None,
    update: Option[Boolean] = None,
    delete: Option[Boolean] = None,
    parentIdKey: Option[String] = None,
    callbacks: BulkCallbacks = BulkCallbacks.default
  )(implicit bulkOptions: BulkOptions, system: ActorSystem): Future[BulkResult] = {
    implicit val ec: ExecutionContext = system.dispatcher
    measureAsync("bulkWithResult", Some(bulkOptions.defaultIndex)) {
      delegate.bulkWithResult(
        items,
        toDocument,
        indexKey,
        idKey,
        suffixDateKey,
        suffixDatePattern,
        update,
        delete,
        parentIdKey,
        callbacks
      )
    }
  }

  /** TF-2c (Amendment 2) -- measured as [[bulkWithResult]], which a core body running on this
    * wrapper (`bulkFromFile`, `insertCheckedByQuery`) called before it took a table's key.
    */
  override private[client] def bulkWithResultOf[D](
    items: Source[D, NotUsed],
    toDocument: D => String,
    indexKey: Option[String],
    idKey: Option[Set[String]],
    suffixDateKey: Option[String],
    suffixDatePattern: Option[String],
    update: Option[Boolean],
    delete: Option[Boolean],
    parentIdKey: Option[String],
    callbacks: BulkCallbacks,
    keyForm: CompositeKey.Form
  )(implicit bulkOptions: BulkOptions, system: ActorSystem): Future[BulkResult] = {
    implicit val ec: ExecutionContext = system.dispatcher
    measureAsync("bulkWithResult", Some(bulkOptions.defaultIndex)) {
      delegate.bulkWithResultOf(
        items,
        toDocument,
        indexKey,
        idKey,
        suffixDateKey,
        suffixDatePattern,
        update,
        delete,
        parentIdKey,
        callbacks,
        keyForm
      )
    }
  }

  override def bulkSource[D](
    items: Source[D, NotUsed],
    toDocument: D => String,
    indexKey: Option[String] = None,
    idKey: Option[Set[String]] = None,
    suffixDateKey: Option[String] = None,
    suffixDatePattern: Option[String] = None,
    update: Option[Boolean] = None,
    delete: Option[Boolean] = None,
    parentIdKey: Option[String] = None
  )(implicit
    bulkOptions: BulkOptions,
    system: ActorSystem
  ): Source[Either[FailedDocument, SuccessfulDocument], NotUsed] = {
    val startTime = System.currentTimeMillis()
    val source = delegate.bulkSource(
      items,
      toDocument,
      indexKey,
      idKey,
      suffixDateKey,
      suffixDatePattern,
      update,
      delete,
      parentIdKey
    )
    source.watchTermination() { (_, done) =>
      done.onComplete { result =>
        val duration = System.currentTimeMillis() - startTime
        val success = result.isSuccess
        metricsCollector.recordOperation(
          "bulkSource",
          duration,
          success,
          Some(bulkOptions.defaultIndex)
        )
      }(system.dispatcher)
      NotUsed
    }
  }

  override def bulk[D](
    items: Source[D, NotUsed],
    toDocument: D => String,
    indexKey: Option[String] = None,
    idKey: Option[Set[String]] = None,
    suffixDateKey: Option[String] = None,
    suffixDatePattern: Option[String] = None,
    update: Option[Boolean] = None,
    delete: Option[Boolean] = None,
    parentIdKey: Option[String] = None
  )(implicit bulkOptions: BulkOptions, system: ActorSystem): ElasticResult[BulkResult] = {
    measureResult("bulk", Some(bulkOptions.defaultIndex)) {
      delegate.bulk(
        items,
        toDocument,
        indexKey,
        idKey,
        suffixDateKey,
        suffixDatePattern,
        update,
        delete,
        parentIdKey
      )
    }
  }

  // ==================== MetricsApi (délégation) ====================

  override def recordOperation(
    operation: String,
    duration: Long,
    success: Boolean,
    index: Option[String]
  ): Unit = {
    metricsCollector.recordOperation(operation, duration, success, index)
  }

  override def getMetrics: OperationMetrics = metricsCollector.getMetrics

  override def getMetricsByOperation(operation: String): Option[OperationMetrics] = {
    metricsCollector.getMetricsByOperation(operation)
  }

  override def getMetricsByIndex(index: String): Option[OperationMetrics] = {
    metricsCollector.getMetricsByIndex(index)
  }

  override def getAggregatedMetrics: AggregatedMetrics = {
    metricsCollector.getAggregatedMetrics
  }

  override def resetMetrics(): Unit = {
    metricsCollector.resetMetrics()
  }

  // ==================== PipelineApi (delegate) ====================

  /** Execute a pipeline DDL statement
    *
    * @param sql
    *   the pipeline DDL statement
    * @return
    *   ElasticResult[Boolean] indicating success or failure
    */
  override def pipeline(sql: String): ElasticResult[Boolean] =
    measureResult("pipeline") {
      delegate.pipeline(sql)
    }

  override private[client] def pipeline(
    statement: query.PipelineStatement
  ): ElasticResult[Boolean] =
    measureResult("pipeline") {
      delegate.pipeline(statement)
    }

  override def createPipeline(
    pipelineName: String,
    pipelineDefinition: String
  ): ElasticResult[Boolean] =
    measureResult("createPipeline") {
      delegate.createPipeline(pipelineName, pipelineDefinition)
    }

  /** Update an existing ingest pipeline
    *
    * @param pipelineName
    *   the name of the pipeline
    * @param pipelineDefinition
    *   the new pipeline definition in JSON format
    * @return
    *   ElasticResult[Boolean] indicating success or failure
    */
  override def updatePipeline(
    pipelineName: String,
    pipelineDefinition: String
  ): ElasticResult[Boolean] =
    measureResult("updatePipeline") {
      delegate.updatePipeline(pipelineName, pipelineDefinition)
    }

  override def deletePipeline(pipelineName: String, ifExists: Boolean): ElasticResult[Boolean] =
    measureResult("deletePipeline") {
      delegate.deletePipeline(pipelineName, ifExists = ifExists)
    }

  override def getPipeline(pipelineName: String): ElasticResult[Option[String]] =
    measureResult("getPipeline") {
      delegate.getPipeline(pipelineName)
    }

  override def loadPipeline(pipelineName: String): ElasticResult[schema.IngestPipeline] =
    measureResult("loadPipeline") {
      delegate.loadPipeline(pipelineName)
    }

  override def pipelines(): ElasticResult[Seq[schema.IngestPipeline]] =
    measureResult("pipelines") {
      delegate.pipelines()
    }

  // ==================== TemplateApi (delegate) ====================

  /** Create or update an index template.
    *
    * Accepts both legacy and composable template formats. Automatically converts to the appropriate
    * format based on ES version.
    *
    * @param templateName
    *   the name of the template
    * @param templateDefinition
    *   the JSON definition (legacy or composable format)
    * @return
    *   ElasticResult with true if successful
    */
  override def createTemplate(
    templateName: String,
    templateDefinition: String
  ): ElasticResult[Boolean] =
    measureResult("createTemplate") {
      delegate.createTemplate(templateName, templateDefinition)
    }

  /** Delete an index template. Automatically uses composable (ES 7.8+) or legacy templates based on
    * ES version.
    *
    * @param templateName
    *   the name of the template to delete
    * @param ifExists
    *   if true, do not fail if template doesn't exist
    * @return
    *   ElasticResult with true if successful
    */
  override def deleteTemplate(templateName: String, ifExists: Boolean): ElasticResult[Boolean] =
    measureResult("deleteTemplate") {
      delegate.deleteTemplate(templateName, ifExists)
    }

  /** Get an index template definition.
    *
    * Returns the template in the format used by the current ES version:
    *   - Composable format for ES 7.8+
    *   - Legacy format for ES < 7.8
    *
    * @param templateName
    *   the name of the template
    * @return
    *   ElasticResult with Some(json) if found, None if not found
    */
  override def getTemplate(templateName: String): ElasticResult[Option[String]] =
    measureResult("getTemplate") {
      delegate.getTemplate(templateName)
    }

  /** List all index templates.
    *
    * Returns templates in the format used by the current ES version:
    *   - Composable format for ES 7.8+
    *   - Legacy format for ES < 7.8
    *
    * @return
    *   ElasticResult with Map of template name -> JSON definition
    */
  override def listTemplates(): ElasticResult[Map[String, String]] =
    measureResult("listTemplates") {
      delegate.listTemplates()
    }

  /** Check if an index template exists. Automatically uses composable (ES 7.8+) or legacy templates
    * based on ES version.
    *
    * @param templateName
    *   the name of the template
    * @return
    *   ElasticResult with true if exists, false otherwise
    */
  override def templateExists(templateName: String): ElasticResult[Boolean] =
    measureResult("templateExists") {
      delegate.templateExists(templateName)
    }

  // ==================== Gateway (delegate) ====================

  override def run(
    sql: String
  )(implicit system: ActorSystem): Future[ElasticResult[QueryResult]] = {
    implicit val ec: ExecutionContext = system.dispatcher
    measureAsync("run") {
      delegate.run(sql)
    }
  }

  override def run(
    statement: query.Statement
  )(implicit system: ActorSystem): Future[ElasticResult[QueryResult]] = {
    implicit val ec: ExecutionContext = system.dispatcher
    measureAsync("run") {
      delegate.run(statement)
    }
  }

  // ==================== Transform (delegate) ====================

  override def createTransform(
    config: TransformConfig,
    start: Boolean
  ): ElasticResult[TransformCreationStatus] =
    measureResult("createTransform") {
      delegate.createTransform(config, start)
    }

  override def deleteTransform(transformId: String, force: Boolean): ElasticResult[Boolean] =
    measureResult("deleteTransform") {
      delegate.deleteTransform(transformId, force)
    }

  override def startTransform(transformId: String): ElasticResult[Boolean] = {
    measureResult("startTransform") {
      delegate.startTransform(transformId)
    }
  }

  override def stopTransform(
    transformId: String,
    force: Boolean,
    waitForCompletion: Boolean
  ): ElasticResult[Boolean] =
    measureResult("stopTransform") {
      delegate.stopTransform(transformId, force, waitForCompletion)
    }

  override def getTransformStats(
    transformId: String
  ): ElasticResult[Option[TransformStats]] =
    measureResult("getTransformStats") {
      delegate.getTransformStats(transformId)
    }

  override def scheduleTransformNow(transformId: String): ElasticResult[Boolean] =
    measureResult("scheduleNow") {
      delegate.scheduleTransformNow(transformId)
    }

  // ==================== Enrich policy (delegate) ====================

  override def createEnrichPolicy(policy: EnrichPolicy): ElasticResult[Boolean] =
    measureResult("createEnrichPolicy") {
      delegate.createEnrichPolicy(policy)
    }

  override def deleteEnrichPolicy(policyName: String): ElasticResult[Boolean] =
    measureResult("deleteEnrichPolicy") {
      delegate.deleteEnrichPolicy(policyName)
    }

  override def executeEnrichPolicy(policyName: String): ElasticResult[EnrichPolicyTask] =
    measureResult("executeEnrichPolicy") {
      delegate.executeEnrichPolicy(policyName)
    }

  override private[client] def executeGetEnrichPolicy(
    policyName: String
  ): ElasticResult[Option[EnrichPolicy]] =
    measureResult("executeGetEnrichPolicy") {
      delegate.executeGetEnrichPolicy(policyName)
    }

  override private[client] def executeListEnrichPolicies(): ElasticResult[Seq[EnrichPolicy]] =
    measureResult("executeListEnrichPolicies") {
      delegate.executeListEnrichPolicies()
    }

  // ==================== Watcher (delegate) ====================

  /** Create a watcher.
    *
    * @param watcher
    *   - the watcher to create
    * @param active
    *   - whether the watcher should be active (default is true)
    * @return
    *   true if the watcher was created successfully, false otherwise
    */
  override def createWatcher(
    watcher: Watcher,
    active: Boolean = true
  ): ElasticResult[Boolean] =
    measureResult("createWatcher") {
      delegate.createWatcher(watcher, active)
    }

  /** Delete a watcher by its id
    *
    * @param id
    *   the id of the watcher to delete
    * @return
    *   true if the watcher was deleted, false otherwise
    */
  override def deleteWatcher(id: String): ElasticResult[Boolean] =
    measureResult("deleteWatcher") {
      delegate.deleteWatcher(id)
    }

  /** Get a watcher status by its id.
    *
    * @param id
    *   - the id of the watcher to get
    * @return
    *   an Option containing the watcher status if it was found, None otherwise
    */
  override def getWatcherStatus(id: String): ElasticResult[Option[WatcherStatus]] =
    measureResult("getWatcher") {
      delegate.getWatcherStatus(id)
    }

  /** Get all watchers
    *
    * @return
    *   a sequence of watchers
    */
  override def listWatchers(): ElasticResult[Seq[WatcherStatus]] =
    measureResult("listWatchers") {
      delegate.listWatchers()
    }

  // ==================== License (delegate) ====================

  /** Get license information.
    *
    * @return
    *   an Option containing the license information if available, None otherwise
    */
  override def licenseInfo: ElasticResult[Option[String]] = {
    measureResult("licenseInfo") {
      delegate.licenseInfo
    }
  }

  /** Enable basic license.
    *
    * @return
    *   true if the basic license was enabled successfully, false otherwise
    */
  override def enableBasicLicense(): ElasticResult[Boolean] =
    measureResult("enableBasicLicense") {
      delegate.enableBasicLicense()
    }

  /** Enable trial license.
    *
    * @return
    *   true if the trial license was enabled successfully, false otherwise
    */
  override def enableTrialLicense(): ElasticResult[Boolean] =
    measureResult("enableTrialLicense") {
      delegate.enableTrialLicense()
    }

}
