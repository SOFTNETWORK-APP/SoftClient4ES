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
import akka.stream.{FlowShape, Materializer}
import akka.stream.scaladsl.{Balance, Flow, GraphDSL, Merge, Sink, Source}
import app.softnetwork.elastic.client.bulk._
import app.softnetwork.elastic.client.file._
import app.softnetwork.elastic.client.result.{
  ElasticError,
  ElasticFailure,
  ElasticResult,
  ElasticSuccess
}
import app.softnetwork.elastic.sql.query.{FileFormat, Unknown}
import app.softnetwork.elastic.sql.schema.{CompositeKey, NullKeyColumn, Schema}
import com.fasterxml.jackson.databind.JsonNode
import org.apache.hadoop.conf.Configuration

import java.time.LocalDate
import java.time.format.DateTimeFormatter
import java.util.UUID
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.FiniteDuration

import scala.language.implicitConversions
import scala.util.control.NonFatal

/** Bulk API for Elasticsearch clients.
  */
trait BulkApi extends BulkTypes with ElasticClientHelpers {
  self: RefreshApi with SettingsApi with IndexApi =>

  type A = BulkActionType
  type R = BulkResultType

  // ========================================================================
  // PUBLIC METHODS
  // ========================================================================

  /** Bulk from a Parquet or JSON file with automatic detection
    *
    * @param filePath
    *   path to the file (.parquet, .json, .jsonl)
    * @param indexKey
    *   JSON key to extract the index
    * @param idKey
    *   JSON key to extract the ID
    * @param suffixDateKey
    *   JSON key to append a date to the index
    * @param suffixDatePattern
    *   date formatting pattern
    * @param update
    *   true for upsert, false for index
    * @param delete
    *   true for delete
    * @param parentIdKey
    *   JSON key for the parent
    * @param callbacks
    *   callbacks for events
    * @param bufferSize
    *   read buffer size
    * @param validateJson
    *   validate each JSON line
    * @param skipInvalid
    *   ignore invalid JSON lines
    * @param format
    *   file format (auto-detection if Unknown)
    * @param hadoopConf
    *   custom Hadoop configuration
    * @param bulkOptions
    *   configuration options
    * @return
    *   Future with the detailed result
    */
  def bulkFromFile(
    filePath: String,
    indexKey: Option[String] = None,
    idKey: Option[Set[String]] = None,
    suffixDateKey: Option[String] = None,
    suffixDatePattern: Option[String] = None,
    update: Option[Boolean] = None,
    delete: Option[Boolean] = None,
    parentIdKey: Option[String] = None,
    callbacks: BulkCallbacks = BulkCallbacks.default,
    bufferSize: Int = 500,
    validateJson: Boolean = true,
    skipInvalid: Boolean = true,
    format: FileFormat = Unknown,
    hadoopConf: Option[Configuration] = None
  )(implicit bulkOptions: BulkOptions, system: ActorSystem): Future[BulkResult] =
    bulkFromFileOf(
      filePath = filePath,
      indexKey = indexKey,
      idKey = idKey,
      suffixDateKey = suffixDateKey,
      suffixDatePattern = suffixDatePattern,
      action = actionOf(update, delete),
      parentIdKey = parentIdKey,
      callbacks = callbacks,
      bufferSize = bufferSize,
      validateJson = validateJson,
      skipInvalid = skipInvalid,
      format = format,
      hadoopConf = hadoopConf,
      keyForm = CompositeKey.Form.ClientOnly
    )

  /** [[bulkFromFile]] whose `idKey` is a table's PRIMARY KEY, of the form `keyForm`
    * (`Table.keyForm`): the `_id` its pipeline writes (`CompositeKey.idOf`). `COPY INTO` passes its
    * target's; the public method knows no table: a key's text as it is.
    */
  private[client] def bulkFromFileOf(
    filePath: String,
    indexKey: Option[String],
    idKey: Option[Set[String]],
    suffixDateKey: Option[String],
    suffixDatePattern: Option[String],
    action: BulkAction.BulkAction,
    parentIdKey: Option[String],
    callbacks: BulkCallbacks,
    bufferSize: Int,
    validateJson: Boolean,
    skipInvalid: Boolean,
    format: FileFormat,
    hadoopConf: Option[Configuration],
    keyForm: CompositeKey.Form
  )(implicit bulkOptions: BulkOptions, system: ActorSystem): Future[BulkResult] = {

    implicit val ec: ExecutionContext = system.dispatcher
    implicit val conf: Configuration = hadoopConf.getOrElse(hadoopConfiguration)

    logger.info(s"📁 Starting bulk from file: $filePath")

    val source: Source[String, NotUsed] = if (validateJson) {
      FileSourceFactory.fromFileValidated(filePath, bufferSize, skipInvalid, format)
    } else {
      FileSourceFactory.fromFile(filePath, bufferSize, format)
    }

    // Use the existing API with the file source
    bulkWithResultOf[String](
      items = source,
      toDocument = identity, // The document is already in JSON format.
      indexKey = indexKey,
      idKey = idKey,
      suffixDateKey = suffixDateKey,
      suffixDatePattern = suffixDatePattern,
      action = action,
      parentIdKey = parentIdKey,
      callbacks = callbacks,
      keyForm = keyForm
    )
  }

  /** Bulk from a Parquet file specifically
    */
  def bulkFromParquet(
    filePath: String,
    indexKey: Option[String] = None,
    idKey: Option[Set[String]] = None,
    callbacks: BulkCallbacks = BulkCallbacks.default,
    bufferSize: Int = 500,
    hadoopConf: Option[Configuration] = None
  )(implicit bulkOptions: BulkOptions, system: ActorSystem): Future[BulkResult] = {

    implicit val ec: ExecutionContext = system.dispatcher
    implicit val conf: Configuration = hadoopConf.getOrElse(hadoopConfiguration)

    logger.info(s"📁 Starting bulk from Parquet file: $filePath")

    bulkWithResult[String](
      items = ParquetFileSource.fromFile(filePath, bufferSize),
      toDocument = identity,
      indexKey = indexKey,
      idKey = idKey,
      callbacks = callbacks
    )
  }

  /** Bulk from a specific JSON file
    */
  def bulkFromJson(
    filePath: String,
    indexKey: Option[String] = None,
    idKey: Option[Set[String]] = None,
    callbacks: BulkCallbacks = BulkCallbacks.default,
    bufferSize: Int = 500,
    validateJson: Boolean = true,
    skipInvalid: Boolean = true,
    hadoopConf: Option[Configuration] = None
  )(implicit bulkOptions: BulkOptions, system: ActorSystem): Future[BulkResult] = {

    implicit val ec: ExecutionContext = system.dispatcher
    implicit val conf: Configuration = hadoopConf.getOrElse(hadoopConfiguration)

    logger.info(s"📁 Starting bulk from JSON file: $filePath")

    val source = if (validateJson) {
      JsonFileSource.fromFileValidated(filePath, bufferSize, skipInvalid)
    } else {
      JsonFileSource.fromFile(filePath, bufferSize)
    }

    bulkWithResult[String](
      items = source,
      toDocument = identity,
      indexKey = indexKey,
      idKey = idKey,
      callbacks = callbacks
    )
  }

  /** Bulk with detailed results (successes + failures).
    *
    * This method provides:
    *
    *   - List of successfully indexed documents
    *   - List of failed documents with error details
    *   - Performance metrics
    *   - Configurable automatic retry
    *
    * @param items
    *   : documents to index
    * @param toDocument
    *   : JSON transformation function
    * @param indexKey
    *   : key for the index field
    * @param idKey
    *   : key for the id field
    * @param suffixDateKey
    *   : key for the date field to suffix the index
    * @param suffixDatePattern
    *   : date pattern for the suffix
    * @param update
    *   : true for upsert, false for index
    * @param delete
    *   : true for delete
    * @param parentIdKey
    *   : key for the parent field
    * @param callbacks
    *   : callbacks for events
    * @param bulkOptions
    *   : configuration options
    * @return
    *   Future with detailed results
    */
  def bulkWithResult[D](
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
  )(implicit bulkOptions: BulkOptions, system: ActorSystem): Future[BulkResult] =
    bulkWithResultOf(
      items,
      toDocument,
      indexKey,
      idKey,
      suffixDateKey,
      suffixDatePattern,
      actionOf(update, delete),
      parentIdKey,
      callbacks,
      keyForm = CompositeKey.Form.ClientOnly
    )

  /** [[bulkWithResult]] whose `idKey` is a table's PRIMARY KEY, of the form `keyForm`
    * (`Table.keyForm`): the `_id` its pipeline writes (`CompositeKey.idOf`). `INSERT` passes its
    * target's; the public method knows no table: a key's text as it is. A wrapper forwards it
    * (`ElasticClientDelegator`), as it forwards [[bulkWithResult]].
    *
    * A row a CREATE finds stored is left as it is: neither a success nor a failure, it is counted
    * in the log and not kept.
    */
  private[client] def bulkWithResultOf[D](
    items: Source[D, NotUsed],
    toDocument: D => String,
    indexKey: Option[String],
    idKey: Option[Set[String]],
    suffixDateKey: Option[String],
    suffixDatePattern: Option[String],
    action: BulkAction.BulkAction,
    parentIdKey: Option[String],
    callbacks: BulkCallbacks,
    keyForm: CompositeKey.Form
  )(implicit bulkOptions: BulkOptions, system: ActorSystem): Future[BulkResult] = {

    implicit val materializer: Materializer = Materializer(system)
    implicit val ec: ExecutionContext = system.dispatcher

    val startTime = System.currentTimeMillis()
    var metrics = BulkMetrics(startTime = startTime)
    val left = new AtomicLong(0L)
    val created = BulkAction.onlyCreates(action)

    bulkSourceOf(
      items,
      toDocument,
      indexKey,
      idKey,
      suffixDateKey,
      suffixDatePattern,
      action,
      parentIdKey,
      keyForm,
      onLeft = rows => { left.addAndGet(rows); () }
    )
      .runWith(Sink.fold((Set.empty[String], Seq.empty[FailedDocument], Set.empty[String])) {
        case ((successIds, failedDocs, indices), Right(successfulDoc)) =>
          callbacks.onSuccess(successfulDoc.id, successfulDoc.index)
          (successIds + successfulDoc.id, failedDocs, indices + successfulDoc.index)

        // its index is refreshed too: another writer may have just stored the row
        case ((successIds, failedDocs, indices), Left(failed))
            if BulkErrorAnalyzer.isRowLeft(created, failed.error.status) =>
          left.incrementAndGet()
          (successIds, failedDocs, indices + failed.index)

        case ((successIds, failedDocs, indices), Left(failed)) =>
          callbacks.onFailure(failed)
          metrics = metrics.addFailure(failed.error)
          (successIds, failedDocs :+ failed, indices + failed.index)
      })
      .map { case (successIds, failedDocs, indices) =>
        metrics = metrics.copy(
          endTime = Some(System.currentTimeMillis()),
          totalDocuments = successIds.size + failedDocs.size + left.intValue()
        )
        if (left.get > 0)
          logger.info(
            s"${left.get} row(s) not inserted into ${bulkOptions.defaultIndex}: a row with the " +
            "same primary key is already there, left as it is (ON CONFLICT DO NOTHING)."
          )

        val result = BulkResult(
          successCount = successIds.size,
          successIds = successIds,
          failedCount = failedDocs.size,
          failedDocuments = failedDocs,
          indices = indices,
          metrics = metrics.complete
        )

        callbacks.onComplete(result)

        // Refresh indexes if necessary
        if (!bulkOptions.disableRefresh) {
          indices.foreach(refresh)
        }

        result
      }
  }

  //format:off
  /** Source: Akka Streams, which provides real-time results.
    *
    * Each emitted item is either:
    *   - Right(id) for success
    *   - Left(failed) for failure
    *
    * @example
    * {{{
    *   bulkSource(items, toDocument)
    *     .runWith(Sink.foreach {
    *       case Right(id)    => println(s"✅ Success: $id")
    *       case Left(failed) => println(s"❌ Failed: ${failed.id}")
    *     })
    * }}}
    * @param items
    *   the documents to index
    * @param toDocument
    *   JSON transformation function
    * @param indexKey
    *   key for the index field
    * @param idKey
    *   key for the id field
    * @param suffixDateKey
    *   date field key to suffix the index
    * @param suffixDatePattern
    *   date pattern for the suffix
    * @param update
    *   true for upsert, false for index
    * @param delete
    *   true to delete
    * @param parentIdKey
    *   parent field key
    * @param bulkOptions
    *   configuration options
    * @return
    *   Source outputting Right(id) or Left(failed)
    */
  //format:on
  def bulkSource[D](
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
  ): Source[Either[FailedDocument, SuccessfulDocument], NotUsed] =
    bulkSourceOf(
      items,
      toDocument,
      indexKey,
      idKey,
      suffixDateKey,
      suffixDatePattern,
      actionOf(update, delete),
      parentIdKey,
      keyForm = CompositeKey.Form.ClientOnly
    )

  /** [[bulkSource]] whose `idKey` is a table's PRIMARY KEY, of the form `keyForm`: read by
    * [[bulkWithResultOf]]. `onLeft` is given the number of rows a CREATE found stored before it was
    * sent, which have no outcome; one Elasticsearch finds stored is a failure with a 409.
    */
  private[client] def bulkSourceOf[D](
    items: Source[D, NotUsed],
    toDocument: D => String,
    indexKey: Option[String],
    idKey: Option[Set[String]],
    suffixDateKey: Option[String],
    suffixDatePattern: Option[String],
    action: BulkAction.BulkAction,
    parentIdKey: Option[String],
    keyForm: CompositeKey.Form,
    onLeft: Long => Unit = _ => ()
  )(implicit
    bulkOptions: BulkOptions,
    system: ActorSystem
  ): Source[Either[FailedDocument, SuccessfulDocument], NotUsed] = {

    // the values in `idKey`'s iteration order, which for a declared key is its declared order
    // (`IndicesApi` passes a `ListSet`)
    val keys = idKey.map(_.toSeq)
    val keyed = items.map { item =>
      toBulkItem(
        toDocument,
        indexKey,
        keys,
        suffixDateKey,
        suffixDatePattern,
        action,
        parentIdKey,
        keyForm,
        item
      )
    }

    bulkStream(
      (keys, keyForm) match {
        // only a row of a table whose `_id` a template writes may have an earlier `_id`
        case (Some(columns), _: CompositeKey.Form.Template) if EarlierIds.addressesRow(action) =>
          whereStored(keyed, columns, keyForm, onLeft)
        case _ => keyed.map(_.item)
      }
    )
  }

  /** The items of an upsert, each under the `_id` its row is stored under ([[EarlierIds]]); of a
    * CREATE, the ones whose row is not stored, `onLeft` being given the number of the others. A
    * request to write that holds no item with an earlier `_id` asks nothing; any other asks once,
    * and the first one reads what the table's pipeline holds.
    *
    * Where that pipeline does not write the `_id` the table's key gives, the client cannot know
    * under which one a row is, nor recognise it: 0.25.0's stand. So they do for a user who may
    * write the table and not read it (403), with one warning; any other failure fails the write,
    * which would store rows twice.
    */
  private def whereStored(
    items: Source[EarlierIds.Keyed, NotUsed],
    columns: Seq[String],
    keyForm: CompositeKey.Form,
    onLeft: Long => Unit = _ => ()
  )(implicit bulkOptions: BulkOptions, system: ActorSystem): Source[BulkItem, NotUsed] = {
    implicit val ec: ExecutionContext = system.dispatcher
    val unreadable = new AtomicBoolean(false)
    lazy val written: Future[Boolean] = keyForm match {
      case template: CompositeKey.Form.Template => templateWritten(template, columns)
      case _                                    => Future.successful(true)
    }

    items
      .grouped(bulkOptions.maxBulkSize)
      .mapAsync(1) { batch =>
        val asked = batch.filter(_.asked)
        if (asked.isEmpty) Future.successful(batch.map(_.item).toList)
        else
          written.flatMap {
            case true if !unreadable.get =>
              val ids = asked.flatMap(_.places).filter(CompositeKey.writable).distinct
              // a partitioned table: its items are written to its partitions, any of which may not
              // exist yet
              val partitions = asked.map(_.item.index).distinct match {
                case Seq(index) if index == bulkOptions.defaultIndex => Nil
                case indices                                         => indices
              }
              rowsStoredAt(ids, partitions, columns, keyForm).map {
                case Right(stored) =>
                  val placed = batch.toList.flatMap { keyed =>
                    EarlierIds.placed(keyed, partitions, stored).toList
                  }
                  if (placed.size < batch.size) onLeft((batch.size - placed.size).toLong)
                  placed
                case Left(_) =>
                  if (unreadable.compareAndSet(false, true))
                    logger.warn(
                      s"⚠️ The write into ${bulkOptions.defaultIndex} could not check the ids " +
                      "earlier versions wrote for its keys (no read privilege): a row stored " +
                      "under one of them may be stored twice."
                    )
                  batch.map(EarlierIds.unchecked).toList
              }
            case _ => Future.successful(batch.map(EarlierIds.unchecked).toList)
          }
      }
      .mapConcat(identity)
  }

  /** Whether the pipelines of the table give its rows the `_id` its key's template renders
    * (`CompositeKey.rendersTemplate`). One that may not be read (403) is taken for the table's.
    */
  private def templateWritten(form: CompositeKey.Form.Template, columns: Seq[String])(implicit
    bulkOptions: BulkOptions,
    system: ActorSystem
  ): Future[Boolean] = {
    implicit val ec: ExecutionContext = system.dispatcher
    def holds(pipeline: String)(rule: String => Boolean): Future[Boolean] =
      whenAvailable[Option[String]](Future(this match {
        case api: PipelineApi => api.executeGetPipeline(pipeline)
        // every client is a PipelineApi
        case _ => ElasticFailure(ElasticError("No pipeline API", statusCode = Some(403)))
      })).flatMap {
        case ElasticSuccess(found)                                   => Future(found.exists(rule))
        case ElasticFailure(error) if error.statusCode.contains(403) => Future.successful(true)
        case ElasticFailure(error) if error.statusCode.contains(404) => Future.successful(false)
        case ElasticFailure(error)                                   => Future.failed(error)
      }
    holds(form.pipeline)(CompositeKey.rendersTemplate(_, columns)).flatMap {
      case true =>
        form.finalPipeline match {
          case Some(pipeline) => holds(pipeline)(CompositeKey.leavesKey(_, columns))
          case None           => Future.successful(true)
        }
      case _ => Future.successful(false)
    }
  }

  /** The statuses of a cluster that is busy or restarting. */
  private def isUnavailable(status: Int): Boolean =
    status == 429 || status == 502 || status == 503 || status == 504

  /** The answer of `request`, sent again as a bulk item is while Elasticsearch is not available:
    * the statement's own retries and delays.
    */
  private def whenAvailable[T](
    request: => Future[ElasticResult[T]],
    attempt: Int = 0
  )(implicit bulkOptions: BulkOptions, system: ActorSystem): Future[ElasticResult[T]] = {
    implicit val ec: ExecutionContext = system.dispatcher
    request.flatMap {
      case ElasticFailure(error)
          if bulkOptions.retryOnFailure && attempt < bulkOptions.maxRetries &&
            error.statusCode.exists(isUnavailable) =>
        akka.pattern.after(retryDelayOf(attempt), system.scheduler) {
          whenAvailable(request, attempt + 1)
        }
      case answer => Future.successful(answer)
    }
  }

  /** The rows of the table stored under `ids`, each with the `_id` its own key gives it; `Left`
    * when the table may not be read (403). One search, unless it asks for more rows than one search
    * answers: over 10,000 (`ids` in many partitions) and as many answered, or over the index's own
    * `max_result_window`, which Elasticsearch refuses. Each half is then asked on its own.
    */
  private def rowsStoredAt(
    ids: Seq[String],
    partitions: Seq[String],
    columns: Seq[String],
    keyForm: CompositeKey.Form
  )(implicit bulkOptions: BulkOptions, system: ActorSystem): Future[EarlierIds.Found] = {
    implicit val ec: ExecutionContext = system.dispatcher
    val index =
      if (partitions.isEmpty) bulkOptions.defaultIndex else s"${bulkOptions.defaultIndex}-*"
    val search = ElasticQuery(EarlierIds.query(ids, partitions, columns), Seq(index))
    def answer: Future[ElasticResult[Option[JsonNode]]] = (this match {
      case api: SearchApi =>
        api.executeSingleSearchAsync(search).recover { case NonFatal(e) =>
          ElasticFailure(
            ElasticError(message = e.getMessage, cause = Some(e), statusCode = statusOf(e))
          )
        }
      // every client is a SearchApi
      case _ =>
        Future.successful(ElasticFailure(ElasticError("No search API", statusCode = Some(403))))
    }).map {
      // some shards answered: the rows of the others are missing
      case ElasticSuccess(Some(response)) if ShardFailures.of(response).isDefined =>
        ElasticFailure(shardError(response, index))
      case other => other
    }
    val halves: List[(Seq[String], Seq[String])] =
      if (ids.size > 1) {
        val (first, second) = ids.splitAt(ids.size / 2)
        List(first -> partitions, second -> partitions)
      } else if (partitions.size > 1) {
        val (first, second) = partitions.splitAt(partitions.size / 2)
        List(ids -> first, ids -> second)
      } else Nil
    def byHalves: Future[EarlierIds.Found] =
      halves.foldLeft(Future.successful[EarlierIds.Found](Right(Map.empty))) {
        case (found, (someIds, somePartitions)) =>
          found.flatMap {
            case Right(rows) =>
              rowsStoredAt(someIds, somePartitions, columns, keyForm).map(_.map(rows ++ _))
            case refused => Future.successful(refused)
          }
      }
    whenAvailable(answer).flatMap {
      case ElasticSuccess(Some(response)) =>
        if (
          halves.nonEmpty && EarlierIds.asked(ids, partitions) > EarlierIds.MaxHits &&
          EarlierIds.hits(response).size >= EarlierIds.MaxHits
        ) byHalves
        else Future.successful(Right(EarlierIds.stored(response, partitions, columns, keyForm)))
      // the window: a 400, a 500 on Elasticsearch 6. Any other refusal of the search comes back
      // from the smallest half, after log2(ids) requests
      case ElasticFailure(error)
          if halves.nonEmpty && error.statusCode.exists(s => s == 400 || s == 500) =>
        byHalves
      case ElasticSuccess(None) =>
        Future.failed(
          ElasticError(
            s"The rows of $index could not be read",
            statusCode = Some(500),
            index = Some(index)
          )
        )
      case ElasticFailure(error) if error.statusCode.contains(403) =>
        Future.successful(Left(error))
      case ElasticFailure(error) => Future.failed(error)
    }
  }

  /** The error of a search some shards of which failed; a 503 when each only had no room for it, as
    * a single shard's index answers.
    */
  private def shardError(response: JsonNode, index: String): ElasticError = {
    val failures = ShardFailures.of(response).toSeq.flatMap(_.failures)
    val busy = failures.nonEmpty &&
      failures.forall(f => BulkErrorAnalyzer.isRetryableByType(ShardFailures.typeOf(f)))
    val error = ShardFailures.error(response).getOrElse(ElasticError("Unknown shard failure"))
    error.copy(
      index = Some(index),
      statusCode = if (busy) Some(503) else error.statusCode
    )
  }

  /** Streaming bulk pipeline keyed directly on [[BulkItem]].
    *
    * Same chunking / backpressure / per-item retry pipeline as [[bulkSource]], but accepts a
    * pre-built [[BulkItem]] stream — no `D => String` JSON conversion, no `indexKey`/`idKey`
    * parsing back from the document. Use this from callers that already have the document content
    * split out (target index, optional `_id` derived from a primary key, action type), e.g. the
    * CTAS / INSERT INTO … SELECT-with-JOIN executors built on top of Arrow Flight SQL or JDBC/ADBC.
    *
    * Arrow / Parquet / DuckDB are deliberately kept out of this signature so the method can stay in
    * core.
    *
    * @param items
    *   the [[BulkItem]] stream to bulk-write
    * @param bulkOptions
    *   chunking, retry, parallelism settings (reuses the existing [[BulkOptions]])
    * @param system
    *   Akka actor system for materialization
    * @return
    *   a source emitting `Right(SuccessfulDocument)` / `Left(FailedDocument)` for each item, in
    *   completion order
    */
  def bulkStream(
    items: Source[BulkItem, NotUsed]
  )(implicit
    bulkOptions: BulkOptions,
    system: ActorSystem
  ): Source[Either[FailedDocument, SuccessfulDocument], NotUsed] = {

    implicit val ec: ExecutionContext = system.dispatcher

    var metrics = BulkMetrics()

    items
      // ✅ Settings management (refresh, replicas)
      .via(
        BulkSettings[BulkItem](bulkOptions.disableRefresh)(
          self,
          toBulkAction
        )
      )
      // ✅ Batch grouping
      .grouped(bulkOptions.maxBulkSize)
      .map { batch =>
        metrics = metrics.copy(totalBatches = metrics.totalBatches + 1)
        if (metrics.totalBatches % bulkOptions.logEvery == 0) {
          logger.info(
            s"Processing batch ${metrics.totalBatches} " +
            s"(${metrics.totalDocuments} docs, ${metrics.throughput} docs/sec)"
          )
        }
        batch
      }
      // ✅ Conversion to BulkActionType
      .map(_.map(toBulkAction))
      // ✅ Execution of bulk with parallelism
      .via(balancedBulkFlow(bulkOptions.balance))
      // ✅ Extracting results with original batch, each with the item it is of
      .mapConcat { case (result, originalBatch) =>
        withItems(extractBulkResults(result, originalBatch), originalBatch)
      }
      // ✅ Automatic retry of failures
      .mapAsync[Either[FailedDocument, SuccessfulDocument]](1) {
        case (Left(failed), Some(item)) if bulkOptions.retryOnFailure && failed.retryable =>
          retryWithBackoff(item, failed, bulkOptions.maxRetries)

        case (outcome, _) =>
          Future.successful(outcome)
      }
  }

  /** Materialized counterpart of [[bulkStream]] — runs the stream to completion and returns a
    * [[BulkResult]] aggregating successes, failures, indices touched, and metrics. Mirrors
    * [[bulkWithResult]] but skips the `D => String` conversion. Triggers per-index refresh on
    * completion unless `bulkOptions.disableRefresh` is set.
    *
    * @param items
    *   the [[BulkItem]] stream to bulk-write
    * @param callbacks
    *   per-event callbacks (`onSuccess`, `onFailure`, `onComplete`)
    * @param bulkOptions
    *   chunking, retry, parallelism settings
    * @param system
    *   Akka actor system for materialization
    * @return
    *   future of the aggregated [[BulkResult]]
    */
  def bulkStreamWithResult(
    items: Source[BulkItem, NotUsed],
    callbacks: BulkCallbacks = BulkCallbacks.default
  )(implicit
    bulkOptions: BulkOptions,
    system: ActorSystem
  ): Future[BulkResult] = {

    implicit val materializer: Materializer = Materializer(system)
    implicit val ec: ExecutionContext = system.dispatcher

    val startTime = System.currentTimeMillis()
    var metrics = BulkMetrics(startTime = startTime)

    bulkStream(items)
      .runWith(Sink.fold((Set.empty[String], Seq.empty[FailedDocument], Set.empty[String])) {
        case ((successIds, failedDocs, indices), Right(successfulDoc)) =>
          callbacks.onSuccess(successfulDoc.id, successfulDoc.index)
          (successIds + successfulDoc.id, failedDocs, indices + successfulDoc.index)

        case ((successIds, failedDocs, indices), Left(failed)) =>
          callbacks.onFailure(failed)
          metrics = metrics.addFailure(failed.error)
          (successIds, failedDocs :+ failed, indices + failed.index)
      })
      .map { case (successIds, failedDocs, indices) =>
        metrics = metrics.copy(
          endTime = Some(System.currentTimeMillis()),
          totalDocuments = successIds.size + failedDocs.size
        )

        val result = BulkResult(
          successCount = successIds.size,
          successIds = successIds,
          failedCount = failedDocs.size,
          failedDocuments = failedDocs,
          indices = indices,
          metrics = metrics.complete
        )

        callbacks.onComplete(result)

        if (!bulkOptions.disableRefresh) {
          indices.foreach(refresh)
        }

        result
      }
  }

  /** [[bulkStreamWithResult]] for the rows of an `INSERT ... ON CONFLICT (conflictColumns) DO
    * UPDATE` that a caller built itself, each item under an `_id` of the caller's.
    *
    * Where `conflictColumns` are the PRIMARY KEY of `target`, each item is written under the `_id`
    * the table gives its row (`Table.documentId`), the one every other write of that key addresses;
    * a row already stored under the caller's `_id` is updated there, not stored twice: one search
    * per bulk request, and one read of the table's pipeline. Anywhere else, and where that pipeline
    * writes another `_id`, the caller's `_id`s stand.
    *
    * @param items
    *   the [[BulkItem]] stream to bulk-write, to `target`; only its updates are re-keyed
    * @param target
    *   the schema of the table written, as `INSERT` reads it (`IndicesApi.getIndex`): a cached one
    *   may name a pipeline the table no longer has
    * @param conflictColumns
    *   the columns of the `ON CONFLICT` clause
    * @param callbacks
    *   per-event callbacks (`onSuccess`, `onFailure`, `onComplete`)
    * @param bulkOptions
    *   chunking, retry, parallelism settings; `defaultIndex` is the table written
    * @param system
    *   Akka actor system for materialization
    * @return
    *   future of the aggregated [[BulkResult]]
    */
  def bulkUpsertWithResult(
    items: Source[BulkItem, NotUsed],
    target: Schema,
    conflictColumns: Seq[String],
    callbacks: BulkCallbacks = BulkCallbacks.default
  )(implicit
    bulkOptions: BulkOptions,
    system: ActorSystem
  ): Future[BulkResult] =
    if (!target.isKeyedBy(conflictColumns)) bulkStreamWithResult(items, callbacks)
    else {
      val columns = target.primaryKey
      val keyed = items.map { item =>
        if (item.action == BulkAction.UPDATE) {
          val row = mapper.convertValue(mapper.readTree(item.document), classOf[Map[String, Any]])
          keyedItem(item, row, columns, target.keyForm, item.id.toList)
        } else EarlierIds.Keyed(item)
      }
      bulkStreamWithResult(whereStored(keyed, columns, target.keyForm), callbacks)
    }

  /** Backward compatible API (old signature).
    *
    * @deprecated
    *   Use `bulkWithResult` to get failure details
    */
  def bulk[D](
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
    import scala.concurrent.Await
    import scala.concurrent.duration._

    val result = Await.result(
      bulkWithResult(
        items,
        toDocument,
        indexKey,
        idKey,
        suffixDateKey,
        suffixDatePattern,
        update,
        delete,
        parentIdKey
      ),
      Duration.Inf
    )

    // Refresh indexes if necessary
    if (!bulkOptions.disableRefresh) {
      result.indices.foreach(refresh)
    }

    ElasticResult.success(result)
  }

  // ========================================================================
  // METHODS TO IMPLEMENT
  // ========================================================================

  implicit private[client] def toBulkElasticAction(a: BulkActionType): BulkElasticAction

  /** Basic flow for executing a bulk action. This method must be implemented by concrete classes
    * depending on the Elasticsearch version and client used.
    *
    * @param bulkOptions
    *   configuration options
    * @return
    *   Flow transforming bulk actions into results
    */
  private[client] def bulkFlow(implicit
    bulkOptions: BulkOptions,
    system: ActorSystem
  ): Flow[Seq[BulkActionType], BulkResultType, NotUsed]

  /** Convert a BulkResultType into individual results. This method must extract the successes and
    * failures from the ES response.
    *
    * @param result
    *   raw result from the bulk
    * @return
    *   sequence of Right(id) for success or Left(failed) for failure, one per item of
    *   `originalBatch` and in its order, which is the one Elasticsearch answers in
    */
  private[client] def extractBulkResults(
    result: BulkResultType,
    originalBatch: Seq[BulkItem]
  ): Seq[Either[FailedDocument, SuccessfulDocument]]

  /** Conversion BulkItem -> BulkActionType */
  private[client] def toBulkAction(bulkItem: BulkItem): BulkActionType

  /** Conversion BulkActionType -> BulkItem */
  private[client] def actionToBulkItem(action: BulkActionType): BulkItem

  // ========================================================================
  // PRIVATE HELPERS
  // ========================================================================

  /** The item of `originalBatch` the answer at `position` is of, when it names the same document:
    * found by its position, a batch may hold one `_id` twice.
    */
  private[client] def itemAt(
    originalBatch: Seq[BulkItem],
    position: Int,
    index: String,
    id: String
  ): Option[BulkItem] =
    originalBatch.lift(position).filter(item => item.index == index && item.id.contains(id))

  /** The outcome of the item at `position`, which Elasticsearch did not refuse: a success, or, for
    * a [[BulkAction.CREATE_AT]] that changed nothing (`noop`), the 409 a CREATE gets where its row
    * is stored. Every client reads its answer through it: an UPDATE that changed nothing is a
    * success.
    */
  private[client] def accepted(
    originalBatch: Seq[BulkItem],
    position: Int,
    index: String,
    id: String,
    noop: => Boolean
  ): Either[FailedDocument, SuccessfulDocument] =
    if (
      position < originalBatch.size &&
      originalBatch(position).action == BulkAction.CREATE_AT && noop
    )
      Left(
        FailedDocument(
          id = id,
          index = index,
          document = originalBatch(position).document,
          error = BulkError(
            message = s"[$id]: document already exists",
            `type` = "version_conflict_engine_exception",
            status = 409
          ),
          retryable = false
        )
      )
    else Right(SuccessfulDocument(id = id, index = index))

  /** The `_id` a CREATE is sent with to Elasticsearch 6, which refuses a whole bulk request that
    * holds a `create` without one. `sent` says whether the client sends the `_id` it is given (an
    * empty one is left out). A row whose key the client does not hold takes a generated one, as
    * Elasticsearch gives it when it is indexed without: the pipeline of its table replaces it, or
    * has that row refused, alone.
    */
  private[client] def idToCreate(id: Option[String], sent: String => Boolean): String =
    id.filter(sent).getOrElse(UUID.randomUUID().toString)

  /** Each outcome of a bulk request with the item it is of: the one at its position. An answer that
    * does not hold one outcome per item gives no position: then the first item of that `_id` and
    * index no other outcome is of.
    */
  private def withItems(
    outcomes: Seq[Either[FailedDocument, SuccessfulDocument]],
    originalBatch: Seq[BulkItem]
  ): List[(Either[FailedDocument, SuccessfulDocument], Option[BulkItem])] =
    if (outcomes.size == originalBatch.size)
      outcomes.zip(originalBatch.map(Option(_))).toList
    else {
      val unmatched = originalBatch.toBuffer
      outcomes.toList.map { outcome =>
        val (id, index) = outcome.fold(f => (f.id, f.index), s => (s.id, s.index))
        val at = unmatched.indexWhere(item => item.id.contains(id) && item.index == index)
        outcome -> (if (at < 0) None else Some(unmatched.remove(at)))
      }
    }

  /** Flow with balance for parallelism */
  private def balancedBulkFlow(
    parallelism: Int
  )(implicit
    bulkOptions: BulkOptions,
    system: ActorSystem
  ): Flow[Seq[BulkActionType], (BulkResultType, Seq[BulkItem]), NotUsed] = {

    implicit val ec: ExecutionContext = system.dispatcher

    if (parallelism > 1) {
      Flow.fromGraph(GraphDSL.create() { implicit b =>
        import GraphDSL.Implicits._

        val balancer = b.add(Balance[Seq[BulkActionType]](parallelism))
        val merge = b.add(Merge[(BulkResultType, Seq[BulkItem])](parallelism))

        // ✅ Keep the original batch for extracting the results
        val bulkFlowWithOriginal = Flow[Seq[BulkActionType]]
          .map(batch => (batch, batch.map(actionToBulkItem)))
          .mapAsync(1) { case (actions, originalBatch) =>
            // Run the bulk via bulkFlow
            Source
              .single(actions)
              .via(bulkFlow)
              .runWith(Sink.head)
              .map(result => (result, originalBatch))
          }

        balancer ~> bulkFlowWithOriginal ~> merge

        1 until parallelism foreach { _ =>
          balancer ~> bulkFlowWithOriginal ~> merge
        }

        FlowShape(balancer.in, merge.out)
      })
    } else {
      Flow[Seq[BulkActionType]]
        .map(batch => (batch, batch.map(actionToBulkItem)))
        .mapAsync(1) { case (actions, originalBatch) =>
          Source
            .single(actions)
            .via(bulkFlow)
            .runWith(Sink.head)
            .map(result => (result, originalBatch))
        }
    }
  }

  /** The delay before the retry that follows `attempt` others */
  private def retryDelayOf(attempt: Int)(implicit bulkOptions: BulkOptions): FiniteDuration =
    bulkOptions.retryDelay * Math.pow(bulkOptions.retryBackoffMultiplier, attempt).toLong

  /** Retry with exponential backoff: the outcome of `item`, which was refused with `failed`. One
    * that only creates its row and finds it stored ends there: its first try may have stored it,
    * and another one would find it again.
    */
  private def retryWithBackoff(
    item: BulkItem,
    failed: FailedDocument,
    maxRetries: Int,
    currentRetry: Int = 0
  )(implicit
    bulkOptions: BulkOptions,
    system: ActorSystem
  ): Future[Either[FailedDocument, SuccessfulDocument]] = {

    implicit val ec: ExecutionContext = system.dispatcher
    val id = item.id.getOrElse("")

    if (currentRetry >= maxRetries) {
      logger.warn(s"Max retries ($maxRetries) reached for document $id")
      return Future.successful(Left(failed))
    }

    val delay = retryDelayOf(currentRetry)

    logger.info(
      s"Retrying document $id (attempt ${currentRetry + 1}/$maxRetries) " +
      s"after ${delay.toMillis}ms"
    )

    akka.pattern.after(delay, system.scheduler) {
      executeSingleItem(item)
        .flatMap[Either[FailedDocument, SuccessfulDocument]] {
          case Some(Right(_)) =>
            logger.info(s"✅ Successfully retried document $id")
            Future.successful(Right(SuccessfulDocument(id = failed.id, index = failed.index)))

          case Some(Left(again))
              if BulkErrorAnalyzer
                .isRowLeft(BulkAction.onlyCreates(item.action), again.error.status) =>
            logger.info(
              s"Document $id is there after a retry: its first try may have stored it. It is " +
              "counted as already there, not as inserted."
            )
            Future.successful(Left(again))

          case _ =>
            logger.warn(s"❌ Retry failed for document $id")
            retryWithBackoff(item, failed, maxRetries, currentRetry + 1)
        }
        .recoverWith { case ex: Throwable =>
          logger.error(s"Exception during retry of $id: ${ex.getMessage}")
          retryWithBackoff(item, failed, maxRetries, currentRetry + 1)
        }
    }
  }

  /** Execute a single item (for retry), as a bulk request of its own: the same action, `_id` and
    * parent. An UPDATE sent as an index would replace the row, and lose the columns it does not
    * hold.
    *
    * @param item
    *   item to retry
    * @return
    *   its outcome, `None` when the answer holds none
    */
  private def executeSingleItem(item: BulkItem)(implicit
    bulkOptions: BulkOptions,
    system: ActorSystem
  ): Future[Option[Either[FailedDocument, SuccessfulDocument]]] = {
    implicit val ec: ExecutionContext = system.dispatcher
    Source
      .single(Seq(toBulkAction(item)))
      .via(bulkFlow)
      .runWith(Sink.head)
      .map(result => extractBulkResults(result, Seq(item)).headOption)
  }

  /** `item` under the `_id` it is sent with: for an upsert and a CREATE, the one its table gives
    * `row` (`CompositeKey.idOf`), with the other ones the row may be stored under, `known` and
    * 0.25.0's; for an INDEX, `CompositeKey.insertIdOf`.
    */
  private def keyedItem(
    item: BulkItem,
    row: Map[String, Any],
    columns: Seq[String],
    keyForm: CompositeKey.Form,
    known: List[String]
  )(implicit bulkOptions: BulkOptions): EarlierIds.Keyed = {
    val addressed = EarlierIds.addressesRow(item.action)
    val id =
      try if (addressed) CompositeKey.idOf(row, columns, keyForm)
      else CompositeKey.insertIdOf(row, columns, keyForm)
      catch {
        case NullKeyColumn(column) =>
          throw ElasticError(
            message =
              s"A row written to ${bulkOptions.defaultIndex} has no value for its primary key " +
              s"column '$column': a document key cannot be NULL.",
            operation = Some("bulk"),
            index = Some(bulkOptions.defaultIndex),
            statusCode = Some(400)
          )
      }
    if (!addressed) EarlierIds.Keyed(item.copy(id = Some(id)))
    else {
      val earlier = keyForm match {
        case _: CompositeKey.Form.Template => known ++ CompositeKey.earlierIdOf(row, columns, id)
        case _                             => known
      }
      EarlierIds.keyed(item, id, earlier, CompositeKey.digestOf(row, columns))
    }
  }

  /** The action the public methods ask for with `update` and `delete`. */
  private def actionOf(update: Option[Boolean], delete: Option[Boolean]): BulkAction.BulkAction =
    if (delete.contains(true)) BulkAction.DELETE
    else if (update.contains(true)) BulkAction.UPDATE
    else BulkAction.INDEX

  private def toBulkItem[D](
    toDocument: D => String,
    indexKey: Option[String],
    keys: Option[Seq[String]],
    suffixDateKey: Option[String],
    suffixDatePattern: Option[String],
    action: BulkAction.BulkAction,
    parentIdKey: Option[String],
    keyForm: CompositeKey.Form,
    item: D
  )(implicit bulkOptions: BulkOptions): EarlierIds.Keyed = {
    val document = toDocument(item)
    val jsonNode = mapper.readTree(document)
    val jsonMap = mapper.convertValue(jsonNode, classOf[Map[String, Any]])

    // extract final index name
    val indexFromKeyOrOptions = indexKey
      .flatMap { i =>
        jsonMap.get(i).map(_.toString)
      }
      .getOrElse(bulkOptions.defaultIndex)
    val index = suffixDateKey
      .flatMap { s =>
        jsonMap.get(s).map { d =>
          val pattern = suffixDatePattern.getOrElse("yyyy-MM-dd")
          val strDate = d.toString.substring(0, pattern.length)
          val date = LocalDate.parse(strDate, DateTimeFormatter.ofPattern(pattern))
          date.format(
            suffixDatePattern
              .map(DateTimeFormatter.ofPattern)
              .getOrElse(DateTimeFormatter.ofPattern("yyyy-MM-dd"))
          )
        }
      }
      .map(s => s"$indexFromKeyOrOptions-$s")
      .getOrElse(indexFromKeyOrOptions)

    // extract parent key
    val parent = parentIdKey.flatMap { i =>
      jsonMap.get(i).map(_.toString)
    }

    // an upsert and a CREATE take the `_id` the table's PRIMARY KEY pipeline writes, to address the
    // row that pipeline stored
    val bulkItem = BulkItem(index, action, document, None, parent)
    keys match {
      case Some(columns) => keyedItem(bulkItem, jsonMap, columns, keyForm, Nil)
      case None          => EarlierIds.Keyed(bulkItem)
    }
  }

}
