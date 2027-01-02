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

import app.softnetwork.elastic.client.{ElasticClientHelpers, ShardFailures}
import app.softnetwork.elastic.client.result.{ElasticError, ElasticFailure, ElasticResult}
import app.softnetwork.elastic.sql.serialization.JacksonConfig
import com.fasterxml.jackson.databind.JsonNode

import scala.jdk.CollectionConverters._
import scala.util.{Failure, Success, Try}

trait JavaClientHelpers extends ElasticClientHelpers with JavaClientConversion {
  _: JavaClientCompanion =>

  // ========================================================================
  // GENERIC METHODS FOR EXECUTING JAVA CLIENT ACTIONS
  // ========================================================================

  /** Flatten an Elasticsearch failure into a message that names the ACTUAL cause.
    *
    * The top-level `reason` of a search failure is often just "all shards failed"
    * (`search_phase_execution_exception`); the actionable detail — e.g. a `max_result_window`
    * rejection (#224) — lives in the typed `rootCause` / `causedBy` tree of the ErrorCause, which
    * is invisible outside this module (it is NOT part of any Throwable message or cause chain).
    */
  private[client] def elasticsearchErrorMessage(
    operation: String,
    ex: co.elastic.clients.elasticsearch._types.ElasticsearchException
  ): String = {
    val error = Option(ex.error())
    val errorType = error.flatMap(e => Option(e.`type`()))
    val reason = error.flatMap(e => Option(e.reason()))
    val rootCauses =
      error.toSeq.flatMap(_.rootCause().asScala).flatMap(rc => Option(rc.reason()))
    val causedBy = {
      // Walk the causedBy chain (bounded — defensive against cyclic metadata).
      Iterator
        .iterate(error.flatMap(e => Option(e.causedBy())))(_.flatMap(e => Option(e.causedBy())))
        .takeWhile(_.isDefined)
        .take(10)
        .flatten
        .flatMap(cb => Option(cb.reason()))
        .toSeq
    }
    val reasons = (reason.toSeq ++ rootCauses ++ causedBy).distinct
    // WHY a shard failed is only in `failed_shards[i].reason.caused_by…`, which the client keeps as
    // raw metadata: appended as `: <reason>` ([[ShardFailures.shardReason]]).
    val shardReason = error
      .flatMap(e => Option(e.metadata()).flatMap(m => Option(m.get("failed_shards"))))
      .flatMap(failedShards => Try(convertToTree(failedShards)).toOption)
      .flatMap(ShardFailures.shardReason(_, reasons))
    s"Elasticsearch error during $operation: ${errorType.getOrElse("unknown")} - ${if (reasons.nonEmpty) reasons.mkString("; ")
    else ex.getMessage}${shardReason.fold("")(r => s": $r")}"
  }

  /** Convert a Throwable failing an asynchronous Java-client call into an ElasticFailure,
    * unwrapping the CompletionException layer and extracting the full Elasticsearch error detail
    * (see [[elasticsearchErrorMessage]]). Without this, an async search failure propagates as a raw
    * failed future whose message hides the root cause (#224).
    */
  private[client] def asyncElasticFailure[T](
    operation: String,
    index: Option[String]
  ): PartialFunction[Throwable, ElasticResult[T]] = { case t: Throwable =>
    val unwrapped = t match {
      case ce: java.util.concurrent.CompletionException if ce.getCause != null => ce.getCause
      case other                                                               => other
    }
    val error = unwrapped match {
      case ex: co.elastic.clients.elasticsearch._types.ElasticsearchException =>
        ElasticError(
          message = elasticsearchErrorMessage(operation, ex),
          cause = Some(ex),
          statusCode = Option(ex.status()).map(_.intValue()),
          index = index,
          operation = Some(operation)
        )
      case other =>
        ElasticError(
          message = s"Exception during $operation: ${other.getMessage}",
          cause = Some(other),
          index = index,
          operation = Some(operation)
        )
    }
    logger.warn(s"${error.message}${index.map(i => s" on index '$i'").getOrElse("")}")
    ElasticResult.failure(error)
  }

  //format:off
  /** Execute a Java Client action with a generic transformation of the result.
    *
    * @tparam Resp
    *   type of the response
    * @tparam T
    *   type of the desired final result
    * @param operation
    *   name of the operation (for logging and error context)
    * @param index
    *   relevant index (optional, for logging)
    * @param retryable
    *   true if the operation can be retried in case of a transient error
    * @param action
    *   function executing the action and returning the response
    * @param transformer
    *   function transforming the response into T
    * @return
    *   ElasticResult[T]
    *
    * @example
    * {{{
    * executeJavaAction[CreateIndexResponse, Boolean](
    *   operation = "createIndex",
    *   index = Some("my-index"),
    *   retryable = false
    * )(
    *   action = apply().indices().create(builder => builder.index("my-index"))
    * )(
    *   transformer = resp => resp.acknowledged()
    * )
    * }}}
    */
  //format:on
  private[client] def executeJavaAction[Resp, T](
    operation: String,
    index: Option[String] = None,
    retryable: Boolean = true
  )(
    action: => Resp
  )(
    transformer: Resp => T
  ): ElasticResult[T] = {
    val indexStr = index.map(i => s" on index '$i'").getOrElse("")
    logger.debug(s"Executing operation '$operation'$indexStr")

    // ✅ Execution with exception handling
    val tryResult: Try[Resp] = Try {
      action
    }

    // ✅ Conversion to ElasticResult[Resp]
    val elasticResult: ElasticResult[Resp] = tryResult match {
      case Success(result) =>
        ElasticResult.success(result)
      case Failure(ex: co.elastic.clients.elasticsearch._types.ElasticsearchException) =>
        // Extract error details from Elasticsearch exception — including the rootCause /
        // causedBy detail, without which a search failure reads "all shards failed" (#224)
        val statusCode = Option(ex.status()).map(_.intValue())
        val message = elasticsearchErrorMessage(operation, ex)
        logger.warn(s"$message$indexStr")

        ElasticResult.failure(
          ElasticError(
            message = message,
            cause = Some(ex),
            statusCode = statusCode,
            operation = Some(operation)
          )
        )
      case Failure(ex: java.io.IOException) =>
        ex match {
          case refusal: org.elasticsearch.client.ResponseException =>
            // Elasticsearch answered: no trace
            logger.warn(s"$operation was refused$indexStr: ${refusal.getMessage}")
          case _ =>
            logger
              .error(s"IO exception during operation '$operation'$indexStr: ${ex.getMessage}", ex)
        }
        ElasticResult.failure(
          ElasticError(
            message = s"IO error during $operation: ${ex.getMessage}",
            cause = Some(ex),
            statusCode = None,
            operation = Some(operation)
          )
        )
      case Failure(ex) =>
        logger.error(s"Exception during operation '$operation'$indexStr: ${ex.getMessage}", ex)
        ElasticResult.failure(
          ElasticError(
            message = s"Exception during $operation: ${ex.getMessage}",
            cause = Some(ex),
            statusCode = None,
            operation = Some(operation)
          )
        )
    }

    // ✅ Apply transformation
    elasticResult.flatMap { result =>
      Try(transformer(result)) match {
        case Success(transformed) =>
          logger.debug(s"Operation '$operation'$indexStr succeeded")
          ElasticResult.success(transformed)
        case Failure(ex) =>
          logger.error(s"Transformation failed for operation '$operation'$indexStr", ex)
          ElasticResult.failure(
            ElasticError(
              message = s"Failed to transform result: ${ex.getMessage}",
              cause = Some(ex),
              statusCode = Some(500),
              operation = Some(operation)
            )
          )
      }
    }
  }

  /** Simplified variant for operations returning Boolean values (acknowledged).
    *
    * @param operation
    *   name of the operation
    * @param index
    *   index concerned (optional)
    * @param retryable
    *   true if retryable
    * @param action
    *   function executing the action
    * @param acknowledgedExtractor
    *   function to extract the acknowledged status
    * @return
    *   ElasticResult[Boolean]
    */
  private[client] def executeJavaBooleanAction[Resp](
    operation: String,
    index: Option[String] = None,
    retryable: Boolean = true
  )(
    action: => Resp
  )(
    acknowledgedExtractor: Resp => Boolean
  ): ElasticResult[Boolean] = {
    executeJavaAction[Resp, Boolean](operation, index, retryable)(action)(acknowledgedExtractor)
  }

  /** `PUT <endpoint>` by the low-level client: the JSON `body` goes as it is, where a typed request
    * rebuilds it from the fields it reads and drops its nulls, which reset a setting.
    *
    * @param acknowledged
    *   reads the answer
    */
  private[client] def executeJavaPutAction(
    operation: String,
    index: String,
    endpoint: String,
    body: String
  )(acknowledged: JsonNode => Boolean): ElasticResult[Boolean] =
    executeJavaLowLevelAction[Boolean](operation, Some(index), retryable = false) {
      val request = new org.elasticsearch.client.Request("PUT", endpoint)
      request.setJsonEntity(body)
      request
    }(acknowledged)

  /** `request` by the low-level client, its JSON answer given to `read` as it is: a typed one
    * refuses an answer that holds a value it types otherwise.
    */
  private[client] def executeJavaLowLevelAction[T](
    operation: String,
    index: Option[String] = None,
    retryable: Boolean = true
  )(request: => org.elasticsearch.client.Request)(read: JsonNode => T): ElasticResult[T] =
    executeJavaAction[org.elasticsearch.client.Response, T](operation, index, retryable)(
      apply()._transport() match {
        case transport: co.elastic.clients.transport.rest_client.RestClientTransport =>
          transport.restClient().performRequest(request)
        case other =>
          throw new IllegalStateException(s"no low-level client in ${other.getClass.getName}")
      }
    )(response => read(JacksonConfig.objectMapper.readTree(response.getEntity.getContent))) match {
      // a refusal comes as the low-level client's exception: its status is read from it
      case ElasticFailure(error) =>
        ElasticFailure(
          error.copy(statusCode = error.statusCode.orElse(error.cause.flatMap(statusOf)))
        )
      case success => success
    }

  private[client] def holdsNull(node: JsonNode): Boolean =
    node.isNull || node.elements().asScala.exists(holdsNull)

  //format:off
  /** Variant to execute an action and extract a specific field from the response.
    *
    * @tparam Resp
    *   type of the response
    * @tparam T
    *   type of the final result
    * @param operation
    *   name of the operation
    * @param index
    *   index concerned (optional)
    * @param retryable
    *   true if retryable
    * @param action
    *   function executing the action
    * @param extractor
    *   function extracting T from the response
    * @return
    *   ElasticResult[T]
    *
    * @example
    * {{{
    * executeJavaWithExtractor[CountResponse, Long](
    *   operation = "countDocuments",
    *   index = Some("my-index")
    * )(
    *   action = apply().count(builder => builder.index("my-index"))
    * )(
    *   extractor = resp => resp.count()
    * )
    * }}}
    */
  //format:on
  private[client] def executeJavaWithExtractor[Resp, T](
    operation: String,
    index: Option[String] = None,
    retryable: Boolean = true
  )(
    action: => Resp
  )(
    extractor: Resp => T
  ): ElasticResult[T] = {
    executeJavaAction[Resp, T](operation, index, retryable)(action)(extractor)
  }

  //format:off
  /** Asynchronous variant to execute a Java Client action. Note: The Java Client doesn't have
    * native async support, so we wrap in Future.
    *
    * @tparam Resp
    *   type of the response
    * @tparam T
    *   type of the desired final result
    * @param operation
    *   name of the operation
    * @param index
    *   relevant index (optional)
    * @param retryable
    *   true if retryable
    * @param action
    *   function executing the action
    * @param transformer
    *   function transforming the response into T
    * @return
    *   Future of [ElasticResult[T]
    *
    * @example
    * {{{
    * executeAsyncJavaAction[IndexResponse, String](
    *   operation = "indexDocument",
    *   index = Some("my-index")
    * )(
    *   action = apply().index(builder => builder.index("my-index").document(doc))
    * )(
    *   transformer = resp => resp.id()
    * )
    * }}}
    */
  //format:on
  private[client] def executeAsyncJavaAction[Resp, T](
    operation: String,
    index: Option[String] = None,
    retryable: Boolean = true
  )(
    action: => Resp
  )(
    transformer: Resp => T
  )(implicit ec: scala.concurrent.ExecutionContext): scala.concurrent.Future[ElasticResult[T]] = {
    val indexStr = index.map(i => s" on index '$i'").getOrElse("")
    logger.debug(s"Executing operation '$operation'$indexStr asynchronously")

    scala.concurrent.Future {
      executeJavaAction[Resp, T](operation, index, retryable)(action)(transformer)
    }
  }

  /** Simplified asynchronous variant for operations returning Boolean values.
    *
    * @param operation
    *   name of the operation
    * @param index
    *   index concerned (optional)
    * @param retryable
    *   true if retryable
    * @param action
    *   function executing the action
    * @param acknowledgedExtractor
    *   function to extract the acknowledged status
    * @return
    *   Future of ElasticResult[Boolean]
    */
  private[client] def executeAsyncJavaBooleanAction[Resp](
    operation: String,
    index: Option[String] = None,
    retryable: Boolean = true
  )(
    action: => Resp
  )(
    acknowledgedExtractor: Resp => Boolean
  )(implicit
    ec: scala.concurrent.ExecutionContext
  ): scala.concurrent.Future[ElasticResult[Boolean]] = {
    executeAsyncJavaAction[Resp, Boolean](operation, index, retryable)(action)(
      acknowledgedExtractor
    )
  }

  /** @see
    *   [[app.softnetwork.elastic.client.ElasticClientHelpers.statusOf]]
    *
    * `co.elastic.clients.elasticsearch._types.ElasticsearchException` is a `RuntimeException`
    * exposing `int status()`; `co.elastic.clients.transport.TransportException` is an `IOException`
    * exposing `int statusCode()`. Both verified against elasticsearch-java v8.18.3 / v9.0.3.
    * `org.elasticsearch.client.ResponseException` (low-level REST client, on this module's
    * classpath via `elasticsearch-rest-client`) can surface for responses the java client cannot
    * decode.
    *
    * `TransportException.statusCode()` is `return response.statusCode()` over a field that is never
    * null-checked, so it is read through `Try` — an extractor must never throw (see
    * `statusOrServerError`). `ResponseException` is read the same way: `getResponse` may be null
    * and `getStatusLine` is not null-checked either.
    *
    * Both java-client accessors return a PRIMITIVE `int`, so an absent status surfaces as `0`
    * rather than null. `0` is not an HTTP status — `filter(_ > 0)` turns it back into "unknown",
    * which the async flattening sites then render as 500. Emitting `Some(0)` would defeat
    * `isNotFound` and every `IF EXISTS` check, i.e. reintroduce the very bug this fixes. The Jest
    * client uses the same `case 0 => None` convention.
    */
  override private[client] def statusOf(t: Throwable): Option[Int] =
    unwrapThrowable(t) match {
      case ex: co.elastic.clients.elasticsearch._types.ElasticsearchException =>
        Some(ex.status()).filter(_ > 0)
      case ex: co.elastic.clients.transport.TransportException =>
        Try(ex.statusCode()).toOption.filter(_ > 0)
      case ex: org.elasticsearch.client.ResponseException =>
        Try(ex.getResponse.getStatusLine.getStatusCode).toOption.filter(_ > 0)
      case ex: JavaClientHelpers.SearchPageFailure => ex.error.statusCode
      case other                                   => super.statusOf(other)
    }

  /** The failure of a search page Elasticsearch rejected with a 4xx (408 / 429 excepted): a
    * [[JavaClientHelpers.SearchPageFailure]] with that status and [[elasticsearchErrorMessage]].
    * Any other failure is returned as it is, so its retry behaviour is unchanged.
    */
  private[client] def searchPageFailure(t: Throwable): Throwable =
    unwrapThrowable(t) match {
      case ex: co.elastic.clients.elasticsearch._types.ElasticsearchException
          if statusOf(ex).exists(s => s >= 400 && s < 500 && s != 408 && s != 429) =>
        new JavaClientHelpers.SearchPageFailure(
          ElasticError(
            message = elasticsearchErrorMessage("search", ex),
            cause = Some(ex),
            statusCode = statusOf(ex),
            operation = Some("search")
          )
        )
      case _ => t
    }

  /** The failure of a search page Elasticsearch answered with HTTP 200 and failed shards (`None`
    * when no shard failed), by the rule of every search door, core's [[ShardFailures]] (#292):
    *   - a 4xx (every failure is the caller's): a [[JavaClientHelpers.SearchPageFailure]], `<door>:
    *     n of m shards failed: ...`, with that status;
    *   - otherwise the door's own exception, `otherwise`, with its text as before.
    */
  private[client] def failedShardsPage(
    door: String,
    shards: co.elastic.clients.elasticsearch._types.ShardStatistics
  )(otherwise: String => Exception): Option[Exception] =
    Option(shards).filter(s => Option(s.failed()).exists(_.intValue() > 0)).map { s =>
      Try(
        JacksonConfig.objectMapper.createObjectNode().set[JsonNode]("_shards", convertToTree(s))
      ).toOption
        .flatMap(ShardFailures.of)
        .map(_.toError)
        .filter(_.statusCode.exists(status => status >= 400 && status < 500)) match {
        case Some(error) =>
          new JavaClientHelpers.SearchPageFailure(
            error.copy(message = s"$door: ${error.message}", operation = Some("search"))
          )
        case None =>
          val failures = Option(s.failures()).map(_.asScala.toList).getOrElse(Nil)
          val reasons =
            if (failures.nonEmpty) failures.map(_.reason()).mkString("; ")
            else "Unknown shard failure"
          otherwise(s"$door: $reasons")
      }
    }
}

object JavaClientHelpers {

  /** A search page that failed for good, with its `ElasticError`: the twin of the ES 6 / ES 7 REST
    * carrier. An `Exception`, as the page's failure always was, and not an `IOException`, so no
    * retry takes it.
    */
  final class SearchPageFailure(val error: ElasticError)
      extends RuntimeException(error.message, error.cause.orNull)
}
