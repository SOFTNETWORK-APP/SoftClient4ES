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

import app.softnetwork.elastic.client.{mapper, ElasticClientHelpers, ShardFailures}
import app.softnetwork.elastic.client.result.{ElasticError, ElasticResult}
import io.searchbox.action.{AbstractAction, Action}
import io.searchbox.client.JestResult

import scala.concurrent.Promise
import scala.reflect.ClassTag
import scala.util.control.NonFatal
import scala.util.{Failure, Success, Try}

trait JestClientHelpers extends ElasticClientHelpers { _: JestClientCompanion =>

  /** `Try` with `LinkageError` folded in.
    *
    * `scala.util.control.NonFatal` — and therefore `Try` — does NOT cover `LinkageError`, yet
    * `NoClassDefFoundError` is an observed failure mode in this repo (SoftClient4ES#168: the es6
    * closure loses `org/apache/logging/log4j/LogManager`). Letting it escape would defeat the whole
    * point of routing an action through a wrapper that returns failures as values. The other
    * `VirtualMachineError`s still propagate: the JVM is already lost and swallowing them hides it.
    */
  private[client] final def tryAction[T](action: => T): Try[T] =
    try Success(action)
    catch {
      case NonFatal(ex)     => Failure(ex)
      case ex: LinkageError => Failure(ex)
    }

  /** @see
    *   [[app.softnetwork.elastic.client.ElasticClientHelpers.statusOf]]
    *
    * Jest throws no status-bearing exception of its own: the status is on `JestResult` only. This
    * reads the one this module keeps when it fails a page Elasticsearch answered with an error
    * ([[pageFailure]]).
    */
  override private[client] def statusOf(t: Throwable): Option[Int] =
    unwrapThrowable(t) match {
      case ex: JestClientHelpers.PageFailure       => Some(ex.status)
      case ex: JestClientHelpers.SearchPageFailure => ex.error.statusCode
      case other                                   => super.statusOf(other)
    }

  /** What a result that did not succeed says: the text its action gives it, and, where that text is
    * the HTTP phrase alone (pipelines, templates, watchers), the reasons Elasticsearch gives.
    */
  private[client] def errorMessageOf(result: JestResult): String = {
    val said = Option(result.getErrorMessage).filter(_.nonEmpty).getOrElse("Unknown error")
    // the text of an action may be the JSON of the error, its reasons escaped
    def isSaid(reason: String): Boolean =
      said.contains(reason) ||
      said.contains(mapper.writeValueAsString(reason).drop(1).dropRight(1))
    def reasons(cause: com.fasterxml.jackson.databind.JsonNode, depth: Int): List[String] =
      if (!cause.isObject || depth == 0) Nil
      else {
        val parts =
          List(cause.path("type"), cause.path("reason")).filter(_.isTextual).map(_.asText())
        val given = if (parts.lastOption.exists(isSaid)) "" else parts.mkString(": ")
        given :: reasons(cause.path("caused_by"), depth - 1)
      }
    val given = Option(result.getJsonString)
      .flatMap(json => tryAction(mapper.readTree(json)).toOption)
      .filter(_ != null)
      .toList
      .flatMap(body => reasons(body.path("error"), depth = 10))
      .filter(_.nonEmpty)
      .distinct
    (said :: given).mkString(", caused by ")
  }

  /** The failure of a page whose `JestResult` did not succeed. It stays an `IOException`, so the
    * retry policy is unchanged, and it keeps the HTTP status when Elasticsearch answered a 4xx or a
    * 5xx (`0` means no HTTP response).
    */
  private[client] def pageFailure(what: String, result: JestResult): java.io.IOException = {
    val message = s"$what: ${result.getErrorMessage}"
    val status = result.getResponseCode
    if (status >= 400 && status <= 599) new JestClientHelpers.PageFailure(message, status)
    else new java.io.IOException(message)
  }

  /** The failure of a search page Elasticsearch answered with HTTP 200 and failed shards (`None`
    * when no shard failed), by the rule of every search door, core's [[ShardFailures]] (#292):
    *   - a 4xx (every failure is the caller's): a [[JestClientHelpers.SearchPageFailure]] with that
    *     status, not retried, its message `<door>: n of m shards failed: ...`;
    *   - otherwise the door's own exception, `otherwise`, with its text as before.
    */
  private[client] def failedShardsPage(door: String, tree: com.fasterxml.jackson.databind.JsonNode)(
    otherwise: String => Exception
  ): Option[Exception] =
    ShardFailures.of(tree).map { failures =>
      val error = failures.toError
      if (error.statusCode.exists(status => status >= 400 && status < 500))
        new JestClientHelpers.SearchPageFailure(
          error.copy(message = s"$door: ${error.message}", operation = Some("search"))
        )
      else otherwise(s"$door: ${failures.reasons}")
    }

  // ========================================================================
  // GENERIC METHODS FOR EXECUTIVE JEST ACTIONS
  // ========================================================================

  //format:off
  /** Execute a Jest action with a generic transformation of the result. This generic method allows
    * you to execute any Jest action and transform the result into a type T using a transformation
    * function.
    * @tparam R
    *   type of the Jest result (usually JestResult or a subclass)
    * @tparam T
    *   type of the desired final result
    * @param operation
    *   name of the operation (for logging and error context)
    * @param index
    *   relevant index (optional, for logging)
    * @param retryable
    *   true if the operation can be retried in case of a transient error
    * @param action
    *   function constructing the Jest action to be executed
    * @param transformer
    *   function transforming the JestResult into T
    * @return
    *   ElasticResult[T]
    *
    * @example
    * {{{
    * executeJestAction[JestResult, Boolean](
    *   operation = "createIndex",
    *   index = Some("my-index"),
    *   retryable = false
    * )(
    *   action = new CreateIndex.Builder("my-index").build()
    * )(
    *   transformer = result => result.isSucceeded
    * )
    * }}}
    */
  //format:on
  private[client] def executeJestAction[R <: JestResult: ClassTag, T](
    operation: String,
    index: Option[String] = None,
    retryable: Boolean = true
  )(
    action: => AbstractAction[R]
  )(
    transformer: R => T
  ): ElasticResult[T] = {

    val indexStr = index.map(i => s" on index '$i'").getOrElse("")

    logger.debug(s"Executing operation '$operation'$indexStr")

    // ✅ Execution with exception handling
    val tryResult: Try[R] = tryAction {
      apply().execute(action)
    }

    // ✅ Conversion to ElasticResult[R]
    val elasticResult: ElasticResult[R] = tryResult match {
      case Success(result) =>
        ElasticResult.success(result)

      case Failure(ex) =>
        logger.error(s"Exception during operation '$operation'$indexStr: ${ex.getMessage}", ex)
        ElasticResult.failure(
          ElasticError(
            message = s"Exception during $operation: ${ex.getMessage}",
            cause = Some(ex),
            // The Jest 6.3.1 client exposes the HTTP status only on `JestResult.getResponseCode`
            // (see the non-succeeded branches below); its thrown exceptions are plain IOExceptions
            // with no status. `statusOf` reads only the status this module's own failed pages keep
            // (`pageFailure`), so a thrown exception has none here (SoftClient4ES#184, AD-6).
            statusCode = None,
            operation = Some(operation)
          )
        )
    }

    // ✅ Jest success check and transformation
    elasticResult.flatMap { result =>
      if (result.isSucceeded) {
        // ✅ Success: applying the transformation
        tryAction(transformer(result)) match {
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
      } else {
        // ✅ Failure: extract the error
        val errorMessage = errorMessageOf(result)

        val statusCode = result.getResponseCode match {
          case 0    => None // No HTTP response
          case code => Some(code)
        }

        val error = ElasticError(
          message = errorMessage,
          cause = None,
          statusCode = statusCode,
          operation = Some(operation)
        )

        // ✅ Log according to severity
        logError(operation, indexStr, error)

        ElasticResult.failure(error)
      }
    }
  }

  /** Simplified variant for operations returning Boolean values.
    *
    * @param operation
    *   name of the operation
    * @param index
    *   index concerned (optional)
    * @param retryable
    *   true if retryable
    * @param action
    *   function constructing the Jest action
    * @return
    *   ElasticResult[Boolean]
    */
  private[client] def executeJestBooleanAction[R <: JestResult: ClassTag](
    operation: String,
    index: Option[String] = None,
    retryable: Boolean = true
  )(
    action: => AbstractAction[R]
  ): ElasticResult[Boolean] = {
    executeJestAction[R, Boolean](operation, index, retryable)(action)(_.isSucceeded)
  }

  //format:off
  /** Variant to execute an action and extract a specific field from the JSON.
    * @tparam R
    *   type of the Jest result
    * @tparam T
    *   type of the final result
    * @param operation
    *   name of the operation
    * @param index
    *   index concerned (optional)
    * @param retryable
    *   true if retryable
    * @param action
    *   function constructing the Jest action
    * @param extractor
    *   function extracting T from the JsonObject of the result
    * @return
    *   ElasticResult[T]
    *
    * @example
    * {{{
    * executeJestWithExtractor[JestResult, Int](
    *   operation = "getDocCount",
    *   index = Some("my-index")
    * )(
    *   action = new Count.Builder().addIndex("my-index").build()
    * )(
    *   extractor = json => json.get("count").getAsInt
    * )
    * }}}
    */
  //format:on
  private[client] def executeJestWithExtractor[R <: JestResult: ClassTag, T](
    operation: String,
    index: Option[String] = None,
    retryable: Boolean = true
  )(
    action: => AbstractAction[R]
  )(
    extractor: com.google.gson.JsonObject => T
  ): ElasticResult[T] = {
    executeJestAction[R, T](operation, index, retryable)(action) { result =>
      extractor(result.getJsonObject)
    }
  }

  //format:off
  /** Variant to execute an action and parse the complete JSON.
    * @tparam R
    *   type of the Jest result
    * @tparam T
    *   type of the final result (typically a case class)
    * @param operation
    *   name of the operation
    * @param index
    *   index concerned (optional)
    * @param retryable
    *   true if retryable
    * @param action
    *   function constructing the Jest action
    * @param parser
    *   function parsing the JSON into T (uses json4s or another)
    * @return
    *   ElasticResult[T]
    *
    * @example
    * {{{
    * case class IndexStats(docsCount: Long, storeSize: String)
    *
    * executeJestWithParser[JestResult, IndexStats](
    *   operation = "getIndexStats",
    *   index = Some("my-index")
    * )(
    *   action = new Stats.Builder().addIndex("my-index").build()
    * )(
    *   parser = json => {
    *     implicit val formats = DefaultFormats
    *     parse(json).extract[IndexStats]
    *   }
    * )
    * }}}
    */
  //format:on
  private[client] def executeJestWithParser[R <: JestResult: ClassTag, T](
    operation: String,
    index: Option[String] = None,
    retryable: Boolean = true
  )(
    action: => AbstractAction[R]
  )(
    parser: String => T
  ): ElasticResult[T] = {
    executeJestAction[R, T](operation, index, retryable)(action) { result =>
      parser(result.getJsonString)
    }
  }

  //format:off
  /** Asynchronous variant to execute a Jest action with a generic transformation of the result.
    * @tparam R
    *   type of the Jest result (usually JestResult or a subclass)
    * @tparam T
    *   type of the desired final result
    * @param operation
    *   name of the operation (for logging and error context)
    * @param index
    *   relevant index (optional, for logging)
    * @param retryable
    *   true if the operation can be retried in case of a transient error
    * @param action
    *   function constructing the Jest action to be executed
    * @param transformer
    *   function transforming the JestResult into T
    * @return
    *   Future ElasticResult[T]
    *
    * @example
    * {{{
    * executeAsyncJestAction[JestResult, Boolean](
    *   operation = "createIndex",
    *   index = Some("my-index"),
    *   retryable = false
    * )(
    *   action = new CreateIndex.Builder("my-index").build()
    * )(
    *   transformer = result => result.isSucceeded
    * )
    * }}}
    */
  //format:on
  private[client] def executeAsyncJestAction[R <: JestResult: ClassTag, T](
    operation: String,
    index: Option[String] = None,
    retryable: Boolean = true
  )(
    action: => Action[R]
  )(
    transformer: R => T
  )(implicit ec: scala.concurrent.ExecutionContext): scala.concurrent.Future[ElasticResult[T]] = {
    val indexStr = index.map(i => s" on index '$i'").getOrElse("")

    logger.debug(s"Executing operation '$operation'$indexStr asynchronously")

    val promise: Promise[ElasticResult[T]] = Promise()
    import JestClientResultHandler._
    // Building the client (`apply()`) and submitting the action can throw *synchronously* — a bad
    // scheme/host, or a LinkageError in a shaded jar. Outside a guard that throw escapes before
    // the promise is completed, so the caller's Future never completes and the REPL hangs instead
    // of reporting an error. Same hazard core's `statusOrServerError` documents.
    tryAction(apply().executeAsyncPromise(action)) match {
      case Failure(ex) =>
        logger.error(s"Exception during operation '$operation'$indexStr: ${ex.getMessage}", ex)
        promise.success(
          ElasticResult.failure(
            ElasticError(
              message = s"Exception during $operation: ${ex.getMessage}",
              cause = Some(ex),
              statusCode = None,
              operation = Some(operation)
            )
          )
        )
      case Success(future) =>
        future onComplete {
          case Success(result) =>
            if (result.isSucceeded) {
              logger.debug(s"Operation '$operation'$indexStr succeeded asynchronously")
              // ✅ Success: applying the transformation
              // `tryAction`, not `Try`: a LinkageError here would escape the callback without
              // completing the promise, and the caller's Future would never complete — a hang
              // rather than an error. That is the whole reason this callback exists.
              tryAction(transformer(result)) match {
                case Success(transformed) =>
                  promise.success(ElasticResult.success(transformed))
                case Failure(ex) =>
                  logger.error(s"Transformation failed for operation '$operation'$indexStr", ex)
                  promise.success(
                    ElasticResult.failure(
                      ElasticError(
                        message = s"Failed to transform result: ${ex.getMessage}",
                        cause = Some(ex),
                        statusCode = Some(500),
                        operation = Some(operation)
                      )
                    )
                  )
              }
            } else {
              // ✅ Failure: extract the error
              val errorMessage = errorMessageOf(result)
              val statusCode = result.getResponseCode match {
                case 0    => None // No HTTP response
                case code => Some(code)
              }
              val error = ElasticError(
                message = errorMessage,
                cause = None,
                statusCode = statusCode,
                operation = Some(operation)
              )
              // ✅ Log according to severity
              logError(operation, indexStr, error)
              promise.success(ElasticResult.failure(error))
            }
          case Failure(ex) =>
            logger.error(s"Exception during operation '$operation'$indexStr: ${ex.getMessage}", ex)
            val error = ElasticError(
              message = s"Exception during $operation: ${ex.getMessage}",
              cause = Some(ex),
              // `JestClientResultHandler` turns a non-succeeded `JestResult` into an `ElasticError`
              // carrying its `getResponseCode`, so the status survives the trip through this failed
              // Future — core's default `statusOf` reads it back. A genuine transport failure is a
              // plain IOException with no status and still yields `None`, which is honest and is what
              // AD-5 requires here: Jest 6.3.1 exposes an HTTP status only on `JestResult`, never on a
              // thrown exception, and `statusOf` reads only the status this module's own failed
              // pages keep (`pageFailure`) (SoftClient4ES#184, AD-6). Read through `tryAction`
              // rather than `statusOrServerError` so the `None` is preserved, while still
              // guaranteeing this `onComplete` callback cannot throw before `promise.success` below
              // — a `statusOf` override type-tests against client classes a shaded jar may have
              // removed, and that is a LinkageError, which `Try` does not catch.
              statusCode = tryAction(statusOf(ex)).toOption.flatten,
              operation = Some(operation)
            )
            promise.success(ElasticResult.failure(error))
        }
    }

    promise.future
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
    *   function constructing the Jest action
    * @return
    *   Future ElasticResult[Boolean]
    */
  private[client] def executeAsyncJestBooleanAction[R <: JestResult: ClassTag](
    operation: String,
    index: Option[String] = None,
    retryable: Boolean = true
  )(
    action: => Action[R]
  )(implicit
    ec: scala.concurrent.ExecutionContext
  ): scala.concurrent.Future[ElasticResult[Boolean]] = {
    executeAsyncJestAction[R, Boolean](operation, index, retryable)(action)(_.isSucceeded)
  }
}

object JestClientHelpers {

  /** A page Elasticsearch answered with an error status, with that status. */
  final class PageFailure(message: String, val status: Int) extends java.io.IOException(message)

  /** A search page that failed for good, with the `ElasticError` that describes it: an `Exception`,
    * so every `Exception` arm still handles it, and not an `IOException`, so the retry policy does
    * not take it.
    */
  final class SearchPageFailure(val error: ElasticError)
      extends RuntimeException(error.message, error.cause.orNull)
}
