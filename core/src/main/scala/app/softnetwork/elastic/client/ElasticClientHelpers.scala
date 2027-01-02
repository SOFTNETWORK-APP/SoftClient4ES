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

import app.softnetwork.elastic.client.result.{ElasticError, ElasticFailure}
import app.softnetwork.elastic.sql.UnreadablePattern
import org.slf4j.Logger

import scala.language.reflectiveCalls
import scala.util.control.NonFatal
import scala.util.{Failure, Success, Try}

/** The index-name rules `ElasticClientHelpers.validateIndexName` enforces.
  *
  * They live in a companion OBJECT, not on the trait, for the reason `unwrapThrowable` spells out
  * below: a `val` in a Scala 2 trait is emitted as a field plus an initializer on the interface,
  * which every already-compiled implementor would have to provide. Nothing about a table of
  * forbidden characters needs to cost a binary incompatibility.
  */
object ElasticClientHelpers {

  /** Characters Elasticsearch forbids in an index name. This order is the one the message uses when
    * it lists what is NOT allowed; the characters it found in the offending name are listed in the
    * order they occur there.
    *
    * The backslash is FIRST and is not an afterthought: the pre-0.23.0 message enumerated `/, *, ?,
    * ", <, >, |, space, comma, #` while the regex it guarded also rejected `\`, so a Windows-style
    * path used as an index name was refused by a message that did not name the character
    * responsible.
    */
  val forbiddenIndexNameChars: Seq[Char] =
    Seq('\\', '/', '*', '?', '"', '<', '>', '|', ' ', ',', '#')

  /** `*` is a wildcard in an index PATTERN, so a pattern may legitimately carry it. `?` stays
    * forbidden, exactly as the two pre-0.23.0 regexes had it — this pair reproduces their
    * difference and nothing more. Allowing `?` would be a widening with its own blast radius,
    * decided on its own evidence.
    */
  val forbiddenIndexPatternChars: Seq[Char] = forbiddenIndexNameChars.filterNot(_ == '*')

  /** Spells a character the way the message lists it — the two whose glyph is unreadable in prose
    * get their names.
    */
  private[client] def renderChar(c: Char): String = c match {
    case ' '   => "space"
    case ','   => "comma"
    case other => other.toString
  }
}

trait ElasticClientHelpers {

  import ElasticClientHelpers._

  protected def logger: Logger

  /** Validate the name of an index. Elasticsearch rules:
    *   - Not empty
    *   - Lowercase only
    *   - No characters: \, /, *, ?, ", <, >, |, space, comma, #
    *   - No colon (:) except for system indexes
    *   - Does not start with -, _, +
    *   - Is not . or ..
    *   - Max length 255 characters
    *
    * 🔴 **Every violated rule is reported, in one message, and the forbidden-character rule is
    * reported FIRST.** Until 0.23.0 each rule returned early, in an order that put the lowercase
    * test ahead of the character test — so a name carrying BOTH an uppercase letter and a forbidden
    * character was refused as *"Index name must be lowercase"* and the character was never named.
    * Tableau's MySQL connection-capability probe issues exactly that shape, a backtick-quoted name
    * beginning `#Tableau_`, which made the engine's own answer to the probe read as a complaint
    * about casing for a name whose `#` keeps it illegal however it is cased.
    *
    * Reporting ALL of them rather than reordering is deliberate: a reorder only swaps which single
    * reason wins, so the next name carrying a space AND an uppercase letter reproduces the defect
    * with different characters. Of the rules that CAN co-occur, the character rule is listed first
    * because it is the specific one — it names a character — and the generic shape rules follow;
    * but no rule can hide another. (The `.` / `..` rule is tested first only because it can never
    * co-occur: neither spelling carries a forbidden character, a leading `-`/`_`/`+`, an uppercase
    * letter, or 256 characters.)
    *
    * A name violating exactly one rule keeps its pre-0.23.0 message verbatim, except that the
    * character rule now names the characters actually found.
    *
    * @param index
    *   name of the index to validate
    * @param pattern
    *   true when the name is an index PATTERN, where `*` is a legal wildcard
    * @return
    *   Some(ElasticError) if invalid, None if valid
    */
  protected def validateIndexName(index: String, pattern: Boolean = false): Option[ElasticError] = {
    def invalid(message: String): Option[ElasticError] =
      Some(
        ElasticError(
          message = message,
          cause = None,
          statusCode = Some(400),
          operation = Some("validateIndexName")
        )
      )

    // Kept as a standalone early return: with no name there is nothing for the other rules to
    // report on, and listing them would only bury the one fact that matters.
    if (index == null || index.trim.isEmpty) {
      return invalid("Index name cannot be empty")
    }

    val trimmed = index.trim

    // ✅ Elasticsearch rules
    val violations = List.newBuilder[String]

    if (trimmed == "." || trimmed == "..") {
      violations += "Index name cannot be '.' or '..'"
    }

    val forbidden = if (pattern) forbiddenIndexPatternChars else forbiddenIndexNameChars
    val offending = trimmed.distinct.filter(forbidden.contains)
    if (offending.nonEmpty) {
      violations += s"Index name contains invalid characters: ${offending
        .map(renderChar)
        .mkString(", ")} (not allowed: ${forbidden.map(renderChar).mkString(", ")})"
    }

    if (trimmed.startsWith("-") || trimmed.startsWith("_") || trimmed.startsWith("+")) {
      violations += "Index name cannot start with '-', '_', or '+'"
    }

    if (trimmed != trimmed.toLowerCase) {
      violations += "Index name must be lowercase"
    }

    if (trimmed.length > 255) {
      violations += s"Index name is too long (max 255 characters): ${trimmed.length}"
    }

    violations.result() match {
      case Nil     => None // Valid
      case reasons => invalid(reasons.mkString("; "))
    }
  }

  /** Validate the JSON.
    * @param operation
    *   name of the operation
    * @param jsonString
    *   the JSON to validate
    * @return
    *   Some(ElasticError) if invalid, None if valid
    */
  protected def validateJson(
    operation: String = "validateJson",
    jsonString: String
  ): Option[ElasticError] = {
    if (jsonString == null || jsonString.trim.isEmpty) {
      return Some(
        ElasticError(
          message = "Settings cannot be empty",
          cause = None,
          statusCode = Some(400),
          operation = Some(operation)
        )
      )
    }

    val trimmed = jsonString.trim
    if (trimmed.contains("//") || trimmed.contains("/*")) {
      return Some(
        ElasticError(
          message = "Invalid JSON: Comments are not allowed in JSON",
          cause = None,
          statusCode = Some(400),
          operation = Some(operation)
        )
      )
    }

    // ✅ Basic JSON validation
    Try {
      import org.json4s.jackson.JsonMethods._
      parse(jsonString)
    } match {
      case Success(_) => None // Valid
      case Failure(ex) =>
        Some(
          ElasticError(
            message = s"Invalid JSON: ${ex.getMessage}",
            cause = Some(ex),
            statusCode = Some(400),
            operation = Some(operation)
          )
        )
    }
  }

  /** Validate the JSON settings.
    * @param settings
    *   settings in JSON format
    * @return
    *   Some(ElasticError) if invalid, None if valid
    */
  protected def validateJsonSettings(settings: String): Option[ElasticError] = {
    validateJson("validateJsonSettings", settings)
  }

  /** Validate the JSON mappings.
    * @param mappings
    *   mappings in JSON format
    * @return
    *   Some(ElasticError) if invalid, None if valid
    */
  protected def validateJsonMappings(mappings: String): Option[ElasticError] = {
    validateJson("validateJsonMappings", mappings)
  }

  /** Validate the JSON pipeline definition.
    * @param pipelineDefinition
    *   pipeline definition in JSON format
    * @return
    *   Some(ElasticError) if invalid, None if valid
    */
  protected def validateJsonPipeline(pipelineDefinition: String): Option[ElasticError] = {
    validateJson("validateJsonPipeline", pipelineDefinition)
  }

  /** Validate the alias name. Aliases follow the same rules as indexes.
    * @param alias
    *   alias name to validate
    * @return
    *   Some(ElasticError) if invalid, None if valid
    */
  protected def validateAliasName(alias: String): Option[ElasticError] = {
    // ✅ Aliases follow the same rules as indexes
    validateIndexName(alias) match {
      case Some(error) =>
        Some(
          error.copy(
            operation = Some("validateAliasName"),
            message = error.message.replaceAll("Index", "Alias")
          )
        )
      case None => None
    }
  }

  /** Validate the pipeline name. Pipelines do not follow the same rules as indexes. only
    * alphanumeric characters, points (.), underscores (_), hyphens (-) and at-signs (@) are allowed
    * @param pipelineName
    *   pipeline name to validate
    * @return
    *   Some(ElasticError) if invalid, None if valid
    */
  protected def validatePipelineName(pipelineName: String): Option[ElasticError] = {
    if (pipelineName == null || pipelineName.trim.isEmpty) {
      return Some(
        ElasticError(
          message = "Pipeline name cannot be empty",
          cause = None,
          statusCode = Some(400),
          operation = Some("validatePipelineName")
        )
      )
    }

    val trimmed = pipelineName.trim

    val pattern = "^[a-zA-Z0-9._\\-@]+$".r

    if (!pattern.pattern.matcher(trimmed).matches()) {
      return Some(
        ElasticError(
          message =
            "Pipeline name contains invalid characters: only alphanumeric characters, points (.), underscores (_), hyphens (-) and at-signs (@) are allowed",
          cause = None,
          statusCode = Some(400),
          operation = Some("validatePipelineName")
        )
      )
    }

    None
  }

  /** Validate the template name. Index templates follow the same rules as indexes:
    *   - Not empty
    *   - Lowercase only
    *   - No characters: \, /, *, ?, ", <, >, |, space, comma, #
    *   - No colon (:)
    *   - Does not start with -, _, +
    *   - Is not . or ..
    *   - Max length 255 characters
    *   - Can contain wildcards (* and ?) in index_patterns but not in the template name itself
    *
    * @param templateName
    *   name of the template to validate
    * @return
    *   Some(ElasticError) if invalid, None if valid
    */
  protected def validateTemplateName(templateName: String): Option[ElasticError] = {
    validateIndexName(templateName) match {
      case Some(error) =>
        Some(
          error.copy(
            operation = Some("validateTemplateName"),
            message = error.message.replaceAll("Index", "Template")
          )
        )
      case None => None
    }
  }

  /** Validate composable template JSON definition (ES 7.8+) */
  protected def validateJsonComposableTemplate(
    templateDefinition: String
  ): Option[result.ElasticError] = {
    if (templateDefinition == null || templateDefinition.trim.isEmpty) {
      return Some(
        result.ElasticError(
          message = "Template definition cannot be null or empty",
          statusCode = Some(400),
          operation = Some("validateJsonComposableTemplate")
        )
      )
    }

    try {
      import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
      import com.fasterxml.jackson.databind.node.ObjectNode

      val mapper = new ObjectMapper()
      val rootNode: JsonNode = mapper.readTree(templateDefinition)

      if (!rootNode.isObject) {
        return Some(
          result.ElasticError(
            message = "Template definition must be a JSON object",
            statusCode = Some(400),
            operation = Some("validateJsonComposableTemplate")
          )
        )
      }

      val objectNode = rootNode.asInstanceOf[ObjectNode]

      // Composable templates require 'index_patterns'
      if (!objectNode.has("index_patterns")) {
        return Some(
          result.ElasticError(
            message = "Composable template must contain 'index_patterns' field",
            statusCode = Some(400),
            operation = Some("validateJsonComposableTemplate")
          )
        )
      }

      val indexPatternsNode = objectNode.get("index_patterns")
      if (!indexPatternsNode.isArray || indexPatternsNode.size() == 0) {
        return Some(
          result.ElasticError(
            message = "'index_patterns' must be a non-empty array",
            statusCode = Some(400),
            operation = Some("validateJsonComposableTemplate")
          )
        )
      }

      // Valid fields for composable templates
      val validFields = Set(
        "index_patterns",
        "template", // Contains settings, mappings, aliases
        "priority", // Replaces 'order'
        "version",
        "composed_of", // Component templates
        "_meta",
        "data_stream", // For data streams
        "allow_auto_create"
      )

      import scala.jdk.CollectionConverters._
      val templateFields = objectNode.fieldNames().asScala.toSet
      val invalidFields = templateFields -- validFields

      if (invalidFields.nonEmpty) {
        logger.warn(
          s"⚠️ Composable template contains potentially invalid fields: ${invalidFields.mkString(", ")}"
        )
      }

      None

    } catch {
      case e: com.fasterxml.jackson.core.JsonParseException =>
        Some(
          result.ElasticError(
            message = s"Invalid JSON syntax: ${e.getMessage}",
            statusCode = Some(400),
            operation = Some("validateJsonComposableTemplate"),
            cause = Some(e)
          )
        )
      case e: Exception =>
        Some(
          result.ElasticError(
            message = s"Invalid composable template definition: ${e.getMessage}",
            statusCode = Some(400),
            operation = Some("validateJsonComposableTemplate"),
            cause = Some(e)
          )
        )
    }
  }

  /** Validate legacy template JSON definition (ES < 7.8) */
  protected def validateJsonLegacyTemplate(
    templateDefinition: String
  ): Option[result.ElasticError] = {
    if (templateDefinition == null || templateDefinition.trim.isEmpty) {
      return Some(
        result.ElasticError(
          message = "Template definition cannot be null or empty",
          statusCode = Some(400),
          operation = Some("validateJsonLegacyTemplate")
        )
      )
    }

    try {
      import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
      import com.fasterxml.jackson.databind.node.ObjectNode

      val mapper = new ObjectMapper()
      val rootNode: JsonNode = mapper.readTree(templateDefinition)

      if (!rootNode.isObject) {
        return Some(
          result.ElasticError(
            message = "Template definition must be a JSON object",
            statusCode = Some(400),
            operation = Some("validateJsonLegacyTemplate")
          )
        )
      }

      val objectNode = rootNode.asInstanceOf[ObjectNode]

      // Legacy templates require 'index_patterns' or 'template'
      if (!objectNode.has("index_patterns") && !objectNode.has("template")) {
        return Some(
          result.ElasticError(
            message = "Legacy template must contain 'index_patterns' or 'template' field",
            statusCode = Some(400),
            operation = Some("validateJsonLegacyTemplate")
          )
        )
      }

      // Valid fields for legacy templates
      val validFields = Set(
        "index_patterns",
        "template", // Old name for index_patterns
        "settings",
        "mappings",
        "aliases",
        "order",
        "version",
        "_meta"
      )

      import scala.jdk.CollectionConverters._
      val templateFields = objectNode.fieldNames().asScala.toSet
      val invalidFields = templateFields -- validFields

      if (invalidFields.nonEmpty) {
        logger.warn(
          s"⚠️ Legacy template contains potentially invalid fields: ${invalidFields.mkString(", ")}"
        )
      }

      None

    } catch {
      case e: com.fasterxml.jackson.core.JsonParseException =>
        Some(
          result.ElasticError(
            message = s"Invalid JSON syntax: ${e.getMessage}",
            statusCode = Some(400),
            operation = Some("validateJsonLegacyTemplate"),
            cause = Some(e)
          )
        )
      case e: Exception =>
        Some(
          result.ElasticError(
            message = s"Invalid legacy template definition: ${e.getMessage}",
            statusCode = Some(400),
            operation = Some("validateJsonLegacyTemplate"),
            cause = Some(e)
          )
        )
    }
  }

  /** Logger une erreur avec le niveau approprié selon le status code. */
  protected def logError(
    operation: String,
    indexStr: String,
    error: ElasticError
  ): Unit = {
    error.statusCode match {
      case Some(404) =>
        // 404 n'est pas forcément une erreur (ex: indexExists)
        logger.debug(s"Operation '$operation'$indexStr: ${error.message}")

      case Some(status) if status >= 500 =>
        // Server error
        logger.error(s"Server error during '$operation'$indexStr: ${error.message}")

      case Some(status) if status >= 400 =>
        // Client error
        logger.warn(s"Client error during '$operation'$indexStr: ${error.message}")

      case _ =>
        logger.error(s"Operation '$operation'$indexStr failed: ${error.message}")
    }
  }

  // ========================================================================
  // HTTP STATUS EXTRACTION (SoftClient4ES#184)
  // ========================================================================

  /** Strip the asynchronous plumbing wrappers a throwable may have acquired on its way out of a
    * `CompletableFuture` / `Future` before its HTTP status can be read.
    *
    * `CompletableFuture` wraps an upstream failure in a `CompletionException` when it crosses a
    * dependent stage, and `Future`/`Await` surfaces `ExecutionException`; neither carries a status
    * of its own. Unwrapping is a no-op when the wrapper is absent, so it is applied unconditionally
    * rather than guessed per client library.
    *
    * Iterative, with BOTH a self-cause guard and a depth cap. The self-cause guard alone only
    * covers a 1-cycle; a 2-object cycle (`a.getCause == b`, `b.getCause == a`) would otherwise
    * recurse until `StackOverflowError` — which is a `VirtualMachineError`, so neither `NonFatal`
    * nor [[statusOrServerError]] catches it, and the caller's `Promise` would never complete. The
    * cap makes the method total by construction instead of by assumption; Elasticsearch's own
    * `ExceptionsHelper.unwrapCause` bails out at 10 levels for the same reason.
    */
  private[client] final def unwrapThrowable(t: Throwable): Throwable = {
    // Deliberately a method-LOCAL val, not a trait member: a `val` in a trait is emitted as a
    // field plus an initializer setter on the interface, which every already-compiled implementor
    // would have to provide — an `AbstractMethodError` at construction time and a binary
    // incompatibility that AD-10 promises this change does not introduce. Real wrapper chains are
    // 1-2 deep; the cap exists purely so a pathological cause cycle terminates.
    val depthLimit = 16
    var current = t
    var depth = 0
    var continue = true
    while (continue && depth < depthLimit) {
      val cause = current.getCause
      val isWrapper = current.isInstanceOf[java.util.concurrent.CompletionException] ||
        current.isInstanceOf[java.util.concurrent.ExecutionException]
      if (isWrapper && (cause ne null) && (cause ne current)) {
        current = cause
        depth += 1
      } else {
        continue = false
      }
    }
    current
  }

  /** Best-effort HTTP status of a throwable raised by the underlying Elasticsearch client.
    *
    * The core default understands only the framework's own status-bearing throwables
    * (`ElasticError` / `ElasticFailure`, and `UnreadablePattern`, by which the translation of a
    * statement refuses it: 400). Each client module overrides this with the exception types of its
    * own client library — see `JavaClientHelpers` (ES 8/9) and `RestHighLevelClientHelpers` (ES
    * 6/7). ES 6 Jest throws no status-bearing exception of its own (its HTTP status is only on
    * `JestResult.getResponseCode`), so `JestClientHelpers` reads only the status its own failed
    * scroll pages keep.
    *
    * `None` means "no HTTP status could be determined" — it is NOT a synonym for 500 and must never
    * be read as "not found". Callers that need a status pick their own fallback; the asynchronous
    * flattening sites in core use [[statusOrServerError]].
    *
    * Overrides MUST unwrap first (`unwrapThrowable`), MUST delegate their fallthrough to
    * `super.statusOf(t)` so the framework throwables keep working, and MUST NOT throw — some
    * client-library accessors dereference a nullable field (`TransportException.statusCode()` is
    * `return response.statusCode()` with no null check). [[statusOrServerError]] absorbs a throwing
    * override as a last line of defence, but an override that needs the guard is a bug in the
    * override.
    */
  private[client] def statusOf(t: Throwable): Option[Int] =
    unwrapThrowable(t) match {
      case f: ElasticFailure    => f.elasticError.statusCode
      case e: ElasticError      => e.statusCode
      case _: UnreadablePattern => Some(400)
      case _                    => None
    }

  /** [[statusOf]] with the "internal server error" fallback used by the asynchronous flattening
    * sites, where an `ElasticError` must be produced and some status has to be chosen.
    *
    * TOTAL BY CONSTRUCTION — it never throws. This is not defensive decoration: every caller runs
    * inside a `Future.onComplete` callback, and a throw there is swallowed by the
    * `ExecutionContext` reporter *without completing the promise*, so `getAsync` would return a
    * `Future` that never completes and the REPL would hang instead of reporting a 500.
    *
    * `LinkageError` is caught alongside `NonFatal` on purpose. `scala.util.control.NonFatal` does
    * NOT cover it, yet `NoClassDefFoundError` is a real, observed failure mode in this repo
    * (SoftClient4ES#168): an override's type test — e.g. `case ex:
    * org.elasticsearch.client.ResponseException` in `JavaClientHelpers` — has to resolve that class
    * at runtime, and a shaded or ProGuarded fat jar can have removed it. Letting it escape would
    * produce exactly the hang this method exists to prevent. `OutOfMemoryError` and the other
    * `VirtualMachineError`s still propagate: the JVM is already lost, and swallowing them would
    * hide it.
    */
  private[client] final def statusOrServerError(t: Throwable): Option[Int] =
    Some(
      try statusOf(t).getOrElse(500)
      catch {
        case NonFatal(_)     => 500
        case _: LinkageError => 500
      }
    )

}
