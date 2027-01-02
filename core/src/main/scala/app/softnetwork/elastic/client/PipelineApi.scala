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

import app.softnetwork.elastic.client.result.{
  ElasticError,
  ElasticFailure,
  ElasticResult,
  ElasticSuccess
}
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.{
  AlterPipeline,
  CreatePipeline,
  DropPipeline,
  PipelineStatement
}
import app.softnetwork.elastic.sql.schema.{
  mapper,
  GenericProcessor,
  IngestPipeline,
  VerbatimProcessor
}
import com.fasterxml.jackson.databind.JsonNode

trait PipelineApi extends ElasticClientHelpers { _: VersionApi =>

  // ========================================================================
  // PIPELINE API
  // ========================================================================

  /** Execute a pipeline DDL statement
    *
    * @param sql
    *   the pipeline DDL statement
    * @return
    *   ElasticResult[Boolean] indicating success or failure
    */
  def pipeline(sql: String): ElasticResult[Boolean] = {
    // `Parser.apply` is total since #250, so the `ElasticResult.attempt` wrapper and its
    // `ElasticFailure` branch are gone: `attempt` catches exactly `NonFatal` and so does
    // `Parser.apply`, which makes that branch unreachable. Inputs that used to throw now get
    // `Error parsing pipeline DDL statement: ...` with `Some(400)` instead of
    // `Operation failed: ...` with no status.
    Parser(sql) match {
      case Right(statement) =>
        statement match {
          case ddl: PipelineStatement =>
            pipeline(ddl)
          case _ =>
            val error =
              ElasticError(
                message = s"Unsupported pipeline DDL statement: $statement",
                statusCode = Some(400),
                operation = Some("pipeline")
              )
            logger.error(s"❌ ${error.message}")
            ElasticResult.failure(error)
        }
      case Left(l) =>
        val error =
          ElasticError(
            // #250 - the reason is BOUNDED and single-lined by the same `excerpt` the SQL route
            // uses. That is a security control, not cosmetics: `excerpt` collapses control
            // characters and line separators, and this story is precisely what widened what
            // `l.msg` can carry (a `validate()` failure embedding a whole AST, or an
            // `Internal parser error: <Class>: <detail>` built from an arbitrary exception
            // message). The pipeline-specific PREFIX stays - `pipeline(sql)` is a dedicated DDL
            // entry point, so naming the statement class here is accurate, unlike `run(sql)`
            // which is the front door for DQL, DML and DDL alike (jdbc#35 / story 20.4).
            message = s"Error parsing pipeline DDL statement: ${GatewayApi.excerpt(l.msg)}",
            // Set ONLY by `Parser.apply`'s NonFatal boundary catch (#250); a grammar rejection
            // carries None. Restores the stack trace `ElasticResult.attempt` used to supply.
            cause = l.cause,
            statusCode = Some(400),
            operation = Some("pipeline")
          )
        logger.error(s"❌ ${error.message}")
        ElasticResult.failure(error)
    }
  }

  /** `pipeline` as this major's CREATE PIPELINE sends it. Elasticsearch 6 and 7 refuse keys newer
    * majors accept, so the processors elasticsql renders lose `separator` (and, on 6, `description`
    * and `ignore_empty_value`); a [[VerbatimProcessor]] is sent as Elasticsearch returned it, since
    * that cluster already accepted it.
    */
  private def forThisMajor(pipeline: IngestPipeline): ElasticResult[IngestPipeline] = {
    val elasticVersion = {
      this.version match {
        case ElasticSuccess(v) => v
        case ElasticFailure(error) =>
          logger.error(s"❌ Failed to retrieve Elasticsearch version: ${error.message}")
          return ElasticResult.failure(error)
      }
    }
    if (ElasticsearchVersion.isEs6(elasticVersion))
      ElasticSuccess(
        pipeline.copy(processors = pipeline.processors.map {
          case stored: VerbatimProcessor => stored
          case processor =>
            GenericProcessor(
              processorType = processor.processorType,
              properties = processor.properties
                .filterNot(_._1 == "description")
                .filterNot(_._1 == "separator")
                .filterNot(_._1 == "ignore_empty_value")
            )
        })
      )
    else if (ElasticsearchVersion.isEs7(elasticVersion))
      ElasticSuccess(
        pipeline.copy(processors = pipeline.processors.map {
          case stored: VerbatimProcessor => stored
          case processor =>
            GenericProcessor(
              processorType = processor.processorType,
              properties = processor.properties
                .filterNot(_._1 == "separator")
            )
        })
      )
    else ElasticSuccess(pipeline)
  }

  /** CREATE PIPELINE for the pipeline of the table `table` whose name its settings give: as any
    * other, but for its description, which names the table ([[IngestPipeline.describedFor]]).
    */
  private[client] def createPipelineOf(
    table: String,
    pipeline: IngestPipeline
  ): ElasticResult[Boolean] =
    forThisMajor(pipeline) match {
      case ElasticSuccess(major) =>
        val document = major.node
        document.put("description", IngestPipeline.describedFor(table, major.sql))
        createPipeline(pipeline.name, mapper.writeValueAsString(document))
      case failure @ ElasticFailure(_) => failure
    }

  /** CREATE OR REPLACE `pipeline` over the pipeline Elasticsearch `stored`: its processors as this
    * major's CREATE PIPELINE sends them, and every other key of the stored document (`on_failure`,
    * `version`, `_meta`, ...) as Elasticsearch returned it. The stored `description` is kept unless
    * it is the one this same rendering gives one of the `previous` pipelines, i.e. elasticsql's
    * own: then the one CREATE PIPELINE writes replaces it, for the table it named, if any.
    */
  private[client] def replacePipeline(
    pipeline: IngestPipeline,
    stored: String,
    previous: Seq[IngestPipeline]
  ): ElasticResult[Boolean] =
    forThisMajor(pipeline) match {
      case ElasticSuccess(major) =>
        val description = Option(mapper.readTree(stored).get("description"))
          .map(d => IngestPipeline.described(d.asText()))
        val replaceDescription = description.exists { case (d, _) =>
          previous.exists(p =>
            forThisMajor(p).toOption.flatMap(m => scala.util.Try(m.sql).toOption).contains(d)
          )
        }
        val document = major.node
        if (!replaceDescription) document.remove("description")
        else
          description.flatMap(_._2).foreach { table =>
            document.put("description", IngestPipeline.describedFor(table, major.sql))
          }
        val fields = mapper.readTree(stored).fields()
        while (fields.hasNext) {
          val field = fields.next()
          if (
            field.getKey != "processors" && !(replaceDescription && field.getKey == "description")
          )
            document.set[JsonNode](field.getKey, field.getValue)
        }
        createPipeline(pipeline.name, mapper.writeValueAsString(document))
      case failure @ ElasticFailure(_) => failure
    }

  private[client] def pipeline(statement: PipelineStatement): ElasticResult[Boolean] = {
    statement match {
      case ddl: CreatePipeline =>
        // a match, not `flatMap`: `flatMap` turns an exception into a failure, and this path throws
        // as it always did
        forThisMajor(ddl.ddlPipeline) match {
          case ElasticSuccess(pipeline)    => createPipeline(ddl.name, pipeline.json)
          case failure @ ElasticFailure(_) => failure
        }
      case ddl: DropPipeline =>
        deletePipeline(ddl.name, ifExists = ddl.ifExists)
      case ddl: AlterPipeline =>
        getPipeline(ddl.name) match {
          case ElasticSuccess(Some(existing)) =>
            val existingPipeline = IngestPipeline(name = ddl.name, json = existing)
            val updatingPipeline = existingPipeline.merge(ddl.statements)
            val elasticVersion = {
              this.version match {
                case ElasticSuccess(v) => v
                case ElasticFailure(error) =>
                  logger.error(
                    s"❌ Failed to retrieve Elasticsearch version: ${error.message}"
                  )
                  return ElasticResult.failure(error)
              }
            }
            if (ElasticsearchVersion.isEs6(elasticVersion)) {
              val pipeline = updatingPipeline.copy(
                processors = updatingPipeline.processors.map { processor =>
                  GenericProcessor(
                    processorType = processor.processorType,
                    properties = processor.properties
                      .filterNot(_._1 == "description")
                      .filterNot(_._1 == "separator")
                      .filterNot(_._1 == "ignore_empty_value")
                  )
                }
              )
              updatePipeline(ddl.name, pipeline.json)
            } else if (ElasticsearchVersion.isEs7(elasticVersion)) {
              val pipeline = updatingPipeline.copy(
                processors = updatingPipeline.processors.map { processor =>
                  GenericProcessor(
                    processorType = processor.processorType,
                    properties = processor.properties
                      .filterNot(_._1 == "separator")
                  )
                }
              )
              updatePipeline(ddl.name, pipeline.json)
            } else
              updatePipeline(ddl.name, updatingPipeline.json)
          case ElasticSuccess(None) if !ddl.ifExists =>
            val error =
              ElasticError(
                message = s"Pipeline with name '${ddl.name}' not found",
                statusCode = Some(404),
                operation = Some("pipeline")
              )
            logger.error(s"❌ ${error.message}")
            ElasticResult.failure(error)
          case ElasticSuccess(None) if ddl.ifExists =>
            logger.info(
              s"ℹ️ Pipeline with name '${ddl.name}' not found, skipping update as 'ifExists' is true"
            )
            ElasticSuccess(false)
          case failure @ ElasticFailure(error) =>
            logger.error(
              s"❌ Failed to retrieve pipeline with name '${ddl.name}': ${error.message}"
            )
            failure
        }
      case _ =>
        val error =
          ElasticError(
            message = s"Unsupported pipeline DDL statement: $statement",
            statusCode = Some(400),
            operation = Some("pipeline")
          )
        logger.error(s"❌ ${error.message}")
        ElasticResult.failure(error)
    }
  }

  /** Why [[createPipeline]] refuses the name `pipelineName`, whatever the pipeline holds. Ask it
    * before a pipeline is read by a name a statement gives: some clients answer `p*` with the first
    * pipeline it matches.
    */
  private[client] def pipelineNameRefusal(pipelineName: String): Option[ElasticError] =
    validatePipelineName(pipelineName).map(error =>
      error.copy(
        operation = Some("createPipeline"),
        statusCode = Some(400),
        message = s"Invalid pipeline: ${error.message}"
      )
    )

  /** Create a new ingest pipeline
    *
    * @param pipelineName
    *   the name of the pipeline
    * @param pipelineDefinition
    *   the pipeline definition in JSON format
    * @return
    *   ElasticResult[Boolean] indicating success or failure
    */
  def createPipeline(pipelineName: String, pipelineDefinition: String): ElasticResult[Boolean] = {
    pipelineNameRefusal(pipelineName) match {
      case Some(error) => return ElasticFailure(error)
      case None        => // OK
    }

    validateJsonPipeline(pipelineDefinition) match {
      case Some(error) =>
        return ElasticFailure(
          error.copy(
            operation = Some("createPipeline"),
            statusCode = Some(400),
            message = s"Invalid pipeline: ${error.message}"
          )
        )
      case None => // OK
    }

    executeCreatePipeline(pipelineName, pipelineDefinition) match {
      case success @ ElasticSuccess(created) =>
        if (created) {
          logger.info(s"✅ Successfully created pipeline '$pipelineName'")
        } else {
          logger.warn(s"⚠️ Pipeline '$pipelineName' not created (it may already exist)")
        }
        success
      case failure @ ElasticFailure(error) =>
        logger.error(s"❌ Failed to create pipeline '$pipelineName': ${error.message}")
        failure
    }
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
  def updatePipeline(pipelineName: String, pipelineDefinition: String): ElasticResult[Boolean] = {
    // In Elasticsearch, creating a pipeline with an existing name updates it
    createPipeline(pipelineName, pipelineDefinition) match {
      case success @ ElasticSuccess(_) => success
      case failure @ ElasticFailure(_) => failure
    }
  }

  /** Delete an existing ingest pipeline
    *
    * @param pipelineName
    *   the name of the pipeline
    * @param ifExists
    *   flag indicating whether to ignore if the pipeline does not exist
    * @return
    *   ElasticResult[Boolean] indicating success or failure
    */
  def deletePipeline(pipelineName: String, ifExists: Boolean): ElasticResult[Boolean] = {
    if (ifExists) {
      getPipeline(pipelineName) match {
        case ElasticSuccess(Some(_)) => // Pipeline exists, proceed to delete
        case ElasticSuccess(None) =>
          logger.info(
            s"ℹ️ Pipeline '$pipelineName' does not exist, skipping deletion as 'ifExists' is true"
          )
          return ElasticSuccess(false) // Indicate that nothing was deleted
        case failure @ ElasticFailure(error) =>
          logger.error(s"❌ Failed to check existence of pipeline '$pipelineName': ${error.message}")
          return failure
      }
    }
    executeDeletePipeline(pipelineName, ifExists = ifExists) match {
      case success @ ElasticSuccess(deleted) =>
        if (deleted) {
          logger.info(s"✅ Successfully deleted pipeline '$pipelineName'")
        } else {
          logger.warn(s"⚠️ Pipeline '$pipelineName' not deleted (it may not exist)")
        }
        success
      case failure @ ElasticFailure(error) =>
        logger.error(s"❌ Failed to delete pipeline '$pipelineName': ${error.message}")
        failure
    }
  }

  /** Retrieve an existing ingest pipeline
    *
    * @param pipelineName
    *   the name of the pipeline
    * @return
    *   ElasticResult[Option[String]\] containing the pipeline definition in JSON format if found
    */
  def getPipeline(pipelineName: String): ElasticResult[Option[String]] = {
    executeGetPipeline(pipelineName) match {
      case success @ ElasticSuccess(maybePipeline) =>
        maybePipeline match {
          case Some(_) =>
            logger.info(s"✅ Successfully retrieved pipeline '$pipelineName'")
          case None =>
            logger.warn(s"⚠️ Pipeline '$pipelineName' not found")
        }
        success
      case failure @ ElasticFailure(error) =>
        logger.error(s"❌ Failed to retrieve pipeline '$pipelineName': ${error.message}")
        failure
    }
  }

  def loadPipeline(pipelineName: String): ElasticResult[IngestPipeline] = {
    getPipeline(pipelineName) match {
      case ElasticSuccess(Some(pipelineJson)) =>
        ElasticResult.attempt {
          IngestPipeline(name = pipelineName, json = pipelineJson)
        } match {
          case success @ ElasticSuccess(_) =>
            success
          case ElasticFailure(error) =>
            logger.error(s"❌ Failed to parse pipeline '$pipelineName': ${error.message}")
            ElasticResult.failure(
              error.copy(operation = Some("loadPipeline"))
            )
        }
      case ElasticSuccess(None) =>
        val error =
          ElasticError.notFound(
            resource = "Pipeline",
            name = pipelineName,
            operation = "loadPipeline"
          )
        logger.error(s"❌ ${error.message}")
        ElasticResult.failure(error)
      case failure @ ElasticFailure(error) =>
        logger.error(s"❌ Failed to load pipeline '$pipelineName': ${error.message}")
        failure
    }
  }

  def pipelines(): ElasticResult[Seq[IngestPipeline]] = {
    executeListPipelines() match {
      case ElasticSuccess(pipelines) =>
        logger.info(s"✅ Successfully retrieved list of ${pipelines.size} pipelines")
        ElasticResult.attempt(
          pipelines.toSeq.map { case (name, json) =>
            IngestPipeline(name = name, json = json)
          }
        ) match {
          case success @ ElasticSuccess(_) =>
            success
          case ElasticFailure(error) =>
            logger.error(s"❌ Failed to parse pipelines: ${error.message}")
            ElasticResult.failure(
              error.copy(operation = Some("pipelines"))
            )
        }
      case failure @ ElasticFailure(error) =>
        logger.error(s"❌ Failed to retrieve list of pipelines: ${error.message}")
        failure
    }
  }

  /** The settings that name an ingest pipeline, of the indices the expression `indices` names:
    * `{"<index>": {"settings": {"index": {"default_pipeline": "p"}}}}`, an index with neither left
    * out. Closed and hidden ones are read too. Asked by name and read as it is: a client that types
    * the whole settings refuses them all for one it types otherwise.
    */
  private[client] def indexPipelines(indices: String): ElasticResult[JsonNode] = {
    // an index may be named `sales%eu`; 6.8 reads a `+` as a space
    val path =
      new java.net.URI(null, null, null, -1, s"/$indices", null, null).getRawPath
        .replace("+", "%2B")
    getObject(
      "indexPipelines",
      s"$path/_settings/index.default_pipeline,index.final_pipeline?expand_wildcards=all"
    )
  }

  /** The settings of every index template, by name, those this major's CREATE TABLE writes. As
    * [[indexPipelines]], it types none.
    */
  private[client] def templatePipelines(): ElasticResult[JsonNode] =
    this.version.flatMap { elasticVersion =>
      getObject(
        "templatePipelines",
        if (ElasticsearchVersion.supportsComposableTemplates(elasticVersion))
          "/_index_template?filter_path=index_templates.name," +
          "index_templates.index_template.template.settings"
        else "/_template?filter_path=*.settings"
      )
    }

  /** An answer that is no object is a failure: it does not say that nobody runs a pipeline. */
  private def getObject(operation: String, endpoint: String): ElasticResult[JsonNode] =
    executeGetJson(operation, endpoint).flatMap { answer =>
      if (answer != null && answer.isObject) ElasticResult.success(answer)
      else
        ElasticResult.failure(
          ElasticError("the answer is not a JSON object", operation = Some(operation))
        )
    }

  // ========================================================================
  // METHODS TO IMPLEMENT
  // ========================================================================

  private[client] def executeCreatePipeline(
    pipelineName: String,
    pipelineDefinition: String
  ): ElasticResult[Boolean]

  private[client] def executeDeletePipeline(
    pipelineName: String,
    ifExists: Boolean
  ): ElasticResult[Boolean]

  private[client] def executeGetPipeline(pipelineName: String): ElasticResult[Option[String]]

  private[client] def executeListPipelines(): ElasticResult[Map[String, String]]

  /** `GET <endpoint>`, the JSON Elasticsearch answers, as it is. */
  private[client] def executeGetJson(operation: String, endpoint: String): ElasticResult[JsonNode]
}
