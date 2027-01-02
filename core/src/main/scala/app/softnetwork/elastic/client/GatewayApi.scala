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

import akka.actor.ActorSystem
import app.softnetwork.elastic.licensing.{GraceStatus, LicenseRefreshStrategy}
import app.softnetwork.elastic.client.result.{
  DdlResult,
  DmlResult,
  ElasticError,
  ElasticFailure,
  ElasticResult,
  ElasticSuccess,
  PipelineResult,
  QueryResult,
  QueryRows,
  QueryStream,
  QueryStructured,
  SQLResult,
  TableResult
}
import app.softnetwork.elastic.client.bulk.BulkResult
import app.softnetwork.elastic.sql
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.client.extensions.CoreDqlExtension
import app.softnetwork.elastic.sql.query.{
  AlterTable,
  AlterTableSetting,
  ClusterStatement,
  CopyInto,
  CreateEnrichPolicy,
  CreatePipeline,
  CreateTable,
  CreateWatcher,
  DdlStatement,
  Delete,
  DescribePipeline,
  DescribeTable,
  DmlStatement,
  DqlStatement,
  DropEnrichPolicy,
  DropPipeline,
  DropTable,
  DropWatcher,
  EnrichPolicyStatement,
  ExecuteEnrichPolicy,
  FromlessSelect,
  Insert,
  LicenseStatement,
  MultiSearch,
  PipelineStatement,
  RefreshLicense,
  SearchStatement,
  SelectStatement,
  ShowClusterName,
  ShowCreatePipeline,
  ShowCreateTable,
  ShowEnrichPolicies,
  ShowEnrichPolicy,
  ShowLicense,
  ShowPipeline,
  ShowPipelines,
  ShowTable,
  ShowTables,
  ShowWatcherStatus,
  ShowWatchers,
  SingleSearch,
  StandardJoin,
  Statement,
  TableStatement,
  TruncateTable,
  Update,
  WatcherStatement
}
import app.softnetwork.elastic.sql.schema.{
  copyableSettings,
  partitionPrefix,
  validateScriptReferences,
  ColumnTypeChanged,
  Impossible,
  IngestPipeline,
  IngestPipelineType,
  PipelineRewrite,
  Safe,
  Schema,
  SettingRemoved,
  SettingSet,
  Table,
  TableAlias,
  TableDiff,
  UnsafeReindex
}
import app.softnetwork.elastic.sql.serialization._
import com.fasterxml.jackson.databind.JsonNode
import org.slf4j.Logger

import java.util.UUID
import scala.collection.immutable.ListMap
import scala.concurrent.{ExecutionContext, Future}

trait Executor[T <: Statement] {
  def execute(statement: T)(implicit
    system: ActorSystem
  ): Future[ElasticResult[QueryResult]]
}

class SearchExecutor(api: ScrollApi with SearchApi, logger: Logger)
    extends Executor[SearchStatement] {

  override def execute(
    statement: SearchStatement
  )(implicit system: ActorSystem): Future[ElasticResult[QueryResult]] = {

    implicit val ec: ExecutionContext = system.dispatcher

    implicit val context: ConversionContext = NativeContext

    statement match {

      // ============================
      // SELECT ... (AST SQL)
      // ============================
      case select: SelectStatement =>
        select.statement match {

          case Some(single: SingleSearch) =>
            execute(single.copy(score = select.score))

          case Some(multiple: MultiSearch) =>
            execute(multiple)

          case None =>
            val error = ElasticError(
              message = s"SELECT statement could not be translated into a search query: $statement",
              statusCode = Some(400),
              operation = Some("dql")
            )
            logger.error(s"❌ ${error.message}")
            Future.successful(ElasticFailure(error))
        }

      // ============================
      // SingleSearch → SCROLL
      // ============================
      case single: SingleSearch =>
        // the door `RowRoute.streams` names: a bounded or aggregate statement is answered whole,
        // a statement with no LIMIT streams page by page -- the route `ScrollApi.scrollWithSchema`
        // composes with `RowRoute.ofSearch`, so a write reads the rows this door answers
        if (!RowRoute.streams(single)) {
          logger.info(s"▶ Executing classic search on index ${single.from.tables.mkString(",")}")
          api.searchAsync(single) map {
            case ElasticSuccess(results) =>
              logger.info(s"✅ Search returned ${results.results.size} hits.")
              ElasticSuccess(QueryStructured(results))
            case ElasticFailure(err) =>
              ElasticFailure(err.copy(operation = Some("dql")))
          }
        } else {
          logger.info(s"▶ Executing scroll search on index ${single.from.tables.mkString(",")}")
          // SCHEMA-2 (D13) -- the stream carries the statement's schema, known before any row
          val (schema, source) = api.scrollWithSchema(single)
          Future.successful(
            ElasticSuccess(QueryStream(source, schema = schema))
          )
        }

      // ============================
      // MultiSearch → searchAsync
      // ============================
      case multiple: MultiSearch =>
        logger.info(s"▶ Executing multi-search on ${multiple.requests.size} indices")
        api.searchAsync(multiple).map {
          case ElasticSuccess(results) =>
            logger.info(s"✅ Multi-search returned ${results.results.size} hits.")
            ElasticSuccess(QueryStructured(results))

          case ElasticFailure(err) =>
            ElasticFailure(err.copy(operation = Some("dql")))
        }

      // ============================
      // Unsupported DQL
      // ============================
      case _ =>
        val error = ElasticError(
          message = s"Unsupported DQL statement: $statement",
          statusCode = Some(400),
          operation = Some("dql")
        )
        logger.error(s"❌ ${error.message}")
        Future.successful(ElasticFailure(error))
    }
  }
}

class DmlExecutor(api: IndicesApi, logger: Logger) extends Executor[DmlStatement] {
  override def execute(
    statement: DmlStatement
  )(implicit system: ActorSystem): Future[ElasticResult[QueryResult]] = {
    implicit val ec: ExecutionContext = system.dispatcher
    statement match {
      case delete: Delete =>
        // Pass the AST directly — avoids the AST → Delete.sql → re-parse round-trip.
        api.deleteByQuery(delete.table.name, delete, refresh = true) match {
          case ElasticSuccess(count) =>
            logger.info(s"✅ Deleted $count documents from ${delete.table.name}.")
            Future.successful(ElasticResult.success(DmlResult(deleted = count)))
          case ElasticFailure(elasticError) =>
            Future.successful(
              ElasticFailure(
                elasticError.copy(operation = Some("schema"))
              )
            )
        }
      case update: Update =>
        // Pass the AST directly — avoids the AST → Update.sql → re-parse round-trip that
        // historically dropped the syntactic shape of string literals (issue #92).
        api.updateByQuery(update.table, update, None, refresh = true) match {
          case ElasticSuccess(count) =>
            logger.info(s"✅ Updated $count documents in ${update.table}.")
            Future.successful(ElasticResult.success(DmlResult(updated = count)))
          case ElasticFailure(elasticError) =>
            Future.successful(
              ElasticFailure(
                elasticError.copy(operation = Some("schema"))
              )
            )
        }
      case insert: Insert =>
        // Pass the AST directly — avoids the AST → Insert.sql → re-parse round-trip.
        api.insertByQuery(insert.table, insert, refresh = true).map {
          case success @ ElasticSuccess(res) =>
            logger.info(s"✅ Inserted ${res.inserted} documents into ${insert.table}.")
            success
          case ElasticFailure(elasticError) =>
            ElasticFailure(
              elasticError.copy(operation = Some("schema"))
            )
        }
      case copy: CopyInto =>
        api
          .copyInto(
            copy.source,
            copy.targetTable,
            doUpdate = copy.onConflict.exists(_.doUpdate),
            fileFormat = copy.fileFormat
          )
          .map {
            case success @ ElasticSuccess(res) =>
              logger.info(
                s"✅ Copied ${res.inserted} documents into ${copy.targetTable} from ${copy.source}."
              )
              success
            case ElasticFailure(elasticError) =>
              ElasticFailure(
                elasticError.copy(operation = Some("schema"))
              )
          }
      case _ =>
        // unsupported DML statement
        val error =
          ElasticError(
            message = s"Unsupported DML statement: $statement",
            statusCode = Some(400),
            operation = Some("schema")
          )
        logger.error(s"❌ ${error.message}")
        Future.successful(ElasticFailure(error))
    }
  }
}

trait DdlExecutor[T <: DdlStatement] extends Executor[T]

class EnrichPolicyExecutor(
  api: EnrichPolicyApi,
  logger: Logger
) extends Executor[EnrichPolicyStatement] {
  override def execute(
    statement: EnrichPolicyStatement
  )(implicit system: ActorSystem): Future[ElasticResult[QueryResult]] = {
    implicit val ec: ExecutionContext = system.dispatcher
    // handle ENRICH POLICY statement
    statement match {
      case ShowEnrichPolicies =>
        api.listEnrichPolicies() match {
          case ElasticSuccess(policies) =>
            logger.info(s"✅ Retrieved ${policies.size} enrich policies.")
            Future.successful(
              ElasticResult.success(QueryRows(policies.map(_.toMap)))
            )
          case ElasticFailure(elasticError) =>
            Future.successful(
              ElasticFailure(
                elasticError.copy(operation = Some("enrich_policy"))
              )
            )
        }
      case show: ShowEnrichPolicy =>
        api.getEnrichPolicy(show.name) match {
          case ElasticSuccess(policy) =>
            policy match {
              case None =>
                val error = ElasticError(
                  message = s"Enrich policy ${show.name} not found.",
                  statusCode = Some(404),
                  operation = Some("enrich_policy")
                )
                logger.error(s"❌ ${error.message}")
                Future.successful(ElasticFailure(error))
              case Some(policy) =>
                logger.info(s"✅ Retrieved enrich policy ${policy.name}.")
                Future.successful(ElasticResult.success(QueryRows(Seq(policy.toMap))))
            }
          case ElasticFailure(elasticError) =>
            Future.successful(
              ElasticFailure(
                elasticError.copy(operation = Some("enrich_policy"))
              )
            )
        }
      case create: CreateEnrichPolicy =>
        api.createEnrichPolicy(create.policy) match {
          case ElasticSuccess(result) =>
            logger.info(s"✅ Created enrich policy ${create.policy.name}.")
            Future.successful(ElasticResult.success(DdlResult(result)))
          case ElasticFailure(elasticError) =>
            Future.successful(
              ElasticFailure(
                elasticError.copy(operation = Some("enrich_policy"))
              )
            )
        }

      case execute: ExecuteEnrichPolicy =>
        api.executeEnrichPolicy(execute.name) match {
          case ElasticSuccess(result) =>
            logger.info(s"✅ Executed enrich policy ${execute.name}.")
            Future.successful(ElasticResult.success(QueryRows(Seq(result.toMap))))
          case ElasticFailure(elasticError) =>
            Future.successful(
              ElasticFailure(
                elasticError.copy(operation = Some("enrich_policy"))
              )
            )
        }

      case drop: DropEnrichPolicy =>
        api.deleteEnrichPolicy(drop.name) match {
          case ElasticSuccess(result) =>
            logger.info(s"✅ Deleted enrich policy ${drop.name}.")
            Future.successful(ElasticResult.success(DdlResult(result)))
          case ElasticFailure(elasticError) =>
            Future.successful(
              ElasticFailure(
                elasticError.copy(operation = Some("enrich_policy"))
              )
            )
        }
    }
  }
}

class WatcherExecutor(api: WatcherApi, logger: Logger) extends Executor[WatcherStatement] {
  override def execute(
    statement: WatcherStatement
  )(implicit system: ActorSystem): Future[ElasticResult[QueryResult]] = {
    implicit val ec: ExecutionContext = system.dispatcher
    // handle WATCHER statement
    statement match {
      case ShowWatchers =>
        api.listWatchers() match {
          case ElasticSuccess(watchers) =>
            logger.info(s"✅ Retrieved ${watchers.size} watchers.")
            Future.successful(
              ElasticResult.success(QueryRows(watchers.map(_.toMap)))
            )
          case ElasticFailure(elasticError) =>
            Future.successful(
              ElasticFailure(
                elasticError.copy(operation = Some("watcher"))
              )
            )
        }
      case status: ShowWatcherStatus =>
        api.getWatcherStatus(status.name) match {
          case ElasticSuccess(stats) =>
            stats match {
              case None =>
                val error = ElasticError(
                  message = s"Watcher ${status.name} not found.",
                  statusCode = Some(404),
                  operation = Some("watcher")
                )
                logger.error(s"❌ ${error.message}")
                Future.successful(ElasticFailure(error))
              case Some(status) =>
                logger.info(s"✅ Retrieved watcher status for ${status.id}.")
                Future.successful(ElasticResult.success(QueryRows(Seq(status.toMap))))
            }
          case ElasticFailure(elasticError) =>
            Future.successful(
              ElasticFailure(
                elasticError.copy(operation = Some("watcher"))
              )
            )
        }

      case create: CreateWatcher =>
        api.createWatcher(create.watcher) match {
          case ElasticSuccess(result) =>
            logger.info(s"✅ Created watcher ${create.watcher.id}.")
            Future.successful(ElasticResult.success(DdlResult(result)))
          case ElasticFailure(elasticError) =>
            Future.successful(
              ElasticFailure(
                elasticError.copy(operation = Some("watcher"))
              )
            )
        }

      case drop: DropWatcher =>
        api.deleteWatcher(drop.name) match {
          case ElasticSuccess(result) =>
            logger.info(s"✅ Deleted watcher ${drop.name}.")
            Future.successful(ElasticResult.success(DdlResult(result)))
          case ElasticFailure(elasticError) =>
            Future.successful(
              ElasticFailure(
                elasticError.copy(operation = Some("watcher"))
              )
            )
        }
    }
  }
}

class PipelineExecutor(api: PipelineApi, logger: Logger) extends Executor[PipelineStatement] {
  override def execute(
    statement: PipelineStatement
  )(implicit system: ActorSystem): Future[ElasticResult[QueryResult]] = {
    implicit val ec: ExecutionContext = system.dispatcher
    statement match {
      case ShowPipelines =>
        // handle SHOW PIPELINES statement
        api.pipelines() match {
          case ElasticSuccess(pipelines) =>
            logger.info(s"✅ Retrieved all pipelines.")
            Future.successful(
              ElasticResult.success(
                QueryRows(
                  pipelines.map { pipeline =>
                    ListMap(
                      "name"             -> pipeline.name,
                      "processors_count" -> pipeline.processors.size
                    )
                  }.toSeq
                )
              )
            )
          case ElasticFailure(elasticError) =>
            Future.successful(
              ElasticFailure(
                elasticError.copy(operation = Some("pipelines"))
              )
            )
        }
      case show: ShowPipeline =>
        // handle SHOW PIPELINE statement
        api.loadPipeline(show.name) match {
          case ElasticSuccess(pipeline) =>
            logger.info(s"✅ Retrieved pipeline ${show.name}.")
            Future.successful(ElasticResult.success(PipelineResult(pipeline)))
          case ElasticFailure(elasticError) =>
            Future.successful(
              ElasticFailure(
                elasticError.copy(operation = Some("pipeline"))
              )
            )
        }
      case showCreate: ShowCreatePipeline =>
        // handle SHOW CREATE PIPELINE statement
        api.loadPipeline(showCreate.name) match {
          case ElasticSuccess(pipeline) =>
            logger.info(s"✅ Retrieved pipeline ${showCreate.name}.")
            Future.successful(
              ElasticResult.success(SQLResult(pipeline.ddl))
            )
          case ElasticFailure(elasticError) =>
            Future.successful(
              ElasticFailure(
                elasticError.copy(operation = Some("pipeline"))
              )
            )
        }
      case describe: DescribePipeline =>
        // handle DESCRIBE PIPELINE statement
        api.loadPipeline(describe.name) match {
          case ElasticSuccess(pipeline) =>
            logger.info(s"✅ Retrieved pipeline ${describe.name}.")
            Future.successful(
              ElasticResult.success(QueryRows(pipeline.describe))
            )
          case ElasticFailure(elasticError) =>
            Future.successful(
              ElasticFailure(
                elasticError.copy(operation = Some("pipeline"))
              )
            )
        }
      case _ =>
        // handle PIPELINE statement
        api.pipeline(statement) match {
          case ElasticSuccess(result) =>
            logger.info(s"✅ Executed pipeline statement: $statement.")
            Future.successful(ElasticResult.success(DdlResult(result)))
          case ElasticFailure(elasticError) =>
            logger.error(
              s"❌ Error executing pipeline statement: $statement. ${elasticError.message}"
            )
            Future.successful(
              ElasticFailure(
                elasticError.copy(operation = Some("pipeline"))
              )
            )
        }
    }
  }
}

class TableExecutor(
  // `SearchApi`: a `CREATE TABLE … AS SELECT` resolves its population's SELECT through the run's
  // own resolve body before it touches the target (`ctasTargetTable`) -- required by the type, so no
  // composition can skip that check
  api: IndicesApi
    with PipelineApi
    with TemplateApi
    with SettingsApi
    with MappingApi
    with AliasApi
    with SearchApi
    with CountApi
    with UpdateApi
    with VersionApi,
  logger: Logger
) extends Executor[TableStatement] {
  override def execute(
    statement: TableStatement
  )(implicit system: ActorSystem): Future[ElasticResult[QueryResult]] = {
    implicit val ec: ExecutionContext = system.dispatcher
    // handle TABLE statement
    statement match {
      // handle SHOW TABLE statement
      case tables: ShowTables =>
        api.allMappings(tables.indices) match {
          case ElasticSuccess(mappings) =>
            logger.info("✅ Retrieved all tables.")
            Future.successful(
              ElasticResult.success(
                QueryRows(
                  mappings
                    // Issue #251/AD-10 — the handshake index is infrastructure, not a table:
                    // never listed, ANY pattern. This one seam also covers jdbc getTables and
                    // Flight GET_TABLES (both execute SHOW TABLES through gateway.run).
                    // DESCRIBE TABLE deliberately still works on it.
                    .filterNot { case (index, _) => index == GatewayApi.HandshakeIndex }
                    .map { case (index, mappings) =>
                      ListMap(
                        "name" -> index,
                        // BIDC-10a Part D / AD-A-6 — the CLIENT vocabulary, not the stored name.
                        // `TableType.sqlName` is the single authority; `name` stays the
                        // `_meta.type` storage key and never reaches a client.
                        "type" -> mappings.tableType.sqlName,
                        "pk"   -> mappings.primaryKey.mkString(","),
                        "partitioned" -> mappings.partitionBy
                          .map(p => s"PARTITION BY ${p.column} (${p.granularity})")
                          .getOrElse("")
                      )
                    }
                    .toSeq
                )
              )
            )
          case ElasticFailure(elasticError) =>
            Future.successful(
              ElasticFailure(
                elasticError.copy(operation = Some("tables"))
              )
            )
        }
      case show: ShowTable =>
        api.loadSchema(show.table) match {
          case ElasticSuccess(schema) =>
            logger.info(s"✅ Retrieved schema for index ${show.table}.")
            Future.successful(ElasticResult.success(TableResult(schema)))
          case ElasticFailure(elasticError) =>
            Future.successful(
              ElasticFailure(
                elasticError.copy(operation = Some("schema"))
              )
            )
        }
      case showCreate: ShowCreateTable =>
        api.loadSchema(showCreate.table) match {
          case ElasticSuccess(schema) =>
            logger.info(s"✅ Retrieved schema for index ${showCreate.table}.")
            Future.successful(
              ElasticResult.success(SQLResult(schema.sql))
            )
          case ElasticFailure(elasticError) =>
            Future.successful(
              ElasticFailure(
                elasticError.copy(operation = Some("schema"))
              )
            )
        }
      // handle DESCRIBE TABLE statement
      case describe: DescribeTable =>
        api.loadSchema(describe.table) match {
          case ElasticSuccess(schema) =>
            logger.info(s"✅ Retrieved schema for index ${describe.table}.")
            Future.successful(ElasticResult.success(QueryRows(schema.describe)))
          case ElasticFailure(elasticError) =>
            Future.successful(
              ElasticFailure(
                elasticError.copy(operation = Some("schema"))
              )
            )
        }
      // handle CREATE TABLE statement
      case create: CreateTable =>
        val ifNotExists = create.ifNotExists
        val orReplace = create.orReplace
        // will create template if partitioned
        val partitioned = create.partitioned
        val indexName = create.table
        val single: Option[SingleSearch] = create.ddl match {
          case Left(dql) =>
            dql match {
              case s: SingleSearch => Some(s)
              case _ =>
                val error =
                  ElasticError(
                    message = s"Only single search DQL supported in CREATE TABLE.",
                    statusCode = Some(400),
                    operation = Some("schema")
                  )
                logger.error(s"❌ ${error.message}")
                return Future.successful(ElasticFailure(error))
            }
          case Right(_) => None
        }

        // check if index exists
        api.indexExists(indexName, pattern = false) match {
          // 1) Index exists + IF NOT EXISTS → skip creation, DdlResult(false)
          case ElasticSuccess(true) if ifNotExists =>
            // skip creation
            logger.info(s"⚠️ Index $indexName already exists, skipping creation.")
            Future.successful(ElasticSuccess(DdlResult(false)))

          // 2) Index exists + no OR REPLACE specified → error
          case ElasticSuccess(true) if !orReplace =>
            val error =
              ElasticError(
                message = s"Index $indexName already exists.",
                statusCode = Some(400),
                operation = Some("schema")
              )
            logger.error(s"❌ ${error.message}")
            Future.successful(ElasticFailure(error))

          // 3) Index exists + OR REPLACE → remplacement
          case ElasticSuccess(true) =>
            // 🔴 The target table is built AND validated HERE, before either route runs: a statement
            // refused by core itself costs no request to Elasticsearch, and nothing has been built
            // beside the table yet (issue #385 review, B-1). So is the judgement of an AS SELECT's
            // population statement (TF-2d-F6), which the route then runs as judged.
            ctasTargetTable(indexName, create, single, replacing = true) match {
              case Left(error) => Future.successful(ElasticFailure(error))
              case Right(Target(table, population, kept, warnings)) =>
                // TF-2c (A-13) -- the rows' key checked before anything is built, as the table is
                withKeysChecked(indexName, table, population) { checked =>
                  // proceed with replacement
                  logger.info(s"♻️ Replacing index $indexName.")
                  warned(
                    create.warnings ++ warnings,
                    replaceExistingIndex(indexName, table, partitioned, population, checked, kept)
                  )
                }
            }

          // 4) Index not exists → creation
          case ElasticSuccess(false) =>
            ctasTargetTable(indexName, create, single, replacing = false) match {
              case Left(error) => Future.successful(ElasticFailure(error))
              case Right(Target(table, population, kept, warnings)) =>
                // TF-2c (A-13) -- the rows' key checked before any pipeline or index is created
                withKeysChecked(indexName, table, population) { checked =>
                  // proceed with creation
                  warned(
                    create.warnings ++ warnings,
                    createNonExistentIndex(indexName, table, partitioned, population, checked, kept)
                  )
                }
            }

          // 5) Error on indexExists
          case ElasticFailure(elasticError) =>
            Future.successful(
              ElasticFailure(elasticError.copy(operation = Some("schema")))
            )
        }

      // handle ALTER TABLE statement
      case alter: AlterTable =>
        val ifExists = alter.ifExists
        val indexName = alter.table

        // check if index exists
        api.indexExists(indexName, pattern = false) match {
          // 1) Index does not exist + IF EXISTS → skip alteration, DdlResult(false)
          case ElasticSuccess(false) if ifExists =>
            // skip alteration
            logger.info(s"⚠️ Index $indexName does not exist, skipping alteration.")
            Future.successful(ElasticSuccess(DdlResult(false)))

          // 2) Index does not exists + no IF EXISTS → error
          case ElasticSuccess(false) =>
            val error =
              ElasticError(
                message = s"Index $indexName does not exist.",
                statusCode = Some(404),
                operation = Some("schema")
              )
            logger.error(s"❌ ${error.message}")
            Future.successful(ElasticFailure(error))

          // 3) Index exists → alteration
          case ElasticSuccess(true) =>
            // proceed with alteration
            logger.info(s"♻️ Alter index $indexName.")
            alterExistingIndex(indexName, alter)

          // 4) Error on indexExists
          case ElasticFailure(elasticError) =>
            Future.successful(
              ElasticFailure(elasticError.copy(operation = Some("schema")))
            )
        }

      // handle TRUNCATE TABLE statement
      case truncate: TruncateTable =>
        // handle TRUNCATE TABLE statement
        val indexName = truncate.table
        api.truncateIndex(indexName) match {
          case ElasticSuccess(count) =>
            // index truncated successfully
            logger.info(s"✅ Index $indexName truncated successfully ($count documents deleted).")
            Future.successful(ElasticResult.success(DdlResult(true)))
          case ElasticFailure(elasticError) =>
            // error truncating index
            Future.successful(
              ElasticFailure(
                elasticError.copy(operation = Some("truncate"))
              )
            )
        }

      // handle DROP TABLE statement
      case drop: DropTable =>
        // handle DROP TABLE statement
        val indexName = drop.table
        // check if index exists - pattern indices not supported for drop
        api.indexExists(indexName, pattern = false) match {
          case ElasticSuccess(false) if drop.ifExists =>
            // index does not exist and IF EXISTS specified, skip deletion
            logger.info(s"⚠️ Index $indexName does not exist, skipping deletion.")
            Future.successful(ElasticResult.success(DdlResult(false)))
          case ElasticSuccess(false) if !drop.ifExists =>
            // index does not exist and no IF EXISTS specified, return error
            val error =
              ElasticError(
                message = s"Index $indexName does not exist.",
                statusCode = Some(404),
                operation = Some("drop")
              )
            logger.error(s"❌ ${error.message}")
            Future.successful(ElasticFailure(error))
          case ElasticSuccess(true) =>
            // proceed with deletion
            api.deleteIndex(indexName) match {
              case ElasticSuccess(true) =>
                // index deleted successfully
                logger.info(s"✅ Index $indexName deleted successfully.")
                api.invalidateSchema(indexName)
                Future.successful(ElasticResult.success(DdlResult(true)))
              case ElasticSuccess(false) =>
                // index deletion failed
                logger.warn(s"⚠️ Index $indexName could not be deleted.")
                Future.successful(ElasticResult.success(DdlResult(false)))
              case ElasticFailure(elasticError) =>
                // error deleting index
                Future.successful(
                  ElasticFailure(
                    elasticError.copy(operation = Some("drop"))
                  )
                )
            }
          case ElasticFailure(elasticError) =>
            // error checking index existence
            Future.successful(ElasticFailure(elasticError.copy(operation = Some("drop"))))
        }

      // handle unsupported table ddl statement
      case _ =>
        // unsupported table ddl statement
        val error =
          ElasticError(
            message = s"Unsupported table DDL statement: $statement",
            statusCode = Some(400),
            operation = Some("table")
          )
        logger.error(s"❌ ${error.message}")
        Future.successful(ElasticFailure(error))
    }
  }

  /** `answer`, with `warnings` when the table was created. They are not logged: some statements are
    * written by a program, whose user can do nothing about them.
    */
  private def warned(
    warnings: Seq[String],
    answer: Future[ElasticResult[QueryResult]]
  )(implicit ec: ExecutionContext): Future[ElasticResult[QueryResult]] =
    if (warnings.isEmpty) answer
    else
      answer.map {
        case ElasticSuccess(created @ DdlResult(true, _)) =>
          ElasticSuccess(created.copy(warnings = created.warnings ++ warnings))
        case other => other
      }

  /* Alter existing index
   */
  private def alterExistingIndex(
    indexName: String,
    alter: AlterTable
  )(implicit system: ActorSystem): Future[ElasticResult[QueryResult]] = {
    // index exists and REPLACE specified, proceed with replacement
    logger.info(s"♻️ Altering index $indexName.")
    // load existing index schema
    api.loadSchema(indexName) match {
      case ElasticSuccess(schema) =>
        // the table's: the one the statement gives and, when that is an alias, its index
        val names = Seq(indexName, api.aliasedIndex(indexName)).distinct
        logger.info(
          s"🔄 Merging existing index $indexName DDL with new DDL."
        )
        val updatedTable: Table = schema.merge(alter.statements)

        // 🔴 The ALTER half of the computed-column reference check. `CreateTable.validate()` runs
        // the same rule in the `sql` module, but an ALTER statement carries no column list, so the
        // only place the whole table is known is HERE, after the merge against the table loaded
        // from Elasticsearch. Without this, `ALTER TABLE t SET SCRIPT AS (…)` could still install
        // a processor reading a column the table does not have -- the defect fixed on the CREATE
        // path, reached by a different statement.
        validateScriptReferences(updatedTable) match {
          case Left(reason) =>
            return Future.successful(
              ElasticFailure(
                ElasticError(
                  // 🔴 The remedy is named because the column the message names need NOT be the
                  // one the user altered: every ALTER re-validates the whole table, so a computed
                  // column that has been invalid since before this statement refuses the ALTER
                  // too. Phrased to be true in BOTH cases -- the offending column may well be the
                  // one being altered (`SET SCRIPT AS (…)` over a missing operand).
                  message =
                    s"Invalid computed column in ALTER TABLE $indexName: $reason. Every ALTER " +
                    s"re-validates the computed columns of '$indexName'; drop or redefine the " +
                    "column named above if it is not the one you are altering.",
                  statusCode = Some(400),
                  operation = Some("ddl")
                )
              )
            )
          case Right(_) => // ok
        }

        // load default pipeline diff if needed
        val defaultPipelineRewrite: Option[PipelineRewrite] =
          loadTablePipelineDiff(
            schema,
            updatedTable,
            IngestPipelineType.Default,
            updatedTable.defaultPipelineName,
            schema.defaultPipelineName
          ) match {
            case ElasticSuccess(result) =>
              result
            case ElasticFailure(elasticError) =>
              return Future.successful(ElasticFailure(elasticError))
          }

        // load final pipeline diff if needed
        val finalPipelineRewrite: Option[PipelineRewrite] =
          loadTablePipelineDiff(
            schema,
            updatedTable,
            IngestPipelineType.Final,
            updatedTable.finalPipelineName,
            schema.finalPipelineName
          ) match {
            case ElasticSuccess(result) =>
              result
            case ElasticFailure(elasticError) =>
              return Future.successful(ElasticFailure(elasticError))
          }

        // compute diff
        var diff = schema.diff(updatedTable)

        // handle pipeline diffs
        defaultPipelineRewrite.map(_.diff) match {
          case Some(pipelineDiffs) =>
            diff = diff.copy(pipeline =
              diff.pipeline.filterNot(_.pipelineType == IngestPipelineType.Default) ++ pipelineDiffs
            )
            if (pipelineDiffs.nonEmpty) {
              logger.warn(
                s"🔄 Default ingesting pipeline for index $indexName has changes: $pipelineDiffs"
              )
              logger.warn(
                s"""⚠️ Default Pipeline may be used by multiple indexes.
                  | Modifying it may impact other indexes.
                  | Consider creating a dedicated pipeline if isolation is required.""".stripMargin
              )
            }
          case _ =>
        }
        finalPipelineRewrite.map(_.diff) match {
          case Some(pipelineDiffs) =>
            diff = diff.copy(pipeline =
              diff.pipeline.filterNot(_.pipelineType == IngestPipelineType.Final) ++ pipelineDiffs
            )
            if (pipelineDiffs.nonEmpty) {
              logger.warn(
                s"🔄 Final ingesting pipeline for index $indexName has changes: $pipelineDiffs"
              )
              logger.warn(
                s"""⚠️ Final Pipeline may be used by multiple indexes.
                   | Modifying it may impact other indexes.
                   | Consider creating a dedicated pipeline if isolation is required.""".stripMargin
              )
            }
          case _ =>
        }

        if (diff.isEmpty) {
          logger.info(
            s"⚠️ No changes detected for index $indexName, skipping update."
          )
          Future.successful(ElasticResult.success(DdlResult(false)))
        } else {
          logger.info(s"🔄 Updating index $indexName with changes: $diff")
          val changes = diff
          def answered(
            altered: Either[ElasticError, Boolean]
          ): Future[ElasticResult[QueryResult]] =
            altered match {
              case Right(true) =>
                api.updateSchema(indexName, runningAs(schema, updatedTable))
                Future.successful(
                  ElasticSuccess(DdlResult(true, changedForOthers(names, schema, changes)))
                )
              case Right(_) => Future.successful(ElasticSuccess(DdlResult(false)))
              case Left(error) =>
                Future.successful(ElasticFailure(error.copy(operation = Some("schema"))))
            }
          diff.safety match {

            // ------------------------------------------------------------
            // SAFE → mise à jour en place
            // ------------------------------------------------------------
            case Safe =>
              logger.info(s"🔧 Applying SAFE ALTER TABLE changes on $indexName.")
              answered(
                applyUpdatesInPlace(
                  indexName,
                  updatedTable,
                  diff,
                  defaultPipelineRewrite,
                  finalPipelineRewrite
                )
              )

            // ------------------------------------------------------------
            // UNSAFE → reindex
            // ------------------------------------------------------------
            case UnsafeReindex =>
              logger.warn(s"⚠️ ALTER TABLE requires REINDEX for $indexName.")
              answered(
                migrateToNewSchema(
                  indexName,
                  schema,
                  // the settings the statement leaves, but those that cannot be copied and the
                  // pipelines: the migration sets them itself, and gives the index its own back
                  updatedTable.copy(
                    settings = withoutReadOnlyBlocks(
                      indexName,
                      copyableSettings(updatedTable.settings -- IndexMigration.pipelineSettings)
                    ) ++ pipelineSettingsOf(schema)
                  ),
                  diff,
                  defaultPipelineRewrite,
                  finalPipelineRewrite
                )
              )

            // ------------------------------------------------------------
            // IMPOSSIBLE
            // ------------------------------------------------------------
            case Impossible =>
              // SCHEMA-7 (A-62): a change refused for a reason other than its two SQL types says why
              val reasons = diff.columns.collect { case c: ColumnTypeChanged => c.reason }.flatten
              val error = ElasticError(
                message = s"ALTER TABLE cannot be applied to index $indexName: " +
                  (if (reasons.nonEmpty) reasons.mkString("; ") + s" ($diff)" else s"$diff"),
                statusCode = Some(400),
                operation = Some("schema")
              )
              logger.error(s"❌ ${error.message}")
              Future.successful(ElasticFailure(error))
          }
        }

      case ElasticFailure(elasticError) =>
        // error retrieving existing index info
        Future.successful(
          ElasticFailure(elasticError.copy(operation = Some("schema")))
        )
    }
  }

  private def pipelineSettingsOf(table: Table): ListMap[String, sql.Value[_]] =
    table.settings.filter { case (key, _) => IndexMigration.pipelineSettings.contains(key) }

  /** `altered`, the table an ALTER TABLE declares, with the pipelines its index runs: those of
    * `loaded`, whatever the statement names.
    */
  private def runningAs(loaded: Table, altered: Table): Table =
    if (pipelineSettingsOf(altered) == pipelineSettingsOf(loaded)) altered
    else
      altered.copy(settings =
        altered.settings -- IndexMigration.pipelineSettings ++ pipelineSettingsOf(loaded)
      )

  /** What an ALTER TABLE of `loaded`, whose index has these `names`, says of the pipelines its
    * `changes` changed. Who runs them is asked (two GETs) of a pipeline whose name the settings of
    * the table gave, never of one core named.
    */
  private def changedForOthers(
    names: Seq[String],
    loaded: Table,
    changes: TableDiff
  ): Seq[String] = {
    val changed =
      (if (changes.defaultPipeline.isEmpty) Nil else Seq(loaded.defaultPipeline)) ++
      (if (changes.finalPipeline.isEmpty) Nil else Seq(loaded.finalPipeline))
    changed
      .filterNot(pipeline => names.exists(isOwnName(_, pipeline)))
      .flatMap(pipeline =>
        changedFor(pipeline.name, runElsewhere(pipeline.name, loaded, names)).toList
      )
  }

  /** What the answer of a statement that changed `pipeline` says of the `others` that run it, or
    * may.
    */
  private def changedFor(pipeline: String, others: Others): Option[String] =
    if (others.names.nonEmpty)
      Some(
        s"The pipeline '$pipeline' was changed, and ${runIt(others.names)}: the rows written " +
        "there go through the changed processors too"
      )
    else
      others.unread.map(why =>
        s"The pipeline '$pipeline' was changed, and another table may run it: $why. If one does, " +
        "the rows written there go through the changed processors too"
      )

  /** TF-2c (A-13) -- `route` -- a CREATE route -- given the documents the AS SELECT writes, read
    * and their PRIMARY KEY checked BEFORE any DDL when the rows of `population`'s SELECT (the
    * statement `ctasTargetTable` judged and the route runs) are an aggregation's and `table` has a
    * template key ([[IndicesApi.checksNullKeys]], the condition `INSERT ... SELECT` reads; a
    * NULL-aware key stores the NULL group, Amendment 2): `INSERT ... SELECT`'s check
    * ([[IndicesApi#keyedAggregationDocuments]]), moved before the pipelines, the index and -- `OR
    * REPLACE` -- the delete, so its refusal costs the user nothing. The route then bulks those
    * documents: no second search, the rows of the one search held as `INSERT ... SELECT` holds
    * them. Any other CTAS keeps main's route (`None`): no request added.
    */
  private def withKeysChecked(
    indexName: String,
    table: Table,
    population: Option[Insert]
  )(
    route: Option[Array[String]] => Future[ElasticResult[QueryResult]]
  )(implicit system: ActorSystem): Future[ElasticResult[QueryResult]] = {
    implicit val ec: ExecutionContext = system.dispatcher
    // the SELECT of the population `ctasTargetTable` judged (TF-2d-F6): the rows checked are the
    // rows the route writes
    val populating = population.flatMap(_.values match {
      case Left(single: SingleSearch) => Some(single)
      case _                          => None
    })
    populating.filter(IndicesApi.checksNullKeys(_, table)) match {
      case None => route(None)
      case Some(select) =>
        api.keyedAggregationDocuments(select, table).transformWith[ElasticResult[QueryResult]] {
          case scala.util.Success(Right(documents)) => route(Some(documents))
          case scala.util.Success(Left(column)) =>
            val error = ElasticError(
              // ASCII only: customer-facing, and the lint job sets no `-encoding`.
              message = s"CREATE TABLE $indexName AS SELECT answers a row with no value for " +
                s"'$column', a primary key column the table inherits from its source's PRIMARY " +
                "KEY (a GROUP BY answers one row for its NULL key): a document key cannot be " +
                "NULL, so nothing was created or replaced. Filter that row out of the SELECT " +
                "(WHERE ... IS NOT NULL).",
              statusCode = Some(400),
              operation = Some("schema"),
              index = Some(indexName)
            )
            logger.error(s"❌ ${error.message}")
            Future.successful(ElasticFailure(error))
          case scala.util.Failure(error: ElasticError) =>
            logger.error(s"❌ ${error.message}")
            Future.successful(ElasticFailure(error.copy(operation = Some("schema"))))
          case scala.util.Failure(t) =>
            val error = ElasticError(
              message = t.getMessage,
              cause = Some(t),
              statusCode = api.statusOrServerError(t),
              operation = Some("schema"),
              index = Some(indexName)
            )
            logger.error(s"❌ ${error.message}")
            Future.successful(ElasticFailure(error))
        }
    }
  }

  /** Replaces the existing index `indexName` by what a `CREATE OR REPLACE TABLE` says: nothing is
    * deleted before Elasticsearch has accepted what takes its place.
    *
    *   - `AS SELECT`: the new table is built with its rows beside the existing one, which is then
    *     replaced ([[replaceWithRows]]). A failure before that leaves the existing table as it was.
    *   - no `AS SELECT`, or rows that go to a partition's own index (`<t>-<date>`), never to
    *     `indexName`: the definition alone is judged, by an empty temporary index
    *     ([[judgedDefinition]]), then the index is deleted and created. An error while the rows of
    *     a partitioned table are written comes after the deletion.
    *
    * @param kept
    *   the pipelines it runs and does not write ([[Target]])
    */
  private def replaceExistingIndex(
    indexName: String,
    table: Table,
    partitioned: Boolean,
    population: Option[Insert],
    checked: Option[Array[String]],
    kept: Seq[String]
  )(implicit system: ActorSystem): Future[ElasticResult[QueryResult]] = {

    logger.info(s"♻️ Replacing existing index $indexName.")

    population match {
      case Some(insert) if !partitioned && table.partitionBy.isEmpty =>
        replaceWithRows(indexName, table, insert, checked)
      case _ => replaceOnceJudged(indexName, table, partitioned, population, checked, kept)
    }
  }

  /** Replaces the existing index `indexName` once Elasticsearch has accepted the definition of
    * `table` ([[judgedDefinition]]): deleted, created, then filled. Never one whose rows the
    * `population` reads ([[readsRowsOf]]).
    *
    * @param reason
    *   why it is not filled beside the existing one, when it could have been
    */
  private def replaceOnceJudged(
    indexName: String,
    table: Table,
    partitioned: Boolean,
    population: Option[Insert],
    checked: Option[Array[String]],
    kept: Seq[String],
    reason: Option[String] = None
  )(implicit system: ActorSystem): Future[ElasticResult[QueryResult]] = {
    readsRowsOf(population.toList.flatMap(readBy), indexName) match {
      case Left(error) =>
        return Future.successful(ElasticFailure(unchanged(indexName, indexName, error)))
      case Right(true) =>
        return Future.successful(ElasticFailure(selfReadRefusal(indexName, reason)))
      case Right(false) =>
    }
    // a partitioned table is a template: an alias of its name is taken by its partitions, once the
    // index is deleted
    val judged = if (partitioned) table.copy(aliases = table.aliases - indexName) else table
    judgedDefinition(indexName, judged) match {
      case Some(error) => return Future.successful(ElasticFailure(error))
      case None        =>
    }

    reason.foreach(why =>
      logger.warn(
        s"⚠️ CREATE OR REPLACE TABLE deletes '$indexName' before it writes the new rows: $why"
      )
    )

    // 1. Delete existing index
    api.deleteIndex(indexName) match {
      case ElasticFailure(err) =>
        logger.error(s"❌ Failed to delete index $indexName: ${err.message}")
        return Future.successful(ElasticFailure(err.copy(operation = Some("schema"))))

      case ElasticSuccess(false) =>
        logger.warn(s"⚠️ Index $indexName could not be deleted.")
        return Future.successful(ElasticSuccess(DdlResult(false)))

      case ElasticSuccess(true) =>
        logger.info(s"🗑️ Index $indexName deleted successfully.")
    }

    // 2. Recreate index using the same logic as createNonExistentIndex
    createNonExistentIndex(indexName, table, partitioned, population, checked, kept)
  }

  /** The temporary index a table is built in beside the one it replaces.
    *
    * @param pipelines
    *   the names of the ingest pipelines created for it
    * @param mapping
    *   the mapping it was created with
    * @param clones
    *   it can be cloned under the name of the table, as far as is known before it is filled
    */
  private case class Aside(index: String, pipelines: Seq[String], mapping: String, clones: Boolean)

  /** An [[Aside]] ready to be filled.
    *
    * @param built
    *   the index as Elasticsearch created it, with the aliases an index template gave it
    */
  private case class Site(aside: Aside, built: Schema, hidden: Boolean)

  /** Builds the new table with its rows in a temporary index, judges it, and only then puts it in
    * the place of `indexName` ([[MappingApi.putInPlace]]). Whatever fails before (the definition,
    * the query, a row Elasticsearch refuses) removes the temporary index and leaves the existing
    * table untouched. Until the replacement, a reader sees the existing rows, so the statement may
    * read the table it replaces.
    */
  private def replaceWithRows(
    indexName: String,
    table: Table,
    insert: Insert,
    checked: Option[Array[String]]
  )(implicit system: ActorSystem): Future[ElasticResult[QueryResult]] = {
    implicit val ec: ExecutionContext = system.dispatcher

    /** No index can be filled beside the table, for this `reason`: it is replaced as it was before
      * `0.26.0`, deleted first. Never one the user may not write into.
      */
    def deletedFirst(reason: String): Future[ElasticResult[QueryResult]] =
      // no document has this id: nothing is written
      ElasticResult
        .attempt(
          api.executeUpdate(
            indexName,
            UUID.randomUUID().toString,
            "{}",
            upsert = false,
            wait = false
          )
        )
        .flatMap(r => r) match {
        case ElasticFailure(error) if unauthorized(error) =>
          Future.successful(ElasticFailure(unchanged(indexName, indexName, error)))
        case _ =>
          replaceOnceJudged(
            indexName,
            table,
            partitioned = false,
            Some(insert),
            checked,
            kept = Nil,
            Some(reason)
          )
      }

    createSite(indexName, table, readBy(insert).map(_.mkString(","))) match {
      case Left(error)         => Future.successful(ElasticFailure(error))
      case Right(Left(reason)) => deletedFirst(reason)
      case Right(Right(Site(aside, built, hidden))) =>
        logger.info(s"🚚 Building the new rows of $indexName in ${aside.index}.")
        api.populate(aside.index, insert.copy(table = aside.index), checked, built).flatMap {
          case ElasticFailure(error) if unauthorized(error, aside) =>
            discard(indexName, aside)
            deletedFirst(error.message)
          case ElasticFailure(error) =>
            Future.successful(ElasticFailure(abandoned(indexName, aside, error)))
          case ElasticSuccess(result) =>
            refusedRows(indexName, result) match {
              case Some(error) if unauthorized(error) =>
                discard(indexName, aside)
                deletedFirst(error.message)
              case Some(error) =>
                Future.successful(ElasticFailure(abandoned(indexName, aside, error)))
              case None =>
                val replaced: ElasticResult[QueryResult] = api.putInPlace(
                  index = indexName,
                  tempIndex = aside.index,
                  definition = definitionOf(table, built),
                  tempMapping = aside.mapping,
                  built = built,
                  rows = result.successCount.toLong,
                  clones = aside.clones,
                  hidden = hidden,
                  installPipelines = () => installPipelines(indexName, declaredPipelines(table))
                ) match {
                  case ElasticSuccess(removed) =>
                    // a pipeline its index still names is kept with it
                    if (removed) dropPipelines(indexName, aside.pipelines)
                    logger.info(
                      s"✅ Index $indexName populated successfully (${result.successCount} documents indexed)."
                    )
                    ElasticResult.success(
                      DmlResult(inserted = result.successCount, rejected = result.failedCount)
                    )
                  case ElasticFailure(error) =>
                    ElasticFailure(
                      withoutTemporaryPipelines(indexName, aside.index, aside.pipelines, error)
                        .copy(index = Some(indexName), operation = Some("schema"))
                    )
                }
                Future.successful(replaced)
            }
        }
    }
  }

  /** `settings` but the blocks that forbid what an ALTER TABLE that rebuilds the index does next:
    * an index created `read_only` takes no document, and cannot be deleted either, so the temporary
    * index would stay. As before, they are not applied by such a statement; a warning says so.
    */
  private def withoutReadOnlyBlocks(
    indexName: String,
    settings: ListMap[String, sql.Value[_]]
  ): ListMap[String, sql.Value[_]] =
    settings.get("blocks") match {
      case Some(sql.ObjectValue(blocks)) =>
        val (forbidding, others) = blocks.partition { case (key, _) =>
          key == "read_only" || key == "metadata"
        }
        if (forbidding.isEmpty) settings
        else {
          logger.warn(
            s"⚠️ ALTER TABLE rebuilds index '$indexName' and does not apply " +
            s"${forbidding.keys.map(key => s"index.blocks.$key").mkString(", ")}: set it in an " +
            "ALTER TABLE of its own"
          )
          if (others.isEmpty) settings - "blocks"
          else settings + ("blocks" -> (sql.ObjectValue(others): sql.Value[_]))
        }
      case _ => settings
    }

  /** Why Elasticsearch refuses the definition of `table`, asked of it by an empty temporary index,
    * with its pipelines, removed at once; `None` when it accepts it, or takes no index that would
    * ask ([[createAside]]) but would take the table again once it is deleted ([[canBeRebuilt]]).
    */
  private def judgedDefinition(indexName: String, table: Table): Option[ElasticError] =
    createAside(
      indexName,
      table,
      IndexMigration.temporaryName(indexName),
      clones = true
    ) match {
      case Left(error) => Some(error)
      case Right(Left(refusal)) =>
        if (canBeRebuilt(indexName, refusal)) None
        else Some(unchanged(indexName, indexName, refusal))
      case Right(Right(aside)) =>
        ElasticResult.attempt(api.deleteIndex(aside.index)).flatMap(r => r) match {
          case ElasticSuccess(true) => dropPipelines(indexName, aside.pipelines)
          case other =>
            val why = other match {
              case ElasticFailure(error) => error.message
              case _                     => "the deletion was not acknowledged"
            }
            logger.warn(
              s"⚠️ The empty temporary index '${aside.index}' that checked the definition of '$indexName' could not be deleted: $why. Delete it."
            )
        }
        None
    }

  /** `table` as [[MappingApi.putInPlace]] puts it in place of the one it replaces.
    *
    * 🔴 Its pipelines are those `built`, the temporary index, ran on its rows: its own, and those
    * an index template gave that index. A copy of the rows leaves out the pipelines named here, so
    * one left unnamed would run on them a second time; one `built` does not have has not run yet.
    */
  private def definitionOf(table: Table, built: Schema): IndexBackup = {
    val own = running(table, declaredPipelines(table))
    val fromTemplates = built.settings.filter { case (key, _) =>
      IndexMigration.pipelineSettings.contains(key) && !own.settings.contains(key)
    }
    IndexBackup(
      mapping = table.indexMappings,
      settings = own.copy(settings = own.settings ++ fromTemplates).indexSettings,
      aliases = table.indexAliases
    )
  }

  /** The index the rows of `table` are written into beside the one it replaces, once everything
    * Elasticsearch can refuse of its definition is judged ([[createAside]]).
    *
    * 🔴 Or the reason why the table is replaced without it, as it was before `0.26.0`: a statement
    * that ran with the rights of its user, and in the room of its cluster, is not refused for the
    * index that makes it safer. A pattern of the statement would read that index whatever its name;
    * the user has no right on it; the cluster has no room for its shards; or the user may not
    * change a setting, and a copy of its rows would not keep what they are
    * ([[IndexMigration.copyRefusal]]).
    *
    *   - It is created visible, so that every index template that matches it applies: a hidden
    *     index gets none whose pattern is `*`. It is hidden next (7.7), so that no pattern reads it
    *     while it is filled.
    *   - It holds no alias while it is filled, neither the table's nor a template's: no alias reads
    *     two copies of a row.
    *
    * Both ask for a privilege (`manage`) a user who may delete, create and write the table does not
    * always hold. A 403 on them stops nothing: the index stays visible, under a name the statement
    * does not read, and its rows are then copied to the table.
    *
    * @param readBy
    *   the FROM expressions of the statement that fills it
    * @param denied
    *   Elasticsearch's answer to a user who may not change a setting, once it is known
    */
  private def createSite(
    indexName: String,
    table: Table,
    readBy: Seq[String],
    denied: Option[ElasticError] = None
  ): Either[ElasticError, Either[String, Site]] =
    api.version match {
      case ElasticFailure(error) => Left(error.copy(operation = Some("schema")))
      case ElasticSuccess(version) =>
        val manages = denied.isEmpty
        val hides = manages && ElasticsearchVersion.supportsHiddenIndices(version)
        IndexMigration.temporaryName(indexName, readBy, hides) match {
          case None =>
            Right(Left("its FROM reads every name a temporary index beside it could have"))
          case Some(tempIndex) =>
            val clones = manages && ElasticsearchVersion.supportsClone(version)
            // the `_source` of the table is not that of an index its rows are copied from: it is
            // judged apart, unless an index was created with it before the user's rights were known
            val judged =
              if (clones || !manages || !table.mappings.contains("_source")) None
              else judgedDefinition(indexName, table)
            judged.toLeft(tempIndex).flatMap(createAside(indexName, table, _, clones)) match {
              case Left(error)          => Left(error)
              case Right(Left(refusal)) => Right(Left(refusal.message))
              case Right(Right(aside)) =>
                def without(reason: ElasticError): Either[ElasticError, Either[String, Site]] = {
                  discard(indexName, aside)
                  Right(Left(reason.message))
                }

                def failed(error: ElasticError): Either[ElasticError, Either[String, Site]] =
                  if (unauthorized(error)) without(error)
                  else Left(abandoned(indexName, aside, error))

                def ready(
                  hidden: Boolean,
                  from: Aside,
                  denial: Option[ElasticError]
                ): Either[ElasticError, Either[String, Site]] =
                  ElasticResult.attempt(api.getIndex(from.index)).flatMap(r => r) match {
                    case ElasticFailure(error) => failed(error)
                    case ElasticSuccess(None) =>
                      failed(ElasticError.notFound(from.index, "schema"))
                    case ElasticSuccess(Some(index)) =>
                      val site = Site(from, index.schema, hidden)
                      denial.flatMap(
                        IndexMigration
                          .copyRefusal(indexName, definitionOf(table, site.built), from.mapping, _)
                      ) match {
                        case Some(refusal) => without(refusal)
                        case None =>
                          val aliased =
                            if (site.built.indexAliases.isEmpty) None
                            else
                              request(
                                api.executeRemoveAlias(from.index, "*"),
                                s"the removal of the aliases of index '${from.index}'"
                              ) match {
                                case ElasticFailure(error) if !error.statusCode.contains(403) =>
                                  Some(error)
                                case _ => None
                              }
                          aliased match {
                            case Some(error) => failed(error)
                            case None =>
                              cannotTakeThePlace(indexName, site, denial.nonEmpty) match {
                                case Some(refusal) => without(refusal)
                                case None          => Right(Right(site))
                              }
                          }
                      }
                  }

                if (!manages) ready(hidden = false, aside, denied)
                else
                  request(
                    api.executeUpdateSettings(
                      aside.index,
                      if (hides) IndexMigration.Hidden else IndexMigration.NoWriteBlock
                    ),
                    s"the hiding of index '${aside.index}'"
                  ) match {
                    case ElasticSuccess(_) => ready(hidden = hides, aside, None)
                    case ElasticFailure(error) if error.statusCode.contains(403) =>
                      val visibleName = IndexMigration.reads(readBy, aside.index, hidden = false)
                      if (visibleName || aside.mapping != copiedMapping(table)) {
                        // built again, as this user's rights let it be
                        discard(indexName, aside)
                        createSite(indexName, table, readBy, Some(error))
                      } else ready(hidden = false, aside.copy(clones = false), Some(error))
                    case ElasticFailure(error) => failed(error)
                  }
            }
        }
    }

  /** Why Elasticsearch would not put the temporary index of `site` in the place of `indexName` once
    * the table is deleted, asked while it is there; `None` when nothing says so.
    *
    *   - Its rows are copied: `_reindex` is refused to a role that may index documents and has no
    *     `write`. Asked for a `limited` user, who may not change a setting either, by a copy of the
    *     empty index into itself, which is no copy (400).
    *   - The shards it has are taken a second time. When they are more than those the deletion
    *     frees (one at least), an empty index of the difference says if there is room for them.
    */
  private def cannotTakeThePlace(
    indexName: String,
    site: Site,
    limited: Boolean
  ): Option[ElasticError] = {
    val aside = site.aside
    def answered[T](sent: => ElasticResult[T]): ElasticResult[T] =
      ElasticResult.attempt(sent).flatMap(r => r)
    val copied =
      if (!limited) None
      else
        answered(
          api.executeReindex(aside.index, aside.index, refresh = false, pipeline = None)
        ) match {
          case ElasticFailure(error) if unauthorized(error) => Some(error)
          case _                                            => None
        }
    copied.orElse {
      val taken = shardsOf(site.built.indexSettings.path("index"))
      val more =
        if (taken <= 1L) None
        else openShardsOf(indexName).map(freed => taken - freed).filter(_ > 0L)
      more.flatMap { shards =>
        val probe = IndexMigration.temporaryName(indexName)
        val settings = s"""{"index":{"number_of_shards":$shards,"number_of_replicas":0}}"""
        answered(api.executeCreateIndex(probe, settings, None, Nil)) match {
          case ElasticFailure(error) if noRoom(error) => Some(error)
          case ElasticFailure(_)                      => None
          case ElasticSuccess(_) =>
            discard(indexName, Aside(probe, Nil, "", clones = false))
            None
        }
      }
    }
  }

  /** The shards, replicas included, `index` holds open: none when it is closed. `None`: its
    * settings cannot be read.
    */
  private def openShardsOf(index: String): Option[Long] =
    ElasticResult.attempt(api.loadSettings(index)).flatMap(r => r).toOption.map { settings =>
      val root = mapper.readTree(settings)
      if (root.path("verified_before_close").asBoolean(false)) 0L else shardsOf(root)
    }

  /** The shards, replicas included, of an index with these `settings`. */
  private def shardsOf(settings: JsonNode): Long =
    settings.path("number_of_shards").asLong(0L) *
    (1L + settings.path("number_of_replicas").asLong(0L))

  /** The mapping of an index the rows of `table` are COPIED from: a reindex reads each document
    * through its `_source`, so what the table leaves out of its own must be there.
    */
  private def copiedMapping(table: Table): String =
    if (table.mappings.contains("_source"))
      table.copy(mappings = table.mappings - "_source").indexMappings
    else table.indexMappings

  /** `sent`, which must be acknowledged. */
  private def request(sent: => ElasticResult[Boolean], what: String): ElasticResult[Boolean] =
    ElasticResult
      .attempt(sent)
      .flatMap(r => r)
      .filter(_ == true, s"$what was not acknowledged")

  /** Creates the empty temporary index `tempIndex` with the settings, the mapping and the aliases
    * of `table`, and its pipelines under names of their own: what Elasticsearch refuses of them is
    * refused before the existing table is touched. An alias is not its write index: the existing
    * table may be. Nor does it hold one the existing table holds hidden, or not, the other way
    * ([[heldAlike]]).
    *
    * `Right(Left)`: Elasticsearch refuses the index itself, not its definition. The user has no
    * right on its name, or the cluster no room for its shards.
    *
    * @param clones
    *   the table is to be put in place by a clone, else by a copy of the rows ([[copiedMapping]])
    */
  private def createAside(
    indexName: String,
    table: Table,
    tempIndex: String,
    clones: Boolean
  ): Either[ElasticError, Either[ElasticError, Aside]] = {
    val pipelines = declaredPipelines(table).map(p =>
      p.copy(name = IndexMigration.temporaryPipelineName(tempIndex, p.pipelineType))
    )
    val aside = Aside(
      tempIndex,
      pipelines.map(_.name),
      if (clones) table.indexMappings else copiedMapping(table),
      clones
    )
    val named = running(table, pipelines)
    val settings: String = named
      .copy(settings = named.settings.filterNot { case (key, interval) =>
        key == IndexMigration.RefreshInterval && IndexMigration.knownInterval(interval.value)
      })
      .indexSettings
    val aliases = table.indexAliases.map(_.copy(isWriteIndex = false))
    writeAliasTaken(indexName, table).orElse(
      ElasticResult.attempt(installPipelines(indexName, pipelines)).flatMap(r => r) match {
        case ElasticFailure(error) => Some(error)
        case ElasticSuccess(_)     => None
      }
    ) match {
      case Some(error) =>
        // no index was created yet: nothing is left but its pipelines
        dropPipelines(indexName, aside.pipelines)
        Left(unchanged(indexName, tempIndex, error))
      case None =>
        def create(aliases: Seq[TableAlias]): ElasticResult[Boolean] =
          ElasticResult
            .attempt(api.createIndex(tempIndex, settings, Some(aside.mapping), aliases))
            .flatMap(r => r)
        // Elasticsearch looks at this once it has accepted every alias, its filter included
        def hiddenElsewhere(error: ElasticError): Boolean =
          Option(error.message).exists(_.contains("has is_hidden set to true on indices"))
        val created: ElasticResult[Boolean] = create(aliases) match {
          case refused @ ElasticFailure(error) if hiddenElsewhere(error) =>
            val alike = heldAlike(indexName, aliases)
            if (alike.size == aliases.size) refused else create(alike)
          case answer => answer
        }
        created match {
          case ElasticSuccess(true) => Right(Right(aside))
          case ElasticSuccess(_) =>
            val error = ElasticError(
              message = s"Failed to create index $indexName.",
              statusCode = Some(500)
            )
            Left(abandoned(indexName, aside, error))
          case ElasticFailure(error) if unauthorized(error) || noRoom(error) =>
            // there is no such index: nothing is left but its pipelines
            dropPipelines(indexName, aside.pipelines)
            Right(Left(error))
          case ElasticFailure(error) => Left(abandoned(indexName, aside, error))
        }
    }
  }

  /** The refusal of an alias `table` declares itself the write index of while another index is,
    * else `None`. A partitioned table is no index: its partitions are judged when they are created.
    */
  private def writeAliasTaken(indexName: String, table: Table): Option[ElasticError] =
    if (table.partitionBy.nonEmpty) None
    else
      table.indexAliases.iterator
        .filter(_.isWriteIndex)
        .map(alias =>
          ElasticResult.attempt(api.holdersOf(alias.alias)).flatMap(r => r) match {
            case ElasticFailure(error) => Some(error)
            case ElasticSuccess(holders) =>
              holders
                .find(holder => holder.table != indexName && holder.isWriteIndex)
                .map(other =>
                  ElasticError(
                    message =
                      s"CREATE OR REPLACE TABLE $indexName: '${other.table}' is the write " +
                      s"index of alias '${alias.alias}', which can have only one",
                    statusCode = Some(400)
                  )
                )
          }
        )
        .collectFirst { case Some(error) => error }

  /** `aliases` but those the existing table alone holds with another `is_hidden`: Elasticsearch
    * wants one for every index that has an alias, and the existing table is deleted before the new
    * one takes it. An alias another index holds otherwise stays: it would be refused then, too.
    */
  private def heldAlike(indexName: String, aliases: Seq[TableAlias]): Seq[TableAlias] =
    aliases.filterNot { alias =>
      ElasticResult.attempt(api.holdersOf(alias.alias)).flatMap(r => r) match {
        case ElasticSuccess(holders) =>
          val otherwise = holders.filter(_.isHidden != alias.isHidden).map(_.table)
          otherwise.nonEmpty && otherwise.forall(_ == indexName)
        case ElasticFailure(_) => false
      }
    }

  /** The user has no right to do it: Elasticsearch's security says so. A cluster that takes no new
    * index (`cluster.blocks.create_index`) answers 403, too.
    */
  private def unauthorized(error: ElasticError): Boolean =
    error.statusCode.contains(403) && Option(error.message).exists(_.contains("unauthorized"))

  /** "index [t] blocked by: [FORBIDDEN/10/cluster create-index blocked (api)];" */
  private val ClusterBlock = """\[[A-Z_]+/\d+/cluster """.r

  /** "this action would add [2] [total] shards, but this cluster currently has [1000]/[1000]
    * maximum [normal] shards open"
    */
  private val ShardLimit =
    """would add \[(\d{1,9})\] .*currently has \[(\d{1,9})\]/\[(\d{1,9})\] .*shards open""".r.unanchored

  /** The cluster is at its limit of shards. */
  private def noRoom(error: ElasticError): Boolean =
    Option(error.message).exists(ShardLimit.findFirstIn(_).isDefined)

  /** Would Elasticsearch, which refuses an index beside `indexName` for `refusal`, take the table
    * again once it is deleted? Nothing deletes it otherwise.
    *
    *   - A right on the name of that index: the user must have it on the table's, and the cluster
    *     must take a new index. It is asked by a creation that changes nothing, the index being
    *     there: 400. A block of the index itself (403) goes with the index; one of the cluster, and
    *     any other answer, is a no.
    *   - The room for its shards: those the deletion frees must be enough.
    */
  private def canBeRebuilt(indexName: String, refusal: ElasticError): Boolean =
    refusal.message match {
      case ShardLimit(added, open, limit) =>
        openShardsOf(indexName).exists(freed => open.toLong - freed + added.toLong <= limit.toLong)
      case _ =>
        ElasticResult
          .attempt(api.executeCreateIndex(indexName, """{"index":{}}""", None, Nil))
          .flatMap(r => r) match {
          case ElasticFailure(error) =>
            error.statusCode.contains(400) || (
              error.statusCode.contains(403) && !unauthorized(error) &&
              ClusterBlock.findFirstIn(String.valueOf(error.message)).isEmpty
            )
          case ElasticSuccess(_) => true
        }
    }

  /** The user has no right on the temporary index: Elasticsearch's security names it. */
  private def unauthorized(error: ElasticError, aside: Aside): Boolean =
    unauthorized(error) && error.message.contains(aside.index)

  /** The refusal of a build Elasticsearch did not take every row of. A document that is already
    * there (409) is no refusal: the population runs `ON CONFLICT DO NOTHING`. A row refused by a
    * cluster that is busy or failing keeps that status: the same statement may run later.
    */
  private def refusedRows(
    indexName: String,
    result: BulkResult
  ): Option[ElasticError] = {
    val refused = result.failedDocuments.filterNot(_.error.status == 409)
    refused.headOption.map { first =>
      ElasticError(
        message =
          s"CREATE OR REPLACE TABLE $indexName AS SELECT: Elasticsearch refused ${refused.size} of " +
          s"${result.totalCount} rows (first: ${first.error.message})",
        statusCode = refused
          .map(_.error.status)
          .find(s => s == 429 || s >= 500)
          .orElse(Some(if (first.error.status == 403) 403 else 400))
      )
    }
  }

  /** The error of a replacement that failed before the existing table was touched: the temporary
    * index and its pipelines are removed, and the error says the table is unchanged. It names the
    * table, never the temporary index.
    */
  private def abandoned(
    indexName: String,
    aside: Aside,
    cause: ElasticError
  ): ElasticError = {
    val message = Option(cause.message).getOrElse("the statement failed")
    val error = unchanged(
      indexName,
      aside.index,
      cause.copy(message = message.replace(aside.index, indexName)),
      api.removeTemporary(aside.index)
    )
    withoutTemporaryPipelines(indexName, aside.index, aside.pipelines, error)
  }

  /** `cause`, and that the existing table is unchanged; `left`: why the temporary index
    * `tempIndex`, if there was one, is still there.
    */
  private def unchanged(
    indexName: String,
    tempIndex: String,
    cause: ElasticError,
    left: Option[ElasticError] = None
  ): ElasticError = {
    val error = IndexMigration
      .migrationError(indexName, tempIndex, cause, RollbackOutcome.Unchanged(left))
      .copy(index = Some(indexName), operation = Some("schema"))
    logger.error(s"❌ ${error.message}")
    error
  }

  /** Removes the temporary index `aside` and its pipelines: the statement goes on without it. */
  private def discard(indexName: String, aside: Aside): Unit =
    api.removeTemporary(aside.index) match {
      case None =>
        dropPipelines(indexName, aside.pipelines)
        ()
      case Some(why) =>
        val pipelines =
          if (aside.pipelines.isEmpty) ""
          else s", then its pipelines ${aside.pipelines.map(p => s"'$p'").mkString(", ")}"
        logger.warn(
          s"⚠️ The empty temporary index '${aside.index}' could not be deleted: ${why.message}. Delete it$pipelines."
        )
    }

  /** The ingest pipelines `table` declares a processor for, under the names it gives them. */
  private def declaredPipelines(table: Table): Seq[IngestPipeline] =
    Seq(table.defaultPipeline, table.finalPipeline).filter(_.processors.nonEmpty)

  /** `table` with its settings naming `pipelines`. */
  private def running(table: Table, pipelines: Seq[IngestPipeline]): Table =
    pipelines.foldLeft(table) { (named, pipeline) =>
      if (pipeline.pipelineType == IngestPipelineType.Final)
        named.setFinalPipelineName(pipeline.name)
      else named.setDefaultPipelineName(pipeline.name)
    }

  /** Writes `pipelines`; the first failure stops.
    *
    * @param theTable
    *   they are those `indexName` runs, not those of a temporary index ([[writePipeline]])
    */
  private def installPipelines(
    indexName: String,
    pipelines: Seq[IngestPipeline],
    theTable: Boolean = false
  ): ElasticResult[Boolean] =
    pipelines.iterator
      .map(createIndexPipeline(indexName, _, theTable))
      .collectFirst { case failure @ ElasticFailure(_) => failure }
      .getOrElse(ElasticResult.success(true))

  /** Deletes the temporary pipelines `names`, whose temporary index is gone: `'name': reason` for
    * each one that could not be.
    */
  private def dropPipelines(indexName: String, names: Seq[String]): Seq[String] = {
    val failures = names.flatMap { name =>
      ElasticResult
        .attempt(api.pipeline(DropPipeline(name, ifExists = true)))
        .flatMap(r => r) match {
        case ElasticSuccess(_)   => None
        case ElasticFailure(err) => Some(s"'$name': ${err.message}")
      }
    }
    if (failures.nonEmpty)
      logger.error(
        s"Temporary pipelines of index $indexName not deleted: ${failures.mkString("; ")}"
      )
    else if (names.nonEmpty)
      logger.info(
        s"Temporary pipelines ${names.map(p => s"'$p'").mkString(", ")} of index $indexName deleted"
      )
    failures
  }

  /** Story TF-4 (D7) -- after a failed migration, or a failed replacement, the temporary pipelines
    * it created: deleted when no temporary index is left (`ifExists`; a failure is logged and
    * named), kept and named when one is (it still names them), or when its existence is unknown.
    * One RPC decides.
    */
  private def withoutTemporaryPipelines(
    indexName: String,
    tmpIndex: String,
    tmpPipelines: Seq[String],
    error: ElasticError
  ): ElasticError =
    if (tmpPipelines.isEmpty) error
    else
      ElasticResult
        .attempt(api.indexExists(tmpIndex, pattern = false))
        .flatMap(r => r) match {
        case ElasticSuccess(false) =>
          dropPipelines(indexName, tmpPipelines) match {
            case Seq() => error
            case failures =>
              error.copy(message =
                s"${error.message.trim} The temporary pipelines could not all be deleted: ${failures
                  .mkString("; ")}."
              )
          }
        case _ =>
          val names = tmpPipelines.map(p => s"'$p'").mkString(", ")
          error.copy(message =
            s"${error.message.trim} The temporary pipelines $names are kept with the temporary index '$tmpIndex'."
          )
      }

  /** Every FROM expression `select` READS, at any depth: its own sources -- which Elasticsearch
    * reads as ONE expression, `a, b` and `logs_*,-logs_1` alike -- and the same for every WHERE
    * subquery body, each branch of a UNION body included. (A derived table is refused before.)
    * Quoted names arrive unquoted from the parser.
    */
  private def readExpressions(select: SingleSearch): Seq[Seq[String]] =
    expressions(select)(s => Seq(s.sources))

  /** The FROM expressions of the statement that fills a table. */
  private def readBy(population: Insert): Seq[Seq[String]] = population.values match {
    case Left(select: SingleSearch) => readExpressions(select)
    case _                          => Nil
  }

  /** The FROM expressions of the statements of `select` that JOIN, their legs included. */
  private def joinedExpressions(select: SingleSearch): Seq[Seq[String]] =
    expressions(select) { s =>
      val legs = s.from.joins.collect { case sj: StandardJoin => Seq(sj.source.name) }
      if (legs.isEmpty) Nil else s.sources +: legs
    }

  private def expressions(
    select: SingleSearch
  )(of: SingleSearch => Seq[Seq[String]]): Seq[Seq[String]] =
    of(select) ++ select.whereSubqueries.flatMap(_.query match {
      case inner: SingleSearch => expressions(inner)(of)
      case union: MultiSearch  => union.requests.flatMap(expressions(_)(of))
      case _                   => Nil
    })

  /** Does the FROM expression `expression` read the index `indexName`, its exclusions read? */
  private def readsIndex(expression: Seq[String], indexName: String): Boolean =
    expression.contains(indexName) ||
    IndicesApi.reads(
      expression.flatMap(_.split(",")).map(_.trim).filter(_.nonEmpty),
      indexName
    )

  /** Does one of the FROM expressions `readBy` read a row of the index `indexName`, by its name, a
    * pattern or an alias? The rows of `indexName` it sees are counted, which asks what the
    * statement itself does: the right to read, over the same names. `Left`: no answer, and the
    * statement would have none either.
    */
  private def readsRowsOf(
    readBy: Seq[Seq[String]],
    indexName: String
  ): Either[ElasticError, Boolean] =
    readBy.distinct.foldLeft[Either[ElasticError, Boolean]](Right(false)) {
      case (Right(false), expression) if !readsIndex(expression, indexName) =>
        val rows = ElasticQuery(
          s"""{"query":{"term":{"_index":{"value":"$indexName"}}}}""",
          expression.flatMap(_.split(",")).map(_.trim).filter(_.nonEmpty)
        )
        ElasticResult.attempt(api.executeCount(rows)).flatMap(r => r) match {
          case ElasticSuccess(Some(count)) => Right(count > 0d)
          case ElasticSuccess(None) =>
            Left(ElasticError(s"the rows of '${expression.mkString(",")}' could not be counted"))
          case ElasticFailure(error) => Left(error)
        }
      case (Right(false), _) => Right(true)
      case (told, _)         => told
    }

  private def selfReadRefusal(indexName: String, reason: Option[String] = None): ElasticError = {
    val error = ElasticError(
      // ASCII only: customer-facing, and the lint job sets no `-encoding`.
      message = s"CREATE TABLE $indexName cannot select from itself" +
        s"${reason.map(r => s": ${r.trim.stripSuffix(".")}").getOrElse("")}.",
      statusCode = Some(400),
      operation = Some("schema")
    )
    logger.error(s"❌ ${error.message}")
    error
  }

  /** What a CREATE TABLE makes, once nothing refuses it ([[ctasTargetTable]]).
    *
    * @param population
    *   the statement that fills it, as judged
    * @param kept
    *   the pipelines it runs and does not write: Elasticsearch holds what it declares
    * @param warnings
    *   what the answer says of them
    */
  private case class Target(
    table: Table,
    population: Option[Insert],
    kept: Seq[String] = Nil,
    warnings: Seq[String] = Nil
  )

  /** The table a `CREATE TABLE` will create, VALIDATED, and -- `AS SELECT` -- the population
    * statement it will run, JUDGED ([[judgedPopulation]]) — the single place both CREATE routes get
    * their target and their population from, and, with [[withKeysChecked]], the only place either
    * of them is refused before anything is written. What the judgement cannot see -- a WHERE
    * subquery's own query and answer among it -- is raised when the statement runs (see
    * [[judgedPopulation]]).
    *
    * It writes nothing (schema reads, a parse, a resolve and a merge), and is called before either
    * route is entered.
    *
    * 🔴 The validation covers BOTH shapes — the AS-SELECT merge, whose scripts `CreateTable
    * .validate()` never looks at (`case Left(select) => select.validate()` validates the QUERY),
    * and the explicit column list, which the parser has already validated, so the second pass is
    * free. Deliberately the same message and status as the ALTER hook in `alterExistingIndex`: BIDC
    * run 2's D-1 finding is that two DDL routes disagreeing about one rejection is invisible from
    * either branch alone.
    */
  private def ctasTargetTable(
    indexName: String,
    create: CreateTable,
    single: Option[SingleSearch],
    replacing: Boolean
  ): Either[ElasticError, Target] = {
    // A CTAS that reads its own target. One that REPLACES it may: its rows are built beside the
    // target, which is deleted once they are all there (`replaceWithRows`). It is refused where
    // that does not hold: a new table (there is nothing to read); a partitioned one, whose index is
    // deleted before its rows are written; and a JOIN, which core cannot run.
    //
    // An expression reads the target when it names it exactly, or -- when the statement REPLACES
    // the target -- when it is a wildcard or comma-list expression that matches it by THE pattern
    // rule the schema cache and the remembered misses use (`IndicesApi.patternKeysReading`) and
    // does not EXCLUDE it (`logs_*,-logs_1`). The rule ignores exclusions, which is right for
    // invalidation and too wide for a refusal, so the exclusion is read here, within the same
    // expression. A CTAS into a NEW name the pattern matches destroys nothing and runs. Nothing is
    // RESOLVED: an Elasticsearch ALIAS and a qualified reference spelled differently are UNCOVERED,
    // deliberately -- reading them needs the round trip this check runs before.
    def readsTarget(expression: Seq[String]): Boolean =
      expression.contains(indexName) || (replacing && readsIndex(expression, indexName))
    val selfRead = single.exists(readExpressions(_).exists(readsTarget))
    if (
      (selfRead && (!replacing || create.partitioned)) ||
      single.exists(joinedExpressions(_).exists(readsTarget))
    ) return Left(selfReadRefusal(indexName))

    val (declared, population): (Table, Option[Insert]) =
      single match {
        case Some(single) =>
          single.from.tables.map(_.name).toSet.headOption match {
            case Some(from) =>
              api.loadSchema(from) match {
                case ElasticSuccess(fromSchema) =>
                  // 🔴 The refusals of the SELECT the population runs -- a TYPE refusal (`MAX(d)
                  // / 1000`, `d + d2`), a partition key or an `ARRAY_AGG` LIMIT over a list of
                  // indices, an invalid date literal, a list member that does not exist -- are
                  // asked HERE, before the target is created or -- `OR REPLACE` -- a new one is built
                  // beside it: no type is refused when a statement is parsed (the lead's ruling of
                  // 2026-10-05), so a refusal raised only when it runs comes after a new table was
                  // created. NOT a WHERE subquery's own refusals: describe's mode leaves its body
                  // unresolved, so they come when the statement runs (`judgedPopulation`) -- before
                  // anything is created on `withKeysChecked`'s route, which runs the SELECT first.
                  val insert: Insert = judgedPopulation(indexName, single) match {
                    case Right(statement) => statement
                    case Left(error)      => return Left(error)
                  }
                  // we update the schema based on the DQL select clause
                  val merged = fromSchema.mergeWithSearch(single)
                  // SCHEMA-6 (D2) -- a column the SELECT declares a list of lists (`ARRAY_AGG` of a
                  // list column) is refused by name, before the target is created or replaced
                  merged.columns.iterator
                    .flatMap(app.softnetwork.elastic.sql.schema.nestedArrayRefusal(_))
                    .toList
                    .headOption
                    .foreach { reason =>
                      val error = ElasticError(
                        message = reason,
                        statusCode = Some(400),
                        operation = Some("schema")
                      )
                      logger.error(s"❌ ${error.message}")
                      return Left(error)
                    }
                  val target = merged
                    .copy(
                      name = indexName, // set index name
                      settings = copyableSettings(
                        fromSchema.settings
                      ) // remove settings that cannot be copied
                        - "default_pipeline"
                        - "final_pipeline"
                    )
                  (target, Some(insert))
                case ElasticFailure(elasticError) =>
                  val error = ElasticError(
                    message =
                      s"Error retrieving source schema $from for DQL in CREATE TABLE: ${elasticError.message}",
                    statusCode = elasticError.statusCode,
                    operation = Some("schema")
                  )
                  logger.error(s"❌ ${error.message}")
                  return Left(error)
              }
            case _ =>
              val error =
                ElasticError(
                  message = s"Source index not specified for DQL in CREATE TABLE.",
                  statusCode = Some(400),
                  operation = Some("schema")
                )
              logger.error(s"❌ ${error.message}")
              return Left(error)
          }
        case _ =>
          (create.schema, None)
      }
    val (table, ownPipeline) = withOwnPipeline(declared)

    validateScriptReferences(table) match {
      case Left(reason) =>
        Left(
          ElasticError(
            message = s"Invalid computed column in CREATE TABLE $indexName: $reason",
            statusCode = Some(400),
            operation = Some("ddl")
          )
        )
      // the partition key a SELECT copies from its source: the rows go to `<t>-<date>`
      case Right(_) if selfRead && table.partitionBy.isDefined => Left(selfReadRefusal(indexName))
      case Right(_) =>
        declaredPipelines(table).foldLeft[Either[ElasticError, Target]](
          Right(Target(table, population, warnings = ownPipeline ++ pipelinesOfOthers(table)))
        ) {
          case (Right(target), pipeline) =>
            namedPipeline(table, pipeline, replacing).map { named =>
              target.copy(
                kept = if (named.written) target.kept else target.kept :+ pipeline.name,
                warnings = target.warnings ++ named.warnings
              )
            }
          case (refused, _) => refused
        }
    }
  }

  /** What a CREATE TABLE does with a pipeline it names ([[namedPipeline]]).
    *
    * @param written
    *   it writes it; else it runs it as it is
    * @param warnings
    *   what its answer says of it
    */
  private case class NamedPipeline(written: Boolean, warnings: Seq[String] = Nil)

  /** What a CREATE TABLE of `table` does with the pipeline `declared`, which holds what the table
    * declares under the name its settings give it, or core's.
    *
    *   - It is written when no pipeline has that name, or when it is the table's and nothing else
    *     runs it. It is the table's when its name is the one core gives (`SHOW CREATE TABLE` names
    *     it), when the table in place runs it, when it was written for a table of that name, since
    *     dropped ([[StoredPipeline.isWrittenFor]]), or when nothing it holds is lost. When the
    *     others that run it cannot all be read, it is written and the answer says so.
    *   - It is run as it is when it holds the same processors. In another order, it is written
    *     unless another table runs it, whose computed columns may depend on that order.
    *   - `Left`, nothing is created: the processors of another table, or of the user, would be
    *     replaced.
    *
    * No request for a pipeline core named, one GET for a name nobody has, four at most.
    *
    * @param replacing
    *   there is an index of the name of the table
    */
  private def namedPipeline(
    table: Table,
    declared: IngestPipeline,
    replacing: Boolean
  ): Either[ElasticError, NamedPipeline] = {
    val indexName = table.name
    val name = declared.name
    val setting = pipelineSetting(declared.pipelineType)

    def refused(state: String, ways: String): Either[ElasticError, NamedPipeline] =
      Left(
        pipelineRefusal(
          s"CREATE TABLE $indexName",
          name,
          state,
          "the processors of the table would replace those it holds, so nothing was created or " +
          s"replaced. Leave $setting out of the settings$ways"
        )
      )

    // a pipeline of the table: written, or what is done when others run it
    def writtenUnless(
      shared: String => Either[ElasticError, NamedPipeline]
    ): Either[ElasticError, NamedPipeline] = {
      val others = runElsewhere(name, table, Seq(indexName))
      if (others.names.nonEmpty) shared(runIt(others.names))
      else Right(NamedPipeline(written = true, changedFor(name, others).toList))
    }

    def over(json: String): Either[ElasticError, NamedPipeline] = {
      val stored = declared.over(json)
      if (stored.exists(_.ordered)) Right(NamedPipeline(written = false))
      else if (stored.exists(_.changes.isEmpty))
        writtenUnless(why =>
          Right(
            NamedPipeline(
              written = false,
              warnings = Seq(
                s"The pipeline '$name' was not written: it holds the processors of $indexName in " +
                s"another order, and $why. If a computed column of $indexName reads another one, " +
                s"leave $setting out of the settings: the table then has a pipeline of its own"
              )
            )
          )
        )
      else {
        val own: ElasticResult[Boolean] =
          if (stored.exists(s => s.losesNothing || s.isWrittenFor(indexName))) ElasticSuccess(true)
          else runsPipeline(indexName, declared, replacing)
        def notItsOwn(state: String): Either[ElasticError, NamedPipeline] =
          refused(
            state,
            ", then use ALTER PIPELINE " +
            s"${ownPipelineName(indexName, IngestPipelineType.Default)} ADD PROCESSOR to add " +
            "yours to the table's own, or name a pipeline that does not exist. If " +
            s"'$name' is left from a dropped table, run DROP PIPELINE $name first"
          )
        own match {
          case ElasticSuccess(true) =>
            writtenUnless(refused(_, ", or name a pipeline that does not exist"))
          case ElasticSuccess(_) => notItsOwn("is not the table's")
          case ElasticFailure(error) =>
            notItsOwn(
              s"may not be the table's, whose settings could not be read (${reasonOf(error)})"
            )
        }
      }
    }

    if (isOwnName(indexName, declared)) Right(NamedPipeline(written = true))
    else
      api.pipelineNameRefusal(name) match {
        case Some(error) => Left(error.copy(operation = Some("schema")))
        case None =>
          api.getPipeline(name) match {
            case ElasticSuccess(Some(json)) => over(json)
            case ElasticSuccess(_)          => Right(NamedPipeline(written = true))
            case ElasticFailure(error)      => Left(error.copy(operation = Some("schema")))
          }
      }
  }

  /** The table other than `table` whose pipeline of the type `pipelineType` core names `pipeline`.
    */
  private def otherTableOf(
    pipeline: String,
    pipelineType: IngestPipelineType,
    table: Table
  ): Option[String] = {
    val suffix = ownPipelineName("", pipelineType)
    Some(pipeline.stripSuffix(suffix)).filter { other =>
      other.nonEmpty && other != pipeline && other != table.name
    }
  }

  /** `table`, with a default pipeline of its own when its settings name the one core gives ANOTHER
    * table, as the output of that table's SHOW CREATE TABLE does once the table is renamed; and
    * what the answer says of it.
    *
    * The processors of that pipeline are those the columns declare, and `table` declares its own:
    * on the other's pipeline, a statement on either table would change the rows of both. Not a
    * final pipeline: no column declares its processors, so the table would lose them. No request.
    */
  private def withOwnPipeline(table: Table): (Table, Seq[String]) = {
    val others = for {
      name  <- table.defaultPipelineName
      other <- otherTableOf(name, IngestPipelineType.Default, table)
    } yield name -> other
    others match {
      case Some((name, other)) =>
        val own = ownPipelineName(table.name, IngestPipelineType.Default)
        (
          table.copy(settings = table.settings - "default_pipeline"),
          Seq(
            s"The table ${table.name} runs a pipeline of its own, '$own': '$name' is the name of " +
            s"the pipeline of a table named $other. The processors added to '$name' are not in " +
            s"'$own'"
          )
        )
      case _ => (table, Nil)
    }
  }

  /** What the answer of a CREATE TABLE says of each pipeline `table` runs whose name is the one
    * core gives a pipeline of another table: a statement on that table writes it as its own,
    * whoever runs it. No request.
    */
  private def pipelinesOfOthers(table: Table): Seq[String] = {
    val named = Seq(
      "default_pipeline" -> table.defaultPipelineName,
      "final_pipeline"   -> table.finalPipelineName
    )
    named.flatMap { case (setting, pipeline) =>
      for {
        name         <- pipeline.toList
        pipelineType <- Seq(IngestPipelineType.Default, IngestPipelineType.Final)
        other        <- otherTableOf(name, pipelineType, table).toList
      } yield {
        s"The pipeline '$name' is the one of a table named $other: a statement that changes it " +
        s"there changes the rows written to ${table.name} too. Leave $setting out of the " +
        s"settings: ${table.name} then has a pipeline of its own"
      }
    }
  }

  /** The name core gives a pipeline of the table `indexName` whose settings name none. */
  private def ownPipelineName(indexName: String, pipelineType: IngestPipelineType): String =
    Table(name = indexName, columns = Nil).declaredPipeline(pipelineType).name

  private def isOwnName(indexName: String, pipeline: IngestPipeline): Boolean =
    pipeline.name == ownPipelineName(indexName, pipeline.pipelineType)

  private def pipelineSetting(pipelineType: IngestPipelineType): String =
    if (pipelineType == IngestPipelineType.Final) "final_pipeline" else "default_pipeline"

  /** Does the table in place, an index or -- partitioned -- an index template, run `pipeline` as
    * the table declares it? Read live: a schema is remembered for minutes. A template that cannot
    * be read is not the table's.
    */
  private def runsPipeline(
    indexName: String,
    pipeline: IngestPipeline,
    isIndex: Boolean
  ): ElasticResult[Boolean] = {
    val setting = Seq(pipelineSetting(pipeline.pipelineType))
    if (isIndex)
      api
        .indexPipelines(indexName)
        .map(IndexMigration.running(_, pipeline.name, setting).nonEmpty)
    else
      ElasticSuccess(
        api
          .templatePipelines()
          .map(IndexMigration.running(_, pipeline.name, setting).contains(indexName))
          .getOrElse(false)
      )
  }

  /** The others that run a pipeline ([[runElsewhere]]).
    *
    * @param names
    *   those found, indices and index templates
    * @param unread
    *   what could not be read, where there may be others, and why
    */
  private case class Others(names: Seq[String], unread: Option[String])

  /** The indices and the index templates that run `pipeline`, but those of `table`: its index, its
    * template, its partitions and a temporary index a failure left. Each of the two reads counts
    * when the other fails.
    *
    * Not seen: an index this user may not see, a component template, a legacy template from 7.8 on,
    * and a client that names the pipeline in its requests.
    *
    * @param own
    *   the names of the index of the table
    */
  private def runElsewhere(pipeline: String, table: Table, own: Seq[String]): Others = {
    val indices = api.indexPipelines("*,.*").map(IndexMigration.running(_, pipeline))
    val templates = api.templatePipelines().map(IndexMigration.running(_, pipeline))
    // without them, `<table>-2024-01-01` is a table of its own
    val partitioned =
      table.partitionBy.isDefined || templates.getOrElse(Nil).contains(table.name)
    val partition = partitionPrefix(table.name)
    def isTable(name: String): Boolean =
      own.exists(index => name == index || name.startsWith(s"$index~tmp~")) || (
        partitioned && name.startsWith(partition) &&
        name.stripPrefix(partition).matches("\\d{4}-\\d{2}-\\d{2}")
      )
    val unread =
      Seq("indices" -> indices.error, "index templates" -> templates.error).collect {
        case (what, Some(error)) => s"the $what could not be read (${reasonOf(error)})"
      }
    Others(
      (indices.getOrElse(Nil) ++ templates.getOrElse(Nil)).distinct.filterNot(isTable).sorted,
      if (unread.isEmpty) None else Some(unread.mkString(" and "))
    )
  }

  /** Why a read failed: its status, as the message of a client holds the request and the whole
    * answer, but for a 500, which a client also gives an answer it could not read.
    */
  private def reasonOf(error: ElasticError): String =
    error.statusCode
      .filter(_ != 500)
      .fold(GatewayApi.excerpt(error.message))(code => s"HTTP $code")

  /** What a message says of `others`, which run a pipeline. */
  private def runIt(others: Seq[String]): String =
    others.toList match {
      case one :: Nil        => s"'$one' runs it"
      case one :: two :: Nil => s"'$one' and '$two' run it"
      case all               => s"'${all.head}' and ${all.size - 1} others run it"
    }

  private def pipelineRefusal(
    statement: String,
    pipeline: String,
    state: String,
    why: String
  ): ElasticError = {
    val error = ElasticError(
      // ASCII only: customer-facing, and the lint job sets no `-encoding`.
      message = s"$statement: the pipeline '$pipeline' exists and $state: $why.",
      statusCode = Some(400),
      operation = Some("schema")
    )
    logger.error(s"❌ ${error.message}")
    error
  }

  /** TF-2d-F6 -- the population statement of `CREATE TABLE <target> AS <select>`, JUDGED before
    * either route touches the target, then RUN as judged: `INSERT INTO <target> AS <select> ON
    * CONFLICT DO NOTHING`, parsed once ([[IndicesApi.parseInsertQuery]], the run's own parse -- a
    * rendering the parser rejects is refused here) and its SELECT resolved by the run's own resolve
    * body ([[SearchApi.resolveWithSchema]]) in `describe`'s mode, which executes nothing: the
    * merged schema of a list of indices or a pattern, the temporal literals, a WHERE subquery's
    * shape (a body that is no query, a correlation -- not the body itself: below), an explicit
    * path's reload, and the refusals of each. A refusal answers `operation = "schema"`, its status
    * and message unchanged. The routes hand the returned statement to the AST `insertByQuery`: the
    * statement judged is the statement run (#292).
    *
    * Before, a second derivation stood here -- the SELECT validated against its FIRST source's
    * schema alone -- so a refusal only the run raised (over `a,b`, an invalid date literal, a
    * missing list member) came once the target was touched.
    *
    * Still raised when the statement runs, so AFTER a plain CTAS's create (whose index no failure
    * removes, `createNonExistentIndex`); an `OR REPLACE` then leaves its target as it was
    * ([[replaceWithRows]]). But on the route [[withKeysChecked]] takes (an aggregation into a
    * template PRIMARY KEY, `IndicesApi.checksNullKeys`), which runs the SELECT, its WHERE
    * subqueries included, before any DDL: there every item below but Elasticsearch's errors while
    * copying is raised before anything is created:
    *   - a WHERE subquery's own refusals. Describe's mode never resolves its body
    *     (`SubqueryResolver.resolveOne`, `case None if !executes`), so the body's resolve refusals
    *     (a type, a date literal: the inner search's own resolve, surfaced by
    *     `SubqueryResolver.run`), `SubqueryResolver.bounded`'s LIMIT/OFFSET window beyond
    *     `MaxTerms` (decided without executing) and the refusals of its answer (too many values; a
    *     scalar subquery's several rows or multi-valued cell) come only when phase one executes;
    *   - a client module's translation refusal (Elasticsearch 6);
    *   - Elasticsearch's own errors on the query or while copying.
    */
  private def judgedPopulation(
    indexName: String,
    single: SingleSearch
  ): Either[ElasticError, Insert] = {
    def refused(error: ElasticError): Either[ElasticError, Insert] = {
      val refusal = error.copy(operation = Some("schema"))
      logger.error(s"❌ ${refusal.message}")
      Left(refusal)
    }
    api.parseInsertQuery(
      indexName,
      s"INSERT INTO $indexName AS ${single.sql} ON CONFLICT DO NOTHING"
    ) match {
      case ElasticFailure(error) => refused(error)
      case ElasticSuccess(insert) =>
        insert.values match {
          case Left(select: SingleSearch) =>
            api.resolveWithSchema(select, executeSubqueries = false) match {
              case ElasticSuccess(_)     => Right(insert)
              case ElasticFailure(error) => refused(error)
            }
          // the rendering of a SELECT re-parsed as something else: what the run refuses
          // (`runInsertByQuery`), refused before the target is touched
          case _ =>
            refused(
              ElasticError(
                message = "INSERT AS SELECT requires a SELECT statement",
                statusCode = Some(400),
                index = Some(indexName)
              )
            )
        }
    }
  }

  /* Create index / template for non-existent index
   */
  private def createNonExistentIndex(
    indexName: String,
    validatedTable: Table,
    partitioned: Boolean,
    population: Option[Insert],
    checked: Option[Array[String]],
    kept: Seq[String]
  )(implicit system: ActorSystem): Future[ElasticResult[QueryResult]] = {
    implicit val ec: ExecutionContext = system.dispatcher
    // index does not exist, proceed with creation
    logger.info(s"✅ Creating index $indexName.")
    // built and validated by `ctasTargetTable`, before this route -- or `replaceExistingIndex`'s
    // delete -- was entered; its pipelines are created first, if it declares any
    val pipelines = declaredPipelines(validatedTable)
    val written = pipelines.filterNot(pipeline => kept.contains(pipeline.name))
    installPipelines(indexName, written, theTable = true) match {
      case ElasticFailure(elasticError) =>
        return Future.successful(ElasticFailure(elasticError.copy(operation = Some("schema"))))
      case ElasticSuccess(_) =>
    }
    val table: Table = running(validatedTable, pipelines)

    // create index / template
    createIndexOrTemplate(table, partitioned = partitioned) match {
      case ElasticSuccess(_) =>
        // index / template created successfully
        population match {
          case Some(insert) =>
            // populate index based on DQL: the statement `ctasTargetTable` judged, not re-parsed
            logger.info(
              s"🚚 Populating index $indexName based on DQL."
            )
            // TF-2c (A-13) -- the documents `withKeysChecked` read before any DDL, bulked as they
            // are; every other CTAS populates as main does
            val result = checked match {
              case Some(documents) => api.insertCheckedByQuery(indexName, insert, documents)
              case None            => api.insertByQuery(indexName, insert, refresh = true)
            }
            result.map {
              case ElasticSuccess(res) =>
                logger.info(
                  s"✅ Index $indexName populated successfully (${res.inserted} documents indexed)."
                )
                ElasticResult.success(res)
              case ElasticFailure(elasticError) =>
                ElasticFailure(
                  elasticError.copy(operation = Some("schema"))
                )
            }
          case _ =>
            // no population needed
            Future.successful(ElasticResult.success(DdlResult(true)))
        }
      case ElasticFailure(elasticError) =>
        // error creating index / template
        Future.successful(
          ElasticFailure(
            elasticError.copy(operation = Some("schema"))
          )
        )
    }
  }

  /** Writes `pipeline`, one the table `indexName` runs -- or, not `theTable`, its temporary index.
    * One whose name the settings of the table give says whose it is
    * ([[PipelineApi.createPipelineOf]]).
    */
  private def writePipeline(
    indexName: String,
    pipeline: IngestPipeline,
    theTable: Boolean = true
  ): ElasticResult[Boolean] =
    if (theTable && !isOwnName(indexName, pipeline)) api.createPipelineOf(indexName, pipeline)
    else
      api.pipeline(
        CreatePipeline(pipeline.name, pipeline.pipelineType, processors = pipeline.processors)
      )

  /* Create ingesting pipeline for index
   */
  private def createIndexPipeline(
    indexName: String,
    pipeline: IngestPipeline,
    theTable: Boolean
  ): ElasticResult[Boolean] = {
    logger.info(
      s"🔧 Creating ${pipeline.pipelineType.name} ingesting pipeline ${pipeline.name} for index $indexName."
    )
    writePipeline(indexName, pipeline, theTable) match {
      case success @ ElasticSuccess(true) =>
        logger.info(s"✅ Pipeline ${pipeline.name} created successfully.")
        success
      case ElasticSuccess(_) =>
        // pipeline creation failed
        val error =
          ElasticError(
            message = s"Failed to create pipeline ${pipeline.name}.",
            statusCode = Some(500),
            operation = Some("schema")
          )
        logger.error(s"❌ ${error.message}")
        ElasticFailure(error)
      case failure @ ElasticFailure(_) =>
        failure
    }

  }

  /* Create index or template based on partitioning
   */
  private def createIndexOrTemplate(table: Table, partitioned: Boolean): ElasticResult[Boolean] = {
    val indexName = table.name
    if (partitioned) {
      // create index template
      api.createTemplate(indexName, table.indexTemplate) match {
        case success @ ElasticSuccess(true) =>
          // the table's name now answers a schema lookup through its template: the schema of the
          // template it replaces, or a 404 remembered for it, or for a pattern or list it matches,
          // must not outlive this statement
          api.invalidateSchema(indexName)
          logger.info(s"✅ Template $indexName created successfully.")
          success
        case ElasticSuccess(_) =>
          // template creation failed
          val error =
            ElasticError(
              message = s"Failed to create template $indexName.",
              statusCode = Some(500),
              operation = Some("schema")
            )
          logger.error(s"❌ ${error.message}")
          ElasticFailure(error)
        case failure @ ElasticFailure(error) =>
          logger.error(s"❌ ${error.message}")
          failure
      }
    } else {
      // create index
      api.createIndex(
        index = indexName,
        settings = table.indexSettings,
        mappings = Some(table.indexMappings),
        aliases = table.indexAliases
      ) match {
        case success @ ElasticSuccess(true) =>
          // index created successfully: nor must the schema of a template of its name
          api.invalidateSchema(indexName)
          success
        case ElasticSuccess(_) =>
          // index creation failed
          val error =
            ElasticError(
              message = s"Failed to create index $indexName.",
              statusCode = Some(500),
              operation = Some("schema")
            )
          logger.error(s"❌ ${error.message}")
          ElasticFailure(error)
        case failure @ ElasticFailure(_) =>
          failure
      }
    }
  }

  /** The rewrite of the live `pipelineType` pipeline of an ALTERed table.
    *
    * @param before
    *   the table as loaded, before the statement: it decides which live processors the table owns
    * @param after
    *   the table the statement makes
    */
  private def loadTablePipelineDiff(
    before: Table,
    after: Table,
    pipelineType: IngestPipelineType,
    updatedPipelineName: Option[String],
    existingPipelineName: Option[String]
  ): ElasticResult[Option[PipelineRewrite]] = {
    val table = after
    updatedPipelineName match {
      case Some(pipelineName) =>
        val renamed = !existingPipelineName.contains(pipelineName)
        // the table runs another one, and no statement gives it this one: it may name its own, or
        // one that holds the same
        def tablesOwn(json: String): Boolean =
          pipelineName == ownPipelineName(table.name, pipelineType) ||
          before.declaredPipeline(pipelineType).isStoredAs(json)
        if (renamed)
          logger.info(
            s"🔄 ${pipelineType.name} ingesting pipeline for index ${table.name} has been updated to $pipelineName."
          )
        // load new pipeline
        val live: ElasticResult[Option[String]] =
          (if (renamed) api.pipelineNameRefusal(pipelineName) else None) match {
            case Some(error) => ElasticFailure(error)
            case None        => api.getPipeline(pipelineName)
          }
        live match {
          case ElasticSuccess(Some(json)) if renamed && !tablesOwn(json) =>
            val setting = pipelineSetting(pipelineType)
            ElasticFailure(
              pipelineRefusal(
                s"ALTER TABLE ${table.name}",
                pipelineName,
                "is not the table's",
                "an ALTER TABLE leaves a table the pipelines it runs, so nothing was changed. " +
                (existingPipelineName.orElse(before.defaultPipelineName) match {
                  case Some(own) =>
                    s"Use ALTER PIPELINE $own ADD PROCESSOR to add yours to its own"
                  case None =>
                    s"It runs no ${setting.replace('_', ' ')}: set index.$setting with the " +
                      "update settings API of Elasticsearch"
                })
              )
            )
          case ElasticSuccess(maybePipeline) if maybePipeline.isDefined =>
            val json = maybePipeline.get
            val pipeline = IngestPipeline(
              name = pipelineName,
              json = json,
              pipelineType = Some(pipelineType)
            )
            // compute diff for pipeline update
            //
            // 🔴 21.8 Part F.1 — this read `table.defaultPipeline` for BOTH pipeline types, so what
            // had just been read back under the FINAL name was compared against the DEFAULT
            // pipeline. Measured: the Final-typed entries the caller applies are the same either
            // way, but the old comparison also produced Default-typed `ProcessorAdded` entries that
            // `alterExistingIndex` splices in and applies as default-pipeline changes.
            //
            // 🔴 The comparison was against what the table DECLARES alone, so every live processor
            // the table did not declare (added with ALTER PIPELINE, through the Elasticsearch API,
            // or the whole of a pipeline set outside elasticsql) diffed as removed and the ALTER
            // deleted it. `rewrite` keeps them: see `IngestPipeline.rewrite`.
            val rewrite = pipeline.rewrite(
              before.declaredPipeline(pipelineType),
              after.declaredPipeline(pipelineType),
              json
            )
            if (rewrite.undeclared.nonEmpty)
              logger.info(
                s"Keeping ${rewrite.undeclared.size} processor(s) of the " +
                s"${pipelineType.name.toLowerCase} pipeline $pipelineName that table ${table.name} " +
                s"does not declare: ${rewrite.undeclared.map(_.sql).mkString(", ")}"
              )
            ElasticSuccess(Some(rewrite))
          case ElasticSuccess(_) =>
            val error =
              ElasticError(
                message =
                  s"${pipelineType.name} ingesting pipeline $pipelineName for index ${table.name} not found.",
                statusCode = Some(404),
                operation = Some("schema")
              )
            logger.error(s"❌ ${error.message}")
            ElasticFailure(error)
          case ElasticFailure(elasticError) =>
            val error =
              ElasticError(
                message =
                  s"Error retrieving ${pipelineType.name} ingesting pipeline $pipelineName for index ${table.name}: ${elasticError.message}",
                statusCode = elasticError.statusCode,
                operation = Some("schema")
              )
            logger.error(s"❌ ${error.message}")
            ElasticFailure(error)
        }
      case _ => ElasticSuccess(None)
    }
  }

  /** 🔴 A live pipeline's rewrite is installed whole (CREATE OR REPLACE), never as ALTER PIPELINE
    * statements: those are re-read and re-rendered through the typed model, which would silently
    * change the processors the table does not declare. Every other key of the stored pipeline
    * (`on_failure`, `version`, `_meta`) is kept as Elasticsearch returned it, and so is its
    * `description` unless elasticsql wrote it: see `PipelineApi.replacePipeline`.
    */
  private def installRewrite(
    pipelineName: String,
    rewrite: Option[PipelineRewrite]
  ): Option[ElasticResult[Boolean]] =
    rewrite.filter(_.written.processors.nonEmpty).map { rw =>
      api.replacePipeline(rw.written.copy(name = pipelineName), rw.stored, rw.previous)
    }

  private def applyUpdatesInPlace(
    indexName: String,
    updated: Table,
    diff: TableDiff,
    defaultPipelineRewrite: Option[PipelineRewrite],
    finalPipelineRewrite: Option[PipelineRewrite]
  ): Either[ElasticError, Boolean] = {

    val mappingUpdate =
      if (diff.mappings.nonEmpty || diff.columns.nonEmpty)
        api.setMapping(indexName, updated.indexMappings)
      else ElasticSuccess(true)

    val settingsUpdate =
      if (diff.settings.nonEmpty)
        api.updateSettings(
          indexName,
          // the settings the statement changes alone: Elasticsearch refuses an update that names the
          // number of shards, or a setting it generates. A null resets the one it drops
          updated
            .copy(settings =
              diff.settings
                .foldLeft(sql.ObjectValue.empty) {
                  case (changed, SettingSet(key, value)) => changed.set(key, value)
                  case (changed, SettingRemoved(key))    => changed.set(key, sql.Null)
                }
                .value
            )
            .indexSettings
        )
      else ElasticSuccess(true)

    val aliasUpdate =
      if (diff.aliases.nonEmpty)
        api.setAliases(indexName, updated.indexAliases)
      else ElasticSuccess(true)

    val defaultPipelineCreateOrUpdate =
      if (diff.defaultPipeline.nonEmpty) {
        updated.defaultPipelineName match {
          case Some(pipelineName) =>
            logger.info(
              s"🔧 Updating default ingesting pipeline for index $indexName to $pipelineName."
            )
            installRewrite(pipelineName, defaultPipelineRewrite)
              .getOrElse(
                api.pipeline(diff.alterPipeline(pipelineName, IngestPipelineType.Default))
              )
          case None =>
            val pipelineName = updated.defaultPipeline.name
            api.pipeline(
              diff.createPipeline(pipelineName, IngestPipelineType.Default)
            )
        }
      } else ElasticSuccess(true)

    val finalPipelineCreateOrUpdate =
      if (diff.finalPipeline.nonEmpty) {
        updated.finalPipelineName match {
          case Some(pipelineName) =>
            logger.info(
              s"🔧 Updating final ingesting pipeline for index $indexName to $pipelineName."
            )
            installRewrite(pipelineName, finalPipelineRewrite)
              .getOrElse(api.pipeline(diff.alterPipeline(pipelineName, IngestPipelineType.Final)))
          case None =>
            val pipelineName = updated.finalPipeline.name
            api.pipeline(
              diff.createPipeline(pipelineName, IngestPipelineType.Final)
            )
        }
      } else ElasticSuccess(true)

    for {
      _    <- mappingUpdate.toEither
      _    <- settingsUpdate.toEither
      _    <- aliasUpdate.toEither
      _    <- defaultPipelineCreateOrUpdate.toEither
      last <- finalPipelineCreateOrUpdate.toEither
    } yield last
  }

  /** @param defaultPipelineRewrite
    *   the rewrite of the live default pipeline; the migration runs through a pipeline holding only
    *   the declared processors, and the live pipeline is rewritten afterwards only when a processor
    *   the table declares changed
    * @param finalPipelineRewrite
    *   the same for the final pipeline
    */
  private def migrateToNewSchema(
    indexName: String,
    oldSchema: Table,
    newSchema: Table,
    diff: TableDiff,
    defaultPipelineRewrite: Option[PipelineRewrite],
    finalPipelineRewrite: Option[PipelineRewrite]
  ): Either[ElasticError, Boolean] = {

    // create temporary index name
    val tmpIndex = IndexMigration.temporaryName(indexName)

    // handle all steps for migration
    var steps = collection.mutable.Seq[() => Either[ElasticError, Boolean]]()

    // handle tmp schema settings updates
    var updatingSchema = newSchema

    // handle target schema settings updates
    var alterTableSettings: Seq[AlterTableSetting] = Seq()

    // handle target schema pipelines creation
    var createOrReplaceTablePipelines: collection.mutable.Seq[() => Either[ElasticError, Boolean]] =
      collection.mutable.Seq()

    // handle target schema pipelines deletion
    var dropTmpPipelines: collection.mutable.Seq[() => Either[ElasticError, Boolean]] =
      collection.mutable.Seq()

    // the names of the temporary pipelines `dropTmpPipelines` deletes, in the same order
    var tmpPipelines: Seq[String] = Seq()

    val (tmpDefaultPipelineName, tmpDefaultPipeline) =
      migratePipeline(
        indexName,
        tmpIndex,
        oldSchema.defaultPipeline,
        newSchema.defaultPipeline,
        diff,
        defaultPipelineRewrite
      )

    tmpDefaultPipelineName match {
      case Some(pipelineName) =>
        updatingSchema = updatingSchema.setDefaultPipelineName(pipelineName)
        // 🔴 The rewrite is installed only when it is the pipeline the setting is restored to.
        // `newSchema` carries the loaded table's pipelines, so one renamed in the same statement
        // is not the one the index ends on: writing the rewrite to it would leave the
        // declared change off the index. That case writes the declaration, as before.
        val rewritten =
          defaultPipelineRewrite.filter(_.written.name == newSchema.defaultPipeline.name)
        val target = rewritten.map(_.written).getOrElse(newSchema.defaultPipeline)
        if (target.processors.nonEmpty) {
          alterTableSettings :+=
            AlterTableSetting(
              "default_pipeline",
              sql.StringValue(newSchema.defaultPipeline.name)
            )
          // only a change to a processor the table declares rewrites the live pipeline; otherwise
          // it is left exactly as it is
          if (diff.defaultPipeline.nonEmpty)
            createOrReplaceTablePipelines :+= { () =>
              installRewrite(target.name, rewritten)
                .getOrElse(writePipeline(indexName, target))
                .toEither
            }
          if (pipelineName != NoPipeline) {
            tmpPipelines :+= pipelineName
            dropTmpPipelines :+= { () =>
              api.pipeline(DropPipeline(pipelineName, ifExists = true)).toEither
            }
          }
        }
      case None => // do Nothing
    }

    val (tmpFinalPipelineName, tmpFinalPipeline) =
      migratePipeline(
        indexName,
        tmpIndex,
        oldSchema.finalPipeline,
        newSchema.finalPipeline,
        diff,
        finalPipelineRewrite
      )

    tmpFinalPipelineName match {
      case Some(pipelineName) =>
        updatingSchema = updatingSchema.setFinalPipelineName(pipelineName)
        val rewritten = finalPipelineRewrite.filter(_.written.name == newSchema.finalPipeline.name)
        val target = rewritten.map(_.written).getOrElse(newSchema.finalPipeline)
        if (target.processors.nonEmpty) {
          alterTableSettings :+=
            AlterTableSetting(
              "final_pipeline",
              sql.StringValue(newSchema.finalPipeline.name)
            )
          if (diff.finalPipeline.nonEmpty)
            createOrReplaceTablePipelines :+= { () =>
              installRewrite(target.name, rewritten)
                .getOrElse(writePipeline(indexName, target))
                .toEither
            }
          if (pipelineName != NoPipeline) {
            tmpPipelines :+= pipelineName
            dropTmpPipelines :+= { () =>
              api.pipeline(DropPipeline(pipelineName, ifExists = true)).toEither
            }
          }
        }
      case None => // do Nothing
    }

    // migrate index with updated schema; a failure is rolled back by `migrateIndex`, whose error
    // says where the documents are
    val migrate: () => Either[ElasticError, Boolean] =
      () =>
        {
          api.migrateIndex(
            index = indexName,
            tempIndex = tmpIndex,
            mapping = updatingSchema.indexMappings,
            settings = updatingSchema.indexSettings,
            aliases = updatingSchema.indexAliases,
            original = IndexBackup(
              mapping = oldSchema.indexMappings,
              settings = oldSchema.indexSettings,
              aliases = oldSchema.indexAliases
            )
          ) match {
            case ElasticFailure(err) =>
              logger.error(s"❌ Failed to perform migration for index $indexName: ${err.message}")
              ElasticFailure(err.copy(operation = Some("schema")))

            case success @ ElasticSuccess(_) =>
              logger.info(
                s"🔄 Migration performed successfully for index $indexName to temporary index $tmpIndex."
              )
              success
          }
        }.toEither

    val updateTableSettings =
      () => {
        if (alterTableSettings.nonEmpty) {
          logger.info(
            s"🔧 Applying $indexName new pipeline settings [${alterTableSettings.map(_.sql).mkString(", ")}]."
          )
          // the settings alone (story TF-1c, A-13): `updatingSchema` is the table this ALTER
          // merged, its computed columns already re-derived, and only `indexSettings` is read
          // here -- a second `merge` would parse and render every one of them again. The restore
          // of a failed migration runs this same step.
          // 🔴 The pipelines alone: the index was created with every other setting, and an update
          // refuses those that are final (`sort.*`), once the documents are migrated.
          val pipelines =
            updatingSchema.copy(settings = ListMap.empty).mergeSettings(alterTableSettings)
          api.updateSettings(indexName, pipelines.indexSettings).toEither
        } else Right(true)
      }

    steps ++= Seq(
      tmpDefaultPipeline,
      tmpFinalPipeline,
      migrate
    )
    val afterMigration = (createOrReplaceTablePipelines :+ updateTableSettings) ++ dropTmpPipelines

    def run(
      all: collection.Seq[() => Either[ElasticError, Boolean]]
    ): Either[ElasticError, Boolean] =
      all.foldLeft(Right(true): Either[ElasticError, Boolean]) {
        case (Left(err), _) => Left(err)
        case (_, step)      => step()
      }

    // 🔴 From here the documents are migrated and the index runs the migration pipeline. A step
    // that fails must not leave it there: the pipeline settings are restored, and then the
    // temporary pipeline this migration created is dropped. It is dropped only once the index no
    // longer names it.
    def restorePipelineSettings(reason: String): Unit = {
      logger.error(
        s"Index $indexName was migrated but the pipeline update failed: $reason. Restoring its pipeline settings."
      )
      val notRestored: Option[String] = scala.util.Try(updateTableSettings()) match {
        case scala.util.Success(Right(_))  => None
        case scala.util.Success(Left(err)) => Some(err.message)
        case scala.util.Failure(t)         => Some(t.getMessage)
      }
      notRestored match {
        case Some(why) =>
          logger.error(s"Failed to restore the pipeline settings of index $indexName: $why")
        case None =>
          dropTmpPipelines.foreach(drop => scala.util.Try(drop()))
      }
    }

    run(steps) match {
      case Left(error) =>
        Left(withoutTemporaryPipelines(indexName, tmpIndex, tmpPipelines, error))
      case Right(_) =>
        // A step fails in two ways, and both restore: it THROWS (the exception then propagates),
        // or it answers an error RESULT -- a pipeline Elasticsearch refuses (a `split` or a `join`
        // written without its `separator` answers 400) -- which is returned as it was. The error
        // result used to be returned with the index still on the temporary pipeline and the
        // user's own pipeline, unchanged, no longer attached.
        val outcome =
          try run(afterMigration)
          catch {
            case scala.util.control.NonFatal(e) =>
              restorePipelineSettings(e.getMessage)
              throw e
          }
        outcome match {
          case failure @ Left(err) =>
            restorePipelineSettings(err.message)
            failure
          case success => success
        }
    }
  }

  /** The pipeline setting that runs no pipeline (the restore of a failed migration sets it too). */
  private val NoPipeline = IndexMigration.NoPipeline

  /** The pipeline the reindex runs through, and the step that creates it.
    *
    * 🔴 When the live pipeline holds a processor the table does not declare, or a declared one
    * changed, the reindex runs through a pipeline holding ONLY what the table declares after the
    * statement (`_none` if that is nothing): the documents were already processed by the live
    * pipeline once, and a non-idempotent undeclared processor (an `append`, a counter) re-applied
    * by the two reindexes would corrupt them. The declared processors are taken from the table, not
    * from merging the diff into the live pipeline: when a user script collides with a generated one
    * the diff's entries are not the semantic change.
    */
  private def migratePipeline(
    indexName: String,
    tmpIndexName: String,
    oldPipeline: IngestPipeline,
    newPipeline: IngestPipeline,
    diff: TableDiff,
    rewrite: Option[PipelineRewrite]
  ): (Option[String], () => Either[ElasticError, Boolean]) = {
    if (oldPipeline.pipelineType != newPipeline.pipelineType) {
      logger.error(
        s"❌ Cannot change pipeline type from ${oldPipeline.pipelineType.name} to ${newPipeline.pipelineType.name} for index $indexName."
      )
      return (
        None,
        () =>
          Left(
            ElasticError(
              message =
                s"Cannot change pipeline type from ${oldPipeline.pipelineType.name} to ${newPipeline.pipelineType.name} for index $indexName.",
              statusCode = Some(400),
              operation = Some("schema")
            )
          )
      )
    }
    if (oldPipeline.name != newPipeline.name) {
      logger.info(
        s"🔄 ${oldPipeline.pipelineType.name} Ingesting pipeline for index $indexName has been updated to ${newPipeline.name}."
      )
      // create updated default pipeline
      val step: () => Either[ElasticError, Boolean] = { () =>
        api
          .pipeline(
            CreatePipeline(
              name = newPipeline.name,
              pipelineType = newPipeline.pipelineType,
              ifNotExists = false,
              orReplace = true,
              processors = newPipeline.processors
            )
          )
          .toEither
          .flatMap { result =>
            if (result) {
              logger.info(
                s"🔧 Created updated ${oldPipeline.pipelineType.name} ingesting pipeline ${newPipeline.name} for index $tmpIndexName."
              )
              Right(result)
            } else {
              val error =
                ElasticError(
                  message =
                    s"Failed to create ${oldPipeline.pipelineType.name} ingesting pipeline ${newPipeline.name}.",
                  statusCode = Some(500),
                  operation = Some("schema")
                )
              logger.error(s"❌ ${error.message}")
              Left(error)
            }
          }
      }
      (None, step)
    } else {
      val owned = diff.alterPipeline(oldPipeline.name, oldPipeline.pipelineType).isDefined
      val route = owned || rewrite.exists(_.undeclared.nonEmpty)
      (if (route) Some(newPipeline.processors) else None) match {
        case Some(processors) if processors.isEmpty =>
          logger.warn(
            s"${oldPipeline.pipelineType.name} ingesting pipeline ${oldPipeline.name} for index $indexName is not used for reindex: the table declares no processor for it."
          )
          (Some(NoPipeline), () => Right(true))
        case Some(processors) =>
          val tmpDefaultPipeline =
            IndexMigration.temporaryPipelineName(tmpIndexName, oldPipeline.pipelineType)
          logger.warn(
            s"⚠️ Default ingesting pipeline ${oldPipeline.name} for index $indexName has been updated. Creating a temporary pipeline $tmpDefaultPipeline that will be used for reindex."
          )
          val step = () => {
            // create the pipeline the reindex runs through: what the table declares
            api
              .pipeline(
                CreatePipeline(
                  name = tmpDefaultPipeline,
                  pipelineType = oldPipeline.pipelineType,
                  ifNotExists = false,
                  orReplace = true,
                  processors = processors
                )
              )
              .toEither
              .flatMap { result =>
                if (result) {
                  logger.info(
                    s"🔧 Created updated ${oldPipeline.pipelineType.name} ingesting pipeline $tmpDefaultPipeline for index $tmpIndexName."
                  )
                  Right(result)
                } else {
                  val error =
                    ElasticError(
                      message =
                        s"Failed to create ${oldPipeline.pipelineType.name} ingesting pipeline $tmpDefaultPipeline.",
                      statusCode = Some(500),
                      operation = Some("schema")
                    )
                  logger.error(s"❌ ${error.message}")
                  Left(error)
                }
              }
          }
          (Some(tmpDefaultPipeline), step)
        case _ => // no changes to default pipeline
          (None, () => Right(false))
      }
    }
  }
}

class ClusterExecutor(
  api: ClusterApi,
  logger: Logger
) extends Executor[ClusterStatement] {
  override def execute(
    statement: ClusterStatement
  )(implicit system: ActorSystem): Future[ElasticResult[QueryResult]] = {
    statement match {
      case ShowClusterName =>
        api.clusterName match {
          case ElasticSuccess(name) =>
            Future.successful(
              ElasticResult.success(QueryRows(Seq(ListMap("name" -> name))))
            )
          case ElasticFailure(elasticError) =>
            Future.successful(
              ElasticFailure(
                elasticError.copy(operation = Some("cluster"))
              )
            )
        }
    }
  }
}

class LicenseExecutor(
  strategy: LicenseRefreshStrategy
) extends Executor[LicenseStatement] {

  override def execute(
    statement: LicenseStatement
  )(implicit system: ActorSystem): Future[ElasticResult[QueryResult]] =
    statement match {
      case ShowLicense    => Future.successful(executeShowLicense())
      case RefreshLicense => Future.successful(executeRefreshLicense())
    }

  private def executeShowLicense(): ElasticResult[QueryResult] = {
    val mgr = strategy.licenseManager
    val key = mgr.currentLicenseKey
    val graceStatus = mgr.graceStatus match {
      case GraceStatus.NotInGrace => "Active"
      case GraceStatus.EarlyGrace(days) =>
        s"Expired ($days days ago, in grace period)"
      case GraceStatus.MidGrace(days, remaining) =>
        s"Expired ($days days ago, $remaining days until Community fallback)"
    }
    val degradedNote = if (mgr.wasDegraded) " (degraded)" else ""
    val trialNote = if (key.isTrial) " (trial)" else ""
    val row = ListMap[String, Any](
      "license_type"           -> s"${mgr.licenseType}$trialNote$degradedNote",
      "trial"                  -> key.isTrial,
      "platform"               -> key.platform.map(_.name).getOrElse("PRODUCTION"),
      "max_materialized_views" -> formatQuota(mgr.quotas.maxMaterializedViews),
      "max_clusters"           -> formatQuota(mgr.quotas.maxClusters),
      "max_result_rows"        -> formatQuota(mgr.quotas.maxQueryResults),
      "max_joins"              -> formatQuota(mgr.quotas.maxJoins),
      "expires_at"             -> formatExpiry(key.expiresAt),
      "days_remaining"         -> key.daysRemaining.getOrElse(-1L),
      "status"                 -> graceStatus
    )
    ElasticSuccess(QueryRows(Seq(row)))
  }

  private def executeRefreshLicense(): ElasticResult[QueryResult] = {
    val previousTier = strategy.licenseManager.licenseType
    strategy.refresh() match {
      case Right(key) =>
        val row = ListMap[String, Any](
          "previous_tier" -> previousTier.toString,
          "new_tier"      -> key.licenseType.toString,
          "trial"         -> key.isTrial,
          "expires_at"    -> formatExpiry(key.expiresAt),
          "status"        -> "Refreshed",
          "message"       -> ""
        )
        ElasticSuccess(QueryRows(Seq(row)))
      case Left(err) =>
        val currentKey = strategy.licenseManager.currentLicenseKey
        val row = ListMap[String, Any](
          "previous_tier" -> previousTier.toString,
          "new_tier"      -> previousTier.toString,
          "trial"         -> currentKey.isTrial,
          "expires_at"    -> formatExpiry(currentKey.expiresAt),
          "status"        -> "Failed",
          "message"       -> err.message
        )
        ElasticSuccess(QueryRows(Seq(row)))
    }
  }

  private def formatQuota(q: Option[Int]): String =
    q.map(_.toString).getOrElse("unlimited")
  private def formatExpiry(exp: Option[java.time.Instant]): String =
    exp.map(_.toString).getOrElse("never")
}

/** Issue #251 (story 20.9) — FROM-less SELECT: Painless handshake AGAINST Elasticsearch. The
  * statement's LIMIT/OFFSET are applied engine-side on the one assembled row, AFTER the ES
  * round-trip (AD-12) — `LIMIT 0` still connection-checks (AD-8), and the internal rewrite always
  * carries its own `LIMIT 1` so it can never reach scroll/PIT.
  */
class FromlessSelectExecutor(
  evaluator: HandshakeEvaluator,
  logger: Logger
) extends Executor[FromlessSelect] {

  override def execute(
    statement: FromlessSelect
  )(implicit system: ActorSystem): Future[ElasticResult[QueryResult]] = {
    implicit val ec: ExecutionContext = system.dispatcher
    // run(statement) never calls validate(): a programmatic FromlessSelect reaches this
    // executor without the parser's gate — re-run the guards (surviving review critical #5).
    statement.validate() match {
      case Left(reason) =>
        val error =
          ElasticError(message = reason, statusCode = Some(400), operation = Some("sql"))
        logger.error(s"❌ ${error.message}")
        Future.successful(ElasticFailure(error))
      case Right(_) =>
        evaluator.evaluateHandshake(statement).map {
          case ElasticSuccess(row) =>
            val offset = statement.limit.flatMap(_.offset).map(_.offset).getOrElse(0)
            val max = statement.limit.map(_.limit).getOrElse(1)
            ElasticSuccess(
              QueryRows(
                Seq(row).drop(offset).take(max),
                schema = Some(ResultSchemas.of(statement))
              )
            )
          case ElasticFailure(error) => ElasticFailure(error)
        }
    }
  }
}

class DqlRouterExecutor(
  searchExec: SearchExecutor,
  pipelineExec: PipelineExecutor,
  tableExec: TableExecutor,
  watcherExec: WatcherExecutor,
  policyExec: EnrichPolicyExecutor,
  clusterExec: ClusterExecutor,
  licenseExec: LicenseExecutor,
  fromlessExec: FromlessSelectExecutor // issue #251 — see the story 20.9 AD-4′ arity note
) extends Executor[DqlStatement] {

  override def execute(
    statement: DqlStatement
  )(implicit system: ActorSystem): Future[ElasticResult[QueryResult]] = statement match {

    case s: SearchStatement       => searchExec.execute(s)
    case p: PipelineStatement     => pipelineExec.execute(p)
    case t: TableStatement        => tableExec.execute(t)
    case w: WatcherStatement      => watcherExec.execute(w)
    case e: EnrichPolicyStatement => policyExec.execute(e)
    case c: ClusterStatement      => clusterExec.execute(c)
    case l: LicenseStatement      => licenseExec.execute(l)
    // Issue #251 — FROM-less SELECT: Painless handshake AGAINST Elasticsearch.
    case f: FromlessSelect => fromlessExec.execute(f)

    case _ =>
      Future.successful(
        ElasticFailure(
          ElasticError(s"Unsupported DQL statement: $statement", statusCode = Some(400))
        )
      )
  }
}

class DdlRouterExecutor(
  pipelineExec: PipelineExecutor,
  tableExec: TableExecutor,
  watcherExec: WatcherExecutor,
  policyExec: EnrichPolicyExecutor
) extends Executor[DdlStatement] {

  override def execute(
    statement: DdlStatement
  )(implicit system: ActorSystem): Future[ElasticResult[QueryResult]] = statement match {

    case p: PipelineStatement     => pipelineExec.execute(p)
    case t: TableStatement        => tableExec.execute(t)
    case w: WatcherStatement      => watcherExec.execute(w)
    case e: EnrichPolicyStatement => policyExec.execute(e)

    case _ =>
      Future.successful(
        ElasticFailure(
          ElasticError(s"Unsupported DDL statement: $statement", statusCode = Some(400))
        )
      )
  }
}

trait GatewayApi extends IndicesApi with ElasticClientHelpers {
  self: ElasticClientApi =>

  lazy val searchExecutor = new SearchExecutor(
    api = this,
    logger = logger
  )

  lazy val dmlExecutor = new DmlExecutor(
    api = this,
    logger = logger
  )

  lazy val pipelineExecutor = new PipelineExecutor(
    api = this,
    logger = logger
  )

  lazy val tableExecutor = new TableExecutor(
    api = this,
    logger = logger
  )

  lazy val watcherExecutor = new WatcherExecutor(
    api = this,
    logger = logger
  )

  lazy val policyExecutor = new EnrichPolicyExecutor(
    api = this,
    logger = logger
  )

  lazy val clusterExecutor = new ClusterExecutor(
    api = this,
    logger = logger
  )

  lazy val licenseExecutor = new LicenseExecutor(
    strategy = licenseRefreshStrategy // No longer Option — NopRefreshStrategy for Community
  )

  /** Issue #251 — the seam behind the FROM-less SELECT handshake. Today's backend searches the
    * dedicated handshake index; a future Painless-execute-API backend swaps in HERE, touching
    * nothing else (AD-4′).
    */
  lazy val handshakeEvaluator: HandshakeEvaluator =
    new SearchHandshakeEvaluator(api = this, logger = logger)

  lazy val fromlessSelectExecutor = new FromlessSelectExecutor(
    evaluator = handshakeEvaluator,
    logger = logger
  )

  lazy val dqlExecutor = new DqlRouterExecutor(
    searchExec = searchExecutor,
    pipelineExec = pipelineExecutor,
    tableExec = tableExecutor,
    watcherExec = watcherExecutor,
    policyExec = policyExecutor,
    clusterExec = clusterExecutor,
    licenseExec = licenseExecutor,
    fromlessExec = fromlessSelectExecutor
  )

  lazy val ddlExecutor = new DdlRouterExecutor(
    pipelineExec = pipelineExecutor,
    tableExec = tableExecutor,
    watcherExec = watcherExecutor,
    policyExec = policyExecutor
  )

  // ========================================================================
  // SQL GATEWAY API
  // ========================================================================

  def run(sql: String)(implicit system: ActorSystem): Future[ElasticResult[QueryResult]] = {
    logger.info(s"📥 SQL: $sql")
    // Raw input goes straight to the quote- and comment-aware splitter: a line-based
    // pre-normalization here (`split("\n").map(_.split("--")(0))`) used to sever literals
    // containing `--` before the splitter could protect them. Comment stripping and newline
    // collapsing happen inside splitStatements and Parser.apply, both literal-aware.
    GatewayApi.splitStatements(sql) match {
      case Nil =>
        val error =
          ElasticError(
            message = s"Empty SQL query.",
            statusCode = Some(400),
            operation = Some("sql")
          )
        logger.error(s"❌ ${error.message}")
        Future.successful(ElasticFailure(error))
      case statement :: Nil =>
        // `Parser.apply` is total since #250: it returns `Left` for every NonFatal rejection, so
        // the `ElasticResult.attempt` wrapper this used to carry — and its `ElasticFailure` branch,
        // which relabelled a thrown rejection — are gone. `attempt` catches exactly `NonFatal` and
        // so does `Parser.apply`, which makes that branch unreachable rather than merely unlikely.
        // What changes for a caller: the inputs that used to throw now get an honest
        // `statusCode = Some(400)` instead of `None`, and a failure originating BELOW the grammar
        // arrives as `Internal parser error: <Class>[: <detail>]` so it stays distinguishable.
        Parser(statement) match {
          case Right(parsed) =>
            run(parsed)
          case Left(l) =>
            // Parse rejection. `run` is the front door for DQL, DML AND DDL, so the message must
            // not claim a statement class — and it cannot know one: `ParserError` is a bare
            // string (see GatewayApi.ParseRejectionPrefix). Echo the statement instead and let
            // the reader classify it; BI tools surface this text verbatim (jdbc#35).
            // `l.msg` is passed through RAW on purpose: bounding and sanitising it is
            // parseRejectionMessage's job.
            val error =
              ElasticError(
                message = GatewayApi.parseRejectionMessage(statement, l.msg),
                // `l.cause` is set ONLY by `Parser.apply`'s NonFatal boundary catch (#250 AD-10);
                // a grammar rejection carries None. `ElasticError extends Throwable(message,
                // cause.orNull)`, so this restores exactly the stack trace `ElasticResult.attempt`
                // used to supply for an internal parser fault.
                cause = l.cause,
                statusCode = Some(400),
                operation = Some("sql")
              )
            logger.error(s"❌ ${error.message}")
            Future.successful(ElasticFailure(error))
        }

      case statements =>
        implicit val ec: ExecutionContext = system.dispatcher
        // Run each statement sequentially and return the result of the last one; the first
        // failure becomes the accumulated value and every later flatMap passes it through
        // without running its statement. NOT a `return`: this closure executes asynchronously
        // on the dispatcher once the previous Future completes, where a non-local return
        // throws `NonLocalReturnControl` — which `NonFatal` excludes, so nothing completes
        // the Future and the caller hangs. Unreachable while the old anchored split kept this
        // branch dead; live now that the split is real.
        statements
          .foldLeft(
            Future.successful[ElasticResult[QueryResult]](ElasticSuccess(QueryResult.empty))
          ) { (acc, statement) =>
            acc.flatMap {
              case ElasticSuccess(_) =>
                run(statement)
              case failure @ ElasticFailure(_) =>
                Future.successful(failure)
            }
          }
    }
  }

  def run(
    statement: Statement
  )(implicit system: ActorSystem): Future[ElasticResult[QueryResult]] = {
    implicit val ec: ExecutionContext = system.dispatcher

    // A client module may REFUSE a statement while translating it to Elasticsearch, by throwing a
    // status-bearing `ElasticError` (issue #222: STDDEV / VARIANCE over a transformed expression on
    // ES 6 / ES 7, where the library cannot emit the aggregation script). This ONE boundary, at the
    // front door every route converges on -- executor OR extension (`CoreDqlExtension`'s
    // quota-capped scroll calls `client.scroll` directly and never enters an executor) -- turns
    // that deliberate refusal into the `ElasticFailure` every other error is, so the REPL, JDBC and
    // Arrow see an honest 400 instead of a raw exception.
    //
    // BOTH halves are needed for the contract "a refusal is answered by `run`, on every route" to
    // hold: `catch` covers a translation that runs SYNCHRONOUSLY (every in-tree route -- the
    // executors, and `CoreDqlExtension`), `recover` covers one an extension defers into its own
    // Future. Anything OTHER than an `ElasticError` keeps its current route -- a `NonFatal`
    // totality boundary for the whole translation layer is #250's shape and a separate change.
    def refused(refusal: ElasticError): ElasticResult[QueryResult] = {
      logger.error(s"❌ ${refusal.message}")
      val operation = statement match {
        case _: DqlStatement => Some("dql") // the relabel every DQL executor failure carries
        case _               => refusal.operation
      }
      ElasticFailure(refusal.copy(operation = operation))
    }

    try dispatch(statement).recover { case refusal: ElasticError => refused(refusal) } catch {
      case refusal: ElasticError => Future.successful(refused(refusal))
    }
  }

  /** SCHEMA-2 (D14, A-19) -- the result schema `run(sql)` would carry, running NOTHING: no search,
    * no subquery; a mapping may be read (the attach, and an explicit path's reload, D10). ONE query
    * -- a SELECT, a set operation, a FROM-less SELECT -- else a 400. A statement `run` refuses
    * before executing anything is refused with `run`'s status and message, through the SAME resolve
    * body (`resolveWithSchema(_, executeSubqueries = false)`). A refusal that needs a subquery's
    * values or Elasticsearch surfaces at `run` only. A JOIN body's types per table, which `run`
    * refuses here: [[describePerTable]].
    *
    * SCHEMA-17 (A-160) -- the contract, one rule for every consumer:
    *   - `ElasticSuccess(Some(schema))`: every column typed, at every depth, before any row -- an
    *     alias or a data stream over several indices by its members' merge, a `SELECT *` leg of a
    *     `UNION ALL` by its mapping, a source of `*` parts (exclusions after them included)
    *     matching no index as an empty table;
    *   - a failure: refused, with the status `run` would answer -- an unknown index is its 404, a
    *     lookup that failed otherwise keeps its status (`operation = "describe"`);
    *   - `ElasticSuccess(None)`: ONLY for a statement another extension than core's handles, whose
    *     own layer types it.
    *
    * SCHEMA-17 (R-159, A-190) -- the same answers, computed less often: `describe(statement)` of
    * the SAME statement instance over the same cached schema answers from memory (by identity; a
    * success only; never a statement with a WHERE subquery, nor a scored one); a consumer that
    * describes repeatedly keeps its parsed statement. `describe(sql)` parses again on each call, so
    * it neither reads nor stores that memo.
    */
  def describe(sql: String): ElasticResult[Option[ResultSchema]] =
    GatewayApi.splitStatements(sql) match {
      case statement :: Nil =>
        Parser(statement) match {
          case Right(parsed) => describeStatement(parsed, memoized = false)
          case Left(l) =>
            ElasticResult.failure(
              ElasticError(
                message = GatewayApi.parseRejectionMessage(statement, l.msg),
                cause = l.cause,
                statusCode = Some(400),
                operation = Some("describe")
              )
            )
        }
      case _ => describeRefusal("DESCRIBE answers exactly one query")
    }

  /** [[describe]] over a parsed statement; a repeat over the same cached schema answers from
    * memory.
    */
  def describe(statement: Statement): ElasticResult[Option[ResultSchema]] =
    describeStatement(statement, memoized = true)

  /** [[describe]] 's ONE body. `memoized`: the statement is the caller's own, so its answer may be
    * read from and stored in `describeAnswers` (A-190); `describe(sql)`'s fresh parse never is.
    */
  private def describeStatement(
    statement: Statement,
    memoized: Boolean
  ): ElasticResult[Option[ResultSchema]] =
    statement match {
      case _: SelectStatement | _: SingleSearch | _: MultiSearch | _: FromlessSelect =>
        extensionRegistry.findHandler(statement) match {
          case Some(extension) if !extension.isInstanceOf[CoreDqlExtension] =>
            ElasticResult.success(None)
          case _ => describeQuery(statement, memoized)
        }
      case _ =>
        describeRefusal(
          "DESCRIBE answers a query only: a SELECT, a set operation or a FROM-less SELECT"
        )
    }

  /** SCHEMA-15 (D1, D3, D4, D7) -- the types a statement's columns take from their OWN tables'
    * mappings, running nothing (a mapping may be read, as [[describe]] reads one). A JOIN body --
    * one FROM table with standard JOIN legs, and no derived table, CTE, set operation, correlated
    * or WHERE subquery: the bodies a materialized view accepts -- is typed per table by describe's
    * builder, whatever extension would run it; `None` where a leg's schema is unknown, a column's
    * key names no leg or an item is a star; a type error is a 400 (`operation = "describe"`). Any
    * other statement is [[describe]] 's answer, verbatim.
    *
    * The typing API of the materialized views, which store these types: a view is materialized by
    * Elasticsearch, not by the engine that would run the body as a query, so a JOIN body `run`
    * refuses without the relational engine is typed here, never run.
    */
  private[elastic] def describePerTable(
    statement: Statement
  ): ElasticResult[Option[ResultSchema]] = {
    // D3 (c) -- `shapeOf` names every closure shape, and each closure story adds its own there
    def joinBody(single: SingleSearch): Boolean =
      single.from.tables.size == 1 && single.from.enrichmentRequired &&
      RelationalClosureGuard.shapeOf(single) == RelationalClosureGuard.JoinShape &&
      !app.softnetwork.elastic.sql.query.whereSubqueriesPresent(single)
    val body: Option[SingleSearch] = statement match {
      case select: SelectStatement =>
        select.statement.collect {
          case single: SingleSearch if joinBody(single) => single.copy(score = select.score)
        }
      case single: SingleSearch if joinBody(single) => Some(single)
      case _                                        => None
    }
    body match {
      case Some(single) => resolvePerTable(single).map(_.flatMap(statementSchema))
      case None         => describe(statement)
    }
  }

  /** [[describe]] over a query core's own handler runs. */
  private def describeQuery(
    statement: Statement,
    memoized: Boolean
  ): ElasticResult[Option[ResultSchema]] =
    statement match {
      case select: SelectStatement =>
        select.statement match {
          // the statement itself where the score is its own (the same instance on every call); a
          // scored copy is a new instance per call, which could never hit
          case Some(single: SingleSearch) =>
            if (single.score == select.score) describeQuery(single, memoized)
            else describeQuery(single.copy(score = select.score), memoized = false)
          case Some(multiple: MultiSearch) => describeQuery(multiple, memoized)
          case _ =>
            describeRefusal(
              select.parseError.getOrElse(
                s"SELECT statement could not be translated into a search query: $statement"
              )
            )
        }
      case single: SingleSearch =>
        resolveWithSchema(
          single,
          executeSubqueries = false,
          answers = if (memoized) Some(describeAnswers) else None
        )(statementSchema)
      // a UNION ALL's legs are resolved without the memo
      case multiple: MultiSearch =>
        resolveWithSchema(multiple, executeSubqueries = false).map(unionAllSchema)
      case fromless: FromlessSelect =>
        fromless.validate() match {
          case Left(reason) => describeRefusal(reason)
          case Right(_)     => ElasticResult.success(Some(ResultSchemas.of(fromless)))
        }
      case _ =>
        describeRefusal(
          "DESCRIBE answers a query only: a SELECT, a set operation or a FROM-less SELECT"
        )
    }

  private def describeRefusal(message: String): ElasticResult[Option[ResultSchema]] =
    ElasticResult.failure(
      ElasticError(message = message, statusCode = Some(400), operation = Some("describe"))
    )

  private def dispatch(
    statement: Statement
  )(implicit system: ActorSystem, ec: ExecutionContext): Future[ElasticResult[QueryResult]] = {

    // ✅ TRY EXTENSIONS FIRST
    extensionRegistry.findHandler(statement) match {
      case Some(extension) =>
        logger.info(s"🔌 Routing to extension: ${extension.extensionName}")
        extension.execute(statement, self) // ✅ Pass full client API

      case None =>
        // ✅ FALLBACK TO STANDARD EXECUTORS
        statement match {
          case dql: DqlStatement =>
            logger.debug("🔧 Executing DQL with base executor")
            val result = dqlExecutor.execute(dql)
            result.foreach {
              case ElasticSuccess(_) =>
                licenseRefreshStrategy.telemetryCollector.incrementQueries()
              case _ =>
            }(system.dispatcher)
            result

          case dml: DmlStatement =>
            logger.debug("🔧 Executing DML with base executor")
            dmlExecutor.execute(dml)

          case ddl: DdlStatement =>
            logger.debug("🔧 Executing DDL with base executor")
            ddlExecutor.execute(ddl)

          case _ =>
            val error = ElasticError(
              message = s"Unsupported SQL statement: $statement",
              statusCode = Some(400),
              operation = Some("schema")
            )
            logger.error(s"❌ ${error.message}")
            Future.successful(ElasticFailure(error))
        }
    }
  }

}

object GatewayApi {

  /** Prefix of every parse rejection `run(sql: String)` returns.
    *
    * It says SQL, not "schema DDL" (jdbc#35). `run` is the single front door for DQL, DML '''and'''
    * DDL, and the statement that failed to parse has no known kind: `Parser.apply` hands back
    * `Left(ParserError(msg, cause))` — a reason string with no AST, no position and no statement
    * class (`cause` is set only for an internal fault, #250 AD-10, and carries a stack trace, not a
    * classification). So the message names what it can actually observe (the statement, and the
    * parser's reason) and nothing it cannot.
    *
    * The `Error parsing` stem is deliberate, not inherited by accident: it is what
    * `ReplGatewayIntegrationSpec` asserts, and it is the wording jdbc#35 itself proposed.
    */
  private[client] val ParseRejectionPrefix: String = "Error parsing SQL statement"

  /** Budget for EACH part of a parse-rejection message — the statement excerpt and the parser's
    * reason alike. One constant, applied uniformly, one sentence: '''no part of a parse-rejection
    * message exceeds MaxExcerpt characters'''.
    *
    * Bounding only the statement would have been incoherent
    * (`feedback_constant_uniform_justification`): the justification is the medium — a narrow BI
    * error dialog — and it binds both halves. It is also not hypothetical that the reason needs it.
    * `Parser.apply` maps post-parse `validate()` failures to a `Left` too, and those messages embed
    * whole AST renderings — `sql/.../query/From.scala` repeats `"ON clause $this ..."` nine times,
    * and `Parser.scala:312` echoes the '''entire SCRIPT body''' into `"Invalid SCRIPT AS expression
    * ($body): $msg"`. Unbounded, one of those buries the diagnosis and re-exposes a whole script
    * inside an error dialog.
    *
    * An excerpt NEVER exceeds this many characters — the ellipsis is inside the budget, not added
    * to it, so the constant means what its name says. Whole-message ceiling: prefix + brackets +
    * MaxExcerpt + ": " + MaxExcerpt, i.e. under 500 characters for every input.
    */
  private[client] val MaxExcerpt: Int = 200

  /** ASCII on purpose — see the encoding rule in the story's build facts. */
  private[client] val ExcerptEllipsis: String = "..."

  /** How the budget is split when a part is too long: head + ellipsis + tail.
    *
    * '''A prefix alone would not do the job this story exists for.''' Epic 19 measured 89/89
    * Tableau-emitted statements rejected, and every one of them opens with the same long, fully
    * quoted SELECT list — so the first 200 characters identify the TOOL, not the QUERY, and AC-2
    * ("names the offending statement") would be satisfied only on paper. Keeping the tail keeps the
    * discriminating part — the FROM / WHERE / GROUP BY, and the region a parse error usually sits
    * in. It also defuses the `/* app=Tableau ... */` banner case: block comments are stripped by
    * '''neither''' `splitStatements` (which handles `--` only) '''nor''' `Parser.normalize`, so a
    * long leading banner would consume a prefix-only excerpt whole and hide the statement
    * completely — with a tail, the statement still shows. Hand-typed SQL, the story's other
    * audience, is short enough to be echoed whole and is unaffected. 120 + 3 + 77 = 200 exactly.
    */
  private[client] val ExcerptHead: Int = 120
  private[client] val ExcerptTail: Int = MaxExcerpt - ExcerptHead - ExcerptEllipsis.length

  /** Runs of whitespace '''and control characters''' collapse to one space.
    *
    * Not cosmetics — this is the story's one security control. An excerpt is attacker-influenced
    * text (it is the caller's own statement) that lands in a log record, in a `SQLException`
    * message, and in a BI error dialog. Collapsing newlines is what stops a crafted statement from
    * forging a second log line; collapsing the rest of the C0 controls is what stops an ANSI escape
    * from reaching the terminal that renders the REPL's error output. Java's `\s` is ASCII-only and
    * covers NONE of ESC / NUL / BEL, so `\p{Cntrl}` is required alongside it; U+0085, U+2028 and
    * U+2029 are added because renderers treat them as line breaks. Written as `\\u` escapes so the
    * source stays ASCII.
    */
  private val ExcerptNoise: String = "[\\s\\p{Cntrl}\\u0085\\u2028\\u2029]+"

  /** Never split a surrogate pair when cutting an excerpt.
    *
    * `String.take` / `substring` count UTF-16 code units, so a naive cut at a fixed offset can emit
    * a lone surrogate. That string is not valid UTF-16, and it is re-encoded at least twice on its
    * way to the analyst (`SQLException` then the host's own serialisation; a log file's charset).
    * Moving the cut by one character is always safe and costs at most one character of the budget.
    */
  private def cutBefore(s: String, at: Int): Int =
    if (at > 0 && Character.isHighSurrogate(s.charAt(at - 1))) at - 1 else at

  private def cutAfter(s: String, at: Int): Int =
    if (at < s.length && Character.isLowSurrogate(s.charAt(at))) at + 1 else at

  /** Single-line, length-bounded rendering of one message part — '''display only'''.
    *
    * Used for BOTH halves of a parse-rejection message (the statement and the parser's reason), so
    * the bound is uniform and neither half can bury the other.
    *
    * This is NOT `Parser.normalize` and must never be used as one: it is quote-blind and collapses
    * whitespace inside string literals too. Nothing parses, splits or matches on its output — and
    * nothing may start to, because a statement may legitimately contain `]` (`SELECT a[1] FRM t`, a
    * measured rejection) and would make the enclosing `[...]` framing ambiguous to any consumer
    * naive enough to try. Stripping `]` was considered and REJECTED: it would corrupt the display
    * of valid SQL in order to protect a consumer that must not exist.
    *
    * TRAP — for the statement half this receives the '''post-split''' statement, not the caller's
    * raw input: `splitStatements` has already replaced each `--` comment with a space and consumed
    * the separating `;`. Stated here because it is what makes `message should include(<raw sql>)` a
    * safe assertion only for inputs free of comments, `;` and repeated whitespace.
    *
    * Post-condition: `excerpt(s).length <= MaxExcerpt`, for every `s`.
    */
  private[client] def excerpt(text: String): String = {
    val oneLine = text.replaceAll(ExcerptNoise, " ").trim
    if (oneLine.length <= MaxExcerpt) oneLine
    else {
      val head = oneLine.substring(0, cutBefore(oneLine, ExcerptHead))
      val tail = oneLine.substring(cutAfter(oneLine, oneLine.length - ExcerptTail))
      head + ExcerptEllipsis + tail
    }
  }

  /** Last-resort reason text. A message ending `...]: ` with nothing after the colon is exactly the
    * shape AC-2 forbids, so the reason is never allowed to be empty.
    */
  private[client] val NoParserReason: String = "no reason reported by the parser"

  /** The one message builder every parse rejection of `run(sql: String)` goes through.
    *
    * Since #250 there is only one route: `Parser.apply` is total for `NonFatal`, so the thrown
    * route it used to share this builder with is gone. A failure raised BELOW the grammar arrives
    * here as `Parser.InternalParseFailure: <Class>[: <detail>]`, which is what keeps an internal
    * fault distinguishable from a syntax error now that both carry `400`.
    *
    * It owns BOTH message-shape invariants: each half is bounded and single-lined by `excerpt`, and
    * the reason half is never empty — `ParserError(msg)` carries no non-empty invariant, so it can
    * hand over a blank string.
    */
  private[client] def parseRejectionMessage(statement: String, reason: String): String = {
    val shownReason = excerpt(reason)
    val safeReason = if (shownReason.isEmpty) NoParserReason else shownReason
    s"$ParseRejectionPrefix [${excerpt(statement)}]: $safeReason"
  }

  /** Issue #251 — the dedicated FROM-less-handshake index. NOT dot-prefixed (ES 8+
    * deprecation-warns dot-prefixed non-system creation — and the deprecation LOG itself creates a
    * `.ds-*` index, the measured all_templates trap); product-prefixed so operators can attribute
    * it; excluded from SHOW TABLES by TableExecutor (AD-10).
    */
  val HandshakeIndex: String = "softclient4es_handshake"

  /** 1 shard / 0 replicas: single-node clusters stay green. NEVER defaultSettings (ngram). */
  private[client] val HandshakeSettings: String =
    """{"index": {"number_of_shards": 1, "number_of_replicas": 0}}"""

  /** index.hidden exists only from ES 7.7 — used when the cluster supports it (AD-9/AD-10). */
  private[client] val HandshakeSettingsHidden: String =
    """{"index": {"number_of_shards": 1, "number_of_replicas": 0, "hidden": true}}"""

  private[client] val HandshakeMapping: String =
    """{"properties": {"dummy": {"type": "keyword"}}}"""

  private[client] val HandshakeDocId: String = "1"
  private[client] val HandshakeDoc: String = """{"dummy": "dummy"}"""

  /** Split a normalized SQL string into statements on top-level `;`.
    *
    * This replaces `split(";\\s*$")`, which — `$` anchoring to the end of the whole (newline-free)
    * string — could only ever strip a trailing semicolon, never separate statements: the
    * multi-statement branch of `run` was unreachable and `run("a; b")` silently executed `a` alone
    * under the old lenient parse. The documented contract ("splits multiple statements separated by
    * `;`") is now real.
    *
    * Quote-aware: a `;` inside a single-quoted literal, a double-quoted identifier or a backticked
    * identifier is not a boundary. Backslash escapes are honored inside single- and double-quoted
    * runs, matching the grammar's literal rule (`([^'\\]|\\.|'')*`); inside backticks the only
    * escape is a doubled backtick, so a backslash there is data. An unterminated quote consumes to
    * the end of the input — the parser then reports the malformed statement itself, which beats
    * guessing where it was meant to end. Empty fragments (`;;`, a trailing `;`) are dropped.
    *
    * A DOUBLED delimiter (`''`, `""`, ` `` `) needs no branch of its own and deliberately has none:
    * the first quote closes the run and the second, immediately adjacent, re-opens it, so the
    * window in which this scanner is outside a quoted run while the grammar is inside it is ZERO
    * characters wide. No `;` can fall into it. That is why issue #274 — which added the doubled
    * escape to `TypeParser.literal` — changed this method by not one byte, and
    * `SplitStatementsSpec` pins it so a future rewrite cannot quietly break the property.
    */
  private[client] def splitStatements(sql: String): List[String] = {
    val statements = scala.collection.mutable.ListBuffer.empty[String]
    val current = new StringBuilder
    var quote: Char = 0
    var i = 0
    while (i < sql.length) {
      val c = sql.charAt(i)
      if (quote != 0) {
        current.append(c)
        // A backslash is an escape inside `'...'` and `"..."` -- matching the grammar's literal
        // rule -- but NOT inside a backticked identifier, where the only escape is a doubled
        // backtick. Treating it as one there would eat the closing delimiter and swallow the rest
        // of the script.
        if (c == '\\' && quote != '`' && i + 1 < sql.length) {
          current.append(sql.charAt(i + 1))
          i += 1
        } else if (c == quote) {
          quote = 0
        }
      } else if (c == '-' && i + 1 < sql.length && sql.charAt(i + 1) == '-') {
        // A `--` comment (outside quotes) runs to the end of its line. Skipping it here — rather
        // than relying on the line-based pre-normalization, which the REPL batch path does not
        // apply — keeps an apostrophe in a comment (`-- don't split`) from opening a phantom
        // quote and a `;` in a comment from splitting mid-comment. Inside quotes `--` is data.
        // A space stands in for the comment so tokens on either side stay separated.
        while (i < sql.length && sql.charAt(i) != '\n') {
          i += 1
        }
        current.append(' ')
      } else {
        c match {
          // Backticked identifiers (#252) join the quote set, or a `;` inside one splits the
          // statement in two -- both halves malformed, and the REPL batch path feeds RAW script
          // text straight through here.
          case '\'' | '"' | '`' =>
            quote = c
            current.append(c)
          case ';' =>
            statements += current.toString
            current.clear()
          case _ =>
            current.append(c)
        }
      }
      i += 1
    }
    statements += current.toString
    statements.iterator.map(_.trim).filter(_.nonEmpty).toList
  }
}
