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
import app.softnetwork.elastic.schema.IndexMappings
import app.softnetwork.elastic.sql.schema.{copyableSettings, Schema, TableAlias}
import com.fasterxml.jackson.databind.node.ObjectNode

import java.util.UUID

/** Mapping management API.
  */
trait MappingApi extends ElasticClientHelpers {
  _: SettingsApi with IndicesApi with RefreshApi with VersionApi with AliasApi with CountApi =>

  // ========================================================================
  // PUBLIC METHODS
  // ========================================================================

  /** Set the mapping of an index.
    * @param index
    *   - the name of the index to set the mapping for
    * @param mapping
    *   - the mapping to set on the index
    * @return
    *   true if the mapping was set successfully, false otherwise
    */
  def setMapping(index: String, mapping: String): ElasticResult[Boolean] = {
    validateIndexName(index) match {
      case Some(error) =>
        return ElasticResult.failure(
          error.copy(
            message = s"Invalid index: ${error.message}",
            statusCode = Some(400),
            index = Some(index),
            operation = Some("setMapping")
          )
        )
      case None => // continue
    }

    validateJson("mapping", mapping) match {
      case Some(error) =>
        return ElasticResult.failure(
          error.copy(
            message = s"Invalid mapping: ${error.message}",
            statusCode = Some(400),
            index = Some(index),
            operation = Some("setMapping")
          )
        )
      case None => // continue
    }

    putMapping(index, mapping, this.version.map(Some(_)))
  }

  /** Story TF-4 (A-7) -- the steps of [[setMapping]] after its validation, the ONE place they live
    * (#292): the per-major steps by the version read (core's field `meta` left out below 7.6, the
    * `_doc` wrap of `properties` and `_meta` below 6.8), then the PUT. `setMapping` passes
    * [[version]]; `ElasticSuccess(None)` sends `mapping` as it is (a body no per-major step
    * changes); a failure is answered as it is, nothing sent.
    */
  private def putMapping(
    index: String,
    mapping: String,
    versionRead: ElasticResult[Option[String]]
  ): ElasticResult[Boolean] = {
    val updatedMapping: String = versionRead match {
      case ElasticFailure(error) =>
        logger.error(s"❌ Failed to retrieve Elasticsearch version: ${error.message}")
        return ElasticFailure(error)

      case ElasticSuccess(None) => mapping

      case ElasticSuccess(Some(elasticVersion)) =>
        // SCHEMA-17 (A-170): below 7.6 no field takes a `meta`, so core's keys are left out (the
        // per-major seam every writer passes, `MappingConverter`)
        val versioned = MappingConverter.withoutCoreFieldMeta(mapping, elasticVersion)

        if (ElasticsearchVersion.requiresDocTypeWrapper(elasticVersion)) {
          val root = mapper.readTree(versioned).asInstanceOf[ObjectNode]

          if (root.has("properties") || root.has("_meta")) {
            logger.info(s"Wrapping mappings with '_doc' type for ES version $elasticVersion")

            val doc = mapper.createObjectNode()

            // Move properties
            if (root.has("properties")) {
              doc.set("properties", root.get("properties"))
              root.remove("properties")
            }

            // Move _meta
            if (root.has("_meta")) {
              doc.set("_meta", root.get("_meta"))
              root.remove("_meta")
            }

            // Wrap into _doc
            root.set("_doc", doc)

            root.toString
          } else {
            versioned
          }
        } else {
          versioned
        }
    }

    logger.debug(s"Setting mapping for index '$index': $updatedMapping")

    executeSetMapping(index, updatedMapping) match {
      case success @ ElasticSuccess(true) =>
        logger.info(s"✅ Mapping for index '$index' updated successfully")
        success
      case success @ ElasticSuccess(_) =>
        logger.info(s"✅ Mapping for index '$index' not updated")
        success
      case failure @ ElasticFailure(error) =>
        logger.error(s"❌ Failed to update mapping for index '$index': ${error.message}")
        failure
    }
  }

  /** Get the mapping of an index.
    * @param index
    *   - the name of the index to get the mapping for
    * @return
    *   the mapping of the index as a JSON string
    */
  def getMapping(index: String): ElasticResult[String] = {
    validateIndexName(index) match {
      case Some(error) =>
        return ElasticResult.failure(
          error.copy(
            message = s"Invalid index: ${error.message}",
            statusCode = Some(400),
            index = Some(index),
            operation = Some("getMapping")
          )
        )
      case None => // continue
    }

    logger.debug(s"Getting mapping for index '$index'")

    executeGetMapping(index)
  }

  /** Get the mappings of all indices.
    * @param indices
    *   - optional list of index names to filter by (if empty, retrieves mappings for all indices)
    * @return
    *   a map of index names to their mappings
    */
  def allMappings(indices: Seq[String] = Seq.empty): ElasticResult[Map[String, IndexMappings]] = {
    // Get mappings for all indices
    executeGetAllMappings(indices.map(_.replaceAll("%", "*"))).map { mappingsMap =>
      mappingsMap.map { case (index, mappingJson) =>
        val indexMappings = IndexMappings(mappingJson)
        (index, indexMappings)
      }
    }
  }

  /** Get the mapping properties of an index.
    * @param index
    *   - the name of the index to get the mapping properties for
    * @return
    *   the mapping properties of the index as a JSON string
    */
  def getMappingProperties(index: String): ElasticResult[String] =
    getMapping(index)

  /** Check if the mapping of an index is different from the provided mapping.
    *
    * Story TF-4 (D3): what `mapping` asks is compared with the index's mapping, both typeless
    * (`properties`, and each root key `mapping` carries); a local difference is confirmed by
    * Elasticsearch, which stores `mapping` in a probe index `<index>_tmp_cmp_<8 hex>` created with
    * `settings` (always deleted), so that a value it normalises or a default it drops is not a
    * difference ([[mappingVerdict]]).
    * @param index
    *   - the name of the index to check
    * @param mapping
    *   - the mapping to compare with the current mapping of the index
    * @param settings
    *   - the settings a migration would create the index with (the probe's, but 1 shard, 0 replicas
    *     and no pipeline)
    * @return
    *   true if the mapping is different, false otherwise
    */
  def shouldUpdateMapping(
    index: String,
    mapping: String,
    settings: String = defaultSettings
  ): ElasticResult[Boolean] =
    mappingVerdict(index, mapping, settings).map(_ != MappingVerdict.Equal)

  /** Story TF-4 (D3, D10) -- THE verdict of `updateMapping` and `shouldUpdateMapping` (#292).
    *
    *   1. `mapping` and the index's mapping (`getMappingProperties`), both typeless
    *      ([[MappingConverter.typeless]]), compared by [[MappingComparator.verdictOf]]: equal, or
    *      only root keys differing that the index takes in place, is the answer, with no RPC;
    *   1. a local difference is confirmed by Elasticsearch: a probe index `<index>_tmp_cmp_<8 hex>`
    *      is created with `mapping` and `settings` (1 shard, 0 replicas, pipelines `_none`), read
    *      back, and always deleted (a failed deletion is warned, naming it); the verdict is then
    *      the probe's against the index's (a default dropped on both sides is equal). A refused
    *      probe keeps the local verdict.
    *
    * The verdict requires no version (TF-4 F1): the version only decides how core's field `meta` is
    * read (left out below 7.6, A.m9). With no side holding one
    * ([[MappingConverter.holdsCoreFieldMeta]]), any version reads both sides alike, so none is
    * read: an equal verdict sends main's requests (no `GET /`, which a role without cluster
    * privileges is refused). Otherwise [[comparisonVersion]], which never fails.
    */
  private[client] def mappingVerdict(
    index: String,
    mapping: String,
    settings: String
  ): ElasticResult[MappingVerdict] =
    getMappingProperties(index).map { currentJson =>
      objectOf(mapping) match {
        case None => MappingVerdict.Different // not a JSON object: the migration's create says why
        case Some(wantedRoot) =>
          val currentRoot = objectOf(currentJson).getOrElse(mapper.createObjectNode())
          val fieldMeta = Seq(currentRoot, wantedRoot).exists(MappingConverter.holdsCoreFieldMeta)
          val elasticVersion = if (fieldMeta) comparisonVersion else None
          val current = MappingConverter.typeless(currentRoot, elasticVersion)
          val wanted = MappingConverter.typeless(wantedRoot, elasticVersion)
          MappingComparator.verdictOf(current, wanted, Nil) match {
            case MappingVerdict.Different =>
              probedVerdict(index, mapping, settings, elasticVersion, current, wanted)
            case local => local
          }
      }
    }

  /** Story TF-4 (F1, A-7) -- the version a per-major `step` of a request is decided by (#292): the
    * cluster's ([[version]]); else, for a user whose role is denied `GET /`, the major the client
    * module is built for ([[buildElasticMajor]], the fallback of [[dateDialectVersion]]) when that
    * major alone decides `step` (the same for its first and its last minor); else the version's own
    * failure. Its steps: core's field `meta` (`supportsFieldMeta`, [[comparisonVersion]]; 7 splits
    * at 7.6) and the `_doc` wrap of an in-place `_meta` (`requiresDocTypeWrapper`,
    * [[updateMappingInPlace]]; 6 splits at 6.8).
    */
  private def versionDeciding(step: String => Boolean): ElasticResult[String] =
    this.version match {
      case success @ ElasticSuccess(_) => success
      case failure =>
        buildElasticMajor
          .filter(major => step(s"$major") == step(s"$major.${Int.MaxValue}"))
          .fold[ElasticResult[String]](failure)(major => ElasticSuccess(major.toString))
    }

  /** Story TF-4 (F1) -- the version [[mappingVerdict]] reads core's field `meta` by
    * ([[versionDeciding]] `supportsFieldMeta`); `None`, no step: the input main compared. Never
    * fails.
    */
  private def comparisonVersion: Option[String] =
    versionDeciding(ElasticsearchVersion.supportsFieldMeta).toOption

  private def objectOf(json: String): Option[ObjectNode] =
    scala.util.Try(mapper.readTree(json)).toOption.collect { case root: ObjectNode => root }

  /** The settings of D3's probe: `settings`, with 1 shard, 0 replicas and its pipelines set to
    * `_none` (`IndexMigration.detachPipelines`).
    */
  private def probeSettings(settings: String): String =
    scala.util.Try(mapper.readTree(settings)).toOption match {
      case Some(root: ObjectNode) =>
        val copy = root.deepCopy()
        val target = copy.get("index") match {
          case index: ObjectNode => index
          case _                 => copy
        }
        target.put("number_of_shards", 1)
        target.put("number_of_replicas", 0)
        IndexMigration.detachPipelines(mapper.writeValueAsString(copy))._1
      case _ => settings
    }

  /** D3 (3): the verdict once Elasticsearch stored `mapping` in a probe index, read back by the
    * version `current` and `wanted` were read by.
    */
  private def probedVerdict(
    index: String,
    mapping: String,
    settings: String,
    elasticVersion: Option[String],
    current: ObjectNode,
    wanted: ObjectNode
  ): MappingVerdict = {
    def step[T](request: => ElasticResult[T]): ElasticResult[T] =
      ElasticResult.attempt(request).flatMap(r => r)

    val probe = s"${index}_tmp_cmp_${UUID.randomUUID().toString.take(8)}"

    def deleteProbe(): Unit =
      step(deleteIndex(probe)) match {
        case ElasticSuccess(true) =>
        case other =>
          val why = other match {
            case ElasticFailure(error) => error.message
            case _                     => "the deletion was not acknowledged"
          }
          logger.warn(
            s"⚠️ The index '$probe' that compared the mapping of index '$index' could not be deleted: $why. Delete it."
          )
      }

    step(createIndex(probe, probeSettings(settings), Some(mapping), Nil)) match {
      case ElasticSuccess(true) =>
        val probed = step(getMappingProperties(probe))
        deleteProbe()
        probed match {
          case ElasticSuccess(json) =>
            val stored = MappingConverter.typeless(
              objectOf(json).getOrElse(mapper.createObjectNode()),
              elasticVersion
            )
            MappingComparator.probedVerdictOf(current, stored, wanted)
          case ElasticFailure(error) =>
            logger.warn(
              s"The mapping of the probe index '$probe' could not be read (${error.message}): the mapping of index '$index' is taken as different"
            )
            MappingVerdict.Different
        }
      case ElasticSuccess(_) =>
        // not acknowledged: it may exist all the same
        deleteProbe()
        MappingVerdict.Different
      case ElasticFailure(error) =>
        logger.warn(
          s"The probe index '$probe' could not be created (${error.message}): the mapping of index '$index' is taken as different"
        )
        MappingVerdict.Different
    }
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
  def updateMapping(
    index: String,
    mapping: String,
    settings: String = defaultSettings
  ): ElasticResult[Boolean] = {
    indexExists(index, pattern = false).flatMap {
      case false =>
        // Scenario 1: Index doesn't exist
        createIndex(index, settings, Some(mapping), Nil).flatMap {
          case true =>
            logger.info(s"✅ Index '$index' created with mapping successfully")
            ElasticResult.success(true)
          case false =>
            ElasticResult.failure(
              ElasticError(
                message = s"Failed to create index '$index' with mapping",
                index = Some(index),
                operation = Some("updateMapping")
              )
            )
        }

      case true =>
        // Check if mapping needs update
        mappingVerdict(index, mapping, settings).flatMap {
          case MappingVerdict.Different =>
            // Scenario 2: Migrate to new mapping
            logger.info(s"Mapping for index '$index' needs update. Starting migration.")
            migrateMappingWithRollback(index, mapping, settings)

          case MappingVerdict.RootOnly(keys, body) =>
            // Scenario 2b (TF-4 D10): only root keys the index takes in place
            updateMappingInPlace(index, mapping, settings, keys, body)

          case MappingVerdict.Equal =>
            // Scenario 3: Mapping is current
            logger.info(s"✅ Mapping for index '$index' is already up to date")
            ElasticResult.success(true)
        }
    }
  }

  /** Story TF-4 (D10 (b)-(c)) -- root keys only: ONE PUT mapping of the differing keys, no
    * migration. Refused (400): the migration, its failure prefixed with the refusal. Any other
    * failure is answered as the PUT answered it ([[putMapping]], `setMapping`'s steps), never
    * migrated; an unacknowledged PUT is a failure.
    *
    * (A-7) The version is read only where it changes the body: a root-only body holds PUT mapping
    * keys only, never `properties` ([[MappingComparator.verdictOf]]), so a per-major step reaches
    * it through `_meta` alone (its `_doc` wrap below 6.8). No `_meta`: no `GET /`, which a role
    * without cluster privileges is refused. `_meta`: [[versionDeciding]] `requiresDocTypeWrapper`
    * (the module's major on es7 / es8 / es9; else the version's failure, answered).
    */
  private def updateMappingInPlace(
    index: String,
    mapping: String,
    settings: String,
    keys: Seq[String],
    body: String
  ): ElasticResult[Boolean] = {
    val what = s"updating the mapping of index '$index' in place (${keys.mkString(", ")})"
    logger.info(s"Mapping for index '$index' differs by root keys only: $what")
    val elasticVersion: ElasticResult[Option[String]] =
      if (keys.contains("_meta"))
        versionDeciding(ElasticsearchVersion.requiresDocTypeWrapper).map(Some(_))
      else ElasticSuccess(None)
    putMapping(index, body, elasticVersion) match {
      case ElasticSuccess(true) =>
        logger.info(s"✅ Mapping for index '$index' updated in place (${keys.mkString(", ")})")
        ElasticSuccess(true)
      case ElasticSuccess(_) =>
        ElasticFailure(
          ElasticError(
            message = s"$what was not acknowledged",
            statusCode = None,
            index = Some(index),
            operation = Some("updateMapping")
          )
        )
      case ElasticFailure(refusal) if refusal.statusCode.contains(400) =>
        logger.warn(s"$what was refused: ${refusal.message}. Migrating index '$index' instead.")
        migrateMappingWithRollback(index, mapping, settings) match {
          case success @ ElasticSuccess(_) => success
          case ElasticFailure(error) =>
            ElasticFailure(
              error.copy(message =
                s"$what was refused: ${refusal.message.trim.stripSuffix(".")}; ${error.message}"
              )
            )
        }
      case failure @ ElasticFailure(_) => failure
    }
  }

  private def migrateMappingWithRollback(
    index: String,
    newMapping: String,
    settings: String
  ): ElasticResult[Boolean] = {

    val tempIndex = IndexMigration.temporaryName(index)

    // Backup original state: the mapping as a create request takes it (TF-4 D5)
    val backupResult = for {
      originalMapping  <- getMappingProperties(index)
      originalSettings <- loadSettings(index)
      originalAliases  <- getAliases(index)
    } yield (originalMapping, originalSettings, originalAliases)

    backupResult match {
      case ElasticSuccess((origMapping, origSettings, origAliases)) =>
        logger.info(s"✅ Backed up original mapping and settings for '$index'")

        // the index is re-created with its aliases (TF-4 D4)
        migrateIndex(
          index,
          tempIndex,
          newMapping,
          settings,
          origAliases,
          IndexBackup(origMapping, origSettings, origAliases)
        ) match {
          case ElasticSuccess(_) =>
            logger.info(s"✅ Migration completed successfully for '$index'")
            ElasticSuccess(true)
          case failure @ ElasticFailure(_) =>
            failure
        }

      case ElasticFailure(error) =>
        logger.error(s"❌ Failed to backup original state for '$index': ${error.fullMessage}")
        ElasticFailure(error)
    }
  }

  /** Migrate an existing index to a new mapping, and roll back a failure.
    *
    * Process:
    *   1. Create temporary index with new mapping 2. Refresh the original and reindex its data to
    *      the temporary 3. Delete original index 4. Recreate original index with new mapping 5.
    *      Reindex data from temporary to original 6. Open the index 7. Delete temporary index
    *
    * 🔴 The ONE entry point of a reindex migration (`updateMapping` and the ALTER TABLE reindex
    * both call it): the forward steps, then on a failure the step-aware rollback, then the error. A
    * step that throws is a failure of that step. A failed deletion of the temporary index is not a
    * failure: the index already holds every document under the new definition, so the migration
    * answers success and a warning names the temporary index.
    *
    * The error of a failed migration is the cause plus one sentence saying where the documents are
    * ([[IndexMigration.migrationError]]).
    *
    * Story TF-4 (D11): before its first step, a migration that would lose documents through
    * `_source` is refused, 400, the index unchanged ([[IndexMigration.sourceRefusal]]), unless the
    * index holds no document (a refresh, then a count). (D4): the temporary index is created
    * without alias, and the index is re-created with `aliases`: no alias ever reads the temporary
    * index.
    *
    * @param aliases
    *   the aliases the index is re-created with (step 4); the temporary index never carries one
    * @param original
    *   the definition the rollback restores
    */
  private[client] def migrateIndex(
    index: String,
    tempIndex: String,
    mapping: String,
    settings: String,
    aliases: Seq[TableAlias],
    original: IndexBackup
  ): ElasticResult[Boolean] = {
    import MigrationStep._

    // TF-4 (D11): a migration that would lose documents through `_source` is refused first
    sourceRefusal(index, mapping, original) match {
      case Some(refusal) =>
        logger.error(s"❌ Migration refused for '$index': ${refusal.message}")
        return ElasticFailure(
          IndexMigration.migrationError(index, tempIndex, refusal, RollbackOutcome.Unchanged(None))
        )
      case None =>
    }

    logger.info(s"Starting migration: $index -> $tempIndex")

    var failedAt: MigrationStep = CreateTemp

    // every copy was answered complete: one whose documents were only counted keeps `tempIndex`
    var answered = true

    def at[T](step: MigrationStep)(request: => ElasticResult[T]): ElasticResult[T] = {
      failedAt = step
      ElasticResult.attempt(request).flatMap(r => r)
    }

    val forward = for {
      // Create temp index, without alias (TF-4 D4)
      _ <- at(CreateTemp)(
        createIndex(tempIndex, settings, Some(mapping), Nil)
          .filter(_ == true, s"❌ Failed to create temp index '$tempIndex'")
      )

      // Reindex to temp. 🔴 The index is refreshed first: a reindex reads what a search sees, and
      // the index is deleted next, so a document written since its last refresh was lost
      _ <- at(CopyToTemp)(
        refresh(index)
          .filter(_ == true, s"❌ Failed to refresh index '$index'")
          .flatMap(_ =>
            copyDocuments(index, tempIndex, refresh = true, pipeline = None, alone = true)
          )
          .map(complete => answered &&= complete)
      )

      // Delete original
      _ <- at(DeleteOriginal)(
        deleteIndex(index)
          .filter(_ == true, s"❌ Failed to delete original index")
      )

      // Recreate original with new settings, mapping and aliases (TF-4 D4)
      _ <- at(RecreateOriginal)(
        createIndex(index, settings, Some(mapping), aliases)
          .filter(_ == true, s"❌ Failed to recreate original index")
      )

      // Reindex back from temp
      _ <- at(CopyBack)(
        copyDocuments(tempIndex, index, refresh = true, pipeline = None, alone = false)
          .map(complete => answered &&= complete)
      )

      _ <- at(OpenOriginal)(
        openIndex(index)
          .filter(_ == true, s"❌ Failed to open index")
      )
    } yield true

    forward match {
      case ElasticSuccess(_) if !answered =>
        logger.warn(
          s"⚠️ Index '$index' was migrated; the temporary index '$tempIndex' was kept: ${IndexMigration
            .onlyCounted(index)
            .message}. Before you delete it, check that '$index' holds every document of '$tempIndex'."
        )
        ElasticSuccess(true)

      case ElasticSuccess(_) =>
        // Cleanup temp
        at(DeleteTemp)(deleteIndex(tempIndex)) match {
          case ElasticSuccess(true) =>
          case other =>
            val why = other match {
              case ElasticFailure(error) => error.message
              case _                     => "the deletion was not acknowledged"
            }
            logger.warn(
              s"⚠️ Index '$index' was migrated, but the temporary index '$tempIndex' could not be deleted: $why. Delete it once '$index' is checked."
            )
        }
        logger.info(s"✅ Migration completed: $index")
        ElasticSuccess(true)

      case ElasticFailure(cause) =>
        logger.error(s"❌ Migration failed for '$index': ${cause.fullMessage}")
        logger.info(s"Attempting rollback for '$index'")

        val outcome = rollbackMigration(index, tempIndex, original, failedAt)
        val error = IndexMigration.migrationError(index, tempIndex, cause, outcome)
        outcome match {
          case RollbackOutcome.Unchanged(None) | RollbackOutcome.Restored(None) =>
            logger.info(s"✅ Rollback completed successfully for '$index'")
          case _ =>
            logger.error(s"❌ Rollback failed for '$index': ${error.message}")
        }
        ElasticFailure(error)
    }
  }

  /** Story TF-4 (D11, D-TF-67, D-TF-71) -- the refusal of a migration of `index` to `mapping` that
    * would lose documents through `_source`, or `None` (also when the index holds no document:
    * nothing to lose). The verdict reads no version (`_source` is a root key no per-major step
    * touches), so it never depends on `GET /`: no request unless a condition matches; a match adds
    * a refresh and a count, and anything but a count of 0 is the refusal.
    */
  private def sourceRefusal(
    index: String,
    mapping: String,
    original: IndexBackup
  ): Option[ElasticError] =
    IndexMigration
      .sourceRefusal(index, original.mapping, mapping)
      .filter { _ =>
        val documents = for {
          _ <- ElasticResult.attempt(refresh(index)).flatMap(r => r)
          n <- ElasticResult
            .attempt(count(ElasticQuery("""{"query":{"match_all":{}}}""", Seq(index))))
            .flatMap(r => r)
        } yield n
        documents match {
          case ElasticSuccess(Some(n)) if n == 0 =>
            logger.info(s"Index '$index' holds no document: nothing to lose, it is migrated")
            false
          case _ => true
        }
      }

  /** Roll back a migration that failed at `failedAt`.
    *
    *   - The original index was never deleted (`CreateTemp`, `CopyToTemp`): the temporary index is
    *     removed if it exists, the original is never touched.
    *   - `DeleteOriginal`: a deletion that answered a failure may still take effect, so ONE probe
    *     decides. Present: nothing is deleted, the temporary index is kept and named. Absent: the
    *     deletion took effect, the index is restored. Unknown: nothing is touched.
    *   - The original index was deleted (`RecreateOriginal`, `CopyBack`, `OpenOriginal`): it is
    *     restored, only if the temporary index exists. The restore deletes the index if it exists
    *     (it holds no document the temporary copy lacks), re-creates it with the original mapping
    *     and settings (without the generated ones), its pipelines set to `_none` and no alias,
    *     copies the documents back through no pipeline, attaches the original pipelines back
    *     (close, update, open; with none, opens it), re-adds each original alias, and deletes the
    *     temporary index LAST.
    *   - `DeleteTemp` is never rolled back: the index holds every document under the new
    *     definition; nothing is touched.
    *
    * 🔴 Any failing step stops the rollback, and after a failed deletion of one copy nothing
    * deletes the other: a deletion that answered a failure may land later. The temporary index
    * never carries an alias (TF-4 D4), so no alias reads both copies.
    */
  private[client] def rollbackMigration(
    index: String,
    tempIndex: String,
    original: IndexBackup,
    failedAt: MigrationStep
  ): RollbackOutcome = {
    import MigrationStep._
    import RollbackOutcome._

    logger.warn(s"Rolling back migration for '$index' (failed to ${failedAt.name})")

    val outcome = failedAt match {
      case CreateTemp | CopyToTemp => Unchanged(removeTemporary(tempIndex))

      case DeleteOriginal =>
        step(indexExists(index, pattern = false)) match {
          case ElasticSuccess(true) =>
            Unchanged(Some(IndexMigration.mayStillBeDeleted(index)))
          case ElasticSuccess(false) => restoreFrom(index, tempIndex, original, whole = false)
          case ElasticFailure(error) =>
            // nothing is deleted
            Kept(error.copy(message = s"could not tell whether it was deleted: ${error.message}"))
        }

      case RecreateOriginal | CopyBack | OpenOriginal =>
        restoreFrom(index, tempIndex, original, whole = false)

      case DeleteTemp =>
        Unchanged(
          Some(
            ElasticError(s"index '$index' already holds every document; nothing was rolled back")
          )
        )
    }
    outcome match {
      case Unchanged(None) | Restored(None) =>
        logger.info(s"✅ Rollback index completed for '$index'")
      case _ =>
    }
    outcome
  }

  private def step[T](request: => ElasticResult[T]): ElasticResult[T] =
    ElasticResult.attempt(request).flatMap(r => r)

  /** Deletes the temporary index `tempIndex` if it exists; the reason when it is, or may be, left.
    */
  private[client] def removeTemporary(tempIndex: String): Option[ElasticError] =
    step(indexExists(tempIndex, pattern = false)) match {
      case ElasticSuccess(false) => None
      case ElasticSuccess(true) =>
        step(deleteIndex(tempIndex)) match {
          case ElasticSuccess(true)  => None
          case ElasticSuccess(_)     => Some(ElasticError("its deletion was not acknowledged"))
          case ElasticFailure(error) => Some(error)
        }
      case ElasticFailure(error) =>
        Some(error.copy(message = s"could not tell whether it exists: ${error.message}"))
    }

  /** Makes `index` as `definition` says it with the documents `tempIndex` holds, copied through no
    * pipeline: the restore of a failed migration, given the ORIGINAL definition
    * ([[rollbackMigration]]), and the replacement of a table by its new rows where an index cannot
    * be cloned, given the NEW one ([[putInPlace]]). An index named `index` is deleted first: the
    * caller knows `tempIndex` holds every document that matters.
    *
    * `Kept` when a step fails: `tempIndex` then holds every document. It is deleted last, and only
    * if Elasticsearch answered that the copy is complete ([[copyDocuments]]).
    *
    * @param whole
    *   `index` is created as it stays, with its pipelines and aliases, and none of its settings is
    *   changed afterwards: this asks no right but those of a deletion, a creation and a write. The
    *   copy names no pipeline (`dest.pipeline`), which leaves out a default pipeline, never a final
    *   one ([[IndexMigration.runsFinalPipeline]]). `false`: the pipelines are detached during the
    *   copy, then attached back (close, update, open), and the aliases added last.
    */
  private[client] def restoreFrom(
    index: String,
    tempIndex: String,
    definition: IndexBackup,
    whole: Boolean
  ): RollbackOutcome = {
    import RollbackOutcome._

    step(indexExists(tempIndex, pattern = false)) match {
      case ElasticSuccess(false) => NoTemporaryCopy
      case ElasticFailure(error) =>
        Kept(
          error.copy(message =
            s"could not tell whether the temporary index exists: ${error.message}"
          )
        )
      case ElasticSuccess(true) =>
        val copiedBack = for {
          // The definition's settings without the generated ones, its pipelines detached: the
          // documents of the temporary index already went through them
          detached <- step(
            ElasticResult.success {
              val settings = copyableSettings(definition.settings)
              if (whole) (settings, None) else IndexMigration.detachPipelines(settings)
            }
          )

          // Delete the index left by the forward steps, if any
          _ <- step(indexExists(index, pattern = false)).flatMap {
            case true =>
              step(deleteIndex(index))
                .filter(_ == true, s"the deletion of index '$index' was not acknowledged")
            case false => ElasticResult.success(true)
          }

          // Create it with the definition's settings and mapping (a create body, TF-4 D5), no
          // pipeline, without aliases
          _ <- step(
            createIndex(
              index,
              detached._1,
              Some(definition.mapping),
              if (whole) definition.aliases else Nil
            )
          ).filter(_ == true, s"the creation of index '$index' was not acknowledged")

          // Copy the documents back, through no pipeline. A refresh asked of the reindex itself
          // would fail it for a user who may not refresh
          answered <- step(
            copyDocuments(
              tempIndex,
              index,
              refresh = !whole,
              pipeline =
                if (whole && IndexMigration.runsDefaultPipeline(definition.settings))
                  Some(IndexMigration.NoPipeline)
                else None,
              alone = false
            )
          )
        } yield (detached._2, answered)

        copiedBack match {
          case ElasticFailure(error) => Kept(error)
          case ElasticSuccess((_, answered)) if whole =>
            step(refresh(index))
            Restored(leftBehind(index, tempIndex, answered))
          case ElasticSuccess((attachPipelines, answered)) =>
            // From here the index holds every document
            val reopened = for {
              // Attach the definition's pipelines (close, update, open), else open the index
              _ <- attachPipelines match {
                case Some(pipelines) =>
                  step(updateSettings(index, pipelines)) match {
                    case ElasticSuccess(true) => ElasticResult.success(true)
                    case ElasticSuccess(_) =>
                      ElasticResult.failure(
                        ElasticError(
                          s"re-attaching the original pipelines to index '$index' (close, update the settings, open) was not acknowledged, the index may be left closed"
                        )
                      )
                    case ElasticFailure(error) =>
                      // TF-4 (D8, D-TF-71): the index's state is said once. updateSettings
                      // re-opened it after a failure that followed its close: the outcome it
                      // appended says it. It closed nothing (a close refused with a status, or
                      // its own validation, the one updateSettings failure without that
                      // outcome): nothing to say. Else it may be closed with no open sent (the
                      // open after a successful update failed, the close failed in transport):
                      // said here.
                      val state =
                        if (reopenOutcomeIn(index, error)) ""
                        else if (
                          error.operation.contains("updateSettings") ||
                          (error.operation.contains("closeIndex") && error.statusCode.isDefined)
                        ) ""
                        else ", the index may be left closed"
                      ElasticResult.failure(
                        error.copy(message =
                          s"re-attaching the original pipelines to index '$index' (close, update the settings, open) failed$state: ${error.message}"
                        )
                      )
                  }
                case None =>
                  step(openIndex(index))
                    .filter(_ == true, s"the opening of index '$index' was not acknowledged")
              }

              // Add the definition's aliases (their filter raw since TF-4 D1)
              _ <- definition.aliases.foldLeft(ElasticResult.success(true)) { (previous, alias) =>
                previous.flatMap { _ =>
                  step(addAlias(alias.copy(table = index)))
                    .filter(_ == true, s"alias '${alias.alias}' was not added back")
                }
              }
            } yield true

            reopened match {
              case ElasticFailure(error) => Kept(error)
              case ElasticSuccess(_)     =>
                // Cleanup temp, LAST
                Restored(leftBehind(index, tempIndex, answered))
            }
        }
    }
  }

  /** Deletes `tempIndex` once `index` holds its documents, but only if Elasticsearch `answered`
    * that their copy is complete; why it is left, else `None`.
    */
  private def leftBehind(
    index: String,
    tempIndex: String,
    answered: Boolean
  ): Option[ElasticError] =
    if (!answered) Some(IndexMigration.onlyCounted(index))
    else
      step(deleteIndex(tempIndex)) match {
        case ElasticSuccess(true)  => None
        case ElasticSuccess(_)     => Some(ElasticError("its deletion was not acknowledged"))
        case ElasticFailure(error) => Some(error)
      }

  /** Replaces the table `index` by the new rows `tempIndex` holds, the definition `definition`
    * says, and deletes `tempIndex` last. Nothing is deleted before `tempIndex` holds every new row,
    * and a failure after the deletion of `index` never deletes `tempIndex`: it is named.
    *
    *   - `clones`: `tempIndex` is cloned under the name `index`: no row is copied. It is deleted
    *     only once the clone's shards are active: before, they are read from it.
    *   - Else, or when the clone failed, [[restoreFrom]] copies the rows. So it does for a user who
    *     may not change a setting (the `manage` privilege): a clone asks for a write block.
    *
    * @param definition
    *   the table to put in place: its settings, mapping and aliases. Its pipelines are those that
    *   ran on the rows of `tempIndex`, an index template's included
    * @param tempMapping
    *   the mapping `tempIndex` was created with
    * @param built
    *   `tempIndex` as Elasticsearch created it: what a clone does not copy (the replicas, and the
    *   aliases an index template gave it) is read from it
    * @param rows
    *   the documents written into `tempIndex`
    * @param clones
    *   an index can be cloned, by this version of Elasticsearch and by this user as far as is known
    * @param hidden
    *   `tempIndex` is hidden
    * @param installPipelines
    *   writes the table's ingest pipelines, run once `index` is deleted
    * @return
    *   whether `tempIndex` is deleted; `index` holds the new rows either way
    */
  private[client] def putInPlace(
    index: String,
    tempIndex: String,
    definition: IndexBackup,
    tempMapping: String,
    built: Schema,
    rows: Long,
    clones: Boolean,
    hidden: Boolean,
    installPipelines: () => ElasticResult[Boolean]
  ): ElasticResult[Boolean] = {
    import RollbackOutcome._

    def unchanged(cause: ElasticError, tempLeft: Option[ElasticError]): ElasticResult[Boolean] =
      ElasticFailure(
        IndexMigration.migrationError(index, tempIndex, cause, Unchanged(tempLeft))
      )

    def lost(cause: ElasticError, reason: Option[ElasticError]): ElasticResult[Boolean] = {
      val error = IndexMigration.replacementError(index, tempIndex, cause, reason)
      logger.error(s"❌ ${error.message}")
      ElasticFailure(error)
    }

    def inPlace(tempLeft: Option[ElasticError]): ElasticResult[Boolean] = {
      tempLeft match {
        case Some(why) =>
          logger.warn(
            s"⚠️ Index '$index' was replaced; the temporary index '$tempIndex' was kept: ${why.message}. Before you delete it, check that '$index' holds every document of '$tempIndex'."
          )
        case None => logger.info(s"✅ Index '$index' replaced")
      }
      ElasticSuccess(tempLeft.isEmpty)
    }

    def copied(cause: Option[ElasticError]): ElasticResult[Boolean] =
      step(installPipelines()) match {
        case ElasticFailure(error) => lost(cause.getOrElse(error), cause.map(_ => error))
        case ElasticSuccess(_) =>
          val whole = !IndexMigration.runsFinalPipeline(definition.settings)
          restoreFrom(index, tempIndex, definition, whole) match {
            case Restored(tempLeft) => inPlace(tempLeft)
            case Kept(reason)       => lost(cause.getOrElse(reason), cause.map(_ => reason))
            case outcome            =>
              // `tempIndex` is gone: someone else deleted it
              ElasticFailure(
                IndexMigration.migrationError(
                  index,
                  tempIndex,
                  cause.getOrElse(ElasticError(s"index '$index' was deleted")),
                  outcome
                )
              )
          }
      }

    // `_clone` refuses an index that can be written. The index stays open: no close, as
    // `updateSettings` sends
    val blocked = clones && {
      step(executeUpdateSettings(tempIndex, IndexMigration.WriteBlock))
        .filter(_ == true, s"the write block of index '$tempIndex' was not acknowledged") match {
        case ElasticSuccess(_) => true
        // the user may not change a setting: the rows are copied, if nothing is lost by it
        case ElasticFailure(error) if error.statusCode.contains(403) =>
          IndexMigration.copyRefusal(index, definition, tempMapping, error) match {
            case Some(refusal) => return unchanged(refusal, removeTemporary(tempIndex))
            case None          => false
          }
        case ElasticFailure(error) => return unchanged(error, removeTemporary(tempIndex))
      }
    }

    // a reindex copies what a search sees, and nothing else holds the rows once `index` is deleted
    def visible: ElasticResult[Boolean] =
      step(searchable(tempIndex, rows))
        .filter(_ == true, s"index '$tempIndex' was not refreshed")

    if (!blocked)
      visible match {
        case ElasticFailure(error) => return unchanged(error, removeTemporary(tempIndex))
        case _                     =>
      }

    logger.warn(
      s"Index '$index' is deleted, then replaced by the index '$tempIndex', which holds its new rows: if this client stops before '$index' is back, they are in '$tempIndex'"
    )
    val deleted = step(deleteIndex(index))
    // whatever was answered, `index` may be gone: what is remembered of it is what it was
    invalidateSchema(index)
    deleted match {
      case ElasticSuccess(true) =>
      // already gone
      case ElasticFailure(error) if error.statusCode.contains(404) =>
      case ElasticFailure(error) if error.statusCode.exists(s => s >= 400 && s < 500 && s != 408) =>
        return unchanged(error, removeTemporary(tempIndex))
      case answer =>
        // a deletion that answered nothing, or a server error, may still take effect
        val cause = answer match {
          case ElasticFailure(error) => error
          case _ => ElasticError(s"the deletion of index '$index' was not acknowledged")
        }
        step(indexExists(index, pattern = false)) match {
          case ElasticSuccess(false) =>
          case ElasticSuccess(true) =>
            return unchanged(cause, Some(IndexMigration.mayStillBeDeleted(index)))
          case ElasticFailure(error) =>
            return ElasticFailure(
              IndexMigration.undecidedError(index, tempIndex, cause, error)
            )
        }
    }

    if (!blocked) copied(None)
    else {
      val cloned = for {
        _ <- step(installPipelines())
        active <- step(
          cloneIndex(
            tempIndex,
            index,
            IndexMigration.cloneBody(index, definition, built, hidden)
          )
        ).filter(_ == true, s"the copy of index '$tempIndex' to '$index' was not active in time")
      } yield active
      cloned match {
        case ElasticSuccess(_) =>
          inPlace(leftBehind(index, tempIndex, answered = true))
        case ElasticFailure(error) =>
          logger.warn(
            s"⚠️ Index '$tempIndex' could not be cloned to '$index': ${error.message}. Its rows are copied instead."
          )
          // a clone keeps what `_source` leaves out, a copy loses it
          IndexMigration.sourceRefusal(tempIndex, tempMapping, tempMapping) match {
            case Some(refusal) => lost(error, Some(refusal))
            case None =>
              visible match {
                case ElasticFailure(unseen) => lost(error, Some(unseen))
                case _                      => copied(Some(error))
              }
          }
      }
    }
  }

  // ========================================================================
  // METHODS TO IMPLEMENT
  // ========================================================================

  private[client] def executeSetMapping(index: String, mapping: String): ElasticResult[Boolean]

  private[client] def executeGetMapping(index: String): ElasticResult[String]

  private[client] def executeGetAllMappings(
    indices: Seq[String]
  ): ElasticResult[Map[String, String]]
}
