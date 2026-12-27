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

import app.softnetwork.elastic.client.result.ElasticError
import app.softnetwork.elastic.sql.schema.TableAlias
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode

import scala.jdk.CollectionConverters._

/** What a reindex migration backs up before it starts: the definition its rollback restores.
  *
  * @param mapping
  *   the original mapping, as a create request takes it (`getMappingProperties`, typeless; TF-4
  *   D5): the restore re-creates the index with it as it is
  * @param settings
  *   the original settings as JSON, `{"index": {…}}` or the raw `index` object; the settings
  *   Elasticsearch generates are removed when it is restored
  * @param aliases
  *   the original aliases, re-added one by one after the documents are back
  */
private[client] final case class IndexBackup(
  mapping: String,
  settings: String,
  aliases: Seq[TableAlias]
)

/** The steps of a reindex migration, in order. The rollback decides from the step that FAILED. */
private[client] sealed abstract class MigrationStep(val name: String)

private[client] object MigrationStep {

  /** Create the temporary index with the new definition. */
  case object CreateTemp extends MigrationStep("create the temporary index")

  /** Copy the documents to the temporary index. */
  case object CopyToTemp extends MigrationStep("copy to the temporary index")

  /** Delete the original index. */
  case object DeleteOriginal extends MigrationStep("delete the original index")

  /** Re-create the index with the new definition. */
  case object RecreateOriginal extends MigrationStep("re-create the index")

  /** Copy the documents back from the temporary index. */
  case object CopyBack extends MigrationStep("copy back from the temporary index")

  /** Open the re-created index. */
  case object OpenOriginal extends MigrationStep("open the index")

  /** Delete the temporary index. Its failure is not a migration failure: the index already holds
    * every document under the new definition.
    */
  case object DeleteTemp extends MigrationStep("delete the temporary index")
}

/** Where the documents are after the rollback of a failed migration. */
private[client] sealed trait RollbackOutcome

private[client] object RollbackOutcome {

  /** The original index was never deleted and is as it was. `tempLeft` is set when the temporary
    * index was kept: its deletion failed, or the deletion of the original may still take effect.
    */
  final case class Unchanged(tempLeft: Option[ElasticError]) extends RollbackOutcome

  /** The original index was deleted and is back, documents, settings and aliases. `tempLeft` is set
    * when the temporary index could not be deleted afterwards.
    */
  final case class Restored(tempLeft: Option[ElasticError]) extends RollbackOutcome

  /** The restore stopped: the temporary index holds every document and is kept. */
  final case class Kept(reason: ElasticError) extends RollbackOutcome

  /** The original index was deleted and no temporary index exists: nothing was touched. */
  case object NoTemporaryCopy extends RollbackOutcome
}

private[client] object IndexMigration {
  import RollbackOutcome._

  /** The error of a failed migration: the cause, then ONE sentence saying where the documents are.
    * Unchanged and Restored keep the cause's status; any other outcome answers 500.
    */
  def migrationError(
    index: String,
    tempIndex: String,
    cause: ElasticError,
    outcome: RollbackOutcome
  ): ElasticError = {
    def text(e: ElasticError): String = e.message.trim.stripSuffix(".")
    def kept(tempLeft: Option[ElasticError]): String =
      tempLeft.map(e => s"; the temporary index '$tempIndex' was kept: ${text(e)}").getOrElse("")
    val (state, status) = outcome match {
      case Unchanged(tempLeft) =>
        (s"Index '$index' is unchanged${kept(tempLeft)}.", cause.statusCode)
      case Restored(tempLeft) =>
        (s"Index '$index' was restored with its documents${kept(tempLeft)}.", cause.statusCode)
      case Kept(reason) =>
        (
          s"Index '$index' could not be restored: ${text(reason)}; its documents are kept in index '$tempIndex'.",
          Some(500)
        )
      case NoTemporaryCopy =>
        (
          s"Index '$index' was left as it is: no temporary index '$tempIndex' exists.",
          Some(500)
        )
    }
    cause.copy(message = s"${text(cause)}. $state", statusCode = status)
  }

  /** The value of a pipeline setting that runs no pipeline (the forward's, too). */
  val NoPipeline: String = "_none"

  /** The pipeline settings a restore detaches while it copies the documents back. */
  val pipelineSettings: Seq[String] = Seq("default_pipeline", "final_pipeline")

  /** The settings a restore creates the index with, and the settings that attach the original
    * pipelines back once the documents are copied back.
    *
    * Each of [[pipelineSettings]] that `settings` carries is set to [[NoPipeline]]: the documents
    * copied back are already as the original held them, and a pipeline would run on them a second
    * time. It is set, not removed, so an index template cannot supply a pipeline. The keys are
    * looked for where `copyableSettings` looks: under `index` when there is one, else at the root;
    * every other key and value is left as it was.
    *
    * @return
    *   the settings to create the index with, and `{"index": {<key>: <original value>, …}}` when
    *   `settings` carries a pipeline setting (`None`: it carries none, nothing to attach back)
    */
  def detachPipelines(settings: String): (String, Option[String]) =
    mapper.readTree(settings) match {
      case root: ObjectNode =>
        val target = root.get("index") match {
          case index: ObjectNode => index
          case _                 => root
        }
        val carried = pipelineSettings.filter(key => target.has(key))
        if (carried.isEmpty) (settings, None)
        else {
          val attach = mapper.createObjectNode()
          val original = attach.putObject("index")
          carried.foreach { key =>
            original.set[JsonNode](key, target.get(key).deepCopy[JsonNode]())
            target.put(key, NoPipeline)
          }
          (mapper.writeValueAsString(root), Some(mapper.writeValueAsString(attach)))
        }
      case _ => (settings, None)
    }

  /** Story TF-4 (D11, D-TF-63/66/67) -- why a reindex migration of `index` to `target` would lose
    * documents through `_source`, or `None`.
    *
    * A reindex copies each document through its `_source` only, twice: to the temporary index
    * created with the NEW mapping, then back. The root `_source` of both mappings is read through
    * [[MappingConverter.typeless]] (#292) with no version (D-TF-71): `_source` is a root key no
    * per-major step touches, so the verdict never depends on `GET /`. The first match refuses:
    *   1. the target's `_source` is disabled (`enabled` the boolean `false` or the text `"false"`,
    *      A-6): nothing could be copied back after the deletion, whatever the index's says;
    *   1. the target's `includes` / `excludes` differ from the index's: the values it leaves out
    *      are lost;
    *   1. the index's own `_source` is filtered: the first copy drops the values the index indexed
    *      but left out of its `_source`, whatever the target.
    *
    * A disabled index `_source` toward a whole target is not refused: the first copy fails before
    * the deletion, or there is nothing to copy. 0 RPC: the caller counts the documents only on a
    * match (an empty index migrates, D-TF-67).
    *
    * @return
    *   the reason, status 400 (`operation` "migrateIndex")
    */
  def sourceRefusal(
    index: String,
    current: String,
    target: String
  ): Option[ElasticError] = {
    def sourceOf(mapping: String): Option[ObjectNode] =
      scala.util.Try(mapper.readTree(mapping)).toOption match {
        case Some(root: ObjectNode) =>
          MappingConverter.typeless(root, None).get("_source") match {
            case source: ObjectNode => Some(source)
            case _                  => None
          }
        case _ => None
      }
    // A-6: `enabled` as Elasticsearch parses it (`Booleans.parseBoolean`: the boolean, or exactly
    // the text "true" / "false"; any other text fails the create before anything is deleted)
    def disabled(source: ObjectNode): Boolean =
      Option(source.get("enabled")).exists { e =>
        (e.isBoolean && !e.booleanValue()) || (e.isTextual && e.textValue() == "false")
      }
    def filters(source: Option[ObjectNode]): (Seq[String], Seq[String]) = {
      def paths(source: ObjectNode, key: String): Seq[String] =
        Option(source.get(key)) match {
          case Some(array) if array.isArray => array.elements().asScala.map(_.asText()).toList
          case Some(one) if one.isTextual   => Seq(one.asText())
          case _                            => Nil
        }
      source.map(s => (paths(s, "includes"), paths(s, "excludes"))).getOrElse((Nil, Nil))
    }
    def filtered(f: (Seq[String], Seq[String])): Boolean = f._1.nonEmpty || f._2.nonEmpty
    val instead = "; load a new index from the original documents instead"
    val indexSource = sourceOf(current)
    val targetSource = sourceOf(target)
    val reason: Option[String] = targetSource match {
      case Some(t) if disabled(t) =>
        Some(
          s"Index '$index' cannot be migrated to a mapping whose _source is disabled (${mapper
            .writeValueAsString(t)}): a reindex copies each document through its _source, so none could be copied back$instead"
        )
      case Some(t) if filtered(filters(Some(t))) && filters(Some(t)) != filters(indexSource) =>
        Some(
          s"Index '$index' cannot be migrated to a mapping whose _source is filtered (${mapper
            .writeValueAsString(t)}): a reindex copies each document through its _source, so the values it leaves out would be lost$instead"
        )
      case _ =>
        indexSource.filter(s => filtered(filters(Some(s)))).map { s =>
          s"Index '$index' cannot be migrated: its own _source is filtered (${mapper
            .writeValueAsString(s)}), so a reindex would lose the values it leaves out$instead"
        }
    }
    reason.map(message =>
      ElasticError(
        message = message,
        statusCode = Some(400),
        index = Some(index),
        operation = Some("migrateIndex")
      )
    )
  }
}
