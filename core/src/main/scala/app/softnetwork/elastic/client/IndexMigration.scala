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
import app.softnetwork.elastic.sql.schema.{IngestPipelineType, Schema, TableAlias}
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode

import java.util.UUID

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

  /** The longest index name Elasticsearch accepts, in bytes. */
  private val MaxNameBytes = 255

  /** The name of the temporary index built beside `index`: `<index>~tmp~<8 hex>`, or `tmp~<8 hex>`
    * when that would be longer than Elasticsearch accepts.
    *
    * Elasticsearch takes `~` in the name of an index, and a URL carries it as it is. The names of
    * the indices of one application are parted by `_`, `-` or `.`: a pattern or an index template
    * on them (`logs_*`) never matches the temporary index of `logs`.
    */
  def temporaryName(index: String): String = {
    val short = s"tmp~${UUID.randomUUID().toString.take(8)}"
    val name = s"$index~$short"
    if (name.getBytes("UTF-8").length <= MaxNameBytes) name else short
  }

  /** [[temporaryName]] for an index filled by a statement that reads `readBy` (its FROM
    * expressions): a name none of them reads, so the statement never reads the rows it writes;
    * `None` when a pattern (`*`) reads every name.
    *
    * @param hidden
    *   the index is hidden (`index.hidden`) while it is filled: Elasticsearch leaves it out of a
    *   pattern, unless the pattern and the name both start with a dot
    */
  def temporaryName(index: String, readBy: Seq[String], hidden: Boolean): Option[String] = {
    val name = temporaryName(index)
    Seq(name, name.substring(name.lastIndexOf("tmp~"))).find(!reads(readBy, _, hidden))
  }

  /** Does one of the FROM expressions `readBy` read the index `name`, `hidden` or not? */
  def reads(readBy: Seq[String], name: String, hidden: Boolean): Boolean =
    readBy.exists { expression =>
      val parts = expression.split(",").map(_.trim).toList
      IndicesApi.reads(
        if (hidden)
          parts.filter(p => p.startsWith("-") || (p.startsWith(".") && name.startsWith(".")))
        else parts,
        name
      )
    }

  /** The name of an ingest pipeline of the temporary index `tempIndex`: a pipeline's name takes no
    * `~` ([[ElasticClientHelpers.validatePipelineName]]).
    */
  def temporaryPipelineName(tempIndex: String, pipelineType: IngestPipelineType): String =
    s"${tempIndex.replace('~', '_')}_ddl_${pipelineType.name.toLowerCase}_pipeline"

  /** What makes an index read-only for writes, its metadata still open to change: the state
    * `_clone` asks of the index it clones.
    */
  val WriteBlock: String = """{"index":{"blocks":{"write":true}}}"""

  /** What a new index already is: a change that tells whether the user may change a setting. */
  val NoWriteBlock: String = """{"index":{"blocks":{"write":false}}}"""

  /** What leaves an index out of a pattern (Elasticsearch 7.7). */
  val Hidden: String = """{"index":{"hidden":true}}"""

  /** The body of the `_clone` that puts the temporary index under the name of the table: every
    * setting the clone takes from the temporary index and the table does not have is reset, and
    * what a clone does not copy (the replicas, the aliases) is given.
    *
    * @param definition
    *   the table: its settings (its pipelines included) and aliases
    * @param built
    *   the temporary index as Elasticsearch created it, the defaults of the cluster and of an index
    *   template included; an alias it had and the table does not declare comes from a template
    *   (`{index}` in its name is the name of the index), and an alias of the table wins over it
    * @param hidden
    *   the temporary index is hidden
    */
  def cloneBody(
    index: String,
    definition: IndexBackup,
    built: Schema,
    hidden: Boolean
  ): String = {
    val own = mapper.readTree(definition.settings).path("index")
    val actual = built.indexSettings.path("index")
    val body = mapper.createObjectNode()
    val settings = body.putObject("settings")
    def give(key: String, value: JsonNode): Unit = {
      settings.set[JsonNode](
        s"index.$key",
        if (value.isMissingNode) mapper.getNodeFactory.nullNode() else value
      )
      ()
    }
    give("blocks.write", own.path("blocks").path("write"))
    if (hidden) give("hidden", own.path("hidden"))
    Seq("number_of_replicas", "auto_expand_replicas")
      .filter(actual.has(_))
      .foreach(key => give(key, actual.path(key)))
    (pipelineSettings :+ RefreshInterval)
      .filter(own.has(_))
      .foreach(key => give(key, own.path(key)))
    val aliases =
      (built.indexAliases.map(a => a.copy(alias = a.alias.replace(built.name, index))) ++
        definition.aliases).map(a => a.alias -> a.node).toMap
    if (aliases.nonEmpty) {
      val node = body.putObject("aliases")
      aliases.foreach { case (name, alias) =>
        node.set[JsonNode](name, alias)
        ()
      }
    }
    mapper.writeValueAsString(body)
  }

  private def text(e: ElasticError): String = e.message.trim.stripSuffix(".")

  /** The setting a temporary index does not take from its table: its rows must be seen by the
    * search that copies them, and a user may not hold the right to refresh an index.
    */
  val RefreshInterval: String = "refresh_interval"

  /** Is `interval` one Elasticsearch takes for sure? Any other goes to the temporary index, so that
    * Elasticsearch judges it before the table is deleted.
    */
  def knownInterval(interval: Any): Boolean =
    String.valueOf(interval).matches("-1|0|[0-9]{1,9}(ms|s|m|h|d)")

  /** Why a table cannot be replaced by a user who may not change a setting (the `manage`
    * privilege), or `None`. Its rows are then copied to the new table, which is created as it
    * stays: a default pipeline is left out of the copy (`dest.pipeline`), a final one is not, and
    * the values that `_source` leaves out are lost.
    *
    * @param tempMapping
    *   the mapping of the temporary index, which the rows are copied from
    */
  def copyRefusal(
    index: String,
    definition: IndexBackup,
    tempMapping: String,
    denied: ElasticError
  ): Option[ElasticError] = {
    val reason =
      if (runsFinalPipeline(definition.settings))
        Some("its final pipeline would run on them a second time")
      else
        sourceRefusal(index, tempMapping, tempMapping)
          .map(_ => "the values its _source leaves out would be lost")
    reason.map(why =>
      denied.copy(message =
        s"${text(denied)}. CREATE OR REPLACE TABLE needs the 'manage' privilege on the indices " +
        s"'$index~tmp~*' to replace this table: without it the new rows are copied to '$index', " +
        s"and $why"
      )
    )
  }

  /** Does an index with these settings run a default pipeline? */
  def runsDefaultPipeline(settings: String): Boolean = runs(settings, "default_pipeline")

  /** Does an index with these settings run a final pipeline? */
  def runsFinalPipeline(settings: String): Boolean = runs(settings, "final_pipeline")

  /** The indices, or the index templates, whose settings name `pipeline` as one of `keys`, in what
    * Elasticsearch answers of them ([[PipelineApi.indexPipelines]],
    * [[PipelineApi.templatePipelines]]): an object by name or, for composable templates, a list.
    */
  def running(
    answer: JsonNode,
    pipeline: String,
    keys: Seq[String] = pipelineSettings
  ): List[String] = {
    // nested, or under a prefix
    val names = keys ++ keys.map(key => s"index.$key")
    val composable = answer.path("index_templates")
    val settings: Iterator[(String, JsonNode)] =
      if (composable.isArray)
        composable.elements().asScala.map(template => template.path("name").asText() -> template)
      else answer.fields().asScala.map(entry => entry.getKey -> entry.getValue)
    settings.collect {
      case (name, node)
          if names.exists(key => node.findValues(key).asScala.exists(_.asText("") == pipeline)) =>
        name
    }.toList
  }

  private def runs(settings: String, key: String): Boolean = {
    val root = mapper.readTree(settings)
    val pipeline = Option(root.get("index")).getOrElse(root).path(key).asText("")
    pipeline.nonEmpty && pipeline != NoPipeline
  }

  /** Why the temporary index is kept once `index` holds its documents: Elasticsearch never said the
    * copy was complete, they were only counted.
    */
  def onlyCounted(index: String): ElasticError =
    ElasticError(
      s"the answer of the copy to index '$index' was lost and its documents were only counted"
    )

  /** Why a temporary index is kept after a deletion of `index` that failed while `index` is still
    * there.
    */
  def mayStillBeDeleted(index: String): ElasticError =
    ElasticError(s"the deletion of index '$index' failed and may still take effect")

  /** The error of a table's replacement that failed once the table was deleted: `cause`, then where
    * the new rows are, with the reason of the second way when both failed. 500: nothing the
    * statement holds is wrong.
    */
  def replacementError(
    index: String,
    tempIndex: String,
    cause: ElasticError,
    reason: Option[ElasticError]
  ): ElasticError =
    cause.copy(
      message =
        s"${text(cause)}. Index '$index' was deleted and its new rows could not be put in its place" +
        s"${reason.map(r => s": ${text(r)}").getOrElse("")}; they are kept in index '$tempIndex'.",
      statusCode = Some(500)
    )

  /** The error of a table's replacement whose deletion failed and whose table could not be looked
    * up: nothing more is deleted.
    */
  def undecidedError(
    index: String,
    tempIndex: String,
    cause: ElasticError,
    reason: ElasticError
  ): ElasticError =
    cause.copy(
      message = s"${text(cause)}. Whether index '$index' was deleted is unknown: ${text(
        reason
      )}; its new rows are kept in index '$tempIndex'.",
      statusCode = Some(500)
    )

  /** The error of a failed migration: the cause, then ONE sentence saying where the documents are.
    * Unchanged and Restored keep the cause's status; any other outcome answers 500.
    */
  def migrationError(
    index: String,
    tempIndex: String,
    cause: ElasticError,
    outcome: RollbackOutcome
  ): ElasticError = {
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
