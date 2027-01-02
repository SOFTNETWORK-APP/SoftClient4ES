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
import akka.stream.scaladsl.{Sink, Source}
import app.softnetwork.elastic.client.IndexCluster._
import app.softnetwork.elastic.client.bulk._
import app.softnetwork.elastic.client.result._
import app.softnetwork.elastic.client.scroll._
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.{CreateTable, SearchStatement}
import app.softnetwork.elastic.sql.schema.{CompositeKey, Table, TableAlias}
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import org.mockito.Mockito
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.slf4j.{Logger, LoggerFactory}

import scala.collection.immutable.ListMap
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.jdk.CollectionConverters._
import scala.util.Try

/** `CREATE OR REPLACE TABLE` never costs a table its rows, Docker-free, on [[IndexCluster]]: the
  * new table is built beside the old one, judged, and only then put in its place.
  *
  *   - each step failing in turn: before the table is deleted, it is as it was and nothing else is
  *     left; after, every new row is in the table or in the index the error names;
  *   - the requests each route sends;
  *   - the way the new table is put in place, by version of Elasticsearch and by what the user may
  *     do;
  *   - the aliases and the pipelines, those of an index template included;
  *   - the rows Elasticsearch refuses, and how they are sent;
  *   - the name of the temporary index, which the statement never reads;
  *   - a copy whose answer is lost.
  *
  * The SELECT's rows are given ([[Cluster.rows]]); the insert that writes them, and everything
  * after, is the run's.
  */
class CreateOrReplaceTableSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll {

  implicit private val system: ActorSystem = ActorSystem("create-or-replace-table")

  override def afterAll(): Unit = {
    Await.result(system.terminate(), 10.seconds)
    super.afterAll()
  }

  // ----------------------------------------------------------------------------------------------
  // fixtures
  // ----------------------------------------------------------------------------------------------

  private val pipeline = "t_ddl_default_pipeline"

  /** The pipeline of the table replaced. */
  private val oldPipeline = """{"description":"the old one","processors":[]}"""

  private val settings = """{"number_of_shards":"1","number_of_replicas":"0"}"""

  private def table(sql: String): Table = Parser(sql) match {
    case Right(create: CreateTable) => create.schema
    case other                      => fail(s"[$sql] expected a CREATE TABLE, got $other")
  }

  private val source = table("CREATE TABLE src (id KEYWORD, v INT, PRIMARY KEY (id))")

  private val partitioned =
    table("CREATE TABLE p (id KEYWORD, d DATE, PRIMARY KEY (id)) PARTITION BY d (MONTH)")

  private def row(id: String, v: Any): ListMap[String, Any] = ListMap("id" -> id, "v" -> v)

  /** What the SELECT answers. */
  private val answered: Seq[ListMap[String, Any]] = Seq(row("a", 1), row("b", 2))

  /** The documents they are written as. */
  private val newDocs: Map[String, String] =
    Map("a" -> """{"id":"a","v":1}""", "b" -> """{"id":"b","v":2}""")

  private type Rule = PartialFunction[(String, String, Int), Fault]

  private val oldDocs: Map[String, String] = Map("old" -> """{"id":"old"}""")

  /** [[IndexCluster]] on a given version, answering a SELECT's rows and a bulk, and `_clone` as
    * Elasticsearch does: the source must be write-blocked and the target absent; the replicas are
    * not copied; a null resets a setting and stays in the settings, with the marks of the clone
    * (7.17). An index is not created with an alias that is the name of one, or that another one
    * holds with another `is_hidden`.
    */
  private class Cluster(
    esVersion: String,
    log: Logger = LoggerFactory.getLogger(classOf[CreateOrReplaceTableSpec])
  ) extends IndexCluster(Map(pipeline -> oldPipeline), log) {

    var rows: Source[ListMap[String, Any], NotUsed] = Source(answered.toList)

    /** How each bulk sends its rows. */
    var bulkActions: Vector[BulkAction.BulkAction] = Vector.empty

    /** The status every item of a bulk is refused with. */
    var busy: Option[Int] = None

    var pipelineRefusal: Option[ElasticError] = None

    /** The aliases an index template gives every index created, `{index}` its name. */
    var templateAliases: Seq[String] = Nil

    /** The settings an index template gives the indices its pattern matches (`t`, `t*`). */
    var templates: Seq[(String, Map[String, String])] = Nil

    /** The pipelines that do something: each adds 1 to `ran` in a document it runs on. */
    var counting: Set[String] = Set.empty

    /** Why an index of this name cannot be created. */
    var refusedName: String => Option[ElasticError] = _ => None

    /** The user has no `write` privilege: `_reindex` is refused. */
    var deniedCopy: Boolean = false

    /** The user may not write a document into an index of this name. */
    var deniedRows: String => Boolean = _ => false

    override private[client] def executeUpdate(
      index: String,
      id: String,
      source: String,
      upsert: Boolean,
      wait: Boolean
    ): ElasticResult[Boolean] = {
      calls += s"update($index)"
      if (deniedRows(index))
        ElasticFailure(
          ElasticError(
            "action [indices:data/write/update] is unauthorized for user [u]",
            statusCode = Some(403)
          )
        )
      else ElasticFailure(ElasticError(s"Document with id: $id not found in index: $index"))
    }

    private def through(document: ObjectNode, pipelines: String*): Unit =
      pipelines.filter(counting).foreach { _ =>
        document.put("ran", document.path("ran").asInt(0) + 1)
      }

    private def pipelineOf(index: String, key: String): String =
      indices.get(index).map(_.settings.path(key).asText("")).getOrElse("")

    private def aliasRefusal(aliases: Seq[TableAlias]): Option[ElasticError] = {
      def heldOtherwise(alias: TableAlias): Boolean =
        indices.values
          .flatMap(_.aliases.get(alias.alias))
          .exists(_.path("is_hidden").asBoolean(false) != alias.isHidden)
      aliases
        .find(a => indices.contains(a.alias))
        .map(a =>
          ElasticError(
            s"Invalid alias name [${a.alias}]: an index or data stream exists with the same name " +
            "as the alias",
            statusCode = Some(400)
          )
        )
        .orElse(
          aliases
            .find(heldOtherwise)
            .map(a =>
              ElasticError(
                s"alias [${a.alias}] has is_hidden set to true on indices [x] but does not have " +
                "is_hidden set to true on indices [y]; alias must have the same is_hidden " +
                "setting on all indices",
                statusCode = Some(500)
              )
            )
        )
    }

    override private[client] def executeReindex(
      sourceIndex: String,
      targetIndex: String,
      refresh: Boolean,
      pipeline: Option[String]
    ): ElasticResult[(Boolean, Option[Long])] = if (sourceIndex == targetIndex) {
      calls += normalise(s"copyIntoItself($sourceIndex)")
      if (deniedCopy) denied("data/write/reindex")
      else
        ElasticFailure(
          ElasticError(
            s"reindex cannot write into an index its reading from [$sourceIndex]",
            statusCode = Some(400)
          )
        )
    } else {
      val answer = super.executeReindex(sourceIndex, targetIndex, refresh, pipeline)
      if (answer.isSuccess)
        indices(targetIndex).docs.values.foreach(
          through(
            _,
            pipeline.getOrElse(pipelineOf(targetIndex, "default_pipeline")),
            pipelineOf(targetIndex, "final_pipeline")
          )
        )
      answer
    }

    override private[client] def executeCreateComposableTemplate(
      templateName: String,
      templateDefinition: String
    ): ElasticResult[Boolean] = {
      calls += s"createTemplate($templateName, $templateDefinition)"
      ElasticResult.success(true)
    }

    /** The user may read, write, create and delete an index, not manage it: no setting changed, no
      * alias removed, no refresh. A search then sees nothing before `refreshedAfter` counts.
      */
    var unprivileged: Boolean = false
    var refreshedAfter: Int = 2
    private var counted = 0

    private def denied(action: String): ElasticFailure =
      ElasticFailure(
        ElasticError(
          s"action [indices:admin/$action] is unauthorized for user [u]",
          statusCode = Some(403)
        )
      )

    override private[client] def executeUpdateSettings(
      index: String,
      settings: String
    ): ElasticResult[Boolean] =
      if (unprivileged) {
        calls += normalise(s"updateSettings($index, $settings)")
        denied("settings/update")
      } else super.executeUpdateSettings(index, settings)

    override private[client] def executeRemoveAlias(
      index: String,
      alias: String
    ): ElasticResult[Boolean] =
      if (unprivileged) {
        calls += normalise(s"removeAlias($index, $alias)")
        denied("aliases")
      } else super.executeRemoveAlias(index, alias)

    override private[client] def executeRefresh(index: String): ElasticResult[Boolean] =
      if (unprivileged) {
        calls += normalise(s"refresh($index)")
        denied("refresh")
      } else super.executeRefresh(index)

    override private[client] def executeCount(
      query: ElasticQuery
    ): ElasticResult[Option[Double]] = if (query.query.contains("_index")) {
      // the rows of `t` an expression sees
      calls += normalise(s"countOfTable(${query.indices.mkString(",")})")
      val names = query.indices.filterNot(_.startsWith("-")).map {
        case pattern if pattern.contains("*") => "src"
        case name                             => concrete(name)
      }
      names.find(!indices.contains(_)) match {
        case Some(missing) =>
          ElasticFailure(ElasticError(s"no such index [$missing]", statusCode = Some(404)))
        case None =>
          val table = mapper.readTree(query.query).findValue("value").asText()
          ElasticResult.success(Some(names.count(_ == table) * indices(table).docs.size.toDouble))
      }
    } else {
      counted += 1
      if (unprivileged && counted <= refreshedAfter) {
        calls += normalise(s"count(${query.indices.mkString(",")})")
        ElasticResult.success(Some(0d))
      } else super.executeCount(query)
    }

    override private[client] def executeCreateIndex(
      index: String,
      settings: String,
      mappings: Option[String],
      aliases: Seq[TableAlias]
    ): ElasticResult[Boolean] =
      refusedName(index).orElse(aliasRefusal(aliases)) match {
        case Some(error) =>
          calls += normalise(s"create($index, refused)")
          ElasticFailure(error)
        case None =>
          val created = super.executeCreateIndex(index, settings, mappings, aliases)
          if (created.toOption.contains(true)) {
            templateAliases.foreach(alias =>
              indices(index).aliases
                .getOrElseUpdate(alias.replace("{index}", index), mapper.createObjectNode())
            )
            for {
              (pattern, own) <- templates
              if IndicesApi.patternMatches(pattern, index)
              (key, value) <- own
              if !indices(index).settings.has(key)
            } indices(index).settings.put(key, value)
          }
          created
      }

    override private[client] def reindexPollMillis: Long = 1L
    override private[client] def reindexStallMillis: Long = 20L

    override private[client] def executeVersion(): ElasticResult[String] = {
      calls += "version"
      ElasticResult.success(esVersion)
    }

    override private[client] def scrollWithSchema(statement: SearchStatement, config: ScrollConfig)(
      implicit
      system: ActorSystem,
      context: ConversionContext
    ): (Option[ResultSchema], Source[(ListMap[String, Any], ScrollMetrics), NotUsed]) =
      (None, rows.map(row => row -> ScrollMetrics()))

    override private[client] def bulkWithResultOf[D](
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
      implicit val ec: ExecutionContext = system.dispatcher
      val index = bulkOptions.defaultIndex
      bulkActions = bulkActions :+ action
      items.runWith(Sink.seq).map { all =>
        calls += normalise(s"bulk($index)")
        val into = indices(index)
        val failed = all.map(toDocument).flatMap { json =>
          val document = mapper.readTree(json).asInstanceOf[ObjectNode]
          val id = document.path("id").asText()
          def refused(message: String, status: Int): Option[FailedDocument] =
            Some(
              FailedDocument(id, index, json, BulkError(message, "exception", status), false)
            )
          if (busy.isDefined) refused("rejected execution", busy.get)
          else if (deniedRows(index))
            refused("action [indices:data/write/bulk[s]] is unauthorized for user [u]", 403)
          else if (!fits(into.mapping, document)) refused("failed to parse field [v]", 400)
          else {
            through(
              document,
              pipelineOf(index, "default_pipeline"),
              pipelineOf(index, "final_pipeline")
            )
            into.docs(id) = document
            None
          }
        }
        BulkResult(
          successCount = all.size - failed.size,
          successIds = into.docs.keySet.toSet,
          failedCount = failed.size,
          failedDocuments = failed,
          indices = Set(index),
          metrics = BulkMetrics()
        )
      }
    }

    override private[client] def executeCreatePipeline(
      name: String,
      definition: String
    ): ElasticResult[Boolean] =
      pipelineRefusal match {
        case Some(error) => ElasticFailure(error)
        case None        => super.executeCreatePipeline(name, definition)
      }

    private def put(settings: ObjectNode, key: String, value: JsonNode): Unit = {
      val path = key.stripPrefix("index.").split('.')
      val parent = path.init.foldLeft(settings) { (node, name) =>
        node.get(name) match {
          case child: ObjectNode => child
          case _                 => node.putObject(name)
        }
      }
      parent.set[JsonNode](path.last, value)
      ()
    }

    override private[client] def executeCloneIndex(
      source: String,
      target: String,
      body: String
    ): ElasticResult[Boolean] =
      call("clone", roleOf(source), s"clone($source, $target, $body)", false) {
        def refused(message: String): ElasticResult[Boolean] =
          ElasticFailure(ElasticError(message, statusCode = Some(400)))
        (indices.get(source), indices.contains(target)) match {
          case (None, _) => notFound(source)
          case (_, true) => refused(s"index [$target] already exists")
          case (Some(from), _) if !from.settings.path("blocks").path("write").asBoolean(false) =>
            refused(s"index $source must be read-only to resize index")
          case (Some(from), _) =>
            val request = mapper.readTree(body)
            val copied = from.settings.deepCopy()
            (refusedKeys ++ Seq("number_of_replicas", "auto_expand_replicas"))
              .foreach(key => copied.remove(key))
            copied.put("number_of_replicas", "1")
            put(copied, "index.routing.allocation.initial_recovery._id", mapper.readTree("null"))
            request
              .path("settings")
              .properties()
              .asScala
              .foreach(e => put(copied, e.getKey, e.getValue))
            put(copied, "index.resize.source.name", mapper.readTree(s""""$source""""))
            put(copied, "index.resize.source.uuid", mapper.readTree(s""""${from.uuid}""""))
            stage(
              target,
              mapper.writeValueAsString(from.mapping),
              mapper.writeValueAsString(copied),
              request
                .path("aliases")
                .properties()
                .asScala
                .toList
                .map(e => e.getKey -> mapper.writeValueAsString(e.getValue)),
              from.docs.toList.map { case (id, doc) => id -> mapper.writeValueAsString(doc) }
            )
            ElasticResult.success(true)
        }
      }

    /** A pattern reads `src` alone, whatever it excludes; an alias, the index that holds it. */
    override private[client] def executeGetIndex(index: String): ElasticResult[Option[String]] =
      super.executeGetIndex(if (index.contains("*")) "src" else concrete(index))

    /** The index that holds the alias `name`, or `name`. */
    private def concrete(name: String): String =
      indices
        .collectFirst { case (index, held) if held.aliases.contains(name) => index }
        .getOrElse(name)

    override private[client] def executeFieldCaps(source: String): ElasticResult[Option[String]] =
      ElasticResult.success(
        Some(
          """{"indices":["src"],"fields":{""" +
          """"id":{"keyword":{"type":"keyword","metadata_field":false}},""" +
          """"v":{"integer":{"type":"integer","metadata_field":false}}}}"""
        )
      )

    /** The requests since the cluster was staged: each one's name and its first argument. */
    def requests: List[String] =
      calls.toList
        .filterNot(_ == "version")
        .map(call => call.takeWhile(c => c != ',' && c != ')') + ")")
  }

  /** `src`, whose table gives the new one its columns, its primary key and an alias; and `t`,
    * holding `old`, which every cell replaces.
    */
  private def cluster(
    version: String = "8.18.3",
    log: Logger = LoggerFactory.getLogger(classOf[CreateOrReplaceTableSpec])
  ): Cluster = {
    val c = new Cluster(version, log)
    c.stage(
      "src",
      mapper.writeValueAsString(source.indexMappings),
      settings,
      Seq("src_a" -> "{}"),
      Nil
    )
    c.stage(
      "t",
      """{"properties":{"id":{"type":"keyword"}}}""",
      settings.stripSuffix("}") + s""","default_pipeline":"$pipeline"}""",
      Seq("t_a" -> "{}"),
      oldDocs.toSeq
    )
    c
  }

  private val statement = "CREATE OR REPLACE TABLE t AS SELECT id, v FROM src"

  private def run(c: Cluster, sql: String = statement): ElasticResult[QueryResult] =
    Await.result(c.run(sql), 10.seconds)

  private def refusal(result: ElasticResult[_]): ElasticError = result match {
    case ElasticFailure(error) => error
    case other                 => fail(s"expected a failure, got $other")
  }

  private def docs(c: Cluster, index: String): Map[String, String] =
    c.indices(index).docs.toMap.map { case (id, doc) => id -> mapper.writeValueAsString(doc) }

  private def temporary(c: Cluster): Option[String] = c.indices.keys.find(_.contains("tmp~"))

  /** `t` as [[cluster]] staged it, its uuid included, and nothing of the statement left. */
  private def untouched(c: Cluster): Unit = {
    val control = cluster().indices("t")
    val t = c.indices("t")
    t.uuid shouldBe control.uuid
    docs(c, "t") shouldBe oldDocs
    t.mapping shouldBe control.mapping
    t.settings shouldBe control.settings
    t.aliases.keySet.toSet shouldBe Set("t_a")
    c.live(pipeline) shouldBe oldPipeline
    noTemporary(c)
  }

  private def noTemporary(c: Cluster): Unit = {
    temporary(c) shouldBe None
    c.live.keys.filter(_.contains("tmp_")) shouldBe empty
    ()
  }

  /** `t` holds the new rows under the new definition, writable, visible, its own pipeline attached.
    */
  private def replaced(c: Cluster): Unit = {
    docs(c, "t") shouldBe newDocs
    val t = c.indices("t")
    t.aliases.keySet.toSet shouldBe Set("src_a")
    t.settings.path("default_pipeline").asText() shouldBe pipeline
    t.settings.path("number_of_replicas").asText() shouldBe "0"
    t.settings.path("hidden").asBoolean(false) shouldBe false
    t.settings.path("blocks").path("write").asBoolean(false) shouldBe false
    c.live(pipeline) should include(""""_id"""")
    ()
  }

  private val inserted = ElasticSuccess(DmlResult(inserted = 2L))

  /** The warnings a mock logger received, temporary names normalised. */
  private def warnings(log: Logger): List[String] =
    Mockito
      .mockingDetails(log)
      .getInvocations
      .asScala
      .toList
      .filter(_.getMethod.getName == "warn")
      .flatMap(_.getArguments.headOption)
      .map(message => normalise(message.toString))

  private def check(cells: Seq[(String, () => Unit)]): Unit = {
    val failures = cells.flatMap { case (label, cell) =>
      Try(cell()).failed.toOption.map(t => s"$label: ${t.getMessage}")
    }
    withClue(failures.mkString("\n", "\n", "\n")) { failures shouldBe empty }
    ()
  }

  // ----------------------------------------------------------------------------------------------
  // a failure before the table is deleted
  // ----------------------------------------------------------------------------------------------

  private val denied = ElasticError(
    "action [indices:admin/delete] is unauthorized for user [u] on indices [t]",
    statusCode = Some(403)
  )

  "A CREATE OR REPLACE TABLE ... AS SELECT that fails before its table is replaced" should
  "leave the table as it was, and nothing else" in {
    val cells: Seq[(String, Cluster => Unit, String, Option[Int])] = Seq(
      (
        "the temporary index is refused",
        _.fault = { case ("create", "tmp", 1) => Refuse },
        "create refused on tmp. Index 't' is unchanged.",
        Some(503)
      ),
      (
        "the temporary index is created but not acknowledged",
        _.fault = { case ("create", "tmp", 1) => Unacknowledged },
        "Failed to create index t. Index 't' is unchanged.",
        Some(500)
      ),
      (
        "the creation throws",
        _.fault = { case ("create", "tmp", 1) => Throws },
        "Operation failed: create threw on tmp. Index 't' is unchanged.",
        None
      ),
      (
        "the pipeline is refused",
        _.pipelineRefusal = Some(ElasticError("compile error.", statusCode = Some(400))),
        "compile error. Index 't' is unchanged.",
        Some(400)
      ),
      (
        "the pipeline is refused, the name of the temporary index is not the user's",
        c => {
          c.pipelineRefusal = Some(ElasticError("compile error.", statusCode = Some(400)))
          c.fault = { case ("exists", "tmp", _) => Fails(denied) }
        },
        "compile error. Index 't' is unchanged.",
        Some(400)
      ),
      (
        "the query fails",
        _.rows = Source.failed[ListMap[String, Any]](
          ElasticError("search failed: 1 of 6 shards failed", statusCode = Some(400))
        ),
        "search failed: 1 of 6 shards failed. Index 't' is unchanged.",
        Some(400)
      ),
      (
        "the query fails after a first row",
        _.rows = Source(answered.take(1).toList).concat(
          Source.failed[ListMap[String, Any]](
            ElasticError("the connection was lost", statusCode = Some(500))
          )
        ),
        "the connection was lost. Index 't' is unchanged.",
        Some(500)
      ),
      (
        "a row is refused",
        _.rows = Source(List(row("a", 1), row("b", "abc"))),
        "CREATE OR REPLACE TABLE t AS SELECT: Elasticsearch refused 1 of 2 rows " +
        "(first: failed to parse field [v]). Index 't' is unchanged.",
        Some(400)
      ),
      (
        "it cannot be hidden",
        _.fault = { case ("updateSettings", "tmp", 1) => Refuse },
        "updateSettings refused on tmp. Index 't' is unchanged.",
        Some(503)
      ),
      (
        "its aliases cannot be removed",
        _.fault = { case ("removeAlias", "tmp", 1) => Refuse },
        "removeAlias refused on tmp. Index 't' is unchanged.",
        Some(503)
      ),
      (
        "the write block is refused",
        _.fault = { case ("updateSettings", "tmp", 2) => Refuse },
        "updateSettings refused on tmp. Index 't' is unchanged.",
        Some(503)
      ),
      (
        "the write block is not acknowledged",
        _.fault = { case ("updateSettings", "tmp", 2) => Unacknowledged },
        "the write block of index 't~tmp~X' was not acknowledged. Index 't' is unchanged.",
        None
      ),
      (
        "the deletion is denied",
        _.fault = { case ("delete", "t", 1) => Fails(denied) },
        s"${denied.message}. Index 't' is unchanged.",
        Some(403)
      )
    )
    check(cells.map { case (label, prepare, message, status) =>
      label -> { () =>
        val c = cluster()
        prepare(c)
        val error = refusal(run(c))
        normalise(error.message) shouldBe message
        error.statusCode shouldBe status
        error.operation shouldBe Some("schema")
        error.index shouldBe Some("t")
        untouched(c)
        c.unplanned shouldBe empty
        ()
      }
    })
  }

  it should "keep the new rows, and name them, when the deletion may still take effect" in {
    val c = cluster()
    c.fault = { case ("delete", "t", 1) => Late }
    val error = refusal(run(c))
    normalise(error.message) shouldBe
    "delete of t timed out. Index 't' is unchanged; the temporary index 't~tmp~X' was kept: the " +
    "deletion of index 't' failed and may still take effect. The temporary pipelines " +
    "'t_tmp_X_ddl_default_pipeline' are kept with the temporary index 't~tmp~X'."
    error.statusCode shouldBe Some(504)
    c.landAll()
    c.indices.contains("t") shouldBe false
    docs(c, temporary(c).get) shouldBe newDocs
  }

  it should "delete nothing more when nobody can say whether the table was deleted" in {
    val c = cluster()
    // the statement's own existence check is the first
    c.fault = {
      case ("delete", "t", 1) => Refuse
      case ("exists", "t", 2) => Refuse
    }
    val error = refusal(run(c))
    normalise(error.message) should startWith(
      "delete refused on t. Whether index 't' was deleted is unknown: exists refused on t; its new " +
      "rows are kept in index 't~tmp~X'."
    )
    error.statusCode shouldBe Some(500)
    docs(c, "t") shouldBe oldDocs
    docs(c, temporary(c).get) shouldBe newDocs
  }

  // ----------------------------------------------------------------------------------------------
  // no index beside the table
  // ----------------------------------------------------------------------------------------------

  /** Elasticsearch refuses the temporary index itself: no right on its name, no room for it. */
  private val refusedBeside: Seq[ElasticError] = Seq(
    ElasticError(
      "action [indices:admin/create] is unauthorized for user [u]",
      statusCode = Some(403)
    ),
    ElasticError(
      "this action would add [1] total shards, but this cluster currently has [1000]/[1000] " +
      "maximum shards open;",
      statusCode = Some(400)
    ),
    ElasticError(
      "this action would add [1] shards, but this cluster currently has [1000]/[1000] maximum " +
      "normal shards open;",
      statusCode = Some(400)
    )
  )

  "A cluster that takes no index beside the table" should "replace the table as before" in {
    check(refusedBeside.map { cause =>
      cause.message -> { () =>
        val log = Mockito.mock(classOf[Logger])
        val c = cluster(log = log)
        c.refusedName = index => if (index.contains("tmp~")) Some(cause) else None
        run(c) shouldBe inserted
        docs(c, "t") shouldBe newDocs
        c.indices("t").settings.path("default_pipeline").asText() shouldBe pipeline
        noTemporary(c)
        c.unplanned shouldBe empty
        withClue("it is said, once: ") {
          warnings(log).filter(_.contains("deletes 't'")) shouldBe List(
            "⚠️ CREATE OR REPLACE TABLE deletes 't' before it writes the new rows: " + cause.message
          )
        }

        withClue("by a definition: ") {
          val c = cluster()
          c.refusedName = index => if (index.contains("tmp~")) Some(cause) else None
          run(c, "CREATE OR REPLACE TABLE t (id KEYWORD)") shouldBe ElasticSuccess(DdlResult(true))
          docs(c, "t") shouldBe empty
          noTemporary(c)
        }
      }
    })
  }

  it should "not delete a table its statement reads" in {
    check(refusedBeside.map { cause =>
      cause.message -> { () =>
        val c = cluster()
        c.refusedName = index => if (index.contains("tmp~")) Some(cause) else None
        refusal(run(c, "CREATE OR REPLACE TABLE t AS SELECT id FROM t")).message shouldBe
        s"CREATE TABLE t cannot select from itself: ${cause.message}."
        untouched(c)
      }
    })
  }

  "A user who may create the temporary index, not write into it" should
  "replace the table as before" in {
    val c = cluster()
    c.deniedRows = _.contains("tmp~")
    run(c) shouldBe inserted
    docs(c, "t") shouldBe newDocs
    noTemporary(c)

    withClue("nor into the table: ") {
      val c = cluster()
      c.deniedRows = _ => true
      val error = refusal(run(c))
      error.message shouldBe
      "action [indices:data/write/update] is unauthorized for user [u]. Index 't' is unchanged."
      error.statusCode shouldBe Some(403)
      untouched(c)
    }
  }

  "A table that could not be created again" should "not be deleted" in {
    val sharded = "CREATE OR REPLACE TABLE t (id KEYWORD) OPTIONS (number_of_shards = 3)"
    // (what Elasticsearch refuses, of which names, the statement)
    val cells: Seq[(ElasticError, String => Boolean, String)] = Seq(
      (refusedBeside.head, _ => true, statement),
      (refusedBeside.head, _ => true, "CREATE OR REPLACE TABLE t (id KEYWORD)"),
      (
        ElasticError(
          "this action would add [3] shards, but this cluster currently has [1000]/[1000] " +
          "maximum normal shards open;",
          statusCode = Some(400)
        ),
        _.contains("tmp~"),
        sharded
      )
    )
    check(cells.map { case (cause, names, sql) =>
      s"$sql, ${cause.message}" -> { () =>
        val c = cluster()
        c.refusedName = index => if (names(index)) Some(cause) else None
        val error = refusal(run(c, sql))
        normalise(error.message) shouldBe s"${cause.message}. Index 't' is unchanged."
        error.statusCode shouldBe cause.statusCode
        untouched(c)
      }
    })
  }

  it should "not be deleted for a cluster that takes no index" in {
    val narrow = refusedBeside.head
    def blocked(by: String): ElasticError =
      ElasticError(s"index [t] blocked by: [FORBIDDEN/$by];", statusCode = Some(403))
    def cell(probe: ElasticError): (Cluster, ElasticResult[QueryResult]) = {
      val c = cluster()
      // `t` can be created again once it is deleted, its own block with it
      c.refusedName = index =>
        if (index.contains("tmp~")) Some(narrow)
        else if (c.indices.contains(index)) Some(probe)
        else None
      c -> run(c)
    }
    check(
      Seq(
        blocked("10/cluster create-index blocked (api)"),
        blocked("13/cluster read-only / allow delete (api)"),
        ElasticError("the master is not there", statusCode = Some(503)),
        ElasticError("the connection was lost")
      ).map(probe =>
        probe.message -> { () =>
          val (c, result) = cell(probe)
          refusal(result).message shouldBe s"${narrow.message}. Index 't' is unchanged."
          untouched(c)
        }
      ) :+ ("a block of the table itself goes with it" -> { () =>
        val (c, result) = cell(blocked("12/index read-only / allow delete (api)"))
        result shouldBe inserted
        docs(c, "t") shouldBe newDocs
        ()
      })
    )
  }

  "A table read through one of its aliases" should "not be deleted" in {
    val c = cluster()
    c.refusedName = index => if (index.contains("tmp~")) Some(refusedBeside.head) else None
    refusal(run(c, "CREATE OR REPLACE TABLE t AS SELECT id FROM t_a")).message shouldBe
    s"CREATE TABLE t cannot select from itself: ${refusedBeside.head.message}."
    untouched(c)

    withClue("nor where its rows go to partitions: ") {
      val c = cluster()
      c.stage(
        "p",
        mapper.writeValueAsString(partitioned.indexMappings),
        settings,
        Seq("p_a" -> "{}"),
        Seq("old" -> """{"id":"old","d":"2026-01-01"}""")
      )
      refusal(run(c, "CREATE OR REPLACE TABLE p AS SELECT id, d FROM p_a")).message shouldBe
      "CREATE TABLE p cannot select from itself."
      docs(c, "p").keySet shouldBe Set("old")
    }
  }

  "A table whose statement cannot be read" should "not be deleted" in {
    val c = cluster()
    c.refusedName = index => if (index.contains("tmp~")) Some(refusedBeside.head) else None
    val error = refusal(
      run(
        c,
        "CREATE OR REPLACE TABLE t AS SELECT id, v FROM src WHERE id IN (SELECT id FROM missing)"
      )
    )
    error.message shouldBe "no such index [missing]. Index 't' is unchanged."
    error.statusCode shouldBe Some(404)
    untouched(c)
  }

  "A user who may index documents, not copy them" should "replace the table as before" in {
    val c = cluster()
    c.unprivileged = true
    c.deniedCopy = true
    run(c) shouldBe inserted
    docs(c, "t") shouldBe newDocs
    c.count("copy", "tmp>t") shouldBe 0
    noTemporary(c)
  }

  "A table with more shards than the one it replaces" should
  "be put in place only where the cluster has room for them" in {
    def replacing(full: Boolean): Cluster = {
      val c = cluster()
      c.stage(
        "src",
        mapper.writeValueAsString(source.indexMappings),
        """{"number_of_shards":"3","number_of_replicas":"0"}""",
        Nil,
        Nil
      )
      // the temporary index is there: the shards of another one are too many
      c.refusedName = index =>
        if (full && index.contains("tmp~") && temporary(c).isDefined) Some(refusedBeside.last)
        else None
      run(c) shouldBe inserted
      docs(c, "t") shouldBe newDocs
      c.indices("t").settings.path("number_of_shards").asText() shouldBe "3"
      noTemporary(c)
      c
    }
    replacing(full = false).calls.exists(_.startsWith("clone(")) shouldBe true
    replacing(full = true).calls.exists(_.startsWith("clone(")) shouldBe false
  }

  // ----------------------------------------------------------------------------------------------
  // a failure once the table is deleted
  // ----------------------------------------------------------------------------------------------

  "A CREATE OR REPLACE TABLE ... AS SELECT whose table is deleted" should
  "be put in place whatever way is left" in {
    val faults: Seq[(String, Rule)] = Seq(
      ("nothing fails", PartialFunction.empty),
      (
        "the deletion answers an error but took effect",
        { case ("delete", "t", 1) => ErrorAfterEffect }
      ),
      (
        "the deletion is not acknowledged but took effect",
        { case ("delete", "t", 1) => Unacknowledged }
      ),
      ("the clone is refused", { case ("clone", "tmp", 1) => Refuse }),
      ("the clone is not active in time", { case ("clone", "tmp", 1) => Unacknowledged }),
      ("the answer of the clone is lost", { case ("clone", "tmp", 1) => AnswerLost }),
      ("the clone throws", { case ("clone", "tmp", 1) => Throws })
    )
    check(faults.map { case (label, fault) =>
      label -> { () =>
        val c = cluster()
        c.fault = fault
        run(c) shouldBe inserted
        replaced(c)
        noTemporary(c)
      }
    })
  }

  it should "replace an index a writer created meanwhile under the table's name" in {
    val c = cluster()
    c.hook = { case ("clone", "tmp", 1) =>
      c.stage("t", """{"properties":{}}""", settings, Nil, Seq("w" -> """{"id":"w"}"""))
      ()
    }
    run(c) shouldBe inserted
    replaced(c)
    noTemporary(c)
  }

  it should "keep every new row in the index its error names when no way is left" in {
    val lost = "Index 't' was deleted and its new rows could not be put in its place"
    val cells: Seq[(String, Cluster => Unit, String)] = Seq(
      (
        "the clone, then the creation",
        _.fault = {
          case ("clone", "tmp", 1) => Refuse
          case ("create", "t", 1)  => Refuse
        },
        s"clone refused on tmp. $lost: create refused on t; they are kept in index 't~tmp~X'."
      ),
      (
        "the clone, then the copy",
        { c =>
          c.fault = { case ("clone", "tmp", 1) => Refuse }
          c.partialCopies += (("tmp>t", 1))
        },
        s"clone refused on tmp. $lost: Reindex failed for index 't'; they are kept in index 't~tmp~X'."
      ),
      (
        "the clone, then the refresh of the rows to copy",
        _.fault = {
          case ("clone", "tmp", 1)   => Refuse
          case ("refresh", "tmp", 1) => Refuse
        },
        s"clone refused on tmp. $lost: refresh refused on t~tmp~X; they are kept in index 't~tmp~X'."
      )
    )
    check(cells.map { case (label, prepare, message) =>
      label -> { () =>
        val c = cluster()
        prepare(c)
        val error = refusal(run(c))
        normalise(error.message) shouldBe
        s"$message The temporary pipelines 't_tmp_X_ddl_default_pipeline' are kept with the " +
        "temporary index 't~tmp~X'."
        error.statusCode shouldBe Some(500)
        docs(c, temporary(c).get) shouldBe newDocs
        ()
      }
    })
  }

  it should "answer its rows when only the temporary index could not be deleted" in {
    val c = cluster()
    c.fault = { case ("delete", "tmp", 1) => Refuse }
    run(c) shouldBe inserted
    replaced(c)
    docs(c, temporary(c).get) shouldBe newDocs
    withClue("its pipeline is kept with it: ") {
      c.live.keys.map(normalise).toSet should contain("t_tmp_X_ddl_default_pipeline")
    }
  }

  it should "forget what it knew of the table, however it was deleted" in {
    val cells: Seq[(String, Rule)] = Seq(
      ("deleted", PartialFunction.empty),
      (
        "already gone",
        { case ("delete", "t", 1) => Fails(ElasticError("gone", statusCode = Some(404))) }
      ),
      ("its answer lost", { case ("delete", "t", 1) => ErrorAfterEffect })
    )
    check(cells.map { case (label, fault) =>
      label -> { () =>
        val c = cluster()
        c.loadSchema("t").get.columns.map(_.name) shouldBe List("id")
        c.fault = fault
        if (label == "already gone") c.hook = { case ("delete", "t", 1) =>
          c.indices.remove("t")
          ()
        }
        run(c) shouldBe inserted
        c.loadSchema("t").get.columns.map(_.name) shouldBe List("id", "v")
        ()
      }
    })
  }

  it should "warn, naming the new rows' index, before the table is deleted" in {
    val log = Mockito.mock(classOf[Logger])
    val c = cluster(log = log)
    var warnedBefore = false
    c.hook = { case ("delete", "t", 1) =>
      warnedBefore = warnings(log).exists(_.contains("they are in 't~tmp~X'"))
    }
    run(c) shouldBe inserted
    warnedBefore shouldBe true
  }

  /** A copy goes through `_source`: where the clone fails, the values a table leaves out of its own
    * would be lost without a word.
    */
  it should "not copy rows whose _source is filtered" in {
    val filtered = mapper.readTree(mapper.writeValueAsString(source.indexMappings))
    filtered
      .asInstanceOf[ObjectNode]
      .set[JsonNode]("_source", mapper.readTree("""{"excludes":["v"]}"""))
    def filteredCluster(version: String): Cluster = {
      val c = cluster(version)
      c.stage("src", mapper.writeValueAsString(filtered), settings, Seq("src_a" -> "{}"), Nil)
      c
    }
    val c = filteredCluster("8.18.3")
    c.fault = { case ("clone", "tmp", 1) => Refuse }
    val error = refusal(run(c))
    error.message should include("its own _source is filtered")
    error.statusCode shouldBe Some(500)
    docs(c, temporary(c).get) shouldBe newDocs

    // where an index cannot be cloned, the temporary index keeps the whole _source; the table's is
    // judged first
    val old = filteredCluster("7.3.2")
    run(old) shouldBe inserted
    val creates = old.calls.filter(_.startsWith("create("))
    creates.map(_.contains("_source")).toList shouldBe List(true, false, true)
    creates.head should startWith("create(t~tmp~X, ")
  }

  // ----------------------------------------------------------------------------------------------
  // the requests
  // ----------------------------------------------------------------------------------------------

  "The requests of a CREATE OR REPLACE TABLE ... AS SELECT" should
  "be four more than a plain one's, one for aliases, and three by pipeline" in {
    val c = cluster()
    run(c) shouldBe inserted
    c.requests shouldBe List(
      "exists(t)",
      "getIndex(src)",
      "createPipeline(t_tmp_X_ddl_default_pipeline)",
      "create(t~tmp~X)",
      "updateSettings(t~tmp~X)",
      "getIndex(t~tmp~X)",
      "removeAlias(t~tmp~X)",
      "bulk(t~tmp~X)",
      "updateSettings(t~tmp~X)",
      "delete(t)",
      "createPipeline(t_ddl_default_pipeline)",
      "clone(t~tmp~X)",
      "delete(t~tmp~X)",
      "getPipeline(t_tmp_X_ddl_default_pipeline)",
      "deletePipeline(t_tmp_X_ddl_default_pipeline)"
    )
    val without = cluster()
    without.indices("src").aliases.clear()
    run(without) shouldBe inserted
    without.requests shouldBe c.requests.filterNot(_.startsWith("removeAlias("))
  }

  "The requests of a CREATE OR REPLACE TABLE without rows" should
  "judge its definition before the table is deleted" in {
    val c = cluster()
    run(c, "CREATE OR REPLACE TABLE t (id KEYWORD, v INT, PRIMARY KEY (id))") shouldBe
    ElasticSuccess(DdlResult(true))
    c.requests shouldBe List(
      "exists(t)",
      "createPipeline(t_tmp_X_ddl_default_pipeline)",
      "create(t~tmp~X)",
      "delete(t~tmp~X)",
      "getPipeline(t_tmp_X_ddl_default_pipeline)",
      "deletePipeline(t_tmp_X_ddl_default_pipeline)",
      "delete(t)",
      "createPipeline(t_ddl_default_pipeline)",
      "create(t)"
    )
  }

  it should "leave the table as it was when Elasticsearch refuses the definition" in {
    val analyzer = ElasticError("analyzer [nope] has not been configured", statusCode = Some(400))
    check(
      Seq[(String, Cluster => Unit)](
        ("the index", _.fault = { case ("create", "tmp", 1) => Fails(analyzer) }),
        ("the pipeline", _.pipelineRefusal = Some(analyzer))
      ).map { case (label, prepare) =>
        label -> { () =>
          val c = cluster()
          prepare(c)
          val error =
            refusal(run(c, "CREATE OR REPLACE TABLE t (id KEYWORD, v INT, PRIMARY KEY (id))"))
          error.message shouldBe s"${analyzer.message}. Index 't' is unchanged."
          error.statusCode shouldBe Some(400)
          untouched(c)
        }
      }
    )
  }

  /** The temporary index is refreshed by itself, whatever the table declares: a copy reads what a
    * search sees. An interval that may be refused is judged by it.
    */
  "The refresh interval of a table" should "be its own, once in place" in {
    check(Seq("30s", "-1").flatMap { interval =>
      Seq("8.18.3", "7.3.2").map { version =>
        s"$interval, $version" -> { () =>
          val c = cluster(version)
          c.indices("src").settings.put("refresh_interval", interval)
          run(c) shouldBe inserted
          c.calls.find(_.startsWith("create(t~tmp~X,")).get should not include "refresh_interval"
          c.indices("t").settings.path("refresh_interval").asText() shouldBe interval
          ()
        }
      }
    })
    val c = cluster()
    val refused =
      ElasticError("failed to parse setting [index.refresh_interval]", statusCode = Some(400))
    c.fault = { case ("create", "tmp", 1) => Fails(refused) }
    refusal(
      run(
        c,
        "CREATE OR REPLACE TABLE t (id KEYWORD) OPTIONS (settings = (refresh_interval = 'often'))"
      )
    ).message shouldBe s"${refused.message}. Index 't' is unchanged."
    c.calls.find(_.startsWith("create(t~tmp~X,")).get should include(
      """"refresh_interval":"often""""
    )
    untouched(c)
  }

  "The requests of any other CREATE TABLE" should "be what they were" in {
    val c = cluster()
    run(c, "CREATE TABLE fresh AS SELECT id, v FROM src") shouldBe inserted
    c.requests shouldBe List(
      "exists(fresh)",
      "getIndex(src)",
      "createPipeline(fresh_ddl_default_pipeline)",
      "create(fresh)",
      "getIndex(fresh)",
      "bulk(fresh)"
    )
    val absent = cluster()
    absent.indices.remove("t")
    run(absent, statement) shouldBe inserted
    absent.requests shouldBe List(
      "exists(t)",
      "getIndex(src)",
      "createPipeline(t_ddl_default_pipeline)",
      "create(t)",
      "getIndex(t)",
      "bulk(t)"
    )
  }

  // ----------------------------------------------------------------------------------------------
  // the versions
  // ----------------------------------------------------------------------------------------------

  "The new table" should "be put in place as its version of Elasticsearch can" in {
    // (version, the temporary index is hidden, it is cloned)
    val versions = Seq(
      ("6.8.23", false, false),
      ("7.3.2", false, false),
      ("7.4.0", false, true),
      ("7.7.0", true, true),
      ("9.0.3", true, true)
    )
    check(versions.map { case (version, hidden, cloned) =>
      version -> { () =>
        val c = cluster(version)
        run(c) shouldBe inserted
        replaced(c)
        noTemporary(c)
        val create = c.calls.find(_.startsWith("create(t~tmp~X, ")).get
        withClue("created visible, so that every template applies: ") {
          create should not include "hidden"
        }
        c.calls.contains(s"updateSettings(t~tmp~X, ${IndexMigration.Hidden})") shouldBe hidden
        c.calls.exists(_.startsWith("updateSettings(t,")) shouldBe false
        c.calls.find(_.startsWith("clone(")) shouldBe (
          if (cloned)
            Some(
              "clone(t~tmp~X, t, {\"settings\":{\"index.blocks.write\":null," +
              (if (hidden) "\"index.hidden\":null," else "") +
              "\"index.number_of_replicas\":\"0\"," +
              s""""index.default_pipeline":"$pipeline"},"aliases":{"src_a":{}}})"""
            )
          else None
        )
        c.calls.filter(_.startsWith("copy(")) shouldBe (
          if (cloned) Nil else Seq("copy(t~tmp~X, t, false, Some(_none))")
        )
        ()
      }
    })
  }

  it should "carry no trace of the clone where its settings are read" in {
    val c = cluster("7.17.29")
    run(c) shouldBe inserted
    withClue("the control, what Elasticsearch holds: ") {
      c.indices("t").settings.has("resize") shouldBe true
      c.indices("t").settings.has("hidden") shouldBe true
    }
    val traces = Seq("resize", "hidden", "blocks", "routing")
    val loaded = c.loadSchema("t").get
    traces.filter(loaded.settings.contains) shouldBe empty
    val raw = mapper.readTree(c.loadSettings("t").get)
    traces.filter(raw.has(_)) shouldBe empty
    raw.path("default_pipeline").asText() shouldBe pipeline
    // a create refuses `index.resize.source.*`
    run(c, "CREATE TABLE fresh AS SELECT id, v FROM t") shouldBe inserted
  }

  // ----------------------------------------------------------------------------------------------
  // the rows
  // ----------------------------------------------------------------------------------------------

  "The rows of a CREATE TABLE AS SELECT" should "be sent as a plain INSERT sends them" in {
    // whatever clause the SELECT carries: of two rows of one key, the last is kept
    Seq("", " ON CONFLICT DO NOTHING", " ON CONFLICT DO UPDATE").foreach { clause =>
      Seq("CREATE OR REPLACE TABLE t", "CREATE TABLE fresh").foreach { create =>
        withClue(s"[$create$clause] ") {
          val c = cluster()
          run(c, s"$create AS SELECT id, v FROM src$clause") shouldBe inserted
          c.bulkActions shouldBe Vector(BulkAction.INDEX)
        }
      }
    }
  }

  it should "be refused when Elasticsearch refuses one" in {
    val c = cluster()
    c.rows = Source(List(row("a", 1), row("b", "abc")))
    refusal(run(c)).message shouldBe
    "CREATE OR REPLACE TABLE t AS SELECT: Elasticsearch refused 1 of 2 rows " +
    "(first: failed to parse field [v]). Index 't' is unchanged."
    untouched(c)
  }

  it should "keep the status of a cluster that is busy" in {
    val c = cluster()
    c.busy = Some(429)
    val error = refusal(run(c))
    error.statusCode shouldBe Some(429)
    error.message should startWith(
      "CREATE OR REPLACE TABLE t AS SELECT: Elasticsearch refused 2 of 2 rows (first: "
    )
    untouched(c)
  }

  "A CREATE OR REPLACE TABLE that selects from the table it replaces" should
  "read it before it is deleted" in {
    val c = cluster()
    run(c, "CREATE OR REPLACE TABLE t AS SELECT id FROM t") shouldBe inserted
    c.requests.indexOf("bulk(t~tmp~X)") should (be >= 0 and be < c.requests.indexOf("delete(t)"))
  }

  it should "be refused when its rows go to partitions" in {
    val c = cluster()
    c.stage(
      "p",
      mapper.writeValueAsString(partitioned.indexMappings),
      settings,
      Nil,
      Seq("old" -> """{"id":"old","d":"2026-01-01"}""")
    )
    val error = refusal(run(c, "CREATE OR REPLACE TABLE p AS SELECT id, d FROM p"))
    error.message shouldBe "CREATE TABLE p cannot select from itself."
    docs(c, "p").keySet shouldBe Set("old")
    noTemporary(c)
  }

  /** The rows of a partitioned table never go to the index replaced: its definition is judged, then
    * the table is replaced as before.
    */
  "A CREATE OR REPLACE TABLE whose rows go to partitions" should "be judged by its definition" in {
    val c = cluster()
    c.stage("p", mapper.writeValueAsString(partitioned.indexMappings), settings, Nil, Nil)
    c.rows = Source(List(ListMap[String, Any]("id" -> "a", "d" -> "2026-01-01")))
    run(c, "CREATE OR REPLACE TABLE t AS SELECT id, d FROM p") shouldBe
    ElasticSuccess(DmlResult(inserted = 1L))
    c.requests.filter(r => r.startsWith("create(") || r.startsWith("delete(")) shouldBe List(
      "create(t~tmp~X)",
      "delete(t~tmp~X)",
      "delete(t)",
      "create(t)"
    )
  }

  // ----------------------------------------------------------------------------------------------
  // the name of the temporary index
  // ----------------------------------------------------------------------------------------------

  "The temporary index" should "have a name the statement does not read" in {
    val beside = "~tmp~[0-9a-f]{8}"
    val alone = "tmp~[0-9a-f]{8}"
    // (index, what the statement reads, hidden, the name)
    val cells: Seq[(String, Seq[String], Boolean, Option[String])] = Seq(
      ("sales", Seq("src"), false, Some(s"sales$beside")),
      ("sales", Seq("sales_*", "sales-*", "sales.*"), false, Some(s"sales$beside")),
      ("sales", Seq("sales*"), true, Some(s"sales$beside")),
      ("sales", Seq("sales*"), false, Some(alone)),
      ("logs_1", Seq("src", "logs_*,-logs_1"), false, Some(alone)),
      ("logs_1", Seq("logs_*,-logs_1*"), false, Some(s"logs_1$beside")),
      ("logs_1", Seq("other,logs_0"), false, Some(s"logs_1$beside")),
      ("sales", Seq("*"), true, Some(s"sales$beside")),
      ("sales", Seq("*"), false, None),
      ("sales", Seq("s*,-sales,t*"), false, None),
      // a pattern that starts with a dot reads the hidden indices that do
      (".sales", Seq(".sal*"), true, Some(alone)),
      ("a" * 250, Nil, true, Some(alone))
    )
    check(cells.map { case (index, readBy, hidden, expected) =>
      s"${index.take(10)} from ${readBy.mkString(" ")} hidden=$hidden" -> { () =>
        val name = IndexMigration.temporaryName(index, readBy, hidden)
        expected match {
          case Some(pattern) => name.get should fullyMatch regex pattern
          case None          => name shouldBe None
        }
        ()
      }
    })
  }

  "A CREATE OR REPLACE TABLE every pattern of which reads the temporary index" should
  "run when it leaves its table out, below 7.7" in {
    val c = cluster("7.6.2")
    run(c, "CREATE OR REPLACE TABLE t AS SELECT id, v FROM s*,t*,-t") shouldBe inserted
    docs(c, "t") shouldBe newDocs
    noTemporary(c)
    withClue("its definition judged first: ") {
      c.requests.filter(r => r.startsWith("create(") || r.startsWith("delete(")) shouldBe List(
        "create(t~tmp~X)",
        "delete(t~tmp~X)",
        "delete(t)",
        "create(t)"
      )
    }

    val reads = cluster("7.6.2")
    refusal(run(reads, "CREATE OR REPLACE TABLE t AS SELECT id, v FROM s*,t*")).message shouldBe
    "CREATE TABLE t cannot select from itself: its FROM reads every name a temporary index beside " +
    "it could have."
    untouched(reads)
  }

  private val notAuthorized = ElasticError(
    "action [indices:admin/create] is unauthorized for user [u]",
    statusCode = Some(403)
  )

  /** A role on `logs*` gives no right on `tmp~X`, the name a pattern of its own leaves. */
  "A user limited to the names that begin with the table's" should "replace it as before" in {
    val c = cluster("7.0.1")
    c.stage("logs_total", """{"properties":{"id":{"type":"keyword"}}}""", settings, Nil, Nil)
    c.refusedName = index => if (index.startsWith("logs")) None else Some(notAuthorized)
    run(c, "CREATE OR REPLACE TABLE logs_total AS SELECT id, v FROM logs*,-logs_total") shouldBe
    inserted
    docs(c, "logs_total") shouldBe newDocs
    noTemporary(c)
    withClue("its definition judged first: ") {
      c.requests.filter(r => r.startsWith("create(") || r.startsWith("delete(")) shouldBe List(
        "create(tmp~X)",
        "create(logs_total~tmp~X)",
        "delete(logs_total~tmp~X)",
        "delete(logs_total)",
        "create(logs_total)"
      )
    }
  }

  it should "replace one whose name leaves no room for more" in {
    val long = "a" * 250
    def replacing(refusal: ElasticError): (Cluster, ElasticResult[QueryResult]) = {
      val c = cluster()
      c.stage(long, """{"properties":{}}""", settings, Nil, oldDocs.toSeq)
      c.refusedName = index => if (index.startsWith("aaa")) None else Some(refusal)
      c -> run(c, s"CREATE OR REPLACE TABLE $long (id KEYWORD)")
    }
    val (c, result) = replacing(notAuthorized)
    result shouldBe ElasticSuccess(DdlResult(true))
    docs(c, long) shouldBe empty

    withClue("not on a cluster that takes no index at all: ") {
      val blocked = "index [x] blocked by: [FORBIDDEN/10/cluster create-index blocked (api)];"
      val (full, result) = replacing(ElasticError(blocked, statusCode = Some(403)))
      refusal(result).message should startWith(blocked)
      docs(full, long) shouldBe oldDocs
    }
  }

  // ----------------------------------------------------------------------------------------------
  // the aliases
  // ----------------------------------------------------------------------------------------------

  "An alias of the table's own name" should "be given to its partitions" in {
    val c = cluster()
    run(
      c,
      "CREATE OR REPLACE TABLE t (id INT, d DATE) PARTITION BY d (DAY), OPTIONS (aliases = (t = ()))"
    ) shouldBe ElasticSuccess(DdlResult(true))
    c.indices.contains("t") shouldBe false
    c.calls.find(_.startsWith("createTemplate(t, ")).get should include(""""aliases":{"t":{}}""")
    noTemporary(c)

    withClue("an index takes none: ") {
      val index = cluster()
      refusal(
        run(index, "CREATE OR REPLACE TABLE t (id INT, d DATE) OPTIONS (aliases = (t = ()))")
      ).message should endWith("Index 't' is unchanged.")
      untouched(index)
    }
  }

  "An alias" should "change its is_hidden with its table" in {
    val hidden = """{"is_hidden":true}"""
    // (what t holds, what the new table declares)
    check(Seq("{}" -> "(is_hidden = true)", hidden -> "(routing = 'r')").flatMap {
      case (held, declared) =>
        val sql = s"CREATE OR REPLACE TABLE t (id KEYWORD) OPTIONS (aliases = (a = $declared))"
        def holding(): Cluster = {
          val c = cluster()
          c.indices("t").aliases("a") = mapper.readTree(held).asInstanceOf[ObjectNode]
          c
        }
        Seq(false, true).map { unprivileged =>
          s"$held then $declared, unprivileged=$unprivileged" -> { () =>
            val c = holding()
            c.unprivileged = unprivileged
            run(c, sql) shouldBe ElasticSuccess(DdlResult(true))
            c.indices("t").aliases("a").path("is_hidden").asBoolean(false) shouldBe (held == "{}")
            noTemporary(c)
          }
        } :+ (s"$held then $declared, held by another index" -> { () =>
          val c = holding()
          c.stage("other", """{"properties":{}}""", settings, Seq("a" -> held), Nil)
          refusal(run(c, sql)).message should endWith("on all indices. Index 't' is unchanged.")
          c.indices("t").aliases.remove("a")
          untouched(c)
        })
    })
  }

  // ----------------------------------------------------------------------------------------------
  // the pipelines of an index template
  // ----------------------------------------------------------------------------------------------

  /** `src` with no primary key: the new table declares no pipeline. */
  private def withoutPipeline(version: String): Cluster = {
    val c = cluster(version)
    c.stage(
      "src",
      """{"properties":{"id":{"type":"keyword"},"v":{"type":"integer"}}}""",
      settings,
      Nil,
      Nil
    )
    c.counting = Set("p", "f")
    c
  }

  "A pipeline an index template gives" should "run once on each row" in {
    val byDefault = Map("default_pipeline" -> "p")
    val last = Map("final_pipeline" -> "f")
    val cloneRefused: Rule = { case ("clone", "tmp", 1) => Refuse }
    val copied = Seq("Some(_none)")
    // (version, may the user manage the index, the fault, the template, the pipeline of the copy)
    val cells: Seq[(String, Boolean, Rule, (String, Map[String, String]), Seq[String])] = Seq(
      ("6.8.23", true, PartialFunction.empty, "t*" -> byDefault, copied),
      ("7.3.2", true, PartialFunction.empty, "t*"  -> byDefault, copied),
      // on the name of the table alone: it did not run on the rows of the temporary index
      ("7.3.2", true, PartialFunction.empty, "t"    -> byDefault, Seq("None")),
      ("8.18.3", false, PartialFunction.empty, "t*" -> byDefault, copied),
      ("8.18.3", true, cloneRefused, "t*"           -> byDefault, copied),
      // detached during the copy
      ("8.18.3", true, cloneRefused, "t*"          -> last, Seq("None")),
      ("8.18.3", true, cloneRefused, "t*"          -> (byDefault ++ last), Seq("None")),
      ("8.18.3", true, PartialFunction.empty, "t*" -> (byDefault ++ last), Nil)
    )
    check(cells.map { case (version, manages, fault, template, copies) =>
      s"$version, manage=$manages, $template, copy $copies" -> { () =>
        val c = withoutPipeline(version)
        c.unprivileged = !manages
        c.fault = fault
        c.templates = Seq(template)
        run(c) shouldBe inserted
        docs(c, "t") shouldBe newDocs.map { case (id, doc) =>
          id -> (doc.stripSuffix("}") + s""","ran":${template._2.size}}""")
        }
        template._2.foreach { case (key, name) =>
          c.indices("t").settings.path(key).asText() shouldBe name
        }
        c.calls.filter(_.startsWith("copy(")).map(_.split(", ").last.dropRight(1)) shouldBe copies
        noTemporary(c)
      }
    })
  }

  it should "run once, when it is a final one, for a user whose rows a copy would run it on again" in {
    check(Seq("8.18.3", "7.6.2").map { version =>
      version -> { () =>
        val c = withoutPipeline(version)
        c.unprivileged = true
        c.templates = Seq("t*" -> Map("final_pipeline" -> "f"))
        run(c) shouldBe inserted
        docs(c, "t") shouldBe newDocs.map { case (id, doc) =>
          id -> (doc.stripSuffix("}") + ""","ran":1}""")
        }
        c.calls.exists(_.startsWith("copy(")) shouldBe false
        noTemporary(c)
      }
    })
  }

  "The aliases of the new table" should "be judged before the table is deleted" in {
    val taken = "CREATE OR REPLACE TABLE t: 'other' is the write index of alias 'w', which can " +
      "have only one. Index 't' is unchanged."
    def aliased(aliases: String) =
      s"CREATE OR REPLACE TABLE t (id KEYWORD, v INT, PRIMARY KEY (id)) OPTIONS (aliases = ($aliases))"
    val cells: Seq[(String, Cluster => Unit, String, String => Boolean)] = Seq(
      (
        "a name core refuses",
        _ => (),
        aliased("Recent = (routing = 'r')"),
        m => m.startsWith("Invalid alias: ") && m.endsWith("Index 't' is unchanged.")
      ),
      (
        "an alias Elasticsearch refuses",
        _.fault = { case ("create", "tmp", 1) =>
          Fails(ElasticError("failed to parse filter for alias [f]", statusCode = Some(400)))
        },
        aliased("f = (filter = (nope = (a = 1)))"),
        _ == "failed to parse filter for alias [f]. Index 't' is unchanged."
      ),
      (
        "the write alias of another index",
        c => {
          c.stage(
            "other",
            """{"properties":{}}""",
            settings,
            Seq("w" -> """{"is_write_index":true}"""),
            Nil
          )
          ()
        },
        aliased("w = (is_write_index = true)"),
        _ == taken
      ),
      (
        "the write alias of the source",
        c => {
          c.indices("src").aliases("w") =
            mapper.readTree("""{"is_write_index":true}""").asInstanceOf[ObjectNode]
          ()
        },
        statement,
        _ == taken.replace("other", "src")
      )
    )
    check(cells.map { case (label, prepare, sql, expected) =>
      label -> { () =>
        val c = cluster()
        prepare(c)
        val error = refusal(run(c, sql))
        withClue(error.message)(expected(error.message) shouldBe true)
        error.statusCode shouldBe Some(400)
        untouched(c)
      }
    })
  }

  it should "be the table's own write alias" in {
    val c = cluster()
    c.indices("t").aliases("w") =
      mapper.readTree("""{"is_write_index":true}""").asInstanceOf[ObjectNode]
    run(
      c,
      "CREATE OR REPLACE TABLE t (id KEYWORD, v INT, PRIMARY KEY (id)) " +
      "OPTIONS (aliases = (w = (is_write_index = true)))"
    ) shouldBe ElasticSuccess(DdlResult(true))
    c.indices("t").aliases("w").path("is_write_index").asBoolean() shouldBe true
  }

  it should "be a template's, too, which the temporary index does not keep" in {
    val c = cluster()
    c.templateAliases = Seq("all", "{index}-read")
    var whileFilled: Set[String] = Set("not looked at")
    c.hook = { case ("updateSettings", "tmp", 2) =>
      whileFilled = c.indices(temporary(c).get).aliases.keySet.toSet
    }
    run(c) shouldBe inserted
    whileFilled shouldBe empty
    c.indices("t").aliases.keySet.toSet shouldBe Set("src_a", "all", "t-read")
    c.calls.count(_.startsWith("removeAlias(")) shouldBe 1
  }

  // ----------------------------------------------------------------------------------------------
  // the rights
  // ----------------------------------------------------------------------------------------------

  "A user who may not change a setting" should "replace a table as before, by a copy" in {
    check(Seq("8.18.3", "7.4.0", "6.8.23").map { version =>
      version -> { () =>
        val c = cluster(version)
        c.indices("src").aliases.clear()
        c.unprivileged = true
        run(c) shouldBe inserted
        docs(c, "t") shouldBe newDocs
        c.indices("t").settings.path("default_pipeline").asText() shouldBe pipeline
        noTemporary(c)
        withClue("no row is copied before a search sees them all: ") {
          val counts = c.calls.lastIndexWhere(_ == "count(t~tmp~X)")
          counts should (be >= 0 and be < c.calls.indexOf("delete(t)"))
          c.count("copy", "tmp>t") shouldBe 1
        }
        withClue("no setting of the table is changed: ") {
          c.calls.exists(_.startsWith("updateSettings(t,")) shouldBe false
          c.calls.exists(_.startsWith("open(")) shouldBe false
        }
      }
    })
  }

  it should "be told, the table unchanged, when its rows are never visible" in {
    val c = cluster()
    c.unprivileged = true
    c.refreshedAfter = Int.MaxValue
    val error = refusal(run(c))
    error.message shouldBe
    "action [indices:admin/refresh] is unauthorized for user [u]. Index 't' is unchanged."
    c.unprivileged = false
    untouched(c)
  }

  it should "be refused what a copy would not keep, naming the privilege" in {
    val privilege =
      "denied. CREATE OR REPLACE TABLE needs the 'manage' privilege on the indices 't~tmp~*' to " +
      "replace this table: without it the new rows are copied to 't', and "
    val temp = "t~tmp~00000000"
    check(
      Seq(
        (
          "a final pipeline",
          """{"index":{"final_pipeline":"f"}}""",
          """{"properties":{}}""",
          "its final pipeline would run on them a second time"
        ),
        (
          "a filtered _source",
          """{"index":{}}""",
          """{"_source":{"excludes":["v"]},"properties":{}}""",
          "the values its _source leaves out would be lost"
        )
      ).map { case (label, declared, mapping, reason) =>
        label -> { () =>
          val c = cluster()
          c.stage(temp, mapping, settings, Nil, newDocs.toSeq)
          c.fault = { case ("updateSettings", "tmp", 1) =>
            Fails(ElasticError("denied", statusCode = Some(403)))
          }
          val error = refusal(
            c.putInPlace(
              index = "t",
              tempIndex = temp,
              definition = IndexBackup(mapping, declared, Nil),
              tempMapping = mapping,
              built = source,
              rows = 2L,
              clones = true,
              hidden = false,
              installPipelines = () => ElasticResult.success(true)
            )
          )
          error.message shouldBe s"$privilege$reason. Index 't' is unchanged."
          error.statusCode shouldBe Some(403)
          untouched(c)
        }
      }
    )
  }

  // ----------------------------------------------------------------------------------------------
  // a copy whose answer is lost
  // ----------------------------------------------------------------------------------------------

  "A copy whose answer is lost" should "be waited for, and its source kept" in {
    val log = Mockito.mock(classOf[Logger])
    val c = cluster("7.3.2", log)
    c.fault = { case ("copy", "tmp>t", 1) => AnswerLost }
    run(c) shouldBe inserted
    replaced(c)
    // the documents were counted: nobody said that they are the rows
    docs(c, temporary(c).get) shouldBe newDocs
    warnings(log).filter(_.contains("was kept")).map(_.dropWhile(_ != 'I')) shouldBe List(
      "Index 't' was replaced; the temporary index 't~tmp~X' was kept: the answer of the copy to " +
      "index 't' was lost and its documents were only counted. Before you delete it, check that " +
      "'t' holds every document of 't~tmp~X'."
    )
  }

  it should "never cost a row when a writer fills the table meanwhile" in {
    val c = cluster("7.3.2")
    c.fault = { case ("copy", "tmp>t", 1) => Fails(lostAnswer("reindex")) }
    c.hook = { case ("copy", "tmp>t", 1) =>
      Seq("w1", "w2", "w3").foreach(id =>
        c.indices("t").docs(id) = mapper.createObjectNode().put("id", id)
      )
    }
    run(c) shouldBe inserted
    withClue("no row was copied, whatever the count says: ") {
      docs(c, "t").keySet shouldBe Set("w1", "w2", "w3")
      docs(c, temporary(c).get) shouldBe newDocs
    }
  }

  it should "fail when it stops growing, the new rows kept" in {
    val c = cluster("7.3.2")
    c.fault = { case ("copy", "tmp>t", 1) => Fails(lostAnswer("reindex")) }
    val error = refusal(run(c))
    normalise(error.message) should startWith(
      s"${lostAnswer("reindex").message}; the copy from 't~tmp~X' to 't' then stopped at 0 of 2 " +
      "documents. Index 't' was deleted and its new rows could not be put in its place; they are " +
      "kept in index 't~tmp~X'."
    )
    error.statusCode shouldBe Some(500)
    docs(c, temporary(c).get) shouldBe newDocs
  }

  it should "be given up on after a while, whatever is counted" in {
    val c = new Cluster("8.18.3") {
      override private[client] def reindexStallMillis: Long = 60000L
      override private[client] def reindexLimitMillis: Long = 50L
    }
    Seq("a", "b").foreach(
      c.stage(_, """{"properties":{}}""", settings, Nil, Seq("1" -> "{}", "2" -> "{}"))
    )
    c.indices("b").docs.clear()
    c.fault = { case ("copy", "a>b", 1) => Fails(lostAnswer("reindex")) }
    val started = System.nanoTime()
    refusal(
      c.copyDocuments("a", "b", refresh = false, pipeline = None, alone = true)
    ).message should include("stopped at 0 of 2 documents")
    (System.nanoTime() - started) / 1000000L should be < 30000L
  }

  /** ALTER TABLE copies the table to a temporary index, and back. */
  it should "be waited for by a migration, its temporary index kept" in {
    val mapping = """{"properties":{"id":{"type":"text"}}}"""
    def migrated(c: Cluster): ElasticResult[Boolean] = c.updateMapping("t", mapping)
    check(
      Seq[(String, Rule)](
        ("there", { case ("copy", "t>tmp", 1) => AnswerLost }),
        ("back", { case ("copy", "tmp>t", 1) => AnswerLost })
      ).map { case (label, fault) =>
        label -> { () =>
          val c = cluster()
          c.fault = fault
          migrated(c) shouldBe ElasticSuccess(true)
          docs(c, "t") shouldBe oldDocs
          docs(c, temporary(c).get) shouldBe oldDocs
          ()
        }
      }
    )
    withClue("the control, both answered: ") {
      val c = cluster()
      migrated(c) shouldBe ElasticSuccess(true)
      temporary(c) shouldBe None
    }
    withClue("a copy that stopped short never costs the table: ") {
      val c = cluster()
      c.indices("t").docs("other") = mapper.createObjectNode().put("id", "other")
      c.fault = { case ("copy", "t>tmp", 1) => AnswerLost }
      c.partialCopies += (("t>tmp", 1))
      refusal(migrated(c)).message should endWith("Index 't' is unchanged.")
      docs(c, "t").keySet shouldBe Set("old", "other")
      temporary(c) shouldBe None
    }
  }

  "The public reindex" should "answer as soon as its answer is lost" in {
    val c = cluster()
    c.stage("a", """{"properties":{}}""", settings, Nil, Seq("1" -> """{"id":"1"}"""))
    // more documents than the source: a count would say the copy is complete
    c.stage("b", """{"properties":{}}""", settings, Nil, Seq("2" -> "{}", "3" -> "{}"))
    c.fault = { case ("copy", "a>b", 1) => Fails(lostAnswer("reindex")) }
    refusal(c.reindex("a", "b")).message shouldBe lostAnswer("reindex").message
    c.calls.exists(_.startsWith("count(")) shouldBe false
  }

  "A lost answer" should "be told from an answer, and from a request never sent" in {
    IndicesApi.answerLost(lostAnswer("reindex")) shouldBe true
    IndicesApi.answerLost(lostAnswer("reindex").copy(statusCode = Some(504))) shouldBe false
    IndicesApi.answerLost(ElasticError("no cause")) shouldBe false
    IndicesApi.answerLost(
      ElasticError("refused", cause = Some(new java.net.ConnectException("Connection refused")))
    ) shouldBe false
  }
}
