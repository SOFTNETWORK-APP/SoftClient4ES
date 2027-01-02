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
import app.softnetwork.elastic.client.result._
import app.softnetwork.elastic.sql.schema.copyableSettings
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.MissingNode
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.slf4j.{Logger, LoggerFactory}

import scala.collection.mutable
import scala.concurrent.Await
import scala.concurrent.duration._

/** What a table's options ask of Elasticsearch, Docker-free, on [[IndexCluster]]:
  *   - a statement never writes the processors of its table in a pipeline that is not the table's,
  *     or that another one runs: it is refused, and nothing is created, deleted or changed. Each
  *     statement that names a pipeline it may write runs as before. One that names none sends the
  *     same requests;
  *   - an option no table reads is ignored, and the answer says so.
  */
class CreateTableOptionsSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll {

  implicit private val system: ActorSystem = ActorSystem("create-table-options")

  override def afterAll(): Unit = {
    Await.result(system.terminate(), 10.seconds)
    super.afterAll()
  }

  /** A pipeline of the user's. */
  private val users =
    """{"description":"mine","processors":[{"set":{"field":"tag","value":"x"}}]}"""

  private class Cluster extends IndexCluster(Map("mine" -> users)) {
    val templates: mutable.Map[String, String] = mutable.Map.empty

    /** What Elasticsearch answers to the read of a pipeline. */
    var unreadable: Option[ElasticError] = None

    /** What it answers to the read of who runs a pipeline, among the indices. */
    var unreadIndices: Option[ElasticError] = None

    /** And to the read of the index of the table. */
    var unreadIndex: Option[ElasticError] = None

    /** And among the index templates. */
    var unreadTemplates: Option[ElasticError] = None

    override private[client] def executeGetJson(
      operation: String,
      endpoint: String
    ): ElasticResult[JsonNode] = {
      val answer = super.executeGetJson(operation, endpoint)
      val error =
        if (operation == "templatePipelines") unreadTemplates
        else if (endpoint.startsWith("/*")) unreadIndices
        else unreadIndex
      error.fold(answer)(ElasticFailure(_))
    }

    override protected def templateSettings: JsonNode = {
      val root = mapper.createObjectNode()
      val list = root.putArray("index_templates")
      templates.foreach { case (name, template) =>
        list
          .addObject()
          .put("name", name)
          .set[JsonNode]("index_template", mapper.readTree(template))
      }
      root
    }

    override private[client] def executeGetPipeline(name: String): ElasticResult[Option[String]] = {
      val answer = super.executeGetPipeline(name)
      unreadable.fold(answer)(ElasticFailure(_))
    }

    override private[client] def executeCreateComposableTemplate(
      templateName: String,
      templateDefinition: String
    ): ElasticResult[Boolean] = {
      calls += s"createTemplate($templateName)"
      templates(templateName) = templateDefinition
      ElasticResult.success(true)
    }

    override private[client] def executeGetComposableTemplate(
      templateName: String
    ): ElasticResult[Option[String]] = {
      calls += s"getTemplate($templateName)"
      ElasticResult.success(templates.get(templateName))
    }

    /** The requests sent since `position`, by name and first argument; the version is asked when
      * needed.
      */
    def requestsSince(position: Int): List[String] =
      calls.toList
        .drop(position)
        .filterNot(_ == "version")
        .map(call => call.takeWhile(c => c != ',' && c != ')') + ")")

    /** The requests `sql` sends. */
    def requestsOf(sql: String): List[String] = {
      val before = calls.size
      ok(this, sql)
      requestsSince(before)
    }

    /** `pipeline` as a version before 0.27.0 wrote it: its description names no table. */
    def asBefore(pipeline: String): Unit = {
      val written = live(pipeline)
      live(pipeline) = written.replaceFirst(" -- written for table [a-z0-9_]+", "")
      withClue(s"the control, $written: ") { live(pipeline) should not be written }
      ()
    }
  }

  private def run(c: Cluster, sql: String): ElasticResult[QueryResult] =
    Await.result(c.run(sql), 10.seconds)

  private def ok(c: Cluster, sql: String): QueryResult = run(c, sql) match {
    case ElasticSuccess(result) => result
    case ElasticFailure(error)  => fail(s"[$sql] ${error.message}")
  }

  /** `sql` is refused, and only reads were sent: the cluster is as it was. */
  private def refused(c: Cluster, sql: String): ElasticError = {
    val before = c.calls.size
    val live = c.live.toMap
    val indices = c.indices.toMap.map { case (name, index) => name -> index.uuid }
    val error = run(c, sql) match {
      case ElasticFailure(error) => error
      case other                 => fail(s"[$sql] expected a refusal, got $other")
    }
    withClue(s"[$sql] refused by ${error.message}, then: ") {
      c.live.toMap shouldBe live
      c.indices.toMap.map { case (name, index) => name -> index.uuid } shouldBe indices
      c.calls.toList
        .drop(before)
        .filterNot(call =>
          Seq(
            "version",
            "exists(",
            "getIndex(",
            "getPipeline(",
            "getTemplate(",
            "indexPipelines(",
            "templatePipelines("
          ).exists(call.startsWith(_))
        ) shouldBe empty
    }
    error
  }

  private def table(name: String, pipeline: String, columns: String = "id INT"): String =
    s"CREATE TABLE $name ($columns, PRIMARY KEY (id)) " +
    s"OPTIONS (settings = (default_pipeline = '$pipeline'))"

  private def replacing(sql: String): String =
    sql.replaceFirst("CREATE TABLE", "CREATE OR REPLACE TABLE")

  private def pipelineOf(c: Cluster, index: String, setting: String = "default_pipeline"): String =
    c.indices(index).settings.path(setting).asText("")

  // ----------------------------------------------------------------------------------------------
  // a pipeline that is not the table's
  // ----------------------------------------------------------------------------------------------

  /** 0.26.0 answered a success, `mine` holding the table's processors in place of the user's. */
  "A CREATE TABLE that names a pipeline of the user's" should "be refused, nothing written" in {
    val c = new Cluster
    val error = refused(c, table("ev", "mine"))
    error.statusCode shouldBe Some(400)
    error.message shouldBe
    "CREATE TABLE ev: the pipeline 'mine' exists and is not the table's: the processors of the " +
    "table would replace those it holds, so nothing was created or replaced. Leave " +
    "default_pipeline out of the settings, then use ALTER PIPELINE ev_ddl_default_pipeline ADD " +
    "PROCESSOR to add yours to the table's own, or name a pipeline that does not exist. If " +
    "'mine' is left from a dropped table, run DROP PIPELINE mine first."
    c.requestsSince(0) shouldBe List("exists(ev)", "getPipeline(mine)", "templatePipelines()")
  }

  /** Some clients answer `m*` with the first pipeline it matches. */
  it should "be refused for its name before anything is read by it" in {
    val c = new Cluster
    val error = refused(c, table("ev", "m*"))
    error.statusCode shouldBe Some(400)
    error.message should startWith("Invalid pipeline: Pipeline name contains invalid characters")
    c.requestsSince(0) shouldBe List("exists(ev)")
    ok(c, "CREATE TABLE ev (id INT, PRIMARY KEY (id))")
    refused(c, "ALTER TABLE ev SET SETTING default_pipeline = 'm*'").message should include(
      "Invalid pipeline: Pipeline name contains invalid characters"
    )
  }

  /** It routes to the indices a partitioned table of this name would have, but core did not write
    * it.
    */
  it should "be refused when the pipeline routes to the partitions of the table" in {
    val c = new Cluster
    c.live("daily") = """{"description":"by day","processors":[{"date_index_name":{"field":"d",""" +
      """"index_name_prefix":"ev-","date_rounding":"d"}}]}"""
    refused(
      c,
      "CREATE TABLE ev (id INT, d DATE, PRIMARY KEY (id)) PARTITION BY d (MONTH) " +
      "OPTIONS (settings = (default_pipeline = 'daily'))"
    ).message should include("'daily' exists and is not the table's")
  }

  it should "be refused when it replaces a table that runs another pipeline" in {
    val c = new Cluster
    ok(c, "CREATE TABLE ev (id INT, PRIMARY KEY (id))")
    refused(c, replacing(table("ev", "mine"))).message should include("'mine' exists")
    pipelineOf(c, "ev") shouldBe "ev_ddl_default_pipeline"
  }

  it should "be refused when it is partitioned" in {
    val c = new Cluster
    refused(
      c,
      "CREATE TABLE ev (id INT, d DATE, PRIMARY KEY (id)) PARTITION BY d (MONTH) " +
      "OPTIONS (settings = (index.default_pipeline = 'mine'))"
    ).message should include("'mine' exists")
    c.templates shouldBe empty
  }

  it should "leave the pipeline of another table to it, and give the table its own" in {
    val c = new Cluster
    ok(c, "CREATE TABLE a (id INT, v INT DEFAULT 1, PRIMARY KEY (id))")
    val others = c.live("a_ddl_default_pipeline")
    ok(c, table("b", "a_ddl_default_pipeline", "id INT, w INT DEFAULT 2")) shouldBe
    ownPipelineOf("b", "a")
    c.live("a_ddl_default_pipeline") shouldBe others
    pipelineOf(c, "b") shouldBe "b_ddl_default_pipeline"
    c.live("b_ddl_default_pipeline") should include("ctx.w == null")
  }

  it should "say what Elasticsearch answers when the pipeline cannot be read" in {
    val c = new Cluster
    c.unreadable = Some(
      ElasticError(
        "action [cluster:admin/ingest/pipeline/get] is unauthorized for user [u]",
        statusCode = Some(403)
      )
    )
    val error = refused(c, table("ev", "mine"))
    error.message shouldBe "action [cluster:admin/ingest/pipeline/get] is unauthorized for user [u]"
    error.statusCode shouldBe Some(403)
  }

  // ----------------------------------------------------------------------------------------------
  // a pipeline the statement may write
  // ----------------------------------------------------------------------------------------------

  "A CREATE TABLE that names no pipeline, or its own" should "send the requests it sent" in {
    Seq(
      "CREATE TABLE ev (id INT, PRIMARY KEY (id))",
      table("ev", "ev_ddl_default_pipeline"),
      "CREATE TABLE ev (id INT, PRIMARY KEY (id)) OPTIONS (settings = (default_pipeline = '_none'))"
    ).foreach { sql =>
      withClue(s"[$sql] ") {
        val c = new Cluster
        c.requestsOf(sql) shouldBe
        List("exists(ev)", "createPipeline(ev_ddl_default_pipeline)", "create(ev)")
        pipelineOf(c, "ev") shouldBe "ev_ddl_default_pipeline"
      }
    }
  }

  "A CREATE TABLE that names a pipeline nobody has" should "create it, for one GET" in {
    val c = new Cluster
    c.requestsOf(table("ev", "fresh")) shouldBe
    List("exists(ev)", "getPipeline(fresh)", "createPipeline(fresh)", "create(ev)")
    pipelineOf(c, "ev") shouldBe "fresh"
    c.live("fresh") should include(""""_id"""")
    c.live("mine") shouldBe users
  }

  /** 0.26.0 wrote it again each time. */
  "A CREATE TABLE that names a pipeline that holds what it declares" should "not write it" in {
    val c = new Cluster
    val columns = "id INT, a INT DEFAULT 1"
    ok(c, table("one", "shared", columns))
    val shared = c.live("shared")
    c.requestsOf(table("two", "shared", columns)) shouldBe
    List("exists(two)", "getPipeline(shared)", "create(two)")
    c.live("shared") shouldBe shared
    pipelineOf(c, "two") shouldBe "shared"
  }

  private val chained = "id INT, n INT, z INT SCRIPT AS (n + 1), a INT SCRIPT AS (z + 1)"

  /** The columns SHOW CREATE TABLE writes, by name: `a` would be computed before `z`. */
  private val alphabetical = "a INT SCRIPT AS (z + 1), id INT, n INT, z INT SCRIPT AS (n + 1)"

  /** 0.26.0 wrote it in the new order: `a` was NULL in the new rows of `one`. */
  it should "not write it in another order when another table runs it, and say so" in {
    val c = new Cluster
    ok(c, table("one", "shared", chained))
    val shared = c.live("shared")
    ok(c, table("two", "shared", alphabetical)) shouldBe DdlResult(
      true,
      Seq(
        "The pipeline 'shared' was not written: it holds the processors of two in another order, " +
        "and 'one' runs it. If a computed column of two reads another one, leave default_pipeline " +
        "out of the settings: the table then has a pipeline of its own"
      )
    )
    c.live("shared") shouldBe shared
    pipelineOf(c, "two") shouldBe "shared"
  }

  it should "write it in another order when no other table runs it" in {
    val c = new Cluster
    ok(c, table("one", "fresh", chained))
    ok(c, replacing(table("one", "fresh", alphabetical))) shouldBe DdlResult(true)
    val control = new Cluster
    ok(control, table("one", "fresh", alphabetical))
    c.live("fresh") shouldBe control.live("fresh")
  }

  /** The columns of a table dropped, those of the one created again on the same pipeline. */
  private val createdAgain: Seq[(String, String, String)] = Seq(
    (
      "a column more",
      "(id INT, PRIMARY KEY (id))",
      "(id INT, v INT DEFAULT 3, PRIMARY KEY (id))"
    ),
    ("a default less, no key", "(v INT DEFAULT 3, w INT)", "(v INT, w INT)"),
    (
      "another default, partitioned",
      "(id INT, d DATE, v INT DEFAULT 3, PRIMARY KEY (id)) PARTITION BY d (MONTH)",
      "(id INT, d DATE, v INT DEFAULT 4, PRIMARY KEY (id)) PARTITION BY d (MONTH)"
    ),
    (
      "a default less, with a key",
      "(id INT, v INT DEFAULT 3, PRIMARY KEY (id))",
      "(id INT, v INT, PRIMARY KEY (id))"
    )
  )

  private def onFresh(columns: String): String =
    s"CREATE TABLE ev $columns OPTIONS (settings = (default_pipeline = 'fresh'))"

  "A table dropped" should "be created again on the pipeline it left" in {
    createdAgain.foreach { case (label, before, after) =>
      withClue(s"$label: ") {
        val c = new Cluster
        ok(c, onFresh(before))
        c.live("fresh") should include(" -- written for table ev")
        // the index of a table, or the template of a partitioned one
        c.indices.remove("ev")
        c.templates.remove("ev")
        c.invalidateSchema("ev")
        ok(c, onFresh(after)) shouldBe DdlResult(true)
        val control = new Cluster
        ok(control, onFresh(after))
        c.live("fresh") shouldBe control.live("fresh")
      }
    }
  }

  /** Nothing tells a pipeline of a table with a key from one of the user's, when what it holds
    * would be lost.
    */
  it should "be so on one written before 0.27.0, but where the user's could be lost" in {
    createdAgain.foreach { case (label, before, after) =>
      withClue(s"$label: ") {
        val c = new Cluster
        ok(c, onFresh(before))
        c.asBefore("fresh")
        c.indices.remove("ev")
        c.templates.remove("ev")
        c.invalidateSchema("ev")
        if (label == "a default less, with a key") {
          refused(c, onFresh(after)).message should endWith(
            "If 'fresh' is left from a dropped table, run DROP PIPELINE fresh first."
          )
          ok(c, "DROP PIPELINE fresh")
        }
        ok(c, onFresh(after)) shouldBe DdlResult(true)
      }
    }
  }

  it should "say whose it is once it was altered, too" in {
    val c = new Cluster
    ok(c, table("ev", "fresh", "id INT, v INT DEFAULT 3"))
    ok(c, "ALTER TABLE ev ADD COLUMN w INT DEFAULT 4") shouldBe DdlResult(true)
    c.live("fresh") should include("w SET DEFAULT 4")
    c.live("fresh") should include(" -- written for table ev")
    ok(c, "DROP TABLE ev")
    ok(c, table("ev", "fresh")) shouldBe DdlResult(true)
  }

  "A pipeline core names" should "be written as it was" in {
    val c = new Cluster
    ok(c, "CREATE TABLE ev (id INT, PRIMARY KEY (id))")
    c.live("ev_ddl_default_pipeline") should not include "written for"
  }

  // ----------------------------------------------------------------------------------------------
  // a pipeline another table runs
  // ----------------------------------------------------------------------------------------------

  /** An index of the cluster that runs `shared`, whatever created it. */
  private def runsShared(c: Cluster, index: String): Unit = {
    c.stage(
      index,
      """{"properties":{"id":{"type":"integer"}}}""",
      """{"number_of_shards":"1","default_pipeline":"shared"}""",
      Nil,
      Nil
    )
    ()
  }

  private def runByTwo(others: String): String =
    s"CREATE TABLE one: the pipeline 'shared' exists and $others: the processors of the table " +
    "would replace those it holds, so nothing was created or replaced. Leave default_pipeline " +
    "out of the settings, or name a pipeline that does not exist."

  /** 0.26.0 answered a success: the new rows of `two` had no more `a` nor `b`, but a `c`. */
  "A CREATE OR REPLACE TABLE of a table that shares its pipeline" should "be refused when it changes it" in {
    val c = new Cluster
    val columns = "id INT, a INT DEFAULT 1, b INT DEFAULT 2"
    ok(c, table("one", "shared", columns))
    ok(c, table("two", "shared", columns))
    val before = c.calls.size
    val error = refused(c, replacing(table("one", "shared", "id INT, c INT DEFAULT 9")))
    error.statusCode shouldBe Some(400)
    error.message shouldBe runByTwo("'two' runs it")
    c.requestsSince(before) shouldBe
    List("exists(one)", "getPipeline(shared)", "indexPipelines(*)", "templatePipelines()")
    withClue("a column more is one for the rows of both: ") {
      refused(c, replacing(table("one", "shared", s"$columns, c INT DEFAULT 9"))).message shouldBe
      runByTwo("'two' runs it")
    }
    withClue("once the table is dropped: ") {
      ok(c, "DROP TABLE one")
      refused(c, table("one", "shared", "id INT, c INT DEFAULT 9")).message shouldBe
      runByTwo("'two' runs it")
    }
    withClue("until no other runs it: ") {
      ok(c, "DROP TABLE two")
      ok(c, table("one", "shared", "id INT, c INT DEFAULT 9")) shouldBe DdlResult(true)
    }
  }

  it should "be refused for an index or a template that runs it, not for its own partitions" in {
    def partitioned(columns: String): String =
      s"CREATE TABLE one ($columns, d DATE, PRIMARY KEY (id)) PARTITION BY d (MONTH) " +
      "OPTIONS (settings = (default_pipeline = 'shared'))"
    val c = new Cluster
    ok(c, partitioned("id INT"))
    runsShared(c, "one-2024-01-01")
    ok(c, partitioned("id INT, v INT DEFAULT 3")) shouldBe DdlResult(true)
    withClue("nor for those it had, its template still there: ") {
      ok(c, table("one", "shared", "id INT, v INT DEFAULT 5")) shouldBe DdlResult(true)
      c.indices.remove("one")
    }
    // a table of its own, whatever its name
    runsShared(c, "one-archive")
    refused(c, partitioned("id INT, v INT DEFAULT 4")).message shouldBe
    runByTwo("'one-archive' runs it")
    c.templates("two") = """{"template":{"settings":{"index":{"default_pipeline":"shared"}}}}"""
    refused(c, partitioned("id INT, v INT DEFAULT 4")).message shouldBe
    runByTwo("'one-archive' and 'two' run it")
    // as Elasticsearch 6.8 answers a template, and by the other setting
    c.templates("three") = """{"settings":{"index.final_pipeline":"shared"}}"""
    refused(c, partitioned("id INT, v INT DEFAULT 4")).message shouldBe
    runByTwo("'one-archive' and 2 others run it")
  }

  /** `one-2024-01-01` is a partition of `one` only when `one` is partitioned. */
  it should "be refused for a table named as a partition would be" in {
    val c = new Cluster
    ok(c, table("one", "shared", "id INT, a INT DEFAULT 1"))
    runsShared(c, "one-2024-01-01")
    refused(c, replacing(table("one", "shared"))).message shouldBe
    runByTwo("'one-2024-01-01' runs it")
  }

  private val denied = ElasticError("method [GET], host [http://es:9200]", statusCode = Some(403))

  private def changed(others: String): DdlResult = DdlResult(
    true,
    Seq(
      s"The pipeline 'shared' was changed, and $others the rows written there go through the " +
      "changed processors too"
    )
  )

  it should "be refused for what one read finds when the other fails" in {
    val c = new Cluster
    val columns = "id INT, a INT DEFAULT 1"
    ok(c, table("one", "shared", columns))
    ok(c, table("two", "shared", columns))
    c.unreadTemplates = Some(denied)
    refused(c, replacing(table("one", "shared"))).message shouldBe runByTwo("'two' runs it")
    ok(c, "ALTER TABLE one ADD COLUMN b INT DEFAULT 2") shouldBe changed("'two' runs it:")
    c.unreadTemplates = None
    c.unreadIndices = Some(denied)
    c.templates("three") = """{"template":{"settings":{"index":{"default_pipeline":"shared"}}}}"""
    refused(c, replacing(table("one", "shared"))).message shouldBe runByTwo("'three' runs it")
  }

  /** As 0.26.0, which said nothing. */
  it should "run when what runs it cannot be read, and say so" in {
    val c = new Cluster
    val unread = changed(
      "another table may run it: the index templates could not be read (HTTP 403). If one does,"
    )
    ok(c, table("one", "shared"))
    c.unreadTemplates = Some(denied)
    withClue("over the table in place: ") {
      ok(c, replacing(table("one", "shared", "id INT, v INT DEFAULT 3"))) shouldBe unread
      c.live("shared") should include("ctx.v == null")
    }
    withClue("once it is dropped: ") {
      ok(c, "DROP TABLE one")
      ok(c, table("one", "shared", "id INT, v INT DEFAULT 4")) shouldBe unread
    }
    withClue("altered: ") {
      ok(c, "ALTER TABLE one ADD COLUMN w INT DEFAULT 5") shouldBe unread
    }
    withClue("neither read: ") {
      c.unreadIndices = Some(ElasticError("IO error:\n 30,000 milliseconds timeout"))
      ok(c, replacing(table("one", "shared"))) shouldBe changed(
        "another table may run it: the indices could not be read (IO error: 30,000 milliseconds " +
        "timeout) and the index templates could not be read (HTTP 403). If one does,"
      )
    }
    withClue("an answer a client could not read, to which it gives a status: ") {
      c.unreadTemplates = None
      c.unreadIndices =
        Some(ElasticError("Unexpected character ('<' (code 60))", statusCode = Some(500)))
      ok(c, replacing(table("one", "shared", "id INT, v INT DEFAULT 6"))) shouldBe changed(
        "another table may run it: the indices could not be read (Unexpected character ('<' " +
        "(code 60))). If one does,"
      )
    }
    withClue("a user's pipeline is not the table's all the same: ") {
      refused(c, table("ev", "mine")).message should include("'mine' exists and is not the table's")
    }
  }

  "Who runs a pipeline" should "be asked by the names of the settings, whatever the major" in {
    val composable = "/_index_template?filter_path=index_templates.name," +
      "index_templates.index_template.template.settings"
    Seq(
      "6.8.23"  -> "/_template?filter_path=*.settings",
      "7.7.1"   -> "/_template?filter_path=*.settings",
      "7.17.29" -> composable,
      "9.0.3"   -> composable
    ).foreach { case (elasticVersion, templates) =>
      withClue(s"[$elasticVersion] ") {
        val asked: mutable.ListBuffer[String] = mutable.ListBuffer()
        val client: NopeClientApi = new NopeClientApi {
          override protected def logger: Logger = LoggerFactory.getLogger("who-runs-a-pipeline")
          override private[client] def executeVersion(): ElasticResult[String] =
            ElasticResult.success(elasticVersion)
          override private[client] def executeGetJson(
            operation: String,
            endpoint: String
          ): ElasticResult[JsonNode] = {
            asked += endpoint
            super.executeGetJson(operation, endpoint)
          }
        }
        client.indexPipelines("*,.*").isSuccess shouldBe true
        client.templatePipelines().isSuccess shouldBe true
        asked.toList shouldBe List(
          "/*,.*/_settings/index.default_pipeline,index.final_pipeline?expand_wildcards=all",
          templates
        )
        withClue("a name a path cannot hold: ") {
          client.indexPipelines("sales%eu+1").isSuccess shouldBe true
          asked.last should startWith("/sales%25eu%2B1/_settings/")
        }
      }
    }
  }

  it should "not be nobody when the answer is not an object" in {
    Seq[JsonNode](mapper.createArrayNode(), MissingNode.getInstance(), null).foreach { answer =>
      withClue(s"[$answer] ") {
        val client: NopeClientApi = new NopeClientApi {
          override protected def logger: Logger = LoggerFactory.getLogger("who-runs-a-pipeline")
          override private[client] def executeVersion(): ElasticResult[String] =
            ElasticResult.success("8.18.3")
          override private[client] def executeGetJson(
            operation: String,
            endpoint: String
          ): ElasticResult[JsonNode] = ElasticResult.success(answer)
        }
        Seq(client.indexPipelines("*,.*"), client.templatePipelines()).foreach {
          case ElasticFailure(error) => error.message shouldBe "the answer is not a JSON object"
          case other                 => fail(s"$other")
        }
      }
    }
  }

  /** What the answer says of `table`, whose settings name the default pipeline of `other`. */
  private def ownPipelineOf(table: String, other: String): DdlResult = DdlResult(
    true,
    Seq(
      s"The table $table runs a pipeline of its own, '${table}_ddl_default_pipeline': " +
      s"'${other}_ddl_default_pipeline' is the name of the pipeline of a table named $other. The " +
      s"processors added to '${other}_ddl_default_pipeline' are not in " +
      s"'${table}_ddl_default_pipeline'"
    )
  )

  "A table that names the pipeline core gives another one" should "have its own" in {
    val c = new Cluster
    val columns = "id INT, a INT DEFAULT 1"
    ok(c, s"CREATE TABLE one ($columns, PRIMARY KEY (id))")
    val before = c.calls.size
    ok(c, table("two", "one_ddl_default_pipeline", columns)) shouldBe ownPipelineOf("two", "one")
    c.requestsSince(before) shouldBe
    List("exists(two)", "createPipeline(two_ddl_default_pipeline)", "create(two)")
    pipelineOf(c, "two") shouldBe "two_ddl_default_pipeline"
    withClue("nobody has it: ") {
      val fresh = new Cluster
      ok(fresh, table("two", "one_ddl_default_pipeline", columns)) shouldBe
      ownPipelineOf("two", "one")
      fresh.live.keySet should contain("two_ddl_default_pipeline")
      fresh.live.keySet should not contain "one_ddl_default_pipeline"
    }
    withClue("a final one, whose processors no column declares: ") {
      c.live("one_ddl_final_pipeline") = users
      ok(
        c,
        "CREATE TABLE three (id INT, PRIMARY KEY (id)) " +
        "OPTIONS (settings = (final_pipeline = 'one_ddl_final_pipeline'))"
      ) shouldBe DdlResult(
        true,
        Seq(
          "The pipeline 'one_ddl_final_pipeline' is the one of a table named one: a statement " +
          "that changes it there changes the rows written to three too. Leave final_pipeline " +
          "out of the settings: three then has a pipeline of its own"
        )
      )
      c.live("one_ddl_final_pipeline") shouldBe users
    }
    withClue("not its own: ") {
      ok(c, replacing(table("one", "one_ddl_default_pipeline", columns))) shouldBe DdlResult(true)
    }
  }

  /** The pipeline a table runs is the one its index names, not the one a remembered schema does. */
  "The pipeline of the table in place" should "be read from its index" in {
    val c = new Cluster
    val columns = "id INT, a INT DEFAULT 1"
    ok(c, table("u", "p", columns))
    ok(c, s"CREATE TABLE ev ($columns, PRIMARY KEY (id))")
    withClue("an ALTER TABLE that names one does not give it, nor remembers it: ") {
      ok(c, "ALTER TABLE ev SET SETTING default_pipeline = 'p'") shouldBe DdlResult(true)
      pipelineOf(c, "ev") shouldBe "ev_ddl_default_pipeline"
      ok(c, "SHOW TABLE ev") match {
        case TableResult(table) =>
          table.defaultPipelineName shouldBe Some("ev_ddl_default_pipeline")
        case other => fail(s"$other")
      }
      refused(c, replacing(table("ev", "p", "id INT, b INT DEFAULT 2"))).message should include(
        "'p' exists and is not the table's"
      )
    }
    withClue("one attached outside SQL: ") {
      c.live("q") = users
      c.indices("ev").settings.put("default_pipeline", "q")
      ok(c, replacing(table("ev", "q", "id INT, b INT DEFAULT 2"))) shouldBe DdlResult(true)
      c.live("q") should include("ctx.b == null")
    }
    withClue("one that cannot be read: ") {
      c.unreadIndex = Some(denied)
      val message = refused(c, replacing(table("ev", "p", "id INT, b INT DEFAULT 2"))).message
      message should include(
        "'p' exists and may not be the table's, whose settings could not be read (HTTP 403): "
      )
      message should include("run DROP PIPELINE p first")
    }
  }

  "A CREATE OR REPLACE TABLE" should "write the pipeline its table runs" in {
    val c = new Cluster
    ok(c, table("ev", "fresh"))
    val before = c.live("fresh")
    ok(c, replacing(table("ev", "fresh", "id INT, v INT DEFAULT 3"))) shouldBe DdlResult(true)
    pipelineOf(c, "ev") shouldBe "fresh"
    c.live("fresh") should not be before
    c.live("fresh") should include("ctx.v == null")
  }

  it should "write the pipeline its partitioned table runs, and forget its old definition" in {
    def partitioned(columns: String): String =
      s"CREATE OR REPLACE TABLE p ($columns, d DATE, PRIMARY KEY (id)) PARTITION BY d (MONTH) " +
      "OPTIONS (settings = (default_pipeline = 'fresh'))"
    val c = new Cluster
    def columns: Seq[String] = ok(c, "SHOW TABLE p") match {
      case TableResult(table) => table.columns.map(_.name)
      case other              => fail(s"$other")
    }
    ok(c, partitioned("id INT")) shouldBe DdlResult(true)
    columns should not contain "v"
    ok(c, partitioned("id INT, v INT DEFAULT 3")) shouldBe DdlResult(true)
    c.live("fresh") should include("ctx.v == null")
    columns should contain("v")
    withClue("nor is the definition of the template kept for an index of its name: ") {
      ok(c, "CREATE TABLE p (id INT, z INT, PRIMARY KEY (id))") shouldBe DdlResult(true)
      columns should contain("z")
      columns should not contain "v"
    }
  }

  "Two tables" should "share one pipeline when they declare the same" in {
    val c = new Cluster
    val columns = "id INT, a INT DEFAULT 1, b INT DEFAULT 2"
    ok(c, table("one", "shared", columns))
    val shared = mapper.readTree(c.live("shared"))
    ok(c, table("two", "shared", columns)) shouldBe DdlResult(true)
    mapper.readTree(c.live("shared")) shouldBe shared
    pipelineOf(c, "two") shouldBe "shared"
    withClue("not when one of them has a processor more: ") {
      ok(c, "ALTER PIPELINE shared ADD PROCESSOR SET (field = 'tag', value = 'x')")
      refused(c, table("four", "shared", columns)).message should include("'shared' exists")
    }
  }

  "The output of SHOW CREATE TABLE" should "run again" in {
    def shown(c: Cluster, name: String): String = ok(c, s"SHOW TABLE $name") match {
      // without what Elasticsearch generates, which it refuses in a creation
      case TableResult(table) => table.copy(settings = copyableSettings(table.settings)).sql
      case other              => fail(s"$other")
    }
    Seq(
      "CREATE TABLE ev (id INT, v INT DEFAULT 3, PRIMARY KEY (id))",
      "CREATE TABLE ev (v INT DEFAULT 3)",
      table("ev", "fresh", "id INT, v INT DEFAULT 3, w INT SCRIPT AS (v + 1)")
    ).foreach { create =>
      withClue(s"[$create] ") {
        val c = new Cluster
        ok(c, create)
        val sql = shown(c, "ev")
        sql should include("default_pipeline")
        withClue(s"over the table [$sql]: ") { ok(c, sql) shouldBe DdlResult(true) }
        ok(c, "DROP TABLE ev")
        withClue(s"once it is dropped [$sql]: ") { ok(c, sql) shouldBe DdlResult(true) }
      }
    }
  }

  /** The table declares no processor for it: nothing is written there. */
  "A final pipeline of the user's" should "run after the table's own, unchanged" in {
    val c = new Cluster
    c.requestsOf(
      "CREATE TABLE ev (id INT, PRIMARY KEY (id)) OPTIONS (settings = (final_pipeline = 'mine'))"
    ) shouldBe List("exists(ev)", "createPipeline(ev_ddl_default_pipeline)", "create(ev)")
    pipelineOf(c, "ev", "final_pipeline") shouldBe "mine"
    pipelineOf(c, "ev") shouldBe "ev_ddl_default_pipeline"
    c.live("mine") shouldBe users
  }

  // ----------------------------------------------------------------------------------------------
  // ALTER TABLE
  // ----------------------------------------------------------------------------------------------

  /** 0.26.0 rebuilt the index, answered a success and left the setting as it was. */
  "An ALTER TABLE that names a pipeline of the user's" should "be refused, nothing changed" in {
    val c = new Cluster
    ok(c, "CREATE TABLE ev (id INT, v INT, PRIMARY KEY (id))")
    Seq(
      "SET SETTING default_pipeline = 'mine'",
      "SET SETTING index.default_pipeline = 'mine'",
      "(ADD COLUMN w INT DEFAULT 1, SET SETTING default_pipeline = 'mine')",
      "SET SETTING final_pipeline = 'mine'"
    ).foreach { change =>
      withClue(s"[$change] ") {
        val error = refused(c, s"ALTER TABLE ev $change")
        error.statusCode shouldBe Some(400)
        error.message shouldBe
        "ALTER TABLE ev: the pipeline 'mine' exists and is not the table's: an ALTER TABLE " +
        "leaves a table the pipelines it runs, so nothing was changed. Use ALTER PIPELINE " +
        "ev_ddl_default_pipeline ADD PROCESSOR to add yours to its own."
      }
    }
  }

  it should "be told how to set it on an index that runs none" in {
    def plain(settings: String): Cluster = {
      val c = new Cluster
      c.live("last") = """{"processors":[{"set":{"field":"seen","value":"y"}}]}"""
      c.stage(
        "plain",
        """{"properties":{"id":{"type":"keyword"}}}""",
        s"""{"number_of_shards":"1","number_of_replicas":"0"$settings}""",
        Nil,
        Seq("1" -> """{"id":"1"}""")
      )
      c
    }
    def set(setting: String): String = s"ALTER TABLE plain SET SETTING $setting = 'mine'"
    def none(setting: String): String =
      s"It runs no ${setting.replace('_', ' ')}: set index.$setting with the update settings API " +
      "of Elasticsearch."
    Seq("default_pipeline", "final_pipeline").foreach { setting =>
      refused(plain(""), set(setting)).message should endWith(none(setting))
    }
    withClue("one that runs a final pipeline alone: ") {
      val last = ""","final_pipeline":"last""""
      refused(plain(last), set("default_pipeline")).message should endWith(none("default_pipeline"))
      refused(plain(last), set("final_pipeline")).message should endWith(
        "Use ALTER PIPELINE last ADD PROCESSOR to add yours to its own."
      )
    }
  }

  /** 0.26.0 answered a plain success. */
  "An ALTER TABLE that changes a pipeline another table runs" should "say so" in {
    val c = new Cluster
    val columns = "id INT, a INT DEFAULT 1"
    ok(c, table("one", "shared", columns))
    ok(c, "ALTER TABLE one ADD COLUMN b INT DEFAULT 2") shouldBe DdlResult(true)
    ok(c, table("two", "shared", s"$columns, b INT DEFAULT 2"))
    ok(c, "ALTER TABLE one ADD COLUMN c INT DEFAULT 9") shouldBe DdlResult(
      true,
      Seq(
        "The pipeline 'shared' was changed, and 'two' runs it: the rows written there go through " +
        "the changed processors too"
      )
    )
    c.live("shared") should include("ctx.c == null")
    withClue("not when the pipeline does not change, nor for a request more when core names it: ") {
      ok(c, "ALTER TABLE one SET SETTING refresh_interval = '7s'") shouldBe DdlResult(true)
      ok(c, "CREATE TABLE ev (id INT, PRIMARY KEY (id))")
      c.requestsOf("ALTER TABLE ev ADD COLUMN v INT DEFAULT 3") should not contain
      "templatePipelines()"
    }
  }

  /** The index is rebuilt, and the pipeline it goes back to is written whole. */
  "An ALTER TABLE that names a pipeline that holds the same" should "leave its own to the table" in {
    val c = new Cluster
    val columns = "id INT, a INT DEFAULT 1"
    ok(c, table("ev", "fresh", columns))
    ok(c, table("other", "same", columns))
    val same = c.live("same")
    ok(
      c,
      "ALTER TABLE ev (ADD COLUMN b INT DEFAULT 2, SET SETTING default_pipeline = 'same')"
    ) shouldBe DdlResult(true)
    pipelineOf(c, "ev") shouldBe "fresh"
    c.live("same") shouldBe same
    c.live("fresh") should include("ctx.b == null")
    c.live("fresh") should include(" -- written for table ev")
  }

  "An ALTER TABLE that names the pipeline its table runs" should "change nothing" in {
    val c = new Cluster
    ok(c, table("ev", "fresh"))
    ok(c, "ALTER TABLE ev SET SETTING default_pipeline = 'fresh'") shouldBe DdlResult(false)
    c.requestsOf("ALTER TABLE ev SET SETTING refresh_interval = '7s'") should contain(
      "updateSettings(ev)"
    )
    pipelineOf(c, "ev") shouldBe "fresh"
  }

  // ----------------------------------------------------------------------------------------------
  // an option no table reads
  // ----------------------------------------------------------------------------------------------

  private val plain = "CREATE TABLE ev (id INT, PRIMARY KEY (id))"

  private val flat = s"$plain OPTIONS (number_of_shards = 2)"

  private val warning =
    "Option number_of_shards was ignored. Write it as OPTIONS (settings = (number_of_shards = 2))"

  /** 0.26.0 answered a plain success. */
  "An option no table reads" should "be said by the answer, the table created as before" in {
    val c = new Cluster
    ok(c, flat) shouldBe DdlResult(true, Seq(warning))
    val control = new Cluster
    ok(control, plain) shouldBe DdlResult(true)
    c.calls shouldBe control.calls

    withClue("in the form it gives: ") {
      val applied = new Cluster
      ok(applied, s"$plain OPTIONS (settings = (number_of_shards = 2))") shouldBe DdlResult(true)
      applied.indices("ev").settings.path("number_of_shards").asInt() shouldBe 2
    }
  }

  it should "be said of a table replaced, not of one left as it is" in {
    val c = new Cluster
    ok(c, flat)
    ok(c, replacing(flat)) shouldBe DdlResult(true, Seq(warning))
    ok(c, flat.replaceFirst("TABLE", "TABLE IF NOT EXISTS")) shouldBe DdlResult(false)
  }
}
