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
import app.softnetwork.elastic.client.spi.{ElasticClientFactory, JavaClientSpi}
import app.softnetwork.elastic.scalatest.ElasticDockerTestKit
import app.softnetwork.persistence.generateUUID
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.typesafe.config.ConfigFactory
import org.apache.http.{Header, HttpHost}
import org.apache.http.message.BasicHeader
import org.apache.http.util.EntityUtils
import org.elasticsearch.client.{Request, ResponseException, RestClient}
import org.scalatest.flatspec.AnyFlatSpecLike
import org.scalatest.matchers.should.Matchers
import org.slf4j.{Logger, LoggerFactory}

import _root_.java.util.Base64
import scala.concurrent.Await
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Try

/** `CREATE OR REPLACE TABLE` on Elasticsearch 8 with security on, by a user who may read, write,
  * create and delete an index and read its metadata, not change a setting of it (no `manage`): the
  * rights the statement asked of 0.25.0, which deleted the table, created it and wrote its rows.
  *
  * What is read raw is read by the administrator. The user's client is built from the SPI: the
  * factory keeps clients by URL.
  */
class JavaClientReplaceRightsSpec extends AnyFlatSpecLike with ElasticDockerTestKit with Matchers {

  lazy val log: Logger = LoggerFactory.getLogger(getClass.getName)

  implicit val system: ActorSystem = ActorSystem(generateUUID())

  override lazy val xpackSecurityEnabled: Boolean = true

  private val admin = ("elastic", "changeme")
  private val writer = ("cort_writer", "cort-writer-pass")

  /** Every right on the table, its alias and its source, none on another name. */
  private val narrow = ("cort_narrow", "cort-narrow-pass")

  /** On the table alone: no right to create it, or to write into it. */
  private val noCreate = ("cort_nocreate", "cort-nocreate-pass")
  private val noWrite = ("cort_nowrite", "cort-nowrite-pass")

  /** `index`, not `write`: it may index a document, not run a `_reindex`. */
  private val indexer = ("cort_indexer", "cort-indexer-pass")

  override lazy val restClient: RestClient =
    RestClient
      .builder(HttpHost.create(elasticURL))
      .setDefaultHeaders(
        Array[Header](
          new BasicHeader(
            "Authorization",
            "Basic " + Base64.getEncoder
              .encodeToString(s"${admin._1}:${admin._2}".getBytes("UTF-8"))
          )
        )
      )
      .build()

  private def configFor(user: (String, String)): String =
    s"""
       |elastic {
       |  credentials {
       |    port = $elasticPort
       |    username = "${user._1}"
       |    password = "${user._2}"
       |  }
       |  watcher {
       |    port = $elasticPort
       |  }
       |  multithreaded     = false
       |  discovery-enabled = false
       |}
       |""".stripMargin

  override lazy val elasticConfigAsString: String = configFor(admin)

  lazy val client: ElasticClientApi = ElasticClientFactory.create(elasticConfig)

  private def clientOf(user: (String, String)): ElasticClientApi = new JavaClientSpi().client(
    ConfigFactory
      .parseString(configFor(user))
      .withFallback(ConfigFactory.load("softnetwork-elastic.conf"))
  )

  lazy val user: ElasticClientApi = clientOf(writer)

  lazy val narrowUser: ElasticClientApi = clientOf(narrow)

  private val json = new ObjectMapper()

  private def raw(method: String, path: String, body: String = ""): (Int, JsonNode) = {
    val request = new Request(method, path)
    if (body.nonEmpty) request.setJsonEntity(body)
    val response =
      try restClient.performRequest(request)
      catch { case e: ResponseException => e.getResponse }
    val text = Option(response.getEntity).map(e => EntityUtils.toString(e)).getOrElse("{}")
    (response.getStatusLine.getStatusCode, json.readTree(text))
  }

  private def ok(by: ElasticClientApi, sql: String): QueryResult =
    Await.result(by.run(sql), 120.seconds) match {
      case ElasticSuccess(result) => result
      case ElasticFailure(error)  => fail(s"[$sql] failed: ${error.message}")
    }

  private def hits(index: String): List[JsonNode] = {
    raw("POST", s"/$index/_refresh")
    raw("POST", s"/$index/_search", """{"size":1000}""")._2
      .path("hits")
      .path("hits")
      .elements()
      .asScala
      .toList
  }

  /** The ids of the documents of `index`, sorted. */
  private def ids(index: String): Seq[String] = hits(index).map(_.path("_id").asText()).sorted

  private def leftovers(): Seq[String] =
    Seq("/_all/_settings?expand_wildcards=all", "/_ingest/pipeline")
      .flatMap(raw("GET", _)._2.properties().asScala.map(_.getKey))
      .filter(name => name.contains("~tmp~") || name.contains("_tmp_") || name.startsWith("tmp"))

  private val rows = (1 to 50).map(i => f"k$i%02d")

  /** The table to replace, holding one row. */
  private def table(): Unit = {
    ok(client, "DROP TABLE IF EXISTS cort_r_t")
    ok(client, "CREATE TABLE cort_r_t (id KEYWORD, n INT, PRIMARY KEY (id))")
    ok(client, "INSERT INTO cort_r_t (id, n) VALUES ('old', 0)")
    user.invalidateSchema("cort_r_t")
    ids("cort_r_t") shouldBe Seq("old")
    ()
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    blockUntil("licence active", 60, 1000) { () =>
      Try(raw("GET", "/_license")._2.toString.contains("\"active\"")).getOrElse(false)
    }
    raw(
      "PUT",
      "/_security/role/cort_writer",
      """{"cluster":["monitor","manage_ingest_pipelines"],
        |"indices":[{"names":["cort_r_*"],
        |"privileges":["read","write","create_index","delete_index","view_index_metadata"]}]}""".stripMargin
    )._1 shouldBe 200
    val source = """{"names":["cort_r_src"],"privileges":["read","view_index_metadata"]}"""
    Seq(
      narrow -> """{"names":["cort_r_t","cort_r_al"],"privileges":["all"]}""",
      noCreate -> """{"names":["cort_r_t"],"privileges":["read","write","delete_index","view_index_metadata"]}""",
      noWrite -> """{"names":["cort_r_t"],"privileges":["read","create_index","delete_index","view_index_metadata"]}""",
      indexer -> """{"names":["cort_r_*"],"privileges":["read","index","create_index","delete_index","view_index_metadata"]}"""
    ).foreach { case ((role, _), rights) =>
      raw(
        "PUT",
        s"/_security/role/$role",
        s"""{"cluster":["monitor","manage_ingest_pipelines"],"indices":[$rights,$source]}"""
      )._1 shouldBe 200
    }
    Seq(writer, narrow, noCreate, noWrite, indexer).foreach { case (name, password) =>
      raw(
        "PUT",
        s"/_security/user/$name",
        s"""{"password":"$password","roles":["$name"]}"""
      )._1 shouldBe 200
    }
    ok(client, "CREATE TABLE cort_r_src (id KEYWORD, n INT, PRIMARY KEY (id))")
    ok(
      client,
      rows.zipWithIndex
        .map { case (id, i) => s"('$id', $i)" }
        .mkString("INSERT INTO cort_r_src (id, n) VALUES ", ", ", "")
    )
    ids("cort_r_src") shouldBe rows
  }

  override def afterAll(): Unit = {
    Seq("cort_r_t", "cort_r_src").foreach(index => Try(raw("DELETE", s"/$index")))
    super.afterAll()
  }

  "A user without the manage privilege" should "not change a setting" in {
    table()
    withClue("the control of the cells below: ") {
      user.executeUpdateSettings("cort_r_t", IndexMigration.Hidden) match {
        case ElasticFailure(error) => error.statusCode shouldBe Some(403)
        case other                 => fail(s"expected a 403, got $other")
      }
    }
  }

  it should "replace a table by its new rows" in {
    table()
    ok(user, "CREATE OR REPLACE TABLE cort_r_t AS SELECT id, n FROM cort_r_src") shouldBe
    DmlResult(inserted = rows.size.toLong)
    ids("cort_r_t") shouldBe rows
    leftovers() shouldBe empty
    withClue("its pipeline is attached: ") {
      ok(user, "INSERT INTO cort_r_t (id, n) VALUES ('new', 1)")
      ids("cort_r_t") should contain("new")
    }
  }

  it should "replace a table by a pattern that would read the temporary index" in {
    table()
    ok(user, "CREATE OR REPLACE TABLE cort_r_t AS SELECT id, n FROM cort_r_*,-cort_r_t") shouldBe
    DmlResult(inserted = rows.size.toLong)
    // several tables have no key in common: each row is there once, under an id of its own
    hits("cort_r_t").map(_.path("_source").path("id").asText()).sorted shouldBe rows
    leftovers() shouldBe empty
  }

  it should "replace a table by a definition" in {
    table()
    ok(user, "CREATE OR REPLACE TABLE cort_r_t (id KEYWORD, w INT, PRIMARY KEY (id))") shouldBe
    DdlResult(true)
    ids("cort_r_t") shouldBe empty
    leftovers() shouldBe empty
  }

  "A user who may index documents, not copy them" should "replace a table" in {
    table()
    val user = clientOf(indexer)
    ok(user, "CREATE OR REPLACE TABLE cort_r_t AS SELECT id, n FROM cort_r_src") shouldBe
    DmlResult(inserted = rows.size.toLong)
    ids("cort_r_t") shouldBe rows
    leftovers() shouldBe empty
  }

  /** The error of a statement that must leave the table as it was. */
  private def refused(user: (String, String), sql: String): String = {
    table()
    raw("PUT", "/cort_r_t/_alias/cort_r_al")._1 shouldBe 200
    val message = Await.result(clientOf(user).run(sql), 120.seconds) match {
      case ElasticFailure(error) => error.message
      case ElasticSuccess(other) => fail(s"[$sql] expected a refusal, got $other")
    }
    ids("cort_r_t") shouldBe Seq("old")
    leftovers() shouldBe empty
    message
  }

  "A table its user could not create or write again" should "not be deleted" in {
    val fromSource = "CREATE OR REPLACE TABLE cort_r_t AS SELECT id, n FROM cort_r_src"
    refused(noCreate, fromSource) should endWith("Index 'cort_r_t' is unchanged.")
    refused(noCreate, "CREATE OR REPLACE TABLE cort_r_t (id KEYWORD)") should
    endWith("Index 'cort_r_t' is unchanged.")
    refused(noWrite, fromSource) should endWith("Index 'cort_r_t' is unchanged.")
  }

  "A table its statement reads through an alias" should "not be deleted for a user limited to it" in {
    refused(narrow, "CREATE OR REPLACE TABLE cort_r_t AS SELECT id, n FROM cort_r_al") should
    startWith("CREATE TABLE cort_r_t cannot select from itself: ")
  }

  "A user whose role names the table alone" should "replace it" in {
    table()
    ok(narrowUser, "CREATE OR REPLACE TABLE cort_r_t AS SELECT id, n FROM cort_r_src") shouldBe
    DmlResult(inserted = rows.size.toLong)
    ids("cort_r_t") shouldBe rows
    leftovers() shouldBe empty

    ok(
      narrowUser,
      "CREATE OR REPLACE TABLE cort_r_t (id KEYWORD, w INT, PRIMARY KEY (id))"
    ) shouldBe DdlResult(true)
    ids("cort_r_t") shouldBe empty
    leftovers() shouldBe empty
  }
}
