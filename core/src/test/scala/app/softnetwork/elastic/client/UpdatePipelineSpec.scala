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
import app.softnetwork.elastic.client.result.{
  ElasticError,
  ElasticFailure,
  ElasticResult,
  ElasticSuccess
}
import app.softnetwork.elastic.licensing.LogbackCapture
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.CreateTable
import ch.qos.logback.classic.Level
import com.fasterxml.jackson.databind.JsonNode
import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.collection.mutable
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

/** The pipeline an UPDATE is sent with, and the requests it takes to build it ([[IndexCluster]],
  * Docker-free).
  */
class UpdatePipelineSpec
    extends AnyFlatSpec
    with Matchers
    with ScalaFutures
    with BeforeAndAfterAll {

  implicit private val system: ActorSystem = ActorSystem("update-pipeline")
  override implicit val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = scaled(10.seconds))

  override def afterAll(): Unit = {
    system.terminate()
    super.afterAll()
  }

  /** The cluster holding the tables `ddls` declare, each inserted through its own pipeline, which
    * keeps the pipeline of each UPDATE. Several tables are the indices of the alias `t_all`.
    */
  private class Cluster(ddls: Seq[String], readable: Boolean = true) extends IndexCluster() {
    def this(ddl: String) = this(Seq(ddl))

    val sent: mutable.ListBuffer[String] = mutable.ListBuffer()

    ddls.foreach { ddl =>
      Parser(ddl) match {
        case Right(ct: CreateTable) =>
          val table = ct.schema.setDefaultPipelineName(pipelineOf(ct.schema.name))
          live(pipelineOf(table.name)) = table.defaultPipeline.json
          stage(
            table.name,
            mapper.writeValueAsString(table.indexMappings),
            mapper.writeValueAsString(table.indexSettings.path("index")),
            Nil,
            Seq("1" -> """{"id":1,"n":1}""")
          )
        case other => fail(s"[$ddl] $other")
      }
    }

    override private[client] def executeGetIndex(index: String): ElasticResult[Option[String]] =
      if (!readable)
        ElasticFailure(ElasticError("no right to read the mapping", statusCode = Some(403)))
      else if (index == "t_all") {
        val members = mapper.createObjectNode()
        indices.keys.foreach { name =>
          super.executeGetIndex(name).toOption.flatten.foreach { json =>
            members.set[JsonNode](name, mapper.readTree(json).path(name))
          }
        }
        ElasticSuccess(Some(mapper.writeValueAsString(members)))
      } else super.executeGetIndex(index)

    override private[client] def executeIndexExists(index: String): ElasticResult[Boolean] =
      if (index == "t_all") ElasticSuccess(true) else super.executeIndexExists(index)

    override private[client] def executeUpdateByQuery(
      index: String,
      query: String,
      pipelineId: Option[String],
      refresh: Boolean
    ): ElasticResult[Long] = {
      sent += pipelineId.flatMap(live.get).getOrElse("-")
      ElasticSuccess(1L)
    }

    def sends(sql: String): Unit =
      withClue(s"[$sql] ")(run(sql).futureValue.isSuccess shouldBe true)

    /** The processors of the last UPDATE's pipeline, as they were sent. */
    def processors: Seq[String] =
      mapper
        .readTree(sent.last)
        .path("processors")
        .elements()
        .asScala
        .map(p => mapper.writeValueAsString(p))
        .toList

    def reads: Int = calls.count(_ == "getIndex(t)")

    /** The reads of the pipelines the rows are inserted through. */
    def pipelineReads: Int = calls.count(c => live.keys.exists(name => c == s"getPipeline($name)"))
  }

  private def pipelineOf(table: String): String = s"${table}_ddl_default_pipeline"

  /** `sql` run over `c`, and the WARNs that name computed columns. */
  private def warned(c: Cluster, sql: String): Seq[String] =
    LogbackCapture
      .capture("app.softnetwork.elastic", Level.WARN)(c.sends(sql))
      ._2
      .filter(e => e.level == "WARN" && e.message.contains("does not compute again"))
      .map(_.message)

  private val set =
    """{"set":{"description":"n SET VALUE 9","field":"n","ignore_failure":true,"value":9}}"""

  private def columns(processors: Seq[String]): Seq[(String, String)] =
    processors.map { p =>
      val node = mapper.readTree(p)
      val kind = node.fieldNames().next()
      val source = node.path(kind).path("source").asText("")
      kind -> (if (kind == "script") source.replaceAll("(?s).*ctx\\.(\\w+) = .*", "$1")
               else node.path(kind).path("field").asText())
    }

  "an UPDATE of a table without a computed column" should "send the bytes it sent before" in {
    val c = new Cluster("CREATE TABLE t (id INT, n INT, k KEYWORD DEFAULT 'none')")
    Seq("UPDATE t SET n = 9", "UPDATE t SET n = 9 WHERE id = 1").foreach { sql =>
      c.sends(sql)
      c.processors shouldBe Seq(set)
    }
    c.pipelineReads shouldBe 0
  }

  "an UPDATE of a table with computed columns" should "send their scripts after its SET" in {
    val c = new Cluster(
      "CREATE TABLE t (id INT, n INT, n2 INT SCRIPT AS (n * 2), a3 INT SCRIPT AS (n2 + 1))"
    )
    Seq("UPDATE t SET n = 9", "UPDATE t SET n = 9 WHERE id = 1").foreach { sql =>
      c.sends(sql)
      c.processors.head shouldBe set
      columns(c.processors.tail) shouldBe
      Seq("remove" -> "n2", "script" -> "n2", "remove" -> "a3", "script" -> "a3")
    }
    // with or without a WHERE, one read of the mapping for both
    c.reads shouldBe 1
    // and one of the pipeline each
    c.pipelineReads shouldBe 2
    // none for a SET that changes no computed column
    c.sends("UPDATE t SET id = 2")
    c.pipelineReads shouldBe 2
  }

  it should "send the processors of the live pipeline as Elasticsearch returned them" in {
    val c = new Cluster("CREATE TABLE t (k KEYWORD, u KEYWORD SCRIPT AS (UPPER(k)) DEFAULT 'none')")
    // changed by another client, in the pipeline alone
    val name = pipelineOf("t")
    c.live(name) = c
      .live(name)
      .replace("toUpperCase", "toLowerCase")
      .replace("\"ignore_failure\":true", "\"ignore_failure\":false")
    val stored = mapper
      .readTree(c.live(name))
      .path("processors")
      .elements()
      .asScala
      .toList
      // `t_id`, the key of a table that declares none, reads no column
      .filterNot(_.at("/set/field").asText() == "t_id")
    c.sends("UPDATE t SET k = 'x'")
    // the DEFAULT keeps its condition, which holds it to a missing value
    c.processors.takeRight(2) shouldBe stored.map(p => mapper.writeValueAsString(p))
    c.processors.takeRight(2).head should include("toLowerCase")
    c.processors.last should include("ctx.u == null")
  }

  it should "leave a column its pipeline no longer computes, and say so" in {
    val c = new Cluster("CREATE TABLE t (id INT, n INT, n2 INT SCRIPT AS (n * 2))")
    c.live(pipelineOf("t")) = """{"processors":[]}"""
    val warnings = warned(c, "UPDATE t SET n = 9")
    c.processors shouldBe Seq(set)
    warnings should have size 1
    warnings.head should include("'n2'")
    // nor does a pipeline that cannot be read refuse the statement
    c.live.remove(pipelineOf("t"))
    warned(c, "UPDATE t SET n = 9") should have size 1
    c.processors shouldBe Seq(set)
  }

  it should "name the columns that read each other, which it leaves" in {
    val c = new Cluster(
      "CREATE TABLE t (id INT, n INT, x INT SCRIPT AS (y + n), y INT SCRIPT AS (x + n))"
    )
    val warnings = warned(c, "UPDATE t SET n = 9")
    c.processors shouldBe Seq(set)
    warnings should have size 1
    warnings.head should include(
      "'x' (it and 'y' read each other), 'y' (it and 'x' read each other)"
    )
  }

  "an UPDATE through an alias" should "compute what its indices compute alike, and name the rest" in {
    val c = new Cluster(
      Seq(
        "CREATE TABLE t1 (id INT, n INT, a INT SCRIPT AS (n + 1))",
        "CREATE TABLE t2 (id INT, n INT, a INT SCRIPT AS (n + 1), n2 INT SCRIPT AS (n * 2))"
      )
    )
    val warnings = warned(c, "UPDATE t_all SET n = 9")
    columns(c.processors.tail) shouldBe Seq("remove" -> "a", "script" -> "a")
    warnings should have size 1
    warnings.head should include("'n2'")
    warnings.head should not include "'a'"
    // one read per pipeline
    c.pipelineReads shouldBe 2
  }

  "an UPDATE of a table whose mapping cannot be read" should "send its SET, and say what it leaves" in {
    val c = new Cluster(
      Seq("CREATE TABLE t (id INT, n INT, n2 INT SCRIPT AS (n * 2))"),
      readable = false
    )
    val (_, events) = LogbackCapture.capture("app.softnetwork.elastic", Level.WARN) {
      c.sends("UPDATE t SET n = 9")
    }
    c.processors shouldBe Seq(set)
    withClue(s"captured: $events ") {
      events.count(e =>
        e.level == "WARN" && e.message.contains("'t'") && e.message.contains("computed columns")
      ) shouldBe 1
    }
  }
}
