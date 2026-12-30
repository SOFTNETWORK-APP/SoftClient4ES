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
import app.softnetwork.elastic.client.IndexCluster._
import app.softnetwork.elastic.client.result._
import com.fasterxml.jackson.databind.JsonNode
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.concurrent.Await
import scala.concurrent.duration._

/** `ALTER TABLE ... SET SETTING index.x`, Docker-free, on [[IndexCluster]]:
  *   - a setting that can be changed in place is, alone, and the table keeps it when a later ALTER
  *     copies it to a new index. The prefix was kept in the table: nothing was changed, and that
  *     later ALTER sent `index.index.x`, which Elasticsearch refuses;
  *   - one that needs a new index, or beside a change that does, is given to that index. It was
  *     left out, the statement answering a success.
  */
class AlterTableSettingSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll {

  implicit private val system: ActorSystem = ActorSystem("alter-table-setting")

  override def afterAll(): Unit = {
    Await.result(system.terminate(), 10.seconds)
    super.afterAll()
  }

  /** Refuses what Elasticsearch does: an update that names a setting it generates, or one an index
    * is created with for good (the number of shards, its sort); an unknown setting of a create, and
    * an unknown codec.
    */
  private class Cluster extends IndexCluster() {
    private def refused(key: String): ElasticResult[Boolean] =
      ElasticFailure(ElasticError(s"unknown setting [index.$key]", statusCode = Some(400)))

    override private[client] def executeUpdateSettings(
      index: String,
      settings: String
    ): ElasticResult[Boolean] =
      ("number_of_shards" +: "sort" +: "index" +: refusedKeys)
        .find(mapper.readTree(settings).path("index").has(_))
        .fold(super.executeUpdateSettings(index, settings))(refused)

    override private[client] def executeCreateIndex(
      index: String,
      settings: String,
      mappings: Option[String],
      aliases: Seq[app.softnetwork.elastic.sql.schema.TableAlias]
    ): ElasticResult[Boolean] = {
      val declared = mapper.readTree(settings).path("index")
      if (declared.has("index")) refused("index")
      else if (declared.path("codec").asText("") == "nope")
        ElasticFailure(ElasticError("unknown value for [index.codec]", statusCode = Some(400)))
      else super.executeCreateIndex(index, settings, mappings, aliases)
    }
  }

  private def cluster(): Cluster = {
    val c = new Cluster
    c.stage(
      "t",
      """{"properties":{"id":{"type":"keyword"}}}""",
      """{"number_of_shards":"1","number_of_replicas":"0"}""",
      Nil,
      Seq("1" -> """{"id":"1"}""")
    )
    c
  }

  private def ok(c: Cluster, sql: String): QueryResult =
    Await.result(c.run(sql), 10.seconds) match {
      case ElasticSuccess(result) => result
      case ElasticFailure(error)  => fail(s"[$sql] ${error.message}")
    }

  private def updates(c: Cluster): List[String] =
    c.calls.toList.filter(_.startsWith("updateSettings("))

  "ALTER TABLE ... SET SETTING index.x" should "change the setting alone, in place" in {
    Seq("index.refresh_interval", "refresh_interval").foreach { name =>
      withClue(s"[$name] ") {
        val c = cluster()
        val uuid = c.indices("t").uuid
        ok(c, s"ALTER TABLE t SET SETTING $name = '7s'") shouldBe DdlResult(true)
        updates(c) shouldBe List("""updateSettings(t, {"index":{"refresh_interval":"7s"}})""")
        c.indices("t").uuid shouldBe uuid
        c.indices("t").settings.path("refresh_interval").asText() shouldBe "7s"
      }
    }
  }

  it should "leave a table another ALTER can copy to a new index, the setting kept" in {
    val c = cluster()
    ok(c, "ALTER TABLE t SET SETTING index.refresh_interval = '7s'")
    val uuid = c.indices("t").uuid
    ok(c, "ALTER TABLE t ADD COLUMN w INT") shouldBe DdlResult(true)
    withClue("the control, a new index: ") { c.indices("t").uuid should not be uuid }
    c.indices("t").settings.path("refresh_interval").asText() shouldBe "7s"
    c.indices("t").docs.keySet.toSet shouldBe Set("1")
  }

  it should "be said as a table declares it by SHOW CREATE TABLE" in {
    val c = cluster()
    ok(c, "ALTER TABLE t SET SETTING index.refresh_interval = '7s'")
    ok(c, "SHOW CREATE TABLE t") match {
      case SQLResult(sql) =>
        sql should include("refresh_interval = ")
        sql should not include "index = ("
      case other => fail(s"$other")
    }
  }

  private def setting(c: Cluster, path: String*): String =
    path.foldLeft[JsonNode](c.indices("t").settings)(_.path(_)).asText("")

  "A setting an index is created with" should "be given to a new one, alone or beside a column" in {
    Seq(
      "SET SETTING index.codec = 'best_compression'",
      "SET SETTING codec = 'best_compression'",
      "(ADD COLUMN w INT, SET SETTING index.codec = 'best_compression')",
      "(SET SETTING index.codec = 'best_compression', ADD COLUMN w INT)"
    ).foreach { changes =>
      withClue(s"[$changes] ") {
        val c = cluster()
        val uuid = c.indices("t").uuid
        ok(c, s"ALTER TABLE t $changes") shouldBe DdlResult(true)
        c.indices("t").uuid should not be uuid
        setting(c, "codec") shouldBe "best_compression"
        setting(c, "number_of_shards") shouldBe "1"
        c.indices("t").mapping.path("properties").has("w") shouldBe changes.contains("COLUMN")
        c.indices("t").docs.keySet.toSet shouldBe Set("1")
        c.indices.keySet.toSet shouldBe Set("t")
      }
    }
  }

  /** The pipeline of the table is attached once its documents are copied: by an update of that
    * setting alone, for Elasticsearch refuses the others then.
    */
  it should "not be sent again once the documents are copied" in {
    val c = cluster()
    ok(
      c,
      "ALTER TABLE t (ADD COLUMN w INT DEFAULT 1, SET SETTING index.sort.field = 'id', " +
      "SET SETTING index.refresh_interval = '7s', SET SETTING index.number_of_shards = 2)"
    ) shouldBe DdlResult(true)
    updates(c) shouldBe List(
      """updateSettings(t, {"index":{"default_pipeline":"t_ddl_default_pipeline"}})"""
    )
    setting(c, "sort", "field") shouldBe "id"
    setting(c, "refresh_interval") shouldBe "7s"
    setting(c, "number_of_shards") shouldBe "2"
    setting(c, "default_pipeline") shouldBe "t_ddl_default_pipeline"
  }

  /** A temporary index created `read_only` would take no document, and could not be deleted. */
  it should "be left out when it forbids the copy, the rest being applied" in {
    val c = cluster()
    ok(
      c,
      "ALTER TABLE t (ADD COLUMN w INT, SET SETTING index.blocks.read_only = true, " +
      "SET SETTING index.codec = 'best_compression')"
    ) shouldBe DdlResult(true)
    c.indices("t").settings.has("blocks") shouldBe false
    setting(c, "codec") shouldBe "best_compression"
    c.indices("t").mapping.path("properties").has("w") shouldBe true
    c.indices("t").docs.keySet.toSet shouldBe Set("1")
    c.indices.keySet.toSet shouldBe Set("t")
  }

  it should "leave the table as it was when Elasticsearch refuses it" in {
    Seq(
      "SET SETTING index.codec = 'nope'",
      "(ADD COLUMN w INT DEFAULT 1, SET SETTING index.codec = 'nope')"
    ).foreach { changes =>
      withClue(s"[$changes] ") {
        val c = cluster()
        val uuid = c.indices("t").uuid
        Await.result(c.run(s"ALTER TABLE t $changes"), 10.seconds) match {
          case ElasticFailure(error) =>
            error.message shouldBe "unknown value for [index.codec]. Index 't' is unchanged."
            error.statusCode shouldBe Some(400)
          case other => fail(s"expected a failure, got $other")
        }
        c.indices("t").uuid shouldBe uuid
        setting(c, "codec") shouldBe ""
        c.indices.keySet.toSet shouldBe Set("t")
      }
    }
  }

  it should "be dropped with the index that had it" in {
    val c = cluster()
    ok(c, "ALTER TABLE t SET SETTING index.codec = 'best_compression'")
    val uuid = c.indices("t").uuid
    ok(c, "ALTER TABLE t DROP SETTING index.codec") shouldBe DdlResult(true)
    c.indices("t").uuid should not be uuid
    c.indices("t").settings.has("codec") shouldBe false
    c.indices("t").docs.keySet.toSet shouldBe Set("1")
  }

  "ALTER TABLE ... DROP SETTING index.x" should "reset the setting" in {
    val c = cluster()
    ok(c, "ALTER TABLE t SET SETTING index.refresh_interval = '7s'")
    ok(c, "ALTER TABLE t DROP SETTING index.refresh_interval") shouldBe DdlResult(true)
    updates(c).last shouldBe """updateSettings(t, {"index":{"refresh_interval":null}})"""
  }
}
