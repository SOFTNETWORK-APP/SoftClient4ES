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

package app.softnetwork.elastic.sql.query

import app.softnetwork.elastic.sql.parser.Parser
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** What a `CREATE TABLE` says of the options no table reads ([[CreateTable.warnings]]): their names
  * and the form in which they are applied. That form is parsed here, and read by the table.
  */
class CreateTableOptionsSpec extends AnyFlatSpec with Matchers {

  private def create(sql: String): CreateTable = Parser(sql) match {
    case Right(create: CreateTable) => create
    case other                      => fail(s"[$sql] expected a CREATE TABLE, got $other")
  }

  private def table(options: String): CreateTable =
    create(s"CREATE TABLE t (id INT) OPTIONS ($options)")

  private val columns = "CREATE TABLE t (id INT)"

  "A CREATE TABLE whose options are all read" should "say nothing" in {
    Seq(
      columns,
      s"$columns OPTIONS ()",
      s"$columns OPTIONS (settings = (number_of_shards = 2, number_of_replicas = 0))",
      s"$columns OPTIONS (settings = (index.refresh_interval = '5s', index = (codec = 'default')))",
      s"$columns OPTIONS (mappings = (dynamic = false))",
      s"$columns OPTIONS (aliases = (recent = (routing = 'r')))",
      "CREATE TABLE t AS SELECT id FROM src"
    ).foreach(sql => withClue(s"[$sql] ") { create(sql).warnings shouldBe Nil })
  }

  it should "say nothing of what SHOW CREATE TABLE writes" in {
    val sql = create(
      "CREATE TABLE t (id INT, d DATE, n INT DEFAULT 1, PRIMARY KEY (id)) PARTITION BY d (MONTH) " +
      "OPTIONS (mappings = (dynamic = false), settings = (number_of_shards = 2), " +
      "aliases = (recent = (routing = 'r')))"
    ).schema.sql
    withClue(s"[$sql] ") { create(sql).warnings shouldBe Nil }
  }

  // (the options, the warning, the form it gives)
  private val ignored: Seq[(String, String, String)] = Seq(
    (
      "number_of_shards = 2",
      "Option number_of_shards was ignored. Write it as OPTIONS ",
      "(settings = (number_of_shards = 2))"
    ),
    (
      "number_of_shards = 1, number_of_replicas = 0",
      "Options number_of_shards, number_of_replicas were ignored. Write them as OPTIONS ",
      "(settings = (number_of_shards = 1, number_of_replicas = 0))"
    ),
    // beside an option that is read
    (
      "settings = (number_of_shards = 2), refresh_interval = '5s'",
      "Option refresh_interval was ignored. Write it as OPTIONS ",
      """(settings = (refresh_interval = "5s"))"""
    ),
    // the other spellings of a setting
    (
      "index.number_of_shards = 2",
      "Option index.number_of_shards was ignored. Write it as OPTIONS ",
      "(settings = (number_of_shards = 2))"
    ),
    (
      "index = (number_of_shards = 2)",
      "Option index was ignored. Write it as OPTIONS ",
      "(settings = (number_of_shards = 2))"
    ),
    // a parameter of the mapping, which Elasticsearch refuses as a setting
    (
      "dynamic = false, number_of_shards = 2",
      "Options dynamic, number_of_shards were ignored. Write them as OPTIONS ",
      "(mappings = (dynamic = false), settings = (number_of_shards = 2))"
    ),
    // an entry in another case
    (
      "SETTINGS = (number_of_shards = 2)",
      "Option SETTINGS was ignored. Write it as OPTIONS ",
      "(settings = (number_of_shards = 2))"
    )
  )

  "An option no table reads" should "be named, with the form that is" in {
    ignored.foreach { case (options, warning, form) =>
      withClue(s"[$options] ") { table(options).warnings shouldBe Seq(warning + form) }
    }
  }

  /** Elasticsearch refuses a setting it does not have. */
  it should "be said to be a setting only when it is known as one" in {
    table("owner = 'ops'").warnings shouldBe Seq(
      "Option owner was ignored. Write it as OPTIONS (settings = (owner = \"ops\")) if it is an " +
      "index setting"
    )
    table("owner = 'ops', number_of_shards = 2").warnings shouldBe Seq(
      "Options owner, number_of_shards were ignored. Write them as OPTIONS " +
      "(settings = (owner = \"ops\", number_of_shards = 2)) if owner is an index setting"
    )
    table("owner = 'ops', team = 'bi'").warnings shouldBe Seq(
      "Options owner, team were ignored. Write them as OPTIONS " +
      "(settings = (owner = \"ops\", team = \"bi\")) if owner, team are index settings"
    )
    table("final_pipeline = 'last'").warnings shouldBe Seq(
      "Option final_pipeline was ignored. Write it as OPTIONS (settings = (final_pipeline = " +
      "\"last\"))"
    )
  }

  it should "be read in that form" in {
    ignored.foreach { case (options, _, form) =>
      withClue(s"[$form] ") {
        val written = create(s"$columns OPTIONS $form")
        written.warnings shouldBe Nil
        val read = written.schema
        // as the table holds it, not as the statement wrote it
        val settings = read.indexSettings.path("index")
        settings.has("number_of_shards") shouldBe form.contains("number_of_shards")
        settings.has("refresh_interval") shouldBe form.contains("refresh_interval")
        read.indexMappings.has("dynamic") shouldBe form.contains("dynamic")
        withClue("the control, the option as it was written: ") {
          val before = table(options).schema
          before.indexMappings.has("dynamic") shouldBe false
          before.indexSettings.path("index").has("refresh_interval") shouldBe false
        }
      }
    }
  }

  /** In `settings`, it is refused when it names a pipeline that exists. */
  "A default_pipeline no table reads" should "be answered by the way to add a processor" in {
    def toAdd(pipeline: String): String =
      "Option default_pipeline was ignored: t runs its own pipeline. Use ALTER PIPELINE " +
      s"$pipeline ADD PROCESSOR to add your processors to it"
    Seq(
      "default_pipeline = 'mine'",
      "index.default_pipeline = 'mine'",
      "index = (default_pipeline = 'mine')",
      "SETTINGS = (default_pipeline = 'mine')"
    ).foreach { options =>
      withClue(s"[$options] ") {
        table(options).warnings shouldBe Seq(toAdd("t_ddl_default_pipeline"))
      }
    }
    table("number_of_shards = 2, default_pipeline = 'mine'").warnings shouldBe Seq(
      "Option number_of_shards was ignored. Write it as OPTIONS " +
      "(settings = (number_of_shards = 2))",
      toAdd("t_ddl_default_pipeline")
    )
    // the name its settings give the table's own
    table("settings = (default_pipeline = 'fresh'), default_pipeline = 'mine'").warnings shouldBe
    Seq(toAdd("fresh"))
  }
}
