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

package app.softnetwork.elastic.sql.schema

import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.{AlterTable, CreateTable}
import com.fasterxml.jackson.databind.JsonNode
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** A statement names an index setting with or without its `index.` prefix, a table holds it without
  * ([[withSetting]]): what it sends to Elasticsearch is already inside the `index` object.
  */
class IndexSettingNameSpec extends AnyFlatSpec with Matchers {

  private def created(options: String): Table =
    Parser(s"CREATE TABLE t (id KEYWORD) OPTIONS (settings = ($options))") match {
      case Right(create: CreateTable) => create.schema
      case other                      => fail(s"[$options] expected a CREATE TABLE, got $other")
    }

  private def altered(table: Table, statement: String): Table =
    Parser(s"ALTER TABLE t $statement") match {
      case Right(alter: AlterTable) => table.merge(alter.statements)
      case other                    => fail(s"[$statement] expected an ALTER TABLE, got $other")
    }

  private def sent(table: Table): JsonNode =
    mapper.readTree(mapper.writeValueAsString(table.indexSettings))

  private def json(text: String): JsonNode = mapper.readTree(text)

  "CREATE TABLE ... OPTIONS (settings)" should "read one setting under each of its names" in {
    Seq(
      "refresh_interval = '1s'",
      "index.refresh_interval = '1s'",
      "'index.refresh_interval' = '1s'",
      "'index' = (refresh_interval = '1s')"
    ).foreach { options =>
      withClue(s"[$options] ") {
        val table = created(options)
        sent(table) shouldBe
        json("""{"index":{"refresh_interval":"1s"}}""")
        table.sql should not include "index"
      }
    }
    sent(
      created("codec = 'best_compression', index.routing.allocation.require.box = 'hot'")
    ) shouldBe
    json(
      """{"index":{"codec":"best_compression","routing":{"allocation":{"require":{"box":"hot"}}}}}"""
    )
  }

  "ALTER TABLE ... SET SETTING" should "set one setting under each of its names" in {
    val table = created("refresh_interval = '1s', number_of_replicas = 0")
    Seq(
      "SET SETTING refresh_interval = '7s'",
      "SET SETTING index.refresh_interval = '7s'",
      "SET SETTING 'index' = (refresh_interval = '7s')"
    ).foreach { statement =>
      withClue(s"[$statement] ") {
        val changed = altered(table, statement)
        sent(changed) shouldBe
        json("""{"index":{"refresh_interval":"7s","number_of_replicas":0}}""")
        val diff = table.diff(changed)
        diff.settings.map(_.stmt.sql.takeWhile(_ != '=').trim) shouldBe List(
          "SET SETTING refresh_interval"
        )
        withClue("changed in place: ") { diff.safety shouldBe Safe }
      }
    }
  }

  "ALTER TABLE ... DROP SETTING" should "drop one setting under each of its names" in {
    val table = created("refresh_interval = '1s', number_of_replicas = 0")
    Seq("DROP SETTING refresh_interval", "DROP SETTING index.refresh_interval").foreach {
      statement =>
        withClue(s"[$statement] ") {
          val changed = altered(table, statement)
          sent(changed) shouldBe
          json("""{"index":{"number_of_replicas":0}}""")
          table.diff(changed).settings shouldBe List(SettingRemoved("refresh_interval"))
        }
    }
  }
}
