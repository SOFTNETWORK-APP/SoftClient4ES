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

package app.softnetwork.elastic.sql

import app.softnetwork.elastic.sql.`type`.SQLTypes
import app.softnetwork.elastic.sql.bridge._
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.SingleSearch
import app.softnetwork.elastic.sql.schema.{Column, Table => SchemaTable}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.ZonedDateTime

/** TF-2a (D8, AC7, RENDER) -- the base request of a window-enriched statement whose computed item
  * takes a partition column's name (E1, E2) carries that item as the script field it is, its
  * `_source` the plain columns only: the request `SingleSearch.withoutWindows` renders to before
  * core adds the partition keys (`WindowJoin.baseRequest`), byte for byte.
  */
class WithoutWindowsRenderSpec extends AnyFlatSpec with Matchers {

  implicit def timestamp: Long = ZonedDateTime.parse("2025-12-31T00:00:00Z").toInstant.toEpochMilli

  private val table = SchemaTable(
    "tf2_w",
    columns = List(
      Column("id", SQLTypes.Keyword),
      Column("n", SQLTypes.Int),
      Column("x", SQLTypes.Double),
      Column("pz", SQLTypes.Keyword),
      Column("pk", SQLTypes.Keyword),
      Column("g", SQLTypes.Keyword),
      Column("d", SQLTypes.Date)
    )
  )

  private def base(sql: String): String = Parser(sql) match {
    case Right(s: SingleSearch) =>
      requestToElasticSearchRequest(s.update(Some(table)).withoutWindows).query
    case other => fail(s"[$sql] expected a SingleSearch, got $other")
  }

  "the base request of E1" should "carry the computed item as a script field" in {
    base(
      "SELECT id, n, CONCAT(pz, '') AS pz, SUM(n) OVER (PARTITION BY pz) AS s FROM tf2_w " +
      "WHERE id NOT IN ('w5', 'w6')"
    ) shouldBe
    """{"query":{"bool":{"filter":[{"bool":{"must_not":[{"terms":{"id":["w5","w6"]}}],"filter":[{"exists":{"field":"id"}}]}}]}},"script_fields":{"pz":{"script":{"lang":"painless","source":"def param1 = (doc['pz'].size() == 0 ? null : doc['pz'].value); ((param1 == null ? \"\" : String.valueOf(param1)) + \"\")"}}},"_source":{"includes":["id","n"]}}"""
  }

  "the base request of E2" should "carry the computed item as a script field" in {
    base(
      "SELECT id, n, UPPER(pk) AS pz, SUM(n) OVER (PARTITION BY pz) AS s FROM tf2_w " +
      "WHERE id NOT IN ('w5', 'w6')"
    ) shouldBe
    """{"query":{"bool":{"filter":[{"bool":{"must_not":[{"terms":{"id":["w5","w6"]}}],"filter":[{"exists":{"field":"id"}}]}}]}},"script_fields":{"pz":{"script":{"lang":"painless","source":"def param1 = (doc['pk'].size() == 0 ? null : doc['pk'].value); (param1 == null) ? null : param1.toUpperCase()"}}},"_source":{"includes":["id","n"]}}"""
  }
}
