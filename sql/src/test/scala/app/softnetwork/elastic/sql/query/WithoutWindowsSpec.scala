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
import app.softnetwork.elastic.sql.schema.{Table => Schema}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** TF-2a (D8, AC7) -- `SingleSearch.withoutWindows`, the base query of a window-enriched statement:
  * a kept item carries no window bucket attachment, so a computed item named as a partition column
  * is sent as the script field it is (G6), never read as that column's `_source` value.
  */
class WithoutWindowsSpec extends AnyFlatSpec with Matchers {

  private val table: Schema = Parser(
    "CREATE TABLE tf2_w (id KEYWORD, n INT, x DOUBLE, pz KEYWORD, pk KEYWORD, g KEYWORD, d DATE, " +
    "PRIMARY KEY (id))"
  ) match {
    case Right(ct: CreateTable) => ct.schema
    case other                  => fail(s"expected a CreateTable, got $other")
  }

  private def statement(sql: String): SingleSearch = Parser(sql) match {
    case Right(s: SingleSearch) => s.update(Some(table))
    case other                  => fail(s"[$sql] expected a SingleSearch, got $other")
  }

  private val shapes: Seq[(String, String)] = Seq(
    "A1" -> "SELECT id, n, pz, SUM(n) OVER (PARTITION BY pz) AS s FROM tf2_w WHERE pz IS NOT NULL",
    "B1" -> "SELECT id, n, SUM(n) OVER (PARTITION BY pz) AS s FROM tf2_w WHERE pz IS NOT NULL",
    "B3" -> ("SELECT id, n, pz, SUM(n) OVER (PARTITION BY pz) AS s, SUM(n) OVER (PARTITION BY pk) " +
    "AS s2 FROM tf2_w WHERE pz IS NOT NULL"),
    "E1" -> ("SELECT id, n, CONCAT(pz, '') AS pz, SUM(n) OVER (PARTITION BY pz) AS s FROM tf2_w " +
    "WHERE id NOT IN ('w5', 'w6')"),
    "E2" -> ("SELECT id, n, UPPER(pk) AS pz, SUM(n) OVER (PARTITION BY pz) AS s FROM tf2_w " +
    "WHERE id NOT IN ('w5', 'w6')"),
    "E2b" -> ("SELECT id, n, UPPER(pk) AS pz, SUM(n) OVER (PARTITION BY UPPER(pk)) AS s FROM tf2_w " +
    "WHERE id NOT IN ('w5', 'w6')"),
    "E8" -> ("SELECT id, n, CONCAT(pz, '') AS pz, SUM(n) OVER (PARTITION BY pz) AS s, " +
    "SUM(n) OVER (PARTITION BY pk) AS s2 FROM tf2_w WHERE id NOT IN ('w5', 'w6')"),
    "F2" -> ("SELECT id, n, pz, pz AS pz2, SUM(n) OVER (PARTITION BY pz) AS s FROM tf2_w " +
    "WHERE id NOT IN ('w5', 'w6')"),
    "F2e" -> ("SELECT id, n, pz AS pz2, pz, SUM(n) OVER (PARTITION BY pz) AS s FROM tf2_w " +
    "WHERE id NOT IN ('w5', 'w6')")
  )

  private def bucketItems(base: SingleSearch): Seq[String] =
    base.select.fields
      .filter(_.identifier.bucket.isDefined)
      .map(f => s"${f.outputName}~${f.identifier.bucket.map(_.name).getOrElse("")}")

  "the base query of a window statement" should "keep no window bucket on any item (G6)" in {
    shapes.foreach { case (id, sql) =>
      withClue(s"$id ") {
        val base = statement(sql).withoutWindows
        bucketItems(base) shouldBe empty
        base.windowFields shouldBe empty
        base.select.fields.exists(_.identifier.hasWindow) shouldBe false
      }
    }
  }

  it should "send a computed item named as a partition as a script field (E1, E2, E2b, E8)" in {
    Seq("E1", "E2", "E2b", "E8").foreach { id =>
      withClue(s"$id ") {
        val base = statement(shapes.toMap.apply(id)).withoutWindows
        base.scriptFields.map(_.outputName) shouldBe Seq("pz")
        base.fields shouldBe Seq("id", "n")
      }
    }
  }

  it should "keep every other item, its order, its name and its nullability" in {
    shapes.foreach { case (id, sql) =>
      withClue(s"$id ") {
        val request = statement(sql)
        val kept = request.select.fields.filterNot(_.identifier.hasWindow)
        val base = request.withoutWindows
        base.select.fields.map(_.outputName) shouldBe kept.map(_.outputName)
        base.select.fields.map(_.identifier.nullable) shouldBe kept.map(_.identifier.nullable)
      }
    }
    // F2 / F2e: no item is read through the window's bucket (main: `pz~pz2, pz2~pz2`)
    Seq("F2", "F2e").foreach { id =>
      withClue(s"$id ") {
        statement(shapes.toMap.apply(id)).withoutWindows.scriptFields shouldBe empty
      }
    }
  }
}
