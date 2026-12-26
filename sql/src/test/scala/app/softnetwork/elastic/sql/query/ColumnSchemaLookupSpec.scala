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

import app.softnetwork.elastic.sql.{GenericIdentifier, PainlessContext}
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.schema.{Table => Schema}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** `SingleSearch.columnSchema` -- the ONE lookup of the schema a column reads (story TF-3, DS-6).
  *
  * Identifier resolution and the implicit nested wrapping (`ImplicitNested`) both read it. The
  * wrapping read the statement's single `schema` alone, which a statement typed with one schema per
  * table (`updateAll`, as softclient4es-extensions types a view's body) does not set: a view's
  * `WHERE items.qty > 1` over a nested column was deployed unwrapped and matched no document, where
  * the query wraps it in its `nested` query and answers the documents one of whose elements
  * satisfies it.
  */
class ColumnSchemaLookupSpec extends AnyFlatSpec with Matchers {

  private def ddl(sql: String): Schema = Parser(sql) match {
    case Right(ct: CreateTable) => ct.schema
    case other                  => fail(s"[$sql] expected a CreateTable, got $other")
  }

  private val nested: Schema = ddl(
    "CREATE TABLE tf3_nested (id INT, n INT, items ARRAY<STRUCT> FIELDS (sku KEYWORD, qty INT), " +
    "tags ARRAY<STRUCT> FIELDS (v KEYWORD), PRIMARY KEY (id))"
  )

  private val typed: Schema = ddl(
    "CREATE TABLE tf3_typed (id INT, k KEYWORD, n INT, dt DATE, sid INT, PRIMARY KEY (id))"
  )

  private val dim: Schema = ddl("CREATE TABLE tf3_dim2 (id INT, code KEYWORD, PRIMARY KEY (id))")

  private val all: Map[String, Schema] =
    Map("tf3_nested" -> nested, "tf3_typed" -> typed, "tf3_dim2" -> dim)

  private def parsed(sql: String): SingleSearch = Parser(sql) match {
    case Right(s: SingleSearch) => s
    case other                  => fail(s"[$sql] expected a SingleSearch, got $other")
  }

  private def criteriaOf(s: SingleSearch): Criteria =
    s.where.flatMap(_.criteria).getOrElse(fail(s"no WHERE in ${s.sql}"))

  "the schema of a column" should "be its own table's, the main table's for an unqualified one" in {
    val join = parsed(
      "SELECT x.id, s.code FROM tf3_typed AS x JOIN tf3_dim2 AS s ON x.sid = s.id"
    ).updateAll(all)
    join.columnSchema(None) shouldBe Some(typed)
    join.columnSchema(Some("tf3_dim2")) shouldBe Some(dim)
    join.columnSchema(Some("tf3_typed")) shouldBe Some(typed)
    // a known-but-absent leg does not fall back to the main table's entry
    join.columnSchema(Some("absent")) shouldBe None
    // typed with its one schema, every column reads it
    val one = parsed("SELECT id FROM tf3_typed WHERE n > 1").update(Some(typed))
    one.columnSchema(None) shouldBe Some(typed)
    one.columnSchema(Some("absent")) shouldBe Some(typed)
    // resolution reads it: the joined leg's column is typed by its own table (the main table maps
    // no `code`)
    val columns = join.select.fields.map(_.identifier).collect { case g: GenericIdentifier =>
      g.col.map(_.name)
    }
    columns shouldBe Seq(Some("id"), Some("code"))
  }

  "a condition over a nested column of a statement typed with one schema per table" should "be wrapped in its nested query, as with its one schema" in {
    val sql = "SELECT id FROM tf3_nested WHERE items.qty > 1"
    val perTable = criteriaOf(parsed(sql).updateAll(all))
    val one = criteriaOf(parsed(sql).update(Some(nested)))
    perTable shouldBe an[ElasticNested]
    one shouldBe an[ElasticNested]
    perTable.sql shouldBe one.sql
  }

  it should "be refused by name where no nested query can test it, as with its one schema" in {
    Seq(
      "items.qty > n"      -> "a column of the nested path items and a column of the document",
      "items.sku = tags.v" -> "the nested paths items, tags"
    ).foreach { case (where, reason) =>
      val sql = s"SELECT id FROM tf3_nested WHERE $where"
      withClue(s"[$sql]: ") {
        parsed(sql).updateAll(all).validateResolved().left.toOption.getOrElse("") should
        include(reason)
        parsed(sql).update(Some(nested)).validateResolved().left.toOption.getOrElse("") should
        include(reason)
      }
    }
  }

  "a statement over no nested column" should "resolve its WHERE identically under both typings" in {
    Seq(
      "n > 1",
      "YEAR(dt) = 2024",
      "COALESCE(dt, '2024-01-15') = '2024-01-15'",
      "UPPER(k) = 'A' OR n IS NULL"
    ).foreach { where =>
      val sql = s"SELECT id, n FROM tf3_typed WHERE $where"
      withClue(s"[$sql]: ") {
        val perTable = criteriaOf(parsed(sql).updateAll(all))
        val one = criteriaOf(parsed(sql).update(Some(typed)))
        perTable.sql shouldBe one.sql
        val ctx1 = PainlessContext()
        val ctx2 = PainlessContext()
        val a = perTable.painless(Some(ctx1))
        val b = one.painless(Some(ctx2))
        s"$ctx1$a" shouldBe s"$ctx2$b"
      }
    }
  }
}
