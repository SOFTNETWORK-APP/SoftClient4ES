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

import app.softnetwork.elastic.sql.{ColumnKeys, GenericIdentifier, Identifier, PainlessContext}
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.schema.{Table => Schema}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.collection.mutable.ListBuffer

/** `SingleSearch.whereWithColumnKeys` -- a statement's WHERE read under the keys a materialized
  * view's enriched stage holds its columns under (story TF-3, A-2).
  *
  * A view filters an enriched stage, which holds a joined column under its output name (`s.code AS
  * c` is the field `c`), while the WHERE of its body reads the joined index's own name (`code`).
  * The rename is resolution's own walk; the rendered bytes are pinned by the bridge's
  * `TransformSourceQuerySpec`.
  */
class WhereColumnKeysSpec extends AnyFlatSpec with Matchers {

  private def ddl(sql: String): Schema = Parser(sql) match {
    case Right(ct: CreateTable) => ct.schema
    case other                  => fail(s"[$sql] expected a CreateTable, got $other")
  }

  private val typed: Schema = ddl(
    "CREATE TABLE tf3_typed (id INT, k KEYWORD, n INT, dt DATE, sid INT, PRIMARY KEY (id))"
  )

  private val dim: Schema = ddl(
    "CREATE TABLE tf3_dim2 (id INT, code KEYWORD, since DATE, PRIMARY KEY (id))"
  )

  private val nested: Schema = ddl(
    "CREATE TABLE tf3_nested (id INT, n INT, items ARRAY<STRUCT> FIELDS (sku KEYWORD, qty INT), " +
    "PRIMARY KEY (id))"
  )

  private val all: Map[String, Schema] =
    Map("tf3_typed" -> typed, "tf3_dim2" -> dim, "tf3_nested" -> nested)

  private def statement(sql: String): SingleSearch = Parser(sql) match {
    case Right(s: SingleSearch) => s.updateAll(all)
    case other                  => fail(s"[$sql] expected a SingleSearch, got $other")
  }

  private val joinFrom = "FROM tf3_typed AS x JOIN tf3_dim2 AS s ON x.sid = s.id"

  /** `UPPER(s.code)` is a function over its argument `code`; `YEAR(s.since)` is the column `since`
    * whose own chain is `YEAR` (the parser hangs a date part on its column).
    */
  private val joinSql =
    s"SELECT x.id AS id, x.n AS n, s.code AS c, s.since AS sd $joinFrom " +
    "WHERE UPPER(s.code) = 'S1' AND x.n > 1 AND YEAR(s.since) = 2024"

  /** Every column a WHERE reads, at every depth, its functions' arguments included. */
  private def columns(criteria: Criteria): Seq[Identifier] = criteria match {
    case p: Predicate     => columns(p.leftCriteria) ++ columns(p.rightCriteria)
    case n: ElasticNested => columns(n.criteria)
    case e: Expression    => ImplicitNested.columnsOf(e)
    case _                => Seq.empty
  }

  /** The tree of relations and predicates (an `ElasticNested` renders the `sql` of what it wraps).
    */
  private def tree(criteria: Criteria): String = criteria match {
    case p: Predicate     => s"(${tree(p.leftCriteria)} ${p.operator.sql} ${tree(p.rightCriteria)})"
    case n: ElasticNested => s"nested[${tree(n.criteria)}]"
    case other            => other.getClass.getSimpleName
  }

  /** A WHERE's text, its tree, its columns (name, table, alias, resolved type) and its script. */
  private def rendered(criteria: Option[Criteria]): String = criteria match {
    case Some(c) =>
      val ctx = PainlessContext()
      val body = c.painless(Some(ctx))
      val read = columns(c).map {
        case g: GenericIdentifier =>
          s"${g.name}/${g.table}/${g.tableAlias}/${g.col.map(_.dataType)}"
        case other => other.sql
      }
      s"${c.sql} | ${tree(c)} | ${read.mkString(",")} | $ctx$body"
    case None => "<none>"
  }

  private def whereOf(s: SingleSearch): Option[Criteria] = s.where.flatMap(_.criteria)

  "a WHERE read under no key" should "be the WHERE as resolved" in {
    Seq(
      joinSql,
      "SELECT id, n FROM tf3_typed WHERE YEAR(dt) = 2024 OR COALESCE(n, 0) = 0",
      "SELECT id FROM tf3_nested WHERE items.qty > 1"
    ).foreach { sql =>
      val s = statement(sql)
      withClue(s"[$sql]: ")(
        rendered(s.whereWithColumnKeys(_ => None)) shouldBe rendered(whereOf(s))
      )
    }
  }

  "a column its key answers for" should "become the document column of that name, its type, functions and nullability kept" in {
    val s = statement(joinSql)
    val before = columns(whereOf(s).get).collect { case g: GenericIdentifier => g }
    def joined(name: String): GenericIdentifier =
      before
        .find(c => c.name == name && c.tableAlias.contains("s"))
        .getOrElse(
          fail(s"no s.$name among ${before.map(_.sql)}")
        )
    val code = joined("code")
    val since = joined("since")
    val stageKeys = Map("code" -> "c", "since" -> "sd")
    val keyed = s.whereWithColumnKeys { c =>
      if (c.tableAlias.contains("s")) stageKeys.get(c.name) else None
    }
    val after = columns(keyed.get).collect { case g: GenericIdentifier => g }
    def renamedTo(key: String): GenericIdentifier =
      after.find(_.name == key).getOrElse(fail(s"no $key among ${after.map(_.sql)}"))
    Seq(code -> renamedTo("c"), since -> renamedTo("sd")).foreach { case (column, renamed) =>
      withClue(s"s.${column.name} -> ${renamed.name}: ") {
        renamed.table shouldBe None
        renamed.tableAlias shouldBe None
        renamed.col shouldBe column.col
        renamed.col.map(_.name) shouldBe Some(column.name)
        renamed.functions.map(_.sql) shouldBe column.functions.map(_.sql)
        renamed.nullable shouldBe column.nullable
      }
    }
    // the column whose own chain is a function keeps it, and its DATE type
    renamedTo("sd").functions.map(_.sql) should not be empty
    renamedTo("sd").col.map(_.dataType.typeId) shouldBe Some("DATE")
    // the main table's column, which its key does not answer for, is the column as resolved
    val n = after.find(c => c.name == "n").getOrElse(fail(s"no n among ${after.map(_.sql)}"))
    n.tableAlias shouldBe Some("x")
    n.table shouldBe Some("tf3_typed")
  }

  "the key" should "be asked for every column the WHERE reads, once resolved" in {
    val asked = ListBuffer.empty[(Option[String], Option[String], String)]
    statement(joinSql).whereWithColumnKeys { c =>
      asked += ((c.table, c.tableAlias, c.name))
      None
    }
    asked.toSet should contain((Some("tf3_dim2"), Some("s"), "code"))
    asked.toSet should contain((Some("tf3_typed"), Some("x"), "n"))
  }

  /** What a rendering reads of a WHERE: its text, its columns and its script, without the tree of
    * its relations. Each resolution of a JOIN UNNEST condition wraps it in one more `ElasticNested`
    * of its path (`Expression.update`; the statement as typed is wrapped twice already, the
    * parser's resolution and `updateAll`'s) and the rendering folds the wrappers of one path into
    * one nested query: the bridge's `TransformSourceQuerySpec` pins those bytes.
    */
  private def read(criteria: Option[Criteria]): String = criteria match {
    case Some(c) =>
      val ctx = PainlessContext()
      val body = c.painless(Some(ctx))
      val cols = columns(c).map {
        case g: GenericIdentifier =>
          s"${g.name}/${g.table}/${g.tableAlias}/${g.col.map(_.dataType)}"
        case other => other.sql
      }
      s"${c.sql} | ${cols.mkString(",")} | $ctx$body"
    case None => "<none>"
  }

  "a nested column" should "keep its path whatever its key" in {
    Seq(
      "SELECT id FROM tf3_nested WHERE items.qty > 1",
      "SELECT id FROM tf3_nested WHERE items.sku = 's1' AND items.qty > 2"
    ).foreach { sql =>
      val s = statement(sql)
      withClue(s"[$sql]: ") {
        rendered(s.whereWithColumnKeys(c => Some(s"zz_${c.name}"))) shouldBe rendered(whereOf(s))
      }
    }
    // a JOIN UNNEST element column: the columns and the script as resolved, under a key or none
    val unnest = "SELECT t.id FROM tf3_nested AS t JOIN UNNEST(t.items) AS i WHERE i.sku = 's1'"
    val u = statement(unnest)
    withClue(s"[$unnest]: ") {
      read(u.whereWithColumnKeys(c => Some(s"zz_${c.name}"))) shouldBe read(whereOf(u))
      read(u.whereWithColumnKeys(_ => None)) shouldBe read(whereOf(u))
      columns(u.whereWithColumnKeys(c => Some(s"zz_${c.name}")).get).map(_.name) should not be empty
      columns(u.whereWithColumnKeys(c => Some(s"zz_${c.name}")).get)
        .map(_.name)
        .filter(_.startsWith("zz_")) shouldBe empty
    }
    // a document column beside it is renamed
    val mixed = statement("SELECT id FROM tf3_nested WHERE items.qty > 1 OR n > 2")
    val keyed = mixed.whereWithColumnKeys(c => Some(s"zz_${c.name}")).get
    columns(keyed).map(_.name).toSet shouldBe Set("items.qty", "zz_n")
  }

  "reading a WHERE under keys" should "leave the statement and every later resolution as they were" in {
    val sql = joinSql
    val s = statement(sql)
    val statementBefore = s.sql
    val whereBefore = rendered(whereOf(s))
    s.whereWithColumnKeys(c => Some(s"zz_${c.name}"))
    s.sql shouldBe statementBefore
    rendered(whereOf(s)) shouldBe whereBefore
    // the scope ends with the call: a later resolution reads no key
    rendered(whereOf(statement(sql))) shouldBe whereBefore
    rendered(s.whereWithColumnKeys(_ => None)) shouldBe whereBefore
    // and with a body that fails
    an[IllegalStateException] should be thrownBy ColumnKeys.withKeys(_ => Some("zz")) {
      throw new IllegalStateException("inside")
    }
    rendered(whereOf(statement(sql))) shouldBe whereBefore
  }
}
