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

import app.softnetwork.elastic.client.result.{
  DmlResult,
  ElasticFailure,
  ElasticSuccess,
  QueryResult
}
import app.softnetwork.elastic.scalatest.ElasticTestKit
import app.softnetwork.elastic.sql.schema.mapper
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.{ArrayNode, ObjectNode}
import org.apache.http.util.EntityUtils
import org.elasticsearch.client.Request

import scala.concurrent.Await
import scala.concurrent.duration._

/** The computed columns (`SCRIPT AS`) on a real cluster: an UPDATE computes the ones it changes, an
  * INSERT computes them whatever the order they are declared in, the dates they hold and their
  * depth.
  *
  * The expected rows are DuckDB 1.5.5's over the same table with `GENERATED ALWAYS AS` columns,
  * where a generated column is read after the UPDATE. What DuckDB has no answer for is said at its
  * cell: a generated column set by the statement, a `DEFAULT` beside a script.
  *
  * 0.26.0 left every computed column at the value of the last INSERT; its answer is beside each
  * cell where it differs, those of an INSERT as measured on Elasticsearch 8.18.3.
  *
  * The rows are read from the stored documents, which tell a field that is not there from a stale
  * one. Each table is read back from Elasticsearch before its UPDATE, as in a new process.
  */
trait UpdateComputedColumnsSpec extends GatewayIntegrationTestKit {
  self: ElasticTestKit =>

  private lazy val api: ElasticClientApi = client.asInstanceOf[ElasticClientApi]

  private def ok(sql: String): QueryResult = Await.result(client.run(sql), 60.seconds) match {
    case ElasticSuccess(result) => result
    case ElasticFailure(error)  => fail(s"[$sql] failed: ${error.message}")
  }

  private def fresh(table: String, columns: String, rows: String*): Unit =
    keyed("id")(table, columns, rows: _*)

  private def keyed(key: String)(table: String, columns: String, rows: String*): Unit = {
    ok(s"DROP TABLE IF EXISTS $table")
    ok(s"DROP PIPELINE IF EXISTS ${table}_ddl_default_pipeline")
    ok(s"CREATE TABLE $table (id INT, $columns, PRIMARY KEY ($key))")
    rows.foreach(row => ok(s"INSERT INTO $table $row"))
    api.refresh(table)
    api.invalidateSchema(table)
  }

  /** The documents `sql` updated. */
  private def update(sql: String): Long = ok(sql) match {
    case dml: DmlResult => dml.updated
    case other          => fail(s"[$sql] answered $other")
  }

  private val absent = "<absent>"

  /** The value stored at `path` in the row `id`. */
  private def stored(table: String, id: Int, path: String): String = {
    val response = restClient.performRequest(new Request("GET", s"/$table/_doc/$id"))
    val source: JsonNode =
      mapper.readTree(EntityUtils.toString(response.getEntity)).path("_source")
    val value = path.split('.').foldLeft(source)((node, name) => node.path(name))
    if (value.isMissingNode) absent else value.asText()
  }

  /** The row `id` holds `expected`, a NULL being a field that is null or not there. */
  private def row(table: String, id: Int)(expected: (String, Any)*): Unit = {
    val actual = expected.map { case (path, _) =>
      path -> (stored(table, id, path) match {
        case `absent` => "null"
        case value    => value
      })
    }
    withClue(s"$table, row $id: ") {
      actual shouldBe expected.map { case (path, value) => path -> String.valueOf(value) }
    }
  }

  /** Writes the pipeline of `table` as `edited` makes it, as another client does: the schema this
    * one keeps does not say so.
    */
  private def editPipeline(table: String)(edited: String => String): Unit = {
    val name = s"${table}_ddl_default_pipeline"
    val json = api.getPipeline(name).toOption.flatten.getOrElse(fail(s"no pipeline $name"))
    edited(json) should not be json
    api.createPipeline(name, edited(json)).toOption shouldBe Some(true)
  }

  /** The first two processors of the pipeline of `table`, the other way round. */
  private def swapped(table: String): Unit = editPipeline(table) { json =>
    val pipeline = mapper.readTree(json).asInstanceOf[ObjectNode]
    val processors = pipeline.get("processors").asInstanceOf[ArrayNode]
    processors.insert(0, processors.remove(1))
    mapper.writeValueAsString(pipeline)
  }

  /** An ALTER that changes no column, and one that copies the rows. */
  private def alter(table: String): Unit = {
    ok(s"ALTER TABLE $table ADD COLUMN IF NOT EXISTS n INT")
    ()
  }
  private def copyRows(table: String): Unit = {
    ok(s"ALTER TABLE $table ADD COLUMN five INT SCRIPT AS (n * 5)")
    api.refresh(table)
    ()
  }

  private val twoLevels = "n INT, n2 INT SCRIPT AS (n * 2), a3 INT SCRIPT AS (n2 + 1)"

  behavior of "an UPDATE of a table with computed columns"

  it should "compute the column that reads a changed one" in {
    fresh("ucc_src", "n INT, k KEYWORD, n2 INT SCRIPT AS (n * 2)", "(id, n, k) VALUES (1, 1, 'a')")
    ok("INSERT INTO ucc_src (id, n, k) VALUES (2, 2, 'b')")
    api.refresh("ucc_src")
    update("UPDATE ucc_src SET n = 50 WHERE id = 1") shouldBe 1L
    // 0.26.0: n2 = 2
    row("ucc_src", 1)("n" -> 50, "k" -> "a", "n2" -> 100)
    row("ucc_src", 2)("n" -> 2, "k"  -> "b", "n2" -> 4)
    // the query reads what is stored
    collectRows(System.nanoTime(), client.run("SELECT id FROM ucc_src WHERE n2 = 100").futureValue)
      .map(r => String.valueOf(r("id"))) shouldBe Seq("1")
  }

  it should "compute a column that reads another computed one after it" in {
    fresh("ucc_two", twoLevels, "(id, n) VALUES (1, 1)")
    row("ucc_two", 1)("n" -> 1, "n2" -> 2, "a3" -> 3)
    update("UPDATE ucc_two SET n = 50 WHERE id = 1") shouldBe 1L
    // 0.26.0: n2 = 2, a3 = 3
    row("ucc_two", 1)("n" -> 50, "n2" -> 100, "a3" -> 101)
  }

  it should "leave a column that reads nothing changed as it is" in {
    fresh(
      "ucc_kept",
      "n INT, k KEYWORD, n2 INT SCRIPT AS (n * 2), u KEYWORD SCRIPT AS (UPPER(k))",
      "(id, n, k) VALUES (1, 1, 'a')"
    )
    row("ucc_kept", 1)("n2" -> 2, "u" -> "A")
    // a value no script gives, so that a second computation would show
    update("UPDATE ucc_kept SET u = 'mine' WHERE id = 1") shouldBe 1L
    update("UPDATE ucc_kept SET n = 50 WHERE id = 1") shouldBe 1L
    // 0.26.0: n2 = 2
    row("ucc_kept", 1)("n" -> 50, "k" -> "a", "n2" -> 100, "u" -> "mine")
  }

  it should "keep the value it gives a computed column, and compute those that read it" in {
    // DuckDB refuses the SET of a generated column
    fresh("ucc_set", twoLevels, "(id, n) VALUES (1, 1)")
    update("UPDATE ucc_set SET n = 50, n2 = 7 WHERE id = 1") shouldBe 1L
    // 0.26.0: a3 = 3
    row("ucc_set", 1)("n" -> 50, "n2" -> 7, "a3" -> 8)
  }

  it should "keep the insertion time a column took from the clock" in {
    // no SQL engine to compare with: the time of the write is the one of the insertion
    fresh(
      "ucc_clock",
      "n INT, seen TIMESTAMP SCRIPT AS (CURRENT_TIMESTAMP)",
      "(id, n) VALUES (1, 1)"
    )
    stored("ucc_clock", 1, "seen").take(4).toInt should be >= 2026
    update("UPDATE ucc_clock SET seen = '2001-02-03T04:05:06Z' WHERE id = 1") shouldBe 1L
    update("UPDATE ucc_clock SET n = 2 WHERE id = 1") shouldBe 1L
    stored("ucc_clock", 1, "seen") should startWith("2001-02-03")
    row("ucc_clock", 1)("n" -> 2)
  }

  it should "compute a column that reads itself from the value it gives" in {
    // DuckDB refuses a generated column that reads itself: row 2, inserted, is the answer
    fresh(
      "ucc_self",
      "n INT, email KEYWORD SCRIPT AS (LOWER(email)), tag KEYWORD SCRIPT AS (CONCAT(email, '!'))",
      "(id, n, email) VALUES (1, 1, 'A@B'), (2, 1, 'C@D')"
    )
    row("ucc_self", 2)("email" -> "c@d", "tag" -> "c@d!")
    update("UPDATE ucc_self SET email = 'C@D' WHERE id = 1") shouldBe 1L
    // 0.26.0: C@D and a@b!
    row("ucc_self", 1)("email" -> "c@d", "tag" -> "c@d!")
    update("UPDATE ucc_self SET n = 2 WHERE id = 1") shouldBe 1L
    row("ucc_self", 1)("n" -> 2, "email" -> "c@d", "tag" -> "c@d!")
  }

  it should "give the readers of such a column the value the SET gives, or the one it computes" in {
    // DuckDB refuses a generated column that reads itself: row 2, inserted, is the answer
    fresh(
      "ucc_given",
      "n INT, raw KEYWORD SCRIPT AS (email), email KEYWORD SCRIPT AS (LOWER(email)), " +
      "low KEYWORD SCRIPT AS (email)",
      "(id, n, email) VALUES (1, 1, 'A@B'), (2, 1, 'C@D')"
    )
    // as 0.26.0: the order of the columns says it
    row("ucc_given", 2)("raw" -> "C@D", "email" -> "c@d", "low" -> "c@d")
    update("UPDATE ucc_given SET email = 'C@D' WHERE id = 1") shouldBe 1L
    // 0.26.0: A@B, C@D and a@b
    row("ucc_given", 1)("raw" -> "C@D", "email" -> "c@d", "low" -> "c@d")
    // an ALTER reads the columns in the order of their names: the pipeline keeps its own
    alter("ucc_given")
    ok("ALTER TABLE ucc_given ADD COLUMN n2 INT SCRIPT AS (n * 2)")
    ok("INSERT INTO ucc_given (id, n, email) VALUES (3, 1, 'E@F')")
    row("ucc_given", 3)("raw" -> "E@F", "email" -> "e@f", "low" -> "e@f", "n2" -> 2)
  }

  it should "compute the readers of such a column one after the other" in {
    // DuckDB refuses a generated column that reads itself: the expected rows are its
    // `concat(lower(email), length(lower(email)))`. `contact` is declared after the columns it
    // reads, then before them: 0.26.0 then computed it before `host`
    val email = "email KEYWORD SCRIPT AS (LOWER(email))"
    val host = "host INT SCRIPT AS (LENGTH(email))"
    val contact = "contact KEYWORD SCRIPT AS (CONCAT(email, host))"
    Seq("ucc_after" -> s"$email, $host, $contact", "ucc_before" -> s"$contact, $email, $host")
      .foreach { case (table, columns) =>
        fresh(table, columns, "(id, email) VALUES (1, 'A@BC')")
        row(table, 1)("email" -> "a@bc", "host" -> 4, "contact" -> "a@bc4")
        update(s"UPDATE $table SET email = 'X@Y' WHERE id = 1") shouldBe 1L
        // 0.26.0: email = X@Y, the others unchanged
        row(table, 1)("email" -> "x@y", "host" -> 3, "contact" -> "x@y3")
      }
  }

  it should "compute the columns that read a day a cast makes" in {
    fresh(
      "ucc_cast",
      "k KEYWORD, c DATE SCRIPT AS (CAST(k AS DATE)), y INT SCRIPT AS (YEAR(c)), " +
      "ts KEYWORD, t DATETIME SCRIPT AS (CAST(ts AS DATETIME)), ty INT SCRIPT AS (YEAR(t)), " +
      "d DATE, dy INT SCRIPT AS (YEAR(d))",
      "(id, k, ts, d) VALUES (1, '2025-12-31', '2024-02-03 04:05:06', '2023-01-01')"
    )
    // 0.26.0: y and ty are not there; it stores `c` and `t` by the same texts
    row("ucc_cast", 1)(
      "c"  -> "2025-12-31",
      "y"  -> 2025,
      "t"  -> "2024-02-03T04:05:06.000",
      "ty" -> 2024,
      "dy" -> 2023
    )
    update("UPDATE ucc_cast SET d = CAST('2026-01-01' AS DATE) WHERE id = 1") shouldBe 1L
    // 0.26.0: dy = 2023
    row("ucc_cast", 1)("d" -> "2026-01-01", "dy" -> 2026)
  }

  it should "compute the columns that read a date the SET computes" in {
    fresh(
      "ucc_date",
      "d DATE, m DATE SCRIPT AS (DATE_TRUNC(d, MONTH)), y INT SCRIPT AS (YEAR(m)), " +
      "s STRUCT FIELDS (d DATE, y INT SCRIPT AS (YEAR(s.d)))",
      "(id, d, s) VALUES (1, '2025-12-31', {d = '2025-12-31'})"
    )
    // 0.26.0: y is not there
    row("ucc_date", 1)("m" -> "2025-12-01T00:00:00.000Z", "y" -> 2025, "s.y" -> 2025)
    update("UPDATE ucc_date SET d = DATE_ADD(d, INTERVAL 1 DAY) WHERE id = 1") shouldBe 1L
    // 0.26.0: m = 2025-12-01T00:00:00.000Z; it stores `d` by the same text
    row("ucc_date", 1)(
      "d"   -> "2026-01-01T00:00:00.000Z",
      "m"   -> "2026-01-01T00:00:00.000Z",
      "y"   -> 2026,
      "s.y" -> 2025
    )
    update("UPDATE ucc_date SET s.d = DATE_ADD(s.d, INTERVAL 1 DAY) WHERE id = 1") shouldBe 1L
    // 0.26.0: s.y = 2025
    row("ucc_date", 1)("s.d" -> "2026-01-01T00:00:00.000Z", "s.y" -> 2026, "y" -> 2026)
  }

  it should "compute the columns that read a time the SET takes from the clock" in {
    fresh(
      "ucc_now",
      "ts TIMESTAMP, m DATE SCRIPT AS (DATE_TRUNC(ts, MONTH)), y INT SCRIPT AS (YEAR(ts))",
      "(id, ts) VALUES (1, '2001-02-03T04:05:06Z')"
    )
    row("ucc_now", 1)("m" -> "2001-02-01T00:00:00.000Z", "y" -> 2001)
    update("UPDATE ucc_now SET ts = CURRENT_TIMESTAMP WHERE id = 1") shouldBe 1L
    val ts = stored("ucc_now", 1, "ts")
    ts.take(4).toInt should be >= 2026
    // 0.26.0: 2001-02-01T00:00:00.000Z and 2001
    row("ucc_now", 1)("m" -> s"${ts.take(7)}-01T00:00:00.000Z", "y" -> ts.take(4))
  }

  it should "compute them as the table's pipeline does now, not as this client read it" in {
    fresh("ucc_live", "n INT, n2 INT SCRIPT AS (n * 2)", "(id, n) VALUES (1, 1), (2, 2)")
    update("UPDATE ucc_live SET n = 2 WHERE id = 1") shouldBe 1L
    row("ucc_live", 1)("n2" -> 4)
    editPipeline("ucc_live")(_.replace("param1 * 2", "param1 * 3"))
    update("UPDATE ucc_live SET n = 50 WHERE id = 1") shouldBe 1L
    row("ucc_live", 1)("n" -> 50, "n2" -> 150)
    // a column it no longer computes is left as it is
    editPipeline("ucc_live") { json =>
      val pipeline = mapper.readTree(json).asInstanceOf[ObjectNode]
      pipeline.get("processors").asInstanceOf[ArrayNode].remove(0)
      mapper.writeValueAsString(pipeline)
    }
    update("UPDATE ucc_live SET n = 7 WHERE id = 1") shouldBe 1L
    row("ucc_live", 1)("n" -> 7, "n2" -> 150)
  }

  it should "compute through an alias what its indices compute alike, and add no column to one" in {
    fresh("ucc_p1", "n INT, a INT SCRIPT AS (n + 1)", "(id, n) VALUES (1, 1)")
    fresh(
      "ucc_p2",
      "n INT, a INT SCRIPT AS (n + 1), n2 INT SCRIPT AS (n * 2)",
      "(id, n) VALUES (1, 1)"
    )
    Seq("ucc_p1", "ucc_p2").foreach { index =>
      ok(s"ALTER TABLE $index SET ALIAS ucc_p = ()")
      api.refresh(index)
    }
    update("UPDATE ucc_p SET n = 5") shouldBe 2L
    // 0.26.0: a = 2 in both
    row("ucc_p1", 1)("n" -> 5, "a" -> 6)
    stored("ucc_p1", 1, "n2") shouldBe absent
    // by its own name, the index computes `n2` too
    row("ucc_p2", 1)("n" -> 5, "a" -> 6, "n2" -> 2)
    update("UPDATE ucc_p2 SET n = 5") shouldBe 1L
    row("ucc_p2", 1)("n" -> 5, "a" -> 6, "n2" -> 10)
  }

  it should "compute NULL from a source set to NULL" in {
    fresh("ucc_null", twoLevels, "(id, n) VALUES (1, 1)")
    update("UPDATE ucc_null SET n = NULL WHERE id = 1") shouldBe 1L
    row("ucc_null", 1)("n" -> null, "n2" -> null, "a3" -> null)
  }

  it should "leave no value where the script fails on the new one" in {
    fresh("ucc_fail", "s KEYWORD, i INT SCRIPT AS (CAST(s AS INT))", "(id, s) VALUES (1, '7')")
    row("ucc_fail", 1)("s" -> "7", "i" -> 7)
    update("UPDATE ucc_fail SET s = 'abc' WHERE id = 1") shouldBe 1L
    row("ucc_fail", 1)("s" -> "abc")
    // 0.26.0: 7
    stored("ucc_fail", 1, "i") shouldBe absent
  }

  it should "compute every row without a WHERE" in {
    fresh("ucc_all", twoLevels, "(id, n) VALUES (1, 1), (2, 2)")
    update("UPDATE ucc_all SET n = n + 1") shouldBe 2L
    // 0.26.0: n2 = 2 and 4, a3 = 3 and 5
    row("ucc_all", 1)("n" -> 2, "n2" -> 4, "a3" -> 5)
    row("ucc_all", 2)("n" -> 3, "n2" -> 6, "a3" -> 7)
  }

  it should "read the stored row in the SET, before any column is computed again" in {
    fresh("ucc_read", "n INT, m INT, n2 INT SCRIPT AS (n * 2)", "(id, n, m) VALUES (1, 1, 0)")
    update("UPDATE ucc_read SET m = n2, n = 9 WHERE id = 1") shouldBe 1L
    // 0.26.0: n2 = 2
    row("ucc_read", 1)("m" -> 2, "n" -> 9, "n2" -> 18)
  }

  it should "compute a STRUCT's computed field, and a column that reads a field of it" in {
    fresh(
      "ucc_struct",
      "addr STRUCT FIELDS (city KEYWORD, a KEYWORD SCRIPT AS (UPPER(addr.city))), " +
      "label KEYWORD SCRIPT AS (CONCAT(addr.city, '!'))",
      "(id, addr) VALUES (1, {city = 'paris'})"
    )
    row("ucc_struct", 1)("addr.city" -> "paris", "addr.a" -> "PARIS", "label" -> "paris!")
    update("UPDATE ucc_struct SET addr.city = 'lyon' WHERE id = 1") shouldBe 1L
    // 0.26.0: addr.a = PARIS, label = paris!
    row("ucc_struct", 1)("addr.city" -> "lyon", "addr.a" -> "LYON", "label" -> "lyon!")
  }

  it should "compute a column that reads a field of a STRUCT in a STRUCT" in {
    fresh(
      "ucc_path",
      "geo STRUCT FIELDS (p STRUCT FIELDS (lat INT, lon INT)), " +
      "lat2 INT SCRIPT AS (geo.p.lat * 2), lon2 INT SCRIPT AS (geo.p.lon * 2)",
      "(id, geo) VALUES (1, {p = {lat = 3, lon = 4}})"
    )
    row("ucc_path", 1)("lat2" -> 6, "lon2" -> 8)
    update("UPDATE ucc_path SET geo.p.lat = 5 WHERE id = 1") shouldBe 1L
    // 0.26.0: lat2 = 6
    row("ucc_path", 1)("geo.p.lat" -> 5, "geo.p.lon" -> 4, "lat2" -> 10, "lon2" -> 8)
  }

  it should "give a computed column with a DEFAULT the value an INSERT of the same row gives" in {
    // DuckDB refuses a DEFAULT on a generated column: row 3, inserted, is the answer
    fresh(
      "ucc_dflt",
      "k KEYWORD, u KEYWORD SCRIPT AS (UPPER(k)) DEFAULT 'none'",
      "(id, k) VALUES (1, 'a'), (2, 'b')",
      "(id) VALUES (3)"
    )
    row("ucc_dflt", 3)("k" -> null, "u" -> "none")
    update("UPDATE ucc_dflt SET k = NULL WHERE id = 1") shouldBe 1L
    update("UPDATE ucc_dflt SET k = 'c' WHERE id = 2") shouldBe 1L
    row("ucc_dflt", 1)("k" -> null, "u" -> "none")
    // 0.26.0: B
    row("ucc_dflt", 2)("k" -> "c", "u" -> "C")
  }

  behavior of "an INSERT into a table with computed columns"

  it should "compute a column after the ones it reads, whatever the order they are declared in" in {
    fresh(
      "ucc_order",
      "n INT, n3 INT SCRIPT AS (n2 + 1), n2 INT SCRIPT AS (n * 2), " +
      "a INT SCRIPT AS (m * 2), m INT DEFAULT 5",
      "(id, n) VALUES (1, 1)"
    )
    // 0.26.0: n3 and a are NULL
    row("ucc_order", 1)("n" -> 1, "n2" -> 2, "n3" -> 3, "m" -> 5, "a" -> 10)
  }

  it should "write a computed field and a DEFAULT three levels deep at their path" in {
    fresh(
      "ucc_deep",
      "n INT, x STRUCT FIELDS (y STRUCT FIELDS (z INT SCRIPT AS (n * 2), k KEYWORD, " +
      "f KEYWORD DEFAULT 'none'))",
      "(id, n, x) VALUES (1, 1, {y = {k = 'a'}})"
    )
    // 0.26.0: x.y.z is not there, nor x.y.f
    row("ucc_deep", 1)("x.y.z" -> 2, "x.y.k" -> "a", "x.y.f" -> "none")
    stored("ucc_deep", 1, "y") shouldBe absent
    update("UPDATE ucc_deep SET n = 5 WHERE id = 1") shouldBe 1L
    row("ucc_deep", 1)("n" -> 5, "x.y.z" -> 10, "x.y.k" -> "a", "x.y.f" -> "none")
  }

  it should "compute so in a table an earlier version created, once the column is set again" in {
    fresh("ucc_old", "n INT, n3 INT SCRIPT AS (n2 + 1), n2 INT SCRIPT AS (n * 2)")
    // the order 0.26.0 stored: as declared
    swapped("ucc_old")
    ok("INSERT INTO ucc_old (id, n) VALUES (1, 1)")
    row("ucc_old", 1)("n2" -> 2, "n3" -> null)
    // an ALTER that copies no row leaves it so
    alter("ucc_old")
    ok("INSERT INTO ucc_old (id, n) VALUES (2, 1)")
    row("ucc_old", 2)("n2" -> 2, "n3" -> null)
    api.refresh("ucc_old")
    ok("ALTER TABLE ucc_old ALTER COLUMN n3 DROP SCRIPT")
    ok("ALTER TABLE ucc_old ALTER COLUMN n3 SET SCRIPT AS (n2 + 1)")
    ok("INSERT INTO ucc_old (id, n) VALUES (3, 1)")
    (1 to 3).foreach(row("ucc_old", _)("n" -> 1, "n2" -> 2, "n3" -> 3))
  }

  it should "store the same row once in such a table, whatever ALTER has run" in {
    val columns = "n INT, n3 INT SCRIPT AS (n2 + 1), n2 INT SCRIPT AS (n * 2)"
    keyed("id, n3")("ucc_key", columns)
    swapped("ucc_key")
    def insert(): Seq[String] = {
      ok("INSERT INTO ucc_key (id, n) VALUES (1, 1)")
      api.refresh("ucc_key")
      collectRows(System.nanoTime(), client.run("SELECT id, n2, n3 FROM ucc_key").futureValue)
        .map(r => s"${r("n2")} ${r.get("n3").filter(_ != null).getOrElse("null")}")
    }
    insert() shouldBe Seq("2 null")
    // with `n3` computed, the same row would be a second one
    alter("ucc_key")
    insert() shouldBe Seq("2 null")
    // the rows are copied under the `_id` the corrected pipeline gives the next ones
    copyRows("ucc_key")
    insert() shouldBe Seq("2 3")
    insert() shouldBe Seq("2 3")
    // and a new table
    keyed("id, n3")("ucc_key", columns)
    insert() shouldBe Seq("2 3")
    insert() shouldBe Seq("2 3")
  }

  behavior of "an UPDATE of a table without a computed column"

  it should "write the columns it sets, and no other" in {
    fresh("ucc_plain", "n INT, k KEYWORD, m INT", "(id, n, k, m) VALUES (1, 1, 'a', 3)")
    update("UPDATE ucc_plain SET n = n + 1, k = 'z' WHERE id = 1") shouldBe 1L
    row("ucc_plain", 1)("n" -> 2, "k" -> "z", "m" -> 3)
    update("UPDATE ucc_plain SET k = 'y'") shouldBe 1L
    row("ucc_plain", 1)("n" -> 2, "k" -> "y", "m" -> 3)
  }
}
