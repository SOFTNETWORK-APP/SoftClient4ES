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

import akka.NotUsed
import akka.stream.scaladsl.Source
import app.softnetwork.elastic.client.bulk._
import app.softnetwork.elastic.client.result.{
  DdlResult,
  ElasticFailure,
  ElasticResult,
  ElasticSuccess,
  QueryResult
}
import app.softnetwork.elastic.scalatest.ElasticTestKit
import app.softnetwork.elastic.sql.schema.mapper
import com.fasterxml.jackson.databind.node.ObjectNode

import java.time.temporal.ChronoUnit
import java.time.{Instant, LocalDate, LocalDateTime, ZoneOffset, ZonedDateTime}
import scala.concurrent.Await
import scala.concurrent.duration._
import scala.language.implicitConversions
import scala.util.Try

/** SQL's NULL rules in every Painless context (story TF-1b), on a real cluster: each row is the
  * answer DuckDB 1.5.5 gives for the same statement over the same rows.
  *
  *   - `x IS [NOT] NULL` inside a script -- a CASE in SELECT, in WHERE (alone, under OR beside an
  *     index predicate), in ORDER BY, as a GROUP BY key, inside SUM, inside a HAVING aggregate, in
  *     an ingest processor (`SCRIPT AS`) -- over every column type, an object path and a `::` cast.
  *     Before, the test sat inside its own guard (`p == null ? false : (p == null)`) and was false
  *     on every row.
  *   - A simple `CASE a WHEN b` never matches NULL with NULL (SQL's `NULL = NULL` is UNKNOWN),
  *     where Painless's `==` answered `null == null` TRUE.
  *   - A processor stored by 0.25.0 is rewritten by the next ALTER TABLE, and only that one.
  *   - A `TRY_CAST` that cannot convert is NULL wherever it is asked: a date type like a number, in
  *     a `COUNT`, an `ISNULL`, a `SUM`, a GROUP BY key and a computed column like in a SELECT.
  *
  * Six rows: present values, explicit `null`s (r3) and missing fields (r4, and some in r2 / r5 /
  * r6), an empty object and a `null` member for the object path. Fixtures `nsp_*`. A GROUP BY
  * compares with DuckDB's `k = NULL` group (TF-2c: a level answers its NULL group).
  */
trait NullSemanticsPainlessSpec extends GatewayIntegrationTestKit {
  self: ElasticTestKit =>

  private lazy val api: ElasticClientApi = client.asInstanceOf[ElasticClientApi]

  private def exec(sql: String): ElasticResult[QueryResult] =
    Await.result(client.run(sql), 60.seconds)

  /** A statement over the fixtures, loaded on first use: a runner mixes `ElasticDockerTestKit` in
    * last, and its `beforeAll` does not call this trait's.
    */
  private def run(sql: String): ElasticResult[QueryResult] = {
    fixtures
    exec(sql)
  }

  private def ddl(sql: String): Unit = exec(sql) match {
    case ElasticSuccess(_)     =>
    case ElasticFailure(error) => fail(s"[$sql] failed: ${error.message}")
  }

  private def ddlResult(sql: String): QueryResult = exec(sql) match {
    case ElasticSuccess(result) => result
    case ElasticFailure(error)  => fail(s"[$sql] failed: ${error.message}")
  }

  private def rows(sql: String): Seq[Map[String, Any]] = run(sql) match {
    case ElasticFailure(error) => fail(s"[$sql] failed: ${error.message}")
    case ok                    => collectRows(System.nanoTime(), ok)
  }

  private def bulk(index: String, docs: List[String]): Unit = {
    implicit val bulkOptions: BulkOptions = BulkOptions(defaultIndex = index, logEvery = 100000)
    implicit def listToSource[T](list: List[T]): Source[T, NotUsed] =
      Source.fromIterator(() => list.iterator)
    api.bulk[String](docs, identity, idKey = Some(Set("id"))) match {
      case ElasticSuccess(_)     =>
      case ElasticFailure(error) => fail(s"bulk into $index failed: ${error.message}")
    }
    api.refresh(index)
  }

  /** A value as DuckDB prints it: a number by its value (`2`, `2.0` and `2L` alike), else text. */
  private def norm(v: Any): String = v match {
    case null      => "null"
    case n: Number => BigDecimal(n.toString).bigDecimal.stripTrailingZeros.toPlainString
    case other     => String.valueOf(other)
  }

  private def byId(sql: String, column: String): Map[String, String] =
    rows(sql).map(r => String.valueOf(r("id")) -> norm(r.getOrElse(column, null))).toMap

  private def ids(sql: String): Set[String] = rows(sql).map(r => String.valueOf(r("id"))).toSet

  private def orderedIds(sql: String): Seq[String] = rows(sql).map(r => String.valueOf(r("id")))

  /** `key -> value` over the rows of a grouped statement. */
  private def grouped(sql: String, key: String, value: String): Map[String, String] =
    rows(sql).map(r => norm(r.getOrElse(key, null)) -> norm(r.getOrElse(value, null))).toMap

  private val src = "nsp_src"

  private val columns =
    "id KEYWORD, k KEYWORD, n INT, m INT, x DOUBLE, d DATE, f KEYWORD, c KEYWORD, " +
    "b BOOLEAN, b2 BOOLEAN, o STRUCT FIELDS(p INT)"

  private val rowIds = Seq("r1", "r2", "r3", "r4", "r5", "r6")

  private val docs: List[String] = List(
    """{"id":"r1","k":"a","n":1,"m":1,"x":1.5,"d":"2025-01-06","f":"F1","c":"C1","b":true,"b2":true,"o":{"p":1}}""",
    """{"id":"r2","k":"a","n":2,"m":3,"x":2.5,"d":"2025-01-20","c":"C2","b":false,"b2":true,"o":{}}""",
    """{"id":"r3","k":"b","n":null,"m":5,"x":3.0,"f":null,"c":"C3","b":null,"b2":null,"o":null}""",
    """{"id":"r4","k":"b","x":null,"d":"2025-02-01","f":"F4"}""",
    """{"id":"r5","k":"c","n":7,"m":7,"x":-1.0,"d":"2025-01-31","f":"F5","c":"C5","b":true,"o":{"p":5}}""",
    """{"id":"r6","n":4,"m":4,"x":0.0,"c":"C6","b":false,"b2":false,"o":{"p":null}}"""
  )

  /** (id, expression, SCRIPT AS type, DuckDB's answer on r1..r6). */
  private val nullTests: Seq[(String, String, String, Seq[String])] = Seq(
    (
      "e1",
      "CASE WHEN n IS NULL THEN 'n' ELSE 'v' END",
      "VARCHAR",
      Seq("v", "v", "n", "n", "v", "v")
    ),
    (
      "e2",
      "CASE WHEN n IS NOT NULL THEN 'v' ELSE 'n' END",
      "VARCHAR",
      Seq("v", "v", "n", "n", "v", "v")
    ),
    (
      "e4",
      "CASE WHEN n IS NULL OR m IS NULL THEN 'n' ELSE 'v' END",
      "VARCHAR",
      Seq("v", "v", "n", "n", "v", "v")
    ),
    (
      "r2",
      "CASE WHEN n IS NULL AND m IS NOT NULL THEN 'y' ELSE 'z' END",
      "VARCHAR",
      Seq("z", "z", "y", "z", "z", "z")
    ),
    (
      "r7",
      "CASE WHEN o.p IS NULL THEN 'n' ELSE 'v' END",
      "VARCHAR",
      Seq("v", "n", "n", "n", "v", "n")
    ),
    (
      "r9",
      "CASE WHEN n IS NULL THEN 'n' WHEN n > 3 THEN 'big' ELSE 'small' END",
      "VARCHAR",
      Seq("small", "small", "n", "n", "big", "big")
    ),
    (
      "r10",
      "CASE WHEN b IS NULL THEN 'n' ELSE 'v' END",
      "VARCHAR",
      Seq("v", "v", "n", "n", "v", "v")
    ),
    (
      "e18",
      "CASE WHEN x IS NULL THEN 'n' ELSE 'v' END",
      "VARCHAR",
      Seq("v", "v", "v", "n", "v", "v")
    ),
    (
      "e19",
      "CASE WHEN d IS NULL THEN 'n' ELSE 'v' END",
      "VARCHAR",
      Seq("v", "v", "n", "v", "v", "n")
    ),
    (
      "e20",
      "CASE WHEN f IS NULL THEN 'n' ELSE 'v' END",
      "VARCHAR",
      Seq("v", "n", "n", "v", "v", "n")
    ),
    (
      "c1",
      "CASE WHEN n::VARCHAR IS NULL THEN 'n' ELSE 'v' END",
      "VARCHAR",
      Seq("v", "v", "n", "n", "v", "v")
    ),
    (
      "c2",
      "CASE WHEN d::VARCHAR IS NULL THEN 'n' ELSE 'v' END",
      "VARCHAR",
      Seq("v", "v", "n", "v", "v", "n")
    ),
    (
      "c3",
      "CASE WHEN d::DATE IS NULL THEN 'n' ELSE 'v' END",
      "VARCHAR",
      Seq("v", "v", "n", "v", "v", "n")
    )
  )

  /** Simple CASEs: column = column, self, a literal arm beside it, DOUBLE, BOOLEAN; the literal
    * candidate (r6) answered right already.
    */
  private val simpleCases: Seq[(String, String, String, Seq[String])] = Seq(
    ("e5", "CASE n WHEN m THEN 1 ELSE 0 END", "INT", Seq("1", "0", "0", "0", "1", "1")),
    ("e6", "CASE n WHEN n THEN 1 ELSE 0 END", "INT", Seq("1", "1", "0", "0", "1", "1")),
    (
      "r3",
      "CASE n WHEN m THEN 1 WHEN 4 THEN 2 ELSE 0 END",
      "INT",
      Seq("1", "0", "0", "0", "1", "1")
    ),
    ("r4", "CASE x WHEN x THEN 1 ELSE 0 END", "INT", Seq("1", "1", "1", "0", "1", "1")),
    ("r5", "CASE b WHEN b2 THEN 1 ELSE 0 END", "INT", Seq("1", "0", "0", "0", "0", "1")),
    ("r6", "CASE n WHEN 4 THEN 1 ELSE 0 END", "INT", Seq("0", "0", "0", "0", "0", "1"))
  )

  private lazy val fixtures: Unit = {
    Seq(src, "nsp_p", "nsp_empty").foreach(t => ddl(s"DROP TABLE IF EXISTS $t"))
    ddl(s"CREATE TABLE $src ($columns, PRIMARY KEY (id))")
    bulk(src, docs)
    // every shape as an ingest processor of ONE table: each column is its own script processor
    val computed = (nullTests ++ simpleCases)
      .map { case (id, e, t, _) => s"p_$id $t SCRIPT AS ($e)" }
      .mkString(", ")
    ddl(s"CREATE TABLE nsp_p ($columns, $computed, PRIMARY KEY (id))")
    bulk("nsp_p", docs)
    ddl(s"CREATE TABLE nsp_empty ($columns, PRIMARY KEY (id))")
  }

  private def answers(sql: String, column: String, expected: Seq[String]): Unit = {
    val got = byId(sql, column)
    withClue(s"[$sql] -> $got: ") {
      rowIds.zip(expected).foreach { case (id, value) =>
        withClue(s"$id: ") {
          got.getOrElse(id, "<no row>") shouldBe value
        }
      }
    }
  }

  // ------------------------------------------------------------------------------ IS NULL

  behavior of "IS [NOT] NULL inside a script (TF-1b)"

  it should "answer SQL in a script field, over every type, an object path and a cast" in {
    nullTests.foreach { case (_, e, _, expected) =>
      answers(s"SELECT id, $e AS r FROM $src", "r", expected)
    }
  }

  it should "answer SQL in an ingest processor (SCRIPT AS), a date cast included" in {
    nullTests.foreach { case (id, e, _, expected) =>
      withClue(s"p_$id = $e: ") {
        answers(s"SELECT id, p_$id FROM nsp_p", s"p_$id", expected)
      }
    }
  }

  it should "answer SQL in a filter script, alone, under OR beside an index predicate, and cast" in {
    Seq(
      "CASE WHEN n IS NULL THEN 1 ELSE 0 END = 1"              -> Set("r3", "r4"),
      "CASE WHEN n IS NOT NULL THEN 1 ELSE 0 END = 1"          -> Set("r1", "r2", "r5", "r6"),
      "m > 4 OR CASE WHEN n IS NULL THEN 1 ELSE 0 END = 1"     -> Set("r3", "r4", "r5"),
      "CASE WHEN n IS NULL OR m IS NULL THEN 1 ELSE 0 END = 1" -> Set("r3", "r4"),
      "CASE WHEN d::DATE IS NULL THEN 1 ELSE 0 END = 1"        -> Set("r3", "r6"),
      "CASE WHEN o.p IS NULL THEN 1 ELSE 0 END = 1"            -> Set("r2", "r3", "r4", "r6"),
      // the control: ISNULL answered right before
      "CASE WHEN ISNULL(n) THEN 1 ELSE 0 END = 1" -> Set("r3", "r4")
    ).foreach { case (where, expected) =>
      val sql = s"SELECT id FROM $src WHERE $where"
      withClue(s"[$sql]: ") {
        ids(sql) shouldBe expected
      }
    }
  }

  it should "answer SQL in ORDER BY" in {
    val sql = s"SELECT id FROM $src ORDER BY CASE WHEN n IS NULL THEN 1 ELSE 0 END, id"
    withClue(s"[$sql]: ") {
      orderedIds(sql) shouldBe Seq("r1", "r2", "r5", "r6", "r3", "r4")
    }
  }

  it should "answer SQL as a GROUP BY key, inside SUM, and in HAVING over it" in {
    val key = "CASE WHEN n IS NULL THEN 'n' ELSE 'v' END"
    grouped(s"SELECT $key AS g, COUNT(*) AS c FROM $src GROUP BY g", "g", "c") shouldBe
    Map("n" -> "2", "v" -> "4")
    grouped(s"SELECT $key AS g, COUNT(*) AS c FROM $src GROUP BY $key", "g", "c") shouldBe
    Map("n" -> "2", "v" -> "4")
    val sum = "SUM(CASE WHEN n IS NULL THEN 1 ELSE 0 END)"
    rows(s"SELECT $sum AS nn FROM $src").map(r => norm(r.getOrElse("nn", null))) shouldBe Seq("2")
    // DuckDB's `k = NULL` group (r6, whose `n` has a value): TF-2c, answered
    grouped(s"SELECT k, $sum AS nn FROM $src GROUP BY k", "k", "nn") shouldBe
    Map("a" -> "0", "b" -> "2", "c" -> "0", "null" -> "0")
    grouped(
      s"SELECT k, COUNT(*) AS c FROM $src GROUP BY k HAVING $sum > 0",
      "k",
      "c"
    ) shouldBe Map("b" -> "2")
  }

  it should "answer no row over an empty index" in {
    rows(s"SELECT id, CASE WHEN n IS NULL THEN 'n' ELSE 'v' END AS r FROM nsp_empty") shouldBe empty
  }

  // ------------------------------------------------------------------------------ simple CASE

  behavior of "a simple numeric / boolean CASE (TF-1b)"

  it should "not match NULL with NULL in a script field" in {
    simpleCases.foreach { case (_, e, _, expected) =>
      answers(s"SELECT id, $e AS r FROM $src", "r", expected)
    }
  }

  it should "not match NULL with NULL in an ingest processor" in {
    simpleCases.foreach { case (id, e, _, expected) =>
      withClue(s"p_$id = $e: ") {
        answers(s"SELECT id, p_$id FROM nsp_p", s"p_$id", expected)
      }
    }
  }

  it should "not match NULL with NULL in a filter, ORDER BY, GROUP BY and SUM" in {
    val e = "CASE n WHEN m THEN 1 ELSE 0 END"
    ids(s"SELECT id FROM $src WHERE $e = 1") shouldBe Set("r1", "r5", "r6")
    orderedIds(s"SELECT id FROM $src ORDER BY CASE n WHEN m THEN 0 ELSE 1 END, id") shouldBe
    Seq("r1", "r5", "r6", "r2", "r3", "r4")
    grouped(s"SELECT $e AS g, COUNT(*) AS c FROM $src GROUP BY g", "g", "c") shouldBe
    Map("0" -> "3", "1" -> "3")
    rows(s"SELECT SUM($e) AS eq FROM $src").map(r => norm(r.getOrElse("eq", null))) shouldBe
    Seq("3")
  }

  // ------------------------------------------------------------------------------ TRY_CAST

  behavior of "a TRY_CAST that cannot convert"

  /** A text, and what DuckDB 1.5.5 answers for `TRY_CAST(<text> AS DATE)` and `AS TIMESTAMP`. */
  private val texts: Seq[(String, String, String, String)] = Seq(
    ("t01", "2025-01-10", "2025-01-10", "2025-01-10T00:00:00Z"),
    ("t02", "2025/01/10", "2025-01-10", "2025-01-10T00:00:00Z"),
    ("t03", "2025-1-5", "2025-01-05", "2025-01-05T00:00:00Z"),
    ("t04", "20250110", "null", "null"),
    ("t05", "2025-01", "null", "null"),
    ("t06", "10/01/2025", "null", "null"),
    ("t07", "10 January 2025", "null", "null"),
    ("t08", "2025-01-10 10:30:00", "2025-01-10", "2025-01-10T10:30:00Z"),
    ("t09", "2025-01-10T10:30:00", "2025-01-10", "2025-01-10T10:30:00Z"),
    ("t10", "2025-01-10T10:30:00Z", "2025-01-10", "2025-01-10T10:30:00Z"),
    // DuckDB's TIMESTAMP ignores the offset and answers 10:30:00; here a TIMESTAMP is an instant,
    // and a text that names an offset is the instant it spells, as `+02:00` always was
    ("t11", "2025-01-10 10:30:00+02", "2025-01-10", "2025-01-10T08:30:00Z"),
    ("t12", "2025-01-10 10:30", "2025-01-10", "2025-01-10T10:30:00Z"),
    ("t13", "2025-02-30", "null", "null"),
    ("t14", "zzz", "null", "null"),
    ("t15", "", "null", "null"),
    ("t16", "  2025-01-10  ", "2025-01-10", "null"),
    // compared to the millisecond, which is what a `date` field keeps of a computed column
    ("t17", "2025-01-10 10:30:00.123456", "2025-01-10", "2025-01-10T10:30:00.123Z"),
    ("t18", "1736503200000", "null", "null")
  )

  private lazy val castFixtures: Unit = {
    Seq("nsp_txt", "nsp_num", "nsp_inst").foreach(t => ddl(s"DROP TABLE IF EXISTS $t"))
    ddl(
      "CREATE TABLE nsp_txt (id KEYWORD, ds KEYWORD, " +
      "c_d DATE SCRIPT AS (TRY_CAST(ds AS DATE)), " +
      "c_ts TIMESTAMP SCRIPT AS (TRY_CAST(ds AS TIMESTAMP)), PRIMARY KEY (id))"
    )
    bulk(
      "nsp_txt",
      texts.map { case (id, text, _, _) => s"""{"id":"$id","ds":"$text"}""" }.toList :+
      """{"id":"t19"}"""
    )
    ddl(
      "CREATE TABLE nsp_num (id KEYWORD, g KEYWORD, s KEYWORD, n INT, " +
      "c_n VARCHAR SCRIPT AS (CASE WHEN ISNULL(TRY_CAST(s AS DOUBLE)) THEN 'n' ELSE 'v' END), " +
      "PRIMARY KEY (id))"
    )
    bulk(
      "nsp_num",
      List(
        """{"id":"1","g":"a","s":"5","n":0}""",
        """{"id":"2","g":"a","s":"abc","n":1}""",
        """{"id":"3","g":"b","s":null,"n":null}""",
        """{"id":"4","g":"b","s":"7.5","n":2}"""
      )
    )
    ddl(
      "CREATE TABLE nsp_inst (id KEYWORD, ds KEYWORD, " +
      "c_add TIMESTAMP SCRIPT AS " +
      "(TRY_CAST(DATE_ADD(TRY_CAST(ds AS TIMESTAMP), INTERVAL 1 DAY) AS TIMESTAMP)), " +
      "c_mon TIMESTAMP SCRIPT AS " +
      "(CAST(DATE_TRUNC(TRY_CAST(ds AS DATE), MONTH) AS TIMESTAMP)), PRIMARY KEY (id))"
    )
    bulk(
      "nsp_inst",
      spellings.map { case (id, text, _, _) => s"""{"id":"$id","ds":"$text"}""" }.toList
    )
  }

  /** A text, its TIMESTAMP and its DATE: three spellings of one instant, then the spaces around a
    * text (DuckDB 1.5.5 skips them, but refuses a date followed by one as a TIMESTAMP; it ignores
    * an offset and reads no zone name, where a TIMESTAMP is an instant here).
    */
  private val spellings: Seq[(String, String, String, String)] = Seq(
    ("a1", "2025-01-10 08:30:00", "2025-01-10T08:30:00Z", "2025-01-10"),
    ("a2", "2025-01-10T10:30:00+02", "2025-01-10T08:30:00Z", "2025-01-10"),
    (
      "a3",
      "2025-01-10T09:30:00+01:00[Europe/Paris]",
      "2025-01-10T08:30:00Z",
      "2025-01-10"
    ),
    ("b1", "2025-02-10 10:30:00+02 ", "2025-02-10T08:30:00Z", "2025-02-10"),
    ("b2", " 2025/03/10 10:30:00", "2025-03-10T10:30:00Z", "2025-03-10"),
    ("b3", "  2025-04-10", "2025-04-10T00:00:00Z", "2025-04-10"),
    ("b4", "2025-05-10 ", "null", "2025-05-10")
  )

  private def day(v: Any): String = v match {
    case null             => "null"
    case d: LocalDate     => d.toString
    case z: ZonedDateTime => z.withZoneSameInstant(ZoneOffset.UTC).toLocalDate.toString
    case t: LocalDateTime => t.toLocalDate.toString
    case other            => String.valueOf(other)
  }

  private def instant(v: Any): String = {
    def millis(i: Instant): String = i.truncatedTo(ChronoUnit.MILLIS).toString
    v match {
      case null             => "null"
      case z: ZonedDateTime => millis(z.toInstant)
      case t: LocalDateTime => millis(t.toInstant(ZoneOffset.UTC))
      case d: LocalDate     => millis(d.atStartOfDay(ZoneOffset.UTC).toInstant)
      case s: String        => Try(ZonedDateTime.parse(s).toInstant).map(millis).getOrElse(s)
      case other            => String.valueOf(other)
    }
  }

  /** `id -> read(column)` over the rows of `sql`, beside the row `t19`, whose text is NULL. */
  private def dates(sql: String, column: String, read: Any => String): Map[String, String] = {
    castFixtures
    rows(sql).map(r => String.valueOf(r("id")) -> read(r.getOrElse(column, null))).toMap
  }

  private val days: Map[String, String] =
    texts.map { case (id, _, d, _) => id -> d }.toMap + ("t19" -> "null")

  private val instants: Map[String, String] =
    texts.map { case (id, _, _, ts) => id -> ts }.toMap + ("t19" -> "null")

  private val dated: Set[String] = days.filter(_._2 != "null").keySet

  it should "be NULL for a DATE and a TIMESTAMP in a SELECT, and convert what DuckDB converts" in {
    // 0.26.0: the whole statement failed, "Text '20250110' could not be parsed"
    dates("SELECT id, TRY_CAST(ds AS DATE) AS r FROM nsp_txt LIMIT 100", "r", day) shouldBe days
    dates("SELECT id, TRY_CAST(ds AS TIMESTAMP) AS r FROM nsp_txt LIMIT 100", "r", instant) shouldBe
    instants
  }

  it should "be NULL for them in a computed column" in {
    // 0.26.0: a date alone stored no TIMESTAMP, nor did an unpadded date or a date-time as a DATE
    dates("SELECT id, c_d FROM nsp_txt LIMIT 100", "c_d", day) shouldBe days
    dates("SELECT id, c_ts FROM nsp_txt LIMIT 100", "c_ts", instant) shouldBe instants
  }

  it should "be NULL for them in a WHERE" in {
    castFixtures
    Seq(
      "TRY_CAST(ds AS DATE) = '2025-01-10'" -> (dated - "t03"),
      "TRY_CAST(ds AS DATE) < '2025-01-10'" -> Set("t03"),
      "TRY_CAST(ds AS TIMESTAMP) > '2025-01-10T09:00:00Z'" ->
      Set("t08", "t09", "t10", "t12", "t17"),
      "ISNULL(TRY_CAST(ds AS DATE))"         -> (days.keySet -- dated),
      "ISNOTNULL(TRY_CAST(ds AS DATE))"      -> dated,
      "ISNULL(TRY_CAST(ds AS TIMESTAMP))"    -> (days.keySet -- dated + "t16"),
      "ISNULL(TRY_CAST(ds AS DATE)) = FALSE" -> dated,
      // 0.26.0: a syntax error
      "TRY_CAST(ds AS DATE) IS NULL"     -> (days.keySet -- dated),
      "TRY_CAST(ds AS DATE) IS NOT NULL" -> dated
    ).foreach { case (where, expected) =>
      val sql = s"SELECT id FROM nsp_txt WHERE $where LIMIT 100"
      withClue(s"[$sql]: ")(ids(sql) shouldBe expected)
    }
  }

  it should "be NULL for them in a COUNT and a GROUP BY key" in {
    castFixtures
    val counts = rows(
      "SELECT COUNT(TRY_CAST(ds AS DATE)) AS cd, COUNT(TRY_CAST(ds AS TIMESTAMP)) AS ct, " +
      "COUNT(ds) AS ctext, COUNT(*) AS crows FROM nsp_txt"
    )
    withClue(s"$counts: ") {
      counts.map(r => Seq("cd", "ct", "ctext", "crows").map(c => norm(r(c)))) shouldBe
      Seq(Seq("10", "9", "18", "19"))
    }
    rows("SELECT TRY_CAST(ds AS DATE) AS k, COUNT(*) AS c FROM nsp_txt GROUP BY k")
      .map(r => day(r.getOrElse("k", null)) -> norm(r("c")))
      .toMap shouldBe Map("2025-01-10" -> "9", "2025-01-05" -> "1", "null" -> "9")
  }

  it should "convert a function's date too, and leave a plain CAST to fail" in {
    castFixtures
    // 0.26.0 read the function's date as a text: the statement failed
    dates(
      "SELECT id, TRY_CAST(CAST(ds AS DATE) AS TIMESTAMP) AS r FROM nsp_txt WHERE id = 't08'",
      "r",
      instant
    ) shouldBe Map("t08" -> "2025-01-10T00:00:00Z")
    // a function over the date, answered by 0.26.0, and over the one that does not convert
    byId(
      "SELECT id, YEAR(CAST(REPLACE(ds, '/', '-') AS DATE)) AS y FROM nsp_txt WHERE id = 't02'",
      "y"
    ) shouldBe Map("t02" -> "2025")
    byId(
      "SELECT id, YEAR(TRY_CAST(REPLACE(ds, '/', '-') AS DATE)) AS y FROM nsp_txt " +
      "WHERE id IN ('t02', 't06', 't19')",
      "y"
    ) shouldBe Map("t02" -> "2025", "t06" -> "null", "t19" -> "null")
    // the same spellings for a CAST
    val converted = dated.toSeq.sorted.map(id => s"'$id'").mkString(", ")
    dates(
      s"SELECT id, CAST(ds AS DATE) AS r FROM nsp_txt WHERE id IN ($converted) LIMIT 100",
      "r",
      day
    ) shouldBe days.filter(d => dated(d._1))
    // ... and DuckDB's refusal: a word, and a day the month does not have, which 0.26.0 read as
    // February 28, in a text and in a literal
    Seq(
      "SELECT id, CAST(ds AS DATE) AS r FROM nsp_txt WHERE id = 't14'",
      "SELECT id, CAST(ds AS DATE) AS r FROM nsp_txt WHERE id = 't13'",
      "SELECT id FROM nsp_txt WHERE CAST(c_d AS DATE) BETWEEN '2025-02-01' AND '2025-02-31'"
    ).foreach { sql =>
      // with no LIMIT the rows are streamed, and so is the failure
      val answered = scala.util.Try(rows(sql))
      withClue(s"[$sql] answered $answered: ")(answered.isFailure shouldBe true)
    }
  }

  it should "be NULL for a literal" in {
    castFixtures
    // 0.26.0 failed the statement: the literal was parsed before the `try`
    Seq("'zzz'" -> "null", "'2025-02-30'" -> "null", "'2025-1-5'" -> "2025-01-05").foreach {
      case (literal, expected) =>
        dates(s"SELECT id, TRY_CAST($literal AS DATE) AS r FROM nsp_num", "r", day) shouldBe
          Seq("1", "2", "3", "4").map(_ -> expected).toMap
    }
    ids("SELECT id FROM nsp_num WHERE TRY_CAST('zzz' AS DATE) IS NULL") shouldBe
    Set("1", "2", "3", "4")
  }

  it should "read one instant as one value, whatever offset or zone the text names" in {
    castFixtures
    dates("SELECT id, TRY_CAST(ds AS TIMESTAMP) AS r FROM nsp_inst", "r", instant) shouldBe
    spellings.map { case (id, _, ts, _) => id -> ts }.toMap
    dates("SELECT id, TRY_CAST(ds AS DATE) AS r FROM nsp_inst", "r", day) shouldBe
    spellings.map { case (id, _, _, d) => id -> d }.toMap
    // one GROUP BY key for the three spellings of one instant, and one hour of the day
    rows("SELECT TRY_CAST(ds AS TIMESTAMP) AS k, COUNT(*) AS c FROM nsp_inst GROUP BY k")
      .map(r => instant(r.getOrElse("k", null)) -> norm(r("c")))
      .toMap shouldBe spellings.groupBy(_._3).map { case (ts, same) => ts -> same.size.toString }
    byId("SELECT id, HOUR(CAST(ds AS TIMESTAMP)) AS h FROM nsp_inst WHERE ds < '2025-01-11'", "h")
      .filter(_._1.startsWith("a")) shouldBe Map("a1" -> "8", "a2" -> "8", "a3" -> "8")
  }

  it should "convert what DATE_ADD and DATE_TRUNC answer over a text" in {
    castFixtures
    // `t01` 2025-01-10, `t08` 2025-01-10 10:30:00, `t14` zzz. 0.26.0 failed each of these
    Seq(
      ("DATE_ADD(TRY_CAST(ds AS TIMESTAMP), INTERVAL 1 DAY)", "TIMESTAMP") ->
      Seq("2025-01-11T00:00:00Z", "2025-01-11T10:30:00Z"),
      ("DATE_ADD(TRY_CAST(ds AS TIMESTAMP), INTERVAL 1 DAY)", "DATE") ->
      Seq("2025-01-11", "2025-01-11"),
      ("DATE_ADD(TRY_CAST(ds AS DATE), INTERVAL 1 DAY)", "TIMESTAMP") ->
      Seq("2025-01-11T00:00:00Z", "2025-01-11T00:00:00Z"),
      ("DATE_TRUNC(TRY_CAST(ds AS DATE), MONTH)", "TIMESTAMP") ->
      Seq("2025-01-01T00:00:00Z", "2025-01-01T00:00:00Z"),
      ("DATE_TRUNC(TRY_CAST(ds AS TIMESTAMP), MONTH)", "TIMESTAMP") ->
      Seq("2025-01-01T00:00:00Z", "2025-01-01T00:00:00Z"),
      ("DATE_TRUNC(TRY_CAST(ds AS TIMESTAMP), MONTH)", "DATE") ->
      Seq("2025-01-01", "2025-01-01")
    ).foreach { case ((operand, to), expected) =>
      Seq("CAST", "TRY_CAST").foreach { cast =>
        val sql = s"SELECT id, $cast($operand AS $to) AS r FROM nsp_txt " +
          "WHERE id IN ('t01', 't08', 't14')"
        withClue(s"[$sql]: ") {
          dates(sql, "r", if (to == "DATE") day else instant) shouldBe
          Map("t01" -> expected.head, "t08" -> expected(1), "t14" -> "null")
        }
      }
    }
    // the time of day DATE_ADD moves, without a cast around it
    dates(
      "SELECT id, DATE_ADD(CAST(ds AS TIMESTAMP), INTERVAL 1 DAY) AS r FROM nsp_txt " +
      "WHERE id = 't08'",
      "r",
      instant
    ) shouldBe Map("t08" -> "2025-01-11T10:30:00Z")
    // and what reads it: a month and a day start at midnight, an hour is added to 10:30
    Seq(
      "DATE_TRUNC(DATE_ADD(CAST(ds AS TIMESTAMP), INTERVAL 1 DAY), MONTH)" ->
      "2025-01-01T00:00:00Z",
      "DATE_TRUNC(DATE_ADD(CAST(ds AS TIMESTAMP), INTERVAL 1 DAY), DAY)" ->
      "2025-01-11T00:00:00Z",
      "DATETIME_ADD(DATE_ADD(CAST(ds AS TIMESTAMP), INTERVAL 1 DAY), INTERVAL 1 HOUR)" ->
      "2025-01-11T11:30:00Z"
    ).foreach { case (e, expected) =>
      withClue(s"[$e]: ") {
        dates(s"SELECT id, $e AS r FROM nsp_txt WHERE id = 't08'", "r", instant) shouldBe
        Map("t08" -> expected)
      }
    }
    // `n` milliseconds after 1970: one day, whatever the instant
    byId(
      "SELECT id, CAST(DATE_ADD(CAST(n AS TIMESTAMP), INTERVAL 1 DAY) AS DATE) AS r " +
      "FROM nsp_num WHERE id IN ('1', '2', '4')",
      "r"
    ).values.toSet should have size 1
    // `GROUP BY` makes one group of it, and a comparison reads the day
    grouped(
      "SELECT CAST(DATE_ADD(CAST(n AS TIMESTAMP), INTERVAL 1 DAY) AS DATE) AS k, COUNT(*) AS c " +
      "FROM nsp_num WHERE id IN ('1', '2', '4') " +
      "GROUP BY CAST(DATE_ADD(CAST(n AS TIMESTAMP), INTERVAL 1 DAY) AS DATE)",
      "k",
      "c"
    ).values.toSeq shouldBe Seq("3")
    ids(
      "SELECT id FROM nsp_num WHERE " +
      "CAST(DATE_ADD(CAST(n AS TIMESTAMP), INTERVAL 1 DAY) AS DATE) = '1970-01-02'"
    ) shouldBe Set("1", "2", "4")
    // no row is a date: NULL, as DuckDB
    byId(
      "SELECT id, YEAR(TRY_CAST('zzz' AS DATE)) AS r FROM nsp_num WHERE id = '1'",
      "r"
    ) shouldBe Map("1" -> "null")
    ids(
      "SELECT id FROM nsp_txt WHERE CAST(DATE_TRUNC(TRY_CAST(ds AS DATE), MONTH) AS TIMESTAMP) " +
      "> '2024-12-31T00:00:00Z' AND id IN ('t01', 't08', 't14')"
    ) shouldBe Set("t01", "t08")
    // in a computed column: 0.26.0 stored nothing
    dates("SELECT id, c_add FROM nsp_inst", "c_add", instant) shouldBe Map(
      "a1" -> "2025-01-11T08:30:00Z",
      "a2" -> "2025-01-11T08:30:00Z",
      "a3" -> "2025-01-11T08:30:00Z",
      "b1" -> "2025-02-11T08:30:00Z",
      "b2" -> "2025-03-11T10:30:00Z",
      "b3" -> "2025-04-11T00:00:00Z",
      "b4" -> "null"
    )
    dates("SELECT id, c_mon FROM nsp_inst", "c_mon", instant) shouldBe
    spellings.map { case (id, _, _, d) => id -> s"${d.take(8)}01T00:00:00Z" }.toMap
  }

  it should "compare with a DATE what DATE_TRUNC makes of a moved DATE column" in {
    castFixtures
    Seq(
      "DATE_TRUNC(DATE_ADD(c_d, INTERVAL 1 DAY), DAY) = CAST('2025-01-11' AS DATE)" ->
      (dated - "t03"),
      "DATE_TRUNC(DATE_ADD(c_d, INTERVAL 1 MONTH), MONTH) = CAST('2025-02-01' AS DATE)" -> dated,
      "DATE_TRUNC(DATE_SUB(c_d, INTERVAL 5 DAY), MONTH) < CAST('2025-01-01' AS DATE)" ->
      Set("t03")
    ).foreach { case (where, expected) =>
      withClue(s"$where: ") {
        ids(s"SELECT id FROM nsp_txt WHERE $where LIMIT 100") shouldBe expected
      }
    }
  }

  behavior of "a cast of a text"

  it should "convert a text cast to CHAR before" in {
    castFixtures
    byId(
      "SELECT id, CAST(CAST(s AS CHAR(10)) AS INT) AS v FROM nsp_num WHERE id = '1'",
      "v"
    ) shouldBe Map("1" -> "5")
    byId("SELECT id, TRY_CAST(CAST(s AS CHAR) AS DOUBLE) AS v FROM nsp_num", "v") shouldBe
    Map("1" -> "5", "2" -> "null", "3" -> "null", "4" -> "7.5")
    ids("SELECT id FROM nsp_num WHERE TRY_CAST(CAST(s AS CHAR(10)) AS DOUBLE) > 6") shouldBe Set(
      "4"
    )
    dates(
      "SELECT id, CAST(CAST(ds AS CHAR(10)) AS DATE) AS r FROM nsp_txt WHERE id IN ('t01', 't03')",
      "r",
      day
    ) shouldBe Map("t01" -> "2025-01-10", "t03" -> "2025-01-05")
  }

  it should "be NULL over a function of a NULL column" in {
    castFixtures
    // 0.26.0 failed the statement on the row whose `s` is NULL, or answered the text "null"
    Seq(
      "CAST(REPLACE(s, 'abc', '1') AS DOUBLE)" -> Seq("5", "1", "null", "7.5"),
      "CAST(CAST(REPLACE(s, 'abc', '1') AS DOUBLE) AS VARCHAR)" ->
      Seq("5.0", "1.0", "null", "7.5"),
      "TRY_CAST(TRIM(s) AS DOUBLE)"                         -> Seq("5", "null", "null", "7.5"),
      "CAST(LENGTH(s) AS DOUBLE)"                           -> Seq("1", "3", "null", "3"),
      "CAST(LENGTH(s) AS VARCHAR)"                          -> Seq("1", "3", "null", "3"),
      "COALESCE(CAST(REPLACE(s, 'abc', '1') AS DOUBLE), 0)" -> Seq("5", "1", "0", "7.5")
    ).foreach { case (e, expected) =>
      val sql = s"SELECT id, $e AS v FROM nsp_num"
      withClue(s"[$sql]: ") {
        byId(sql, "v") shouldBe Seq("1", "2", "3", "4").zip(expected).toMap
      }
    }
  }

  behavior of "a TRY_CAST that cannot convert, in every clause"

  it should "be NULL for a number in every aggregate" in {
    castFixtures
    Seq(
      // 0.26.0: 3, the texts of the column
      "COUNT(TRY_CAST(s AS DOUBLE))" -> "2",
      // 0.26.0 refused every COUNT of an expression that names no column
      "COUNT(COALESCE(s, 'z'))"           -> "4",
      "COUNT(NULLIF(n, 0))"               -> "2",
      "COUNT(CASE WHEN n > 0 THEN 1 END)" -> "2",
      "COUNT(UPPER(s))"                   -> "3",
      "COUNT(n + 1)"                      -> "3",
      // a division by zero is NULL here (documentation, operators); it is NaN in DuckDB, which
      // counts it: 3
      "COUNT(n / n)" -> "2",
      // 0.26.0 refused an aggregate of a number made of a text
      "SUM(TRY_CAST(s AS DOUBLE))" -> "12.5",
      "AVG(TRY_CAST(s AS DOUBLE))" -> "6.25",
      "MIN(TRY_CAST(s AS DOUBLE))" -> "5",
      "MAX(TRY_CAST(s AS DOUBLE))" -> "7.5"
    ).foreach { case (aggregate, expected) =>
      val sql = s"SELECT $aggregate AS v FROM nsp_num"
      withClue(s"[$sql]: ")(rows(sql).map(r => norm(r.getOrElse("v", null))) shouldBe Seq(expected))
    }
    val byGroup = rows(
      "SELECT g, COUNT(TRY_CAST(s AS DOUBLE)) AS c, SUM(TRY_CAST(s AS DOUBLE)) AS total, " +
      "AVG(TRY_CAST(s AS DOUBLE)) AS mean FROM nsp_num GROUP BY g"
    )
    withClue(s"$byGroup: ") {
      byGroup
        .map(r => norm(r("g")) -> Seq("c", "total", "mean").map(c => norm(r(c))))
        .toMap shouldBe Map("a" -> Seq("1", "5", "5"), "b" -> Seq("1", "7.5", "7.5"))
    }
    grouped(
      "SELECT g, COUNT(*) AS c FROM nsp_num GROUP BY g HAVING SUM(TRY_CAST(s AS DOUBLE)) > 6",
      "g",
      "c"
    ) shouldBe Map("b" -> "2")
    grouped(
      "SELECT TRY_CAST(s AS DOUBLE) AS k, COUNT(*) AS c FROM nsp_num GROUP BY k",
      "k",
      "c"
    ) shouldBe
    Map("5" -> "1", "7.5" -> "1", "null" -> "2")
    byId(
      "SELECT id, COUNT(TRY_CAST(s AS DOUBLE)) OVER (PARTITION BY g) AS w FROM nsp_num",
      "w"
    ) shouldBe
    Map("1" -> "1", "2" -> "1", "3" -> "1", "4" -> "1")
  }

  it should "be NULL for an AVG of a group where nothing converts" in {
    castFixtures
    // the Elasticsearch 8 client reads the null of a metric as 0: the count of its values, sent
    // beside it, runs the same script
    grouped(
      "SELECT g, AVG(TRY_CAST(s AS DOUBLE)) AS m FROM nsp_num WHERE id IN ('2', '4') GROUP BY g",
      "g",
      "m"
    ) shouldBe Map("a" -> "null", "b" -> "7.5")
    grouped(
      "SELECT g, COUNT(*) AS c FROM nsp_num WHERE id IN ('2', '4') GROUP BY g " +
      "HAVING AVG(TRY_CAST(s AS DOUBLE)) IS NULL",
      "g",
      "c"
    ) shouldBe Map("a" -> "1")
  }

  it should "be NULL for IS NULL and IS NOT NULL" in {
    castFixtures
    // 0.26.0: each of these was a syntax error
    Seq(
      "TRY_CAST(s AS DOUBLE) IS NULL"                  -> Set("2", "3"),
      "TRY_CAST(s AS DOUBLE) IS NOT NULL"              -> Set("1", "4"),
      "n > 0 AND NOT TRY_CAST(s AS DOUBLE) IS NULL"    -> Set("4"),
      "n = 1 OR TRY_CAST(s AS DOUBLE) IS NOT NULL"     -> Set("1", "2", "4"),
      "CAST(REPLACE(s, 'abc', '1') AS DOUBLE) IS NULL" -> Set("3"),
      "UPPER(s) IS NULL"                               -> Set("3"),
      "COALESCE(s, 'z') IS NOT NULL"                   -> Set("1", "2", "3", "4"),
      "NULLIF(n, 0) IS NULL"                           -> Set("1", "3"),
      "CASE WHEN n > 0 THEN 1 END IS NULL"             -> Set("1", "3")
    ).foreach { case (where, expected) =>
      val sql = s"SELECT id FROM nsp_num WHERE $where"
      withClue(s"[$sql]: ")(ids(sql) shouldBe expected)
    }
    byId(
      "SELECT id, CASE WHEN TRY_CAST(s AS DOUBLE) IS NULL THEN 'n' ELSE 'v' END AS r FROM nsp_num",
      "r"
    ) shouldBe Map("1" -> "v", "2" -> "n", "3" -> "n", "4" -> "v")
  }

  it should "be NULL for ISNULL and ISNOTNULL in every clause" in {
    castFixtures
    // 0.26.0 tested the column: 'abc' (2) was not NULL
    ids("SELECT id FROM nsp_num WHERE ISNULL(TRY_CAST(s AS DOUBLE))") shouldBe Set("2", "3")
    ids("SELECT id FROM nsp_num WHERE ISNOTNULL(TRY_CAST(s AS DOUBLE))") shouldBe Set("1", "4")
    Seq(
      "ISNULL(TRY_CAST(s AS DOUBLE))" -> Seq("false", "true", "true", "false"),
      "ISNULL(NULLIF(n, 0))"          -> Seq("true", "false", "true", "false"),
      "ISNULL(COALESCE(s, 'z'))"      -> Seq("false", "false", "false", "false"),
      "CASE WHEN ISNULL(TRY_CAST(s AS DOUBLE)) THEN 'n' ELSE 'v' END" -> Seq("v", "n", "n", "v")
    ).foreach { case (e, expected) =>
      val sql = s"SELECT id, $e AS r FROM nsp_num"
      withClue(s"[$sql]: ") {
        byId(sql, "r") shouldBe Seq("1", "2", "3", "4").zip(expected).toMap
      }
    }
    byId("SELECT id, c_n FROM nsp_num", "c_n") shouldBe
    Map("1" -> "v", "2" -> "n", "3" -> "n", "4" -> "v")
  }

  // ------------------------------------------------------------------------------ the repair

  behavior of "ALTER TABLE over a processor stored by 0.25.0 (TF-1b)"

  private lazy val pipelines: PipelineApi = client.asInstanceOf[PipelineApi]

  private def storedPipeline(name: String): ObjectNode = pipelines.getPipeline(name) match {
    case ElasticSuccess(Some(json)) => mapper.readTree(json).asInstanceOf[ObjectNode]
    case other                      => fail(s"pipeline $name: $other")
  }

  /** The script processors of `p` that compute `out`. */
  private def outScripts(p: ObjectNode): Seq[ObjectNode] = {
    val all = p.path("processors")
    (0 until all.size()).flatMap { i =>
      all.get(i).path("script") match {
        case s: ObjectNode if s.path("source").asText("").contains("ctx.out") => Some(s)
        case _                                                                => None
      }
    }
  }

  private def outSource(name: String): String = outScripts(storedPipeline(name)) match {
    case Seq(s) => s.path("source").asText()
    case other  => fail(s"pipeline $name: expected one `out` script processor, got $other")
  }

  /** Stores `source` as the `out` script of pipeline `name`, as a 0.25.0 table holds it. */
  private def plant(name: String, source: String): Unit = {
    val p = storedPipeline(name)
    outScripts(p).foreach(_.put("source", source))
    pipelines.createPipeline(name, mapper.writeValueAsString(p)) shouldBe ElasticSuccess(true)
    outSource(name) shouldBe source
  }

  private def freshTable(table: String, ddlSql: String): String = {
    val pipeline = s"${table}_ddl_default_pipeline"
    ddl(s"DROP TABLE IF EXISTS $table")
    ddl(s"DROP PIPELINE IF EXISTS $pipeline")
    ddl(ddlSql)
    pipeline
  }

  it should "rewrite the processor once, and leave an unaffected one and a current one alone" in {
    // a table whose processor 0.25.0 stored with the null test inside its own guard (P.e1)
    val pipeline = freshTable(
      "nsp_alt",
      "CREATE TABLE nsp_alt (id KEYWORD, n INT, " +
      "out VARCHAR SCRIPT AS (CASE WHEN n IS NULL THEN 'n' ELSE 'v' END), PRIMARY KEY (id))"
    )
    val rendered = outSource(pipeline)
    rendered should not include "? false :"
    plant(
      pipeline,
      "def param1 = ctx.n; def param2 = param1 == null ? false : (param1  == null ); " +
      "ctx.out = param2 ? \"n\" : \"v\""
    )
    // any ALTER, even one that changes no column, re-renders and rewrites the pipeline
    val noop = "ALTER TABLE nsp_alt ADD COLUMN IF NOT EXISTS n INT"
    ddlResult(noop) shouldBe DdlResult(true)
    outSource(pipeline) shouldBe rendered
    Seq(
      "r1" -> """{"id":"r1","n":1}""",
      "r3" -> """{"id":"r3","n":null}""",
      "r4" -> """{"id":"r4"}"""
    ).foreach { case (id, doc) =>
      api.index("nsp_alt", id, doc) match {
        case ElasticSuccess(_)     =>
        case ElasticFailure(error) => fail(s"index $id: ${error.message}")
      }
    }
    api.refresh("nsp_alt")
    byId("SELECT id, out FROM nsp_alt", "out") shouldBe Map("r1" -> "v", "r3" -> "n", "r4" -> "n")
    // once: nothing left to repair
    ddlResult(noop) shouldBe DdlResult(false)
    outSource(pipeline) shouldBe rendered

    // an unaffected processor is not rewritten
    val control = freshTable(
      "nsp_alt_ctl",
      "CREATE TABLE nsp_alt_ctl (id KEYWORD, n INT, out INT SCRIPT AS (n + 1), PRIMARY KEY (id))"
    )
    val controlSource = outSource(control)
    ddlResult("ALTER TABLE nsp_alt_ctl ADD COLUMN IF NOT EXISTS n INT") shouldBe DdlResult(false)
    outSource(control) shouldBe controlSource

    // a processor created with this version's bytes round-trips (#382)
    val current = freshTable(
      "nsp_alt_c4",
      "CREATE TABLE nsp_alt_c4 (id KEYWORD, n INT, m INT, " +
      "out INT SCRIPT AS (CASE n WHEN m THEN 1 ELSE 0 END), PRIMARY KEY (id))"
    )
    val currentSource = outSource(current)
    ddlResult("ALTER TABLE nsp_alt_c4 ADD COLUMN IF NOT EXISTS n INT") shouldBe DdlResult(false)
    outSource(current) shouldBe currentSource
  }

  it should "rewrite a TRY_CAST to a date stored before, which left its parse outside the try" in {
    val pipeline = freshTable(
      "nsp_alt_cast",
      "CREATE TABLE nsp_alt_cast (id KEYWORD, ds KEYWORD, " +
      "out DATE SCRIPT AS (TRY_CAST(ds AS DATE)), PRIMARY KEY (id))"
    )
    val rendered = outSource(pipeline)
    plant(
      pipeline,
      "def param1 = ctx.ds; def param2 = (param1 != null ? LocalDate.parse((param1)" +
      ".replace(\"/\", \"-\"), DateTimeFormatter.ofPattern(\"yyyy-MM-dd\")) : null); " +
      "def safe1 = null; try { safe1 = param2; } catch (Exception e) {} ctx.out = safe1"
    )
    val noop = "ALTER TABLE nsp_alt_cast ADD COLUMN IF NOT EXISTS ds KEYWORD"
    ddlResult(noop) shouldBe DdlResult(true)
    outSource(pipeline) shouldBe rendered
    ddlResult(noop) shouldBe DdlResult(false)
    bulk(
      "nsp_alt_cast",
      List("""{"id":"1","ds":"2025-1-5"}""", """{"id":"2","ds":"zzz"}""", """{"id":"3"}""")
    )
    rows("SELECT id, out FROM nsp_alt_cast")
      .map(r => String.valueOf(r("id")) -> day(r.getOrElse("out", null)))
      .toMap shouldBe Map("1" -> "2025-01-05", "2" -> "null", "3" -> "null")
  }
}
