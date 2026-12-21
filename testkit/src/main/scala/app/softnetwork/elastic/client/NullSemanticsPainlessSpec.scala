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

import scala.concurrent.Await
import scala.concurrent.duration._
import scala.language.implicitConversions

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
  *
  * Six rows: present values, explicit `null`s (r3) and missing fields (r4, and some in r2 / r5 /
  * r6), an empty object and a `null` member for the object path. Fixtures `nsp_*`. A GROUP BY
  * compares without DuckDB's `k = NULL` group: a level builds no NULL group (a known limitation of
  * its own).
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
    // DuckDB's `k = NULL` group (r6) is not built by a GROUP BY level: compared without it
    (grouped(s"SELECT k, $sum AS nn FROM $src GROUP BY k", "k", "nn") - "null") shouldBe
    Map("a" -> "0", "b" -> "2", "c" -> "0")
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
}
