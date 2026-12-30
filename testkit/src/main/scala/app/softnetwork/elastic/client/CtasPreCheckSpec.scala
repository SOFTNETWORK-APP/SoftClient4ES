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
import akka.stream.scaladsl.Sink
import app.softnetwork.elastic.client.result._
import app.softnetwork.elastic.client.spi.ElasticClientFactory
import app.softnetwork.elastic.scalatest.ElasticDockerTestKit
import app.softnetwork.elastic.sql.`type`.SQLTypes
import app.softnetwork.persistence.generateUUID
import org.scalatest.flatspec.AnyFlatSpecLike
import org.scalatest.matchers.should.Matchers
import org.slf4j.{Logger, LoggerFactory}

import scala.concurrent.Await
import scala.concurrent.duration._
import scala.util.Try

/** A `CREATE [OR REPLACE] TABLE … AS SELECT` whose SELECT the run refuses is refused before its
  * target is touched, with the bare SELECT's own refusal; one the run accepts stores what the bare
  * SELECT answers. Outside this guarantee, so without a cell here: a WHERE subquery's own refusals
  * (its body's, its answer's), which come when the statement runs
  * (`TableExecutor.judgedPopulation`): an `OR REPLACE` target is then left as it was, too
  * ([[CreateOrReplaceSpec]]).
  *
  * Before, MEASURED at RUN level on Elasticsearch 8.18.3: each `CREATE OR REPLACE` below answered
  * the same refusal AFTER deleting its target, which was left empty; the plain `CREATE TABLE` left
  * an empty new table behind; over a list one member of which does not exist, the target was
  * emptied and Elasticsearch's `index_not_found_exception` answered. The CTAS judged its SELECT by
  * its FIRST source's schema alone, while the run reads the merged schema of a list of indices, its
  * date literals and its sources' existence.
  *
  * Every oracle is the bare SELECT's answer (or `DESCRIBE`'s, for a missing member: the bare SELECT
  * has no 4xx there, its search fails); the indices hold several shards.
  */
trait CtasPreCheckSpec extends AnyFlatSpecLike with ElasticDockerTestKit with Matchers {

  lazy val log: Logger = LoggerFactory.getLogger(getClass.getName)

  implicit val system: ActorSystem = ActorSystem(generateUUID())

  lazy val client: ElasticClientApi = ElasticClientFactory.create(elasticConfig)

  // ---- fixtures ---------------------------------------------------------------------------------

  private val threeShards = """{"number_of_shards": 3, "number_of_replicas": 0}"""

  private val window300 =
    """{"number_of_shards": 3, "number_of_replicas": 0, "max_inner_result_window": 300}"""

  /** The `CREATE OR REPLACE` target, holding `t1` before every cell. */
  private val tgt = "ctpc_tgt"

  /** A plain `CREATE TABLE` target, absent before. */
  private val fresh = "ctpc_new"

  /** `pz` mapped `date` (custom format) in one, `keyword` in the other. */
  private val pa = "ctpc_pa"
  private val pb = "ctpc_pb"
  private val pPattern = "ctpc_p*"

  /** `index.max_inner_result_window` 300 in the first, unset (100) in the second. */
  private val wa = "ctpc_wa"
  private val wb = "ctpc_wb"

  /** `tags` mapped `keyword` in the first, declared `ARRAY<KEYWORD>` in the second. */
  private val la = "ctpc_la"
  private val lb = "ctpc_lb"

  /** No `items` in the first, `items ARRAY<STRUCT>` declared in the second. */
  private val oa = "ctpc_oa"
  private val ob = "ctpc_ob"

  /** No `d` in the first, `d` mapped `date` in the second. */
  private val ta = "ctpc_ta"
  private val tb = "ctpc_tb"

  /** `d` declared TIMESTAMP by its `CREATE TABLE`. */
  private val dd = "ctpc_d"

  /** Never created. */
  private val missing = "ctpc_zmissing"

  /** `v` mapped `boolean` and NO document in the first, `integer` in the second. */
  private val ve = "ctpc_ve"
  private val yb = "ctpc_yb"

  /** The only index `ctpc_e*` matches: `ctpc_e*,-ctpc_e1` matches none. */
  private val e1 = "ctpc_e1"
  private val ePattern = "ctpc_e*"

  private lazy val indices: Seq[String] =
    Seq(tgt, fresh, pa, pb, wa, wb, la, lb, oa, ob, ta, tb, dd, missing, ve, yb, e1)

  private def run(sql: String): ElasticResult[QueryResult] =
    Await.result(client.run(sql), 60.seconds)

  private def ddl(sql: String): Unit =
    run(sql) match {
      case ElasticSuccess(_)     => ()
      case ElasticFailure(error) => fail(s"[$sql] failed: ${error.message}")
    }

  private def drop(index: String): Unit = {
    Try(run(s"DROP TABLE IF EXISTS $index"))
    Try(client.deleteIndex(index))
    ()
  }

  private def put(index: String, documents: Seq[(String, String)]): Unit = {
    documents.foreach { case (id, source) =>
      client.index(index, id, source) match {
        case ElasticSuccess(true) =>
        case other                => fail(s"indexing $id into $index: $other")
      }
    }
    client.refresh(index)
    ()
  }

  private def load(
    index: String,
    mapping: String,
    documents: Seq[(String, String)],
    settings: String = threeShards
  ): Unit = {
    client.createIndex(index, settings = settings).get shouldBe true
    client.setMapping(index, mapping).get shouldBe true
    put(index, documents)
  }

  /** The `OR REPLACE` target as every cell finds it: one document, `t1`. */
  private def restoreTarget(): Unit = {
    drop(tgt)
    load(tgt, """{"properties": {"id": {"type": "keyword"}}}""", Seq("t1" -> """{"id":"t1"}"""))
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    indices.foreach(drop)
    // a format every major parses, Joda (ES 6) and java.time alike
    load(
      pa,
      """{"properties": {"id": {"type": "keyword"}, "n": {"type": "integer"},
        | "pz": {"type": "date", "format": "yyyy-MM-dd HH:mm"}}}""".stripMargin,
      Seq(
        "pa1" -> """{"id":"pa1","n":1,"pz":"2024-01-31 10:30"}""",
        "pa2" -> """{"id":"pa2","n":2,"pz":"2024-01-31 10:30"}"""
      )
    )
    load(
      pb,
      """{"properties": {"id": {"type": "keyword"}, "n": {"type": "integer"},
        | "pz": {"type": "keyword"}}}""".stripMargin,
      Seq("pb1" -> """{"id":"pb1","n":4,"pz":"x"}""", "pb2" -> """{"id":"pb2","n":8,"pz":"x"}""")
    )
    val wMapping = """{"properties": {"id": {"type": "keyword"}, "pk": {"type": "keyword"}}}"""
    load(
      wa,
      wMapping,
      Seq(
        "wa1" -> """{"id":"wa1","pk":"k1"}""",
        "wa2" -> """{"id":"wa2","pk":"k1"}""",
        "wa3" -> """{"id":"wa3","pk":"k2"}"""
      ),
      window300
    )
    load(
      wb,
      wMapping,
      Seq("wb1" -> """{"id":"wb1","pk":"k1"}""", "wb2" -> """{"id":"wb2","pk":"k2"}""")
    )
    load(
      la,
      """{"properties": {"id": {"type": "keyword"}, "n": {"type": "integer"},
        | "tags": {"type": "keyword"}}}""".stripMargin,
      Seq(
        "la1" -> """{"id":"la1","n":1,"tags":"x"}""",
        "la2" -> """{"id":"la2","n":2,"tags":"y"}"""
      )
    )
    ddl(s"CREATE TABLE $lb (id KEYWORD, n INT, tags ARRAY<KEYWORD>, PRIMARY KEY (id))")
    put(
      lb,
      Seq(
        "lb1" -> """{"id":"lb1","n":4,"tags":["x","y"]}""",
        "lb2" -> """{"id":"lb2","n":8,"tags":["x"]}"""
      )
    )
    val idN = """{"properties": {"id": {"type": "keyword"}, "n": {"type": "integer"}}}"""
    load(oa, idN, Seq("oa1" -> """{"id":"oa1","n":1}""", "oa2" -> """{"id":"oa2","n":2}"""))
    ddl(
      s"CREATE TABLE $ob (id KEYWORD, n INT, items ARRAY<STRUCT> FIELDS (sku KEYWORD), PRIMARY KEY (id))"
    )
    put(
      ob,
      Seq(
        "ob1" -> """{"id":"ob1","n":4,"items":[{"sku":"a"},{"sku":"b"}]}""",
        "ob2" -> """{"id":"ob2","n":8,"items":[{"sku":"a"}]}"""
      )
    )
    load(ta, idN, Seq("ta1" -> """{"id":"ta1","n":1}""", "ta2" -> """{"id":"ta2","n":2}"""))
    load(
      tb,
      """{"properties": {"id": {"type": "keyword"}, "n": {"type": "integer"},
        | "d": {"type": "date"}}}""".stripMargin,
      Seq(
        "tb1" -> """{"id":"tb1","n":4,"d":"2024-01-31T10:30:00Z"}""",
        "tb2" -> """{"id":"tb2","n":8,"d":"2024-02-01T00:00:00Z"}"""
      )
    )
    ddl(s"CREATE TABLE $dd (id KEYWORD, d TIMESTAMP, PRIMARY KEY (id))")
    put(
      dd,
      Seq(
        "d1" -> """{"id":"d1","d":"2024-01-31T10:30:00Z"}""",
        "d2" -> """{"id":"d2","d":"2024-03-01T00:00:00Z"}"""
      )
    )
    load(ve, """{"properties": {"id": {"type": "keyword"}, "v": {"type": "boolean"}}}""", Nil)
    load(
      yb,
      """{"properties": {"id": {"type": "keyword"}, "v": {"type": "integer"}}}""",
      Seq("yb1" -> """{"id":"yb1","v":3}""")
    )
    load(e1, idN, Seq("e11" -> """{"id":"e11","n":1}"""))
  }

  override def afterAll(): Unit = {
    indices.foreach(drop)
    super.afterAll()
  }

  // ---- reading ----------------------------------------------------------------------------------

  private def refusal(sql: String): ElasticError =
    run(sql) match {
      case ElasticFailure(error) => error
      case ElasticSuccess(other) => fail(s"[$sql] expected a refusal, got $other")
    }

  /** The rows `sql` answers, every result shape collected; a stream is drained. */
  private def rowsOf(sql: String): Seq[Map[String, Any]] =
    run(sql) match {
      case ElasticSuccess(QueryRows(rows, _, _))        => rows.map(_.toMap)
      case ElasticSuccess(QueryStructured(response, _)) => response.results.map(_.toMap)
      case ElasticSuccess(QueryStream(stream, _, _)) =>
        Await.result(stream.map(_._1.toMap).runWith(Sink.seq), 60.seconds)
      case other => fail(s"[$sql] did not answer rows: $other")
    }

  private def text(v: Any): String = v match {
    case null    => "NULL"
    case None    => "NULL"
    case Some(x) => text(x)
    case n: java.lang.Number =>
      java.math.BigDecimal.valueOf(n.doubleValue()).stripTrailingZeros.toPlainString
    case other => other.toString
  }

  /** The ids the `OR REPLACE` target holds -- `t1` while it is intact. */
  private def targetIds(): Seq[String] = {
    client.refresh(tgt)
    rowsOf(s"SELECT id FROM $tgt").map(r => text(r.getOrElse("id", null))).sorted
  }

  // ---- cells ------------------------------------------------------------------------------------

  private val m1: String = "SELECT id, n, pz, SUM(n) OVER (PARTITION BY pz) AS s FROM"

  /** (cell, SELECT, the words its refusal leads with). K0, a pattern, was refused before the delete
    * already: the control.
    */
  private lazy val refusedByTheRun: Seq[(String, String, String)] = Seq(
    (
      "K0",
      s"$m1 $pPattern",
      s"PARTITION BY pz is not supported over '$pPattern': its indices map the column as date and keyword"
    ),
    (
      "A1",
      s"$m1 $pa,$pb",
      s"PARTITION BY pz is not supported over '$pa,$pb': its indices map the column as date and keyword"
    ),
    (
      "A2",
      s"SELECT id, pk, ARRAY_AGG(id) OVER (PARTITION BY pk LIMIT 200) AS l FROM $wa,$wb",
      s"asks for more than 100 values per partition, the most Elasticsearch returns for $wa,$wb"
    ),
    (
      "A3",
      s"SELECT id, COUNT(*) OVER (PARTITION BY tags) AS c FROM $la,$lb",
      "PARTITION BY tags is not supported: the column is declared ARRAY<KEYWORD>"
    ),
    (
      "A3o",
      s"SELECT id, COUNT(*) OVER (PARTITION BY items.sku) AS c FROM $oa,$ob",
      "PARTITION BY items.sku is not supported: the column is a field of the list of objects items"
    ),
    (
      "A4",
      s"SELECT id, d + d AS x FROM $ta,$tb",
      "Type mismatch: operator + cannot be applied to TIMESTAMP and TIMESTAMP in expression: d + d"
    ),
    (
      "A4w",
      s"SELECT id, n FROM $ta,$tb WHERE d + d > 0",
      "Type mismatch: 'TIMESTAMP' is not compatible with 'BIGINT' in expression: d + d > 0"
    ),
    (
      "B",
      s"SELECT id, d FROM $dd WHERE d >= 'not-a-date'",
      "Cannot parse 'not-a-date' as a date/time value for date field 'd'"
    ),
    (
      "B2",
      s"SELECT id, d FROM $tb WHERE d >= 'not-a-date'",
      "Cannot parse 'not-a-date' as a date/time value for date field 'd'"
    )
  )

  "A CREATE OR REPLACE TABLE ... AS SELECT whose SELECT the run refuses" should "answer the bare SELECT's refusal and leave its target as it was" in {
    val failures = refusedByTheRun.flatMap { case (cell, select, lead) =>
      Try {
        val bare = refusal(select)
        bare.statusCode shouldBe Some(400)
        bare.message should include(lead)
        restoreTarget()
        val ctas = refusal(s"CREATE OR REPLACE TABLE $tgt AS $select")
        ctas.statusCode shouldBe bare.statusCode
        ctas.message shouldBe bare.message
        ctas.operation shouldBe Some("schema")
        withClue("the target after: ") {
          targetIds() shouldBe Seq("t1")
        }
      }.failed.toOption.map(t => s"$cell: ${t.getMessage}")
    }
    withClue(failures.mkString("\n", "\n", "\n")) {
      failures shouldBe empty
    }
  }

  it should "answer DESCRIBE's 404 for a list member that does not exist, and leave its target as it was (D)" in {
    val select = s"SELECT id, n FROM $pa,$missing"
    val described = client.describe(select) match {
      case ElasticFailure(error) => error
      case other                 => fail(s"[$select] described: $other")
    }
    described.statusCode shouldBe Some(404)
    described.message shouldBe s"no such index [$pa,$missing]"
    restoreTarget()
    val ctas = refusal(s"CREATE OR REPLACE TABLE $tgt AS $select")
    ctas.statusCode shouldBe Some(404)
    ctas.message shouldBe described.message
    ctas.operation shouldBe Some("schema")
    targetIds() shouldBe Seq("t1")
  }

  "A CREATE TABLE ... AS SELECT whose SELECT the run refuses" should "leave no table behind (A1n)" in {
    val select = s"$m1 $pa,$pb"
    val bare = refusal(select)
    drop(fresh)
    val ctas = refusal(s"CREATE TABLE $fresh AS $select")
    ctas.statusCode shouldBe Some(400)
    ctas.message shouldBe bare.message
    ctas.operation shouldBe Some("schema")
    client.indexExists(fresh, pattern = false) shouldBe ElasticSuccess(false)
  }

  "A CREATE OR REPLACE TABLE ... AS SELECT over a list of indices" should "store what the bare SELECT answers (S1)" in {
    val select = s"SELECT id, n FROM $pa,$pb"
    val expected = Seq("pa1" -> "1", "pa2" -> "2", "pb1" -> "4", "pb2" -> "8")
    rowsOf(select).map(r => text(r("id")) -> text(r("n"))).sorted shouldBe expected
    restoreTarget()
    run(s"CREATE OR REPLACE TABLE $tgt AS $select") match {
      case ElasticSuccess(result: DmlResult) =>
        result.inserted shouldBe 4L
        result.rejected shouldBe 0L
      case other => fail(s"stored: $other")
    }
    client.refresh(tgt)
    rowsOf(s"SELECT id, n FROM $tgt").map(r => text(r("id")) -> text(r("n"))).sorted shouldBe
    expected
  }

  "A CREATE OR REPLACE TABLE ... AS SELECT over a pattern with an exclusion" should "store what the bare SELECT answers (S2)" in {
    // the exclusion's schema is read where the run reads it (`_field_caps`): judged, then run
    val select = s"SELECT id, n FROM $pPattern,-$pb"
    val expected = Seq("pa1" -> "1", "pa2" -> "2")
    rowsOf(select).map(r => text(r("id")) -> text(r("n"))).sorted shouldBe expected
    restoreTarget()
    run(s"CREATE OR REPLACE TABLE $tgt AS $select") match {
      case ElasticSuccess(result: DmlResult) =>
        result.inserted shouldBe 2L
        result.rejected shouldBe 0L
      case other => fail(s"stored: $other")
    }
    client.refresh(tgt)
    rowsOf(s"SELECT id, n FROM $tgt").map(r => text(r("id")) -> text(r("n"))).sorted shouldBe
    expected
  }

  /** Before, the CTAS judged a list by its FIRST member's mapping alone and refused this one (`v` a
    * boolean there: "Type mismatch: output 'BOOLEAN' is not compatible with input 'BIGINT'",
    * MEASURED on Elasticsearch 8.18.3), while the bare SELECT answers it: judged now by the list's
    * merged schema, where `v` has no type, as the run judges it (refused -> answered).
    */
  "A CREATE OR REPLACE TABLE ... AS SELECT over a list whose first member alone types a column the SELECT cannot use" should "store what the bare SELECT answers (X2e)" in {
    val select = s"SELECT id, v + 1 AS x FROM $ve,$yb"
    val expected = Seq("yb1" -> "4")
    rowsOf(select).map(r => text(r("id")) -> text(r("x"))).sorted shouldBe expected
    restoreTarget()
    run(s"CREATE OR REPLACE TABLE $tgt AS $select") match {
      case ElasticSuccess(result: DmlResult) =>
        result.inserted shouldBe 1L
        result.rejected shouldBe 0L
      case other => fail(s"stored: $other")
    }
    client.refresh(tgt)
    rowsOf(s"SELECT id, x FROM $tgt").map(r => text(r("id")) -> text(r("x"))).sorted shouldBe
    expected
  }

  /** An exclusion after a wildcard names no index, as Elasticsearch reads it: a list it leaves
    * empty is an empty table, 0 rows (`allow_no_indices`), for the bare SELECT, `DESCRIBE` and the
    * CTAS alike -- `DESCRIBE`, and so the CTAS's judgement, are not a missing index's 404.
    */
  "A CREATE OR REPLACE TABLE ... AS SELECT over a wildcard whose exclusion leaves no index" should "store what the bare SELECT answers: nothing (N1)" in {
    val select = s"SELECT id, n FROM $ePattern,-$e1"
    rowsOf(select) shouldBe empty
    client.describe(select) match {
      case ElasticSuccess(Some(schema)) =>
        schema.columns.map(c => c.name -> c.sqlType) shouldBe
          Seq("id" -> SQLTypes.Any, "n" -> SQLTypes.Any)
      case other => fail(s"[$select] described: $other")
    }
    restoreTarget()
    run(s"CREATE OR REPLACE TABLE $tgt AS $select") match {
      case ElasticSuccess(result: DmlResult) =>
        result.inserted shouldBe 0L
        result.rejected shouldBe 0L
      case other => fail(s"stored: $other")
    }
    client.refresh(tgt)
    rowsOf(s"SELECT id, n FROM $tgt") shouldBe empty
  }
}
