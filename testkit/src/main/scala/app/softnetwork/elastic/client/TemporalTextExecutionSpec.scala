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
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.{ArrayNode, ObjectNode}
import org.apache.http.util.EntityUtils
import org.elasticsearch.client.Request

// `_root_`: inside package app.softnetwork.elastic.client, `java` may resolve to a client's own
// `app.softnetwork.elastic.client.java` package
import _root_.java.time.{
  Instant,
  LocalDate,
  LocalDateTime,
  LocalTime,
  OffsetDateTime,
  ZoneOffset,
  ZonedDateTime
}
import _root_.java.time.format.DateTimeFormatter

import scala.collection.mutable.ListBuffer
import scala.concurrent.Await
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.language.implicitConversions
import scala.util.{Failure, Success, Try}

/** A temporal converted to text answers what SQL answers, and an ingest processor's date parse
  * answers NULL for a NULL value (story TF-1c), on a real cluster: each row is the answer DuckDB
  * 1.5.5 gives for the same statement over the same rows.
  *
  *   - `d::VARCHAR` prints `2025-01-06`, `ts::VARCHAR` `2025-01-06 10:30:00`, `ts::TIME::VARCHAR`
  *     `10:30:00` -- in a script field, a filter, a terms key and an ingest processor -- where
  *     `java.time`'s text (`2025-01-06T00:00Z`) was printed, so `d::VARCHAR = '2025-01-06'` matched
  *     no row.
  *   - A computed column (`SCRIPT AS`) over a NULL or missing date stores SQL's answer
  *     (`COALESCE(YEAR(d), 0)` stores 0), where the date parse threw and stored nothing.
  *   - A processor stored by 0.25.0, in the pipeline and in `_meta`, is rewritten by the next ALTER
  *     TABLE, and only that one: every ALTER re-derives a computed column from its stored SQL, and
  *     every table this spec creates is checked to be left alone by an ALTER that changes nothing.
  *
  * Eight rows: a date-only text, a date-time in UTC and with an offset (r5), epoch milliseconds
  * (r6), explicit `null`s (r3), missing fields (r4). Fixtures `tft_*`. A GROUP BY compares with
  * DuckDB's NULL group (TF-2c: r3 and r4). A TIME column refuses `"10:30:00"` at index (its mapping
  * is a `date`), so that row is read by the ingest simulation only.
  */
trait TemporalTextExecutionSpec extends GatewayIntegrationTestKit {
  self: ElasticTestKit =>

  private lazy val api: ElasticClientApi = client.asInstanceOf[ElasticClientApi]

  private lazy val pipelines: PipelineApi = client.asInstanceOf[PipelineApi]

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

  private def bulk(index: String, docs: Seq[(String, String)]): Unit = {
    implicit val bulkOptions: BulkOptions = BulkOptions(defaultIndex = index, logEvery = 100000)
    implicit def listToSource[T](list: List[T]): Source[T, NotUsed] =
      Source.fromIterator(() => list.iterator)
    api.bulk[String](docs.map(_._2).toList, identity, idKey = Some(Set("id"))) match {
      case ElasticSuccess(_)     =>
      case ElasticFailure(error) => fail(s"bulk into $index failed: ${error.message}")
    }
    api.refresh(index)
  }

  // ---------------------------------------------------------------------------- the values

  private val N = "null"

  private val iso = DateTimeFormatter.ISO_LOCAL_DATE_TIME

  /** `value` as DuckDB prints it: a number by its value (`2`, `2.0` and `2L` alike), a `java.time`
    * value by SQL's text of its type, anything else as text.
    */
  private def norm(v: Any): String = v match {
    case null              => N
    case n: Number         => BigDecimal(n.toString).bigDecimal.stripTrailingZeros.toPlainString
    case t: LocalTime      => t.format(DateTimeFormatter.ISO_LOCAL_TIME)
    case d: LocalDate      => d.toString
    case dt: LocalDateTime => dt.format(iso).replace('T', ' ')
    case other             => String.valueOf(other)
  }

  /** A timestamp, whatever carries it, as SQL's TIMESTAMP text in UTC. */
  private def timestampText(v: Any): String = {
    val instant: Option[Instant] = v match {
      case null                     => None
      case i: Instant               => Some(i)
      case z: ZonedDateTime         => Some(z.toInstant)
      case o: OffsetDateTime        => Some(o.toInstant)
      case l: LocalDateTime         => Some(l.toInstant(ZoneOffset.UTC))
      case d: LocalDate             => Some(d.atStartOfDay(ZoneOffset.UTC).toInstant)
      case d: _root_.java.util.Date => Some(Instant.ofEpochMilli(d.getTime))
      case n: Number                => Some(Instant.ofEpochMilli(n.longValue()))
      case other =>
        val s = String.valueOf(other).trim
        Try(ZonedDateTime.parse(s).toInstant)
          .orElse(Try(OffsetDateTime.parse(s).toInstant))
          .orElse(Try(LocalDateTime.parse(s.replace(' ', 'T')).toInstant(ZoneOffset.UTC)))
          .orElse(Try(LocalDate.parse(s).atStartOfDay(ZoneOffset.UTC).toInstant))
          .orElse(Try(Instant.ofEpochMilli(s.toLong)))
          .toOption
    }
    v match {
      case null => N
      case _ =>
        instant
          .map(_.atOffset(ZoneOffset.UTC).toLocalDateTime.format(iso).replace('T', ' '))
          .getOrElse(String.valueOf(v))
    }
  }

  /** A DATE, whatever carries it, as SQL's DATE text: a `LocalDate`, or a timestamp at its UTC
    * midnight. A timestamp with a time of day is shown whole: a DATE column holding one is no DATE.
    */
  private def dateText(v: Any): String = v match {
    case null         => N
    case d: LocalDate => norm(d)
    case other =>
      val ts = timestampText(other)
      if (ts.endsWith(" 00:00:00")) ts.take(10) else ts
  }

  /** A TIME, whatever carries it, as SQL's TIME text: a `LocalTime`, or the UTC time of day of a
    * timestamp (a TIME column is mapped `date`, its values are written `1970-01-01T…Z`).
    */
  private def timeText(v: Any): String = v match {
    case null         => N
    case t: LocalTime => norm(t)
    case other =>
      val ts = timestampText(other)
      if (ts.length > 11 && ts.charAt(10) == ' ') ts.drop(11) else ts
  }

  private val rowIds = Seq("r1", "r2", "r3", "r4", "r5", "r6", "r7", "r8")

  private val dText =
    Seq("2025-01-06", "2025-01-20", N, N, "2025-01-31", "2025-01-06", "1999-12-31", "2025-01-06")

  private val tsText = Seq(
    "2025-01-06 10:30:00",
    "2025-01-20 00:00:00",
    N,
    N,
    "2025-01-31 23:59:59.999",
    "2025-01-06 10:30:05.12",
    "1970-01-01 00:00:00",
    "2025-01-06 10:30:00.5"
  )

  private val dtText = Seq(
    "2025-01-06 10:30:00",
    "2025-01-20 00:00:00",
    N,
    N,
    "2025-01-31 23:59:59.999",
    "2025-01-06 10:30:05.12",
    "2025-01-06 10:30:05",
    "2025-01-06 10:30:00.5"
  )

  private def textOf(c: String): Seq[String] = c match {
    case "d"  => dText
    case "ts" => tsText
    case _    => dtText
  }

  private def valued(v: Seq[String])(f: String => String): Seq[String] =
    v.map(x => if (x == N) N else f(x))

  private def orElse(v: Seq[String], other: String): Seq[String] =
    v.map(x => if (x == N) other else x)

  /** Row r5 holds `2025-01-31T22:30:00+02:00` in the DATE column: a query reads the instant
    * (`20:30` UTC), an ingest processor its UTC day (A-2).
    */
  private def r5(v: Seq[String], value: String): Seq[String] = v.updated(4, value)

  /** (form, text conversion of the temporal column `c`). */
  private def forms(c: String): Seq[(String, String)] = Seq(
    "v1"  -> s"$c::VARCHAR",
    "v2"  -> s"CAST($c AS VARCHAR)",
    "v3"  -> s"CONVERT($c, VARCHAR)",
    "v4"  -> s"TRY_CAST($c AS VARCHAR)",
    "v5"  -> s"CAST($c AS TEXT)",
    "v6"  -> s"$c::DATE::VARCHAR",
    "v7"  -> s"$c::TIME::VARCHAR",
    "v8"  -> s"$c::TIMESTAMP::VARCHAR",
    "v9"  -> s"DATE_TRUNC($c, MONTH)::VARCHAR",
    "v10" -> s"CASE WHEN $c IS NULL THEN 'n' ELSE $c::VARCHAR END",
    "v11" -> s"CASE WHEN $c::DATE IS NULL THEN 'n' ELSE $c::VARCHAR END",
    "v12" -> s"COALESCE($c::VARCHAR, 'none')",
    "v13" -> s"CONCAT($c, '|')",
    "v14" -> s"LENGTH($c::VARCHAR)",
    "v15" -> s"CAST(CASE WHEN n > 4 THEN $c ELSE NULL END AS VARCHAR)"
  )

  /** DuckDB 1.5.5's answer to form `form` over `c`, r1..r8; `query` = read in a query. DuckDB
    * refuses DATE -> TIME: the engine's TIME is the expected value there (DS-2).
    */
  private def expected(c: String, form: String, query: Boolean): Seq[String] = {
    val v = textOf(c)
    form match {
      case "v6" => valued(v)(_.take(10))
      case "v7" if c == "d" =>
        val midnight = valued(v)(_ => "00:00:00")
        if (query) r5(midnight, "20:30:00") else midnight
      case "v7" => valued(v)(_.drop(11))
      case "v8" if c == "d" =>
        val ts = valued(v)(_ + " 00:00:00")
        if (query) r5(ts, "2025-01-31 20:30:00") else ts
      case "v9"          => valued(v)(_.take(7) + "-01 00:00:00")
      case "v10" | "v11" => orElse(v, "n")
      case "v12"         => orElse(v, "none")
      case "v13"         => v.map(x => if (x == N) "|" else x + "|")
      case "v14"         => valued(v)(_.length.toString)
      case "v15"         => v.zipWithIndex.map { case (x, i) => if (i < 4) N else x }
      case _             => v
    }
  }

  // ---------------------------------------------------------------------------- the fixtures

  private val src = "tft_src"
  private val raw = "tft_raw"
  private val emptyTable = "tft_empty"
  private val timeTable = "tft_time"

  private val columns = "id KEYWORD, n INT, d DATE, ts TIMESTAMP, dt DATETIME"

  private val docs: Seq[(String, String)] = Seq(
    "r1" -> """{"id":"r1","n":1,"d":"2025-01-06","ts":"2025-01-06T10:30:00Z","dt":"2025-01-06T10:30:00"}""",
    "r2" -> """{"id":"r2","n":2,"d":"2025-01-20","ts":"2025-01-20T00:00:00Z","dt":"2025-01-20T00:00:00"}""",
    "r3" -> """{"id":"r3","n":null,"d":null,"ts":null,"dt":null}""",
    "r4" -> """{"id":"r4","n":4}""",
    "r5" -> """{"id":"r5","n":5,"d":"2025-01-31T22:30:00+02:00","ts":"2025-01-31T23:59:59.999Z","dt":"2025-01-31T23:59:59.999"}""",
    "r6" -> """{"id":"r6","n":6,"d":1736121600000,"ts":1736159405120,"dt":1736159405120}""",
    "r7" -> """{"id":"r7","n":7,"d":"1999-12-31","ts":"1970-01-01T00:00:00Z","dt":"2025-01-06T10:30:05"}""",
    "r8" -> """{"id":"r8","n":8,"d":"2025-01-06","ts":"2025-01-06T10:30:00.5Z","dt":"2025-01-06T10:30:00.5"}"""
  )

  /** A text, epoch milliseconds, a date-time, an explicit null, a missing field. */
  private val timeDocs: Seq[(String, String)] = Seq(
    "t1" -> """{"id":"t1","t":"10:30:00"}""",
    "t2" -> """{"id":"t2","t":37800000}""",
    "t3" -> """{"id":"t3","t":"1970-01-01T10:30:05Z"}""",
    "t4" -> """{"id":"t4","t":null}""",
    "t5" -> """{"id":"t5"}"""
  )

  private val rawMapping =
    """{"properties": {"id": {"type": "keyword"}, "n": {"type": "integer"}, "d": {"type": "date"}, "ts": {"type": "date"}, "dt": {"type": "date"}}}"""

  private lazy val fixtures: Unit = {
    Seq(src, raw, emptyTable, timeTable).foreach(t => Try(exec(s"DROP TABLE IF EXISTS $t")))
    Try(api.deleteIndex(raw))
    ddl(s"CREATE TABLE $src ($columns, PRIMARY KEY (id))")
    bulk(src, docs)
    api.createIndex(raw, settings = """{"number_of_shards": 1, "number_of_replicas": 0}""") match {
      case ElasticFailure(error) => fail(s"create $raw failed: ${error.message}")
      case _                     =>
    }
    api.setMapping(raw, rawMapping) match {
      case ElasticFailure(error) => fail(s"mapping $raw failed: ${error.message}")
      case _                     =>
    }
    bulk(raw, docs)
    ddl(s"CREATE TABLE $emptyTable ($columns, PRIMARY KEY (id))")
    ddl(s"CREATE TABLE $timeTable (id KEYWORD, t TIME, PRIMARY KEY (id))")
    // t1's text is refused by the `date` mapping (recorded): it is read by the simulation only
    bulk(timeTable, timeDocs.tail)
  }

  // ---------------------------------------------------------------------------- the checks

  /** Every mismatch of a test, reported at once. */
  private def collecting(body: ListBuffer[String] => Unit): Unit = {
    val problems = ListBuffer.empty[String]
    body(problems)
    withClue(problems.mkString("\n", "\n", "\n")) {
      problems shouldBe empty
    }
  }

  /** `id -> column` over the rows of `sql`, normalised by `show`. */
  private def byId(sql: String, column: String, show: Any => String): Map[String, String] =
    rows(sql).map(r => String.valueOf(r("id")) -> show(r.getOrElse(column, null))).toMap

  private def compare(
    problems: ListBuffer[String],
    what: String,
    ids: Seq[String],
    expected: Seq[String],
    got: Map[String, String]
  ): Unit =
    ids.zip(expected).foreach { case (id, value) =>
      val answer = got.getOrElse(id, "<no row>")
      if (answer != value) problems += s"$what $id: got [$answer], expected [$value]"
    }

  private def answers(
    problems: ListBuffer[String],
    id: String,
    sql: String,
    expected: Seq[String],
    show: Any => String = norm
  ): Unit =
    attempt(problems, s"$id [$sql]")(byId(sql, "out", show)) { got =>
      compare(problems, s"$id [$sql]", rowIds, expected, got)
    }

  /** `onAnswer` of what `body` answers, or the failure of `body` noted as a problem. */
  private def attempt[T](problems: ListBuffer[String], what: String)(body: => T)(
    onAnswer: T => Unit
  ): Unit =
    Try(body) match {
      case Success(answer) => onAnswer(answer)
      case Failure(t)      => problems += s"$what failed: ${t.getMessage}"
    }

  private def idsOf(sql: String): Set[String] = rows(sql).map(r => String.valueOf(r("id"))).toSet

  // ------------------------------------------------------------------- the ingest processors

  /** The `_simulate` answer of `pipeline` over `input`: `id -> field -> value`, a field the
    * processor did not write is absent (ABSENT: it failed under `ignore_failure`).
    */
  private def simulate(
    pipeline: String,
    input: Seq[(String, String)]
  ): Map[String, Map[String, String]] = {
    val stored = pipelines.getPipeline(pipeline) match {
      case ElasticSuccess(Some(json)) => mapper.readTree(json)
      case other                      => fail(s"pipeline $pipeline: $other")
    }
    val processors = stored.path("processors") match {
      case a: ArrayNode => a
      case _            => stored.path(pipeline).path("processors")
    }
    val typed = if (elasticVersion.startsWith("6")) "\"_type\":\"_doc\"," else ""
    val docsJson = input
      .map { case (i, s) => s"""{"_index":"sim",$typed"_id":"$i","_source":$s}""" }
      .mkString("[", ",", "]")
    val request = new Request("POST", "/_ingest/pipeline/_simulate")
    request.setJsonEntity(s"""{"pipeline":{"processors":$processors},"docs":$docsJson}""")
    val response =
      mapper.readTree(EntityUtils.toString(restClient.performRequest(request).getEntity))
    val simulated = response.path("docs")
    (0 until simulated.size()).map { i =>
      val d = simulated.get(i)
      if (d.has("error")) s"#$i" -> Map(failed -> d.path("error").path("reason").asText("?"))
      else {
        val source = d.path("doc").path("_source")
        val fields = source.fieldNames().asScala.map(f => f -> jsonText(source.path(f))).toMap
        source.path("id").asText("?") -> fields
      }
    }.toMap
  }

  /** The field a document the simulation failed outright carries its reason under. */
  private val failed = "#error"

  private def jsonText(node: JsonNode): String =
    if (node.isNull) N
    else if (node.isNumber) norm(node.numberValue())
    else if (node.isTextual) node.asText()
    else node.toString

  /** (column, out type, SCRIPT AS, DuckDB's answer on r1..r8, normalisation). */
  private case class Shape(
    id: String,
    decl: String,
    expr: String,
    expected: Seq[String],
    show: Any => String = norm,
    ids: Seq[String] = rowIds
  ) {
    def column: String = "o_" + id.toLowerCase.replaceAll("[^a-z0-9]", "_")
  }

  /** `shapes` as the computed columns of ONE table, checked twice: by `_simulate` of the stored
    * pipeline (where a failed processor is ABSENT, not NULL), and through the index's default
    * pipeline, then SELECT. A table that cannot be created is retried one shape at a time, so the
    * refused shape is named.
    */
  private def ingest(
    problems: ListBuffer[String],
    table: String,
    tableColumns: String,
    shapes: Seq[Shape],
    input: Seq[(String, String)] = docs,
    indexed: Seq[(String, String)] = docs
  ): Unit = {
    fixtures
    def drop(name: String): Unit = {
      Try(exec(s"DROP TABLE IF EXISTS $name"))
      Try(exec(s"DROP PIPELINE IF EXISTS ${name}_ddl_default_pipeline"))
      ()
    }
    def create(name: String, of: Seq[Shape]): Boolean = {
      drop(name)
      val computed = of.map(s => s"${s.column} ${s.decl} SCRIPT AS (${s.expr})").mkString(", ")
      exec(s"CREATE TABLE $name ($tableColumns, $computed, PRIMARY KEY (id))") match {
        case ElasticSuccess(_) => true
        case ElasticFailure(error) =>
          problems += s"$name: CREATE failed: ${error.message}"
          false
      }
    }
    val created: Seq[Shape] =
      if (create(table, shapes)) shapes
      else {
        val accepted = shapes.filter { s =>
          val one = create(s"${table}_x", Seq(s))
          drop(s"${table}_x")
          if (!one) problems += s"P.${s.id} [${s.expr}]: CREATE refused"
          one
        }
        if (accepted.nonEmpty && create(table, accepted)) accepted else Nil
      }
    if (created.nonEmpty) {
      // D-TF-40's fixed point: read back, every computed column re-derives into the bytes it stores
      unchangedByAlter(table).foreach { answer =>
        problems += s"$table: an ALTER that changes nothing answered $answer (no fixed point)"
      }
      check(problems, table, created, input, indexed)
    }
    drop(table)
  }

  private def check(
    problems: ListBuffer[String],
    table: String,
    created: Seq[Shape],
    input: Seq[(String, String)],
    indexed: Seq[(String, String)]
  ): Unit = {
    val pipeline = s"${table}_ddl_default_pipeline"
    attempt(problems, s"$table: simulate")(simulate(pipeline, input)) { sim =>
      sim.values.flatMap(_.get(failed)).foreach(e => problems += s"$table: document failed: $e")
      created.foreach { s =>
        s.ids.zip(s.expected).foreach { case (id, value) =>
          sim.get(id).map(_.get(s.column)) match {
            case Some(Some(v)) =>
              val answer = s.show(if (v == N) null else v)
              if (answer != value)
                problems += s"P.${s.id} [${s.expr}] simulate $id: got [$answer], expected [$value]"
            case Some(None) =>
              problems += s"P.${s.id} [${s.expr}] simulate $id: ABSENT, expected [$value]"
            case None => problems += s"P.${s.id} simulate $id: no document"
          }
        }
      }
    }
    if (indexed.nonEmpty) {
      bulk(table, indexed)
      val indexedIds = indexed.map(_._1).toSet
      created.foreach { s =>
        val (ids, values) = s.ids.zip(s.expected).filter(p => indexedIds(p._1)).unzip
        val sql = s"SELECT id, ${s.column} FROM $table"
        attempt(problems, s"P.${s.id} [$sql]")(byId(sql, s.column, s.show)) { got =>
          compare(problems, s"P.${s.id} [${s.expr}] indexed", ids, values, got)
        }
      }
    }
  }

  // ------------------------------------------------------------------------------ AC 2, AC 3

  behavior of "a temporal converted to text (TF-1c)"

  it should "print SQL's text of the reported type in a script field, every column and form" in {
    collecting { problems =>
      for {
        c            <- Seq("d", "ts", "dt")
        (form, expr) <- forms(c)
      } answers(
        problems,
        s"Q.$c.$form",
        s"SELECT id, $expr AS out FROM $src",
        expected(c, form, query = true)
      )
      // a CASE testing the cast to TIME tests the column (`x::T IS NULL` tests `x`, TF-1b)
      Seq("d", "ts").foreach { c =>
        answers(
          problems,
          s"Q.$c.v11t",
          s"SELECT id, CASE WHEN $c::TIME IS NULL THEN 'n' ELSE $c::VARCHAR END AS out FROM $src",
          expected(c, "v10", query = true)
        )
      }
      answers(
        problems,
        "Q.lit1",
        s"SELECT id, CAST(CAST('2025-01-06' AS DATE) AS VARCHAR) AS out FROM $src",
        rowIds.map(_ => "2025-01-06")
      )
      answers(
        problems,
        "Q.lit2",
        s"SELECT id, CAST(CAST('2025-01-06 10:30:00' AS TIMESTAMP) AS VARCHAR) AS out FROM $src",
        rowIds.map(_ => "2025-01-06 10:30:00")
      )
    }
  }

  it should "print an undeclared date field as a TIMESTAMP" in {
    val rawText = Seq(
      "2025-01-06 00:00:00",
      "2025-01-20 00:00:00",
      N,
      N,
      "2025-01-31 20:30:00",
      "2025-01-06 00:00:00",
      "1999-12-31 00:00:00",
      "2025-01-06 00:00:00"
    )
    collecting { problems =>
      answers(problems, "R.d.v1", s"SELECT id, d::VARCHAR AS out FROM $raw", rawText)
      answers(
        problems,
        "R.d.v11",
        s"SELECT id, CASE WHEN d::DATE IS NULL THEN 'n' ELSE d::VARCHAR END AS out FROM $raw",
        orElse(rawText, "n")
      )
      answers(
        problems,
        "R.d.v13",
        s"SELECT id, CONCAT(d, '|') AS out FROM $raw",
        rawText.map(x => if (x == N) "|" else x + "|")
      )
    }
    // the TIMESTAMP text is never the DATE literal (DS-10)
    idsOf(
      s"SELECT id FROM $raw WHERE CASE WHEN d::DATE IS NULL THEN 'n' ELSE d::VARCHAR END = '2025-01-06'"
    ) shouldBe empty
  }

  it should "match the text in a filter, a LIKE and a CONCAT" in {
    Seq(
      "d::VARCHAR = '2025-01-06'"                -> Set("r1", "r6", "r8"),
      "ts::VARCHAR = '2025-01-06 10:30:00'"      -> Set("r1"),
      "d::VARCHAR LIKE '2025-01%'"               -> Set("r1", "r2", "r5", "r6", "r8"),
      "CONCAT(ts, '|') = '2025-01-06 10:30:00|'" -> Set("r1"),
      "CASE WHEN d::DATE IS NULL THEN 'n' ELSE d::VARCHAR END = '2025-01-06'" -> Set(
        "r1",
        "r6",
        "r8"
      )
    ).foreach { case (where, expectedIds) =>
      val sql = s"SELECT id FROM $src WHERE $where"
      withClue(s"[$sql]: ") {
        idsOf(sql) shouldBe expectedIds
      }
    }
  }

  it should "group by the text" in {
    def grouped(sql: String): Map[String, String] =
      rows(sql).map(r => norm(r.getOrElse("k", null)) -> norm(r.getOrElse("c", null))).toMap
    // DuckDB's NULL group: r3 (explicit nulls) and r4 (missing fields)
    grouped(s"SELECT d::VARCHAR AS k, COUNT(*) AS c FROM $src GROUP BY d::VARCHAR") shouldBe Map(
      "1999-12-31" -> "1",
      "2025-01-06" -> "3",
      "2025-01-20" -> "1",
      "2025-01-31" -> "1",
      N            -> "2"
    )
    grouped(s"SELECT ts::VARCHAR AS k, COUNT(*) AS c FROM $src GROUP BY ts::VARCHAR") shouldBe Map(
      "1970-01-01 00:00:00"     -> "1",
      "2025-01-06 10:30:00"     -> "1",
      "2025-01-06 10:30:00.5"   -> "1",
      "2025-01-06 10:30:05.12"  -> "1",
      "2025-01-20 00:00:00"     -> "1",
      "2025-01-31 23:59:59.999" -> "1",
      N                         -> "2"
    )
  }

  it should "answer no row over an empty index" in {
    rows(s"SELECT id, d::VARCHAR AS out FROM $emptyTable") shouldBe empty
    idsOf(s"SELECT id FROM $emptyTable WHERE d::VARCHAR = '2025-01-06'") shouldBe empty
  }

  it should "print a TIME column's time of day" in {
    collecting { problems =>
      val ids = Seq("t2", "t3", "t4", "t5")
      val expectedTimes = Seq("10:30:00", "10:30:05", N, N)
      Seq("t", "t::VARCHAR").foreach { expr =>
        val sql = s"SELECT id, $expr AS out FROM $timeTable"
        attempt(problems, s"TM [$sql]")(byId(sql, "out", norm)) { got =>
          compare(problems, s"TM [$sql]", ids, expectedTimes, got)
        }
      }
      // every TIME text, t1's included: the processor reads the raw value
      val p1 = Shape(
        "TM.p1",
        "VARCHAR",
        "t::VARCHAR",
        Seq("10:30:00", "10:30:00", "10:30:05", N, N),
        ids = timeDocs.map(_._1)
      )
      ingest(problems, "tft_tm_p", "id KEYWORD, t TIME", Seq(p1), input = timeDocs, indexed = Nil)
    }
  }

  it should "print SQL's text in an ingest processor (SCRIPT AS), every column and form" in {
    collecting { problems =>
      Seq("d", "ts").foreach { c =>
        ingest(
          problems,
          s"tft_p_$c",
          columns,
          forms(c).map { case (form, expr) =>
            Shape(
              s"$c.$form",
              if (form == "v14") "BIGINT" else "VARCHAR",
              expr,
              expected(c, form, query = false)
            )
          }
        )
      }
      ingest(
        problems,
        "tft_p_more",
        columns,
        Seq(
          Shape("dt.v1", "VARCHAR", "dt::VARCHAR", dtText),
          Shape(
            "d.ld",
            "VARCHAR",
            "LAST_DAY(d)::VARCHAR",
            valued(dText)(x => if (x.startsWith("1999")) "1999-12-31" else "2025-01-31")
          ),
          Shape(
            "d.cl",
            "VARCHAR",
            "COALESCE(d, '2024-01-15')::VARCHAR",
            orElse(dText, "2024-01-15")
          ),
          Shape(
            "c5.s2c",
            "VARCHAR",
            "COALESCE(DATE_TRUNC(d, MONTH)::VARCHAR, 'none')",
            orElse(valued(dText)(_.take(7) + "-01 00:00:00"), "none")
          )
        )
      )
    }
  }

  // ---------------------------------------------------------------------------- AC 2, A-9

  behavior of "a text written into a temporal column (TF-1c, A-9)"

  private val caseArm = "CASE WHEN n > 0 THEN COALESCE(ts, '2024-01-15') ELSE '2024-02-01' END"

  /** DuckDB's [[caseArm]], a TIMESTAMP: r3 (`n` NULL) takes the ELSE, r4 (`ts` missing) the
    * COALESCE's literal.
    */
  private val caseArmTs = tsText.updated(2, "2024-02-01 00:00:00").updated(3, "2024-01-15 00:00:00")

  it should "store SQL's assignment of the text to the column's type, and index every document" in {
    val valuedIds = rowIds.filterNot(id => id == "r3" || id == "r4")
    def onValued(v: Seq[String]): Seq[String] =
      rowIds.zip(v).collect { case (id, x) if valuedIds.contains(id) => x }
    collecting { problems =>
      ingest(
        problems,
        "tft_f6",
        columns,
        Seq(
          Shape("f6.cast", "TIMESTAMP", "CAST(ts AS VARCHAR)", tsText, timestampText),
          Shape("f6.cast-dt", "DATETIME", "CAST(ts AS VARCHAR)", tsText, timestampText),
          Shape("f6.case-arm", "TIMESTAMP", caseArm, caseArmTs, timestampText),
          Shape("f6.case-arm-dt", "DATETIME", caseArm, caseArmTs, timestampText),
          Shape(
            "f6.cast-date",
            "DATE",
            "CAST(ts AS VARCHAR)",
            valued(tsText)(_.take(10)),
            dateText
          ),
          Shape("f6.case-arm-date", "DATE", caseArm, caseArmTs.map(_.take(10)), dateText),
          Shape(
            "f6.cast-time",
            "TIME",
            "CAST(ts AS VARCHAR)",
            valued(tsText)(_.drop(11)),
            timeText
          ),
          Shape("f6.d.cast-date", "DATE", "CAST(d AS VARCHAR)", dText, dateText),
          Shape(
            "f6.d.case-arm-date",
            "DATE",
            "CASE WHEN n > 0 THEN COALESCE(d, '2024-01-15') ELSE '2024-02-01' END",
            dText.updated(2, "2024-02-01").updated(3, "2024-01-15"),
            dateText
          ),
          // a VARCHAR column keeps the text: no cast
          Shape("f6.cast-v", "VARCHAR", "CAST(ts AS VARCHAR)", tsText),
          // r3's ELSE literal is written as spelled, `2024-02-01`, where DuckDB prints the
          // TIMESTAMP it is cast to (recorded, 0.25.0 too)
          Shape(
            "f6.case-arm-v",
            "VARCHAR",
            caseArm,
            caseArmTs.patch(2, Nil, 1),
            ids = rowIds.patch(2, Nil, 1)
          )
        )
      )
      // CONCAT skips a NULL argument: r3 and r4 write '', which no `date` takes (DuckDB refuses
      // it as a TIMESTAMP too), so their documents are refused, as before
      ingest(
        problems,
        "tft_f6_cc",
        columns,
        Seq(
          Shape(
            "f6.concat",
            "TIMESTAMP",
            "CONCAT(ts, '')",
            onValued(tsText),
            timestampText,
            valuedIds
          )
        ),
        input = docs.filter(d => valuedIds.contains(d._1)),
        indexed = docs.filter(d => valuedIds.contains(d._1))
      )
      ingest(
        problems,
        "tft_f6_tm",
        "id KEYWORD, t TIME",
        Seq(
          Shape(
            "f6.t.cast-time",
            "TIME",
            "CAST(t AS VARCHAR)",
            Seq("10:30:00", "10:30:00", "10:30:05", N, N),
            timeText,
            timeDocs.map(_._1)
          )
        ),
        input = timeDocs,
        indexed = timeDocs.tail
      )
    }
    // the refused documents: refused by the mapping, as v0.25.0's
    val table = "tft_f6_cc_r"
    val pipeline = freshTable(
      table,
      s"CREATE TABLE $table ($columns, out TIMESTAMP SCRIPT AS (CONCAT(ts, '')), PRIMARY KEY (id))"
    )
    docs.filterNot(d => valuedIds.contains(d._1)).foreach { case (id, doc) =>
      withClue(s"P.f6.concat $id: ") {
        api.index(table, id, doc) should not be ElasticSuccess(true)
      }
    }
    api.refresh(table)
    idsOf(s"SELECT id FROM $table") shouldBe empty
    ddl(s"DROP TABLE IF EXISTS $table")
    ddl(s"DROP PIPELINE IF EXISTS $pipeline")
  }

  it should "cast the script an ALTER sets on a TIMESTAMP column, and index what it writes" in {
    fixtures
    val table = "tft_f6_alt"
    val pipeline =
      freshTable(
        table,
        s"CREATE TABLE $table ($columns, out TIMESTAMP SCRIPT AS (ts), PRIMARY KEY (id))"
      )
    ddl(s"ALTER TABLE $table ALTER COLUMN out SET SCRIPT AS (CAST(ts AS VARCHAR))")
    outSource(pipeline) should include(""".charAt(10) == (char) " " ? """)
    bulk(table, docs)
    byId(s"SELECT id, out FROM $table", "out", timestampText) shouldBe rowIds.zip(tsText).toMap
    ddl(s"DROP TABLE IF EXISTS $table")
    ddl(s"DROP PIPELINE IF EXISTS $pipeline")
  }

  behavior of "UPDATE ... SET writing a text into a temporal column (TF-1c, D-TF-35)"

  it should "store the text as the column's type, with and without a WHERE" in {
    fixtures
    val table = "tft_f6_upd"
    // the SET has no schema of its own: a column read there prints its stored value; a cast to a
    // temporal makes the text SQL's
    val sqlText = "CAST(CAST(ts AS TIMESTAMP) AS VARCHAR)"
    // (target, SET expression, DuckDB's answer, normalisation)
    val sets: Seq[(String, String, Seq[String], Any => String)] = Seq(
      ("c", "CAST(ts AS VARCHAR)", tsText, timestampText),
      ("c", sqlText, tsText, timestampText),
      ("c", caseArm, caseArmTs, timestampText),
      ("cd", "CAST(ts AS VARCHAR)", valued(tsText)(_.take(10)), dateText),
      ("cd", sqlText, valued(tsText)(_.take(10)), dateText),
      ("cv", sqlText, tsText, norm)
    )
    collecting { problems =>
      for {
        (target, expr, answer, show) <- sets
        where                        <- Seq("", " WHERE n > 0")
      } {
        val sql = s"UPDATE $table SET $target = $expr$where"
        val pipeline = freshTable(
          table,
          s"CREATE TABLE $table ($columns, c TIMESTAMP, cd DATE, cv VARCHAR, PRIMARY KEY (id))"
        )
        bulk(table, docs)
        exec(sql) match {
          case ElasticFailure(error) => problems += s"U [$sql] failed: ${error.message}"
          case ElasticSuccess(_)     =>
            // the WHERE leaves r3 (`n` NULL) as it was: NULL
            val expected = if (where.isEmpty) answer else answer.updated(2, N)
            val select = s"SELECT id, $target AS out FROM $table"
            attempt(problems, s"U [$sql]")(byId(select, "out", show)) { got =>
              compare(problems, s"U [$sql]", rowIds, expected, got)
            }
        }
        Try(exec(s"DROP TABLE IF EXISTS $table"))
        Try(exec(s"DROP PIPELINE IF EXISTS $pipeline"))
      }
    }
  }

  behavior of "a text written into a temporal column with its own date format (TF-1c, A-10)"

  /** f1 SQL's TIMESTAMP text, f2 a TIME text, f3 explicit nulls, f4 missing, f5 a fraction. */
  private val formatDocs: Seq[(String, String)] = Seq(
    "f1" -> """{"id":"f1","n":1,"k":"2025-01-06 10:30:00","d":"2025-01-06","ts":"2025-01-06T10:30:00Z"}""",
    "f2" -> """{"id":"f2","n":1,"k":"10:30:00","d":"2025-01-06","ts":"2025-01-06T10:30:00Z"}""",
    "f3" -> """{"id":"f3","n":1,"k":null,"d":null,"ts":null}""",
    "f4" -> """{"id":"f4","n":1}""",
    "f5" -> """{"id":"f5","n":1,"k":"2025-01-06 10:30:00.5","ts":"2025-01-06T10:30:00.5Z"}"""
  )

  private val sqlFormat = "OPTIONS (format = 'yyyy-MM-dd HH:mm:ss')"

  /** (id, the column `c`, what `c` answers for each document it indexes, normalisation): a document
    * absent from the answer is refused at index, by the column's format.
    */
  private val formatShapes: Seq[(String, String, Map[String, String], Any => String)] = {
    val ts = "2025-01-06 10:30:00"
    val shapes: Seq[(String, String, Map[String, String], Any => String)] = Seq(
      // a column with its own format takes the text as written, as 0.25.0 wrote it
      (
        "fmt.ts.k",
        s"TIMESTAMP SCRIPT AS (k) $sqlFormat",
        Map("f1" -> ts, "f3" -> N, "f4" -> N),
        timestampText
      ),
      (
        "fmt.ts.concat",
        s"TIMESTAMP SCRIPT AS (CONCAT(k, '')) $sqlFormat",
        Map("f1" -> ts),
        timestampText
      ),
      // SQL's text of a TIMESTAMP, which its format reads (0.25.0 wrote `2025-01-06T10:30Z`: refused)
      (
        "fmt.ts.cast",
        s"TIMESTAMP SCRIPT AS (CAST(ts AS VARCHAR)) $sqlFormat",
        Map("f1" -> ts, "f2" -> ts, "f3" -> N, "f4" -> N),
        timestampText
      ),
      (
        "fmt.dt.k",
        s"DATETIME SCRIPT AS (k) $sqlFormat",
        Map("f1" -> ts, "f3" -> N, "f4" -> N),
        timestampText
      ),
      (
        "fmt.date.k",
        s"DATE SCRIPT AS (k) $sqlFormat",
        Map("f1" -> "2025-01-06", "f3" -> N, "f4" -> N),
        dateText
      ),
      (
        "fmt.time.k",
        "TIME SCRIPT AS (k) OPTIONS (format = 'HH:mm:ss')",
        Map("f2" -> "10:30:00", "f3" -> N, "f4" -> N),
        timeText
      ),
      // a format that reads the ISO spelling too: still as written, f5 refused as by 0.25.0
      (
        "fmt.ts.multi",
        "TIMESTAMP SCRIPT AS (k) OPTIONS (format = 'yyyy-MM-dd HH:mm:ss||strict_date_optional_time||epoch_millis')",
        Map("f1" -> ts, "f3" -> N, "f4" -> N),
        timestampText
      ),
      // controls: no format of its own, the cast (f1 and f5 refused by 0.25.0); a VARCHAR
      (
        "ctl.ts.k",
        "TIMESTAMP SCRIPT AS (k)",
        Map("f1" -> ts, "f3" -> N, "f4" -> N, "f5" -> "2025-01-06 10:30:00.5"),
        timestampText
      ),
      (
        "ctl.v.k",
        "VARCHAR SCRIPT AS (k)",
        Map("f1" -> ts, "f2" -> "10:30:00", "f3" -> N, "f4" -> N, "f5" -> "2025-01-06 10:30:00.5"),
        norm
      ),
      // A-11: a column not mapped as a date stores the text itself, as 0.25.0 stored it (`_source`
      // below); a `date_nanos` one reads the cast as a `date` does (f1 and f5 refused by 0.25.0)
      (
        "map.kw.ts.k",
        "TIMESTAMP SCRIPT AS (k) OPTIONS (type = 'keyword')",
        Map("f1" -> ts, "f2" -> "10:30:00", "f3" -> N, "f4" -> N, "f5" -> "2025-01-06 10:30:00.5"),
        norm
      ),
      (
        "map.nanos.ts.k",
        "TIMESTAMP SCRIPT AS (k) OPTIONS (type = 'date_nanos')",
        Map("f1" -> ts, "f3" -> N, "f4" -> N, "f5" -> "2025-01-06 10:30:00.5"),
        timestampText
      )
    )
    // `date_nanos` exists from Elasticsearch 7.0: 6.8 refuses the mapping, for 0.25.0 too
    if (ElasticsearchVersion.isEs7OrHigher(elasticVersion)) shapes
    else shapes.filterNot(_._1 == "map.nanos.ts.k")
  }

  /** What `c` holds in the `_source` of each document, where the shape pins it: the value 0.25.0
    * stored (MEASURED on Elasticsearch 8.18.3), which a cast would have changed with no error.
    */
  private val formatSources: Map[String, Map[String, String]] = Map(
    "map.kw.ts.k" -> Map(
      "f1" -> "2025-01-06 10:30:00",
      "f2" -> "10:30:00",
      "f3" -> N,
      "f4" -> N,
      "f5" -> "2025-01-06 10:30:00.5"
    )
  )

  /** Each of [[formatDocs]] indexed ALONE into `table` (a refused one refuses nothing else): the
    * documents indexed, what their `_source` holds for `c` ([[formatSources]]) and what `c` answers
    * are those `expected`.
    */
  private def checkFormatted(
    problems: ListBuffer[String],
    what: String,
    table: String,
    expected: Map[String, String],
    show: Any => String,
    sources: Option[Map[String, String]] = None
  ): Unit = {
    val outcome = formatDocs.map { case (doc, source) =>
      doc -> (api.index(table, doc, source) match {
        case ElasticSuccess(true)  => "indexed"
        case ElasticSuccess(false) => "not indexed"
        case ElasticFailure(error) => s"refused (${error.message})"
      })
    }
    api.refresh(table)
    val indexed = outcome.collect { case (doc, "indexed") => doc }.toSet
    if (indexed != expected.keySet)
      problems += s"$what: indexed ${indexed.toSeq.sorted.mkString(",")}, expected " +
      s"${expected.keys.toSeq.sorted.mkString(",")}: ${outcome.mkString("; ")}"
    sources.foreach { stored =>
      val got = stored.keys.toSeq.sorted.map(doc => doc -> storedField(table, doc, "c")).toMap
      if (got != stored) problems += s"$what: _source.c $got, expected $stored"
    }
    attempt(problems, what)(byId(s"SELECT id, c AS out FROM $table", "out", show)) { got =>
      if (got != expected) problems += s"$what: got $got, expected $expected"
    }
  }

  /** `field` as document `id` of `table` stores it in its `_source`, read RAW: the client's `get`
    * writes the source out again through the shared mapper, whose `NON_NULL` inclusion drops a
    * stored `null`, so a JSON null and a field never written would read alike.
    */
  private def storedField(table: String, id: String, field: String): String =
    Try {
      val response = restClient.performRequest(new Request("GET", s"/$table/_doc/$id"))
      mapper.readTree(EntityUtils.toString(response.getEntity)).path("_source")
    } match {
      case Success(source) if source.has(field) => jsonText(source.get(field))
      case Success(_)                           => "<absent>"
      case Failure(t)                           => s"<no document: ${t.getMessage}>"
    }

  private val formatColumns = "id KEYWORD, n INT, k KEYWORD, d DATE, ts TIMESTAMP"

  it should "write the text as it is into a column with its own format, and index what 0.25.0 did" in {
    fixtures
    collecting { problems =>
      formatShapes.foreach { case (id, decl, expected, show) =>
        val table = "tft_" + id.replaceAll("[^a-z0-9]", "_")
        val pipeline = freshTable(
          table,
          s"CREATE TABLE $table ($formatColumns, c $decl, PRIMARY KEY (id))"
        )
        checkFormatted(problems, s"$id [c $decl]", table, expected, show, formatSources.get(id))
        Try(exec(s"DROP TABLE IF EXISTS $table"))
        Try(exec(s"DROP PIPELINE IF EXISTS $pipeline"))
      }
    }
  }

  /** (id, the column `c` as created, the ALTER of its options, the [[formatShapes]] entry whose
    * answer it gives): an ALTER that gives a column its own format, or drops it, derives the
    * column's script again, as a CREATE with that format derives it (D-TF-40).
    */
  private val alteredFormats: Seq[(String, String, String, String)] = {
    val setFormat = "SET OPTIONS (format = 'yyyy-MM-dd HH:mm:ss')"
    Seq(
      ("A.opt.ts.k", "TIMESTAMP SCRIPT AS (k)", setFormat, "fmt.ts.k"),
      ("A.opt.dt.k", "DATETIME SCRIPT AS (k)", setFormat, "fmt.dt.k"),
      ("A.opt.date.k", "DATE SCRIPT AS (k)", setFormat, "fmt.date.k"),
      ("A.opt.time.k", "TIME SCRIPT AS (k)", "SET OPTIONS (format = 'HH:mm:ss')", "fmt.time.k"),
      ("A.opt.ts.cast", "TIMESTAMP SCRIPT AS (CAST(ts AS VARCHAR))", setFormat, "fmt.ts.cast"),
      ("B.drop.ts.k", s"TIMESTAMP SCRIPT AS (k) $sqlFormat", "DROP OPTION format", "ctl.ts.k")
    )
  }

  it should "write the text as the column's format reads it once an ALTER sets or drops that format" in {
    fixtures
    collecting { problems =>
      alteredFormats.foreach { case (id, decl, change, twin) =>
        val (_, _, expected, show) =
          formatShapes.find(_._1 == twin).getOrElse(fail(s"$id: no shape $twin"))
        val table = "tft_" + id.toLowerCase.replaceAll("[^a-z0-9]", "_")
        val pipeline =
          freshTable(table, s"CREATE TABLE $table ($formatColumns, c $decl, PRIMARY KEY (id))")
        val alter = s"ALTER TABLE $table ALTER COLUMN c $change"
        // read back from Elasticsearch, as every ALTER of a live table reads it
        api.invalidateSchema(table)
        exec(alter) match {
          case ElasticFailure(error) => problems += s"$id [$alter] failed: ${error.message}"
          case ElasticSuccess(_) =>
            checkFormatted(problems, s"$id [c $decl; $change]", table, expected, show)
            // a column with its own format writes the text as it is; without one, it is cast
            val source = columnSource(pipeline, "c")
            val casts = source.contains(""".charAt(10) == (char) " " ? """)
            if (casts != (twin == "ctl.ts.k"))
              problems += s"$id [$alter]: the script ${if (casts) "casts" else "does not cast"}: $source"
        }
        Try(exec(s"DROP TABLE IF EXISTS $table"))
        Try(exec(s"DROP PIPELINE IF EXISTS $pipeline"))
      }
    }
  }

  // -------------------------------------------------------------------------------------- AC 1

  behavior of "an ingest processor's date parse over a NULL (TF-1c, C5)"

  private def ints(values: Any*): Seq[String] = values.map {
    case null  => N
    case other => String.valueOf(other)
  }

  /** The four parse sites, the consumers of the parse a chain folds onto, the interval folds. */
  private val c5: Seq[Shape] = Seq(
    Shape("c5.s1a", "INT", "CASE d WHEN d THEN 1 ELSE 0 END", ints(1, 1, 0, 0, 1, 1, 1, 1)),
    Shape(
      "c5.s1b",
      "VARCHAR",
      "COALESCE(DATE_FORMAT(d, '%Y'), 'none')",
      ints(2025, 2025, "none", "none", 2025, 2025, 1999, 2025)
    ),
    Shape("c5.s1c", "INT", "CASE ts WHEN ts THEN 1 ELSE 0 END", ints(1, 1, 0, 0, 1, 1, 1, 1)),
    Shape(
      "c5.s2a",
      "INT",
      "COALESCE(YEAR(d), 0)",
      ints(2025, 2025, 0, 0, 2025, 2025, 1999, 2025)
    ),
    Shape("c5.s3a", "INT", "CASE WHEN d > ts THEN 1 ELSE 0 END", ints(0, 0, 0, 0, 0, 0, 1, 0)),
    Shape(
      "c5.s3b",
      "INT",
      "CASE WHEN ts > '2025-01-10' THEN 1 ELSE 0 END",
      ints(0, 1, 0, 0, 1, 0, 0, 0)
    ),
    Shape("c5.s4a", "INT", "CASE WHEN ts > d THEN 1 ELSE 0 END", ints(1, 0, 0, 0, 1, 1, 0, 1)),
    Shape("c5.s4b", "INT", "CASE WHEN dt < d THEN 1 ELSE 0 END", ints(0, 0, 0, 0, 0, 0, 0, 0)),
    Shape("c5.ctl", "INT", "YEAR(d)", ints(2025, 2025, null, null, 2025, 2025, 1999, 2025)),
    Shape("c5.k1", "INT", "YEAR(d) + 1", ints(2026, 2026, null, null, 2026, 2026, 2000, 2026)),
    Shape("c5.k2", "INT", "2030 - YEAR(d)", ints(5, 5, null, null, 5, 5, 31, 5)),
    Shape(
      "c5.k3",
      "INT",
      "CASE WHEN YEAR(d) > 2000 THEN 1 ELSE 0 END",
      ints(1, 1, 0, 0, 1, 1, 0, 1)
    ),
    Shape(
      "c5.k4",
      "INT",
      "CASE WHEN YEAR(d) IN (2025) THEN 1 ELSE 0 END",
      ints(1, 1, 0, 0, 1, 1, 0, 1)
    ),
    Shape(
      "c5.k5",
      "INT",
      "CASE WHEN YEAR(d) BETWEEN 2000 AND 2030 THEN 1 ELSE 0 END",
      ints(1, 1, 0, 0, 1, 1, 0, 1)
    ),
    Shape("c5.k6", "INT", "ABS(YEAR(d))", ints(2025, 2025, null, null, 2025, 2025, 1999, 2025)),
    Shape(
      "c5.k7",
      "VARCHAR",
      "YEAR(d)::VARCHAR",
      ints(2025, 2025, null, null, 2025, 2025, 1999, 2025)
    ),
    Shape(
      "c5.k8",
      "INT",
      "YEAR(DATE_TRUNC(d, MONTH))",
      ints(2025, 2025, null, null, 2025, 2025, 1999, 2025)
    ),
    Shape(
      "c5.k9",
      "INT",
      "CASE YEAR(d) WHEN 2025 THEN 1 ELSE 0 END",
      ints(1, 1, 0, 0, 1, 1, 0, 1)
    ),
    Shape(
      "c5.k9ts",
      "INT",
      "CASE YEAR(ts) WHEN 2025 THEN 1 ELSE 0 END",
      ints(1, 1, 0, 0, 1, 1, 0, 1)
    ),
    Shape(
      "c5.k10",
      "DOUBLE",
      "CASE WHEN d IS NOT NULL THEN YEAR(d) ELSE 0.5 END",
      ints(2025, 2025, 0.5, 0.5, 2025, 2025, 1999, 2025)
    ),
    Shape(
      "c5.i1",
      "TIMESTAMP",
      "DATE_ADD(d, INTERVAL 1 DAY)",
      Seq(
        "2025-01-07 00:00:00",
        "2025-01-21 00:00:00",
        N,
        N,
        "2025-02-01 00:00:00",
        "2025-01-07 00:00:00",
        "2000-01-01 00:00:00",
        "2025-01-07 00:00:00"
      ),
      timestampText
    ),
    Shape(
      "c5.i2",
      "TIMESTAMP",
      "d - INTERVAL 1 MONTH",
      Seq(
        "2024-12-06 00:00:00",
        "2024-12-20 00:00:00",
        N,
        N,
        "2024-12-31 00:00:00",
        "2024-12-06 00:00:00",
        "1999-11-30 00:00:00",
        "2024-12-06 00:00:00"
      ),
      timestampText
    ),
    Shape(
      "c5.i3",
      "INT",
      "YEAR(DATE_SUB(d, INTERVAL 1 DAY))",
      ints(2025, 2025, null, null, 2025, 2025, 1999, 2025)
    )
  )

  /** `P.c5.s3b`'s twins: a bare temporal column compared with a text, under every operator (Q4), as
    * `(id suffix, predicate, rows answering 1)`.
    */
  private def twins(c: String): Seq[(String, String, Set[String])] = {
    val day = if (c == "d") "'2025-01-06'" else "'2025-01-20'"
    val onDay = if (c == "d") Set("r1", "r6", "r8") else Set("r2")
    val valuedRows = Set("r1", "r2", "r5", "r6", "r7", "r8")
    val before = Set("r1", "r6", "r7", "r8")
    Seq(
      ("gt", s"$c > '2025-01-10'", Set("r2", "r5")),
      ("eq", s"$c = $day", onDay),
      ("ne", s"$c <> $day", valuedRows -- onDay),
      ("lt", s"$c < '2025-01-10'", before),
      ("ge", s"$c >= '2025-01-20'", Set("r2", "r5")),
      (
        "btw",
        s"$c BETWEEN '2025-01-01' AND '2025-01-10'",
        if (c == "dt") before else Set("r1", "r6", "r8")
      ),
      (
        "in",
        s"$c IN ('2025-01-20', '1999-12-31')",
        if (c == "d") Set("r2", "r7") else Set("r2")
      )
    )
  }

  it should "store SQL's answer over a NULL or missing date, at every parse site" in {
    collecting { problems =>
      ingest(problems, "tft_c5", columns, c5)
      // a simple CASE over a function of a date compares what the function renders, in a query too
      Seq("d", "ts").foreach { c =>
        answers(
          problems,
          s"Q.c5.k9.$c",
          s"SELECT id, CASE YEAR($c) WHEN 2025 THEN 1 ELSE 0 END AS out FROM $src",
          ints(1, 1, 0, 0, 1, 1, 0, 1)
        )
      }
      ingest(
        problems,
        "tft_c5_twins",
        columns,
        for {
          c                 <- Seq("d", "ts", "dt")
          (op, where, ones) <- twins(c)
        } yield Shape(
          s"c5.s3b.$c.$op",
          "INT",
          s"CASE WHEN $where THEN 1 ELSE 0 END",
          rowIds.map(id => if (ones(id)) "1" else "0")
        )
      )
      // a NOT NULL column is no exception: Elasticsearch enforces nothing on an indexed document
      val valuedDocs = docs.filterNot { case (id, _) => id == "r3" || id == "r4" }
      ingest(
        problems,
        "tft_c5_nn",
        "id KEYWORD, n INT, d DATE NOT NULL, ts TIMESTAMP, dt DATETIME",
        Seq(
          Shape(
            "c5.nn",
            "INT",
            "YEAR(d)",
            ints(2025, 2025, 2025, 2025, 1999, 2025),
            ids = valuedDocs.map(_._1)
          )
        ),
        input = valuedDocs,
        indexed = valuedDocs
      )
    }
  }

  // -------------------------------------------------------------------------------------- AC 6

  behavior of "ALTER TABLE over a processor stored by 0.25.0 (TF-1c)"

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

  /** The source of the one script processor of pipeline `name` that assigns `column`. */
  private def columnSource(name: String, column: String): String = {
    val all = storedPipeline(name).path("processors")
    (0 until all.size()).flatMap { i =>
      Option(all.get(i).path("script").path("source").asText(null))
        .filter(_.contains(s"ctx.$column = "))
    } match {
      case Seq(source) => source
      case other       => fail(s"pipeline $name: expected one script assigning $column, got $other")
    }
  }

  /** The `_meta` of `table`'s mapping, wherever the client answers it (`{index: {mappings: …}}`,
    * `{mappings: …}` or the mapping itself; under `_doc` on 6.8).
    */
  private def metaOf(table: String): ObjectNode = api.getMapping(table) match {
    case ElasticSuccess(json) =>
      val root = mapper.readTree(json)
      val mappings = Option(root.get(table))
        .map(_.path("mappings"))
        .filterNot(_.isMissingNode)
        .orElse(Option(root.get("mappings")))
        .getOrElse(root)
      val typed = if (mappings.has("_meta")) mappings else mappings.path("_doc")
      typed.path("_meta") match {
        case meta: ObjectNode => meta
        case _                => fail(s"$table: no _meta in $json")
      }
    case other => fail(s"getMapping($table): $other")
  }

  /** The Painless `_meta` records for the computed column `out` of `table`. */
  private def metaPainless(table: String): String =
    metaOf(table).path("columns").path("out").path("script").path("painless").asText("<none>")

  /** Stores `source` as the `out` script of `table`, in its pipeline `pipeline` AND in its `_meta`,
    * as a table an earlier version created holds it, then empties the schema cache, as a new
    * process starts with it empty.
    */
  private def plant(table: String, pipeline: String, source: String): Unit = {
    val p = storedPipeline(pipeline)
    outScripts(p).foreach(_.put("source", source))
    pipelines.createPipeline(pipeline, mapper.writeValueAsString(p)) shouldBe ElasticSuccess(true)
    val meta = metaOf(table)
    meta.path("columns").path("out").path("script") match {
      case script: ObjectNode => script.put("painless", source)
      case other              => fail(s"$table: no _meta script for out: $other")
    }
    val body = mapper.createObjectNode()
    body.set[ObjectNode]("_meta", meta)
    api.setMapping(table, mapper.writeValueAsString(body)) shouldBe ElasticSuccess(true)
    api.invalidateSchema(table)
    outSource(pipeline) shouldBe source
    metaPainless(table) shouldBe source
  }

  /** The concrete index behind `table` and the UUID Elasticsearch gave it: an ALTER that migrates
    * (reindexes) the table builds the index anew, one written in place keeps it.
    */
  private def indexIdentity(table: String): String = {
    val response = restClient.performRequest(new Request("GET", s"/$table/_settings"))
    val root = mapper.readTree(EntityUtils.toString(response.getEntity))
    root.fieldNames().asScala.toList match {
      case List(index) =>
        s"$index/${root.path(index).path("settings").path("index").path("uuid").asText("?")}"
      case other => fail(s"$table: expected one index, got $other")
    }
  }

  /** D-TF-40's fixed point: `table`, read back from Elasticsearch (the schema cache emptied, as in
    * a new process), is left alone by an ALTER that changes nothing: every computed column it holds
    * is re-derived from its stored SQL into the bytes it stores. `None` when it is, else what the
    * ALTER answered.
    */
  private def unchangedByAlter(table: String): Option[String] = {
    api.invalidateSchema(table)
    exec(s"ALTER TABLE $table ADD COLUMN IF NOT EXISTS id KEYWORD") match {
      case ElasticSuccess(DdlResult(false, _)) => None
      case other                               => Some(String.valueOf(other))
    }
  }

  /** `table` created by `ddlSql`, after dropping it and its pipeline; its pipeline's name. Every
    * table this spec creates this way is checked to be a fixed point of an ALTER (D-TF-40).
    */
  private def freshTable(table: String, ddlSql: String): String = {
    val pipeline = s"${table}_ddl_default_pipeline"
    ddl(s"DROP TABLE IF EXISTS $table")
    ddl(s"DROP PIPELINE IF EXISTS $pipeline")
    ddl(ddlSql)
    unchangedByAlter(table).foreach { answer =>
      fail(s"[$ddlSql] is no fixed point: an ALTER that changes nothing answered $answer")
    }
    pipeline
  }

  /** The date parse 0.25.0 stored for `ref`, a DATE column read raw. */
  private def legacyParse(ref: String): String =
    // triple quotes: Scala 2.12 reads no `\"` inside an interpolated string
    s"""($ref instanceof String ? ($ref.length() > 10 ? ZonedDateTime.parse(($ref).replace(" ", "T"), """ +
    s"DateTimeFormatter.ISO_DATE_TIME.withZone(ZoneId.of('Z'))).withZoneSameInstant(ZoneId.of('Z'))" +
    s""".truncatedTo(ChronoUnit.DAYS) : LocalDate.parse(($ref).replace("/", "-"), """ +
    """DateTimeFormatter.ofPattern("yyyy-MM-dd")).atStartOfDay(ZoneId.of('Z'))) : """ +
    s"Instant.ofEpochMilli($ref).atZone(ZoneId.of('Z')))"

  /** (table, out type, SCRIPT AS, the bytes 0.25.0 stored, r1's then r3's answer). */
  private val repaired: Seq[(String, String, String, String, (String, String))] = Seq(
    (
      "tft_alt_d",
      "VARCHAR",
      "d::VARCHAR",
      s"def param1 = ${legacyParse("ctx.d")}; ctx.out = (param1 != null ? String.valueOf(param1) : null)",
      ("2025-01-06", N)
    ),
    (
      "tft_alt_s1a",
      "INT",
      "CASE d WHEN d THEN 1 ELSE 0 END",
      s"def param1 = ctx.d; def param2 = ${legacyParse("param1")}; " +
      "ctx.out = param2 != null && param2 != null && param2 == param2 ? 1 : 0",
      ("1", "0")
    ),
    (
      "tft_alt_s2a",
      "INT",
      "COALESCE(YEAR(d), 0)",
      s"def param1 = ctx.d; def param2 = ${legacyParse("ctx.d")}.get(ChronoField.YEAR); " +
      "ctx.out = (param2 != null ? param2 : 0)",
      ("2025", "0")
    ),
    (
      // A-9: a text written into a TIMESTAMP column, now cast to it
      "tft_alt_f6",
      "TIMESTAMP",
      "CAST(ts AS VARCHAR)",
      "def param1 = (ctx.ts instanceof String ? ZonedDateTime.parse((ctx.ts).replace(\" \", \"T\"), " +
      "DateTimeFormatter.ISO_DATE_TIME.withZone(ZoneId.of('Z'))) : " +
      "Instant.ofEpochMilli(ctx.ts).atZone(ZoneId.of('Z'))); " +
      "ctx.out = (param1 != null ? String.valueOf(param1) : null)",
      ("2025-01-06 10:30:00", N)
    )
  )

  it should "rewrite the processor once, and leave an unaffected one and a current one alone" in {
    repaired.foreach { case (table, decl, expr, legacy, (r1, r3)) =>
      withClue(s"$table [$expr]: ") {
        // `freshTable` checks the table this version writes is a fixed point of an ALTER
        val pipeline = freshTable(
          table,
          s"CREATE TABLE $table ($columns, out $decl SCRIPT AS ($expr), PRIMARY KEY (id))"
        )
        val rendered = outSource(pipeline)
        rendered should include("== null ? null :")
        metaPainless(table) shouldBe rendered
        // the table as an earlier version left it: its bytes in the pipeline AND in `_meta`
        plant(table, pipeline, legacy)
        // any ALTER, even one that changes no column, re-derives the script from its stored SQL
        // and rewrites both, in place: the index is not rebuilt
        val index = indexIdentity(table)
        val noop = s"ALTER TABLE $table ADD COLUMN IF NOT EXISTS n INT"
        ddlResult(noop) shouldBe DdlResult(true)
        outSource(pipeline) shouldBe rendered
        metaPainless(table) shouldBe rendered
        indexIdentity(table) shouldBe index
        Seq(docs.head, docs(2)).foreach { case (id, doc) =>
          api.index(table, id, doc) match {
            case ElasticSuccess(_)     =>
            case ElasticFailure(error) => fail(s"index $id: ${error.message}")
          }
        }
        api.refresh(table)
        val show: Any => String = if (decl == "TIMESTAMP") timestampText else norm
        byId(s"SELECT id, out FROM $table", "out", show) shouldBe Map("r1" -> r1, "r3" -> r3)
        // once: nothing left to repair, read back from Elasticsearch again
        api.invalidateSchema(table)
        ddlResult(noop) shouldBe DdlResult(false)
        outSource(pipeline) shouldBe rendered
        metaPainless(table) shouldBe rendered
      }
    }
    // an unaffected processor is not rewritten
    val control = freshTable(
      "tft_alt_ctl",
      "CREATE TABLE tft_alt_ctl (id KEYWORD, n INT, out INT SCRIPT AS (n + 1), PRIMARY KEY (id))"
    )
    val controlSource = outSource(control)
    api.invalidateSchema("tft_alt_ctl")
    ddlResult("ALTER TABLE tft_alt_ctl ADD COLUMN IF NOT EXISTS n INT") shouldBe DdlResult(false)
    outSource(control) shouldBe controlSource
    metaPainless("tft_alt_ctl") shouldBe controlSource
  }
}
