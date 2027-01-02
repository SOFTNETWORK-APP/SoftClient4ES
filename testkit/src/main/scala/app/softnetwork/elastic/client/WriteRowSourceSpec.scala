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
import akka.stream.scaladsl.{Sink, Source}
import app.softnetwork.elastic.client.bulk._
import app.softnetwork.elastic.client.result.{
  DmlResult,
  ElasticFailure,
  ElasticSuccess,
  QueryResult,
  QueryRows,
  QueryStream,
  QueryStructured
}
import app.softnetwork.elastic.client.spi.ElasticClientFactory
import app.softnetwork.elastic.scalatest.ElasticDockerTestKit
import app.softnetwork.elastic.sql.query.SelectStatement
import app.softnetwork.elastic.sql.schema.CompositeKey
import app.softnetwork.persistence.generateUUID
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.http.entity.ContentType
import org.apache.http.nio.entity.NStringEntity
import org.elasticsearch.client.Request
import org.scalatest.flatspec.AnyFlatSpecLike
import org.scalatest.matchers.should.Matchers
import org.slf4j.{Logger, LoggerFactory}

import java.time.{
  Instant,
  LocalDate,
  LocalDateTime,
  LocalTime,
  OffsetDateTime,
  ZoneOffset,
  ZonedDateTime
}
import scala.collection.immutable.ListMap
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.Await
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.{Failure, Success, Try}

/** A group of [[WriteRowSourceSpec]] read as an entity. */
case class WriteRowSourceGroup(g: String, c: Long)

/** A row of [[WriteRowSourceSpec]] read as an entity. */
case class WriteRowSourceValue(id: String, n: Option[Int])

/** A ranked row of [[WriteRowSourceSpec]] read as an entity. */
case class WriteRowSourceRank(id: String, g: String, rn: Long)

/** The rows `INSERT ... AS SELECT` and `CREATE TABLE ... AS SELECT` store, and the rows the public
  * `scroll` streams, are the rows the query answers.
  *
  *   - Every write shape, through an INSERT into a declared target where it has a key and through
  *     CTAS: the stored documents equal `client.run(select)`'s rows -- the row multiset, each row's
  *     key set (a NULL is an absent key), every value (a number by its value, a temporal by its
  *     instant), no JSON array for a column the query answers as a scalar, and the `_id` of a keyed
  *     target the key's scalar value. A statement the query refuses is refused by the write.
  *   - `_source` columns keep their stored text -- text exact, dates typed: a date-like keyword
  *     verbatim, as the query answers it; a date as 0.25.0 stored it (a DATE `2025-01-06` as is,
  *     including a DATE PARTITION BY column carried beside a window), so a target that took
  *     0.25.0's write takes it --, and a dotted column keeps its nested shape.
  *   - A text written into a column the target indexes as a date (a date, a date multi-field) is
  *     written as a date, as 0.25.0 wrote it, on every route: the target's doc value is the query's
  *     instant. `INSERT ... VALUES` writes its literal as spelled.
  *   - A window over a PARTITION BY column the SELECT does not output stores the window's value,
  *     which the query answers too (TF-2a: both read the partition from its doc value); a window
  *     over an `ARRAY` partition is refused by the query and by the write (TF-2d); each window cell
  *     is also written through its `LIMIT 100` route.
  *   - A computed NULL written into a column with a DEFAULT takes the DEFAULT.
  *   - A computed key's documents are addressed by later writes of the same key.
  *   - A GROUP BY on a DATE writes the query's timestamp: a `yyyy-MM-dd` target refuses it.
  *   - A LIMIT above `max_result_window` writes and streams its rows.
  *   - `scroll` / `scrollAsUnchecked` answer what `run` / `searchAsUnchecked` answer, with the
  *     schema `run` carries.
  *   - A PRIMARY KEY holds one row per key, whatever its characters and whichever write stored it:
  *     an upsert addresses the `_id` the table's pipeline writes, and a row 0.25.0 stored under
  *     another `_id` is updated there. A CREATE TABLE AS inherits a key that keeps every row.
  *   - `ON CONFLICT DO NOTHING` keeps the row stored under a key, whichever write stored it, and
  *     the first of the statement's own rows of one key that Elasticsearch takes; it counts the
  *     rows it creates. A table without a PRIMARY KEY takes every row. The columns the clause
  *     names, if any, are that key.
  *   - An item a bulk request fails is reported as itself, not as another one of its `_id`.
  *
  * The oracle is the query's answer on the same client; the stored side is the target's raw
  * `_search` (`_id` and `_source`), never a SQL read-back.
  */
trait WriteRowSourceSpec extends AnyFlatSpecLike with ElasticDockerTestKit with Matchers {

  lazy val log: Logger = LoggerFactory.getLogger(getClass.getName)

  implicit val system: ActorSystem = ActorSystem(generateUUID())

  lazy val client: ElasticClientApi = ElasticClientFactory.create(elasticConfig)

  protected lazy val major: Int = Try(elasticVersion.takeWhile(_ != '.').toInt).getOrElse(8)

  /** `constant_keyword` exists from Elasticsearch 7.7 on. */
  protected lazy val modern: Boolean = major >= 7

  private val mapper = new ObjectMapper()

  protected val src = "wrs_src"
  protected val emptySrc = "wrs_empty"
  protected val big = "wrs_big"

  /** TF-2a (AC4): a date read as stored, partitioned by instant (the `T.dz.s` cell). */
  protected val tz = "wrs_tz"

  /** TF-2a (AC4): an `ARRAY<KEYWORD>` partition (the `L1` / `L3` cells). */
  protected val arr = "wrs_arr"

  /** Elasticsearch 6.8 reads a format with Joda: `z` (a zone NAME) cannot be parsed there, `ZZZ` (a
    * zone id: CET, UTC) can.
    */
  private lazy val tzMapping: String =
    s"""{"properties": {"id": {"type": "keyword"}, "n": {"type": "integer"},
       | "dz": {"type": "date", "format": "${if (major < 7) "yyyy-MM-dd HH:mm ZZZ"
    else "yyyy-MM-dd HH:mm z"}"}}}""".stripMargin

  /** 2024-01-31 10:30 UTC = 11:30 CET: one instant, one partition {t1, t2}. */
  private val tzDocs: Seq[(String, String)] = Seq(
    "t1" -> """{"id":"t1","n":1,"dz":"2024-01-31 11:30 CET"}""",
    "t2" -> """{"id":"t2","n":2,"dz":"2024-01-31 10:30 UTC"}""",
    "t3" -> """{"id":"t3","n":4,"dz":"2024-02-01 00:00 UTC"}"""
  )

  private val arrMapping =
    """{"_meta": {"columns": {"tags": {"data_type": "ARRAY<KEYWORD>"}}},
      | "properties": {"id": {"type": "keyword"}, "n": {"type": "integer"},
      |  "tags": {"type": "keyword"}}}""".stripMargin

  private val arrDocs: Seq[(String, String)] = Seq(
    "a1" -> """{"id":"a1","n":1,"tags":["x","y"]}""",
    "a2" -> """{"id":"a2","n":2,"tags":["x","y"]}""",
    "a3" -> """{"id":"a3","n":4,"tags":["x"]}""",
    "a5" -> """{"id":"a5","n":16}"""
  )

  private val bigDocs = 10050

  private def srcMapping: String =
    """{"properties": {"id": {"type": "keyword"}, "g": {"type": "keyword"},
      | "k": {"type": "keyword"}, "n": {"type": "integer"}, "m": {"type": "integer"},
      | "x": {"type": "double"}, "d": {"type": "date"}, "s": {"type": "keyword"},
      | "f": {"type": "keyword"}, "c": {"type": "keyword"},""".stripMargin +
    (if (modern) """ "ck": {"type": "constant_keyword", "value": "K"},""" else "") +
    """ "obj": {"properties": {"a": {"type": "integer"}}},
      | "children": {"type": "nested",
      |   "properties": {"name": {"type": "keyword"}, "q": {"type": "integer"}}}}}""".stripMargin

  /** `n` NULL on r3 and absent on r4; `g` and `d` set on every document (no NULL partition). */
  protected val srcDocs: Seq[(String, String)] = Seq(
    "r1" -> """{"id":"r1","g":"a","k":"x","n":1,"m":1,"x":1.5,"d":"2025-01-06","s":"S1","f":"F1","c":"C1","obj":{"a":1},"children":[{"name":"c1","q":1},{"name":"c2","q":2}]}""",
    "r2" -> """{"id":"r2","g":"a","k":"x","n":2,"m":3,"x":2.5,"d":"2025-01-06","s":"S2","c":"C2","obj":{"a":2},"children":[{"name":"c3","q":3}]}""",
    "r3" -> """{"id":"r3","g":"b","k":"y","n":null,"m":5,"x":3.0,"d":"2025-01-20","s":"S3","f":null,"c":"C3"}""",
    "r4" -> """{"id":"r4","g":"b","x":null,"d":"2025-01-20","s":null,"f":"F4"}""",
    "r5" -> """{"id":"r5","g":"b","k":"y","n":7,"m":7,"x":-1.0,"d":"2025-02-01","s":"S5","f":"F5","c":"C5","obj":{"a":5}}""",
    "r6" -> """{"id":"r6","g":"c","k":"z","n":4,"m":4,"x":0.0,"d":"2025-02-01","s":"S6","c":"C6"}"""
  )

  private lazy val srcSource: Map[String, JsonNode] =
    srcDocs.map { case (id, json) => id -> mapper.readTree(json) }.toMap

  private val customDate = """{"type": "date", "format": "yyyy-MM-dd"}"""

  // ---------------------------------------------------------------------------------------------
  // Shapes
  // ---------------------------------------------------------------------------------------------

  /** Where a shape is INSERTed besides its CTAS: a declared table (`CREATE TABLE`), or a raw index
    * created with `mapping` and no pipeline.
    */
  private sealed trait Into
  private case class Declared(
    columns: String,
    pk: Seq[String],
    defaults: Map[String, Any] = Map.empty
  ) extends Into
  private case class RawIndex(mapping: String) extends Into

  /** One write shape.
    *
    * @param insert
    *   the INSERT target (columns of the INSERT = the SELECT's output names), if any
    * @param ctas
    *   also written through `CREATE TABLE ... AS`
    * @param textual
    *   `_source` columns whose stored text must be the source's, byte for byte
    * @param nested
    *   no stored top-level key is dotted (a dotted column keeps its nested shape)
    * @param sameReason
    *   a statement the query refuses at parse: the write gives the same reason
    */
  private case class Shape(
    id: String,
    select: String,
    insert: Option[Into] = None,
    ctas: Boolean = true,
    textual: Seq[String] = Nil,
    nested: Boolean = false,
    sameReason: Boolean = false,
    modernOnly: Boolean = false
  ) {
    def cols: String = Shape.outputNames(select)
    def name: String = "wrs_" + id.toLowerCase.replace("'", "p")
  }

  private object Shape {

    /** The output names of `select`, in order (the INSERT column list). */
    def outputNames(select: String): String = {
      val projection = select.substring("SELECT ".length, select.indexOf(" FROM "))
      splitTopLevel(projection)
        .map { item =>
          val i = item.toUpperCase.lastIndexOf(" AS ")
          val name = if (i >= 0) item.substring(i + 4) else item
          name.trim.split('.').last
        }
        .mkString(", ")
    }

    private def splitTopLevel(s: String): Seq[String] = {
      val out = ArrayBuffer.empty[String]
      val cur = new StringBuilder
      var depth = 0
      s.foreach {
        case '(' => depth += 1; cur += '('
        case ')' => depth -= 1; cur += ')'
        case ',' if depth == 0 =>
          out += cur.toString.trim
          cur.clear()
        case ch => cur += ch
      }
      if (cur.nonEmpty) out += cur.toString.trim
      out.toList
    }
  }

  private val w16 =
    s"SELECT id, g, n, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn FROM $src"
  private val w20 = s"SELECT id, d, COUNT(*) OVER (PARTITION BY d) AS cd FROM $src"

  private def shapes: Seq[Shape] = baseShapes ++ limitTwins

  /** TF-2a (AC4) -- each window cell paged and with `LIMIT 100`, which takes the one-shot window
    * route (`RowRoute.WindowSearch`) under the document plan.
    */
  private val limitTwinIds: Set[String] =
    Set("W16", "W17", "W19", "W20", "W20s", "W34", "W34u", "W34d", "W36", "W37", "W38")

  private def limitTwins: Seq[Shape] =
    baseShapes.filter(shape => limitTwinIds.contains(shape.id)).map { shape =>
      shape.copy(id = shape.id + "L", select = shape.select + " LIMIT 100")
    }

  private def baseShapes: Seq[Shape] = Seq(
    // ---- C1: the route (aggregations, LIMIT, window + LIMIT) ----
    Shape("W1", s"SELECT k, SUM(n) AS s, COUNT(*) AS cnt, MAX(x) AS mx FROM $src GROUP BY k"),
    Shape("W2", s"SELECT k FROM $src GROUP BY k"),
    Shape("W3", s"SELECT SUM(n) AS s, COUNT(*) AS cnt FROM $src"),
    Shape(
      "W7",
      s"SELECT id, n FROM $src ORDER BY id LIMIT 2",
      Some(Declared("id KEYWORD, n INT", Seq("id")))
    ),
    Shape("W15", s"SELECT k, COUNT(*) AS cnt FROM $src GROUP BY k ORDER BY cnt DESC LIMIT 2"),
    Shape("W25", s"SELECT d, COUNT(*) AS c FROM $src GROUP BY d"),
    Shape("W28", s"SELECT COUNT(*) AS c FROM $src HAVING COUNT(*) > 100"),
    // ---- empty source ----
    Shape("W10", s"SELECT k, SUM(n) AS s FROM $emptySrc GROUP BY k"),
    Shape("W11", s"SELECT id, n FROM $emptySrc"),
    Shape("W24", s"SELECT SUM(n) AS s, COUNT(*) AS cnt FROM $emptySrc"),
    // ---- C2: the reader (computed, constant_keyword, computed key) ----
    Shape(
      "W4",
      s"SELECT id, n + 3 AS k2, UPPER(c) AS up FROM $src",
      Some(Declared("id KEYWORD, k2 INT, up VARCHAR", Seq("id")))
    ),
    Shape(
      "W5",
      s"SELECT LOWER(id) AS rid, n FROM $src",
      Some(Declared("rid KEYWORD, n INT", Seq("rid")))
    ),
    Shape(
      "W5b",
      s"SELECT LOWER(id) AS rid, n * 2 AS n2 FROM $src",
      Some(Declared("rid KEYWORD, n2 INT", Seq("rid")))
    ),
    Shape(
      "W8",
      s"SELECT id, CASE WHEN n IS NULL THEN 'n' ELSE 'v' END AS c1, " +
      s"CASE WHEN ISNULL(n) THEN 'n' ELSE 'v' END AS c3 FROM $src",
      Some(Declared("id KEYWORD, c1 VARCHAR, c3 VARCHAR", Seq("id")))
    ),
    Shape(
      "W9",
      s"SELECT id, COALESCE(f, c) AS fc, COALESCE(f, 'z') AS fz FROM $src",
      Some(Declared("id KEYWORD, fc VARCHAR, fz VARCHAR", Seq("id")))
    ),
    Shape("W12", s"SELECT id, n, n + 1 AS n1 FROM $src"),
    Shape("W13", s"SELECT id, d + 1 AS d1 FROM $src"),
    Shape("W22", s"SELECT id, n + 1 AS n1, UPPER(s) AS us FROM $src*"),
    Shape("W23", s"SELECT id, ck FROM $src", modernOnly = true),
    // ---- controls: plain `_source` columns ----
    Shape(
      "W6",
      s"SELECT id, n, f, d FROM $src",
      Some(Declared("id KEYWORD, n INT, f KEYWORD, d DATE", Seq("id"))),
      textual = Seq("d")
    ),
    Shape("W14", s"SELECT id, n, f FROM $src"),
    Shape(
      "W29f",
      s"SELECT id, d FROM $src",
      Some(RawIndex(s"""{"properties": {"id": {"type": "keyword"}, "d": $customDate}}""")),
      ctas = false,
      textual = Seq("d")
    ),
    // ---- windows ----
    Shape("W16", w16, Some(Declared("id KEYWORD, g KEYWORD, n INT, rn BIGINT", Seq("id")))),
    Shape(
      "W17",
      s"SELECT id, g, SUM(n) OVER (PARTITION BY g) AS sg FROM $src",
      Some(Declared("id KEYWORD, g KEYWORD, sg BIGINT", Seq("id")))
    ),
    Shape(
      "W18",
      s"SELECT id, g, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn FROM $src ORDER BY id LIMIT 3",
      Some(Declared("id KEYWORD, g KEYWORD, rn BIGINT", Seq("id")))
    ),
    Shape(
      "W19",
      s"SELECT id, g, n + 1 AS n1, SUM(n) OVER (PARTITION BY g) AS sg FROM $src",
      Some(Declared("id KEYWORD, g KEYWORD, n1 BIGINT, sg BIGINT", Seq("id")))
    ),
    Shape(
      "W20",
      w20,
      Some(Declared("id KEYWORD, d DATE, cd BIGINT", Seq("id"))),
      textual = Seq("d")
    ),
    // a DATE PARTITION BY column carried into a `yyyy-MM-dd` target: kept as stored text
    Shape(
      "W20f",
      w20,
      Some(
        RawIndex(
          s"""{"properties": {"id": {"type": "keyword"}, "d": $customDate, "cd": {"type": "long"}}}"""
        )
      ),
      ctas = false,
      textual = Seq("d")
    ),
    Shape(
      "W30",
      s"SELECT id, obj.a, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM $src",
      nested = true
    ),
    // a computed-only window base: the partition's `_source` key is not output, so not stored
    Shape(
      "W34",
      s"SELECT LOWER(id) AS rid, n + 1 AS n1, SUM(n) OVER (PARTITION BY g) AS sg FROM $src",
      Some(Declared("rid KEYWORD, n1 BIGINT, sg BIGINT", Seq("rid")))
    ),
    Shape(
      "W34u",
      s"SELECT LOWER(id) AS rid, COUNT(*) OVER (PARTITION BY UPPER(g)) AS c FROM $src",
      Some(Declared("rid KEYWORD, c BIGINT", Seq("rid")))
    ),
    Shape(
      "W34d",
      s"SELECT LOWER(id) AS rid, COUNT(*) OVER (PARTITION BY obj.a) AS c FROM $src",
      Some(Declared("rid KEYWORD, c BIGINT", Seq("rid")))
    ),
    // TF-2a (AC4): a selected DATE partition (T.d.s), a date read as stored partitioned by instant
    // (T.dz.s), and a selected and an unselected ARRAY partition (L1, L3), which the query refuses
    // (TF-2d D5) and so does the write
    Shape(
      "W20s",
      s"SELECT id, n, d, SUM(n) OVER (PARTITION BY d) AS sd FROM $src",
      textual = Seq("d")
    ),
    Shape("W38", s"SELECT id, n, dz, SUM(n) OVER (PARTITION BY dz) AS sz FROM $tz"),
    Shape("W36", s"SELECT id, tags, COUNT(*) OVER (PARTITION BY tags) AS c FROM $arr"),
    Shape("W37", s"SELECT UPPER(id) AS u, COUNT(*) OVER (PARTITION BY tags) AS c FROM $arr"),
    // ---- UNNEST ----
    Shape("W31'", s"SELECT t.id, c.name, c.q FROM $src t JOIN UNNEST(t.children) AS c"),
    Shape(
      "W31c",
      s"SELECT t.id, CAST(c.q AS VARCHAR) AS qs FROM $src t JOIN UNNEST(t.children) AS c"
    ),
    // refused by the query at parse: the write gives the same reason
    Shape(
      "W31",
      s"SELECT t.id, c.name, c.q + 1 AS q1 FROM $src t JOIN UNNEST(t.children) AS c",
      sameReason = true
    ),
    // ---- a dotted column, star, a nested column ----
    Shape("W27", s"SELECT id, obj.a FROM $src", nested = true),
    Shape("W27L", s"SELECT id, obj.a FROM $src ORDER BY id LIMIT 3", nested = true),
    Shape("W33", s"SELECT * FROM $src", textual = Seq("d"), nested = true),
    Shape("W35", s"SELECT id, children FROM $src"),
    // ---- a computed NULL into a column with a DEFAULT, and into a raw `null_value` column ----
    Shape(
      "W32",
      s"SELECT id, n + 1 AS n1 FROM $src",
      Some(Declared("id KEYWORD, n1 INT DEFAULT 0", Seq("id"), Map("n1" -> 0))),
      ctas = false
    ),
    Shape(
      "W32r",
      s"SELECT id, n + 1 AS n1 FROM $src",
      Some(
        RawIndex(
          """{"properties": {"id": {"type": "keyword"}, "n1": {"type": "integer", "null_value": 0}}}"""
        )
      ),
      ctas = false
    )
  )

  // ---------------------------------------------------------------------------------------------
  // Fixture
  // ---------------------------------------------------------------------------------------------

  private def raw(method: String, path: String, body: String = ""): String = {
    val request = new Request(method, path)
    if (body.nonEmpty) request.setEntity(new NStringEntity(body, ContentType.APPLICATION_JSON))
    scala.io.Source
      .fromInputStream(restClient.performRequest(request).getEntity.getContent, "UTF-8")
      .mkString
  }

  private def drop(index: String): Unit = {
    Try(Await.result(client.run(s"DROP TABLE IF EXISTS $index"), 60.seconds))
    Try(client.deleteIndex(index))
    ()
  }

  private def create(index: String, mapping: String): Unit = {
    client
      .createIndex(index, settings = """{"number_of_shards": 1, "number_of_replicas": 0}""")
      .get shouldBe true
    client.setMapping(index, mapping).get shouldBe true
    ()
  }

  private def targets: Seq[String] =
    shapes.flatMap(s => Seq(s.name, s.name + "_c")) ++ Seq(
      "wrs_w21",
      "wrs_w25f",
      "wrs_w26",
      "wrs_w26_c"
    ) ++
    Seq("wrs_w20u", "wrs_w20u_c", "wrs_txt", "wrs_txt_t", "wrs_txt_c", "wrs_txt_f") ++
    dateCells.indices.map(i => s"${tgt}_$i") ++ Seq(s"${tgt}_v")

  override def beforeAll(): Unit = {
    super.beforeAll()
    (Seq(src, emptySrc, big, tgt, tz, arr) ++ targets).foreach(drop)
    create(src, srcMapping)
    srcDocs.foreach { case (id, source) =>
      client.index(src, id, source) match {
        case ElasticSuccess(true) =>
        case other                => fail(s"indexing $id into $src: $other")
      }
    }
    client.refresh(src)
    create(tgt, tgtMapping)
    tgtDocs.foreach { case (id, source) =>
      client.index(tgt, id, source) match {
        case ElasticSuccess(true) =>
        case other                => fail(s"indexing $id into $tgt: $other")
      }
    }
    client.refresh(tgt)
    create(emptySrc, srcMapping)
    client.refresh(emptySrc)
    Seq(tz -> (tzMapping, tzDocs), arr -> (arrMapping, arrDocs)).foreach {
      case (index, (mapping, docs)) =>
        create(index, mapping)
        docs.foreach { case (id, source) =>
          client.index(index, id, source) match {
            case ElasticSuccess(true) =>
            case other                => fail(s"indexing $id into $index: $other")
          }
        }
        client.refresh(index)
    }
    create(big, """{"properties": {"id": {"type": "keyword"}, "v": {"type": "integer"}}}""")
    implicit val bulkOptions: BulkOptions = BulkOptions(defaultIndex = big)
    val docs = (1 to bigDocs).map(i => s"""{"id":"${bigId(i)}","v":$i}""").toList
    client.bulk[String](Source(docs), identity, idKey = Some(Set("id"))) match {
      case ElasticSuccess(_)     =>
      case ElasticFailure(error) => fail(s"bulk into $big: ${error.message}")
    }
    client.refresh(big)
    ()
  }

  override def afterAll(): Unit = {
    (Seq(src, emptySrc, big, tgt, tz, arr) ++ targets).foreach(drop)
    super.afterAll()
  }

  private def bigId(i: Int): String = "b%05d".format(i)

  // ---------------------------------------------------------------------------------------------
  // Answers and stored documents
  // ---------------------------------------------------------------------------------------------

  protected def run(sql: String): Either[String, QueryResult] =
    Try(Await.result(client.run(sql), 120.seconds)).toEither.left
      .map(t => s"THROW ${t.getMessage}")
      .flatMap {
        case ElasticSuccess(result) => Right(result)
        case ElasticFailure(error)  => Left(error.message)
      }

  protected def runOk(sql: String): QueryResult =
    run(sql).fold(e => fail(s"[$sql] failed: $e"), identity)

  protected def answer(result: QueryResult): (Seq[ListMap[String, Any]], Option[ResultSchema]) =
    result match {
      case q: QueryRows       => (q.rows, q.schema)
      case q: QueryStructured => (q.response.results, q.schema)
      case q: QueryStream =>
        (Await.result(q.stream.map(_._1).runWith(Sink.seq), 120.seconds), q.schema)
      case other => fail(s"unexpected result $other")
    }

  /** A stored document: its `_id` and its `_source`. */
  private case class Stored(id: String, source: JsonNode) {
    def row: Map[String, Any] = normRow(scalaOf(source).asInstanceOf[Map[String, Any]])
  }

  private def stored(index: String): Seq[Stored] =
    Try {
      client.refresh(index)
      val hits = mapper
        .readTree(
          raw("POST", s"/$index/_search", """{"size": 10000, "query": {"match_all": {}}}""")
        )
        .path("hits")
        .path("hits")
      (0 until hits.size()).map { i =>
        val hit = hits.get(i)
        Stored(hit.path("_id").asText(), hit.path("_source"))
      }
    }.getOrElse(Nil)

  private def count(index: String): Long =
    Try {
      client.refresh(index)
      mapper.readTree(raw("GET", s"/$index/_count")).path("count").asLong()
    }.getOrElse(-1L)

  private def scalaOf(node: JsonNode): Any =
    if (node == null || node.isNull || node.isMissingNode) null
    else if (node.isNumber) BigDecimal(node.decimalValue())
    else if (node.isBoolean) node.booleanValue()
    else if (node.isTextual) node.textValue()
    else if (node.isArray) node.elements().asScala.map(scalaOf).toList
    else if (node.isObject)
      node.fields().asScala.map(e => e.getKey -> scalaOf(e.getValue)).toMap
    else node.toString

  /** A value as the comparison reads it: a number by its value, a temporal by its instant (a time
    * of day as itself), a list element by element, an object flattened into dotted keys.
    */
  private def normValue(v: Any): Any = v match {
    case null | None             => null
    case Some(x)                 => normValue(x)
    case n: BigDecimal           => n
    case n: java.math.BigDecimal => BigDecimal(n)
    case n: BigInt               => BigDecimal(n)
    case n: java.math.BigInteger => BigDecimal(BigInt(n))
    case n: Double               => BigDecimal(n)
    case n: Float                => BigDecimal(n.toString)
    case n: Number               => BigDecimal(n.longValue())
    case z: ZonedDateTime        => z.toInstant
    case o: OffsetDateTime       => o.toInstant
    case i: Instant              => i
    case l: LocalDateTime        => l.toInstant(ZoneOffset.UTC)
    case d: LocalDate            => d.atStartOfDay(ZoneOffset.UTC).toInstant
    case t: java.sql.Timestamp   => t.toInstant
    case d: java.sql.Date        => d.toLocalDate.atStartOfDay(ZoneOffset.UTC).toInstant
    case d: java.util.Date       => d.toInstant
    case m: Map[_, _]            => m.map { case (k, x) => k.toString -> normValue(x) }
    case m: java.util.Map[_, _]  => normValue(m.asScala.toMap)
    case s: Seq[_]               => s.map(elementOf).toList
    case a: Array[_]             => a.toList.map(elementOf)
    case l: java.util.List[_]    => l.asScala.toList.map(elementOf)
    case other                   => other
  }

  private def elementOf(v: Any): Any = normValue(v) match {
    case m: Map[_, _] => flat(m.asInstanceOf[Map[String, Any]])
    case other        => other
  }

  private def flat(m: Map[String, Any], prefix: String = ""): Map[String, Any] =
    m.toSeq.flatMap {
      case (_, null)           => Nil
      case (k, sub: Map[_, _]) => flat(sub.asInstanceOf[Map[String, Any]], s"$prefix$k.").toSeq
      case (k, x)              => Seq(s"$prefix$k" -> x)
    }.toMap

  /** A row as the comparison reads it: NULL an absent key, objects flattened. */
  private def normRow(row: Map[String, Any]): Map[String, Any] =
    flat(row.map { case (k, v) => k -> normValue(v) })

  private def instantOf(text: String): Option[Instant] =
    Try(Instant.parse(text))
      .orElse(Try(OffsetDateTime.parse(text).toInstant))
      .orElse(Try(ZonedDateTime.parse(text).toInstant))
      .orElse(Try(LocalDateTime.parse(text).toInstant(ZoneOffset.UTC)))
      .orElse(Try(LocalDate.parse(text).atStartOfDay(ZoneOffset.UTC).toInstant))
      .toOption

  private def matches(e: Any, s: Any): Boolean = (e, s) match {
    case (null, null)                  => true
    case (null, _) | (_, null)         => false
    case (ei: Instant, ss: String)     => instantOf(ss).contains(ei)
    case (ei: Instant, sn: BigDecimal) => Instant.ofEpochMilli(sn.toLong) == ei
    case (et: LocalTime, ss: String)   => Try(LocalTime.parse(ss)).toOption.contains(et)
    case (el: List[_], sl: List[_]) =>
      el.size == sl.size && el.zip(sl).forall { case (a, b) => matches(a, b) }
    case (em: Map[_, _], sm: Map[_, _]) =>
      rowMatches(em.asInstanceOf[Map[String, Any]], sm.asInstanceOf[Map[String, Any]])
    case (en: BigDecimal, sn: BigDecimal) => en.compare(sn) == 0
    case _                                => e == s
  }

  private def rowMatches(e: Map[String, Any], s: Map[String, Any]): Boolean =
    e.keySet == s.keySet && e.forall { case (k, v) => matches(v, s(k)) }

  /** The expected rows no stored row matches, and the stored rows left over (a multiset match). */
  private def unmatched(
    expected: Seq[Map[String, Any]],
    actual: Seq[Map[String, Any]]
  ): (Seq[Map[String, Any]], Seq[Map[String, Any]]) = {
    val left = ArrayBuffer(actual: _*)
    val missing = expected.filterNot { e =>
      val i = left.indexWhere(s => rowMatches(e, s))
      if (i >= 0) { left.remove(i); true }
      else false
    }
    (missing, left.toList)
  }

  private def show(rows: Seq[Map[String, Any]]): String =
    rows
      .map(_.toSeq.sortBy(_._1).map { case (k, v) => s"$k=$v" }.mkString("{", ", ", "}"))
      .sorted
      .mkString(" ")

  /** The query's answer, its DEFAULTs applied to a NULL; `Left` when the query refuses it -- a
    * stream that fails when it runs (`run` answers a stream before any row) included.
    */
  private def expectedOf(
    select: String,
    defaults: Map[String, Any]
  ): Either[String, Seq[Map[String, Any]]] =
    run(select).flatMap { result =>
      Try(answer(result)._1) match {
        case Failure(error) => Left(Option(error.getMessage).getOrElse(error.toString))
        case Success(rows) =>
          Right(rows.map { row =>
            val withDefaults =
              defaults.foldLeft(row - ElasticConversion.DocumentIdField: Map[String, Any]) {
                case (r, (k, v)) =>
                  if (r.get(k).forall(x => x == null || x == None)) r + (k -> v) else r
              }
            normRow(withDefaults)
          })
      }
    }

  // ---------------------------------------------------------------------------------------------
  // One write, compared with the query's answer
  // ---------------------------------------------------------------------------------------------

  private def writeAndCompare(
    shape: Shape,
    target: String,
    write: String,
    pk: Seq[String],
    defaults: Map[String, Any]
  ): Unit = {
    val expected = expectedOf(shape.select, defaults)
    val result = run(write)
    val docs = stored(target)
    expected match {
      case Left(refusal) =>
        withClue(s"[$write] the query refuses ($refusal): ") {
          result.isLeft shouldBe true
          docs shouldBe empty
          if (shape.sameReason) {
            val reason = refusal.split("]: ", 2).last
            result.fold(identity, _ => "") should include(reason)
          }
        }
      case Right(rows) =>
        result match {
          case Left(error) =>
            fail(s"[$write] refused ($error) where the query answers ${rows.size} row(s)")
          case Right(_) =>
        }
        val actual = docs.map(_.row)
        val (missing, extra) = unmatched(rows, actual)
        withClue(
          s"[$write]\n expected ${rows.size}: ${show(rows)}\n stored ${actual.size}: ${show(actual)}\n" +
          s" raw: ${docs.map(d => s"${d.id}=>${d.source}").sorted.mkString(" ")}\n"
        ) {
          missing shouldBe empty
          extra shouldBe empty
          if (pk.nonEmpty)
            docs.map(_.id).sorted shouldBe rows
              .map(r => CompositeKey.id(pk.map(c => String.valueOf(r.getOrElse(c, "")))))
              .sorted
          if (shape.nested)
            docs.flatMap(_.source.fieldNames().asScala).filter(_.contains('.')) shouldBe empty
          shape.textual.foreach { column =>
            docs.foreach { d =>
              val id = d.source.path("id").asText()
              srcSource.get(id).foreach { source =>
                withClue(s"stored text of $column on $id: ") {
                  d.source.path(column).toString shouldBe source.path(column).toString
                }
              }
            }
          }
        }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // AC2 / AC3 / AC4 / AC5 -- every shape, INSERT and CTAS
  // ---------------------------------------------------------------------------------------------

  behavior of "A write from a SELECT"

  shapes.foreach { shape =>
    shape.insert.foreach { into =>
      it should s"store what the query answers: ${shape.id} through INSERT" in {
        assume(modern || !shape.modernOnly, "constant_keyword exists from Elasticsearch 7.7 on")
        val target = shape.name
        drop(target)
        val (pk, defaults) = into match {
          case Declared(columns, key, dflts) =>
            val keyClause = if (key.isEmpty) "" else s", PRIMARY KEY (${key.mkString(", ")})"
            runOk(s"CREATE TABLE $target ($columns$keyClause)")
            (key, dflts)
          case RawIndex(mapping) =>
            create(target, mapping)
            (Nil, Map.empty[String, Any])
        }
        writeAndCompare(
          shape,
          target,
          s"INSERT INTO $target (${shape.cols}) AS ${shape.select}",
          pk,
          defaults
        )
      }
    }
    if (shape.ctas)
      it should s"store what the query answers: ${shape.id} through CTAS" in {
        assume(modern || !shape.modernOnly, "constant_keyword exists from Elasticsearch 7.7 on")
        val target = shape.name + "_c"
        drop(target)
        writeAndCompare(shape, target, s"CREATE TABLE $target AS ${shape.select}", Nil, Map.empty)
      }
  }

  it should "address a computed key's documents from a later INSERT ... VALUES and upsert (W21)" in {
    val target = "wrs_w21"
    val select = s"SELECT LOWER(id) AS rid, n FROM $src"
    drop(target)
    runOk(s"CREATE TABLE $target (rid KEYWORD, n INT, PRIMARY KEY (rid))")
    runOk(s"INSERT INTO $target (rid, n) AS $select")
    stored(target).map(_.id).sorted shouldBe Seq("r1", "r2", "r3", "r4", "r5", "r6")
    stored(target).map(_.source.path("rid").isTextual).distinct shouldBe Seq(true)
    run(s"INSERT INTO $target (rid, n) VALUES ('r1', 99)")
    count(target) shouldBe 6L
    answer(runOk(s"SELECT rid, n FROM $target WHERE rid = 'r1'"))._1 should have size 1
    runOk(s"INSERT INTO $target (rid, n) AS $select ON CONFLICT DO UPDATE")
    count(target) shouldBe 6L
    answer(runOk(s"SELECT rid FROM $target"))._1.map(_.get("rid")).distinct should have size 6
  }

  it should "write a GROUP BY DATE key as the query's timestamp, refused by a yyyy-MM-dd target (W25f)" in {
    val target = "wrs_w25f"
    drop(target)
    create(target, s"""{"properties": {"d": $customDate, "c": {"type": "long"}}}""")
    val result = run(s"INSERT INTO $target (d, c) AS SELECT d, COUNT(*) AS c FROM $src GROUP BY d")
    withClue(s"W25f result $result, stored ${stored(target).map(_.source)}: ") {
      stored(target) shouldBe empty
      // Elasticsearch refuses each of the 3 groups (one per date): none stored, 3 rejected
      result match {
        case Right(d: DmlResult) => (d.inserted, d.rejected) shouldBe ((0L, 3L))
        case other => fail(s"expected the 3 groups refused by Elasticsearch, got $other")
      }
    }
  }

  it should "store the window's value over an unselected DATE partition, through INSERT and CTAS (W20u)" in {
    // The write and the query read the partition from its doc value (TF-2a), so both answer the
    // window's value -- the one the query answers when `d` is output (its selected twin): no
    // exception to the query oracle any more (main's query answered NULL there).
    val w20u = s"SELECT id, n, SUM(n) OVER (PARTITION BY d) AS sd FROM $src"
    val twin = s"SELECT id, n, d, SUM(n) OVER (PARTITION BY d) AS sd FROM $src"
    val expected =
      answer(runOk(twin))._1.map(r => normRow(r - ElasticConversion.DocumentIdField - "d"))
    // canary: the window has a value (r1's partition, 2025-01-06: 1 + 2)
    expected
      .find(_.get("id").contains("r1"))
      .flatMap(_.get("sd"))
      .exists(v => matches(BigDecimal(3), v)) shouldBe true
    // the query answers it too
    val (missingFromQuery, extraInQuery) =
      unmatched(
        expected,
        answer(runOk(w20u))._1.map(r => normRow(r - ElasticConversion.DocumentIdField))
      )
    missingFromQuery shouldBe empty
    extraInQuery shouldBe empty
    Seq(
      "wrs_w20u" -> Some("CREATE TABLE wrs_w20u (id KEYWORD, n INT, sd BIGINT, PRIMARY KEY (id))"),
      "wrs_w20u_c" -> None
    ).foreach { case (target, ddl) =>
      drop(target)
      ddl.foreach(runOk)
      val write =
        ddl.fold(s"CREATE TABLE $target AS $w20u")(_ => s"INSERT INTO $target (id, n, sd) AS $w20u")
      val result = run(write)
      val docs = stored(target)
      val actual = docs.map(_.row)
      val (missing, extra) = unmatched(expected, actual)
      withClue(
        s"[$write] result $result\n expected ${expected.size}: ${show(expected)}\n" +
        s" stored ${actual.size}: ${show(actual)}\n"
      ) {
        result.isRight shouldBe true
        missing shouldBe empty
        extra shouldBe empty
      }
    }
  }

  private val txt = "wrs_txt"

  /** `ts` takes an ISO date-time with or without its fraction on every major (Joda's
    * `strict_date_time`, on Elasticsearch 6, requires the zero fraction 0.25.0's spelling drops).
    */
  private val txtMapping =
    """{"properties": {"id": {"type": "keyword"},
      | "ts": {"type": "date", "format": "strict_date_optional_time"}, "kw": {"type": "keyword"},
      | "d2": {"type": "date"}}}""".stripMargin

  private val txtDoc =
    """{"id":"t1","ts":"2025-01-06T10:15:30.000+02:00","kw":"2025-01-06T10:15:30.000+02:00",""" +
    """"d2":"2025-01-06T10:15:30.123456Z"}"""

  /** What 0.25.0's write stored for [[txtDoc]], and what a write stores now (text exact, dates
    * typed): the keyword's text verbatim, as the query answers it; each date as 0.25.0 read it, its
    * typed value printed by the write (`ts` without its zero fraction, `d2` with its micros).
    */
  private val txtStored =
    """{"id":"t1","ts":"2025-01-06T10:15:30+02:00","kw":"2025-01-06T10:15:30.000+02:00",""" +
    """"d2":"2025-01-06T10:15:30.123456Z"}"""

  /** A target whose `ts` format takes 0.25.0's spelling of [[txtDoc]] 's `ts` only (no fraction):
    * java.time's offset pattern, Joda's on Elasticsearch 6.
    */
  private def narrowTxtMapping: String = {
    val format = if (modern) "yyyy-MM-dd'T'HH:mm:ssXXX" else "yyyy-MM-dd'T'HH:mm:ssZZ"
    s"""{"properties": {"id": {"type": "keyword"},
       | "ts": {"type": "date", "format": "$format"}, "kw": {"type": "keyword"},
       | "d2": {"type": "date"}}}""".stripMargin
  }

  it should "store a keyword's ISO-like text verbatim and a date as 0.25.0 did, INSERT and CTAS" in {
    drop(txt)
    create(txt, txtMapping)
    client.index(txt, "t1", txtDoc) match {
      case ElasticSuccess(true) =>
      case other                => fail(s"indexing t1 into $txt: $other")
    }
    client.refresh(txt)
    val select = s"SELECT id, ts, kw, d2 FROM $txt"
    val expected = answer(runOk(select))._1.map(r => normRow(r - ElasticConversion.DocumentIdField))
    // the source's own mapping, a CTAS, and a target whose `ts` format takes only 0.25.0's
    // spelling: a target that took 0.25.0's write takes this one
    Seq(
      "wrs_txt_t" -> Some(txtMapping),
      "wrs_txt_c" -> None,
      "wrs_txt_f" -> Some(narrowTxtMapping)
    ).foreach { case (target, mapping) =>
      drop(target)
      mapping.foreach(create(target, _))
      val write =
        if (mapping.isDefined) s"INSERT INTO $target (id, ts, kw, d2) AS $select"
        else s"CREATE TABLE $target AS $select"
      val result = run(write)
      val docs = stored(target)
      withClue(s"[$write] result $result, stored ${docs.map(_.source)}: ") {
        result.isRight shouldBe true
        // the keyword byte for byte, never re-read as a temporal and re-printed; each date as
        // 0.25.0 stored it
        docs.map(_.source) shouldBe Seq(mapper.readTree(txtStored))
        // and the query's values: a timestamp by its instant, a keyword as its text (`d2`'s
        // micros, under a `date` column, not `date_nanos`, are compared by their stored text only)
        expected should have size 1
        Seq("id", "ts", "kw").foreach { column =>
          withClue(s"$column: ") {
            matches(
              expected.head.getOrElse(column, null),
              docs.head.row.getOrElse(column, null)
            ) shouldBe
            true
          }
        }
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // TF-1e -- a text written into a column the target indexes as a date is written as a date
  // ---------------------------------------------------------------------------------------------

  private val tgt = "wrs_tgt"

  private val tgtText = "2025-01-06T10:15:30.000+02:00"
  private val tgtText2 = "2025-01-07T10:15:30.000+02:00"

  /** The instants of [[tgtText]] and [[tgtText2]]. */
  private val tgtInstant = 1736151330000L
  private val tgtInstant2 = 1736237730000L

  /** Every text column of [[tgt]] is a keyword holding a date-like text: on `t1`, a scalar, an
    * array of two, an object's field and a nested list's; `t2` holds none of them (NULL is never
    * cast).
    */
  private val tgtMapping =
    """{"properties": {"id": {"type": "keyword"}, "n": {"type": "integer"},
      | "kw": {"type": "keyword"}, "ka": {"type": "keyword"},
      | "obj": {"properties": {"at": {"type": "keyword"}}},
      | "items": {"type": "nested", "properties": {"at": {"type": "keyword"}}}}}""".stripMargin

  private val tgtDocs: Seq[(String, String)] = Seq(
    "t1" -> (s"""{"id":"t1","n":1,"kw":"$tgtText","ka":["$tgtText","$tgtText2"],""" +
    s""""obj":{"at":"$tgtText"},"items":[{"at":"$tgtText"},{"at":"$tgtText2"}]}"""),
    "t2" -> """{"id":"t2","n":2}"""
  )

  /** A date taking 0.25.0's spelling of [[tgtText]] (no fraction) only, never its own: java.time's
    * offset pattern, Joda's on Elasticsearch 6 (which refuses `XXX`).
    */
  private def tgtNarrow: String = {
    val format = if (modern) "yyyy-MM-dd'T'HH:mm:ssXXX" else "yyyy-MM-dd'T'HH:mm:ssZZ"
    s"""{"type": "date", "format": "$format"}"""
  }

  /** One write of a [[tgt]] text into a target date.
    *
    * @param props
    *   the target's properties beside `id`, `@narrow` standing for [[tgtNarrow]]
    * @param cols
    *   the INSERT's column list (none: the SELECT's)
    * @param field
    *   the target date path whose doc values are read (`nested`: under that nested path)
    * @param instants
    *   the doc values the written documents hold at `field`, all together
    * @param text
    *   `t1`'s stored text at `field`, when it is checked
    * @param queryAnswers
    *   the query answers the SELECT, so the write stores as many documents (else one per source
    *   document)
    */
  private case class DateCell(
    id: String,
    select: String,
    props: String,
    cols: Option[String],
    field: String,
    nested: Option[String] = None,
    instants: Seq[Long] = Seq(tgtInstant),
    text: Option[String] = None,
    queryAnswers: Boolean = true
  )

  private def dateCells: Seq[DateCell] = {
    val kw = """"kw": @narrow"""
    val window = s"SELECT id, kw, SUM(n) OVER (PARTITION BY kw) AS sn FROM $tgt"
    Seq(
      DateCell(
        "kw",
        s"SELECT id, kw FROM $tgt",
        kw,
        Some("id, kw"),
        "kw",
        text = Some("2025-01-06T10:15:30+02:00")
      ),
      DateCell("kw AS d", s"SELECT id, kw AS d FROM $tgt", """"d": @narrow""", Some("id, d"), "d"),
      DateCell(
        "obj",
        s"SELECT id, obj FROM $tgt",
        """"obj": {"properties": {"at": @narrow}}""",
        Some("id, obj"),
        "obj.at"
      ),
      DateCell(
        "obj.at",
        s"SELECT id, obj.at FROM $tgt",
        """"obj": {"properties": {"at": @narrow}}""",
        None,
        "obj.at"
      ),
      DateCell("TRIM(kw) AS kw", s"SELECT id, TRIM(kw) AS kw FROM $tgt", kw, Some("id, kw"), "kw"),
      DateCell(
        "GROUP BY kw",
        s"SELECT kw, COUNT(*) AS c FROM $tgt GROUP BY kw",
        s"""$kw, "c": {"type": "long"}""",
        Some("kw, c"),
        "kw"
      ),
      DateCell(
        "a window over kw",
        window,
        s"""$kw, "sn": {"type": "long"}""",
        Some("id, kw, sn"),
        "kw"
      ),
      DateCell(
        "a window over kw with ORDER BY id LIMIT 5",
        s"$window ORDER BY id LIMIT 5",
        s"""$kw, "sn": {"type": "long"}""",
        Some("id, kw, sn"),
        "kw"
      ),
      DateCell(
        "ORDER BY id LIMIT 5",
        s"SELECT id, kw FROM $tgt ORDER BY id LIMIT 5",
        kw,
        Some("id, kw"),
        "kw"
      ),
      // the query refuses `ka` (not declared a list): the write is checked by its doc values
      DateCell(
        "an array of texts",
        s"SELECT id, ka FROM $tgt",
        """"ka": @narrow""",
        Some("id, ka"),
        "ka",
        instants = Seq(tgtInstant, tgtInstant2),
        queryAnswers = false
      ),
      DateCell(
        "a nested list",
        s"SELECT id, items FROM $tgt",
        """"items": {"type": "nested", "properties": {"at": @narrow}}""",
        Some("id, items"),
        "items.at",
        nested = Some("items"),
        instants = Seq(tgtInstant, tgtInstant2)
      ),
      DateCell(
        "a keyword holding a date multi-field",
        s"SELECT id, kw FROM $tgt",
        """"kw": {"type": "keyword", "fields": {"d": @narrow}}""",
        Some("id, kw"),
        "kw.d"
      )
    )
  }

  /** The doc values the documents of `index` hold at `cell.field`, sorted: `epoch_millis` doc
    * values, or, under a nested path, each expected instant one nested document holds.
    */
  private def dateValues(index: String, cell: DateCell): Seq[Long] =
    Try {
      client.refresh(index)
      cell.nested match {
        case Some(path) =>
          cell.instants.filter { instant =>
            val query =
              s"""{"query": {"nested": {"path": "$path", "query": {"range": {"${cell.field}":
                 | {"gte": "$instant", "lte": "$instant", "format": "epoch_millis"}}}}}}""".stripMargin
            mapper.readTree(raw("POST", s"/$index/_count", query)).path("count").asLong() == 1L
          }
        case None =>
          val hits = mapper
            .readTree(
              raw(
                "POST",
                s"/$index/_search",
                s"""{"size": 10000, "query": {"match_all": {}},
                   | "docvalue_fields": [{"field": "${cell.field}", "format": "epoch_millis"}]}""".stripMargin
              )
            )
            .path("hits")
            .path("hits")
          (0 until hits.size()).flatMap { i =>
            hits.get(i).path("fields").path(cell.field).elements().asScala.map { v =>
              BigDecimal(v.asText()).toLong
            }
          }
      }
    }.getOrElse(Nil).sorted

  dateCells.zipWithIndex.foreach { case (cell, i) =>
    it should s"write a text into a date column as a date: ${cell.id}" in {
      val target = s"${tgt}_$i"
      drop(target)
      create(
        target,
        s"""{"properties": {"id": {"type": "keyword"}, ${cell.props
          .replace("@narrow", tgtNarrow)}}}"""
      )
      val expected: Long =
        if (cell.queryAnswers)
          expectedOf(cell.select, Map.empty)
            .fold(e => fail(s"[${cell.select}] the query refuses: $e"), _.size.toLong)
        else tgtDocs.size.toLong
      val write = cell.cols.fold(s"INSERT INTO $target AS ${cell.select}")(c =>
        s"INSERT INTO $target ($c) AS ${cell.select}"
      )
      val result = run(write)
      val docs = stored(target)
      withClue(s"[$write] result $result, stored ${docs.map(_.source)}: ") {
        result match {
          case Right(d: DmlResult) => (d.inserted, d.rejected) shouldBe ((expected, 0L))
          case other               => fail(s"expected the write accepted, got $other")
        }
        docs should have size expected
        // the query's instant, as Elasticsearch indexed it
        dateValues(target, cell) shouldBe cell.instants.sorted
        cell.text.foreach { text =>
          docs
            .map(_.source)
            .find(_.path("id").asText() == "t1")
            .map(_.path(cell.field).asText()) shouldBe Some(text)
        }
      }
    }
  }

  it should "write an INSERT ... VALUES text into a date column as it is spelled (D5)" in {
    val target = s"${tgt}_v"
    drop(target)
    create(target, """{"properties": {"id": {"type": "keyword"}, "kw": {"type": "date"}}}""")
    val result = run(s"INSERT INTO $target (id, kw) VALUES ('v1', '$tgtText')")
    val docs = stored(target)
    withClue(s"result $result, stored ${docs.map(_.source)}: ") {
      result match {
        case Right(d: DmlResult) => (d.inserted, d.rejected) shouldBe ((1L, 0L))
        case other               => fail(s"expected the write accepted, got $other")
      }
      docs.map(_.source.path("kw").asText()) shouldBe Seq(tgtText)
    }
  }

  it should "write a LIMIT above max_result_window: the first LIMIT rows (W26)" in {
    val w26 = s"SELECT id, v FROM $big ORDER BY id LIMIT 10001"
    Seq(
      "wrs_w26"   -> Some("CREATE TABLE wrs_w26 (id KEYWORD, v INT, PRIMARY KEY (id))"),
      "wrs_w26_c" -> None
    ).foreach { case (target, ddl) =>
      drop(target)
      ddl.foreach(runOk)
      val write =
        ddl.fold(s"CREATE TABLE $target AS $w26")(_ => s"INSERT INTO $target (id, v) AS $w26")
      withClue(s"[$write] ") {
        run(write).isRight shouldBe true
        count(target) shouldBe 10001L
        val aggs = mapper
          .readTree(
            raw(
              "POST",
              s"/$target/_search",
              """{"size": 0, "aggs": {"mn": {"min": {"field": "v"}}, "mx": {"max": {"field": "v"}}}}"""
            )
          )
          .path("aggregations")
        (
          aggs.path("mn").path("value").asDouble(),
          aggs.path("mx").path("value").asDouble()
        ) shouldBe
        ((1.0, 10001.0))
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // AC7 -- the public scroll answers the query
  // ---------------------------------------------------------------------------------------------

  private def scrolled(sql: String): Seq[ListMap[String, Any]] = {
    implicit val context: ConversionContext = NativeContext
    Await.result(client.scroll(SelectStatement(sql)).map(_._1).runWith(Sink.seq), 120.seconds)
  }

  private val scrollStatements: Seq[(String, Boolean)] = Seq(
    s"SELECT g, COUNT(*) AS c FROM $src GROUP BY g"  -> false,
    s"SELECT SUM(n) AS s, COUNT(*) AS cnt FROM $src" -> false,
    s"SELECT id, n FROM $src ORDER BY id LIMIT 2"    -> true,
    s"SELECT id, g, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn FROM $src ORDER BY id LIMIT 3" -> true,
    s"SELECT t.id, c.name, c.q FROM $src t JOIN UNNEST(t.children) AS c" -> false
  )

  behavior of "The public scroll"

  scrollStatements.foreach { case (sql, ordered) =>
    it should s"stream the rows run answers: $sql" in {
      val expected = answer(runOk(sql))._1.map(r => normRow(r - ElasticConversion.DocumentIdField))
      val actual = scrolled(sql).map(r => normRow(r - ElasticConversion.DocumentIdField))
      withClue(
        s"[$sql]\n run ${expected.size}: ${show(expected)}\n scroll ${actual.size}: ${show(actual)}\n"
      ) {
        if (ordered) {
          actual should have size expected.size.toLong
          actual.zip(expected).forall { case (a, e) => rowMatches(e, a) } shouldBe true
        } else {
          val (missing, extra) = unmatched(expected, actual)
          missing shouldBe empty
          extra shouldBe empty
        }
      }
    }

    it should s"declare the schema run carries: $sql" in {
      implicit val context: ConversionContext = NativeContext
      client.scrollWithSchema(SelectStatement(sql))._1 shouldBe answer(runOk(sql))._2
    }
  }

  it should "stream the first LIMIT rows of a LIMIT above max_result_window (W26)" in {
    scrolled(s"SELECT id, v FROM $big ORDER BY id LIMIT 10001").map(r =>
      String.valueOf(r("id"))
    ) shouldBe
    (1 to 10001).map(bigId)
  }

  private def scrollAs[T: Manifest](sql: String): Seq[T] =
    Await.result(
      client.scrollAsUnchecked[T](SelectStatement(sql)).map(_._1).runWith(Sink.seq),
      120.seconds
    )

  private def searchAs[T: Manifest](sql: String): Seq[T] =
    client.searchAsUnchecked[T](SelectStatement(sql)) match {
      case ElasticSuccess(rows) => rows
      case ElasticFailure(e)    => fail(s"[$sql] ${e.message}")
    }

  it should "answer scrollAsUnchecked as searchAsUnchecked: a GROUP BY" in {
    val sql = s"SELECT g, COUNT(*) AS c FROM $src GROUP BY g"
    scrollAs[WriteRowSourceGroup](sql).sortBy(_.g) shouldBe searchAs[WriteRowSourceGroup](sql)
      .sortBy(_.g)
  }

  it should "answer scrollAsUnchecked as searchAsUnchecked: ORDER BY id LIMIT 2" in {
    val sql = s"SELECT id, n FROM $src ORDER BY id LIMIT 2"
    scrollAs[WriteRowSourceValue](sql) shouldBe searchAs[WriteRowSourceValue](sql)
  }

  it should "answer scrollAsUnchecked as searchAsUnchecked: a window with a LIMIT (W18)" in {
    val sql =
      s"SELECT id, g, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn FROM $src ORDER BY id LIMIT 3"
    scrollAs[WriteRowSourceRank](sql) shouldBe searchAs[WriteRowSourceRank](sql)
  }

  // ---------------------------------------------------------------------------------------------
  // One row per PRIMARY KEY
  // ---------------------------------------------------------------------------------------------

  behavior of "A PRIMARY KEY"

  /** Each key and the `_id` the table's pipeline gives it, written out: MEASURED on 6.8.23,
    * 7.17.29, 8.18.3 and 9.0.3. The key itself is the `_id` 0.25.0 gave it in an upsert.
    */
  private val pkIds: Seq[(String, String)] = Seq(
    """DOM\bob"""      -> """DOM\\bob""",
    """q"t"""          -> """q\"t""",
    "tab\tx"           -> """tab\tx""",
    s"soh${1.toChar}x" -> ("soh\\" + "u0001x"),
    "/<&é😀"           -> "/<&é😀",
    "plain"            -> "plain"
  )
  private val pkKeys: Seq[String] = pkIds.map(_._1)
  private val pkTemplateIds: Seq[String] = pkIds.map(_._2)

  /** A row per key, its value `from`, `from + 1`, ... */
  private def pkRows(from: Int): Seq[(String, Int)] =
    pkKeys.zipWithIndex.map { case (k, i) => k -> (from + i) }

  private def sqlText(text: String): String =
    "'" + text.replace("\\", "\\\\").replace("'", "''") + "'"

  private def json(fields: (String, Any)*): String = {
    val node = mapper.createObjectNode()
    fields.foreach {
      case (name, text: String) => node.put(name, text)
      case (name, n: Int)       => node.put(name, n)
      case (name, other)        => throw new IllegalArgumentException(s"$name: $other")
    }
    node.toString
  }

  /** `documents`, each under its `_id`, stored as an earlier version left them: no pipeline runs.
    */
  private def seed(index: String, documents: Seq[(String, String)]): Unit = {
    val body = documents.map { case (id, source) =>
      s"""{"index":${json("_id" -> id)}}\n$source\n"""
    }.mkString
    val typed = if (major < 7) s"/$index/_doc" else s"/$index"
    val response = mapper.readTree(raw("POST", s"$typed/_bulk?pipeline=_none&refresh=true", body))
    withClue(s"$response ") { response.path("errors").asBoolean(true) shouldBe false }
    ()
  }

  /** What `index` holds: `_id`, key and value of each document, in the order of the values. */
  private def pkStored(index: String): Seq[(String, String, Int)] = {
    raw("POST", s"/$index/_refresh")
    val hits = mapper
      .readTree(raw("POST", s"/$index/_search", """{"size": 1000, "query": {"match_all": {}}}"""))
      .path("hits")
      .path("hits")
      .elements()
      .asScala
      .toList
    hits
      .map { hit =>
        val source = hit.path("_source")
        (hit.path("_id").asText(), source.path("k").asText(), source.path("v").asInt())
      }
      .sortBy(_._3)
  }

  private def pkExpected(ids: Seq[String], from: Int): Seq[(String, String, Int)] =
    ids.zip(pkRows(from)).map { case (id, (k, v)) => (id, k, v) }

  private def pkTable(table: String): Unit = {
    drop(table)
    runOk(s"CREATE TABLE $table (k KEYWORD, v INT, PRIMARY KEY (k))")
    ()
  }

  private def copyFrom(lines: Seq[String], target: String, upsert: Boolean): String = {
    val file = java.io.File.createTempFile("wrs_pk", ".jsonl")
    file.deleteOnExit()
    java.nio.file.Files.write(file.toPath, lines.mkString("", "\n", "\n").getBytes("UTF-8"))
    s"""COPY INTO $target FROM "${file.getAbsolutePath}"""" +
    (if (upsert) " ON CONFLICT DO UPDATE" else "")
  }

  /** The statement that writes rows into `target (k, v)`, an upsert or not. */
  private type PkWrite = (String, Seq[(String, Int)], Boolean) => String

  private val pkValues: PkWrite = (target, rows, upsert) =>
    rows
      .map { case (k, v) => s"(${sqlText(k)}, $v)" }
      .mkString(s"INSERT INTO $target (k, v) VALUES ", ", ", "") +
    (if (upsert) " ON CONFLICT DO UPDATE" else "")

  private val pkSelect: PkWrite = (target, rows, upsert) => {
    val source = s"${target}_src"
    drop(source)
    create(source, """{"properties": {"k": {"type": "keyword"}, "v": {"type": "integer"}}}""")
    seed(source, rows.zipWithIndex.map { case ((k, v), i) => s"s$i" -> json("k" -> k, "v" -> v) })
    s"INSERT INTO $target (k, v) AS SELECT k, v FROM $source" +
    (if (upsert) " ON CONFLICT DO UPDATE" else "")
  }

  private val pkCopy: PkWrite = (target, rows, upsert) =>
    copyFrom(rows.map { case (k, v) => json("k" -> k, "v" -> v) }, target, upsert)

  private val pkRoutes: Seq[(String, PkWrite)] =
    Seq("VALUES" -> pkValues, "SELECT" -> pkSelect, "COPY INTO" -> pkCopy)

  private def pkDrop(tables: String*): Unit =
    tables.foreach { table =>
      drop(table)
      drop(s"${table}_src")
    }

  pkRoutes.zipWithIndex.foreach { case ((route, write), i) =>
    it should s"hold one row per key, inserted then upserted: $route (pk W1)" in {
      val target = s"wrs_pk1_$i"
      pkTable(target)
      try {
        runOk(write(target, pkRows(0), false))
        pkStored(target) shouldBe pkExpected(pkTemplateIds, 0)
        runOk(write(target, pkRows(100), true))
        pkStored(target) shouldBe pkExpected(pkTemplateIds, 100)
      } finally pkDrop(target)
      // upserted first: the row an INSERT then replaces
      pkTable(target)
      try {
        runOk(write(target, pkRows(0), true))
        runOk(write(target, pkRows(100), false))
        pkStored(target) shouldBe pkExpected(pkTemplateIds, 100)
      } finally pkDrop(target)
    }

    it should s"update the rows 0.25.0 upserted where they are: $route (pk W2)" in {
      val target = s"wrs_pk2_$i"
      drop(target)
      runOk(
        s"CREATE TABLE $target (k KEYWORD, v INT, w KEYWORD, u INT SCRIPT AS (v * 2), " +
        "PRIMARY KEY (k))"
      )
      try {
        seed(
          target,
          pkRows(0).map { case (k, v) => k -> json("k" -> k, "v" -> v, "w" -> s"w$v", "u" -> 0) }
        )
        // twice: the second upsert finds what the first one wrote
        Seq(100, 200).foreach { from =>
          runOk(write(target, pkRows(from), true))
          pkStored(target) shouldBe pkExpected(pkKeys, from)
        }
        val rows = stored(target).map(_.source).sortBy(_.path("v").asInt())
        rows.map(_.path("w").asText()) shouldBe pkKeys.indices.map(v => s"w$v")
        rows.map(_.path("u").asInt()) shouldBe pkKeys.indices.map(v => 2 * (200 + v))
      } finally pkDrop(target)
    }
  }

  it should "not take a row for another whose key is its _id (pk W3)" in {
    val target = "wrs_pk3"
    val (key, escaped) = ("""q"t""", """q\"t""")
    def upsert(k: String, v: Int): Unit = {
      runOk(s"INSERT INTO $target (k, v) VALUES (${sqlText(k)}, $v) ON CONFLICT DO UPDATE")
      ()
    }
    // the key `q"t` is stored under `q\"t`, the text of the other key
    pkTable(target)
    try {
      runOk(s"INSERT INTO $target (k, v) VALUES (${sqlText(key)}, 1)")
      upsert(escaped, 2)
      pkStored(target).map { case (_, k, v) => k -> v } shouldBe Seq(key -> 1, escaped -> 2)
    } finally pkDrop(target)
    // the other key, stored there by 0.25.0
    pkTable(target)
    try {
      seed(target, Seq(escaped -> json("k" -> escaped, "v" -> 1)))
      Seq(2, 3).foreach { v =>
        upsert(key, v)
        pkStored(target).map { case (_, k, v) => k -> v } shouldBe Seq(escaped -> 1, key -> v)
      }
    } finally pkDrop(target)
  }

  it should "hold one row per key read in an object (pk W4)" in {
    val target = "wrs_pk4"
    drop(target)
    runOk(s"CREATE TABLE $target (a.b KEYWORD, c KEYWORD, v INT, PRIMARY KEY (a.b, c))")
    def docs(from: Int): Seq[String] =
      Seq(1, 2).map(b => s"""{"a":{"b":"$b"},"c":"c","v":${from + b}}""")
    try {
      Seq(0, 10).foreach { from =>
        runOk(copyFrom(docs(from), target, upsert = true))
        pkStored(target).map { case (id, _, v) => id -> v } shouldBe
        Seq("1||c" -> (from + 1), "2||c" -> (from + 2))
      }
    } finally pkDrop(target)
  }

  it should "hold one row per array key (pk W4)" in {
    val target = "wrs_pk4a"
    drop(target)
    runOk(s"CREATE TABLE $target (g ARRAY<KEYWORD>, v INT, PRIMARY KEY (g))")
    try {
      runOk(copyFrom(Seq("""{"g":["x","y"],"v":1}"""), target, upsert = false))
      runOk(copyFrom(Seq("""{"g":["x","y"],"v":2}"""), target, upsert = true))
      pkStored(target).map { case (id, _, v) => id -> v } shouldBe Seq("{0=x, 1=y}" -> 2)
    } finally pkDrop(target)
  }

  it should "refuse a NULL key, naming its column, and write nothing (pk W5)" in {
    val target = "wrs_pk5"
    drop(target)
    runOk(s"CREATE TABLE $target (a KEYWORD, b KEYWORD, v INT, PRIMARY KEY (a, b))")
    def refusal(sql: String): (Option[Int], String) =
      Await.result(client.run(sql), 120.seconds) match {
        case ElasticFailure(error) => (error.statusCode, error.message)
        case ElasticSuccess(other) => fail(s"[$sql] expected a refusal, got $other")
      }
    try {
      Seq("", " ON CONFLICT DO UPDATE").foreach { conflict =>
        refusal(
          s"INSERT INTO $target (a, b, v) VALUES ('0', '0', 0), ('1', NULL, 1)$conflict"
        ) shouldBe (
          (
            Some(400),
            s"INSERT INTO $target ... VALUES gives no value for its primary key column 'b': a " +
            "document key cannot be NULL, so nothing was written. Give the column a value."
          )
        )
        refusal(
          copyFrom(Seq("""{"a":"1","b":null,"v":1}"""), target, upsert = conflict.nonEmpty)
        ) shouldBe (
          (
            Some(400),
            s"A row written to $target has no value for its primary key column 'b': a document key " +
            "cannot be NULL."
          )
        )
      }
      count(target) shouldBe 0L
      // the counterfactual: a NULL in a column that is no key
      runOk(s"INSERT INTO $target (a, b, v) VALUES ('1', '1', NULL)")
      count(target) shouldBe 1L
    } finally pkDrop(target)
  }

  it should "hold one row per key and partition (pk W6)" in {
    val target = "wrs_pk6"
    val days = Seq("2024-01-15", "2024-01-16")
    def partition(day: String): String = s"$target-$day"
    def clean(): Unit = {
      days.foreach(day => Try(raw("DELETE", s"/${partition(day)}")))
      drop(target)
    }
    def write(day: String, from: Int, upsert: Boolean): Unit = {
      val rows = pkRows(from).map { case (k, v) => s"(${sqlText(k)}, '$day', $v)" }
      runOk(
        rows.mkString(s"INSERT INTO $target (k, d, v) VALUES ", ", ", "") +
        (if (upsert) " ON CONFLICT DO UPDATE" else "")
      )
      ()
    }
    def created(): Unit = {
      clean()
      runOk(
        s"CREATE TABLE $target (k KEYWORD, d DATE, v INT, PRIMARY KEY (k)) PARTITION BY d (DAY)"
      )
      // a partitioned table is a template: its name answers once an alias names a partition
      raw("PUT", s"/${partition(days.head)}", s"""{"aliases": {"$target": {}}}""")
      ()
    }
    // inserted, then upserted; the second partition is created by the upsert
    created()
    try {
      write(days.head, 0, upsert = false)
      pkStored(partition(days.head)) shouldBe pkExpected(pkTemplateIds, 0)
      write(days.head, 100, upsert = true)
      write(days(1), 200, upsert = true)
      pkStored(partition(days.head)) shouldBe pkExpected(pkTemplateIds, 100)
      pkStored(partition(days(1))) shouldBe pkExpected(pkTemplateIds, 200)
    } finally clean()
    // the rows of one partition stored by 0.25.0's upserts
    created()
    try {
      seed(
        partition(days.head),
        pkRows(0).map { case (k, v) => k -> json("k" -> k, "d" -> days.head, "v" -> v) }
      )
      write(days.head, 100, upsert = true)
      write(days(1), 200, upsert = true)
      pkStored(partition(days.head)) shouldBe pkExpected(pkKeys, 100)
      pkStored(partition(days(1))) shouldBe pkExpected(pkTemplateIds, 200)
    } finally clean()
  }

  it should "keep the client's _id where no pipeline is attached (pk W7)" in {
    val target = "wrs_pk7"
    pkTable(target)
    try {
      raw("PUT", s"/$target/_settings", """{"index": {"default_pipeline": "_none"}}""")
      runOk(pkValues(target, pkRows(0), false))
      pkStored(target) shouldBe pkExpected(pkKeys, 0)
      runOk(pkValues(target, pkRows(100), true))
      pkStored(target) shouldBe pkExpected(pkKeys, 100)
    } finally pkDrop(target)
  }

  it should "hold one row per key once copied into a table of the same key (pk W8)" in {
    val (twice, once) = ("wrs_pk8", "wrs_pk8_c")
    pkTable(twice)
    pkTable(once)
    try {
      // each row twice, where the two `_id`s differ, as 0.25.0 could leave them
      runOk(pkValues(twice, pkRows(0), false))
      seed(twice, pkRows(0).map { case (k, v) => k -> json("k" -> k, "v" -> v) })
      count(twice) shouldBe 10L
      runOk(s"INSERT INTO $once (k, v) SELECT k, v FROM $twice")
      pkStored(once) shouldBe pkExpected(pkTemplateIds, 0)
      runOk(pkValues(once, pkRows(100), true))
      pkStored(once) shouldBe pkExpected(pkTemplateIds, 100)
    } finally pkDrop(twice, once)
  }

  it should "take the rows of a JOIN, stored or not under their caller's _id (pk W9)" in {
    val target = "wrs_pk9"
    pkTable(target)
    try {
      val digests = pkKeys.indices.map(i => s"digest-$i")
      // the first three stored by a JOIN of an earlier version, the last three by an INSERT
      val rows = pkRows(0)
      seed(
        target,
        digests.zip(rows).take(3).map { case (id, (k, v)) => id -> json("k" -> k, "v" -> v) }
      )
      runOk(pkValues(target, rows.drop(3), false))
      implicit val bulkOptions: BulkOptions = BulkOptions(defaultIndex = target)
      val schema = client.getIndex(target).get.get.schema
      Seq(100, 200).foreach { from =>
        val items = digests.zip(pkRows(from)).toList.map { case (id, (k, v)) =>
          BulkItem(target, BulkAction.UPDATE, json("k" -> k, "v" -> v), Some(id), None)
        }
        val result =
          Await.result(client.bulkUpsertWithResult(Source(items), schema, Seq("k")), 120.seconds)
        (result.successCount, result.failedCount) shouldBe ((6, 0))
        pkStored(target) shouldBe pkExpected(digests.take(3) ++ pkTemplateIds.drop(3), from)
      }
    } finally pkDrop(target)
  }

  it should "never store two keys as one row (pk W10)" in {
    val target = "wrs_pk10"
    // `a`, n backslashes, `b`: the table's `_id` of one is the text of the next
    def key(n: Int): String = "a" + "\\" * n + "b"
    def upsert(rows: (String, Int)*): Unit = {
      runOk(pkValues(target, rows, true))
      ()
    }
    // hex SHA-1 of `key(2)`, whose `_id` holds the row 0.25.0 upserted for `key(4)`
    val ids = Seq(key(4), key(2), "d5457f3d5e76129c750d9be3e7d258c3ce5727a7")
    val keys = Seq(4, 1, 2).map(key)
    def expected(from: Int): Seq[(String, String, Int)] =
      ids.zip(keys).zipWithIndex.map { case ((id, k), i) => (id, k, from + i) }
    Seq[(String, () => Unit)](
      "one statement" -> (() => upsert(key(1) -> 1, key(2) -> 2)),
      "two statements" -> { () =>
        upsert(key(1) -> 1)
        upsert(key(2) -> 2)
      }
    ).foreach { case (which, write) =>
      withClue(s"[$which] ") {
        pkTable(target)
        try {
          seed(target, Seq(key(4) -> json("k" -> key(4), "v" -> 0)))
          write()
          pkStored(target) shouldBe expected(0)
          // found again, where each is
          upsert(keys.zipWithIndex.map { case (k, i) => k -> (10 + i) }: _*)
          pkStored(target) shouldBe expected(10)
        } finally pkDrop(target)
      }
    }
  }

  it should "hold a key whose _id would be over 512 bytes (pk W10)" in {
    val target = "wrs_pk10l"
    val long = "k" * 513
    pkTable(target)
    try {
      Seq(1, 2).foreach { v =>
        runOk(pkValues(target, Seq(long -> v), true))
        pkStored(target) shouldBe Seq(("8459ccad325dfb9b8316edd4e9cfd345d378dd18", long, v))
      }
    } finally pkDrop(target)
  }

  it should "keep every row of a CREATE TABLE ... AS SELECT (pk W11)" in {
    val (source, orders, dotted) = ("wrs_pk11", "wrs_pk11_o", "wrs_pk11_d")
    // one `id` in both; a row without one; an explicit NULL in a composite key
    val (one, two, nulls) = ("wrs_pk11_1", "wrs_pk11_2", "wrs_pk11_n")
    val sources = Seq(source, orders, dotted, one, two, nulls)
    sources.foreach(drop)
    runOk(s"CREATE TABLE $source (a KEYWORD, b KEYWORD, v INT, PRIMARY KEY (a, b))")
    runOk(
      s"CREATE TABLE $orders (k KEYWORD, items ARRAY<STRUCT> FIELDS (sku KEYWORD), PRIMARY KEY (k))"
    )
    runOk(s"CREATE TABLE $dotted (a.b KEYWORD, c KEYWORD, v INT, PRIMARY KEY (a.b, c))")
    runOk(s"CREATE TABLE $one (id KEYWORD, v INT, PRIMARY KEY (id))")
    runOk(s"CREATE TABLE $two (id KEYWORD, v INT)")
    runOk(s"CREATE TABLE $nulls (a KEYWORD, b KEYWORD, v INT, PRIMARY KEY (a, b))")
    try {
      runOk(s"INSERT INTO $one (id, v) VALUES ('1', 10)")
      seed(two, Seq("x" -> """{"id":"1","v":20}""", "y" -> """{"v":30}"""))
      seed(
        nulls,
        Seq(
          "x||"  -> """{"a":"x","b":null,"v":1}""",
          "x||1" -> """{"a":"x","b":"1","v":2}"""
        )
      )
      runOk(
        s"INSERT INTO $source (a, b, v) VALUES ('x', '1', 1), ('x', '2', 2), ('y', '1', 3), " +
        "('y', '2', 4)"
      )
      runOk(
        copyFrom(
          Seq(
            """{"k":"o1","items":[{"sku":"s1"},{"sku":"s2"}]}""",
            """{"k":"o2","items":[{"sku":"s1"}]}"""
          ),
          orders,
          upsert = false
        )
      )
      runOk(
        copyFrom(
          Seq(1, 2).map(b => s"""{"a":{"b":"$b"},"c":"c","v":$b}"""),
          dotted,
          upsert = false
        )
      )
      sources.foreach(client.refresh)
      val keyed = Set("x||1", "x||2", "y||1", "y||2")
      Seq[(String, Long, Option[Set[String]])](
        // the whole key, each column itself
        (s"SELECT a, b, v FROM $source", 4L, Some(keyed)),
        // every document, whatever its key holds
        (s"SELECT * FROM $source", 4L, None),
        (s"SELECT * FROM $nulls", 2L, None),
        // two indices, which may each hold a key
        (s"SELECT * FROM $one, $two", 3L, None),
        (s"SELECT id, v FROM $one, $two", 3L, None),
        // part of it, or another column under its name
        (s"SELECT a, v FROM $source", 4L, None),
        (s"SELECT b AS a, v FROM $source", 4L, None),
        (s"SELECT a.b, c, v FROM $dotted", 2L, None),
        (s"SELECT c, v FROM $dotted", 2L, None),
        (s"SELECT o.k, i.sku FROM $orders AS o JOIN UNNEST(o.items) AS i", 3L, None),
        // the rows of a GROUP BY
        (s"SELECT a, COUNT(*) AS n FROM $source GROUP BY a", 2L, Some(Set("x", "y"))),
        (s"SELECT a, v, COUNT(*) AS n FROM $source GROUP BY a, v", 4L, None)
      ).zipWithIndex.foreach { case ((select, rows, ids), i) =>
        // a name each: nothing one statement leaves is read by the next
        val target = s"wrs_pk11_c$i"
        drop(target)
        try withClue(s"[$select] ") {
          runOk(s"CREATE TABLE $target AS $select")
          count(target) shouldBe rows
          answer(runOk(select))._1 should have size rows
          ids.foreach(stored(target).map(_.id).toSet shouldBe _)
        } finally pkDrop(target)
      }
    } finally pkDrop(sources: _*)
  }

  // ---------------------------------------------------------------------------------------------
  // ON CONFLICT DO NOTHING. The rows expected are SQL's (DuckDB 1.5.5)
  // ---------------------------------------------------------------------------------------------

  private val doNothing = " ON CONFLICT DO NOTHING"

  /** Runs a write: the rows it says it inserted, and the ones it says were rejected. */
  private def written(sql: String): (Long, Long) =
    runOk(sql) match {
      case DmlResult(inserted, _, _, rejected) => (inserted, rejected)
      case other                               => fail(s"[$sql] expected a DmlResult, got $other")
    }

  pkRoutes.zipWithIndex.foreach { case ((route, write), i) =>
    it should s"keep the rows it holds and take the new ones under DO NOTHING: $route (pk N1)" in {
      val target = s"wrs_pkn1_$i"
      pkTable(target)
      try {
        written(write(target, pkRows(0).take(3), false)) shouldBe ((3L, 0L))
        // 0.26.0 replaced the three stored rows, and answered (6, 0)
        written(write(target, pkRows(100), false) + doNothing) shouldBe ((3L, 0L))
        val rows = pkExpected(pkTemplateIds, 0).take(3) ++ pkExpected(pkTemplateIds, 100).drop(3)
        pkStored(target) shouldBe rows
        // the same load again; 0.26.0 answered (6, 0)
        written(write(target, pkRows(200), false) + doNothing) shouldBe ((0L, 0L))
        pkStored(target) shouldBe rows
        // one new key twice in the statement: its first row; 0.26.0 kept the last one
        val twice = Seq("new" -> 300, "plain" -> 301, "new" -> 302)
        written(write(target, twice, false) + doNothing) shouldBe ((1L, 0L))
        pkStored(target) shouldBe (rows :+ (("new", "new", 300)))
        // without the clause the row is replaced, as before
        written(write(target, Seq("new" -> 400), false)) shouldBe ((1L, 0L))
        pkStored(target) shouldBe (rows :+ (("new", "new", 400)))
      } finally pkDrop(target)
    }

    it should s"keep the rows 0.25.0 upserted under DO NOTHING: $route (pk N2)" in {
      val target = s"wrs_pkn2_$i"
      pkTable(target)
      try {
        seed(target, pkRows(0).map { case (k, v) => k -> json("k" -> k, "v" -> v) })
        // 0.26.0 stored a second row of four of the six keys
        written(write(target, pkRows(100) :+ ("new" -> 200), false) + doNothing) shouldBe ((1L, 0L))
        pkStored(target) shouldBe (pkExpected(pkKeys, 0) :+ (("new", "new", 200)))
      } finally pkDrop(target)
    }
  }

  it should "tell two keys of one _id apart under DO NOTHING (pk N3)" in {
    val target = "wrs_pkn3"
    val (key, escaped) = ("""q"t""", """q\"t""")
    pkTable(target)
    try {
      // 0.25.0 stored the key `q\"t` under the `_id` the table gives the key `q"t`
      seed(target, Seq(escaped -> json("k" -> escaped, "v" -> 1)))
      written(pkValues(target, Seq(key -> 2, key -> 3), false) + doNothing) shouldBe ((1L, 0L))
      written(pkValues(target, Seq(key -> 4, escaped -> 5), false) + doNothing) shouldBe ((0L, 0L))
      pkStored(target).map { case (_, k, v) => k -> v } shouldBe Seq(escaped -> 1, key -> 2)
    } finally pkDrop(target)
    // a key whose `_id` would be over 512 bytes: 0.26.0 stored neither row
    val long = "k" * 513
    pkTable(target)
    try {
      written(pkValues(target, Seq(long -> 1, long -> 2), false) + doNothing) shouldBe ((1L, 0L))
      written(pkValues(target, Seq(long -> 3), false) + doNothing) shouldBe ((0L, 0L))
      pkStored(target).map { case (_, k, v) => k -> v } shouldBe Seq(long -> 1)
    } finally pkDrop(target)
  }

  it should "compare the whole composite key under DO NOTHING (pk N4)" in {
    val target = "wrs_pkn4"
    val source = s"${target}_src"
    type Row = (String, String, Int)
    val columns = "a, b, v"
    def documents(rows: Seq[Row]): Seq[String] =
      rows.map { case (a, b, v) => json("a" -> a, "b" -> b, "v" -> v) }
    def values(rows: Seq[Row]): String =
      rows
        .map { case (a, b, v) => s"('$a', '$b', $v)" }
        .mkString(s"INSERT INTO $target ($columns) VALUES ", ", ", "")
    def select(rows: Seq[Row]): String = {
      drop(source)
      create(
        source,
        """{"properties": {"a": {"type": "keyword"}, "b": {"type": "keyword"},
          | "v": {"type": "integer"}}}""".stripMargin
      )
      seed(source, documents(rows).zipWithIndex.map { case (row, i) => s"s$i" -> row })
      s"INSERT INTO $target ($columns) AS SELECT $columns FROM $source"
    }
    def copy(rows: Seq[Row]): String = copyFrom(documents(rows), target, upsert = false)
    for {
      (route, write) <- Seq[(String, Seq[Row] => String)](
        ("VALUES", values),
        ("SELECT", select),
        ("COPY INTO", copy)
      )
      clause <- Seq(doNothing, " ON CONFLICT (a, b) DO NOTHING")
    } withClue(s"[$route$clause] ") {
      drop(target)
      runOk(s"CREATE TABLE $target (a KEYWORD, b KEYWORD, v INT, PRIMARY KEY (a, b))")
      try {
        written(write(Seq(("1", "x", 1)))) shouldBe ((1L, 0L))
        val rows = Seq(("1", "x", 2), ("1", "y", 3), ("2", "x", 4), ("1", "y", 5))
        written(write(rows) + clause) shouldBe ((2L, 0L))
        stored(target)
          .map(d => d.id -> d.source.path("v").asInt())
          .sortBy(_._2) shouldBe Seq("1||x" -> 1, "1||y" -> 3, "2||x" -> 4)
      } finally pkDrop(target)
    }
  }

  it should "take every row under DO NOTHING without a PRIMARY KEY (pk N5)" in {
    pkRoutes.zipWithIndex.foreach { case ((route, write), i) =>
      val target = s"wrs_pkn5_$i"
      withClue(s"[$route] ") {
        drop(target)
        runOk(s"CREATE TABLE $target (k KEYWORD, v INT)")
        try {
          // as 0.26.0
          Seq(1, 2).foreach { _ =>
            written(write(target, Seq("a" -> 1, "a" -> 2), false) + doNothing) shouldBe ((2L, 0L))
          }
          count(target) shouldBe 4L
        } finally pkDrop(target)
      }
    }
  }

  it should "compare the key its pipeline writes under DO NOTHING (pk N6)" in {
    val target = "wrs_pkn6"
    def rows: Seq[(String, Int)] = pkStored(target).map { case (_, k, v) => k -> v }
    // the statement does not give the key: the client sends no `_id` of it
    drop(target)
    runOk(s"CREATE TABLE $target (k KEYWORD DEFAULT 'd', v INT, PRIMARY KEY (k))")
    try {
      written(s"INSERT INTO $target (v) VALUES (1)$doNothing") shouldBe ((1L, 0L))
      written(s"INSERT INTO $target (v) VALUES (2)$doNothing") shouldBe ((0L, 0L))
      rows shouldBe Seq("d" -> 1)
    } finally pkDrop(target)
    // a row without its key is refused alone, and counted, as by 0.26.0
    pkTable(target)
    try {
      val lines = Seq("""{"v":1}""", json("k" -> "a", "v" -> 2), json("k" -> "a", "v" -> 3))
      written(copyFrom(lines, target, upsert = false) + doNothing) shouldBe ((1L, 1L))
      rows shouldBe Seq("a" -> 2)
    } finally pkDrop(target)
  }

  it should "not touch a DEFAULT or a computed column of a row it keeps (pk N7)" in {
    val target = "wrs_pkn7"
    drop(target)
    runOk(
      s"CREATE TABLE $target (id INT, s KEYWORD DEFAULT 'new', n INT, n2 INT SCRIPT AS (n * 2), " +
      "PRIMARY KEY (id))"
    )
    try {
      runOk(s"INSERT INTO $target (id, s, n) VALUES (1, 'paid', 1)")
      // 0.26.0 stored ('ignored?', 7, 14) for the key 1
      written(
        s"INSERT INTO $target (id, s, n) VALUES (1, 'ignored?', 7)$doNothing"
      ) shouldBe ((0L, 0L))
      written(s"INSERT INTO $target (id, n) VALUES (1, 8), (2, 9)$doNothing") shouldBe ((1L, 0L))
      stored(target)
        .map { d =>
          def int(column: String): Int = d.source.path(column).asInt()
          (int("id"), d.source.path("s").asText(), int("n"), int("n2"))
        }
        .sortBy(_._1) shouldBe Seq((1, "paid", 1, 2), (2, "new", 9, 18))
    } finally pkDrop(target)
  }

  it should "count the new rows of a load over several bulk requests under DO NOTHING (pk N8)" in {
    val target = "wrs_pkn8"
    def lines(n: Int, v: Int): Seq[String] = (1 to n).map(i => json("k" -> s"k$i", "v" -> v))
    pkTable(target)
    try {
      written(copyFrom(lines(2500, 1), target, upsert = false) + doNothing) shouldBe ((2500L, 0L))
      written(copyFrom(lines(2510, 2), target, upsert = false) + doNothing) shouldBe ((10L, 0L))
      count(target) shouldBe 2510L
      answer(runOk(s"SELECT COUNT(*) AS c FROM $target WHERE v = 2"))._1
        .map(_("c").toString) shouldBe Seq("10")
    } finally pkDrop(target)
  }

  it should "hold one row per key a CREATE TABLE ... AS SELECT gives twice (pk N9)" in {
    val (twice, once) = ("wrs_pkn9", "wrs_pkn9_c")
    drop(twice)
    drop(once)
    pkTable(twice)
    // which one, the order the rows are read in says: 6.8 reads them by slices
    def oneOfEach(stored: Seq[(String, String, Int)]): Unit = {
      stored.map { case (id, k, _) => id -> k }.toSet shouldBe
      pkExpected(pkTemplateIds, 0).map { case (id, k, _) => id -> k }.toSet
      stored.map(_._3 % 100).sorted shouldBe pkRows(0).map(_._2).sorted
      ()
    }
    try {
      // four of the six keys twice, where the two `_id`s differ, as 0.25.0 could leave them
      runOk(pkValues(twice, pkRows(0), false))
      seed(twice, pkRows(100).map { case (k, v) => k -> json("k" -> k, "v" -> v) })
      count(twice) shouldBe 10L
      // as 0.26.0
      written(s"CREATE TABLE $once AS SELECT k, v FROM $twice") shouldBe ((6L, 0L))
      oneOfEach(pkStored(once))
      written(s"CREATE OR REPLACE TABLE $once AS SELECT k, v FROM $twice") shouldBe ((6L, 0L))
      oneOfEach(pkStored(once))
    } finally pkDrop(twice, once)
  }

  it should "take the next row of a key whose first one is refused under DO NOTHING (pk N10)" in {
    val target = "wrs_pkn10"
    // the first key's `_id` would be over 512 bytes
    Seq("k" * 513, "short").foreach { key =>
      withClue(s"[${key.length} characters] ") {
        pkTable(target)
        try {
          val lines = Seq(
            json("k" -> key, "v" -> "abc"),
            json("k" -> key, "v" -> 2),
            json("k" -> key, "v" -> 3)
          )
          written(copyFrom(lines, target, upsert = false) + doNothing) shouldBe ((1L, 1L))
          pkStored(target).map { case (_, k, v) => k -> v } shouldBe Seq(key -> 2)
        } finally pkDrop(target)
      }
    }
  }

  it should "keep the rows an alias holds under DO NOTHING (pk N11)" in {
    val target = "wrs_pkn11"
    val alias = s"${target}_alias"
    val (key, escaped) = ("""q"t""", """q\"t""")
    pkTable(target)
    try {
      client.addAlias(target, alias).get shouldBe true
      seed(target, Seq(escaped -> json("k" -> escaped, "v" -> 1)))
      // `q"t` goes under the digest of its key, `a` under its own text
      val rows = Seq(key -> 2, "a" -> 3, key -> 4, "a" -> 5, escaped -> 6)
      written(pkValues(alias, rows, false) + doNothing) shouldBe ((2L, 0L))
      written(pkValues(alias, rows, false) + doNothing) shouldBe ((0L, 0L))
      pkStored(target).map { case (_, k, v) => k -> v } shouldBe
      Seq(escaped -> 1, key -> 2, "a" -> 3)
      // an upsert through the alias reaches the same rows
      written(pkValues(alias, Seq(key -> 12, "a" -> 13, escaped -> 11), true)) shouldBe ((3L, 0L))
      pkStored(target).map { case (_, k, v) => k -> v } shouldBe
      Seq(escaped -> 11, key -> 12, "a" -> 13)
    } finally pkDrop(target)
  }

  // Elasticsearch 6 wrote such a row without the pipeline of the table, or refused it
  it should "run the pipeline of the table for a row sent through an alias (pk N13)" in {
    val target = "wrs_pkn13"
    val alias = s"${target}_alias"
    drop(target)
    runOk(s"CREATE TABLE $target (k KEYWORD, v INT, w INT DEFAULT 9, PRIMARY KEY (k))")
    try {
      client.addAlias(target, alias).get shouldBe true
      written(
        s"""INSERT INTO $alias (k, v) VALUES ('a', 1), ('q"t', 2) ON CONFLICT DO UPDATE"""
      ) shouldBe
      ((2L, 0L))
      written(
        s"INSERT INTO $alias (k, v) VALUES ('a', 3), ('b', 4) ON CONFLICT DO NOTHING"
      ) shouldBe
      ((1L, 0L))
      answer(runOk(s"SELECT k, v, w FROM $target ORDER BY v"))._1
        .map(r => (r("k"), r("v").toString, String.valueOf(r("w")))) shouldBe Seq(
        ("a", "1", "9"),
        ("q\"t", "2", "9"),
        ("b", "4", "9")
      )
    } finally pkDrop(target)
  }

  it should "compare the key only, whatever the columns ON CONFLICT names (pk N12)" in {
    val (target, source) = ("wrs_pkn12", "wrs_pkn12_src")
    def rows: Seq[(String, Int)] = pkStored(target).map { case (_, k, v) => k -> v }
    def refusal(sql: String): (Option[Int], String) =
      Await.result(client.run(sql), 120.seconds) match {
        case ElasticFailure(error) => (error.statusCode, error.message)
        case ElasticSuccess(other) => fail(s"[$sql] expected a refusal, got $other")
      }
    // the key is the table's to give, or the SELECT's: 0.26.0 refused both clauses
    drop(target)
    runOk(s"CREATE TABLE $target (k KEYWORD DEFAULT 'd', v INT, PRIMARY KEY (k))")
    try {
      val onKey = " ON CONFLICT (k) DO NOTHING"
      written(s"INSERT INTO $target (v) VALUES (1)$onKey") shouldBe ((1L, 0L))
      written(s"INSERT INTO $target (v) VALUES (2)$onKey") shouldBe ((0L, 0L))
      pkSelect(target, Seq("d" -> 3, "e" -> 4), false)
      written(s"INSERT INTO $target SELECT * FROM $source$onKey") shouldBe ((1L, 0L))
      rows shouldBe Seq("d" -> 1, "e" -> 4)
      // another column than the key: 0.26.0 refused the upsert of an INSERT only, and replaced or
      // updated the row of the key with the others
      for {
        action    <- Seq("DO NOTHING", "DO UPDATE")
        statement <- Seq(pkValues, pkCopy).map(write => write(target, Seq("d" -> 5), false))
      } refusal(s"$statement ON CONFLICT (v) $action") shouldBe (
        (
          Some(400),
          "Conflict target columns [v] must match primary key [k]: name these columns, or leave " +
          "the columns out."
        )
      )
      rows shouldBe Seq("d" -> 1, "e" -> 4)
    } finally pkDrop(target)
    // no key: 0.26.0 took every row under DO NOTHING
    drop(target)
    runOk(s"CREATE TABLE $target (k KEYWORD, v INT)")
    try {
      for {
        clause <- Seq("(k) DO NOTHING", "(k) DO UPDATE", "DO UPDATE")
        write  <- Seq(pkValues, pkCopy)
      } refusal(s"${write(target, Seq("a" -> 1), false)} ON CONFLICT $clause") shouldBe (
        (
          Some(400),
          s"ON CONFLICT needs the PRIMARY KEY of $target, which has none: leave the clause out to " +
          "insert every row, or create the table with a PRIMARY KEY."
        )
      )
      rows shouldBe empty
    } finally pkDrop(target)
  }

  it should "report an item that failed, not another one of its _id (pk W12)" in {
    val target = "wrs_pk12"
    drop(target)
    create(target, """{"properties": {"k": {"type": "keyword"}, "v": {"type": "integer"}}}""")
    try {
      implicit val bulkOptions: BulkOptions = BulkOptions(defaultIndex = target)
      // one `_id` twice, Elasticsearch refusing the second item
      val documents = Seq("""{"k":"a","v":1}""", """{"k":"a","v":"x"}""", """{"k":"b","v":3}""")
      val items = documents.zip(Seq("a", "a", "b")).toList.map { case (document, id) =>
        BulkItem(target, BulkAction.UPDATE, document, Some(id), None)
      }
      val result = Await.result(client.bulkStreamWithResult(Source(items)), 120.seconds)
      result.failedDocuments.map(f => (f.id, f.document)) shouldBe Seq(("a", documents(1)))
      result.successIds shouldBe Set("a", "b")
      pkStored(target) shouldBe Seq(("a", "a", 1), ("b", "b", 3))
    } finally drop(target)
  }
}
