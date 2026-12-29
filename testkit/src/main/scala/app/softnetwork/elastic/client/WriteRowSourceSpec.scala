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
      .fromInputStream(restClient.performRequest(request).getEntity.getContent)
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
}
