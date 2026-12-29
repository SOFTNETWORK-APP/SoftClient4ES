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
import app.softnetwork.elastic.sql.query.SelectStatement
import app.softnetwork.persistence.generateUUID
import org.scalatest.flatspec.AnyFlatSpecLike
import org.scalatest.matchers.should.Matchers
import org.slf4j.{Logger, LoggerFactory}

import scala.collection.immutable.ListMap
import scala.concurrent.Await
import scala.concurrent.duration._
import scala.util.{Failure, Success, Try}

/** An `ARRAY_AGG` answers every value of its partition or group, or fails; a window `PARTITION BY`
  * Elasticsearch cannot key as SQL does is refused before anything runs -- at the client API and at
  * the gateway (`run`, `describe`, a `CREATE TABLE … AS SELECT`).
  *
  * Before, MEASURED at RUN level on ES 8.18.3:
  *   - an `ARRAY_AGG` without an inline LIMIT answered 3 values of each partition (`top_hits`'
  *     default size), or as many as the statement's LIMIT (`LIMIT 2`: two values; `LIMIT 150`:
  *     Elasticsearch refused the whole statement); a partition of 150 answered 3 or 100 of them;
  *   - an inline LIMIT above the source's `index.max_inner_result_window`, or below 1, failed at
  *     the first fetch with Elasticsearch's own error;
  *   - a `PARTITION BY` over a list column answered NULL windows or per-element counts; over a
  *     pattern whose indices map the column in different key families (a date and a keyword, a
  *     keyword and a long, ...) it answered NULL windows, or failed at the first fetch.
  *
  * Now an `ARRAY_AGG` asks for the source's `index.max_inner_result_window` (else 100) values and
  * fails when a partition or group holds more; its inline LIMIT is checked against the same
  * setting; the two partition keys are refused with a 400 naming the column.
  *
  * Oracles are computed from the fixtures in Scala, never from the engine. The indices the
  * completeness cells read have several shards.
  */
trait WindowLimitsSpec extends AnyFlatSpecLike with ElasticDockerTestKit with Matchers {

  lazy val log: Logger = LoggerFactory.getLogger(getClass.getName)

  implicit val system: ActorSystem = ActorSystem(generateUUID())

  lazy val client: ElasticClientApi = ElasticClientFactory.create(elasticConfig)

  /** `date_nanos` exists from Elasticsearch 7. */
  private lazy val major: Int = Try(elasticVersion.takeWhile(_ != '.').toInt).getOrElse(8)

  // ---- fixtures ---------------------------------------------------------------------------------

  private val threeShards = """{"number_of_shards": 3, "number_of_replicas": 0}"""

  private def window(n: Int): String =
    s"""{"number_of_shards": 3, "number_of_replicas": 0, "max_inner_result_window": $n}"""

  private case class W(id: String, n: Option[Int], pz: Option[String], pk: String) {
    def json: String =
      (Seq(s""""id":"$id"""", s""""pk":"$pk"""") ++ n.map(v => s""""n":$v""") ++
        pz.map(v => s""""pz":"$v"""")).mkString("{", ",", "}")
  }

  private val ws: Seq[W] = Seq(
    W("w1", Some(1), Some("a"), "k1"),
    W("w2", Some(2), Some("a"), "k2"),
    W("w3", Some(4), Some("b"), "k1"),
    W("w4", Some(8), Some("b"), "k2"),
    W("w5", Some(16), None, "k1"),
    W("w6", Some(32), None, "k3"),
    W("w7", None, Some("a"), "k3"),
    W("w8", None, Some("c"), "k1")
  )

  private val wMapping =
    """{"properties": {"id": {"type": "keyword"}, "n": {"type": "integer"},
      | "pz": {"type": "keyword"}, "pk": {"type": "keyword"}}}""".stripMargin

  private val w = "wlim_w"

  /** The same documents, `index.max_inner_result_window` raised to 300. */
  private val wr = "wlim_wr"

  /** The same documents, `index.max_inner_result_window` lowered to 50. */
  private val w50 = "wlim_w50"

  /** 150 documents in one partition (`p`), one more than half again the 100 returned by default. */
  private val big = "wlim_big"

  /** The same 150 documents, `index.max_inner_result_window` raised to 300. */
  private val bigr = "wlim_bigr"

  private val bigIds: Seq[String] = (0 until 150).map(i => f"b$i%03d")

  private val bigMapping =
    """{"properties": {"id": {"type": "keyword"}, "p": {"type": "keyword"}, "n": {"type": "integer"}}}"""

  /** `tags` declared `ARRAY<KEYWORD>` by its `CREATE TABLE`. */
  private val arr = "wlim_arr"

  private val arrDocs: Seq[(String, Int, Seq[String])] = Seq(
    ("a1", 1, Seq("x", "y")),
    ("a2", 2, Seq("x", "y")),
    ("a3", 4, Seq("x")),
    ("a4", 8, Seq("y", "x")),
    ("a5", 16, Nil)
  )

  /** Declared `ARRAY<KEYWORD>`, every document holding one scalar (A-5: refused by declaration). */
  private val arrs = "wlim_arrs"

  /** Declared `ARRAY<KEYWORD>`, every document holding a one-element list. */
  private val arr1 = "wlim_arr1"

  /** `items` mapped `object`, declared `ARRAY<STRUCT>` by an `ALTER TABLE`. */
  private val obj = "wlim_obj"

  /** `items` declared `ARRAY<STRUCT>` by its `CREATE TABLE`, which maps it `nested`. */
  private val objn = "wlim_objn"

  private val objDocs: Seq[(String, String)] = Seq(
    "o1" -> """{"id":"o1","n":1,"items":[{"sku":"a"},{"sku":"b"}]}""",
    "o2" -> """{"id":"o2","n":2,"items":[{"sku":"a"}]}""",
    "o3" -> """{"id":"o3","n":4,"items":[{"sku":"c"}]}""",
    "o4" -> """{"id":"o4","n":8,"items":[{"sku":"a"},{"sku":"b"}]}"""
  )

  /** `pz` mapped `date` in one, `keyword` in the other; read together as `wlim_p*`. */
  private val pa = "wlim_pa"
  private val pb = "wlim_pb"
  private val pPattern = "wlim_p*"

  /** One document of a pattern member: its `n`, the JSON of its `p`, and the logical key DuckDB
    * partitions it by (the oracle's).
    */
  private case class P(id: String, n: Int, json: String, key: String)

  /** A pattern of two members (`<name>_a`, `<name>_b`) mapping `p` as `typeA` and `typeB`. */
  private case class MixedPair(
    name: String,
    typeA: String,
    typeB: String,
    left: Seq[P],
    right: Seq[P]
  ) {
    def pattern: String = s"${name}_*"
    def members: Seq[(String, String, Seq[P])] =
      Seq((s"${name}_a", typeA, left), (s"${name}_b", typeB, right))
  }

  private def p(id: String, n: Int, json: String, key: String): P = P(id, n, json, key)

  private val m2 = MixedPair(
    "wlim_mi",
    "integer",
    "long",
    Seq(p("ia1", 1, "1", "1"), p("ia2", 2, "2", "2")),
    Seq(p("ib1", 4, "1", "1"), p("ib2", 8, "3", "3"))
  )
  private val m4 = MixedPair(
    "wlim_mf",
    "float",
    "double",
    Seq(p("fa1", 1, "1.5", "1.5"), p("fa2", 2, "2.5", "2.5")),
    Seq(p("fb1", 4, "1.5", "1.5"), p("fb2", 8, "3.5", "3.5"))
  )
  private val m6 = MixedPair(
    "wlim_mn",
    "date",
    "date_nanos",
    Seq(
      p("na1", 1, "\"2024-01-31T10:30:00Z\"", "t1"),
      p("na2", 2, "\"2024-02-01T00:00:00Z\"", "t2")
    ),
    Seq(
      p("nb1", 4, "\"2024-01-31T10:30:00Z\"", "t1"),
      p("nb2", 8, "\"2024-03-01T00:00:00Z\"", "t3")
    )
  )
  private val m7 = MixedPair(
    "wlim_ms",
    "keyword",
    "keyword",
    Seq(p("sa1", 1, "\"1\"", "1"), p("sa2", 2, "\"2\"", "2")),
    Seq(p("sb1", 4, "\"1\"", "1"), p("sb2", 8, "\"3\"", "3"))
  )
  private val m8 = MixedPair(
    "wlim_mid",
    "integer",
    "double",
    Seq(p("da1", 1, "1", "1"), p("da2", 2, "2", "2")),
    Seq(p("db1", 4, "1.0", "1"), p("db2", 8, "3.5", "3.5"))
  )
  private val m3 = MixedPair(
    "wlim_mk",
    "keyword",
    "long",
    Seq(p("ka1", 1, "\"1\"", "1"), p("ka2", 2, "\"2\"", "2")),
    Seq(p("kb1", 4, "1", "1"), p("kb2", 8, "3", "3"))
  )
  private val m10 = MixedPair(
    "wlim_mb",
    "keyword",
    "boolean",
    Seq(p("ba1", 1, "\"true\"", "true"), p("ba2", 2, "\"x\"", "x")),
    Seq(p("bb1", 4, "true", "true"), p("bb2", 8, "false", "false"))
  )
  private val m11 = MixedPair(
    "wlim_mp",
    "keyword",
    "ip",
    Seq(p("pa1", 1, "\"10.0.0.1\"", "10.0.0.1"), p("pa2", 2, "\"x\"", "x")),
    Seq(p("pb1", 4, "\"10.0.0.1\"", "10.0.0.1"), p("pb2", 8, "\"10.0.0.2\"", "10.0.0.2"))
  )

  /** A date member with values and an EMPTY keyword member (M1e, lead A-6). */
  private val m1e = MixedPair(
    "wlim_me",
    "date",
    "keyword",
    Seq(
      p("ea1", 1, "\"2024-01-31T10:30:00Z\"", "t1"),
      p("ea2", 2, "\"2024-01-31T10:30:00Z\"", "t1")
    ),
    Nil
  )

  /** The same date member and a keyword member whose documents a WHERE excludes (M1w, A-6). */
  private val m1w = MixedPair(
    "wlim_mw",
    "date",
    "keyword",
    Seq(
      p("wa1", 1, "\"2024-01-31T10:30:00Z\"", "t1"),
      p("wa2", 2, "\"2024-01-31T10:30:00Z\"", "t1")
    ),
    Seq(p("wb1", 4, "\"x\"", "x"), p("wb2", 8, "\"x\"", "x"))
  )

  /** An EMPTY keyword member and a long member with values (M3e, A-6). */
  private val m3e = MixedPair(
    "wlim_mke",
    "keyword",
    "long",
    Nil,
    Seq(p("eb1", 4, "1", "1"), p("eb2", 8, "3", "3"))
  )

  private lazy val answeringPairs: Seq[MixedPair] =
    Seq(m2, m4, m7, m8) ++ (if (major >= 7) Seq(m6) else Nil)

  private val refusedPairs: Seq[(MixedPair, String)] = Seq(
    m3  -> "keyword and long",
    m10 -> "boolean and keyword",
    m11 -> "ip and keyword",
    m1e -> "date and keyword",
    m3e -> "keyword and long"
  )

  private lazy val pairs: Seq[MixedPair] = answeringPairs ++ refusedPairs.map(_._1) :+ m1w

  /** An existing `CREATE OR REPLACE TABLE … AS SELECT` target, which a refusal must leave intact.
    */
  private val ctas = "wlim_ctas"

  /** A `CREATE TABLE … AS SELECT` target over `wlim_p*` (M1t). */
  private val m1t = "wlim_t"

  private lazy val indices: Seq[String] =
    Seq(w, wr, w50, big, bigr, arr, arrs, arr1, obj, objn, pa, pb, ctas, m1t) ++
    pairs.flatMap(_.members.map(_._1))

  // ---- set up -----------------------------------------------------------------------------------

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

  private def pMapping(pType: String): String =
    s"""{"properties": {"id": {"type": "keyword"}, "n": {"type": "integer"}, "p": {"type": "$pType"}}}"""

  override def beforeAll(): Unit = {
    super.beforeAll()
    indices.foreach(drop)
    val wDocs = ws.map(r => r.id -> r.json)
    load(w, wMapping, wDocs)
    load(wr, wMapping, wDocs, window(300))
    load(w50, wMapping, wDocs, window(50))
    val bigDocs = bigIds.zipWithIndex.map { case (id, i) =>
      id -> s"""{"id":"$id","p":"p1","n":$i}"""
    }
    load(big, bigMapping, bigDocs)
    load(bigr, bigMapping, bigDocs, window(300))
    def declared(index: String, documents: Seq[(String, String)]): Unit = {
      ddl(s"CREATE TABLE $index (id KEYWORD, n INT, tags ARRAY<KEYWORD>, PRIMARY KEY (id))")
      put(index, documents)
    }
    declared(
      arr,
      arrDocs.map { case (id, n, tags) =>
        val tagsJson =
          if (tags.isEmpty) ""
          else tags.map(t => s""""$t"""").mkString(""","tags":[""", ",", "]")
        id -> s"""{"id":"$id","n":$n$tagsJson}"""
      }
    )
    declared(
      arrs,
      Seq(
        "s1" -> """{"id":"s1","n":1,"tags":"x"}""",
        "s2" -> """{"id":"s2","n":2,"tags":"x"}""",
        "s3" -> """{"id":"s3","n":4,"tags":"y"}"""
      )
    )
    declared(
      arr1,
      Seq(
        "t1" -> """{"id":"t1","n":1,"tags":["x"]}""",
        "t2" -> """{"id":"t2","n":2,"tags":["x"]}""",
        "t3" -> """{"id":"t3","n":4,"tags":["y"]}"""
      )
    )
    load(
      obj,
      """{"properties": {"id": {"type": "keyword"}, "n": {"type": "integer"},
        | "items": {"properties": {"sku": {"type": "keyword"}}}}}""".stripMargin,
      objDocs
    )
    ddl(s"ALTER TABLE $obj ALTER COLUMN items SET DATA TYPE ARRAY<STRUCT>")
    ddl(
      s"CREATE TABLE $objn (id KEYWORD, n INT, items ARRAY<STRUCT> FIELDS (sku KEYWORD), PRIMARY KEY (id))"
    )
    put(objn, objDocs)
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
    pairs.foreach { pair =>
      pair.members.foreach { case (index, pType, docs) =>
        load(
          index,
          pMapping(pType),
          docs.map(d => d.id -> s"""{"id":"${d.id}","n":${d.n},"p":${d.json}}""")
        )
      }
    }
  }

  override def afterAll(): Unit = {
    indices.foreach(drop)
    super.afterAll()
  }

  // ---- reading ----------------------------------------------------------------------------------

  private sealed trait Outcome
  private case class Answered(rows: Seq[ListMap[String, Any]]) extends Outcome
  private case class Refused(status: Option[Int], message: String) extends Outcome
  private case class Thrown(messages: String) extends Outcome

  /** Every message of `t`'s cause chain. */
  private def chain(t: Throwable): String =
    Iterator
      .iterate(t)(_.getCause)
      .takeWhile(_ != null)
      .take(8)
      .map(c => String.valueOf(c.getMessage))
      .mkString(" || ")

  /** `sql` through the gateway, every result shape collected to rows; a `QueryStream` is drained.
    */
  private def outcome(sql: String): Outcome =
    Try(run(sql)) match {
      case Failure(t)                     => Thrown(chain(t))
      case Success(ElasticFailure(error)) => Refused(error.statusCode, error.message)
      case Success(ElasticSuccess(result)) =>
        Try(result match {
          case QueryRows(rows, _, _)        => rows
          case QueryStructured(response, _) => response.results
          case QueryStream(stream, _, _) =>
            Await.result(stream.map(_._1).runWith(Sink.seq), 60.seconds)
          case other => fail(s"unexpected result $other")
        }) match {
          case Success(rows) => Answered(rows)
          case Failure(t)    => Thrown(chain(t))
        }
    }

  private def rowsOf(sql: String): Seq[ListMap[String, Any]] =
    outcome(sql) match {
      case Answered(rows) => rows
      case other          => fail(s"[$sql] did not answer: $other")
    }

  private def numText(n: java.lang.Number): String = {
    val bd = n match {
      case b: scala.math.BigDecimal => b.bigDecimal
      case b: java.math.BigDecimal  => b
      case d: java.lang.Double      => new java.math.BigDecimal(d.toString)
      case f: java.lang.Float       => new java.math.BigDecimal(f.toString)
      case other                    => java.math.BigDecimal.valueOf(other.longValue())
    }
    if (bd.signum == 0) "0" else bd.stripTrailingZeros.toPlainString
  }

  /** A cell's elements, in the order answered (a scalar is one element; NULL none). */
  private def elements(v: Any): Seq[String] = v match {
    case null                 => Nil
    case None                 => Nil
    case Some(x)              => elements(x)
    case l: Seq[_]            => l.map(text)
    case a: Array[_]          => a.toSeq.map(text)
    case l: java.util.List[_] => (0 until l.size()).map(i => text(l.get(i)))
    case other                => Seq(text(other))
  }

  private def text(v: Any): String = v match {
    case null                => "NULL"
    case None                => "NULL"
    case Some(x)             => text(x)
    case n: java.lang.Number => numText(n)
    case other               => other.toString
  }

  private def list(values: Seq[String]): String = values.mkString("[", "|", "]")

  /** `col` per row key `key`, a list compared as the multiset of its values. */
  private def cells(
    rows: Seq[ListMap[String, Any]],
    key: String,
    col: String
  ): Map[String, String] =
    rows
      .map(r => text(r.getOrElse(key, null)) -> list(elements(r.getOrElse(col, null)).sorted))
      .toMap

  /** `col` per row key `key`, a list compared in the order answered. */
  private def ordered(
    rows: Seq[ListMap[String, Any]],
    key: String,
    col: String
  ): Map[String, String] =
    rows.map(r => text(r.getOrElse(key, null)) -> list(elements(r.getOrElse(col, null)))).toMap

  /** Every row key `key` once, and `col` per key as `expected`. */
  private def answers(
    sql: String,
    key: String,
    col: String,
    expected: Map[String, String],
    inOrder: Boolean = false
  ): Unit =
    withClue(s"[$sql] ") {
      val rows = rowsOf(sql)
      rows.map(r => text(r.getOrElse(key, null))).sorted shouldBe expected.keys.toSeq.sorted
      (if (inOrder) ordered(rows, key, col) else cells(rows, key, col)) shouldBe expected
    }

  /** One row, whose list `col` holds `expected` (a multiset). */
  private def answersOne(sql: String, col: String, expected: String): Unit =
    withClue(s"[$sql] ") {
      val rows = rowsOf(sql)
      rows should have size 1
      list(elements(rows.head.getOrElse(col, null)).sorted) shouldBe expected
    }

  private def refused(sql: String, message: String): Unit =
    withClue(s"[$sql] ") {
      outcome(sql) shouldBe Refused(Some(400), message)
    }

  /** A failure naming `message`: a refusal, or a stream failing once drained. */
  private def fails(sql: String, message: String): Unit =
    withClue(s"[$sql] ") {
      outcome(sql) match {
        case Refused(_, m) => m should include(message)
        case Thrown(m)     => m should include(message)
        case Answered(rows) =>
          fail(s"answered ${rows.size} rows instead of failing: ${rows.take(2)}")
      }
    }

  // ---- oracles ----------------------------------------------------------------------------------

  /** The ids of `ws` that `keep`, as a multiset. */
  private def ids(keep: W => Boolean): String = list(ws.filter(keep).map(_.id).sorted)

  /** K3: every document's partition by `pk`, as the ids it holds. */
  private lazy val byPk: Map[String, String] = ws.map(r => r.id -> ids(_.pk == r.pk)).toMap

  /** Y1: the ids of each `pk` group. */
  private lazy val groupsByPk: Map[String, String] =
    ws.map(_.pk).distinct.map(k => k -> ids(_.pk == k)).toMap

  /** K1: the `pk` values of each document's `pz` partition (NULL `pz` excluded by the WHERE). */
  private lazy val pkByPz: Map[String, String] =
    ws.filter(_.pz.isDefined)
      .map(r => r.id -> list(ws.filter(_.pz == r.pz).map(_.pk).sorted))
      .toMap

  /** K4 / K5: the first two ids of each document's `pk` partition, in `ORDER BY id` order. */
  private def firstTwo(descending: Boolean): Map[String, String] =
    ws.map { r =>
      val sorted = ws.filter(_.pk == r.pk).map(_.id).sorted
      r.id -> list((if (descending) sorted.reverse else sorted).take(2))
    }.toMap

  private lazy val allIds: String = list(ws.map(_.id).sorted)

  private lazy val all150: String = list(bigIds.sorted)

  // ---- messages (the 400s and the failures, exactly as users read them) -------------------------

  private def r1Tags: String =
    "PARTITION BY tags is not supported: the column is declared ARRAY<KEYWORD>, and Elasticsearch " +
    "partitions a document by each of its values where SQL partitions it by the whole list. " +
    "Partition by a scalar column, or group the elements with GROUP BY tags."

  private def r1Items: String =
    "PARTITION BY items.sku is not supported: the column is a field of the list of objects items, " +
    "and Elasticsearch partitions a document by each of its values where SQL partitions it by the " +
    "whole list. Partition by a scalar column."

  private def r2(column: String, source: String, types: String): String =
    s"PARTITION BY $column is not supported over '$source': its indices map the column as $types, " +
    "so Elasticsearch has no single partition key for it. Partition by another column, or query " +
    "the indices separately."

  private def r6(limit: Int, ceiling: Int, source: String): String =
    s"ARRAY_AGG(id) OVER (… LIMIT $limit) asks for more than $ceiling values per partition, the " +
    s"most Elasticsearch returns for $source (index.max_inner_result_window)."

  private def belowOne(limit: Int): String =
    s"ARRAY_AGG(id) OVER (… LIMIT $limit) must ask for at least 1 value per partition. Write " +
    "LIMIT 1 or more, or remove the LIMIT."

  private def d11(total: Int, returned: Int): String =
    s"ARRAY_AGG(id) has $total values in one partition or group, more than the $returned " +
    "Elasticsearch returns (index.max_inner_result_window). Write LIMIT n inside its OVER clause " +
    "to answer its first n values."

  // ---- D1, D2: every value, whatever the statement's LIMIT ---------------------------------------

  "An ARRAY_AGG without an inline LIMIT" should "answer every value of each partition (K3, K1, K2, K8)" in {
    val k3 = s"SELECT id, pk, ARRAY_AGG(id) OVER (PARTITION BY pk) AS l FROM $w"
    answers(k3, "id", "l", byPk)
    answers(s"$k3 LIMIT 100", "id", "l", byPk)
    answers(s"$k3 LIMIT 150", "id", "l", byPk)
    val k1 =
      s"SELECT id, pz, ARRAY_AGG(pk) OVER (PARTITION BY pz) AS l FROM $w WHERE pz IS NOT NULL"
    answers(k1, "id", "l", pkByPz)
    answers(s"$k1 LIMIT 100", "id", "l", pkByPz)
    // the statement's LIMIT 2 is the rows', never the list's
    answers(s"$k1 ORDER BY id LIMIT 2", "id", "l", pkByPz.filter(e => Set("w1", "w2")(e._1)))
  }

  it should "answer every value of the whole result and of each group (X2, Y1, Y2, Y3, Y4)" in {
    answersOne(s"SELECT ARRAY_AGG(id) AS l FROM $w", "l", allIds)
    answersOne(s"SELECT ARRAY_AGG(id) AS l FROM $w LIMIT 100", "l", allIds)
    answersOne(s"SELECT ARRAY_AGG(DISTINCT id) AS l FROM $w", "l", allIds)
    val y1 = s"SELECT pk, ARRAY_AGG(id) AS l FROM $w GROUP BY pk"
    answers(y1, "pk", "l", groupsByPk)
    answers(s"$y1 LIMIT 100", "pk", "l", groupsByPk)
    answers(s"$y1 LIMIT 150", "pk", "l", groupsByPk)
    answers(s"$y1 ORDER BY pk LIMIT 2", "pk", "l", groupsByPk.filter(e => Set("k1", "k2")(e._1)))
  }

  it should "ask for the source's lower max_inner_result_window (K10, D2)" in {
    answers(s"SELECT id, pk, ARRAY_AGG(id) OVER (PARTITION BY pk) AS l FROM $w50", "id", "l", byPk)
    answers(s"SELECT pk, ARRAY_AGG(id) AS l FROM $w50 GROUP BY pk", "pk", "l", groupsByPk)
  }

  it should "answer a partition of 150 values from an index raised to 300 (K8rs, K8r, Y3r, X3r, K8rp)" in {
    val k8 = s"SELECT id, p, ARRAY_AGG(id) OVER (PARTITION BY p) AS l FROM"
    val everyRow = bigIds.map(_ -> all150).toMap
    answers(s"$k8 $bigr", "id", "l", everyRow)
    answers(s"$k8 $bigr LIMIT 150", "id", "l", everyRow)
    // a pattern follows its members' setting (A-8)
    answers(s"$k8 $bigr* LIMIT 150", "id", "l", everyRow)
    answers(
      s"SELECT p, ARRAY_AGG(id) AS l FROM $bigr GROUP BY p LIMIT 150",
      "p",
      "l",
      Map("p1" -> all150)
    )
    answersOne(s"SELECT ARRAY_AGG(id) AS l FROM $bigr LIMIT 150", "l", all150)
  }

  // ---- D11: a list Elasticsearch truncated fails ---------------------------------------------------

  it should "fail where a partition or group holds more values than Elasticsearch returns (X3, X3w, K9, Y5; D11)" in {
    Seq(
      s"SELECT ARRAY_AGG(id) AS l FROM $big",
      s"SELECT ARRAY_AGG(id) AS l FROM $big LIMIT 100",
      s"SELECT id, p, ARRAY_AGG(id) OVER (PARTITION BY p) AS l FROM $big",
      s"SELECT p, ARRAY_AGG(id) AS l FROM $big GROUP BY p"
    ).foreach(fails(_, d11(150, 100)))
  }

  // ---- the inline LIMIT ----------------------------------------------------------------------------

  "An ARRAY_AGG's inline LIMIT" should "answer its first values (K4, K5, K3w, K2w, Y1i)" in {
    answers(
      s"SELECT id, pk, ARRAY_AGG(id) OVER (PARTITION BY pk ORDER BY id LIMIT 2) AS l FROM $w",
      "id",
      "l",
      firstTwo(descending = false),
      inOrder = true
    )
    answers(
      s"SELECT id, pk, ARRAY_AGG(id) OVER (PARTITION BY pk ORDER BY id DESC LIMIT 2) AS l FROM $w",
      "id",
      "l",
      firstTwo(descending = true),
      inOrder = true
    )
    answers(
      s"SELECT id, pk, ARRAY_AGG(id) OVER (PARTITION BY pk LIMIT 100) AS l FROM $w",
      "id",
      "l",
      byPk
    )
    answers(
      s"SELECT id, pz, ARRAY_AGG(pk) OVER (PARTITION BY pz LIMIT 100) AS l FROM $w WHERE pz IS NOT NULL ORDER BY id LIMIT 2",
      "id",
      "l",
      pkByPz.filter(e => Set("w1", "w2")(e._1))
    )
    answers(
      s"SELECT pk, ARRAY_AGG(id) OVER (ORDER BY id LIMIT 2) AS l FROM $w GROUP BY pk",
      "pk",
      "l",
      ws.map(_.pk)
        .distinct
        .map(k => k -> list(ws.filter(_.pk == k).map(_.id).sorted.take(2)))
        .toMap,
      inOrder = true
    )
  }

  it should "answer n of a larger partition, the remedy D11 names (K9w, X3i)" in {
    withClue("K9w ") {
      val rows =
        rowsOf(s"SELECT id, p, ARRAY_AGG(id) OVER (PARTITION BY p LIMIT 100) AS l FROM $big")
      rows.map(r => text(r.getOrElse("id", null))).sorted shouldBe bigIds.sorted
      rows.foreach { r =>
        val l = elements(r.getOrElse("l", null))
        l should have size 100
        l.distinct should have size 100
        l.toSet.subsetOf(bigIds.toSet) shouldBe true
      }
    }
    withClue("X3i ") {
      val rows = rowsOf(s"SELECT ARRAY_AGG(id) OVER (ORDER BY id LIMIT 100) AS l FROM $big")
      rows should not be empty
      rows.foreach(r =>
        list(elements(r.getOrElse("l", null))) shouldBe list(bigIds.sorted.take(100))
      )
      log.info(s"X3i answered ${rows.size} row(s)")
    }
  }

  it should "answer above 100 where the source raises its max_inner_result_window (K6r, K6r2)" in {
    answers(
      s"SELECT id, pk, ARRAY_AGG(id) OVER (PARTITION BY pk LIMIT 200) AS l FROM $wr",
      "id",
      "l",
      byPk
    )
    answers(
      s"SELECT id, p, ARRAY_AGG(id) OVER (PARTITION BY p LIMIT 200) AS l FROM $bigr",
      "id",
      "l",
      bigIds.map(_ -> all150).toMap
    )
  }

  it should "be refused above the source's max_inner_result_window, before anything runs (K6; D4 R6)" in {
    refused(
      s"SELECT id, pk, ARRAY_AGG(id) OVER (PARTITION BY pk LIMIT 200) AS l FROM $w",
      r6(200, 100, w)
    )
    refused(
      s"SELECT id, pk, ARRAY_AGG(id) OVER (PARTITION BY pk LIMIT 100) AS l FROM $w50",
      r6(100, 50, w50)
    )
    refused(
      s"SELECT pk, ARRAY_AGG(id) OVER (ORDER BY id LIMIT 200) AS l FROM $w GROUP BY pk",
      r6(200, 100, w)
    )
  }

  it should "be refused below 1 when the statement is parsed (K7, K7n)" in {
    Seq(0, -1).foreach { n =>
      val sql = s"SELECT id, pk, ARRAY_AGG(id) OVER (PARTITION BY pk LIMIT $n) AS l FROM $w"
      withClue(s"[$sql] ") {
        outcome(sql) match {
          case Refused(status, message) =>
            status shouldBe Some(400)
            message should endWith(belowOne(n))
          case other => fail(s"not refused: $other")
        }
      }
    }
  }

  // ---- D5, R1: a list partition key ----------------------------------------------------------------

  "A window PARTITION BY over a list" should "be refused, naming the column and its declaration (L1-L5, L10, L10l)" in {
    Seq(
      s"SELECT id, tags, COUNT(*) OVER (PARTITION BY tags) AS c FROM $arr",
      s"SELECT id, tags, COUNT(*) OVER (PARTITION BY tags) AS c FROM $arr LIMIT 100",
      s"SELECT id, COUNT(*) OVER (PARTITION BY tags) AS c FROM $arr",
      s"SELECT id, COUNT(*) OVER (PARTITION BY tags) AS c FROM $arr LIMIT 100",
      s"SELECT id, tags, SUM(n) OVER (PARTITION BY tags) AS s FROM $arr",
      s"SELECT id, n, tags, COUNT(*) OVER (PARTITION BY n, tags) AS c FROM $arr",
      s"SELECT id, tags, ARRAY_AGG(id) OVER (PARTITION BY tags) AS l FROM $arr",
      // declared ARRAY, whatever the documents hold (lead A-5)
      s"SELECT id, tags, COUNT(*) OVER (PARTITION BY tags) AS c FROM $arrs",
      s"SELECT id, COUNT(*) OVER (PARTITION BY tags) AS c FROM $arrs",
      s"SELECT id, n, tags, SUM(n) OVER (PARTITION BY tags) AS s FROM $arrs",
      s"SELECT id, tags, COUNT(*) OVER (PARTITION BY tags) AS c FROM $arr1"
    ).foreach(refused(_, r1Tags))
  }

  it should "be refused over a field of a list of objects, object or nested (L11, L11u, L11n)" in {
    Seq(
      s"SELECT id, items.sku, COUNT(*) OVER (PARTITION BY items.sku) AS c FROM $obj",
      s"SELECT id, COUNT(*) OVER (PARTITION BY items.sku) AS c FROM $obj",
      s"SELECT id, items.sku, COUNT(*) OVER (PARTITION BY items.sku) AS c FROM $objn"
    ).foreach(refused(_, r1Items))
  }

  it should "leave a GROUP BY over the list and a scalar partition alone (L7, L8)" in {
    val tags = arrDocs.flatMap(_._3).distinct
    // one group per element, and the NULL group of the documents with no element (a5), as WHERE
    // `tags IS NULL` reads them (TF-2c)
    answers(
      s"SELECT tags, COUNT(*) AS c FROM $arr GROUP BY tags",
      "tags",
      "c",
      tags.map(t => t -> list(Seq(arrDocs.count(_._3.contains(t)).toString))).toMap +
      ("NULL" -> list(Seq(arrDocs.count(_._3.isEmpty).toString)))
    )
    answers(
      s"SELECT id, n, COUNT(*) OVER (PARTITION BY n) AS c FROM $arr",
      "id",
      "c",
      arrDocs.map(d => d._1 -> list(Seq(arrDocs.count(_._2 == d._2).toString))).toMap
    )
  }

  it should "keep the derived table's own refusal (L6)" in {
    val sql = s"SELECT * FROM (SELECT id, tags, COUNT(*) OVER (PARTITION BY tags) AS c FROM $arr) t"
    withClue(s"[$sql] ") {
      outcome(sql) match {
        case Refused(status, message) =>
          status shouldBe Some(400)
          message should startWith(
            "A derived table (subquery in FROM/JOIN) requires the relational engine"
          )
        case other => fail(s"not refused: $other")
      }
    }
  }

  // ---- D6, R2: a key the members of a pattern map in different families ---------------------------

  "A window PARTITION BY over several indices" should "be refused where they key the column in different families (M1, M1c, M3, M10, M11, M1e, M3e, M1w)" in {
    val m1 = s"SELECT id, n, pz, SUM(n) OVER (PARTITION BY pz) AS s FROM"
    refused(s"$m1 $pPattern", r2("pz", pPattern, "date and keyword"))
    refused(s"$m1 $pa,$pb", r2("pz", s"$pa,$pb", "date and keyword"))
    refusedPairs.foreach { case (pair, types) =>
      refused(
        s"SELECT id, n, p, SUM(n) OVER (PARTITION BY p) AS s FROM ${pair.pattern}",
        r2("p", pair.pattern, types)
      )
    }
    // the mapping decides, not the documents a WHERE keeps (lead A-6)
    refused(
      s"SELECT id, n, p, SUM(n) OVER (PARTITION BY p) AS s FROM ${m1w.pattern} WHERE n < 4",
      r2("p", m1w.pattern, "date and keyword")
    )
  }

  it should "answer where the families agree (M2, M4, M6 from ES 7, M7, M8)" in {
    answeringPairs.foreach { pair =>
      val docs = pair.members.flatMap(_._3)
      answers(
        s"SELECT id, n, p, SUM(n) OVER (PARTITION BY p) AS s FROM ${pair.pattern}",
        "id",
        "s",
        docs.map(d => d.id -> list(Seq(docs.filter(_.key == d.key).map(_.n).sum.toString))).toMap
      )
    }
  }

  // ---- every venue reaches the refusals ------------------------------------------------------------

  "The refusals" should "be describe's (L1, M1, L11)" in {
    Seq(
      s"SELECT id, tags, COUNT(*) OVER (PARTITION BY tags) AS c FROM $arr" -> r1Tags,
      s"SELECT id, n, pz, SUM(n) OVER (PARTITION BY pz) AS s FROM $pPattern" -> r2(
        "pz",
        pPattern,
        "date and keyword"
      ),
      s"SELECT id, items.sku, COUNT(*) OVER (PARTITION BY items.sku) AS c FROM $obj" -> r1Items
    ).foreach { case (sql, message) =>
      withClue(s"[$sql] ") {
        client.describe(sql) match {
          case ElasticFailure(error) =>
            error.statusCode shouldBe Some(400)
            error.message shouldBe message
          case other => fail(s"described: $other")
        }
      }
    }
  }

  it should "be the direct API's, search and searchAsync alike (L1, L2)" in {
    Seq(
      s"SELECT id, tags, COUNT(*) OVER (PARTITION BY tags) AS c FROM $arr",
      s"SELECT id, COUNT(*) OVER (PARTITION BY tags) AS c FROM $arr"
    ).flatMap(sql => Seq(sql, s"$sql LIMIT 100")).foreach { sql =>
      Seq("search", "searchAsync").foreach { route =>
        withClue(s"[$route] [$sql] ") {
          val result =
            if (route == "search") client.search(SelectStatement(sql))(NativeContext)
            else
              Await.result(
                client.searchAsync(SelectStatement(sql))(system.dispatcher, NativeContext),
                60.seconds
              )
          result match {
            case ElasticFailure(error) =>
              error.statusCode shouldBe Some(400)
              error.message shouldBe r1Tags
            case other => fail(s"not refused: $other")
          }
        }
      }
    }
  }

  it should "refuse a CREATE OR REPLACE TABLE … AS SELECT before its target is touched (L1, M1)" in {
    load(ctas, """{"properties": {"id": {"type": "keyword"}}}""", Seq("t1" -> """{"id":"t1"}"""))
    Seq(
      s"SELECT id, tags, COUNT(*) OVER (PARTITION BY tags) AS c FROM $arr" -> r1Tags,
      s"SELECT id, n, pz, SUM(n) OVER (PARTITION BY pz) AS s FROM $pPattern" -> r2(
        "pz",
        pPattern,
        "date and keyword"
      )
    ).foreach { case (select, message) =>
      refused(s"CREATE OR REPLACE TABLE $ctas AS $select", message)
      withClue(s"[$select] the target: ") {
        answers(s"SELECT id FROM $ctas", "id", "id", Map("t1" -> "[t1]"))
      }
    }
  }

  "A table created from a pattern" should "carry no merged entry, nor its refusal (M1t, D6)" in {
    ddl(s"CREATE TABLE $m1t AS SELECT id, n, pz FROM $pPattern")
    client.refresh(m1t)
    client.getMapping(m1t) match {
      case ElasticSuccess(mapping) => mapping should not include "merged_members"
      case ElasticFailure(error)   => fail(s"mapping of $m1t: ${error.message}")
    }
    val sql = s"SELECT id, n, pz, SUM(n) OVER (PARTITION BY pz) AS s FROM $m1t"
    outcome(sql) match {
      case Refused(_, message) => message should not include "has no single partition key"
      case other               => log.info(s"[$sql] $other")
    }
    answers(
      sql,
      "id",
      "s",
      Map("pa1" -> "[3]", "pa2" -> "[3]", "pb1" -> "[12]", "pb2" -> "[12]")
    )
  }
}
