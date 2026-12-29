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
import app.softnetwork.elastic.client.result.{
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
import app.softnetwork.persistence.generateUUID
import org.scalatest.flatspec.AnyFlatSpecLike
import org.scalatest.matchers.should.Matchers
import org.slf4j.{Logger, LoggerFactory}

import scala.collection.immutable.ListMap
import scala.concurrent.Await
import scala.concurrent.duration._
import scala.util.Try

/** TF-2a -- a window statement's base rows join their partition's window values on what the
  * partition's `terms` aggregation reads (a plain level's doc value, a scripted level's script
  * field), one cache per partition path, a miss NULL under that path's outputs only: every shape
  * below answers as DuckDB 1.5.5 does (`SUM` over no value = 0, A-20), on every route (one-shot
  * `search` and `searchAsync`, the scroll `run`, the one-shot `run … LIMIT 100`), each case
  * asserting its row count, its distinct keys, its window outputs and the operand it moves.
  *
  * Fixtures on 3-shard indices: `wpj_w` (the TF-2 window population), `wpj_t` (one column per key
  * type, each partitioned differently, so a cross-wired key cannot pass) and `wpj_n` (the numeric
  * key readers; a `constant_keyword` from Elasticsearch 7.10). An `ARRAY` partition column is
  * refused before any reader runs (`WindowLimitsSpec`).
  */
trait WindowPartitionJoinSpec extends AnyFlatSpecLike with ElasticDockerTestKit with Matchers {

  lazy val log: Logger = LoggerFactory.getLogger(getClass.getName)

  implicit val system: ActorSystem = ActorSystem(generateUUID())

  lazy val client: ElasticClientApi = ElasticClientFactory.create(elasticConfig)

  private lazy val major: Int = ElasticsearchVersion.parse(elasticVersion)._1

  private lazy val minor: Int = ElasticsearchVersion.parse(elasticVersion)._2

  private final case class Since(major: Int, minor: Int)

  /** One shape: its SQL over the TF-2 index names, its DuckDB answer by key (`id`, else `u`) --
    * each window output and operand, as their plain text (`null`: NULL) --, the Elasticsearch
    * version it needs.
    */
  private final case class Shape(
    id: String,
    sql: String,
    rows: Map[String, Map[String, String]],
    key: String = "id",
    since: Since = Since(0, 0)
  )

  private val wIndex = "wpj_w"
  private val tIndex = "wpj_t"
  private val nIndex = "wpj_n"

  private val threeShards = """{"number_of_shards": 3, "number_of_replicas": 0}"""

  /** Elasticsearch 6.8 reads a format with Joda: `z` (a zone NAME) cannot be parsed there, `ZZZ` (a
    * zone id: CET, UTC) can.
    */
  private lazy val zoneFormat: String =
    if (major < 7) "yyyy-MM-dd HH:mm ZZZ" else "yyyy-MM-dd HH:mm z"

  /** No `date_nanos` before Elasticsearch 7. */
  private def fit(json: String): String =
    if (major >= 7) json
    else json.replaceAll(",\"dn\":\"[^\"]*\"", "").replace("\"dn\":{\"type\":\"date_nanos\"},", "")

  private lazy val wMapping = fit(
    """{"properties":{"id":{"type":"keyword"},"n":{"type":"integer"},"x":{"type":"double"},""" +
    """"pz":{"type":"keyword"},"pk":{"type":"keyword"},"g":{"type":"keyword"},"d":{"type":"date"},""" +
    s""""dz":{"type":"date","format":"$zoneFormat"},"dn":{"type":"date_nanos"},""" +
    """"addr":{"properties":{"city":{"type":"keyword"}}},""" +
    """"nm":{"type":"text","fields":{"keyword":{"type":"keyword"}}}}}"""
  )

  private lazy val wDocs: Seq[(String, String)] = Seq(
    "w1" -> """{"id":"w1","n":1,"x":1.5,"pz":"a","pk":"k1","g":"x","d":"2024-01-31","dz":"2024-01-31 11:30 CET","dn":"2024-01-31T10:30:00.123456789Z","addr":{"city":"paris"},"nm":"Alpha"}""",
    "w2" -> """{"id":"w2","n":2,"x":2.5,"pz":"a","pk":"k2","g":"y","d":"2024-01-31","dz":"2024-01-31 10:30 UTC","dn":"2024-01-31T10:30:00.123456789Z","addr":{"city":"paris"},"nm":"Alpha"}""",
    "w3" -> """{"id":"w3","n":4,"x":null,"pz":"b","pk":"k1","g":"x","d":"2024-02-01","dz":"2024-02-01 00:00 UTC","dn":"2024-01-31T10:30:00.124Z","addr":{"city":"lyon"},"nm":"Beta"}""",
    "w4" -> """{"id":"w4","n":8,"x":4.0,"pz":"b","pk":"k2","g":"y","d":"2024-02-01","dz":"2024-02-01 01:00 CET","dn":"2024-01-31T10:30:00.124Z","nm":"Beta"}""",
    "w5" -> """{"id":"w5","n":16,"x":5.0,"pk":"k1","g":"x","addr":{"city":"lyon"}}""",
    "w6" -> """{"id":"w6","n":32,"x":6.0,"pz":null,"pk":"k3","g":null,"d":"2024-03-01","dz":"2024-03-01 00:00 UTC","dn":"2024-01-31T10:30:01Z","addr":{"city":null},"nm":"Gamma"}""",
    "w7" -> """{"id":"w7","x":7.0,"pz":"a","pk":"k3","g":"x","d":"2024-01-31","dz":"2024-01-31 10:30 UTC","dn":"2024-01-31T10:30:01Z","addr":{"city":"paris"},"nm":"Alpha"}""",
    "w8" -> """{"id":"w8","n":null,"x":8.0,"pz":"c","pk":"k1","d":"2024-03-01","dz":"2024-03-01 00:00 UTC","dn":"2024-01-31T10:30:01Z","addr":{"city":"marseille"},"nm":"Gamma"}"""
  ).map { case (k, v) => k -> fit(v) }

  private val tSettings =
    """{"number_of_shards": 3, "number_of_replicas": 0,
      | "analysis": {"normalizer": {"lc": {"type": "custom", "filter": ["lowercase"]}}}}""".stripMargin

  private lazy val tMapping = fit(
    """{"properties":{"id":{"type":"keyword"},"v":{"type":"integer"},"kw":{"type":"keyword"},""" +
    """"kn":{"type":"keyword","normalizer":"lc"},"ka":{"type":"keyword","ignore_above":3},""" +
    """"i":{"type":"integer"},"l":{"type":"long"},"x":{"type":"double"},"b":{"type":"boolean"},""" +
    """"ip":{"type":"ip"},"d":{"type":"date"},""" +
    s""""dz":{"type":"date","format":"$zoneFormat"},"dn":{"type":"date_nanos"},""" +
    """"t":{"type":"date"},"nm":{"type":"text","fields":{"keyword":{"type":"keyword"}}},""" +
    """"addr":{"properties":{"city":{"type":"keyword"}}}}}"""
  )

  private lazy val tDocs: Seq[(String, String)] = Seq(
    "t1" -> """{"id":"t1","v":1,"kw":"a","kn":"Ab","ka":"abc","i":1,"l":10000000000,"x":1.5,"b":true,"ip":"10.0.0.1","d":"2024-01-31","dz":"2024-01-31 11:30 CET","dn":"2024-01-31T10:30:00.123456789Z","t":"2024-01-31T10:30:00.123Z","nm":"Alpha","addr":{"city":"paris"}}""",
    "t2" -> """{"id":"t2","v":2,"kw":"a","kn":"ab","ka":"ef","i":2,"l":10000000000,"x":2.5,"b":false,"ip":"10.0.0.1","d":"2024-02-01","dz":"2024-01-31 10:30 UTC","dn":"2024-01-31T10:30:00.123456789Z","t":"2024-02-01T00:00:00Z","nm":"Beta","addr":{"city":"paris"}}""",
    "t3" -> """{"id":"t3","v":4,"kw":"b","kn":"CD","ka":"abcd","i":1,"l":10000000000,"x":2.5,"b":true,"ip":"10.0.0.1","d":"2024-01-31","dz":"2024-02-01 00:00 UTC","dn":"2024-01-31T10:30:00.124Z","t":"2024-01-31T10:30:00.123Z","nm":"Beta","addr":{"city":"lyon"}}""",
    "t4" -> """{"id":"t4","v":8,"kw":"b","kn":"Ef","ka":"abc","i":2,"l":2,"x":1.5,"b":false,"ip":"10.0.0.2","d":"2024-03-01","dz":"2024-02-01 01:00 CET","dn":"2024-01-31T10:30:01Z","t":"2024-02-01T00:00:00Z","nm":"Gamma","addr":{"city":"lyon"}}""",
    "t5" -> """{"id":"t5","v":16,"kw":"c","kn":"ef","ka":"ef","i":3,"l":2,"x":0.1,"b":true,"ip":"::1","d":"2024-03-01","dz":"2024-01-31 10:30 UTC","dn":"2024-01-31T10:30:01Z","t":"2024-02-01T00:00:00Z","nm":"Alpha","addr":{"city":"lyon"}}"""
  ).map { case (k, v) => k -> fit(v) }

  /** A `constant_keyword` (not in `_source`: its value is the mapping's) from Elasticsearch 7.10.
    */
  private lazy val constant: Boolean = major > 7 || (major == 7 && minor >= 10)

  private lazy val nMapping =
    """{"properties":{"id":{"type":"keyword"},"v":{"type":"integer"},"fl":{"type":"float"},""" +
    """"hf":{"type":"half_float"},"sf":{"type":"scaled_float","scaling_factor":100},""" +
    """"sh":{"type":"short"},"bt":{"type":"byte"}""" +
    (if (constant) ""","ck":{"type":"constant_keyword","value":"cst"}""" else "") + "}}"

  private val nDocs: Seq[(String, String)] = Seq(
    "n1" -> """{"id":"n1","v":1,"fl":0.1,"hf":0.1,"sf":1.25,"sh":1,"bt":-1}""",
    "n2" -> """{"id":"n2","v":2,"fl":0.1,"hf":0.2,"sf":1.25,"sh":1,"bt":-1}""",
    "n3" -> """{"id":"n3","v":4,"fl":2.5,"hf":0.1,"sf":4.5,"sh":2,"bt":2}""",
    "n4" -> """{"id":"n4","v":8,"fl":1.5,"hf":0.2,"sf":4.5,"sh":2,"bt":3}""",
    "n5" -> """{"id":"n5","v":16,"fl":2.5,"hf":0.3,"sf":7.0,"sh":3,"bt":3}"""
  )

  private def drop(index: String): Unit = {
    Try(Await.result(client.run(s"DROP TABLE IF EXISTS $index"), 60.seconds))
    Try(client.deleteIndex(index))
  }

  private def load(
    index: String,
    settings: String,
    mapping: String,
    documents: Seq[(String, String)]
  ): Unit = {
    client.createIndex(index, settings = settings).get shouldBe true
    client.setMapping(index, mapping).get shouldBe true
    documents.foreach { case (id, source) =>
      client.index(index, id, source) match {
        case ElasticSuccess(true) =>
        case other                => fail(s"indexing $id into $index: $other")
      }
    }
    client.refresh(index)
    ()
  }

  private def indices: Seq[String] = Seq(wIndex, tIndex, nIndex)

  override def beforeAll(): Unit = {
    super.beforeAll()
    indices.foreach(drop)
    load(wIndex, threeShards, wMapping, wDocs)
    load(tIndex, tSettings, tMapping, tDocs)
    load(nIndex, threeShards, nMapping, nDocs)
  }

  override def afterAll(): Unit = {
    indices.foreach(drop)
    super.afterAll()
  }

  // -------------------------------------------------------------------------------------------
  // Routes and cells
  // -------------------------------------------------------------------------------------------

  private def onFixtures(sql: String): String =
    sql
      .replace("tf2a_t", tIndex)
      .replace("tf2a_n", nIndex)
      .replace("tf2_w", wIndex)

  private def runOk(sql: String): QueryResult =
    Await.result(client.run(sql), 60.seconds) match {
      case ElasticSuccess(result) => result
      case ElasticFailure(error)  => fail(s"[$sql] failed: ${error.message}")
    }

  private def rowsOf(result: QueryResult): Seq[ListMap[String, Any]] =
    result match {
      case q: QueryRows       => q.rows
      case q: QueryStructured => q.response.results
      case q: QueryStream     => Await.result(q.stream.map(_._1).runWith(Sink.seq), 60.seconds)
      case other              => fail(s"unexpected result $other")
    }

  private val routes: Seq[String] = Seq("search", "searchAsync", "scroll", "limit")

  private def rowsOn(route: String, sql: String): Seq[ListMap[String, Any]] =
    route match {
      case "search" =>
        client.search(SelectStatement(s"$sql LIMIT 100"))(NativeContext) match {
          case ElasticSuccess(response) => response.results
          case ElasticFailure(error)    => fail(s"[$route] $sql: ${error.message}")
        }
      case "searchAsync" =>
        Await.result(
          client.searchAsync(SelectStatement(s"$sql LIMIT 100"))(system.dispatcher, NativeContext),
          60.seconds
        ) match {
          case ElasticSuccess(response) => response.results
          case ElasticFailure(error)    => fail(s"[$route] $sql: ${error.message}")
        }
      case "scroll" => rowsOf(runOk(sql))
      case "limit"  => rowsOf(runOk(s"$sql LIMIT 100"))
    }

  /** A cell as its plain text: a number without trailing zeros (`3`, `3.0` and `3L` alike), NULL as
    * `null`.
    */
  private def cell(value: Any): String =
    value match {
      case null | None => null
      case Some(v)     => cell(v)
      case n: java.math.BigDecimal =>
        if (n.signum == 0) "0" else n.stripTrailingZeros.toPlainString
      case n: BigDecimal       => cell(n.bigDecimal)
      case n: java.lang.Number => cell(new java.math.BigDecimal(n.toString))
      case other               => other.toString
    }

  // -------------------------------------------------------------------------------------------
  // The population: DuckDB's answers (`SUM` over no value = 0, A-20)
  // -------------------------------------------------------------------------------------------

  private def shapes: Seq[Shape] = Seq(
    Shape(
      "A1",
      "SELECT id, n, pz, SUM(n) OVER (PARTITION BY pz) AS s FROM tf2_w WHERE pz IS NOT NULL",
      Map(
        "w1" -> Map("s" -> "3", "n" -> "1"),
        "w2" -> Map("s" -> "3", "n" -> "2"),
        "w3" -> Map("s" -> "12", "n" -> "4"),
        "w4" -> Map("s" -> "12", "n" -> "8"),
        "w7" -> Map("s" -> "3", "n" -> null),
        "w8" -> Map("s" -> "0", "n" -> null)
      )
    ),
    Shape(
      "A5",
      "SELECT UPPER(id) AS u, SUM(n) OVER (PARTITION BY pz) AS s FROM tf2_w WHERE pz IS NOT NULL",
      Map(
        "W3" -> Map("s" -> "12"),
        "W4" -> Map("s" -> "12"),
        "W1" -> Map("s" -> "3"),
        "W2" -> Map("s" -> "3"),
        "W7" -> Map("s" -> "3"),
        "W8" -> Map("s" -> "0")
      ),
      key = "u"
    ),
    Shape(
      "B1",
      "SELECT id, n, SUM(n) OVER (PARTITION BY pz) AS s FROM tf2_w WHERE pz IS NOT NULL",
      Map(
        "w1" -> Map("s" -> "3", "n" -> "1"),
        "w2" -> Map("s" -> "3", "n" -> "2"),
        "w3" -> Map("s" -> "12", "n" -> "4"),
        "w4" -> Map("s" -> "12", "n" -> "8"),
        "w7" -> Map("s" -> "3", "n" -> null),
        "w8" -> Map("s" -> "0", "n" -> null)
      )
    ),
    Shape(
      "B2",
      "SELECT id, SUM(n) OVER (PARTITION BY pz) AS s FROM tf2_w WHERE pz IS NOT NULL",
      Map(
        "w1" -> Map("s" -> "3"),
        "w2" -> Map("s" -> "3"),
        "w3" -> Map("s" -> "12"),
        "w4" -> Map("s" -> "12"),
        "w7" -> Map("s" -> "3"),
        "w8" -> Map("s" -> "0")
      )
    ),
    Shape(
      "B3",
      "SELECT id, n, pz, SUM(n) OVER (PARTITION BY pz) AS s, SUM(n) OVER (PARTITION BY pk) AS s2 FROM tf2_w WHERE pz IS NOT NULL",
      Map(
        "w1" -> Map("s" -> "3", "s2" -> "5", "n" -> "1"),
        "w2" -> Map("s" -> "3", "s2" -> "10", "n" -> "2"),
        "w3" -> Map("s" -> "12", "s2" -> "5", "n" -> "4"),
        "w4" -> Map("s" -> "12", "s2" -> "10", "n" -> "8"),
        "w7" -> Map("s" -> "3", "s2" -> "0", "n" -> null),
        "w8" -> Map("s" -> "0", "s2" -> "5", "n" -> null)
      )
    ),
    Shape(
      "B5b",
      "SELECT id, n, SUM(n) OVER (PARTITION BY d) AS s FROM tf2_w WHERE d IS NOT NULL",
      Map(
        "w1" -> Map("s" -> "3", "n" -> "1"),
        "w2" -> Map("s" -> "3", "n" -> "2"),
        "w3" -> Map("s" -> "12", "n" -> "4"),
        "w4" -> Map("s" -> "12", "n" -> "8"),
        "w6" -> Map("s" -> "32", "n" -> "32"),
        "w7" -> Map("s" -> "3", "n" -> null),
        "w8" -> Map("s" -> "32", "n" -> null)
      )
    ),
    Shape(
      "G2",
      "SELECT id, n, SUM(n) OVER (PARTITION BY addr.city) AS s FROM tf2_w WHERE addr.city IS NOT NULL",
      Map(
        "w1" -> Map("s" -> "3", "n" -> "1"),
        "w2" -> Map("s" -> "3", "n" -> "2"),
        "w3" -> Map("s" -> "20", "n" -> "4"),
        "w5" -> Map("s" -> "20", "n" -> "16"),
        "w7" -> Map("s" -> "3", "n" -> null),
        "w8" -> Map("s" -> "0", "n" -> null)
      )
    ),
    Shape(
      "B6",
      "SELECT id, n, SUM(n) OVER (PARTITION BY pz) AS s, FIRST_VALUE(n) OVER (ORDER BY id) AS f FROM tf2_w WHERE pz IS NOT NULL",
      Map(
        "w1" -> Map("s" -> "3", "f" -> "1", "n" -> "1"),
        "w2" -> Map("s" -> "3", "f" -> "1", "n" -> "2"),
        "w3" -> Map("s" -> "12", "f" -> "1", "n" -> "4"),
        "w4" -> Map("s" -> "12", "f" -> "1", "n" -> "8"),
        "w7" -> Map("s" -> "3", "f" -> "1", "n" -> null),
        "w8" -> Map("s" -> "0", "f" -> "1", "n" -> null)
      )
    ),
    Shape(
      "B7",
      "SELECT id, n, SUM(n) OVER (PARTITION BY pz) AS s, SUM(n) OVER (PARTITION BY pz, pk) AS s2 FROM tf2_w WHERE pz IS NOT NULL",
      Map(
        "w1" -> Map("s" -> "3", "s2" -> "1", "n" -> "1"),
        "w2" -> Map("s" -> "3", "s2" -> "2", "n" -> "2"),
        "w3" -> Map("s" -> "12", "s2" -> "4", "n" -> "4"),
        "w4" -> Map("s" -> "12", "s2" -> "8", "n" -> "8"),
        "w7" -> Map("s" -> "3", "s2" -> "0", "n" -> null),
        "w8" -> Map("s" -> "0", "s2" -> "0", "n" -> null)
      )
    ),
    Shape(
      "B8",
      "SELECT id, n, ROW_NUMBER() OVER (PARTITION BY pz ORDER BY id) AS rn FROM tf2_w WHERE pz IS NOT NULL",
      Map(
        "w1" -> Map("rn" -> "1", "n" -> "1"),
        "w2" -> Map("rn" -> "2", "n" -> "2"),
        "w3" -> Map("rn" -> "1", "n" -> "4"),
        "w4" -> Map("rn" -> "2", "n" -> "8"),
        "w7" -> Map("rn" -> "3", "n" -> null),
        "w8" -> Map("rn" -> "1", "n" -> null)
      )
    ),
    Shape(
      "B9",
      "SELECT id, SUM(n) OVER (PARTITION BY pk) AS s, MAX(n) OVER (PARTITION BY pk) AS m FROM tf2_w",
      Map(
        "w1" -> Map("s" -> "21", "m" -> "16"),
        "w2" -> Map("s" -> "10", "m" -> "8"),
        "w3" -> Map("s" -> "21", "m" -> "16"),
        "w4" -> Map("s" -> "10", "m" -> "8"),
        "w5" -> Map("s" -> "21", "m" -> "16"),
        "w6" -> Map("s" -> "32", "m" -> "32"),
        "w7" -> Map("s" -> "32", "m" -> "32"),
        "w8" -> Map("s" -> "21", "m" -> "16")
      )
    ),
    Shape(
      "B10",
      "SELECT id, n, SUM(n) OVER (PARTITION BY pz) AS s, SUM(n) OVER (PARTITION BY pk) AS s2, SUM(n) OVER (PARTITION BY g) AS s3 FROM tf2_w WHERE pz IS NOT NULL AND g IS NOT NULL",
      Map(
        "w1" -> Map("s" -> "3", "s2" -> "5", "s3" -> "5", "n" -> "1"),
        "w2" -> Map("s" -> "3", "s2" -> "10", "s3" -> "10", "n" -> "2"),
        "w3" -> Map("s" -> "12", "s2" -> "5", "s3" -> "5", "n" -> "4"),
        "w4" -> Map("s" -> "12", "s2" -> "10", "s3" -> "10", "n" -> "8"),
        "w7" -> Map("s" -> "3", "s2" -> "0", "s3" -> "5", "n" -> null)
      )
    ),
    Shape(
      "I5",
      "SELECT id, n, pz, SUM(n) OVER (PARTITION BY pz) AS s, COUNT(*) OVER () AS c FROM tf2_w WHERE pz IS NOT NULL",
      Map(
        "w1" -> Map("s" -> "3", "c" -> "6", "n" -> "1"),
        "w2" -> Map("s" -> "3", "c" -> "6", "n" -> "2"),
        "w3" -> Map("s" -> "12", "c" -> "6", "n" -> "4"),
        "w4" -> Map("s" -> "12", "c" -> "6", "n" -> "8"),
        "w7" -> Map("s" -> "3", "c" -> "6", "n" -> null),
        "w8" -> Map("s" -> "0", "c" -> "6", "n" -> null)
      )
    ),
    Shape(
      "F2",
      "SELECT id, n, pz, pz AS pz2, SUM(n) OVER (PARTITION BY pz) AS s FROM tf2_w WHERE id NOT IN ('w5', 'w6')",
      Map(
        "w1" -> Map("s" -> "3", "n" -> "1"),
        "w2" -> Map("s" -> "3", "n" -> "2"),
        "w3" -> Map("s" -> "12", "n" -> "4"),
        "w4" -> Map("s" -> "12", "n" -> "8"),
        "w7" -> Map("s" -> "3", "n" -> null),
        "w8" -> Map("s" -> "0", "n" -> null)
      )
    ),
    Shape(
      "F2e",
      "SELECT id, n, pz AS pz2, pz, SUM(n) OVER (PARTITION BY pz) AS s FROM tf2_w WHERE id NOT IN ('w5', 'w6')",
      Map(
        "w1" -> Map("s" -> "3", "n" -> "1"),
        "w2" -> Map("s" -> "3", "n" -> "2"),
        "w3" -> Map("s" -> "12", "n" -> "4"),
        "w4" -> Map("s" -> "12", "n" -> "8"),
        "w7" -> Map("s" -> "3", "n" -> null),
        "w8" -> Map("s" -> "0", "n" -> null)
      )
    ),
    Shape(
      "G3",
      "SELECT id, n, nm, SUM(n) OVER (PARTITION BY nm.keyword) AS s FROM tf2_w WHERE nm IS NOT NULL",
      Map(
        "w1" -> Map("s" -> "3", "n" -> "1"),
        "w2" -> Map("s" -> "3", "n" -> "2"),
        "w3" -> Map("s" -> "12", "n" -> "4"),
        "w4" -> Map("s" -> "12", "n" -> "8"),
        "w6" -> Map("s" -> "32", "n" -> "32"),
        "w7" -> Map("s" -> "3", "n" -> null),
        "w8" -> Map("s" -> "32", "n" -> null)
      )
    ),
    Shape(
      "E1",
      "SELECT id, n, CONCAT(pz, '') AS pz, SUM(n) OVER (PARTITION BY pz) AS s FROM tf2_w WHERE id NOT IN ('w5', 'w6')",
      Map(
        "w1" -> Map("s" -> "3", "n" -> "1", "pz" -> "a"),
        "w2" -> Map("s" -> "3", "n" -> "2", "pz" -> "a"),
        "w3" -> Map("s" -> "12", "n" -> "4", "pz" -> "b"),
        "w4" -> Map("s" -> "12", "n" -> "8", "pz" -> "b"),
        "w7" -> Map("s" -> "3", "n" -> null, "pz" -> "a"),
        "w8" -> Map("s" -> "0", "n" -> null, "pz" -> "c")
      )
    ),
    Shape(
      "E2",
      "SELECT id, n, UPPER(pk) AS pz, SUM(n) OVER (PARTITION BY pz) AS s FROM tf2_w WHERE id NOT IN ('w5', 'w6')",
      Map(
        "w1" -> Map("s" -> "3", "n" -> "1", "pz" -> "K1"),
        "w2" -> Map("s" -> "3", "n" -> "2", "pz" -> "K2"),
        "w3" -> Map("s" -> "12", "n" -> "4", "pz" -> "K1"),
        "w4" -> Map("s" -> "12", "n" -> "8", "pz" -> "K2"),
        "w7" -> Map("s" -> "3", "n" -> null, "pz" -> "K3"),
        "w8" -> Map("s" -> "0", "n" -> null, "pz" -> "K1")
      )
    ),
    Shape(
      "E2b",
      "SELECT id, n, UPPER(pk) AS pz, SUM(n) OVER (PARTITION BY UPPER(pk)) AS s FROM tf2_w WHERE id NOT IN ('w5', 'w6')",
      Map(
        "w1" -> Map("s" -> "5", "n" -> "1", "pz" -> "K1"),
        "w2" -> Map("s" -> "10", "n" -> "2", "pz" -> "K2"),
        "w3" -> Map("s" -> "5", "n" -> "4", "pz" -> "K1"),
        "w4" -> Map("s" -> "10", "n" -> "8", "pz" -> "K2"),
        "w7" -> Map("s" -> "0", "n" -> null, "pz" -> "K3"),
        "w8" -> Map("s" -> "5", "n" -> null, "pz" -> "K1")
      )
    ),
    Shape(
      "E8",
      "SELECT id, n, CONCAT(pz, '') AS pz, SUM(n) OVER (PARTITION BY pz) AS s, SUM(n) OVER (PARTITION BY pk) AS s2 FROM tf2_w WHERE id NOT IN ('w5', 'w6')",
      Map(
        "w1" -> Map("s" -> "3", "s2" -> "5", "n" -> "1", "pz" -> "a"),
        "w2" -> Map("s" -> "3", "s2" -> "10", "n" -> "2", "pz" -> "a"),
        "w3" -> Map("s" -> "12", "s2" -> "5", "n" -> "4", "pz" -> "b"),
        "w4" -> Map("s" -> "12", "s2" -> "10", "n" -> "8", "pz" -> "b"),
        "w7" -> Map("s" -> "3", "s2" -> "0", "n" -> null, "pz" -> "a"),
        "w8" -> Map("s" -> "0", "s2" -> "5", "n" -> null, "pz" -> "c")
      )
    ),
    Shape(
      "T.kw.u",
      "SELECT id, v, SUM(v) OVER (PARTITION BY kw) AS s FROM tf2a_t",
      Map(
        "t1" -> Map("s" -> "3", "v" -> "1"),
        "t2" -> Map("s" -> "3", "v" -> "2"),
        "t3" -> Map("s" -> "12", "v" -> "4"),
        "t4" -> Map("s" -> "12", "v" -> "8"),
        "t5" -> Map("s" -> "16", "v" -> "16")
      )
    ),
    Shape(
      "T.kw.s",
      "SELECT id, v, kw, SUM(v) OVER (PARTITION BY kw) AS s FROM tf2a_t",
      Map(
        "t1" -> Map("s" -> "3", "v" -> "1"),
        "t2" -> Map("s" -> "3", "v" -> "2"),
        "t3" -> Map("s" -> "12", "v" -> "4"),
        "t4" -> Map("s" -> "12", "v" -> "8"),
        "t5" -> Map("s" -> "16", "v" -> "16")
      )
    ),
    Shape(
      "T.kn.u",
      "SELECT id, v, SUM(v) OVER (PARTITION BY kn) AS s FROM tf2a_t",
      Map(
        "t1" -> Map("s" -> "3", "v" -> "1"),
        "t2" -> Map("s" -> "3", "v" -> "2"),
        "t3" -> Map("s" -> "4", "v" -> "4"),
        "t4" -> Map("s" -> "24", "v" -> "8"),
        "t5" -> Map("s" -> "24", "v" -> "16")
      )
    ),
    Shape(
      "T.kn.s",
      "SELECT id, v, kn, SUM(v) OVER (PARTITION BY kn) AS s FROM tf2a_t",
      Map(
        "t1" -> Map("s" -> "3", "v" -> "1"),
        "t2" -> Map("s" -> "3", "v" -> "2"),
        "t3" -> Map("s" -> "4", "v" -> "4"),
        "t4" -> Map("s" -> "24", "v" -> "8"),
        "t5" -> Map("s" -> "24", "v" -> "16")
      )
    ),
    Shape(
      "T.i.u",
      "SELECT id, v, SUM(v) OVER (PARTITION BY i) AS s FROM tf2a_t",
      Map(
        "t1" -> Map("s" -> "5", "v" -> "1"),
        "t2" -> Map("s" -> "10", "v" -> "2"),
        "t3" -> Map("s" -> "5", "v" -> "4"),
        "t4" -> Map("s" -> "10", "v" -> "8"),
        "t5" -> Map("s" -> "16", "v" -> "16")
      )
    ),
    Shape(
      "T.i.s",
      "SELECT id, v, i, SUM(v) OVER (PARTITION BY i) AS s FROM tf2a_t",
      Map(
        "t1" -> Map("s" -> "5", "v" -> "1"),
        "t3" -> Map("s" -> "5", "v" -> "4"),
        "t2" -> Map("s" -> "10", "v" -> "2"),
        "t4" -> Map("s" -> "10", "v" -> "8"),
        "t5" -> Map("s" -> "16", "v" -> "16")
      )
    ),
    Shape(
      "T.l.u",
      "SELECT id, v, SUM(v) OVER (PARTITION BY l) AS s FROM tf2a_t",
      Map(
        "t1" -> Map("s" -> "7", "v" -> "1"),
        "t2" -> Map("s" -> "7", "v" -> "2"),
        "t3" -> Map("s" -> "7", "v" -> "4"),
        "t4" -> Map("s" -> "24", "v" -> "8"),
        "t5" -> Map("s" -> "24", "v" -> "16")
      )
    ),
    Shape(
      "T.l.s",
      "SELECT id, v, l, SUM(v) OVER (PARTITION BY l) AS s FROM tf2a_t",
      Map(
        "t1" -> Map("s" -> "7", "v" -> "1"),
        "t2" -> Map("s" -> "7", "v" -> "2"),
        "t3" -> Map("s" -> "7", "v" -> "4"),
        "t4" -> Map("s" -> "24", "v" -> "8"),
        "t5" -> Map("s" -> "24", "v" -> "16")
      )
    ),
    Shape(
      "T.x.u",
      "SELECT id, v, SUM(v) OVER (PARTITION BY x) AS s FROM tf2a_t",
      Map(
        "t1" -> Map("s" -> "9", "v" -> "1"),
        "t2" -> Map("s" -> "6", "v" -> "2"),
        "t3" -> Map("s" -> "6", "v" -> "4"),
        "t4" -> Map("s" -> "9", "v" -> "8"),
        "t5" -> Map("s" -> "16", "v" -> "16")
      )
    ),
    Shape(
      "T.x.s",
      "SELECT id, v, x, SUM(v) OVER (PARTITION BY x) AS s FROM tf2a_t",
      Map(
        "t1" -> Map("s" -> "9", "v" -> "1"),
        "t2" -> Map("s" -> "6", "v" -> "2"),
        "t3" -> Map("s" -> "6", "v" -> "4"),
        "t4" -> Map("s" -> "9", "v" -> "8"),
        "t5" -> Map("s" -> "16", "v" -> "16")
      )
    ),
    Shape(
      "T.b.u",
      "SELECT id, v, SUM(v) OVER (PARTITION BY b) AS s FROM tf2a_t",
      Map(
        "t1" -> Map("s" -> "21", "v" -> "1"),
        "t2" -> Map("s" -> "10", "v" -> "2"),
        "t3" -> Map("s" -> "21", "v" -> "4"),
        "t4" -> Map("s" -> "10", "v" -> "8"),
        "t5" -> Map("s" -> "21", "v" -> "16")
      )
    ),
    Shape(
      "T.b.s",
      "SELECT id, v, b, SUM(v) OVER (PARTITION BY b) AS s FROM tf2a_t",
      Map(
        "t2" -> Map("s" -> "10", "v" -> "2"),
        "t4" -> Map("s" -> "10", "v" -> "8"),
        "t1" -> Map("s" -> "21", "v" -> "1"),
        "t3" -> Map("s" -> "21", "v" -> "4"),
        "t5" -> Map("s" -> "21", "v" -> "16")
      )
    ),
    Shape(
      "T.ip.u",
      "SELECT id, v, SUM(v) OVER (PARTITION BY ip) AS s FROM tf2a_t",
      Map(
        "t1" -> Map("s" -> "7", "v" -> "1"),
        "t2" -> Map("s" -> "7", "v" -> "2"),
        "t3" -> Map("s" -> "7", "v" -> "4"),
        "t4" -> Map("s" -> "8", "v" -> "8"),
        "t5" -> Map("s" -> "16", "v" -> "16")
      )
    ),
    Shape(
      "T.ip.s",
      "SELECT id, v, ip, SUM(v) OVER (PARTITION BY ip) AS s FROM tf2a_t",
      Map(
        "t1" -> Map("s" -> "7", "v" -> "1"),
        "t2" -> Map("s" -> "7", "v" -> "2"),
        "t3" -> Map("s" -> "7", "v" -> "4"),
        "t4" -> Map("s" -> "8", "v" -> "8"),
        "t5" -> Map("s" -> "16", "v" -> "16")
      )
    ),
    Shape(
      "T.d.u",
      "SELECT id, v, SUM(v) OVER (PARTITION BY d) AS s FROM tf2a_t",
      Map(
        "t1" -> Map("s" -> "5", "v" -> "1"),
        "t2" -> Map("s" -> "2", "v" -> "2"),
        "t3" -> Map("s" -> "5", "v" -> "4"),
        "t4" -> Map("s" -> "24", "v" -> "8"),
        "t5" -> Map("s" -> "24", "v" -> "16")
      )
    ),
    Shape(
      "T.d.s",
      "SELECT id, v, d, SUM(v) OVER (PARTITION BY d) AS s FROM tf2a_t",
      Map(
        "t1" -> Map("s" -> "5", "v" -> "1"),
        "t3" -> Map("s" -> "5", "v" -> "4"),
        "t2" -> Map("s" -> "2", "v" -> "2"),
        "t4" -> Map("s" -> "24", "v" -> "8"),
        "t5" -> Map("s" -> "24", "v" -> "16")
      )
    ),
    Shape(
      "T.dz.u",
      "SELECT id, v, SUM(v) OVER (PARTITION BY dz) AS s FROM tf2a_t",
      Map(
        "t1" -> Map("s" -> "19", "v" -> "1"),
        "t2" -> Map("s" -> "19", "v" -> "2"),
        "t3" -> Map("s" -> "12", "v" -> "4"),
        "t4" -> Map("s" -> "12", "v" -> "8"),
        "t5" -> Map("s" -> "19", "v" -> "16")
      )
    ),
    Shape(
      "T.dz.s",
      "SELECT id, v, dz, SUM(v) OVER (PARTITION BY dz) AS s FROM tf2a_t",
      Map(
        "t2" -> Map("s" -> "19", "v" -> "2"),
        "t5" -> Map("s" -> "19", "v" -> "16"),
        "t1" -> Map("s" -> "19", "v" -> "1"),
        "t3" -> Map("s" -> "12", "v" -> "4"),
        "t4" -> Map("s" -> "12", "v" -> "8")
      )
    ),
    Shape(
      "T.t.u",
      "SELECT id, v, SUM(v) OVER (PARTITION BY t) AS s FROM tf2a_t",
      Map(
        "t1" -> Map("s" -> "5", "v" -> "1"),
        "t2" -> Map("s" -> "26", "v" -> "2"),
        "t3" -> Map("s" -> "5", "v" -> "4"),
        "t4" -> Map("s" -> "26", "v" -> "8"),
        "t5" -> Map("s" -> "26", "v" -> "16")
      )
    ),
    Shape(
      "T.t.s",
      "SELECT id, v, t, SUM(v) OVER (PARTITION BY t) AS s FROM tf2a_t",
      Map(
        "t1" -> Map("s" -> "5", "v" -> "1"),
        "t2" -> Map("s" -> "26", "v" -> "2"),
        "t3" -> Map("s" -> "5", "v" -> "4"),
        "t4" -> Map("s" -> "26", "v" -> "8"),
        "t5" -> Map("s" -> "26", "v" -> "16")
      )
    ),
    Shape(
      "T.nm.u",
      "SELECT id, v, SUM(v) OVER (PARTITION BY nm.keyword) AS s FROM tf2a_t",
      Map(
        "t1" -> Map("s" -> "17", "v" -> "1"),
        "t2" -> Map("s" -> "6", "v" -> "2"),
        "t3" -> Map("s" -> "6", "v" -> "4"),
        "t4" -> Map("s" -> "8", "v" -> "8"),
        "t5" -> Map("s" -> "17", "v" -> "16")
      )
    ),
    Shape(
      "T.nm.s",
      "SELECT id, v, nm, SUM(v) OVER (PARTITION BY nm.keyword) AS s FROM tf2a_t",
      Map(
        "t1" -> Map("s" -> "17", "v" -> "1"),
        "t2" -> Map("s" -> "6", "v" -> "2"),
        "t3" -> Map("s" -> "6", "v" -> "4"),
        "t4" -> Map("s" -> "8", "v" -> "8"),
        "t5" -> Map("s" -> "17", "v" -> "16")
      )
    ),
    Shape(
      "T.ka.u",
      "SELECT id, v, SUM(v) OVER (PARTITION BY ka) AS s FROM tf2a_t",
      Map(
        "t1" -> Map("s" -> "9", "v" -> "1"),
        "t2" -> Map("s" -> "18", "v" -> "2"),
        // 'abcd', over `ignore_above`, has no doc value: t3 is in the NULL partition, alone, which
        // the window answers since TF-2c (A-2) -- as DuckDB answers the partition of 'abcd' alone
        "t3" -> Map("s" -> "4", "v" -> "4"),
        "t4" -> Map("s" -> "9", "v" -> "8"),
        "t5" -> Map("s" -> "18", "v" -> "16")
      )
    ),
    Shape(
      "T.city.u",
      "SELECT id, v, SUM(v) OVER (PARTITION BY addr.city) AS s FROM tf2a_t",
      Map(
        "t1" -> Map("s" -> "3", "v" -> "1"),
        "t2" -> Map("s" -> "3", "v" -> "2"),
        "t3" -> Map("s" -> "28", "v" -> "4"),
        "t4" -> Map("s" -> "28", "v" -> "8"),
        "t5" -> Map("s" -> "28", "v" -> "16")
      )
    ),
    Shape(
      "T.dn.u",
      "SELECT id, v, SUM(v) OVER (PARTITION BY dn) AS s FROM tf2a_t",
      Map(
        "t1" -> Map("s" -> "3", "v" -> "1"),
        "t2" -> Map("s" -> "3", "v" -> "2"),
        "t3" -> Map("s" -> "4", "v" -> "4"),
        "t4" -> Map("s" -> "24", "v" -> "8"),
        "t5" -> Map("s" -> "24", "v" -> "16")
      ),
      since = Since(7, 0)
    ),
    Shape(
      "T.dn.s",
      "SELECT id, v, dn, SUM(v) OVER (PARTITION BY dn) AS s FROM tf2a_t",
      Map(
        "t1" -> Map("s" -> "3", "v" -> "1"),
        "t2" -> Map("s" -> "3", "v" -> "2"),
        "t3" -> Map("s" -> "4", "v" -> "4"),
        "t4" -> Map("s" -> "24", "v" -> "8"),
        "t5" -> Map("s" -> "24", "v" -> "16")
      ),
      since = Since(7, 0)
    ),
    Shape(
      "T.fl.u",
      "SELECT id, v, SUM(v) OVER (PARTITION BY fl) AS s FROM tf2a_n",
      Map(
        "n1" -> Map("s" -> "3", "v" -> "1"),
        "n2" -> Map("s" -> "3", "v" -> "2"),
        "n3" -> Map("s" -> "20", "v" -> "4"),
        "n4" -> Map("s" -> "8", "v" -> "8"),
        "n5" -> Map("s" -> "20", "v" -> "16")
      )
    ),
    Shape(
      "T.fl.s",
      "SELECT id, v, fl, SUM(v) OVER (PARTITION BY fl) AS s FROM tf2a_n",
      Map(
        "n1" -> Map("s" -> "3", "v" -> "1"),
        "n2" -> Map("s" -> "3", "v" -> "2"),
        "n4" -> Map("s" -> "8", "v" -> "8"),
        "n3" -> Map("s" -> "20", "v" -> "4"),
        "n5" -> Map("s" -> "20", "v" -> "16")
      )
    ),
    Shape(
      "T.hf.u",
      "SELECT id, v, SUM(v) OVER (PARTITION BY hf) AS s FROM tf2a_n",
      Map(
        "n1" -> Map("s" -> "5", "v" -> "1"),
        "n2" -> Map("s" -> "10", "v" -> "2"),
        "n3" -> Map("s" -> "5", "v" -> "4"),
        "n4" -> Map("s" -> "10", "v" -> "8"),
        "n5" -> Map("s" -> "16", "v" -> "16")
      )
    ),
    Shape(
      "T.hf.s",
      "SELECT id, v, hf, SUM(v) OVER (PARTITION BY hf) AS s FROM tf2a_n",
      Map(
        "n1" -> Map("s" -> "5", "v" -> "1"),
        "n3" -> Map("s" -> "5", "v" -> "4"),
        "n2" -> Map("s" -> "10", "v" -> "2"),
        "n4" -> Map("s" -> "10", "v" -> "8"),
        "n5" -> Map("s" -> "16", "v" -> "16")
      )
    ),
    Shape(
      "T.sf.u",
      "SELECT id, v, SUM(v) OVER (PARTITION BY sf) AS s FROM tf2a_n",
      Map(
        "n1" -> Map("s" -> "3", "v" -> "1"),
        "n2" -> Map("s" -> "3", "v" -> "2"),
        "n3" -> Map("s" -> "12", "v" -> "4"),
        "n4" -> Map("s" -> "12", "v" -> "8"),
        "n5" -> Map("s" -> "16", "v" -> "16")
      )
    ),
    Shape(
      "T.sf.s",
      "SELECT id, v, sf, SUM(v) OVER (PARTITION BY sf) AS s FROM tf2a_n",
      Map(
        "n1" -> Map("s" -> "3", "v" -> "1"),
        "n2" -> Map("s" -> "3", "v" -> "2"),
        "n3" -> Map("s" -> "12", "v" -> "4"),
        "n4" -> Map("s" -> "12", "v" -> "8"),
        "n5" -> Map("s" -> "16", "v" -> "16")
      )
    ),
    Shape(
      "T.sh.u",
      "SELECT id, v, SUM(v) OVER (PARTITION BY sh) AS s FROM tf2a_n",
      Map(
        "n1" -> Map("s" -> "3", "v" -> "1"),
        "n2" -> Map("s" -> "3", "v" -> "2"),
        "n3" -> Map("s" -> "12", "v" -> "4"),
        "n4" -> Map("s" -> "12", "v" -> "8"),
        "n5" -> Map("s" -> "16", "v" -> "16")
      )
    ),
    Shape(
      "T.sh.s",
      "SELECT id, v, sh, SUM(v) OVER (PARTITION BY sh) AS s FROM tf2a_n",
      Map(
        "n1" -> Map("s" -> "3", "v" -> "1"),
        "n2" -> Map("s" -> "3", "v" -> "2"),
        "n3" -> Map("s" -> "12", "v" -> "4"),
        "n4" -> Map("s" -> "12", "v" -> "8"),
        "n5" -> Map("s" -> "16", "v" -> "16")
      )
    ),
    Shape(
      "T.bt.u",
      "SELECT id, v, SUM(v) OVER (PARTITION BY bt) AS s FROM tf2a_n",
      Map(
        "n1" -> Map("s" -> "3", "v" -> "1"),
        "n2" -> Map("s" -> "3", "v" -> "2"),
        "n3" -> Map("s" -> "4", "v" -> "4"),
        "n4" -> Map("s" -> "24", "v" -> "8"),
        "n5" -> Map("s" -> "24", "v" -> "16")
      )
    ),
    Shape(
      "T.bt.s",
      "SELECT id, v, bt, SUM(v) OVER (PARTITION BY bt) AS s FROM tf2a_n",
      Map(
        "n1" -> Map("s" -> "3", "v" -> "1"),
        "n2" -> Map("s" -> "3", "v" -> "2"),
        "n3" -> Map("s" -> "4", "v" -> "4"),
        "n4" -> Map("s" -> "24", "v" -> "8"),
        "n5" -> Map("s" -> "24", "v" -> "16")
      )
    ),
    Shape(
      "T.ck.u",
      "SELECT id, v, SUM(v) OVER (PARTITION BY ck) AS s FROM tf2a_n",
      Map(
        "n1" -> Map("s" -> "31", "v" -> "1"),
        "n2" -> Map("s" -> "31", "v" -> "2"),
        "n3" -> Map("s" -> "31", "v" -> "4"),
        "n4" -> Map("s" -> "31", "v" -> "8"),
        "n5" -> Map("s" -> "31", "v" -> "16")
      ),
      since = Since(7, 10)
    ),
    Shape(
      "T.ck.s",
      "SELECT id, v, ck, SUM(v) OVER (PARTITION BY ck) AS s FROM tf2a_n",
      Map(
        "n1" -> Map("s" -> "31", "v" -> "1"),
        "n2" -> Map("s" -> "31", "v" -> "2"),
        "n3" -> Map("s" -> "31", "v" -> "4"),
        "n4" -> Map("s" -> "31", "v" -> "8"),
        "n5" -> Map("s" -> "31", "v" -> "16")
      ),
      since = Since(7, 10)
    )
  )

  private def supported(shape: Shape): Boolean =
    major > shape.since.major || (major == shape.since.major && minor >= shape.since.minor)

  shapes.filter(supported).foreach { shape =>
    routes.foreach { route =>
      s"window shape ${shape.id}" should s"join its partitions as DuckDB does on $route" in {
        val sql = onFixtures(shape.sql)
        val rows = rowsOn(route, sql)
        withClue(s"[${shape.id} on $route] $sql\n${rows.mkString("\n")}\n") {
          rows.size shouldBe shape.rows.size
          val keyed = rows.map(row => cell(row.getOrElse(shape.key, null)) -> row)
          keyed.map(_._1).distinct.size shouldBe rows.size
          keyed.map(_._1).toSet shouldBe shape.rows.keySet
          keyed.foreach { case (key, row) =>
            shape.rows(key).foreach { case (column, expected) =>
              withClue(s"$key.$column ") {
                cell(row.getOrElse(column, null)) shouldBe expected
              }
            }
            // the join's hidden keys never reach a row
            row.keys.filter(_.startsWith("\u0000")) shouldBe empty
          }
        }
      }
    }
  }
}
