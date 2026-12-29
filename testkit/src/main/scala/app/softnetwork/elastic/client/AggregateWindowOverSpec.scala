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
import app.softnetwork.persistence.generateUUID
import org.scalatest.flatspec.AnyFlatSpecLike
import org.scalatest.matchers.should.Matchers
import org.slf4j.{Logger, LoggerFactory}

import scala.collection.immutable.ListMap
import scala.concurrent.Await
import scala.concurrent.duration._
import scala.util.{Failure, Success, Try}

/** TF-2b -- an aggregate written `OVER ()` is a window: its value, the whole result's, is joined
  * onto every row, as DuckDB 1.5.5 answers (`SUM` over no value = 0, A-20), on both routes (the
  * scroll `run` and the one-shot `run … LIMIT 100`; a statement with its own LIMIT runs as
  * written), each case asserting its row count, its distinct keys and its values.
  *
  *   - AC1 / AC2: the `OVER ()` forms of every metric aggregate, a partitioned window beside one,
  *     an empty index, a filter matching nothing, `*` beside one, ORDER BY a window output
  *     (dropped, D11), a sort on the column an UN-aliased window reads (kept, in DuckDB's order),
  *     and the admitted inert ORDER BY of A-2.
  *   - AC3 / AC4 / A-11: 400 before any row for an ORDER BY, a frame or a LIMIT in a metric
  *     aggregate's OVER, a plain aggregate beside a column with no GROUP BY, and a window varying
  *     by row as a sort key, selected or not (the window itself or its position).
  *   - AC8: `CREATE TABLE … AS` stores the rows the query answers (no `value_count#c`).
  *   - NF-1: where no order can be seen -- the SELECT of `CREATE TABLE … AS` and `INSERT INTO …
  *     AS`, a WHERE subquery's body -- a window varying by row as the sort key, with no LIMIT, is
  *     dropped: the rows are the body's with no ORDER BY, no internal key in the rows or the
  *     target's mapping; with a LIMIT it is refused (A-11).
  *   - AC9: the controls answer as before, value by value, and D2's moves are refused by name (DD1,
  *     DD1b, GB1o); OB1 stays loud (out of family).
  *
  * Fixture: the TF-2 window population on a 3-shard index (`awo_w`), so the paged route crosses
  * shards (row count and distinct ids asserted), `awo_s` (4 documents) and an empty `awo_e`.
  */
trait AggregateWindowOverSpec extends AnyFlatSpecLike with ElasticDockerTestKit with Matchers {

  lazy val log: Logger = LoggerFactory.getLogger(getClass.getName)

  implicit val system: ActorSystem = ActorSystem(generateUUID())

  lazy val client: ElasticClientApi = ElasticClientFactory.create(elasticConfig)

  /** One shape: its SQL over the TF-2 index names, its DuckDB answer by key, whether its own LIMIT
    * makes it run as written (`ordered`: the keys in that order).
    */
  private final case class Shape(
    id: String,
    sql: String,
    rows: Map[String, Map[String, String]],
    key: String = "id",
    asWritten: Boolean = false,
    ordered: Seq[String] = Nil
  )

  private val wIndex = "awo_w"
  private val sIndex = "awo_s"
  private val eIndex = "awo_e"

  private val threeShards = """{"number_of_shards": 3, "number_of_replicas": 0}"""

  private val wMapping =
    """{"properties":{"id":{"type":"keyword"},"n":{"type":"integer"},"x":{"type":"double"},""" +
    """"pz":{"type":"keyword"},"pk":{"type":"keyword"},"g":{"type":"keyword"},"d":{"type":"date"}}}"""

  private val wDocs: Seq[(String, String)] = Seq(
    "w1" -> """{"id":"w1","n":1,"x":1.5,"pz":"a","pk":"k1","g":"x","d":"2024-01-31"}""",
    "w2" -> """{"id":"w2","n":2,"x":2.5,"pz":"a","pk":"k2","g":"y","d":"2024-01-31"}""",
    "w3" -> """{"id":"w3","n":4,"x":null,"pz":"b","pk":"k1","g":"x","d":"2024-02-01"}""",
    "w4" -> """{"id":"w4","n":8,"x":4.0,"pz":"b","pk":"k2","g":"y","d":"2024-02-01"}""",
    "w5" -> """{"id":"w5","n":16,"x":5.0,"pk":"k1","g":"x"}""",
    "w6" -> """{"id":"w6","n":32,"x":6.0,"pz":null,"pk":"k3","g":null,"d":"2024-03-01"}""",
    "w7" -> """{"id":"w7","x":7.0,"pz":"a","pk":"k3","g":"x","d":"2024-01-31"}""",
    "w8" -> """{"id":"w8","n":null,"x":8.0,"pz":"c","pk":"k1","d":"2024-03-01"}"""
  )

  private val sMapping =
    """{"properties":{"id":{"type":"keyword"},"n":{"type":"integer"},"pz":{"type":"keyword"}}}"""

  private val sDocs: Seq[(String, String)] = Seq(
    "s1" -> """{"id":"s1","n":1,"pz":"a"}""",
    "s2" -> """{"id":"s2","n":2,"pz":"a"}""",
    "s3" -> """{"id":"s3","n":4,"pz":"b"}""",
    "s4" -> """{"id":"s4","n":8}"""
  )

  private val ctasTargets: Seq[String] =
    Seq("awo_ci1", "awo_ci2", "awo_ci3", "awo_ci5", "awo_cr1e", "awo_cr1", "awo_cf1")

  /** INSERT targets, created before the run (an INSERT writes into an existing index) */
  private val insertTargets: Seq[String] = Seq("awo_i1", "awo_i1o", "awo_il")

  private val insertMapping =
    """{"properties":{"id":{"type":"keyword"},"s":{"type":"long"}}}"""

  private def drop(index: String): Unit = {
    Try(Await.result(client.run(s"DROP TABLE IF EXISTS $index"), 60.seconds))
    Try(client.deleteIndex(index))
    ()
  }

  private def load(index: String, mapping: String, documents: Seq[(String, String)]): Unit = {
    client.createIndex(index, settings = threeShards).get shouldBe true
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

  private def indices: Seq[String] = Seq(wIndex, sIndex, eIndex) ++ ctasTargets ++ insertTargets

  override def beforeAll(): Unit = {
    super.beforeAll()
    indices.foreach(drop)
    load(wIndex, wMapping, wDocs)
    load(sIndex, sMapping, sDocs)
    load(eIndex, wMapping, Nil)
    insertTargets.foreach(load(_, insertMapping, Nil))
  }

  override def afterAll(): Unit = {
    indices.foreach(drop)
    super.afterAll()
  }

  // -------------------------------------------------------------------------------------------
  // Routes and cells
  // -------------------------------------------------------------------------------------------

  private def onFixtures(sql: String): String =
    sql.replace("tf2_w", wIndex).replace("tf2_s", sIndex).replace("tf2_e", eIndex)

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

  /** A cell as its plain text: a number without trailing zeros (`3`, `3.0` and `3L` alike), NULL as
    * `null`, a list as `[a|b|…]` in its order.
    */
  private def cell(value: Any): String =
    value match {
      case null | None => null
      case Some(v)     => cell(v)
      case n: java.math.BigDecimal =>
        if (n.signum == 0) "0" else n.stripTrailingZeros.toPlainString
      case n: BigDecimal       => cell(n.bigDecimal)
      case n: java.lang.Number => cell(new java.math.BigDecimal(n.toString))
      case s: Iterable[_]      => s.map(cell).mkString("[", "|", "]")
      case other               => other.toString
    }

  private def check(shape: Shape, route: String, rows: Seq[ListMap[String, Any]]): Unit =
    withClue(s"[${shape.id}] [$route] rows=$rows ") {
      rows should have size shape.rows.size.toLong
      val keys = rows.map(row => cell(row.get(shape.key)))
      keys.distinct should have size shape.rows.size.toLong
      keys.toSet shouldBe shape.rows.keySet
      if (shape.ordered.nonEmpty) keys shouldBe shape.ordered
      rows.foreach { row =>
        val key = cell(row.get(shape.key))
        // no internal aggregation key beside the values (`sum#s`, `count_all`)
        row.keys.filter(k => k.contains("#") || k == "count_all") shouldBe empty
        shape.rows(key).foreach { case (column, expected) =>
          withClue(s"[$key.$column] ")(cell(row.get(column)) shouldBe expected)
        }
      }
    }

  // -------------------------------------------------------------------------------------------
  // The population: DuckDB's answers (`SUM` over no value = 0, A-20)
  // -------------------------------------------------------------------------------------------

  private val allW: Seq[String] = (1 to 8).map(i => s"w$i")

  private def each(values: (String, String)*): Map[String, Map[String, String]] =
    allW.map(_ -> values.toMap).toMap

  private val pzRows: Seq[String] = Seq("w1", "w2", "w3", "w4", "w7", "w8")

  private def byPz(
    column: String,
    a: String,
    b: String,
    c: String
  ): Map[String, Map[String, String]] =
    Map(
      "w1" -> Map(column -> a),
      "w2" -> Map(column -> a),
      "w3" -> Map(column -> b),
      "w4" -> Map(column -> b),
      "w7" -> Map(column -> a),
      "w8" -> Map(column -> c)
    )

  private def nOf(id: String): String =
    Map("w1" -> "1", "w2" -> "2", "w3" -> "4", "w4" -> "8", "w5" -> "16", "w6" -> "32")
      .getOrElse(id, null)

  private def shapes: Seq[Shape] = Seq(
    // ---- AC1 / AC2: the OVER () forms
    Shape(
      "I1",
      "SELECT id, COUNT(*) OVER () AS c, SUM(n) OVER () AS s, MAX(x) OVER () AS m FROM tf2_w LIMIT 10",
      each("c" -> "8", "s" -> "63", "m" -> "8"),
      asWritten = true
    ),
    Shape(
      "I2",
      "SELECT id, COUNT(*) OVER () AS c, SUM(n) OVER () AS s, MAX(x) OVER () AS m FROM tf2_w",
      each("c" -> "8", "s" -> "63", "m" -> "8")
    ),
    Shape(
      "I3",
      "SELECT UPPER(id) AS u, COUNT(*) OVER () AS c FROM tf2_w",
      allW.map(_.toUpperCase -> Map("c" -> "8")).toMap,
      key = "u"
    ),
    Shape(
      "I5",
      "SELECT id, n, pz, SUM(n) OVER (PARTITION BY pz) AS s, COUNT(*) OVER () AS c FROM tf2_w " +
      "WHERE pz IS NOT NULL",
      byPz("s", "3", "12", "0").map { case (k, v) => k -> (v ++ Map("c" -> "6", "n" -> nOf(k))) }
    ),
    Shape("Z2", "SELECT id, COUNT(*) OVER () AS c FROM tf2_e", Map.empty),
    Shape("Z3", "SELECT UPPER(id) AS u, COUNT(*) OVER () AS c FROM tf2_e", Map.empty, key = "u"),
    Shape(
      "G7a",
      "SELECT id, n, AVG(n) OVER () AS a, MIN(x) OVER () AS mi FROM tf2_w",
      allW.map(k => k -> Map("a" -> "10.5", "mi" -> "1.5", "n" -> nOf(k))).toMap
    ),
    Shape("G7b", "SELECT id, VAR_POP(n) OVER () AS v FROM tf2_w", each("v" -> "117.25")),
    Shape(
      "G7c2",
      "SELECT id, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY n) OVER () AS p FROM tf2_w",
      each("p" -> "6")
    ),
    Shape("G7e", "SELECT id, COUNT(n) OVER () AS cn FROM tf2_w", each("cn" -> "6")),
    Shape("G7f", "SELECT id, COUNT(DISTINCT pz) OVER () AS cd FROM tf2_w", each("cd" -> "3")),
    Shape(
      "G7g",
      "SELECT id, n, SUM(n) OVER () AS s FROM tf2_w ORDER BY id LIMIT 3",
      Seq("w1", "w2", "w3").map(k => k -> Map("s" -> "63", "n" -> nOf(k))).toMap,
      asWritten = true,
      ordered = Seq("w1", "w2", "w3")
    ),
    Shape(
      "G7h",
      "SELECT id, COUNT(*) OVER () AS c FROM tf2_w WHERE pz = 'a' ORDER BY id LIMIT 2",
      Map("w1" -> Map("c" -> "3"), "w2" -> Map("c" -> "3")),
      asWritten = true,
      ordered = Seq("w1", "w2")
    ),
    Shape(
      "G7i",
      "SELECT id, COUNT(*) OVER () AS c, SUM(n) OVER () AS s FROM tf2_w WHERE n > 100",
      Map.empty
    ),
    Shape(
      "G7j",
      "SELECT *, COUNT(*) OVER () AS c FROM tf2_s",
      Map(
        "s1" -> Map("c" -> "4", "n" -> "1", "pz" -> "a"),
        "s2" -> Map("c" -> "4", "n" -> "2", "pz" -> "a"),
        "s3" -> Map("c" -> "4", "n" -> "4", "pz" -> "b"),
        "s4" -> Map("c" -> "4", "n" -> "8")
      )
    ),
    // ---- ORDER BY a window over the whole result: the key is dropped (D11)
    Shape(
      "OB2",
      "SELECT id, COUNT(*) OVER () AS c FROM tf2_w ORDER BY c, id LIMIT 3",
      Seq("w1", "w2", "w3").map(_ -> Map("c" -> "8")).toMap,
      asWritten = true,
      ordered = Seq("w1", "w2", "w3")
    ),
    Shape(
      "OB2o",
      "SELECT id, COUNT(*) OVER () AS c FROM tf2_w ORDER BY 2, id LIMIT 3",
      Seq("w1", "w2", "w3").map(_ -> Map("c" -> "8")).toMap,
      asWritten = true,
      ordered = Seq("w1", "w2", "w3")
    ),
    Shape(
      "OB3",
      "SELECT id FROM tf2_w ORDER BY COUNT(*) OVER ()",
      allW.map(_ -> Map.empty[String, String]).toMap
    ),
    Shape(
      "OB5",
      "SELECT id, n FROM tf2_w ORDER BY COUNT(*) OVER (), id LIMIT 3",
      Seq("w1", "w2", "w3").map(k => k -> Map("n" -> nOf(k))).toMap,
      asWritten = true,
      ordered = Seq("w1", "w2", "w3")
    ),
    // ---- a sort on the column an UN-aliased window reads is kept: `n` names the column, not the
    // window (its output is `__c3`); CS1a is the aliased control
    Shape(
      "CS1",
      "SELECT id, n, SUM(n) OVER () FROM tf2_w ORDER BY n DESC LIMIT 3",
      Seq("w6", "w5", "w4").map(k => k -> Map("n" -> nOf(k), "__c3" -> "63")).toMap,
      asWritten = true,
      ordered = Seq("w6", "w5", "w4")
    ),
    Shape(
      "CS1a",
      "SELECT id, n, SUM(n) OVER () AS t FROM tf2_w ORDER BY n DESC LIMIT 3",
      Seq("w6", "w5", "w4").map(k => k -> Map("n" -> nOf(k), "t" -> "63")).toMap,
      asWritten = true,
      ordered = Seq("w6", "w5", "w4")
    ),
    Shape(
      "CS2",
      "SELECT id, SUM(n) OVER () FROM tf2_w ORDER BY n DESC LIMIT 3",
      Seq("w6", "w5", "w4").map(_ -> Map("__c2" -> "63")).toMap,
      asWritten = true,
      ordered = Seq("w6", "w5", "w4")
    ),
    Shape(
      "CS3",
      "SELECT id, n, SUM(n) OVER () FROM tf2_w WHERE n IS NOT NULL ORDER BY n",
      allW.take(6).map(k => k -> Map("n" -> nOf(k), "__c3" -> "63")).toMap,
      ordered = allW.take(6)
    ),
    Shape(
      "CS3d",
      "SELECT id, n, SUM(n) OVER () FROM tf2_w WHERE n IS NOT NULL ORDER BY n DESC",
      allW.take(6).map(k => k -> Map("n" -> nOf(k), "__c3" -> "63")).toMap,
      ordered = allW.take(6).reverse
    ),
    // ---- a WHERE subquery reads its body's rows in no order: a window varying by row as the
    // body's sort key, with no LIMIT, is dropped (NF-1), where it was refused at the top (A-11)
    Shape(
      "NF1in",
      "SELECT id FROM tf2_w WHERE id IN (SELECT id FROM tf2_w WHERE pz IS NOT NULL " +
      "ORDER BY SUM(n) OVER (PARTITION BY pz) DESC)",
      pzRows.map(_ -> Map.empty[String, String]).toMap
    ),
    // ---- the inert ORDER BY admitted and dropped (A-2, T0-14)
    Shape("R3c", "SELECT id, MAX(x) OVER (ORDER BY x DESC) AS m FROM tf2_w", each("m" -> "8")),
    Shape("R3d", "SELECT id, MIN(x) OVER (ORDER BY x) AS mi FROM tf2_w", each("mi" -> "1.5")),
    Shape(
      "R3e",
      "SELECT id, pz, SUM(n) OVER (PARTITION BY pz ORDER BY pz) AS s FROM tf2_w WHERE pz IS NOT NULL",
      byPz("s", "3", "12", "0")
    ),
    Shape(
      "R3o",
      "SELECT id, pz, MAX(x) OVER (PARTITION BY pz ORDER BY x DESC) AS m FROM tf2_w " +
      "WHERE pz IS NOT NULL",
      byPz("m", "7", "4", "8")
    ),
    Shape(
      "R3p",
      "SELECT id, pz, MIN(x) OVER (PARTITION BY pz ORDER BY x) AS mi FROM tf2_w WHERE pz IS NOT NULL",
      byPz("mi", "1.5", "4", "8")
    ),
    Shape(
      "R3q",
      "SELECT id, pz, SUM(n) OVER (PARTITION BY pz ORDER BY UPPER(pz)) AS s FROM tf2_w " +
      "WHERE pz IS NOT NULL",
      byPz("s", "3", "12", "0")
    ),
    Shape(
      "R3r",
      "SELECT id, pz, MAX(x) OVER (PARTITION BY pz ORDER BY x DESC, id) AS m FROM tf2_w " +
      "WHERE pz IS NOT NULL",
      byPz("m", "7", "4", "8")
    ),
    // ---- AC9: controls
    Shape(
      "A1",
      "SELECT id, n, pz, SUM(n) OVER (PARTITION BY pz) AS s FROM tf2_w WHERE pz IS NOT NULL",
      byPz("s", "3", "12", "0").map { case (k, v) => k -> (v + ("n" -> nOf(k))) }
    ),
    Shape(
      "A3",
      "SELECT id, n, FIRST_VALUE(n) OVER (ORDER BY id) AS f FROM tf2_w",
      allW.map(k => k -> Map("f" -> "1", "n" -> nOf(k))).toMap
    ),
    Shape(
      "I4",
      "SELECT UPPER(id) AS u, FIRST_VALUE(n) OVER (ORDER BY id) AS f FROM tf2_w",
      allW.map(_.toUpperCase -> Map("f" -> "1")).toMap,
      key = "u"
    ),
    Shape("CTL", "SELECT id, n FROM tf2_w", allW.map(k => k -> Map("n" -> nOf(k))).toMap),
    Shape("Z1", "SELECT id, n, pz, SUM(n) OVER (PARTITION BY pz) AS s FROM tf2_e", Map.empty),
    Shape(
      "G7d",
      "SELECT id, pz, PERCENTILE_CONT(0.5) OVER (PARTITION BY pz ORDER BY n) AS p FROM tf2_w " +
      "WHERE pz IS NOT NULL",
      byPz("p", "1.5", "6", null)
    ),
    Shape("LV0", "SELECT id, LAST_VALUE(n) AS l FROM tf2_w", each("l" -> "32")),
    Shape(
      "GB3",
      "SELECT pz, COUNT(*) AS c FROM tf2_w WHERE pz IS NOT NULL GROUP BY pz",
      Map("a" -> Map("c" -> "3"), "b" -> Map("c" -> "2"), "c" -> Map("c" -> "1")),
      key = "pz"
    ),
    Shape(
      "DD3",
      "SELECT DATEDIFF(MAX(d), MIN(d)) AS dd FROM tf2_w",
      Map("30" -> Map.empty[String, String]),
      key = "dd"
    )
  ) ++ percentileControls ++ windowsWithoutOver ++ plainAggregateControls

  /** AC9 (D7) -- `PERCENTILE_CONT(p) OVER (ORDER BY col)` with no PARTITION BY is the WITHIN GROUP
    * spelling: each GPn answers as its twin GPnw, under GROUP BY (OFFSET included) or alone.
    */
  private def percentileControls: Seq[Shape] = {
    val grouped = Map(
      "a" -> Map[String, String]("p" -> "1.5"),
      "b" -> Map[String, String]("p" -> "6"),
      "c" -> Map[String, String]("p" -> null)
    )
    Seq("OVER (ORDER BY n)" -> "", "WITHIN GROUP (ORDER BY n)" -> "w").flatMap {
      case (spelling, twin) =>
        val p = s"PERCENTILE_CONT(0.5) $spelling AS p"
        Seq(
          Shape(
            s"GP1$twin",
            s"SELECT pz, $p FROM tf2_w WHERE pz IS NOT NULL GROUP BY pz",
            grouped,
            key = "pz",
            asWritten = true
          ),
          Shape(
            s"GP2$twin",
            s"SELECT pz, g, $p FROM tf2_w WHERE pz IS NOT NULL AND g IS NOT NULL GROUP BY pz, g " +
            "ORDER BY p DESC, pz, g LIMIT 2",
            Map("y" -> Map("p" -> "8", "pz" -> "b"), "x" -> Map("p" -> "4", "pz" -> "b")),
            key = "g",
            asWritten = true,
            ordered = Seq("y", "x")
          ),
          Shape(
            s"GP3$twin",
            s"SELECT pz, $p FROM tf2_w WHERE pz IS NOT NULL GROUP BY pz ORDER BY pz LIMIT 2 OFFSET 1",
            grouped - "a",
            key = "pz",
            asWritten = true,
            ordered = Seq("b", "c")
          ),
          Shape(
            s"GP4$twin",
            s"SELECT $p FROM tf2_w",
            Map("6" -> Map.empty[String, String]),
            key = "p"
          )
        )
    }
  }

  /** AC4 (A-8) -- FIRST_VALUE and ARRAY_AGG without OVER are windows by their default ORDER BY (the
    * value itself), as LAST_VALUE is (LV0): no refusal beside a column.
    */
  private def windowsWithoutOver: Seq[Shape] = Seq(
    Shape(
      "R4h",
      "SELECT id, ARRAY_AGG(pk) AS l FROM tf2_w",
      each("l" -> "[k1|k1|k1|k1|k2|k2|k3|k3]")
    ),
    Shape("R4i", "SELECT id, FIRST_VALUE(n) AS f FROM tf2_w", each("f" -> "1"))
  )

  /** AC4 -- an aggregate with no column beside it keeps its one row. (V9, V14-V16 read their
    * constant as NULL: excused by A-3's fallback, recorded; V11 is loud, D-TF-7.)
    */
  private def plainAggregateControls: Seq[Shape] = Seq(
    Shape(
      "V1",
      "SELECT 1 AS one, COUNT(*) AS c FROM tf2_w",
      Map("8" -> Map("one" -> "1")),
      key = "c"
    ),
    Shape(
      "V2",
      "SELECT NULL AS k, COUNT(*) AS c FROM tf2_w",
      Map("8" -> Map[String, String]("k" -> null)),
      key = "c"
    ),
    Shape(
      "V3",
      "SELECT COUNT(*) AS c, MAX(n) - MIN(n) AS r FROM tf2_w",
      Map("8" -> Map("r" -> "31")),
      key = "c"
    ),
    Shape("V4", "SELECT 'x' AS k, SUM(n) AS s FROM tf2_w", Map("x" -> Map("s" -> "63")), key = "k"),
    Shape(
      "V5",
      "SELECT COUNT(*) AS c FROM tf2_w HAVING COUNT(*) > 0",
      Map("8" -> Map.empty[String, String]),
      key = "c"
    ),
    Shape(
      "V6",
      "SELECT SUM(1) AS x FROM tf2_w HAVING COUNT(1) > 0",
      Map("8" -> Map.empty[String, String]),
      key = "x"
    ),
    Shape(
      "V8",
      "SELECT ARRAY_AGG(id) AS l FROM tf2_w",
      Map("[w1|w2|w3|w4|w5|w6|w7|w8]" -> Map.empty[String, String]),
      key = "l"
    ),
    Shape(
      "V10",
      "SELECT COUNT(*) AS c FROM tf2_w",
      Map("8" -> Map.empty[String, String]),
      key = "c"
    ),
    Shape(
      "V12",
      "SELECT SUM(n) AS s, COUNT(*) AS c FROM tf2_w WHERE pz = 'a'",
      Map("3" -> Map("s" -> "3")),
      key = "c"
    )
  )

  shapes.foreach { shape =>
    val sql = onFixtures(shape.sql)
    if (shape.asWritten)
      "an aggregate window" should s"answer ${shape.id} as DuckDB does, as written" in {
        check(shape, "as written", rowsOf(runOk(sql)))
      }
    else {
      "an aggregate window" should s"answer ${shape.id} as DuckDB does, on the scroll route" in {
        check(shape, "scroll", rowsOf(runOk(sql)))
      }
      it should s"answer ${shape.id} as DuckDB does, one-shot (LIMIT 100)" in {
        check(shape, "limit", rowsOf(runOk(s"$sql LIMIT 100")))
      }
    }
  }

  // -------------------------------------------------------------------------------------------
  // AC3 / AC4 / A-11: refused with 400 before any row
  // -------------------------------------------------------------------------------------------

  /** The refusal `run` answers for `sql`: its status and message (a stream that dies when it is
    * read counts too, with no status).
    */
  private def refusalOf(sql: String): (Option[Int], String) =
    Try(Await.result(client.run(sql), 60.seconds)) match {
      case Success(ElasticFailure(error)) => (error.statusCode, error.message)
      case Success(ElasticSuccess(result)) =>
        Try(rowsOf(result)) match {
          case Failure(e)    => (None, String.valueOf(e.getMessage))
          case Success(rows) => fail(s"[$sql] answered ${rows.size} rows: $rows")
        }
      case Failure(e) => (None, String.valueOf(e.getMessage))
    }

  private val refused: Seq[(String, String, String)] = Seq(
    // R3: an ORDER BY, a frame or a LIMIT inside a metric aggregate's OVER
    ("X1", "SELECT id, n, SUM(n) OVER (ORDER BY id) AS s FROM tf2_w", "is not supported"),
    (
      "R3b",
      "SELECT id, pz, COUNT(*) OVER (PARTITION BY pz ORDER BY id) AS c FROM tf2_w WHERE pz IS NOT NULL",
      "is not supported"
    ),
    (
      "R3f",
      "SELECT id, pz, SUM(n) OVER (PARTITION BY pz LIMIT 2) AS s FROM tf2_w WHERE pz IS NOT NULL",
      "is not supported"
    ),
    ("R3g", "SELECT id, AVG(n) OVER (ORDER BY id LIMIT 3) AS a FROM tf2_w", "is not supported"),
    (
      "R3h",
      "SELECT id, PERCENTILE_CONT(0.5) OVER (ORDER BY n LIMIT 2) AS p FROM tf2_w",
      "is not supported"
    ),
    ("R3i", "SELECT id, VAR_POP(n) OVER (ORDER BY id) AS v FROM tf2_w", "is not supported"),
    (
      "R3k",
      "SELECT id, MAX(x) OVER (ORDER BY x DESC NULLS FIRST) AS m FROM tf2_w",
      "is not supported"
    ),
    ("R3l", "SELECT id, n, COUNT(*) OVER (ORDER BY n) AS c FROM tf2_w", "is not supported"),
    (
      "R3m",
      "SELECT id, n, SUM(n) OVER (PARTITION BY pz ORDER BY id) AS s FROM tf2_w WHERE pz IS NOT NULL",
      "is not supported"
    ),
    ("R3n", "SELECT id, STDDEV(n) OVER (ORDER BY id) AS sd FROM tf2_w", "is not supported"),
    // R4: a plain aggregate beside a column, no GROUP BY
    ("R4a", "SELECT id, SUM(n) AS s FROM tf2_w", "cannot be selected beside the aggregate"),
    (
      "R4b",
      "SELECT id, COUNT(*) AS c FROM tf2_w LIMIT 3",
      "cannot be selected beside the aggregate"
    ),
    (
      "R4c",
      "SELECT UPPER(id) AS u, COUNT(*) AS c FROM tf2_w",
      "cannot be selected beside the aggregate"
    ),
    (
      "R4d",
      "SELECT id, MAX(n) - MIN(n) AS r FROM tf2_w",
      "cannot be selected beside the aggregate"
    ),
    (
      "R4e",
      "SELECT id, COUNT(*) AS c, SUM(n) OVER (PARTITION BY pz) AS s FROM tf2_w WHERE pz IS NOT NULL",
      "cannot be selected beside the aggregate"
    ),
    ("R4g", "SELECT *, COUNT(*) AS c FROM tf2_w", "cannot be selected beside the aggregate"),
    (
      "R4j",
      "SELECT id, COUNT(DISTINCT pz) AS cd FROM tf2_w",
      "cannot be selected beside the aggregate"
    ),
    ("R4k", "SELECT id FROM tf2_w ORDER BY COUNT(*)", "cannot be selected beside the aggregate"),
    (
      "R4n",
      "SELECT id, COALESCE(SUM(n), 0) AS s FROM tf2_w",
      "cannot be selected beside the aggregate"
    ),
    (
      "R4o",
      "SELECT id, CASE WHEN COUNT(*) > 1 THEN 1 ELSE 0 END AS k FROM tf2_w",
      "cannot be selected beside the aggregate"
    ),
    (
      "R4p",
      "SELECT n * 2 AS n2, SUM(n) AS s FROM tf2_w",
      "cannot be selected beside the aggregate"
    ),
    (
      "R4r",
      "SELECT id, SUM(n) AS s FROM tf2_w WHERE pz = 'a'",
      "cannot be selected beside the aggregate"
    ),
    (
      "DD2",
      "SELECT id, DATEDIFF(MAX(d), MIN(d)) AS dd FROM tf2_w",
      "cannot be selected beside the aggregate"
    ),
    (
      "G7c",
      "SELECT id, PERCENTILE_CONT(0.5) OVER (ORDER BY n) AS p FROM tf2_w",
      "cannot be selected beside the aggregate"
    ),
    // A-11: a window varying by row as a sort key -- written only in ORDER BY
    (
      "OB4",
      "SELECT id FROM tf2_w WHERE pz IS NOT NULL ORDER BY SUM(n) OVER (PARTITION BY pz) DESC, id LIMIT 2",
      "cannot be a sort key"
    ),
    (
      "OB4s",
      "SELECT id FROM tf2_w WHERE pz IS NOT NULL ORDER BY SUM(n) OVER (PARTITION BY pz) DESC, id",
      "cannot be a sort key"
    ),
    (
      "OB6",
      "SELECT id FROM tf2_w ORDER BY LAST_VALUE(n) OVER (ORDER BY id) DESC LIMIT 3",
      "cannot be a sort key"
    ),
    // ... or selected, and sorted by the window again or by its position (one-shot, paged)
    (
      "A11sel",
      "SELECT id, SUM(n) OVER (PARTITION BY pz) AS s FROM tf2_w WHERE pz IS NOT NULL " +
      "ORDER BY SUM(n) OVER (PARTITION BY pz) DESC, id LIMIT 3",
      "cannot be a sort key"
    ),
    (
      "A11selo",
      "SELECT id, SUM(n) OVER (PARTITION BY pz) AS s FROM tf2_w WHERE pz IS NOT NULL " +
      "ORDER BY 2 DESC, id LIMIT 3",
      "cannot be a sort key"
    ),
    (
      "A11selp",
      "SELECT id, SUM(n) OVER (PARTITION BY pz) AS s FROM tf2_w WHERE pz IS NOT NULL " +
      "ORDER BY SUM(n) OVER (PARTITION BY pz) DESC, id",
      "cannot be a sort key"
    ),
    (
      "SR1d",
      "SELECT id, n, ROW_NUMBER() OVER (ORDER BY n) AS r FROM tf2_w WHERE n IS NOT NULL " +
      "ORDER BY ROW_NUMBER() OVER (ORDER BY n) DESC LIMIT 3",
      "cannot be a sort key"
    ),
    (
      "SR1o",
      "SELECT id, n, ROW_NUMBER() OVER (ORDER BY n) AS r FROM tf2_w WHERE n IS NOT NULL " +
      "ORDER BY 3 DESC LIMIT 3",
      "cannot be a sort key"
    ),
    (
      "SR2o",
      "SELECT id, LAST_VALUE(n) OVER (ORDER BY id) AS l FROM tf2_w ORDER BY 2 DESC, id LIMIT 3",
      "cannot be a sort key"
    ),
    (
      "SR3",
      "SELECT id, pz, FIRST_VALUE(n) OVER (PARTITION BY pz ORDER BY id) AS f FROM tf2_w " +
      "WHERE pz IS NOT NULL ORDER BY FIRST_VALUE(n) OVER (PARTITION BY pz ORDER BY id) DESC, id " +
      "LIMIT 3",
      "cannot be a sort key"
    ),
    (
      "SR5",
      "SELECT id, pz, COUNT(*) OVER (PARTITION BY pz) AS c FROM tf2_w WHERE pz IS NOT NULL " +
      "ORDER BY COUNT(*) OVER (PARTITION BY pz), id LIMIT 3",
      "cannot be a sort key"
    ),
    // ... and in a write's SELECT with a LIMIT, where the order decides which rows are written
    (
      "WIl",
      "INSERT INTO awo_il (id, s) AS SELECT id, SUM(n) OVER (PARTITION BY pz) AS s FROM tf2_w " +
      "WHERE pz IS NOT NULL ORDER BY SUM(n) OVER (PARTITION BY pz) DESC LIMIT 3",
      "cannot be a sort key"
    ),
    // AC9: D2's moves, refused by name
    (
      "DD1",
      "SELECT DATEDIFF(MAX(d) OVER (), MIN(d) OVER ()) AS dd FROM tf2_w",
      "over a window function are not supported"
    ),
    (
      "DD1b",
      "SELECT id, DATEDIFF(MAX(d) OVER (), MIN(d) OVER ()) AS dd FROM tf2_w",
      "over a window function are not supported"
    ),
    (
      "GB1o",
      "SELECT pz, COUNT(*) AS c, COUNT(*) OVER () AS t FROM tf2_w WHERE pz IS NOT NULL GROUP BY pz " +
      "ORDER BY pz LIMIT 2 OFFSET 1",
      "OFFSET is not supported beside a window function"
    ),
    // AC9: unchanged -- a percentile inside GREATEST under GROUP BY, either spelling (D7)
    (
      "GP5",
      "SELECT pz, GREATEST(PERCENTILE_CONT(0.5) OVER (ORDER BY n), 2) AS p FROM tf2_w " +
      "WHERE pz IS NOT NULL GROUP BY pz",
      "is not supported in a calculation over aggregates"
    ),
    (
      "GP5w",
      "SELECT pz, GREATEST(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY n), 2) AS p FROM tf2_w " +
      "WHERE pz IS NOT NULL GROUP BY pz",
      "is not supported in a calculation over aggregates"
    ),
    // AC9: OB1 stays loud -- a sort on a partitioned window's alias, which no field holds, is
    // refused by Elasticsearch itself (out of family, D-TF-7); never a silent order
    (
      "OB1",
      "SELECT id, n, SUM(n) OVER (PARTITION BY pz) AS s FROM tf2_w WHERE pz IS NOT NULL " +
      "ORDER BY s DESC, id LIMIT 3",
      "No mapping found for [s]"
    )
  )

  refused.foreach { case (id, statement, reason) =>
    "a statement the engine cannot answer" should s"be refused with 400 before any row ($id)" in {
      val (status, message) = refusalOf(onFixtures(statement))
      withClue(s"[$id] $message ") {
        status shouldBe Some(400)
        message should include(reason)
      }
    }
  }

  // -------------------------------------------------------------------------------------------
  // AC8: CREATE TABLE … AS stores what the query answers
  // -------------------------------------------------------------------------------------------

  private val writes: Seq[(String, String, String, Shape)] = Seq(
    (
      "awo_ci1",
      "SELECT id, COUNT(*) OVER () AS c, SUM(n) OVER () AS s, MAX(x) OVER () AS m FROM tf2_w LIMIT 10",
      "SELECT id, c, s, m FROM awo_ci1",
      Shape("W.I1", "", each("c" -> "8", "s" -> "63", "m" -> "8"))
    ),
    (
      "awo_ci2",
      "SELECT id, COUNT(*) OVER () AS c, SUM(n) OVER () AS s, MAX(x) OVER () AS m FROM tf2_w",
      "SELECT id, c, s, m FROM awo_ci2",
      Shape("W.I2", "", each("c" -> "8", "s" -> "63", "m" -> "8"))
    ),
    (
      "awo_ci3",
      "SELECT UPPER(id) AS u, COUNT(*) OVER () AS c FROM tf2_w",
      "SELECT u, c FROM awo_ci3",
      Shape("W.I3", "", allW.map(_.toUpperCase -> Map("c" -> "8")).toMap, key = "u")
    ),
    (
      "awo_ci5",
      "SELECT id, n, pz, SUM(n) OVER (PARTITION BY pz) AS s, COUNT(*) OVER () AS c FROM tf2_w " +
      "WHERE pz IS NOT NULL",
      "SELECT id, s, c FROM awo_ci5",
      Shape("W.I5", "", byPz("s", "3", "12", "0").map { case (k, v) => k -> (v + ("c" -> "6")) })
    ),
    // NF-1: the rows written are a set, so a window varying by row as the SELECT's sort key (no
    // LIMIT) orders nothing and is dropped: each stores its body's rows with no ORDER BY (WCRc,
    // WCFc), where A-11 refused it (WCR1e) or Elasticsearch did, on the alias the CTAS rendered
    // for the position (WCR1, WCF1: `No mapping found for [r]`)
    (
      "awo_cr1e",
      "SELECT id, n, ROW_NUMBER() OVER (ORDER BY n) AS r FROM tf2_w WHERE n IS NOT NULL " +
      "ORDER BY ROW_NUMBER() OVER (ORDER BY n) DESC",
      "SELECT id, n, r FROM awo_cr1e",
      Shape("W.CR1e", "", rowNumbers)
    ),
    (
      "awo_cr1",
      "SELECT id, n, ROW_NUMBER() OVER (ORDER BY n) AS r FROM tf2_w WHERE n IS NOT NULL " +
      "ORDER BY 3 DESC",
      "SELECT id, n, r FROM awo_cr1",
      Shape("W.CR1", "", rowNumbers)
    ),
    (
      "awo_cf1",
      "SELECT id, pz, FIRST_VALUE(n) OVER (PARTITION BY pz ORDER BY id) AS f FROM tf2_w " +
      "WHERE pz IS NOT NULL ORDER BY 3 DESC, id",
      "SELECT id, f FROM awo_cf1",
      Shape("W.CF1", "", byPz("f", "1", "4", null))
    )
  )

  /** ROW_NUMBER() OVER (ORDER BY n) over the six rows with a value, in DuckDB's numbering */
  private def rowNumbers: Map[String, Map[String, String]] =
    allW
      .take(6)
      .zipWithIndex
      .map { case (k, i) => k -> Map("n" -> nOf(k), "r" -> (i + 1).toString) }
      .toMap

  /** the target's rows hold no internal aggregation key, nor does its mapping */
  private def noInternalKey(target: String): Unit = {
    rowsOf(runOk(s"SELECT * FROM $target LIMIT 100"))
      .flatMap(_.keys)
      .filter(_.contains("#")) shouldBe
    empty
    client.getMapping(target) match {
      case ElasticSuccess(mapping) => mapping should not include "#"
      case ElasticFailure(error)   => fail(s"mapping of $target: ${error.message}")
    }
  }

  writes.foreach { case (target, select, readBack, shape) =>
    "CREATE TABLE … AS over an aggregate window" should s"store the rows the query answers (${shape.id})" in {
      drop(target)
      runOk(s"CREATE TABLE $target AS ${onFixtures(select)}")
      client.refresh(target)
      check(shape, "stored", rowsOf(runOk(readBack)))
      // and no internal aggregation key was stored beside them
      noInternalKey(target)
    }
  }

  // NF-1: INSERT INTO … AS SELECT, the same body sorted by its partitioned window or by its
  // position (WI1, WI1o): it stores the body's rows with no ORDER BY (WIc), where the base stored
  // an extra `sum#s` column and A-11 then refused it
  private val inserts: Seq[(String, String)] = Seq(
    "awo_i1"  -> "ORDER BY SUM(n) OVER (PARTITION BY pz) DESC",
    "awo_i1o" -> "ORDER BY 2 DESC"
  )

  inserts.foreach { case (target, orderBy) =>
    "INSERT INTO … AS over a window sorted by it" should s"store the rows the query answers ($target)" in {
      val body =
        s"SELECT id, SUM(n) OVER (PARTITION BY pz) AS s FROM tf2_w WHERE pz IS NOT NULL $orderBy"
      runOk(s"INSERT INTO $target (id, s) AS ${onFixtures(body)}")
      client.refresh(target)
      val stored = rowsOf(runOk(s"SELECT id, s FROM $target"))
      check(Shape(target, "", byPz("s", "3", "12", "0")), "stored", stored)
      noInternalKey(target)
    }
  }
}
