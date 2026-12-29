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

import java.time.{Instant, LocalDate, LocalDateTime, OffsetDateTime, ZoneOffset, ZonedDateTime}
import scala.collection.immutable.ListMap
import scala.concurrent.Await
import scala.concurrent.duration._
import scala.util.Try

/** TF-2e (H1) -- a window partitioned by `DATE_TRUNC(d, <unit>)` joins each row to its period:
  * every cell below answers as DuckDB does at `TimeZone = 'UTC'` (the value written in the cell),
  * on every route (one-shot `search` and `searchAsync`, the scroll `run`, the one-shot `run … LIMIT
  * 100`), and a write stores what the query answers. One exception, `wdt_dn`'s k3
  * (`2024-01-31T23:59:59.999999999Z`): its cells put it in January, the period that holds the
  * nanosecond instant, as Elasticsearch does; DuckDB 2.0.1's native `date_trunc` rounds a
  * `TIMESTAMP_NS` to the microsecond first and puts it in February.
  *
  *   - `wdt_v`: per unit (YEAR … SECOND) a period's start, start − 1 ms, start + 1 ms, middle and
  *     last millisecond, and the next start, each in its group `g`; an ISO week across a year end
  *     (2020-12-28 … 2021-01-03, 2024-12-30), a leap day, quarter edges, the EU DST switch days,
  *     dates before 1970 (group `P`, every unit) and values stored with `Z`, no zone, `+01:00`,
  *     `-05:00` (group `Z`). `SUM(v)` over one bit per document names the documents a partition
  *     holds.
  *   - `wdt_dt` … `wdt_ct`: one field kind each -- `date`, `date` formatted `yyyy-MM-dd HH:mm`,
  *     `epoch_millis` numbers, `date_nanos` (from Elasticsearch 7; sub-millisecond digits at a
  *     period start), a declared `DATE` and a declared `TIMESTAMP`.
  *   - `wdt_s`: the shapes (`d` selected, not, `*`, aliased -- the selected `d` reading its own
  *     instant --, a computed-only base, two paths, a prefix path, a ranking window, the truncation
  *     selected beside its window, under an alias or under `d`'s own name) and the writes.
  *   - `wdt_t`: the 0.25.0 baseline (period-start rows, `DAY` over date-only values, the selected
  *     `d` reading its own instant), a column partitioned by two units or by itself and a unit
  *     (A-1: still uncovered; its RIGHT cells asserted RIGHT, its NULL cells NULL, the documented
  *     wrong values not asserted), the same with each truncation selected under its own name, or
  *     MONTH's alone, the windows in either order (one window answered on every row; of two windows
  *     over one column the second reads NULL, documented), and `UPPER(id) AS d` beside
  *     `DATE_TRUNC(d, MONTH)` (DuckDB binds `d` to the column).
  *   - `wdt_n`: a NULL and a missing `d` share the NULL partition, as DuckDB's (TF-2c: the covered
  *     level's NULL sibling); a multi-valued `d` reads no key, so no partition, and reads NULL.
  */
trait WindowDateTruncPartitionSpec extends AnyFlatSpecLike with ElasticDockerTestKit with Matchers {

  lazy val log: Logger = LoggerFactory.getLogger(getClass.getName)

  implicit val system: ActorSystem = ActorSystem(generateUUID())

  lazy val client: ElasticClientApi = ElasticClientFactory.create(elasticConfig)

  private lazy val major: Int = ElasticsearchVersion.parse(elasticVersion)._1

  /** One cell: its SQL, DuckDB's answer by key (`id`, else `key`) -- each asserted column as its
    * plain text, `null` for NULL, `@<instant>` for a date-time compared by its instant, `?<value>`
    * for a documented limitation that reads NULL where DuckDB answers `<value>` (NULL or the right
    * value pass, any other value fails: a wrong value is never pinned) --, the Elasticsearch major
    * it needs, and what its limitation cells are (`note`).
    */
  private final case class Cell(
    id: String,
    sql: String,
    rows: Map[String, Map[String, String]],
    key: String = "id",
    sinceMajor: Int = 0,
    note: String = ""
  )

  private val threeShards = """{"number_of_shards": 3, "number_of_replicas": 0}"""

  // -------------------------------------------------------------------------------------------
  // Fixtures
  // -------------------------------------------------------------------------------------------

  private val vIndex = "wdt_v"
  private val sIndex = "wdt_s"
  private val tIndex = "wdt_t"
  private val nIndex = "wdt_n"

  /** `id`, group, the stored `d` (JSON), `v` */
  private val vDocs: Seq[(String, String, String, Int)] = {
    def unit(g: String, prefix: String, ds: String*): Seq[(String, String, String, Int)] =
      ds.zipWithIndex.map { case (d, i) => (s"$prefix${i + 1}", g, s""""$d"""", 1 << i) }
    unit(
      "Y",
      "y",
      "2023-12-31T23:59:59.999Z",
      "2024-01-01T00:00:00.000Z",
      "2024-01-01T00:00:00.001Z",
      "2024-07-01T12:00:00Z",
      "2024-12-31T23:59:59.999Z",
      "2025-01-01T00:00:00Z"
    ) ++ unit(
      "Q",
      "q",
      "2024-03-31T23:59:59.999Z",
      "2024-04-01T00:00:00.000Z",
      "2024-04-01T00:00:00.001Z",
      "2024-05-15T12:00:00Z",
      "2024-06-30T23:59:59.999Z",
      "2024-07-01T00:00:00Z"
    ) ++ unit(
      "M",
      "m",
      "2024-01-31T23:59:59.999Z",
      "2024-02-01T00:00:00.000Z",
      "2024-02-01T00:00:00.001Z",
      "2024-02-15T12:00:00Z",
      "2024-02-29T23:59:59.999Z",
      "2024-03-01T00:00:00Z"
    ) ++ unit(
      "W",
      "w",
      "2020-12-27T23:59:59.999Z",
      "2020-12-28T00:00:00.000Z",
      "2020-12-28T00:00:00.001Z",
      "2021-01-01T12:00:00Z",
      "2021-01-03T23:59:59.999Z",
      "2021-01-04T00:00:00Z"
    ) ++ unit(
      "X",
      "x",
      "2024-12-29T23:59:59.999Z",
      "2024-12-30T00:00:00Z",
      "2025-01-01T00:00:00Z",
      "2025-01-05T23:59:59.999Z",
      "2025-01-06T00:00:00Z"
    ) ++ unit(
      "D",
      "d",
      "2024-03-30T23:59:59.999Z",
      "2024-03-31T00:00:00.000Z",
      "2024-03-31T00:00:00.001Z",
      "2024-03-31T12:00:00Z",
      "2024-03-31T23:59:59.999Z",
      "2024-04-01T00:00:00Z"
    ) ++ unit(
      "H",
      "h",
      "2024-10-27T00:59:59.999Z",
      "2024-10-27T01:00:00.000Z",
      "2024-10-27T01:00:00.001Z",
      "2024-10-27T01:30:00Z",
      "2024-10-27T01:59:59.999Z",
      "2024-10-27T02:00:00Z"
    ) ++ unit(
      "I",
      "i",
      "2024-02-29T23:58:59.999Z",
      "2024-02-29T23:59:00.000Z",
      "2024-02-29T23:59:00.001Z",
      "2024-02-29T23:59:30Z",
      "2024-02-29T23:59:59.999Z",
      "2024-03-01T00:00:00Z"
    ) ++ unit(
      "S",
      "s",
      "2024-06-15T08:30:44.999Z",
      "2024-06-15T08:30:45.000Z",
      "2024-06-15T08:30:45.001Z",
      "2024-06-15T08:30:45.500Z",
      "2024-06-15T08:30:45.999Z",
      "2024-06-15T08:30:46Z"
    ) ++ unit(
      "P",
      "p",
      "1969-12-31T23:59:59.999Z",
      "1969-12-31T00:00:00.000Z",
      "1970-01-01T00:00:00.000Z",
      "1900-03-01T00:00:00.000Z",
      "1900-03-01T12:34:56.789Z",
      "1900-02-28T23:59:59.999Z",
      "1969-12-31T23:59:59.000Z",
      "1969-12-31T23:59:00.001Z"
    ) ++ unit(
      "Z",
      "z",
      "2024-03-31T00:30:00+01:00",
      "2024-03-30T23:15:00Z",
      "2024-03-31T01:00:00-05:00",
      "2024-03-31T06:59:59.999Z",
      "2024-03-31T07:00:00",
      "2024-10-27T02:30:00+02:00",
      "2024-10-27T02:30:00+01:00"
    )
  }

  /** The field kinds: index, `d` mapping (`None`: a declared table), the six `d` values (JSON). */
  private lazy val kinds: Seq[(String, Either[String, String], Seq[String], Int)] = Seq(
    (
      "wdt_dt",
      Right("""{"type":"date"}"""),
      Seq(
        "2024-01-01T00:00:00Z",
        "2024-01-15T10:30:00Z",
        "2024-01-31T23:59:00Z",
        "2024-02-01T00:00:00Z",
        "2024-02-10T08:15:00Z",
        "2024-01-15T00:00:00Z"
      ).map(q),
      0
    ),
    (
      "wdt_df",
      Right("""{"type":"date","format":"yyyy-MM-dd HH:mm"}"""),
      Seq(
        "2024-01-01 00:00",
        "2024-01-15 10:30",
        "2024-01-31 23:59",
        "2024-02-01 00:00",
        "2024-02-10 08:15",
        "2024-01-15 00:00"
      ).map(q),
      0
    ),
    (
      "wdt_em",
      Right("""{"type":"date","format":"epoch_millis"}"""),
      Seq(
        "1704067200000",
        "1705314600000",
        "1706745540000",
        "1706745600000",
        "1707552900000",
        "1705276800000"
      ),
      0
    ),
    // k3 (…59.999999999Z) is asserted in January, the period that holds the nanosecond instant,
    // as Elasticsearch buckets it: the one value not DuckDB's native answer (DuckDB 2.0.1 rounds a
    // TIMESTAMP_NS to the microsecond before `date_trunc`, so k3 lands in February and moves the
    // MONTH and DAY sums); its oracle floors each value to the microsecond instead
    (
      "wdt_dn",
      Right("""{"type":"date_nanos"}"""),
      Seq(
        "2024-01-01T00:00:00.000000500Z",
        "2024-01-15T10:30:00.123456789Z",
        "2024-01-31T23:59:59.999999999Z",
        "2024-02-01T00:00:00.000999999Z",
        "2024-02-10T08:15:00Z",
        "2024-01-15T00:00:00Z"
      ).map(q),
      7
    ),
    (
      "wdt_cd",
      Left("CREATE TABLE wdt_cd (id KEYWORD, v INT, d DATE)"),
      Seq(
        "2024-01-01",
        "2024-01-15",
        "2024-01-31",
        "2024-02-01",
        "2024-02-10",
        "2024-01-15"
      ).map(q),
      0
    ),
    (
      "wdt_ct",
      Left("CREATE TABLE wdt_ct (id KEYWORD, v INT, d TIMESTAMP)"),
      Seq(
        "2024-01-01T00:00:00Z",
        "2024-01-15T10:30:00Z",
        "2024-01-31T23:59:00Z",
        "2024-02-01T00:00:00Z",
        "2024-02-10T08:15:00Z",
        "2024-01-15T00:00:00Z"
      ).map(q),
      0
    )
  )

  private def q(text: String): String = s""""$text""""

  private val sDocs: Seq[(String, String, String, Int)] = Seq(
    ("e1", "a", "2024-01-01T00:00:00Z", 1),
    ("e2", "a", "2024-01-15", 2),
    ("e3", "b", "2024-01-20T10:00:00Z", 4),
    ("e4", "a", "2024-02-01", 8),
    ("e5", "b", "2024-02-10T23:59:59.999Z", 16),
    ("e6", "b", "2024-02-29", 32)
  )

  /** The T0-3 documents (TF-2a's before-state, measured): two at the January start, two off it, two
    * at the February start, one off it, one whose local day (+01:00) is not its UTC day.
    */
  private val tDocs: Seq[(String, String, Int)] = Seq(
    ("t01", "2024-01-01", 1),
    ("t02", "2024-01-01T00:00:00Z", 2),
    ("t03", "2024-01-15", 4),
    ("t04", "2024-01-15T10:30:00Z", 8),
    ("t05", "2024-02-01", 16),
    ("t06", "2024-02-01T00:00:00.000Z", 32),
    ("t07", "2024-02-10", 64),
    ("t08", "2024-01-01T00:00:00+01:00", 128)
  )

  /** `id`, group, the `d` entry of the source (none: no `d`), `v` */
  private val nDocs: Seq[(String, String, Option[String], Int)] = Seq(
    ("n1", "n", Some("\"2024-01-10\""), 1),
    ("n2", "n", Some("\"2024-01-20\""), 2),
    ("n3", "n", Some("null"), 4),
    ("n4", "n", None, 8),
    ("n5", "mv", Some("""["2024-01-05","2024-02-05"]"""), 16)
  )

  private val writeTargets = Seq("wdt_w_ctas", "wdt_w_ins")

  private def kindIndices: Seq[String] = kinds.collect {
    case (index, _, _, since) if major >= since => index
  }

  private def indices: Seq[String] =
    Seq(vIndex, sIndex, tIndex, nIndex) ++ kindIndices ++ writeTargets

  private def drop(index: String): Unit = {
    Try(Await.result(client.run(s"DROP TABLE IF EXISTS $index"), 60.seconds))
    Try(client.deleteIndex(index))
  }

  private def load(index: String, mapping: Option[String], docs: Seq[(String, String)]): Unit = {
    mapping.foreach { m =>
      client.createIndex(index, settings = threeShards).get shouldBe true
      client.setMapping(index, m).get shouldBe true
    }
    docs.foreach { case (id, source) =>
      client.index(index, id, source) match {
        case ElasticSuccess(true) =>
        case other                => fail(s"indexing $id into $index: $other")
      }
    }
    client.refresh(index)
    ()
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    indices.foreach(drop)
    load(
      vIndex,
      Some(
        """{"properties":{"id":{"type":"keyword"},"g":{"type":"keyword"},"d":{"type":"date"},""" +
        """"v":{"type":"integer"}}}"""
      ),
      vDocs.map { case (id, g, d, v) => id -> s"""{"id":"$id","g":"$g","d":$d,"v":$v}""" }
    )
    kinds.filter(k => major >= k._4).foreach { case (index, create, values, _) =>
      create match {
        case Left(ddl) => runOk(ddl)
        case Right(_)  =>
      }
      load(
        index,
        create.toOption
          .map(d => s"""{"properties":{"id":{"type":"keyword"},"d":$d,"v":{"type":"integer"}}}"""),
        values.zipWithIndex.map { case (d, i) =>
          s"k${i + 1}" -> s"""{"id":"k${i + 1}","d":$d,"v":${1 << i}}"""
        }
      )
    }
    load(
      sIndex,
      Some(
        """{"properties":{"id":{"type":"keyword"},"pz":{"type":"keyword"},"d":{"type":"date"},""" +
        """"v":{"type":"integer"}}}"""
      ),
      sDocs.map { case (id, pz, d, v) => id -> s"""{"id":"$id","pz":"$pz","d":"$d","v":$v}""" }
    )
    load(
      tIndex,
      Some(
        """{"properties":{"id":{"type":"keyword"},"d":{"type":"date"},"v":{"type":"integer"}}}"""
      ),
      tDocs.map { case (id, d, v) => id -> s"""{"id":"$id","d":"$d","v":$v}""" }
    )
    load(
      nIndex,
      Some(
        """{"properties":{"id":{"type":"keyword"},"g":{"type":"keyword"},"d":{"type":"date"},""" +
        """"v":{"type":"integer"}}}"""
      ),
      nDocs.map { case (id, g, d, v) =>
        id -> (s"""{"id":"$id","g":"$g",""" + d.fold("")(x => s""""d":$x,""") + s""""v":$v}""")
      }
    )
  }

  override def afterAll(): Unit = {
    indices.foreach(drop)
    super.afterAll()
  }

  // -------------------------------------------------------------------------------------------
  // Routes and cells
  // -------------------------------------------------------------------------------------------

  private def runOk(sql: String): QueryResult =
    Await.result(client.run(sql), 60.seconds) match {
      case ElasticSuccess(result) => result
      case ElasticFailure(error)  => fail(s"[$sql] failed: ${error.message}")
    }

  private def rowsOf(result: QueryResult): Seq[ListMap[String, Any]] =
    result match {
      case r: QueryRows       => r.rows
      case r: QueryStructured => r.response.results
      case r: QueryStream     => Await.result(r.stream.map(_._1).runWith(Sink.seq), 60.seconds)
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

  /** A value as its plain text: a number without trailing zeros (`3`, `3.0` and `3L` alike), NULL
    * as `null`.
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

  /** A date-time value's instant, whatever its class. */
  private def instantOf(value: Any): Option[Instant] =
    value match {
      case null | None           => None
      case Some(v)               => instantOf(v)
      case z: ZonedDateTime      => Some(z.toInstant)
      case o: OffsetDateTime     => Some(o.toInstant)
      case l: LocalDateTime      => Some(l.toInstant(ZoneOffset.UTC))
      case d: LocalDate          => Some(d.atStartOfDay(ZoneOffset.UTC).toInstant)
      case i: Instant            => Some(i)
      case t: java.sql.Timestamp => Some(t.toInstant)
      case s: String =>
        Try(OffsetDateTime.parse(s).toInstant)
          .orElse(Try(ZonedDateTime.parse(s).toInstant))
          .orElse(Try(Instant.parse(s)))
          .toOption
      case _ => None
    }

  private def check(cell: Cell, rows: Seq[ListMap[String, Any]], where: String): Unit =
    withClue(
      s"[${cell.id} $where] ${cell.sql}${if (cell.note.isEmpty) "" else s"\n  (${cell.note})"}\n" +
      s"${rows.mkString("\n")}\n"
    ) {
      rows.size shouldBe cell.rows.size
      val keyed = rows.map(row => this.cell(row.getOrElse(cell.key, null)) -> row)
      keyed.map(_._1).distinct.size shouldBe rows.size
      keyed.map(_._1).toSet shouldBe cell.rows.keySet
      keyed.foreach { case (key, row) =>
        cell.rows(key).foreach { case (column, expected) =>
          withClue(s"$key.$column ") {
            val actual = row.getOrElse(column, null)
            if (expected != null && expected.startsWith("@"))
              instantOf(actual) shouldBe Some(Instant.parse(expected.substring(1)))
            else if (expected != null && expected.startsWith("?")) {
              // NULL (the documented limitation) or DuckDB's value; never any other value
              val read = this.cell(actual)
              if (read != null) read shouldBe expected.substring(1)
            } else this.cell(actual) shouldBe expected
          }
        }
        // the join's hidden keys never reach a row
        row.keys.filter(_.startsWith("\u0000")) shouldBe empty
      }
    }

  // -------------------------------------------------------------------------------------------
  // The population: DuckDB's answers at TimeZone = 'UTC'
  // -------------------------------------------------------------------------------------------

  /** `SUM(v)` by row over `rows` (`id -> partition sum`), `v` the row's own bit. */
  private def sums(byId: (String, String)*): Map[String, Map[String, String]] =
    byId.map { case (id, s) => id -> Map("s" -> s) }.toMap

  private def unitCell(g: String, unit: String, expected: Map[String, Map[String, String]]) =
    Cell(
      s"V.$g.$unit",
      s"SELECT id, v, SUM(v) OVER (PARTITION BY DATE_TRUNC(d, $unit)) AS s FROM $vIndex " +
      s"WHERE g = '$g'",
      expected
    )

  /** start − 1 ms alone (1), start … last ms together (2 + 4 + 8 + 16), the next start alone */
  private def edgeSums(prefix: String): Map[String, Map[String, String]] =
    sums(
      s"${prefix}1" -> "1",
      s"${prefix}2" -> "30",
      s"${prefix}3" -> "30",
      s"${prefix}4" -> "30",
      s"${prefix}5" -> "30",
      s"${prefix}6" -> "32"
    )

  private def valueCells: Seq[Cell] = Seq(
    unitCell("Y", "YEAR", edgeSums("y")),
    unitCell("Q", "QUARTER", edgeSums("q")),
    unitCell("M", "MONTH", edgeSums("m")),
    unitCell("W", "WEEK", edgeSums("w")),
    unitCell(
      "X",
      "WEEK",
      sums("x1" -> "1", "x2" -> "14", "x3" -> "14", "x4" -> "14", "x5" -> "16")
    ),
    unitCell("D", "DAY", edgeSums("d")),
    unitCell("H", "HOUR", edgeSums("h")),
    unitCell("I", "MINUTE", edgeSums("i")),
    unitCell("S", "SECOND", edgeSums("s")),
    // before 1970: p1 1969-12-31T23:59:59.999Z, p2 1969-12-31T00:00Z, p3 1970-01-01, p4 1900-03-01,
    // p5 1900-03-01T12:34:56.789Z, p6 1900-02-28T23:59:59.999Z, p7 1969-12-31T23:59:59Z,
    // p8 1969-12-31T23:59:00.001Z
    unitCell(
      "P",
      "YEAR",
      sums(
        "p1" -> "195",
        "p2" -> "195",
        "p3" -> "4",
        "p4" -> "56",
        "p5" -> "56",
        "p6" -> "56",
        "p7" -> "195",
        "p8" -> "195"
      )
    ),
    unitCell(
      "P",
      "QUARTER",
      sums(
        "p1" -> "195",
        "p2" -> "195",
        "p3" -> "4",
        "p4" -> "56",
        "p5" -> "56",
        "p6" -> "56",
        "p7" -> "195",
        "p8" -> "195"
      )
    ),
    unitCell(
      "P",
      "MONTH",
      sums(
        "p1" -> "195",
        "p2" -> "195",
        "p3" -> "4",
        "p4" -> "24",
        "p5" -> "24",
        "p6" -> "32",
        "p7" -> "195",
        "p8" -> "195"
      )
    ),
    // 1969-12-29 (Monday) .. 1970-01-04; 1900-02-26 (Monday) .. 1900-03-04
    unitCell(
      "P",
      "WEEK",
      sums(
        "p1" -> "199",
        "p2" -> "199",
        "p3" -> "199",
        "p4" -> "56",
        "p5" -> "56",
        "p6" -> "56",
        "p7" -> "199",
        "p8" -> "199"
      )
    ),
    unitCell(
      "P",
      "DAY",
      sums(
        "p1" -> "195",
        "p2" -> "195",
        "p3" -> "4",
        "p4" -> "24",
        "p5" -> "24",
        "p6" -> "32",
        "p7" -> "195",
        "p8" -> "195"
      )
    ),
    unitCell(
      "P",
      "HOUR",
      sums(
        "p1" -> "193",
        "p2" -> "2",
        "p3" -> "4",
        "p4" -> "8",
        "p5" -> "16",
        "p6" -> "32",
        "p7" -> "193",
        "p8" -> "193"
      )
    ),
    unitCell(
      "P",
      "MINUTE",
      sums(
        "p1" -> "193",
        "p2" -> "2",
        "p3" -> "4",
        "p4" -> "8",
        "p5" -> "16",
        "p6" -> "32",
        "p7" -> "193",
        "p8" -> "193"
      )
    ),
    unitCell(
      "P",
      "SECOND",
      sums(
        "p1" -> "65",
        "p2" -> "2",
        "p3" -> "4",
        "p4" -> "8",
        "p5" -> "16",
        "p6" -> "32",
        "p7" -> "65",
        "p8" -> "128"
      )
    ),
    // z1 2024-03-30T23:30Z (local 03-31), z2 03-30T23:15Z, z3 03-31T06:00Z (-05:00), z4 06:59:59.999Z,
    // z5 07:00 (no zone: UTC), z6 2024-10-27T00:30Z (+02:00), z7 01:30Z (+01:00)
    unitCell(
      "Z",
      "DAY",
      sums(
        "z1" -> "3",
        "z2" -> "3",
        "z3" -> "28",
        "z4" -> "28",
        "z5" -> "28",
        "z6" -> "96",
        "z7" -> "96"
      )
    ),
    unitCell(
      "Z",
      "HOUR",
      sums(
        "z1" -> "3",
        "z2" -> "3",
        "z3" -> "12",
        "z4" -> "12",
        "z5" -> "16",
        "z6" -> "32",
        "z7" -> "64"
      )
    ),
    unitCell(
      "Z",
      "MONTH",
      sums(
        "z1" -> "31",
        "z2" -> "31",
        "z3" -> "31",
        "z4" -> "31",
        "z5" -> "31",
        "z6" -> "96",
        "z7" -> "96"
      )
    )
  )

  /** Every kind holds the same six instants (k1 2024-01-01, k2 01-15T10:30, k3 01-31T23:59, k4
    * 02-01, k5 02-10T08:15, k6 01-15): January = k1 + k2 + k3 + k6, February = k4 + k5.
    */
  private def kindCells: Seq[Cell] =
    kinds.flatMap { case (index, _, _, since) =>
      Seq(
        Cell(
          s"K.$index.MONTH",
          s"SELECT id, v, SUM(v) OVER (PARTITION BY DATE_TRUNC(d, MONTH)) AS s FROM $index",
          sums("k1" -> "39", "k2" -> "39", "k3" -> "39", "k4" -> "24", "k5" -> "24", "k6" -> "39"),
          sinceMajor = since
        ),
        Cell(
          s"K.$index.DAY",
          s"SELECT id, v, SUM(v) OVER (PARTITION BY DATE_TRUNC(d, DAY)) AS s FROM $index",
          sums("k1" -> "1", "k2" -> "34", "k3" -> "4", "k4" -> "8", "k5" -> "16", "k6" -> "34"),
          sinceMajor = since
        )
      )
    }

  private val month = "DATE_TRUNC(d, MONTH)"

  /** e1..e3 January (1 + 2 + 4), e4..e6 February (8 + 16 + 32); pz a = e1, e2, e4 */
  private def byMonth(column: String = "s"): Map[String, Map[String, String]] =
    Map(
      "e1" -> Map(column -> "7", "v" -> "1"),
      "e2" -> Map(column -> "7", "v" -> "2"),
      "e3" -> Map(column -> "7", "v" -> "4"),
      "e4" -> Map(column -> "56", "v" -> "8"),
      "e5" -> Map(column -> "56", "v" -> "16"),
      "e6" -> Map(column -> "56", "v" -> "32")
    )

  private val byPzMonth: Map[String, String] =
    Map("e1" -> "3", "e2" -> "3", "e3" -> "4", "e4" -> "8", "e5" -> "48", "e6" -> "48")

  private val byPz: Map[String, String] =
    Map("e1" -> "11", "e2" -> "11", "e3" -> "52", "e4" -> "11", "e5" -> "52", "e6" -> "52")

  private def merged(
    columns: (String, Map[String, String])*
  ): Map[String, Map[String, String]] =
    columns
      .flatMap { case (column, byId) => byId.map { case (id, v) => (id, column, v) } }
      .groupBy(_._1)
      .map { case (id, cells) => id -> cells.map(c => c._2 -> c._3).toMap }

  private val januaryStart = "@2024-01-01T00:00:00Z"
  private val februaryStart = "@2024-02-01T00:00:00Z"

  private val sIds: Seq[String] = sDocs.map(_._1)

  /** Each `wdt_s` row's `d` as DuckDB returns it (the stored instant at UTC), and its month. */
  private val sInstants: Seq[String] = Seq(
    "@2024-01-01T00:00:00Z",
    "@2024-01-15T00:00:00Z",
    "@2024-01-20T10:00:00Z",
    "@2024-02-01T00:00:00Z",
    "@2024-02-10T23:59:59.999Z",
    "@2024-02-29T00:00:00Z"
  )

  private val sMonths: Seq[String] = Seq.fill(3)(januaryStart) ++ Seq.fill(3)(februaryStart)

  private def shapeCells: Seq[Cell] = Seq(
    // the selected `d` beside the covered level reads its own instant, as without the window
    Cell(
      "E.sel",
      s"SELECT id, d, v, SUM(v) OVER (PARTITION BY $month) AS s FROM $sIndex",
      withInstantsOf(sIds)(byMonth(), "d" -> sInstants)
    ),
    Cell("E.uns", s"SELECT id, v, SUM(v) OVER (PARTITION BY $month) AS s FROM $sIndex", byMonth()),
    Cell("E.star", s"SELECT *, SUM(v) OVER (PARTITION BY $month) AS s FROM $sIndex", byMonth()),
    Cell(
      "E.alias",
      s"SELECT id, d AS x, v, SUM(v) OVER (PARTITION BY $month) AS s FROM $sIndex",
      withInstantsOf(sIds)(byMonth(), "x" -> sInstants)
    ),
    // the truncation selected under its column's name (the item takes `d`'s name): `d` reads the
    // month's start, the window the month
    Cell(
      "E.aliasd",
      s"SELECT id, $month AS d, v, SUM(v) OVER (PARTITION BY $month) AS s FROM $sIndex",
      withInstantsOf(sIds)(byMonth(), "d" -> sMonths)
    ),
    Cell(
      "E.comp",
      s"SELECT UPPER(id) AS u, SUM(v) OVER (PARTITION BY $month) AS s FROM $sIndex",
      Map(
        "E1" -> Map("s" -> "7"),
        "E2" -> Map("s" -> "7"),
        "E3" -> Map("s" -> "7"),
        "E4" -> Map("s" -> "56"),
        "E5" -> Map("s" -> "56"),
        "E6" -> Map("s" -> "56")
      ),
      key = "u"
    ),
    Cell(
      "E.two",
      s"SELECT id, SUM(v) OVER (PARTITION BY $month) AS s, SUM(v) OVER (PARTITION BY pz) AS sp " +
      s"FROM $sIndex",
      merged("s" -> byMonth().map { case (id, m) => id -> m("s") }, "sp" -> byPz)
    ),
    Cell(
      "E.pair",
      s"SELECT id, SUM(v) OVER (PARTITION BY pz, $month) AS s FROM $sIndex",
      merged("s" -> byPzMonth)
    ),
    Cell(
      "E.pairr",
      s"SELECT id, SUM(v) OVER (PARTITION BY $month, pz) AS s FROM $sIndex",
      merged("s" -> byPzMonth)
    ),
    Cell(
      "E.prefix",
      s"SELECT id, SUM(v) OVER (PARTITION BY pz) AS sp, SUM(v) OVER (PARTITION BY pz, $month) AS s " +
      s"FROM $sIndex",
      merged("sp" -> byPz, "s" -> byPzMonth)
    ),
    Cell(
      "E.prefix2",
      s"SELECT id, SUM(v) OVER (PARTITION BY $month) AS s, " +
      s"SUM(v) OVER (PARTITION BY $month, pz) AS s2 FROM $sIndex",
      merged("s" -> byMonth().map { case (id, m) => id -> m("s") }, "s2" -> byPzMonth)
    ),
    Cell(
      "E.rank",
      s"SELECT id, ROW_NUMBER() OVER (PARTITION BY $month ORDER BY id) AS rn FROM $sIndex",
      merged(
        "rn" -> Map("e1" -> "1", "e2" -> "2", "e3" -> "3", "e4" -> "1", "e5" -> "2", "e6" -> "3")
      )
    ),
    // A-2 q1: the truncation selected under an alias beside its window
    Cell(
      "E.q1",
      s"SELECT id, $month AS m, COUNT(*) OVER (PARTITION BY $month) AS c FROM $sIndex",
      withInstantsOf(sIds)(
        merged(
          "c" -> Map("e1" -> "3", "e2" -> "3", "e3" -> "3", "e4" -> "3", "e5" -> "3", "e6" -> "3")
        ),
        "m" -> sMonths
      )
    ),
    // A-2 q2: unaliased, the window listed first; its `__c3` column is not this story's (its
    // computed alias is numbered without the window item in the base request)
    Cell(
      "E.q2",
      s"SELECT id, COUNT(*) OVER (PARTITION BY $month) AS c, $month FROM $sIndex",
      merged(
        "c" -> Map("e1" -> "3", "e2" -> "3", "e3" -> "3", "e4" -> "3", "e5" -> "3", "e6" -> "3")
      )
    )
  )

  /** t01..t04 January (1 + 2 + 4 + 8), t05..t07 February (16 + 32 + 64), t08 December 2023 */
  private def baselineCells: Seq[Cell] = Seq(
    // AC2: RIGHT at 0.25.0 on the period-start rows (t01, t02, t05, t06), RIGHT now on every row;
    // the selected `d` reads its own instant
    Cell(
      "T.h1",
      s"SELECT id, d, v, SUM(v) OVER (PARTITION BY $month) AS s FROM $tIndex",
      withInstants(
        sums(
          "t01" -> "15",
          "t02" -> "15",
          "t03" -> "15",
          "t04" -> "15",
          "t05" -> "112",
          "t06" -> "112",
          "t07" -> "112",
          "t08" -> "128"
        ),
        "d" -> tInstants
      )
    ),
    // AC2: DAY over the date-only values RIGHT at 0.25.0 (t01, t02, t03, t05, t06, t07)
    Cell(
      "T.h2",
      s"SELECT id, d, v, SUM(v) OVER (PARTITION BY DATE_TRUNC(d, DAY)) AS s FROM $tIndex",
      withInstants(
        sums(
          "t01" -> "3",
          "t02" -> "3",
          "t03" -> "12",
          "t04" -> "12",
          "t05" -> "48",
          "t06" -> "48",
          "t07" -> "64",
          "t08" -> "128"
        ),
        "d" -> tInstants
      )
    ),
    // a computed-only base
    Cell(
      "T.h4",
      s"SELECT UPPER(id) AS u, COUNT(*) OVER (PARTITION BY $month) AS c FROM $tIndex",
      Map(
        "T01" -> Map("c" -> "4"),
        "T02" -> Map("c" -> "4"),
        "T03" -> Map("c" -> "4"),
        "T04" -> Map("c" -> "4"),
        "T05" -> Map("c" -> "3"),
        "T06" -> Map("c" -> "3"),
        "T07" -> Map("c" -> "3"),
        "T08" -> Map("c" -> "1")
      ),
      key = "u"
    ),
    // AC3: DuckDB binds `d` in `date_trunc('month', d)` to the column, never the alias (T0-2)
    Cell(
      "T.s4",
      s"SELECT UPPER(id) AS d, COUNT(*) OVER (PARTITION BY $month) AS c FROM $tIndex",
      Map(
        "T01" -> Map("c" -> "4"),
        "T02" -> Map("c" -> "4"),
        "T03" -> Map("c" -> "4"),
        "T04" -> Map("c" -> "4"),
        "T05" -> Map("c" -> "3"),
        "T06" -> Map("c" -> "3"),
        "T07" -> Map("c" -> "3"),
        "T08" -> Map("c" -> "1")
      ),
      key = "d"
    ),
    // A-1: each truncation selected under its own name, so each level takes it. In two windows,
    // the window aggregation keeps one root per column, the first window's: the first window is
    // answered on every row, the second reads NULL (DuckDB's value is asserted as `?`, a wrong
    // value fails), documented
    Cell(
      "T.s1w",
      s"SELECT id, $month AS m, DATE_TRUNC(d, YEAR) AS y, COUNT(*) OVER (PARTITION BY $month) AS cm, " +
      s"COUNT(*) OVER (PARTITION BY DATE_TRUNC(d, YEAR)) AS cy FROM $tIndex",
      withInstants(limited(byT(cm = true, cy = true), "cy"), "m" -> tMonths, "y" -> tYears),
      note = secondWindow
    ),
    Cell(
      "T.s1c",
      s"SELECT id, $month, DATE_TRUNC(d, YEAR), COUNT(*) OVER (PARTITION BY $month) AS cm, " +
      s"COUNT(*) OVER (PARTITION BY DATE_TRUNC(d, YEAR)) AS cy FROM $tIndex",
      limited(byT(cm = true, cy = true), "cy"),
      note = secondWindow
    ),
    Cell(
      "T.s2w",
      s"SELECT id, d, $month AS m, COUNT(*) OVER (PARTITION BY d) AS cd, " +
      s"COUNT(*) OVER (PARTITION BY $month) AS cm FROM $tIndex",
      withInstants(limited(byT(cm = true, cd = true), "cm"), "m" -> tMonths),
      note = secondWindow
    ),
    // the reverse order, the truncation's window first: MONTH's answered on every row, `d`'s
    // second (NULL), with `d` not selected, then selected (reading its own instant)
    Cell(
      "T.s2r",
      s"SELECT id, $month AS m, COUNT(*) OVER (PARTITION BY $month) AS cm, " +
      s"COUNT(*) OVER (PARTITION BY d) AS cd FROM $tIndex",
      withInstants(limited(byT(cm = true, cd = true), "cd"), "m" -> tMonths),
      note = secondWindow
    ),
    Cell(
      "T.s2rd",
      s"SELECT id, d, $month AS m, COUNT(*) OVER (PARTITION BY $month) AS cm, " +
      s"COUNT(*) OVER (PARTITION BY d) AS cd FROM $tIndex",
      withInstants(limited(byT(cm = true, cd = true), "cd"), "d" -> tInstants, "m" -> tMonths),
      note = secondWindow
    ),
    // MONTH's truncation alone selected (under an alias), YEAR's not: MONTH's window answered on
    // every row, YEAR's second (NULL), with `d` not selected, then selected
    Cell(
      "T.s1m",
      s"SELECT id, $month AS m, COUNT(*) OVER (PARTITION BY $month) AS cm, " +
      s"COUNT(*) OVER (PARTITION BY DATE_TRUNC(d, YEAR)) AS cy FROM $tIndex",
      withInstants(limited(byT(cm = true, cy = true), "cy"), "m" -> tMonths),
      note = secondWindow
    ),
    Cell(
      "T.s1md",
      s"SELECT id, d, $month AS m, COUNT(*) OVER (PARTITION BY $month) AS cm, " +
      s"COUNT(*) OVER (PARTITION BY DATE_TRUNC(d, YEAR)) AS cy FROM $tIndex",
      withInstants(limited(byT(cm = true, cy = true), "cy"), "d" -> tInstants, "m" -> tMonths),
      note = secondWindow
    ),
    // one window: both levels in the window aggregation, every row answered
    Cell(
      "T.s3w",
      s"SELECT id, d, $month AS m, COUNT(*) OVER (PARTITION BY d, $month) AS c FROM $tIndex",
      withInstants(
        Map(
          "t01" -> Map("c" -> "2"),
          "t02" -> Map("c" -> "2"),
          "t03" -> Map("c" -> "1"),
          "t04" -> Map("c" -> "1"),
          "t05" -> Map("c" -> "2"),
          "t06" -> Map("c" -> "2"),
          "t07" -> Map("c" -> "1"),
          "t08" -> Map("c" -> "1")
        ),
        "m" -> tMonths
      )
    ),
    // A-1's residual (two keys under the name `d`: uncovered, as TF-2a reads them): its RIGHT
    // cells stay RIGHT, its NULL cells NULL; a period-start row of `cy` answers `cm`'s count
    // (DuckDB 7), not asserted: documented in known_limitations.md
    Cell(
      "T.s1",
      s"SELECT id, d, COUNT(*) OVER (PARTITION BY $month) AS cm, " +
      s"COUNT(*) OVER (PARTITION BY DATE_TRUNC(d, YEAR)) AS cy FROM $tIndex",
      Map(
        "t01" -> Map("cm" -> "4"),
        "t02" -> Map("cm" -> "4"),
        "t03" -> Map("cm" -> "?4", "cy" -> "?7"),
        "t04" -> Map("cm" -> "?4", "cy" -> "?7"),
        "t05" -> Map("cm" -> "3"),
        "t06" -> Map("cm" -> "3"),
        "t07" -> Map("cm" -> "?3", "cy" -> "?7"),
        "t08" -> Map("cm" -> "?1", "cy" -> "?1")
      ),
      note = "A-1 residual: off-start rows read NULL; cy on t01, t02, t05, t06 answers cm's " +
        "count (DuckDB 7), documented, not asserted"
    ),
    // `cm` answers `cd`'s count on every row (DuckDB 4, 4, 4, 4, 3, 3, 3, 1), not asserted
    Cell(
      "T.s2",
      s"SELECT id, d, COUNT(*) OVER (PARTITION BY d) AS cd, " +
      s"COUNT(*) OVER (PARTITION BY $month) AS cm FROM $tIndex",
      byT(cd = true),
      note = "A-1 residual: cm answers cd's count, documented"
    ),
    Cell(
      "T.s3",
      s"SELECT id, d, COUNT(*) OVER (PARTITION BY d, $month) AS c FROM $tIndex",
      Map(
        "t01" -> Map("c" -> "2"),
        "t02" -> Map("c" -> "2"),
        "t03" -> Map("c" -> "?1"),
        "t04" -> Map("c" -> "?1"),
        "t05" -> Map("c" -> "2"),
        "t06" -> Map("c" -> "2"),
        "t07" -> Map("c" -> "?1"),
        "t08" -> Map("c" -> "?1")
      ),
      note = "A-1 residual: off-start rows read NULL, documented"
    )
  )

  /** The T0-3 counts: by month (t08 alone in December 2023), by year (t08 alone in 2023), by `d`
    * (t01 = t02 and t05 = t06 to the millisecond).
    */
  private def byT(
    cm: Boolean = false,
    cy: Boolean = false,
    cd: Boolean = false
  ): Map[String, Map[String, String]] = {
    val m = Seq("4", "4", "4", "4", "3", "3", "3", "1")
    val y = Seq("7", "7", "7", "7", "7", "7", "7", "1")
    val d = Seq("2", "2", "1", "1", "2", "2", "1", "1")
    tDocs
      .map(_._1)
      .zipWithIndex
      .map { case (id, i) =>
        id -> (
          (if (cm) Map("cm" -> m(i)) else Map.empty[String, String]) ++
          (if (cy) Map("cy" -> y(i)) else Map.empty[String, String]) ++
          (if (cd) Map("cd" -> d(i)) else Map.empty[String, String])
        )
      }
      .toMap
  }

  private val secondWindow =
    "two windows over one column: the window aggregation keeps the first window's root " +
    "(BucketTree.fromBuckets, one root per column), so the second window reads NULL, documented"

  /** `column`'s values as a documented limitation (`?<value>`: NULL or DuckDB's value). */
  private def limited(
    rows: Map[String, Map[String, String]],
    column: String
  ): Map[String, Map[String, String]] =
    rows.map { case (id, cells) =>
      id -> cells.map { case (c, v) => c -> (if (c == column) s"?$v" else v) }
    }

  /** Each `wdt_t` row's month and year start (t08 is 2023-12-31T23:00:00Z). */
  private val tMonths: Seq[String] =
    Seq.fill(4)(januaryStart) ++ Seq.fill(3)(februaryStart) :+ "@2023-12-01T00:00:00Z"

  private val tYears: Seq[String] = Seq.fill(7)(januaryStart) :+ "@2023-01-01T00:00:00Z"

  /** Each `wdt_t` row's `d` as DuckDB returns it: the stored instant at UTC (t08 stored at +01:00).
    */
  private val tInstants: Seq[String] = Seq(
    "@2024-01-01T00:00:00Z",
    "@2024-01-01T00:00:00Z",
    "@2024-01-15T00:00:00Z",
    "@2024-01-15T10:30:00Z",
    "@2024-02-01T00:00:00Z",
    "@2024-02-01T00:00:00Z",
    "@2024-02-10T00:00:00Z",
    "@2023-12-31T23:00:00Z"
  )

  /** `rows` with each column's value per `wdt_t` row (`values` in the order of `tDocs`). */
  private def withInstants(
    rows: Map[String, Map[String, String]],
    columns: (String, Seq[String])*
  ): Map[String, Map[String, String]] = withInstantsOf(tDocs.map(_._1))(rows, columns: _*)

  /** `rows` with each column's value per row, `values` in the order of `ids`. */
  private def withInstantsOf(ids: Seq[String])(
    rows: Map[String, Map[String, String]],
    columns: (String, Seq[String])*
  ): Map[String, Map[String, String]] =
    rows.map { case (id, cells) =>
      id -> (cells ++ columns.map { case (column, values) => column -> values(ids.indexOf(id)) })
    }

  private def nullCells: Seq[Cell] = Seq(
    Cell(
      "N.null",
      s"SELECT id, v, SUM(v) OVER (PARTITION BY $month) AS s FROM $nIndex WHERE g = 'n'",
      sums("n1" -> "3", "n2" -> "3", "n3" -> "12", "n4" -> "12"),
      note = "TF-2c: a NULL (n3) and a missing (n4) d share the NULL partition, DuckDB's 12"
    ),
    Cell(
      "N.mv",
      s"SELECT id, v, SUM(v) OVER (PARTITION BY $month) AS s FROM $nIndex WHERE g = 'mv'",
      sums("n5" -> null),
      note = "no SQL counterpart: a multi-valued d reads no key (TF-2a), so no partition"
    )
  )

  private def cells: Seq[Cell] =
    (valueCells ++ kindCells ++ shapeCells ++ baselineCells ++ nullCells)
      .filter(c => major >= c.sinceMajor)

  cells.foreach { c =>
    routes.foreach { route =>
      s"window cell ${c.id}" should s"join each row to its period as DuckDB does on $route" in {
        check(c, rowsOn(route, c.sql), route)
      }
    }
  }

  // -------------------------------------------------------------------------------------------
  // Writes: CREATE TABLE … AS SELECT and INSERT INTO … AS SELECT store the query's window values
  // -------------------------------------------------------------------------------------------

  private val written =
    s"SELECT id, v, SUM(v) OVER (PARTITION BY $month) AS s FROM $sIndex"

  "CREATE TABLE … AS SELECT over a DATE_TRUNC window" should "store each row's period value" in {
    val target = "wdt_w_ctas"
    drop(target)
    runOk(s"CREATE TABLE $target AS $written")
    client.refresh(target)
    check(
      Cell("W.ctas", s"SELECT id, v, s FROM $target", byMonth()),
      rowsOn("scroll", s"SELECT id, v, s FROM $target"),
      "stored"
    )
  }

  "INSERT INTO … AS SELECT over a DATE_TRUNC window" should "store each row's period value" in {
    val target = "wdt_w_ins"
    drop(target)
    runOk(s"CREATE TABLE $target (id KEYWORD, v INT, s BIGINT, PRIMARY KEY (id))")
    runOk(s"INSERT INTO $target (id, v, s) AS $written")
    client.refresh(target)
    check(
      Cell("W.ins", s"SELECT id, v, s FROM $target", byMonth()),
      rowsOn("scroll", s"SELECT id, v, s FROM $target"),
      "stored"
    )
  }
}
