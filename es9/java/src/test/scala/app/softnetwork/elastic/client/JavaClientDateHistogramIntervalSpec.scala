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

import app.softnetwork.elastic.client.java.JavaClientApi
import app.softnetwork.elastic.sql.query.{Bucket, SelectStatement, SingleSearch}
import app.softnetwork.elastic.sql.time.TimeUnit
import co.elastic.clients.elasticsearch._types.aggregations.{Aggregation, CalendarInterval}
import co.elastic.clients.elasticsearch.core.SearchRequest
import co.elastic.clients.elasticsearch.core.search.SearchRequestBody
import co.elastic.clients.json.JsonpUtils
import co.elastic.clients.json.jackson.JacksonJsonpMapper
import com.typesafe.config.{Config, ConfigFactory}
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import _root_.java.io.StringReader
import _root_.java.util.{Map => JMap}
import scala.jdk.CollectionConverters._

/** Story TF-2f -- a `DATE_TRUNC` GROUP BY level reaches Elasticsearch with its own unit through the
  * ES 8 / ES 9 Java client.
  *
  * The client does not send the body the bridge renders: it parses it (`withJson`) into its typed
  * request, then serialises that. `CalendarInterval`'s deserializer looks its names and aliases up
  * case-insensitively, and `Month`'s alias `1M` overwrites `Minute`'s `1m` in that table: a MINUTE
  * level rendered as `"1m"` reached Elasticsearch as `"month"` -- month groups keyed at the month
  * start, with HTTP 200. A test reading the rendered JSON alone cannot see it; these parse the body
  * the client receives (`singleSearchToJsonQuery`, what `executeSingleSearch` passes to `withJson`)
  * through the builders the client parses it with, and read what it then sends.
  *
  * No Docker: `ElasticClientCompanion` builds the underlying client lazily and `apply()` is never
  * called, so nothing here touches the network. The ES 8 twin differs by its msearch body only
  * (`MultisearchBody` there, `SearchRequestBody` here: each the builder its client uses).
  */
class JavaClientDateHistogramIntervalSpec extends AnyWordSpec with Matchers {

  private val client: JavaClientApi = new JavaClientApi {
    override def config: Config = ConfigFactory.load()
  }

  implicit private val timestamp: Long = 1767139200000L // 2025-12-31T00:00:00Z

  /** The mapper the client's transport serialises a request with (`JavaClientCompanion`). */
  private val transportMapper = new JacksonJsonpMapper()

  /** Every unit the bridge emits a `date_histogram` for, and the interval Elasticsearch must get.
    */
  private val units: Seq[(TimeUnit, CalendarInterval)] = Seq(
    TimeUnit.SECONDS  -> CalendarInterval.Second,
    TimeUnit.MINUTES  -> CalendarInterval.Minute,
    TimeUnit.HOURS    -> CalendarInterval.Hour,
    TimeUnit.DAYS     -> CalendarInterval.Day,
    TimeUnit.WEEKS    -> CalendarInterval.Week,
    TimeUnit.MONTHS   -> CalendarInterval.Month,
    TimeUnit.QUARTERS -> CalendarInterval.Quarter,
    TimeUnit.YEARS    -> CalendarInterval.Year
  )

  /** The AC1 statement: ordered by its key, or not (the two field arms of the bridge). */
  private def statement(unit: TimeUnit, ordered: Boolean): String =
    s"SELECT DATE_TRUNC(d, ${unit.sql}) AS m, COUNT(*) AS c FROM t " +
    s"GROUP BY DATE_TRUNC(d, ${unit.sql})" + (if (ordered) " ORDER BY m" else "")

  /** What the client hands to `withJson`. */
  private def body(sql: String): String =
    SelectStatement(sql).statement match {
      case Some(s: SingleSearch) => client.singleSearchToJsonQuery(s)
      case other                 => fail(s"Not a single search: $other")
    }

  /** The single-search door (search, async search, scroll / PIT pages): the request it builds. */
  private def searchRequest(json: String): SearchRequest =
    new SearchRequest.Builder()
      .index(Seq("t").asJava)
      .withJson(new StringReader(json))
      .build()

  /** Each door the client parses a search body through, with the aggregations it parses. */
  private val doors: Seq[(String, String => JMap[String, Aggregation])] = Seq(
    ("search", (json: String) => searchRequest(json).aggregations()),
    (
      "msearch",
      (json: String) =>
        new SearchRequestBody.Builder().withJson(new StringReader(json)).build().aggregations()
    )
  )

  /** The calendar interval of every `date_histogram` in the parsed aggregation tree. */
  private def calendarIntervalsOf(aggs: JMap[String, Aggregation]): Seq[CalendarInterval] =
    aggs.asScala.values.toSeq.flatMap { agg =>
      val own =
        if (agg.isDateHistogram) Seq(agg.dateHistogram().calendarInterval()) else Seq.empty
      own ++ calendarIntervalsOf(agg.aggregations())
    }

  /** The body the client then sends to Elasticsearch. */
  private def sent(json: String): String =
    JsonpUtils.toJsonString(searchRequest(json), transportMapper)

  "the ES 8/9 client" should {

    "send a MINUTE GROUP BY level as a minute interval, never a month one" in {
      val json = body(statement(TimeUnit.MINUTES, ordered = true))
      doors.foreach { case (door, parse) =>
        withClue(s"[$door] $json\n") {
          calendarIntervalsOf(parse(json)) shouldBe Seq(CalendarInterval.Minute)
        }
      }
      withClue(s"$json\n") {
        sent(json) should include(""""calendar_interval":"minute"""")
      }
    }

    "send every DATE_TRUNC unit as that unit, ordered or not, through every door" in {
      // the population is the bridge's own: every unit a level is a date_histogram for
      units.map(_._1).toSet shouldBe Bucket.DateHistogramUnits
      val parsed = for {
        (unit, expected) <- units
        ordered          <- Seq(true, false)
        sql = statement(unit, ordered)
        json = body(sql)
        (door, parse) <- doors
        found = calendarIntervalsOf(parse(json))
        if found != Seq(expected)
      } yield s"[$door] $sql: expected $expected, got $found in $json"
      val wire = for {
        (unit, expected) <- units
        sql = statement(unit, ordered = true)
        request = sent(body(sql))
        if !request.contains(s""""calendar_interval":"${expected.jsonValue}"""")
      } yield s"[sent] $sql: $request"
      val wrong = parsed ++ wire
      withClue(s"${wrong.size} wrong:\n${wrong.mkString("\n")}\n") { wrong shouldBe empty }
    }
  }
}
