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

import app.softnetwork.elastic.client.AggregateReading.TruncatedInstantKey
import app.softnetwork.elastic.sql.time.TimeUnit
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.{BooleanNode, LongNode, NullNode, TextNode}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.{DayOfWeek, Instant, ZoneOffset}
import java.time.temporal.{ChronoUnit, TemporalAdjusters}

/** TF-2e (H1) -- the key of a `date_histogram` partition level a window join covers
  * (`AggregateReading.TruncatedInstantKey`): the first instant of the value's period at UTC, the
  * floor both sides of the join read the level with. Its arithmetic against an independent
  * `java.time` reference, per unit, over random instants before and after 1970; its reading of a
  * bucket key and of an `epoch_millis` doc value. Network-free.
  */
class TruncatedInstantKeySpec extends AnyFlatSpec with Matchers {

  private val units: Seq[TimeUnit] = Seq(
    TimeUnit.YEARS,
    TimeUnit.QUARTERS,
    TimeUnit.MONTHS,
    TimeUnit.WEEKS,
    TimeUnit.DAYS,
    TimeUnit.HOURS,
    TimeUnit.MINUTES,
    TimeUnit.SECONDS
  )

  private val dayMillis = 86400000L

  /** The period start by `java.time` alone: the UTC date-time truncated to the unit, a week to its
    * Monday, a month, quarter or year to its first day.
    */
  private def reference(unit: TimeUnit, millis: Long): Long = {
    val at = Instant.ofEpochMilli(millis).atZone(ZoneOffset.UTC)
    val day = at.truncatedTo(ChronoUnit.DAYS)
    val start = unit match {
      case TimeUnit.SECONDS  => at.truncatedTo(ChronoUnit.SECONDS)
      case TimeUnit.MINUTES  => at.truncatedTo(ChronoUnit.MINUTES)
      case TimeUnit.HOURS    => at.truncatedTo(ChronoUnit.HOURS)
      case TimeUnit.DAYS     => day
      case TimeUnit.WEEKS    => day.`with`(TemporalAdjusters.previousOrSame(DayOfWeek.MONDAY))
      case TimeUnit.MONTHS   => day.withDayOfMonth(1)
      case TimeUnit.QUARTERS => day.withDayOfMonth(1).withMonth((at.getMonthValue - 1) / 3 * 3 + 1)
      case TimeUnit.YEARS    => day.withDayOfYear(1)
    }
    start.toInstant.toEpochMilli
  }

  /** Year 0001 to year 9999 (what Elasticsearch's `date` holds), 1970 included. */
  private val minMillis = -62135596800000L
  private val maxMillis = 253402300799999L

  private def randomMillis(seed: Long, n: Int): Seq[Long] = {
    val random = new scala.util.Random(seed)
    Seq.fill(n)(minMillis + (random.nextDouble() * (maxMillis - minMillis).toDouble).toLong)
  }

  /** Each unit's boundary population: around 1970-01-01, a pre-1970 date, a leap day, the edges of
    * a quarter, an ISO week across a year end, the EU DST switch days (no zone: they must not
    * matter).
    */
  private val edges: Seq[Long] = {
    val instants = Seq(
      "1970-01-01T00:00:00Z",
      "1969-12-31T23:59:59.999Z",
      "1969-12-29T00:00:00Z",
      "1900-03-01T00:00:00Z",
      "1900-02-28T23:59:59.999Z",
      "2024-02-29T12:00:00Z",
      "2024-03-31T23:59:59.999Z",
      "2024-04-01T00:00:00Z",
      "2020-12-28T00:00:00Z",
      "2021-01-03T23:59:59.999Z",
      "2021-01-04T00:00:00Z",
      "2024-12-30T00:00:00Z",
      "2024-03-31T01:00:00Z",
      "2024-10-27T01:00:00Z"
    ).map(Instant.parse(_).toEpochMilli)
    instants.flatMap(ms => Seq(ms - 1L, ms, ms + 1L))
  }

  "TruncatedInstantKey.floor" should "be java.time's period start on 100,000 random instants per unit, before and after 1970" in {
    units.zipWithIndex.foreach { case (unit, i) =>
      val population = randomMillis(20261229L + i, 100000) ++ edges
      population.count(_ < 0L) should be > 10000
      val wrong =
        population.filterNot(ms => TruncatedInstantKey.floor(unit, ms) == reference(unit, ms))
      withClue(s"$unit: ${wrong.take(5).mkString(", ")}") {
        wrong shouldBe empty
      }
    }
  }

  /** The start of the period after the one starting at `start`, by `java.time` alone: one unit
    * later at UTC (a quarter: three months).
    */
  private def nextStart(unit: TimeUnit, start: Long): Long = {
    val at = Instant.ofEpochMilli(start).atZone(ZoneOffset.UTC)
    val next = unit match {
      case TimeUnit.SECONDS  => at.plusSeconds(1L)
      case TimeUnit.MINUTES  => at.plusMinutes(1L)
      case TimeUnit.HOURS    => at.plusHours(1L)
      case TimeUnit.DAYS     => at.plusDays(1L)
      case TimeUnit.WEEKS    => at.plusWeeks(1L)
      case TimeUnit.MONTHS   => at.plusMonths(1L)
      case TimeUnit.QUARTERS => at.plusMonths(3L)
      case TimeUnit.YEARS    => at.plusYears(1L)
    }
    next.toInstant.toEpochMilli
  }

  it should "be idempotent, never after its value, and within one period of it" in {
    units.zipWithIndex.foreach { case (unit, i) =>
      randomMillis(4242L + i, 20000).foreach { ms =>
        val start = TruncatedInstantKey.floor(unit, ms)
        val next = nextStart(unit, start)
        withClue(s"$unit $ms (start $start, next $next): ") {
          TruncatedInstantKey.floor(unit, start) shouldBe start
          start should be <= ms
          // a later value never floors earlier
          TruncatedInstantKey.floor(unit, ms + 1L) should be >= start
          // within one period: the value is before the next period's start, itself a period start,
          // and the period's last millisecond floors to this period's start
          ms should be < next
          TruncatedInstantKey.floor(unit, next) shouldBe next
          TruncatedInstantKey.floor(unit, next - 1L) shouldBe start
        }
      }
    }
  }

  it should "start a week on its Monday as the spec's arithmetic does (1970-01-01 is a Thursday)" in {
    randomMillis(7L, 100000).foreach { ms =>
      val spec =
        Math.floorDiv(ms + 3L * dayMillis, 7L * dayMillis) * 7L * dayMillis - 3L * dayMillis
      TruncatedInstantKey.floor(TimeUnit.WEEKS, ms) shouldBe spec
    }
    // 2020-12-28 (Monday) .. 2021-01-03 (Sunday) is one week, across the year end
    val monday = Instant.parse("2020-12-28T00:00:00Z").toEpochMilli
    TruncatedInstantKey.floor(
      TimeUnit.WEEKS,
      Instant.parse("2021-01-03T23:59:59.999Z").toEpochMilli
    ) shouldBe monday
    TruncatedInstantKey.floor(
      TimeUnit.WEEKS,
      Instant.parse("2021-01-01T12:00:00Z").toEpochMilli
    ) shouldBe
    monday
  }

  behavior of "TruncatedInstantKey's reading (both sides of the join)"

  private val json = new ObjectMapper()

  private val month = new TruncatedInstantKey(TimeUnit.MONTHS)

  it should "read a bucket key as Elasticsearch's period start, never `key_as_string`" in {
    month.read(
      json.readTree("""{"key": 1706745600000, "key_as_string": "2024-02-01", "doc_count": 2}"""),
      doubleLevel = false
    ) shouldBe "1706745600000"
  }

  it should "read an epoch_millis doc value as its period's start, as decimal text" in {
    // 2024-02-10T08:15:42.123Z -> 2024-02-01
    month.value(TextNode.valueOf("1707552942123")) shouldBe "1706745600000"
    month.value(LongNode.valueOf(1707552942123L)) shouldBe "1706745600000"
    // a date_nanos value: its sub-millisecond fraction left out, as its aggregation buckets it
    month.value(TextNode.valueOf("1706745600000.000999")) shouldBe "1706745600000"
    // before 1970: 1969-12-31T23:59:59.999Z is in December 1969
    month.value(TextNode.valueOf("-1")) shouldBe "-2678400000"
  }

  it should "answer Unread for a value it cannot read or a period beyond the long range" in {
    month.value(null) shouldBe AggregateReading.Unread
    month.value(TextNode.valueOf("2024-02-10")) shouldBe AggregateReading.Unread
    month.value(BooleanNode.TRUE) shouldBe AggregateReading.Unread
    month.value(NullNode.getInstance) shouldBe AggregateReading.Unread
    units.foreach { unit =>
      new TruncatedInstantKey(unit).value(LongNode.valueOf(Long.MinValue)) shouldBe
      AggregateReading.Unread
    }
  }
}
