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

import app.softnetwork.elastic.sql.`type`.{SQLType, SQLTypes}
import app.softnetwork.elastic.sql.query.{Bucket, MultiSearch, SingleSearch, TemporalLiterals}
import app.softnetwork.elastic.sql.query.MultiSearch.SetOperationType
import app.softnetwork.elastic.sql.time.TimeUnit
import com.fasterxml.jackson.databind.JsonNode

import java.time.{Instant, LocalDate, LocalDateTime, LocalTime, ZoneOffset, ZonedDateTime}
import java.time.temporal.ChronoUnit
import scala.collection.immutable.ListMap

/** SCHEMA-2b (B1-B6) -- how ONE statement reads the values of its aggregation response by its
  * columns' declared types, where each is first read (a Jackson node):
  *
  *   - `keys`: a level's bucket key, by the level's name (`Bucket.name`), read by the type of its
  *     key ([[MultiSearch.bucketType]], B2);
  *   - `metrics`: a metric's `value`, by aggregation name, read by the type of the SELECT item that
  *     owns it ([[MultiSearch.fieldType]], B3 / B4) -- exactly: a number becomes the class only
  *     where the class holds it unchanged;
  *   - `tops`: a `FIRST_VALUE` / `LAST_VALUE` / `ARRAY_AGG` hit's `_source`, by top_hits name, its
  *     aggregated column read by the column's reader (`HitReading.Readers`, B5).
  *
  * A value a reader cannot read answers [[AggregateReading.Unread]], and the caller reads it as it
  * always did (A-12). Built ONCE per statement, by `SchemaColumns.of`; [[AggregateReading.Empty]]
  * reads everything as 0.24.0 did.
  */
private[client] final class AggregateReading(
  keys: java.util.HashMap[String, AggregateReading.KeyReader],
  metrics: java.util.HashMap[String, JsonNode => Any],
  tops: java.util.HashMap[String, java.util.HashMap[String, JsonNode => Any]]
) {

  /** The reader of the bucket keys of the level `name`, `null` for today's reading. */
  def key(name: String): AggregateReading.KeyReader = if (keys.isEmpty) null else keys.get(name)

  /** The reader of the `value` of the aggregation `name`, `null` for today's reading. */
  def metric(name: String): JsonNode => Any = if (metrics.isEmpty) null else metrics.get(name)

  /** The readers of the `_source` keys of the top_hits `name`, `null` for today's reading. */
  def top(name: String): java.util.HashMap[String, JsonNode => Any] =
    if (tops.isEmpty) null else tops.get(name)

  /** Whether it reads nothing: every value as 0.24.0 did. */
  def isEmpty: Boolean = keys.isEmpty && metrics.isEmpty && tops.isEmpty
}

private[client] object AggregateReading {

  /** What a reader answers for a value it cannot read: the caller reads it as it always did. */
  case object Unread

  /** Reads a bucket node; `doubleLevel` as `ElasticConversion.extractBucketKey` takes it.
    *
    * TF-2a (D3) -- `value` is the SAME reading of a key value alone (a doc value, a script field's
    * value: one element of a hit's `fields` entry), the bucket arm without `key_as_string`: the
    * base side of a window join reads its partition key with the reader its window aggregation
    * reads the bucket with.
    */
  trait KeyReader {
    def read(bucket: JsonNode, doubleLevel: Boolean): Any
    def value(key: JsonNode): Any
  }

  /** Today's reading everywhere. */
  val Empty: AggregateReading =
    new AggregateReading(
      new java.util.HashMap[String, KeyReader](),
      new java.util.HashMap[String, JsonNode => Any](),
      new java.util.HashMap[String, java.util.HashMap[String, JsonNode => Any]]()
    )

  private val DayMillis = 86400000L

  /** The readers of `single`'s aggregation response; [[Empty]] where it has no schema (D10: no
    * declared type) or no aggregation, but for the levels `covered` names.
    *
    * @param instants
    *   the levels whose key is read as the bucket's INSTANT ([[instantKey]]): the date partition
    *   levels a window join covers (`WindowJoin`, TF-2a D3) -- a plain one as its instant, a
    *   `date_histogram` one as the first instant of its period (TF-2e) --, when `single` is its
    *   window aggregation request; none otherwise.
    * @param covered
    *   TF-2a (D3) -- the partition levels a window join covers, by bucket name: each one's reader
    *   wrapped in a [[CoveredKey]], which reads a key it (or no reader) cannot read with
    *   `ElasticConversion.keyValue` -- the ONE reader both sides of the join read the level with.
    */
  def of(
    single: SingleSearch,
    dates: SetOperationValues.DateReading,
    instants: Set[String] = Set.empty,
    covered: Set[String] = Set.empty
  ): AggregateReading =
    if (single.schema.isEmpty || (single.buckets.isEmpty && single.sqlAggregations.isEmpty)) {
      if (covered.isEmpty) Empty
      else {
        // no declared type: a covered level (a typed expression) is read by `keyValue` alone
        val keys = new java.util.HashMap[String, KeyReader]()
        single.buckets.foreach { b =>
          val name = b.name
          if (covered.contains(name) && !keys.containsKey(name))
            keys.put(name, new CoveredKey(null, single.doubleKeyLevels.contains(name)))
        }
        if (keys.isEmpty) Empty
        else
          new AggregateReading(
            keys,
            new java.util.HashMap[String, JsonNode => Any](),
            new java.util.HashMap[String, java.util.HashMap[String, JsonNode => Any]]()
          )
      }
    } else {
      val readers =
        new HitReading.Readers(
          single.fieldAliases,
          dates,
          HitReading.multiValuedFor(single, dates.elasticVersion),
          single.sources.headOption.getOrElse(""),
          HitReading.remedyOf(single.schema),
          // SCHEMA-17 fix R-150 (A-184): a top hit's leaf no index declares to a read-only user
          stored = HitReading.storedLeaves(single.schema)
        )
      val keys = new java.util.HashMap[String, KeyReader]()
      single.buckets.foreach { b =>
        val name = b.name
        if (name.nonEmpty && !keys.containsKey(name)) {
          val typed =
            if (instants.contains(name)) instantKey(b)
            // a level's key by its type, a GROUP BY level and a window level alike
            // (`MultiSearch.levelType`; a window level over a list is refused first, TF-2d D5)
            else keyReader(name, MultiSearch.levelType(single, b), dates, readers)
          val reader =
            if (covered.contains(name)) new CoveredKey(typed, single.doubleKeyLevels.contains(name))
            else typed
          if (reader ne null) keys.put(name, reader)
        }
      }
      // the SELECT item that owns each aggregation: its output name is the aggregation's name
      val owners: Map[String, app.softnetwork.elastic.sql.query.Field] =
        single.select.fieldsWithComputedAliases
          .filter(f => f.isAggregation || f.isBucketScript || f.identifier.hasWindow)
          .foldLeft(Map.empty[String, app.softnetwork.elastic.sql.query.Field]) { (acc, f) =>
            if (acc.contains(f.outputName)) acc else acc + (f.outputName -> f)
          }
      val metrics = new java.util.HashMap[String, JsonNode => Any]()
      val tops = new java.util.HashMap[String, java.util.HashMap[String, JsonNode => Any]]()
      single.sqlAggregations.foreach { case (name, aggregation) =>
        // an aggregation the client plan cannot hold is the search's own failure, not a reader's
        val client: Option[ClientAggregation] =
          if (aggregation.auxiliary) None
          else scala.util.Try(sqlAggregationToClientAggregation(aggregation)).toOption
        client.foreach { client =>
          client.aggType match {
            case AggregationType.Count | AggregationType.Sum | AggregationType.Avg |
                AggregationType.Min | AggregationType.Max | AggregationType.BucketScript =>
              owners.get(name).foreach { field =>
                val reader = metricReader(MultiSearch.fieldType(field, single))
                if (reader ne null) metrics.put(name, reader)
              }
            case AggregationType.FirstValue | AggregationType.LastValue |
                AggregationType.ArrayAgg =>
              // the response names a top_hits by its last segment, a nested one included
              val leaf = name.substring(name.lastIndexOf('.') + 1)
              val source = aggregation.sourceField
              single.schema.flatMap(_.find(source)).foreach { column =>
                val t = MultiSearch.columnType(column)
                val key = aggregation.nestedElement match {
                  case Some(n) if source.startsWith(n.path + ".") =>
                    source.substring(n.path.length + 1)
                  case Some(_) => source.substring(source.lastIndexOf('.') + 1)
                  case None    => source
                }
                if (key.nonEmpty && !tops.containsKey(leaf)) {
                  val byField = new java.util.HashMap[String, JsonNode => Any]()
                  byField.put(key, readers.column(source, t, Set.empty)._1)
                  tops.put(leaf, byField)
                }
              }
            case _ => // statistics, percentiles, rankings: as today
          }
        }
      }
      if (keys.isEmpty && metrics.isEmpty && tops.isEmpty) Empty
      else new AggregateReading(keys, metrics, tops)
    }

  // ---------------------------------------------------------------------------------------------
  // Keys (B2)
  // ---------------------------------------------------------------------------------------------

  /** The reader of a level's keys of type `t`; `null` for a type read as it comes (NUMERIC,
    * TEMPORAL, ANY, nested types), whose keys keep today's reading.
    */
  private def keyReader(
    name: String,
    t: SetOperationType,
    dates: SetOperationValues.DateReading,
    readers: HitReading.Readers
  ): KeyReader = {
    val route = DateRoute.of(t.sqlType, t.format, dates)
    route match {
      case DateRoute.AsStored(_) => TextKey
      case DateRoute.Typed =>
        t.sqlType match {
          case SQLTypes.Boolean => BooleanKey
          case SQLTypes.TinyInt =>
            new WholeKey(Byte.MinValue.toLong, Byte.MaxValue.toLong, int = true)
          case SQLTypes.SmallInt =>
            new WholeKey(Short.MinValue.toLong, Short.MaxValue.toLong, int = true)
          case SQLTypes.Int    => new WholeKey(Int.MinValue.toLong, Int.MaxValue.toLong, int = true)
          case SQLTypes.BigInt => new WholeKey(Long.MinValue, Long.MaxValue, int = false)
          case SQLTypes.Double => DoubleKey
          case SQLTypes.Real   => RealKey
          case kind @ (SQLTypes.Date | SQLTypes.Timestamp | SQLTypes.Time) =>
            // a scripted key's text: D5's reader of Elasticsearch's default format (no second
            // date rule), or of a computed date where the major is not known
            val default = Some(TemporalLiterals.DefaultDateFormat)
            val text: JsonNode => Any =
              if (DateRoute.of(kind, default, dates) == DateRoute.Typed)
                readers.column(name, SetOperationType(kind, format = default), Set.empty)._1
              else readers.column(name, SetOperationType(kind), Set.empty)._1
            new TemporalKey(kind, text)
          case SQLTypes.Varchar | SQLTypes.Keyword | SQLTypes.Text | SQLTypes.Char => TextKey
          case _                                                                   => null
        }
    }
  }

  /** `key_as_string` where the response has one (Elasticsearch's own text), else the key's text --
    * never re-read as a temporal.
    */
  private object TextKey extends KeyReader {
    def read(bucket: JsonNode, doubleLevel: Boolean): Any = {
      val text = bucket.get("key_as_string")
      if (text != null && text.isTextual) text.asText()
      else value(bucket.get("key"))
    }

    def value(key: JsonNode): Any =
      if (key != null && key.isValueNode && !key.isNull) key.asText() else Unread
  }

  /** A plain date partition level a window join covers (`WindowJoin`, TF-2a D3): the bucket's
    * `key`, the epoch milliseconds of the instant Elasticsearch buckets the date by (aggregations
    * are millisecond-resolution), as its decimal text -- the spelling of the base side's
    * `epoch_millis` doc value, read by `value`: its text cut at the `.` (a `date_nanos` value's
    * sub-millisecond fraction left out, as its aggregation buckets it; no parse). Never
    * `key_as_string`: the field's format at UTC spells one instant otherwise than the stored text
    * does (`2024-01-31 10:30 Z` vs `... 11:30 CET`).
    */
  private object InstantKey extends KeyReader {
    def read(bucket: JsonNode, doubleLevel: Boolean): Any = value(bucket.get("key"))

    def value(key: JsonNode): Any =
      if (key == null) Unread
      else if (key.isNumber) {
        val millis = wholeOf(key, Long.MinValue, Long.MaxValue, text = false)
        if (millis eq null) Unread else millis.toString
      } else if (key.isTextual) PartitionKeys.millisText(key)
      else Unread
  }

  /** TF-2e (H1) -- the instant reader of the date partition level `b` a window join covers: a
    * `date_histogram` level's ([[TruncatedInstantKey]], its unit read from
    * `Bucket.dateHistogramUnit`, the ONE derivation the bridges emit the level from, #292), else
    * [[InstantKey]].
    */
  private def instantKey(b: Bucket): KeyReader =
    b.dateHistogramUnit.fold[KeyReader](InstantKey)(new TruncatedInstantKey(_))

  /** TF-2e (H1) -- a `date_histogram` partition level a window join covers (`WindowJoin`): the
    * epoch milliseconds of the first instant of the `unit` period holding the value, at UTC
    * ([[TruncatedInstantKey.floor]]), as their decimal text -- [[InstantKey]] 's spelling. The
    * cache side reads the bucket's `key`, Elasticsearch's own period start, which the floor keeps;
    * the base side the level's `epoch_millis` doc value, its text cut at the `.` as [[InstantKey]]
    * reads it (a `date_nanos` fraction left out), floored to its period. So both sides read the
    * level with ONE function, and a row joins the bucket its document is in (D3).
    *
    * Exact where Elasticsearch rounds as the floor does: at UTC, in the proleptic Gregorian
    * calendar, a week from its Monday -- the bridges send no `time_zone` and no `offset` (measured
    * on every unit, Elasticsearch 6.8 and 8). A `time_zone` emitted one day must be read here from
    * the bridge's own source (#292), its DST gaps and overlaps measured first. A value it cannot
    * read, or a period beyond the `long` range, is [[Unread]].
    */
  private[client] final class TruncatedInstantKey(unit: TimeUnit) extends KeyReader {
    def read(bucket: JsonNode, doubleLevel: Boolean): Any = value(bucket.get("key"))

    def value(key: JsonNode): Any =
      if (key == null) Unread
      else if (key.isNumber) {
        val millis = wholeOf(key, Long.MinValue, Long.MaxValue, text = false)
        if (millis eq null) Unread else floored(millis.longValue())
      } else if (key.isTextual)
        try floored(java.lang.Long.parseLong(PartitionKeys.millisText(key)))
        catch { case _: NumberFormatException => Unread }
      else Unread

    private def floored(millis: Long): Any =
      try java.lang.Long.toString(TruncatedInstantKey.floor(unit, millis))
      catch { case _: ArithmeticException => Unread }
  }

  private[client] object TruncatedInstantKey {

    private val HourMillis = 3600000L

    /** The epoch milliseconds of the first instant of the `unit` period holding `millis`, at UTC:
      * SECOND / MINUTE / HOUR / DAY by their fixed length; a WEEK from its Monday (1970-01-01, day
      * 0, is a Thursday); a MONTH, QUARTER or YEAR from its first day in the proleptic Gregorian
      * calendar. Pure arithmetic, `floorDiv` so a date before 1970 floors down.
      *
      * @throws ArithmeticException
      *   when the period starts beyond the `long` range
      */
    def floor(unit: TimeUnit, millis: Long): Long =
      unit match {
        case TimeUnit.SECONDS => fixed(millis, 1000L)
        case TimeUnit.MINUTES => fixed(millis, 60000L)
        case TimeUnit.HOURS   => fixed(millis, HourMillis)
        case TimeUnit.DAYS    => fixed(millis, DayMillis)
        case TimeUnit.WEEKS =>
          val day = Math.floorDiv(millis, DayMillis)
          Math.multiplyExact(day - Math.floorMod(day + 3L, 7L), DayMillis)
        case TimeUnit.MONTHS =>
          calendar(millis, d => d.withDayOfMonth(1))
        case TimeUnit.QUARTERS =>
          calendar(millis, d => LocalDate.of(d.getYear, (d.getMonthValue - 1) / 3 * 3 + 1, 1))
        case TimeUnit.YEARS =>
          calendar(millis, d => d.withDayOfYear(1))
      }

    private def fixed(millis: Long, length: Long): Long =
      Math.multiplyExact(Math.floorDiv(millis, length), length)

    private def calendar(millis: Long, first: LocalDate => LocalDate): Long =
      Math.multiplyExact(
        first(LocalDate.ofEpochDay(Math.floorDiv(millis, DayMillis))).toEpochDay,
        DayMillis
      )
  }

  /** A `boolean` level: the key `1` / `0` (`key_as_string` `"true"` / `"false"`). */
  private object BooleanKey extends KeyReader {
    def read(bucket: JsonNode, doubleLevel: Boolean): Any = value(bucket.get("key"))

    def value(key: JsonNode): Any = {
      if (key == null) Unread
      else if (key.isBoolean) java.lang.Boolean.valueOf(key.booleanValue())
      else if (key.isNumber) {
        val d = key.doubleValue()
        if (d == 1d) java.lang.Boolean.TRUE else if (d == 0d) java.lang.Boolean.FALSE else Unread
      } else if (key.isTextual)
        SetOperationValues.boolean(key.asText()) match {
          case b: java.lang.Boolean => b
          case _                    => Unread
        }
      else Unread
    }
  }

  /** A whole level: the key when it is a whole number within `[min, max]`, whatever its node kind
    * (B3's exact rule); an `Integer` (`int`) or a `Long`.
    */
  private final class WholeKey(min: Long, max: Long, int: Boolean) extends KeyReader {
    def read(bucket: JsonNode, doubleLevel: Boolean): Any = value(bucket.get("key"))

    def value(key: JsonNode): Any = {
      val whole = if (key == null) null else wholeOf(key, min, max, text = true)
      if (whole eq null) Unread
      else if (int) java.lang.Integer.valueOf(whole.intValue())
      else whole
    }
  }

  /** A `DOUBLE` level: the number; a non-finite key's text (`NonFiniteKeys`) is the Double. */
  private object DoubleKey extends KeyReader {
    def read(bucket: JsonNode, doubleLevel: Boolean): Any = value(bucket.get("key"))

    def value(key: JsonNode): Any = {
      if (key == null) Unread
      else if (key.isNumber) java.lang.Double.valueOf(key.doubleValue())
      else if (key.isTextual && ElasticConversion.NonFiniteKeys.contains(key.asText()))
        java.lang.Double.valueOf(key.asText())
      else Unread
    }
  }

  /** A `REAL` level: the number at `REAL`'s precision; a non-finite key's text is the Float. */
  private object RealKey extends KeyReader {
    def read(bucket: JsonNode, doubleLevel: Boolean): Any = value(bucket.get("key"))

    def value(key: JsonNode): Any = {
      if (key == null) Unread
      else if (key.isNumber) java.lang.Float.valueOf(key.floatValue())
      else if (key.isTextual && ElasticConversion.NonFiniteKeys.contains(key.asText()))
        java.lang.Float.valueOf(key.asText())
      else Unread
    }
  }

  /** A typed `DATE` / `TIMESTAMP` / `TIME` level: a whole key is epoch milliseconds at UTC (the
    * bridge sends no `time_zone`), read EXACTLY (A-23): a `DATE` only at a whole UTC day, a `TIME`
    * only on 1970-01-01, any other key as it always was; a text key (a scripted level) by `text`.
    */
  private final class TemporalKey(kind: SQLType, text: JsonNode => Any) extends KeyReader {
    def read(bucket: JsonNode, doubleLevel: Boolean): Any = value(bucket.get("key"))

    def value(key: JsonNode): Any = {
      if (key == null || key.isNull) Unread
      else if (key.isNumber) {
        val millis = wholeOf(key, Long.MinValue, Long.MaxValue, text = false)
        if (millis eq null) Unread
        else {
          val exact = exactly(kind, millis.longValue())
          if (exact == null) Unread else exact
        }
      } else if (key.isTextual) text(key)
      else Unread
    }
  }

  /** TF-2a (D3) -- the reader of a partition level a window join covers, on BOTH sides: the cache
    * side reads its bucket with `read`, the base side the level's doc value or script value with
    * `value`, each through the level's typed reader (`typed`) where it has one and it reads the
    * key; else -- no reader, or [[Unread]] -- through the `key` arm of
    * `ElasticConversion.extractBucketKey` (`ElasticConversion.keyValue`), never `key_as_string`,
    * which the base side does not have. So both sides read one key with ONE function.
    */
  private[client] final class CoveredKey(typed: KeyReader, doubleKey: Boolean) extends KeyReader {
    def read(bucket: JsonNode, doubleLevel: Boolean): Any = {
      val key = if (typed eq null) Unread else typed.read(bucket, doubleLevel)
      if (key.asInstanceOf[AnyRef] eq Unread)
        ElasticConversion.keyValue(bucket.get("key"), doubleLevel)
      else key
    }

    def value(key: JsonNode): Any = {
      val read = if (typed eq null) Unread else typed.value(key)
      if (read.asInstanceOf[AnyRef] eq Unread) ElasticConversion.keyValue(key, doubleKey)
      else read
    }
  }

  /** The epoch milliseconds `millis` as a value of `kind` when they are EXACTLY one (A-23): a
    * `DATE` at a whole UTC day, a `TIME` on 1970-01-01, a `TIMESTAMP` always (at UTC); `null`
    * otherwise.
    */
  private def exactly(kind: SQLType, millis: Long): Any =
    kind match {
      case SQLTypes.Date =>
        if (Math.floorMod(millis, DayMillis) == 0L)
          LocalDate.ofEpochDay(Math.floorDiv(millis, DayMillis))
        else null
      case SQLTypes.Time =>
        if (millis >= 0L && millis < DayMillis) LocalTime.ofNanoOfDay(millis * 1000000L) else null
      case _ => Instant.ofEpochMilli(millis).atZone(ZoneOffset.UTC)
    }

  // ---------------------------------------------------------------------------------------------
  // Metrics (B3, B4)
  // ---------------------------------------------------------------------------------------------

  /** The reader of a metric's `value` of type `t` -- EXACT: a number becomes the class only where
    * the class holds it unchanged, else [[Unread]] (kept as stored, A-12); `null` for a type read
    * as it comes.
    */
  private def metricReader(t: SetOperationType): JsonNode => Any =
    t.sqlType match {
      case SQLTypes.TinyInt => wholeMetric(Byte.MinValue.toLong, Byte.MaxValue.toLong, int = true)
      case SQLTypes.SmallInt =>
        wholeMetric(Short.MinValue.toLong, Short.MaxValue.toLong, int = true)
      case SQLTypes.Int    => wholeMetric(Int.MinValue.toLong, Int.MaxValue.toLong, int = true)
      case SQLTypes.BigInt => wholeMetric(Long.MinValue, Long.MaxValue, int = false)
      case SQLTypes.Double =>
        node =>
          if (node.isFloatingPointNumber) {
            val d = node.doubleValue()
            if (finite(d)) java.lang.Double.valueOf(d) else Unread
          } else if (node.isIntegralNumber && node.canConvertToLong) {
            val l = node.longValue()
            val d = l.toDouble
            if (d.toLong == l && d != 9.223372036854775807e18) java.lang.Double.valueOf(d)
            else Unread
          } else Unread
      case SQLTypes.Real =>
        node =>
          if (node.isNumber && finite(node.doubleValue()))
            java.lang.Float.valueOf(node.floatValue())
          else Unread
      case SQLTypes.Boolean =>
        node =>
          if (node.isBoolean) java.lang.Boolean.valueOf(node.booleanValue())
          else if (node.isNumber) {
            val d = node.doubleValue()
            if (d == 1d) java.lang.Boolean.TRUE
            else if (d == 0d) java.lang.Boolean.FALSE
            else Unread
          } else Unread
      case kind @ (SQLTypes.Date | SQLTypes.Timestamp | SQLTypes.Time) =>
        // epoch milliseconds, never `value_as_string`: a metric truncates to its class
        node =>
          if (node.isNumber && finite(node.doubleValue())) {
            val d = node.doubleValue()
            if (d < -9.223372036854775808e18 || d >= 9.223372036854775808e18) Unread
            else {
              val instant =
                Instant.ofEpochMilli(if (node.isIntegralNumber) node.longValue() else d.toLong)
              kind match {
                case SQLTypes.Date => instant.atZone(ZoneOffset.UTC).toLocalDate
                case SQLTypes.Time => instant.atZone(ZoneOffset.UTC).toLocalTime
                case _             => instant.atZone(ZoneOffset.UTC)
              }
            }
          } else Unread
      case SQLTypes.Varchar | SQLTypes.Keyword | SQLTypes.Text | SQLTypes.Char =>
        node => if (node.isTextual) node.asText() else Unread
      case _ => null
    }

  private def wholeMetric(min: Long, max: Long, int: Boolean): JsonNode => Any =
    node => {
      val whole = wholeOf(node, min, max, text = false)
      if (whole eq null) Unread
      else if (int) java.lang.Integer.valueOf(whole.intValue())
      else whole
    }

  private def finite(d: Double): Boolean = !d.isNaN && !d.isInfinite

  /** `node` as a whole number within `[min, max]` -- an integral number, a finite floating-point
    * number with no fraction, or (`text`) a text spelling one --, `null` otherwise: never rounded,
    * never wrapped.
    */
  private[client] def wholeOf(node: JsonNode, min: Long, max: Long, text: Boolean): java.lang.Long =
    if (node.isIntegralNumber) {
      if (node.canConvertToLong) {
        val v = node.longValue()
        if (v >= min && v <= max) java.lang.Long.valueOf(v) else null
      } else null
    } else if (node.isFloatingPointNumber) {
      val d = node.doubleValue()
      if (
        !finite(d) || d != Math.rint(
          d
        ) || d < -9.223372036854775808e18 || d >= 9.223372036854775808e18
      )
        null
      else {
        val v = d.toLong
        if (v >= min && v <= max) java.lang.Long.valueOf(v) else null
      }
    } else if (text && node.isTextual) {
      val parsed =
        try new java.math.BigDecimal(node.asText())
        catch { case _: NumberFormatException => null }
      if (parsed eq null) null
      else {
        val whole =
          try parsed.toBigIntegerExact
          catch { case _: ArithmeticException => null }
        if ((whole eq null) || whole.bitLength() > 63) null
        else {
          val v = whole.longValue()
          if (v >= min && v <= max) java.lang.Long.valueOf(v) else null
        }
      }
    } else null
}

/** SCHEMA-2b (B8), TF-2a (D1, D3) -- the partition key of ONE side of ONE partition path of a
  * window statement's join, built once per statement, path and side ([[WindowJoin]]): the names of
  * the path's levels, each value read under its row key through its key function.
  *
  *   - The cache side reads every level under its name, the key its window aggregation's row holds.
  *   - The base side reads a level the join COVERS under its hidden key ([[WindowJoin.partKey]]):
  *     the value its doc value or script field gave through the level's reader, the reader of its
  *     buckets. A base row with no such value has a NULL component, which pairs with the level's
  *     NULL partition (TF-2c: the cache reads it, `NullGroup.siblingOf`).
  *   - It reads an UNCOVERED level under its name, as 0.25.0 read it, a name the row lacks left
  *     out, a NULL value [[AggregateReading.Unread]] (TF-2c, A-10); a `TIMESTAMP` / `TIME` value
  *     truncated to the millisecond under [[SchemaColumns]] (a bucket's `key` is milliseconds, a
  *     `_source` may hold more).
  *   - An uncovered level a computed item of the base names (A-7) is [[AggregateReading.Unread]]:
  *     its base value is the item's, never the level's, so it pairs with no bucket.
  */
private[client] final class PartitionKeys(
  names: Array[String],
  rowKeys: Array[String],
  keyOf: Array[Any => Any],
  kinds: Array[Int]
) {

  /** The partition key of `row`: `__global__` without PARTITION BY. */
  def of(row: ListMap[String, Any]): ListMap[String, Any] =
    if (names.isEmpty) PartitionKeys.Global
    else {
      val builder = ListMap.newBuilder[String, Any]
      var i = 0
      while (i < names.length) {
        val kind = kinds(i)
        if (kind == PartitionKeys.Unpairable) builder += names(i) -> AggregateReading.Unread
        else
          row.get(rowKeys(i)) match {
            // TF-2c (D7, A-10) -- an uncovered level's NULL on the base side is `_source`'s, not
            // what its aggregation read: it pairs with no partition, the NULL one included
            case Some(null) if kind == PartitionKeys.UncoveredBase =>
              builder += names(i) -> AggregateReading.Unread
            case Some(v) =>
              val keyFunction = keyOf(i)
              builder += names(i) -> (if (keyFunction eq null) v else keyFunction(v))
            case None =>
              if (kind == PartitionKeys.Covered) builder += names(i) -> null
          }
        i += 1
      }
      builder.result()
    }
}

private[client] object PartitionKeys {

  /** The one partition of a window statement with no PARTITION BY. */
  val Global: ListMap[String, Any] = ListMap("__global__" -> true)

  /** A level read under its name: a name the row lacks is left out. */
  private[client] final val AsRead = 0

  /** A covered level on the base side: read under its hidden key, absent = a NULL component. */
  private[client] final val Covered = 1

  /** An uncovered level a computed item of the base names (A-7): pairs with no bucket. */
  private[client] final val Unpairable = 2

  /** TF-2c (A-10) -- an uncovered level on the base side: read under its name, a name the row lacks
    * left out, a NULL value [[AggregateReading.Unread]] -- the NULL partition the cache now holds
    * is what the level's aggregation read, never what `_source` holds (absent yet indexed: a
    * multi-field, `copy_to`, a runtime field; null yet indexed: `null_value`).
    */
  private[client] final val UncoveredBase = 3

  private val toMillis: Any => Any = {
    case z: ZonedDateTime => z.truncatedTo(ChronoUnit.MILLIS)
    case t: LocalTime     => t.truncatedTo(ChronoUnit.MILLIS)
    case l: LocalDateTime => l.truncatedTo(ChronoUnit.MILLIS)
    case other            => other
  }

  /** The partition keys of one partition path (`levels`) of a window statement, on the base side
    * (`base`, its rows read in `context`, `SchemaColumns.ofWindowBase`) or the cache side.
    */
  def of(
    levels: Seq[WindowJoin.Level],
    context: ConversionContext,
    base: Boolean
  ): PartitionKeys = {
    val n = levels.size
    val names = new Array[String](n)
    val rowKeys = new Array[String](n)
    val keyOf = new Array[Any => Any](n)
    val kinds = new Array[Int](n)
    val schemaColumns = context.isInstanceOf[SchemaColumns]
    var i = 0
    levels.foreach { level =>
      val name = level.name
      names(i) = name
      if (base && level.unpairable) {
        kinds(i) = Unpairable
        rowKeys(i) = name
      } else if (base && level.covered) {
        kinds(i) = Covered
        rowKeys(i) = WindowJoin.partKey(name)
      } else {
        kinds(i) = if (base) UncoveredBase else AsRead
        rowKeys(i) = name
        if (!level.covered && schemaColumns)
          MultiSearch.partitionType(level.bucket).sqlType match {
            case SQLTypes.Timestamp | SQLTypes.Time => keyOf(i) = toMillis
            case _                                  =>
          }
      }
      i += 1
    }
    new PartitionKeys(names, rowKeys, keyOf, kinds)
  }

  /** The instant of an `epoch_millis` doc value: its text cut at the `.` -- the epoch milliseconds'
    * decimal text, the spelling of a date bucket's `key` ([[AggregateReading]]'s instant reader); a
    * `date_nanos` value's sub-millisecond fraction left out, as its aggregation buckets it. No
    * parse: Elasticsearch formats the number.
    */
  private[client] def millisText(node: JsonNode): String = {
    val text = node.asText()
    val dot = text.indexOf('.')
    if (dot < 0) text else text.substring(0, dot)
  }
}
