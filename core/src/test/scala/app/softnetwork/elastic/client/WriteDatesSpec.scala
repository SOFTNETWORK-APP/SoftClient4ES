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

import app.softnetwork.elastic.client.HitReading.StoredDates
import app.softnetwork.elastic.schema.Index
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.SingleSearch
import app.softnetwork.elastic.sql.schema.Schema
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.{LocalDate, ZonedDateTime}
import scala.collection.immutable.ListMap
import scala.jdk.CollectionConverters._

/** TF-1e -- a write stores a date by its target's type (`WriteDates`): the paths a target indexes
  * as a date ([[WriteDates.target]]: a date, a date multi-field, a `copy_to` into a date), the cast
  * set of a statement (that tree minus what the statement reads as a date, [[WriteDates.of]]), and
  * the row cast ([[WriteDates.cast]]: every spelling of a path, `jsonNodeToAny`'s reading of a
  * text). Network-free.
  */
class WriteDatesSpec extends AnyFlatSpec with Matchers {

  private val narrow = "yyyy-MM-dd'T'HH:mm:ssXXX"
  private val text = "2025-01-06T10:15:30.000+02:00"
  private val text2 = "2025-01-07T10:15:30.000+02:00"

  private def table(name: String, properties: String): Schema =
    Index(
      name,
      s"""{"$name": {"aliases": {}, "mappings": {"_meta": {"columns": {}},
         | "properties": {$properties}},
         | "settings": {"index": {"number_of_shards": "1"}}}}""".stripMargin
    ).schema

  private def date(format: String = narrow): String =
    s"""{"type": "date", "format": "$format"}"""

  /** The source every statement reads: keywords holding date-like texts, dates (ISO and not), an
    * object holding a keyword and a date.
    */
  private val source: Schema = table(
    "tf1e_src",
    s""""id": {"type": "keyword"}, "n": {"type": "integer"}, "kw": {"type": "keyword"},
       | "kz": {"type": "keyword"}, "kd": {"type": "keyword"}, "ks": {"type": "keyword"},
       | "k1": {"type": "keyword"}, "k2": {"type": "keyword"},
       | "ts": {"type": "date", "format": "strict_date_time"},
       | "dsp": ${date("yyyy-MM-dd HH:mm:ss")}, "day": ${date("yyyy-MM-dd")},
       | "ep": {"type": "long"},
       | "obj": {"properties": {"at": {"type": "keyword"},
       |   "dt": {"type": "date", "format": "strict_date_time"}}}""".stripMargin
  )

  private def statement(sql: String, typed: Boolean = true): SingleSearch = Parser(sql) match {
    case Right(s: SingleSearch) => if (typed) s.update(Some(source)) else s
    case other                  => fail(s"[$sql] expected a SingleSearch, got $other")
  }

  private def targetOf(properties: String): StoredDates =
    WriteDates
      .target(table("tf1e_tgt", s""""id": {"type": "keyword"}, $properties"""))
      .getOrElse(fail(s"no target date in $properties"))

  private def castSet(sql: String, properties: String): Option[StoredDates] =
    WriteDates.of(statement(sql), targetOf(properties))

  private def dates(t: StoredDates): Set[String] = t.dates.asScala.toSet

  private def under(t: StoredDates): Map[String, Set[String]] =
    t.under.asScala.map { case (k, v) => k -> dates(v) }.toMap

  private def tree(dateKeys: String*)(objects: (String, StoredDates)*): StoredDates = {
    val d = new java.util.HashSet[String]()
    dateKeys.foreach(d.add)
    val u = new java.util.HashMap[String, StoredDates]()
    objects.foreach { case (k, v) => u.put(k, v) }
    new StoredDates(d, u)
  }

  private def written(row: ListMap[String, Any]) =
    app.softnetwork.elastic.sql.serialization.mapToJsonNode(row)

  private def sub(row: ListMap[String, Any], key: String): Map[String, Any] =
    row(key).asInstanceOf[Map[String, Any]]

  // ---------------------------------------------------------------------------------------------
  // the paths a target indexes as a date
  // ---------------------------------------------------------------------------------------------

  behavior of "WriteDates.target"

  it should "be None when the target indexes no date" in {
    WriteDates.target(
      table("tf1e_tgt", """"id": {"type": "keyword"}, "kw": {"type": "keyword"}""")
    ) shouldBe None
  }

  it should "hold a keyword with a date multi-field" in {
    dates(targetOf(s""""kw": {"type": "keyword", "fields": {"d": ${date()}}}""")) shouldBe
    Set("kw")
  }

  it should "hold a keyword whose copy_to names a date, as a name or in a list" in {
    dates(
      targetOf(
        s""""kc": {"type": "keyword", "copy_to": "kc2"},
           | "kl": {"type": "keyword", "copy_to": ["x", "kc2"]},
           | "x": {"type": "keyword"}, "kc2": ${date()}""".stripMargin
      )
    ) shouldBe Set("kc", "kl", "kc2")
  }

  it should "not hold a keyword with a keyword multi-field, nor one copied into a keyword" in {
    WriteDates.target(
      table(
        "tf1e_tgt",
        """"kw": {"type": "keyword", "fields": {"raw": {"type": "keyword"}}},
          | "kc": {"type": "keyword", "copy_to": "x"}, "x": {"type": "keyword"}""".stripMargin
      )
    ) shouldBe None
  }

  it should "hold a date_nanos under an object at every spelling" in {
    val t = targetOf(
      """"obj": {"properties": {"in": {"properties": {"at": {"type": "date_nanos"}}}}}"""
    )
    dates(t) shouldBe Set("obj.in.at")
    under(t) shouldBe Map("obj" -> Set("in.at"), "obj.in" -> Set("at"))
  }

  // ---------------------------------------------------------------------------------------------
  // the cast set of a statement
  // ---------------------------------------------------------------------------------------------

  behavior of "WriteDates.of"

  it should "hold a target date fed by a plain keyword" in {
    castSet("SELECT id, kw FROM tf1e_src", s""""kw": ${date()}""").map(dates) shouldBe
    Some(Set("kw"))
  }

  it should "hold a target date fed by an aliased keyword (kw AS d)" in {
    castSet("SELECT id, kw AS d FROM tf1e_src", s""""d": ${date()}""").map(dates) shouldBe
    Some(Set("d"))
  }

  it should "hold a target date fed by a computed VARCHAR (TRIM(kw) AS kw)" in {
    castSet("SELECT id, TRIM(kw) AS kw FROM tf1e_src", s""""kw": ${date()}""").map(dates) shouldBe
    Some(Set("kw"))
  }

  it should "be None for a computed temporal output (CAST(kw AS TIMESTAMP) AS kw)" in {
    castSet("SELECT id, CAST(kw AS TIMESTAMP) AS kw FROM tf1e_src", s""""kw": ${date()}""") shouldBe
    None
  }

  it should "be None for a source date, ISO or not (ts, dsp)" in {
    castSet(
      "SELECT id, ts, dsp FROM tf1e_src",
      s""""ts": ${date()}, "dsp": ${date("yyyy-MM-dd HH:mm:ss")}"""
    ) shouldBe None
  }

  it should "hold only the keywords `*` writes into dates" in {
    val set = castSet(
      "SELECT * FROM tf1e_src",
      s""""kw": ${date()}, "kz": ${date()}, "kd": ${date("yyyy-MM-dd")},
         | "ks": ${date("yyyy-MM-dd HH:mm:ss")}, "ts": ${date()},
         | "dsp": ${date("yyyy-MM-dd HH:mm:ss")}, "day": ${date("yyyy-MM-dd")},
         | "obj": {"properties": {"at": {"type": "keyword"}, "dt": ${date()}}}""".stripMargin
    )
    set.map(dates) shouldBe Some(Set("kw", "kz", "kd", "ks"))
    set.map(under) shouldBe Some(Map.empty)
  }

  it should "hold an object's keyword date and drop its source date (obj)" in {
    val set = castSet(
      "SELECT id, obj FROM tf1e_src",
      s""""obj": {"properties": {"at": ${date()}, "dt": ${date()}}}"""
    )
    set.map(dates) shouldBe Some(Set("obj.at"))
    set.map(under) shouldBe Some(Map("obj" -> Set("at")))
  }

  it should "hold a flat dotted path and its nested spelling (obj.at)" in {
    val set = castSet(
      "SELECT id, obj.at FROM tf1e_src",
      s""""obj": {"properties": {"at": ${date()}}}"""
    )
    set.map(dates) shouldBe Some(Set("obj.at"))
    set.map(under) shouldBe Some(Map("obj" -> Set("at")))
  }

  it should "be None for a CTAS-shaped target: its dates are the SELECT's" in {
    castSet(
      "SELECT id, ts, kw, kz, dsp, obj FROM tf1e_src",
      s""""ts": {"type": "date", "format": "strict_date_time"}, "kw": {"type": "keyword"},
         | "kz": {"type": "keyword"}, "dsp": ${date("yyyy-MM-dd HH:mm:ss")},
         | "obj": {"properties": {"at": {"type": "keyword"},
         |   "dt": {"type": "date", "format": "strict_date_time"}}}""".stripMargin
    ) shouldBe None
  }

  it should "be None for a statement without a source schema" in {
    WriteDates.of(
      statement("SELECT id, kw FROM tf1e_src", typed = false),
      targetOf(s""""kw": ${date()}""")
    ) shouldBe None
  }

  it should "never change the target's own tree" in {
    val target = targetOf(s""""kw": ${date()}, "ts": ${date()}""")
    WriteDates.of(statement("SELECT id, kw, ts FROM tf1e_src"), target).map(dates) shouldBe
    Some(Set("kw"))
    dates(target) shouldBe Set("kw", "ts")
  }

  // ---------------------------------------------------------------------------------------------
  // the row cast
  // ---------------------------------------------------------------------------------------------

  behavior of "WriteDates.cast"

  it should "cast a text into its temporal value, written as 0.25.0 wrote it" in {
    val cast = WriteDates.cast(ListMap[String, Any]("id" -> "t1", "kw" -> text), tree("kw")())
    cast("kw") shouldBe a[ZonedDateTime]
    cast("id") shouldBe "t1"
    written(cast).get("kw").asText() shouldBe "2025-01-06T10:15:30+02:00"
  }

  it should "cast a date-only text into a date" in {
    val cast = WriteDates.cast(ListMap[String, Any]("kd" -> "2025-01-06"), tree("kd")())
    cast("kd") shouldBe LocalDate.of(2025, 1, 6)
    written(cast).get("kd").asText() shouldBe "2025-01-06"
  }

  it should "leave a typed, null, numeric or absent value and answer the row itself" in {
    val row = ListMap[String, Any](
      "id" -> "t1",
      "kw" -> ZonedDateTime.parse("2025-01-06T10:15:30+02:00"),
      "kz" -> null,
      "ep" -> 1736151330000L
    )
    WriteDates.cast(
      row,
      tree("kw", "kz", "ep", "kd")("obj" -> tree("at")())
    ) should be theSameInstanceAs row
  }

  it should "keep a text the ISO parse refuses as it is" in {
    val row = ListMap[String, Any]("id" -> "t1", "ks" -> "2025-01-06 10:15:30")
    WriteDates.cast(row, tree("ks")()) should be theSameInstanceAs row
  }

  it should "cast a list of texts element by element" in {
    WriteDates.cast(ListMap[String, Any]("ka" -> List(text, text2)), tree("ka")())("ka") match {
      case l: List[_] =>
        l.map(_.asInstanceOf[ZonedDateTime].toInstant.toEpochMilli) shouldBe
          List(1736151330000L, 1736237730000L)
      case other => fail(s"expected a list, got $other")
    }
  }

  it should "cast a nested map and a list of maps element by element" in {
    val row = ListMap[String, Any](
      "id"    -> "t1",
      "obj"   -> ListMap[String, Any]("n" -> 1, "at" -> text),
      "items" -> List(ListMap[String, Any]("at" -> text), ListMap[String, Any]("at" -> text2))
    )
    val cast = WriteDates.cast(
      row,
      tree("obj.at", "items.at")("obj" -> tree("at")(), "items" -> tree("at")())
    )
    sub(cast, "obj")("at") shouldBe a[ZonedDateTime]
    sub(cast, "obj")("n") shouldBe 1
    sub(cast, "obj").keys.toList shouldBe List("n", "at")
    cast("items") match {
      case l: List[_] =>
        l.map(_.asInstanceOf[Map[String, Any]]("at").getClass) shouldBe
          List(classOf[ZonedDateTime], classOf[ZonedDateTime])
      case other => fail(s"expected a list, got $other")
    }
  }

  it should "cast a flat dotted key" in {
    WriteDates.cast(
      ListMap[String, Any]("id" -> "t1", "obj.at" -> text),
      tree("obj.at")("obj"      -> tree("at")())
    )("obj.at") shouldBe a[ZonedDateTime]
  }

  it should "reach every spelling: the nested text beside the normalizer's null flat key (R8)" in {
    val row = ListMap[String, Any](
      "id"     -> "t1",
      "obj.at" -> null,
      "obj"    -> ListMap[String, Any]("at" -> text)
    )
    val cast = WriteDates.cast(row, tree("obj.at")("obj" -> tree("at")()))
    cast.keys.toList shouldBe List("id", "obj.at", "obj")
    Option(cast("obj.at")) shouldBe None
    sub(cast, "obj")("at") shouldBe a[ZonedDateTime]
  }

  it should "keep the keys in their order" in {
    val row = ListMap[String, Any]("a" -> 1, "kw" -> text, "b" -> 2, "c" -> 3)
    WriteDates.cast(row, tree("kw")()).keys.toList shouldBe List("a", "kw", "b", "c")
  }

  it should "cast two, then three texts of a row, keeping the keys in their order" in {
    val two = WriteDates.cast(
      ListMap[String, Any]("a" -> 1, "kw" -> text, "b" -> 2, "kz" -> text2),
      tree("kw", "kz")()
    )
    two.keys.toList shouldBe List("a", "kw", "b", "kz")
    two.values.map(_.getClass).toList shouldBe
    List(classOf[Integer], classOf[ZonedDateTime], classOf[Integer], classOf[ZonedDateTime])
    val three = WriteDates.cast(
      ListMap[String, Any]("ky" -> text2, "a" -> 1, "kw" -> text, "kz" -> text2),
      tree("kw", "kz", "ky")()
    )
    three.keys.toList shouldBe List("ky", "a", "kw", "kz")
    three.values.map(_.getClass).toList shouldBe
    List(classOf[ZonedDateTime], classOf[Integer], classOf[ZonedDateTime], classOf[ZonedDateTime])
  }

  // ---------------------------------------------------------------------------------------------
  // AC7 -- the cast set is built once per write, for a small part of what parsing the write costs.
  // The budget is a share of a cost read beside it, not a number of µs: a slower machine slows both.
  // The release build instruments this suite for coverage, which multiplies the cast set by 7 and
  // leaves the parse as it is: 0.8 % of the parse, then 3 %, on one machine. The 50 µs ceiling this
  // replaces failed there (51.2 µs) with no slower code.
  // ---------------------------------------------------------------------------------------------

  behavior of "WriteDates.target and WriteDates.of"

  it should "build a write's cast set for at most a tenth of its statement's parse (warm)" in {
    val t6 = table(
      "tf1e_t6",
      s""""id": {"type": "keyword"}, "kw": ${date()}, "d": ${date()}, "ts": ${date()},
         | "dsp": ${date("yyyy-MM-dd HH:mm:ss")}, "n": {"type": "long"}""".stripMargin
    )
    val q6 = "SELECT id, kw, k1 AS d, ts, dsp, n FROM tf1e_src"
    val t11 = table(
      "tf1e_t11",
      s""""id": {"type": "keyword"}, "kw": ${date()}, "kz": ${date()},
         | "kd": ${date("yyyy-MM-dd")}, "ks": ${date("yyyy-MM-dd HH:mm:ss")}, "d": ${date()},
         | "obj": {"properties": {"at": ${date()}, "dt": ${date()}}},
         | "km": {"type": "keyword", "fields": {"d": ${date()}}},
         | "kc": {"type": "keyword", "copy_to": "kc2"}, "kc2": ${date()},
         | "n": {"type": "long"}""".stripMargin
    )
    val q11 =
      "SELECT id, kw, kz, kd, ks, day AS d, obj, k1 AS km, k2 AS kc, ts AS kc2, n FROM tf1e_src"
    // (cast set, parse) in µs, each the median of 15 samples taken in turn, so that both see the
    // same load
    def micros(t: Schema, sql: String): (Double, Double) = {
      val s = statement(sql)
      var sink = 0L
      def once(): Unit =
        WriteDates.target(t).flatMap(WriteDates.of(s, _)).foreach(d => sink += d.dates.size)
      def parse(): Unit = sink += statement(sql, typed = false).select.fields.size
      def sample(times: Int)(body: () => Unit): Double = {
        val t0 = System.nanoTime()
        var i = 0
        while (i < times) { body(); i += 1 }
        (System.nanoTime() - t0).toDouble / 1000.0 / times
      }
      sample(10000)(() => once())
      sample(500)(() => parse())
      val samples = (1 to 15).map(_ => (sample(1000)(() => once()), sample(20)(() => parse())))
      sink should be > 0L
      (samples.map(_._1).sorted.apply(7), samples.map(_._2).sorted.apply(7))
    }
    val (m6, p6) = micros(t6, q6)
    val (m11, p11) = micros(t11, q11)
    // scalastyle:off println
    println(
      "WRITEDATES-OF-MICRO " +
      "t6=%.2fus t11=%.2fus parse6=%.2fus parse11=%.2fus"
        .formatLocal(java.util.Locale.ROOT, m6, m11, p6, p11)
    )
    // scalastyle:on println
    m6 should be <= p6 / 10
    m11 should be <= p11 / 10
  }
}
