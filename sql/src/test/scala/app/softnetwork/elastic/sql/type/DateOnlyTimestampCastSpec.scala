package app.softnetwork.elastic.sql.`type`

import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.SingleSearch
import app.softnetwork.elastic.sql.schema.{Column, Table}
import app.softnetwork.elastic.sql.{PainlessContext, PainlessContextType}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** A date-only string cast to TIMESTAMP or DATETIME is the midnight it starts, as DuckDB and
  * PostgreSQL cast `'2024-01-03'`: `ISO_DATE_TIME` requires a time, so `CAST(kd AS TIMESTAMP)` over
  * a keyword holding `2024-01-03` threw on every document and failed the statement. Per document it
  * is ONE length test on the operand, bound once; a literal is decided when the script renders. The
  * whole reading is pinned in [[TextToTemporalSpec]].
  */
class DateOnlyTimestampCastSpec extends AnyFlatSpec with Matchers {

  private val schema: Table = Table("t", columns = List(Column("kd", SQLTypes.Keyword)))

  private def scriptOf(
    sql: String,
    contextType: PainlessContextType = PainlessContextType.Query
  ): String = Parser(sql) match {
    case Right(ss: SingleSearch) =>
      val ctx = PainlessContext(contextType)
      val body = ss.update(Some(schema)).select.fields.head.painless(Some(ctx))
      s"$ctx$body"
    case other => fail(s"[$sql] expected a SingleSearch, got $other")
  }

  "a keyword cast to TIMESTAMP" should "read a date-only value as its midnight" in {
    scriptOf("SELECT CAST(kd AS TIMESTAMP) FROM t") shouldBe
    "def param1 = (doc['kd'].size() == 0 ? null : doc['kd'].value); " +
    "def param2 = (param1 == null ? null : String.valueOf(param1).trim()); " +
    "def param3 = (param2 != null ? (def)(param2.length() < 11 ? (param1.endsWith(param2) ? LocalDate.parse(param2.replace(\"/\", \"-\"), (param2.length() == 10 ? DateTimeFormatter.ISO_LOCAL_DATE : DateTimeFormatter.ofPattern(\"uuuu-M-d\").withResolverStyle(ResolverStyle.STRICT))) : LocalDate.parse(param1)).atStartOfDay(ZoneId.of('Z')) : ZonedDateTime.parse((param2.charAt(4) == (char) \"/\" ? param2.replace(\"/\", \"-\") : param2).replace(\" \", \"T\"), (param2.indexOf(\":\") == 13 && param2.charAt(param2.length() - 3) > 45 && param2.charAt(param2.length() - 5) > 45 ? DateTimeFormatter.ISO_DATE_TIME : new DateTimeFormatterBuilder().appendPattern(\"uuuu-M-d'T'H:m[:s]\").appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true).appendPattern(\"[XXX][X]['['VV']']\").toFormatter().withResolverStyle(ResolverStyle.STRICT)).withZone(ZoneId.of('Z'))).withZoneSameInstant(ZoneId.of('Z'))) : null); " +
    "param3"
  }

  "a keyword cast to DATETIME" should "read a date-only value as its midnight" in {
    scriptOf("SELECT CAST(kd AS DATETIME) FROM t") shouldBe
    "def param1 = (doc['kd'].size() == 0 ? null : doc['kd'].value); " +
    "def param2 = (param1 == null ? null : String.valueOf(param1).trim()); " +
    "def param3 = (param2 != null ? (def)(param2.length() < 11 ? (param1.endsWith(param2) ? LocalDate.parse(param2.replace(\"/\", \"-\"), (param2.length() == 10 ? DateTimeFormatter.ISO_LOCAL_DATE : DateTimeFormatter.ofPattern(\"uuuu-M-d\").withResolverStyle(ResolverStyle.STRICT))) : LocalDate.parse(param1)).atStartOfDay() : LocalDateTime.parse((param2.charAt(4) == (char) \"/\" ? param2.replace(\"/\", \"-\") : param2).replace(\" \", \"T\"), (param2.indexOf(\":\") == 13 && param2.charAt(param2.length() - 3) > 45 && param2.charAt(param2.length() - 5) > 45 ? DateTimeFormatter.ISO_DATE_TIME : new DateTimeFormatterBuilder().appendPattern(\"uuuu-M-d'T'H:m[:s]\").appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true).appendPattern(\"[XXX][X]['['VV']']\").toFormatter().withResolverStyle(ResolverStyle.STRICT)))) : null); " +
    "param3"
  }

  "a date-only literal" should "be completed when the script renders" in {
    scriptOf("SELECT CAST('2024-01-03' AS TIMESTAMP) FROM t") shouldBe
    "def param1 = ZonedDateTime.parse((\"2024-01-03T00:00:00\").replace(\" \", \"T\"), DateTimeFormatter.ISO_DATE_TIME.withZone(ZoneId.of('Z'))); " +
    "param1"
    // a literal with a time renders as it did
    scriptOf("SELECT CAST('2024-01-03 10:00:00' AS TIMESTAMP) FROM t") shouldBe
    "def param1 = ZonedDateTime.parse((\"2024-01-03 10:00:00\").replace(\" \", \"T\"), DateTimeFormatter.ISO_DATE_TIME.withZone(ZoneId.of('Z'))); " +
    "param1"
  }

  /** The completion parses: `'2024-01-03'` + `T00:00:00` is what `ISO_DATE_TIME` reads, and a
    * date-time is untouched.
    */
  "the completed text" should "parse with the formatter the script uses" in {
    val f = java.time.format.DateTimeFormatter.ISO_DATE_TIME.withZone(java.time.ZoneId.of("Z"))
    def complete(s: String): String = if (s.length == 10) s + "T00:00:00" else s
    java.time.ZonedDateTime.parse(complete("2024-01-03").replace(" ", "T"), f).toString shouldBe
    "2024-01-03T00:00Z"
    java.time.ZonedDateTime
      .parse(complete("2024-01-03 10:15:00").replace(" ", "T"), f)
      .toString shouldBe "2024-01-03T10:15Z"
  }

  "an ingest processor" should "read it as a query does" in {
    // it failed a date-only text, which the computed column's `ignore_failure` stored as nothing
    scriptOf("SELECT CAST(kd AS TIMESTAMP) FROM t", PainlessContextType.Processor) shouldBe
    "def param1 = ctx.kd; " +
    "def param2 = (param1 == null ? null : String.valueOf(param1).trim()); " +
    "def param3 = (param2 != null ? (def)(param2.length() < 11 ? (param1.endsWith(param2) ? LocalDate.parse(param2.replace(\"/\", \"-\"), (param2.length() == 10 ? DateTimeFormatter.ISO_LOCAL_DATE : DateTimeFormatter.ofPattern(\"uuuu-M-d\").withResolverStyle(ResolverStyle.STRICT))) : LocalDate.parse(param1)).atStartOfDay(ZoneId.of('Z')) : ZonedDateTime.parse((param2.charAt(4) == (char) \"/\" ? param2.replace(\"/\", \"-\") : param2).replace(\" \", \"T\"), (param2.indexOf(\":\") == 13 && param2.charAt(param2.length() - 3) > 45 && param2.charAt(param2.length() - 5) > 45 ? DateTimeFormatter.ISO_DATE_TIME : new DateTimeFormatterBuilder().appendPattern(\"uuuu-M-d'T'H:m[:s]\").appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true).appendPattern(\"[XXX][X]['['VV']']\").toFormatter().withResolverStyle(ResolverStyle.STRICT)).withZone(ZoneId.of('Z'))).withZoneSameInstant(ZoneId.of('Z'))) : null); " +
    "param3"
  }
}
