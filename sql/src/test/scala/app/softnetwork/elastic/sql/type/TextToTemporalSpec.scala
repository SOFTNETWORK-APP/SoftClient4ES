package app.softnetwork.elastic.sql.`type`

import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.{CreateTable, SingleSearch}
import app.softnetwork.elastic.sql.schema.{Column, Table}
import app.softnetwork.elastic.sql.{PainlessContext, PainlessContextType}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.format.{DateTimeFormatter, DateTimeFormatterBuilder, ResolverStyle}
import java.time.temporal.ChronoField
import java.time.{LocalDate, LocalDateTime, LocalTime, ZoneId, ZonedDateTime}
import scala.util.Try

/** A text read as a DATE, a TIME, a DATETIME or a TIMESTAMP: the spellings DuckDB 1.5.5 converts,
  * one reading for a `CAST`, a `TRY_CAST` and every other consumer, in a query and in an ingest
  * processor.
  *
  * A `TRY_CAST` runs it INSIDE its `try`: bound as a parameter of the script, it ran before, and
  * one text that does not convert failed the whole search ("Text 'zzz' could not be parsed at index
  * 0") where SQL answers NULL for that row.
  *
  * The scripts are executed on every major by `NullSemanticsPainlessSpec` (testkit), value by
  * value.
  */
class TextToTemporalSpec extends AnyFlatSpec with Matchers {

  private val schema: Table = Table(
    "t",
    columns =
      List(Column("s", SQLTypes.Keyword), Column("n", SQLTypes.Int), Column("d", SQLTypes.Date))
  )

  private def scriptOf(
    expression: String,
    contextType: PainlessContextType = PainlessContextType.Query
  ): String = Parser(s"SELECT $expression FROM t") match {
    case Right(ss: SingleSearch) =>
      val ctx = PainlessContext(contextType)
      val body = ss.update(Some(schema)).select.fields.head.painless(Some(ctx))
      s"$ctx$body"
    case other => fail(s"[$expression] expected a SingleSearch, got $other")
  }

  private def processorOf(columnType: String, expression: String): String =
    Parser(
      s"CREATE TABLE t (s KEYWORD, n INT, d DATE, c $columnType SCRIPT AS ($expression))"
    ) match {
      case Right(ct: CreateTable) =>
        ct.schema.columns
          .find(_.name == "c")
          .flatMap(_.script)
          .map(_.source)
          .getOrElse(fail(s"no script processor for [$expression]"))
      case other => fail(s"[$expression] expected a CreateTable, got $other")
    }

  private val doc = "def param1 = (doc['s'].size() == 0 ? null : doc['s'].value); "

  /** The text without the spaces around it, `param2` of the text `param1`. */
  private val trimmed = "def param2 = (param1 == null ? null : String.valueOf(param1).trim()); "

  private val day =
    """LocalDate.parse(param2.replace("/", "-"), (param2.length() == 10 ? DateTimeFormatter.ISO_LOCAL_DATE : DateTimeFormatter.ofPattern("uuuu-M-d").withResolverStyle(ResolverStyle.STRICT)))"""

  /** The day a date-time starts at: a date followed by a space is refused. */
  private val startDay = s"(param1.endsWith(param2) ? $day : LocalDate.parse(param1))"

  private val dateTime =
    """(param2.charAt(4) == (char) "/" ? param2.replace("/", "-") : param2).replace(" ", "T"), (param2.indexOf(":") == 13 && param2.charAt(param2.length() - 3) > 45 && param2.charAt(param2.length() - 5) > 45 ? DateTimeFormatter.ISO_DATE_TIME : new DateTimeFormatterBuilder().appendPattern("uuuu-M-d'T'H:m[:s]").appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true).appendPattern("[XXX][X]['['VV']']").toFormatter().withResolverStyle(ResolverStyle.STRICT))"""

  /** What each type reads of the text `param2`, not NULL. */
  private val reads: Seq[(String, String)] = Seq(
    "DATE" ->
    s"(param2.length() < 11 ? $day : LocalDateTime.parse($dateTime).toLocalDate())",
    "TIME" ->
    (s"""(param2.indexOf(":") > 7 ? LocalDateTime.parse($dateTime).toLocalTime() : """ +
    """LocalTime.parse((param2.indexOf(":") == 1 ? "0" + param2 : param2), DateTimeFormatter.ISO_LOCAL_TIME))"""),
    "DATETIME" ->
    s"(param2.length() < 11 ? $startDay.atStartOfDay() : LocalDateTime.parse($dateTime))",
    "TIMESTAMP" ->
    (s"(param2.length() < 11 ? $startDay.atStartOfDay(ZoneId.of('Z')) : " +
    s"ZonedDateTime.parse($dateTime.withZone(ZoneId.of('Z'))).withZoneSameInstant(ZoneId.of('Z')))")
  )

  /** What a `CAST` binds: a text that does not convert throws. */
  private val readings: Seq[(String, String)] =
    reads.map { case (to, read) => to -> s"(param2 != null ? (def)$read : null)" }

  private val maySpellDate =
    "param2.length() > 7 && (param2.charAt(4) == 45 || param2.charAt(4) == 47) && " +
    "(param2.charAt(6) < 48 || param2.charAt(7) < 48) && " +
    """(param2.length() < 11 || param2.indexOf(":") > 9)"""

  private val maySpellTime =
    """param2.indexOf(":") > 0 && param2.charAt(0) < 58 && """ +
    """(param2.indexOf(":") < 8 || (param2.charAt(4) == 45 || param2.charAt(4) == 47))"""

  /** What a `TRY_CAST` runs in its `try`: a text that is no date from its first characters is NULL
    * before any parse.
    */
  private val safeReadings: Seq[(String, String)] =
    reads.map { case (to, read) =>
      val maySpell = if (to == "TIME") maySpellTime else maySpellDate
      to -> s"(param2 != null && $maySpell ? (def)$read : null)"
    }

  /** The reading of a literal without spaces around it: `param1` is its trimmed text. */
  private def ofLiteral(reading: String): String =
    reading.replace(startDay, day).replace("param2", "param1")

  "a text cast to a date type" should "be read once per document, in a query and in a processor" in {
    readings.foreach { case (to, reading) =>
      withClue(s"$to: ") {
        scriptOf(s"CAST(s AS $to)") shouldBe s"$doc${trimmed}def param3 = $reading; param3"
        scriptOf(s"s::$to") shouldBe s"$doc${trimmed}def param3 = $reading; param3"
        processorOf(to, s"CAST(s AS $to)") shouldBe
        s"def param1 = ctx.s; ${trimmed}def param3 = $reading; ctx.c = param3"
      }
    }
  }

  it should "be read by the JDK's constant formatters, so a common spelling builds none" in {
    // `ofPattern` builds a formatter on every document: the one of the padded date is gone
    readings.foreach { case (to, reading) =>
      withClue(s"$to: ") {
        reading should not include "yyyy"
        if (to == "TIME") reading should include("DateTimeFormatter.ISO_LOCAL_TIME")
        else reading should include("DateTimeFormatter.ISO_LOCAL_DATE")
        reading should include("DateTimeFormatter.ISO_DATE_TIME")
      }
    }
  }

  "TRY_CAST of a text to a date type" should "read it inside its try, so a failure is NULL" in {
    safeReadings.foreach { case (to, reading) =>
      val hoisted = s"def safe1 = null; try { safe1 = $reading; } catch (Exception e) {} "
      withClue(s"$to: ") {
        scriptOf(s"TRY_CAST(s AS $to)") shouldBe s"$doc$trimmed${hoisted}safe1"
        scriptOf(s"SAFE_CAST(s AS $to)") shouldBe s"$doc$trimmed${hoisted}safe1"
        processorOf(to, s"TRY_CAST(s AS $to)") shouldBe
        s"def param1 = ctx.s; $trimmed${hoisted}ctx.c = safe1"
      }
    }
  }

  /** A literal converts itself to the type it is cast to; to a date, as a parameter of the script:
    * one that does not convert failed the search instead of answering NULL.
    */
  it should "read a literal inside its try too, whether it spells a date or not" in {
    scriptOf("TRY_CAST('2025-01-10' AS DATE)") shouldBe
    """def safe1 = null; try { safe1 = LocalDate.parse(("2025-01-10").replace("/", "-"), DateTimeFormatter.ofPattern("yyyy-MM-dd")); } catch (Exception e) {} safe1"""
    Seq("zzz" -> "DATE", "2025-02-30" -> "TIMESTAMP", "9:05" -> "TIME").foreach { case (text, to) =>
      withClue(s"'$text' AS $to: ") {
        scriptOf(s"TRY_CAST('$text' AS $to)") shouldBe
        "def param1 = \"" + text + "\"; def safe1 = null; try { safe1 = " +
        ofLiteral(safeReadings.toMap.apply(to)) + "; } catch (Exception e) {} safe1"
      }
    }
    // a literal to a number is converted there as it was
    scriptOf("TRY_CAST('abc' AS INT)") shouldBe
    """def safe1 = null; try { safe1 = Integer.parseInt("abc").intValue(); } catch (Exception e) {} safe1"""
  }

  private def tries(script: String): Int = script.sliding("try {".length).count(_ == "try {")

  /** Every statement of `script` that can parse a text, and is not inside a `try`. */
  private def parsesOutsideTry(script: String): Seq[String] =
    "try \\{.*?\\} catch \\(Exception e\\) \\{\\}".r
      .replaceAllIn(script, "")
      .split(";")
      .toSeq
      .filter(_.contains(".parse("))

  it should "read it there wherever the TRY_CAST sits, over a compound operand and a literal too" in {
    Seq(
      "TRY_CAST(REPLACE(s, '.', '-') AS DATE)",
      "TRY_CAST(CONCAT(s, '-01') AS TIMESTAMP)",
      "COALESCE(TRY_CAST(s AS DATE), TRY_CAST(CONCAT(s, '-01') AS DATE))",
      "CASE WHEN TRY_CAST(s AS TIMESTAMP) > CURRENT_TIMESTAMP THEN 1 ELSE 0 END",
      "TRY_CAST(CASE WHEN n > 0 THEN s END AS DATE)",
      "YEAR(TRY_CAST(s AS DATE))",
      "CAST(TRY_CAST(s AS DATE) AS TIMESTAMP)",
      "TRY_CAST('2025-01-10' AS DATE)",
      "TRY_CAST('zzz' AS DATE)",
      "TRY_CAST('2025-02-30' AS TIMESTAMP)"
    ).foreach { e =>
      val script = scriptOf(e)
      withClue(s"[$e] $script: ") {
        script should include("try { safe1 = ")
        parsesOutsideTry(script) shouldBe empty
      }
    }
  }

  it should "leave a plain CAST inside its operand to fail, as in DuckDB" in {
    parsesOutsideTry(scriptOf("TRY_CAST(CAST(s AS DATE) AS TIMESTAMP)")) should have size 1
  }

  /** The conversion of a temporal by the class its value has, `x` its name. */
  private def toTimestamp(x: String): String =
    s"($x == null ? null : $x instanceof LocalDate ? $x.atStartOfDay(ZoneId.of('Z')) : " +
    s"$x instanceof LocalDateTime ? $x.atZone(ZoneId.of('Z')) : " +
    s"$x.toInstant().atZone(ZoneId.of('Z')))"

  private def toDate(x: String): String =
    s"($x == null ? null : $x instanceof LocalDate ? $x : " +
    s"$x instanceof LocalDateTime ? $x.toLocalDate() : " +
    s"$x.toInstant().atZone(ZoneId.of('Z')).toLocalDate())"

  it should "convert what a function made of the text, never read that as a text" in {
    // read as a text, each of these threw on every row, and the `try` answered NULL for it
    scriptOf("TRY_CAST(CAST(s AS DATE) AS TIMESTAMP)") should endWith(
      s"def safe1 = null; try { safe1 = ${toTimestamp("param3")}; } catch (Exception e) {} safe1"
    )
    scriptOf("TRY_CAST(DATE_PARSE(s, '%d/%m/%Y') AS TIMESTAMP)") should include(
      ".atStartOfDay(ZoneId.of('Z'))"
    )
    scriptOf("TRY_CAST(LENGTH(s) AS DOUBLE)") should include("((double) ")
    scriptOf("TRY_CAST(CAST(s AS INT) AS DOUBLE)") should include("((double) param2)")
    // a function that answers a text is read as one
    scriptOf("TRY_CAST(SUBSTRING(s, 1, 10) AS DATE)") should include("LocalDate.parse(")
    scriptOf("TRY_CAST(TRIM(s) AS DOUBLE)") should include("Double.parseDouble(")
  }

  /** `DATE_ADD` declares a DATE and `DATE_TRUNC` a TEMPORAL, and both answer the class of what they
    * are applied to: a conversion that believed the declaration called `atStartOfDay` on a
    * `ZonedDateTime` -- NULL on every row under a TRY_CAST -- or left a `LocalDate` in a TIMESTAMP.
    */
  "a cast of a date function over a text" should "convert the class its value has" in {
    for {
      of             <- Seq("CAST(s AS DATE)", "CAST(s AS TIMESTAMP)")
      f              <- Seq(s"DATE_ADD($of, INTERVAL 1 DAY)", s"DATE_TRUNC($of, MONTH)")
      (to, expected) <- Seq("TIMESTAMP" -> toTimestamp("param4"), "DATE" -> toDate("param4"))
    } withClue(s"$f AS $to: ") {
      scriptOf(s"CAST($f AS $to)") should endWith(expected)
      scriptOf(s"TRY_CAST($f AS $to)") should include(s"try { safe1 = $expected; }")
      // an ingest processor hands it a `java.time` value too
      processorOf(to, s"CAST($f AS $to)") should include("instanceof LocalDate ? ")
    }
  }

  it should "keep the time of day DATE_ADD moves" in {
    // converted to the DATE it declares, `2025-01-10 10:30:00` and one day made January 11, 00:00
    Seq("DATE_ADD" -> ".plus(", "DATE_SUB" -> ".minus(").foreach { case (f, method) =>
      val script = scriptOf(s"$f(CAST(s AS TIMESTAMP), INTERVAL 1 DAY)")
      withClue(s"$f: $script: ") {
        script should endWith(
          s"(param3 == null) ? null : (def)(param3${method}1, ChronoUnit.DAYS))"
        )
      }
    }
  }

  it should "be read by its class by the function around it" in {
    for (of <- Seq("s", "n"); moved = s"DATE_ADD(CAST($of AS TIMESTAMP), INTERVAL 1 DAY)") {
      // a month that starts at 10:30 was a group of its own
      withClue(s"[$of] ") {
        scriptOf(s"DATE_TRUNC($moved, MONTH)") should include(
          ".withDayOfMonth(1).truncatedTo(ChronoUnit.DAYS)"
        )
        // the last step: reading the text calls `atStartOfDay` too
        def lastStep(sql: String): String = scriptOf(sql).split("; ").last
        lastStep(s"DATE_TRUNC($moved, DAY)") should (
          include(".truncatedTo(ChronoUnit.DAYS)") and not include "atStartOfDay"
        )
        lastStep(s"DATETIME_ADD($moved, INTERVAL 1 HOUR)") should (
          include(".plus(1, ChronoUnit.HOURS)") and not include "atStartOfDay"
        )
        scriptOf(s"CAST($moved AS DATE)") should include("toLocalDate()")
      }
    }
    // a DATE stays one
    scriptOf("DATE_TRUNC(DATE_ADD(CAST(s AS DATE), INTERVAL 1 DAY), MONTH)") should not include
    "truncatedTo"
    // over a column too, a date-time whatever it declares
    Seq("MONTH" -> ".withDayOfMonth(1).truncatedTo(", "DAY" -> ".truncatedTo(").foreach {
      case (unit, truncated) =>
        scriptOf(s"DATE_TRUNC(DATE_ADD(d, INTERVAL 1 DAY), $unit)") should (
          include(truncated) and not include "atStartOfDay"
        )
    }
  }

  it should "be told from a temporal made of no column, converted once" in {
    Seq("CAST(CURRENT_TIMESTAMP AS BIGINT)", "CONVERT(CURRENT_TIMESTAMP, BIGINT)").foreach { sql =>
      val script = scriptOf(sql)
      withClue(s"[$sql] $script: ") {
        script should endWith("param1.toInstant().toEpochMilli()")
        script should not include "instanceof"
      }
    }
    // read as a number, it was NULL on every row
    val tried = scriptOf("TRY_CAST(CURRENT_TIMESTAMP AS BIGINT)")
    tried should include("param1.toInstant().toEpochMilli()")
    tried should not include "instanceof"
  }

  it should "stay a DATE in a computed column, and under what reads its class" in {
    // stored with its time of day, one day made several groups
    processorOf(
      "DATE",
      "DATE_ADD(DATETIME_PARSE(s, '%Y-%m-%d %H:%i:%s'), INTERVAL 1 DAY)"
    ) should include(".toLocalDate().plus(1, ChronoUnit.DAYS)")
    // converted here, a comparison converted it a second time
    scriptOf("DATETIME_ADD(DATE_TRUNC(CAST(d AS DATE), MONTH), INTERVAL 1 DAY)") should not include
    "atStartOfDay"
  }

  "a part of a TRY_CAST of a literal" should "be NULL when the literal is no date" in {
    scriptOf("YEAR(TRY_CAST('zzz' AS DATE))") should include("== null) ? null : (def)(")
    scriptOf("DATE_ADD(TRY_CAST('zzz' AS DATE), INTERVAL 1 DAY)") should include(
      "== null) ? null : (def)("
    )
  }

  it should "fail as the text does where SQL has no such conversion" in {
    // a date under an INT label, without an error, is what the value itself would have answered
    scriptOf("CAST(CAST(s AS DATE) AS INT)") should include("Integer.parseInt(param3)")
    scriptOf("CAST(CAST(s AS INT) AS TIME)") should include("LocalTime.parse(")
  }

  /** CHAR is a text that is no VARCHAR: the conversion of a text cast to it found no arm, and the
    * text itself came out under an INT, a DATE or a DOUBLE label.
    */
  "a text cast to CHAR" should "still be converted as a text" in {
    Seq(
      "CAST(CAST(s AS CHAR(10)) AS INT)"    -> ("INT"    -> "Integer.parseInt("),
      "CAST(CAST(s AS CHAR(10)) AS DATE)"   -> ("DATE"   -> "LocalDate.parse("),
      "TRY_CAST(CAST(s AS CHAR) AS DOUBLE)" -> ("DOUBLE" -> "Double.parseDouble(")
    ).foreach { case (e, (to, parse)) =>
      withClue(s"[$e] ") {
        scriptOf(e) should include(parse)
        processorOf(to, e) should include(parse)
      }
    }
  }

  // ------------------------------------------------------------- a function that answers NULL

  "a cast of a function of a NULL column" should "be NULL, never fail the statement" in {
    // the operand names no column, so nothing said it could be NULL: `parseDouble` of a null
    scriptOf("CAST(REPLACE(s, ',', '.') AS DOUBLE)") shouldBe
    doc + """def param2 = (param1 == null) ? null : param1.replace(",", "."); """ +
    "(param2 != null ? (def)(Double.parseDouble(param2).doubleValue()) : null)"
    Seq(
      "CAST(TRIM(s) AS INT)"                                      -> "Integer.parseInt(param2)",
      "CAST(UPPER(s) AS DOUBLE)"                                  -> "Double.parseDouble(param2)",
      "CAST(SUBSTRING(s, 1, 2) AS BIGINT)"                        -> "Long.parseLong(param2)",
      "CAST(LENGTH(s) AS DOUBLE)"                                 -> "((double) param2)",
      "CAST(CAST(REPLACE(s, ',', '.') AS DOUBLE) AS INT)"         -> "((int) param3)",
      "CAST(CAST(CASE WHEN n > 0 THEN '5' END AS INT) AS DOUBLE)" -> "((double) "
    ).foreach { case (e, conversion) =>
      val script = scriptOf(e)
      withClue(s"[$e] $script: ") {
        script should include(conversion)
        val value = script.substring(script.lastIndexOf("; ") + 2)
        value should startWith regex """\(param\d+ != null \? """
      }
    }
  }

  it should "keep its bytes where the operand is never NULL" in {
    Seq("CONCAT(s, '1')", "CONCAT('1', '2')").foreach { operand =>
      val rendered = scriptOf(operand)
      val (declared, body) = rendered.splitAt(rendered.lastIndexOf("; ") match {
        case -1 => 0
        case i  => i + 2
      })
      withClue(s"[$operand] ") {
        scriptOf(s"CAST($operand AS DOUBLE)") shouldBe
        s"${declared}Double.parseDouble($body).doubleValue()"
      }
    }
    scriptOf("CAST('5' AS INT)") shouldBe """Integer.parseInt("5").intValue()"""
  }

  it should "keep the bytes of an ingest processor, whose failure stores nothing" in {
    processorOf("DOUBLE", "CAST(REPLACE(s, ',', '.') AS DOUBLE)") shouldBe
    """def param1 = ctx.s; ctx.c = Double.parseDouble((param1 == null) ? null : param1.replace(",", ".")).doubleValue()"""
  }

  // ------------------------------------------------------------- one parse

  "TRY_CAST" should "read one text once, however often the script names it" in {
    val script = scriptOf(
      "CASE WHEN TRY_CAST(s AS DATE) > '2025-01-01' AND TRY_CAST(s AS DATE) < '2025-02-01' " +
      "THEN TRY_CAST(s AS DATE) END"
    )
    withClue(script) {
      tries(script) shouldBe 1
    }
    // another type is another value
    tries(scriptOf("COALESCE(TRY_CAST(s AS DATE), TRY_CAST(s AS TIMESTAMP))")) shouldBe 2
  }

  it should "guard what converts its NULL" in {
    // the operand is no column, so nothing else says it can be NULL
    scriptOf("CAST(TRY_CAST('zzz' AS DATE) AS TIMESTAMP)") should endWith(
      "def param2 = safe1; (param2 != null ? param2.atStartOfDay(ZoneId.of('Z')) : null)"
    )
  }

  "a literal" should "keep the strict reading when it spells an ISO date" in {
    scriptOf("CAST('2025-01-10' AS DATE)") shouldBe
    """def param1 = LocalDate.parse(("2025-01-10").replace("/", "-"), DateTimeFormatter.ofPattern("yyyy-MM-dd")); param1"""
    scriptOf("CAST('2025/01/10' AS DATE)") shouldBe
    """def param1 = LocalDate.parse(("2025/01/10").replace("/", "-"), DateTimeFormatter.ofPattern("yyyy-MM-dd")); param1"""
    scriptOf("CAST('10:30' AS TIME)") shouldBe
    """def param1 = LocalTime.parse("10:30", DateTimeFormatter.ISO_LOCAL_TIME); param1"""
    scriptOf("CAST('2025-01-10 10:30:00' AS TIMESTAMP)") shouldBe
    """def param1 = ZonedDateTime.parse(("2025-01-10 10:30:00").replace(" ", "T"), DateTimeFormatter.ISO_DATE_TIME.withZone(ZoneId.of('Z'))); param1"""
    scriptOf("CAST('2025-01-10T10:30:00+01:00' AS DATETIME)") shouldBe
    """def param1 = LocalDateTime.parse(("2025-01-10T10:30:00+01:00").replace(" ", "T"), DateTimeFormatter.ISO_DATE_TIME); param1"""
    // one instant is one value: the parse answers an offset in UTC, and keeps a zone
    scriptOf("CAST('2025-01-10T10:30:00+01:00[Europe/Paris]' AS TIMESTAMP)") shouldBe
    """def param1 = ZonedDateTime.parse(("2025-01-10T10:30:00+01:00[Europe/Paris]").replace(" ", "T"), DateTimeFormatter.ISO_DATE_TIME.withZone(ZoneId.of('Z'))).withZoneSameInstant(ZoneId.of('Z')); param1"""
  }

  it should "be read as a column's text is when it spells another one" in {
    Seq(
      "2025-1-5"               -> "DATE",
      "2025-01-10 10:30:00"    -> "DATE",
      "2025/01/10"             -> "TIMESTAMP",
      "2025-01-10 10:30:00+02" -> "TIMESTAMP",
      "9:05"                   -> "TIME",
      // the strict ISO pattern read it as February 28
      "2025-02-30" -> "DATE"
    ).foreach { case (text, to) =>
      withClue(s"'$text' AS $to: ") {
        scriptOf(s"CAST('$text' AS $to)") shouldBe
        "def param1 = \"" + text + "\"; def param2 = " + ofLiteral(
          readings.toMap.apply(to)
        ) + "; param2"
      }
    }
    // with spaces around it, its trimmed text is a parameter of its own
    Seq("  2025-01-10  " -> "DATE", "  2025-01-10" -> "TIMESTAMP").foreach { case (text, to) =>
      withClue(s"'$text' AS $to: ") {
        scriptOf(s"CAST('$text' AS $to)") shouldBe
        "def param1 = \"" + text + "\"; def param2 = \"2025-01-10\"; def param3 = " +
        readings.toMap.apply(to) + "; param3"
      }
    }
  }

  // ------------------------------------------------------------- the spellings, by the JDK

  private val builder = """appendPattern\("([^"]*)"\)""".r

  /** The reading of `to`, its formatters built from the very patterns the script holds. The script
    * itself is executed by the testkit; this says which spelling a pattern reads before that.
    */
  private def read(text: String, to: String): Option[Any] = {
    val reading = readings.toMap.apply("TIMESTAMP")
    val Seq(head, tail) = builder.findAllMatchIn(reading).map(_.group(1)).toList
    val unpadded = new DateTimeFormatterBuilder()
      .appendPattern(head)
      .appendFraction(ChronoField.NANO_OF_SECOND, 0, 9, true)
      .appendPattern(tail)
      .toFormatter()
      .withResolverStyle(ResolverStyle.STRICT)
    val day = """ofPattern\("([^"]*)"\)""".r.findFirstMatchIn(reading).map(_.group(1)).get
    val t = text.trim
    def dayOf: LocalDate =
      LocalDate.parse(
        t.replace("/", "-"),
        if (t.length == 10) DateTimeFormatter.ISO_LOCAL_DATE
        else DateTimeFormatter.ofPattern(day).withResolverStyle(ResolverStyle.STRICT)
      )
    def iso: String = (if (t.charAt(4) == '/') t.replace("/", "-") else t).replace(" ", "T")
    def format: DateTimeFormatter =
      if (t.indexOf(":") == 13 && t.charAt(t.length - 3) > 45 && t.charAt(t.length - 5) > 45)
        DateTimeFormatter.ISO_DATE_TIME
      else unpadded
    val utc = ZoneId.of("Z")
    Try[Any](to match {
      case "DATE" =>
        if (t.length < 11) dayOf else LocalDateTime.parse(iso, format).toLocalDate
      case "TIME" =>
        if (t.indexOf(":") > 7) LocalDateTime.parse(iso, format).toLocalTime
        else
          LocalTime.parse(
            if (t.indexOf(":") == 1) "0" + t else t,
            DateTimeFormatter.ISO_LOCAL_TIME
          )
      case _ =>
        if (t.length < 11)
          (if (text.endsWith(t)) dayOf else LocalDate.parse(text)).atStartOfDay(utc)
        else ZonedDateTime.parse(iso, format.withZone(utc)).withZoneSameInstant(utc)
    }).toOption
  }

  /** What the script asks of a text before it parses it, under a TRY_CAST. */
  private def maySpell(text: String, to: String): Boolean = {
    val t = text.trim
    def year: Boolean = t.charAt(4) == 45 || t.charAt(4) == 47
    if (to == "TIME") t.indexOf(":") > 0 && t.charAt(0) < 58 && (t.indexOf(":") < 8 || year)
    else
      t.length > 7 && year && (t.charAt(6) < 48 || t.charAt(7) < 48) &&
      (t.length < 11 || t.indexOf(":") > 9)
  }

  "a text that is no date" should "be told from its first characters, without a parse" in {
    Seq(
      "",
      "   ",
      "zzz",
      "N/A",
      "unknown",
      "not a date at all",
      "20250110",
      "2025-01",
      "1736503200000",
      "10/01/2025",
      "10/1/2025",
      "10 January 2025",
      "1234-5678-9012",
      "550e8400-e29b-41d4-a716-446655440000",
      "2025-01-10zzz"
    ).foreach { text =>
      withClue(s"'$text': ") {
        maySpell(text, "DATE") shouldBe false
        read(text, "DATE") shouldBe None
        read(text, "TIMESTAMP") shouldBe None
      }
    }
    Seq("", "zzz", "1030", "noon: 12", "2025-01-10").foreach { text =>
      withClue(s"'$text': ") {
        maySpell(text, "TIME") shouldBe false
        read(text, "TIME") shouldBe None
      }
    }
  }

  "the formatters of a reading" should "read what DuckDB 1.5.5 converts to a DATE, and nothing else" in {
    Seq(
      "2025-01-10"                 -> "2025-01-10",
      "2025/01/10"                 -> "2025-01-10",
      "2025-1-5"                   -> "2025-01-05",
      "2025-01-10 10:30:00"        -> "2025-01-10",
      "2025-01-10T10:30:00"        -> "2025-01-10",
      "2025-01-10T10:30:00Z"       -> "2025-01-10",
      "2025-01-10 10:30:00+02"     -> "2025-01-10",
      "2025-01-10 10:30"           -> "2025-01-10",
      "  2025-01-10  "             -> "2025-01-10",
      "2025-01-10 10:30:00.123456" -> "2025-01-10",
      " 2025/01/10 10:30:00"       -> "2025-01-10"
    ).foreach { case (text, day) =>
      withClue(s"'$text': ") {
        read(text, "DATE") shouldBe Some(LocalDate.parse(day))
        maySpell(text, "DATE") shouldBe true
      }
    }
    Seq(
      "20250110",
      "2025-01",
      "10/01/2025",
      "10 January 2025",
      "2025-02-30",
      "zzz",
      "",
      "1736503200000"
    ).foreach(text => withClue(s"'$text': ")(read(text, "DATE") shouldBe None))
  }

  it should "read what DuckDB 1.5.5 converts to a TIMESTAMP, an offset named by the text applied" in {
    Seq(
      "2025-01-10"                 -> "2025-01-10T00:00:00Z",
      "2025/01/10"                 -> "2025-01-10T00:00:00Z",
      "2025-1-5"                   -> "2025-01-05T00:00:00Z",
      "2025-01-10 10:30:00"        -> "2025-01-10T10:30:00Z",
      "2025-01-10T10:30:00"        -> "2025-01-10T10:30:00Z",
      "2025-01-10T10:30:00Z"       -> "2025-01-10T10:30:00Z",
      "2025-01-10 10:30"           -> "2025-01-10T10:30:00Z",
      "2025-01-10 10:30:00.123456" -> "2025-01-10T10:30:00.123456Z",
      // DuckDB ignores the offset of a TIMESTAMP; here a TIMESTAMP is an instant, and a text that
      // names an offset is the instant it spells, whichever way the offset is written
      "2025-01-10 10:30:00+02"    -> "2025-01-10T08:30:00Z",
      "2025-01-10T10:30:00+0200"  -> "2025-01-10T08:30:00Z",
      "2025-01-10T10:30:00+02:00" -> "2025-01-10T08:30:00Z",
      "2025-01-10 10:30:00-05"    -> "2025-01-10T15:30:00Z",
      // ... and one instant is one value, in UTC even when the text names a zone
      "2025-01-10T09:30:00+01:00[Europe/Paris]" -> "2025-01-10T08:30:00Z",
      // the unpadded date or hour, beside a time
      "2025/01/10 10:30:00" -> "2025-01-10T10:30:00Z",
      "2025-1-5 9:05"       -> "2025-01-05T09:05:00Z",
      "2025-1-5T9:05:07.5"  -> "2025-01-05T09:05:07.5Z",
      // the spaces around it, before any test of a position
      " 2025-01-10 10:30:00  "  -> "2025-01-10T10:30:00Z",
      "2025-01-10 10:30:00+02 " -> "2025-01-10T08:30:00Z",
      " 2025/01/10 10:30:00"    -> "2025-01-10T10:30:00Z",
      "  2025-01-10"            -> "2025-01-10T00:00:00Z"
    ).foreach { case (text, instant) =>
      withClue(s"'$text': ") {
        read(text, "TIMESTAMP") shouldBe
        Some(java.time.Instant.parse(instant).atZone(ZoneId.of("Z")))
        maySpell(text, "TIMESTAMP") shouldBe true
      }
    }
    Seq(
      "20250110",
      "2025-01",
      "10/01/2025",
      "10 January 2025",
      "2025-02-30",
      "2025-2-30 10:30",
      "zzz",
      "",
      "  2025-01-10  ",
      "2025-01-10 ",
      "1736503200000"
    ).foreach(text => withClue(s"'$text': ")(read(text, "TIMESTAMP") shouldBe None))
  }

  it should "read a time, alone or after its date" in {
    Seq(
      "10:30"                  -> "10:30:00",
      "10:30:00"               -> "10:30:00",
      "9:05"                   -> "09:05:00",
      "10:30:00.5"             -> "10:30:00.5",
      " 10:30:00 "             -> "10:30:00",
      " 9:05"                  -> "09:05:00",
      "2025-01-10 10:30:00"    -> "10:30:00",
      "2025-01-10T10:30:00Z"   -> "10:30:00",
      "2025-01-10 10:30:00+02" -> "10:30:00"
    ).foreach { case (text, time) =>
      withClue(s"'$text': ") {
        read(text, "TIME") shouldBe Some(LocalTime.parse(time))
        maySpell(text, "TIME") shouldBe true
      }
    }
    Seq("25:00", "zzz", "", "1030").foreach { text =>
      withClue(s"'$text': ")(read(text, "TIME") shouldBe None)
    }
  }

  // ------------------------------------------------------------- the null test of a TRY_CAST

  "ISNULL / ISNOTNULL" should "test the value of a TRY_CAST, not the column it reads" in {
    val number =
      "def safe1 = null; try { safe1 = (param1 != null ? " +
      "(def)(Double.parseDouble(param1).doubleValue()) : null); } catch (Exception e) {} "
    // the column's NULL alone was tested: 'abc' answered 'v'
    scriptOf("CASE WHEN ISNULL(TRY_CAST(s AS DOUBLE)) THEN 'n' ELSE 'v' END") shouldBe
    s"$doc${number}def left2 = safe1; left2 == null ? \"n\" : \"v\""
    scriptOf("CASE WHEN ISNOTNULL(TRY_CAST(s AS DOUBLE)) THEN 'v' ELSE 'n' END") shouldBe
    s"$doc${number}def left2 = safe1; left2 != null ? \"v\" : \"n\""
  }

  it should "keep testing the column where the function is NULL exactly where it is" in {
    Seq("s", "s::DATE", "CAST(s AS DOUBLE)", "DATE_PARSE(s, '%Y-%m-%d')").foreach { e =>
      withClue(s"[$e] ") {
        scriptOf(s"CASE WHEN ISNULL($e) THEN 'n' ELSE 'v' END") shouldBe
        s"${doc}param1 == null ? \"n\" : \"v\""
      }
    }
  }
}
