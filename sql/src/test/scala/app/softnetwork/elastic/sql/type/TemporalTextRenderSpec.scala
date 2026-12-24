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

package app.softnetwork.elastic.sql.`type`

import app.softnetwork.elastic.schema.Index
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.{AlterTable, CreateTable, SingleSearch, Update}
import app.softnetwork.elastic.sql.schema.{
  mapper,
  validateScriptReferences,
  MappingSet,
  MappingsRules,
  Safe,
  ScriptProcessor,
  Table => SchemaTable
}
import app.softnetwork.elastic.sql.{PainlessContext, PainlessContextType, PainlessScript}
import com.fasterxml.jackson.databind.node.ObjectNode
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.jdk.CollectionConverters._
import scala.util.Try
import scala.util.matching.Regex

/** Story TF-1c -- a temporal converted to text prints SQL's text, and an ingest processor's date
  * parse answers NULL for a NULL value. The rendering half; the executed rows (DuckDB 1.5.5's
  * answers on a real cluster) live in the testkit's `TemporalTextExecutionSpec`.
  *
  *   - A DATE, TIME, TIMESTAMP or DATETIME converted to text prints the text of the type it REPORTS
  *     (`2025-01-06`, `10:30:00`, `2025-01-06 10:30:00`), in a query and in an ingest processor:
  *     `String.valueOf` printed `java.time`'s text (`2025-01-06T00:00Z`). A query operand that
  *     renders a `java.time.LocalDate` keeps `String.valueOf`, which is its SQL text already.
  *   - Every date parse of an ingest processor is behind its own NULL test, and a method a chain
  *     folds onto the parse lands INSIDE that test: the parse threw on a NULL, and a computed
  *     column's `ignore_failure: true` stored nothing where SQL answers a value.
  *   - A transform and a context-free rendering keep their bytes, and so does every non-temporal
  *     conversion to text.
  *   - A text written into a temporal column is cast to it unless the column keeps the written text
  *     (its own date `format`, or a mapping that is not a date), and every ALTER re-derives a
  *     computed column read back from Elasticsearch from its stored SQL (D-TF-40).
  *
  * The population is the census of the shapes a temporal reaches a text through: every temporal
  * column type x the fifteen text forms x {query, processor}, the string functions over a temporal,
  * the literals, and the ingest shapes holding a date parse.
  */
class TemporalTextRenderSpec extends AnyFlatSpec with Matchers {

  private val columns =
    "id KEYWORD, n INT, k KEYWORD, s KEYWORD, d DATE, ts TIMESTAMP, dt DATETIME, t TIME"

  private val table = "tf1c_src"

  private lazy val schema: SchemaTable = Parser(s"CREATE TABLE $table ($columns)") match {
    case Right(ct: CreateTable) => ct.schema
    case other                  => fail(s"expected a CreateTable, got $other")
  }

  private def single(sql: String): SingleSearch = Parser(sql) match {
    case Right(s: SingleSearch) => s.update(Some(schema))
    case other                  => fail(s"[$sql] expected a SingleSearch, got $other")
  }

  private def outField(expr: String) =
    single(s"SELECT id, $expr AS out FROM $table").select.fields
      .find(_.outputName == "out")
      .getOrElse(fail(s"no out column for [$expr]"))

  // ---------------------------------------------------------------------------- the renderings

  /** `SELECT id, <expr> AS out` rendered in `tpe` -- a script field, a sort, a terms key and a
    * metric script render it the same way -- prologue included.
    */
  private def field(expr: String, tpe: PainlessContextType = PainlessContextType.Query): String = {
    val ctx = PainlessContext(tpe)
    val body = outField(expr).painless(Some(ctx))
    s"$ctx$body"
  }

  /** The WHERE criteria of a filter script, prologue included. */
  private def filter(where: String): String = {
    val criteria = single(s"SELECT id FROM $table WHERE $where").where
      .flatMap(_.criteria)
      .getOrElse(fail(s"[$where] has no WHERE"))
    val ctx = PainlessContext(PainlessContextType.Query)
    val body = criteria.painless(Some(ctx))
    s"$ctx$body"
  }

  /** The ingest processor of `out <decl> SCRIPT AS (<expr>)`, through the production seam, or the
    * reason there is none.
    */
  private def processorOf(expr: String, decl: String, cols: String): Either[String, String] =
    Try(Parser(s"CREATE TABLE tf1c_p ($cols, out $decl SCRIPT AS ($expr), PRIMARY KEY (id))"))
      .fold(
        t => Left(s"THROW ${t.getMessage}"),
        {
          case Right(ct: CreateTable) =>
            Try(
              ct.schema.defaultPipeline.processors
                .collectFirst { case p: ScriptProcessor if p.column == "out" => p.source }
            ).fold(
              t => Left(s"THROW ${t.getMessage}"),
              _.toRight(s"no processor for [$expr]")
            )
          case other => Left(s"$other")
        }
      )

  private def processor(expr: String, decl: String = "VARCHAR", cols: String = columns): String =
    processorOf(expr, decl, cols).fold(e => fail(s"[$expr] $e"), identity)

  // ------------------------------------------------------------------------------ the population

  /** (form, text conversion of the temporal column `c`). */
  private def forms(c: String): Seq[(String, String)] = Seq(
    "v1"  -> s"$c::VARCHAR",
    "v2"  -> s"CAST($c AS VARCHAR)",
    "v3"  -> s"CONVERT($c, VARCHAR)",
    "v4"  -> s"TRY_CAST($c AS VARCHAR)",
    "v5"  -> s"CAST($c AS TEXT)",
    "v6"  -> s"$c::DATE::VARCHAR",
    "v7"  -> s"$c::TIME::VARCHAR",
    "v8"  -> s"$c::TIMESTAMP::VARCHAR",
    "v9"  -> s"DATE_TRUNC($c, MONTH)::VARCHAR",
    "v10" -> s"CASE WHEN $c IS NULL THEN 'n' ELSE $c::VARCHAR END",
    "v11" -> s"CASE WHEN $c::DATE IS NULL THEN 'n' ELSE $c::VARCHAR END",
    "v12" -> s"COALESCE($c::VARCHAR, 'none')",
    "v13" -> s"CONCAT($c, '|')",
    "v14" -> s"LENGTH($c::VARCHAR)",
    "v15" -> s"CAST(CASE WHEN n > 4 THEN $c ELSE NULL END AS VARCHAR)"
  )

  private val temporals = Seq("d", "ts", "dt")

  /** The text type each form prints, by the type its operand REPORTS (a DATE column reports DATE,
    * `DATE_TRUNC` a TIMESTAMP).
    */
  private def printed(c: String, form: String): String = form match {
    case "v6"        => "DATE"
    case "v7"        => "TIME"
    case "v8" | "v9" => "TIMESTAMP"
    case _           => if (c == "d") "DATE" else "TIMESTAMP"
  }

  /** A query operand that renders a `LocalDate` and reports DATE keeps `String.valueOf` (DS-5). */
  private def rendersLocalDate(c: String, form: String): Boolean =
    form == "v6" || (c == "d" && form == "v15")

  private val dateText = "String.valueOf("

  /** The query DATE printer, `String.valueOf(x instanceof LocalDate ? …)`. The TIME and TIMESTAMP
    * printers test `instanceof LocalDate` too, inside their own dispatch: never as the argument of
    * `String.valueOf`.
    */
  private val queryDate: Regex = """String\.valueOf\(\w+ instanceof LocalDate \? """.r
  private val processorDate = ".withZoneSameInstant(ZoneId.of('Z')).toLocalDate())"
  private val timeText = "DateTimeFormatter.ISO_LOCAL_TIME"
  private val timestampText = "DateTimeFormatter.ISO_LOCAL_DATE_TIME"
  private val processorTime = ".indexOf(':') == 2"

  /** What only the text rule emits: none of it may appear where the rule does not apply. */
  private val textMarkers: Seq[Regex] = Seq(
    queryDate,
    Regex.quote(" instanceof LocalTime ? ").r,
    Regex.quote(timeText).r,
    Regex.quote(timestampText).r
  )

  private def holds(src: String, marker: Regex): Boolean = marker.findFirstIn(src).isDefined

  private def has(src: String, marker: Regex): Unit =
    withClue(s"[$src] lacks /$marker/: ")(holds(src, marker) shouldBe true)

  private def lacks(src: String, marker: Regex): Unit =
    withClue(s"[$src] holds /$marker/: ")(holds(src, marker) shouldBe false)

  /** `String.valueOf` of a bare name -- a parameter, a local or a `ctx` field -- is what printed
    * `java.time`'s text.
    */
  private val valueOfName = """String\.valueOf\((param\d+|left\d+|lv\d+|ctx\.\w+)\)""".r

  /** The first `String.valueOf` of a bare name that holds no text the rule printed. A name declared
    * as such a text (directly, or through a name it copies) is a `String` already: `String.valueOf`
    * of it is the identity -- a CASE converting the text of its arm to its own text type
    * (`P.d.v10`), the base's own conversion of that arm.
    */
  private def rawValueOf(src: String): Option[String] =
    valueOfName.findAllMatchIn(src).find(m => !printedText(src, m.group(1), 3)).map(_.matched)

  private def printedText(src: String, name: String, hops: Int): Boolean =
    declarationOf(src, name).exists { value =>
      textMarkers.exists(holds(value, _)) || value.contains(processorDate) ||
      (hops > 0 && value.trim.matches("""\w+""") && printedText(src, value.trim, hops - 1))
    }

  /** The value `def <name> = <value>;` declares in `src`, string literals and parentheses skipped.
    */
  private def declarationOf(src: String, name: String): Option[String] = {
    val head = s"def $name = "
    val at = src.indexOf(head)
    if (at < 0) None
    else {
      val from = at + head.length
      var depth = 0
      var quote: Char = 0
      var i = from
      var end = -1
      while (i < src.length && end < 0) {
        val c = src.charAt(i)
        if (quote != 0) {
          if (c == '\\') i += 1
          else if (c == quote) quote = 0
        } else if (c == '"' || c == '\'') quote = c
        else if (c == '(') depth += 1
        else if (c == ')') depth -= 1
        else if (c == ';' && depth == 0) end = i
        i += 1
      }
      Some(src.substring(from, if (end < 0) src.length else end))
    }
  }

  /** Runs `check` on every case, then fails ONCE with every case that failed: one run shows the
    * whole population, not its first failure.
    */
  private def everyCase[A](cases: Seq[A])(label: A => String)(check: A => Unit): Unit = {
    val failed = cases.flatMap { a =>
      Try(check(a)).failed.toOption.map(e => s"${label(a)}: ${e.getMessage}")
    }
    if (failed.nonEmpty)
      fail(failed.mkString(s"${failed.size} of ${cases.size} cases failed:\n", "\n", ""))
  }

  /** [[everyCase]] over named checks. */
  private def everyCheck(checks: (String, () => Unit)*): Unit =
    everyCase(checks)(_._1)(_._2())

  // ------------------------------------------------------------------- what a rendering must hold

  /** The index of the parenthesis closing the one at `open`, string literals skipped. */
  private def closeOf(src: String, open: Int): Int = {
    var depth = 0
    var quote: Char = 0
    var i = open
    var closed = -1
    while (i < src.length && closed < 0) {
      val c = src.charAt(i)
      if (quote != 0) {
        if (c == '\\') i += 1
        else if (c == quote) quote = 0
      } else if (c == '"' || c == '\'') quote = c
      else if (c == '(') depth += 1
      else if (c == ')') {
        depth -= 1
        if (depth == 0) closed = i
      }
      i += 1
    }
    closed
  }

  private val nullGuard = """\(([^\s()]+) == null \? null : """.r

  /** Every `Instant.ofEpochMilli(x)` sits inside an `(x == null ? null : …)` (C5). */
  private def epochsGuarded(src: String): Unit =
    """Instant\.ofEpochMilli\(""".r.findAllMatchIn(src).foreach { m =>
      val arg = src.substring(m.end, closeOf(src, m.end - 1))
      val guarded = nullGuard.findAllMatchIn(src).exists { g =>
        g.group(1) == arg && g.start < m.start && closeOf(src, g.start) > m.start
      }
      withClue(s"Instant.ofEpochMilli($arg) at ${m.start} outside its NULL test: ") {
        guarded shouldBe true
      }
    }

  /** No NULL-guarded value has a method appended OUTSIDE its guard: Painless types `c ? null : X`
    * as `Object`, so the method does not compile (DS-1).
    */
  private def noMethodOnGuard(src: String): Unit =
    nullGuard.findAllMatchIn(src).foreach { g =>
      val close = closeOf(src, g.start)
      withClue(s"a method appended to the NULL guard at ${g.start}: ") {
        (close >= 0 && close + 1 < src.length && src.charAt(close + 1) == '.') shouldBe false
      }
    }

  /** A NULL test of a RAW `ctx` field: the field read again by the test and by the parse it guards.
    */
  private val rawFieldGuard: Regex = """\(ctx[.?][\w.?]* == null \? null : """.r

  /** No NULL test reads a raw `ctx` field: the parse's test and the parse read the name the field
    * is bound to, once (D-TF-39). Spelled on the raw field, they read it four times per document,
    * each a `def` map lookup.
    */
  private def noRawFieldGuard(src: String): Unit = lacks(src, rawFieldGuard)

  private def processorInvariants(src: String): Unit = {
    epochsGuarded(src)
    noMethodOnGuard(src)
    noRawFieldGuard(src)
  }

  /** The text of the type `tpe` names, in a query (DS-5). */
  private def printsInQuery(src: String, tpe: String): Unit = tpe match {
    case "DATE" =>
      has(src, queryDate)
      src should not include timestampText
    case "TIME" =>
      src should include(timeText)
    case _ =>
      src should include(timestampText)
      lacks(src, queryDate)
  }

  /** The text of the type `tpe` names, in an ingest processor (DS-6). */
  private def printsInProcessor(src: String, tpe: String): Unit = tpe match {
    case "DATE" =>
      src should include(processorDate)
      src should not include timestampText
    case "TIME" =>
      src should include(processorTime)
      src should include(timeText)
    case _ =>
      src should include(timestampText)
      src should not include processorDate
  }

  // ------------------------------------------------------------------------------------ queries

  behavior of "a temporal converted to text in a query (TF-1c, DS-2 / DS-5)"

  it should "print the text of the type its operand reports, for every column and form" in {
    everyCase(for { c <- temporals; f <- forms(c) } yield (c, f)) { case (c, (form, expr)) =>
      s"Q.$c.$form [$expr]"
    } { case (c, (form, expr)) =>
      val src = field(expr)
      if (rendersLocalDate(c, form)) {
        src should include(dateText)
        lacks(src, queryDate)
      } else {
        printsInQuery(src, printed(c, form))
        rawValueOf(src) shouldBe None
      }
      src should not include "Instant.ofEpochMilli("
    }
  }

  it should "print it in a filter, a LIKE and a CONCAT compared with a text" in {
    everyCase(
      Seq(
        "F.d1"  -> "d::VARCHAR = '2025-01-06'"                -> "DATE",
        "F.ts1" -> "ts::VARCHAR = '2025-01-06 10:30:00'"      -> "TIMESTAMP",
        "F.d2"  -> "d::VARCHAR LIKE '2025-01%'"               -> "DATE",
        "F.ts2" -> "CONCAT(ts, '|') = '2025-01-06 10:30:00|'" -> "TIMESTAMP",
        "F.d3" -> "CASE WHEN d::DATE IS NULL THEN 'n' ELSE d::VARCHAR END = '2025-01-06'" -> "DATE"
      )
    ) { case ((id, where), _) => s"$id [$where]" } { case ((_, where), tpe) =>
      val src = filter(where)
      printsInQuery(src, tpe)
      rawValueOf(src) shouldBe None
    }
  }

  it should "print it through the string functions over a temporal operand" in {
    // `d + INTERVAL 1 DAY` is a DATE whose doc value stays zoned: it is read by its runtime class.
    // `LAST_DAY` renders a `LocalDate` (DATE*): its text is SQL's already, either way it is read.
    everyCase(
      Seq(
        "ts.upper" -> "UPPER(CASE WHEN n > 4 THEN ts ELSE NULL END)"             -> "TIMESTAMP",
        "ts.len"   -> "LENGTH(COALESCE(ts, ts))"                                 -> "TIMESTAMP",
        "ts.repl"  -> "REPLACE(CASE WHEN n > 4 THEN ts ELSE NULL END, '-', '/')" -> "TIMESTAMP",
        "dt.len"   -> "LENGTH(COALESCE(dt, dt))"                                 -> "TIMESTAMP",
        "d.sub"    -> "SUBSTRING(d::VARCHAR, 1, 4)"                              -> "DATE",
        "ts.sub"   -> "SUBSTRING(ts::VARCHAR, 1, 4)"                             -> "TIMESTAMP",
        "d.intv"   -> "CAST(d + INTERVAL 1 DAY AS VARCHAR)"                      -> "DATE",
        "d.intvh"  -> "CAST(d + INTERVAL 1 HOUR AS VARCHAR)"                     -> "TIMESTAMP",
        "ts.intv"  -> "CAST(ts + INTERVAL 1 DAY AS VARCHAR)"                     -> "TIMESTAMP",
        "ts.ld"    -> "LAST_DAY(ts)::VARCHAR"                                    -> "DATE*",
        "ts.coal"  -> "COALESCE(ts, ts)::VARCHAR"                                -> "TIMESTAMP"
      )
    ) { case ((id, expr), _) => s"Q.$id [$expr]" } { case ((_, expr), tpe) =>
      val src = field(expr)
      if (tpe == "DATE*") {
        src should include(dateText)
        src should not include timestampText
      } else printsInQuery(src, tpe)
      if (tpe == "DATE") rawValueOf(src) shouldBe None
    }
  }

  it should "print a TIME column and a converted literal by the type it reports" in {
    everyCheck(
      "Q.t.v1" -> (() => printsInQuery(field("t::VARCHAR"), "TIME")),
      // Q.lit2: a literal converted to a TIMESTAMP reports TIMESTAMP
      "Q.lit2" -> (() =>
        printsInQuery(
          field("CAST(CAST('2025-01-06 10:30:00' AS TIMESTAMP) AS VARCHAR)"),
          "TIMESTAMP"
        )
      ),
      // Q.lit1: a literal converted to a DATE renders a `LocalDate`, whose text is SQL's (DS-5)
      "Q.lit1" -> { () =>
        val lit1 = field("CAST(CAST('2025-01-06' AS DATE) AS VARCHAR)")
        lit1 should include(dateText)
        lacks(lit1, queryDate)
      }
    )
  }

  it should "read the operand's QUERY type, without rendering, after a processor rendered it" in {
    everyCase(for { c <- temporals; f <- forms(c) } yield (c, f)) { case (c, (form, expr)) =>
      s"Q.$c.$form [$expr]"
    } { case (_, (_, expr)) =>
      val node = outField(expr)
      Try(node.painless(Some(PainlessContext(PainlessContextType.Processor))))
      val ctx = PainlessContext(PainlessContextType.Query)
      val body = node.painless(Some(ctx))
      s"$ctx$body" shouldBe field(expr)
    }
  }

  // ---------------------------------------------------------------------------------- processors

  behavior of "a temporal converted to text in an ingest processor (TF-1c, DS-6)"

  it should "print the text of the type its operand reports in the QUERY, for every form" in {
    everyCase(for { c <- temporals; f <- forms(c) } yield (c, f)) { case (c, (form, expr)) =>
      s"P.$c.$form [$expr]"
    } { case (c, (form, expr)) =>
      val src = processor(expr, if (form == "v14") "BIGINT" else "VARCHAR")
      printsInProcessor(src, printed(c, form))
      rawValueOf(src) shouldBe None
      processorInvariants(src)
    }
  }

  it should "narrow by the query-scope type: DATE_TRUNC a TIMESTAMP, LAST_DAY a DATE (DS-4)" in {
    everyCase(
      Seq(
        "DATE_TRUNC(d, MONTH)::VARCHAR"                   -> "TIMESTAMP",
        "DATE_TRUNC(ts, MONTH)::VARCHAR"                  -> "TIMESTAMP",
        "LAST_DAY(d)::VARCHAR"                            -> "DATE",
        "COALESCE(DATE_TRUNC(d, MONTH)::VARCHAR, 'none')" -> "TIMESTAMP",
        // a date-literal conditional, a text in a processor, reports DATE (A-3)
        "COALESCE(d, '2024-01-15')::VARCHAR" -> "DATE",
        // CONCAT reads the raw `ctx` value: it is read as the instant it denotes
        "CONCAT(d, '|')"  -> "DATE",
        "CONCAT(ts, '|')" -> "TIMESTAMP",
        // a TIME column: a time-of-day text, or the UTC time of day of the instant it denotes
        "t::VARCHAR" -> "TIME"
      )
    ) { case (expr, _) => s"P [$expr]" } { case (expr, tpe) =>
      printsInProcessor(processor(expr), tpe)
    }
  }

  it should "print a FunctionN text argument by the type it reports (DS-4)" in {
    // a CASE with a date-literal arm is a text where its processor runs (A-92), so a function
    // taking it as a text argument converts it to text itself: by the type the CASE REPORTS
    // (`FunctionN`'s argument conversion), where main read the raw `ctx` value
    everyCase(
      Seq(
        "P.ts.pos" -> "POSITION(' ', CASE WHEN n > 0 THEN ts ELSE '2024-01-15 10:30:00' END, 1)" ->
        ("BIGINT", "TIMESTAMP"),
        "P.d.pos" -> "POSITION('-', CASE WHEN n > 0 THEN d ELSE '2024-01-15' END, 1)" ->
        ("BIGINT", "DATE"),
        "P.ts.rep" -> "REPLACE(s, 'x', CASE WHEN n > 0 THEN ts ELSE '2024-01-15 10:30:00' END)" ->
        ("VARCHAR", "TIMESTAMP"),
        "P.d.rep" -> "REPLACE(s, 'x', CASE WHEN n > 0 THEN d ELSE '2024-01-15' END)" ->
        ("VARCHAR", "DATE")
      )
    ) { case ((id, expr), _) => s"$id [$expr]" } { case ((_, expr), (decl, tpe)) =>
      val src = processor(expr, decl)
      printsInProcessor(src, tpe)
      rawValueOf(src) shouldBe None
      processorInvariants(src)
    }
  }

  /** How many times `src` prints SQL's text of a temporal: the processor DATE, TIME and TIMESTAMP
    * printers.
    */
  private def printers(src: String): Int =
    Seq(processorDate, timeText, timestampText).map(Regex.quote(_).r.findAllMatchIn(src).size).sum

  private def printedOnce(src: String): Unit =
    withClue(s"[$src] prints the text ${printers(src)} times: ")(printers(src) shouldBe 1)

  /** The call reads the text through a name that declares it, INSIDE that name's NULL test
    * (D-TF-38): `(x == null ? null : (def)(… x …))`.
    */
  private def callInsideTextTest(src: String): Unit = {
    val inside = """\((\w+) == null \? null : \(def\)\(""".r.findAllMatchIn(src).exists { m =>
      val name = m.group(1)
      val close = closeOf(src, m.start)
      printedText(src, name, 0) && close > m.end &&
      ("""\b""" + name + """\b""").r.findFirstIn(src.substring(m.end, close)).isDefined
    }
    withClue(s"[$src] calls on no text bound once, inside its NULL test: ")(inside shouldBe true)
  }

  it should "call a string function on its text inside the text's NULL test, printed once (D-TF-38)" in {
    // a temporal conditional a string function reads as text, in a processor: its SQL text is bound
    // ONCE to a name the call reads, inside that name's NULL test. Appended to the text's own NULL
    // test, a method did not compile for a DATE (`(x == null ? null : String.valueOf(…))
    // .toUpperCase()`), and the receiver's text was printed, parsed back and printed again
    val dCase = "CASE WHEN n > 0 THEN d ELSE '2024-01-15' END"
    val tsCase = "CASE WHEN n > 0 THEN ts ELSE '2024-01-15 10:30:00' END"
    everyCase(
      Seq(
        "P.d.pos"      -> s"POSITION('-', $dCase, 1)"                   -> ("BIGINT", "DATE"),
        "P.ts.pos"     -> s"POSITION(' ', $tsCase, 1)"                  -> ("BIGINT", "TIMESTAMP"),
        "P.d.rep"      -> s"REPLACE(s, 'x', $dCase)"                    -> ("VARCHAR", "DATE"),
        "P.d.coal.pos" -> "POSITION('-', COALESCE(d, '2024-01-15'), 1)" -> ("BIGINT", "DATE"),
        "P.d.upper"    -> s"UPPER($dCase)"                              -> ("VARCHAR", "DATE"),
        "P.d.len"      -> s"LENGTH($dCase)"                             -> ("BIGINT", "DATE"),
        "P.d.rev"      -> s"REVERSE($dCase)"                            -> ("VARCHAR", "DATE"),
        "P.d.null.upper" -> "UPPER(CASE WHEN n > 4 THEN d ELSE NULL END)" -> ("VARCHAR", "DATE"),
        "P.ts.upper" -> s"UPPER($tsCase)"    -> ("VARCHAR", "TIMESTAMP"),
        "P.ts.left"  -> s"LEFT($tsCase, 10)" -> ("VARCHAR", "TIMESTAMP"),
        "P.ts.coal.upper" -> "UPPER(COALESCE(ts, '2024-01-15 10:30:00'))" -> ("VARCHAR", "TIMESTAMP")
      )
    ) { case ((id, expr), _) => s"$id [$expr]" } { case ((_, expr), (decl, tpe)) =>
      val src = processor(expr, decl)
      printsInProcessor(src, tpe)
      rawValueOf(src) shouldBe None
      processorInvariants(src)
      printedOnce(src)
      callInsideTextTest(src)
    }
  }

  it should "read a CONCAT argument's text once, its NULL skipped (D-TF-38)" in {
    everyCase(
      Seq(
        "P.d.concat" -> "CONCAT(CASE WHEN n > 0 THEN d ELSE '2024-01-15' END, '|')" -> "DATE",
        "P.ts.concat" -> "CONCAT(CASE WHEN n > 0 THEN ts ELSE '2024-01-15 10:30:00' END, '|')" -> "TIMESTAMP"
      )
    ) { case ((id, expr), _) => s"$id [$expr]" } { case ((_, expr), tpe) =>
      val src = processor(expr)
      printsInProcessor(src, tpe)
      rawValueOf(src) shouldBe None
      processorInvariants(src)
      printedOnce(src)
      // CONCAT skips a NULL argument: the text's own name is tested, and read as it is
      val skipped = """\((\w+) == null \? "" : (\w+)\)""".r.findAllMatchIn(src).exists { m =>
        m.group(1) == m.group(2) && printedText(src, m.group(1), 0)
      }
      withClue(s"[$src] does not skip the NULL of its text, read once: ")(skipped shouldBe true)
    }
  }

  it should "leave an ARRAY of dates alone: the processor reads the whole value (A-3)" in {
    processorOf("ad::VARCHAR", "VARCHAR", s"$columns, ad ARRAY<DATE>") match {
      case Left(_) => // refused, as before
      case Right(src) =>
        textMarkers.foreach(m => lacks(src, m))
        src should not include processorDate
    }
  }

  // ------------------------------------------------------------------------------------------ C5

  behavior of "an ingest processor's date parse (TF-1c, C5 / DS-1)"

  /** (id, out type, SCRIPT AS): the four parse sites and the consumers of the folded parse. */
  private val c5: Seq[(String, String, String)] = Seq(
    ("s1a", "INT", "CASE d WHEN d THEN 1 ELSE 0 END"),
    ("s1b", "VARCHAR", "COALESCE(DATE_FORMAT(d, '%Y'), 'none')"),
    ("s1c", "INT", "CASE ts WHEN ts THEN 1 ELSE 0 END"),
    ("s2a", "INT", "COALESCE(YEAR(d), 0)"),
    ("s2c", "VARCHAR", "COALESCE(DATE_TRUNC(d, MONTH)::VARCHAR, 'none')"),
    ("s3a", "INT", "CASE WHEN d > ts THEN 1 ELSE 0 END"),
    ("s3b", "INT", "CASE WHEN ts > '2025-01-10' THEN 1 ELSE 0 END"),
    ("s4a", "INT", "CASE WHEN ts > d THEN 1 ELSE 0 END"),
    ("s4b", "INT", "CASE WHEN dt < d THEN 1 ELSE 0 END"),
    ("ctl", "INT", "YEAR(d)"),
    ("k1", "INT", "YEAR(d) + 1"),
    ("k2", "INT", "2030 - YEAR(d)"),
    ("k3", "INT", "CASE WHEN YEAR(d) > 2000 THEN 1 ELSE 0 END"),
    ("k4", "INT", "CASE WHEN YEAR(d) IN (2025) THEN 1 ELSE 0 END"),
    ("k5", "INT", "CASE WHEN YEAR(d) BETWEEN 2000 AND 2030 THEN 1 ELSE 0 END"),
    ("k6", "INT", "ABS(YEAR(d))"),
    ("k7", "VARCHAR", "YEAR(d)::VARCHAR"),
    ("k8", "INT", "YEAR(DATE_TRUNC(d, MONTH))"),
    ("k9", "INT", "CASE YEAR(d) WHEN 2025 THEN 1 ELSE 0 END"),
    ("k10", "DOUBLE", "CASE WHEN d IS NOT NULL THEN YEAR(d) ELSE 0.5 END"),
    ("i1", "TIMESTAMP", "DATE_ADD(d, INTERVAL 1 DAY)"),
    ("i2", "TIMESTAMP", "d - INTERVAL 1 MONTH"),
    ("i3", "INT", "YEAR(DATE_SUB(d, INTERVAL 1 DAY))")
  )

  /** `P.c5.s3b`'s operator twins: a bare temporal column compared with a text (Q4). */
  private def twins(c: String): Seq[(String, String)] = {
    val day = if (c == "d") "'2025-01-06'" else "'2025-01-20'"
    Seq(
      "gt"  -> s"$c > '2025-01-10'",
      "eq"  -> s"$c = $day",
      "ne"  -> s"$c <> $day",
      "lt"  -> s"$c < '2025-01-10'",
      "ge"  -> s"$c >= '2025-01-20'",
      "btw" -> s"$c BETWEEN '2025-01-01' AND '2025-01-10'",
      "in"  -> s"$c IN ('2025-01-20', '1999-12-31')"
    )
  }

  it should "test every parse against NULL, with the methods folded onto it inside the test" in {
    // a NOT NULL column is no exception: Elasticsearch enforces nothing on the indexed document
    val nn = ("nn", "INT", "YEAR(d)")
    everyCase(c5 :+ nn) { case (id, _, expr) => s"P.c5.$id [$expr]" } { case (id, decl, expr) =>
      val src =
        if (id == "nn")
          processor(expr, decl, "id KEYWORD, n INT, d DATE NOT NULL, ts TIMESTAMP, dt DATETIME")
        else processor(expr, decl)
      src should include("instanceof String ?")
      if (id == "nn") parsesBoundField(src, "d")
      processorInvariants(src)
    }
  }

  /** The folded parse of the column `c` reads its raw value through ONE name, `def x = ctx.<c>;`,
    * inside that name's NULL test, and `ctx.<c>` is read nowhere else (D-TF-39): the test and the
    * parse spelled on the raw field read it four times per document.
    */
  private def parsesBoundField(src: String, c: String): Unit = {
    val bound = ("""def (\w+) = ctx\.""" + c + "; ").r.findAllMatchIn(src).map(_.group(1)).toList
    val parsed =
      bound.exists(x => src.contains(s"($x == null ? null : (def)(($x instanceof String ? "))
    withClue(s"[$src] parses no bound ctx.$c inside its NULL test: ")(parsed shouldBe true)
    withClue(s"[$src] reads ctx.$c more than once: ") {
      ("""\bctx\.""" + c + """\b""").r.findAllMatchIn(src).size shouldBe 1
    }
  }

  it should "declare the folded parse once per chain, as a NULL-tested parameter (A-5)" in {
    everyCase(Seq("s2a", "ctl", "k1", "k8", "i1", "i2", "i3").map(id => c5.find(_._1 == id).get)) {
      case (id, _, expr) => s"P.c5.$id [$expr]"
    } { case (_, decl, expr) =>
      parsesBoundField(processor(expr, decl), "d")
    }
  }

  /** A `java.time` narrowing called on a bare name -- the raw `ctx` value or its parameter. */
  private val rawNarrowing = """\b(?:ctx\.\w+|param\d+)\.toLocal(?:Date|Time)\(\)""".r

  it should "parse a bare temporal column compared with a text, under every operator (Q4)" in {
    everyCase(for { c <- temporals; t <- twins(c) } yield (c, t)) { case (c, (op, where)) =>
      s"P.c5.s3b.$c.$op [$where]"
    } { case (c, (_, where)) =>
      val src = processor(s"CASE WHEN $where THEN 1 ELSE 0 END", "INT")
      src should include("instanceof String ?")
      processorInvariants(src)
      // the raw value is a text or an epoch: narrowed, it threw on every valued row and the column
      // was stored on none. A DATE column beside a DATE text is read as its day INSIDE its NULL
      // test, the parse narrowed, as a query narrows its doc value.
      lacks(src, rawNarrowing)
      if (c == "d") src should include(processorDate)
    }
  }

  // ------------------------------------------------------------------------ the assignment cast

  behavior of "a text written into a temporal column (TF-1c, A-9)"

  /** The computed column `out <decl> SCRIPT AS (<expr>)<opts>`, through the production seam. */
  private def scriptProcessorOf(
    expr: String,
    decl: String,
    cols: String = columns,
    opts: String = ""
  ): Either[String, ScriptProcessor] =
    Try(Parser(s"CREATE TABLE tf1c_p ($cols, out $decl SCRIPT AS ($expr)$opts, PRIMARY KEY (id))"))
      .fold(
        t => Left(s"THROW ${t.getMessage}"),
        {
          case Right(ct: CreateTable) =>
            Try(ct.schema.defaultPipeline.processors.collectFirst {
              case p: ScriptProcessor if p.column == "out" => p
            }).fold(t => Left(s"THROW ${t.getMessage}"), _.toRight(s"no processor for [$expr]"))
          case other => Left(s"$other")
        }
      )

  /** The type the script of `p` WRITES, as written: the assignment cast's own reading (#292,
    * D-TF-37).
    */
  private def written(p: ScriptProcessor): SQLType =
    SQLTypeUtils.writtenType(p.expr.getOrElse(fail(s"no expression behind [${p.source}]")))

  /** F-6's shapes: scripts writing SQL's text of a temporal (`2025-01-06 10:30:00`). */
  private val f6: Seq[(String, String)] = Seq(
    "cast"     -> "CAST(ts AS VARCHAR)",
    "cast-dt"  -> "CAST(dt AS VARCHAR)",
    "concat"   -> "CONCAT(ts, '')",
    "case-arm" -> "CASE WHEN n > 0 THEN COALESCE(ts, '2024-01-15') ELSE '2024-02-01' END",
    "cast-d"   -> "CAST(d AS VARCHAR)",
    "cast-t"   -> "CAST(t AS VARCHAR)"
  )

  private val temporalColumns = Seq("TIMESTAMP", "DATETIME", "DATE", "TIME")

  /** What only the assignment cast emits. */
  private val castMarker: Regex = Regex.quote(""".charAt(10) == (char) " " ? """).r

  /** The cast of the bound value `x` into a column of type `decl`: SQL's TIMESTAMP text as the UTC
    * instant it spells, its day into a DATE, a TIME text as a time of day into a TIME.
    */
  private def castText(x: String, decl: String): String = {
    val sqlTimestamp =
      s"""$x instanceof String && $x.indexOf(":") == 13 && $x.charAt(10) == (char) """ + "\" \""
    val instant = x + ".substring(0, 10) + \"T\" + " + x + ".substring(11) + \"Z\""
    decl match {
      case "DATE" => s"($sqlTimestamp ? $x.substring(0, 10) : $x)"
      case "TIME" =>
        s"""($x instanceof String && $x.indexOf(":") == 2 ? "1970-01-01T" + $x + "Z" : """ +
          s"$sqlTimestamp ? $instant : $x)"
      case _ => s"($sqlTimestamp ? $instant : $x)"
    }
  }

  /** (prologue, expression) of a processor source `<prologue> ctx.out = <expression>`. */
  private def assignmentOf(src: String): (String, String) = {
    val at = src.lastIndexOf("ctx.out = ")
    if (at < 0) fail(s"[$src] assigns no out")
    (src.substring(0, at).trim, src.substring(at + "ctx.out = ".length))
  }

  private val boundName = """^\((\w+) instanceof String""".r.unanchored

  it should "cast SQL's text of a temporal to the column's type, bound once" in {
    everyCase(for { s <- f6; decl <- temporalColumns } yield (s, decl)) { case ((id, expr), decl) =>
      s"P.f6.$id $decl [$expr]"
    } { case ((_, expr), decl) =>
      val text = scriptProcessorOf(expr, "VARCHAR").fold(e => fail(e), identity)
      // A-9's condition: the script writes a TEXT (DS-3's test)
      written(text) shouldBe a[SQLLiteral]
      lacks(text.source, castMarker)
      val cast = scriptProcessorOf(expr, decl).fold(e => fail(e), identity)
      val (textPrologue, e) = assignmentOf(text.source)
      val (castPrologue, castExpr) = assignmentOf(cast.source)
      val x = castExpr match {
        case boundName(name) => name
        case _               => fail(s"[$castExpr] is no cast of a bound value")
      }
      castExpr shouldBe castText(x, decl)
      // the very value the VARCHAR twin writes, declared after everything it reads
      castPrologue should startWith(textPrologue)
      if (x != e) declarationOf(cast.source, x) shouldBe Some(SQLTypeUtils.asOneValue(e))
      processorInvariants(cast.source)
    }
  }

  it should "cast nothing else: a source carries the cast iff a text goes into a temporal" in {
    val population: Seq[(String, String)] =
      f6.flatMap { case (_, e) => Seq(e -> "VARCHAR", e -> "KEYWORD") } ++ Seq(
        "ts"                                           -> "TIMESTAMP",
        "d"                                            -> "DATE",
        "COALESCE(ts, dt)"                             -> "TIMESTAMP",
        "DATE_TRUNC(ts, MONTH)"                        -> "TIMESTAMP",
        "DATE_ADD(d, INTERVAL 1 DAY)"                  -> "TIMESTAMP",
        "CAST(ts AS DATE)"                             -> "DATE",
        "CURRENT_TIMESTAMP"                            -> "TIMESTAMP",
        "n"                                            -> "TIMESTAMP",
        "YEAR(d)"                                      -> "INT",
        "CAST(ts AS VARCHAR)"                          -> "BIGINT",
        "COALESCE(d, '2024-01-15')"                    -> "DATE",
        "NULLIF(d, '2024-01-15')"                      -> "DATE",
        "CASE WHEN n > 0 THEN d ELSE '2024-01-15' END" -> "DATE",
        "COALESCE(ts, '2024-01-15')"                   -> "TIMESTAMP",
        "CONCAT(k, 'x')"                               -> "TIMESTAMP",
        "s"                                            -> "DATE"
      )
    everyCase(population) { case (expr, decl) => s"$decl [$expr]" } { case (expr, decl) =>
      // a refusal at CREATE is the base's verdict: nothing is written, nothing to cast
      scriptProcessorOf(expr, decl).foreach { p =>
        val expected = temporalColumns.contains(decl) && written(p).isInstanceOf[SQLLiteral]
        withClue(s"written ${written(p)}: ")(holds(p.source, castMarker) shouldBe expected)
        // the cast's own bytes; a source without it keeps the bytes the other tests pin
        if (expected) processorInvariants(p.source)
      }
    }
  }

  /** A date `format` of the column's own, per type: SQL's TIMESTAMP spelling, a TIME's, and one
    * that reads the cast's ISO spelling too (A-10).
    */
  private val ownFormats: Seq[(String, String)] = Seq(
    "TIMESTAMP" -> "yyyy-MM-dd HH:mm:ss",
    "DATETIME"  -> "yyyy-MM-dd HH:mm:ss",
    "DATE"      -> "yyyy-MM-dd HH:mm:ss",
    "TIME"      -> "HH:mm:ss",
    "TIMESTAMP" -> "yyyy-MM-dd HH:mm:ss||strict_date_optional_time||epoch_millis"
  )

  private def ownFormat(format: String): String = s" OPTIONS (format = '$format')"

  it should "cast nothing into a column with its own date format: it keeps 0.25.0's bytes (A-10)" in {
    val population = for {
      (decl, format) <- ownFormats
      expr           <- "k" +: "CONCAT(k, '')" +: f6.map(_._2)
    } yield (decl, format, expr)
    everyCase(population) { case (decl, format, expr) => s"$decl format '$format' [$expr]" } {
      case (decl, format, expr) =>
        val formatted =
          scriptProcessorOf(expr, decl, opts = ownFormat(format)).fold(e => fail(e), identity)
        // the same column with no format of its own takes the cast: the condition is live
        val cast = scriptProcessorOf(expr, decl).fold(e => fail(e), identity)
        written(cast) shouldBe a[SQLLiteral]
        has(cast.source, castMarker)
        // ... and the formatted one writes what its text twin writes, as it is
        lacks(formatted.source, castMarker)
        val text = scriptProcessorOf(expr, "VARCHAR").fold(e => fail(e), identity)
        formatted.source shouldBe text.source
    }
    // 0.25.0's bytes, as it stored them (MEASURED on Elasticsearch 8.18.3)
    val sqlFormat = ownFormat("yyyy-MM-dd HH:mm:ss")
    scriptProcessorOf("k", "TIMESTAMP", opts = sqlFormat).fold(e => fail(e), _.source) shouldBe
    "def param1 = ctx.k; ctx.out = param1"
    scriptProcessorOf("CONCAT(k, '')", "TIMESTAMP", opts = sqlFormat)
      .fold(e => fail(e), _.source) shouldBe
    """def param1 = ctx.k; ctx.out = ((param1 == null ? "" : String.valueOf(param1)) + "")"""
  }

  it should "read the column's own format at every producer: DDL, ALTER, UPDATE (A-10)" in {
    val format = ownFormat("yyyy-MM-dd HH:mm:ss")
    val expr = "CAST(ts AS VARCHAR)"
    // the DDL column as the grammar builds it, before the table re-derives it
    def parsed(opts: String): String =
      Parser(
        s"CREATE TABLE tf1c_p ($columns, out TIMESTAMP SCRIPT AS ($expr)$opts, PRIMARY KEY (id))"
      ) match {
        case Right(ct: CreateTable) =>
          ct.ddl.toOption
            .flatMap(_.find(_.name == "out"))
            .flatMap(_.script)
            .map(_.source)
            .getOrElse(fail(s"no parsed out script [$opts]"))
        case other => fail(s"create [$opts]: $other")
      }
    has(parsed(""), castMarker)
    lacks(parsed(format), castMarker)

    // an ALTER giving the column a format, then dropping it, re-derives its processor (`Table.update`)
    def outSource(t: SchemaTable): String =
      t.defaultPipeline.processors
        .collectFirst {
          case p: ScriptProcessor if p.column == "out" => p.source
        }
        .getOrElse(fail("no out processor"))
    def altered(t: SchemaTable, change: String): SchemaTable =
      Parser(s"ALTER TABLE tf1c_p ALTER COLUMN out $change") match {
        case Right(at: AlterTable) => t.merge(at.statements)
        case other                 => fail(s"alter [$change]: $other")
      }
    val created =
      Parser(
        s"CREATE TABLE tf1c_p ($columns, out TIMESTAMP SCRIPT AS ($expr), PRIMARY KEY (id))"
      ) match {
        case Right(ct: CreateTable) => ct.schema
        case other                  => fail(s"create: $other")
      }
    has(outSource(created), castMarker)
    val formatted = altered(created, s"SET OPTIONS (format = 'yyyy-MM-dd HH:mm:ss')")
    lacks(outSource(formatted), castMarker)
    outSource(altered(formatted, "DROP OPTION format")) shouldBe outSource(created)

    // an UPDATE's SET into a column with its own format writes the text as it is
    val withFormat =
      Parser(s"CREATE TABLE $table ($columns, dtf DATETIME$format)") match {
        case Right(ct: CreateTable) => ct.schema
        case other                  => fail(s"create: $other")
      }
    val sqlText = "CAST(CAST(ts AS TIMESTAMP) AS VARCHAR)"
    val update = Parser(s"UPDATE $table SET dt = $sqlText, dtf = $sqlText") match {
      case Right(u: Update) => u
      case other            => fail(s"update: $other")
    }
    def setSource(pipeline: app.softnetwork.elastic.sql.schema.IngestPipeline, c: String) =
      pipeline.processors
        .collectFirst {
          case p: ScriptProcessor if p.column == c => p.source
        }
        .getOrElse(fail(s"no SET processor for $c"))
    update.textSetColumns shouldBe Set("dt", "dtf")
    val typed = update.customPipelineFor(withFormat)
    has(setSource(typed, "dt"), castMarker)
    lacks(setSource(typed, "dtf"), castMarker)
    setSource(typed, "dtf") shouldBe setSource(update.customPipeline, "dtf")
  }

  it should "cast an ALTERed script and an UPDATE's SET by the column's declared type (D-TF-35)" in {
    // ALTER ... SET SCRIPT re-derives the processor with the column's type (`Table.update`)
    val base =
      Parser(s"CREATE TABLE tf1c_p ($columns, out TIMESTAMP SCRIPT AS (ts), PRIMARY KEY (id))")
    val holding = base match {
      case Right(ct: CreateTable) => ct.schema
      case other                  => fail(s"base: $other")
    }
    lacks(
      holding.defaultPipeline.processors
        .collectFirst {
          case p: ScriptProcessor if p.column == "out" => p.source
        }
        .getOrElse(fail("no out processor")),
      castMarker
    )
    val altered =
      Parser("ALTER TABLE tf1c_p ALTER COLUMN out SET SCRIPT AS (CAST(ts AS VARCHAR))") match {
        case Right(at: AlterTable) => holding.merge(at.statements)
        case other                 => fail(s"alter: $other")
      }
    val alteredSource = altered.defaultPipeline.processors
      .collectFirst {
        case p: ScriptProcessor if p.column == "out" => p.source
      }
      .getOrElse(fail("no out processor after the ALTER"))
    has(alteredSource, castMarker)

    // an UPDATE's SET has no schema of its own: the types are the table's, given by the client
    val update = Parser(
      s"UPDATE $table SET dt = CAST(CAST(ts AS TIMESTAMP) AS VARCHAR), " +
      "s = CAST(CAST(ts AS TIMESTAMP) AS VARCHAR), n = 1"
    ) match {
      case Right(u: Update) => u
      case other            => fail(s"update: $other")
    }
    def setSource(pipeline: app.softnetwork.elastic.sql.schema.IngestPipeline, c: String) =
      pipeline.processors
        .collectFirst {
          case p: ScriptProcessor if p.column == c => p.source
        }
        .getOrElse(fail(s"no SET processor for $c"))
    update.textSetColumns shouldBe Set("dt", "s")
    lacks(setSource(update.customPipeline, "dt"), castMarker)
    val typed = update.customPipelineFor(schema)
    has(setSource(typed, "dt"), castMarker)
    lacks(setSource(typed, "s"), castMarker)
    setSource(typed, "s") shouldBe setSource(update.customPipeline, "s")
    // no SET writes a text: no type is read, the pipeline is the untyped one
    val untouched = Parser(s"UPDATE $table SET dt = ts") match {
      case Right(u: Update) => u
      case other            => fail(s"update: $other")
    }
    untouched.textSetColumns shouldBe empty
    (untouched.customPipelineFor(schema) eq untouched.customPipeline) shouldBe true
  }

  // ------------------------------------------------------------------------- A-11: the mapping

  behavior of "a text written into a temporal column mapped as no date (TF-1c, A-11)"

  /** A column's `type` option: none (the `date` elasticsql writes), the two date types, and two
    * that store the text itself.
    */
  private val mappingTypes: Seq[Option[String]] =
    Seq(None, Some("date"), Some("date_nanos"), Some("keyword"), Some("text"))

  /** ` OPTIONS (...)` of a `type` and a `format`, or nothing. */
  private def optionsOf(mapping: Option[String], format: Option[String]): String =
    Seq(mapping.map(m => s"type = '$m'"), format.map(f => s"format = '$f'")).flatten match {
      case Nil  => ""
      case opts => opts.mkString(" OPTIONS (", ", ", ")")
    }

  it should "cast the text iff the column is mapped as a date and has no format of its own" in {
    val population = for {
      decl    <- temporalColumns
      mapping <- mappingTypes
      format  <- Seq(None, ownFormats.find(_._1 == decl).map(_._2))
      expr    <- Seq("k", "CAST(ts AS VARCHAR)")
    } yield (decl, mapping, format, expr)
    everyCase(population) { case (decl, mapping, format, expr) =>
      s"$decl${optionsOf(mapping, format)} [$expr]"
    } { case (decl, mapping, format, expr) =>
      val p = scriptProcessorOf(expr, decl, opts = optionsOf(mapping, format))
        .fold(e => fail(e), identity)
      val keepsText = format.isDefined || mapping.exists(m => m != "date" && m != "date_nanos")
      holds(p.source, castMarker) shouldBe !keepsText
      // a text stored as it is written: the bytes its VARCHAR twin writes
      if (keepsText)
        p.source shouldBe scriptProcessorOf(expr, "VARCHAR").fold(e => fail(e), _.source)
    }
    // 0.25.0's bytes for a TIMESTAMP mapped as a keyword (MEASURED on Elasticsearch 8.18.3)
    scriptProcessorOf("k", "TIMESTAMP", opts = " OPTIONS (type = 'keyword')")
      .fold(e => fail(e), _.source) shouldBe "def param1 = ctx.k; ctx.out = param1"
  }

  // ------------------------------------------------------------------- D-TF-40: every ALTER

  behavior of "an ALTER over a computed column read back from Elasticsearch (TF-1c, D-TF-40)"

  private def createdTable(decl: String, expr: String, opts: String = ""): SchemaTable =
    Parser(
      s"CREATE TABLE tf1c_p ($columns, out $decl SCRIPT AS ($expr)$opts, PRIMARY KEY (id))"
    ) match {
      case Right(ct: CreateTable) => ct.schema
      case other                  => fail(s"create out $decl [$expr]$opts: $other")
    }

  /** `t` as a client reads it back from its index (`GET /<index>`, `Index.schema`): every computed
    * column from `_meta`, its script with NO parsed expression. `painless` and `sql`, when given,
    * are planted as the `out` column's stored script, as an earlier version (or a hand) left it.
    */
  private def loaded(
    t: SchemaTable,
    painless: Option[String] = None,
    sql: Option[String] = None
  ): SchemaTable = {
    val mappings = t.indexMappings.deepCopy()
    if (painless.isDefined || sql.isDefined)
      mappings.path("_meta").path("columns").path("out").path("script") match {
        case script: ObjectNode =>
          painless.foreach(script.put("painless", _))
          sql.foreach(script.put("sql", _))
        case other => fail(s"no `_meta` script for out: $other")
      }
    val root = mapper.createObjectNode()
    root.set[ObjectNode]("mappings", mappings)
    root.set[ObjectNode]("settings", t.indexSettings.deepCopy())
    Index(t.name, root).schema
  }

  private def outOf(t: SchemaTable): ScriptProcessor =
    t.defaultPipeline.processors
      .collectFirst {
        case p: ScriptProcessor if p.column == "out" => p
      }
      .getOrElse(fail("no out processor"))

  /** Every `_meta.columns.<c>.script.painless` of `t`: what `_meta` stores beside the pipeline. */
  private def storedPainless(t: SchemaTable): Map[String, String] = {
    val declared = t.indexMappings.path("_meta").path("columns")
    declared
      .fieldNames()
      .asScala
      .flatMap { name =>
        Option(declared.path(name).path("script").get("painless")).map(name -> _.asText())
      }
      .toMap
  }

  private def altered(t: SchemaTable, sql: String): SchemaTable = Parser(sql) match {
    case Right(at: AlterTable) => t.merge(at.statements)
    case other                 => fail(s"[$sql]: $other")
  }

  /** An ALTER that changes no column. */
  private val noop = "ALTER TABLE tf1c_p ADD COLUMN IF NOT EXISTS n INT"

  it should "derive the script of a column whose format an ALTER sets or drops, as a CREATE does" in {
    val sqlFormat = "yyyy-MM-dd HH:mm:ss"
    val population = Seq(
      ("TIMESTAMP", "k", sqlFormat),
      ("DATETIME", "k", sqlFormat),
      ("DATE", "k", sqlFormat),
      ("TIME", "k", "HH:mm:ss"),
      ("TIMESTAMP", "CAST(ts AS VARCHAR)", sqlFormat)
    )
    everyCase(population) { case (decl, expr, format) => s"A.opt $decl [$expr] '$format'" } {
      case (decl, expr, format) =>
        val plain = createdTable(decl, expr)
        val formatted = createdTable(decl, expr, ownFormat(format))
        has(outOf(plain).source, castMarker)
        lacks(outOf(formatted).source, castMarker)
        // the live table: the script stored, no expression behind it
        val live = loaded(plain)
        outOf(live).expr shouldBe None
        outOf(live).source shouldBe outOf(plain).source
        val set =
          altered(live, s"ALTER TABLE tf1c_p ALTER COLUMN out SET OPTIONS (format = '$format')")
        outOf(set).source shouldBe outOf(formatted).source
        storedPainless(set)("out") shouldBe outOf(formatted).source
        // and back
        val dropped =
          altered(loaded(formatted), "ALTER TABLE tf1c_p ALTER COLUMN out DROP OPTION format")
        outOf(dropped).source shouldBe outOf(plain).source
        storedPainless(dropped)("out") shouldBe outOf(plain).source
    }
  }

  /** The date parse 0.25.0 stored for `ref`, a DATE column read raw. */
  private def legacyParse(ref: String): String =
    s"""($ref instanceof String ? ($ref.length() > 10 ? ZonedDateTime.parse(($ref).replace(" ", "T"), """ +
    s"DateTimeFormatter.ISO_DATE_TIME.withZone(ZoneId.of('Z'))).withZoneSameInstant(ZoneId.of('Z'))" +
    s""".truncatedTo(ChronoUnit.DAYS) : LocalDate.parse(($ref).replace("/", "-"), """ +
    """DateTimeFormatter.ofPattern("yyyy-MM-dd")).atStartOfDay(ZoneId.of('Z'))) : """ +
    s"Instant.ofEpochMilli($ref).atZone(ZoneId.of('Z')))"

  /** (out type, SCRIPT AS, the bytes 0.25.0 stored in the pipeline and in `_meta`). */
  private val legacyScripts: Seq[(String, String, String)] = Seq(
    (
      "VARCHAR",
      "d::VARCHAR",
      s"def param1 = ${legacyParse("ctx.d")}; ctx.out = (param1 != null ? String.valueOf(param1) : null)"
    ),
    (
      "TIMESTAMP",
      "CAST(ts AS VARCHAR)",
      "def param1 = (ctx.ts instanceof String ? ZonedDateTime.parse((ctx.ts).replace(\" \", \"T\"), " +
      "DateTimeFormatter.ISO_DATE_TIME.withZone(ZoneId.of('Z'))) : " +
      "Instant.ofEpochMilli(ctx.ts).atZone(ZoneId.of('Z'))); " +
      "ctx.out = (param1 != null ? String.valueOf(param1) : null)"
    )
  )

  it should "re-derive the bytes an earlier version stored at any ALTER, and only them, once" in {
    everyCase(legacyScripts) { case (decl, expr, _) => s"out $decl [$expr]" } {
      case (decl, expr, legacy) =>
        val rendered = outOf(createdTable(decl, expr)).source
        rendered should not be legacy
        val live = loaded(createdTable(decl, expr), painless = Some(legacy))
        outOf(live).source shouldBe legacy
        storedPainless(live)("out") shouldBe legacy
        // a schema LOAD -- every query's -- moves no stored byte
        outOf(live.update()).source shouldBe legacy
        val repaired = altered(live, noop)
        outOf(repaired).source shouldBe rendered
        storedPainless(repaired)("out") shouldBe rendered
        // only the Painless moves: the stored SQL, the gates, the processor set are kept
        outOf(repaired).copy(source = legacy) shouldBe outOf(live)
        repaired.defaultPipeline.processors.size shouldBe live.defaultPipeline.processors.size
        // ... and it is written in place: the pipeline and `_meta`'s copy of the script, no reindex
        val diff = live.diff(repaired)
        diff.columns shouldBe empty
        diff.mappings.map {
          case MappingSet(key, _) => key
          case other              => s"$other"
        } shouldBe List("_meta.columns.out.script.painless")
        diff.pipeline should not be empty
        diff.safety shouldBe Safe
        // once: read back, the repaired table is a fixed point
        val again = loaded(repaired)
        altered(again, noop).defaultPipeline.json shouldBe again.defaultPipeline.json
    }
  }

  it should "write the stored copy of a re-derived script in place, and nothing else of `_meta`" in {
    MappingsRules.isSafe("_meta.columns.out.script.painless") shouldBe true
    MappingsRules.isSafe("_meta.columns.c.multi_fields.f.script.painless") shouldBe true
    // a new expression, the script node itself, any other `_meta` key: as before
    MappingsRules.isSafe("_meta.columns.out.script.sql") shouldBe false
    MappingsRules.isSafe("_meta.columns.out.script") shouldBe false
    MappingsRules.isSafe("_meta.columns.out.script.materialized") shouldBe false
    MappingsRules.isSafe("_meta.columns.out.comment") shouldBe false
  }

  it should "leave a table this version wrote as it is: every computed column re-derives into its bytes" in {
    val population: Seq[(String, String, String)] =
      (for { c <- temporals; (_, e) <- forms(c) } yield ("VARCHAR", e, "")) ++
      c5.map { case (_, decl, e) =>
        (decl, e, "")
      } ++
      (for { (_, e) <- f6; decl <- temporalColumns } yield (decl, e, "")) ++
      (for {
        (decl, format) <- ownFormats
        e              <- Seq("k", "CAST(ts AS VARCHAR)")
      } yield (decl, e, ownFormat(format))) ++
      (for {
        mapping <- mappingTypes.flatten
        decl    <- temporalColumns
      } yield (decl, "k", optionsOf(Some(mapping), None))) ++
      Seq(
        ("INT", "n + 1", ""),
        ("TIMESTAMP", "CONCAT(k, 'x')", ""),
        ("KEYWORD", "CONCAT(k, 'x')", "")
      )
    // every shape here is one the other cases of this spec CREATE: none is skipped
    everyCase(population) { case (decl, e, opts) => s"out $decl [$e]$opts" } {
      case (decl, e, opts) =>
        val created = createdTable(decl, e, opts)
        val live = loaded(created)
        storedPainless(live)("out") shouldBe outOf(created).source
        val merged = altered(live, noop)
        merged.defaultPipeline.json shouldBe live.defaultPipeline.json
        storedPainless(merged) shouldBe storedPainless(live)
    }
    // whole tables: a sub-field's script, one reading a sub-field, the vendor-aligned date
    // differences (their stored SQL is the canonical spelling, `DATE_DIFF`, re-parsed here)
    everyCase(
      Seq(
        "CREATE TABLE tf1c_p (id KEYWORD, n INT, birthdate DATE, " +
        "age INT SCRIPT AS (TIMESTAMPDIFF(YEAR, birthdate, CURRENT_DATE)), " +
        "profile STRUCT FIELDS(join_date DATE, " +
        "seniority INT SCRIPT AS (DATEDIFF(CURRENT_DATE, profile.join_date, DAY))), PRIMARY KEY (id))",
        "CREATE TABLE tf1c_p (id KEYWORD, n INT, meta STRUCT FIELDS(dt DATE), " +
        "c TIMESTAMP SCRIPT AS (DATE_TRUNC(meta.dt, MONTH)), PRIMARY KEY (id))",
        s"CREATE TABLE tf1c_p ($columns, a INT SCRIPT AS (DATEDIFF(d, CURRENT_DATE, YEAR)), " +
        "c INTEGER SCRIPT AS (NULLIF(YEAR(d), 0)), PRIMARY KEY (id))"
      )
    )(ddl => s"[$ddl]") { ddl =>
      val created = Parser(ddl) match {
        case Right(ct: CreateTable) => ct.schema
        case other                  => fail(s"create: $other")
      }
      val live = loaded(created)
      storedPainless(live) shouldBe storedPainless(created)
      val merged = altered(live, noop)
      merged.defaultPipeline.json shouldBe live.defaultPipeline.json
      merged.indexMappings.path("_meta") shouldBe live.indexMappings.path("_meta")
    }
  }

  it should "keep a stored script it cannot re-derive, and refuse no ALTER for it (fail open)" in {
    val created = createdTable("TIMESTAMP", "CAST(ts AS VARCHAR)")
    val legacy = legacyScripts(1)._3
    // a stored SQL text this grammar does not accept: the parse fails open
    val unparsed = loaded(created, painless = Some(legacy), sql = Some("### not an expression ###"))
    outOf(unparsed).validationExpr shouldBe None
    val merged = altered(unparsed, noop)
    outOf(merged).source shouldBe legacy
    storedPainless(merged)("out") shouldBe legacy
    validateScriptReferences(merged) shouldBe Right(())
    // a render that throws: the render fails open
    val live = outOf(loaded(created, painless = Some(legacy)))
    (live.rederivedWith(_ => throw new IllegalStateException("no render")) eq live) shouldBe true
    // ... the seam it guards is the production render
    live.rederived(loaded(created), "out", keepsWrittenText = false).source shouldBe outOf(
      created
    ).source
    // a processor holding its expression is `Table.update`'s to derive
    val parsed = outOf(created)
    (parsed.rederivedWith(_ => fail("rendered")) eq parsed) shouldBe true
    // a STORED script records how its value was derived upstream and is never executed here
    // (`Column.processors` skips it): it is not re-derived, against a table that need not hold
    // its operands -- beside a computed column that is
    val two = Parser(
      s"CREATE TABLE tf1c_p ($columns, out TIMESTAMP SCRIPT AS (CAST(ts AS VARCHAR)), " +
      "o2 INT SCRIPT AS (n + 1), PRIMARY KEY (id))"
    ) match {
      case Right(ct: CreateTable) => ct.schema
      case other                  => fail(s"create: $other")
    }
    val twoLive = loaded(two, painless = Some(legacy))
    val stored = twoLive.copy(columns = twoLive.columns.map { c =>
      if (c.name == "out") c.copy(script = c.script.map(_.copy(materialized = true))) else c
    })
    val storedMerged = altered(stored, noop)
    storedPainless(storedMerged)("out") shouldBe legacy
    storedPainless(storedMerged)("o2") shouldBe storedPainless(two)("o2")
  }

  /** `t` with every computed script copied, as a fresh read gives it: its validation parses the
    * stored SQL anew (a `copy` drops the parse a re-derivation handed on).
    */
  private def reparsing(t: SchemaTable): SchemaTable =
    t.copy(columns = t.columns.map(c => c.copy(script = c.script.map(_.copy()))))

  private def scriptOf(t: SchemaTable, name: String): ScriptProcessor =
    t.columns.find(_.name == name).flatMap(_.script).getOrElse(fail(s"no $name script"))

  it should "validate a re-derived script on the parse it was rendered from, once per ALTER" in {
    val created = createdTable("TIMESTAMP", "CAST(ts AS VARCHAR)")
    val live = scriptOf(loaded(created), "out")
    // the parse the render reads is the one the processor it builds carries ...
    var read: Option[PainlessScript] = None
    val rederived = live.rederivedWith { e =>
      read = Some(e)
      live.copy(source = "rendered")
    }
    rederived.source shouldBe "rendered"
    (rederived.validationExpr.get eq read.get) shouldBe true
    // ... a tree of its own, not the memo of the processor read back (a cached table's, which
    // concurrent statements share, while a render writes into the tree it renders)
    (live.validationExpr.get eq read.get) shouldBe false
    // ... which a plain copy drops: it parses again
    (rederived.copy().validationExpr.get eq read.get) shouldBe false

    val two = Parser(
      s"CREATE TABLE tf1c_p ($columns, out TIMESTAMP SCRIPT AS (CAST(ts AS VARCHAR)), " +
      "o2 INT SCRIPT AS (n + 1), PRIMARY KEY (id))"
    ) match {
      case Right(ct: CreateTable) => ct.schema
      case other                  => fail(s"create: $other")
    }
    // at the table: the merged columns keep that parse through every `update()` (a path move), so
    // the ALTER's validation walks it rather than a second parse
    val merged = altered(loaded(two), noop)
    everyCase(Seq("out", "o2"))(c => s"column $c") { c =>
      (scriptOf(merged, c).validationExpr.get eq
      scriptOf(merged.update().update(), c).validationExpr.get) shouldBe true
    }
    // ... and its answer is a fresh parse's, refusals included: no ALTER is refused, or let
    // through, because its validation walked a tree a render had read
    val population: Seq[(String, SchemaTable, String)] = Seq(
      ("no change", loaded(two), noop),
      ("legacy bytes", loaded(two, painless = Some(legacyScripts(1)._3)), noop),
      (
        "format set",
        loaded(two),
        "ALTER TABLE tf1c_p ALTER COLUMN out SET OPTIONS (format = 'yyyy-MM-dd HH:mm:ss')"
      ),
      ("operand dropped", loaded(two), "ALTER TABLE tf1c_p DROP COLUMN n"),
      ("NULLIF over a keyword stored", loaded(two, sql = Some("NULLIF(k, 0)")), noop),
      (
        "TIME compared with a TIMESTAMP stored",
        loaded(two, sql = Some("CASE WHEN CAST(ts AS TIME) > ts THEN 1 ELSE 0 END")),
        noop
      ),
      ("date arithmetic stored", loaded(two, sql = Some("d * 2")), noop),
      ("unparseable text stored", loaded(two, sql = Some("### not an expression ###")), noop)
    )
    everyCase(population)(_._1) { case (_, live, alter) =>
      val after = altered(live, alter)
      validateScriptReferences(after) shouldBe validateScriptReferences(reparsing(after))
    }
    // the refusal is still there
    val dropped = altered(loaded(two), "ALTER TABLE tf1c_p DROP COLUMN n")
    validateScriptReferences(dropped).isLeft shouldBe true
  }

  // ----------------------------------------------------------------------------------- controls

  behavior of "what keeps its bytes (TF-1c, AC 4)"

  it should "not touch a non-temporal conversion to text" in {
    everyCase(
      Seq(
        "n::VARCHAR",
        "CONCAT(k, 'x')",
        "CAST(TRY_CAST(s AS BIGINT) AS VARCHAR)",
        "UPPER(n::VARCHAR)",
        "CASE WHEN n > 4 THEN k ELSE 'z' END"
      )
    )(expr => s"[$expr]") { expr =>
      val q = field(expr)
      textMarkers.foreach(m => lacks(q, m))
      processorOf(expr, "VARCHAR", columns).foreach { p =>
        textMarkers.foreach(m => lacks(p, m))
        p should not include processorDate
      }
    }
    // the base's bytes, byte for byte: `String.valueOf` of a number or a keyword is its SQL text
    field("n::VARCHAR") shouldBe
    "def param1 = (doc['n'].size() == 0 ? null : doc['n'].value); " +
    "(param1 != null ? String.valueOf(param1) : null)"
    field("CONCAT(k, 'x')") shouldBe
    "def param1 = (doc['k'].size() == 0 ? null : doc['k'].value); " +
    "((param1 == null ? \"\" : String.valueOf(param1)) + \"x\")"
  }

  it should "not touch a transform nor a context-free rendering (DS-7)" in {
    everyCase(for { c <- temporals; f <- forms(c) } yield f._2)(expr => s"[$expr]") { expr =>
      Try(field(expr, PainlessContextType.Transform)).foreach { src =>
        textMarkers.foreach(m => lacks(src, m))
      }
      Try(outField(expr).painless(None)).foreach { src =>
        textMarkers.foreach(m => lacks(src, m))
      }
    }
  }
}
