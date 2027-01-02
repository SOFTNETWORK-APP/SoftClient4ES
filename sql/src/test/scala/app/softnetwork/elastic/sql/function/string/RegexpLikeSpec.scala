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

package app.softnetwork.elastic.sql.function.string

import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.{SingleSearch, Update}
import app.softnetwork.elastic.sql.schema.{Column, Table}
import app.softnetwork.elastic.sql.`type`.{SQLTypeUtils, SQLTypes}
import app.softnetwork.elastic.sql.{
  PainlessContext,
  PainlessContextType,
  RegexLiteral,
  UnreadablePattern
}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.util.regex.Pattern
import scala.util.{Random, Try}

/** `REGEXP_LIKE` runs: its pattern enters the script as a `/…/` literal, the only form Painless
  * takes. It called `java.util.regex.Pattern.compile`, which Painless refuses, so no statement ever
  * answered.
  */
class RegexpLikeSpec extends AnyFlatSpec with Matchers {

  private val schema: Table = Table(
    "t",
    columns = List(
      Column("k", SQLTypes.Keyword),
      Column("p", SQLTypes.Keyword),
      Column("n", SQLTypes.Int)
    )
  )

  private val readK = "def param1 = (doc['k'].size() == 0 ? null : doc['k'].value); "

  private def statement(sql: String): SingleSearch = Parser(sql) match {
    case Right(ss: SingleSearch) => ss.update(Some(schema))
    case other                   => fail(s"[$sql] expected a SingleSearch, got $other")
  }

  private def script(
    call: String,
    contextType: PainlessContextType = PainlessContextType.Query
  ): String = {
    val ctx = PainlessContext(contextType)
    val body = statement(s"SELECT $call FROM t").select.fields.head.painless(Some(ctx))
    s"$ctx$body"
  }

  private def condition(where: String): String = {
    val ctx = PainlessContext(PainlessContextType.Query)
    val body = statement(s"SELECT k FROM t WHERE $where").where
      .flatMap(_.criteria)
      .getOrElse(fail(s"no condition in $where"))
      .painless(Some(ctx))
    s"$ctx$body"
  }

  /** The statement as it reads back, or its refusal. */
  private def rendered(sql: String): String = Parser(sql) match {
    case Right(parsed) => parsed.sql
    case Left(error)   => s"refused: ${error.msg}"
  }

  private def refusal(sql: String): String = Parser(sql) match {
    case Left(error) => error.msg
    case Right(_)    => fail(s"[$sql] is accepted")
  }

  // ---------------------------------------------------------------------------------- the script

  "REGEXP_LIKE" should "find its pattern, a literal of the script, in the text" in {
    script("REGEXP_LIKE(k, 'x')") shouldBe
    s"$readK(param1 == null) ? null : (def)(param1 =~ /x/)"
    script("REGEXP(k, '^a|b$')") shouldBe
    s"$readK(param1 == null) ? null : (def)(param1 =~ /(?d)^a|b$$/)"
    script("REGEXP_LIKE('Hello', 'HEL', 'i')") shouldBe """(def)("Hello" =~ /HEL/iu)"""
  }

  it should "read the value an ingest processor reads" in {
    script("REGEXP_LIKE(k, 'x')", PainlessContextType.Processor) shouldBe
    "def param1 = ctx.k; (param1 == null) ? null : (def)(param1 =~ /x/)"
  }

  // the NULL test read the call alone, without its guard: a NULL text stayed NULL
  it should "be tested whole by a COALESCE, as any function guarded against NULL" in {
    val calls = Seq(
      "REGEXP_LIKE(k, 'a')" -> "false",
      "UPPER(k)"            -> "'z'",
      "LENGTH(k)"           -> "0"
    )
    for {
      (call, default) <- calls
      contextType     <- Seq(PainlessContextType.Query, PainlessContextType.Processor)
    } {
      val rendered = script(s"COALESCE($call, $default)", contextType)
      withClue(s"[$call, $contextType] $rendered: ") {
        // tested enclosed: its own parenthesis, then the guard's
        rendered should include("(((param1 == null) ? null : ")
        if (default == "0")
          rendered should include regex """\) != null \? \(def\)\(\(param1 == null\) \? null : """
        else rendered should include regex """\) != null \? \(param1 == null\) \? null : """
      }
    }
  }

  it should "stand outside what tells a conditional from a value" in {
    Seq(
      """(p =~ /a\)b/) ? x : 0"""       -> true,
      """(p ==~ /(?d)[(]?/) ? x : 0"""  -> true,
      """p =~ /a?b/"""                  -> false,
      """!(p =~ /\(?/)"""               -> false,
      """(p / 2) ? x : 0"""             -> true,
      """p / 2 / (c ? 1 : 2)"""         -> false,
      """p.replace("/", "-") == "a?"""" -> false,
      """p.replace("/", "-") ? x : 0""" -> true,
      """ctx.a?.b"""                    -> false
    ).foreach { case (rendered, conditional) =>
      withClue(s"[$rendered] ") {
        SQLTypeUtils.openConditional(rendered) shouldBe conditional
      }
    }
  }

  it should "test the value of a function for NULL, bound once" in {
    script("REGEXP_LIKE(UPPER(k), 'X')") shouldBe
    s"${readK}def lv1 = (param1 == null) ? null : param1.toUpperCase(); " +
    "(lv1 == null ? null : (def)(lv1 =~ /X/))"
    Seq(PainlessContextType.Query, PainlessContextType.Processor).foreach { contextType =>
      script("REGEXP_LIKE(COALESCE(k, p), 'X')", contextType) should include regex
      """\(lv(\d+) == null \? null : \(def\)\(lv\1 =~ /X/\)\)"""
    }
  }

  it should "read a number as its text" in {
    script("REGEXP_LIKE(n, '^4')") should include("(String.valueOf(param1) =~ /(?d)^4/)")
  }

  it should "answer NULL for a NULL literal, as the text or as the pattern" in {
    script("REGEXP_LIKE(k, NULL)") shouldBe "null"
    script("REGEXP_LIKE(NULL, 'x')") shouldBe "null"
    Seq("REGEXP_LIKE(k, NULL)", "NOT REGEXP_LIKE(k, NULL)").foreach { where =>
      condition(where) should startWith("def left1 = null; (left1 == null ? false : ")
    }
  }

  it should "read the flags i, c, n, s and m, the last of i and c" in {
    Seq(
      "i"   -> "iu",
      "c"   -> "",
      ""    -> "",
      "ic"  -> "",
      "ci"  -> "iu",
      "n"   -> "s",
      "s"   -> "s",
      "ns"  -> "s",
      "m"   -> "m",
      "inm" -> "iusm"
    ).foreach { case (flags, painless) =>
      withClue(s"flags '$flags': ") {
        script(s"REGEXP_LIKE(k, 'x', '$flags')") should endWith(s"(def)(param1 =~ /x/$painless)")
      }
    }
  }

  // ---------------------------------------------------------------------- a condition of its own

  "REGEXP_LIKE as a condition of its own" should "be the same statement as = true" in {
    Seq(
      "REGEXP_LIKE(k, 'x')"     -> "REGEXP_LIKE(k, 'x') = true",
      "REGEXP(k, 'x')"          -> "REGEXP_LIKE(k, 'x') = true",
      "NOT REGEXP_LIKE(k, 'x')" -> "NOT REGEXP_LIKE(k, 'x') = true",
      "REGEXP_LIKE(k, 'x', 'i') AND n = 1" ->
      "REGEXP_LIKE(k, 'x', 'i') = true AND n = 1",
      "n = 1 AND NOT REGEXP_LIKE(k, 'x')" ->
      "n = 1 AND NOT REGEXP_LIKE(k, 'x') = true",
      "n = 1 OR NOT REGEXP_LIKE(k, 'x') AND n = 2" ->
      "n = 1 OR NOT REGEXP_LIKE(k, 'x') = true AND n = 2",
      "(REGEXP_LIKE(k, 'x') OR REGEXP_LIKE(k, 'y')) AND n > 1" ->
      "(REGEXP_LIKE(k, 'x') = true OR REGEXP_LIKE(k, 'y') = true) AND n > 1"
    ).foreach { case (own, compared) =>
      withClue(s"[$own] ") {
        rendered(s"SELECT k FROM t WHERE $own") shouldBe
        rendered(s"SELECT k FROM t WHERE $compared")
        condition(own) shouldBe condition(compared)
      }
    }
  }

  it should "read back from what it renders" in {
    val once = rendered("SELECT k FROM t WHERE n = 1 AND NOT REGEXP_LIKE(k, 'a\\\\.b', 'i')")
    once should include("REGEXP_LIKE(k, 'a\\\\.b', 'i')")
    rendered(once) shouldBe once
  }

  it should "leave every comparison of the call as it was" in {
    condition("REGEXP_LIKE(k, 'x') = false") should not be condition("REGEXP_LIKE(k, 'x')")
    Seq("= true", "<> true", "= false", "= REGEXP_LIKE(p, 'y')").foreach { compared =>
      withClue(s"[$compared] ") {
        rendered(s"SELECT k FROM t WHERE REGEXP_LIKE(k, 'x') $compared") should include(compared)
      }
    }
  }

  it should "be a condition in a CASE, and be refused over a GROUP BY key in a HAVING" in {
    script("CASE WHEN REGEXP_LIKE(k, 'x') THEN 1 ELSE 0 END") shouldBe
    script("CASE WHEN REGEXP_LIKE(k, 'x') = true THEN 1 ELSE 0 END")
    Seq("", " = true").foreach { compared =>
      refusal(
        "SELECT k, COUNT(*) AS c FROM t GROUP BY k " +
        s"HAVING COUNT(*) > 1 AND REGEXP_LIKE(k, 'x')$compared"
      ) should (
        include("can only express a direct comparison of the key") and include("filter in WHERE")
      )
    }
  }

  it should "be the value of a CASE, after its THEN as after its ELSE" in {
    Seq(
      "CASE WHEN n = 1 THEN REGEXP_LIKE(k, 'x') ELSE false END",
      "CASE WHEN n = 1 THEN false ELSE REGEXP_LIKE(k, 'x') END",
      "CASE WHEN REGEXP_LIKE(p, 'y') THEN REGEXP_LIKE(k, 'x') WHEN n = 1 THEN ISNULL(k) END"
    ).foreach { call =>
      withClue(s"[$call] ") {
        script(call) should include("=~ /x/)")
      }
    }
  }

  // ------------------------------------------------------------------------------------ refusals

  "A pattern REGEXP_LIKE cannot read" should "be refused by name, wherever the call stands" in {
    Seq[String => String](
      call => s"SELECT $call AS r FROM t",
      call => s"SELECT k FROM t WHERE $call",
      call => s"SELECT k FROM t WHERE $call = true",
      call => s"SELECT CASE WHEN $call THEN 1 ELSE 0 END AS r FROM t",
      call => s"SELECT COALESCE($call, false) AS r FROM t",
      call => s"SELECT $call AS r, COUNT(*) AS c FROM t GROUP BY $call",
      call => s"CREATE TABLE u (k KEYWORD, ok BOOLEAN SCRIPT AS ($call))"
    ).foreach { at =>
      withClue(s"[${at("…")}] ") {
        val column = refusal(at("REGEXP_LIKE(k, p)"))
        column should include("string literal, not from p")
        column should include("POSITION(p IN k) > 0")
        refusal(at("REGEXP_LIKE(k, CONCAT('a', p))")) should include("string literal, not from")
        refusal(at("REGEXP_LIKE(k, '[a')")) should include("'[a': Unclosed character class")
        refusal(at("REGEXP_LIKE(k, 'a\\\\')")) should include("it ends with a backslash")
        refusal(at("REGEXP_LIKE(k, '[[:letter:]]')")) should
        include("[:letter:] is no class of characters; the classes are alnum, alpha, ascii,")
        refusal(at("REGEXP_LIKE(k, 'x', 'z')")) should include("the flag 'z'")
      }
    }
  }

  it should "be refused when the statement is rendered, if the parser could not judge it" in {
    // a `?` no one bound, and a column a CASE reads in a script
    an[UnreadablePattern] should be thrownBy condition("REGEXP_LIKE(k, ?)")
    an[UnreadablePattern] should be thrownBy
    script("CASE WHEN k RLIKE 'a\\c\\b' THEN 1 ELSE 0 END")
  }

  it should "wait for the value of a parameter" in {
    Parser("SELECT k FROM t WHERE REGEXP_LIKE(k, ?)").isRight shouldBe true
  }

  // --------------------------------------------------------------------------------- the literal

  "The literal of a pattern" should "keep the bytes of a pattern that needs no escape" in {
    Seq("x", """^\d{3}-\w+$""", """a\\b""", """[^"']+;\{\}""", """\Qa.b\E+""", "é|東京").foreach {
      pattern => RegexLiteral.literal(pattern) shouldBe Right(s"/$pattern/")
    }
  }

  it should "write a slash and a line end so that the literal does not end there" in {
    Seq(
      "a/b"         -> """/a\/b/""",
      """a\/b"""    -> """/a\/b/""",
      """a\\/b"""   -> """/a\\\/b/""",
      """a\\"""     -> """/a\\/""",
      "a\nb"        -> ("/a\\" + "u000Ab/"),
      "a\\\nb"      -> ("/a\\" + "u000Ab/"),
      "a\r  "       -> ("/a\\" + "u000D\\" + "u2028\\" + "u2029/"),
      """\Qa/b\E""" -> """/\Qa\E\/\Qb\E/""",
      """\Qa\"""    -> """/\Qa\\E/""",
      """\c/"""     -> ("/\\" + "u006F/"),
      ""            -> "/(?:)/"
    ).foreach { case (pattern, literal) =>
      withClue(s"[$pattern] ")(RegexLiteral.literal(pattern) shouldBe Right(literal))
    }
    RegexLiteral.literal("(?x)a # one\nb").isLeft shouldBe true
    RegexLiteral.literal("(?i)a # one\nb").isRight shouldBe true
    RegexLiteral.literal("a\\").isLeft shouldBe true
    RegexLiteral.literal("\\c\\").isLeft shouldBe true
  }

  it should "drop a leading .* of a partial match only" in {
    RegexLiteral.find(".*o.*", "") shouldBe Right("/(?d)o.*/")
    RegexLiteral.find(".*?.*o", "") shouldBe Right("/o/")
    RegexLiteral.find(".*", "") shouldBe Right("/(?:)/")
    RegexLiteral.find(".*+o", "") shouldBe Right("/(?d).*+o/")
    RegexLiteral.find("^.*o", "") shouldBe Right("/(?d)^.*o/")
    RegexLiteral.literal(".*o") shouldBe Right("/.*o/")
  }

  /** The pattern of a literal, as Java compiles it in the script. */
  private def compiled(literal: Either[String, String]): Pattern =
    literal.fold(
      reason => fail(reason),
      l => Pattern.compile(l.substring(1, l.lastIndexOf('/')))
    )

  it should "end a line at a line feed only, in a partial match" in {
    // DuckDB: true, false, false (Java alone: false, true, true)
    compiled(RegexLiteral.find("a.b", "")).matcher("a\rb").find() shouldBe true
    compiled(RegexLiteral.find("a$", "")).matcher("a\r").find() shouldBe false
    compiled(RegexLiteral.find("(?m)^b", "")).matcher("a\rb").find() shouldBe false
    compiled(RegexLiteral.find("(?m)^b", "")).matcher("a\nb").find() shouldBe true
    compiled(RegexLiteral.find("a.b", "")).matcher("a\nb").find() shouldBe false
  }

  "A POSIX class" should "be written as Java spells it, between the brackets of a class only" in {
    Seq(
      "[[:alpha:]]+"        -> """/[\p{Alpha}]+/""",
      "[a-z[:^space:]_]"    -> """/[a-z\P{Space}_]/""",
      "[[:word:][:punct:]]" -> """/[\w\p{Punct}]/""",
      "[^[:digit:]]"        -> """/(?d)[^\p{Digit}]/""",
      "[][:xdigit:]]"       -> """/[]\p{XDigit}]/""",
      // what follows is still written by the one writer
      "[[:ascii:]/]/" -> """/[\p{ASCII}\/]\//""",
      // a set of its letters, for every engine
      "x[:digit:]"          -> "/x[:digit:]/",
      "[a][:digit:]"        -> "/[a][:digit:]/",
      """\[[:digit:]"""     -> """/\[[:digit:]/""",
      """\Q[[:digit:]]\E""" -> """/\Q[[:digit:]]\E/"""
    ).foreach { case (pattern, literal) =>
      withClue(s"[$pattern] ")(RegexLiteral.find(pattern, "") shouldBe Right(literal))
    }
    // an unknown name, an upper-case one, and a class that bounds a range: DuckDB refuses them too
    Seq("[[:letter:]]", "[[:ALPHA:]]", "[[::]]", "[a-[:digit:]]").foreach { pattern =>
      withClue(s"[$pattern] ")(RegexLiteral.find(pattern, "").isLeft shouldBe true)
    }
  }

  it should "hold the characters it holds in SQL" in {
    // the ranges the documentation of RE2, DuckDB's engine, gives
    val ranges = Seq(
      "alnum"  -> "0-9A-Za-z",
      "alpha"  -> "A-Za-z",
      "ascii"  -> """\x00-\x7F""",
      "blank"  -> """\t """,
      "cntrl"  -> """\x00-\x1F\x7F""",
      "digit"  -> "0-9",
      "graph"  -> "!-~",
      "lower"  -> "a-z",
      "print"  -> " -~",
      "punct"  -> """!-/:-@\[-`{-~""",
      "space"  -> """\t\n\x0B\f\r """,
      "upper"  -> "A-Z",
      "word"   -> "0-9A-Za-z_",
      "xdigit" -> "0-9A-Fa-f"
    )
    def same(pattern: String, flags: String, expected: String): Unit =
      withClue(s"[$pattern] '$flags' ") {
        val (found, asked) =
          (compiled(RegexLiteral.find(pattern, flags)), Pattern.compile(expected))
        (0 to 0xff).map(_.toChar.toString).filter(c => found.matcher(c).find()) shouldBe
        (0 to 0xff).map(_.toChar.toString).filter(c => asked.matcher(c).find())
      }
    ranges.foreach { case (name, range) =>
      same(s"[[:$name:]]", "", s"[$range]")
      same(s"[[:^$name:]]", "", s"[^$range]")
    }
    // in any case, a letter of one case is a letter
    Seq("upper", "lower").foreach { name =>
      same(s"[[:$name:]]", "iu", "[A-Za-z]")
      same(s"[[:^$name:]]", "iu", "[^A-Za-z]")
      // the flag may be in the pattern, where it holds
      same(s"(?i)[[:$name:]]", "", "[A-Za-z]")
      same(s"(?i:[[:$name:]])", "", "[A-Za-z]")
      same(s"(?:(?i)[[:$name:]])", "", "[A-Za-z]")
    }
    same("(?i:_)|[[:upper:]]", "", "[_A-Z]")
    same("(?:(?i)_)|[[:upper:]]", "", "[_A-Z]")
    same("""\(?i|[[:upper:]]""", "", "[iA-Z]")
    same("[(?i)[:upper:]]", "", "[(?i)A-Z]")
    // and turned off
    same("(?i)_(?-i)|[[:upper:]]", "", "[_A-Z]")
    same("(?-i)[[:upper:]]", "iu", "[A-Z]")
    same("(?i:(?-i:[[:upper:]]))", "", "[A-Z]")
    same("(?i:(?-i:_)|[[:upper:]])", "", "[_A-Za-z]")
    same("(?s-i:[[:upper:]])|(?=_)[[:upper:]_]", "i", "[A-Z_]")
  }

  it should "be read so by an RLIKE over a function too" in {
    RegexLiteral.whole("[[:alpha:]]+/") shouldBe Right("""/[\p{Alpha}]+\//""")
    RegexLiteral.whole("[[:letter:]]").isLeft shouldBe true
    RegexLiteral.whole("a.b$") shouldBe RegexLiteral.literal("a.b$")
  }

  /** Whatever the text of the pattern, the literal ends at its last slash, holds no line feed, and
    * matches what the pattern matches.
    */
  it should "never end before its last slash, and match what its pattern matches" in {
    val random = new Random(14L)
    val pieces = Vector(
      "a",
      "b",
      "/",
      "\\",
      "\n",
      "\r",
      " ",
      "Q",
      "E",
      "c",
      "[",
      "]",
      "(",
      ")",
      "|",
      ".",
      ".*",
      "+",
      "?",
      "*",
      "\"",
      "'",
      "^",
      "$",
      "\\Q",
      "\\E",
      "\\/",
      "\\\\",
      "[:",
      ":]",
      "[[:alpha:]",
      "(?i)",
      "(?-i:"
    )
    // the text of such a class is not what it matches
    val posix = """\[:\^?[^:\]]*:\]""".r
    val texts =
      Vector(
        "",
        "a",
        "b",
        "/",
        "a/b",
        "\\",
        "a\\",
        "\n",
        "a\nb",
        "\r",
        "a\rb",
        "\"",
        "ab",
        "b/a\\b",
        "QE"
      )

    // the first `/` no backslash escapes
    def end(literal: String): Int = {
      var i = 1
      while (i < literal.length && literal.charAt(i) != '/')
        i += (if (literal.charAt(i) == '\\') 2 else 1)
      i
    }
    def check(pattern: String, literal: String, asked: Pattern): Unit = {
      val written = Pattern.compile(literal.substring(1, literal.length - 1))
      texts.foreach { text =>
        withClue(s"over [$text] ") {
          written.matcher(text).find() shouldBe asked.matcher(text).find()
        }
      }
    }

    var compared = 0
    (1 to 20000).foreach { _ =>
      val pattern = Seq.fill(1 + random.nextInt(7))(pieces(random.nextInt(pieces.size))).mkString
      // a partial match ends a line at a line feed only
      def asked(flags: Int): Option[Pattern] = Try(Pattern.compile(pattern, flags)).toOption
      withClue(s"[$pattern] ") {
        Seq(
          RegexLiteral.literal(pattern) -> asked(0),
          RegexLiteral.find(pattern, "") ->
          asked(Pattern.UNIX_LINES).filter(_ => posix.findFirstIn(pattern).isEmpty)
        ).foreach { case (written, expected) =>
          written.foreach { literal =>
            withClue(s"as [$literal] ") {
              literal.charAt(0) shouldBe '/'
              end(literal) shouldBe literal.length - 1
              literal.contains("\n") shouldBe false
              expected.foreach { p =>
                compared += 1
                check(pattern, literal, p)
              }
            }
          }
        }
        // what Java refuses is never sent
        if (asked(0).isEmpty) RegexLiteral.find(pattern, "").isLeft shouldBe true
      }
    }
    compared should be > 1000
  }

  // ------------------------------------------------------------------------ RLIKE over a function

  "RLIKE over a function" should "keep its bytes, and its literal closed" in {
    Seq(
      "a/b"             -> """==~ /a\/b/)""",
      """a\\.c[0-9]+""" -> """==~ /a\.c[0-9]+/)""",
      // a slash the user has escaped stays one (0.26.0 failed to compile it)
      """a\/b""" -> """==~ /a\/b/)"""
    ).foreach { case (pattern, literal) =>
      withClue(s"[$pattern] ")(condition(s"UPPER(k) RLIKE '$pattern'") should include(literal))
    }
    condition("UPPER(k) LIKE 'A/B_'") should include("""==~ /A\/B./)""")
  }

  it should "be refused when its last backslash escapes nothing" in {
    Seq("k", "UPPER(k)").foreach { text =>
      refusal(s"SELECT k FROM t WHERE $text RLIKE 'a\\\\'") should include("ends with a backslash")
    }
    Parser("SELECT k FROM t WHERE k RLIKE 'a\\\\\\\\'").isRight shouldBe true
  }

  it should "be refused by the parser when no literal can hold its pattern" in {
    Seq(
      "'a\\c\\b'"      -> "it holds \\c before a backslash",
      "'(?x)a\u2028b'" -> "it holds a line end beside the inline flag x"
    ).foreach { case (pattern, reason) =>
      withClue(s"[$pattern] ") {
        refusal(s"SELECT k FROM t WHERE UPPER(k) RLIKE $pattern") should include(reason)
        // over a column it is an index query, which has no literal
        Parser(s"SELECT k FROM t WHERE k RLIKE $pattern").isRight shouldBe true
      }
    }
  }

  // -------------------------------------------------------------------------------------- UPDATE

  "An UPDATE" should "not ignore the failure of a script that runs a regular expression" in {
    Parser(
      "UPDATE t SET ok = REGEXP_LIKE(k, 'x'), " +
      "c = CASE WHEN UPPER(k) LIKE 'A%B' THEN 1 ELSE 0 END, " +
      "s = CONCAT(k, ' =~ /x/ '), u = UPPER(k), v = 1"
    ) match {
      case Right(update: Update) =>
        update.customPipeline.processors.map(p => p.column -> p.ignoreFailure) shouldBe
          Seq("ok" -> false, "c" -> false, "s" -> true, "u" -> true, "v" -> true)
      case other => fail(s"expected an UPDATE, got $other")
    }
  }
}
