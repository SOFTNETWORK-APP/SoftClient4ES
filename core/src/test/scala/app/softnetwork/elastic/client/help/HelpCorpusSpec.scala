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

package app.softnetwork.elastic.client.help

import app.softnetwork.elastic.sql.SQLKeywords
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.{SearchStatement, Statement}
import org.json4s.{DefaultFormats, Formats, JString, JValue}
import org.json4s.native.JsonMethods.parse
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.lang.reflect.{Modifier, ParameterizedType}
import java.util.Locale
import scala.io.Source
import scala.util.{Failure, Success, Try}

/** Anti-drift guard for the shipped help corpus (Story 20.7, Epic 19 OQ-3).
  *
  * The corpus is walked, never enumerated: a hard-coded list of known-bad entries is precisely the
  * artefact that let phantoms #11-13 (the three `help/functions/json` docs) appear unnoticed for
  * months. Every help document on disk must name either a function spelling the parser accepts, or
  * one of the four parser words that own a help page without being functions.
  *
  * This spec IS the deliverable: it never uses `assume`, because a cancelled ScalaTest is not a
  * failure and `sbt test` still exits 0 (`project_elasticsql_build_test_facts`).
  */
class HelpCorpusSpec extends AnyFlatSpec with Matchers {

  private implicit val formats: Formats = DefaultFormats

  /** Help topics that are real parser words but are NOT functions, so they can never appear in
    * `SQLKeywords.functionWords`:
    *   - `CASE` - clause form, `function/cond/package.scala:55`, in `clauseTokens`
    *   - `INTERVAL` - clause form, `time/package.scala:162`, in `clauseTokens`
    *   - `PI` - bare-word literal, `package.scala:643`, in `literalTokens` (`SELECT PI`, not
    *     `PI()`)
    *   - `RANDOM` - bare-word literal, `package.scala:649`, in `literalTokens`
    *
    * Escape hatch for CLAUSE and LITERAL tokens only, and the escape-hatch assertion checks
    * membership against the tokens' CANONICAL `sql` spellings - never `flatMap(wordsOf)`, whose
    * split of `"LEFT\\s+OUTER"` (`query/From.scala:45`) would also admit the fragment `OUTER`,
    * which is not valid syntax alone.
    */
  private val NonFunctionTopics: Set[String] = Set("CASE", "INTERVAL", "PI", "RANDOM")

  /** Canonical single-token spellings that own a help page without being functions. */
  private val ClauseAndLiteralSql: Set[String] =
    (SQLKeywords.clauseTokens ++ SQLKeywords.literalTokens).map(_.sql.toUpperCase).toSet

  // --- corpus location ---------------------------------------------------------------
  //
  // Two views, both walked, results unioned:
  //   1. the classpath copy under `<module>/target/.../classes` - what actually ships and what
  //      `HelpJsonLoader` reads;
  //   2. the source tree - what is on disk in the repo.
  // Unioning is monotone-safe: a phantom in EITHER view fails the walk, so a stale `target/` can
  // never mask a source deletion and an uncopied resource can never mask a source addition. A
  // STALE `target/` therefore makes the walk RED, not green - remedy: `sbt core/clean`.
  //
  // AD-2b (story HELP-1a) - THE UNION IS MONOTONE-SAFE IN ONE DIRECTION ONLY. It holds for every
  // doc -> parser assertion, where an extra document can only ADD failures. It INVERTS for a
  // parser -> doc assertion, where an extra document REMOVES one: delete `pi.json` from the source
  // tree while a stale `target/` still holds it and a union-based reverse assertion stays GREEN.
  // "Every canonical function has a help document" therefore reads `sourceDocsUnder`, the SOURCE
  // view alone. Do not "restore consistency" by switching it to `docsUnder` - that reopens the hole.

  private def classpathRoot(sub: String): Option[File] =
    Option(getClass.getClassLoader.getResource(s"help/$sub"))
      .filter(
        _.getProtocol == "file"
      ) // a `jar:` URL means the corpus was packaged; the source view covers it
      .map(url => new File(url.toURI))
      .filter(_.isDirectory)

  private def sourceRoot(sub: String): Option[File] =
    Seq(
      new File(s"core/src/main/resources/help/$sub"), // sbt runs from the repo root (no `fork`)
      new File(s"src/main/resources/help/$sub") // module-local invocation
    ).find(_.isDirectory)

  private def roots(sub: String): Seq[File] =
    (classpathRoot(sub).toSeq ++ sourceRoot(sub).toSeq).distinct

  private def entries(dir: File): Seq[File] =
    Option(dir.listFiles).getOrElse(Array.empty[File]).toSeq.sortBy(_.getName)

  /** Directories that can hold a document. A directory with no `.json` file ANYWHERE beneath it is
    * skipped.
    *
    * Story HELP-1a AC 7 / reference D. sbt's resource sync leaves an EMPTY directory behind under
    * `<module>/target/scala-2.13/classes` when a category is deleted from source - that is exactly
    * what `help/functions/json` became when story 20.7 removed the four phantom documents - and the
    * classpath view then reported a category `HelpJsonLoader` does not declare. The suite went RED
    * on a normal working copy for a reason that had nothing to do with the corpus, and a red that a
    * developer learns to dismiss as noise is a guard that has stopped guarding.
    *
    * An empty directory holds no document, so it can hide nothing: filtering it leaves 20.7's
    * monotone-safe union INTACT. The two alternatives were both refused - "walk the source tree
    * instead" reverses the union decision recorded above and reopens the hole it closed, and "a
    * better failure message naming `sbt core/clean`" leaves the suite failing.
    *
    * The test is `.json` ANYWHERE beneath, not directly inside: a category holding only a
    * sub-directory of documents must stay visible to the "exactly two levels deep" assertion. And
    * `_index.json` does not count - it is not a document, so a stale category left holding only its
    * index is just as empty as one holding nothing, and would otherwise walk straight back into the
    * failure this filter exists to remove.
    */
  private def hasJsonBeneath(dir: File): Boolean =
    entries(dir).exists(f =>
      (f.isFile && f.getName.endsWith(".json") && f.getName != "_index.json") ||
      (f.isDirectory && hasJsonBeneath(f))
    )

  private def dirsOf(root: File): Seq[File] =
    entries(root).filter(_.isDirectory).filter(hasJsonBeneath)

  private def docsOf(category: File): Seq[File] =
    entries(category).filter(f =>
      f.isFile && f.getName.endsWith(".json") && f.getName != "_index.json"
    )

  private def read(f: File): String = {
    val src = Source.fromFile(f, "UTF-8")
    try src.mkString
    finally src.close()
  }

  /** Parse or fail NAMING THE FILE - a raw json4s stack trace would abort the walk with no path. */
  private def json(f: File): JValue =
    Try(parse(read(f))) match {
      case Success(v) => v
      case Failure(e) =>
        fail(s"help document is not parseable JSON: ${f.getPath} (${e.getMessage})")
    }

  private def indexEntries(category: File): List[String] = {
    val idx = new File(category, "_index.json")
    if (!idx.isFile) Nil
    else
      Try(json(idx).extract[List[String]]).getOrElse(
        fail(s"_index.json is not a JSON array of file names: ${idx.getPath}")
      )
  }

  /** (relative path, document file) for every help document under `sub`, in the given views. */
  private def docFiles(sub: String, views: Seq[File]): Seq[(String, File)] =
    for {
      root <- views
      cat  <- dirsOf(root)
      doc  <- docsOf(cat)
    } yield (s"$sub/${cat.getName}/${doc.getName}", doc)

  /** The topic a document claims: its JSON `name` field - the key `HelpJsonLoader` registers -
    * never the filename: `MONTH_OF_YEAR.sql == "MONTH"`, so filenames and tokens disagree by
    * design. (`DialectCensusSpec` keys on the FILENAME from the `sql` module; the two guards
    * deliberately watch different things.)
    */
  private def topicOfJson(jdoc: JValue, where: String): String =
    jdoc \ "name" match {
      case JString(n) => n.toUpperCase(Locale.ROOT)
      case other      => fail(s"help document has no string `name` field: $where ($other)")
    }

  private def topicOf(doc: File): String = topicOfJson(json(doc), doc.getPath)

  /** (relative path, uppercase topic) for every help document under `sub`, in EVERY view. */
  private def docsUnder(sub: String): Seq[(String, String)] =
    docFiles(sub, roots(sub)).map { case (rel, doc) => (rel, topicOf(doc)) }

  /** The same, restricted to the SOURCE view - the only sound basis for a parser -> doc assertion
    * (AD-2b, and the reason recorded on the union comment above).
    */
  private def sourceDocsUnder(sub: String): Seq[(String, String)] =
    docFiles(sub, sourceRoot(sub).toSeq).map { case (rel, doc) => (rel, topicOf(doc)) }

  private def functionDocs: Seq[(String, String)] = docsUnder("functions")

  /** A JSON string field, or a failure NAMING the document - a `MappingException` from json4s
    * carries no path.
    */
  private def stringAt(v: JValue, field: String, where: String): String = v \ field match {
    case JString(s) => s
    case other      => fail(s"$where: `$field` is not a JSON string ($other)")
  }

  private def stringOf(v: JValue, where: String): String = v match {
    case JString(s) => s
    case other      => fail(s"$where: expected a JSON string ($other)")
  }

  // --- assertions --------------------------------------------------------------------

  "The help corpus" should "be locatable (this spec is the deliverable, never cancelled)" in {
    withClue(
      s"help/functions found neither on the test classpath nor under the working directory " +
      s"(${new File(".").getAbsolutePath}); run from the repo root with: sbt core/testOnly *HelpCorpusSpec\n"
    ) { roots("functions") should not be empty }
    withClue("help/commands not found; same remedy\n") { roots("commands") should not be empty }
    functionDocs should not be empty
    docsUnder("commands") should not be empty
  }

  it should "be exactly two levels deep, so no document can hide from the walk" in {
    for {
      sub  <- Seq("commands", "functions")
      root <- roots(sub)
    } {
      withClue(
        s"[${root.getPath}] loose files beside the category directories - HelpJsonLoader never reads " +
        s"them and the walk never sees them: ${entries(root).filter(_.isFile).map(_.getName)}\n"
      ) {
        entries(root).filter(_.isFile) shouldBe empty
      }
      dirsOf(root).foreach { cat =>
        withClue(
          s"[${cat.getPath}] sub-directories inside a category - a document one level deeper is " +
          s"invisible to BOTH the loader and this walk: ${dirsOf(cat).map(_.getName)}\n"
        ) {
          dirsOf(cat) shouldBe empty
        }
      }
    }
  }

  "Every function help document" should "publish only syntax the parser accepts" in {
    val unexplained = functionDocs.filterNot { case (_, topic) =>
      SQLKeywords.functionWords.contains(topic) || NonFunctionTopics.contains(topic)
    }.distinct
    withClue(
      "these help documents publish syntax the parser REJECTS. Fix one of three ways: implement the " +
      "function, delete the document AND its `_index.json` entry in the same commit, or - only for a " +
      "clause/literal token - record it in NonFunctionTopics with a source citation.\n" +
      unexplained.map { case (p, t) => s"  $p -> $t" }.mkString("\n") + "\n"
    ) { unexplained shouldBe empty }
  }

  it should "map each topic to exactly one document" in {
    // `loadFunctions` ends in `.toMap` over `name.toUpperCase -> ...` and `List[(K, V)].toMap`
    // keeps the LAST pair, silently shadowing the earlier document.
    val shadowed = functionDocs.distinct.groupBy(_._2).filter(_._2.size > 1)
    withClue(
      s"topics claimed by more than one document - the last one loaded wins SILENTLY: " +
      s"${shadowed.map { case (t, ds) => s"$t <- ${ds.map(_._1).mkString(", ")}" }.mkString("; ")}\n"
    ) {
      shadowed shouldBe empty
    }
  }

  it should "keep the non-function escape hatch honest" in {
    withClue("a NonFunctionTopics entry that IS a function - drop it from the set\n") {
      NonFunctionTopics.intersect(SQLKeywords.functionWords) shouldBe empty
    }
    // Canonical clause/literal spellings only. `IF`, `TRUNCATE` and `JSON_ARRAY` (statementWords)
    // and compound fragments such as `OUTER` are all rejected, so a phantom cannot be laundered
    // here.
    withClue(
      "a NonFunctionTopics entry that is not the canonical spelling of a clause or literal token\n"
    ) {
      NonFunctionTopics.diff(ClauseAndLiteralSql) shouldBe empty
    }
    // AC-6 demonstration: the laundering candidates are rejected by the canonical-spelling gate
    // itself - `IF`, `TRUNCATE`, `JSON_ARRAY` are statementWords only, and `OUTER` exists only as
    // a fragment of `"LEFT\\s+OUTER"`-style `words` entries, never as a token's canonical `sql`.
    withClue(
      "a statementWord or compound fragment leaked into the canonical clause/literal set\n"
    ) {
      ClauseAndLiteralSql.intersect(Set("IF", "TRUNCATE", "JSON_ARRAY", "OUTER")) shouldBe empty
    }
  }

  "Every command help document" should "name a statement phrase the parser knows" in {
    // Command topics are multi-word statement phrases (`CREATE ENRICH POLICY`, `SHOW WATCHER
    // STATUS`). `allWords` is the RIGHT surface here - it unions statementWords with the clause
    // tokens that supply `SELECT`. (The "never use allWords" rule is about FUNCTION claims only.)
    val unknown = docsUnder("commands").distinct
      .map { case (path, topic) =>
        path -> topic.split("\\s+").filterNot(SQLKeywords.allWords.contains).toList
      }
      .filter(_._2.nonEmpty)
    withClue(
      "these command help documents contain words the parser does not know:\n" +
      unknown.map { case (p, ws) => s"  $p -> ${ws.mkString(", ")}" }.mkString("\n") + "\n"
    ) {
      unknown shouldBe empty
    }
  }

  "Every help category index" should "name exactly the documents present beside it" in {
    for {
      sub  <- Seq("commands", "functions")
      root <- roots(sub)
      cat  <- dirsOf(root)
    } {
      val onDisk = docsOf(cat).map(_.getName).toSet
      val indexed = indexEntries(cat).toSet
      val where = s"${root.getPath}/${cat.getName}"
      withClue(
        s"[$where] indexed but absent - HelpJsonLoader skips these SILENTLY: ${indexed.diff(onDisk)}\n"
      ) {
        indexed.diff(onDisk) shouldBe empty
      }
      withClue(
        s"[$where] present but unindexed - invisible in `.help`; this is how 10 phantoms hid: ${onDisk
          .diff(indexed)}\n"
      ) {
        onDisk.diff(indexed) shouldBe empty
      }
    }
  }

  "HelpJsonLoader" should "enumerate every category directory that exists" in {
    val checks = Seq(
      ("functions", HelpJsonLoader.functionCategories.toSet),
      ("commands", HelpJsonLoader.commandCategories.toSet)
    )
    checks.foreach { case (sub, declared) =>
      val present = roots(sub).flatMap(dirsOf).map(_.getName).toSet
      withClue(
        s"[$sub] category directories the loader never reads - silently invisible: ${present.diff(declared)}\n"
      ) {
        present.diff(declared) shouldBe empty
      }
      withClue(
        s"[$sub] categories the loader names but which do not exist: ${declared.diff(present)}\n"
      ) {
        declared.diff(present) shouldBe empty
      }
    }
  }

  // --- HELP-1a: the two probes, and the parser -> doc direction ------------------------
  //
  // Every assertion above runs doc -> parser (does this document NAME something the parser
  // accepts). None of them reads `examples[]` or `syntax[]`, and none runs parser -> doc. That is
  // why 32 of 262 published examples could be rejected by the engine shipping in the same jar -
  // including the corpus's most-copied `GROUP BY` + `COUNT(*)` example - while this suite stayed
  // green, and why `LAST_DAY`/`EPOCHDAY` could parse with no help page at all.

  private case class Snippet(path: String, where: String, sql: String)

  private def examplesUnder(sub: String): Seq[Snippet] =
    (for {
      (rel, doc) <- docFiles(sub, roots(sub))
      (ex, i)    <- (json(doc) \ "examples").children.zipWithIndex
    } yield {
      val where = s"$rel examples[$i]"
      Snippet(rel, where, stringAt(ex, "sql", where))
    }).distinct

  "Every published example" should "parse against the real Parser" in {
    val all = examplesUnder("commands") ++ examplesUnder("functions")
    // Vacuity guard: every document publishes at least one example today, so a walk that lost a
    // view - or a `docFiles` that silently returned nothing - cannot look like a pass.
    val documented =
      docFiles("commands", roots("commands")) ++ docFiles("functions", roots("functions"))
    withClue(
      "documents that published no probed example - the probe walked less than the corpus\n"
    ) {
      documented.map(_._1).toSet.diff(all.map(_.path).toSet) shouldBe empty
    }
    val rejected = all.flatMap { s =>
      Parser(s.sql) match {
        case Left(e)  => Some(s"  ${s.where}: ${s.sql}\n    -> ${e.msg}")
        case Right(_) => None
      }
    }.distinct
    withClue(
      "these PUBLISHED examples are REJECTED by the parser shipping in the same jar. A help corpus " +
      "is a reference, not a source of failing SQL: rewrite the example into a form the engine " +
      "accepts today (never delete it - a function whose only example is removed is undocumented " +
      "in practice while this suite goes green). Two contradictory lines under ONE name mean the " +
      "classpath copy is stale, not that the corpus is inconsistent - remedy: `sbt core/clean`.\n" +
      rejected.mkString("\n") + "\n"
    ) {
      rejected shouldBe empty
    }
  }

  /** Placeholder substitutions for the `syntax[]` probe.
    *
    * A syntax template is not SQL - it is a template - so the probe fills its declared parameters
    * in and wraps the result as `SELECT <line> FROM t`. NAME-keyed overrides beat the type rule:
    *   - `data_type` is typed `KEYWORD`, and the type rule would emit `CAST(a AS MONTH)`;
    *   - `DISTINCT column` is a parameter literally named with a space (see above);
    *   - `*` is a parameter literally named `*`, and the template is already valid.
    *
    * An unmapped type FAILS rather than skipping: a new parameter type must extend this table
    * deliberately, not disappear from the probe silently.
    *
    * This is a probeability compromise, not a clean bill of health, in two directions. Substituting
    * `1` for `exponent` certifies `POW(base, exponent)` while what a user actually writes -
    * `POW(rate, years)` - is rejected, because `POW`'s exponent slot accepts only an integer
    * literal; substituting a literal can therefore never catch a "must be a column" restriction
    * either. And every template is probed in PROJECTION position (`SELECT <line> FROM t`), so a
    * predicate-shaped function is certified there while its documented `WHERE` usage may still be
    * rejected: a function other than `ISNULL`, `ISNOTNULL` and `REGEXP_LIKE` is no condition of its
    * own. The templates are right; the engine gaps are recorded against the examples, and in the
    * documents' own `notes`, instead.
    */
  /** Replace a placeholder on WORD BOUNDARIES where the name is word-shaped.
    *
    * `sortBy(-length)` only protects one parameter name from another; it does nothing about a name
    * occurring inside surrounding template text. `date_add` and friends declare a parameter named
    * `n` and publish a line containing `unit` - which survives today only because `unit` is longer
    * and its replacement happens to contain no lowercase `n`. A bare `String.replace` there would
    * corrupt the template and then blame the CORPUS for the probe's own defect.
    */
  private def substituteName(line: String, name: String, sub: String): String =
    if (name.matches("[A-Za-z_][A-Za-z0-9_]*"))
      line.replaceAll(
        "\\b" + java.util.regex.Pattern.quote(name) + "\\b",
        java.util.regex.Matcher.quoteReplacement(sub)
      )
    else line.replace(name, sub)

  private def substituteFor(name: String, tpe: String, where: String): Option[String] =
    name match {
      case "*"               => None
      case "data_type"       => Some("INT")
      case "DISTINCT column" => Some("DISTINCT a")
      // A placeholder NAMED `column` is an identifier slot whatever type it declares. Eight
      // aggregates type it `NUMERIC`, and the type rule would probe `AVG(column)` as `AVG(1)` -
      // green on an input nobody writes, with the identifier path never exercised. `percentile_*`
      // is worse: `WITHIN GROUP (ORDER BY 1)` is an ORDINAL since #298, so the template would be
      // certified by a positional reference to the aggregate itself.
      case "column" => Some("a")
      // `REGEXP_LIKE`'s letters are a closed set, and a letter it does not read is refused
      case "flags" => Some("'i'")
      case _ =>
        tpe.toUpperCase match {
          case "NUMERIC" | "INT" => Some("1")
          // NOT `1`: the `double` production requires a decimal point
          // (`parser/type/package.scala:58-59`), so an integer literal in a DOUBLE slot is
          // rejected and the probe would MANUFACTURE a failure - `POINT(1, 1)` is rejected
          // where `POINT(1.0, 1.0)` parses.
          case "DOUBLE"                                => Some("1.0")
          case "VARCHAR"                               => Some("'x'")
          case "DATE" | "TIMESTAMP" | "DATE/TIMESTAMP" => Some("a")
          case "GEO_POINT" | "WILDCARD" | "ANY"        => Some("a")
          case "KEYWORD"                               => Some("MONTH")
          case other =>
            fail(
              s"$where: parameter `$name` has type `$other`, which the syntax probe's substitution " +
              s"table does not map. Add it to `substituteFor` - do not let it skip the probe."
            )
        }
    }

  /** BNF metacharacters. A template carrying any of these describes optionality or repetition and
    * is not probeable as written - which is a statement about probeability, NOT about correctness:
    * `create_table.json` `syntax[8]` was metachar-bearing AND wrong (the keyword is `PARTITION BY`,
    * `Parser.scala:367`). Such a line is fixed by inspection; this probe can never see it.
    */
  private val BnfMetachars: Set[Char] = Set('[', ']', '{', '}', '<', '>')

  /** `NonFunctionTopics` that are CLAUSE forms. Their `syntax` is block pseudo-code and the form is
    * not projectable (`SELECT a + INTERVAL 1 MONTH FROM t` parses; the bare form does not). `PI`
    * and `RANDOM` - the LITERAL non-function topics - are deliberately NOT excluded: two of the
    * three templates this probe exists to catch are theirs.
    */
  private val ClauseNonFunctionTopics: Set[String] = Set("CASE", "INTERVAL")

  "Every function syntax template" should "parse once its declared parameters are filled in" in {
    // FUNCTION syntax only. A command `syntax` array is one multi-line pseudo-code block, one line
    // per element - elements include "", ")", "alteration1," and "-- Alteration types:" - so it is
    // not SQL at any granularity and is excluded WHOLESALE. That exclusion is why
    // `create_table.json`'s `PARTITIONED BY` survived this guard and had to be fixed by inspection.
    val functionDocFiles = docFiles("functions", roots("functions"))

    // Exercise EVERY declared parameter type, whether or not its document has a probeable syntax
    // line. `substituteFor` is otherwise only reached from inside the comprehension below, so a
    // document whose every line is metachar-bearing would let a new unmapped type disappear from
    // the probe SILENTLY - which is precisely what `substituteFor`'s clue promises cannot happen.
    functionDocFiles.foreach { case (rel, doc) =>
      (json(doc) \ "parameters").children.foreach { p =>
        substituteFor(stringAt(p, "name", rel), stringAt(p, "type", rel), rel)
      }
    }

    def probeable(line: String): Boolean =
      !line.exists(BnfMetachars.contains) && !line.contains("...")

    def syntaxLines(jdoc: JValue, rel: String): Seq[(String, Int)] =
      (jdoc \ "syntax").children.zipWithIndex.map { case (l, i) =>
        (stringOf(l, s"$rel syntax[$i]"), i)
      }

    val probed = for {
      (rel, doc) <- functionDocFiles
      jdoc = json(doc)
      if !ClauseNonFunctionTopics.contains(topicOfJson(jdoc, rel))
      params = (jdoc \ "parameters").children
        .map { p =>
          (stringAt(p, "name", rel), stringAt(p, "type", rel))
        }
        .sortBy(p =>
          -p._1.length
        ) // longest first, or one name that is a substring of another corrupts it
      (line, i) <- syntaxLines(jdoc, rel)
      if probeable(line)
    } yield {
      val where = s"$rel syntax[$i]"
      val filled = params.foldLeft(line) { case (acc, (n, t)) =>
        substituteFor(n, t, where).fold(acc)(sub => substituteName(acc, n, sub))
      }
      (rel, where, line, s"SELECT $filled FROM t")
    }
    // Coverage, to the same standard as the example probe: `probed should not be empty` would stay
    // green on ONE surviving template, and between the two silent skips above (BNF metacharacters,
    // clause topics) coverage could collapse from dozens of templates to a handful with no signal.
    val shouldContribute = functionDocFiles.collect {
      case (rel, doc)
          if !ClauseNonFunctionTopics.contains(topicOf(doc)) &&
            syntaxLines(json(doc), rel).exists(l => probeable(l._1)) =>
        rel
    }.toSet
    withClue(
      "function documents that publish a probeable syntax template which the probe did not " +
      "reach - the walk covered less than the corpus\n"
    ) {
      shouldContribute.diff(probed.map(_._1).toSet) shouldBe empty
    }
    withClue("the syntax probe walked nothing\n") { probed should not be empty }
    val rejected = probed.flatMap { case (_, where, line, sql) =>
      Parser(sql) match {
        case Left(e)  => Some(s"  $where: $line\n    probed as: $sql\n    -> ${e.msg}")
        case Right(_) => None
      }
    }.distinct
    withClue(
      "these published syntax templates describe a form the parser REJECTS:\n" +
      rejected.mkString("\n") + "\n"
    ) {
      rejected shouldBe empty
    }
  }

  "Every canonical function the parser accepts" should "have a help document" in {
    // The FIRST parser -> doc assertion in this file, and the direction that makes the corpus a
    // contract rather than a snapshot. Canonical spellings only (`functionTokens.map(_.sql)`),
    // NEVER `functionWords`: ~54 of those are aliases and an alias needs no document of its own.
    // One-way, never a bijection: docs - canon is `{CASE, INTERVAL, PI, RANDOM, SAFE_CAST}`, the
    // first four `NonFunctionTopics` and the fifth an ALIAS document that legitimately exists
    // (`TRY_CAST` has its own) and which could not be laundered through `NonFunctionTopics`
    // anyway, being neither a clause nor a literal token.
    withClue(
      "the help SOURCE tree was not found; a parser -> doc assertion cannot run against the " +
      s"classpath view alone (AD-2b). Working directory: ${new File(".").getAbsolutePath}\n"
    ) {
      sourceRoot("functions") should not be empty
    }
    withClue("SQLKeywords.functionTokens is empty - this assertion would pass vacuously\n") {
      SQLKeywords.functionTokens should not be empty
    }
    val documented = sourceDocsUnder("functions").map(_._2).toSet
    val undocumented =
      SQLKeywords.functionTokens.map(_.sql.toUpperCase).toSet.diff(documented)
    withClue(
      "the parser accepts these canonical function spellings and the corpus documents none of " +
      "them - `HELP <name>` returns nothing. Add a document under `help/functions/<category>/` " +
      "AND its `_index.json` entry (`loadResourceDirectory` reads only what the index names, so " +
      "the index update is load-bearing for the SHIPPED JAR, not merely for this guard): " +
      s"${undocumented.toSeq.sorted.mkString(", ")}\n"
    ) {
      undocumented shouldBe empty
    }
  }

  "HelpJsonLoader.loadAll()" should "return a topic for every document on disk" in {
    // Every other assertion here reads the raw JSON `name` itself and never calls the loader.
    // `loadCommands`/`loadFunctions` wrap extraction in `Try { ... }.toOption`, so a missing
    // `description`, `shortDescription` or `returnType`, a `syntax` written as a String, an
    // example carrying `description` but no `title`, or a parameter with no `description` all
    // throw `MappingException` and are SILENTLY swallowed - the document satisfies every other
    // assertion in this file and still produces NOTHING at the REPL.
    val db = HelpJsonLoader.loadAll()
    val loaded = db.commands.keySet ++ db.functions.keySet
    val dropped = (docsUnder("commands") ++ docsUnder("functions")).distinct.collect {
      case (rel, topic) if !loaded.contains(topic) => s"  $rel -> $topic"
    }
    withClue(
      "these documents are on disk but `loadAll()` returns no topic for them - the loader's " +
      "`Try { ... }.toOption` swallowed a MappingException, or the document is missing from its " +
      "`_index.json`. Check every required field of `SqlCommandJson`/`FunctionJson`, including " +
      "each example's `title` and each parameter's `description`.\n" +
      dropped.mkString("\n") + "\n"
    ) {
      dropped shouldBe empty
    }
  }

  "Every command help document" should "map each topic to exactly one document" in {
    // `loadCommands` shadows exactly as `loadFunctions` does - `List[(K, V)].toMap` keeps the LAST
    // pair - and the pre-HELP-1a duplicate-topic guard covered functions only.
    val shadowed = docsUnder("commands").distinct.groupBy(_._2).filter(_._2.size > 1)
    withClue(
      s"topics claimed by more than one document - the last one loaded wins SILENTLY: " +
      s"${shadowed.map { case (t, ds) => s"$t <- ${ds.map(_._1).mkString(", ")}" }.mkString("; ")}\n"
    ) {
      shadowed shouldBe empty
    }
  }

  // --- HELP-1b: the STATEMENT parser -> doc direction ----------------------------------
  //
  // The assertion above closes the FUNCTION half of the contract. Its statement half was open, and
  // that is how all nine MATERIALIZED VIEW productions shipped with no help document at all - the
  // largest hole in the corpus, invisible to every doc -> parser assertion in this file.
  //
  // AD-2 (story HELP-1b) - productions are enumerated by their AST RESULT TYPE, through reflection
  // over `Parser`'s own zero-argument `PackratParser[T]` members. There is no runtime registry of
  // productions, so the only alternative is a hand-written list of the ~46 method names - an
  // allow-list, which is exactly the artefact that let MATERIALIZED VIEW drift, and which stops
  // guarding the day production 47 lands. Deriving from the result type also collapses the five
  // `createOrReplaceX` / `createX` pairs for free: they share one AST type and therefore need one
  // document, which is a consequence of the rule rather than a rule of its own.

  /** The two raw parser types a production can carry. Matched by NAME: `PackratParser` and `Parser`
    * are inner classes of the `PackratParsers` / `Parsers` traits, so neither has a stable
    * `classOf[...]` spelling. Both are matched because "a production is a `PackratParser`" is a
    * convention of this file, not a rule the compiler enforces.
    */
  private val ParserRawTypeNames: Set[String] = Set(
    "scala.util.parsing.combinator.PackratParsers$PackratParser",
    "scala.util.parsing.combinator.Parsers$Parser"
  )

  /** (production name, AST result type) for every `PackratParser[T <: Statement]` on `Parser`. */
  private def statementProductions: Seq[(String, Class[_])] =
    Parser.getClass.getMethods.toSeq
      .filterNot(m => m.isSynthetic || m.isBridge)
      .filter(_.getParameterCount == 0)
      .flatMap { m =>
        m.getGenericReturnType match {
          case pt: ParameterizedType if ParserRawTypeNames.contains(pt.getRawType.getTypeName) =>
            pt.getActualTypeArguments.headOption.collect {
              case c: Class[_] if classOf[Statement].isAssignableFrom(c) => m.getName -> c
            }
          case _ => None
        }
      }
      .sortBy(_._1)

  /** The productions whose result type is one of the SEALED TRAITS, so they name no statement a
    * user can type. Today: the four dispatchers plus `searchStatement`.
    */
  private def abstractStatementProductions: Seq[(String, Class[_])] =
    statementProductions.filter { case (_, c) =>
      c.isInterface || Modifier.isAbstract(c.getModifiers)
    }

  private def concreteStatementProductions: Seq[(String, Class[_])] =
    statementProductions.filterNot { case (_, c) =>
      c.isInterface || Modifier.isAbstract(c.getModifiers)
    }

  /** 🔴 The production scan alone is INCOMPLETE, and the gap is not hypothetical.
    *
    * `searchStatement` is `rep1sep(single, union)` (`Parser.scala:99-102`), so `SELECT ... UNION
    * ALL SELECT ...` yields `MultiSearch` - a concrete, user-typeable statement produced by NO
    * `def` of its own, whose production returns the abstract `SearchStatement`. A scan of
    * production RESULT TYPES cannot see it, and the first version of this guard shipped green with
    * `UNION ALL` undocumented. Whenever a production returns an abstract type, its leaves hide
    * behind it.
    *
    * `Statement` is `sealed`, so the compiler guarantees every subtype is declared in the same file
    * and therefore compiled into the same package directory. Listing that one directory is the
    * complete enumeration, and it needs no list of names.
    *
    * A non-`file:` classpath entry FAILS rather than skips: this spec is the deliverable, and a
    * silent skip here would restore exactly the hole it exists to close.
    */
  private def astStatementTypes: Seq[Class[_]] = {
    val pkg = classOf[Statement].getName.split('.').init.mkString("/")
    val loader = classOf[Statement].getClassLoader
    val url = Option(loader.getResource(pkg)).getOrElse(
      fail(s"the AST package `$pkg` is not on the test classpath")
    )
    if (url.getProtocol != "file")
      fail(
        s"the AST package `$pkg` resolves to a ${url.getProtocol} URL ($url). This walk lists the " +
        "compiled classes of a SEALED hierarchy and needs a directory; teach it to read the " +
        "archive rather than letting the statement guard go vacuous."
      )
    val dir = new File(url.toURI)
    entries(dir)
      .filter(f => f.isFile && f.getName.endsWith(".class"))
      .map(f => s"${pkg.replace('/', '.')}.${f.getName.stripSuffix(".class")}")
      // The `Option[Class[_]]` needs its type written out: on the 2.12 leg the existential defeats
      // `flatMap`'s inference (`no type parameters for method flatMap ... forSome { type ?0 }`).
      .flatMap { n =>
        val loaded: Option[Class[_]] = Try(Class.forName(n, false, loader)).toOption
        loaded.toSeq
      }
      .filter(c => classOf[Statement].isAssignableFrom(c))
      .filterNot(c => c.isInterface || Modifier.isAbstract(c.getModifiers))
      .distinct
  }

  /** The production that yields each concrete statement type, for the failure clue. A type with no
    * production of its own (`MultiSearch`) is produced inside a combinator.
    */
  private def producersOf(c: Class[_]): String =
    concreteStatementProductions.collect { case (n, t) if t == c => n }.sorted match {
      case Nil => "(no production of its own - built inside a combinator)"
      case ns  => ns.mkString(", ")
    }

  /** `app.softnetwork.elastic.sql.query.package$ShowMaterializedViews$` -> `ShowMaterializedViews`.
    * The AST lives in a package object, so every class name carries a `package$` prefix, and a
    * Scala `case object` adds a trailing `$`. `getSimpleName` is deliberately NOT used: it is
    * specified in terms of the SOURCE name and has historically thrown `InternalError` on
    * Scala-shaped nested names.
    */
  private def astSimpleName(c: Class[_]): String = {
    val last = c.getName.split('.').last.stripSuffix("$")
    val i = last.lastIndexOf('$')
    if (i >= 0) last.substring(i + 1) else last
  }

  /** `ShowMaterializedViewStatus` -> `SHOW MATERIALIZED VIEW STATUS`.
    *
    * The second alternative handles an acronym followed by a word (`ShowDDLStatement` -> `SHOW DDL
    * STATEMENT`); without it the phrase would read `SHOW DDLSTATEMENT` and demand a document under
    * that name. `Locale.ROOT` because a Turkish default locale uppercases `i` to `\u0130`, which
    * would never equal the ASCII `name` field of any document.
    */
  private def camelToStatementPhrase(n: String): String =
    n.split("(?<=[a-z0-9])(?=[A-Z])|(?<=[A-Z])(?=[A-Z][a-z])")
      .mkString(" ")
      .toUpperCase(Locale.ROOT)

  /** Every concrete `SearchStatement` IS the SELECT statement - `SingleSearch`, `MultiSearch`
    * (`UNION ALL`) and `SelectStatement` are its three leaves. This is a STRUCTURAL rule, not an
    * exception list: a fourth leaf added tomorrow resolves to `SELECT` with no edit here, which is
    * what keeps `MultiSearch`-shaped holes closed.
    */
  private def isSearchStatement(c: Class[_]): Boolean =
    classOf[SearchStatement].isAssignableFrom(c)

  /** AD-3 - the ONE AST type whose class name is not the statement phrase a user types and which
    * the structural rule above does not reach. `FromlessSelect` (issue #251's `SELECT 1`) is
    * deliberately NOT a `SearchStatement` - it is its own `DqlStatement` - so it needs the entry.
    *
    * What the two assertions below actually enforce, stated exactly: a key must name a live
    * statement type, and its CamelCase phrase must not already be documented. That stops a stale
    * key and stops a reroute of a still-documented statement. It does NOT stop an author who
    * deletes a document and adds an override for it in the same edit - that is a source change
    * saying what it does, and review is what catches it.
    */
  private val StatementTopicOverrides: Map[String, String] = Map(
    "FromlessSelect" -> "SELECT"
  )

  private def topicOfAst(c: Class[_]): String = {
    val n = astSimpleName(c)
    if (isSearchStatement(c)) "SELECT"
    else StatementTopicOverrides.getOrElse(n, camelToStatementPhrase(n))
  }

  "The statement grammar" should "expose every production's AST type to reflection" in {
    // AD-2 rests entirely on the generic `Signature` attribute surviving compilation. If it ever
    // stopped being emitted, `getGenericReturnType` would hand back the ERASED `PackratParser` and
    // the assertion below would enumerate NOTHING while staying green - the worst possible failure
    // mode for a guard. Assert the mechanism itself, over every production, not just the ones that
    // happen to return a statement.
    val erased = Parser.getClass.getMethods.toSeq
      .filterNot(m => m.isSynthetic || m.isBridge)
      .filter(m => m.getParameterCount == 0 && ParserRawTypeNames.contains(m.getReturnType.getName))
    withClue("no production returns a parser type - reflection reached the wrong class\n") {
      erased should not be empty
    }
    val unparameterised = erased.filterNot(_.getGenericReturnType.isInstanceOf[ParameterizedType])
    withClue(
      "these productions expose no generic type argument, so the parser -> doc assertion cannot " +
      s"see them: ${unparameterised.map(_.getName).sorted.mkString(", ")}\n"
    ) {
      unparameterised shouldBe empty
    }
    // The set dropped as abstract is asserted EXACTLY, in both directions. An inclusion test would
    // let a new abstract-typed production join silently - and every abstract production hides its
    // concrete leaves from a result-type scan, which is precisely how `MultiSearch` (`UNION ALL`)
    // slipped past `searchStatement`. A new entry here must be accompanied by a check that the
    // package walk below still reaches its leaves.
    // Story 22.1 adds `derivedTableBodyInner`: the BODY of a derived table (`FROM (SELECT …) AS
    // d`), typed `DqlStatement` because the body may be a FROM-less SELECT. It names no NEW
    // statement leaf — the body is `searchStatement | fromlessSelect`, both already enumerated —
    // and no user can type one as a statement of its own, so the package walk's coverage is
    // unchanged. Verified by the superset assertion below and by this file's parser -> doc gate
    // staying green with no new help document.
    // `app$softnetwork$elastic$sql$parser$WhereParser$$subqueryBody` is the TRAIT-PRIVATE
    // `subqueryBody` of `WhereParser`. It appears here - and only here - because the packrat
    // memoisation fix declares every production as a `lazy val`: a trait-private `def` compiles to
    // a private method, while a trait-private `lazy val` needs a mangled but PUBLIC accessor in
    // the mixing class, which `getMethods` can see. It names no new statement leaf: its body is
    // `start ~> derivedTableBodyInner <~ end`, i.e. the already-enumerated `derivedTableBodyInner`
    // in parentheses, so the package walk's coverage is unchanged (the superset assertion below
    // stays green and no new help document is required).
    // Story 22.5 adds `cteBody` and `withQuery`, and NEITHER names a new statement leaf, which is
    // the check this comment block exists to record:
    //   - `cteBody` is `start ~> (derivedTableBodyInner | err(...)) <~ end`, i.e. the
    //     already-enumerated `derivedTableBodyInner` in parentheses with a message of its own. Its
    //     leaves are `SingleSearch` / `MultiSearch` / `FromlessSelect`, all already walked.
    //   - `withQuery` is `withClause ~ searchStatement`, typed `SearchStatement` because the WITH
    //     list is a FIELD on `SingleSearch` (`ctes`) rather than a new `Statement` kind — which is
    //     precisely why story 22.5 needs no new help document. A `WITH …` statement IS a
    //     `SingleSearch` (or a `MultiSearch` for a `UNION ALL` outer), both already enumerated.
    // Both facts are re-checked mechanically by the superset assertion below and by this file's
    // parser -> doc gate, which stays green with no new document.
    // `unorderedBody` (a SELECT whose order nobody can see: a derived, CTE or WHERE-subquery body,
    // the SELECT of INSERT ... AS and of CTAS) is `searchStatement ^^ SingleSearch.unordered`,
    // typed `SearchStatement`: it maps a `SingleSearch` to a `SingleSearch` and a `MultiSearch` to
    // a `MultiSearch`, both already enumerated, so it names no new statement leaf either.
    val expectedAbstract =
      Set(
        "statement",
        "dqlStatement",
        "ddlStatement",
        "dmlStatement",
        "searchStatement",
        "derivedTableBodyInner",
        "cteBody",
        "withQuery",
        "unorderedBody",
        "app$softnetwork$elastic$sql$parser$WhereParser$$subqueryBody"
      )
    withClue(
      "the set of productions returning a SEALED TRAIT has changed. Every one of them hides its " +
      "concrete leaves from a result-type scan; confirm the package walk reaches them, then " +
      s"update this set: ${abstractStatementProductions.map(_._1).sorted.mkString(", ")}\n"
    ) {
      abstractStatementProductions.map(_._1).toSet shouldBe expectedAbstract
    }
    withClue("no concrete statement production survived - the assertion below would be vacuous\n") {
      concreteStatementProductions should not be empty
    }
    // The package walk must be a strict SUPERSET of the production scan: it is the enumeration the
    // guard actually uses, and this is what proves it did not lose anything the productions name.
    val fromProductions = concreteStatementProductions.map(_._2).toSet
    withClue(
      "the AST package walk missed statement types the productions return: " +
      s"${fromProductions.diff(astStatementTypes.toSet).map(astSimpleName).mkString(", ")}\n"
    ) {
      fromProductions.diff(astStatementTypes.toSet) shouldBe empty
    }
  }

  it should "keep the statement-topic override map honest" in {
    withClue(
      "the help SOURCE tree was not found; the override honesty check resolves against documents " +
      s"and cannot run on the classpath view alone. Working directory: ${new File(".").getAbsolutePath}\n"
    ) {
      sourceRoot("commands") should not be empty
    }
    val produced = astStatementTypes.map(astSimpleName).toSet
    withClue(
      "these override keys name no statement type - a stale entry can only hide a missing " +
      s"document: ${StatementTopicOverrides.keySet.diff(produced).mkString(", ")}\n"
    ) {
      StatementTopicOverrides.keySet.diff(produced) shouldBe empty
    }
    // An override may only exist where the DERIVATIONAL rule has nothing to resolve. Without this,
    // adding `"CreateTable" -> "SELECT"` would be a legal entry (the key IS a real type) that
    // silently redirects CREATE TABLE onto `select.json` and absorbs the deletion of
    // `create_table.json`.
    val documented = sourceDocsUnder("commands").map(_._2).toSet
    val reroutes =
      StatementTopicOverrides.keySet.filter(k => documented.contains(camelToStatementPhrase(k)))
    withClue(
      "these override keys already resolve through the CamelCase rule, so the override can only " +
      s"redirect a documented statement onto another document: ${reroutes.mkString(", ")}\n"
    ) {
      reroutes shouldBe empty
    }
    // The structural SELECT rule must stay a rule about SEARCH statements, not a synonym for
    // "everything": if `SearchStatement` ever acquired a non-SELECT leaf this would need revisiting.
    withClue(
      "every statement type now claims to be a SELECT - the structural rule has collapsed\n"
    ) {
      astStatementTypes.filterNot(isSearchStatement) should not be empty
    }
  }

  "Every statement the parser accepts" should "have a command help document" in {
    // AD-4 - the SOURCE view alone, for the reason recorded on the union comment at the top of this
    // file: here documents are the RESOLUTION TARGET, so a stale `target/` copy would REMOVE a
    // failure. `docsUnder` would make this assertion weaker the fuller the classpath view is.
    withClue(
      "the help SOURCE tree was not found; a parser -> doc assertion cannot run against the " +
      s"classpath view alone (AD-2b). Working directory: ${new File(".").getAbsolutePath}\n"
    ) {
      sourceRoot("commands") should not be empty
    }
    withClue("the AST package walk found no statement type - this assertion would be vacuous\n") {
      astStatementTypes should not be empty
    }
    val documented = sourceDocsUnder("commands").map(_._2).toSet
    val undocumented = astStatementTypes
      .map(c => (topicOfAst(c), s"${astSimpleName(c)} [${producersOf(c)}]"))
      .filterNot { case (topic, _) => documented.contains(topic) }
      .groupBy(_._1)
      .map { case (topic, ts) => s"  $topic <- ${ts.map(_._2).sorted.mkString(", ")}" }
      .toSeq
      .sorted
    withClue(
      "the parser accepts these statements and the corpus documents none of them - `HELP <name>` " +
      "returns nothing for a statement the engine runs. Add a document under " +
      "`help/commands/{ddl,dml,dql}/` AND its `_index.json` entry (`loadResourceDirectory` reads " +
      "only what the index names, so the index update is load-bearing for the SHIPPED JAR), with " +
      "`category` matching the directory:\n" + undocumented.mkString("\n") + "\n"
    ) {
      undocumented shouldBe empty
    }
  }

  "Every command help document" should "declare the category of the directory it lives in" in {
    // `parseCategory` (`HelpJsonLoader:196-203`) `toUpperCase`s the field and falls through to
    // `HelpCategory.Functions` for ANYTHING it does not recognise - so a typo, or a document filed
    // in the wrong directory, mis-files the topic in the REPL listing with no error anywhere. The
    // statement guard above cannot see it either: `documented` is a union across ddl/dml/dql.
    val wrong = (for {
      root       <- sourceRoot("commands").toSeq
      cat        <- dirsOf(root)
      (rel, doc) <- docsOf(cat).map(d => (s"commands/${cat.getName}/${d.getName}", d))
      declared = stringAt(json(doc), "category", rel)
      if declared.toUpperCase(Locale.ROOT) != cat.getName.toUpperCase(Locale.ROOT)
    } yield s"  $rel declares `$declared` but lives in `${cat.getName}`").distinct
    withClue(
      "these command documents declare a category that is not their directory; an unrecognised " +
      "category silently becomes `HelpCategory.Functions`:\n" + wrong.mkString("\n") + "\n"
    ) {
      wrong shouldBe empty
    }
  }

  it should "publish at least one example" in {
    // A three-field stub satisfies the statement guard, the `loadAll()` containment assertion and
    // the example probe (which iterates an EMPTY array happily). Requiring one example is what
    // makes "documented" mean something: the example probe then has to run the parser over it.
    val exampleless = (for {
      root       <- sourceRoot("commands").toSeq
      cat        <- dirsOf(root)
      (rel, doc) <- docsOf(cat).map(d => (s"commands/${cat.getName}/${d.getName}", d))
      if (json(doc) \ "examples").children.isEmpty
    } yield s"  $rel").distinct
    withClue(
      "these command documents publish no example, so nothing about them is ever run through the " +
      "parser - `HELP <name>` shows syntax nobody has executed:\n" + exampleless.mkString(
        "\n"
      ) + "\n"
    ) {
      exampleless shouldBe empty
    }
  }

  "Every seeAlso pointer" should "name a documented topic" in {
    // `HelpDatabase.getHelp` can only resolve a topic that has a document (the `aliases` map is
    // built empty today), so a `seeAlso` naming an accepted ALIAS - `TO_DATE`, `TO_TIMESTAMP` -
    // is as dead at the REPL as one naming something that does not exist at all. Point at the
    // canonical documented spelling instead of dropping the pointer.
    //
    // AD-2b applies to the TARGET set, exactly as it does to the parser -> doc assertion: a
    // pointer resolves against documents, so an extra document REMOVES a failure and a stale
    // `target/` holding a deleted document would keep a now-dangling pointer green. Targets come
    // from the SOURCE view; the pointers themselves keep the union, where an extra document can
    // only ADD a failure.
    for (sub <- Seq("commands", "functions"))
      withClue(
        s"the help SOURCE tree for `$sub` was not found; `seeAlso` targets cannot be resolved " +
        s"against the classpath view alone (AD-2b). Working directory: ${new File(".").getAbsolutePath}\n"
      ) {
        sourceRoot(sub) should not be empty
      }
    val documented = (sourceDocsUnder("commands") ++ sourceDocsUnder("functions")).map(_._2).toSet
    val dangling = (for {
      sub        <- Seq("commands", "functions")
      (rel, doc) <- docFiles(sub, roots(sub))
      (target, i) <- (json(doc) \ "seeAlso").children.zipWithIndex.map { case (t, i) =>
        (stringOf(t, s"$rel seeAlso[$i]"), i)
      }
      if !documented.contains(target.toUpperCase)
    } yield s"  $rel seeAlso[$i] -> $target").distinct
    withClue(
      "these `seeAlso` pointers name no documented topic, so `HELP <target>` returns nothing:\n" +
      dangling.mkString("\n") + "\n"
    ) {
      dangling shouldBe empty
    }
  }
}
