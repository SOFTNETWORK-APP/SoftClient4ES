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
import app.softnetwork.elastic.client.result._
import app.softnetwork.elastic.client.spi.ElasticClientFactory
import app.softnetwork.elastic.scalatest.ElasticDockerTestKit
import app.softnetwork.persistence.generateUUID
import org.scalatest.flatspec.AnyFlatSpecLike
import org.scalatest.matchers.should.Matchers
import org.slf4j.{Logger, LoggerFactory}

import scala.concurrent.Await
import scala.concurrent.duration._
import scala.util.Try

/** `REGEXP_LIKE(text, pattern[, flags])` answers what the SQL engines that have it answer: the rows
  * below are theirs, DuckDB's `regexp_matches` among them. DuckDB has no `REGEXP_LIKE`, and two
  * letters of its `regexp_matches` say something else: the flags `m` and `n` are Oracle's and
  * MySQL's here, which DuckDB writes `(?m)` in the pattern and `s`; the rows are those.
  *
  * In 0.26.0 every one of these statements failed (`java.util.regex.Pattern, compile/1 not found`),
  * and the condition with no `= true` was a parse error.
  *
  * Elasticsearch 6.8 runs no regular expression in a script by default: there, the message and its
  * way out are the contract. The suite turns no setting on, which its users have not.
  */
trait RegexpLikeExecutionSpec extends AnyFlatSpecLike with ElasticDockerTestKit with Matchers {

  lazy val log: Logger = LoggerFactory.getLogger(getClass.getName)

  implicit val system: ActorSystem = ActorSystem(generateUUID())

  lazy val client: ElasticClientApi = ElasticClientFactory.create(elasticConfig)

  private val table = "rgx_texts"
  private val long = "rgx_long"
  private val computed = "rgx_computed"
  private val updated = "rgx_updated"

  /** Row 9 holds no `s`. */
  private val texts: Seq[(String, String)] = Seq(
    "0" -> """"s":""""",
    "1" -> """"s":"Smith","n":42,"x":16.0""",
    "2" -> """"s":"smithy","n":7,"x":9.5""",
    "3" -> """"s":"Jones"""",
    "4" -> """"s":"12/34"""",
    "5" -> """"s":"a\\b"""",
    "6" -> """"s":"it's"""",
    "7" -> """"s":"l1\nerror"""",
    "8" -> """"s":"Élodie"""",
    "9" -> """"p":"mith""""
  )

  private def run(sql: String): ElasticResult[QueryResult] =
    Await.result(client.run(sql), 60.seconds)

  private def drop(index: String): Unit = {
    Try(run(s"DROP TABLE IF EXISTS $index"))
    Try(client.deleteIndex(index))
    ()
  }

  private def put(index: String, documents: Seq[(String, String)]): Unit = {
    documents.foreach { case (id, source) =>
      client.index(index, id, s"""{"id":"$id",$source}""") match {
        case ElasticSuccess(true) =>
        case other                => fail(s"indexing $id into $index: $other")
      }
    }
    client.refresh(index)
    ()
  }

  private def load(index: String, documents: Seq[(String, String)]): Unit = {
    client
      .createIndex(
        index,
        settings = """{"number_of_shards": 1, "number_of_replicas": 0}""",
        mappings = Some(
          """{"properties": {"id": {"type": "keyword"}, "s": {"type": "keyword"},
            | "p": {"type": "keyword"}, "n": {"type": "integer"}, "x": {"type": "double"},
            | "ok": {"type": "boolean"}}}""".stripMargin
        )
      )
      .get shouldBe true
    put(index, documents)
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    Seq(table, long, computed, updated).foreach(drop)
    Seq(table, updated).foreach(load(_, texts))
    load(long, Seq("1" -> s""""s":"${"a" * 200}","ok":true"""))
  }

  override def afterAll(): Unit = {
    Seq(table, long, computed, updated).foreach(drop)
    super.afterAll()
  }

  /** Does this cluster, as it is installed, run a regular expression in a script? */
  private lazy val runsRegexes: Boolean =
    client.version.toOption.exists(ElasticsearchVersion.supportsPainlessRegex)

  private def assumeRegexes(): Unit = {
    assume(
      runsRegexes,
      "a script runs no regular expression by default before Elasticsearch 7 " +
      "(script.painless.regex.enabled)"
    )
    ()
  }

  private def rowsOf(sql: String): Seq[Map[String, Any]] =
    run(sql) match {
      case ElasticSuccess(QueryRows(rows, _, _))        => rows.map(_.toMap)
      case ElasticSuccess(QueryStructured(response, _)) => response.results.map(_.toMap)
      case ElasticSuccess(QueryStream(stream, _, _)) =>
        Await.result(stream.map(_._1.toMap).runWith(Sink.seq), 60.seconds)
      case other => fail(s"[$sql] did not answer rows: $other")
    }

  /** Why `sql` fails, when it is refused or once its stream runs. */
  private def failureOf(sql: String): String =
    run(sql) match {
      case ElasticFailure(error) => error.message
      case ElasticSuccess(QueryStream(stream, _, _)) =>
        Try(Await.result(stream.runWith(Sink.ignore), 60.seconds))
          .fold(_.getMessage, _ => fail(s"[$sql] answered"))
      case other => fail(s"[$sql] answered $other")
    }

  private def text(v: Any): String = v match {
    case null                => "NULL"
    case Some(x)             => text(x)
    case n: java.lang.Number => n.longValue().toString
    case other               => other.toString
  }

  private def idsOf(index: String, where: String): String =
    rowsOf(s"SELECT id FROM $index WHERE $where LIMIT 100")
      .map(r => text(r("id")))
      .sorted
      .mkString(" ")

  /** `id=value` of the projection `call`, every row. */
  private def valuesOf(index: String, call: String): String =
    rowsOf(s"SELECT id, $call AS r FROM $index LIMIT 100")
      .map(r => s"${text(r("id"))}=${text(r.getOrElse("r", null))}")
      .sorted
      .mkString(" ")

  /** Every (cell, found) that is not the expected one, all at once. */
  private def verify(cells: Seq[(String, () => String, String)]): Unit = {
    val failures = cells.flatMap { case (cell, found, expected) =>
      Try(found()).fold(
        t => Some(s"$cell: ${t.getMessage}"),
        answer => if (answer == expected) None else Some(s"$cell: [$answer], expected [$expected]")
      )
    }
    withClue(failures.map(_.take(600)).mkString("\n", "\n", "\n"))(failures shouldBe empty)
    ()
  }

  private def conditions(index: String)(
    expected: (String, String)*
  ): Seq[(String, () => String, String)] =
    expected.map { case (where, ids) => (where, () => idsOf(index, where), ids) }

  private val rest = "0 3 4 5 6 7 8" // every row with a text, but the two Smiths

  "REGEXP_LIKE in a WHERE" should "be a condition, compared or not, negated or not" in {
    assumeRegexes()
    verify(
      conditions(table)(
        "REGEXP_LIKE(s, 'mith')"                                        -> "1 2",
        "REGEXP(s, 'mith')"                                             -> "1 2",
        "REGEXP_LIKE(s, 'mith') = true"                                 -> "1 2",
        "REGEXP_LIKE(s, 'mith') = false"                                -> rest,
        "NOT REGEXP_LIKE(s, 'mith')"                                    -> rest,
        "id <> '2' AND REGEXP_LIKE(s, 'mith')"                          -> "1",
        "REGEXP_LIKE(s, 'mith') AND id <> '2'"                          -> "1",
        "id = '3' OR REGEXP_LIKE(s, 'mith')"                            -> "1 2 3",
        "id <> '3' AND NOT REGEXP_LIKE(s, 'mith')"                      -> "0 4 5 6 7 8",
        "(REGEXP_LIKE(s, 'mi') OR REGEXP_LIKE(s, 'nes')) AND id <> '2'" -> "1 3"
      )
    )
    // with no LIMIT the rows stream, page by page
    rowsOf(s"SELECT id FROM $table WHERE REGEXP_LIKE(s, 'mith')")
      .map(r => text(r("id")))
      .sorted shouldBe Seq("1", "2")
  }

  it should "find the pattern anywhere, or where its anchors say" in {
    assumeRegexes()
    verify(
      conditions(table)(
        "REGEXP_LIKE(s, '^Smith')"        -> "1",
        "REGEXP_LIKE(s, 'y$')"            -> "2",
        "REGEXP_LIKE(s, '^smith$')"       -> "",
        "REGEXP_LIKE(s, '^[A-Z][a-z]+$')" -> "1 3",
        "REGEXP_LIKE(s, '.*o.*')"         -> "3 7 8",
        "REGEXP_LIKE(s, 'mith|nes|rror')" -> "1 2 3 7",
        "REGEXP_LIKE(s, '')"              -> "0 1 2 3 4 5 6 7 8"
      )
    )
  }

  it should "read its flags" in {
    assumeRegexes()
    verify(
      conditions(table)(
        "REGEXP_LIKE(s, 'SMITH')"         -> "",
        "REGEXP_LIKE(s, 'SMITH', 'i')"    -> "1 2",
        "REGEXP_LIKE(s, 'SMITH', 'c')"    -> "",
        "REGEXP_LIKE(s, 'SMITH', 'ic')"   -> "",
        "REGEXP_LIKE(s, 'SMITH', 'ci')"   -> "1 2",
        "REGEXP_LIKE(s, 'élodie', 'i')"   -> "8",
        "REGEXP_LIKE(s, '^error')"        -> "",
        "REGEXP_LIKE(s, '^error', 'm')"   -> "7",
        "REGEXP_LIKE(s, '^ERROR$', 'im')" -> "7",
        "REGEXP_LIKE(s, 'l1.error')"      -> "",
        "REGEXP_LIKE(s, 'l1.error', 'n')" -> "7",
        "REGEXP_LIKE(s, 'l1.error', 's')" -> "7"
      )
    )
  }

  it should "read the characters a script or a literal gives a meaning to" in {
    assumeRegexes()
    verify(
      conditions(table)(
        "REGEXP_LIKE(s, '2/3')"             -> "4",
        """REGEXP_LIKE(s, '2\/3')"""        -> "4",
        """REGEXP_LIKE(s, '^\\d+/\\d+$')""" -> "4",
        """REGEXP_LIKE(s, '^\d+/\d+$')"""   -> "4",
        "REGEXP_LIKE(s, 'it''s')"           -> "6",
        """REGEXP_LIKE(s, 'a\\\\b')"""      -> "5",
        """REGEXP_LIKE(s, 'a\\\\')"""       -> "5",
        """REGEXP_LIKE(s, '\\Qa\\b\\E')"""  -> "5",
        "REGEXP_LIKE(s, 'l1\nerror')"       -> "7",
        """REGEXP_LIKE(s, 'l1\\nerror')"""  -> "7",
        """REGEXP_LIKE(s, '["{;]')"""       -> "",
        // what would be code if the pattern left its literal
        "REGEXP_LIKE(s, 'x/i; return true; /y')" -> "",
        "REGEXP_LIKE(s, 'x/ // ')"               -> "",
        // RLIKE over a function compares the whole value (0.26.0 failed to compile this one)
        """UPPER(s) RLIKE '12\/34'""" -> "4"
      )
    )
  }

  it should "read the POSIX classes" in {
    assumeRegexes()
    verify(
      conditions(table)(
        "REGEXP_LIKE(s, '[[:alpha:]]+')"              -> "1 2 3 5 6 7 8",
        "NOT REGEXP_LIKE(s, '[[:alpha:]]+')"          -> "0 4",
        "REGEXP_LIKE(s, '[[:^alnum:]]')"              -> "4 5 6 7 8",
        "REGEXP_LIKE(s, '^[[:upper:]][[:lower:]]+$')" -> "1 3",
        "REGEXP_LIKE(s, '^[[:upper:]]+$', 'i')"       -> "1 2 3"
      )
    )
  }

  it should "be unknown where the text or the pattern is NULL" in {
    assumeRegexes()
    verify(
      conditions(table)(
        "REGEXP_LIKE(s, NULL)"                     -> "",
        "NOT REGEXP_LIKE(s, NULL)"                 -> "",
        "REGEXP_LIKE(UPPER(s), 'MITH')"            -> "1 2",
        "NOT REGEXP_LIKE(UPPER(s), 'MITH')"        -> rest,
        "NOT REGEXP_LIKE(COALESCE(s, p), 'mith')"  -> rest,
        "REGEXP_LIKE(COALESCE(s, p), 'mith')"      -> "1 2 9",
        "REGEXP_LIKE(CAST(n AS VARCHAR), '^4')"    -> "1",
        "NOT REGEXP_LIKE(CAST(n AS VARCHAR), '4')" -> "2"
      )
    )
  }

  "REGEXP_LIKE in a SELECT" should "answer TRUE, FALSE or NULL" in {
    assumeRegexes()
    val answers =
      "0=false 1=true 2=true 3=false 4=false 5=false 6=false 7=false 8=false 9=NULL"
    verify(
      Seq(
        "REGEXP_LIKE(s, 'mith')"        -> answers,
        "REGEXP_LIKE(s, 'MITH', 'i')"   -> answers,
        "REGEXP_LIKE(LOWER(s), 'mith')" -> answers,
        "REGEXP_LIKE(s, NULL)" ->
        "0=NULL 1=NULL 2=NULL 3=NULL 4=NULL 5=NULL 6=NULL 7=NULL 8=NULL 9=NULL",
        "CASE WHEN REGEXP_LIKE(s, 'mith') THEN 'y' ELSE 'n' END" ->
        "0=n 1=y 2=y 3=n 4=n 5=n 6=n 7=n 8=n 9=n",
        "CASE WHEN NOT REGEXP_LIKE(s, 'mith') THEN 'y' ELSE 'n' END" ->
        "0=y 1=n 2=n 3=y 4=y 5=y 6=y 7=y 8=y 9=n",
        "CASE WHEN id = '0' THEN true WHEN id <> '1' THEN REGEXP_LIKE(s, 'mith') END" ->
        "0=true 1=NULL 2=true 3=false 4=false 5=false 6=false 7=false 8=false 9=NULL",
        "COALESCE(REGEXP_LIKE(s, 'mith'), false)" -> answers.replace("NULL", "false")
      ).map { case (call, expected) => (call, () => valuesOf(table, call), expected) }
    )
  }

  it should "answer with no FROM" in {
    assumeRegexes()
    val row = rowsOf(
      "SELECT REGEXP_LIKE('Hello', 'HEL') AS a, REGEXP_LIKE('Hello', 'HEL', 'i') AS b, " +
      "REGEXP_LIKE('abc\nxyz', '^xyz', 'm') AS c, " +
      // a line ends at a line feed only
      "REGEXP_LIKE('a\rb', 'a.b') AS d"
    ).head
    Seq("a", "b", "c", "d").map(c => text(row(c))) shouldBe Seq("false", "true", "true", "true")
  }

  it should "be counted by an aggregate" in {
    assumeRegexes()
    val row = rowsOf(
      s"SELECT SUM(CASE WHEN REGEXP_LIKE(s, 'mith') THEN 1 ELSE 0 END) AS n FROM $table"
    ).head
    text(row("n")) shouldBe "2"
  }

  "REGEXP_LIKE in a GROUP BY" should "be a key, NULL included" in {
    assumeRegexes()
    rowsOf(
      s"SELECT REGEXP_LIKE(s, 'mith') AS k, COUNT(*) AS c FROM $table " +
      "GROUP BY REGEXP_LIKE(s, 'mith')"
    ).map(r => s"${text(r.getOrElse("k", null))}=${text(r("c"))}").toSet shouldBe
    Set("true=2", "false=7", "NULL=1")
  }

  private val createComputed: String =
    s"CREATE TABLE $computed (id KEYWORD, code KEYWORD, " +
    "valid BOOLEAN SCRIPT AS (REGEXP_LIKE(code, '^[A-Z]{3}/\\\\d{4}$')), " +
    "known BOOLEAN SCRIPT AS (COALESCE(REGEXP_LIKE(UPPER(code), '^ABC'), false)), " +
    "PRIMARY KEY (id))"

  "REGEXP_LIKE in a computed column" should "be stored, and delete by its condition" in {
    assumeRegexes()
    drop(computed)
    run(createComputed) match {
      case ElasticSuccess(_)     =>
      case ElasticFailure(error) => fail(s"[$createComputed] failed: ${error.message}")
    }
    put(
      computed,
      Seq(
        "1" -> """"code":"ABC/1234"""",
        "2" -> """"code":"abc/12"""",
        "3" -> """"code":"XYZ/1"""",
        "4" -> """"code":null"""
      )
    )
    valuesOf(computed, "valid") shouldBe "1=true 2=false 3=false 4=NULL"
    valuesOf(computed, "known") shouldBe "1=true 2=true 3=false 4=false"
    idsOf(computed, "valid = true") shouldBe "1"
    run(s"DELETE FROM $computed WHERE NOT REGEXP_LIKE(code, '^ABC', 'i')") match {
      case ElasticSuccess(DmlResult(_, _, deleted, _)) => deleted shouldBe 1L
      case other                                       => fail(s"DELETE answered $other")
    }
    client.refresh(computed)
    valuesOf(computed, "valid") shouldBe "1=true 2=false 4=NULL"
  }

  "REGEXP_LIKE in an UPDATE" should "be written, on the rows it chooses" in {
    assumeRegexes()
    run(
      s"UPDATE $updated SET ok = REGEXP_LIKE(s, '^[A-Z]') WHERE REGEXP_LIKE(s, 'mith')"
    ) match {
      case ElasticSuccess(DmlResult(_, count, _, _)) => count shouldBe 2L
      case other                                     => fail(s"UPDATE answered $other")
    }
    client.refresh(updated)
    valuesOf(updated, "ok") shouldBe
    "0=NULL 1=true 2=false 3=NULL 4=NULL 5=NULL 6=NULL 7=NULL 8=NULL 9=NULL"
  }

  it should "fail, and leave the row as it is, when Elasticsearch stops its pattern" in {
    assumeRegexes()
    // SQL writes false; a success that keeps true would be a wrong answer no one sees
    val message = failureOf(s"UPDATE $long SET ok = REGEXP_LIKE(s, '[a-z]+@')")
    message should include("script.painless.regex.limit-factor")
    client.refresh(long)
    valuesOf(long, "ok") shouldBe "1=true"
  }

  "A pattern that matches nothing in a long value" should "cost one reading of it" in {
    assumeRegexes()
    // read once from each of its characters, a value of 200 went over the 6 readings of each that
    // Elasticsearch allows
    idsOf(long, "REGEXP_LIKE(s, '.*zz.*')") shouldBe ""
    idsOf(long, "REGEXP_LIKE(s, '^[a-z]+@')") shouldBe ""
  }

  it should "name the limit of the cluster when it goes over it" in {
    assumeRegexes()
    Seq(" LIMIT 10", "").foreach { limit =>
      val message = failureOf(s"SELECT id FROM $long WHERE REGEXP_LIKE(s, '[a-z]+@')$limit")
      message should include("script.painless.regex.limit-factor")
      message should include("RLIKE")
    }
  }

  // ------------------------------------------------------------------------------ on every version

  "A pattern REGEXP_LIKE cannot read" should "be refused before any request" in {
    Seq(
      "REGEXP_LIKE(s, p)"                -> "string literal, not from p",
      "REGEXP_LIKE(s, CONCAT('a', 'b'))" -> "string literal, not from",
      "REGEXP_LIKE(s, '[a')"             -> "Unclosed character class",
      """REGEXP_LIKE(s, 'a\\')"""        -> "it ends with a backslash",
      "REGEXP_LIKE(s, 'a', 'z')"         -> "the flag 'z'",
      "REGEXP_LIKE(s, '[[:letter:]]+')"  -> "[:letter:] is no class of characters",
      // over a function, the pattern of RLIKE is a literal of a script too
      """UPPER(s) RLIKE 'a\c\b'""" -> "it holds \\c before a backslash"
    ).foreach { case (call, reason) =>
      withClue(s"[$call] ") {
        run(s"SELECT id FROM $table WHERE $call") match {
          case ElasticFailure(error) =>
            error.statusCode shouldBe Some(400)
            error.message should include(reason)
          case other => fail(s"answered $other")
        }
      }
    }
  }

  // 0.26.0 answered NULL for each of these defaults: the NULL test read the function alone, without
  // the guard it is rendered with
  "A COALESCE over a function" should "answer its default where the function is NULL" in {
    def everywhere(default: String, others: (String, String)*): String = {
      val known = others.toMap
      (0 to 9).map(i => s"$i=${known.getOrElse(i.toString, default)}").mkString(" ")
    }
    verify(
      Seq(
        "COALESCE(UPPER(p), 'none')" -> everywhere("none", "9" -> "MITH"),
        "COALESCE(LENGTH(p), 0)"     -> everywhere("0", "9" -> "4"),
        "COALESCE(ABS(n), 0)"        -> everywhere("0", "1" -> "42", "2" -> "7"),
        // 0.26.0: "Cannot cast from [double] to [java.lang.Object]"
        "COALESCE(ROUND(x), 0)"         -> everywhere("0", "1" -> "16", "2" -> "10"),
        "COALESCE(ABS(x), 0)"           -> everywhere("0", "1" -> "16", "2" -> "9"),
        "COALESCE(SQRT(x), 0)"          -> everywhere("0", "1" -> "4", "2" -> "3"),
        "COALESCE(ROUND(x), ABS(n), 0)" -> everywhere("0", "1" -> "16", "2" -> "10"),
        "COALESCE(ROUND(x), ABS(n))"    -> everywhere("NULL", "1" -> "16", "2" -> "10"),
        "CASE WHEN ABS(n) > 10 THEN ABS(n) ELSE x END" ->
        everywhere("NULL", "1" -> "42", "2" -> "9"),
        "CASE WHEN id = '1' THEN x ELSE ABS(n) END" ->
        everywhere("NULL", "1" -> "16", "2" -> "7"),
        "NULLIF(ABS(n), 7)"     -> everywhere("NULL", "1" -> "42"),
        "GREATEST(ABS(n), 0.5)" -> everywhere("0", "1" -> "42", "2" -> "7"),
        "LEAST(ABS(n), 10)"     -> everywhere("10", "1" -> "10", "2" -> "7"),
        "GREATEST(ABS(n), x)"   -> everywhere("NULL", "1" -> "42", "2" -> "9"),
        "COALESCE(UPPER(p), s)" -> everywhere(
          "9",
          "0" -> "",
          "1" -> "Smith",
          "2" -> "smithy",
          "3" -> "Jones",
          "4" -> "12/34",
          "5" -> "a\\b",
          "6" -> "it's",
          "7" -> "l1\nerror",
          "8" -> "Élodie",
          "9" -> "MITH"
        )
      ).map { case (call, expected) => (call, () => valuesOf(table, call), expected) }
    )
    idsOf(table, "COALESCE(UPPER(p), 'none') = 'none'") shouldBe "0 1 2 3 4 5 6 7 8"
    if (runsRegexes)
      valuesOf(
        table,
        "COALESCE(CASE WHEN UPPER(s) LIKE 'A%)%' THEN 1 ELSE x END, -1)"
      ) shouldBe everywhere("-1", "1" -> "16", "2" -> "9")
  }

  "A cluster that runs no regular expression" should "be told the way out, which answers" in {
    idsOf(table, "s RLIKE '.*mith.*'") shouldBe "1 2"
    if (!runsRegexes) {
      drop(computed)
      Seq(
        s"SELECT id FROM $table WHERE REGEXP_LIKE(s, 'mith') LIMIT 10",
        s"SELECT id FROM $table WHERE REGEXP_LIKE(s, 'mith')",
        s"SELECT id, REGEXP_LIKE(s, 'mith') AS r FROM $table LIMIT 10",
        s"SELECT id FROM $table WHERE UPPER(s) LIKE 'S%H'",
        s"UPDATE $updated SET ok = REGEXP_LIKE(s, 'mith')",
        createComputed
      ).foreach { sql =>
        withClue(s"[$sql] ") {
          val message = failureOf(sql)
          message should include("script.painless.regex.enabled")
          message should include("RLIKE '.*smith.*'")
        }
      }
    }
  }
}
