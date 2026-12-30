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
import app.softnetwork.elastic.client.bulk.BulkResult
import app.softnetwork.elastic.client.result._
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.{CreateTable, Insert, Select, SingleSearch}
import app.softnetwork.elastic.sql.schema.{Schema, TableAlias}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.slf4j.{Logger, LoggerFactory}

import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration._
import scala.concurrent.{Await, Future}
import scala.util.Try

/** TF-2d-F6 -- a `CREATE [OR REPLACE] TABLE … AS SELECT` judges the statement its population RUNS
  * before it touches the target, and then runs that very statement.
  *
  * Before, the CTAS validated its SELECT against its FIRST source's schema alone, while the run
  * re-parsed the rendered statement and resolved it over the merged schema of a list of indices,
  * its temporal literals and its sources' existence: a refusal only the run raised came after `OR
  * REPLACE` had deleted the target (MEASURED on Elasticsearch 8.18.3: the target left empty), and
  * after a plain CTAS had created an empty table.
  *
  * Docker-free: a `NopeClientApi` answering `GET <index | list>` as Elasticsearch does, counting
  * the deletes, the creates and every mapping read; the population is the run's up to its first
  * write -- `scroll`'s resolve, in the run's mode -- the bulk stubbed.
  */
class CtasPopulationPreCheckSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll {

  implicit private val system: ActorSystem = ActorSystem("ctas-population-pre-check")

  override def afterAll(): Unit = {
    Await.result(system.terminate(), 10.seconds)
    super.afterAll()
  }

  /** The `OR REPLACE` target: it exists. */
  private val target = "tgt"

  /** A plain CTAS target: it does not. */
  private val fresh = "fresh"

  private def document(properties: String, settings: String = ""): String =
    s"""{"aliases":{},"mappings":{"properties":{$properties}},""" +
    s""""settings":{"index":{"number_of_shards":"1","number_of_replicas":"0"$settings}}}"""

  private val idN = """"id":{"type":"keyword"},"n":{"type":"integer"}"""

  /** Each index as `GET <index>` answers it (Elasticsearch 8). */
  private val documents: Map[String, String] = Map(
    target -> document(""""id":{"type":"keyword"}"""),
    // `pz` a date (custom format) in one, a keyword in the other
    "pa" -> document(s"""$idN,"pz":{"type":"date","format":"yyyy-MM-dd HH:mm"}"""),
    "pb" -> document(s"""$idN,"pz":{"type":"keyword"}"""),
    // `index.max_inner_result_window` 300 in the first, unset (100) in the second
    "wa" -> document(s"""$idN,"pk":{"type":"keyword"}""", ""","max_inner_result_window":"300""""),
    "wb" -> document(s"""$idN,"pk":{"type":"keyword"}"""),
    // `d` mapped in the second only
    "ta" -> document(idN),
    "tb" -> document(s"""$idN,"d":{"type":"date"}"""),
    // `v` a boolean in the first, an integer in the second
    "ya" -> document(""""id":{"type":"keyword"},"v":{"type":"boolean"}"""),
    "yb" -> document(""""id":{"type":"keyword"},"v":{"type":"integer"}"""),
    // the only index `e*` matches (N1: `e*,-e1` matches none)
    "e1" -> document(idN)
  )

  /** Elasticsearch as a CTAS reads and writes it. `GET a,b` answers every member, or a 404 naming
    * the absent ones; a `*` part answers the indices it matches; `target` exists. Counts what
    * reached it. (An exclusion part never reaches `GET`: the pattern read refuses it client-side,
    * and the lookup's 404 is what Elasticsearch's `_field_caps` answers for a list matching none.)
    */
  private class Cluster extends NopeClientApi with ReplacementStub {
    override protected def logger: Logger = LoggerFactory.getLogger(getClass)

    @volatile var reads: List[String] = Nil

    /** The deletions of the target (a temporary index is deleted too, once in its place). */
    val deleted = new AtomicInteger(0)
    val created = new AtomicInteger(0)

    /** Populations run through the AST `insertByQuery` (the statement the CTAS judged). */
    val judgedRuns = new AtomicInteger(0)

    /** Populations run through the SQL `insertByQuery` (a re-parse of the rendered statement). */
    val reparsedRuns = new AtomicInteger(0)

    /** The mapping reads of the CTAS's sources (the target's own excluded). */
    def sourceReads: List[String] = reads.filterNot(Set(target, fresh))

    override private[client] def executeIndexExists(index: String): ElasticResult[Boolean] =
      ElasticResult.success(index == target)

    /** The indices one comma part names: those a `*` part matches, else the part itself. */
    private def named(part: String): List[String] =
      if (part.contains("*")) {
        val matching = part.split("\\*", -1).map(java.util.regex.Pattern.quote).mkString(".*")
        documents.keys.toList.sorted.filter(_.matches(matching))
      } else List(part)

    /** `_field_caps`, which alone reads an expression with an exclusion (its `-` part sends no
      * `GET`), answered as Elasticsearch answers it: the indices the other parts name less the
      * excluded ones (a `-` part FIRST is a name, absent), an absent concrete one its 404. No cell
      * reads a field from it: none listed.
      */
    override private[client] def executeFieldCaps(source: String): ElasticResult[Option[String]] = {
      val parts = source.split(",").map(_.trim).toList
      val (excluded, included) = parts.drop(1).partition(_.startsWith("-"))
      if (excluded.isEmpty && !parts.headOption.exists(_.startsWith("-")))
        super.executeFieldCaps(source)
      else {
        val names = parts.take(1).flatMap(named) ++ included.flatMap(named)
        names.filterNot(documents.contains) match {
          case Nil =>
            val left = names.filterNot(excluded.map(_.drop(1)).flatMap(named).toSet)
            ElasticResult.success(
              Some(
                left.map(n => s""""$n"""").mkString("""{"indices":[""", ",", """],"fields":{}}""")
              )
            )
          case absent =>
            ElasticFailure(
              ElasticError(
                message = s"no such index [${absent.mkString(",")}]",
                statusCode = Some(404),
                index = Some(source)
              )
            )
        }
      }
    }

    override private[client] def executeGetIndex(index: String): ElasticResult[Option[String]] =
      synchronized {
        reads = reads :+ index
        val names = index.split(",").map(_.trim).toList.flatMap(named)
        names.filterNot(documents.contains) match {
          case Nil =>
            ElasticResult.success(
              Some(names.map(n => s""""$n":${documents(n)}""").mkString("{", ",", "}"))
            )
          case absent =>
            ElasticFailure(
              ElasticError(
                message = s"no such index [${absent.mkString(",")}]",
                statusCode = Some(404),
                index = Some(index)
              )
            )
        }
      }

    override private[client] def executeCreateIndex(
      index: String,
      settings: String,
      mappings: Option[String],
      aliases: Seq[TableAlias]
    ): ElasticResult[Boolean] = {
      created.incrementAndGet()
      ElasticResult.success(true)
    }

    override private[client] def executeDeleteIndex(index: String): ElasticResult[Boolean] = {
      if (index == target) deleted.incrementAndGet()
      ElasticResult.success(true)
    }

    /** The population of an `OR REPLACE`, built beside its target. */
    override private[client] def populate(
      index: String,
      insert: Insert,
      checked: Option[Array[String]],
      built: Schema
    )(implicit system: ActorSystem): Future[ElasticResult[BulkResult]] = {
      judgedRuns.incrementAndGet()
      Future.successful(populated(insert).map(_ => ReplacementStub.written(index)))
    }

    override def insertByQuery(index: String, insert: Insert, refresh: Boolean)(implicit
      system: ActorSystem
    ): Future[ElasticResult[DmlResult]] = {
      judgedRuns.incrementAndGet()
      Future.successful(populated(insert))
    }

    override def insertByQuery(index: String, query: String, refresh: Boolean)(implicit
      system: ActorSystem
    ): Future[ElasticResult[DmlResult]] = {
      reparsedRuns.incrementAndGet()
      Future.successful(Parser(query) match {
        case Right(insert: Insert) => populated(insert)
        case Right(other) =>
          ElasticFailure(ElasticError(message = s"not an INSERT: $other", statusCode = Some(400)))
        case Left(error) =>
          ElasticFailure(
            ElasticError(message = s"Invalid SQL: ${error.msg}", statusCode = Some(400))
          )
      })
    }

    /** The run up to its first write: `scroll` resolves the statement (the run's mode). */
    private def populated(insert: Insert): ElasticResult[DmlResult] =
      insert.values match {
        case Left(select: SingleSearch) =>
          resolveWithSchema(select).map(_ => DmlResult(inserted = 1L))
        case _ =>
          ElasticFailure(
            ElasticError(
              message = "INSERT AS SELECT requires a SELECT statement",
              statusCode = Some(400)
            )
          )
      }
  }

  private def run(cluster: Cluster, sql: String): ElasticResult[QueryResult] =
    Await.result(cluster.run(sql), 10.seconds)

  private def refusal(result: ElasticResult[_]): ElasticError = result match {
    case ElasticFailure(error) => error
    case other                 => fail(s"expected a refusal, got $other")
  }

  private def statement(sql: String): SingleSearch = Parser(sql) match {
    case Right(single: SingleSearch) => single
    case other                       => fail(s"[$sql] expected a SELECT, got $other")
  }

  /** What the run answers for `select` before it searches -- `scroll`'s resolve, in the run's mode
    * -- on a cluster of its own: the oracle.
    */
  private def runRefusal(select: String): ElasticError =
    refusal(new Cluster().resolveWithSchema(statement(select)))

  private val m1 = "SELECT id, n, pz, SUM(n) OVER (PARTITION BY pz) AS s FROM pa,pb"

  /** (cell, SELECT, the words its refusal leads with) -- each one the old first-source check let
    * through to the delete.
    */
  private val refusedByTheRun: Seq[(String, String, String)] = Seq(
    (
      "A1",
      m1,
      "PARTITION BY pz is not supported over 'pa,pb': its indices map the column as date and keyword"
    ),
    (
      "A2",
      "SELECT id, pk, ARRAY_AGG(id) OVER (PARTITION BY pk LIMIT 200) AS l FROM wa,wb",
      "asks for more than 100 values per partition, the most Elasticsearch returns for wa,wb"
    ),
    (
      "A4",
      "SELECT id, d + d AS x FROM ta,tb",
      "Type mismatch: operator + cannot be applied to TIMESTAMP and TIMESTAMP in expression: d + d"
    ),
    (
      "B",
      "SELECT id, d FROM tb WHERE d >= 'not-a-date'",
      "Cannot parse 'not-a-date' as a date/time value for date field 'd'"
    )
  )

  // ── refused: nothing touched ─────────────────────────────────────────────────────────────────

  "CREATE OR REPLACE TABLE … AS SELECT" should "answer the run's refusal of its SELECT without touching the target (A1, A2, A4, B)" in {
    val failures = refusedByTheRun.flatMap { case (cell, select, lead) =>
      Try {
        val expected = runRefusal(select)
        expected.message should include(lead)
        val cluster = new Cluster
        val error = refusal(run(cluster, s"CREATE OR REPLACE TABLE $target AS $select"))
        error.statusCode shouldBe Some(400)
        error.message shouldBe expected.message
        error.operation shouldBe Some("schema")
        withClue("deletes, creates, populations: ") {
          (
            cluster.deleted.get,
            cluster.created.get,
            cluster.judgedRuns.get + cluster.reparsedRuns.get
          ) shouldBe ((0, 0, 0))
        }
      }.failed.toOption.map(t => s"$cell: ${t.getMessage}")
    }
    withClue(failures.mkString("\n", "\n", "\n")) {
      failures shouldBe empty
    }
  }

  it should "answer describe's 404 for a list member that does not exist, without touching the target (D)" in {
    val cluster = new Cluster
    val error =
      refusal(run(cluster, s"CREATE OR REPLACE TABLE $target AS SELECT id, n FROM pa,zmissing"))
    error.statusCode shouldBe Some(404)
    error.message shouldBe "no such index [pa,zmissing]"
    error.operation shouldBe Some("schema")
    (cluster.deleted.get, cluster.created.get) shouldBe ((0, 0))
  }

  it should "refuse a SELECT whose rendering does not parse back, without touching the target (E)" in {
    // No SQL text is known to render so: the statement is built, as a programmatic caller of
    // `run(statement)` may build it. `SELECT  FROM ta` is what the population would parse.
    val unparsable = statement("SELECT id, n FROM ta").copy(select = Select(fields = Nil))
    val cluster = new Cluster
    val error = refusal(
      Await.result(
        cluster.run(CreateTable(target, Left(unparsable), orReplace = true)),
        10.seconds
      )
    )
    error.message should startWith("Invalid SQL: ")
    error.statusCode shouldBe Some(400)
    error.operation shouldBe Some("schema")
    (cluster.deleted.get, cluster.created.get) shouldBe ((0, 0))
  }

  "CREATE TABLE … AS SELECT into a new name" should "create nothing when the run refuses its SELECT (A1n)" in {
    val cluster = new Cluster
    val error = refusal(run(cluster, s"CREATE TABLE $fresh AS $m1"))
    error.statusCode shouldBe Some(400)
    error.message shouldBe runRefusal(m1).message
    error.operation shouldBe Some("schema")
    cluster.created.get shouldBe 0
  }

  // ── accepted: the statement judged is the statement run, at main's request count ────────────

  "An accepted CREATE OR REPLACE TABLE … AS SELECT" should "run the statement it judged, reading its source's mapping once" in {
    val cluster = new Cluster
    run(cluster, s"CREATE OR REPLACE TABLE $target AS SELECT id, n FROM ta") shouldBe a[
      ElasticSuccess[_]
    ]
    (cluster.deleted.get, cluster.created.get) shouldBe ((1, 1))
    withClue("populations through the judged statement, through a re-parse: ") {
      (cluster.judgedRuns.get, cluster.reparsedRuns.get) shouldBe ((1, 0))
    }
    withClue("the judgement and the run read the entry `loadSchema` wrote: ") {
      cluster.sourceReads shouldBe List("ta")
    }
  }

  it should "read a list's merged mapping once, before the delete, and the run none (S1)" in {
    val cluster = new Cluster
    run(cluster, s"CREATE OR REPLACE TABLE $target AS SELECT id, n FROM pa,pb") shouldBe a[
      ElasticSuccess[_]
    ]
    (cluster.deleted.get, cluster.created.get) shouldBe ((1, 1))
    (cluster.judgedRuns.get, cluster.reparsedRuns.get) shouldBe ((1, 0))
    withClue("the first member (the target's settings), then the list: ") {
      cluster.sourceReads shouldBe List("pa", "pa,pb")
    }
  }

  /** AC2 -- ONE derivation: the list is judged as the run judges it, by its MERGED schema. `v`, a
    * boolean in `ya` and an integer in `yb`, has no type there (the lead's ruling of 2026-10-05:
    * nothing is refused on it, Elasticsearch answers for it); the first member's own type no longer
    * refuses the statement. Elasticsearch then decides at the run -- its own error when a member
    * mapping `v` as a boolean holds documents (recorded, lead ruling R-F6-1), as it already did
    * over `yb,ya` and over a pattern.
    */
  "A list whose first member alone types a column the SELECT cannot use" should "be judged by the list's merged schema (AC2)" in {
    val cluster = new Cluster
    val select = "SELECT id, v + 1 AS x FROM ya,yb"
    run(cluster, s"CREATE OR REPLACE TABLE $target AS $select") shouldBe a[ElasticSuccess[_]]
    cluster.judgedRuns.get shouldBe 1
  }

  /** R-F6-2 -- an exclusion after a wildcard names no index, as Elasticsearch reads it: `e*,-e1`
    * matching none is typed as an empty table by the run's resolve, in both modes, and the search
    * answers 0 rows (`allow_no_indices`) -- so the CTAS runs, as it did before the judgement moved
    * ahead of the delete (MEASURED on Elasticsearch 8.18.3 at the base: `DmlResult(0,0,0,0)`).
    */
  "A CREATE OR REPLACE TABLE … AS SELECT over a wildcard whose exclusion leaves no index" should "run, as the bare SELECT does (N1)" in {
    val select = "SELECT id, n FROM e*,-e1"
    withClue("the run's resolve, the oracle: ") {
      new Cluster().resolveWithSchema(statement(select)) shouldBe a[ElasticSuccess[_]]
    }
    val cluster = new Cluster
    run(cluster, s"CREATE OR REPLACE TABLE $target AS $select") shouldBe a[ElasticSuccess[_]]
    (cluster.deleted.get, cluster.created.get) shouldBe ((1, 1))
    (cluster.judgedRuns.get, cluster.reparsedRuns.get) shouldBe ((1, 0))
  }

  /** TF-2d-F6 -- only `_field_caps` asks Elasticsearch what `e*,-e1` matches, so its failure (a
    * transient 503) is no "no index matches": the source is not typed as an empty table, and the
    * CTAS is refused with that status before the target is touched -- as a lookup failure other
    * than a 404 is (R-F6-2), the consumer retries.
    */
  it should "refuse, before the delete, when _field_caps cannot say what the exclusion leaves (N1c)" in {
    val cluster = new Cluster {
      override private[client] def executeFieldCaps(
        source: String
      ): ElasticResult[Option[String]] =
        ElasticFailure(
          ElasticError(
            message = s"cluster unavailable for $source",
            statusCode = Some(503),
            index = Some(source)
          )
        )
    }
    val error =
      refusal(run(cluster, s"CREATE OR REPLACE TABLE $target AS SELECT id, n FROM e*,-e1"))
    error.statusCode shouldBe Some(503)
    error.operation shouldBe Some("schema")
    withClue("deletes, creates, populations: ") {
      (
        cluster.deleted.get,
        cluster.created.get,
        cluster.judgedRuns.get + cluster.reparsedRuns.get
      ) shouldBe ((0, 0, 0))
    }
  }
}
