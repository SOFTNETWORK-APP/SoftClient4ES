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
import app.softnetwork.elastic.client.result.{DdlResult, ElasticSuccess}
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.CreateTable
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

/** What an ALTER TABLE does to the pipeline of a table, one 0.26.0 created included, which computes
  * a column before the one it reads, leaves a date the next script cannot read, or writes a field
  * three levels deep at its last two names.
  *
  *   - Applied in place, it leaves the pipeline as it is, in its order, but for what it changes
  *     itself: the same row written again keeps its `_id`.
  *   - One that copies the rows writes the whole pipeline, in the right order, and copies them
  *     through it.
  *
  * The pipelines are the ones 0.26.0 created on Elasticsearch 8.18.3.
  */
class ComputedColumnRepairSpec
    extends AnyFlatSpec
    with Matchers
    with ScalaFutures
    with BeforeAndAfterAll {

  implicit private val system: ActorSystem = ActorSystem("computed-column-repair")
  override implicit val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = scaled(10.seconds))

  override def afterAll(): Unit = {
    system.terminate()
    super.afterAll()
  }

  private val name = "t_ddl_default_pipeline"

  private def script(description: String, source: String): String = {
    val processor = mapper.createObjectNode()
    processor
      .putObject("script")
      .put("description", description)
      .put("ignore_failure", true)
      .put("lang", "painless")
      .put("source", source)
    mapper.writeValueAsString(processor)
  }

  private val idProcessor =
    """{"set":{"description":"PRIMARY KEY (id)","ignore_failure":false,"field":"_id","ignore_empty_value":false,"value":"{{id}}"}}"""

  private val n2 =
    script(
      "n2 INT SCRIPT AS (n * 2)",
      "def param1 = ctx.n; ctx.n2 = (param1 == null) ? null : (param1 * 2)"
    )
  private val n3 =
    script(
      "n3 INT SCRIPT AS (n2 + 1)",
      "def param1 = ctx.n2; ctx.n3 = (param1 == null) ? null : (param1 + 1)"
    )

  /** The cluster where `ddl` created the table `t`, its pipeline holding `processors`, each of its
    * scripts recorded as `recorded` makes it.
    */
  private def cluster(
    ddl: String,
    processors: Seq[String],
    recorded: String => String = identity
  ): IndexCluster = {
    val table = Parser(ddl) match {
      case Right(ct: CreateTable) => ct.schema.setDefaultPipelineName(name)
      case other                  => fail(s"[$ddl] $other")
    }
    val pipeline = mapper.createObjectNode()
    val stored = pipeline.putArray("processors")
    processors.foreach(p => stored.add(mapper.readTree(p)))
    val mapping = table.indexMappings.deepCopy()
    def record(columns: JsonNode): Unit =
      columns.elements().asScala.foreach { meta =>
        meta.path("script") match {
          case s: ObjectNode => s.put("painless", recorded(s.path("painless").asText()))
          case _             =>
        }
        record(meta.path("multi_fields"))
      }
    record(mapping.path("_meta").path("columns"))
    val c = new IndexCluster(Map(name -> mapper.writeValueAsString(pipeline)))
    c.stage(
      "t",
      mapper.writeValueAsString(mapping),
      mapper.writeValueAsString(table.indexSettings.path("index")),
      Nil,
      Seq("1" -> """{"id":1,"n":1}""")
    )
    c
  }

  /** What 0.26.0 stored for the table `ddl` declares: the processors of each column, as the columns
    * are declared, then the `_id`.
    */
  private def asDeclared(ddl: String): Seq[String] = Parser(ddl) match {
    case Right(ct: CreateTable) =>
      (ct.schema.columns.flatMap(_.processors) ++
      ct.schema.defaultPipeline.processors.filter(_.column == "_id")).map(_.json)
    case other => fail(s"[$ddl] $other")
  }

  private def nodesOf(pipeline: String): Seq[JsonNode] =
    mapper.readTree(pipeline).path("processors").elements().asScala.toList

  /** The processors of the live pipeline, as they are stored. */
  private def nodes(c: IndexCluster): Seq[JsonNode] = nodesOf(c.live(name))

  /** The column each processor of the live pipeline writes, in order. */
  private def writes(c: IndexCluster): Seq[String] =
    live(c).map(_._2.replaceAll("(?s)(?:.*[;} ])?ctx\\.([\\w.]+) = .*", "$1"))

  /** The processors of the live pipeline, each as its type, then its column or its script. */
  private def live(c: IndexCluster): Seq[(String, String)] =
    nodes(c).map { p =>
      val kind = p.fieldNames().next()
      kind -> p.path(kind).path(if (kind == "script") "source" else "field").asText()
    }

  /** `sql` over `c`: whether it changed something, and the requests that wrote. */
  private def altered(c: IndexCluster, sql: String): (Boolean, Seq[String]) = {
    val before = c.calls.size
    val changed = c.run(sql).futureValue match {
      case ElasticSuccess(DdlResult(done, _)) => done
      case other                              => fail(s"[$sql] $other")
    }
    c.unplanned shouldBe empty
    changed -> c.calls.toList
      .drop(before)
      .map(_.takeWhile(_ != '('))
      .filter(Set("create", "copy", "delete", "createPipeline", "setMapping", "updateSettings"))
  }

  /** `sql` over `c`, which copies the rows: the processors they are copied through. */
  private def copied(c: IndexCluster, sql: String): Seq[JsonNode] = {
    var through = Option.empty[String]
    c.hook = { case ("copy", "t>tmp", _) =>
      through = c.indices
        .collectFirst {
          case (index, idx) if IndexCluster.roleOf(index) == "tmp" =>
            idx.settings.path("default_pipeline").asText()
        }
        .flatMap(c.live.get)
    }
    withClue(s"[$sql] ") {
      altered(c, sql)._1 shouldBe true
      c.hook = PartialFunction.empty
      nodesOf(through.getOrElse(fail("no row was copied, or through no pipeline")))
    }
  }

  /** An ALTER that changes no column, one that changes another thing in place, and one that copies
    * the rows.
    */
  private val noop = "ALTER TABLE t ADD COLUMN IF NOT EXISTS n INT"
  private val setting = "ALTER TABLE t SET SETTING refresh_interval = '2s'"
  private val copying = "ALTER TABLE t ADD COLUMN z INT SCRIPT AS (n * 5)"

  private val backwards =
    "CREATE TABLE t (id INT, n INT, n3 INT SCRIPT AS (n2 + 1), n2 INT SCRIPT AS (n * 2), PRIMARY KEY (id))"

  private val status =
    """{"set":{"field":"status","value":"active","if":"ctx.status == null","ignore_failure":true}}"""

  /** The tables whose key, or not, holds a column 0.26.0 left without its value: what it computes
    * too early, what reads that one, what reads a date another script makes.
    */
  private val wrong: Seq[(String, Seq[String])] = Seq(
    backwards -> Seq("n2", "n3"),
    "CREATE TABLE t (id INT, n INT, n3 INT SCRIPT AS (n2 + 1), n2 INT SCRIPT AS (n * 2), " +
    "PRIMARY KEY (id, n3))" -> Seq("n2", "n3"),
    "CREATE TABLE t (id INT, n INT, n3 INT SCRIPT AS (n2 + 1), n2 INT SCRIPT AS (n * 2), " +
    "n4 INT SCRIPT AS (n3 + 1), PRIMARY KEY (id, n4))" -> Seq("n2", "n3", "n4"),
    "CREATE TABLE t (id INT, n INT, d DATE, m DATE SCRIPT AS (DATE_TRUNC(d, MONTH)), " +
    "y INT SCRIPT AS (YEAR(m)), PRIMARY KEY (id, y))" -> Seq("m", "y")
  )

  private val leavesText = "instanceof ZonedDateTime"

  "an ALTER applied in place" should "leave a pipeline that computes a column too early as it is" in {
    wrong.foreach { case (ddl, _) =>
      withClue(s"[$ddl] ") {
        val c = cluster(ddl, status +: asDeclared(ddl))
        val stored = c.live(name)
        // 0.26.0 stores the row (1, 1) of the second table under the `_id` `1||`: with the value of
        // `n3`, the same row written again would be a second one
        altered(c, noop) shouldBe (false   -> Nil)
        altered(c, setting) shouldBe (true -> Seq("updateSettings"))
        altered(c, "ALTER TABLE t ALTER COLUMN n SET OPTION (coerce = false)")._2 should not contain
        "createPipeline"
        c.live(name) shouldBe stored
      }
    }
  }

  it should "leave the field of a STRUCT where an earlier version wrote it" in {
    Seq[(String, Seq[String], String => String)](
      (deep, deepStored, _.replace("ctx.x.y.z", "ctx.y.z")),
      (struct, structStored, displaced)
    ).foreach { case (ddl, processors, recorded) =>
      withClue(s"[$ddl] ") {
        val c = cluster(ddl, processors, recorded)
        val stored = c.live(name)
        // the mapping alone takes the script of this version, which an UPDATE computes the field by
        altered(c, noop) shouldBe (true  -> Seq("setMapping"))
        altered(c, noop) shouldBe (false -> Nil)
        c.live(name) shouldBe stored
      }
    }
  }

  /** `source` as another version might have written it. */
  private def earlier(source: String): String = s"def earlier = 0; $source"

  /** `processor`, a script, running [[earlier]]. */
  private def earlierIn(processor: String): String =
    processor.replace("\"source\":\"", "\"source\":\"def earlier = 0; ")

  it should "keep the order of a pipeline one script of which it derives again" in {
    // read back, `a3` comes before `n2`: 0.26.0 wrote that order, and `a3` was left without a value
    val right =
      "CREATE TABLE t (id INT, n INT, n2 INT SCRIPT AS (n * 2), a3 INT SCRIPT AS (n2 + 1), PRIMARY KEY (id))"
    Seq(
      right     -> Seq("n2", "status", "a3", "_id"),
      backwards -> Seq("n3", "status", "n2", "_id")
    ).foreach { case (ddl, order) =>
      withClue(s"[$ddl] ") {
        def ofN2(s: String): Boolean = s.contains("ctx.n2 = ")
        val declared = asDeclared(ddl).patch(1, Seq(status), 0)
        val c = cluster(
          ddl,
          declared.map(p => if (ofN2(p)) earlierIn(p) else p),
          s => if (ofN2(s)) earlier(s) else s
        )
        nodes(c) should not be declared.map(mapper.readTree(_))
        altered(c, noop) shouldBe (true -> Seq("createPipeline", "setMapping"))
        // the processor added by hand stays in its place too
        writes(c) shouldBe order
        nodes(c) shouldBe declared.map(mapper.readTree(_))
        altered(c, noop) shouldBe (false -> Nil)
      }
    }
  }

  it should "be finished by the same statement when its pipeline was refused" in {
    val ddl = "CREATE TABLE t (id INT, n INT, n2 INT SCRIPT AS (n * 2), PRIMARY KEY (id))"
    def ofN2(s: String): Boolean = s.contains("ctx.n2 = ")
    val c = cluster(
      ddl,
      asDeclared(ddl).map(p => if (ofN2(p)) earlierIn(p) else p),
      s => if (ofN2(s)) earlier(s) else s
    )
    c.refusedPipelines = 1
    c.run(noop).futureValue.isFailure shouldBe true
    // the script the mapping records is still the one the pipeline runs
    altered(c, noop) shouldBe (true -> Seq("createPipeline", "setMapping"))
    nodes(c) shouldBe asDeclared(ddl).map(mapper.readTree(_))
    altered(c, noop) shouldBe (false -> Nil)
  }

  it should "leave the text of a date it derives again where the pipeline left it, and nowhere else" in {
    val ddl = wrong.last._1
    val table = Parser(ddl) match {
      case Right(ct: CreateTable) => ct.schema
      case other                  => fail(s"$other")
    }
    // as 0.26.0 stored it, and as this version does
    Seq(asDeclared(ddl), table.defaultPipeline.processors.map(_.json)).foreach { declared =>
      val c = cluster(
        ddl,
        declared.map(p => if (p.contains("ctx.m = ")) earlierIn(p) else p),
        s => if (s.contains("ctx.m = ")) earlier(s) else s
      )
      altered(c, noop) shouldBe (true -> Seq("createPipeline", "setMapping"))
      nodes(c) shouldBe declared.map(mapper.readTree(_))
    }
  }

  "an ALTER that copies the rows" should "write the whole pipeline in order, and copy them through it" in {
    wrong.foreach { case (ddl, columns) =>
      withClue(s"[$ddl] ") {
        val c = cluster(ddl, asDeclared(ddl))
        val through = copied(c, copying)
        writes(c) shouldBe columns ++ Seq("z", "_id")
        // the very pipeline that gives the rows to come their `_id`
        through shouldBe nodes(c)
        // a date another script reads leaves its text
        live(c).map(_._2.contains(leavesText)) shouldBe
        (columns ++ Seq("z", "_id")).map(_ == "m")
        // once
        val stored = c.live(name)
        altered(c, noop) shouldBe (false -> Nil)
        altered(c, "ALTER TABLE t DROP COLUMN z")._1 shouldBe true
        nodes(c) shouldBe nodesOf(stored).filterNot(_.toString.contains("ctx.z = "))
      }
    }
  }

  it should "do so when it changes no processor, and keep those the table does not declare" in {
    val ddl = backwards.replace("(id INT,", "(id INT, free KEYWORD,")
    val state = status.replace("status", "state")
    val c = cluster(ddl, (status +: asDeclared(ddl)) :+ state)
    val through = copied(c, "ALTER TABLE t DROP COLUMN free")
    writes(c) shouldBe Seq("status", "n2", "n3", "_id", "state")
    // the live pipeline has run the others on the rows
    through shouldBe nodes(c).slice(1, 4)
  }

  it should "keep before the _id a processor the table does not declare, which the key may read" in {
    val ddl = backwards.replace("(id INT,", "(id INT, free KEYWORD,")
    val declared = asDeclared(ddl)
    val c = cluster(ddl, declared.init ++ Seq(status, declared.last))
    copied(c, "ALTER TABLE t DROP COLUMN free")
    writes(c) shouldBe Seq("n2", "n3", "status", "_id")
  }

  it should "leave a pipeline that computes its columns in order" in {
    val ddl =
      "CREATE TABLE t (id INT, free KEYWORD, n INT, n2 INT SCRIPT AS (n * 2), a3 INT SCRIPT AS (n2 + 1), PRIMARY KEY (id))"
    val c = cluster(ddl, asDeclared(ddl))
    val stored = c.live(name)
    altered(c, "ALTER TABLE t DROP COLUMN free")._1 shouldBe true
    c.live(name) shouldBe stored
  }

  it should "correct a column whose script is dropped, then set again" in {
    val c = cluster(backwards, Seq(n3, n2, idProcessor))
    // the same expression is no change, here as in 0.26.0
    altered(c, "ALTER TABLE t ALTER COLUMN n3 SET SCRIPT AS (n2 + 1)") shouldBe (false -> Nil)
    altered(c, "ALTER TABLE t ALTER COLUMN n3 DROP SCRIPT")._1 shouldBe true
    writes(c) shouldBe Seq("n2", "_id")
    copied(c, "ALTER TABLE t ALTER COLUMN n3 SET SCRIPT AS (n2 + 1)") shouldBe nodes(c)
    nodes(c) shouldBe Seq(n2, n3, idProcessor).map(mapper.readTree(_))
  }

  it should "leave the reader of a column that reads itself on its side of it" in {
    // `email` reads itself: what computes before it reads the value given (`A@B`), what computes
    // after it the computed one. Read back, the columns are in the order of their names, which is
    // the other one in both tables
    Seq(
      "raw KEYWORD SCRIPT AS (email), email KEYWORD SCRIPT AS (LOWER(email))" ->
      Seq("raw", "email"),
      "email KEYWORD SCRIPT AS (LOWER(email)), a_raw KEYWORD SCRIPT AS (email)" ->
      Seq("email", "a_raw")
    ).foreach { case (columns, order) =>
      withClue(s"[$columns] ") {
        val ddl = s"CREATE TABLE t (id INT, n INT, $columns, PRIMARY KEY (id))"
        val c = cluster(ddl, asDeclared(ddl))
        val through = copied(c, copying)
        writes(c) shouldBe order ++ Seq("z", "_id")
        through shouldBe nodes(c)
      }
    }
  }

  private lazy val struct =
    "CREATE TABLE t (id INT, n INT, addr STRUCT FIELDS (city KEYWORD, " +
    "a KEYWORD SCRIPT AS (UPPER(addr.city))), PRIMARY KEY (id))"

  private def displaced(source: String): String = source.replace("ctx.a", "ctx.addr.a")

  /** An ALTER of 0.26.0 recorded the displaced script, and kept the right one as if it were added
    * by hand.
    */
  private lazy val structStored: Seq[String] = {
    val stored = asDeclared(struct)
    Seq(stored.head, displaced(stored.head), stored.last)
  }

  it should "leave one script of a STRUCT's field an earlier ALTER displaced" in {
    val c = cluster(struct, structStored, displaced)
    writes(c) shouldBe Seq("addr.a", "addr.addr.a", "_id")
    val right = live(c).head
    copied(c, copying) shouldBe nodes(c)
    writes(c) shouldBe Seq("addr.a", "z", "_id")
    live(c).head shouldBe right
    // another expression takes its place: the former one, kept after it, would have won
    altered(
      c,
      "ALTER TABLE t ALTER COLUMN addr SET FIELD a KEYWORD SCRIPT AS (LOWER(addr.city))"
    )._1 shouldBe true
    writes(c) shouldBe Seq("addr.a", "z", "_id")
    live(c).head._2 should include("toLowerCase")
  }

  private lazy val deep =
    "CREATE TABLE t (id INT, n INT, x STRUCT FIELDS (y STRUCT FIELDS (" +
    "z INT SCRIPT AS (n * 2), k KEYWORD DEFAULT 'a')), PRIMARY KEY (id))"

  private lazy val deepStored: Seq[String] = Seq(
    script(
      "y.z INT SCRIPT AS (n * 2)",
      "def param1 = ctx.n; ctx.y.z = (param1 == null) ? null : (param1 * 2)"
    ),
    """{"set":{"description":"y.k SET VALUE 'a' IF ctx.y?.k == null","field":"y.k",""" +
    """"ignore_failure":true,"value":"a","if":"ctx.y?.k == null"}}""",
    idProcessor
  )

  it should "write a field three levels deep at its path" in {
    val c = cluster(deep, deepStored, _.replace("ctx.x.y.z", "ctx.y.z"))
    copied(c, "ALTER TABLE t ADD COLUMN a INT SCRIPT AS (n * 5)") shouldBe nodes(c)
    live(c) shouldBe Seq(
      "script" -> "def param1 = ctx.n; ctx.x.y.z = (param1 == null) ? null : (param1 * 2)",
      "set"    -> "x.y.k",
      "script" -> "def param1 = ctx.n; ctx.a = (param1 == null) ? null : (param1 * 5)",
      "set"    -> "_id"
    )
  }
}
