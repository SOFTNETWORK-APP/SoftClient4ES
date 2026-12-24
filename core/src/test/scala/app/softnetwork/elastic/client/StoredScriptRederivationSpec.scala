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
import app.softnetwork.elastic.licensing.LogbackCapture
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.{AlterTable, AlterTableStatement, CreateTable}
import app.softnetwork.elastic.sql.schema.{validateScriptReferences, ScriptProcessor, Table}
import ch.qos.logback.classic.Level
import com.fasterxml.jackson.databind.node.{ArrayNode, ObjectNode}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.slf4j.LoggerFactory

import scala.concurrent.duration._

/** Story TF-1c (D-TF-40) -- an ALTER re-derives every computed column read back from Elasticsearch
  * from its stored SQL, and FAILS OPEN: a stored text the grammar no longer accepts, or whose
  * render throws, keeps its stored script, and the receipt is a WARN. Asserted here because `sql`
  * carries no logging backend (`ComputedColumnReachSpec` records why); the bytes are pinned in
  * `sql`'s `TemporalTextRenderSpec`.
  *
  * A-13: the re-derivation runs ONCE per ALTER. The settings step of a migrating ALTER applies its
  * settings without a second one ([[IndexCluster]], Docker-free).
  */
class StoredScriptRederivationSpec
    extends AnyFlatSpec
    with Matchers
    with ScalaFutures
    with BeforeAndAfterAll {

  implicit private val system: ActorSystem = ActorSystem("stored-script-rederivation")
  override implicit val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = scaled(10.seconds))

  override def afterAll(): Unit = {
    system.terminate()
    super.afterAll()
  }

  private val schemaLoggerName = "app.softnetwork.elastic.sql.schema"

  private val created: Table = Parser(
    "CREATE TABLE t (id KEYWORD, n INT, ts TIMESTAMP, " +
    "out TIMESTAMP SCRIPT AS (CAST(ts AS VARCHAR)), PRIMARY KEY (id))"
  ) match {
    case Right(ct: CreateTable) => ct.schema
    case other                  => fail(s"create: $other")
  }

  private def outOf(t: Table): ScriptProcessor =
    t.columns.find(_.name == "out").flatMap(_.script).getOrElse(fail("no out script"))

  /** [[created]] as a client reads it back from its index: `out`'s script with no parsed
    * expression, its SQL text and its Painless as they are stored.
    */
  private def loaded(sql: String, painless: String): Table =
    created.copy(columns = created.columns.map { c =>
      c.copy(script = c.script.map(_.copy(script = sql, source = painless, expr = None)))
    })

  /** An ALTER that changes no column. */
  private val noop: Seq[AlterTableStatement] =
    Parser("ALTER TABLE t ADD COLUMN IF NOT EXISTS n INT") match {
      case Right(at: AlterTable) => at.statements
      case other                 => fail(s"alter: $other")
    }

  /** Bytes an earlier version could have stored. */
  private val legacy = "def param1 = ctx.ts; ctx.out = param1"

  /** A stored SQL text this grammar does not accept: every parse of it is one WARN. */
  private val unparseable = "### not an expression this grammar accepts ###"

  "an ALTER over a stored script this grammar cannot parse" should "keep it and warn once" in {
    val table = loaded(unparseable, legacy)
    val (merged, events) = LogbackCapture.capture(schemaLoggerName, Level.WARN) {
      table.merge(noop)
    }
    outOf(merged).source shouldBe legacy
    val skipped = events.filter(_.message.contains("cannot be parsed"))
    withClue(s"captured: $events ") {
      skipped.size shouldBe 1
      skipped.head.level shouldBe "WARN"
      skipped.head.message should include("'out'")
      skipped.head.message should include("not re-derived")
    }
    // ... and refuses nothing: its references go unchecked, as before
    validateScriptReferences(merged) shouldBe Right(())
  }

  "a stored script whose render throws" should "be kept, with one WARN naming the column" in {
    val stored = outOf(loaded("CAST(ts AS VARCHAR)", legacy))
    val (kept, events) = LogbackCapture.capture(schemaLoggerName, Level.WARN) {
      stored.rederivedWith(_ => throw new IllegalStateException("no render"))
    }
    (kept eq stored) shouldBe true
    val warned = events.filter(_.message.contains("cannot be re-derived"))
    withClue(s"captured: $events ") {
      warned.size shouldBe 1
      warned.head.level shouldBe "WARN"
      warned.head.message should include("'out'")
      warned.head.message should include("no render")
    }
  }

  "a stored script this version renders" should "be re-derived into its bytes, with no WARN" in {
    val (merged, events) = LogbackCapture.capture(schemaLoggerName, Level.WARN) {
      loaded("CAST(ts AS VARCHAR)", legacy).merge(noop)
    }
    outOf(merged).source shouldBe outOf(created).source
    outOf(merged).source should not be legacy
    withClue(s"captured: $events ") {
      events.filter(_.message.contains("cannot be")) shouldBe empty
    }
  }

  // ----------------------------------------------------------------------------------------------
  // A-13: a migrating ALTER re-derives once
  // ----------------------------------------------------------------------------------------------

  private val live = "t_ddl_default_pipeline"

  /** A processor the table does not declare. */
  private val status =
    """{"set":{"field":"status","value":"active","if":"ctx.status == null","ignore_failure":true}}"""

  private lazy val routed: Table =
    Parser(
      "CREATE TABLE t (id KEYWORD, a INT, b INT, c INT SCRIPT AS (a + b), PRIMARY KEY (id))"
    ) match {
      case Right(ct: CreateTable) => ct.schema.setDefaultPipelineName(live)
      case other                  => fail(s"create: $other")
    }

  /** [[routed]] as Elasticsearch holds it, `c`'s stored SQL (`_meta.columns.c.script.sql`) replaced
    * by [[unparseable]], so that every parse of it is a WARN naming `'c'`. Its live pipeline also
    * holds a processor the table does not declare, so the ALTER reindexes through a temporary
    * pipeline and ends on the settings step: `MigrationRollbackSpec`'s routed census.
    */
  private def routedCluster(): IndexCluster = {
    val pipeline = mapper.readTree(routed.defaultPipeline.json).asInstanceOf[ObjectNode]
    pipeline.get("processors").asInstanceOf[ArrayNode].add(mapper.readTree(status))
    val mapping = routed.indexMappings.deepCopy()
    val script = mapping.at("/_meta/columns/c/script")
    withClue(s"mapping: $mapping ") { script shouldBe a[ObjectNode] }
    script.asInstanceOf[ObjectNode].put("sql", unparseable)
    val c = new IndexCluster(Map(live -> mapper.writeValueAsString(pipeline)))
    c.stage(
      "t",
      mapper.writeValueAsString(mapping),
      mapper.writeValueAsString(routed.indexSettings.path("index")),
      Nil,
      Seq("1" -> """{"id":"1","a":1,"b":2,"c":3}""", "2" -> """{"id":"2","a":2,"b":2,"c":4}""")
    )
    c
  }

  private val settingsRequest = "[pin] the settings request of t"

  "a migrating ALTER" should "apply its settings without re-deriving a computed column twice" in {
    val c = routedCluster()
    val marker = LoggerFactory.getLogger(classOf[StoredScriptRederivationSpec])
    // runs once the settings step has built its request, before the request is answered
    c.hook = { case ("updateSettings", "t", n) => marker.info(s"$settingsRequest #$n") }
    // one ordered list: the schema WARNs, the client's INFO lines and the marker, all under it
    val (result, events) = LogbackCapture.capture("app.softnetwork.elastic", Level.INFO) {
      c.run("ALTER TABLE t ADD COLUMN x INT SCRIPT AS (a * 2)").futureValue
    }
    def parsesOfC(window: Seq[LogbackCapture.Captured]): Int =
      window.count(e => e.level == "WARN" && e.message.contains("'c' cannot be parsed"))
    withClue(
      s"captured:\n${events.map(e => s"${e.level} ${e.message.take(160)}").mkString("\n")}\n" +
      s"calls:\n${c.calls.map(_.take(160)).mkString("\n")}\n"
    ) {
      result.isSuccess shouldBe true
      c.unplanned shouldBe empty
      // the settings step ran (canary): it logs this line, then builds its request
      val applying = events.indexWhere(_.message.contains("new pipeline settings"))
      applying should be >= 0
      val request = events.indexWhere(_.message.startsWith(settingsRequest), applying)
      request should be > applying
      // the ALTER's own merge read `c`'s stored text (canary: the fixture reaches the parse)
      parsesOfC(events.take(applying)) should be >= 1
      // 🔴 the pin: the settings step parses (and renders) no computed column again
      parsesOfC(events.slice(applying, request)) shouldBe 0
      // ... and still writes the settings a merge wrote
      c.calls should contain(
        """updateSettings(t, {"index":{"default_pipeline":"t_ddl_default_pipeline"}})"""
      )
    }
  }
}
