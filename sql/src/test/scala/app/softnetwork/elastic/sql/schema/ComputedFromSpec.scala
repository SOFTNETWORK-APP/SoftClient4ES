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

package app.softnetwork.elastic.sql.schema

import app.softnetwork.elastic.schema.Index
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.{CreateTable, Update}
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** The computed columns a write changes ([[Table.computedFrom]]), and the pipeline of an UPDATE
  * that computes them again ([[Update.computingPipelineFor]]).
  */
class ComputedFromSpec extends AnyFlatSpec with Matchers {

  private def created(sql: String): Table = Parser(sql) match {
    case Right(ct: CreateTable) => ct.schema
    case other                  => fail(s"[$sql] expected a CreateTable, got $other")
  }

  /** `table` as a client reads it back from its index: no parsed expression, the scripts from
    * `_meta`, each Painless as `stored` leaves it.
    */
  private def readBack(table: Table, stored: String => String = identity): Table = {
    val mapping = table.indexMappings.deepCopy()
    def restore(columns: JsonNode): Unit = {
      val column = columns.elements()
      while (column.hasNext) {
        val meta = column.next()
        meta.path("script") match {
          case script: ObjectNode =>
            script.put("painless", stored(script.path("painless").asText()))
          case _ =>
        }
        restore(meta.path("multi_fields"))
      }
    }
    restore(mapping.path("_meta").path("columns"))
    val mappings = mapper.createObjectNode()
    mappings.set[JsonNode]("mappings", mapping)
    val settings = mapper.createObjectNode()
    settings.set[JsonNode]("settings", table.indexSettings)
    Index(name = table.name, mappings = mappings, settings = settings).schema
  }

  private def update(sql: String): Update = Parser(sql) match {
    case Right(u: Update) => u
    case other            => fail(s"[$sql] expected an Update, got $other")
  }

  private def computed(table: Table, written: String*): Seq[String] =
    table.computedFrom(written).map(_.path)

  /** `check` over the table the DDL declares, and over the one read back from Elasticsearch. */
  private def both(sql: String)(check: Table => Unit): Unit = {
    val declared = created(sql)
    withClue("declared: ")(check(declared))
    withClue("read back: ")(check(readBack(declared)))
  }

  private val ddl =
    "CREATE TABLE t (id INT, n INT, k KEYWORD, n2 INT SCRIPT AS (n * 2), " +
    "a3 INT SCRIPT AS (n2 + 1), u KEYWORD SCRIPT AS (UPPER(k)))"

  behavior of "the computed columns a write changes"

  it should "be those that read a written column, directly or through another one, in order" in {
    both(ddl) { t =>
      // `a3` comes first in a table read back, whose columns are in name order
      computed(t, "n") shouldBe Seq("n2", "a3")
      computed(t, "k") shouldBe Seq("u")
      computed(t, "n", "k").toSet shouldBe Set("n2", "a3", "u")
      computed(t, "id") shouldBe empty
      computed(t) shouldBe empty
    }
  }

  it should "leave out a column the write gives, and keep those that read it" in {
    both(ddl) { t =>
      computed(t, "n", "n2") shouldBe Seq("a3")
      computed(t, "n2") shouldBe Seq("a3")
      computed(t, "n", "n2", "a3") shouldBe empty
    }
  }

  it should "hold a column the write gives when its value does not stand, as an INSERT computes it" in {
    both(ddl) { t =>
      def upserted(written: String*): Seq[String] =
        t.computedFrom(written, keepsGiven = false).map(_.path)
      upserted("n2") shouldBe Seq("n2", "a3")
      upserted("a3") shouldBe Seq("a3")
      upserted("id", "u") shouldBe Seq("u")
      upserted("id") shouldBe empty
    }
  }

  it should "stop at a column the write cannot compute" in {
    both(ddl) { t =>
      t.computedFrom(Seq("n"), computes = _.name != "n2") shouldBe empty
      t.computedFrom(Seq("n", "k"), computes = _.name != "n2").map(_.path) shouldBe Seq("u")
    }
  }

  it should "leave out a column that reads the clock alone, and follow what another reads beside it" in {
    both(
      "CREATE TABLE t (id INT, d DATE, seen TIMESTAMP SCRIPT AS (CURRENT_TIMESTAMP), " +
      "age INT SCRIPT AS (YEAR(CURRENT_DATE) - YEAR(d)), older INT SCRIPT AS (age + 1), " +
      "s STRUCT FIELDS (k KEYWORD, made TIMESTAMP SCRIPT AS (CURRENT_TIMESTAMP)))"
    ) { t =>
      computed(t, "id") shouldBe empty
      computed(t, "s.k") shouldBe empty
      computed(t, "d") shouldBe Seq("age", "older")
      // the write replaces the object that holds it
      computed(t, "s") shouldBe Seq("s.made")
    }
  }

  it should "follow a STRUCT's fields, its computed one included, and a path of any depth" in {
    both(
      "CREATE TABLE t (addr STRUCT FIELDS (city KEYWORD, zip KEYWORD, " +
      "a KEYWORD SCRIPT AS (UPPER(addr.city))), label KEYWORD SCRIPT AS (CONCAT(addr.a, '!')), " +
      "z KEYWORD SCRIPT AS (UPPER(addr.zip)), " +
      "geo STRUCT FIELDS (p STRUCT FIELDS (lat INT, lon INT)), lat2 INT SCRIPT AS (geo.p.lat * 2))"
    ) { t =>
      computed(t, "addr.city") shouldBe Seq("addr.a", "label")
      computed(t, "addr.zip") shouldBe Seq("z")
      // the whole object: each field of it takes a new value
      computed(t, "addr").toSet shouldBe Set("addr.a", "label", "z")
      computed(t, "geo.p.lat") shouldBe Seq("lat2")
      computed(t, "geo.p.lon") shouldBe empty
      computed(t, "geo") shouldBe Seq("lat2")
      // a name that begins as another one is not a part of it
      computed(t, "add") shouldBe empty
    }
  }

  it should "compute a column that reads itself from a value given, and never from its own" in {
    both(
      "CREATE TABLE t (email KEYWORD SCRIPT AS (LOWER(email)), up KEYWORD SCRIPT AS (UPPER(email)), " +
      "n INT, x INT SCRIPT AS (y + n), y INT SCRIPT AS (x + n), z INT SCRIPT AS (x + n), " +
      "o KEYWORD, c KEYWORD SCRIPT AS (CONCAT(c, o)))"
    ) { t =>
      computed(t, "email") shouldBe Seq("email", "up")
      computed(t, "c", "o") shouldBe Seq("c")
      computed(t, "o") shouldBe empty
      // two columns that read each other: each one's old value is an operand
      computed(t, "n") shouldBe Seq("z")
    }
  }

  it should "leave out a STORED column, one it cannot read and one whose operand is not a column" in {
    both(
      "CREATE TABLE t (n INT, c INT SCRIPT AS (n * 2) STORED, d INT SCRIPT AS (n * 3))"
    )(t => computed(t, "n") shouldBe Seq("d"))

    val loaded = readBack(created(ddl))
    val unparseable = loaded.copy(columns = loaded.columns.map { c =>
      if (c.name == "n2") c.copy(script = c.script.map(_.copy(script = "### no expression ###")))
      else c
    })
    computed(unparseable, "n") shouldBe empty
    // what it holds is still read
    computed(unparseable, "n2") shouldBe Seq("a3")

    val view = loaded.copy(
      columns = loaded.columns.filterNot(_.name == "n2"),
      tableType = TableType.MaterializedView
    )
    computed(view, "n") shouldBe empty
  }

  behavior of "the pipeline of an UPDATE"

  private def processors(pipeline: IngestPipeline): Seq[(String, String)] =
    pipeline.processors.map(p => p.processorType.name -> ScriptTarget.columnOf(p))

  private def sources(pipeline: IngestPipeline): Map[String, String] =
    pipeline.processors
      .flatMap(p => ScriptTarget.sourceOf(p).map(ScriptTarget.columnOf(p) -> _))
      .toMap

  /** `pipeline` as Elasticsearch returns it. */
  private def returned(
    pipeline: IngestPipeline,
    changed: String => String = identity
  ): IngestPipeline =
    IngestPipeline.verbatim(pipeline.name, changed(pipeline.json), IngestPipelineType.Default)

  /** The pipeline of the UPDATE `sql` over `t`, whose rows are inserted through its own, and what
    * it leaves.
    */
  private def computing(
    sql: String,
    t: Table,
    changed: String => String = identity
  ): (IngestPipeline, Seq[String]) =
    update(sql).computingPipelineFor(t, Seq(returned(t.defaultPipeline, changed)))

  it should "hold the SET, then each old value's removal and its script, in order" in {
    both(ddl) { t =>
      val (pipeline, left) = computing("UPDATE t SET n = 50 WHERE id = 1", t)
      processors(pipeline) shouldBe Seq(
        "set"    -> "n",
        "remove" -> "n2",
        "script" -> "n2",
        "remove" -> "a3",
        "script" -> "a3"
      )
      left shouldBe empty
      // the very scripts the table's own pipeline runs
      sources(pipeline) shouldBe sources(t.defaultPipeline).filter(_._1 != "u")
      pipeline.processors(1).json shouldBe
      """{"remove":{"description":"REMOVE n2","field":"n2","ignore_failure":true,"ignore_missing":true}}"""
    }
  }

  it should "compute after every SET, whose expressions read the stored row" in {
    both(ddl) { t =>
      processors(computing("UPDATE t SET id = n2, n = n + 1", t)._1).take(3) shouldBe
      Seq("script" -> "id", "script" -> "n", "remove" -> "n2")
    }
  }

  it should "compute a column that reads itself over the value the SET gives" in {
    both(
      "CREATE TABLE t (email KEYWORD SCRIPT AS (LOWER(email)), up KEYWORD SCRIPT AS (UPPER(email)))"
    ) { t =>
      // no removal: the value given is the operand
      processors(computing("UPDATE t SET email = 'A@B'", t)._1) shouldBe
      Seq("set" -> "email", "script" -> "email", "remove" -> "up", "script" -> "up")
    }
  }

  it should "give the readers of a column that reads itself the value an INSERT gives them" in {
    // the columns, and the order the pipeline of the table computes them in: a table read back has
    // them in the order of their names, which is the other one in both
    Seq(
      "raw KEYWORD SCRIPT AS (email), email KEYWORD SCRIPT AS (LOWER(email))" ->
      Seq("raw", "email"),
      "email KEYWORD SCRIPT AS (LOWER(email)), a_raw KEYWORD SCRIPT AS (email)" ->
      Seq("email", "a_raw")
    ).foreach { case (columns, expected) =>
      val declared = created(s"CREATE TABLE t ($columns)")
      Seq(declared, readBack(declared)).foreach { t =>
        withClue(s"[$columns] ") {
          val (pipeline, left) = update("UPDATE t SET email = 'A@B'")
            .computingPipelineFor(t, Seq(returned(declared.defaultPipeline)))
          processors(pipeline).filter(_._1 == "script").map(_._2) shouldBe expected
          left shouldBe empty
        }
      }
    }
  }

  it should "compute the column that reads such a column, and another that reads it" in {
    val email = "email KEYWORD SCRIPT AS (LOWER(email))"
    val host = "host INT SCRIPT AS (LENGTH(email))"
    val contact = "contact KEYWORD SCRIPT AS (CONCAT(email, host))"
    Seq(s"$email, $host, $contact", s"$contact, $email, $host").foreach { columns =>
      val declared = created(s"CREATE TABLE t ($columns)")
      // the pipeline of this version, and the one 0.26.0 stored: in the order of the columns
      val stored =
        declared.defaultPipeline.copy(processors = declared.columns.flatMap(_.processors))
      for {
        t    <- Seq(declared, readBack(declared))
        live <- Seq(declared.defaultPipeline, stored)
      } withClue(s"[$columns] ") {
        computed(t, "email") shouldBe Seq("email", "host", "contact")
        val (pipeline, left) =
          update("UPDATE t SET email = 'X@Y'").computingPipelineFor(t, Seq(returned(live)))
        processors(pipeline) shouldBe Seq(
          "set"    -> "email",
          "script" -> "email",
          "remove" -> "host",
          "script" -> "host",
          "remove" -> "contact",
          "script" -> "contact"
        )
        left shouldBe empty
      }
    }
  }

  it should "name the columns that read each other, which it leaves" in {
    both(
      "CREATE TABLE t (n INT, x INT SCRIPT AS (y + n), y INT SCRIPT AS (x + n), z INT SCRIPT AS (x + n))"
    ) { t =>
      val (pipeline, left) = computing("UPDATE t SET n = 50", t)
      processors(pipeline) shouldBe Seq("set" -> "n", "remove" -> "z", "script" -> "z")
      left shouldBe Seq("'x' (it and 'y' read each other)", "'y' (it and 'x' read each other)")
      computing("UPDATE t SET z = 50", t)._2 shouldBe empty
    }
  }

  it should "read the pipeline to know whether two columns read each other" in {
    // `r` is computed from the value given, then `c` from both. Read back, `c` comes first, and
    // would be computed from `r`, itself computed from it
    val declared = created(
      "CREATE TABLE t (n INT, r KEYWORD SCRIPT AS (UPPER(c)), c KEYWORD SCRIPT AS (CONCAT(c, r)))"
    ).setDefaultPipelineName("p")
    val loaded = readBack(declared)
    computed(loaded, "c") shouldBe empty
    loaded.pipelinesFor(Seq("c")) shouldBe Seq("p")
    loaded.pipelinesFor(Seq("n")) shouldBe empty
    val (pipeline, left) =
      update("UPDATE t SET c = 'x'")
        .computingPipelineFor(loaded, Seq(returned(declared.defaultPipeline)))
    processors(pipeline) shouldBe
    Seq("set" -> "c", "remove" -> "r", "script" -> "r", "script" -> "c")
    left shouldBe empty
  }

  it should "compute over the value given when it does not stand, as an upsert asks" in {
    both(ddl) { t =>
      val assigned = update("UPDATE t SET n2 = 99, k = 'x'").customPipeline.processors
      def run(keepsGiven: Boolean): Seq[(String, String)] = {
        val (processors, left) =
          t.recomputing(assigned, Seq(returned(t.defaultPipeline)), keepsGiven)
        left shouldBe empty
        processors.map(p => p.processorType.name -> ScriptTarget.columnOf(p))
      }
      val sets = Seq("set" -> "n2", "set" -> "k")
      val readers = Seq("remove" -> "a3", "script" -> "a3", "remove" -> "u", "script" -> "u")
      run(keepsGiven = true) shouldBe sets ++ readers
      // what an INSERT of the same values stores: 99 does not stand
      run(keepsGiven = false) shouldBe sets ++ Seq("remove" -> "n2", "script" -> "n2") ++ readers
    }
  }

  it should "run what the live pipeline holds, whatever was changed in it" in {
    both(ddl) { t =>
      val (pipeline, left) = computing(
        "UPDATE t SET n = 50",
        t,
        _.replace("(param1 * 2)", "(param1 * 3)")
          .replace("\"ignore_failure\":true", "\"ignore_failure\":false")
      )
      left shouldBe empty
      sources(pipeline)("n2") should include("(param1 * 3)")
      pipeline.processors.filter(_.processorType.name == "script").map(_.ignoreFailure) shouldBe
      Seq(false, false)
    }
  }

  it should "leave a column the live pipeline no longer computes, and those that read it" in {
    both(ddl) { t =>
      def without(json: String): String = {
        val node = mapper.readTree(json)
        val stored = node.path("processors").elements()
        while (stored.hasNext)
          if (stored.next().path("script").path("source").asText().contains("ctx.n2 = "))
            stored.remove()
        mapper.writeValueAsString(node)
      }
      val (pipeline, left) = computing("UPDATE t SET n = 50, k = 'x'", t, without)
      processors(pipeline) shouldBe
      Seq("set" -> "n", "set" -> "k", "remove" -> "u", "script" -> "u")
      left shouldBe Seq("'n2' (no ingest script of 't' computes it)")
    }
  }

  it should "leave the computed columns when no live pipeline can be read" in {
    both(ddl) { t =>
      val u = update("UPDATE t SET n = 50")
      val (pipeline, left) = u.computingPipelineFor(t, Nil)
      (pipeline eq u.customPipeline) shouldBe true
      left shouldBe Seq("n2", "a3").map(c => s"'$c' (no ingest pipeline of 't' can be read)")
    }
  }

  /** How many times each script of `pipeline` leaves the text of the date it wrote. */
  private def texts(pipeline: IngestPipeline): Map[String, Int] =
    sources(pipeline).map { case (column, source) =>
      column -> (source.split("instanceof ZonedDateTime", -1).length - 1)
    }

  it should "leave the text of a date a computed column reads, whether the SET or a script made it" in {
    both(
      "CREATE TABLE t (id INT, d DATE, m DATE SCRIPT AS (DATE_TRUNC(d, MONTH)), " +
      "y INT SCRIPT AS (YEAR(m)), s STRUCT FIELDS (d DATE, y INT SCRIPT AS (YEAR(s.d))), e DATE)"
    ) { t =>
      Seq(
        "UPDATE t SET d = DATE_ADD(d, INTERVAL 1 DAY)",
        "UPDATE t SET d = CURRENT_TIMESTAMP",
        // a day without a zone
        "UPDATE t SET d = CAST('2026-01-01' AS DATE)"
      ).foreach { sql =>
        withClue(s"[$sql] ")(
          texts(computing(sql, t)._1) shouldBe Map("d" -> 1, "m" -> 1, "y" -> 0)
        )
      }
      texts(computing("UPDATE t SET s.d = DATE_ADD(s.d, INTERVAL 1 DAY)", t)._1) shouldBe
      Map("s.d" -> 1, "s.y" -> 0)
      // a text, or a date no computed column reads: the script of the SET keeps its bytes
      texts(computing("UPDATE t SET d = '2025-12-31'", t)._1) shouldBe Map("m" -> 1, "y" -> 0)
      val unread = update("UPDATE t SET e = DATE_ADD(d, INTERVAL 1 DAY)")
      (unread.computingPipelineFor(t, Nil)._1 eq unread.customPipeline) shouldBe true
    }
  }

  it should "leave that text in a pipeline stored without it" in {
    val t = readBack(
      created(
        "CREATE TABLE t (d DATE, m DATE SCRIPT AS (DATE_TRUNC(d, MONTH)), y INT SCRIPT AS (YEAR(m)))"
      )
    )
    // as 0.26.0 stored it: each column's own script
    val stored = t.defaultPipeline.copy(processors = t.columns.flatMap(_.processors))
    texts(stored) shouldBe Map("m" -> 0, "y" -> 0)
    texts(
      update("UPDATE t SET d = '2025-12-31'").computingPipelineFor(t, Seq(returned(stored)))._1
    ) shouldBe Map("m" -> 1, "y" -> 0)
  }

  it should "be the one of the SET alone when it changes no computed column" in {
    both(ddl) { t =>
      Seq("UPDATE t SET id = 2", "UPDATE t SET id = id + 1 WHERE n = 1").foreach { sql =>
        val u = update(sql)
        withClue(s"[$sql] ") {
          (u.computingPipelineFor(t, Nil)._1 eq u.customPipeline) shouldBe true
        }
      }
    }
    both("CREATE TABLE t (id INT, n INT, k KEYWORD DEFAULT 'none', s STRUCT FIELDS (a INT))") { t =>
      Seq(
        "UPDATE t SET n = 9",
        "UPDATE t SET n = n + 1, k = 'x' WHERE id = 1",
        "UPDATE t SET s.a = 3"
      ).foreach { sql =>
        val u = update(sql)
        withClue(s"[$sql] ") {
          (u.computingPipelineFor(t, Nil)._1 eq u.customPipeline) shouldBe true
        }
      }
      // a text is cast to its column's type: another pipeline, of the same processors
      processors(update("UPDATE t SET k = UPPER(k)").customPipelineFor(t)) shouldBe
      Seq("script" -> "k")
    }
    // 0.26.0's bytes
    update("UPDATE t SET n = 9, k = 'x'").customPipeline.processors.map(_.json) shouldBe Seq(
      """{"set":{"description":"n SET VALUE 9","field":"n","ignore_failure":true,"value":9}}""",
      """{"set":{"description":"k SET VALUE 'x'","field":"k","ignore_failure":true,"value":"x"}}"""
    )
  }

  it should "remove a column set to NULL" in {
    // a `set` processor without a value is refused by Elasticsearch
    update("UPDATE t SET n = NULL").customPipeline.processors.map(_.json) shouldBe Seq(
      """{"remove":{"description":"REMOVE n","field":"n","ignore_failure":true,"ignore_missing":true}}"""
    )
  }

  it should "give a computed column its own DEFAULT where the script gives no value" in {
    both("CREATE TABLE t (k KEYWORD, u KEYWORD SCRIPT AS (UPPER(k)) DEFAULT 'none')") { t =>
      val (pipeline, _) = computing("UPDATE t SET k = 'x'", t)
      processors(pipeline) shouldBe
      Seq("set" -> "k", "remove" -> "u", "script" -> "u", "set" -> "u")
      // as the table's pipeline sets it, its condition included
      pipeline.processors.last.properties.get("if") shouldBe Some("ctx.u == null")
    }
  }

  behavior of "a computed field read back from Elasticsearch"

  private def source(t: Table, path: String): String =
    t.find(path).flatMap(_.script).map(_.source).getOrElse(fail(s"no script for $path"))

  it should "keep its script, whatever the names it reads begin with" in {
    val declared = created(
      "CREATE TABLE t (addr STRUCT FIELDS (city KEYWORD, a KEYWORD SCRIPT AS (UPPER(addr.city))), " +
      "year_of INT, meta STRUCT FIELDS (y INT SCRIPT AS (year_of + 1)))"
    )
    val loaded = readBack(declared)
    Seq("addr.a", "meta.y").foreach { path =>
      withClue(s"$path: ")(source(loaded, path) shouldBe source(declared, path))
    }
  }

  it should "be computed by its own script where an earlier version stored it displaced" in {
    // (the table, the SET, the column, what its Painless was stored as)
    val population: Seq[(String, String, String, String => String)] = Seq(
      // an ALTER TABLE wrote the path twice ...
      (
        "CREATE TABLE t (addr STRUCT FIELDS (city KEYWORD, a KEYWORD SCRIPT AS (UPPER(addr.city))))",
        "addr.city = 'lyon'",
        "addr.a",
        _.replace("ctx.a", "ctx.addr.a")
      ),
      // ... or renamed the column the script reads
      (
        "CREATE TABLE t (year_of INT, meta STRUCT FIELDS (y INT SCRIPT AS (year_of + 1)))",
        "year_of = 2024",
        "meta.y",
        _.replace("ctx.y", "ctx.meta.y")
      ),
      // ... in the Painless of the version that wrote it, which is not today's
      (
        "CREATE TABLE t (y_date DATE, s STRUCT FIELDS (y INT SCRIPT AS (YEAR(y_date))))",
        "y_date = '2026-01-01'",
        "s.y",
        _ => " ctx.s.y = ZonedDateTime.parse(ctx.s.y_date).getYear()"
      ),
      // and a field three levels deep was written at its last two names
      (
        "CREATE TABLE t (n INT, x STRUCT FIELDS (y STRUCT FIELDS (z INT SCRIPT AS (n * 2) DEFAULT 7)))",
        "n = 5",
        "x.y.z",
        _.replace("ctx.x.y.z", "ctx.y.z")
      )
    )
    population.foreach { case (ddl, set, column, stored) =>
      withClue(s"$column: ") {
        val declared = created(ddl)
        val loaded = readBack(declared, stored)
        source(loaded, column) should not be source(declared, column)
        // the pipeline holds the same script
        val (pipeline, left) = computing(s"UPDATE t SET $set", loaded)
        left shouldBe empty
        sources(pipeline) shouldBe Map(column -> source(declared, column))
      }
    }
    // the DEFAULT was stored beside it: it follows the script to its place, over no value
    val (ddl, set, _, stored) = population.last
    computing(s"UPDATE t SET $set", readBack(created(ddl), stored))._1.processors.last match {
      case default: SetProcessor =>
        default.column shouldBe "x.y.z"
        default.properties.get("override") shouldBe Some(false)
      case other => fail(s"$other")
    }
  }

  behavior of "a column the indices of an alias or a pattern compute"

  private def member(ddl: String): Table =
    readBack(created(ddl).setDefaultPipelineName("series"))

  private def merged(members: Table*): Table =
    mergedSchema("m", members.zipWithIndex.map { case (t, i) => s"m$i" -> t })._1

  private val twice = "CREATE TABLE a (n INT, c INT SCRIPT AS (n * 2))"

  it should "be computed again when they compute it alike" in {
    val series = merged(member(twice), member(twice))
    computed(series, "n") shouldBe Seq("c")
    series.insertPipelines shouldBe Seq("series")
    // another version wrote the Painless of one of them
    val other = member(twice)
    val rewritten = other.copy(columns =
      other.columns.map(c => c.copy(script = c.script.map(s => s.copy(source = s.source + " "))))
    )
    computed(merged(member(twice), rewritten), "n") shouldBe Seq("c")
  }

  it should "be left as it is, and named, when they do not" in {
    val population: Seq[(String, String)] = Seq(
      "another expression" -> "CREATE TABLE b (n INT, c INT SCRIPT AS (n * 3))",
      "no expression"      -> "CREATE TABLE b (n INT, c INT)",
      "no such column"     -> "CREATE TABLE b (n INT)",
      "STORED"             -> "CREATE TABLE b (n INT, c INT SCRIPT AS (n * 2) STORED)"
    )
    val u = update("UPDATE m SET n = 5")
    population.foreach { case (label, ddl) =>
      Seq(merged(member(twice), member(ddl)), merged(member(ddl), member(twice))).foreach { m =>
        withClue(s"$label: ") {
          computed(m, "n") shouldBe empty
          val (pipeline, left) = u.computingPipelineFor(m, Nil)
          (pipeline eq u.customPipeline) shouldBe true
          left shouldBe Seq(
            "'c' (the indices of 'm' do not compute it alike: update each of them by its own name)"
          )
          // a SET of another column, or of `c` itself, has nothing to say of it
          update("UPDATE m SET c = 1").computingPipelineFor(m, Nil)._2 shouldBe empty
        }
      }
    }
    // one text over operands of two types is two computations
    val zips = merged(
      member("CREATE TABLE a (zip KEYWORD, c BIGINT SCRIPT AS (CAST(zip AS BIGINT)))"),
      member("CREATE TABLE b (zip INT, c BIGINT SCRIPT AS (CAST(zip AS BIGINT)))")
    )
    computed(zips, "zip") shouldBe empty
  }

  it should "be left as it is when their pipelines differ" in {
    val m = merged(member(twice), member(twice).setDefaultPipelineName("other"))
    m.insertPipelines shouldBe Seq("series", "other")
    val stored = member(twice).defaultPipeline
    val u = update("UPDATE m SET n = 5")
    val same = u.computingPipelineFor(m, Seq(returned(stored), returned(stored)))
    processors(same._1) shouldBe Seq("set" -> "n", "remove" -> "c", "script" -> "c")
    same._2 shouldBe empty
    val changed = returned(stored, _.replace("(param1 * 2)", "(param1 * 3)"))
    val (pipeline, left) = u.computingPipelineFor(m, Seq(returned(stored), changed))
    processors(pipeline) shouldBe Seq("set" -> "n")
    left.map(_.take(3)) shouldBe Seq("'c'")
  }

  it should "be left as it is when one of them computes it from the value given, and one does not" in {
    val raw = "raw KEYWORD SCRIPT AS (email)"
    val email = "email KEYWORD SCRIPT AS (LOWER(email))"
    val before = created(s"CREATE TABLE a ($raw, $email)").setDefaultPipelineName("before")
    val after = created(s"CREATE TABLE b ($email, $raw)").setDefaultPipelineName("after")
    val m = merged(readBack(before), readBack(after))
    val (pipeline, left) = update("UPDATE m SET email = 'A@B'")
      .computingPipelineFor(
        m,
        Seq(returned(before.defaultPipeline), returned(after.defaultPipeline))
      )
    processors(pipeline) shouldBe Seq("set" -> "email", "script" -> "email")
    left.map(_.take(5)) shouldBe Seq("'raw'")
  }

  it should "keep its script in the schema a query reads, and write nothing of this" in {
    val m = merged(member(twice), member("CREATE TABLE b (n INT, c INT SCRIPT AS (n * 3))"))
    m.find("c").flatMap(_.script).map(_.script) shouldBe Some("n * 2")
    m.sql should not include MergedKey
    m.indexMappings.toString should not include MergedKey
  }
}
