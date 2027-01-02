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
import app.softnetwork.elastic.sql.query.{AlterTable, CreateTable}
import com.fasterxml.jackson.databind.JsonNode
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.jdk.CollectionConverters._

/** The pipeline that computes the columns of a table when a row is inserted
  * ([[Table.defaultPipeline]]): the order of its processors, the dates its scripts read of each
  * other, the path of a field at any depth -- and the bytes of every table that needs none of it.
  *
  * What 0.26.0 stored was read from Elasticsearch 8.18.3.
  */
class ComputedColumnPipelineSpec extends AnyFlatSpec with Matchers {

  private def created(sql: String): Table = Parser(sql) match {
    case Right(ct: CreateTable) => ct.schema
    case other                  => fail(s"[$sql] expected a CreateTable, got $other")
  }

  /** `table` as a client reads it back from its index: its columns in name order. */
  private def readBack(table: Table): Table = {
    val mappings = mapper.createObjectNode()
    mappings.set[JsonNode]("mappings", table.indexMappings)
    val settings = mapper.createObjectNode()
    settings.set[JsonNode]("settings", table.indexSettings)
    Index(name = table.name, mappings = mappings, settings = settings).schema
  }

  private def altered(table: Table, sql: String): Table = Parser(sql) match {
    case Right(at: AlterTable) => table.merge(at.statements)
    case other                 => fail(s"[$sql] expected an AlterTable, got $other")
  }

  /** The processors of `t` in their order, but the one that writes `<t>_id`, the key of a table
    * that declares none.
    */
  private def order(t: Table): Seq[String] =
    t.defaultPipeline.processors
      .filterNot(ScriptTarget.columnOf(_) == s"${t.name}_id")
      .map(p => s"${p.processorType.name} ${ScriptTarget.columnOf(p)}")

  private def source(t: Table, path: String): String =
    t.defaultPipeline.processors
      .filter(ScriptTarget.columnOf(_) == path)
      .flatMap(ScriptTarget.sourceOf)
      .headOption
      .getOrElse(fail(s"no script for $path"))

  /** The pipeline of `t` with the processors of each column in the order of the columns. */
  private def asDeclared(t: Table): String =
    t.defaultPipeline
      .copy(processors =
        t.columns.flatMap(_.processors) ++
        t.defaultPipeline.processors.filter(_.column == "_id")
      )
      .json

  private val leavesText = "instanceof ZonedDateTime"

  behavior of "a table whose computed columns need no other order"

  it should "keep its pipeline to the byte" in {
    Seq(
      "CREATE TABLE t (id INT, n INT, n2 INT SCRIPT AS (n * 2), n3 INT SCRIPT AS (n2 + 1), PRIMARY KEY (id))",
      // an order that is right, whatever it is
      "CREATE TABLE t (k KEYWORD, n2 INT SCRIPT AS (n * 2), u KEYWORD SCRIPT AS (UPPER(k)), " +
      "n INT, n3 INT SCRIPT AS (n2 + 1), v KEYWORD SCRIPT AS (LOWER(u)))",
      "CREATE TABLE t (n INT DEFAULT 5, a INT SCRIPT AS (n * 2) DEFAULT 1, k KEYWORD DEFAULT 'x')",
      "CREATE TABLE t (addr STRUCT FIELDS (city KEYWORD DEFAULT 'paris', " +
      "a KEYWORD SCRIPT AS (UPPER(addr.city))), b KEYWORD SCRIPT AS (LOWER(addr.a)))",
      // columns that read each other, or themselves
      "CREATE TABLE t (n INT, x INT SCRIPT AS (y + n), y INT SCRIPT AS (x + n))",
      "CREATE TABLE t (email KEYWORD SCRIPT AS (LOWER(email)), up KEYWORD SCRIPT AS (UPPER(email)))",
      // a date no script reads, and dates that are read as they were written
      "CREATE TABLE t (d DATE, m DATE SCRIPT AS (DATE_TRUNC(d, MONTH)), y INT SCRIPT AS (YEAR(d)))",
      "CREATE TABLE t (d DATE, c DATE SCRIPT AS (d), y INT SCRIPT AS (YEAR(c)))",
      "CREATE TABLE t (n INT, k KEYWORD DEFAULT 'a')"
    ).foreach { sql =>
      withClue(s"[$sql] ") {
        val t = created(sql)
        t.defaultPipeline.json shouldBe asDeclared(t)
      }
    }
  }

  it should "send the scripts 0.26.0 sent" in {
    val scripts = created(
      "CREATE TABLE a2 (id INT, n INT, n2 INT SCRIPT AS (n * 2), n3 INT SCRIPT AS (n2 + 1), PRIMARY KEY (id))"
    ).defaultPipeline.node.path("processors").elements().asScala.take(2).toList
    scripts shouldBe List(
      """{"script":{"description":"n2 INT SCRIPT AS (n * 2)","ignore_failure":true,"lang":"painless",""" +
      """"source":"def param1 = ctx.n; ctx.n2 = (param1 == null) ? null : (param1 * 2)"}}""",
      """{"script":{"description":"n3 INT SCRIPT AS (n2 + 1)","ignore_failure":true,"lang":"painless",""" +
      """"source":"def param1 = ctx.n2; ctx.n3 = (param1 == null) ? null : (param1 + 1)"}}"""
    ).map(mapper.readTree(_))
  }

  behavior of "a computed column declared before the one it reads"

  it should "be computed after it, and stay declared where it is" in {
    val t = created(
      "CREATE TABLE a (id INT, n INT, n3 INT SCRIPT AS (n2 + 1), n2 INT SCRIPT AS (n * 2), PRIMARY KEY (id))"
    )
    // 0.26.0: n3, then n2
    order(t) shouldBe Seq("script n2", "script n3", "set _id")
    val names = Seq("id", "n", "n3", "n2")
    t.columns.map(_.name) shouldBe names
    t.describe.map(_("Field")) shouldBe names
    val mapping = t.indexMappings
    mapping.path("properties").fieldNames().asScala.toSeq shouldBe names
    mapping.path("_meta").path("columns").fieldNames().asScala.toSeq shouldBe names
    t.sql should include("n3 INT SCRIPT AS (n2 + 1),\n\tn2 INT SCRIPT AS (n * 2)")
  }

  it should "follow a chain, and move no column that reads none of it" in {
    order(
      created(
        "CREATE TABLE t (a INT SCRIPT AS (b + 1), k KEYWORD, u KEYWORD SCRIPT AS (UPPER(k)), " +
        "b INT SCRIPT AS (c + 1), c INT SCRIPT AS (n + 1), n INT)"
      )
    ) shouldBe Seq("script c", "script b", "script a", "script u")
    order(
      created(
        "CREATE TABLE t (b KEYWORD SCRIPT AS (LOWER(addr.a)), " +
        "addr STRUCT FIELDS (a KEYWORD SCRIPT AS (UPPER(addr.city)), city KEYWORD))"
      )
    ) shouldBe Seq("script addr.a", "script b")
  }

  it should "read the DEFAULT of a column declared after it" in {
    order(created("CREATE TABLE t (a INT SCRIPT AS (n * 2), k KEYWORD, n INT DEFAULT 5)")) shouldBe
    Seq("set n", "script a")
  }

  it should "be computed after it in a pipeline an ALTER writes" in {
    // read back in name order, `a3` comes before the column it reads
    val loaded = readBack(
      created("CREATE TABLE t (n INT, n2 INT SCRIPT AS (n * 2), a3 INT SCRIPT AS (n2 + 1))")
    )
    loaded.columns.map(_.name) shouldBe Seq("a3", "n", "n2", "t_id")
    order(altered(loaded, "ALTER TABLE t ADD COLUMN b INT SCRIPT AS (a3 + 1)")) shouldBe
    Seq("script n2", "script a3", "script b")
  }

  it should "stay where it is in a view, whose script reads the column of its source" in {
    val t = created(
      "CREATE TABLE v (total INT SCRIPT AS (price * 2), price INT SCRIPT AS (cost + 1), cost INT)"
    )
    order(t) shouldBe Seq("script price", "script total")
    order(t.copy(tableType = TableType.MaterializedView)) shouldBe
    Seq("script total", "script price")
  }

  behavior of "a computed column that reads a column that reads itself"

  it should "keep the side of it where it is declared" in {
    // DuckDB refuses a generated column that reads itself: 0.26.0's answer stands, `raw` holds the
    // value given, and `low` the computed one
    val email = "email KEYWORD SCRIPT AS (LOWER(email))"
    Seq(
      s"raw KEYWORD SCRIPT AS (email), $email, low KEYWORD SCRIPT AS (email)" ->
      Seq("script raw", "script email", "script low"),
      // nor does a third column move it: `x` waits for `z`, which reads the computed one
      s"x INT SCRIPT AS (z + 1), raw KEYWORD SCRIPT AS (email), $email, z INT SCRIPT AS (LENGTH(email))" ->
      Seq("script raw", "script email", "script z", "script x")
    ).foreach { case (columns, expected) =>
      withClue(s"[$columns] ")(order(created(s"CREATE TABLE u ($columns)")) shouldBe expected)
    }
  }

  it should "come after it when it also follows it through a third column" in {
    // `contact` cannot take the value given: `host`, which it reads too, takes the computed one.
    // 0.26.0 computed `contact` before `host` in the second table
    val email = "email KEYWORD SCRIPT AS (LOWER(email))"
    val host = "host INT SCRIPT AS (LENGTH(email))"
    val contact = "contact KEYWORD SCRIPT AS (CONCAT(email, host))"
    Seq(s"$email, $host, $contact", s"$contact, $email, $host").foreach { columns =>
      val declared = created(s"CREATE TABLE u ($columns)")
      // read back, `contact` comes first
      Seq(declared, readBack(declared)).foreach { t =>
        withClue(s"[${t.columns.map(_.name)}] ")(
          order(t) shouldBe Seq("script email", "script host", "script contact")
        )
      }
    }
  }

  behavior of "a computed date another script reads"

  private val dates =
    "CREATE TABLE b (id INT, d DATE, m DATE SCRIPT AS (DATE_TRUNC(d, MONTH)), y INT SCRIPT AS (YEAR(m)), PRIMARY KEY (id))"

  it should "be left as the text Elasticsearch stores, in the pipeline alone" in {
    val t = created(dates)
    val declared = t.find("m").flatMap(_.script).map(_.source).getOrElse(fail("no script"))
    // 0.26.0: the script alone, and no `y`
    source(t, "m") shouldBe declared + "; if (ctx.m instanceof ZonedDateTime) " +
    "{ ctx.m = ctx.m.getNano() % 1000000 == 0 ? " +
    """ctx.m.format(DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSSXXX")) : """ +
    "ctx.m.format(DateTimeFormatter.ISO_OFFSET_DATE_TIME); } " +
    "else if (ctx.m instanceof LocalDateTime) { ctx.m = ctx.m.getNano() % 1000000 == 0 ? " +
    """ctx.m.format(DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSS")) : """ +
    "ctx.m.format(DateTimeFormatter.ISO_LOCAL_DATE_TIME); } " +
    "else if (ctx.m instanceof LocalDate) { ctx.m = ctx.m.toString(); }"
    ScriptTarget.of(source(t, "m")) shouldBe Some("m")
    source(t, "y") should not include leavesText
    // the script `_meta` records is the column's, as before
    t.indexMappings
      .path("_meta")
      .path("columns")
      .path("m")
      .path("script")
      .path("painless")
      .asText() shouldBe declared
    declared should not include leavesText
  }

  it should "be left so when a cast of a text makes it, which gives it no zone" in {
    // 0.26.0: no `y`
    Seq("DATE", "DATETIME").foreach { declared =>
      withClue(s"[$declared] ") {
        val t = created(
          s"CREATE TABLE b (k KEYWORD, c $declared SCRIPT AS (CAST(k AS $declared)), " +
          "y INT SCRIPT AS (YEAR(c)))"
        )
        order(t) shouldBe Seq("script c", "script y")
        source(t, "c") should endWith(
          "else if (ctx.c instanceof LocalDate) { ctx.c = ctx.c.toString(); }"
        )
      }
    }
  }

  it should "be left so once, however many scripts read it and however often it is read back" in {
    def times(s: String): Int = s.split(leavesText, -1).length - 1
    val t = created(
      "CREATE TABLE b (y INT SCRIPT AS (YEAR(m)), mo INT SCRIPT AS (MONTH(m)), " +
      "m DATE SCRIPT AS (DATE_TRUNC(d, MONTH)), d DATE)"
    )
    order(t) shouldBe Seq("script m", "script y", "script mo")
    times(source(t, "m")) shouldBe 1
    val stored = t.copy(columns =
      t.columns.map(c =>
        if (c.name == "m")
          c.copy(script = c.script.map(_.copy(source = source(t, "m"), expr = None)))
        else c
      )
    )
    times(source(stored, "m")) shouldBe 1
  }

  it should "keep its script where it says the place of a row, or its reader takes it as it is" in {
    Seq(
      dates.replace("PRIMARY KEY (id)", "PRIMARY KEY (id, m)")                 -> "m",
      s"$dates PARTITION BY m (DAY)"                                           -> "m",
      "CREATE TABLE t (t TIME SCRIPT AS (CURRENT_TIME), u TIME SCRIPT AS (t))" -> "t"
    ).foreach { case (sql, column) =>
      withClue(s"[$sql] ")(source(created(sql), column) should not include leavesText)
    }
  }

  behavior of "a field three levels deep"

  private val deep =
    "CREATE TABLE c (id INT, n INT, x STRUCT FIELDS (y STRUCT FIELDS (" +
    "z INT SCRIPT AS (n * 2), k KEYWORD DEFAULT 'a')), PRIMARY KEY (id))"

  it should "be written at its whole path, by its script and by its DEFAULT" in {
    val t = created(deep)
    // 0.26.0: ctx.y.z and y.k
    source(t, "x.y.z") shouldBe
    "def param1 = ctx.n; ctx.x.y.z = (param1 == null) ? null : (param1 * 2)"
    order(t) shouldBe Seq("script x.y.z", "set x.y.k", "set _id")
    t.defaultPipeline.processors
      .find(_.column == "x.y.k")
      .flatMap(_.properties.get("if")) shouldBe Some("ctx.x?.y?.k == null")
    // what DESCRIBE answers, and the path `_meta` records, did not change
    t.find("x.y.z").map(_.path) shouldBe Some("y.z")
    t.indexMappings
      .at("/_meta/columns/x/multi_fields/y/multi_fields/z/script/column")
      .asText() shouldBe "y.z"
  }

  behavior of "an ALTER of a table an earlier version stored"

  /** `table` as 0.26.0 stored it: `painless` is what it made of each script. */
  private def stored(table: Table, painless: String => String): Table = {
    def back(c: Column): Column =
      c.copy(
        script = c.script.map(s => s.copy(source = painless(s.source), expr = None)),
        multiFields = c.multiFields.map(back)
      )
    readBack(table.copy(columns = table.columns.map(back)).update())
  }

  it should "change the scripts that were displaced, and nothing that needs a reindex" in {
    Seq[(String, String => String, String)](
      (deep, _.replace("ctx.x.y.z", "ctx.y.z"), "x.y.z"),
      (
        "CREATE TABLE c (n INT, addr STRUCT FIELDS (city KEYWORD, a KEYWORD SCRIPT AS (UPPER(addr.city))))",
        _.replace("ctx.a", "ctx.addr.a"),
        "addr.a"
      )
    ).foreach { case (ddl, painless, path) =>
      withClue(s"[$ddl] ") {
        val declared = created(ddl)
        val before = stored(declared, painless)
        val after = altered(before, "ALTER TABLE c ADD COLUMN IF NOT EXISTS n INT")
        source(after, path) shouldBe source(declared, path)
        val diff = before.diff(after)
        diff.columns shouldBe empty
        diff.mappings.map {
          case MappingSet(key, _) => key
          case other              => fail(s"$other")
        } shouldBe Seq(s"_meta.columns.${path.replace(".", ".multi_fields.")}.script.painless")
        diff.safety shouldBe Safe
        // and the pipeline of a table that is not copied keeps what computes them
        val json = before.defaultPipeline.json
        val rewrite = after.rewriting(before, live(before, json), json, copied = false)
        rewrite.diff shouldBe empty
        rewrite.written.processors.map(_.json) shouldBe before.defaultPipeline.processors.map(
          _.json
        )
      }
    }
  }

  it should "change nothing of a table stored as this version stores it" in {
    Seq(
      "CREATE TABLE c (n INT, n2 INT SCRIPT AS (n * 2), a3 INT SCRIPT AS (n2 + 1))",
      dates.replace("TABLE b", "TABLE c").replace("(id INT", "(id INT, n INT"),
      deep
    ).foreach { ddl =>
      withClue(s"[$ddl] ") {
        val before = readBack(created(ddl))
        val after = altered(before, "ALTER TABLE c ADD COLUMN IF NOT EXISTS n INT")
        after.defaultPipeline.json shouldBe before.defaultPipeline.json
        before.diff(after).isEmpty shouldBe true
      }
    }
  }

  /** The default pipeline of `t`, stored as `json`, as an ALTER reads it. */
  private def live(t: Table, json: String): IngestPipeline =
    IngestPipeline(t.defaultPipeline.name, json, Some(IngestPipelineType.Default))

  it should "correct a pipeline that computes a column before the one it reads when it copies the rows" in {
    val wrong =
      created("CREATE TABLE a (n INT, n3 INT SCRIPT AS (n2 + 1), n2 INT SCRIPT AS (n * 2))")
    val right =
      created("CREATE TABLE a (n INT, n2 INT SCRIPT AS (n * 2), n3 INT SCRIPT AS (n2 + 1))")
    val loaded = readBack(wrong)
    def changed(json: String, copied: Boolean): Seq[String] =
      loaded.rewriting(loaded, live(loaded, json), json, copied).diff.map(_.processor.column)
    changed(asDeclared(wrong), copied = true) shouldBe Seq("n3")
    changed(asDeclared(right), copied = true) shouldBe empty
    // no processor is missing in either: a diff of the processors has nothing to say
    live(loaded, asDeclared(wrong)).diff(loaded.defaultPipeline) shouldBe empty
    // in place, neither is written
    changed(asDeclared(wrong), copied = false) shouldBe empty
    changed(asDeclared(right), copied = false) shouldBe empty
  }

  it should "add, change and drop in place what it says, and move nothing" in {
    val ddl =
      "CREATE TABLE t (id INT, n INT, k KEYWORD DEFAULT 'a', n2 INT SCRIPT AS (n * 2), " +
      "a3 INT SCRIPT AS (n2 + 1), PRIMARY KEY (id))"
    val before = readBack(created(ddl))
    val status = """{"set":{"field":"status","value":"active","tag":"by hand"}}"""
    val declared = mapper.readTree(asDeclared(created(ddl))).path("processors").elements().asScala
    val stored = mapper.createObjectNode()
    val processors = stored.putArray("processors")
    declared.foreach(processors.add(_))
    processors.insert(2, mapper.readTree(status))
    def written(json: String, sql: String, t: Table = before): PipelineRewrite =
      altered(t, sql).rewriting(t, live(t, json), json, copied = false)
    def columns(rewrite: PipelineRewrite): Seq[String] =
      rewrite.written.processors.map(ScriptTarget.columnOf)

    val json = mapper.writeValueAsString(stored)
    // the columns are read back in the order of their names, `a3` first
    columns(written(json, "ALTER TABLE t ADD COLUMN IF NOT EXISTS n INT")) shouldBe
    Seq("k", "n2", "status", "a3", "_id")
    val adding = "ALTER TABLE t (ADD COLUMN c INT DEFAULT 3, ADD COLUMN b INT DEFAULT 4)"
    val added = written(json, adding)
    added.diff.map(_.processor.column).toSet shouldBe Set("b", "c")
    columns(added) shouldBe Seq("k", "n2", "status", "a3", "c", "b", "_id")
    added.written.processors(2).json shouldBe status
    // the next ALTER knows the description this one wrote for elasticsql's own
    written(added.written.json, "ALTER TABLE t ADD COLUMN d INT", altered(before, adding)).previous
      .map(_.sql) should contain(added.written.sql)
    columns(written(json, "ALTER TABLE t ALTER COLUMN k DROP DEFAULT")) shouldBe
    Seq("n2", "status", "a3", "_id")
    columns(written(json, "ALTER TABLE t ALTER COLUMN a3 DROP SCRIPT")) shouldBe
    Seq("k", "n2", "status", "_id")
    val changed = written(json, "ALTER TABLE t ALTER COLUMN n2 SET SCRIPT AS (n * 3)")
    columns(changed) shouldBe Seq("k", "n2", "status", "a3", "_id")
    changed.written.processors(1).json should include("param1 * 3")
  }
}
