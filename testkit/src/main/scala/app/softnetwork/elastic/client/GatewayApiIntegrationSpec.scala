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

import app.softnetwork.elastic.client.result.{DdlResult, DmlResult, ElasticSuccess}
import app.softnetwork.elastic.client.spi.ElasticClientSpi
import app.softnetwork.elastic.scalatest.{ElasticContainerSharing, ElasticTestKit}
import app.softnetwork.elastic.sql.{DoubleValue, IdValue}
import app.softnetwork.elastic.sql.`type`.SQLTypes
import app.softnetwork.elastic.sql.health.HealthStatus
import app.softnetwork.elastic.sql.policy.EnrichPolicyTaskStatus
import app.softnetwork.elastic.sql.query.SelectStatement
import app.softnetwork.elastic.sql.schema.mapper
import app.softnetwork.elastic.sql.serialization.JacksonConfig
import com.fasterxml.jackson.databind.node.{ArrayNode, ObjectNode}
import com.typesafe.config.ConfigFactory

import java.time.temporal.ChronoUnit
import java.time.{LocalDate, ZoneOffset}

// ---------------------------------------------------------------------------
// Base test trait — to be mixed with ElasticDockerTestKit
// ---------------------------------------------------------------------------

trait GatewayApiIntegrationSpec extends GatewayIntegrationTestKit with ElasticContainerSharing {
  self: ElasticTestKit =>

  /** Opted out of the shared container: this suite asserts on the WHOLE cluster (no index starting
    * with `.` in `SHOW TABLES LIKE '.%'`, exactly one enrich policy in `SHOW ENRICH POLICIES`) and
    * shares about 25 literal object names with `ReplGatewayIntegrationSpec`, so it keeps a
    * container of its own.
    */
  override def sharedContainer: Boolean = false

  // -------------------------------------------------------------------------
  // SHOW / DESCRIBE TABLE tests
  // -------------------------------------------------------------------------

  behavior of "SHOW / DESCRIBE TABLE"

  it should "return the table schema using SHOW TABLE" in {
    val create =
      """CREATE TABLE IF NOT EXISTS show_users (
        |  id INT NOT NULL,
        |  name VARCHAR FIELDS(
        |    raw KEYWORD
        |  ) OPTIONS (fielddata = true),
        |  age INT DEFAULT 0,
        |  PRIMARY KEY (id)
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(create).futureValue)

    val show = client.run("SHOW TABLE show_users").futureValue
    val table = assertShowTable(System.nanoTime(), show)

    val showCreate = client.run("SHOW CREATE TABLE show_users").futureValue
    val sql = assertShowCreate(System.nanoTime(), showCreate)
    sql should include("CREATE OR REPLACE TABLE show_users")

    val ddl = table.ddl
    ddl should include("CREATE OR REPLACE TABLE show_users")
    ddl should include("id INT NOT NULL")
    ddl should include("name VARCHAR")
    ddl should include("age INT DEFAULT 0")
    ddl should include("PRIMARY KEY (id)")

    var rows =
      assertQueryRows(System.nanoTime(), client.run("SHOW TABLES LIKE 'show_%'").futureValue)
    rows.size should be >= 1
    rows.exists(_("name") == "show_users") shouldBe true

    // Story BIDC-10a Part D (AC 10) - the ONLY live-cluster assertion of the client vocabulary in
    // this repo, and it runs on all five clients (ES 6.8 rest + jest, 7.17, 8.18, 9.0). The
    // Docker-free specs pin the projection; this pins that a REAL cluster's `_meta` round-trips
    // through it. `TABLE`, never the engine's internal `REGULAR`.
    rows.find(_("name") == "show_users") match {
      case Some(row) => row("type") shouldBe "TABLE"
      case None      => fail("show_users not found in SHOW TABLES LIKE 'show_%'")
    }

    rows = assertQueryRows(System.nanoTime(), client.run("SHOW TABLES LIKE '.%'").futureValue)
    rows.size shouldBe 0
  }

  it should "describe a table using DESCRIBE TABLE" in {
    val create =
      """CREATE TABLE IF NOT EXISTS desc_users (
        |  id INT NOT NULL,
        |  name VARCHAR DEFAULT 'anonymous',
        |  age INT,
        |  profile STRUCT FIELDS(
        |    city VARCHAR,
        |    followers INT
        |  ),
        |  PRIMARY KEY (id)
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(create).futureValue)

    val rows =
      assertQueryRows(System.nanoTime(), client.run("DESCRIBE TABLE desc_users").futureValue)
    rows.size shouldBe 6
    rows.exists(row =>
      row("Field") == "id" &&
      row("Null") == "no" &&
      row("Key") == "PRI"
    ) shouldBe true
    rows.exists(_("Field") == "name") shouldBe true
    rows.exists(_("Field") == "profile.city") shouldBe true
  }

  // ===========================================================================
  // 2. DDL — CREATE TABLE, ALTER TABLE, DROP TABLE, TRUNCATE TABLE
  // ===========================================================================

  behavior of "DDL statements"

  // ---------------------------------------------------------------------------
  // CREATE TABLE — full complex schema
  // ---------------------------------------------------------------------------

  it should "create a table with complex columns, defaults, scripts, struct, PK, partitioning and options" in {
    val sql =
      """CREATE TABLE IF NOT EXISTS users (
        |  id INT NOT NULL COMMENT 'user identifier',
        |  name VARCHAR FIELDS(raw Keyword COMMENT 'sortable') DEFAULT 'anonymous' OPTIONS (analyzer = 'french', search_analyzer = 'french'),
        |  birthdate DATE,
        |  age INT SCRIPT AS (TIMESTAMPDIFF(YEAR, birthdate, CURRENT_DATE)),
        |  ingested_at TIMESTAMP DEFAULT _ingest.timestamp,
        |  profile STRUCT FIELDS(
        |    bio VARCHAR,
        |    followers INT,
        |    join_date DATE,
        |    seniority INT SCRIPT AS (DATEDIFF(CURRENT_DATE, profile.join_date, DAY))
        |  ) COMMENT 'user profile',
        |  PRIMARY KEY (id)
        |) PARTITION BY birthdate (MONTH), OPTIONS (mappings = (dynamic = false));""".stripMargin

    assertDdl(System.nanoTime(), client.run(sql).futureValue)

    // Vérification via SHOW TABLE
    val table = assertShowTable(System.nanoTime(), client.run("SHOW TABLE users").futureValue)
    val ddl = table.ddl.replaceAll("\\s+", " ")

    ddl should include("CREATE OR REPLACE TABLE users")
    ddl should include("id INT NOT NULL COMMENT 'user identifier'")
    ddl should include(
      """name VARCHAR FIELDS ( raw KEYWORD COMMENT 'sortable' ) DEFAULT 'anonymous' OPTIONS (analyzer = "french", search_analyzer = "french")"""
    )
    // 🔴 DATE — what the user declared. `SHOW TABLE` reports the DECLARED type, not the runtime
    // one; story 21.5 briefly reported TIMESTAMP here and that user-visible change was a symptom
    // of conflating the two facts. The runtime type now lives in `SQLTypeUtils.runtimeType`,
    // reached only through `GenericIdentifier.baseType`, so no release note is owed.
    ddl should include("birthdate DATE")
    ddl should include("age INT SCRIPT AS (TIMESTAMPDIFF(YEAR, birthdate, CURRENT_DATE))")
    ddl should include("ingested_at TIMESTAMP DEFAULT _ingest.timestamp")
    ddl should include("profile STRUCT FIELDS (")
    ddl should include("bio VARCHAR")
    ddl should include("followers INT")
    ddl should include("join_date DATE")
    ddl should include("seniority INT SCRIPT AS (DATE_DIFF(CURRENT_DATE, profile.join_date, DAY))")
    ddl should include("PRIMARY KEY (id)")
    ddl should include("PARTITION BY birthdate (MONTH)")
  }

  // ---------------------------------------------------------------------------
  // CREATE TABLE IF NOT EXISTS
  // ---------------------------------------------------------------------------

  it should "create a simple table and allow re-creation with IF NOT EXISTS" in {
    val sql =
      """CREATE TABLE IF NOT EXISTS accounts (
        |  id INT NOT NULL,
        |  owner VARCHAR,
        |  balance DOUBLE
        |) OPTIONS (
        |    settings = (
        |      number_of_shards = 1,
        |      number_of_replicas = 0
        |    )
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(sql).futureValue)
    assertDdl(System.nanoTime(), client.run(sql).futureValue) // second call should succeed
  }

  /** A column declares its sub-fields and its script together, `FIELDS (…)` then `SCRIPT AS (…)`,
    * the order `Column.sql` renders them in.
    *
    * 🔴 The grammar read a script OR sub-fields, so this statement was refused with `')' expected
    * but 'S' found`, while a materialized view renders exactly this column for a string GROUP BY
    * key. The row asks the cluster both halves: the pipeline computes the script, and the mapping
    * carries the sub-field.
    */
  it should "create a column with sub-fields and a script together, as it renders them" in {
    assertDdl(
      System.nanoTime(),
      client
        .run(
          "CREATE TABLE IF NOT EXISTS col_fields_script " +
          "(id INT, k KEYWORD, c VARCHAR FIELDS (raw KEYWORD) SCRIPT AS (UPPER(k)));"
        )
        .futureValue
    )
    assertDml(
      System.nanoTime(),
      client.run("INSERT INTO col_fields_script (id, k) VALUES (1, 'ab');").futureValue,
      Some(DmlResult(inserted = 1))
    )

    rawById("SELECT id, c FROM col_fields_script", "c") shouldBe Map(1L -> "AB")

    // ES 6.8 nests the mapping under its type, so the node is found by its `_meta`
    client.asInstanceOf[MappingApi].getMapping("col_fields_script") match {
      case ElasticSuccess(json) =>
        val mapping = JacksonConfig.objectMapper.readTree(json).findParent("_meta")
        withClue(s"[$json] ") {
          mapping should not be null
          val c = mapping.path("properties").path("c")
          c.path("type").asText() shouldBe "text"
          c.path("fields").path("raw").path("type").asText() shouldBe "keyword"
        }
      case other => fail(s"getMapping(col_fields_script) failed: $other")
    }
  }

  // ---------------------------------------------------------------------------
  // CREATE OR REPLACE TABLE AS SELECT
  // ---------------------------------------------------------------------------

  it should "create or replace a table from a SELECT query" in {
    val createSource =
      """CREATE TABLE IF NOT EXISTS accounts_src (
        |  id INT NOT NULL,
        |  name VARCHAR,
        |  active BOOLEAN,
        |  PRIMARY KEY (id)
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(createSource).futureValue)

    val insertSource =
      """INSERT INTO accounts_src (id, name, active) VALUES
        | (1, 'Alice', true),
        | (2, 'Bob',   false),
        | (3, 'Chloe', true);""".stripMargin

    assertDml(System.nanoTime(), client.run(insertSource).futureValue)

    val createOrReplace =
      "CREATE OR REPLACE TABLE users_cr AS SELECT id, name FROM accounts_src WHERE active = true;"

    assertDml(System.nanoTime(), client.run(createOrReplace).futureValue)

    // Vérification via SHOW TABLE
    val table = assertShowTable(System.nanoTime(), client.run("SHOW TABLE users_cr").futureValue)
    table.ddl should include("CREATE OR REPLACE TABLE users_cr")
    table.ddl should include("id INT")
    table.ddl should include("name VARCHAR")
  }

  // ---------------------------------------------------------------------------
  // CREATE TABLE AS SELECT / ALTER TABLE DROP COLUMN — the computed-column
  // reference rule against a real cluster (issue #385)
  // ---------------------------------------------------------------------------

  /** Issue #385 made the computed-column reference rule reach two paths it could not: a `CREATE
    * TABLE … AS SELECT`, whose projection now DROPS a copied script it cannot satisfy and whose
    * target is built and validated BEFORE either create route (so a refusal cannot destroy the
    * index it refuses to replace), and a table read back out of Elasticsearch, whose
    * `ScriptProcessor.expr` is `None` — which is why the rule was a no-op in production.
    *
    * 🔴 The `sql` and `core` specs answer all of that with a PARSED schema and a counting stub, so
    * what they prove is the order of calls in our own code. Every claim below is CLUSTER-side and
    * unobservable without one: the values the copy delivers, the processor Elasticsearch does or
    * does not end up storing, the documents that survive a rejection, and — the ALTER half — a
    * schema that has genuinely made the round trip through a mapping instead of being hand-built.
    */

  /** id -> one integer column, for the value assertions below. `toDouble.toLong` keeps the
    * comparison free of per-major numeric boxing; `scalarOf` unwraps Elasticsearch's per-field
    * array and fails naming the row when the column is absent altogether.
    */
  private def intsById(sql: String, column: String): Map[Long, Long] =
    collectRows(System.nanoTime(), client.run(sql).futureValue).map { row =>
      String.valueOf(scalarOf(row, "id")).toDouble.toLong ->
      String.valueOf(scalarOf(row, column)).toDouble.toLong
    }.toMap

  /** `intsById`'s exact-valued sibling. #382's Ruling A turns on `2` versus `2.5`, which
    * `toDouble.toLong` erases.
    */
  /** The column's value as Elasticsearch surfaced it, UNPARSED.
    *
    * 🔴 `intsById` and `doublesById` both go through `.toDouble`, which erases the very
    * int-versus-double distinction a control for the `/` ruling has to observe (issue #382, found
    * by review). A stored column cannot show it either -- the mapping coerces on index -- so the
    * only place the emitted type is visible is a `script_fields` projection, read raw.
    */
  private def rawById(sql: String, column: String): Map[Long, String] =
    collectRows(System.nanoTime(), client.run(sql).futureValue).map { row =>
      String.valueOf(scalarOf(row, "id")).toDouble.toLong ->
      String.valueOf(scalarOf(row, column))
    }.toMap

  private def doublesById(sql: String, column: String): Map[Long, Double] =
    collectRows(System.nanoTime(), client.run(sql).futureValue).map { row =>
      String.valueOf(scalarOf(row, "id")).toDouble.toLong ->
      String.valueOf(scalarOf(row, column)).toDouble
    }.toMap

  private def pipelineNames(): Seq[Any] =
    assertQueryRows(System.nanoTime(), client.run("SHOW PIPELINES").futureValue).map(_("name"))

  /** The fixture for the CTAS rows, and its own control: three DIFFERENT years, so a copy that lost
    * the values — or repeated one of them — cannot satisfy the assertions that follow. `c` is
    * computed by the source's own ingest pipeline, so this row also says that anything the next
    * three observe about `c` is about the PROJECTION and not about a source that never computed.
    */
  it should "compute the source table's computed column before any projection copies it (#385)" in {
    val create =
      """CREATE TABLE IF NOT EXISTS ccr_src (
        |  id INT,
        |  d DATE,
        |  c INTEGER SCRIPT AS (YEAR(d))
        |);""".stripMargin
    assertDdl(System.nanoTime(), client.run(create).futureValue)

    val insert =
      """INSERT INTO ccr_src (id, d) VALUES
        |  (1, '2024-03-15'),
        |  (2, '2019-07-04'),
        |  (3, '2025-12-31');""".stripMargin
    assertDml(System.nanoTime(), client.run(insert).futureValue, Some(DmlResult(inserted = 3)))

    intsById("SELECT id, c FROM ccr_src", "c") shouldBe Map(1L -> 2024L, 2L -> 2019L, 3L -> 2025L)
  }

  it should "copy a computed column WITHOUT its script when the projection drops the operand (#385)" in {
    // `c` reads `d`, and `d` is not projected. Before #385 the script was copied wholesale: the
    // target index got a pipeline whose `ctx.d` can never resolve, and `SHOW TABLE` advertised a
    // derivation the index cannot perform.
    assertDml(
      System.nanoTime(),
      client.run("CREATE TABLE ccr_projected AS SELECT id, c FROM ccr_src").futureValue,
      Some(DmlResult(inserted = 3))
    )

    // 🔴 The values are the whole justification for DROPPING the script instead of rejecting the
    // statement: the user never wrote it, and the `INSERT INTO … AS SELECT` delivers the column.
    intsById("SELECT id, c FROM ccr_projected", "c") shouldBe
    Map(1L -> 2024L, 2L -> 2019L, 3L -> 2025L)

    val ddl =
      assertShowTable(System.nanoTime(), client.run("SHOW TABLE ccr_projected").futureValue).ddl
        .replaceAll("\\s+", " ")
    ddl should include("c INT")
    withClue(s"[$ddl] ") { ddl should not include "SCRIPT AS" }

    // ...and the cluster holds no processor for it AT ALL: with the script gone the merged table
    // declares nothing, so `createNonExistentIndex` never creates a pipeline. This is the half no
    // unit test can reach — the stub counts OUR calls, this asks Elasticsearch what it kept.
    pipelineNames() should not contain "ccr_projected_ddl_default_pipeline"
  }

  /** A CTAS target column's type is DERIVED from the expression, which makes `mergeWithSearch` the
    * one place in core where the engine — not the user — decides what a column is called.
    *
    * 🔴 It read `field.out`, the type a QUERY hands Painless. For a schema-resolved column that is
    * `SQLTypeUtils.runtimeType`, which collapses every temporal to TIMESTAMP because Elasticsearch
    * has no timestamp type. So a DATE column projected through any function chain was recorded as
    * TIMESTAMP in `_meta.columns.<c>.data_type`, and since DATE and TIMESTAMP map to the SAME
    * `date` mapping, that label was the only thing carrying the difference — nothing about storage
    * or the script would ever have contradicted it.
    *
    * 🔴 Which is exactly why this row has to run on a cluster. The type is round-tripped through
    * `_meta` and read back by `SHOW TABLE`; a parsed schema would assert our own derivation against
    * itself. DuckDB 0.10.1 is the external witness for the expected values: over `d DATE` and `ts
    * TIMESTAMP`, `typeof(COALESCE(d, CURRENT_DATE))` is DATE and `typeof(COALESCE(ts,
    * CURRENT_DATE))` is TIMESTAMP — COALESCE takes the super type of its arms, and the arms keep
    * the declarations rather than the runtime collapse.
    */
  it should "derive a CTAS column's type from what the expression REPORTS, not what Painless sees" in {
    val create =
      """CREATE TABLE IF NOT EXISTS ctas_types_src (
        |  id INT,
        |  d DATE,
        |  ts TIMESTAMP
        |);""".stripMargin
    assertDdl(System.nanoTime(), client.run(create).futureValue)
    assertDml(
      System.nanoTime(),
      client
        .run(
          "INSERT INTO ctas_types_src (id, d, ts) VALUES (1, '2024-03-15', '2024-03-15T10:00:00');"
        )
        .futureValue,
      Some(DmlResult(inserted = 1))
    )

    // 🔴 COALESCE and not NULLIF, deliberately: `NULLIF(<date column>, <literal chain>)` emits
    // `param1.isEqual(param2)` with a `ZonedDateTime` receiver and a `LocalDate` argument, which
    // Elasticsearch refuses (`all shards failed`) BEFORE and AFTER this change — issue #373's
    // mixed-temporal comparison, measured here on ES 8.18.3 and out of scope. The NULLIF half of
    // the derivation is asserted in `NullIfOperandSpec`, which needs no script to run; what NEEDS
    // a cluster is the round trip of the DERIVED type through `_meta`, and COALESCE exercises that
    // with a shape the engine can actually execute.
    assertDml(
      System.nanoTime(),
      client
        .run(
          "CREATE TABLE ctas_types_target AS SELECT id, " +
          "COALESCE(d, CURRENT_DATE) AS eff_date, " +
          "COALESCE(ts, CURRENT_DATE) AS eff_ts FROM ctas_types_src"
        )
        .futureValue,
      Some(DmlResult(inserted = 1))
    )

    val ddl =
      assertShowTable(System.nanoTime(), client.run("SHOW TABLE ctas_types_target").futureValue).ddl
        .replaceAll("\\s+", " ")
    withClue(s"[$ddl] ") {
      // the DATE column stays a DATE …
      ddl should include("eff_date DATE")
      // … and the TIMESTAMP one stays a TIMESTAMP, so this is narrowing and not a blanket collapse
      ddl should include("eff_ts TIMESTAMP")
    }
  }

  /** The source of the CTAS-over-aggregate rows: a BOOLEAN to count, an INTEGER to average, and a
    * key to group by. Created once, by whichever of those rows runs first.
    */
  private lazy val ctasAggregateSource: String = {
    assertDdl(
      System.nanoTime(),
      client
        .run("CREATE TABLE IF NOT EXISTS ctas_agg_src (id INT, g KEYWORD, b BOOLEAN, n INT);")
        .futureValue
    )
    assertDml(
      System.nanoTime(),
      client
        .run(
          "INSERT INTO ctas_agg_src (id, g, b, n) VALUES " +
          "(1, 'x', true, 1), (2, 'x', false, 2), (3, 'y', true, 3);"
        )
        .futureValue,
      Some(DmlResult(inserted = 3))
    )
    "ctas_agg_src"
  }

  /** `(_meta.columns.<c>.data_type, properties.<c>.type)` of each column, read from the index's own
    * mapping. ES 6.8 nests both under the mapping type, so the node is found by its `_meta`.
    */
  private def declaredAndMapped(index: String, columns: String*): Map[String, (String, String)] =
    client.asInstanceOf[MappingApi].getMapping(index) match {
      case ElasticSuccess(json) =>
        val mapping = JacksonConfig.objectMapper.readTree(json).findParent("_meta")
        withClue(s"[$json] ") { mapping should not be null }
        columns.map { c =>
          c -> (
            mapping.path("_meta").path("columns").path(c).path("data_type").asText(),
            mapping.path("properties").path(c).path("type").asText()
          )
        }.toMap
      case other => fail(s"getMapping($index) failed: $other")
    }

  /** A CTAS column over an aggregate is declared, and mapped, with the type the aggregate PRODUCES.
    *
    * 🔴 Since #395 it took the type of the column the aggregate reads: `COUNT(DISTINCT b)` was
    * declared BOOLEAN and mapped `boolean`, and `VAR_POP(n)` / `AVG(n)` INT and `integer`. On ES
    * 6.8 every row of such a CTAS then failed to index. The values these rows write are not
    * asserted here: the CTAS reads its SELECT through the hits path, which is a separate, older
    * defect.
    */
  it should "declare and map a CTAS aggregate column with the type the aggregate produces (global)" in {
    val src = ctasAggregateSource
    val created =
      client
        .run(
          "CREATE TABLE ctas_agg_global AS SELECT COUNT(DISTINCT b) AS c, VAR_POP(n) AS vp, " +
          s"AVG(n) AS av FROM $src"
        )
        .futureValue
    withClue(s"[$created] ") { created.isSuccess shouldBe true }

    declaredAndMapped("ctas_agg_global", "c", "vp", "av") shouldBe Map(
      "c"  -> ("BIGINT", "long"),
      "vp" -> ("DOUBLE", "double"),
      "av" -> ("DOUBLE", "double")
    )
  }

  it should "declare and map a CTAS aggregate column with the type the aggregate produces (grouped)" in {
    val src = ctasAggregateSource
    val created =
      client
        .run(
          "CREATE TABLE ctas_agg_grouped AS SELECT g, COUNT(DISTINCT b) AS c, VAR_POP(n) AS vp, " +
          s"AVG(n) AS av FROM $src GROUP BY g"
        )
        .futureValue
    withClue(s"[$created] ") { created.isSuccess shouldBe true }

    declaredAndMapped("ctas_agg_grouped", "g", "c", "vp", "av") shouldBe Map(
      "g"  -> ("KEYWORD", "keyword"),
      "c"  -> ("BIGINT", "long"),
      "vp" -> ("DOUBLE", "double"),
      "av" -> ("DOUBLE", "double")
    )
  }

  /** A CTAS column over a date part is declared BIGINT and mapped `long`, the whole number it
    * produces.
    *
    * 🔴 It was declared NUMERIC, which a CTAS maps to a `scaled_float` without a `scaling_factor`,
    * so the target index could not be created (400 `Field [scaling_factor] is required`). The
    * values are DuckDB's: `year(DATE '2024-03-15')` is 2024 and `month` 3.
    */
  it should "declare and map a CTAS date-part column BIGINT, the whole number it produces" in {
    assertDdl(
      System.nanoTime(),
      client.run("CREATE TABLE IF NOT EXISTS ctas_datepart_src (id INT, d DATE);").futureValue
    )
    assertDml(
      System.nanoTime(),
      client
        .run("INSERT INTO ctas_datepart_src (id, d) VALUES (1, '2024-03-15'), (2, '2019-07-04');")
        .futureValue,
      Some(DmlResult(inserted = 2))
    )
    assertDml(
      System.nanoTime(),
      client
        .run(
          "CREATE TABLE ctas_datepart AS SELECT id, YEAR(d) AS y, MONTH(d) AS mo " +
          "FROM ctas_datepart_src"
        )
        .futureValue,
      Some(DmlResult(inserted = 2))
    )

    declaredAndMapped("ctas_datepart", "y", "mo") shouldBe Map(
      "y"  -> ("BIGINT", "long"),
      "mo" -> ("BIGINT", "long")
    )
    intsById("SELECT id, y FROM ctas_datepart", "y") shouldBe Map(1L -> 2024L, 2L -> 2019L)
    intsById("SELECT id, mo FROM ctas_datepart", "mo") shouldBe Map(1L -> 3L, 2L -> 7L)
  }

  /** A set operation over a date part answers BIGINT, every value a Long, as DuckDB does.
    *
    * 🔴 A set operation types each leg with the type it reports, and a date part reported NUMERIC,
    * a type read as it comes: `YEAR(d) UNION ALL n` was a NUMERIC column whose values kept the
    * class they arrived with. DuckDB 1.5.5 types `year(d)` BIGINT and the column BIGINT, which a
    * leg's INTEGER widens to, so the values are 2024, 2019, 7 and 42, each a BIGINT.
    */
  it should "answer a set operation over a date part as BIGINT, every value a Long" in {
    assertDdl(
      System.nanoTime(),
      client.run("CREATE TABLE IF NOT EXISTS setop_datepart_d (id INT, d DATE);").futureValue
    )
    assertDml(
      System.nanoTime(),
      client
        .run("INSERT INTO setop_datepart_d (id, d) VALUES (1, '2024-03-15'), (2, '2019-07-04');")
        .futureValue,
      Some(DmlResult(inserted = 2))
    )
    assertDdl(
      System.nanoTime(),
      client.run("CREATE TABLE IF NOT EXISTS setop_datepart_n (id INT, n INT);").futureValue
    )
    assertDml(
      System.nanoTime(),
      client.run("INSERT INTO setop_datepart_n (id, n) VALUES (1, 7), (2, 42);").futureValue,
      Some(DmlResult(inserted = 2))
    )

    val sql = "SELECT YEAR(d) AS y FROM setop_datepart_d UNION ALL SELECT n FROM setop_datepart_n"
    val values = collectRows(System.nanoTime(), client.run(sql).futureValue).map(scalarOf(_, "y"))
    withClue(s"[$sql] ${values.map(v => s"$v: ${Option(v).map(_.getClass.getSimpleName)}")} ") {
      values.filter(_ != null).map(_.getClass).distinct shouldBe Seq(classOf[java.lang.Long])
      values.sortBy(String.valueOf(_).toLong) shouldBe Seq(7L, 42L, 2019L, 2024L)
    }
  }

  /** The source of the GREATEST / LEAST rows over a date part: an INT and a REAL beside a date.
    * Created once, by whichever of those rows runs first.
    */
  private lazy val greatestDatePartSource: String = {
    assertDdl(
      System.nanoTime(),
      client
        .run("CREATE TABLE IF NOT EXISTS gl_datepart (id INT, d DATE, n INT, r REAL);")
        .futureValue
    )
    assertDml(
      System.nanoTime(),
      client
        .run(
          "INSERT INTO gl_datepart (id, d, n, r) VALUES " +
          "(1, '2024-03-15', 7, 2030.5), (2, '2019-07-04', 2021, 1.25);"
        )
        .futureValue,
      Some(DmlResult(inserted = 2))
    )
    "gl_datepart"
  }

  /** id -> the numeric value of each of `columns`, compared by value whatever its class. */
  private def numbersById(sql: String, columns: String*): Map[Long, Seq[BigDecimal]] =
    collectRows(System.nanoTime(), client.run(sql).futureValue).map { row =>
      String.valueOf(scalarOf(row, "id")).toDouble.toLong ->
      columns.map(c => BigDecimal(String.valueOf(scalarOf(row, c))))
    }.toMap

  /** GREATEST / LEAST take the common type of what their arguments REPORT, so a date part, a
    * BIGINT, makes them BIGINT beside an INT and REAL beside a REAL, and they render the cast of
    * that type. These rows prove that the cast RUNS and answers DuckDB's values. DuckDB 1.5.5:
    * `typeof(greatest(n, year(d)))` is BIGINT, `typeof(greatest(r, year(d)))` FLOAT, and the values
    * below. Before, a date part was NUMERIC and they cast to `(double)`.
    *
    * ⚠️ The values are compared by value, not by class. On this path (a SELECT read through its
    * hits) a script field answers the class the response parser gives it, a whole number an Integer
    * and a decimal a Double, not its declared type's, whatever the cast: a pre-existing gap,
    * recorded, that these rows do not pin.
    */
  it should "answer GREATEST / LEAST of a date part and an INT with DuckDB's values" in {
    val src = greatestDatePartSource
    numbersById(
      s"SELECT id, GREATEST(n, YEAR(d)) AS g, LEAST(YEAR(d), n) AS l FROM $src",
      "g",
      "l"
    ) shouldBe Map(
      1L -> Seq(BigDecimal(2024), BigDecimal(7)),
      2L -> Seq(BigDecimal(2021), BigDecimal(2019))
    )
  }

  it should "answer GREATEST / LEAST of a date part and a REAL with DuckDB's values" in {
    val src = greatestDatePartSource
    numbersById(
      s"SELECT id, GREATEST(r, YEAR(d)) AS g, LEAST(YEAR(d), r) AS l FROM $src",
      "g",
      "l"
    ) shouldBe Map(
      1L -> Seq(BigDecimal("2030.5"), BigDecimal(2024)),
      2L -> Seq(BigDecimal(2019), BigDecimal("1.25"))
    )
  }

  it should "answer GREATEST / LEAST of a date part and a literal with DuckDB's values" in {
    val src = greatestDatePartSource
    numbersById(
      s"SELECT id, GREATEST(YEAR(d), 2020) AS g, LEAST(YEAR(d), 2020) AS l FROM $src",
      "g",
      "l"
    ) shouldBe Map(
      1L -> Seq(BigDecimal(2024), BigDecimal(2020)),
      2L -> Seq(BigDecimal(2020), BigDecimal(2019))
    )
  }

  it should "keep the script, and keep it WORKING, when the projection carries the operand (#385)" in {
    // 🔴 The control, and the row that reddens if the drop rule is too eager. `d` IS projected, so
    // the script survives the projection and the target's own pipeline must still compute `c`.
    assertDml(
      System.nanoTime(),
      client.run("CREATE TABLE ccr_carried AS SELECT id, d, c FROM ccr_src").futureValue,
      Some(DmlResult(inserted = 3))
    )

    val ddl =
      assertShowTable(System.nanoTime(), client.run("SHOW TABLE ccr_carried").futureValue).ddl
        .replaceAll("\\s+", " ")
    withClue(s"[$ddl] ") { ddl should include("c INT SCRIPT AS (YEAR(d))") }
    pipelineNames() should contain("ccr_carried_ddl_default_pipeline")

    intsById("SELECT id, c FROM ccr_carried", "c") shouldBe
    Map(1L -> 2024L, 2L -> 2019L, 3L -> 2025L)

    // The retained script is asserted by USE, not by its rendering: a fresh document that supplies
    // only `d` must come back with `c` computed by the TARGET's pipeline. A copied-but-dead
    // processor (the pre-#385 shape on the other target) cannot satisfy this.
    assertDml(
      System.nanoTime(),
      client.run("INSERT INTO ccr_carried (id, d) VALUES (4, '2031-01-02');").futureValue,
      Some(DmlResult(inserted = 1))
    )
    intsById("SELECT id, c FROM ccr_carried WHERE id = 4", "c") shouldBe Map(4L -> 2031L)
  }

  it should "refuse a CREATE OR REPLACE … AS SELECT without destroying the existing table (#385)" in {
    // 🔴 The blocking defect of the #385 review, at cluster level: the rejection used to live inside
    // `createNonExistentIndex`, which `replaceExistingIndex` reaches AFTER `deleteIndex` — so a
    // refused statement deleted the user's index and put nothing back. A stub can count the delete;
    // only a cluster can say the documents are still readable afterwards.
    val create =
      """CREATE TABLE IF NOT EXISTS ccr_existing (
        |  id INT,
        |  v KEYWORD
        |);""".stripMargin
    assertDdl(System.nanoTime(), client.run(create).futureValue)
    assertDml(
      System.nanoTime(),
      client
        .run("INSERT INTO ccr_existing (id, v) VALUES (1, 'keep me'), (2, 'me too');")
        .futureValue,
      Some(DmlResult(inserted = 2))
    )
    val before = collectRows(
      System.nanoTime(),
      client.run("SELECT id, v FROM ccr_existing ORDER BY id LIMIT 10").futureValue
    )
    before.size shouldBe 2

    // `UPPER(d) AS d` re-types the operand IN the projection, so the drop rule cannot repair the
    // copied script (`d` is projected) and the TYPE half of the rule must refuse the statement.
    val refused = client
      .run("CREATE OR REPLACE TABLE ccr_existing AS SELECT UPPER(d) AS d, c FROM ccr_src")
      .futureValue
    renderResults(System.nanoTime(), refused)
    refused.isSuccess shouldBe false
    val error = refused.toEither.left.get
    error.message should startWith("Invalid computed column in CREATE TABLE ccr_existing: ")
    error.message should include("'c'")
    error.message should include("'d'")
    error.statusCode shouldBe Some(400)
    error.operation shouldBe Some("ddl")

    // the index, its mapping AND its documents
    val ddl =
      assertShowTable(System.nanoTime(), client.run("SHOW TABLE ccr_existing").futureValue).ddl
    ddl should include("v KEYWORD")
    collectRows(
      System.nanoTime(),
      client.run("SELECT id, v FROM ccr_existing ORDER BY id LIMIT 10").futureValue
    ) shouldBe before
  }

  it should "refuse a CTAS that selects from itself, leaving the table and its documents (#385)" in {
    // 🔴 A regression the #385 rework itself created and then closed: with the target table built
    // BEFORE the delete, `CREATE OR REPLACE TABLE t AS SELECT … FROM t` stopped failing — it
    // deleted `t`, recreated it EMPTY and answered 200. On `main` it failed too, but only after
    // destroying the index. Its own fixture, so a regression here cannot cascade into the rows above.
    assertDdl(
      System.nanoTime(),
      client.run("CREATE TABLE IF NOT EXISTS ccr_self (id INT, v KEYWORD);").futureValue
    )
    assertDml(
      System.nanoTime(),
      client.run("INSERT INTO ccr_self (id, v) VALUES (1, 'a'), (2, 'b');").futureValue,
      Some(DmlResult(inserted = 2))
    )

    val refused =
      client.run("CREATE OR REPLACE TABLE ccr_self AS SELECT id, v FROM ccr_self").futureValue
    renderResults(System.nanoTime(), refused)
    refused.isSuccess shouldBe false
    // 🔴 The DOCUMENTS come first, deliberately: MEASURED with the guard removed, Elasticsearch
    // really does log `Index 'ccr_self' deleted successfully` and then recreate it empty, so this
    // is the assertion that carries the data-loss claim. Asserting the wording first would let a
    // regression redden on a message instead of on the rows.
    assertSelectResult(
      System.nanoTime(),
      client.run("SELECT id, v FROM ccr_self ORDER BY id LIMIT 10").futureValue,
      nbResults = Some(2)
    )
    refused.toEither.left.get.message shouldBe "CREATE TABLE ccr_self cannot select from itself."
    refused.toEither.left.get.statusCode shouldBe Some(400)
  }

  it should "refuse a CTAS whose target is only a JOIN leg, leaving it intact (#385)" in {
    // `SingleSearch.sources` is `from.tables` alone — it does not see a join — and the FROM leg here
    // names a DIFFERENT, readable index, so without the join half of the guard the statement gets
    // as far as deleting `ccr_join_self` and recreating it from the wrong schema.
    assertDdl(
      System.nanoTime(),
      client.run("CREATE TABLE IF NOT EXISTS ccr_join_other (id INT, v KEYWORD);").futureValue
    )
    assertDml(
      System.nanoTime(),
      client.run("INSERT INTO ccr_join_other (id, v) VALUES (1, 'x');").futureValue,
      Some(DmlResult(inserted = 1))
    )
    assertDdl(
      System.nanoTime(),
      client.run("CREATE TABLE IF NOT EXISTS ccr_join_self (id INT, v KEYWORD);").futureValue
    )
    assertDml(
      System.nanoTime(),
      client.run("INSERT INTO ccr_join_self (id, v) VALUES (1, 'a'), (2, 'b');").futureValue,
      Some(DmlResult(inserted = 2))
    )

    val refused = client
      .run(
        "CREATE OR REPLACE TABLE ccr_join_self AS " +
        "SELECT o.id FROM ccr_join_other o INNER JOIN ccr_join_self s ON o.id = s.id"
      )
      .futureValue
    renderResults(System.nanoTime(), refused)
    refused.isSuccess shouldBe false
    // the documents first, for the same reason as the row above — and it matters more here: with
    // the join half of the guard removed the statement is refused ANYWAY, by the missing-relational-
    // engine check, so the message alone would still look like a pass while the index is gone.
    assertSelectResult(
      System.nanoTime(),
      client.run("SELECT id, v FROM ccr_join_self ORDER BY id LIMIT 10").futureValue,
      nbResults = Some(2)
    )
    refused.toEither.left.get.message shouldBe
    "CREATE TABLE ccr_join_self cannot select from itself."
  }

  it should "refuse DROP COLUMN of an operand a LOADED computed column still reads (#385)" in {
    // 🔴 The most valuable row of the set, and the one the whole `sql` half exists for: an ALTER
    // re-reads the table from Elasticsearch, where `ScriptProcessor.expr` is `None` for every
    // processor — only `_meta.script.sql` survives the round trip. A rule that walks `expr` is
    // green on every parsed fixture and inert HERE, which is exactly how the defect shipped.
    // `CREATE TABLE` caches no schema, so `alterExistingIndex`'s `loadSchema` reads the mapping
    // this statement actually wrote; the proof is that pointing the validator back at `expr`
    // reddens this row and nothing else in the file.
    val create =
      """CREATE TABLE IF NOT EXISTS ccr_live (
        |  id INT,
        |  n INTEGER,
        |  c INTEGER SCRIPT AS (n + 1)
        |);""".stripMargin
    assertDdl(System.nanoTime(), client.run(create).futureValue)
    assertDml(
      System.nanoTime(),
      client.run("INSERT INTO ccr_live (id, n) VALUES (1, 41), (2, 7);").futureValue,
      Some(DmlResult(inserted = 2))
    )
    // the table is genuinely loaded, and its computed column genuinely computes
    intsById("SELECT id, c FROM ccr_live", "c") shouldBe Map(1L -> 42L, 2L -> 8L)

    val refused = client.run("ALTER TABLE ccr_live DROP COLUMN n").futureValue
    renderResults(System.nanoTime(), refused)
    refused.isSuccess shouldBe false
    val error = refused.toEither.left.get
    error.message should startWith("Invalid computed column in ALTER TABLE ccr_live: ")
    error.message should include("'c'")
    error.message should include("'n'")
    error.statusCode shouldBe Some(400)
    error.operation shouldBe Some("ddl")

    // nothing was applied: the operand is still there and still readable
    intsById("SELECT id, n FROM ccr_live", "n") shouldBe Map(1L -> 41L, 2L -> 7L)

    // ...and the escape hatch the documentation promises works: drop the computed column itself,
    // and the operand becomes droppable. Without this the rule would be a one-way door for every
    // table stored by an older version.
    assertDdl(System.nanoTime(), client.run("ALTER TABLE ccr_live DROP COLUMN c").futureValue)
    assertDdl(System.nanoTime(), client.run("ALTER TABLE ccr_live DROP COLUMN n").futureValue)
    val ddl = assertShowTable(System.nanoTime(), client.run("SHOW TABLE ccr_live").futureValue).ddl
    withClue(s"[$ddl] ") {
      ddl should not include "SCRIPT AS"
      ddl should include("id INT")
    }
  }

  // ---------------------------------------------------------------------------
  // TRY_CAST / SAFE_CAST in a computed column, and arithmetic over a cast —
  // the ingest script Elasticsearch has to COMPILE and RUN (issue #382)
  // ---------------------------------------------------------------------------

  /** 🔴 Issue #382's whole claim is that Elasticsearch now compiles and runs a script it used to
    * reject, and **a byte pin cannot say that** (#385's lesson). `sql`'s specs assert the assembled
    * source; only a cluster can say whether the pipeline was accepted, what it stored for a row it
    * could convert, and what it stored for one it could not.
    *
    * Before the fix the emitted source was `… try { … } catch (Exception e) { return null; ctx.n =
    * }` — an assignment inside the `catch` with no right-hand side — so `CREATE TABLE` itself
    * failed and no document could be indexed. `TRY_CAST` in a computed column had never worked in
    * ANY shape.
    *
    * ⚠️ The fix hoists the `try`/`catch` into the prologue, where a `return null` cannot travel (it
    * would leave the whole script), so a failed conversion leaves the local at its initial `null`
    * and the processor assigns `null`. Whether Elasticsearch then stores a JSON null or omits the
    * field is NOT inferable from the emission, which is the second reason this row exists.
    */
  it should "compile and run a TRY_CAST computed column (#382)" in {
    val create =
      """CREATE TABLE IF NOT EXISTS trycast_cc (
        |  id INT,
        |  raw KEYWORD,
        |  n BIGINT SCRIPT AS (TRY_CAST(raw AS BIGINT))
        |);""".stripMargin
    assertDdl(System.nanoTime(), client.run(create).futureValue)

    // 🔴 `raw` mixes a castable and an UNCASTABLE value on purpose: `TRY_CAST` exists for the
    // second one, and a fixture where every row converts would pass against a plain `CAST` too.
    val insert =
      """INSERT INTO trycast_cc (id, raw) VALUES
        |  (1, '125'),
        |  (2, 'abc'),
        |  (3, '7');""".stripMargin
    assertDml(System.nanoTime(), client.run(insert).futureValue, Some(DmlResult(inserted = 3)))

    // the conversion RAN: two different values, so a copy that lost them cannot satisfy this
    intsById("SELECT id, n FROM trycast_cc WHERE id <> 2", "n") shouldBe Map(1L -> 125L, 3L -> 7L)

    // ... and the row that cannot be converted is STORED, with no value for the computed column.
    // Asserted as "absent or null" because that is the honest boundary: `ignore_failure` is not
    // involved (nothing throws), and which of the two Elasticsearch picks is a cluster decision.
    val failing = collectRows(
      System.nanoTime(),
      client.run("SELECT id, raw, n FROM trycast_cc WHERE id = 2").futureValue
    )
    withClue(s"$failing ") {
      failing.size shouldBe 1
      String.valueOf(scalarOf(failing.head, "raw")) shouldBe "abc"
      failing.head.get("n").filterNot(v => v == null || v == Nil) shouldBe None
    }

    // the cluster really did keep a pipeline for this table (the pre-fix shape could not create one)
    pipelineNames() should contain("trycast_cc_ddl_default_pipeline")
  }

  /** The control for the row above: a PRE-EXISTING shape that must be byte-for-byte unaffected.
    * `CAST` over the same column already worked, and #382 must not move it.
    */
  it should "leave a plain CAST computed column exactly as it was (#382 control)" in {
    val create =
      """CREATE TABLE IF NOT EXISTS cast_cc (
        |  id INT,
        |  raw KEYWORD,
        |  n BIGINT SCRIPT AS (CAST(raw AS BIGINT))
        |);""".stripMargin
    assertDdl(System.nanoTime(), client.run(create).futureValue)
    assertDml(
      System.nanoTime(),
      client.run("INSERT INTO cast_cc (id, raw) VALUES (1, '125'), (2, '7');").futureValue,
      Some(DmlResult(inserted = 2))
    )
    intsById("SELECT id, n FROM cast_cc", "n") shouldBe Map(1L -> 125L, 2L -> 7L)
  }

  /** 🔴 The lead's OQ-2 ruling, executed. `ArithmeticExpression` derived its coercion TARGET from
    * `args.map(_.out)`, and a schema-resolved `Identifier.out` reports the COLUMN's type — KEYWORD
    * here — not what the operand RENDERS (BIGINT). The least common supertype came out VARCHAR, so
    * `coerce` wrapped BOTH operands in `String.valueOf` and Painless CONCATENATED them: a BIGINT
    * mapping then happily coerced `"1257"`, and `125 + 7` stored **1257**.
    *
    * HTTP 200 throughout, which is why this needs a cluster and a NUMBER: an emission that merely
    * changed is not evidence (`feedback_assert_the_mechanism_not_a_proxy`). Reachable today with a
    * plain `CAST`, so it is neither caused nor fixed by the assembly repair — after it, `TRY_CAST`
    * merely joins `CAST` in this shape.
    */
  it should "compute, not concatenate, arithmetic over a cast of a string column (#382 OQ-2)" in {
    val create =
      """CREATE TABLE IF NOT EXISTS cast_arith (
        |  id INT,
        |  raw KEYWORD,
        |  m BIGINT,
        |  c BIGINT SCRIPT AS (CAST(raw AS BIGINT) + m),
        |  t BIGINT SCRIPT AS (TRY_CAST(raw AS BIGINT) + m)
        |);""".stripMargin
    assertDdl(System.nanoTime(), client.run(create).futureValue)
    assertDml(
      System.nanoTime(),
      client
        .run("INSERT INTO cast_arith (id, raw, m) VALUES (1, '125', 7), (2, '40', 2);")
        .futureValue,
      Some(DmlResult(inserted = 2))
    )

    // 132, not 1257 — and 42, not 402: two rows, because a single one is satisfiable by accident
    intsById("SELECT id, c FROM cast_arith", "c") shouldBe Map(1L -> 132L, 2L -> 42L)
    // ... and the safe cast, which could not reach this shape at all before #382
    intsById("SELECT id, t FROM cast_arith", "t") shouldBe Map(1L -> 132L, 2L -> 42L)

    // the control: arithmetic over a cast of a NUMERIC column was always right and must stay right
    val numeric =
      """CREATE TABLE IF NOT EXISTS cast_arith_num (
        |  id INT,
        |  n INTEGER,
        |  m BIGINT,
        |  c BIGINT SCRIPT AS (CAST(n AS BIGINT) + m)
        |);""".stripMargin
    assertDdl(System.nanoTime(), client.run(numeric).futureValue)
    assertDml(
      System.nanoTime(),
      client.run("INSERT INTO cast_arith_num (id, n, m) VALUES (1, 125, 7);").futureValue,
      Some(DmlResult(inserted = 1))
    )
    intsById("SELECT id, c FROM cast_arith_num", "c") shouldBe Map(1L -> 132L)
  }

  /** The QUERY venue of the same target defect — the sweep #382's spec asked for. `renderedType`
    * feeds predicates and projections too, so `WHERE CAST(raw AS BIGINT) + 1 > 130` compared a
    * CONCATENATED string with a number.
    */
  it should "compute, not concatenate, arithmetic over a cast in a QUERY too (#382 OQ-2)" in {
    val rows = collectRows(
      System.nanoTime(),
      client
        .run("SELECT id, CAST(raw AS BIGINT) + m AS c FROM cast_arith WHERE id = 1")
        .futureValue
    )
    withClue(s"$rows ") {
      rows.size shouldBe 1
      String.valueOf(scalarOf(rows.head, "c")).toDouble.toLong shouldBe 132L
    }

    // and in a predicate: 132 > 130 is true, "1257" > 130 is not a number comparison at all
    val filtered = collectRows(
      System.nanoTime(),
      client
        .run("SELECT id FROM cast_arith WHERE CAST(raw AS BIGINT) + m > 130")
        .futureValue
    )
    withClue(s"$filtered ") {
      filtered.map(r => String.valueOf(scalarOf(r, "id")).toDouble.toLong) shouldBe Seq(1L)
    }
  }

  /** 🔴 The lead's Ruling A, executed — and AMENDED by the lead's ruling of 2026-09-23, which
    * supersedes its DIVISION half. #382's OQ-2 repair moved an `Identifier` operand's declared type
    * from the COLUMN's (`out`) to the CHAIN's (`chainType`), so a cast decides what the operand IS.
    * That still holds. What no longer holds is that it decides what the DIVISION is: `/` decides
    * its own result type and always yields DOUBLE (see `DivisionResultTypeSpec`).
    *
    * MEASURED on real Elasticsearch 8.18.3 for `x DOUBLE`, `CAST(x AS INTEGER) / 2`:
    *
    * {{{
    *                       emitted right-hand side     x = 5.0   x = 7.5
    *   main              (lv1 / ((double) 2))         2.5       3.5
    *   OQ-2 (superseded) (lv1 / 2)                    2         3
    *   this ruling       (lv1 / ((double) 2))         2.5       3.5
    * }}}
    *
    * 🔴 So this row is NOT vacuous after the amendment, and the reason is worth stating: the cast
    * still changes the ANSWER, just not through the division's type. `7.5` narrows to `7`, so
    * `CAST(x AS INTEGER) / 2` is **3.5** where the uncast `x / 2` is **3.75** — the control table
    * at the bottom holds exactly that pair. It is the fixture, not the operator, that keeps the
    * evidence alive.
    *
    * ⚠️ `7.5` is in the fixture on purpose, and the predicate threshold is `> 3` rather than `> 2`:
    * under the superseded integer-division reading the answers were `2` and `3`, so `> 3` matched
    * NOTHING. A `> 2` threshold would have been satisfied by all three readings.
    */
  it should "not let a narrowing cast make a division integral (#382, 2026-09-23)" in {
    val create =
      """CREATE TABLE IF NOT EXISTS cast_narrow (
        |  id INT,
        |  x DOUBLE,
        |  c DOUBLE SCRIPT AS (CAST(x AS INTEGER) / 2)
        |);""".stripMargin
    assertDdl(System.nanoTime(), client.run(create).futureValue)
    assertDml(
      System.nanoTime(),
      client.run("INSERT INTO cast_narrow (id, x) VALUES (1, 5.0), (2, 7.5);").futureValue,
      Some(DmlResult(inserted = 2))
    )

    // the DDL venue: the OPERAND is narrowed (7.5 -> 7) but the DIVISION stays floating
    doublesById("SELECT id, c FROM cast_narrow", "c") shouldBe Map(1L -> 2.5, 2L -> 3.5)

    // the QUERY venue, same expression, same answers -- the agreement is the ruling
    doublesById(
      "SELECT id, CAST(x AS INTEGER) / 2 AS c FROM cast_narrow",
      "c"
    ) shouldBe Map(1L -> 2.5, 2L -> 3.5)

    // ... and in a PREDICATE, where the superseded integer reading is visible as an EMPTY row set:
    // it answered 2 and 3, and neither is > 3. 3.5 is.
    val filtered = collectRows(
      System.nanoTime(),
      client.run("SELECT id FROM cast_narrow WHERE CAST(x AS INTEGER) / 2 > 3").futureValue
    )
    withClue(s"$filtered ") {
      filtered.map(r => String.valueOf(scalarOf(r, "id")).toDouble.toLong).sorted shouldBe Seq(2L)
    }

    // 🔴 The control that keeps the row above from being satisfied by "the cast stopped working":
    // the SAME division with no cast answers 3.75 where the cast answers 3.5, so the narrowing is
    // still doing its job on the OPERAND even though it no longer decides the division's type.
    val control =
      """CREATE TABLE IF NOT EXISTS cast_narrow_ctl (
        |  id INT,
        |  x DOUBLE,
        |  c DOUBLE SCRIPT AS (x / 2),
        |  d DOUBLE SCRIPT AS (CAST(x AS DOUBLE) / 2)
        |);""".stripMargin
    assertDdl(System.nanoTime(), client.run(control).futureValue)
    assertDml(
      System.nanoTime(),
      client.run("INSERT INTO cast_narrow_ctl (id, x) VALUES (1, 5.0), (2, 7.5);").futureValue,
      Some(DmlResult(inserted = 2))
    )
    doublesById("SELECT id, c FROM cast_narrow_ctl", "c") shouldBe Map(1L -> 2.5, 2L -> 3.75)
    doublesById("SELECT id, d FROM cast_narrow_ctl", "d") shouldBe Map(1L -> 2.5, 2L -> 3.75)
  }

  /** 🔴 The lead's ruling of 2026-09-23 on #382, executed: **`/` decides its own result type.**
    * `SELECT n / m` over two INTEGER columns answered `3` for 7/2 — Java's integer division, not
    * SQL's — while the SAME statement inside a JOIN answered `3.5`, because a JOIN evaluates its
    * SELECT list in DuckDB. And `c DOUBLE SCRIPT AS (n / m)` emitted `param1 / param2` with no
    * coercion at all, so a column the user DECLARED `DOUBLE` stored `3.0`.
    *
    * Three rows and three divisors, none of them exact, so a reading that truncated could not
    * satisfy any of them; and `%` beside them as the control that says the ruling is `/` and only
    * `/` — `3 % 8` is `3`, which a wholesale "everything is a double now" would still report as
    * `3.0` but which `7 % 2` and `9 % 4` (both `1`) would not separate from each other.
    */
  it should "divide as SQL divides, not as Java does (#382, 2026-09-23)" in {
    val create =
      """CREATE TABLE IF NOT EXISTS div_int (
        |  id INT,
        |  n INTEGER,
        |  m INTEGER,
        |  c DOUBLE SCRIPT AS (n / m),
        |  r INTEGER SCRIPT AS (n % m)
        |);""".stripMargin
    assertDdl(System.nanoTime(), client.run(create).futureValue)
    assertDml(
      System.nanoTime(),
      client
        .run("INSERT INTO div_int (id, n, m) VALUES (1, 7, 2), (2, 9, 4), (3, 3, 8);")
        .futureValue,
      Some(DmlResult(inserted = 3))
    )

    // the computed column: a column DECLARED `DOUBLE` finally stores a double
    doublesById("SELECT id, c FROM div_int", "c") shouldBe
    Map(1L -> 3.5, 2L -> 2.25, 3L -> 0.375)

    // the query venue, same expression, same answers
    doublesById("SELECT id, n / m AS c FROM div_int", "c") shouldBe
    Map(1L -> 3.5, 2L -> 2.25, 3L -> 0.375)

    // a division of two LITERALS, which takes the other rendering path entirely
    doublesById("SELECT id, 10 / 3 AS c FROM div_int WHERE id = 1", "c").values.head shouldBe
    (10.0 / 3.0 +- 1e-9)

    // the PREDICATE, where the change is a different ROW SET: the truncating reading answered
    // 3, 2 and 0, so NOTHING was `> 3`
    val filtered = collectRows(
      System.nanoTime(),
      client.run("SELECT id FROM div_int WHERE n / m > 3").futureValue
    )
    withClue(s"$filtered ") {
      filtered.map(r => String.valueOf(scalarOf(r, "id")).toDouble.toLong).sorted shouldBe Seq(1L)
    }

    // 🔴 the control: `%` is NOT part of the ruling and must answer exactly what it always did.
    //
    // ⚠️ AMENDED by the #382 review, which found the original control VACUOUS. Both `intsById`
    // (`.toDouble.toLong`) and `doublesById` (`.toDouble`) erase the int/double distinction this
    // row exists to detect, and the computed column cannot show it either: `r` is mapped INTEGER,
    // so Elasticsearch coerces whatever the script produced on index. Widen the ruling to `%` and
    // every assertion here stayed green.
    //
    // A QUERY projection is where it IS observable: `script_fields` returns what Painless
    // produced, with no mapping to coerce it, so an integer `%` surfaces as `1` and a promoted one
    // as `1.0`. That is the assertion, and it reddens if `%` ever joins `/`.
    intsById("SELECT id, r FROM div_int", "r") shouldBe Map(1L -> 1L, 2L -> 1L, 3L -> 3L)
    rawById("SELECT id, n % m AS r FROM div_int", "r") shouldBe
    Map(1L -> "1", 2L -> "1", 3L -> "3")
    // ...and the same projection for `/`, which MUST carry the decimal point — so the row above is
    // shown to be discriminating rather than merely passing.
    rawById("SELECT id, n / m AS q FROM div_int", "q") shouldBe
    Map(1L -> "3.5", 2L -> "2.25", 3L -> "0.375")

    // 🔴 the documented way to get a TRUNCATED quotient, executed — because there is no `DIV`
    // operator and `CAST(n / m AS INTEGER)` is a PARSE ERROR: an arithmetic expression is not yet
    // accepted as the operand of a CAST, of a function or of a CASE branch. That gap is UNFILED —
    // NOT issue #267, which is a different defect (a bare LITERAL operand) and was closed
    // 2026-09-04. The quotient goes into a column and THAT column is cast, which is what
    // `documentation/sql/operators.md` now tells the reader to do.
    doublesById("SELECT id, CAST(c AS INTEGER) AS whole FROM div_int", "whole") shouldBe
    Map(1L -> 3.0, 2L -> 2.0, 3L -> 0.0)
  }

  /** 🔴 A zero divisor is NULL, and the document SURVIVES — the half of the ruling that is a
    * data-loss fix rather than a semantic change, and the reason the guard shipped WITH it.
    *
    * MEASURED on real Elasticsearch 8.18.3 before the ruling, for `m = 0`:
    *
    * {{{
    *   n INTEGER / m   ingest   the script THREW; `ignore_failure` swallowed it, column ABSENT
    *   n INTEGER / m   search   HTTP 400 "all shards failed", `arithmetic_exception: / by zero`
    *   x DOUBLE  / m   ingest   `Infinity` -> HTTP 400, the WHOLE DOCUMENT REJECTED:
    *                             "[double] supports only finite values, but got [Infinity]"
    *   x DOUBLE  / m   search   the string "Infinity" in the result column, and `Infinity > 2`
    *                             matched the row
    * }}}
    *
    * The third line is the one that costs data: it predates this ruling for every `double` column,
    * and making integer division floating would have extended it to integer columns too. So the
    * INSERT below is itself an assertion — on `main` it does not fully land.
    *
    * ⚠️ `documentation/sql/operators.md` has always said *"Engine returns NULL for invalid
    * arithmetic"*. None of the four lines above was NULL. It is true now.
    */
  it should "index the document a zero divisor used to destroy (#382, 2026-09-23)" in {
    val create =
      """CREATE TABLE IF NOT EXISTS div_zero (
        |  id INT,
        |  n INTEGER,
        |  m INTEGER,
        |  x DOUBLE,
        |  c DOUBLE SCRIPT AS (n / m),
        |  d DOUBLE SCRIPT AS (x / m)
        |);""".stripMargin
    assertDdl(System.nanoTime(), client.run(create).futureValue)
    // the assertion is the COUNT: the second row carries `x / 0`, which used to make
    // Elasticsearch reject the whole document
    assertDml(
      System.nanoTime(),
      client
        .run("INSERT INTO div_zero (id, n, m, x) VALUES (1, 7, 2, 5.0), (2, 7, 0, 5.0);")
        .futureValue,
      Some(DmlResult(inserted = 2))
    )

    val stored =
      collectRows(System.nanoTime(), client.run("SELECT id, c, d FROM div_zero").futureValue)
    withClue(s"$stored ") {
      stored.size shouldBe 2
      val byId = stored.map(r => String.valueOf(scalarOf(r, "id")).toDouble.toLong -> r).toMap
      String.valueOf(scalarOf(byId(1L), "c")).toDouble shouldBe 3.5
      String.valueOf(scalarOf(byId(1L), "d")).toDouble shouldBe 2.5
      // the zero-divisor row: NULL, i.e. no value at all -- not `Infinity`, not a lost document
      isNullColumn(byId(2L), "c") shouldBe true
      isNullColumn(byId(2L), "d") shouldBe true
    }

    // the QUERY venue: the whole search used to fail with HTTP 400, so BOTH rows were lost to the
    // caller, not just the one with the zero divisor
    val projected = collectRows(
      System.nanoTime(),
      client.run("SELECT id, n / m AS c FROM div_zero").futureValue
    )
    withClue(s"$projected ") {
      projected.size shouldBe 2
      val byId = projected.map(r => String.valueOf(scalarOf(r, "id")).toDouble.toLong -> r).toMap
      String.valueOf(scalarOf(byId(1L), "c")).toDouble shouldBe 3.5
      isNullColumn(byId(2L), "c") shouldBe true
    }

    // ... and the PREDICATE, where `Infinity > 1` used to MATCH the zero-divisor row
    val filtered = collectRows(
      System.nanoTime(),
      client.run("SELECT id FROM div_zero WHERE x / m > 1").futureValue
    )
    withClue(s"$filtered ") {
      filtered.map(r => String.valueOf(scalarOf(r, "id")).toDouble.toLong).sorted shouldBe Seq(1L)
    }
  }

  /** 🔴 The lead's Ruling B, executed, then overturned for CONCAT (lead, 2026-10-23). A safe cast
    * that FAILS leaves its hoisted local at `null`, and the function wrapping it guarded the raw
    * COLUMN parameter — which is not null — so the null reached the call. MEASURED on real
    * Elasticsearch 8.18.3 over `s = 'abc'`:
    *
    * {{{
    *   CONCAT(TRY_CAST(s AS BIGINT), 'x')   ->  "nullx"     <- the literal text, stored
    *   CONCAT('x', TRY_CAST(s AS BIGINT))   ->  "xnull"
    *   ROUND(TRY_CAST(s AS DOUBLE), 1)      ->  NPE, swallowed by `ignore_failure` => no column
    * }}}
    *
    * The first two are a wrong VALUE — Painless `String.valueOf(null)` — not an absent column, and
    * that is what makes this worth a cluster row: nothing throws, Elasticsearch answers 200, and a
    * `keyword` mapping stores the word `null` as happily as any other. A failed safe cast is a NULL
    * operand: `ROUND` over it is NULL, and `CONCAT` skips it, as DuckDB's `concat` skips a NULL
    * argument (`concat(NULL, 'x')` is `'x'`) — the one rule a query follows too. Ruling B made the
    * whole CONCAT NULL in a computed column only.
    *
    * ⚠️ `'125'` is in the fixture so the row cannot be satisfied by a script that computes nothing:
    * the castable row must still produce the concatenation.
    */
  it should "make a failed safe cast NULL, not the text \"null\" (#382 Ruling B)" in {
    val create =
      """CREATE TABLE IF NOT EXISTS trycast_null (
        |  id INT,
        |  s KEYWORD,
        |  c KEYWORD SCRIPT AS (CONCAT(TRY_CAST(s AS BIGINT), 'x')),
        |  d KEYWORD SCRIPT AS (CONCAT('x', TRY_CAST(s AS BIGINT))),
        |  f DOUBLE SCRIPT AS (ROUND(TRY_CAST(s AS DOUBLE), 1))
        |);""".stripMargin
    assertDdl(System.nanoTime(), client.run(create).futureValue)
    assertDml(
      System.nanoTime(),
      client.run("INSERT INTO trycast_null (id, s) VALUES (1, '125'), (2, 'abc');").futureValue,
      Some(DmlResult(inserted = 2))
    )

    // the castable row: the conversion ran and the call really did concatenate
    val ok = collectRows(
      System.nanoTime(),
      client.run("SELECT id, c, d, f FROM trycast_null WHERE id = 1").futureValue
    )
    withClue(s"$ok ") {
      ok.size shouldBe 1
      String.valueOf(scalarOf(ok.head, "c")) shouldBe "125x"
      String.valueOf(scalarOf(ok.head, "d")) shouldBe "x125"
      String.valueOf(scalarOf(ok.head, "f")).toDouble shouldBe 125.0
    }

    // the UNCASTABLE row: CONCAT skips the NULL operand (DuckDB: `x` and `x`), never the words
    // `nullx` / `xnull`, and ROUND over it is NULL
    val failing = collectRows(
      System.nanoTime(),
      client.run("SELECT id, s, c, d, f FROM trycast_null WHERE id = 2").futureValue
    )
    withClue(s"$failing ") {
      failing.size shouldBe 1
      String.valueOf(scalarOf(failing.head, "s")) shouldBe "abc"
      // read through `scalarOf`, which UNWRAPS Elasticsearch's per-field array: comparing the
      // wrapped value would have made `List("nullx")` pass a negative assertion (issue #382)
      List("c", "d").foreach { k =>
        withClue(s"[$k] ")(String.valueOf(scalarOf(failing.head, k)) shouldBe "x")
      }
      withClue("[f] ")(isNullColumn(failing.head, "f") shouldBe true)
    }

    // 🔴 What the documentation promises about a NULL computed column, measured rather than
    // assumed: the row IS returned by a plain SELECT (above, `failing.size shouldBe 1`) and IS
    // skipped by an existence test, because a null writes no doc value. `c` holds a value on both.
    val existing = collectRows(
      System.nanoTime(),
      client.run("SELECT id FROM trycast_null WHERE f IS NOT NULL").futureValue
    )
    withClue(s"$existing ") {
      existing.map(r => String.valueOf(scalarOf(r, "id")).toDouble.toLong) shouldBe Seq(1L)
    }
    val both = collectRows(
      System.nanoTime(),
      client.run("SELECT id FROM trycast_null WHERE c IS NOT NULL").futureValue
    )
    withClue(s"$both ") {
      both.map(r => String.valueOf(scalarOf(r, "id")).toDouble.toLong).sorted shouldBe Seq(1L, 2L)
    }
  }

  /** 🔴 Issue #382's NULLIF addendum, N1 — executed, because the defect was a script Elasticsearch
    * REFUSED and a `sql` byte pin cannot say that one compiles.
    *
    * `NullIf.argTypes` answered each operand's `out`, which for a schema-resolved identifier is the
    * COLUMN's type — so a cast of a KEYWORD reported KEYWORD, the supertype came out VARCHAR, and
    * the string arm guarded a primitive literal:
    *
    * {{{
    *   def param3 = param2 == null || (0 != null && param2.compareTo(0) == 0) ? null : param2;
    *     class_cast_exception: Cannot cast from [int] to [java.lang.Object].
    * }}}
    *
    * so `CREATE TABLE` itself failed and no document could be indexed. `CAST`, `TRY_CAST` and `::`
    * failed identically, and so did the projection and the predicate venues.
    *
    * ⚠️ `v` is the shape that MOVED while already working: `NULLIF(CAST(raw AS BIGINT), n)` used to
    * take the string arm and compare with `compareTo`, which compiled by the luck of `def` dispatch
    * over two boxed Longs. It now takes the numeric arm its corrected types name — the one
    * `NULLIF(n, 0)` has always used — and the values it produces are asserted here on both sides of
    * the move.
    */
  it should "compile and run NULLIF over a cast, and compute (#382 N1)" in {
    val create =
      """CREATE TABLE IF NOT EXISTS nullif_cast (
        |  id INT,
        |  raw KEYWORD,
        |  n BIGINT,
        |  c BIGINT SCRIPT AS (NULLIF(CAST(raw AS BIGINT), 0)),
        |  t BIGINT SCRIPT AS (NULLIF(TRY_CAST(raw AS BIGINT), 0)),
        |  v BIGINT SCRIPT AS (NULLIF(CAST(raw AS BIGINT), n))
        |);""".stripMargin
    assertDdl(System.nanoTime(), client.run(create).futureValue)
    assertDml(
      System.nanoTime(),
      client
        .run(
          "INSERT INTO nullif_cast (id, raw, n) VALUES (1, '125', 7), (2, '0', 1), (3, '42', 42);"
        )
        .futureValue,
      Some(DmlResult(inserted = 3))
    )

    // the sentinel row is NULL and the others keep their value — two surviving values, so a script
    // that computed nothing, or nulled everything, cannot satisfy this
    intsById("SELECT id, c FROM nullif_cast WHERE id <> 2", "c") shouldBe Map(1L -> 125L, 3L -> 42L)
    intsById("SELECT id, t FROM nullif_cast WHERE id <> 2", "t") shouldBe Map(1L -> 125L, 3L -> 42L)
    // ... and `v` nulls a DIFFERENT row, so the two columns cannot be confused for one another
    intsById("SELECT id, v FROM nullif_cast WHERE id <> 3", "v") shouldBe Map(1L -> 125L, 2L -> 0L)

    val sentinel = collectRows(
      System.nanoTime(),
      client.run("SELECT id, raw, c, t, v FROM nullif_cast WHERE id = 2").futureValue
    )
    withClue(s"$sentinel ") {
      sentinel.size shouldBe 1
      String.valueOf(scalarOf(sentinel.head, "raw")) shouldBe "0"
      List("c", "t").foreach(k =>
        withClue(s"[$k] ")(sentinel.head.get(k).filterNot(v => v == null || v == Nil) shouldBe None)
      )
    }

    // the QUERY venue of the same derivation: a projection and a predicate, on the same table
    val projected = collectRows(
      System.nanoTime(),
      client
        .run("SELECT id, NULLIF(CAST(raw AS BIGINT), 0) AS c FROM nullif_cast WHERE id = 1")
        .futureValue
    )
    withClue(s"$projected ") {
      projected.size shouldBe 1
      String.valueOf(scalarOf(projected.head, "c")).toDouble.toLong shouldBe 125L
    }
    val filtered = collectRows(
      System.nanoTime(),
      client
        .run("SELECT id FROM nullif_cast WHERE NULLIF(CAST(raw AS BIGINT), 0) > 100")
        .futureValue
    )
    withClue(s"$filtered ") {
      filtered.map(r => String.valueOf(scalarOf(r, "id")).toDouble.toLong).sorted shouldBe Seq(1L)
    }
  }

  /** 🔴 Issue #382's NULLIF addendum, N2 — and the half a compile error could not have caught.
    *
    * `arg0` was spliced RAW three times into `$arg0 == null || ($arg1 != null && $comparison) ?
    * null : $arg0`, and `&&` / `||` / `==` all bind tighter than `?:`. `u` was the LOUD symptom
    * (`Cannot cast null to a primitive type [boolean]`), but `w` is the reason this row exists: on
    * the numeric arm the same re-association COMPILED and answered wrongly.
    *
    * {{{
    *   NULLIF(CASE WHEN n > 1 THEN 1 ELSE 2 END, 1)
    *     param2 ? 1 : 2 == 1 ? null : param2 ? 1 : 2      reads as  param2 ? 1 : ((2 == 1) ? …)
    *     n = 5  ->  stored c = 1   where SQL says NULL, HTTP 200
    * }}}
    *
    * ⚠️ `l` is the pre-existing shape whose BYTES moved with the repair (it gains the bound local
    * and is evaluated once instead of twice); its values are asserted so the move is settled on a
    * cluster and not on an emission.
    */
  it should "compile and run NULLIF over a function, and answer NULL where SQL says NULL (#382 N2)" in {
    val create =
      """CREATE TABLE IF NOT EXISTS nullif_fn (
        |  id INT,
        |  s KEYWORD,
        |  n BIGINT,
        |  u KEYWORD SCRIPT AS (NULLIF(UPPER(s), 'X')),
        |  l BIGINT SCRIPT AS (NULLIF(LENGTH(s), 2)),
        |  w BIGINT SCRIPT AS (NULLIF(CASE WHEN n > 1 THEN 1 ELSE 2 END, 1))
        |);""".stripMargin
    assertDdl(System.nanoTime(), client.run(create).futureValue)
    assertDml(
      System.nanoTime(),
      client.run("INSERT INTO nullif_fn (id, s, n) VALUES (1, 'x', 5), (2, 'yy', 0);").futureValue,
      Some(DmlResult(inserted = 2))
    )

    val rows = collectRows(
      System.nanoTime(),
      client.run("SELECT id, s, u, l, w FROM nullif_fn").futureValue
    )
    val byId = rows.map(r => String.valueOf(scalarOf(r, "id")).toDouble.toLong -> r).toMap
    withClue(s"$rows ") {
      byId.keySet shouldBe Set(1L, 2L)
      // id 1: UPPER('x') = 'X' equals the sentinel -> NULL; LENGTH = 1, kept
      byId(1L).get("u").filterNot(v => v == null || v == Nil) shouldBe None
      String.valueOf(scalarOf(byId(1L), "l")).toDouble.toLong shouldBe 1L
      // 🔴 the SILENT one: the CASE yields 1, which IS the sentinel, so SQL says NULL. Before the
      // repair this stored 1.
      byId(1L).get("w").filterNot(v => v == null || v == Nil) shouldBe None

      // id 2: the mirror image, so neither column can be satisfied by a script that always nulls
      String.valueOf(scalarOf(byId(2L), "u")) shouldBe "YY"
      byId(2L).get("l").filterNot(v => v == null || v == Nil) shouldBe None
      String.valueOf(scalarOf(byId(2L), "w")).toDouble.toLong shouldBe 2L
    }

    // the QUERY venue of the same splice
    val projected = collectRows(
      System.nanoTime(),
      client.run("SELECT id, NULLIF(UPPER(s), 'X') AS u FROM nullif_fn WHERE id = 2").futureValue
    )
    withClue(s"$projected ") {
      projected.size shouldBe 1
      String.valueOf(scalarOf(projected.head, "u")) shouldBe "YY"
    }
  }

  /** 🔴 Issue #382, the LEAD RULING of 2026-09-23 — in a computed column, a `NULLIF` that compares
    * TEXT with a NUMBER is a TYPE ERROR, and the engine refuses it instead of building a script
    * around it. A query compares the two as DuckDB does, and a text that spells no number fails
    * that query when its rows are read: the refusal is for the venue where the failure is silent.
    *
    * Executed, because the thing being asserted is that NOTHING is deployed and NOTHING is stored.
    * Before the ruling, the DDL form of this statement answered `200`, created the table, and then
    * the ingest processor threw once per document -- which `ScriptProcessor.ignoreFailure` (`true`
    * by default) swallowed, so the computed column was simply ABSENT from every document with no
    * error anywhere. A `sql` byte pin cannot tell that story; the cluster can.
    *
    * ⚠️ The error is asserted, NOT a stored value: the message has to name the expression, the
    * column and BOTH rendered types, or a future regression that merely produces some other `Left`
    * would satisfy the row (story 21.4's lesson).
    */
  it should "refuse a NULLIF of text and a number in a computed column, and fail the query on a text that spells no number (#382)" in {
    val create =
      """CREATE TABLE IF NOT EXISTS nullif_mismatch (
        |  id INT,
        |  s KEYWORD,
        |  n BIGINT,
        |  c BIGINT SCRIPT AS (NULLIF(s, 0))
        |);""".stripMargin
    val ddl = client.run(create).futureValue
    withClue(s"$ddl ") {
      ddl.isFailure shouldBe true
      val message = String.valueOf(ddl)
      message should include("NULLIF(s, 0)")
      message should include("KEYWORD")
      message should include("BIGINT")
      message should include("Column 'c'")
    }
    // ...and the table it would have created does not exist, so nothing was deployed half-way
    client.indexExists("nullif_mismatch", pattern = false) shouldBe ElasticSuccess(false)

    // The QUERY venue compares them as DuckDB does: the text is read as a BIGINT, so a projection
    // and a predicate are accepted, and this fixture's 'x' and 'yy', which spell no number, fail
    // them when the rows are read. CONTROL: the same NULLIF over the same column, with nothing to
    // convert, answers, so the number literal is the only difference between the two.
    val control = collectRows(
      System.nanoTime(),
      client.run("SELECT id, NULLIF(s, 'x') AS c FROM nullif_fn").futureValue
    ).map(r => String.valueOf(scalarOf(r, "id")).toDouble.toLong -> r).toMap
    withClue(s"$control ") {
      control.keySet shouldBe Set(1L, 2L)
      control(1L).get("c").filterNot(v => v == null || v == Nil) shouldBe None
      String.valueOf(scalarOf(control(2L), "c")) shouldBe "yy"
    }
    // ...and as a predicate: a NULLIF has no column for `exists` to test, the script answers it
    Seq("ISNOTNULL" -> Set(2L), "ISNULL" -> Set(1L)).foreach { case (function, expected) =>
      val sql = s"SELECT id FROM nullif_fn WHERE $function(NULLIF(s, 'x'))"
      withClue(s"[$sql] ") {
        collectRows(System.nanoTime(), client.run(sql).futureValue)
          .map(r => String.valueOf(scalarOf(r, "id")).toDouble.toLong)
          .toSet shouldBe expected
      }
    }

    Seq(
      "SELECT id, NULLIF(s, 0) AS c FROM nullif_fn",
      "SELECT id FROM nullif_fn WHERE ISNOTNULL(NULLIF(s, 0))"
    ).foreach { sql =>
      val thrown = scala.util
        .Try(collectRows(System.nanoTime(), client.run(sql).futureValue))
        .failed
        .getOrElse(fail(s"[$sql] over a text that spells no number was expected to fail"))
      val reported = throwableText(thrown)
      // the comparison's own conversion failing in Elasticsearch, not the engine refusing the
      // statement: a client reports the thrown message or the response body quoting the script
      withClue(s"[$sql] reported failure text was [$reported]: ") {
        reported should include("could not convert string [")
        reported should include("] to BIGINT")
      }
    }

    // 🔴 The temporal-literal edge. `NULLIF(created, '2024-01-15')` and
    // `NULLIF(created, 'yesterday')` are both a date against a string literal, and they are judged
    // apart: the well-formed literal IS the date it spells -- the ONE comparison rule (the lead's
    // ruling of 2026-10-05), read once as the instant it denotes, so the ingest script compares two
    // instants and needs no per-document `String -> temporal` coercion -- while the malformed one
    // is refused by the resolver, which names the literal and the field.
    //
    // (The #382 review had refused the well-formed one too: the script it produced compared a
    // `ZonedDateTime` with a `String` using Painless `==`, always `false`, so the NULLIF returned
    // `created` for every document. It is the comparison that now works, and the STORED values
    // below are what says so.)
    val wellFormed = client
      .run("""CREATE TABLE IF NOT EXISTS nullif_date (
             |  id INT,
             |  created DATE,
             |  c DATE SCRIPT AS (NULLIF(created, '2024-01-15'))
             |);""".stripMargin)
      .futureValue
    withClue(s"$wellFormed ") {
      wellFormed.isSuccess shouldBe true
    }
    assertDml(
      System.nanoTime(),
      client
        .run("INSERT INTO nullif_date (id, created) VALUES (1, '2024-01-15'), (2, '2024-01-16');")
        .futureValue,
      Some(DmlResult(inserted = 2))
    )
    val stored = collectRows(
      System.nanoTime(),
      client.run("SELECT id, c FROM nullif_date ORDER BY id").futureValue
    )
    withClue(s"$stored ") {
      stored.map(_.get("c").map(String.valueOf).filter(_ != "null").map(_.take(10))) shouldBe Seq(
        None,
        Some("2024-01-16")
      )
    }
    client.run("DROP TABLE IF EXISTS nullif_date").futureValue

    val bad = client
      .run("""CREATE TABLE IF NOT EXISTS nullif_date_bad (
             |  id INT,
             |  created DATE,
             |  c DATE SCRIPT AS (NULLIF(created, 'yesterday'))
             |);""".stripMargin)
      .futureValue
    withClue(s"$bad ") {
      bad.isFailure shouldBe true
      val message = String.valueOf(bad)
      // the RESOLVER's message: it names the LITERAL and the FIELD, which the type rule cannot
      message should include("yesterday")
      message should include("'created'")
      message should not include "not supported yet"
    }
    client.indexExists("nullif_date_bad", pattern = false) shouldBe ElasticSuccess(false)
  }

  // ---------------------------------------------------------------------------
  // DROP TABLE
  // ---------------------------------------------------------------------------

  it should "drop a table if it exists" in {
    val create =
      """CREATE TABLE IF NOT EXISTS tmp_drop (
        |  id INT NOT NULL,
        |  value VARCHAR
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(create).futureValue)

    val drop =
      """DROP TABLE IF EXISTS tmp_drop;""".stripMargin

    assertDdl(System.nanoTime(), client.run(drop).futureValue)
  }

  // ---------------------------------------------------------------------------
  // TRUNCATE TABLE
  // ---------------------------------------------------------------------------

  it should "truncate a table" in {
    val create =
      """CREATE TABLE IF NOT EXISTS tmp_truncate (
        |  id INT NOT NULL,
        |  value VARCHAR
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(create).futureValue)

    val insert =
      """INSERT INTO tmp_truncate (id, value) VALUES
        |  (1, 'a'),
        |  (2, 'b'),
        |  (3, 'c');""".stripMargin

    assertDml(System.nanoTime(), client.run(insert).futureValue)

    val truncate = "TRUNCATE TABLE tmp_truncate;"
    assertDdl(System.nanoTime(), client.run(truncate).futureValue)

    // Vérification : SELECT doit renvoyer 0 lignes
    val select = client.run("SELECT * FROM tmp_truncate").futureValue
    assertSelectResult(System.nanoTime(), select)
  }

  // ---------------------------------------------------------------------------
  // ALTER TABLE — ADD COLUMN
  // ---------------------------------------------------------------------------

  it should "add a column IF NOT EXISTS with DEFAULT" in {
    val create =
      """CREATE TABLE IF NOT EXISTS users_alter1 (
        |  id INT NOT NULL,
        |  status VARCHAR
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(create).futureValue)

    val alter =
      """ALTER TABLE users_alter1
        |  ADD COLUMN IF NOT EXISTS age INT DEFAULT 0;""".stripMargin

    assertDdl(System.nanoTime(), client.run(alter).futureValue)

    val table =
      assertShowTable(System.nanoTime(), client.run("SHOW TABLE users_alter1").futureValue)
    table.ddl should include("age INT DEFAULT 0")
  }

  // ---------------------------------------------------------------------------
  // ALTER TABLE — RENAME COLUMN
  // ---------------------------------------------------------------------------

  it should "rename a column" in {
    val create =
      """CREATE TABLE IF NOT EXISTS users_alter2 (
        |  id INT NOT NULL,
        |  name VARCHAR
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(create).futureValue)

    val alter =
      """ALTER TABLE users_alter2
        |  RENAME COLUMN name TO full_name;""".stripMargin

    assertDdl(System.nanoTime(), client.run(alter).futureValue)

    val table =
      assertShowTable(System.nanoTime(), client.run("SHOW TABLE users_alter2").futureValue)
    table.ddl should include("full_name VARCHAR")
  }

  // ---------------------------------------------------------------------------
  // ALTER TABLE — COMMENT
  // ---------------------------------------------------------------------------

  it should "set and drop a column COMMENT" in {
    val create =
      """CREATE TABLE IF NOT EXISTS users_alter3 (
        |  id INT NOT NULL,
        |  status VARCHAR
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(create).futureValue)

    val setComment =
      """ALTER TABLE users_alter3
        |  ALTER COLUMN IF EXISTS status SET COMMENT 'a description';""".stripMargin

    val dropComment =
      """ALTER TABLE users_alter3
        |  ALTER COLUMN IF EXISTS status DROP COMMENT;""".stripMargin

    assertDdl(System.nanoTime(), client.run(setComment).futureValue)
    assertDdl(System.nanoTime(), client.run(dropComment).futureValue)

    val table =
      assertShowTable(System.nanoTime(), client.run("SHOW TABLE users_alter3").futureValue)
    table.ddl should not include "COMMENT 'a description'"
  }

  // ---------------------------------------------------------------------------
  // ALTER TABLE — DEFAULT
  // ---------------------------------------------------------------------------

  it should "set and drop a DEFAULT value on a column" in {
    val create =
      """CREATE TABLE IF NOT EXISTS users_alter4 (
        |  id INT NOT NULL,
        |  status VARCHAR
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(create).futureValue)

    val setDefault =
      """ALTER TABLE users_alter4
        |  ALTER COLUMN status SET DEFAULT 'active';""".stripMargin

    val dropDefault =
      """ALTER TABLE users_alter4
        |  ALTER COLUMN status DROP DEFAULT;""".stripMargin

    assertDdl(System.nanoTime(), client.run(setDefault).futureValue)
    assertDdl(System.nanoTime(), client.run(dropDefault).futureValue)

    val table =
      assertShowTable(System.nanoTime(), client.run("SHOW TABLE users_alter4").futureValue)
    table.ddl should not include "DEFAULT 'active'"
  }

  // ---------------------------------------------------------------------------
  // ALTER TABLE — STRUCT SET FIELDS
  // ---------------------------------------------------------------------------

  it should "alter a STRUCT column with SET FIELDS" in {
    val create =
      """CREATE TABLE IF NOT EXISTS users_alter5 (
        |  id INT NOT NULL,
        |  profile STRUCT FIELDS(
        |    bio VARCHAR,
        |    followers INT,
        |    join_date DATE,
        |    seniority INT SCRIPT AS (DATEDIFF(CURRENT_DATE, profile.join_date, DAY))
        |  )
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(create).futureValue)

    val alter =
      """ALTER TABLE users_alter5
        |  ALTER COLUMN profile SET FIELDS (
        |    bio VARCHAR,
        |    followers INT,
        |    join_date DATE,
        |    seniority INT SCRIPT AS (DATEDIFF(CURRENT_DATE, profile.join_date, DAY)),
        |    reputation DOUBLE DEFAULT 0.0
        |  );""".stripMargin

    assertDdl(System.nanoTime(), client.run(alter).futureValue)

    val table =
      assertShowTable(System.nanoTime(), client.run("SHOW TABLE users_alter5").futureValue)
    table.find("profile.reputation") match {
      case Some(col) =>
        col.dataType shouldBe SQLTypes.Double
        col.defaultValue shouldBe Some(DoubleValue(0.0))
      case _ => fail("Column 'profile.reputation' not found")
    }
    table.defaultPipeline.processors.size shouldBe 3 // added processor to create an artificial primary key
    table.find("users_alter5_id") match {
      case Some(col) =>
        col.dataType shouldBe SQLTypes.Keyword
        col.defaultValue shouldBe Some(IdValue)
        col.processors.size shouldBe 1
      case _ => fail("Column 'users_alter5_id' not found")
    }
  }

  it should "report NO changes when an ALTER leaves every processor untouched" in {
    // 🔴 Story 21.8 Part F.1 — the ALTER pipeline churn, end to end.
    //
    // Nothing gated this: `assertDdl` only checks that the statement SUCCEEDED, and a churning
    // ALTER succeeds. `DdlResult(false)` is the engine saying "no changes detected", and it can
    // only say it when the pipeline diff is EMPTY — so re-issuing an ALTER that changes nothing is
    // the one assertion that observes the churn from outside.
    //
    // The table carries both causes on purpose:
    //   - `seniority … SCRIPT AS (…)` — a script processor, which Elasticsearch stores with no
    //     `field`. On 6.8 the `description` that identified it is dropped, so it came back
    //     anonymous and could never match the column that declared it. 6.8 ONLY.
    //   - `reputation DOUBLE DEFAULT 0.0` — a non-textual stored value, which was read back as the
    //     STRING "0.0". EVERY version, and it renders as `0.0` on both sides of the warning.
    val create =
      """CREATE TABLE IF NOT EXISTS users_alter_churn (
        |  id INT NOT NULL,
        |  join_date DATE,
        |  reputation DOUBLE DEFAULT 0.0,
        |  seniority INT SCRIPT AS (DATEDIFF(CURRENT_DATE, join_date, DAY))
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(create).futureValue)

    val alter =
      "ALTER TABLE users_alter_churn ADD COLUMN IF NOT EXISTS nickname VARCHAR;"

    // 🔴 The positive control. `assertDdl` alone would let this test pass VACUOUSLY: an engine that
    // answered "no changes" to EVERY alter would satisfy the assertion below without ever having
    // created the processors under test, and so would a stale index left by an earlier run, since
    // both statements are IF [NOT] EXISTS. Requiring `true` here means the second call's `false` is
    // a real transition.
    val firstAlter = client.run(alter).futureValue
    renderResults(System.nanoTime(), firstAlter)
    firstAlter.isSuccess shouldBe true
    firstAlter.toOption.get shouldBe DdlResult(true)

    // second time: nothing to do. Before the fix the untouched script processor (6.8) and the
    // untouched numeric default (every version) each reported themselves as changed, so the engine
    // rewrote the pipeline and answered `DdlResult(true)`.
    val res = client.run(alter).futureValue
    renderResults(System.nanoTime(), res)
    res.isSuccess shouldBe true
    res.toOption.get shouldBe DdlResult(false)
  }

  it should "keep the ingest processors a table does not declare across ALTER TABLE" in {
    // A processor added to a table's pipeline outside its declaration belongs to no column. ALTER
    // TABLE compared the live pipeline against the declaration alone, so it diffed that processor
    // as removed and deleted it -- on an ALTER that did not touch the pipeline at all.
    val pipeline = "alter_undeclared_ddl_default_pipeline"
    assertDdl(System.nanoTime(), client.run("DROP TABLE IF EXISTS alter_undeclared").futureValue)
    // a stale pipeline from an earlier run would keep its processors and make the control vacuous
    assertDdl(System.nanoTime(), client.run(s"DROP PIPELINE IF EXISTS $pipeline").futureValue)
    assertDdl(
      System.nanoTime(),
      client
        .run(
          "CREATE TABLE alter_undeclared (id KEYWORD, a INT, b INT, c INT SCRIPT AS (a + b), PRIMARY KEY (id))"
        )
        .futureValue
    )
    assertDdl(
      System.nanoTime(),
      client
        .run(
          s"""ALTER PIPELINE $pipeline (ADD PROCESSOR SET (field = "status", if = "ctx.status == null", ignore_failure = true, value = "active"))"""
        )
        .futureValue
    )

    // a processor added through the Elasticsearch API, with the `separator` Elasticsearch 6 and 7
    // strip from every processor elasticsql renders: there it can only be kept as it is stored
    val split =
      mapper.readTree("""{"split":{"field":"tags","separator":",","ignore_missing":true}}""")
    val pipelines = client.asInstanceOf[PipelineApi]
    def stored(): ObjectNode = pipelines.getPipeline(pipeline) match {
      case ElasticSuccess(Some(json)) => mapper.readTree(json).asInstanceOf[ObjectNode]
      case other                      => fail(s"$other")
    }
    def splitKept(): Boolean = {
      val all = stored().get("processors")
      (0 until all.size()).exists(i => all.get(i) == split)
    }
    // and the pipeline's own keys: a pipeline-level `on_failure` everywhere, `_meta` where the
    // cluster takes it (Elasticsearch 7.10+)
    val onFailure =
      mapper.readTree("""[{"set":{"field":"error","value":"{{ _ingest.on_failure_message }}"}}]""")
    val meta = mapper.readTree("""{"owner":"ops"}""")
    val withMeta = client.asInstanceOf[VersionApi].version match {
      case ElasticSuccess(v) => ElasticsearchVersion.isAtLeast(v, 7, 10)
      case other             => fail(s"$other")
    }
    val withSplit = stored()
    withSplit.get("processors").asInstanceOf[ArrayNode].add(split)
    withSplit.set[ObjectNode]("on_failure", onFailure)
    if (withMeta) withSplit.set[ObjectNode]("_meta", meta)
    pipelines.createPipeline(pipeline, mapper.writeValueAsString(withSplit)) shouldBe
    ElasticSuccess(true)
    def ownKeysKept(): Unit = {
      stored().get("on_failure") shouldBe onFailure
      if (withMeta) stored().get("_meta") shouldBe meta
    }

    def processors(): Seq[Map[String, Any]] =
      assertQueryRows(System.nanoTime(), client.run(s"DESCRIBE PIPELINE $pipeline").futureValue)
    def tmpPipelines(): Seq[String] =
      pipelineNames().map(String.valueOf).filter(_.startsWith("alter_undeclared_tmp_"))
    def row(sql: String): Map[String, Any] = {
      val rows = collectRows(System.nanoTime(), client.run(sql).futureValue)
      rows should have size 1
      rows.head
    }

    // the control: the script, the primary key and the two processors the table does not declare
    val created = processors()
    created should have size 4
    created.count(_("field") == "status") shouldBe 1
    splitKept() shouldBe true
    ownKeysKept()

    // an ALTER that changes no processor the table declares
    val unrelated = client.run("ALTER TABLE alter_undeclared ADD COLUMN note KEYWORD").futureValue
    renderResults(System.nanoTime(), unrelated)
    unrelated.isSuccess shouldBe true
    unrelated.toOption.get shouldBe DdlResult(true)
    val kept = processors()
    kept should have size 4
    kept.count(_("field") == "status") shouldBe 1
    splitKept() shouldBe true
    ownKeysKept()
    tmpPipelines() shouldBe empty

    // RUN-level: the index runs the live pipeline, the computed column AND the kept processor
    assertDml(
      System.nanoTime(),
      client.run("INSERT INTO alter_undeclared (id, a, b) VALUES ('r1', 1, 2)").futureValue,
      Some(DmlResult(inserted = 1))
    )
    val r1 = row("SELECT c, status FROM alter_undeclared WHERE id = 'r1'")
    String.valueOf(scalarOf(r1, "c")).toDouble shouldBe 3.0
    String.valueOf(scalarOf(r1, "status")) shouldBe "active"

    // an ALTER that removes a processor the table declares removes that one only
    assertDdl(
      System.nanoTime(),
      client.run("ALTER TABLE alter_undeclared DROP COLUMN c").futureValue
    )
    val dropped = processors()
    dropped.exists(_("processor_type") == "script") shouldBe false
    dropped.count(_("field") == "status") shouldBe 1
    // the pipeline was rewritten for the dropped script: the split and the pipeline's own keys
    // are written as they are stored
    splitKept() shouldBe true
    ownKeysKept()
    tmpPipelines() shouldBe empty

    assertDml(
      System.nanoTime(),
      client.run("INSERT INTO alter_undeclared (id, a, b) VALUES ('r2', 3, 4)").futureValue,
      Some(DmlResult(inserted = 1))
    )
    val r2 = row("SELECT status FROM alter_undeclared WHERE id = 'r2'")
    String.valueOf(scalarOf(r2, "status")) shouldBe "active"
  }

  // ---------------------------------------------------------------------------
  // ALTER TABLE — NOT NULL
  // ---------------------------------------------------------------------------

  it should "set and drop NOT NULL on a column" in {
    val create =
      """CREATE TABLE IF NOT EXISTS users_alter6 (
        |  id INT,
        |  status VARCHAR
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(create).futureValue)

    val setNotNull =
      """ALTER TABLE users_alter6
        |  ALTER COLUMN status SET NOT NULL;""".stripMargin

    val dropNotNull =
      """ALTER TABLE users_alter6
        |  ALTER COLUMN status DROP NOT NULL;""".stripMargin

    assertDdl(System.nanoTime(), client.run(setNotNull).futureValue)
    assertDdl(System.nanoTime(), client.run(dropNotNull).futureValue)

    val table =
      assertShowTable(System.nanoTime(), client.run("SHOW TABLE users_alter6").futureValue)
    table.find("status") match {
      case Some(col) => col.nullable shouldBe true
      case _         => fail("Column 'status' not found")
    }
  }

  // ---------------------------------------------------------------------------
  // ALTER TABLE — TYPE CHANGE (UNSAFE → migration)
  // ---------------------------------------------------------------------------

  it should "change a column data type (UNSAFE → migration)" in {
    val create =
      """CREATE TABLE IF NOT EXISTS users_alter7 (
        |  id INT NOT NULL,
        |  status VARCHAR
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(create).futureValue)

    val alter =
      """ALTER TABLE users_alter7
        |  ALTER COLUMN id SET DATA TYPE BIGINT;""".stripMargin

    assertDdl(System.nanoTime(), client.run(alter).futureValue)

    val table =
      assertShowTable(System.nanoTime(), client.run("SHOW TABLE users_alter7").futureValue)
    table.ddl should include("id BIGINT NOT NULL")
  }

  // ---------------------------------------------------------------------------
  // ALTER TABLE — multi-alteration
  // ---------------------------------------------------------------------------

  it should "apply multiple alterations in a single ALTER TABLE statement" in {
    val create =
      """CREATE TABLE IF NOT EXISTS users_alter8 (
        |  id INT NOT NULL,
        |  name VARCHAR,
        |  status VARCHAR,
        |  profile STRUCT FIELDS(
        |    description VARCHAR,
        |    visibility BOOLEAN
        |  )
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(create).futureValue)

    val alter =
      """ALTER TABLE users_alter8 (
        |  ADD COLUMN IF NOT EXISTS age INT DEFAULT 0,
        |  RENAME COLUMN name TO full_name,
        |  ALTER COLUMN IF EXISTS status SET DEFAULT 'active',
        |  ALTER COLUMN IF EXISTS profile SET FIELDS (
        |    description VARCHAR DEFAULT 'N/A',
        |    visibility BOOLEAN DEFAULT true
        |  )
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(alter).futureValue)

    val table =
      assertShowTable(System.nanoTime(), client.run("SHOW TABLE users_alter8").futureValue)

    table.ddl should include("age INT DEFAULT 0")
    table.ddl should include("full_name VARCHAR")
    table.ddl should include("status VARCHAR DEFAULT 'active'")
    table.ddl should include("description VARCHAR DEFAULT 'N/A'")
    table.ddl should include("visibility BOOLEAN DEFAULT true")
  }

  it should "list all tables" in {
    val tables = assertQueryRows(System.nanoTime(), client.run("SHOW TABLES").futureValue)
    tables should not be empty
    for {
      table <- tables
    } {
      table should contain key "name"
      table should contain key "type"
    }
  }

  // ===========================================================================
  // 3. DML — INSERT / UPDATE / DELETE
  // ===========================================================================

  behavior of "DML statements"

  // ---------------------------------------------------------------------------
  // INSERT
  // ---------------------------------------------------------------------------

  it should "insert rows into a table and return a DmlResult" in {
    val create =
      """CREATE TABLE IF NOT EXISTS dml_users (
        |  id INT NOT NULL,
        |  name VARCHAR,
        |  age INT
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(create).futureValue)

    val insert =
      """INSERT INTO dml_users (id, name, age) VALUES
        |  (1, 'Alice', 30),
        |  (2, 'Bob',   40),
        |  (3, 'Chloe', 25);""".stripMargin

    val res = client.run(insert).futureValue
    assertDml(System.nanoTime(), res)

    val dml = res.toOption.get.asInstanceOf[DmlResult]
    dml.inserted shouldBe 3

    // Vérification via SELECT
    val select = client.run("SELECT * FROM dml_users ORDER BY id ASC").futureValue
    assertSelectResult(System.nanoTime(), select)
  }

  // ---------------------------------------------------------------------------
  // UPDATE
  // ---------------------------------------------------------------------------

  it should "update rows using UPDATE ... WHERE and return a DmlResult" in {
    val create =
      """CREATE TABLE IF NOT EXISTS dml_accounts (
        |  id INT NOT NULL,
        |  owner KEYWORD,
        |  balance DOUBLE
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(create).futureValue)

    val insert =
      """INSERT INTO dml_accounts (id, owner, balance) VALUES
        |  (1, 'Alice', 100.00),
        |  (2, 'Bob',   50.00),
        |  (3, 'Chloe', 75.00);""".stripMargin

    assertDml(System.nanoTime(), client.run(insert).futureValue)

    val update =
      """UPDATE dml_accounts
        |SET balance = 125
        |WHERE owner = 'Alice';""".stripMargin

    val res = client.run(update).futureValue
    assertDml(System.nanoTime(), res)

    val dml = res.toOption.get.asInstanceOf[DmlResult]
    dml.updated should be >= 1L

    // Vérification via SELECT
    val select =
      """SELECT owner, balance
        |FROM dml_accounts
        |WHERE owner = 'Alice';""".stripMargin

    val q = client.run(select).futureValue
    assertSelectResult(System.nanoTime(), q)
  }

  // ---------------------------------------------------------------------------
  // UPDATE with scripts
  // ---------------------------------------------------------------------------

  it should "update rows using scripted SET clauses and return a DmlResult" in {
    val create =
      """CREATE TABLE IF NOT EXISTS dml_products (
        |  id INT NOT NULL,
        |  name KEYWORD,
        |  price DOUBLE,
        |  category KEYWORD,
        |  updated_at DATETIME
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(create).futureValue)

    val insert =
      """INSERT INTO dml_products (id, name, price, category) VALUES
        |  (1, 'Laptop',  1000.00, 'Electronics'),
        |  (2, 'T-Shirt',   25.00, 'Clothing'),
        |  (3, 'Phone',    800.00, 'Electronics');""".stripMargin

    assertDml(System.nanoTime(), client.run(insert).futureValue)

    val update =
      """UPDATE dml_products
        |SET price = price * 1.1, updated_at = CURRENT_TIMESTAMP
        |WHERE category = 'Electronics';""".stripMargin

    val res = client.run(update).futureValue
    assertDml(System.nanoTime(), res)

    val dml = res.toOption.get.asInstanceOf[DmlResult]
    dml.updated should be >= 1L

    // Verify via SELECT that prices were increased and updated_at is set
    val select =
      """SELECT id, price, updated_at
        |FROM dml_products
        |WHERE category = 'Electronics'
        |ORDER BY id ASC;""".stripMargin

    val rows = collectRows(System.nanoTime(), client.run(select).futureValue)
    rows should have size 2

    // id=1 Laptop: 1000.0 * 1.1 = 1100.0 — id=3 Phone: 800.0 * 1.1 = 880.0
    rows.zipWithIndex.foreach { case (row, i) =>
      val price = row("price") match {
        case d: Double => d
        case n: Number => n.doubleValue()
      }
      val originalPrice = if (i == 0) 1000.0 else 800.0
      price shouldBe (originalPrice * 1.1) +- 0.01

      // updated_at must be set by the CURRENT_TIMESTAMP script
      row.get("updated_at") shouldBe defined
    }
  }

  // ---------------------------------------------------------------------------
  // DELETE
  // ---------------------------------------------------------------------------

  it should "delete rows using DELETE ... WHERE and return a DmlResult" in {
    val create =
      """CREATE TABLE IF NOT EXISTS dml_logs (
        |  id INT NOT NULL,
        |  level KEYWORD,
        |  message VARCHAR
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(create).futureValue)

    val insert =
      """INSERT INTO dml_logs (id, level, message) VALUES
        |  (1, 'INFO',  'started'),
        |  (2, 'ERROR', 'failed'),
        |  (3, 'INFO',  'running');""".stripMargin

    assertDml(System.nanoTime(), client.run(insert).futureValue)

    val delete =
      """DELETE FROM dml_logs
        |WHERE level = 'ERROR';""".stripMargin

    val res = client.run(delete).futureValue
    assertDml(System.nanoTime(), res)

    val dml = res.toOption.get.asInstanceOf[DmlResult]
    dml.deleted shouldBe 1L

    // Vérification via SELECT
    val select =
      """SELECT id, level
        |FROM dml_logs
        |ORDER BY id ASC;""".stripMargin

    val q = client.run(select).futureValue
    assertSelectResult(System.nanoTime(), q)
  }

  // ---------------------------------------------------------------------------
  // INSERT + UPDATE + DELETE chain
  // ---------------------------------------------------------------------------

  it should "support a full DML lifecycle: INSERT → UPDATE → DELETE" in {
    val create =
      """CREATE TABLE IF NOT EXISTS dml_chain (
        |  id INT NOT NULL,
        |  value INT
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(create).futureValue)

    val insert =
      """INSERT INTO dml_chain (id, value) VALUES
        |  (1, 10),
        |  (2, 20),
        |  (3, 30);""".stripMargin

    assertDml(System.nanoTime(), client.run(insert).futureValue)

    val update =
      """UPDATE dml_chain
        |SET value = 50
        |WHERE id IN (1, 3);""".stripMargin

    assertDml(System.nanoTime(), client.run(update).futureValue)

    val delete =
      """DELETE FROM dml_chain
        |WHERE value > 40;""".stripMargin

    assertDml(System.nanoTime(), client.run(delete).futureValue)

    // Vérification finale
    val select = client.run("SELECT * FROM dml_chain ORDER BY id ASC").futureValue
    assertSelectResult(System.nanoTime(), select)
  }

  // ---------------------------------------------------------------------------
  // COPY INTO integration test
  // ---------------------------------------------------------------------------

  it should "support COPY INTO for JSONL and JSON_ARRAY formats" in {
    // 1. Create table with primary key
    val create =
      """CREATE TABLE IF NOT EXISTS copy_into_test (
        |  uuid KEYWORD NOT NULL,
        |  name VARCHAR,
        |  birthDate DATE,
        |  childrenCount INT,
        |  PRIMARY KEY (uuid)
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(create).futureValue)

    // 2. Prepare sample documents
    val persons = List(
      """{"uuid": "A12", "name": "Homer Simpson", "birthDate": "1967-11-21", "childrenCount": 0}""",
      """{"uuid": "A14", "name": "Moe Szyslak", "birthDate": "1967-11-21", "childrenCount": 0}""",
      """{"uuid": "A16", "name": "Barney Gumble", "birthDate": "1969-05-09", "childrenCount": 2}"""
    )

    // 3. Create a temporary JSONL file
    val jsonlFile = java.io.File.createTempFile("copy_into_jsonl", ".jsonl")
    jsonlFile.deleteOnExit()
    val writer1 = new java.io.PrintWriter(jsonlFile)
    persons.foreach(writer1.println)
    writer1.close()

    // 4. COPY INTO using JSONL (format inferred)
    val copyJsonl =
      s"""COPY INTO copy_into_test FROM "${jsonlFile.getAbsolutePath}";"""

    val jsonlResult = client.run(copyJsonl).futureValue
    assertDml(System.nanoTime(), jsonlResult, Some(DmlResult(inserted = persons.size)))

    // 5. Create a temporary JSON_ARRAY file
    val jsonArrayFile = java.io.File.createTempFile("copy_into_array", ".json")
    jsonArrayFile.deleteOnExit()
    val writer2 = new java.io.PrintWriter(jsonArrayFile)
    writer2.println("[")
    writer2.println(persons.mkString(",\n"))
    writer2.println("]")
    writer2.close()

    // 6. COPY INTO using JSON_ARRAY
    val copyArray =
      s"""COPY INTO copy_into_test FROM "${jsonArrayFile.getAbsolutePath}" FILE_FORMAT = JSON_ARRAY ON CONFLICT DO UPDATE;"""

    val arrayResult = client.run(copyArray).futureValue
    assertDml(System.nanoTime(), arrayResult, Some(DmlResult(inserted = persons.size)))

    // 7. Final verification: SELECT all documents
    val select = client.run("SELECT * FROM copy_into_test ORDER BY uuid ASC").futureValue
    assertSelectResult(
      System.nanoTime(),
      select,
      Seq(
        Map(
          "uuid"          -> "A12",
          "name"          -> "Homer Simpson",
          "birthDate"     -> LocalDate.parse("1967-11-21"),
          "childrenCount" -> 0
        ),
        Map(
          "uuid"          -> "A14",
          "name"          -> "Moe Szyslak",
          "birthDate"     -> LocalDate.parse("1967-11-21"),
          "childrenCount" -> 0
        ),
        Map(
          "uuid"          -> "A16",
          "name"          -> "Barney Gumble",
          "birthDate"     -> LocalDate.parse("1969-05-09"),
          "childrenCount" -> 2
        )
      )
    )
  }

  // ---------------------------------------------------------------------------
  // Composite PRIMARY KEY
  // ---------------------------------------------------------------------------

  it should "store every row of a table with a composite PRIMARY KEY under its composite _id" in {
    // The key's `_id` template was ONE mustache variable (`{{country\|\|city}}`), which resolves to
    // nothing: every document was rejected ("if _id is specified it must not be empty") while
    // CREATE reported success. The key is declared in NON-alphabetical order and ('X', 'X') repeats
    // a value, so an `_id` built in another order, or from a de-duplicated set, shows.
    val create =
      """CREATE TABLE IF NOT EXISTS dml_cities (
        |  country KEYWORD NOT NULL,
        |  city KEYWORD NOT NULL,
        |  population INT,
        |  PRIMARY KEY (country, city)
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(create).futureValue)

    val insert =
      """INSERT INTO dml_cities (country, city, population) VALUES
        |  ('FR', 'Paris',  100),
        |  ('FR', 'Lyon',    50),
        |  ('DE', 'Berlin',  80),
        |  ('X',  'X',        1);""".stripMargin

    assertDml(System.nanoTime(), client.run(insert).futureValue, Some(DmlResult(inserted = 4)))

    def stored(): Seq[Map[String, Any]] =
      collectRows(
        System.nanoTime(),
        client.run("SELECT country, city, population FROM dml_cities").futureValue
      )

    def rows(values: (String, String, Int)*): Seq[Map[String, Any]] =
      values.map { case (country, city, population) =>
        Map("country" -> country, "city" -> city, "population" -> population)
      }

    stored() should contain theSameElementsAs rows(
      ("FR", "Paris", 100),
      ("FR", "Lyon", 50),
      ("DE", "Berlin", 80),
      ("X", "X", 1)
    )

    // Each row sits under the `_id` the key names: its values, in the declared order. Read through
    // a SEARCH by a client that surfaces `_id`, not a GET by id: the Jest client puts the id in the
    // URL unencoded, and `|` is illegal in a URI path.
    val withDocumentId: ElasticClientApi =
      java.util.ServiceLoader
        .load(classOf[ElasticClientSpi])
        .iterator()
        .next()
        .client(
          ConfigFactory
            .parseString("elastic.include-document-id = true")
            .withFallback(elasticConfig)
        )
    withDocumentId.search(SelectStatement("SELECT country, city FROM dml_cities"))(
      NativeContext
    ) match {
      case ElasticSuccess(response) =>
        response.results.map(row => row("_id")) should contain theSameElementsAs Seq(
          "FR||Paris",
          "FR||Lyon",
          "DE||Berlin",
          "X||X"
        )
        response.results.foreach { row =>
          row("_id") shouldBe s"${row("country")}||${row("city")}"
        }
      case other => fail(s"cannot read the _id of dml_cities: $other")
    }

    // ON CONFLICT DO UPDATE addresses a row by the `_id` the BULK path builds, so it must be the
    // pipeline's: an upsert under any other `_id` ADDS a row instead of updating one.
    val upsert =
      """INSERT INTO dml_cities (country, city, population) VALUES
        |  ('FR', 'Paris', 101),
        |  ('X',  'X',       2)
        |ON CONFLICT DO UPDATE;""".stripMargin

    assertDml(System.nanoTime(), client.run(upsert).futureValue, Some(DmlResult(inserted = 2)))

    stored() should contain theSameElementsAs rows(
      ("FR", "Paris", 101),
      ("FR", "Lyon", 50),
      ("DE", "Berlin", 80),
      ("X", "X", 2)
    )
  }

  // ===========================================================================
  // 4. DQL — SELECT, JOIN, UNNEST, GROUP BY, HAVING, ORDER BY, LIMIT/OFFSET,
  //          functions, window functions, nested fields, UNION ALL
  // ===========================================================================

  behavior of "DQL statements"

  // ---------------------------------------------------------------------------
  // Setup for DQL tests: base table with nested fields
  // ---------------------------------------------------------------------------

  it should "prepare DQL test data" in {
    val create =
      """CREATE TABLE IF NOT EXISTS dql_users (
        |  id INT NOT NULL,
        |  name VARCHAR FIELDS(
        |    raw KEYWORD
        |  ) OPTIONS (fielddata = true),
        |  age INT,
        |  birthdate DATE,
        |  profile STRUCT FIELDS(
        |    city VARCHAR OPTIONS (fielddata = true),
        |    followers INT
        |  )
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(create).futureValue)

    val insert =
      """INSERT INTO dql_users (id, name, age, birthdate, profile) VALUES
        |  (1, 'Alice', 30, '1994-01-01', {city = "Paris", followers = 100}),
        |  (2, 'Bob',   40, '1984-05-10', {city = "Lyon",  followers = 50}),
        |  (3, 'Chloe', 25, '1999-07-20', {city = "Paris", followers = 200}),
        |  (4, 'David', 50, '1974-03-15', {city = "Marseille", followers = 10});
        |""".stripMargin

    assertDml(System.nanoTime(), client.run(insert).futureValue, Some(DmlResult(inserted = 4)))
  }

  // ---------------------------------------------------------------------------
  // SELECT simple + alias + nested fields
  // ---------------------------------------------------------------------------

  it should "execute a simple SELECT with aliases and nested fields" in {
    val sql =
      """SELECT id,
        |       name AS full_name,
        |       profile.city AS city,
        |       profile.followers AS followers
        |FROM dql_users
        |ORDER BY id ASC;""".stripMargin

    // SCHEMA-2 (D9, #418 part 2): the projection's columns only -- the parent `profile` its dotted
    // columns read is no longer leaked into the row
    val res = client.run(sql).futureValue
    assertSelectResult(
      System.nanoTime(),
      res,
      Seq(
        Map(
          "id"        -> 1,
          "full_name" -> "Alice",
          "city"      -> "Paris",
          "followers" -> 100
        ),
        Map(
          "id"        -> 2,
          "full_name" -> "Bob",
          "city"      -> "Lyon",
          "followers" -> 50
        ),
        Map(
          "id"        -> 3,
          "full_name" -> "Chloe",
          "city"      -> "Paris",
          "followers" -> 200
        ),
        Map(
          "id"        -> 4,
          "full_name" -> "David",
          "city"      -> "Marseille",
          "followers" -> 10
        )
      )
    )
  }

  // ---------------------------------------------------------------------------
  // UNION ALL
  // ---------------------------------------------------------------------------

  it should "execute a UNION ALL query" in {
    val sql =
      """SELECT id, name FROM dql_users WHERE age > 30
        |UNION ALL
        |SELECT id, name FROM dql_users WHERE age <= 30;""".stripMargin

    val res = client.run(sql).futureValue
    assertSelectResult(
      System.nanoTime(),
      res,
      Seq(
        Map("id" -> 2, "name" -> "Bob"),
        Map("id" -> 4, "name" -> "David"),
        Map("id" -> 1, "name" -> "Alice"),
        Map("id" -> 3, "name" -> "Chloe")
      )
    )
  }

  // ---------------------------------------------------------------------------
  // JOIN + UNNEST
  // ---------------------------------------------------------------------------

  it should "execute a JOIN with UNNEST on array of structs" in {
    val create =
      """CREATE TABLE IF NOT EXISTS dql_orders (
        |  id INT NOT NULL,
        |  customer_id INT,
        |  items ARRAY<STRUCT> FIELDS(
        |    product VARCHAR OPTIONS (fielddata = true),
        |    quantity INT,
        |    price DOUBLE
        |  ) OPTIONS (include_in_parent = false)
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(create).futureValue)

    val table = assertShowTable(System.nanoTime(), client.run("SHOW TABLE dql_orders").futureValue)
    table.ddl should include("items ARRAY<STRUCT> FIELDS")

    val insert =
      """INSERT INTO dql_orders (id, customer_id, items) VALUES
        |  (1, 1, [ { product = "A", quantity = 2, price = 10.0 },
        |           { product = "B", quantity = 1, price = 20.0 } ]),
        |  (2, 2, [ { product = "C", quantity = 3, price = 5.0 } ]);""".stripMargin

    assertDml(System.nanoTime(), client.run(insert).futureValue, Some(DmlResult(inserted = 2)))

    val sql =
      """SELECT
        | o.id,
        | oi.product,
        | oi.quantity,
        | SUM(oi.price * oi.quantity) OVER (PARTITION BY o.id) AS total_price
        |FROM dql_orders o
        |JOIN UNNEST(o.items) AS oi
        |WHERE oi.quantity >= 1
        |ORDER BY o.id ASC;""".stripMargin

    val res = client.run(sql).futureValue
    assertSelectResult(
      System.nanoTime(),
      res,
      Seq(
        Map(
          "id"          -> 1,
          "oi.product"  -> "A",
          "oi.quantity" -> 2,
          "total_price" -> 40.0
        ),
        Map(
          "id"          -> 1,
          "oi.product"  -> "B",
          "oi.quantity" -> 1,
          "total_price" -> 40.0
        ),
        Map(
          "id"          -> 2,
          "oi.product"  -> "C",
          "oi.quantity" -> 3,
          "total_price" -> 15.0
        )
      )
    )
  }

  // ---------------------------------------------------------------------------
  // WHERE — complex conditions
  // ---------------------------------------------------------------------------

  it should "support WHERE with complex logical and comparison operators" in {
    val sql =
      """SELECT id, name, age
        |FROM dql_users
        |WHERE (age > 20 AND profile.followers >= 100)
        |   OR (profile.city = 'Lyon' AND age < 50)
        |ORDER BY age DESC;""".stripMargin

    val res = client.run(sql).futureValue
    assertSelectResult(
      System.nanoTime(),
      res,
      Seq(
        // Bob by the second branch: `city` is analyzed, and its value is compared, not its terms
        Map("id" -> 2, "name" -> "Bob", "age"   -> 40),
        Map("id" -> 1, "name" -> "Alice", "age" -> 30),
        Map("id" -> 3, "name" -> "Chloe", "age" -> 25)
      )
    )
  }

  // ---------------------------------------------------------------------------
  // ORDER BY + LIMIT + OFFSET
  // ---------------------------------------------------------------------------

  it should "support ORDER BY with multiple fields, LIMIT and OFFSET" in {
    val sql =
      """SELECT id, name, age
        |FROM dql_users
        |ORDER BY age DESC, name ASC
        |LIMIT 2 OFFSET 1;""".stripMargin

    val res = client.run(sql).futureValue
    assertSelectResult(System.nanoTime(), res)
  }

  // ---------------------------------------------------------------------------
  // GROUP BY + HAVING
  // ---------------------------------------------------------------------------

  it should "support GROUP BY with aggregations and HAVING" in {
    val sql =
      """SELECT profile.city AS city,
        |       COUNT(*) AS cnt,
        |       AVG(age) AS avg_age
        |FROM dql_users
        |GROUP BY profile.city
        |HAVING COUNT(*) >= 1
        |ORDER BY COUNT(*) DESC;""".stripMargin

    val res = client.run(sql).futureValue
    assertSelectResult(System.nanoTime(), res)
  }

  // ---------------------------------------------------------------------------
  // Issues #54 / #223 (BIDC-2) — buckets_path and aggregation naming, bucket-pipeline scripts.
  // A dedicated table: `Nice` has a single user with NO age, so every MAX/MIN over `age` is
  // missing for that bucket — the null-metric contract (AC 4b) needs such a bucket, and adding it
  // to `dql_users` would move every 4-row oracle above.
  // ---------------------------------------------------------------------------

  it should "prepare the aggregation-naming test data (issues #54 / #223)" in {
    val create =
      """CREATE TABLE IF NOT EXISTS having_naming (
        |  id INT NOT NULL,
        |  city KEYWORD,
        |  name KEYWORD,
        |  age INT,
        |  birthdate DATE
        |);""".stripMargin
    assertDdl(System.nanoTime(), client.run(create).futureValue)

    val insert =
      """INSERT INTO having_naming (id, city, name, age, birthdate) VALUES
        |  (1, 'Paris',     'Alice', 30, '1994-01-01'),
        |  (2, 'Lyon',      'Bob',   40, '1984-05-10'),
        |  (3, 'Paris',     'Chloe', 25, '1999-07-20'),
        |  (4, 'Marseille', 'David', 50, '1974-03-15');""".stripMargin
    assertDml(System.nanoTime(), client.run(insert).futureValue, Some(DmlResult(inserted = 4)))

    val insertNoAge =
      """INSERT INTO having_naming (id, city, name, birthdate) VALUES
        |  (5, 'Nice', 'Eve', '2000-01-01');""".stripMargin
    assertDml(System.nanoTime(), client.run(insertNoAge).futureValue, Some(DmlResult(inserted = 1)))
  }

  it should "filter on an un-aliased HAVING COUNT(field) exactly like the aliased form (issue #54)" in {
    val expected = Seq(Map("city" -> "Paris", "cnt" -> 2))
    val aliased =
      """SELECT city, COUNT(name) AS cnt FROM having_naming
        |GROUP BY city HAVING cnt > 1;""".stripMargin
    assertSelectResult(System.nanoTime(), client.run(aliased).futureValue, expected)

    val unaliased =
      """SELECT city, COUNT(name) AS cnt FROM having_naming
        |GROUP BY city HAVING COUNT(name) > 1;""".stripMargin
    assertSelectResult(System.nanoTime(), client.run(unaliased).futureValue, expected)

    // The aggregate exists only in HAVING: it is created for the filter and hidden from the rows.
    val havingOnly =
      """SELECT city FROM having_naming
        |GROUP BY city HAVING COUNT(name) > 1;""".stripMargin
    assertSelectResult(
      System.nanoTime(),
      client.run(havingOnly).futureValue,
      Seq(Map("city" -> "Paris"))
    )
  }

  it should "keep two aggregates over the same field apart in HAVING (issue #54)" in {
    // COUNT(age) >= 1 holds for every city but Nice; only Marseille has MAX(age) > 45. Before the
    // fix both aggregates were named `age`, the second was dropped, and the count stood in for the
    // max — `1 >= 1 && 1 > 45` — so no city qualified.
    val sql =
      """SELECT city FROM having_naming
        |GROUP BY city HAVING COUNT(age) >= 1 AND MAX(age) > 45;""".stripMargin
    assertSelectResult(
      System.nanoTime(),
      client.run(sql).futureValue,
      Seq(Map("city" -> "Marseille"))
    )
  }

  it should "filter on HAVING over a transformed aggregate (issue #223)" in {
    // MAX(YEAR(birthdate)): Paris 1999, Lyon 1984, Marseille 1974, Nice 2000.
    val year =
      """SELECT city, COUNT(*) AS cnt FROM having_naming
        |GROUP BY city HAVING MAX(YEAR(birthdate)) > 1990;""".stripMargin
    assertSelectResult(
      System.nanoTime(),
      client.run(year).futureValue,
      Seq(Map("city" -> "Paris", "cnt" -> 2), Map("city" -> "Nice", "cnt" -> 1))
    )

    // OR across a transformed aggregate and a count: Paris by count, Marseille by MAX(ABS(age));
    // Nice has no age, so its MAX(ABS(age)) is missing and its count is 1 — it must NOT pass.
    val or =
      """SELECT city FROM having_naming
        |GROUP BY city HAVING MAX(ABS(age)) > 45 OR COUNT(*) > 1;""".stripMargin
    assertSelectResult(
      System.nanoTime(),
      client.run(or).futureValue,
      Seq(Map("city" -> "Paris"), Map("city" -> "Marseille"))
    )
  }

  it should "sort buckets by an aggregate over a transform (issue #223)" in {
    // MAX(ABS(age)): Marseille 50, Lyon 40, Paris 30 — distinct values, so the order is exact;
    // Nice's is missing and sorts last.
    val sql =
      """SELECT city FROM having_naming
        |GROUP BY city ORDER BY MAX(ABS(age)) DESC;""".stripMargin
    val rows = collectRows(System.nanoTime(), client.run(sql).futureValue)
    rows.map(_("city")) shouldBe Seq("Marseille", "Lyon", "Paris", "Nice")
  }

  it should "never let a bucket whose compared metric is missing pass a HAVING comparison (AC 4b)" in {
    // Nice's MAX(age) has no value. Whatever the runtime hands the bucket_selector for it, the
    // guarded script yields false: the bucket is dropped by BOTH directions of the comparison, and
    // the request does not fail.
    val expected = Seq(Map("city" -> "Paris"), Map("city" -> "Lyon"), Map("city" -> "Marseille"))
    val above =
      """SELECT city FROM having_naming
        |GROUP BY city HAVING MAX(age) > 0;""".stripMargin
    assertSelectResult(System.nanoTime(), client.run(above).futureValue, expected)
    val below =
      """SELECT city FROM having_naming
        |GROUP BY city HAVING MAX(age) < 1000;""".stripMargin
    assertSelectResult(System.nanoTime(), client.run(below).futureValue, expected)
  }

  it should "compute arithmetic over aggregates as a bucket_script (issue #54)" in {
    // The operands are created as their own (hidden) aggregations and read as params; the value is
    // a double, as every bucket_script result is.
    val range =
      """SELECT city, MAX(age) - MIN(age) AS age_range FROM having_naming
        |WHERE age IS NOT NULL
        |GROUP BY city ORDER BY city ASC;""".stripMargin
    assertSelectResult(
      System.nanoTime(),
      client.run(range).futureValue,
      Seq(
        Map("city" -> "Lyon", "age_range"      -> 0.0),
        Map("city" -> "Marseille", "age_range" -> 0.0),
        Map("city" -> "Paris", "age_range"     -> 5.0)
      )
    )

    // An operand that is also a SELECT item resolves to that item's alias — one aggregation, two uses.
    val shared =
      """SELECT city, MAX(age) AS oldest, MAX(age) - MIN(age) AS age_range FROM having_naming
        |WHERE age IS NOT NULL
        |GROUP BY city ORDER BY city ASC;""".stripMargin
    assertSelectResult(
      System.nanoTime(),
      client.run(shared).futureValue,
      Seq(
        Map("city" -> "Lyon", "oldest"      -> 40.0, "age_range" -> 0.0),
        Map("city" -> "Marseille", "oldest" -> 50.0, "age_range" -> 0.0),
        Map("city" -> "Paris", "oldest"     -> 30.0, "age_range" -> 5.0)
      )
    )
  }

  it should "filter on a bucket_script through its alias (R2-1)" in {
    // The bucket_selector reads the sibling pipeline aggregation by name; only Paris (30 - 25 = 5)
    // clears 3. Before the fix the alias was a bare name, the selector was dropped, all came back.
    val sql =
      """SELECT city, MAX(age) - MIN(age) AS age_range FROM having_naming
        |WHERE age IS NOT NULL
        |GROUP BY city HAVING age_range > 3;""".stripMargin
    assertSelectResult(
      System.nanoTime(),
      client.run(sql).futureValue,
      Seq(Map("city" -> "Paris", "age_range" -> 5.0))
    )
  }

  it should "apply BETWEEN, IN and NOT to aggregates in HAVING (AC 4b, R2-2, R2-3)" in {
    // COUNT(name): Paris 2, others 1 (Nice included -- its NAME is set, only its age is missing).
    val between =
      """SELECT city FROM having_naming
        |GROUP BY city HAVING COUNT(name) BETWEEN 2 AND 3;""".stripMargin
    assertSelectResult(
      System.nanoTime(),
      client.run(between).futureValue,
      Seq(Map("city" -> "Paris"))
    )

    val notBetween =
      """SELECT city FROM having_naming
        |GROUP BY city HAVING COUNT(name) NOT BETWEEN 2 AND 3;""".stripMargin
    assertSelectResult(
      System.nanoTime(),
      client.run(notBetween).futureValue,
      Seq(Map("city" -> "Lyon"), Map("city" -> "Marseille"), Map("city" -> "Nice"))
    )

    // MAX(age): Paris 30, Lyon 40, Marseille 50, Nice missing.
    val in =
      """SELECT city FROM having_naming
        |GROUP BY city HAVING MAX(age) IN (40, 50);""".stripMargin
    assertSelectResult(
      System.nanoTime(),
      client.run(in).futureValue,
      Seq(Map("city" -> "Lyon"), Map("city" -> "Marseille"))
    )

    // The same over a COUNT metric, which the type validator rejected until the third look (T3-3)
    // so it had never reached a cluster: `value_count` comes back as a long on the buckets_path
    // while the literals are Integers -- the S2-1 boxing class of defect. COUNT(name): Paris 2,
    // Lyon 1, Marseille 1, Nice 1, so exactly one bucket may pass (an all-pass or an empty result
    // both fail this assertion).
    val countIn =
      """SELECT city FROM having_naming
        |GROUP BY city HAVING COUNT(name) IN (2, 3);""".stripMargin
    assertSelectResult(
      System.nanoTime(),
      client.run(countIn).futureValue,
      Seq(Map("city" -> "Paris"))
    )

    // `A AND NOT B`: the NOT belongs to the RIGHT operand (it used to negate the left one), and a
    // bucket whose metric is missing (Nice) must still fail `NOT MAX(age) > 45`, as in SQL.
    val andNot =
      """SELECT city FROM having_naming
        |GROUP BY city HAVING COUNT(*) >= 1 AND NOT MAX(age) > 45;""".stripMargin
    assertSelectResult(
      System.nanoTime(),
      client.run(andNot).futureValue,
      Seq(Map("city" -> "Paris"), Map("city" -> "Lyon"))
    )
  }

  it should "reject an aggregate in WHERE instead of silently dropping it (lead-confirmed 2026-09-06)" in {
    val sql =
      """SELECT city FROM having_naming
        |WHERE COUNT(name) > 1
        |GROUP BY city;""".stripMargin
    val res = client.run(sql).futureValue
    renderResults(System.nanoTime(), res)
    res.isSuccess shouldBe false
    res.error.map(_.message).getOrElse("") should include(
      "Aggregate functions are not allowed in WHERE"
    )
  }

  it should "reject an aggregate in a DELETE or UPDATE WHERE and touch nothing (S2-2, lead-confirmed 2026-09-06)" in {
    // Before: the predicate became `match_all` -- the DELETE wiped the index, the UPDATE hit every
    // document. The count and the ages must be exactly what they were.
    val snapshot =
      "SELECT COUNT(*) AS n, MAX(age) AS oldest, MIN(age) AS youngest FROM having_naming;"
    val before = collectRows(System.nanoTime(), client.run(snapshot).futureValue)
    before shouldBe Seq(Map("n" -> 5, "oldest" -> 50.0, "youngest" -> 25.0))

    val delete = client.run("DELETE FROM having_naming WHERE COUNT(name) > 1;").futureValue
    renderResults(System.nanoTime(), delete)
    delete.isSuccess shouldBe false
    delete.error.map(_.message).getOrElse("") should include(
      "Aggregate functions are not allowed in WHERE"
    )

    val update =
      client.run("UPDATE having_naming SET age = 0 WHERE COUNT(name) > 1;").futureValue
    renderResults(System.nanoTime(), update)
    update.isSuccess shouldBe false
    update.error.map(_.message).getOrElse("") should include(
      "Aggregate functions are not allowed in WHERE"
    )

    val after = collectRows(System.nanoTime(), client.run(snapshot).futureValue)
    after shouldBe before
  }

  // ---------------------------------------------------------------------------
  // Arithmetic, IN, BETWEEN, IS NULL, LIKE, RLIKE
  // ---------------------------------------------------------------------------

  it should "support arithmetic, IN, BETWEEN, IS NULL, LIKE, RLIKE" in {
    val sql =
      """SELECT id,
        |       age + 10 AS age_plus_10,
        |       name
        |FROM dql_users
        |WHERE age BETWEEN 20 AND 50
        |  AND name IN ('Alice', 'Bob', 'Chloe')
        |  AND name IS NOT NULL
        |  AND (name LIKE 'A%' OR name RLIKE '.*o.*');""".stripMargin

    val res = client.run(sql).futureValue
    assertSelectResult(System.nanoTime(), res)
  }

  // ---------------------------------------------------------------------------
  // CAST, TRY_CAST, SAFE_CAST, operator ::
  // ---------------------------------------------------------------------------

  it should "support CAST, TRY_CAST, SAFE_CAST and the :: operator" in {
    val sql =
      """SELECT id,
        |       age::BIGINT AS age_bigint,
        |       CAST(age AS DOUBLE) AS age_double,
        |       TRY_CAST('123' AS INT) AS try_cast_ok,
        |       SAFE_CAST('abc' AS INT) AS safe_cast_null
        |FROM dql_users;""".stripMargin

    val res = client.run(sql).futureValue
    assertSelectResult(System.nanoTime(), res)
  }

  // ---------------------------------------------------------------------------
  // Story 21.5 — the CAST conversion defect (parts C1/C2) and Painless literal
  // escaping (part D), on a REAL index.
  //
  // A dedicated table: `dql_users` has no keyword column holding a numeric string and no DOUBLE
  // column, and adding either would move every 4-row oracle above. These three defects are all
  // EXECUTION-time — a schema-less unit test cannot see C1 at all, and only Elasticsearch can
  // prove a Painless-syntax claim — so they need their own fixture and their own content
  // assertions, not `isSuccess`.
  // ---------------------------------------------------------------------------

  it should "prepare the cast-conversion test data (story 21.5)" in {
    val create =
      """CREATE TABLE IF NOT EXISTS cast_conversions (
        |  id INT NOT NULL,
        |  code KEYWORD,
        |  bad KEYWORD,
        |  amount DOUBLE,
        |  when_dt DATE
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(create).futureValue)

    val insert =
      """INSERT INTO cast_conversions (id, code, bad, amount, when_dt) VALUES
        |  (1, '125', 'abc', 1.9, '2024-03-15T14:30:00Z');
        |""".stripMargin

    assertDml(System.nanoTime(), client.run(insert).futureValue, Some(DmlResult(inserted = 1)))
  }

  /** `script_fields` values arrive wrapped in Elasticsearch's per-field array on the row path (a
    * pre-existing divergence, recorded by story 21.3), so unwrap a single-element list before
    * asserting the VALUE. What matters here is the TYPE and the value, not the wrapper.
    */
  /** A column whose value is SQL NULL, however the client surfaced it: absent from the row, a bare
    * `null`, or Elasticsearch's per-field ARRAY wrapping of one — `script_fields` values come back
    * wrapped on every path, so `List(null)` is the shape a null script field really takes.
    */
  private def isNullColumn(row: Map[String, Any], key: String): Boolean =
    row.get(key) match {
      case None                             => true
      case Some(null)                       => true
      case Some(s: Seq[_])                  => s.isEmpty || s.forall(_ == null)
      case Some(a: java.util.Collection[_]) => a.isEmpty || a.toArray.forall(_ == null)
      case _                                => false
    }

  private def scalarOf(row: Map[String, Any], key: String): Any =
    row.getOrElse(key, fail(s"no column [$key] in $row")) match {
      case Seq(one)  => one
      case List(one) => one
      case other     => other
    }

  it should "narrow a cast over a LITERAL instead of returning the unnarrowed value (C2)" in {
    // BEFORE story 21.5 this came back 1.9: `coerce` carried widening arms only, so every
    // narrowing pair fell to the identity fallback. This is the case that proves Elasticsearch
    // accepts the emitted `((int) 1.9)` — a Painless claim only ES can settle.
    //
    // Asserted as an EXACT double, deliberately: `longValue()` alone would be satisfied by the
    // unnarrowed 1.9 too, i.e. a gate that cannot fail.
    val sql = "SELECT id, CAST(1.9 AS INT) AS n, CAST(300 AS TINYINT) AS b FROM cast_conversions;"
    val rows = collectRows(System.nanoTime(), client.run(sql).futureValue)
    rows.size shouldBe 1
    scalarOf(rows.head, "n").asInstanceOf[java.lang.Number].doubleValue() shouldBe 1.0
    // 300 does not fit in a byte. Java/Painless narrowing DISCARDS THE HIGH-ORDER BITS, so the
    // answer is deterministic: `(byte) 300` is 44. Asserted exactly — `should not be 300` would be
    // satisfied by a clamp to 127, by 0, or by any other wrong narrowing, i.e. a gate that cannot
    // fail. (It was written that way first; this is the tightened form.)
    scalarOf(rows.head, "b").asInstanceOf[java.lang.Number].intValue() shouldBe 44
  }

  it should "convert a cast over a LITERAL string exactly as documented (C1's reachable half)" in {
    val sql =
      """SELECT id,
        |       CAST('125' AS SIGNED) AS signed_n,
        |       CAST('1.5' AS DECIMAL(10,2)) AS dec_n,
        |       CAST(1 AS CHAR(10)) AS as_char,
        |       TRY_CAST('abc' AS BIGINT) AS bad_n
        |FROM cast_conversions;""".stripMargin
    val rows = collectRows(System.nanoTime(), client.run(sql).futureValue)
    rows.size shouldBe 1
    scalarOf(rows.head, "signed_n").asInstanceOf[java.lang.Number].longValue() shouldBe 125L
    scalarOf(rows.head, "dec_n").asInstanceOf[java.lang.Number].doubleValue() shouldBe 1.5
    // `CAST(<non-string> AS CHAR)` was a silent no-op before this story: it emitted the bare `1`.
    scalarOf(rows.head, "as_char") shouldBe "1"
    // `shouldBe null` does not compile on an `Any` (Cannot prove that Any <:< AnyRef); `Option(...)`
    // is the exact same assertion and does.
    Option(scalarOf(rows.head, "bad_n")) shouldBe None
  }

  /** 🔴 RETARGETED by issue #306 — this used to pin the DEFECT ("should NOT yet convert a cast over
    * a COLUMN") and the defect is gone, so the pin asserts the fixed behaviour instead of being
    * relaxed or deleted.
    *
    * `SQLTypeUtils.coerce` is indexed by the operand's `baseType`, which for an identifier is
    * `col.map(_.dataType)`, and `col` is populated only by `SingleSearch.update(Some(schema))`.
    * Until #306 that had ONE production call site — `Table.mergeWithSearch`, inferring a CTAS
    * target's columns — so no executing query carried a schema and a cast over a column emitted no
    * conversion at all, for ANY source type. `SearchApi.resolveWithSchema` now attaches the schema
    * it was already loading, on every execution path.
    *
    * Values asserted EXACTLY: `should not be` here would be the fourth can't-fail gate of this
    * epic.
    */
  it should "convert a cast over a COLUMN, now that the schema reaches the execution path (#306)" in {
    val sql =
      "SELECT id, CAST(code AS BIGINT) AS n, CAST(amount AS BIGINT) AS m FROM cast_conversions;"
    val rows = collectRows(System.nanoTime(), client.run(sql).futureValue)
    rows.size shouldBe 1
    // a KEYWORD column cast to BIGINT: the STRING "125" before #306, the NUMBER 125 after (C1)
    val n = scalarOf(rows.head, "n")
    n shouldBe a[java.lang.Number]
    n.asInstanceOf[java.lang.Number].longValue() shouldBe 125L
    // a DOUBLE column narrowed to BIGINT: 1.9 before #306, 1 after (C2). Asserted as an exact
    // double, because `longValue()` alone is satisfied by the unnarrowed 1.9 too.
    val m = scalarOf(rows.head, "m")
    m shouldBe a[java.lang.Number]
    m.asInstanceOf[java.lang.Number].doubleValue() shouldBe 1.0
  }

  /** Every message a failure carries, cause chain and suppressed included. ES 6/7 nest the shard
    * root cause as SUPPRESSED under "all shards failed", so a plain `getMessage` sees none of it.
    */
  private def throwableText(t: Throwable): String = {
    val seen = scala.collection.mutable.Set.empty[Throwable]
    def walk(x: Throwable): List[String] =
      if (x == null || !seen.add(x)) Nil
      else
        Option(x.getMessage).toList ::: walk(x.getCause) ::: x.getSuppressed.toList.flatMap(walk)
    walk(t).mkString(" | ")
  }

  /** 🔴 The MEDIUM-5 replacement, and the evidence for the two HIGH findings.
    *
    * `when_dt` is declared DATE — deliberately, because that is the case both HIGHs were measured
    * on and the harder one: our own CREATE TABLE records `_meta.columns.when_dt.data_type = DATE`,
    * and `IndexField.apply` PREFERS that recorded spelling over Elasticsearch's own `date`. So it
    * is not enough to fix the ES-mapping fallback; the declared spelling has to resolve to
    * TIMESTAMP too, which is what `SQLTypes.apply(IndexField)` now does.
    *
    * It carries a TIME OF DAY (14:30Z) on purpose: with a midnight value, "truncated to the date"
    * and "not truncated at all" are nearly the same string, and the gate would barely fail.
    *
    * Every one of the four is falsifiable against the unfixed branch, where the operand resolved to
    * `Date`:
    *   - AS TIMESTAMP and AS DATETIME took `(Date, DateTime | Timestamp)` and emitted
    *     `.atStartOfDay(ZoneId.of('Z'))`, which a `ZonedDateTime` does not have ⇒ all shards
    *     failed;
    *   - AS DATE was `(Date, Date)`, the IDENTITY arm ⇒ the un-truncated timestamp came back;
    *   - AS TIME had no `(Date, Time)` arm at all ⇒ the fallback returned the timestamp whole.
    */
  /** 🔴 The INGEST path, end to end. This test EARNED its keep: it was written to record that the
    * computed column did not compute, it said so loudly when that changed, and it is now the
    * end-to-end proof that it does.
    *
    * What it measures is the RUNTIME TYPE of `ctx.<date field>`. `ctx.d` is the raw JSON value of
    * the document being indexed, NOT the temporal object `doc['d'].value` hands a query — that part
    * of the earlier reading was right, and `SQLTypeUtils.coerce` still guards its temporal arms on
    * `isProcessorContext` for exactly that reason. What was wrong was the conclusion drawn from it:
    * that `DATEDIFF(CURRENT_DATE, d, DAY)` therefore CANNOT compute at ingest. It can, once the
    * operand is parsed first — and until story 21.8 Part C it did not, so `ignore_failure` left the
    * column unset and the value was silently missing from every stored document.
    *
    * Two more things had to be true and neither was visible from the emission alone:
    *
    *   - `CURRENT_DATE` read `ctx['_ingest']['timestamp']`, which is NULL on ES 6.8, 7.17, 8.18 AND
    *     9.0 — so the ingest clock had never worked on any supported version;
    *   - both sides of `ChronoUnit.between` must be the same Java type, so a processor keeps
    *     `ZonedDateTime` throughout instead of narrowing `CURRENT_DATE` to a `LocalDate`.
    *
    * ⚠️ The expected value is COMPUTED, not pinned: it is a distance from `now`, so a literal would
    * have been correct for one day. It is derived the way the ingest script derives it — the dates
    * come first, so it is `CURRENT_DATE - d` in calendar days (UTC) — and the ±1 tolerance covers
    * an ingest and an assertion that straddle UTC midnight.
    */
  it should "record what an ingest script sees for a DATE column (ctx runtime type)" in {
    val create =
      """CREATE TABLE IF NOT EXISTS ingest_probe (
        |  id INT NOT NULL,
        |  d DATE,
        |  label KEYWORD,
        |  days INT SCRIPT AS (DATEDIFF(CURRENT_DATE, d, DAY))
        |);""".stripMargin
    assertDdl(System.nanoTime(), client.run(create).futureValue)

    assertDml(
      System.nanoTime(),
      client
        .run("INSERT INTO ingest_probe (id, d, label) VALUES (1, '2024-03-15', 'x');")
        .futureValue,
      Some(DmlResult(inserted = 1))
    )

    val rows = collectRows(
      System.nanoTime(),
      client.run("SELECT id, d, label, days FROM ingest_probe;").futureValue
    )
    rows.size shouldBe 1
    val row = rows.head

    // CONTROL: the document was indexed and the plain columns round-tripped, so anything observed
    // about `days` is about the ingest SCRIPT and not about a failed insert.
    String.valueOf(scalarOf(row, "d")) should startWith("2024-03-15")
    scalarOf(row, "label") shouldBe "x"

    val days = row.get("days").map(_ => scalarOf(row, "days")).orNull
    val expected = ChronoUnit.DAYS.between(
      LocalDate.of(2024, 3, 15),
      LocalDate.now(ZoneOffset.UTC)
    )
    withClue(s"ingest-computed days = [$days], expected ~$expected: ") {
      // The measurement. Asserted, not merely printed, so a change in either direction is loud —
      // which is how this test caught story 21.8 Part C landing.
      Option(days) should not be empty
      val actual = String.valueOf(days).toDouble.toLong
      actual.toDouble shouldBe expected.toDouble +- 1.0d
    }
  }

  it should "convert every temporal cast over a DATE column (HIGH-1 + HIGH-2)" in {
    val sql =
      """SELECT id,
        |       CAST(when_dt AS DATE) AS d,
        |       CAST(when_dt AS TIME) AS t,
        |       CAST(when_dt AS TIMESTAMP) AS ts,
        |       CAST(when_dt AS DATETIME) AS dt
        |FROM cast_conversions;""".stripMargin
    val rows = collectRows(System.nanoTime(), client.run(sql).futureValue)
    rows.size shouldBe 1
    val row = rows.head

    // HIGH-2, and the one that earns an exact value: `CAST(ts AS DATE)` is the date-truncation
    // idiom Superset and Tableau emit constantly. The time of day must be GONE.
    val d = String.valueOf(scalarOf(row, "d"))
    withClue(s"CAST(when_dt AS DATE) returned [$d]: ") {
      d should startWith("2024-03-15")
      d should not include "14:30" // the un-truncated timestamp, i.e. the defect
    }

    // the complementary half: the time survives its own cast
    val t = String.valueOf(scalarOf(row, "t"))
    withClue(s"CAST(when_dt AS TIME) returned [$t]: ") {
      t should startWith("14:30")
    }

    // HIGH-1: these two merely have to EXECUTE — on the unfixed branch they are a compile error
    // inside Elasticsearch, so reaching a value at all is the assertion. The value is pinned too,
    // since it costs nothing.
    Seq("ts", "dt").foreach { col =>
      val v = String.valueOf(scalarOf(row, col))
      withClue(s"CAST(when_dt AS ${col.toUpperCase}) returned [$v]: ") {
        v should startWith("2024-03-15")
        v should include("14:30")
      }
    }
  }

  it should "fail a cast over a COLUMN whose value cannot be parsed, and null it under TRY_CAST" in {
    // The other half of the C1 contract, and the reason the release note leads on it: a value that
    // used to pass through raw now FAILS, and TRY_CAST is the documented escape hatch.
    //
    // `isFailure shouldBe true` on its own is NOT evidence: `collectRows` itself asserts
    // `res.isSuccess`, so a missing index, a parse rejection, a dead cluster - any breakage at all
    // - satisfies it identically, and it would keep passing if the conversion were reverted to the
    // pass-through and something ELSE broke. The failure has to be shown to be THE one under test:
    // Painless running `Long.parseLong` over the unparseable value the fixture stored.
    val bad = "SELECT id, CAST(bad AS BIGINT) AS n FROM cast_conversions;"
    val thrown = scala.util
      .Try(collectRows(System.nanoTime(), client.run(bad).futureValue))
      .failed
      .getOrElse(fail("CAST(bad AS BIGINT) over an unparseable value was expected to fail"))
    val reported = throwableText(thrown)

    // (i) CONTROL - the same index, the same column, the same value, WITHOUT the cast. It
    // succeeds and yields 'abc', so nothing upstream of the conversion is broken and the CAST is
    // the only difference between this pair.
    val control =
      collectRows(
        System.nanoTime(),
        client.run("SELECT id, bad FROM cast_conversions;").futureValue
      )
    control.size shouldBe 1
    scalarOf(control.head, "bad") shouldBe "abc"

    // (ii) and the failure is Elasticsearch rejecting the query AT EXECUTION, not the testkit
    // refusing something earlier. MEASURED on ES 8.18: the Painless NumberFormatException does NOT
    // reach any Throwable message - the client keeps the root cause in its typed ErrorCause tree,
    // outside the exception chain (the same asymmetry #224 had to work around), so `include("abc")`
    // is unassertable here and the shard-failure marker is the most specific text every client
    // surfaces. Together with (i) that is the conversion, and nothing else.
    withClue(s"reported failure text was [$reported]: ") {
      reported.toLowerCase should include("shards failed")
    }

    val safe = "SELECT id, TRY_CAST(bad AS BIGINT) AS n FROM cast_conversions;"
    val rows = collectRows(System.nanoTime(), client.run(safe).futureValue)
    rows.size shouldBe 1
    Option(scalarOf(rows.head, "n")) shouldBe None
  }

  // 🔴 REMOVED — this test could not fail, and it was the evidence for the #306 Any-branch risk.
  // It asserted `YEAR(birthdate)` / `DATE_TRUNC(birthdate, MONTH)`, which route through
  // `Identifier.painless` -> `originalType`, and `originalType` is
  // `if (name.trim.nonEmpty) SQLTypes.Any` (sql/.../package.scala) — `Any` for ANY NAMED COLUMN,
  // schema attached or not. So both shapes emit byte-identical Painless with and without the
  // attach and the test passes on unfixed code.
  //
  // The branch that actually moves is `Conversion.toPainless`'s own guard, and the shapes that
  // move through it are `CAST(<date column> AS TIMESTAMP|DATETIME|DATE|TIME)` — the subject of the
  // two HIGH findings, whose fix is with the lead. The real Any-branch evidence lands with that
  // fix; a gate that cannot fail is worse than none, so it is not left standing in the meantime.
  //
  // Epic lesson, for the fourth time: a test chosen to demonstrate a change must be SHOWN to fail
  // without it.

  // 🔴 RESTORED. These two were deleted by the #306 commit's splice and the suite count hid
  // it — two out, two in, so es8java read 70/70 on both sides. They are the ONLY real-ES
  // executions of issue #305's escaping claims; `PainlessLiteralEscapingSpec` asserts the
  // emitted string, not that Painless ACCEPTS it, and only a real index settles that.
  it should "execute a script whose string literal contains a double quote (D)" in {
    // BEFORE: `Value.painless` emitted `"a"b"` and Elasticsearch rejected the script at COMPILE
    // time. A Painless-syntax claim is only provable by Elasticsearch, which is why this case
    // cannot live in the sql module.
    val sql = """SELECT id, CONCAT('a"b', code) AS c FROM cast_conversions;"""
    val rows = collectRows(System.nanoTime(), client.run(sql).futureValue)
    rows.size shouldBe 1
    scalarOf(rows.head, "c") shouldBe """a"b125"""
  }

  it should "execute a script whose string literal ends in a backslash (D)" in {
    val sql = """SELECT id, CONCAT('C:\\', code) AS c FROM cast_conversions;"""
    val rows = collectRows(System.nanoTime(), client.run(sql).futureValue)
    rows.size shouldBe 1
    scalarOf(rows.head, "c") shouldBe """C:\125"""
  }

  it should "execute a script whose string literal contains a RAW newline (D)" in {
    // A raw line terminator DOES reach a literal: `Parser.normalize` collapses newlines only
    // OUTSIDE quoted runs, and the literal regex's `[^'\\]` matches LF. The JDBC driver inlines
    // PreparedStatement parameters as SQL literals, so any multi-line string value lands here.
    //
    // 🔴 It must be passed through RAW. Painless accepts only `\\` and `\"` as escape sequences and
    // its content rule `~[\\"]` admits a raw line terminator, so the two-character `\n` form is a
    // script COMPILE ERROR - the opposite of Java. Review proposed escaping it; this case is what
    // measured that proposal breaking, and it fails if anyone re-introduces it.
    val sql = "SELECT id, CONCAT('a\nb', code) AS c FROM cast_conversions;"
    val rows = collectRows(System.nanoTime(), client.run(sql).futureValue)
    rows.size shouldBe 1
    scalarOf(rows.head, "c") shouldBe "a\nb125"
  }

  it should "accept the SQL-standard doubled quote end to end (A)" in {
    val sql = "SELECT id, UPPER('it''s') AS s FROM cast_conversions;"
    val rows = collectRows(System.nanoTime(), client.run(sql).futureValue)
    rows.size shouldBe 1
    scalarOf(rows.head, "s") shouldBe "IT'S"
  }

  it should "accept the new CAST target types over a column end to end (B)" in {
    // 🔴 This deferred to "the known limitation above" - that a cast over a COLUMN emitted no
    // conversion - and asserted only the ROW COUNT. #306 removed the limitation, so the reference
    // was stale AND the assertion was weak: `nbResults = Some(1)` passes just as well when every
    // one of these six columns comes back as the raw keyword "125". The values are assertable now,
    // so they are asserted.
    val sql =
      """SELECT id,
        |       CAST(code AS SIGNED) AS signed_n,
        |       CAST(code AS DECIMAL(10,2)) AS dec_n,
        |       CAST(code AS TEXT) AS as_text,
        |       CAST(code AS CHAR(10)) AS as_char,
        |       CAST(code AS INT(11)) AS as_int,
        |       CONVERT(code USING utf8) AS as_utf8
        |FROM cast_conversions;""".stripMargin
    val rows = collectRows(System.nanoTime(), client.run(sql).futureValue)
    rows.size shouldBe 1
    val row = rows.head
    // SIGNED is an alias of BIGINT (documented as such, not pretended to be unsigned-aware)
    scalarOf(row, "signed_n") shouldBe a[java.lang.Number]
    scalarOf(row, "signed_n").asInstanceOf[java.lang.Number].longValue() shouldBe 125L
    // DECIMAL(p,s): OQ-7's uniform rule DISCARDS the parameters, the target is DOUBLE
    scalarOf(row, "dec_n") shouldBe a[java.lang.Number]
    scalarOf(row, "dec_n").asInstanceOf[java.lang.Number].doubleValue() shouldBe 125.0
    // INT(11): the display width is discarded, the CONVERSION is not
    scalarOf(row, "as_int") shouldBe a[java.lang.Number]
    scalarOf(row, "as_int").asInstanceOf[java.lang.Number].intValue() shouldBe 125
    // the three string targets keep the value AS A STRING - a number here would mean the cast
    // fell through to the identity fallback
    scalarOf(row, "as_text") shouldBe "125"
    scalarOf(row, "as_char") shouldBe "125"
    scalarOf(row, "as_utf8") shouldBe "125"
  }

  // ---------------------------------------------------------------------------
  // Numeric + Trigonometric functions
  // ---------------------------------------------------------------------------

  it should "support numeric and trigonometric functions" in {
    val sql =
      """SELECT id,
        |       ABS(age) AS abs_age,
        |       CEIL(age) AS ceil_div,
        |       FLOOR(age) AS floor_div,
        |       ROUND(age, 2) AS round_div,
        |       SQRT(age) AS sqrt_age,
        |       POW(age, 2) AS pow_age,
        |       LOG(age) AS log_age,
        |       LOG10(age) AS log10_age,
        |       EXP(age) AS exp_age,
        |       SIN(age) AS sin_age,
        |       COS(age) AS cos_age,
        |       TAN(age) AS tan_age
        |FROM dql_users;""".stripMargin

    val res = client.run(sql).futureValue
    assertSelectResult(System.nanoTime(), res)
  }

  // ---------------------------------------------------------------------------
  // String functions
  // ---------------------------------------------------------------------------

  it should "support string functions" in {
    val sql =
      """SELECT id,
        |       CONCAT(name.raw, '_suffix') AS name_concat,
        |       SUBSTRING(name.raw, 1, 2) AS name_sub,
        |       LOWER(name.raw) AS name_lower,
        |       UPPER(name.raw) AS name_upper,
        |       TRIM(name.raw) AS name_trim,
        |       LENGTH(name.raw) AS name_len,
        |       REPLACE(name.raw, 'A', 'X') AS name_repl,
        |       LEFT(name.raw, 1) AS name_left,
        |       RIGHT(name.raw, 1) AS name_right,
        |       REVERSE(name.raw) AS name_rev
        |FROM dql_users
        |ORDER BY id ASC;""".stripMargin

    // SCHEMA-2 (D5, #418 part 1): a computed column's one-element array is ONE value
    val res = client.run(sql).futureValue
    assertSelectResult(
      System.nanoTime(),
      res,
      Seq(
        Map(
          "id"          -> 1,
          "name_concat" -> "Alice_suffix",
          "name_sub"    -> "Al",
          "name_lower"  -> "alice",
          "name_upper"  -> "ALICE",
          "name_trim"   -> "Alice",
          "name_len"    -> 5,
          "name_repl"   -> "Xlice",
          "name_left"   -> "A",
          "name_right"  -> "e",
          "name_rev"    -> "ecilA"
        ),
        Map(
          "id"          -> 2,
          "name_concat" -> "Bob_suffix",
          "name_sub"    -> "Bo",
          "name_lower"  -> "bob",
          "name_upper"  -> "BOB",
          "name_trim"   -> "Bob",
          "name_len"    -> 3,
          "name_repl"   -> "Bob",
          "name_left"   -> "B",
          "name_right"  -> "b",
          "name_rev"    -> "boB"
        ),
        Map(
          "id"          -> 3,
          "name_concat" -> "Chloe_suffix",
          "name_sub"    -> "Ch",
          "name_lower"  -> "chloe",
          "name_upper"  -> "CHLOE",
          "name_trim"   -> "Chloe",
          "name_len"    -> 5,
          "name_repl"   -> "Chloe",
          "name_left"   -> "C",
          "name_right"  -> "e",
          "name_rev"    -> "eolhC"
        ),
        Map(
          "id"          -> 4,
          "name_concat" -> "David_suffix",
          "name_sub"    -> "Da",
          "name_lower"  -> "david",
          "name_upper"  -> "DAVID",
          "name_trim"   -> "David",
          "name_len"    -> 5,
          "name_repl"   -> "David",
          "name_left"   -> "D",
          "name_right"  -> "d",
          "name_rev"    -> "divaD"
        )
      )
    )
  }

  // ---------------------------------------------------------------------------
  // Date / Time functions
  // ---------------------------------------------------------------------------

  it should "support date and time functions" in {
    val sql =
      """SELECT id,
        |       YEAR(CURRENT_DATE) AS current_year,
        |       MONTH(CURRENT_DATE) AS current_month,
        |       DAY(CURRENT_DATE) AS current_day,
        |       WEEKDAY(CURRENT_DATE) AS current_weekday,
        |       YEARDAY(CURRENT_DATE) AS current_yearday,
        |       HOUR(CURRENT_TIMESTAMP) AS current_hour,
        |       MINUTE(CURRENT_TIMESTAMP) AS current_minute,
        |       SECOND(CURRENT_TIMESTAMP) AS current_second,
        |       NANOSECOND(CURRENT_TIMESTAMP) AS current_nano,
        |       MICROSECOND(CURRENT_TIMESTAMP) AS current_micro,
        |       MILLISECOND(CURRENT_TIMESTAMP) AS current_milli,
        |       YEAR(birthdate) AS year_b,
        |       MONTH(birthdate) AS month_b,
        |       DAY(birthdate) AS day_b,
        |       WEEKDAY(birthdate) AS weekday_b,
        |       YEARDAY(birthdate) AS yearday_b,
        |       HOUR(birthdate) AS hour_b,
        |       MINUTE(birthdate) AS minute_b,
        |       SECOND(birthdate) AS second_b,
        |       NANOSECOND(birthdate) AS nano_b,
        |       MICROSECOND(birthdate) AS micro_b,
        |       MILLISECOND(birthdate) AS milli_b,
        |       OFFSET_SECONDS(birthdate) AS epoch_day,
        |       DATE_TRUNC(birthdate, MONTH) AS trunc_month,
        |       DATE_ADD(birthdate, INTERVAL 1 DAY) AS plus_one_day,
        |       DATE_SUB(birthdate, INTERVAL 1 DAY) AS minus_one_day,
        |       DATE_DIFF(CURRENT_DATE, birthdate, YEAR) AS diff_years
        |FROM dql_users;""".stripMargin

    val res = client.run(sql).futureValue
    assertSelectResult(System.nanoTime(), res)
  }

  // ---------------------------------------------------------------------------
  // Geospatial functions
  // ---------------------------------------------------------------------------

  it should "support geospatial functions POINT and ST_DISTANCE" in {
    val create =
      """CREATE TABLE IF NOT EXISTS dql_geo (
        |  id INT NOT NULL,
        |  location GEO_POINT,
        |  PRIMARY KEY (id)
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(create).futureValue)

    val table = assertShowTable(System.nanoTime(), client.run("SHOW TABLE dql_geo").futureValue)
    table.ddl should include("location GEO_POINT")
    table.find("location").exists(_.dataType == SQLTypes.GeoPoint) shouldBe true

    val insert =
      """INSERT INTO dql_geo (id, location) VALUES
        |  (1, {lon = 2.3522, lat = 48.8566}),
        |  (2, {lon = 4.8357, lat = 45.7640});""".stripMargin

    assertDml(System.nanoTime(), client.run(insert).futureValue, Some(DmlResult(inserted = 2)))

    val sql =
      """SELECT id,
        |       ST_DISTANCE(location, POINT(2.3522, 48.8566)) AS dist_paris
        |FROM dql_geo;""".stripMargin

    val res = client.run(sql).futureValue
    assertSelectResult(System.nanoTime(), res)
  }

  // ---------------------------------------------------------------------------
  // Window functions
  // ---------------------------------------------------------------------------

  it should "support window functions with OVER clause" in {
    val create =
      """CREATE TABLE IF NOT EXISTS dql_sales (
        |  id INT NOT NULL,
        |  product KEYWORD,
        |  customer VARCHAR,
        |  amount DOUBLE,
        |  ts TIMESTAMP
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(create).futureValue)

    val insert =
      """INSERT INTO dql_sales (id, product, customer, amount, ts) VALUES
        |  (1, 'A', 'C1', 10.0, '2024-01-01T10:00:00Z'),
        |  (2, 'A', 'C2', 20.0, '2024-01-01T11:00:00Z'),
        |  (3, 'B', 'C1', 30.0, '2024-01-01T12:00:00Z'),
        |  (4, 'A', 'C3', 40.0, '2024-01-01T13:00:00Z');""".stripMargin

    assertDml(System.nanoTime(), client.run(insert).futureValue, Some(DmlResult(inserted = 4)))

    val sql =
      """SELECT
        |  product,
        |  customer,
        |  amount,
        |  SUM(amount) OVER (PARTITION BY product) AS sum_per_product,
        |  COUNT(_id) OVER (PARTITION BY product) AS cnt_per_product,
        |  FIRST_VALUE(amount) OVER (PARTITION BY product ORDER BY ts ASC) AS first_amount,
        |  LAST_VALUE(amount) OVER (PARTITION BY product ORDER BY ts ASC) AS last_amount,
        |  ARRAY_AGG(amount) OVER (PARTITION BY product ORDER BY ts ASC LIMIT 10) AS amounts_array
        |FROM dql_sales
        |ORDER BY product, ts;""".stripMargin

    val res = client.run(sql).futureValue
    assertSelectResult(
      System.nanoTime(),
      res,
      Seq(
        Map(
          "product"         -> "A",
          "customer"        -> "C1",
          "amount"          -> 10.0,
          "sum_per_product" -> 70.0,
          "cnt_per_product" -> 3,
          "first_amount"    -> 10.0,
          "last_amount"     -> 40.0,
          "amounts_array"   -> Seq(10.0, 20.0, 40.0)
        ),
        Map(
          "product"         -> "A",
          "customer"        -> "C2",
          "amount"          -> 20.0,
          "sum_per_product" -> 70.0,
          "cnt_per_product" -> 3,
          "first_amount"    -> 10.0,
          "last_amount"     -> 40.0,
          "amounts_array"   -> Seq(10.0, 20.0, 40.0)
        ),
        Map(
          "product"         -> "A",
          "customer"        -> "C3",
          "amount"          -> 40.0,
          "sum_per_product" -> 70.0,
          "cnt_per_product" -> 3,
          "first_amount"    -> 10.0,
          "last_amount"     -> 40.0,
          "amounts_array"   -> Seq(10.0, 20.0, 40.0)
        ),
        Map(
          "product"         -> "B",
          "customer"        -> "C1",
          "amount"          -> 30.0,
          "sum_per_product" -> 30.0,
          "cnt_per_product" -> 1,
          "first_amount"    -> 30.0,
          "last_amount"     -> 30.0,
          "amounts_array"   -> Seq(30.0)
        )
      )
    )
  }

  // ===========================================================================
  // 5. PIPELINES — CREATE / ALTER / DROP / SHOW
  // ===========================================================================

  behavior of "PIPELINE statements"

  // ---------------------------------------------------------------------------
  // CREATE OR REPLACE PIPELINE with full processor set
  // ---------------------------------------------------------------------------

  it should "create or replace a pipeline with SET, SCRIPT, DATE_INDEX_NAME processors" in {
    val sql =
      """CREATE OR REPLACE PIPELINE user_pipeline WITH PROCESSORS (
        |    SET (
        |        field = "name",
        |        if = "ctx.name == null",
        |        description = "DEFAULT 'anonymous'",
        |        ignore_failure = true,
        |        value = "anonymous"
        |    ),
        |    SCRIPT (
        |        description = "age INT SCRIPT AS (TIMESTAMPDIFF(YEAR, birthdate, CURRENT_DATE))",
        |        lang = "painless",
        |        source = "def param1 = ctx.birthdate; def param2 = ZonedDateTime.ofInstant(Instant.ofEpochMilli(ctx['_ingest']['timestamp']), ZoneId.of('Z')).toLocalDate(); ctx.age = (param1 == null) ? null : Long.valueOf(ChronoUnit.YEARS.between(param1, param2))",
        |        ignore_failure = true
        |    ),
        |    SET (
        |        field = "ingested_at",
        |        if = "ctx.ingested_at == null",
        |        description = "DEFAULT _ingest.timestamp",
        |        ignore_failure = true,
        |        value = "_ingest.timestamp"
        |    ),
        |    SCRIPT (
        |        description = "profile.seniority INT SCRIPT AS (DATE_DIFF(CURRENT_DATE, profile.join_date, DAY))",
        |        lang = "painless",
        |        source = "def param1 = ctx.profile?.join_date; def param2 = ZonedDateTime.ofInstant(Instant.ofEpochMilli(ctx['_ingest']['timestamp']), ZoneId.of('Z')).toLocalDate(); ctx.profile.seniority = (param1 == null) ? null : Long.valueOf(ChronoUnit.DAYS.between(param1, param2))",
        |        ignore_failure = true
        |    ),
        |    DATE_INDEX_NAME (
        |        field = "birthdate",
        |        index_name_prefix = "users-",
        |        date_formats = ["yyyy-MM"],
        |        ignore_failure = true,
        |        date_rounding = "M",
        |        description = "PARTITION BY birthdate (MONTH)",
        |        separator = "-"
        |    ),
        |    SET (
        |        field = "_id",
        |        description = "PRIMARY KEY (id)",
        |        ignore_failure = false,
        |        ignore_empty_value = false,
        |        value = "{{id}}"
        |    )
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(sql).futureValue)

    val pipeline =
      assertShowPipeline(System.nanoTime(), client.run("SHOW PIPELINE user_pipeline").futureValue)
    pipeline.name shouldBe "user_pipeline"
    pipeline.processors.size shouldBe 6

    val desc =
      assertQueryRows(System.nanoTime(), client.run("DESCRIBE PIPELINE user_pipeline").futureValue)
    desc.exists(row =>
      row("processor_type") == "set" &&
      row("field") == "name" &&
      row("description").asInstanceOf[String].contains("DEFAULT 'anonymous'")
    ) shouldBe true
    desc.exists(row =>
      row("processor_type") == "set" &&
      row("field") == "_id" &&
      row("description").asInstanceOf[String].contains("PRIMARY KEY (id)")
    ) shouldBe true

    val showCreate = client.run("SHOW CREATE PIPELINE user_pipeline").futureValue
    val ddl = assertShowCreate(System.nanoTime(), showCreate)
    ddl should include("CREATE OR REPLACE PIPELINE user_pipeline")

    val pipelines = assertQueryRows(System.nanoTime(), client.run("SHOW PIPELINES").futureValue)
    pipelines should contain(Map("name" -> "user_pipeline", "processors_count" -> 6))
  }

  // ---------------------------------------------------------------------------
  // ALTER PIPELINE — ADD PROCESSOR, DROP PROCESSOR
  // ---------------------------------------------------------------------------

  it should "alter an existing pipeline by adding and dropping processors" in {
    val sql =
      """ALTER PIPELINE IF EXISTS user_pipeline (
        |    ADD PROCESSOR SET (
        |        field = "status",
        |        if = "ctx.status == null",
        |        description = "status DEFAULT 'active'",
        |        ignore_failure = true,
        |        value = "active"
        |    ),
        |    DROP PROCESSOR SET (_id)
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(sql).futureValue)
  }

  // ---------------------------------------------------------------------------
  // DROP PIPELINE
  // ---------------------------------------------------------------------------

  it should "drop a pipeline" in {
    val sql = "DROP PIPELINE IF EXISTS user_pipeline;"
    assertDdl(System.nanoTime(), client.run(sql).futureValue)
  }

  // ===========================================================================
  // 5b. FROM-less SELECT — the connection handshake (story 20.9 / issue #251)
  // ===========================================================================

  behavior of "FROM-less SELECT handshake"

  it should "answer the FROM-less connection handshake against the live cluster" in {
    // issue #251 — the Tableau/Superset connect idiom, executed as Painless AGAINST ES
    var rows = assertQueryRows(System.nanoTime(), client.run("SELECT 1").futureValue)
    rows shouldBe Seq(Map("1" -> 1)) // Integer via Jackson — NOT List(1): AC 7's unwrap
    // PD-4: the value round-trips ES JSON as Jackson's smallest type — INTEGER, not BIGINT
    // (Scala's cooperative equality makes `shouldBe 1` pass for a Long too — pin the class)
    rows.head("1").isInstanceOf[Int] shouldBe true
    rows = assertQueryRows(System.nanoTime(), client.run("SELECT 1 LIMIT 100").futureValue)
    rows.size shouldBe 1
    rows = assertQueryRows(
      System.nanoTime(),
      client.run("SELECT 1 AS ok, UPPER('x') AS u, 1+1 AS two").futureValue
    )
    rows.head("ok") shouldBe 1
    rows.head("u") shouldBe "X"
    rows.head("two") shouldBe 2
    // constant cast — '125'::BIGINT arrives as the VALUE's own type (Jackson smallest — PD-4)
    rows = assertQueryRows(
      System.nanoTime(),
      client.run("SELECT '125'::BIGINT AS c").futureValue
    )
    rows.head("c") shouldBe 125
    // OQ-2 rows (PD-5, dev-verified): interval arithmetic and CASE over constants ride the
    // same FROM-ful painless pipeline — value truth asserted on the live cluster
    rows = assertQueryRows(
      System.nanoTime(),
      client.run("SELECT CASE WHEN 1 = 1 THEN 'a' ELSE 'b' END AS c").futureValue
    )
    rows.head("c") shouldBe "a"
    rows = assertQueryRows(
      System.nanoTime(),
      client.run("SELECT CURRENT_DATE - INTERVAL 1 DAY AS d").futureValue
    )
    Option(rows.head("d")) should not be None
  }

  it should "return NULL, fresh RANDOM values and honour LIMIT 0 on the handshake path" in {
    // NULL literal — the empty/absent-fields assembly on real ES (AC 7)
    var rows = assertQueryRows(System.nanoTime(), client.run("SELECT NULL AS n").futureValue)
    rows.size shouldBe 1
    Option(rows.head("n")) shouldBe None
    // RANDOM is painless Math.random() — fresh per execution (AD-7′)
    val r1 =
      assertQueryRows(System.nanoTime(), client.run("SELECT RANDOM AS r").futureValue).head("r")
    val r2 =
      assertQueryRows(System.nanoTime(), client.run("SELECT RANDOM AS r").futureValue).head("r")
    r1 should not be r2
    // LIMIT 0 returns zero rows but the round-trip still executed (AD-8)
    rows = assertQueryRows(System.nanoTime(), client.run("SELECT 1 LIMIT 0").futureValue)
    rows shouldBe Seq.empty
  }

  it should "latch one clock per FROM-less statement" in {
    // AD-6′ — one __now__ per search request, byte-equal items (the C7 guarantee, re-derived)
    val rows = assertQueryRows(
      System.nanoTime(),
      client.run("SELECT CURRENT_TIMESTAMP AS a, CURRENT_TIMESTAMP AS b").futureValue
    )
    rows.head("a") shouldBe rows.head("b")
  }

  it should "fail loudly at execution on a broken constant script" in {
    // A constant script that really is broken PARSES (no local evaluation any more) and fails on
    // ES with a script error — loud, inherited FROM-ful semantics. Message deliberately unpinned
    // (grammar/ES-internal).
    //
    // ⚠️ AMENDED by the lead's `/` ruling of 2026-09-23 (issue #382). This row used to use
    // `SELECT 1/0`, which is no longer broken: a zero DIVISOR is NULL, in every venue, which is
    // what `documentation/sql/operators.md` has always promised. `%` was deliberately left out of
    // that ruling and still throws, so it carries the property this row is about — and the pair
    // below states the asymmetry rather than hiding it.
    client.run("SELECT 1 % 0").futureValue.isFailure shouldBe true

    // ... and the ruling itself, at its smallest: a literal division by a literal zero is NULL and
    // HTTP 200, where it used to be an `arithmetic_exception: / by zero` that failed the whole
    // request.
    val divided = assertQueryRows(System.nanoTime(), client.run("SELECT 1/0 AS c").futureValue)
    withClue(s"$divided ") {
      divided.size shouldBe 1
      isNullColumn(divided.head, "c") shouldBe true
    }
  }

  it should "keep the handshake index invisible to SHOW TABLES while it exists" in {
    // the handshake tests above ran => the index exists...
    client.indexExists(GatewayApi.HandshakeIndex, pattern = false) shouldBe ElasticSuccess(true)
    // ...but no SHOW TABLES pattern ever lists it (AC 6 — the ONE seam covering jdbc getTables
    // and Flight GET_TABLES; the ':74' dot-pattern assertion above is untouched: non-dot name).
    val all = assertQueryRows(System.nanoTime(), client.run("SHOW TABLES").futureValue)
    all.map(_("name")) should not contain GatewayApi.HandshakeIndex
    val like = assertQueryRows(
      System.nanoTime(),
      client.run("SHOW TABLES LIKE 'softclient4es%'").futureValue
    )
    like shouldBe Seq.empty
    // DESCRIBE TABLE deliberately still works on it (debuggability — AD-10)
    val describe = assertQueryRows(
      System.nanoTime(),
      client.run(s"DESCRIBE TABLE ${GatewayApi.HandshakeIndex}").futureValue
    )
    describe.exists(_("Field") == "dummy") shouldBe true
  }

  // ===========================================================================
  // 6. ERRORS — parsing errors, unsupported SQL
  // ===========================================================================

  behavior of "SQL error handling"

  // ---------------------------------------------------------------------------
  // Parsing error
  // ---------------------------------------------------------------------------

  it should "return a parsing error for invalid SQL" in {
    val invalidSql = "CREAT TABL missing_keyword"
    val res = client.run(invalidSql).futureValue

    res.isFailure shouldBe true
    val error = res.toEither.left.get
    // jdbc#35 — `run` is the front door for DQL, DML and DDL alike; a rejection must not claim the
    // statement was schema DDL, and it must echo what was rejected (BI tools show this verbatim).
    error.message should include("Error parsing SQL statement")
    error.message should include(invalidSql)
    error.message should not include "schema DDL"
  }

  // ---------------------------------------------------------------------------
  // Unsupported SQL
  // ---------------------------------------------------------------------------

  it should "return an error for unsupported SQL statements" in {
    val unsupportedSql = "GRANT SELECT ON users TO user1"
    val res = client.run(unsupportedSql).futureValue

    res.isFailure shouldBe true
    val error = res.toEither.left.get
    error.message should include("Error parsing SQL statement")
    error.message should include(unsupportedSql)
    error.message should not include "schema DDL"
  }

  // ---------------------------------------------------------------------------
  // jdbc#35 — a rejected DQL statement is not a schema DDL error
  // ---------------------------------------------------------------------------

  it should "not report a rejected SELECT as a schema DDL error" in {
    val invalidDql = "SELECT * FRM users"
    val res = client.run(invalidDql).futureValue

    res.isFailure shouldBe true
    val error = res.toEither.left.get
    error.message should include("Error parsing SQL statement")
    error.message should include(invalidDql)
    error.message should not include "schema DDL"
    error.operation shouldBe Some("sql")
    error.statusCode shouldBe Some(400)
  }

  // ---------------------------------------------------------------------------
  // AC-4 — the failing member of a batch is named, at position 2
  // ---------------------------------------------------------------------------

  // This case belongs HERE and not in the core unit spec: the property is "a rejection AFTER a
  // statement that actually ran is the one reported", and only a live cluster can make the first
  // statement succeed. The unit spec's batch test puts the failure at position 1, where "the
  // failing statement" and "the first statement" are indistinguishable.
  // `SHOW TABLES LIKE ...` is the cheapest statement this suite already proves works (see the
  // `SHOW TABLES LIKE 'show_%'` cases earlier in this file); the pattern is chosen to match
  // nothing so the case is independent of every fixture.
  it should "name the failing statement of a multi-statement batch" in {
    val res = client.run("SHOW TABLES LIKE 'no_such_prefix_%'; SELECT * FRM users").futureValue

    res.isFailure shouldBe true
    val error = res.toEither.left.get
    error.message should include("Error parsing SQL statement")
    error.message should include("SELECT * FRM users")
    error.message should not include "SHOW TABLES"
    error.operation shouldBe Some("sql")
  }

  // ===========================================================================
  // 7. WATCHERS — CREATE / DROP / SHOW
  // ===========================================================================

  behavior of "WATCHERS statements"

  it should "create, show and drop a watcher" in {
    val createIndex =
      """CREATE TABLE IF NOT EXISTS my_index (
        |  id INT NOT NULL,
        |  content VARCHAR,
        |  PRIMARY KEY (id)
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(createIndex).futureValue)

    val createWatcherWithInterval =
      """CREATE OR REPLACE WATCHER my_watcher_interval AS
        | EVERY 5 SECONDS
        | FROM my_index WITHIN 1 MINUTE
        | ALWAYS DO
        | log_action AS LOG "Watcher triggered with {{ctx.payload.hits.total}} hits" AT INFO FOREACH "ctx.payload.hits.hits" LIMIT 500
        | END;""".stripMargin

    assertDdl(System.nanoTime(), client.run(createWatcherWithInterval).futureValue)

    var rows = assertQueryRows(
      System.nanoTime(),
      client.run("SHOW WATCHER STATUS my_watcher_interval").futureValue
    )
    rows.size shouldBe 1
    var row = rows.head
    row.get("id") shouldBe Some("my_watcher_interval")
    row.get("is_healthy") shouldBe Some(true)
    row.get("is_operational") shouldBe Some(true)

    val createWatcherWithCron =
      """CREATE OR REPLACE WATCHER my_watcher_cron AS
        | AT SCHEDULE '* * * * * ?'
        | WITH INPUTS search_data AS FROM my_index WITHIN 1 MINUTE, http_data AS GET "https://jsonplaceholder.typicode.com/todos/1" HEADERS ("Accept" = "application/json") TIMEOUT (connection = "5s", read = "10s")
        | WHEN SCRIPT 'ctx.payload.hits.total > params.threshold' USING LANG 'painless' WITH PARAMS (threshold = 10) RETURNS TRUE
        | DO
        | log_action AS LOG "Watcher triggered with {{ctx.payload.hits.total}} hits" AT INFO FOREACH "ctx.payload.hits.hits" LIMIT 500
        | END;""".stripMargin

    assertDdl(System.nanoTime(), client.run(createWatcherWithCron).futureValue)

    rows = assertQueryRows(
      System.nanoTime(),
      client.run("SHOW WATCHER STATUS my_watcher_cron").futureValue
    )
    rows.size shouldBe 1
    row = rows.head
    row.get("id") shouldBe Some("my_watcher_cron")
    row.get("is_healthy") shouldBe Some(true)
    row.get("is_operational") shouldBe Some(true)

    if (supportsQueryWatchers) {
      rows = assertQueryRows(System.nanoTime(), client.run("SHOW WATCHERS").futureValue)
      rows.find(row => row.get("id").contains("my_watcher_interval")) match {
        case Some(row) =>
          row.get("is_healthy") shouldBe Some(true)
          row.get("is_operational") shouldBe Some(true)
        case None => fail("Watcher my_watcher_interval not found in SHOW WATCHERS")
      }
    }

    val dropWatcher = "DROP WATCHER IF EXISTS my_watcher_interval;"
    assertDdl(System.nanoTime(), client.run(dropWatcher).futureValue)

  }

  // ===========================================================================
  // 8. POLICIES — CREATE / DROP / EXECUTE
  // ===========================================================================

  behavior of "a WHERE predicate that must be scripted (story BIDC-8, AD-9)"

  /** 🔴 Row-set pins for the Painless filter emission, on a REAL cluster.
    *
    * Before BIDC-8 a function-wrapped predicate emitted `(param == null) ? null : <boolean>`, whose
    * ternary branches are `null` (Object) and a primitive `boolean`: Elasticsearch refused the
    * whole query at COMPILE time (`script_exception / compile error`, caused by
    * `class_cast_exception: Cannot cast from [boolean] to [java.lang.Object]`) — data-independent,
    * it failed even against an empty index. Two more defects sat on the same path: a composed
    * predicate was not parenthesised, so `?:` (the loosest operator in Painless) swallowed the
    * sibling — measured `WHERE status = 'A' OR id = 1` returning NO rows where one matches — and
    * `check` dispatched on the RAW operator, so a NOT was silently dropped (`WHERE NOT status =
    * 'A'` returned exactly the rows that DO equal 'A').
    *
    * The assertions below are ROW SETS, never script bytes, and every one of them is what ANSI
    * three-valued logic requires of a MISSING field: a predicate over NULL is NULL, so the row does
    * not match — and `NOT` over it stays NULL, so it does not match either.
    */
  it should "apply ANSI three-valued logic to a scripted WHERE, including NOT and composites" in {
    val create =
      """CREATE TABLE IF NOT EXISTS tvl_orders (
        |  id INT,
        |  status KEYWORD,
        |  amount DOUBLE,
        |  PRIMARY KEY (id)
        |)""".stripMargin
    assertDdl(System.nanoTime(), client.run(create).futureValue)
    // id 1: status = 'A'; id 2: status = 'B'; id 3: the `status` FIELD IS ABSENT from the document.
    // 🔴 Seeded through COPY INTO, not INSERT: `INSERT INTO tvl_orders (id, amount)` writes the
    // omitted column as an EMPTY STRING (measured — row 3 then matched `NOT UPPER(status) = 'A'`
    // legitimately), so it cannot express "this document never carried the field", which is the
    // only state that exercises the null guard.
    val tvlJsonl = java.io.File.createTempFile("tvl_orders_", ".jsonl")
    tvlJsonl.deleteOnExit()
    val tvlWriter = new java.io.PrintWriter(tvlJsonl)
    try {
      tvlWriter.println("""{"id": 1, "status": "A", "amount": 5.0}""")
      tvlWriter.println("""{"id": 2, "status": "B", "amount": 50.0}""")
      tvlWriter.println("""{"id": 3, "amount": 50.0}""")
    } finally tvlWriter.close()
    assertDml(
      System.nanoTime(),
      client.run(s"""COPY INTO tvl_orders FROM "${tvlJsonl.getAbsolutePath}";""").futureValue
    )
    // Fixture guard: the premise of every assertion below is that row 3 has NO `status` field.
    collectRows(
      System.nanoTime(),
      client.run("SELECT id FROM tvl_orders WHERE status IS NOT NULL").futureValue
    ).flatMap(_.get("id").map(_.toString.toDouble.toInt)).sorted shouldBe Seq(1, 2)

    // `collectRows`, not `assertQueryRows`: an un-LIMITed row query comes back as a QueryStream on
    // the licensed gateway since #209, and `assertQueryRows` accepts `QueryRows` only.
    def ids(where: String): Seq[Int] =
      collectRows(
        System.nanoTime(),
        client.run(s"SELECT id FROM tvl_orders $where").futureValue
      ).flatMap(_.get("id").map(_.toString.toDouble.toInt)).sorted

    // A function over a present field matches only the row it names; the MISSING row never matches.
    ids("WHERE UPPER(status) = 'A'") shouldBe Seq(1)
    // NOT over a MISSING field is NULL, not TRUE: row 3 must NOT appear.
    ids("WHERE NOT UPPER(status) = 'A'") shouldBe Seq(2)
    ids("WHERE UPPER(status) <> 'A'") shouldBe Seq(2)
    // Composition: the guard of one operand must not swallow the other.
    ids("WHERE UPPER(status) = 'A' OR id = 1") shouldBe Seq(1)
    ids("WHERE UPPER(status) = 'A' AND id = 1") shouldBe Seq(1)
    ids("WHERE NOT UPPER(status) = 'A' AND id = 1") shouldBe Seq.empty[Int]
    ids("WHERE NOT UPPER(status) = 'A' OR id = 1") shouldBe Seq(1, 2)
    // 🔴 With NO function the engine does not script at all, and the contrast is worth pinning:
    // a bare column becomes a TERM query, so `OR` is a `bool.should` of two clauses …
    ids("WHERE status = 'A' OR id = 1") shouldBe Seq(1)
    // … and `NOT` becomes Elasticsearch's `must_not`, beside the column's `exists`: row 3, which
    // does not carry the field, is left out, as ANSI reads `NOT NULL` (NULL). A `must_not` alone
    // included it; both routes now agree.
    ids("WHERE NOT status = 'A'") shouldBe Seq(2)
    // A numeric function family, so the rule is not string-specific (`amount` is present on all).
    ids("WHERE ABS(amount) > 10") shouldBe Seq(2, 3)
    ids("WHERE LOWER(status) = 'a' AND ABS(amount) > 10") shouldBe Seq.empty[Int]

    // 🔴 Review B-2 / M-5 — the SAME predicate must give the SAME rows in either writing order.
    // `WhereParser.predicate` is `criteria ~ (and|or) ~ not.? ~ criteria`, so a `NOT` written AFTER
    // the operator lands on the PREDICATE, and the predicate used to emit it two different ways:
    // `asFilter` wrapped the UN-negated right criterion in a `must_not` (which MATCHES a document
    // that lacks the field) while `painless` rendered `!(left && right)` (which negates the whole
    // composite). MEASURED on live ES 8.18.3 BEFORE the fix: the first line returned [2], the
    // second [2, 3] — the same query, different rows by writing order, and row 3 is the one with no
    // `status` field at all. The NOT is now folded into the criterion it qualifies, so both paths
    // agree and `check` folds it into the operator.
    ids("WHERE NOT UPPER(status) = 'A' AND ABS(amount) > 10") shouldBe Seq(2)
    ids("WHERE ABS(amount) > 10 AND NOT UPPER(status) = 'A'") shouldBe Seq(2)

    // 🔴 Review M-6 / L-10 — `LIKE` over a function.
    // BEFORE: `NOT LIKE` died with `scala.MatchError: LIKE` out of the query builder (there was no
    // negated spelling for it and `ComparisonOperator.not` was a partial function), and plain
    // `LIKE` emitted the un-parseable `left1 .matches "A%"` (`invalid sequence of tokens`). Two
    // repaired spellings were then REFUTED on live ES before the shipped one:
    // `left1.matches("A.*")` is `dynamic method [java.lang.String, matches/1] not found` and
    // `Pattern.compile("A.*")` is `static method [java.util.regex.Pattern, compile/1] not found`.
    // A `%`-only pattern now decomposes into whitelisted String methods, which is also the only
    // form that works on ES 6.8 (regex literals are disabled there by default).
    ids("WHERE UPPER(status) LIKE 'A%'") shouldBe Seq(1)
    ids("WHERE UPPER(status) NOT LIKE 'A%'") shouldBe Seq(2) // NOT the absent row — ANSI
    ids("WHERE UPPER(status) LIKE '%A%'") shouldBe Seq(1)

    // 🔴 Review L-8 — `IN` and `BETWEEN` over a function.
    // BEFORE: both fell through to `termsQuery` / `rangeQuery` keyed on `identifier.name`, which is
    // the EMPTY STRING for a function wrapper, so Elasticsearch rejected `{"terms":{"":[…]}}` and
    // `{"range":{"":{…}}}` with the opaque `[bool] failed to parse field [filter]`.
    ids("WHERE UPPER(status) IN ('A','B')") shouldBe Seq(1, 2)
    ids("WHERE UPPER(status) NOT IN ('A','B')") shouldBe Seq.empty[Int] // not row 3 — ANSI
    ids("WHERE ABS(amount) BETWEEN 1 AND 100") shouldBe Seq(1, 2, 3)
    ids("WHERE ABS(amount) BETWEEN 1 AND 10") shouldBe Seq(1)

    // 🔴 Review B-2 case C2 — the same fold inside a CASE, where the NOT used to negate the WHOLE
    // composite: `CASE WHEN a AND NOT b` emitted `!((a) && (b))`, so an absent `b` took the THEN
    // branch where ANSI takes ELSE. Row 3 (no `status`) must be 0; row 2 must be 1, so this is not
    // satisfied by collapsing everything to 0.
    def caseValue(expr: String): Seq[(Int, String)] =
      collectRows(
        System.nanoTime(),
        client.run(s"SELECT id, $expr AS c FROM tvl_orders").futureValue
      ).flatMap { row =>
        row.get("id").map(_.toString.toDouble.toInt).map { id =>
          // A script field comes back wrapped in Elasticsearch's per-field array on every path,
          // and its single element is `null` for the absent row -- so every unwrap here is
          // null-safe, and an ABSENT `c` reads the same as a null one.
          id -> row
            .get("c")
            .map {
              case seq: Seq[_] =>
                seq.headOption.map(v => if (v == null) "null" else v.toString).getOrElse("null")
              case other => if (other == null) "null" else other.toString
            }
            .getOrElse("null")
        }
      }.sortBy(_._1)

    caseValue("CASE WHEN amount > 10 AND NOT status = 'A' THEN 1 ELSE 0 END").map { case (id, v) =>
      id -> v.toDouble.toInt
    } shouldBe Seq(1 -> 0, 2 -> 1, 3 -> 0)

    // 🔴 Review H-3 — the `false` collapse belongs to a CONDITION. A PROJECTED function keeps its
    // `null`, because it goes through `Identifier.painless`, a different renderer. Without this the
    // fix could have been "read" as turning every absent field into a value.
    caseValue("UPPER(status)") shouldBe Seq(1 -> "A", 2 -> "B", 3 -> "null")

    // 🔴 Round 10, BLOCKING-1 — the round-9 mirror-order pair used `UPPER(status) = 'A'`, a
    // `GenericExpression`, which is the ONE criteria class that already carried `negated`. That is
    // exactly why the hole survived, so the pins below cover every OTHER class that can carry a
    // `NOT`. MEASURED on live ES 8.18.3 before the fix, over a document with `status` but NO
    // `amount`: `WHERE status = 'A' AND NOT ABS(amount) BETWEEN 1 AND 10` returned that row while
    // the mirror `WHERE ABS(amount) NOT BETWEEN 1 AND 10 AND status = 'A'` returned none — the
    // `must_not` wrapping the guarded script INCLUDED the document the guard had excluded. Row 3 is
    // the one with no `status`; rows 1 and 2 carry `amount` 5 and 50.
    ids("WHERE status = 'A' AND NOT ABS(amount) BETWEEN 1 AND 100") shouldBe Seq.empty[Int]
    ids("WHERE ABS(amount) NOT BETWEEN 1 AND 100 AND status = 'A'") shouldBe Seq.empty[Int]
    ids("WHERE status = 'B' AND NOT UPPER(status) IN ('A')") shouldBe Seq(2)
    ids("WHERE UPPER(status) NOT IN ('A') AND status = 'B'") shouldBe Seq(2)
    ids("WHERE status = 'A' AND NOT amount IS NULL") shouldBe Seq(1)
    ids("WHERE amount IS NOT NULL AND status = 'A'") shouldBe Seq(1)

    // 🔴 Round 10, HIGH-2 — in SQL only `%` and `_` are wildcards. Before the fix the SAME pattern
    // meant three different things: the native `regexp` read `.` as any character, the
    // string-method path read it literally, and the Painless regex read it as any character again.
    // `status` here is 'A' / 'B' / absent, so a literal-dot pattern matches nothing and a
    // regex-dot one would match 'A' — the assertion distinguishes them.
    ids("WHERE status LIKE 'A.'") shouldBe Seq.empty[Int]
    ids("WHERE UPPER(status) LIKE 'A.'") shouldBe Seq.empty[Int]
    ids("WHERE UPPER(status) LIKE 'A'") shouldBe Seq(1)
    // ⚠️ The `_` wildcard is NOT asserted here — it compiles to a Painless regex, which stock
    // Elasticsearch 6.8 refuses. It has its own capability-gated test below; everything in THIS
    // test takes the whitelisted string-method path and therefore holds on every supported major.

    // 🔴 Round 10, MEDIUM-1 — `LIKE ''` over a function emitted `left1 ==~ //`, and `//` opens a
    // Painless COMMENT: `unexpected character [//))))]`. The native form always answered `[]`.
    ids("WHERE UPPER(status) LIKE ''") shouldBe Seq.empty[Int]
    ids("WHERE status LIKE ''") shouldBe Seq.empty[Int]
    // … and the all-wildcard patterns, which share the empty core, match every NON-NULL value —
    // row 3 has no `status`, so it is absent from both.
    ids("WHERE UPPER(status) LIKE '%'") shouldBe Seq(1, 2)
    ids("WHERE UPPER(status) LIKE '%%'") shouldBe Seq(1, 2)

    // 🔴 Round 10, MEDIUM-3 — a `CASE … THEN x END` with NO `ELSE`. SQL says the missing branch is
    // NULL; Painless types a ternary from its branches, so the emission used to be the truncated
    // `param2 ? 1` (`unexpected token ['<EOF>']`) and then, once the `: null` was added,
    // `Cannot cast from [int] to [java.lang.Object]`. Both were live 400s.
    caseValue("CASE WHEN UPPER(status) = 'A' THEN 1 END").map { case (id, v) =>
      id -> v
    } shouldBe Seq(1 -> "1", 2 -> "null", 3 -> "null")

    // 🔴 Round 11, M-2 — `%%` means what `%` means, but the fast-path test stripped only ONE
    // leading and ONE trailing `%`, so `'%%A'` fell through to a regex. MEASURED on live ES 8.18.3
    // before the fix: `circuit_breaking_exception: Regular expression considered too many
    // characters`; on 6.8 the same shape is `Regexes are disabled`. Collapsing the runs first makes
    // the documented rule ("no `_`, `%` only at the ends") TRUE as written.
    ids("WHERE UPPER(status) LIKE '%%A'") shouldBe Seq(1)
    ids("WHERE UPPER(status) LIKE 'A%%'") shouldBe Seq(1)
    ids("WHERE UPPER(status) LIKE '%%'") shouldBe Seq(1, 2)

    // 🔴 Round 11, M-1 — a `CASE … END` with no `ELSE` is NULL-valued, and until now it reached a
    // comparison unguarded. `= 1` hid it (Painless tolerates `null == 1`); everything else did not.
    // MEASURED before the fix: `> 0` gave `Cannot invoke "Object.getClass()" because "leftObject"
    // is null` and the string form `cannot access method/field [compareTo] from a null def
    // reference`. Row 3 carries no `status`, so its CASE is NULL and it must not match either.
    ids("WHERE (CASE WHEN UPPER(status) = 'A' THEN 1 END) > 0") shouldBe Seq(1)
    ids("WHERE (CASE WHEN UPPER(status) = 'A' THEN 'y' END) = 'y'") shouldBe Seq(1)
    ids("WHERE (CASE WHEN UPPER(status) = 'A' THEN 1 END) = 1") shouldBe Seq(1)

    // A full-text `MATCH` has no negated spelling of its own, so `NOT match(...)` takes
    // Elasticsearch's `must_not`; the bridge stands it beside the column's `exists`, so row 3, with
    // no `status`, is left out, as ANSI reads `NOT UNKNOWN` (UNKNOWN). A `must_not` alone included
    // it.
    ids("WHERE amount = 50 AND NOT match(status) against ('A')") shouldBe Seq(2)

    assertDdl(System.nanoTime(), client.run("DROP TABLE IF EXISTS tvl_orders").futureValue)
  }

  /** 🔴 CI CAUGHT THIS, not me (run 34683904367): the shape below was asserted on every major and
    * FAILS on both ES 6 clients with `illegal_state_exception: Regexes are disabled. Set
    * [script.painless.regex.enabled] to [true]`.
    *
    * The product behaviour is correct and documented — a `LIKE` compiles to whitelisted `String`
    * methods only when the pattern has no `_` and uses `%` at the ends alone, and everything else
    * becomes a Painless regex, which 6.x disables BY DEFAULT. The defect was the TEST, which
    * certified a shape on a configuration users of 6.8 do not have.
    *
    * ⚠️ And a correction to this story's own record: round 9 reported this ANSI suite green on
    * 6.8.23 / 7.17.29 / 8.18.3 / 9.0.3, which was true OF ROUND 9's CONTENT — every `LIKE` shape
    * then took the string-method path. Round 10 added the `_` shape and re-ran only 8.18.3, so the
    * 6.8 claim was carried forward STALE rather than re-derived. CI is the authority.
    *
    * The fix is a capability gate, NOT enabling `script.painless.regex.enabled` in the ES 6
    * fixture: a suite that turns a non-default setting on certifies a cluster nobody runs.
    */
  it should "apply the same rule to a LIKE pattern that needs a Painless regex" in {
    assume(
      supportsPainlessRegex,
      "Painless regexes are disabled by default before Elasticsearch 7 " +
      "(script.painless.regex.enabled), so a LIKE pattern that compiles to one cannot run here"
    )
    val create =
      """CREATE TABLE IF NOT EXISTS tvl_regex (
        |  id INT,
        |  status KEYWORD,
        |  PRIMARY KEY (id)
        |)""".stripMargin
    assertDdl(System.nanoTime(), client.run(create).futureValue)
    val jsonl = java.io.File.createTempFile("tvl_regex_", ".jsonl")
    jsonl.deleteOnExit()
    val writer = new java.io.PrintWriter(jsonl)
    try {
      writer.println("""{"id": 1, "status": "A"}""")
      writer.println("""{"id": 2, "status": "AB"}""")
      writer.println("""{"id": 3}""") // the `status` field is ABSENT
    } finally writer.close()
    assertDml(
      System.nanoTime(),
      client.run(s"""COPY INTO tvl_regex FROM "${jsonl.getAbsolutePath}";""").futureValue
    )

    def ids(where: String): Seq[Int] =
      collectRows(
        System.nanoTime(),
        client.run(s"SELECT id FROM tvl_regex $where").futureValue
      ).flatMap(_.get("id").map(_.toString.toDouble.toInt)).sorted

    // `_` is exactly ONE character, so `'A_'` matches `AB` and not `A` — and the row with no
    // `status` matches neither, which is the ANSI rule this whole suite is about.
    ids("WHERE UPPER(status) LIKE 'A_'") shouldBe Seq(2)
    ids("WHERE UPPER(status) LIKE 'A'") shouldBe Seq(1)
    // A `%` that is NOT at an end also needs the regex, and this is the shape whose "pure `%`
    // patterns are safe everywhere" claim round 10 had to retract.
    ids("WHERE UPPER(status) LIKE 'A%B'") shouldBe Seq(2)
    ids("WHERE UPPER(status) NOT LIKE 'A_'") shouldBe Seq(1) // NOT the absent row — ANSI

    assertDdl(System.nanoTime(), client.run("DROP TABLE IF EXISTS tvl_regex").futureValue)
  }

  behavior of "POLICIES statements"

  it should "create, show, execute and drop a policy" in {

    assume(supportsEnrichPolicies, "Enrich policies are not supported in this environment")

    val createIndex =
      """CREATE TABLE IF NOT EXISTS dql_users (
        |  id INT NOT NULL,
        |  name VARCHAR FIELDS(
        |    raw KEYWORD
        |  ) OPTIONS (fielddata = true),
        |  age INT,
        |  birthdate DATE,
        |  profile STRUCT FIELDS(
        |    city VARCHAR OPTIONS (fielddata = true),
        |    followers INT
        |  )
        |);""".stripMargin

    assertDdl(System.nanoTime(), client.run(createIndex).futureValue)

    val createPolicy =
      """CREATE OR REPLACE ENRICH POLICY my_policy
        |FROM dql_users
        |ON id
        |ENRICH name, profile.city
        |WHERE age > 10;""".stripMargin

    assertDdl(System.nanoTime(), client.run(createPolicy).futureValue)

    var rows =
      assertQueryRows(System.nanoTime(), client.run("SHOW ENRICH POLICIES").futureValue)
    rows.size shouldBe 1
    var enrichPolicy = rows.head
    enrichPolicy.get("name") shouldBe Some("my_policy")
    enrichPolicy.get("type") shouldBe Some("match")
    enrichPolicy.get("indices") shouldBe Some("dql_users")
    enrichPolicy.get("match_field") shouldBe Some("id")
    enrichPolicy.get("enrich_fields") shouldBe Some("name,profile.city")
    enrichPolicy
      .getOrElse("query", "")
      .asInstanceOf[String]
      .contains("""{"bool":{"filter":[{"range":{"age":{""") shouldBe true

    rows =
      assertQueryRows(System.nanoTime(), client.run("SHOW ENRICH POLICY my_policy").futureValue)
    rows.size shouldBe 1
    enrichPolicy = rows.head
    enrichPolicy.get("name") shouldBe Some("my_policy")
    enrichPolicy.get("type") shouldBe Some("match")
    enrichPolicy.get("indices") shouldBe Some("dql_users")
    enrichPolicy.get("match_field") shouldBe Some("id")
    enrichPolicy.get("enrich_fields") shouldBe Some("name,profile.city")
    enrichPolicy
      .getOrElse("query", "")
      .asInstanceOf[String]
      .contains("""{"bool":{"filter":[{"range":{"age":{""") shouldBe true

    val executePolicy = "EXECUTE ENRICH POLICY my_policy;"
    rows = assertQueryRows(System.nanoTime(), client.run(executePolicy).futureValue)
    rows.size shouldBe 1
    val row = rows.head
    row.getOrElse("policy_name", "") shouldBe "my_policy"
    row.getOrElse("status", "") shouldBe EnrichPolicyTaskStatus.Completed.name
    row.getOrElse("health", "") shouldBe HealthStatus.Green.name

    val dropPolicy = "DROP ENRICH POLICY IF EXISTS my_policy;"
    assertDdl(System.nanoTime(), client.run(dropPolicy).futureValue)
  }

}
