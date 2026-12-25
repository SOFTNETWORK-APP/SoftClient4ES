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

package app.softnetwork.elastic.sql

import app.softnetwork.elastic.sql.bridge._
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.{
  CreateTable,
  Criteria,
  SingleSearch,
  TemporalLiterals,
  Where
}
import app.softnetwork.elastic.sql.schema.{Table => SchemaTable}
import app.softnetwork.elastic.sql.serialization.JacksonConfig
import app.softnetwork.elastic.sql.transform.TransformSource
import com.fasterxml.jackson.databind.JsonNode
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.util.Try

/** A materialized view's `WHERE` deploys the bytes the query of its body runs (story TF-3).
  *
  * The source query of a transform is rendered by ONE function, `bridge.transformSourceNode`: the 7
  * / 8 / 9 clients deploy through it and answer `TransformApi.transformSourceQuery` with it. It
  * rendered in a Transform context of its own, which read the destination's names and dropped the
  * query's conversions: `WHERE YEAR(dt) = 2024` deployed `param1 == 2024` over the raw date and the
  * view stored no row where the query returned five; a `COALESCE` over a DATE failed CREATE.
  *
  * Every row compares nodes re-parsed by ONE mapper, never text (`JsonNode.equals` across node
  * factories reads an int and a long as different, and Elasticsearch reorders keys). The executed
  * rows -- each source query run on a real cluster, as a search and through `_transform/_preview`
  * -- live in the testkit's `TransformSourceQueryIntegrationSpec`.
  */
class TransformSourceQuerySpec extends AnyFlatSpec with Matchers {

  /** 2026-12-25T00:00:00Z, the instant every clock binds. */
  private val ts: Long = 1798156800000L

  private val mapper = JacksonConfig.objectMapper

  private def canon(n: JsonNode): JsonNode = mapper.readTree(mapper.writeValueAsString(n))

  private def json(text: String): JsonNode = mapper.readTree(text)

  // ---------------------------------------------------------------------------- the tables

  private val typedColumns: Seq[(String, String)] = Seq(
    "id"   -> "INT",
    "k"    -> "KEYWORD",
    "n"    -> "INT",
    "l"    -> "BIGINT",
    "dbl"  -> "DOUBLE",
    "dt"   -> "DATE",
    "ts"   -> "TIMESTAMP",
    "b"    -> "BOOLEAN",
    "sid"  -> "INT",
    "tags" -> "ARRAY<KEYWORD>"
  )

  private def typedDdl(prefix: String): String =
    typedColumns.map { case (c, t) => s"$prefix$c $t" }.mkString("(", ", ", "") +
    s", PRIMARY KEY (${prefix}id))"

  private def ddlSchema(table: String, columns: String): SchemaTable =
    Parser(s"CREATE TABLE $table $columns") match {
      case Right(ct: CreateTable) => ct.schema
      case other                  => fail(s"DDL $table: $other")
    }

  private lazy val schemas: Map[String, SchemaTable] = Map(
    "tf3_typed" -> ddlSchema("tf3_typed", typedDdl("")),
    "tf3_empty" -> ddlSchema("tf3_empty", typedDdl("")),
    "tf3_nested" -> ddlSchema(
      "tf3_nested",
      "(id INT, items ARRAY<STRUCT> FIELDS (sku KEYWORD, qty INT), PRIMARY KEY (id))"
    ),
    "tf3_dim2" -> ddlSchema(
      "tf3_dim2",
      "(id INT, code KEYWORD, label VARCHAR, since DATE, PRIMARY KEY (id))"
    )
  )

  /** `tf3_typed` with every column spelled `zz_<column>`. */
  private lazy val renamedSchemas: Map[String, SchemaTable] = Map(
    "tf3_typed" -> ddlSchema("tf3_typed", typedDdl("zz_")),
    "tf3_empty" -> ddlSchema("tf3_empty", typedDdl("zz_"))
  )

  // ---------------------------------------------------------------------------- the population

  final case class Shape(id: String, table: String, sql: String)

  private def where(id: String, condition: String): Shape =
    Shape(id, "tf3_typed", s"SELECT id, n FROM tf3_typed WHERE $condition")

  /** AC 1's single-table population: each mechanism the Transform context had has a shape (DS-5).
    */
  private val population: Seq[Shape] = Seq(
    where("V1", "YEAR(dt) = 2024"),
    where("V2", "MONTH(dt) = 1"),
    where("V3", "YEAR(ts) = 2024"),
    where("V4", "COALESCE(dt, '2024-01-15') = '2024-01-15'"),
    where("V5", "COALESCE(dt, '2024-01-15') > '2024-01-15'"),
    where("V7", "b <> n"),
    where("V8", "n > 1"),
    where("V9", "UPPER(k) = 'A'"),
    where("V10", "n + 1 > 3"),
    where("V11", "l > n"),
    where("V12", "ABS(n) >= 2"),
    where("V13", "GREATEST(n, l) > 5"),
    where("V14", "GREATEST(dt, '2024-02-01') > '2024-02-15'"),
    where("V15", "dt > '2024-01-15'"),
    where("V16", "n IS NULL"),
    where("V17", "COALESCE(n, 0) = 0"),
    where("V18", "DATEDIFF(CURRENT_DATE, dt) > 0"),
    where("V19", "dt < CURRENT_DATE"),
    where("V20", "DATE_TRUNC(dt, MONTH) = '2024-01-01'"),
    where("V21", "CASE WHEN n IS NULL THEN 9 ELSE n END > 1"),
    where("V23", "ROUND(dbl, 0) = 2"),
    where("V24", "CASE WHEN dt::DATE IS NULL THEN 'n' ELSE dt::VARCHAR END = '2024-01-15'"),
    where(
      "V25",
      "CASE WHEN ts::TIME IS NULL THEN 'n' ELSE ts::VARCHAR END = '2024-01-15 08:00:00'"
    ),
    where(
      "V26",
      "CASE WHEN ts::DATE IS NULL THEN 'n' ELSE ts::VARCHAR END = '2024-01-15 08:00:00'"
    ),
    where("V27", "CASE WHEN dt::TIME IS NULL THEN 'n' ELSE dt::VARCHAR END = '2024-01-15'"),
    where("V28", "GREATEST(dt, '2024-02-01') - dt > 10"),
    where("V29", "UPPER(tags) = 'A'"),
    Shape("A1", "tf3_typed", "SELECT id, n AS m FROM tf3_typed WHERE n + 1 > 3"),
    Shape("A2", "tf3_typed", "SELECT id, dt AS d FROM tf3_typed WHERE YEAR(dt) = 2024"),
    Shape("E1", "tf3_empty", "SELECT id, n FROM tf3_empty WHERE YEAR(dt) = 2024"),
    Shape(
      "E3",
      "tf3_empty",
      "SELECT id, n FROM tf3_empty WHERE COALESCE(dt, '2024-01-15') = '2024-01-15'"
    ),
    Shape("N1", "tf3_nested", "SELECT id FROM tf3_nested WHERE items.qty > 1")
  )

  // ---------------------------------------------------------------------------- typings, renders

  private def parsed(sql: String): SingleSearch = Parser(sql) match {
    case Right(s: SingleSearch) => s
    case other                  => fail(s"[$sql] expected a SingleSearch, got $other")
  }

  /** As softclient4es-extensions types a view's body: one schema per table. */
  private def typedAll(sql: String, tables: Map[String, SchemaTable] = schemas): SingleSearch =
    parsed(sql).updateAll(tables)

  /** As the query path attaches its one schema. */
  private def typedOne(shape: Shape): SingleSearch =
    parsed(shape.sql).update(Some(schemas(shape.table)))

  /** The query path, Docker-free: the temporal literals read by the schema, the statement resolved
    * against it and checked (`SearchApi.resolveWithSchema`).
    */
  private def queryTyped(shape: Shape): SingleSearch = {
    val schema = schemas(shape.table)
    TemporalLiterals(parsed(shape.sql), schema) match {
      case Right(literals) =>
        val resolved = literals.update(Some(schema))
        resolved.validateResolved() match {
          case Left(reason) => fail(s"[${shape.sql}] refused: $reason")
          case Right(_)     => resolved
        }
      case Left(reason) => fail(s"[${shape.sql}] literals: $reason")
    }
  }

  /** What a client deploys: `TransformConfig.node` -> `TransformSource.node`, through the bridge's
    * ONE source-query function.
    */
  private def deployed(
    criteria: Option[Criteria],
    index: String,
    target: PainlessTarget
  ): JsonNode =
    canon(
      TransformSource(Seq(index), criteria)
        .node((c: Criteria) => transformSourceNode(c)(ts, target))
        .path("query")
    )

  private def sourceQuery(s: SingleSearch, target: PainlessTarget): JsonNode =
    deployed(s.where.flatMap(_.criteria), s.from.mainTable.name, target)

  /** The `query` node the SELECT sends as a search. */
  private def queryNode(s: SingleSearch, target: PainlessTarget): JsonNode =
    canon(
      json(
        requestToElasticSearchRequest(s)(
          ts,
          PainlessContextType.Query,
          SearchBodySerializer.Default,
          target
        ).query
      ).path("query")
    )

  /** The majors a transform is created on, and the default the bridge's conversions fall to. */
  private val targets: Seq[PainlessTarget] =
    Seq(PainlessTarget.Default, PainlessTarget(7), PainlessTarget(8), PainlessTarget(9))

  // ---------------------------------------------------------------------------- AC 1

  "the source query of a view's WHERE" should "be the query node its SELECT sends, under both typings, on every major" in {
    for (shape <- population; target <- targets) {
      val query = queryNode(queryTyped(shape), target)
      withClue(s"${shape.id} [${shape.sql}] $target, one schema per table: ") {
        sourceQuery(typedAll(shape.sql), target) shouldBe query
      }
      withClue(s"${shape.id} [${shape.sql}] $target, its one schema: ") {
        sourceQuery(typedOne(shape), target) shouldBe query
      }
    }
  }

  /** The bytes the query sends for the shapes the Transform context rendered otherwise, one per
    * removed branch (DS-5): the date part read off the date, the conversions of a conditional's
    * arms, a whole number's `ABS` and `GREATEST`, a date reducer, the clock bound to the caller's
    * instant, the column read by its own name and not its SELECT alias, the nested wrapper.
    */
  private val pins: Seq[(String, String)] = Seq(
    "V1" ->
    """{"bool":{"filter":[{"script":{"script":{"lang":"painless","source":"def param1 = (doc['dt'].size() == 0 ? null : doc['dt'].value.toInstant().atZone(ZoneId.of('Z')).get(ChronoField.YEAR)); param1 == null ? false : (param1 == 2024)"}}}]}}""",
    "V4" ->
    """{"bool":{"filter":[{"script":{"script":{"lang":"painless","source":"def param1 = (doc['dt'].size() == 0 ? null : doc['dt'].value); def param2 = LocalDate.parse((\"2024-01-15\").replace(\"/\", \"-\"), DateTimeFormatter.ofPattern(\"yyyy-MM-dd\")); def left1 = (param1 != null ? param1.toInstant().atZone(ZoneId.of('Z')).toLocalDate() : LocalDate.ofEpochDay(19737L)); (left1 == null ? false : ((left1.isEqual(param2))))"}}}]}}""",
    "V12" ->
    """{"bool":{"filter":[{"script":{"script":{"lang":"painless","source":"def param1 = (doc['n'].size() == 0 ? null : doc['n'].value); def left1 = (param1 == null) ? null : ((param1) < 0 ? -(param1) : (param1)); (left1 == null ? false : ((left1 >= 2)))"}}}]}}""",
    "V13" ->
    """{"bool":{"filter":[{"script":{"script":{"lang":"painless","source":"def param1 = (doc['n'].size() == 0 ? null : doc['n'].value); def param2 = (doc['l'].size() == 0 ? null : doc['l'].value); def lv1 = (param1 == null ? param2 : (param2 == null ? param1 : (param1 >= param2 ? param1 : param2))); def left2 = (lv1 == null ? lv1 : (def) ((long) lv1)); (left2 == null ? false : ((left2 > 5)))"}}}]}}""",
    "V14" ->
    """{"bool":{"filter":[{"script":{"script":{"lang":"painless","source":"def param1 = (doc['dt'].size() == 0 ? null : doc['dt'].value); def lv1 = (param1 == null ? null : (def)(Math.floor(param1.toInstant().toEpochMilli() / 86400000.0) * 86400000.0)); def param2 = LocalDate.parse((\"2024-02-15\").replace(\"/\", \"-\"), DateTimeFormatter.ofPattern(\"yyyy-MM-dd\")); def left2 = Instant.ofEpochMilli((long) ((lv1 == null ? 1706745600000L : Math.max(lv1, 1706745600000L)))).atZone(ZoneId.of('Z')).toInstant().atZone(ZoneId.of('Z')).toLocalDate(); (left2 == null ? false : ((left2.isAfter(param2))))"}}}]}}""",
    "V18" ->
    """{"bool":{"filter":[{"script":{"script":{"lang":"painless","source":"def param1 = (doc['dt'].size() == 0 ? null : doc['dt'].value.toInstant().atZone(ZoneId.of('Z'))); def param2 = ZonedDateTime.ofInstant(Instant.ofEpochMilli(params.__now__), ZoneId.of('Z')).toLocalDate(); def left1 = (param1 == null) ? null : Long.valueOf(ChronoUnit.DAYS.between(param1.toLocalDate(), LocalDate.from((param2 == null ? null : param2 instanceof LocalDate ? param2.atStartOfDay(ZoneId.of('Z')) : param2 instanceof LocalDateTime ? param2.atZone(ZoneId.of('Z')) : param2.withZoneSameInstant(ZoneId.of('Z')))))); (left1 == null ? false : ((left1 > 0)))","params":{"__now__":1798156800000}}}}]}}""",
    "V20" ->
    """{"bool":{"filter":[{"script":{"script":{"lang":"painless","source":"def param1 = (doc['dt'].size() == 0 ? null : doc['dt'].value.toInstant().atZone(ZoneId.of('Z')).withDayOfMonth(1).truncatedTo(ChronoUnit.DAYS)); def param2 = ZonedDateTime.parse((\"2024-01-01T00:00:00Z\").replace(\" \", \"T\"), DateTimeFormatter.ISO_DATE_TIME.withZone(ZoneId.of('Z'))); param1 == null ? false : (param1.isEqual(param2))"}}}]}}""",
    "V24" ->
    """{"bool":{"filter":[{"script":{"script":{"lang":"painless","source":"def param1 = (doc['dt'].size() == 0 ? null : doc['dt'].value); def param2 = param1 == null; def param3 = (param1 == null ? null : String.valueOf(param1 instanceof LocalDate ? param1 : param1 instanceof LocalDateTime ? param1.toLocalDate() : param1.toInstant().atZone(ZoneId.of('Z')).toLocalDate())); def left1 = param2 ? \"n\" : param3; (left1 == null ? false : ((left1.compareTo(\"2024-01-15\") == 0)))"}}}]}}""",
    "V28" ->
    """{"bool":{"filter":[{"script":{"script":{"lang":"painless","source":"def param1 = (doc['dt'].size() == 0 ? null : doc['dt'].value); def lv1 = (param1 == null ? null : (def)(Math.floor(param1.toInstant().toEpochMilli() / 86400000.0) * 86400000.0)); def lv2 = Instant.ofEpochMilli((long) ((lv1 == null ? 1706745600000L : Math.max(lv1, 1706745600000L)))).atZone(ZoneId.of('Z')).toInstant().atZone(ZoneId.of('Z')).toLocalDate(); def left3 = (lv2 == null || param1 == null) ? null : (def)(((long) (Math.floor((lv2 == null ? null : lv2 instanceof LocalDate ? lv2.atStartOfDay(ZoneId.of('Z')) : lv2 instanceof LocalDateTime ? lv2.atZone(ZoneId.of('Z')) : lv2.withZoneSameInstant(ZoneId.of('Z'))).toInstant().toEpochMilli() / 86400000.0) - Math.floor(param1.toInstant().toEpochMilli() / 86400000.0)))); (left3 == null ? false : ((left3 > 10)))"}}}]}}""",
    "A1" ->
    """{"bool":{"filter":[{"script":{"script":{"lang":"painless","source":"def param1 = (doc['n'].size() == 0 ? null : doc['n'].value); def left1 = (param1 == null) ? null : (param1 + 1); (left1 == null ? false : ((left1 > 3)))"}}}]}}""",
    "A2" ->
    """{"bool":{"filter":[{"script":{"script":{"lang":"painless","source":"def param1 = (doc['dt'].size() == 0 ? null : doc['dt'].value.toInstant().atZone(ZoneId.of('Z')).get(ChronoField.YEAR)); param1 == null ? false : (param1 == 2024)"}}}]}}""",
    "N1" ->
    """{"bool":{"filter":[{"nested":{"path":"items","query":{"range":{"items.qty":{"gt":1}}},"ignore_unmapped":true}}]}}"""
  )

  it should "read what the query reads: the conversions, the column's own name, the clock, the nested path" in {
    pins.foreach { case (id, expected) =>
      val shape = population.find(_.id == id).getOrElse(fail(s"no shape $id"))
      withClue(s"$id [${shape.sql}]: ") {
        sourceQuery(typedAll(shape.sql), PainlessTarget(8)) shouldBe json(expected)
      }
    }
  }

  it should "bind a clock read by a script to the instant it is rendered at (DS-4)" in {
    val v18 = typedAll(population.find(_.id == "V18").get.sql).where.flatMap(_.criteria).get
    // re-parsed by the one mapper, as every row here: the builder's own node is not searched
    val node = canon(transformSourceNode(v18)(ts, PainlessTarget(8)))
    Option(node.findValue("params")).map(_.path("__now__").asLong()) shouldBe Some(ts)
    // a clock rendered as date math is the query's date math, bound by Elasticsearch
    val v19 = typedAll(population.find(_.id == "V19").get.sql).where.flatMap(_.criteria).get
    val math = mapper.writeValueAsString(transformSourceNode(v19)(ts, PainlessTarget(8)))
    math should include("\"now/d\"")
    math should not include "__now__"
  }

  // ---------------------------------------------------------------------------- DS-7 parity rows

  /** The WHERE rows the sql module pinned in the Transform context (`ConditionalArmClassSpec`,
    * `QuotedArmReadingSpec`, `NullLogicContextSpec`), each now the source query of a view: the
    * query's bytes.
    */
  private lazy val parityRows: Seq[(SchemaTable, String)] = {
    val armClass = ddlSchema("t", "(name KEYWORD, d DATE, d2 DATE, ts TIMESTAMP, n INT)")
    val quoted = ddlSchema("t", "(k KEYWORD, n INT, d DATE, d2 DATE, ts TIMESTAMP)")
    val nullLogic = ddlSchema(
      "tf1b_src",
      "(id KEYWORD, k KEYWORD, n INT, m INT, x DOUBLE, d DATE, f KEYWORD, c KEYWORD, " +
      "b BOOLEAN, b2 BOOLEAN, o STRUCT FIELDS(p INT))"
    )
    val operands = Seq("n", "x", "d", "f", "b", "o.p") ++
      Seq("n::VARCHAR", "d::VARCHAR", "d::DATE", "d::TIME", "x::BIGINT", "f::VARCHAR", "b::INT")
    def nullTests(o: String): Seq[String] = Seq(
      s"CASE WHEN $o IS NULL THEN 'n' ELSE 'v' END = 'n'",
      s"CASE WHEN $o IS NOT NULL THEN 'v' ELSE 'n' END = 'n'",
      s"$o IS NULL",
      s"$o IS NOT NULL"
    )
    Seq(
      armClass -> "SELECT name FROM t WHERE COALESCE(d2, d) > ts",
      armClass -> "SELECT name FROM t WHERE ts > CASE WHEN n > 0 THEN d ELSE d2 END",
      quoted   -> "SELECT k FROM t WHERE COALESCE('2024-01-15', d) = k",
      quoted   -> "SELECT k FROM t WHERE COALESCE(d, '2024-01-15') = d2"
    ) ++ (operands.flatMap(nullTests) ++ Seq(
      "CASE n WHEN m THEN 1 ELSE 0 END = 1",
      "CASE WHEN ISNULL(n) THEN 1 ELSE 0 END = 1"
    )).map(w => nullLogic -> s"SELECT id FROM tf1b_src WHERE $w")
  }

  "a WHERE the Transform context rendered" should "deploy the query's bytes (DS-7)" in {
    parityRows.foreach { case (schema, sql) =>
      val typed = parsed(sql).update(Some(schema))
      withClue(s"[$sql]: ") {
        sourceQuery(typed, PainlessTarget(8)) shouldBe queryNode(typed, PainlessTarget(8))
      }
    }
  }

  // ---------------------------------------------------------------------------- A-2

  /** `x` the main table, `s` the joined one: J4k J5n J10a J11d J11c read a joined column a view's
    * enriched stage holds under its output name; J7m J9l a main-table column, held under its own.
    */
  private val joinFrom = "FROM tf3_typed AS x JOIN tf3_dim2 AS s ON x.sid = s.id"

  private val joinPins: Seq[(String, String, Map[(String, String), String], String)] = Seq(
    (
      "J4k",
      s"SELECT x.id AS id, x.n AS n, s.code AS c $joinFrom WHERE UPPER(s.code) = 'S1'",
      Map(("s", "code") -> "c"),
      """{"bool":{"filter":[{"script":{"script":{"lang":"painless","source":"def param1 = (doc['c'].size() == 0 ? null : doc['c'].value); def left1 = (param1 == null) ? null : param1.toUpperCase(); (left1 == null ? false : ((left1.compareTo(\"S1\") == 0)))"}}}]}}"""
    ),
    (
      "J5n",
      s"SELECT x.id AS id, x.n AS n, s.code AS c $joinFrom WHERE s.code = 'S1'",
      Map(("s", "code") -> "c"),
      """{"bool":{"filter":[{"term":{"c":{"value":"S1"}}}]}}"""
    ),
    (
      "J7m",
      s"SELECT x.id AS id, x.n AS m, s.code AS code $joinFrom WHERE x.n + 1 > 3",
      Map.empty,
      """{"bool":{"filter":[{"script":{"script":{"lang":"painless","source":"def param1 = (doc['n'].size() == 0 ? null : doc['n'].value); def left1 = (param1 == null) ? null : (param1 + 1); (left1 == null ? false : ((left1 > 3)))"}}}]}}"""
    ),
    (
      "J9l",
      s"SELECT x.id AS id, x.dt AS d, s.code AS code $joinFrom WHERE YEAR(x.dt) = 2024",
      Map.empty,
      """{"bool":{"filter":[{"script":{"script":{"lang":"painless","source":"def param1 = (doc['dt'].size() == 0 ? null : doc['dt'].value.toInstant().atZone(ZoneId.of('Z')).get(ChronoField.YEAR)); param1 == null ? false : (param1 == 2024)"}}}]}}"""
    ),
    (
      "J10a",
      s"SELECT x.id AS id, s.id AS did $joinFrom WHERE s.id + 0 = 1",
      Map(("s", "id") -> "did"),
      """{"bool":{"filter":[{"script":{"script":{"lang":"painless","source":"def param1 = (doc['did'].size() == 0 ? null : doc['did'].value); def left1 = (param1 == null) ? null : (param1 + 0); (left1 == null ? false : ((left1 == 1)))"}}}]}}"""
    ),
    (
      "J11d",
      s"SELECT x.id AS id, s.since AS sd $joinFrom WHERE YEAR(s.since) = 2024",
      Map(("s", "since") -> "sd"),
      """{"bool":{"filter":[{"script":{"script":{"lang":"painless","source":"def param1 = (doc['sd'].size() == 0 ? null : doc['sd'].value.toInstant().atZone(ZoneId.of('Z')).get(ChronoField.YEAR)); param1 == null ? false : (param1 == 2024)"}}}]}}"""
    ),
    (
      "J11c",
      s"SELECT x.id AS id, s.since AS sd $joinFrom WHERE COALESCE(s.since, '2023-06-01') < '2024-01-01'",
      Map(("s", "since") -> "sd"),
      """{"bool":{"filter":[{"script":{"script":{"lang":"painless","source":"def param1 = (doc['sd'].size() == 0 ? null : doc['sd'].value); def param2 = LocalDate.parse((\"2024-01-01\").replace(\"/\", \"-\"), DateTimeFormatter.ofPattern(\"yyyy-MM-dd\")); def left1 = (param1 != null ? param1.toInstant().atZone(ZoneId.of('Z')).toLocalDate() : LocalDate.ofEpochDay(19509L)); (left1 == null ? false : ((left1.isBefore(param2))))"}}}]}}"""
    )
  )

  /** The leg a column was resolved on (`tableAlias`, else `table`) and its name, as
    * softclient4es-extensions matches its stage keys.
    */
  private def keyOf(keys: Map[(String, String), String])(c: Identifier): Option[String] =
    keys.get((c.tableAlias.orElse(c.table).getOrElse(""), c.name))

  "a JOIN view's WHERE read under its stage keys" should "render each column under its key, the query's way (A-2)" in {
    joinPins.foreach { case (id, sql, keys, pin) =>
      val typed = typedAll(sql)
      withClue(s"$id [$sql]: ") {
        deployed(typed.whereWithColumnKeys(keyOf(keys)), "tf3_typed", PainlessTarget(8)) shouldBe
        json(pin)
        // `_ => None` is the WHERE as resolved
        deployed(typed.whereWithColumnKeys(_ => None), "tf3_typed", PainlessTarget(8)) shouldBe
        sourceQuery(typed, PainlessTarget(8))
      }
    }
  }

  private val columnNames: Set[String] = typedColumns.map(_._1).toSet

  /** `sql` with every column of `tf3_typed` spelled `zz_<column>`, string literals untouched. */
  private def respelled(sql: String): String =
    sql
      .split("'", -1)
      .zipWithIndex
      .map { case (part, i) =>
        if (i % 2 == 1) part
        else
          "\\b[A-Za-z_][A-Za-z0-9_]*\\b".r.replaceAllIn(
            part,
            m => if (columnNames.contains(m.matched)) s"zz_${m.matched}" else m.matched
          )
      }
      .mkString("'")

  "a view's WHERE read under a key for every column" should "render as the statement spelled with those keys (A-2)" in {
    for (shape <- population.filterNot(_.table == "tf3_nested"); target <- targets) {
      val respelledSql = respelled(shape.sql)
      withClue(s"${shape.id} [${shape.sql}] -> [$respelledSql] $target: ") {
        deployed(
          typedAll(shape.sql).whereWithColumnKeys(c => Some(s"zz_${c.name}")),
          shape.table,
          target
        ) shouldBe sourceQuery(typedAll(respelledSql, renamedSchemas), target)
      }
    }
  }

  it should "keep a nested column's path whatever its key" in {
    val n1 = population.find(_.id == "N1").get
    val typed = typedAll(n1.sql)
    deployed(
      typed.whereWithColumnKeys(c => Some(s"zz_${c.name}")),
      "tf3_nested",
      PainlessTarget(8)
    ) shouldBe
    json(pins.toMap.apply("N1"))
  }

  /** A JOIN UNNEST condition is wrapped in one more `ElasticNested` of its path each time it is
    * resolved (the statement as typed is wrapped twice already); the rendering folds the wrappers
    * of one path into one nested query.
    */
  it should "render a nested condition as resolved, an implicit nested path or a JOIN UNNEST element" in {
    Seq(
      "SELECT id FROM tf3_nested WHERE items.qty > 1",
      "SELECT t.id FROM tf3_nested AS t JOIN UNNEST(t.items) AS i WHERE i.sku = 's1'",
      "SELECT t.id, i.qty FROM tf3_nested AS t JOIN UNNEST(t.items) AS i WHERE i.sku = 's1' AND i.qty > 1"
    ).foreach { sql =>
      val typed = typedAll(sql)
      def withWhere(c: Option[Criteria]): SingleSearch = typed.copy(where = Some(Where(c)))
      def source(c: Option[Criteria]): Either[String, JsonNode] =
        Try(deployed(c, "tf3_nested", PainlessTarget(8))).toEither.left.map(e => s"${e.getMessage}")
      val zz = typed.whereWithColumnKeys(c => Some(s"zz_${c.name}"))
      val none = typed.whereWithColumnKeys(_ => None)
      withClue(s"[$sql]: ") {
        // the query the statement runs, with its WHERE read under the keys, under none
        queryNode(withWhere(zz), PainlessTarget(8)) shouldBe queryNode(typed, PainlessTarget(8))
        queryNode(withWhere(none), PainlessTarget(8)) shouldBe queryNode(typed, PainlessTarget(8))
        // and the source query (or its refusal) a view of it deploys
        source(zz) shouldBe source(typed.where.flatMap(_.criteria))
        source(none) shouldBe source(typed.where.flatMap(_.criteria))
      }
    }
  }
}
