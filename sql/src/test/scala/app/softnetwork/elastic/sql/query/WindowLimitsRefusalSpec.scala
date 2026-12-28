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

package app.softnetwork.elastic.sql.query

import app.softnetwork.elastic.schema.{FieldCaps, Index}
import app.softnetwork.elastic.sql.AliasUtils
import app.softnetwork.elastic.sql.function.aggregate.ArrayAgg
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.schema.{
  keyFamily,
  mergedInnerResultWindow,
  mergedSchema,
  mixedMappings,
  MergedKey,
  Schema,
  TableType
}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** TF-2d -- the window rules that need the source: an `ARRAY_AGG`'s size and inline LIMIT (D1, D4:
  * R6 and LIMIT < 1) and a window `PARTITION BY` with no faithful Elasticsearch key (D5 R1: a list
  * key; D6 R2: a column the members of a pattern map in different `terms` key families), and the
  * merged entry that carries R2's mappings and D2's setting (`schema.MergedKey`).
  *
  * The schemas are loaded from the document `GET <index>` answers (or a `CREATE TABLE` for a
  * declared list), and a pattern's are merged as core merges its members (`mergedSchema`), so every
  * input travels the path it travels in production. The shape ids are TF-2's (`K…`, `L…`, `M…`).
  */
class WindowLimitsRefusalSpec extends AnyFlatSpec with Matchers {

  private def parse(sql: String): SingleSearch =
    Parser(sql) match {
      case Right(s: SingleSearch) => s
      case other                  => fail(s"[$sql] did not parse as a SingleSearch: $other")
    }

  private def resolved(sql: String, schema: Schema): SingleSearch = parse(sql).update(Some(schema))

  private def refusal(sql: String, schema: Schema): Either[String, Unit] =
    resolved(sql, schema).validateResolved()

  private def windowSetting(window: Option[Int]): String =
    window.map(w => s""", "max_inner_result_window": "$w"""").getOrElse("")

  /** An index `GET <index>` answers: `id`, `pk`, `n`, and `p` mapped as `p`. */
  private def index(
    name: String,
    p: String = """{"type": "keyword"}""",
    window: Option[Int] = None
  ): Schema =
    Index(
      name,
      s"""{"$name": {"aliases": {}, "mappings": {"properties": {"id": {"type": "keyword"}, """ +
      s""""pk": {"type": "keyword"}, "n": {"type": "integer"}, "p": $p}}, """ +
      s""""settings": {"index": {"number_of_shards": "1"${windowSetting(window)}}}}}"""
    ).schema

  private def created(ddl: String): Schema =
    Parser(ddl) match {
      case Right(ct: CreateTable) => ct.schema
      case other                  => fail(s"expected a CREATE TABLE, got $other: [$ddl]")
    }

  private def pattern(members: (String, Schema)*): Schema = mergedSchema("tf2_p*", members)._1

  private def typed(t: String): String = s"""{"type": "$t"}"""

  private val zonedDate = """{"type": "date", "format": "yyyy-MM-dd HH:mm z"}"""

  private val tf2w: Schema = index("tf2_w")

  // ------------------------------------------------------------------------------------------
  // D1, D2 -- the size
  // ------------------------------------------------------------------------------------------

  "An ARRAY_AGG" should "never take the statement's LIMIT (K2, D1)" in {
    val k2 = resolved(
      "SELECT id, p, ARRAY_AGG(pk) OVER (PARTITION BY p) AS l FROM tf2_w " +
      "WHERE p IS NOT NULL ORDER BY id LIMIT 2",
      tf2w
    )
    val agg = k2.windowFunctions.collectFirst { case a: ArrayAgg => a }.get
    agg.limit shouldBe None
    agg.topHitsSize shouldBe 100
    agg.completeList shouldBe true
    k2.validateResolved() shouldBe Right(())
  }

  it should "default to the source's setting, lowered or raised, else 100 (D2, A-2, A-8)" in {
    def size(schema: Schema): Int =
      resolved("SELECT ARRAY_AGG(id) AS l FROM t", schema).windowFunctions.collectFirst {
        case a: ArrayAgg => a.topHitsSize
      }.get
    size(index("t")) shouldBe 100
    size(index("t", window = Some(50))) shouldBe 50
    size(index("t", window = Some(300))) shouldBe 300
    // an inline LIMIT wins
    resolved(
      "SELECT id, ARRAY_AGG(id) OVER (PARTITION BY pk LIMIT 2) AS l FROM t",
      index("t")
    ).windowFunctions
      .collectFirst { case a: ArrayAgg => (a.topHitsSize, a.completeList) } shouldBe
    Some((2, false))
  }

  // ------------------------------------------------------------------------------------------
  // D4 -- R6 and LIMIT < 1
  // ------------------------------------------------------------------------------------------

  "An ARRAY_AGG's inline LIMIT" should "be refused above the source's ceiling, 100 when unset (K6, R6)" in {
    refusal(
      "SELECT id, pk, ARRAY_AGG(id) OVER (PARTITION BY pk LIMIT 200) AS l FROM tf2_w",
      tf2w
    ) shouldBe Left(
      "ARRAY_AGG(id) OVER (… LIMIT 200) asks for more than 100 values per partition, the most " +
      "Elasticsearch returns for tf2_w (index.max_inner_result_window)."
    )
    refusal(
      "SELECT id, pk, ARRAY_AGG(id) OVER (PARTITION BY pk LIMIT 100) AS l FROM tf2_w",
      tf2w
    ) shouldBe Right(())
    // the index's own setting, lowered or raised (A-2)
    refusal(
      "SELECT id, pk, ARRAY_AGG(id) OVER (PARTITION BY pk LIMIT 100) AS l FROM tf2_w",
      index("tf2_w", window = Some(50))
    ) shouldBe Left(
      "ARRAY_AGG(id) OVER (… LIMIT 100) asks for more than 50 values per partition, the most " +
      "Elasticsearch returns for tf2_w (index.max_inner_result_window)."
    )
    refusal(
      "SELECT id, pk, ARRAY_AGG(id) OVER (PARTITION BY pk LIMIT 200) AS l FROM tf2d_wr",
      index("tf2d_wr", window = Some(300))
    ) shouldBe Right(())
  }

  it should "be judged over a pattern against its members' smallest setting, unset ones at 100 (A-9)" in {
    val unset = pattern("tf2_pa" -> index("tf2_pa"), "tf2_pb" -> index("tf2_pb"))
    refusal(
      "SELECT id, pk, ARRAY_AGG(id) OVER (PARTITION BY pk LIMIT 200) AS l FROM tf2_p*",
      unset
    ) shouldBe Left(
      "ARRAY_AGG(id) OVER (… LIMIT 200) asks for more than 100 values per partition, the most " +
      "Elasticsearch returns for tf2_p* (index.max_inner_result_window)."
    )
    val raised = pattern(
      "tf2_pa" -> index("tf2_pa", window = Some(300)),
      "tf2_pb" -> index("tf2_pb", window = Some(300))
    )
    refusal(
      "SELECT id, pk, ARRAY_AGG(id) OVER (PARTITION BY pk LIMIT 200) AS l FROM tf2_p*",
      raised
    ) shouldBe Right(())
  }

  it should "never be judged over a _field_caps source, whose settings are unknown (A-9)" in {
    val caps = FieldCaps.table(
      FieldCaps.Answer(Nil, Set.empty),
      pattern("tf2_pa" -> index("tf2_pa"), "tf2_pb" -> index("tf2_pb"))
    )
    caps.tableType shouldBe TableType.FieldCapabilities
    refusal(
      "SELECT id, pk, ARRAY_AGG(id) OVER (PARTITION BY pk LIMIT 200) AS l FROM tf2_p*",
      caps
    ) shouldBe Right(())
  }

  it should "never refuse a statement's LIMIT above 100 (K8, Y3)" in {
    refusal(
      "SELECT id, pk, ARRAY_AGG(id) OVER (PARTITION BY pk) AS l FROM tf2_w LIMIT 150",
      tf2w
    ) shouldBe Right(())
    refusal("SELECT pk, ARRAY_AGG(id) AS l FROM tf2_w GROUP BY pk LIMIT 150", tf2w) shouldBe
    Right(())
  }

  it should "be refused at parse below 1 (K7, K7n; A-3)" in {
    Parser("SELECT id, pk, ARRAY_AGG(id) OVER (PARTITION BY pk LIMIT 0) AS l FROM tf2_w").left
      .map(_.msg) shouldBe Left(
      "ARRAY_AGG(id) OVER (… LIMIT 0) must ask for at least 1 value per partition. Write LIMIT 1 " +
      "or more, or remove the LIMIT."
    )
    Parser("SELECT id, pk, ARRAY_AGG(id) OVER (PARTITION BY pk LIMIT -1) AS l FROM tf2_w").left
      .map(_.msg) shouldBe Left(
      "ARRAY_AGG(id) OVER (… LIMIT -1) must ask for at least 1 value per partition. Write LIMIT 1 " +
      "or more, or remove the LIMIT."
    )
  }

  it should "leave a ranking window's and FIRST_VALUE's LIMIT 0 alone (A-10)" in {
    Parser(
      "SELECT id, RANK() OVER (PARTITION BY pk ORDER BY id LIMIT 0) AS r FROM tf2_w"
    ).isRight shouldBe
    true
    Parser(
      "SELECT id, FIRST_VALUE(id) OVER (PARTITION BY pk ORDER BY id LIMIT 0) AS f FROM tf2_w"
    ) match {
      case Left(e)  => e.msg should not include "must ask for at least 1 value"
      case Right(_) => succeed
    }
  }

  it should "carry its inline LIMIT into the names derived from its rendering (D3)" in {
    // an unaliased item is named after its rendering: `Identifier.metricName` (its top_hits
    // name) and `Field.sourceField`. The rendering now carries the inline LIMIT (#247)
    val single = parse("SELECT id, ARRAY_AGG(id) OVER (PARTITION BY pk LIMIT 2) FROM tf2_w")
    val item = single.select.fields.find(_.identifier.hasWindow).get
    val window = single.windowFunctions.collectFirst { case a: ArrayAgg => a }.get
    window.sql should endWith(" LIMIT 2)")
    val before = AliasUtils.normalize(window.sql.replace(" LIMIT 2)", ")"))
    val after = AliasUtils.normalize(window.sql)
    item.identifier.metricName shouldBe Some(after)
    after should not be before
    info(s"D3 metricName before: $before")
    info(s"D3 metricName after:  $after")
    info(s"D3 sourceField after: ${item.sourceField}")
  }

  // ------------------------------------------------------------------------------------------
  // D5 -- R1: a list partition key
  // ------------------------------------------------------------------------------------------

  private val tf2arr: Schema =
    created("CREATE TABLE tf2_arr (id KEYWORD, n INT, tags ARRAY<KEYWORD>, PRIMARY KEY (id))")

  private val r1Tags: String =
    "PARTITION BY tags is not supported: the column is declared ARRAY<KEYWORD>, and " +
    "Elasticsearch partitions a document by each of its values where SQL partitions it by the " +
    "whole list. Partition by a scalar column, or group the elements with GROUP BY tags."

  "A window PARTITION BY a column declared ARRAY" should "be refused, naming the column and its declaration (L1-L5, R1)" in {
    Seq(
      "SELECT id, tags, COUNT(*) OVER (PARTITION BY tags) AS c FROM tf2_arr",
      "SELECT id, tags, COUNT(*) OVER (PARTITION BY tags) AS c FROM tf2_arr LIMIT 100",
      "SELECT id, COUNT(*) OVER (PARTITION BY tags) AS c FROM tf2_arr",
      "SELECT id, tags, SUM(n) OVER (PARTITION BY tags) AS s FROM tf2_arr",
      "SELECT id, n, tags, COUNT(*) OVER (PARTITION BY n, tags) AS c FROM tf2_arr",
      "SELECT id, tags, ARRAY_AGG(id) OVER (PARTITION BY tags) AS l FROM tf2_arr"
    ).foreach { sql =>
      withClue(s"[$sql] ")(refusal(sql, tf2arr) shouldBe Left(r1Tags))
    }
    // R1 decides a declared list through `arrayLevel`, the function this pins
    val level = resolved(
      "SELECT id, tags, COUNT(*) OVER (PARTITION BY tags) AS c FROM tf2_arr",
      tf2arr
    ).windowFunctions.flatMap(_.buckets).head
    MultiSearch.arrayLevel(level) shouldBe true
    MultiSearch.listedPath(level.identifier) shouldBe false
    MultiSearch.listLevelRefusal(level) shouldBe Some(r1Tags)
  }

  it should "leave a GROUP BY over the list, a scalar partition and a function key alone (L7, L8)" in {
    refusal("SELECT tags, COUNT(*) AS c FROM tf2_arr GROUP BY tags", tf2arr) shouldBe Right(())
    refusal("SELECT id, n, COUNT(*) OVER (PARTITION BY n) AS c FROM tf2_arr", tf2arr) shouldBe
    Right(())
    resolved(
      "SELECT id, COUNT(*) OVER (PARTITION BY UPPER(tags)) AS c FROM tf2_arr",
      tf2arr
    ).partitionKeyRefusal shouldBe None
  }

  it should "judge nothing with no schema attached (rule 4)" in {
    parse(
      "SELECT id, tags, COUNT(*) OVER (PARTITION BY tags) AS c FROM tf2_arr"
    ).partitionKeyRefusal shouldBe None
  }

  private val r1Items: String =
    "PARTITION BY items.sku is not supported: the column is a field of the list of objects " +
    "items, and Elasticsearch partitions a document by each of its values where SQL partitions " +
    "it by the whole list. Partition by a scalar column."

  "A window PARTITION BY a field of a list of objects" should "be refused, mapped object or nested (L11, L11u, L11n)" in {
    val objectMapped = created(
      "CREATE TABLE tf2d_obj (id KEYWORD, n INT, items ARRAY<STRUCT> FIELDS (sku KEYWORD) " +
      "OPTIONS (type = 'object'), PRIMARY KEY (id))"
    )
    val nestedMapped = created(
      "CREATE TABLE tf2d_objn (id KEYWORD, n INT, items ARRAY<STRUCT> FIELDS (sku KEYWORD), " +
      "PRIMARY KEY (id))"
    )
    for (schema <- Seq(objectMapped, nestedMapped)) {
      val l11 = resolved(
        s"SELECT id, items.sku, COUNT(*) OVER (PARTITION BY items.sku) AS c FROM ${schema.name}",
        schema
      )
      val level = l11.windowFunctions.flatMap(_.buckets).head
      MultiSearch.listedPath(level.identifier) shouldBe true
      MultiSearch.arrayLevel(level) shouldBe false
      l11.validateResolved() shouldBe Left(r1Items)
      refusal(
        s"SELECT id, COUNT(*) OVER (PARTITION BY items.sku) AS c FROM ${schema.name}",
        schema
      ) shouldBe Left(r1Items)
    }
  }

  it should "leave an UNNEST element's field alone: one element per row" in {
    val nestedMapped = created(
      "CREATE TABLE tf2d_objn (id KEYWORD, n INT, items ARRAY<STRUCT> FIELDS (sku KEYWORD), " +
      "PRIMARY KEY (id))"
    )
    resolved(
      "SELECT t.id, i.sku, COUNT(*) OVER (PARTITION BY i.sku) AS c FROM tf2d_objn t " +
      "JOIN UNNEST(t.items) AS i",
      nestedMapped
    ).partitionKeyRefusal shouldBe None
  }

  // ------------------------------------------------------------------------------------------
  // D6 -- R2: a column the members map in different key families
  // ------------------------------------------------------------------------------------------

  private val m: String = "SELECT id, n, p, SUM(n) OVER (PARTITION BY p) AS s FROM tf2_p*"

  private def r2(types: String): String =
    s"PARTITION BY p is not supported over 'tf2_p*': its indices map the column as $types, so " +
    "Elasticsearch has no single partition key for it. Partition by another column, or query " +
    "the indices separately."

  "A window PARTITION BY over a pattern" should "be refused where the members key the column in different families (M1, M3, M10, M11)" in {
    Seq(
      (zonedDate, "keyword", "date and keyword"),
      (typed("keyword"), "long", "keyword and long"),
      (typed("keyword"), "boolean", "boolean and keyword"),
      (typed("keyword"), "ip", "ip and keyword")
    ).foreach { case (a, b, types) =>
      val merged = pattern("tf2_pa" -> index("tf2_pa", a), "tf2_pb" -> index("tf2_pb", typed(b)))
      withClue(s"[$types] ") {
        refusal(m, merged) shouldBe Left(r2(types))
        // a comma list is the same merge
        refusal(m.replace("tf2_p*", "tf2_pa,tf2_pb"), merged) shouldBe Left(r2(types))
      }
    }
  }

  it should "answer where the families agree (M2, M4, M8, M6, M7) and carry no entry for one type (M5)" in {
    Seq(
      ("integer", "long"),
      ("float", "double"),
      ("integer", "double"),
      ("date", "date_nanos"),
      ("keyword", "keyword")
    ).foreach { case (a, b) =>
      val merged =
        pattern("tf2_pa" -> index("tf2_pa", typed(a)), "tf2_pb" -> index("tf2_pb", typed(b)))
      withClue(s"[$a + $b] ")(refusal(m, merged) shouldBe Right(()))
    }
    val m5 = pattern(
      "tf2_pa" -> index("tf2_pa", """{"type": "date", "format": "yyyy-MM-dd"}"""),
      "tf2_pb" -> index("tf2_pb", """{"type": "date", "format": "dd/MM/yyyy"}""")
    )
    mixedMappings(m5, "p") shouldBe empty
    refusal(m, m5) shouldBe Right(())
    mixedMappings(
      pattern(
        "tf2_pa" -> index("tf2_pa", typed("integer")),
        "tf2_pb" -> index("tf2_pb", typed("long"))
      ),
      "p"
    ) shouldBe Set("integer", "long")
  }

  it should "leave a function key and a GROUP BY level alone (M1f, MG1; D10)" in {
    val merged =
      pattern("tf2_pa" -> index("tf2_pa", zonedDate), "tf2_pb" -> index("tf2_pb", typed("keyword")))
    resolved(
      "SELECT id, n, p, SUM(n) OVER (PARTITION BY UPPER(p)) AS s FROM tf2_p*",
      merged
    ).partitionKeyRefusal shouldBe None
    refusal("SELECT p, SUM(n) AS s FROM tf2_p* GROUP BY p", merged) shouldBe Right(())
  }

  it should "never refuse a single index (a flattened field included)" in {
    refusal(m.replace("tf2_p*", "t"), index("t", typed("flattened"))) shouldBe Right(())
    mixedMappings(index("t", typed("flattened")), "p") shouldBe empty
  }

  "The key families" should "be number, ip and string" in {
    Seq("byte", "short", "integer", "long", "unsigned_long", "half_float", "float", "double")
      .map(keyFamily)
      .distinct shouldBe Seq("number")
    Seq("scaled_float", "date", "date_nanos", "boolean").map(keyFamily).distinct shouldBe
    Seq("number")
    keyFamily("ip") shouldBe "ip"
    Seq("keyword", "text", "version", "wildcard", "constant_keyword")
      .map(keyFamily)
      .distinct shouldBe
    Seq("string")
  }

  // ------------------------------------------------------------------------------------------
  // The merged entry (MergedKey)
  // ------------------------------------------------------------------------------------------

  "A pattern's merged entry" should "carry its members' smallest setting, never in settings (D2, A-8, A-11)" in {
    val low = pattern(
      "tf2_pa" -> index("tf2_pa", window = Some(50)),
      "tf2_pb" -> index("tf2_pb", window = Some(300))
    )
    low.settings shouldBe empty
    mergedInnerResultWindow(low) shouldBe Some(50)
    NestedElements.maxInnerResultWindow(Some(low)) shouldBe Some(50)
    NestedElements.innerHitsSize(Some(low)) shouldBe 50
    // an unset member counts as 100
    mergedInnerResultWindow(
      pattern("tf2_pa" -> index("tf2_pa", window = Some(300)), "tf2_pb" -> index("tf2_pb"))
    ) shouldBe Some(100)
    // no member sets it: no entry
    val unset = pattern("tf2_pa" -> index("tf2_pa"), "tf2_pb" -> index("tf2_pb"))
    mergedInnerResultWindow(unset) shouldBe None
    unset.mappings.get("_meta").toString should not include MergedKey
    // a single index reads its own setting
    NestedElements.maxInnerResultWindow(Some(index("t", window = Some(300)))) shouldBe Some(300)
    NestedElements.innerHitsSize(Some(index("t", window = Some(300)))) shouldBe 100
  }

  it should "survive Table.update() and FieldCaps.table" in {
    val merged = pattern(
      "tf2_pa" -> index("tf2_pa", zonedDate, Some(50)),
      "tf2_pb" -> index("tf2_pb", typed("keyword"))
    )
    mixedMappings(merged, "p") shouldBe Set("date", "keyword")
    mixedMappings(merged.update(), "p") shouldBe Set("date", "keyword")
    mergedInnerResultWindow(merged.update()) shouldBe Some(50)
    val caps = FieldCaps.table(FieldCaps.Answer(Nil, Set.empty), merged)
    mixedMappings(caps, "p") shouldBe Set("date", "keyword")
    mergedInnerResultWindow(caps) shouldBe Some(50)
  }

  it should "never leave the process: a CTAS target's mapping and DDL carry none (M1t)" in {
    val merged = pattern(
      "tf2_pa" -> index("tf2_pa", zonedDate, Some(50)),
      "tf2_pb" -> index("tf2_pb", typed("keyword"))
    )
    // SHOW CREATE TABLE tf2_p*
    merged.sql should not include MergedKey
    merged.indexMappings.toString should not include MergedKey
    // CREATE TABLE t AS SELECT id, p, n FROM tf2_p*
    val target = merged.mergeWithSearch(parse("SELECT id, p, n FROM tf2_p*")).copy(name = "t")
    target.indexMappings.toString should not include MergedKey
    target.sql should not include MergedKey
    // t read back, as a later statement over it loads it: one keyword index
    val reread = Index(
      "t",
      s"""{"t": {"aliases": {}, "mappings": ${target.indexMappings}, """ +
      """"settings": {"index": {"number_of_shards": "1"}}}}"""
    ).schema
    mixedMappings(reread, "p") shouldBe empty
    mergedInnerResultWindow(reread) shouldBe None
    refusal("SELECT id, n, p, SUM(n) OVER (PARTITION BY p) AS s FROM t", reread) shouldBe Right(())
  }
}
