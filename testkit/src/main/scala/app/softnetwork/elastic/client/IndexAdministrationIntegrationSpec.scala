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

import app.softnetwork.elastic.client.result.{
  ElasticError,
  ElasticFailure,
  ElasticResult,
  ElasticSuccess,
  QueryResult
}
import app.softnetwork.elastic.scalatest.ElasticTestKit
import app.softnetwork.elastic.sql.schema.{copyableSettings, TableAlias}
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}

import scala.concurrent.Await
import scala.concurrent.duration._
import scala.util.Try

/** Story TF-4 -- index administration does not migrate, lose or crash needlessly, on a real
  * cluster. Every cell asserts what Elasticsearch answers (the index uuid, `_alias` bodies, counts,
  * documents, the indices and pipelines left), never a message alone.
  *
  *   - D3 / D10 (B3): a mapping Elasticsearch stores as asked, or normalises, is up to date (no
  *     migration, the index uuid kept, the probe index deleted; population A); a difference
  *     migrates; root keys only are applied in place, all or nothing; `_routing` and a `runtime`
  *     dropping a name migrate; a key the create refuses too answers its 400;
  *   - D11: a migration that would lose documents through `_source` is refused, the index intact
  *     (`updateMapping` and ALTER TABLE); an empty index migrates;
  *   - D2 (A8a): a create stores the alias bodies an add stores (filter, routing, write flag), and
  *     so do DDL (CREATE TABLE plain and partitioned, SET ALIAS) and the restore;
  *   - D4 (A8b): a successful migration keeps the aliases;
  *   - D1 / D2 (B2): a filter read back renders as stored, and a re-add stores the same body;
  *   - D5 (B5d): the restore re-creates the mapping it backed up, whatever the fields are named;
  *   - D6 (B5b): a refused reindex names Elasticsearch's reasons and status;
  *   - D7 (B5a): a failed ALTER TABLE leaves no temporary pipeline;
  *   - D8 (B5c): a refused settings update re-opens the index;
  *   - A-4: an index without mapping answers `{}`.
  */
trait IndexAdministrationIntegrationSpec extends GatewayIntegrationTestKit {
  self: ElasticTestKit =>

  private val json = new ObjectMapper()

  private lazy val api: ElasticClientApi = client.asInstanceOf[ElasticClientApi]

  private lazy val major: Int = api.version.get.takeWhile(_ != '.').toInt

  /** The fields of every index here, without the braces of `properties`. */
  private val fields = """"id":{"type":"keyword"},"k":{"type":"keyword"},"n":{"type":"integer"}"""

  private val plain = s"""{"properties":{$fields}}"""

  /** The plain mapping plus a field `y`, then `root` (`,"<key>":<value>` or nothing). */
  private def withField(root: String = ""): String =
    s"""{"properties":{$fields,"y":{"type":"keyword"}}$root}"""

  private def run(sql: String): ElasticResult[QueryResult] =
    Await.result(client.run(sql), 120.seconds)

  private def tmps(t: String): Seq[String] =
    api.allMappings(Seq(s"${t}_tmp*", s"${t}~tmp~*")) match {
      case ElasticSuccess(m) => m.keys.toSeq.sorted
      case _                 => Nil
    }

  private def drop(t: String): Unit = {
    tmps(t).foreach(api.deleteIndex)
    Try(Await.result(client.run(s"DROP TABLE IF EXISTS $t"), 60.seconds))
    Try(api.deleteIndex(t))
  }

  /** `t` created with `mapping`, holding `docs` (id -> source), refreshed. */
  private def index(t: String, mapping: String, docs: Seq[(String, String)]): Unit = {
    drop(t)
    api
      .createIndex(
        t,
        settings = """{"index":{"number_of_shards":1,"number_of_replicas":0}}""",
        mappings = Some(mapping)
      )
      .get shouldBe true
    docs.foreach { case (id, src) => api.index(t, id, src).get shouldBe true }
    api.refresh(t)
  }

  private val twoDocs =
    Seq("1" -> """{"id":"1","k":"a","n":1}""", "2" -> """{"id":"2","k":"b","n":2}""")

  private def uuidOf(t: String): String =
    json.readTree(api.loadSettings(t).get).path("uuid").asText()

  private def mappingOf(t: String): JsonNode = json.readTree(api.getMappingProperties(t).get)

  private def aliasBodies(t: String): JsonNode =
    json.readTree(api.executeGetAliases(t).get).path(t).path("aliases")

  private def countOf(index: String): Double = {
    api.refresh(index)
    api.count(ElasticQuery("""{"query":{"match_all":{}}}""", Seq(index))).get.getOrElse(-1d)
  }

  private def failureOf(result: ElasticResult[_]): ElasticError =
    result match {
      case ElasticFailure(error) => error
      case other                 => fail(s"expected a failure, got $other")
    }

  // ----------------------------------------------------------------------------------------------
  // D3 / D10 (B3): no needless migration
  // ----------------------------------------------------------------------------------------------

  "updateMapping" should "take the mapping an index was created with as up to date (D3)" in {
    val t = "ztf4m1"
    index(t, plain, twoDocs)
    val uuid = uuidOf(t)
    api.updateMapping(t, plain).get shouldBe true
    uuidOf(t) shouldBe uuid
    tmps(t) shouldBe empty
  }

  it should "take a value Elasticsearch normalises as up to date, through the probe (D3)" in {
    val t = "ztf4m6"
    val asked =
      """{"properties":{"id":{"type":"keyword"},"k":{"type":"keyword","ignore_above":"256"}}}"""
    index(t, asked, twoDocs.map { case (id, _) => id -> s"""{"id":"$id","k":"a"}""" })
    val uuid = uuidOf(t)
    // stored as a number: a local difference, settled by Elasticsearch
    mappingOf(t).path("properties").path("k").path("ignore_above").isNumber shouldBe true
    api.shouldUpdateMapping(t, asked).get shouldBe false
    api.updateMapping(t, asked).get shouldBe true
    uuidOf(t) shouldBe uuid
    tmps(t) shouldBe empty
  }

  it should "apply a root key in place, the index kept (D10)" in {
    val t = "ztf4r1"
    index(t, plain, twoDocs)
    val uuid = uuidOf(t)
    api.updateMapping(t, s"""{"properties":{$fields},"date_detection":true}""").get shouldBe true
    uuidOf(t) shouldBe uuid
    mappingOf(t).path("date_detection").asBoolean(false) shouldBe true
    countOf(t) shouldBe 2d
    tmps(t) shouldBe empty
  }

  it should "add a runtime field in place, and migrate when one is dropped (D10, ES >= 7.11)" in {
    assume(major >= 7, "runtime fields: Elasticsearch 7.11 and later")
    val t = "ztf4rt"
    val runtime = """"runtime":{"a":{"type":"long","script":{"source":"emit(1)"}}}"""
    index(t, s"""{"properties":{$fields},$runtime}""", twoDocs)
    val uuid = uuidOf(t)
    api
      .updateMapping(
        t,
        s"""{"properties":{$fields},"runtime":{"a":{"type":"long","script":{"source":"emit(1)"}},"b":{"type":"keyword","script":{"source":"emit('x')"}}}}"""
      )
      .get shouldBe true
    uuidOf(t) shouldBe uuid
    mappingOf(t).path("runtime").has("b") shouldBe true
    // `a` dropped: Elasticsearch merges runtime by name, only a migration drops it
    api
      .updateMapping(
        t,
        s"""{"properties":{$fields},"runtime":{"b":{"type":"keyword","script":{"source":"emit('x')"}}}}"""
      )
      .get shouldBe true
    uuidOf(t) should not be uuid
    mappingOf(t).path("runtime").has("a") shouldBe false
    countOf(t) shouldBe 2d
    tmps(t) shouldBe empty
  }

  it should "migrate a _routing change: the first copy refuses a document without routing (D10)" in {
    val t = "ztf4rg"
    index(t, plain, twoDocs)
    val uuid = uuidOf(t)
    val error =
      failureOf(api.updateMapping(t, s"""{"properties":{$fields},"_routing":{"required":true}}"""))
    error.message should endWith(s"Index '$t' is unchanged.")
    uuidOf(t) shouldBe uuid
    countOf(t) shouldBe 2d
    tmps(t) shouldBe empty
  }

  /** Population A (D3, AC1): `(label, created with, passed back)`, each up to date: no migration,
    * the uuid kept, no temporary index left (D3's probe included).
    */
  private val upToDate: Seq[(String, String, String)] = {
    val m2 =
      """{"properties":{"id":{"type":"keyword"},"t":{"type":"text","fields":{"raw":{"type":"keyword"}}}}}"""
    val m3 =
      """{"properties":{"id":{"type":"keyword"},"o":{"type":"nested","include_in_parent":true,"properties":{"x":{"type":"keyword"}}}}}"""
    val m4 =
      """{"properties":{"id":{"type":"keyword"},"d":{"type":"date","format":"yyyy-MM-dd"}}}"""
    // stored as a one-element array
    val m5 = """{"properties":{"id":{"type":"keyword","copy_to":"all"},"all":{"type":"text"}}}"""
    val m7 = s"""{"properties":{$fields},"_meta":{"owner":"tf4"},"dynamic":"strict"}"""
    // a root value Elasticsearch may store in another form (ES 6.8 `"true"`, ES 8 `true`)
    val m7c = s"""{"properties":{$fields},"dynamic":true}"""
    val m7cs = s"""{"properties":{$fields},"dynamic":"true"}"""
    // a default Elasticsearch drops (`person.mustache`'s `"index": true`)
    val mp =
      """{"properties":{"id":{"type":"keyword","index":true},"name":{"type":"text"},"createdDate":{"type":"date"}}}"""
    Seq(
      ("m2", m2, m2),
      ("m3", m3, m3),
      ("m4", m4, m4),
      ("m5", m5, m5),
      ("m7", m7, m7),
      ("m7c", m7c, m7c),
      ("m7cs", m7cs, m7cs),
      ("mp", mp, mp),
      // `_doc`-wrapped: the same mapping, no probe
      ("md", plain, s"""{"_doc":{"properties":{$fields}}}""")
    )
  }

  for ((label, created, passed) <- upToDate)
    it should s"take a stored mapping passed back as up to date [A.$label] (D3, D10)" in {
      val t = s"ztf4a$label"
      index(t, created, Seq("1" -> """{"id":"1"}"""))
      val uuid = uuidOf(t)
      // a root value stored in another form answers true: its PUT is a no-op (P1″)
      if (!label.startsWith("m7c")) api.shouldUpdateMapping(t, passed).get shouldBe false
      api.updateMapping(t, passed).get shouldBe true
      api.updateMapping(t, passed).get shouldBe true
      uuidOf(t) shouldBe uuid
      countOf(t) shouldBe 1d
      tmps(t) shouldBe empty
    }

  it should "take core's own render of a table as up to date [A.m9] (D3)" in {
    val t = "ztf4m9"
    drop(t)
    run(s"CREATE TABLE $t (id KEYWORD, k KEYWORD, n INT, d TIMESTAMP, PRIMARY KEY (id))") match {
      case ElasticSuccess(_) =>
      case other             => fail(s"CREATE TABLE $t: $other")
    }
    api.index(t, "1", """{"id":"1","k":"a","n":1,"d":"2024-01-09T10:00:00Z"}""").get shouldBe true
    api.refresh(t)
    api.invalidateSchema(t)
    val uuid = uuidOf(t)
    val rendered = json.writeValueAsString(api.loadSchema(t).get.indexMappings)
    withClue(s"rendered=$rendered stored=${mappingOf(t)} ") {
      api.shouldUpdateMapping(t, rendered).get shouldBe false
      api.updateMapping(t, rendered).get shouldBe true
      uuidOf(t) shouldBe uuid
      tmps(t) shouldBe empty
    }
  }

  /** A difference (D3, AC1): `(label, created with, wanted)`, each a migration that keeps the
    * documents, then up to date.
    */
  private val different: Seq[(String, String, String)] = {
    val m5 = """{"properties":{"id":{"type":"keyword","copy_to":"all"},"all":{"type":"text"}}}"""
    val m6 =
      """{"properties":{"id":{"type":"keyword"},"k":{"type":"keyword","ignore_above":256}}}"""
    Seq(
      (
        "changed",
        plain,
        """{"properties":{"id":{"type":"keyword"},"k":{"type":"keyword"},"n":{"type":"long"}}}"""
      ),
      ("removed", plain, """{"properties":{"id":{"type":"keyword"},"k":{"type":"keyword"}}}"""),
      // m5 + a field
      (
        "mx",
        m5,
        """{"properties":{"id":{"type":"keyword","copy_to":"all"},"all":{"type":"text"},"y":{"type":"keyword"}}}"""
      ),
      // a numeric text Elasticsearch stores as 300, over 256
      (
        "m6c",
        m6,
        """{"properties":{"id":{"type":"keyword"},"k":{"type":"keyword","ignore_above":"300"}}}"""
      )
    )
  }

  for ((label, created, wanted) <- different)
    it should s"migrate a difference [$label] (D3)" in {
      val t = s"ztf4d$label"
      index(t, created, Seq("1" -> """{"id":"1"}""", "2" -> """{"id":"2"}"""))
      val uuid = uuidOf(t)
      api.shouldUpdateMapping(t, wanted).get shouldBe true
      api.updateMapping(t, wanted).get shouldBe true
      uuidOf(t) should not be uuid
      countOf(t) shouldBe 2d
      tmps(t) shouldBe empty
      api.shouldUpdateMapping(t, wanted).get shouldBe false
    }

  it should "apply a changed _meta and dynamic in place, and carry them in a migration [A.m7b] (D10)" in {
    val t = "ztf4m7b"
    index(t, s"""{"properties":{$fields},"_meta":{"owner":"tf4"},"dynamic":"strict"}""", twoDocs)
    val uuid = uuidOf(t)
    api
      .updateMapping(t, s"""{"properties":{$fields},"_meta":{"owner":"tf4b"},"dynamic":"false"}""")
      .get shouldBe true
    uuidOf(t) shouldBe uuid
    mappingOf(t).path("_meta").path("owner").asText() shouldBe "tf4b"
    mappingOf(t).path("dynamic").asText() shouldBe "false"
    countOf(t) shouldBe 2d
    // + a field: a migration, the root keys riding in the re-created index
    api
      .updateMapping(
        t,
        s"""{"properties":{$fields,"y":{"type":"keyword"}},"_meta":{"owner":"tf4c"},"dynamic":"strict"}"""
      )
      .get shouldBe true
    uuidOf(t) should not be uuid
    mappingOf(t).path("_meta").path("owner").asText() shouldBe "tf4c"
    mappingOf(t).path("dynamic").asText() shouldBe "strict"
    mappingOf(t).path("properties").has("y") shouldBe true
    countOf(t) shouldBe 2d
    tmps(t) shouldBe empty
  }

  it should "apply nothing of a refused in-place update, then refuse the migration (D10 (e), D11)" in {
    val t = "ztf4ra"
    index(t, s"""{"properties":{$fields},"_meta":{"owner":"tf4"}}""", twoDocs)
    val uuid = uuidOf(t)
    // one cluster-state update or none: `_meta` is not applied beside the refused `_source`
    val put =
      failureOf(api.setMapping(t, """{"_meta":{"owner":"x"},"_source":{"excludes":["k"]}}"""))
    put.statusCode shouldBe Some(400)
    mappingOf(t).path("_meta").path("owner").asText() shouldBe "tf4"
    val error = failureOf(
      api.updateMapping(
        t,
        s"""{"properties":{$fields},"_meta":{"owner":"x"},"_source":{"excludes":["k"]}}"""
      )
    )
    withClue(s"${error.message} ") {
      error.message should startWith(
        s"updating the mapping of index '$t' in place (_meta, _source) was refused: "
      )
      error.message should include("cannot be migrated to a mapping whose _source is filtered")
      error.message should endWith(s"Index '$t' is unchanged.")
      error.statusCode shouldBe Some(400)
      uuidOf(t) shouldBe uuid
      mappingOf(t).path("_meta").path("owner").asText() shouldBe "tf4"
      countOf(t) shouldBe 2d
      tmps(t) shouldBe empty
    }
  }

  it should "answer the 400 of a root key the create refuses too, the index unchanged (D10 (c))" in {
    // ES 8 refuses `_field_names` (in place and at a create), ES 6.8 `runtime` (T0-9); ES 7 is not
    // measured
    assume(major != 7, "ES 7: no root key measured as refused in place and at a create")
    val (key, value) =
      if (major >= 8) "_field_names" -> """{"enabled":false}"""
      else "runtime"                 -> """{"r":{"type":"keyword"}}"""
    val t = "ztf4fn"
    index(t, plain, twoDocs)
    val uuid = uuidOf(t)
    val error = failureOf(api.updateMapping(t, s"""{"properties":{$fields},"$key":$value}"""))
    withClue(s"${error.message} ") {
      error.message should startWith(
        s"updating the mapping of index '$t' in place ($key) was refused: "
      )
      error.message should endWith(s"Index '$t' is unchanged.")
      error.statusCode shouldBe Some(400)
      uuidOf(t) shouldBe uuid
      countOf(t) shouldBe 2d
      tmps(t) shouldBe empty
    }
  }

  it should "send a root key a template adds to the probe, in place, once (D3, D10 (b))" in {
    val t = "ztf4tpl"
    val template = s"${t}_template"
    val mp =
      """{"properties":{"id":{"type":"keyword","index":true},"k":{"type":"keyword"},"n":{"type":"integer"}}}"""
    Try(api.deleteTemplate(template, ifExists = true))
    // the index is created before the template: only the probe is decorated
    index(t, mp, twoDocs)
    try {
      api
        .createTemplate(
          template,
          s"""{"index_patterns":["$t*"],"priority":10,"template":{"mappings":{"_meta":{"tpl":"1"}}}}"""
        )
        .get shouldBe true
      val uuid = uuidOf(t)
      api.updateMapping(t, mp).get shouldBe true
      withClue(s"${mappingOf(t)} ") {
        uuidOf(t) shouldBe uuid
        // what a re-create would store
        mappingOf(t).path("_meta").path("tpl").asText() shouldBe "1"
        tmps(t) shouldBe empty
      }
      // a second call finds it equal
      api.shouldUpdateMapping(t, mp).get shouldBe false
      uuidOf(t) shouldBe uuid
      countOf(t) shouldBe 2d
    } finally Try(api.deleteTemplate(template, ifExists = true))
  }

  // ----------------------------------------------------------------------------------------------
  // D11: a migration that would lose documents through `_source`
  // ----------------------------------------------------------------------------------------------

  private val instead = "; load a new index from the original documents instead"

  private def refused(t: String, result: ElasticResult[_], uuid: String, reason: String): Unit = {
    val error = failureOf(result)
    withClue(s"${error.message} ") {
      error.statusCode shouldBe Some(400)
      error.message should include(reason)
      error.message should include(instead)
      error.message should endWith(s"Index '$t' is unchanged.")
      uuidOf(t) shouldBe uuid
      countOf(t) shouldBe 2d
      api.get("1", t).get.map(json.readTree).map(_.path("k").asText()) shouldBe Some("a")
      tmps(t) shouldBe empty
    }
  }

  "a migration" should "be refused when the new mapping filters _source (D11 (2))" in {
    val t = "ztf4s2"
    index(t, plain, twoDocs)
    val uuid = uuidOf(t)
    refused(
      t,
      api.updateMapping(t, withField(""","_source":{"excludes":["k"]}""")),
      uuid,
      "cannot be migrated to a mapping whose _source is filtered"
    )
  }

  it should "be refused when the new mapping disables _source (D11 (1))" in {
    val t = "ztf4s1"
    index(t, plain, twoDocs)
    val uuid = uuidOf(t)
    refused(
      t,
      api.updateMapping(t, withField(""","_source":{"enabled":false}""")),
      uuid,
      "cannot be migrated to a mapping whose _source is disabled"
    )
  }

  // A-6: Elasticsearch parses the exact text "false" as the boolean (main migrated it to a total
  // loss: the index re-created empty, the documents left without _source)
  it should "be refused when the new mapping disables _source by the text \"false\" (D11 (1), A-6)" in {
    val t = "ztf4s1t"
    index(t, plain, twoDocs)
    val uuid = uuidOf(t)
    refused(
      t,
      api.updateMapping(t, withField(""","_source":{"enabled":"false"}""")),
      uuid,
      "cannot be migrated to a mapping whose _source is disabled"
    )
  }

  it should "be refused when the index's own _source is filtered (D11 (3))" in {
    val t = "ztf4s3"
    index(t, s"""{"properties":{$fields},"_source":{"excludes":["n"]}}""", twoDocs)
    val uuid = uuidOf(t)
    refused(
      t,
      api.updateMapping(t, withField(""","_source":{"excludes":["n"]}""")),
      uuid,
      "its own _source is filtered"
    )
  }

  it should "migrate an index holding no document (D-TF-67)" in {
    val t = "ztf4s0"
    index(t, plain, Nil)
    val uuid = uuidOf(t)
    api.updateMapping(t, withField(""","_source":{"enabled":false}""")).get shouldBe true
    uuidOf(t) should not be uuid
    mappingOf(t).path("_source").path("enabled").asBoolean(true) shouldBe false
    tmps(t) shouldBe empty
  }

  it should "disable _source in place on ES 8, and refuse the migration ES 6.8 falls back to (D10, D11)" in {
    val t = "ztf4si"
    index(t, plain, twoDocs)
    val uuid = uuidOf(t)
    val result = api.updateMapping(t, s"""{"properties":{$fields},"_source":{"enabled":false}}""")
    def inPlace(): Unit = {
      // applied in place (T0-9 R.src; D-TF-68): the index is kept
      result.get shouldBe true
      uuidOf(t) shouldBe uuid
      mappingOf(t).path("_source").path("enabled").asBoolean(true) shouldBe false
    }
    def refusedInPlace(): Unit = {
      // ES 6.8 refuses `_source` in place: the migration it falls back to is refused by D11
      val error = failureOf(result)
      error.message should startWith(
        s"updating the mapping of index '$t' in place (_source) was refused: "
      )
      error.message should include("cannot be migrated to a mapping whose _source is disabled")
      uuidOf(t) shouldBe uuid
      countOf(t) shouldBe 2d
    }
    major match {
      case m if m >= 8 => inPlace()
      case 6           => refusedInPlace()
      // ES 7 is not measured (T0-9: ES 8, ES 6.8): either answer, each as it must be
      case _ => if (result.isSuccess) inPlace() else refusedInPlace()
    }
    tmps(t) shouldBe empty
  }

  /** The temporary pipelines a migration of `t` created and left (`<t>_tmp_<ts>_ddl_*`). */
  private def tmpPipelines(t: String): Seq[String] =
    api.executeListPipelines().get.keys.filter(_.startsWith(s"${t}_tmp_")).toSeq.sorted

  /** A table created by CREATE TABLE, holding `docs`; its schema forgotten. */
  private def sqlTable(t: String, ddl: String, docs: Seq[(String, String)]): Unit = {
    drop(t)
    run(ddl) match {
      case ElasticSuccess(_) =>
      case other             => fail(s"$ddl: $other")
    }
    docs.foreach { case (id, src) => api.index(t, id, src).get shouldBe true }
    api.refresh(t)
    api.invalidateSchema(t)
  }

  it should "be refused when ALTER TABLE disables _source (D11 (1))" in {
    val t = "ztf4as"
    sqlTable(t, s"CREATE TABLE $t (id KEYWORD, k KEYWORD, n INT, PRIMARY KEY (id))", twoDocs)
    val uuid = uuidOf(t)
    val error = failureOf(run(s"ALTER TABLE $t SET MAPPING _source = (enabled = false)"))
    withClue(s"${error.message} ") {
      error.statusCode shouldBe Some(400)
      error.message should include("cannot be migrated to a mapping whose _source is disabled")
      error.message should include(instead)
      error.message should endWith(s"Index '$t' is unchanged.")
      uuidOf(t) shouldBe uuid
      countOf(t) shouldBe 2d
      api.get("1", t).get.map(json.readTree).map(_.path("k").asText()) shouldBe Some("a")
      tmps(t) shouldBe empty
      tmpPipelines(t) shouldBe empty
    }
  }

  it should "be refused when an ALTER TABLE reindexes an index whose _source is filtered, its temporary pipeline deleted (D11 (3), D7)" in {
    val t = "ztf4ax"
    sqlTable(
      t,
      s"CREATE TABLE $t (id KEYWORD, a INT, b INT, c INT SCRIPT AS (a + b), PRIMARY KEY (id))",
      Nil
    )
    // the table's own index, re-created with a filtered `_source` (its settings without those
    // Elasticsearch generates, which a create refuses: the copy ALTER TABLE's reindex makes)
    val schema = api.loadSchema(t).get
    val mapping = schema.indexMappings.deepCopy()
    mapping.set[JsonNode]("_source", json.readTree("""{"excludes":["b"]}"""))
    api.deleteIndex(t).get shouldBe true
    api
      .createIndex(
        t,
        settings = copyableSettings(json.writeValueAsString(schema.indexSettings)),
        mappings = Some(json.writeValueAsString(mapping))
      )
      .get shouldBe true
    Seq("1" -> """{"id":"1","a":1,"b":2}""", "2" -> """{"id":"2","a":2,"b":2}""").foreach {
      case (id, src) => api.index(t, id, src).get shouldBe true
    }
    api.refresh(t)
    api.invalidateSchema(t)
    val uuid = uuidOf(t)
    // a routed ALTER TABLE: it creates `<tmp>_ddl_default_pipeline` before the migration
    val error = failureOf(run(s"ALTER TABLE $t ADD COLUMN x INT SCRIPT AS (a * 2)"))
    withClue(s"${error.message} ") {
      error.statusCode shouldBe Some(400)
      error.message should include("its own _source is filtered")
      error.message should include(instead)
      error.message should endWith(s"Index '$t' is unchanged.")
      uuidOf(t) shouldBe uuid
      countOf(t) shouldBe 2d
      tmps(t) shouldBe empty
      tmpPipelines(t) shouldBe empty
    }
  }

  // ----------------------------------------------------------------------------------------------
  // D2 (A8a): a create stores what an add stores
  // ----------------------------------------------------------------------------------------------

  private val nullFilter = TableAlias.fromJson(
    "-",
    "-",
    json.readTree("""{"filter":{"term":{"k":"null"}}}""")
  )

  private def declaredAliases(t: String, prefix: String): Seq[TableAlias] = Seq(
    TableAlias(t, s"${prefix}_plain"),
    TableAlias
      .fromJson(t, s"${prefix}_filtered", json.readTree("""{"filter":{"term":{"k":"a"}}}""")),
    TableAlias(t, s"${prefix}_write", isWriteIndex = true),
    TableAlias(t, s"${prefix}_routed", routing = Some("r1")),
    nullFilter.copy(table = t, alias = s"${prefix}_null")
  )

  "createIndex with aliases" should "store the bodies addAlias stores, and each alias works (D2)" in {
    val created = "ztf4ac"
    val added = "ztf4aa"
    drop(created)
    drop(added)
    api
      .createIndex(created, mappings = Some(plain), aliases = declaredAliases(created, created))
      .get shouldBe true
    api.createIndex(added, mappings = Some(plain)).get shouldBe true
    declaredAliases(added, added).foreach(a => api.addAlias(a).get shouldBe true)

    def bodies(t: String): Map[String, JsonNode] = {
      val node = aliasBodies(t)
      Seq("plain", "filtered", "write", "routed", "null").map { k =>
        k -> node.path(s"${t}_$k")
      }.toMap
    }
    withClue(s"created=${aliasBodies(created)} added=${aliasBodies(added)} ") {
      bodies(created) shouldBe bodies(added)
      bodies(created).values.foreach(_.isMissingNode shouldBe false)
      bodies(created)("write").path("is_write_index").asBoolean(false) shouldBe true
      bodies(created)("routed").path("index_routing").asText() shouldBe "r1"
    }
    twoDocs.foreach { case (id, src) => api.index(created, id, src).get shouldBe true }
    countOf(s"${created}_filtered") shouldBe 1d
    countOf(s"${created}_null") shouldBe 0d
    // a write through each alias
    Seq("plain", "filtered", "write", "routed", "null").zipWithIndex.foreach { case (k, i) =>
      api.index(s"${created}_$k", s"w$i", s"""{"id":"w$i","k":"a","n":$i}""").get shouldBe true
    }
    countOf(created) shouldBe 7d
  }

  // ----------------------------------------------------------------------------------------------
  // D4 (A8b): a successful migration keeps the aliases
  // ----------------------------------------------------------------------------------------------

  "a successful migration" should "keep the aliases, filter included (D4, updateMapping)" in {
    val t = "ztf4k1"
    index(t, plain, twoDocs)
    api.addAlias(TableAlias(t, s"${t}_a")).get shouldBe true
    api
      .addAlias(
        TableAlias.fromJson(t, s"${t}_f", json.readTree("""{"filter":{"term":{"k":"a"}}}"""))
      )
      .get shouldBe true
    api.addAlias(nullFilter.copy(table = t, alias = s"${t}_n")).get shouldBe true
    val before = aliasBodies(t)
    val uuid = uuidOf(t)
    api.updateMapping(t, withField()).get shouldBe true
    uuidOf(t) should not be uuid
    aliasBodies(t) shouldBe before
    countOf(s"${t}_f") shouldBe 1d
    tmps(t) shouldBe empty
  }

  it should "keep the aliases, filter included (D4, ALTER TABLE)" in {
    val t = "ztf4k2"
    drop(t)
    run(s"CREATE TABLE $t (id KEYWORD, k KEYWORD, d TIMESTAMP, PRIMARY KEY (id))") match {
      case ElasticSuccess(_) =>
      case other             => fail(s"CREATE TABLE $t: $other")
    }
    Seq("1" -> "a", "2" -> "b").foreach { case (id, k) =>
      api.index(t, id, s"""{"id":"$id","k":"$k","d":"2024-01-0$id"}""").get shouldBe true
    }
    api.addAlias(TableAlias(t, s"${t}_a")).get shouldBe true
    api
      .addAlias(
        TableAlias.fromJson(t, s"${t}_f", json.readTree("""{"filter":{"term":{"k":"a"}}}"""))
      )
      .get shouldBe true
    // C.f6 (A-5): the table path keeps the text "null"
    api.addAlias(nullFilter.copy(table = t, alias = s"${t}_n")).get shouldBe true
    api.refresh(t)
    api.invalidateSchema(t)
    val before = aliasBodies(t)
    run(s"ALTER TABLE $t ALTER COLUMN d SET OPTIONS (format = 'yyyy-MM-dd')") match {
      case ElasticSuccess(_) =>
      case other             => fail(s"ALTER TABLE $t: $other")
    }
    aliasBodies(t) shouldBe before
    countOf(s"${t}_f") shouldBe 1d
    tmps(t) shouldBe empty
  }

  // ----------------------------------------------------------------------------------------------
  // D1 / D2 (B2): a filter read back renders as stored
  // ----------------------------------------------------------------------------------------------

  private val filters: Seq[(String, String)] = Seq(
    "f1" -> """{"term":{"k":{"value":"a"}}}""",
    "f2" -> """{"bool":{"should":[{"term":{"k":"a"}},{"term":{"k":"b"}}]}}""",
    "f3" -> """{"terms":{"k":["a","b"]}}""",
    "f4" -> """{"terms":{"n":[1,2]}}""",
    "f5" -> """{"range":{"n":{"gte":1,"lte":2}}}""",
    "f6" -> """{"term":{"k":"null"}}""",
    "f7" -> """{"bool":{"filter":[{"term":{"k":"a"}},{"range":{"n":{"gte":1}}}],"must_not":{"exists":{"field":"m"}}}}"""
  )

  "an alias filter read back" should "render as stored, and a re-add store the same body (D1, D2)" in {
    val t = "ztf4f"
    index(t, s"""{"properties":{$fields,"m":{"type":"keyword"}}}""", twoDocs)
    filters.foreach { case (label, filter) =>
      api
        .addAlias(TableAlias.fromJson(t, s"${t}_$label", json.readTree(s"""{"filter":$filter}""")))
        .get shouldBe true
    }
    val stored = aliasBodies(t)
    api.invalidateSchema(t)
    val read = api.getAliases(t).get
    val loaded = api.loadSchema(t).get.indexAliases
    filters.foreach { case (label, _) =>
      val name = s"${t}_$label"
      withClue(s"[$label] stored=${stored.path(name)} ") {
        Seq(read, loaded).foreach { as =>
          val alias = as.find(_.alias == name).getOrElse(fail(s"$name not read"))
          json.readTree(alias.node.toString).path("filter") shouldBe stored
            .path(name)
            .path("filter")
        }
        val alias = read.find(_.alias == name).get
        api.removeAlias(t, name).get shouldBe true
        api.addAlias(alias).get shouldBe true
        aliasBodies(t).path(name) shouldBe stored.path(name)
      }
    }
  }

  it should "stay as stored when SET ALIAS adds another one (D1 (b), A-5)" in {
    val t = "ztf4sa"
    val byLabel = filters.toMap
    val kept = Seq("f1", "f2", "f6")
    index(t, plain, twoDocs)
    kept.foreach { label =>
      api
        .addAlias(
          TableAlias.fromJson(t, s"${t}_$label", json.readTree(s"""{"filter":${byLabel(label)}}"""))
        )
        .get shouldBe true
    }
    val before = aliasBodies(t)
    api.invalidateSchema(t)
    // setAliases re-adds every alias the table carries, read through the table path
    run(s"ALTER TABLE $t SET ALIAS ${t}_x = ()") match {
      case ElasticSuccess(_) =>
      case other             => fail(s"ALTER TABLE $t: $other")
    }
    val after = aliasBodies(t)
    withClue(s"before=$before after=$after ") {
      kept.foreach(label => after.path(s"${t}_$label") shouldBe before.path(s"${t}_$label"))
      after.has(s"${t}_x") shouldBe true
    }
  }

  /** f1, f3, f5 as DDL declares them, each reading 1 of [[twoDocs]]. */
  private val declared: Seq[(String, String, String)] = Seq(
    ("f1", "(term = (k = (value = \"a\")))", """{"term":{"k":{"value":"a"}}}"""),
    ("f3", "(terms = (k = [\"a\",\"c\"]))", """{"terms":{"k":["a","c"]}}"""),
    ("f5", "(range = (n = (gte = 1, lte = 1)))", """{"range":{"n":{"gte":1,"lte":1}}}""")
  )

  "an alias declared in DDL" should "store the declared tree, read 1 of 2 documents and take a write (D2)" in {
    val t = "ztf4dd"
    val (f1, f1Ddl, _) = declared.head
    sqlTable(
      t,
      s"CREATE TABLE $t (id KEYWORD, k KEYWORD, n INT, PRIMARY KEY (id)) OPTIONS (aliases = (${t}_$f1 = (filter = $f1Ddl)))",
      Nil
    )
    declared.tail.foreach { case (label, ddl, _) =>
      run(s"ALTER TABLE $t SET ALIAS ${t}_$label = (filter = $ddl)") match {
        case ElasticSuccess(_) =>
        case other             => fail(s"SET ALIAS ${t}_$label: $other")
      }
      api.invalidateSchema(t)
    }
    run(s"ALTER TABLE $t SET ALIAS ${t}_w = (is_write_index = true, routing = 'r1')") match {
      case ElasticSuccess(_) =>
      case other             => fail(s"SET ALIAS ${t}_w: $other")
    }
    twoDocs.foreach { case (id, src) => api.index(t, id, src).get shouldBe true }
    val bodies = aliasBodies(t)
    withClue(s"$bodies ") {
      declared.foreach { case (label, _, filter) =>
        bodies.path(s"${t}_$label").path("filter") shouldBe json.readTree(filter)
        countOf(s"${t}_$label") shouldBe 1d
      }
      bodies.path(s"${t}_w").path("is_write_index").asBoolean(false) shouldBe true
      bodies.path(s"${t}_w").path("index_routing").asText() shouldBe "r1"
    }
    (declared.map(_._1) :+ "w").zipWithIndex.foreach { case (label, i) =>
      api.index(s"${t}_$label", s"w$i", s"""{"id":"w$i","k":"a","n":1}""").get shouldBe true
    }
    countOf(t) shouldBe 6d
  }

  it should "store a partitioned table's alias on its partitions, read 1 of 2 and take a write (D2)" in {
    val t = "ztf4tp"
    // MONTH partitions: `<t>-<yyyy-MM-01>` (the pipeline's `date_index_name`)
    val partition = s"$t-2024-01-01"
    val (f1, f1Ddl, f1Json) = declared.head
    Try(api.deleteIndex(partition))
    sqlTable(
      t,
      s"CREATE TABLE $t (id KEYWORD, k KEYWORD, n INT, d DATE, PRIMARY KEY (id)) PARTITION BY d (MONTH), OPTIONS (aliases = (${t}_$f1 = (filter = $f1Ddl)))",
      Nil
    )
    try {
      // a partition: the template carries the alias
      api.createIndex(partition).get shouldBe true
      twoDocs.foreach { case (id, src) =>
        api.index(partition, id, src.stripSuffix("}") + ""","d":"2024-01"}""").get shouldBe true
      }
      withClue(s"${aliasBodies(partition)} ") {
        aliasBodies(partition).path(s"${t}_$f1").path("filter") shouldBe json.readTree(f1Json)
        countOf(s"${t}_$f1") shouldBe 1d
      }
      api
        .index(s"${t}_$f1", "w1", """{"id":"w1","k":"a","n":1,"d":"2024-01"}""")
        .get shouldBe true
      countOf(partition) shouldBe 3d
    } finally {
      Try(api.deleteIndex(partition))
      drop(t)
    }
  }

  // ----------------------------------------------------------------------------------------------
  // the restore of a failed migration (D2, D5)
  // ----------------------------------------------------------------------------------------------

  /** `t`'s backup as `updateMapping` takes it, its documents copied to `<t>_tmp_x`, `t` deleted: a
    * migration that failed after the deletion; then the rollback.
    */
  private def restoredAfterDeletion(t: String, tmpMapping: String): RollbackOutcome = {
    val backup =
      IndexBackup(api.getMappingProperties(t).get, api.loadSettings(t).get, api.getAliases(t).get)
    val tmp = s"${t}_tmp_x"
    api.createIndex(tmp, mappings = Some(tmpMapping)).get shouldBe true
    api.reindex(t, tmp, refresh = true).get._1 shouldBe true
    api.deleteIndex(t).get shouldBe true
    api.rollbackMigration(t, tmp, backup, MigrationStep.RecreateOriginal)
  }

  "a restore" should "re-add a write, a routed and a filtered alias as they were (D2, A8a)" in {
    val t = "ztf4rw"
    index(t, plain, twoDocs)
    api.addAlias(TableAlias(t, s"${t}_w", isWriteIndex = true)).get shouldBe true
    api.addAlias(TableAlias(t, s"${t}_r", routing = Some("r1"))).get shouldBe true
    api
      .addAlias(
        TableAlias.fromJson(t, s"${t}_f", json.readTree("""{"filter":{"term":{"k":"a"}}}"""))
      )
      .get shouldBe true
    val before = aliasBodies(t)
    restoredAfterDeletion(t, withField()) shouldBe RollbackOutcome.Restored(None)
    withClue(s"before=$before after=${aliasBodies(t)} ") {
      aliasBodies(t) shouldBe before
      countOf(s"${t}_f") shouldBe 1d
      api.index(s"${t}_w", "w1", """{"id":"w1","k":"a","n":1}""").get shouldBe true
      countOf(t) shouldBe 3d
      tmps(t) shouldBe empty
    }
  }

  it should "restore an index named properties whose only field is the object mappings (D5)" in {
    val t = "properties"
    val mapping = """{"properties":{"mappings":{"properties":{"x":{"type":"keyword"}}}}}"""
    index(t, mapping, Seq("1" -> """{"mappings":{"x":"a"}}"""))
    try {
      restoredAfterDeletion(t, mapping) shouldBe RollbackOutcome.Restored(None)
      withClue(s"${mappingOf(t)} ") {
        // v0.25.0 restored the field's own definition (U3)
        mappingOf(t)
          .path("properties")
          .path("mappings")
          .path("properties")
          .path("x")
          .path("type")
          .asText() shouldBe "keyword"
        countOf(t) shouldBe 1d
        tmps(t) shouldBe empty
      }
    } finally drop(t)
  }

  // ----------------------------------------------------------------------------------------------
  // D6 (B5b), D7 (B5a): a refused reindex says why, and leaves no temporary pipeline
  // ----------------------------------------------------------------------------------------------

  "a refused reindex" should "name Elasticsearch's reasons and status, never a host (D6)" in {
    val (s, t) = ("ztf4x1", "ztf4x2")
    index(s, """{"properties":{"d":{"type":"keyword"}}}""", Seq("1" -> """{"d":"not a date"}"""))
    index(t, """{"properties":{"d":{"type":"date","format":"yyyy-MM-dd"}}}""", Nil)
    val error = failureOf(api.reindex(s, t, refresh = true))
    withClue(s"${error.message} ") {
      error.message should startWith(s"Reindex from '$s' to '$t' failed: 1 document(s) refused: ")
      error.message should include("exception: ")
      error.message should not include "host ["
      error.message should not include "status line"
      error.statusCode shouldBe Some(400)
    }
  }

  "a failed ALTER TABLE" should "say why and leave no temporary pipeline (D6, D7)" in {
    val t = "ztf4p1"
    drop(t)
    run(
      s"CREATE TABLE $t (id KEYWORD, a INT, b INT, c INT SCRIPT AS (a + b), d TIMESTAMP, PRIMARY KEY (id))"
    ) match {
      case ElasticSuccess(_) =>
      case other             => fail(s"CREATE TABLE $t: $other")
    }
    api.index(t, "1", """{"id":"1","a":1,"b":2,"d":"2024-01-09T10:00:00Z"}""").get shouldBe true
    api.refresh(t)
    api.invalidateSchema(t)
    val uuid = uuidOf(t)
    val result = run(
      s"ALTER TABLE $t (ADD COLUMN x INT SCRIPT AS (a * 2), ALTER COLUMN d SET OPTIONS (format = 'yyyy-MM-dd'))"
    )
    val error = failureOf(result)
    withClue(s"${error.message} ") {
      error.message should include("document(s) refused: ")
      error.message should endWith(s"Index '$t' is unchanged.")
      uuidOf(t) shouldBe uuid
      tmps(t) shouldBe empty
      // v0.25.0 left `<t>_tmp_<ts>_ddl_default_pipeline`
      api.executeListPipelines().get.keys.filter(_.startsWith(s"${t}_tmp_")) shouldBe empty
    }
  }

  // ----------------------------------------------------------------------------------------------
  // D8 (B5c), A-4
  // ----------------------------------------------------------------------------------------------

  "a refused settings update" should "re-open the index and say so (D8)" in {
    val t = "ztf4g1"
    index(t, plain, twoDocs)
    val error = failureOf(api.updateSettings(t, """{"index":{"number_of_shards":"2"}}"""))
    error.message should endWith(s"; index '$t' was re-opened")
    // v0.25.0 left it closed (G.1)
    api.get("1", t).get should not be empty
    countOf(t) shouldBe 2d
  }

  it should "re-open an index closed before the call (D8, D-TF-64)" in {
    val t = "ztf4g2"
    index(t, plain, twoDocs)
    api.closeIndex(t).get shouldBe true
    val error = failureOf(api.updateSettings(t, """{"index":{"number_of_shards":"2"}}"""))
    error.message should endWith(s"; index '$t' was re-opened")
    // v0.25.0 left a pre-closed index closed after a refusal (T0-9 C.preClosedRefused)
    api.get("1", t).get should not be empty
    countOf(t) shouldBe 2d
  }

  "a count" should "count the documents its query matches, whatever name they are read by" in {
    val (t, other) = ("ztf4c1", "ztf4c2")
    index(t, plain, twoDocs)
    index(other, plain, twoDocs.take(1))
    api.addAlias(t, s"${t}_a").get shouldBe true
    def counted(query: String, names: String*): Option[Double] =
      api.executeCount(ElasticQuery(query, names)).get
    counted("""{"query":{"term":{"k":{"value":"a"}}}}""", t) shouldBe Some(1d)
    counted("""{"query":{"match_all":{}},"size":0}""", t, other) shouldBe Some(3d)
    val ofT = s"""{"query":{"term":{"_index":{"value":"$t"}}}}"""
    Seq(
      Seq(t)                 -> 2d,
      Seq(s"${t}_a")         -> 2d,
      Seq(other, "ztf4c1_*") -> 2d,
      Seq("ztf4c*")          -> 2d,
      Seq("ztf4c*", s"-$t*") -> 0d,
      Seq(other)             -> 0d
    ).foreach { case (names, rows) =>
      withClue(s"${names.mkString(",")}: ")(counted(ofT, names: _*) shouldBe Some(rows))
    }
    api.executeCount(ElasticQuery(ofT, Seq(other, "ztf4c_missing"))).isFailure shouldBe true
  }

  "an update without upsert" should "change the fields of a document, never create one" in {
    val t = "ztf4u1"
    index(t, plain, twoDocs)
    api.update(t, "1", """{"k":"c"}""", upsert = false).get shouldBe true
    json.readTree(api.get("1", t).get.get).path("k").asText() shouldBe "c"
    json.readTree(api.get("1", t).get.get).path("n").asInt() shouldBe 1
    api.update(t, "3", """{"k":"c"}""", upsert = false).toOption.contains(true) shouldBe false
    countOf(t) shouldBe 2d
  }

  "an index without mapping" should "answer {} (A-4)" in {
    val t = "ztf4e1"
    drop(t)
    api.createIndex(t).get shouldBe true
    val properties = json.readTree(api.getMappingProperties(t).get)
    properties.path("properties").size() shouldBe 0
    api.updateMapping(t, plain).get shouldBe true
  }
}
