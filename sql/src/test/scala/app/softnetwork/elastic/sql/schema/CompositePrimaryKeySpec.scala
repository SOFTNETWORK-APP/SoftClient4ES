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

import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.{CreateTable, SingleSearch}
import com.fasterxml.jackson.core.io.JsonStringEncoder
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.jdk.CollectionConverters._

/** A composite PRIMARY KEY must produce a non-empty `_id`.
  *
  * The pipeline's `_id` template rendered a composite key as ONE mustache variable (`{{a\|\|b}}`),
  * which resolves to nothing: Elasticsearch rejected every document ("if _id is specified it must
  * not be empty", measured on 7.17.29 and 8.18.3) while `CREATE` reported success. The template is
  * now one variable per column, in the DECLARED order, joined by the literal separator. The JSON
  * asserted here is the pipeline `CREATE TABLE` deploys (`Table.defaultPipeline`); neither bridge
  * emits a pipeline -- this module does.
  */
class CompositePrimaryKeySpec extends AnyFlatSpec with Matchers {

  private def table(sql: String): Table = Parser(sql) match {
    case Right(ct: CreateTable) => ct.schema
    case other                  => fail(s"expected a CREATE TABLE, got $other: [$sql]")
  }

  private def ddl(key: Seq[String]): String =
    s"CREATE TABLE t (${key.map(c => s"$c KEYWORD").mkString(", ")}, v INT, " +
    s"PRIMARY KEY (${key.mkString(", ")}))"

  /** The `_id` `set` processor of the deployed pipeline, as Elasticsearch receives it. */
  private def idProcessorJson(t: Table): String =
    t.defaultPipeline.node
      .get("processors")
      .elements()
      .asScala
      .toSeq
      .filter(p => p.has("set") && p.get("set").get("field").asText() == "_id") match {
      case Seq(one) => mapper.writeValueAsString(one)
      case other    => fail(s"expected exactly one _id set processor, got $other")
    }

  /** The pipeline as `PipelineApi` reads it back out of Elasticsearch. */
  private def readBack(t: Table, stored: String): IngestPipeline =
    IngestPipeline(
      name = t.defaultPipeline.name,
      json = stored,
      pipelineType = Some(IngestPipelineType.Default)
    )

  private def storedKey(pipeline: IngestPipeline): Seq[Seq[String]] =
    pipeline.processors.collect { case k: PrimaryKeyProcessor => k.value }

  private def expectedJson(key: Seq[String], template: String): String =
    s"""{"set":{"description":"PRIMARY KEY (${key.mkString(", ")})","field":"_id",""" +
    s""""value":"$template","ignore_failure":false,"ignore_empty_value":false}}"""

  private val keys: Seq[(Seq[String], String)] = Seq(
    Seq("id")              -> "{{id}}",
    Seq("city", "country") -> "{{city}}||{{country}}",
    // declared order is not alphabetical, so an order taken from anywhere else shows
    Seq("region", "city", "at") -> "{{region}}||{{city}}||{{at}}"
  )

  for ((key, template) <- keys) {
    s"a PRIMARY KEY of ${key.size} column(s)" should "render one mustache variable per column" in {
      idProcessorJson(table(ddl(key))) shouldBe expectedJson(key, template)
    }

    it should "read back as its declared columns, in order, with an empty pipeline diff" in {
      val t = table(ddl(key))
      val stored = readBack(t, t.defaultPipeline.json)
      storedKey(stored) shouldBe Seq(key)
      stored.diff(t.defaultPipeline) shouldBe Nil
    }
  }

  "a PRIMARY KEY wider than a Set keeps its order" should "render in the declared order" in {
    val key = Seq("k6", "k5", "k4", "k3", "k2", "k1")
    // Teeth: the Set the key used to be stored in does NOT iterate in the declared order here.
    Set(key: _*).toSeq should not be key
    idProcessorJson(table(ddl(key))) shouldBe
    expectedJson(key, key.map(c => s"{{$c}}").mkString("||"))
    val t = table(ddl(key))
    storedKey(readBack(t, t.defaultPipeline.json)) shouldBe Seq(key)
  }

  "a template stored before the fix" should "read back as the ONE variable it is, so the diff repairs it" in {
    val t = table(ddl(Seq("city", "country")))
    // What the previous release deployed: the regex separator inside ONE variable.
    val legacy = t.defaultPipeline.json.replace(
      "{{city}}||{{country}}",
      """{{city\\|\\|country}}"""
    )
    legacy should include("""{{city\\|\\|country}}""")
    val stored = readBack(t, legacy)
    storedKey(stored) shouldBe Seq(Seq("city\\|\\|country"))
    stored.diff(t.defaultPipeline) match {
      case List(ProcessorChanged(_, to: PrimaryKeyProcessor, d)) =>
        d.propertyDiffs shouldBe List(
          ProcessorPropertyChanged("value", "{{city\\|\\|country}}", "{{city}}||{{country}}")
        )
        to.value shouldBe Seq("city", "country")
      case other => fail(s"expected the _id processor to diff as changed, got $other")
    }
  }

  "CompositeKey" should "join with the literal text of the configured separator regex" in {
    sqlConfig.compositeKeySeparator shouldBe "\\|\\|"
    CompositeKey.separator shouldBe "||"
    CompositeKey.literal("-") shouldBe "-"
    CompositeKey.literal("\\\\") shouldBe "\\"
  }

  it should "refuse a configured separator whose literal text it cannot read back" in {
    an[IllegalArgumentException] should be thrownBy CompositeKey.literal("[|]{2}")
    an[IllegalArgumentException] should be thrownBy CompositeKey.literal("\\Q||\\E")
    // `|` alone is an EMPTY alternation: it matches no separator at all
    an[IllegalArgumentException] should be thrownBy CompositeKey.literal("|")
  }

  it should "build the _id the pipeline template renders, equal values included" in {
    CompositeKey.id(Seq("Paris", "FR")) shouldBe "Paris||FR"
    CompositeKey.id(Seq("7", "7")) shouldBe "7||7"
    CompositeKey.id(Seq("42")) shouldBe "42"
    CompositeKey.columns(CompositeKey.template(Seq("a", "b", "c"))) shouldBe Seq("a", "b", "c")
  }

  // ---------------------------------------------- the `_id` the pipeline writes, on the client
  //
  // Written out as Elasticsearch stores them: MEASURED through `_simulate` on 6.8.23, 7.17.29,
  // 8.18.3 and 9.0.3.

  private val template: CompositeKey.Form = CompositeKey.Form.Template("t_ddl_default_pipeline")

  /** `json` as a write reads the document it sends. */
  private def document(json: String): Map[String, Any] =
    mapper.convertValue(mapper.readTree(json), classOf[Map[String, Any]])

  private def templateId(json: String, columns: String*): String =
    CompositeKey.idOf(document(json), columns, template)

  it should "escape a key's text as the pipeline does, whatever the character" in {
    def quoted(text: String): String =
      new String(JsonStringEncoder.getInstance().quoteAsString(text))
    val all = (0 to 0xffff).map(_.toChar)
    // the scan names exactly the characters the encoder changes
    all.filter(c => CompositeKey.isEscaped(c) != (quoted(c.toString) != c.toString)) shouldBe empty
    all.filter(c => CompositeKey.escaped(s"a${c}b") != quoted(s"a${c}b")) shouldBe empty
    // nothing to escape: the same String, not a copy
    val plain = "/<>&'=é😀"
    (CompositeKey.escaped(plain) eq plain) shouldBe true
  }

  it should "render the _id of a text key" in {
    def id(text: String): String =
      CompositeKey.idOf(Map("k" -> text), Seq("k"), template)
    id("""DOM\bob""") shouldBe """DOM\\bob"""
    id("""q"t""") shouldBe """q\"t"""
    id("""q\"t""") shouldBe """q\\\"t"""
    id("tab\tx") shouldBe """tab\tx"""
    id("line\nx") shouldBe """line\nx"""
    id("x" + 1.toChar) shouldBe "x\\" + "u0001"
    id("x" + 31.toChar) shouldBe "x\\" + "u001F"
    id("x" + 127.toChar) shouldBe "x" + 127.toChar
    id("/<&'=é😀") shouldBe "/<&'=é😀"
    id("") shouldBe ""
  }

  it should "render the _id of a number, a boolean, an absent key, an array and an object" in {
    templateId("""{"k":1}""", "k") shouldBe "1"
    templateId("""{"k":1.10}""", "k") shouldBe "1.1"
    templateId("""{"k":-0.0}""", "k") shouldBe "-0.0"
    templateId("""{"k":1e21}""", "k") shouldBe "1.0E21"
    templateId("""{"k":1e-7}""", "k") shouldBe "1.0E-7"
    templateId("""{"k":true}""", "k") shouldBe "true"
    templateId("""{"v":1}""", "k") shouldBe ""
    templateId("""{"v":1,"c":"x"}""", "k", "c") shouldBe "||x"
    templateId("""{"k":["x","y"]}""", "k") shouldBe "{0=x, 1=y}"
    templateId("""{"k":[]}""", "k") shouldBe "{}"
    templateId("""{"k":[["x"],{"y":1}]}""", "k") shouldBe "{0=[x], 1={y=1}}"
    templateId("""{"k":{"x":1}}""", "k") shouldBe "{x=1}"
    // what an array holds is escaped as the whole is
    templateId("""{"k":["q\"t"]}""", "k") shouldBe """{0=q\"t}"""
  }

  it should "read a dotted key along its path, a top-level field of that name first" in {
    templateId("""{"a":{"b":1},"c":2}""", "a.b", "c") shouldBe "1||2"
    templateId("""{"a.b":1,"c":2}""", "a.b", "c") shouldBe "1||2"
    templateId("""{"a.b":1,"a":{"b":3},"c":2}""", "a.b", "c") shouldBe "1||2"
    templateId("""{"a":{"b":{"c":"x"}}}""", "a.b.c") shouldBe "x"
    // a step that is NULL, a list or missing: no value
    templateId("""{"a":null,"c":2}""", "a.b", "c") shouldBe "||2"
    templateId("""{"a":[{"b":1}],"c":2}""", "a.b", "c") shouldBe "||2"
    templateId("""{"c":2}""", "a.b", "c") shouldBe "||2"
  }

  it should "refuse a NULL key, naming its column, where no _id holds one" in {
    Seq(template, CompositeKey.Form.ClientOnly).foreach { form =>
      the[NullKeyColumn] thrownBy CompositeKey.idOf(
        document("""{"k":1,"c":null}"""),
        Seq("k", "c"),
        form
      ) should have message "Primary key column c is NULL: a document key cannot be NULL"
    }
    an[NullKeyColumn] should be thrownBy templateId("""{"a":{"b":null}}""", "a.b")
  }

  it should "leave a key's text as it is where no pipeline writes the _id" in {
    def id(json: String, columns: String*): String =
      CompositeKey.idOf(document(json), columns, CompositeKey.Form.ClientOnly)
    id("""{"k":"DOM\\bob","c":7}""", "k", "c") shouldBe """DOM\bob||7"""
    id("""{"c":7}""", "k", "c") shouldBe "||7"
  }

  it should "tell the _id 0.25.0 upserted a row under, where it is another one" in {
    def earlier(json: String, columns: String*): Option[String] =
      CompositeKey.earlierIdOf(document(json), columns, templateId(json, columns: _*))
    earlier("""{"k":"DOM\\bob"}""", "k") shouldBe Some("""DOM\bob""")
    earlier("""{"a":{"b":1},"c":"x"}""", "a.b", "c") shouldBe Some("||x")
    earlier("""{"k":["x","y"]}""", "k") shouldBe Some("List(x, y)")
    // the same one, or an empty one: Elasticsearch stored no row under it
    earlier("""{"k":"plain","c":1}""", "k", "c") shouldBe None
    earlier("""{"a":{"b":1}}""", "a.b") shouldBe None
    // the same one, which it gave every other value of the dotted column too
    earlier("""{"a":{"b":""},"c":"x"}""", "a.b", "c") shouldBe Some("||x")
    earlier("""{"a.b":"","c":"x"}""", "a.b", "c") shouldBe None
  }

  it should "send a plain INSERT under its key's text, and refuse a NULL as the pipeline's" in {
    def sent(json: String, columns: String*): String =
      CompositeKey.insertIdOf(document(json), columns, template)
    sent("""{"k":"DOM\\bob","c":7}""", "k", "c") shouldBe """DOM\bob||7"""
    sent("""{"a":{"b":1},"c":"x"}""", "a.b", "c") shouldBe "||x"
    sent("""{"k":["x","y"]}""", "k") shouldBe "List(x, y)"
    sent("""{"c":7}""", "k", "c") shouldBe "||7"
    an[NullKeyColumn] should be thrownBy sent("""{"k":null}""", "k")
    an[NullKeyColumn] should be thrownBy sent("""{"a":{"b":null},"c":"x"}""", "a.b", "c")
  }

  it should "digest a key as the rows of a JOIN are" in {
    // hex SHA-1 of the values' text, joined by the separator as it is configured, a regex: written
    // out, the relational engine computes them on its own
    def digest(json: String, columns: String*): String =
      CompositeKey.digestOf(document(json), columns)
    digest("""{"k":"DOM\\bob"}""", "k") shouldBe "0a2d34d7b9b048fac103e099223799078b48bb9a"
    digest("""{"a":"x\\y","b":2}""", "a", "b") shouldBe "c37d3eade631590d602afd82f3f188d3ea54d4bb"
    digest("""{"a":7,"b":7}""", "a", "b") shouldBe "6eb19b00444936a0559aa3ae72c46b470214b9f2"
    // a key read in an object has its value in it
    digest("""{"a":{"b":1},"c":"c"}""", "a.b", "c") shouldBe
    "993150bb7b745a522076e697ccab7cef56d73b3a"
  }

  // --------------------------------------------------- what the pipeline a table names holds

  private def pipeline(processors: String*): String =
    processors.mkString("""{"description":"d","processors":[""", ",", "]}")

  private val setId = """{"set":{"field":"_id","value":"{{k}}","ignore_failure":false}}"""

  it should "recognise the pipeline of a table that writes its _id" in {
    val made = table(
      "CREATE TABLE t (k KEYWORD, d DATE, w INT DEFAULT 1, v INT, u INT SCRIPT AS (v * 2), " +
      "up KEYWORD SCRIPT AS (UPPER(k)), PRIMARY KEY (k)) PARTITION BY d (DAY)"
    ).defaultPipeline.node.toString
    CompositeKey.rendersTemplate(made, Seq("k")) shouldBe true
    // of these columns, in this order
    CompositeKey.rendersTemplate(made, Seq("d")) shouldBe false
    val both = table(ddl(Seq("a", "b"))).defaultPipeline.node.toString
    CompositeKey.rendersTemplate(both, Seq("a", "b")) shouldBe true
    CompositeKey.rendersTemplate(both, Seq("b", "a")) shouldBe false
    CompositeKey.leavesKey(made, Seq("k")) shouldBe false
    CompositeKey.leavesKey(pipeline(), Seq("k")) shouldBe true
  }

  it should "not take for it a pipeline that writes another _id, or the key" in {
    CompositeKey.rendersTemplate(pipeline(setId), Seq("k")) shouldBe true
    Seq(
      """{"set":{"field":"_id","value":"{{{k}}}"}}""",
      """{"set":{"field":"_id","value":"{{k}}","media_type":"text/plain"}}""",
      """{"set":{"field":"_id","value":"{{k}}","override":false}}""",
      """{"set":{"field":"_id","value":"{{k}}","if":"ctx.k != null"}}""",
      """{"set":{"field":"v","value":1}}"""
    ).foreach { other =>
      withClue(s"$other: ") {
        CompositeKey.rendersTemplate(pipeline(other), Seq("k")) shouldBe false
      }
    }
    // before the `_id` or after it: the row would not hold the key it is addressed by
    Seq(
      """{"lowercase":{"field":"k"}}""",
      """{"uppercase":{"field":"v","target_field":"k"}}""",
      """{"set":{"field":"k","value":"x","if":"ctx.k == null"}}""",
      """{"set":{"field":"{{v}}","value":"x"}}""",
      """{"remove":{"field":["v","k"]}}""",
      """{"rename":{"field":"k","target_field":"z"}}""",
      """{"script":{"source":"ctx.k = ctx.k.trim()"}}""",
      """{"script":{"source":"ctx.v = 1; ctx._id = ctx.k"}}""",
      """{"script":{"source":"ctx['k'] = 'x'"}}""",
      """{"script":{"source":"def d = ctx; d.k = 'x'"}}""",
      """{"script":{"source":"ctx.remove('k')"}}""",
      """{"script":{"id":"stored"}}""",
      """{"pipeline":{"name":"p"}}""",
      """{"set":{"field":"v","value":1,"on_failure":[{"set":{"field":"k","value":1}}]}}"""
    ).foreach { other =>
      withClue(s"$other: ") {
        CompositeKey.rendersTemplate(pipeline(other, setId), Seq("k")) shouldBe false
        CompositeKey.rendersTemplate(pipeline(setId, other), Seq("k")) shouldBe false
        CompositeKey.leavesKey(pipeline(other), Seq("k")) shouldBe false
      }
    }
    // the counterfactual: another column, the key only read
    Seq(
      """{"lowercase":{"field":"kk"}}""",
      """{"uppercase":{"field":"k","target_field":"v"}}""",
      """{"enrich":{"policy_name":"p","field":"k","target_field":"z"}}""",
      """{"script":{"source":"def p = ctx.k; ctx.v = (p == null || ctx.k == 'ctx.k = 1') ? null : p.trim()"}}"""
    ).foreach { other =>
      withClue(s"$other: ") {
        CompositeKey.rendersTemplate(pipeline(other, setId), Seq("k")) shouldBe true
        CompositeKey.leavesKey(pipeline(other), Seq("k")) shouldBe true
      }
    }
    // an object and what it holds
    val nested = """{"set":{"field":"_id","value":"{{a.b}}"}}"""
    Seq("a", "a.b", "a.b.c").foreach { field =>
      CompositeKey.rendersTemplate(
        pipeline(s"""{"set":{"field":"$field","value":1}}""", nested),
        Seq("a.b")
      ) shouldBe false
    }
    CompositeKey.rendersTemplate(
      pipeline("""{"set":{"field":"a.c","value":1}}""", nested),
      Seq("a.b")
    ) shouldBe true
  }

  "A table" should "say who writes the _id of its rows" in {
    val created = table(ddl(Seq("a", "b")))
    // no pipeline named: the client
    created.keyForm shouldBe CompositeKey.Form.ClientOnly
    created.setDefaultPipelineName("_none").keyForm shouldBe CompositeKey.Form.ClientOnly
    val live = created.setDefaultPipelineName("t_ddl_default_pipeline")
    live.keyForm shouldBe CompositeKey.Form.Template("t_ddl_default_pipeline")
    live.setFinalPipelineName("f").keyForm shouldBe
    CompositeKey.Form.Template("t_ddl_default_pipeline", Some("f"))
    live
      .copy(processors =
        Seq(PrimaryKeyProcessor(column = "_id", value = Seq("a", "b"), nullAware = true))
      )
      .keyForm shouldBe CompositeKey.Form.NullAware
  }

  it should "give the _id of a row written ON CONFLICT of its PRIMARY KEY's columns only" in {
    val live = table(ddl(Seq("a", "b"))).setDefaultPipelineName("t_ddl_default_pipeline")
    val row = document("""{"a":"x\\y","b":2,"v":3}""")
    live.documentId(row, Seq("a", "b")) shouldBe Some("""x\\y||2""")
    live.documentId(row, Seq("b", "a")) shouldBe Some("""x\\y||2""")
    live.documentId(row, Seq("a")) shouldBe None
    live.documentId(row, Nil) shouldBe None
    table("CREATE TABLE t (a KEYWORD)").documentId(row, Seq("a")) shouldBe None
    // no value for the only key column: Elasticsearch refuses an empty `_id`
    val single = table(ddl(Seq("a"))).setDefaultPipelineName("t_ddl_default_pipeline")
    single.documentId(document("""{"v":3}"""), Seq("a")) shouldBe None
    // nor one over 512 bytes: 256 backslashes are 512 once escaped
    def of(key: String): Option[String] = single.documentId(Map("a" -> key), Seq("a"))
    of("\\" * 256) shouldBe Some("\\" * 512)
    of("\\" * 257) shouldBe None
    of("é" * 256) shouldBe Some("é" * 256)
    of("é" * 257) shouldBe None
  }

  // ------------------------------------------------------- the key a CREATE TABLE AS inherits

  private def inherited(source: Table, sql: String): List[String] = Parser(sql) match {
    case Right(search: SingleSearch) =>
      val target = source.mergeWithSearch(search)
      // what writes the `_id` of its rows is its key, or nothing
      target.defaultPipeline.processors.filter(_.column == "_id").map {
        case key: PrimaryKeyProcessor => key.value
        case other                    => fail(s"[$sql] $other writes the _id")
      } shouldBe (if (target.primaryKey.isEmpty) Nil else Seq(target.primaryKey))
      target.primaryKey
    case other => fail(s"[$sql] expected a SELECT, got $other")
  }

  "CREATE TABLE AS SELECT" should "inherit a PRIMARY KEY whole, or not at all" in {
    val key = List("a", "b")
    val source =
      table(ddl(key)).copy(processors = Seq(PrimaryKeyProcessor(column = "_id", value = key)))
    Seq(
      "SELECT a, b, v FROM t",
      "SELECT v, b, a FROM t WHERE v > 1 LIMIT 10",
      "SELECT s.a, s.b, s.v FROM t AS s",
      "SELECT a, b, a AS c FROM t",
      "SELECT a, b, ROW_NUMBER() OVER (PARTITION BY a ORDER BY v) AS n FROM t"
    ).foreach(sql => withClue(s"[$sql] ")(inherited(source, sql) shouldBe key))
    // part of the key, or another column under its name: rows of different keys would be one
    Seq(
      "SELECT a, v FROM t",
      "SELECT v FROM t",
      "SELECT a AS x, b FROM t",
      "SELECT a, v AS b FROM t",
      "SELECT b AS a, a AS b FROM t",
      "SELECT UPPER(a) AS a, b FROM t"
    ).foreach(sql => withClue(s"[$sql] ")(inherited(source, sql) shouldBe Nil))
    // `*` copies every document, one whose key holds a NULL too
    Seq("SELECT * FROM t", "SELECT * EXCEPT(v) FROM t").foreach { sql =>
      withClue(s"[$sql] ")(inherited(source, sql) shouldBe Nil)
    }
  }

  it should "inherit the part of it a GROUP BY tells its rows apart by" in {
    val source = table(ddl(Seq("a", "b")))
    inherited(source, "SELECT a, COUNT(*) AS n FROM t GROUP BY a") shouldBe List("a")
    inherited(source, "SELECT b, a, COUNT(*) AS n FROM t GROUP BY b, a") shouldBe List("a", "b")
    inherited(source, "SELECT a, b, v, COUNT(*) AS n FROM t GROUP BY a, b, v") shouldBe
    List("a", "b")
    // one row per (a, v): `a` does not tell them apart
    inherited(source, "SELECT a, v, COUNT(*) AS n FROM t GROUP BY a, v") shouldBe Nil
    inherited(source, "SELECT b AS a, COUNT(*) AS n FROM t GROUP BY b") shouldBe Nil
    inherited(source, "SELECT v, COUNT(*) AS n FROM t GROUP BY v") shouldBe Nil
  }

  it should "read a dotted key column by its path" in {
    val source = table("CREATE TABLE t (a STRUCT FIELDS (b KEYWORD), c KEYWORD, v INT)")
      .copy(primaryKey = List("a.b", "c"))
    inherited(source, "SELECT a.b, c, v FROM t") shouldBe List("a.b", "c")
    // the object carries it
    inherited(source, "SELECT a, c FROM t") shouldBe List("a.b", "c")
    inherited(source, "SELECT a.b AS b, c FROM t") shouldBe Nil
    inherited(source, "SELECT c, v FROM t") shouldBe Nil
  }

  it should "inherit no key from several indices, which may each hold it" in {
    val source = table(ddl(Seq("a", "b")))
    Seq("t, u", "t*", "t, u*").foreach { from =>
      Seq("SELECT a, b, v", "SELECT *").foreach { select =>
        withClue(s"[$select FROM $from] ")(inherited(source, s"$select FROM $from") shouldBe Nil)
      }
      // the rows of a GROUP BY are of all of them
      inherited(source, s"SELECT a, COUNT(*) AS n FROM $from GROUP BY a") shouldBe List("a")
      inherited(source, s"SELECT a, b, v, COUNT(*) AS n FROM $from GROUP BY a, b, v") shouldBe Nil
    }
  }

  it should "inherit no key from an UNNEST" in {
    val orders = table(
      "CREATE TABLE t (k KEYWORD, items ARRAY<STRUCT> FIELDS (sku KEYWORD), PRIMARY KEY (k))"
    )
    inherited(orders, "SELECT o.k FROM t AS o") shouldBe List("k")
    inherited(orders, "SELECT o.k, i.sku FROM t AS o JOIN UNNEST(o.items) AS i") shouldBe Nil
    // one row per matching element, whichever columns are selected
    inherited(
      orders,
      "SELECT o.k FROM t AS o JOIN UNNEST(o.items) AS i WHERE i.sku = 's1'"
    ) shouldBe Nil
  }
}
