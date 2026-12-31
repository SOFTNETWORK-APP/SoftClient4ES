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
import akka.stream.scaladsl.Sink
import app.softnetwork.elastic.client.result._
import app.softnetwork.elastic.client.spi.ElasticClientFactory
import app.softnetwork.elastic.scalatest.ElasticDockerTestKit
import app.softnetwork.persistence.generateUUID
import org.scalatest.flatspec.AnyFlatSpecLike
import org.scalatest.matchers.should.Matchers
import org.slf4j.{Logger, LoggerFactory}

import scala.concurrent.Await
import scala.concurrent.duration._
import scala.util.Try

/** `=`, `<>`, `IN`, `NOT IN` over a VARCHAR compare the whole value, as over a KEYWORD, whatever
  * the text field's mapping: the rows below are SQL's, written by hand -- or, for a value `_source`
  * does not hold and inside a nested object, 0.25.0's, by words, as each cell says.
  *
  * Before, a VARCHAR was compared word by word, HTTP 200: `= 'S1'` and `= 'Paris Nord'` answered no
  * row, `= 'nord'` answered `Paris Nord`, `<> 'Paris Nord'` every row that has a value -- and a
  * `DELETE` on that condition deleted `Paris Nord` too.
  */
trait TextEqualitySpec extends AnyFlatSpecLike with ElasticDockerTestKit with Matchers {

  lazy val log: Logger = LoggerFactory.getLogger(getClass.getName)

  implicit val system: ActorSystem = ActorSystem(generateUUID())

  lazy val client: ElasticClientApi = ElasticClientFactory.create(elasticConfig)

  // ---- fixtures ---------------------------------------------------------------------------------

  private val threeShards = """"number_of_shards": 3, "number_of_replicas": 0"""

  /** Over the 256 characters a dynamic mapping's `keyword` sub-field holds. */
  private val long: String = "z" * 300

  /** Row 8 is a list: `= v` is true where one of its values is `v`. */
  private val labels: Seq[(String, String)] = Seq(
    "1" -> """"S1"""",
    "2" -> """"Paris Nord"""",
    "3" -> """"alpha"""",
    "4" -> """""""",
    "5" -> "null",
    "6" -> """"nord"""",
    "7" -> s""""$long"""",
    "8" -> """["S1","x"]"""
  )

  private def documents(source: String => String): Seq[(String, String)] =
    labels.map { case (id, label) => id -> s"""{"id":"$id","tag":"t",${source(label)}}""" }

  private val flat: Seq[(String, String)] = documents(label => s""""label":$label""")

  private val plain = "txeq_plain"
  private val raw = "txeq_raw"
  private val dynamic = "txeq_dynamic"
  private val late = "txeq_late"
  private val obj = "txeq_obj"
  private val whole = "txeq_whole"

  /** Three mappings of `label`: text alone, text with a sub-field, keyword. */
  private val pa = "txeq_pa"
  private val pb = "txeq_pb"
  private val pc = "txeq_pc"

  private val english = "txeq_english"
  private val edge = "txeq_edge"

  /** `label` analyzed by the standard analyzer in one, by `edge` in the other. */
  private val ma = "txeq_ma"
  private val mb = "txeq_mb"

  private val written = "txeq_written"
  private val nested = "txeq_nested"
  private val source = "txeq_source"

  /** `everything` is filled by `copy_to`: no document holds it. */
  private val copied = "txeq_copied"
  private val excluded = "txeq_excluded"
  private val aliased = "txeq_aliased"
  private val sub = "txeq_sub"

  /** `label` indexed by `edge` and searched by another analyzer in one, unmapped in the other. */
  private val la = "txeq_la"
  private val lb = "txeq_lb"
  private val nestedLate = "txeq_nested_late"

  /** `price`: text in one, a number in the other. */
  private val na = "txeq_na"
  private val nb = "txeq_nb"

  /** `label`: KEYWORD in the index whose name sorts first, text in the other; then the copy. */
  private val k1 = "txeq_k1"
  private val k2 = "txeq_k2"
  private val grouped = "txeq_grouped"

  private lazy val indices: Seq[String] = Seq(
    plain,
    raw,
    dynamic,
    late,
    obj,
    whole,
    pa,
    pb,
    pc,
    english,
    edge,
    ma,
    mb,
    written,
    nested,
    source,
    copied,
    excluded,
    aliased,
    sub,
    la,
    lb,
    nestedLate,
    na,
    nb,
    k1,
    k2,
    grouped
  )

  private def run(sql: String): ElasticResult[QueryResult] =
    Await.result(client.run(sql), 60.seconds)

  private def ddl(sql: String): Unit =
    run(sql) match {
      case ElasticSuccess(_)     => ()
      case ElasticFailure(error) => fail(s"[$sql] failed: ${error.message}")
    }

  private def drop(index: String): Unit = {
    Try(run(s"DROP TABLE IF EXISTS $index"))
    Try(client.deleteIndex(index))
    ()
  }

  private def put(index: String, documents: Seq[(String, String)]): Unit = {
    documents.foreach { case (id, source) =>
      client.index(index, id, source) match {
        case ElasticSuccess(true) =>
        case other                => fail(s"indexing $id into $index: $other")
      }
    }
    client.refresh(index)
    ()
  }

  private def load(
    index: String,
    label: String,
    documents: Seq[(String, String)],
    settings: String = "",
    mapping: String = ""
  ): Unit = {
    val columns = s""""id": {"type": "keyword"}, "tag": {"type": "keyword"}, $label"""
    client
      .createIndex(
        index,
        settings = s"{$threeShards$settings}",
        mappings = Some(s"""{$mapping"properties": {$columns}}""")
      )
      .get shouldBe true
    put(index, documents)
  }

  private val withRaw: String =
    """"label": {"type": "text", "fields": {"raw": {"type": "keyword", "ignore_above": 256}}}"""

  private val byEdge: String =
    """"label": {"type": "text", "analyzer": "edge", "search_analyzer": "standard"}"""

  private val edgeSettings: String =
    """, "analysis": {
      |  "tokenizer": {"e": {"type": "edge_ngram", "min_gram": 1, "max_gram": 20,
      |    "token_chars": ["letter", "digit"]}},
      |  "analyzer": {"edge": {"type": "custom", "tokenizer": "e", "filter": ["lowercase"]}}}""".stripMargin

  /** Two text sub-fields: `content.keyword` holds the whole value, `content.english` its words. */
  private val withTexts: String =
    """"content": {"type": "text", "fields": {"english": {"type": "text", "analyzer": "english"},
      |  "keyword": {"type": "text", "analyzer": "keyword"}}}""".stripMargin

  private val contents: Seq[(String, String)] = Seq(
    "1" -> """"alpha"""",
    "2" -> """"Paris Nord"""",
    "3" -> """"nord"""",
    "4" -> """"The Running"""",
    "5" -> "null"
  ).map { case (id, content) => id -> s"""{"id":"$id","content":$content}""" }

  private def nestedProduct(fields: String): String =
    s""""items": {"type": "nested", "properties": {"product": {"type": "text"$fields}}}"""

  /** Values the analyzers cut, drop or keep apart, each on one row. */
  private val spellings: Seq[(String, String)] = Seq(
    "a" -> "Wi-Fi 6E",
    "b" -> "the",
    "c" -> "The",
    "d" -> "the cat",
    "e" -> "l'été",
    "f" -> "東京",
    "g" -> "😀",
    "h" -> "Paris  Nord",
    "i" -> "a.b@c.fr",
    "j" -> "--",
    "k" -> ""
  )

  private val spelled: Seq[(String, String)] =
    spellings.map { case (id, v) => id -> s"""{"id":"$id","label":"$v"}""" }

  override def beforeAll(): Unit = {
    super.beforeAll()
    indices.foreach(drop)
    load(plain, """"label": {"type": "text"}""", flat)
    load(raw, withRaw, flat)
    client.createIndex(dynamic, settings = s"{$threeShards}").get shouldBe true
    put(dynamic, flat)
    // the sub-field is added over rows it never holds, then one row is loaded again with it
    ddl(s"CREATE TABLE $late (id KEYWORD, tag KEYWORD, label VARCHAR, PRIMARY KEY (id))")
    put(late, flat)
    ddl(s"ALTER TABLE $late ALTER COLUMN label SET FIELD raw KEYWORD")
    put(late, flat.filter(d => Seq("2", "6").contains(d._1)))
    load(
      obj,
      """"obj": {"properties": {"label": {"type": "text"}}}""",
      documents(label => s""""obj":{"label":$label}""")
    )
    load(whole, """"label": {"type": "text", "analyzer": "keyword"}""", flat)
    load(pa, """"label": {"type": "text"}""", flat)
    load(pb, withRaw, flat)
    load(pc, """"label": {"type": "keyword"}""", flat)
    load(english, """"label": {"type": "text", "analyzer": "english"}""", spelled)
    load(edge, byEdge, spelled, edgeSettings)
    load(ma, """"label": {"type": "text"}""", spelled)
    load(mb, byEdge, spelled, edgeSettings)
    load(
      nested,
      """"items": {"type": "nested", "properties": {"product": {"type": "text"},
        | "title": {"type": "text", "fields": {"raw": {"type": "keyword"}}}}}""".stripMargin,
      Seq(
        "n1" -> """{"id":"n1","items":[{"product":"Paris Nord","title":"Paris Nord"}]}""",
        "n2" -> """{"id":"n2","items":[{"product":"alpha","title":"nord"},{"product":"x","title":"S1"}]}"""
      )
    )
    load(
      source,
      """"name": {"type": "keyword"}""",
      Seq("s1" -> """{"id":"s1","name":"S1"}""", "s2" -> """{"id":"s2","name":"Paris Nord"}""")
    )
    load(
      copied,
      """"title": {"type": "text", "copy_to": "everything"},
        | "kind": {"type": "keyword", "copy_to": "everything"},
        | "everything": {"type": "text"}""".stripMargin,
      Seq(
        "c1" -> """{"id":"c1","title":"alpha"}""",
        "c2" -> """{"id":"c2","title":"Paris Nord","kind":"alpha"}""",
        "c3" -> """{"id":"c3","title":"beta"}"""
      )
    )
    load(
      excluded,
      """"label": {"type": "text"}""",
      flat,
      mapping = """"_source": {"excludes": ["label"]}, """
    )
    load(
      aliased,
      """"label": {"type": "text"}, "other": {"type": "alias", "path": "label"}""",
      flat
    )
    load(sub, withTexts, contents)
    load(la, byEdge, flat, edgeSettings)
    load(lb, """"kind": {"type": "keyword"}""", Seq("b1" -> """{"id":"b1","tag":"t"}"""))
    // the sub-field is added over two rows it never holds
    load(
      nestedLate,
      nestedProduct(""),
      Seq(
        "n1" -> """{"id":"n1","items":[{"product":"alpha"}]}""",
        "n2" -> """{"id":"n2","items":[{"product":"beta"}]}"""
      )
    )
    val withField = nestedProduct(""", "fields": {"raw": {"type": "keyword"}}""")
    client.setMapping(nestedLate, s"""{"properties": {$withField}}""").get shouldBe true
    put(
      nestedLate,
      Seq(
        "n3" -> """{"id":"n3","items":[{"product":"alpha"}]}""",
        "n4" -> """{"id":"n4","items":[{"product":"alpha beta"}]}"""
      )
    )
    load(
      na,
      """"price": {"type": "text"}""",
      Seq("a1" -> """{"id":"a1","price":"5"}""", "a2" -> """{"id":"a2","price":"7"}""")
    )
    load(
      nb,
      """"price": {"type": "double"}""",
      Seq("b1" -> """{"id":"b1","price":5.0}""", "b2" -> """{"id":"b2","price":6.5}""")
    )
    def labelled(id: String, label: String): (String, String) =
      id -> s"""{"id":"$id","label":"$label"}"""
    load(
      k1,
      """"label": {"type": "keyword"}""",
      Seq(labelled("k1", "S1"), labelled("k2", "nord"), labelled("k3", "Paris Nord"))
    )
    load(
      k2,
      """"label": {"type": "text"}""",
      Seq(labelled("k4", "S1"), labelled("k5", "Paris Nord"), labelled("k6", "S1"))
    )
  }

  override def afterAll(): Unit = {
    indices.foreach(drop)
    super.afterAll()
  }

  // ---- reading ----------------------------------------------------------------------------------

  private def rowsOf(sql: String): Seq[Map[String, Any]] =
    run(sql) match {
      case ElasticSuccess(QueryRows(rows, _, _))        => rows.map(_.toMap)
      case ElasticSuccess(QueryStructured(response, _)) => response.results.map(_.toMap)
      case ElasticSuccess(QueryStream(stream, _, _)) =>
        Await.result(stream.map(_._1.toMap).runWith(Sink.seq), 60.seconds)
      case other => fail(s"[${sql.take(300)}] did not answer rows: $other")
    }

  private def text(v: Any): String = v match {
    case null                => "NULL"
    case Some(x)             => text(x)
    case n: java.lang.Number => n.longValue().toString
    case other               => other.toString
  }

  private def idsOf(table: String, where: String): Seq[String] =
    rowsOf(s"SELECT id FROM $table WHERE $where LIMIT 100").map(r => text(r("id"))).sorted

  /** Every (cell, found) that is not the expected one, all at once. */
  private def verify(cells: Seq[(String, () => Seq[String], Seq[String])]): Unit = {
    val failures = cells.flatMap { case (cell, found, expected) =>
      Try(found()).fold(
        t => Some(s"$cell: ${t.getMessage}"),
        ids => if (ids == expected) None else Some(s"$cell: $ids, expected $expected")
      )
    }
    withClue(failures.map(_.take(500)).mkString("\n", "\n", "\n"))(failures shouldBe empty)
    ()
  }

  // ---- cells ------------------------------------------------------------------------------------

  /** (condition, the ids SQL answers), `c` standing for the column. */
  private val conditions: Seq[(String, String)] = Seq(
    "c = 'S1'"                                -> "1 8",
    "c <> 'S1'"                               -> "2 3 4 6 7",
    "c = 'Paris Nord'"                        -> "2",
    "c <> 'Paris Nord'"                       -> "1 3 4 6 7 8",
    "c = 'nord'"                              -> "6",
    "c = 'paris nord'"                        -> "",
    "c = 'alpha'"                             -> "3",
    "c = ''"                                  -> "4",
    "c <> ''"                                 -> "1 2 3 6 7 8",
    s"c = '$long'"                            -> "7",
    s"c <> '$long'"                           -> "1 2 3 4 6 8",
    "c IN ('S1', 'alpha')"                    -> "1 3 8",
    "c NOT IN ('S1', 'alpha')"                -> "2 4 6 7",
    s"c IN ('nord', '', '$long')"             -> "4 6 7",
    "NOT c = 'S1'"                            -> "2 3 4 6 7",
    "c = 'S1' OR c = 'nord'"                  -> "1 6 8",
    "c <> 'S1' AND c <> 'nord' AND id <> '7'" -> "2 3 4",
    s"c IN (SELECT name FROM $source)"        -> "1 2 8"
  )

  private def cellsOver(
    table: String,
    column: String = "label",
    copies: Int = 1
  ): Seq[(String, () => Seq[String], Seq[String])] =
    conditions.map { case (condition, ids) =>
      val where = condition.replaceAll("\\bc\\b", column)
      val expected = ids.split(' ').toSeq.filter(_.nonEmpty).flatMap(Seq.fill(copies)(_))
      (s"$table: ${where.take(80)}", () => idsOf(table, where), expected)
    }

  "=, <>, IN and NOT IN over a VARCHAR" should "compare the whole value with no sub-field" in {
    verify(cellsOver(plain))
  }

  it should "do so with a KEYWORD sub-field" in {
    verify(cellsOver(raw))
  }

  it should "do so over a dynamic mapping" in {
    verify(cellsOver(dynamic))
  }

  it should "do so with a sub-field added after the rows were loaded" in {
    verify(cellsOver(late))
  }

  it should "do so inside an object" in {
    verify(cellsOver(obj, "obj.label"))
  }

  it should "do so over a text whose analyzer is keyword" in {
    // a term over the field, as before: its terms are the values
    verify(cellsOver(whole))
  }

  it should "do so over a pattern that maps it text, text with a sub-field and keyword" in {
    verify(cellsOver(s"$pa,$pb,$pc", copies = 3))
  }

  /** (where, the ids expected) over `table`. */
  private def cells(table: String)(
    expected: (String, String)*
  ): Seq[(String, () => Seq[String], Seq[String])] =
    expected.map { case (where, ids) =>
      (s"$table: $where", () => idsOf(table, where), ids.split(' ').toSeq.filter(_.nonEmpty))
    }

  it should "do so over a pattern one index of which has neither the column nor its analyzer" in {
    // a `match` naming that analyzer fails the shards of the index that does not define it
    verify(
      cells(s"$la,$lb")(
        "label = 'alpha' OR id = 'b1'" -> "3 b1",
        "label = 'S1'"                 -> "1 8",
        "label <> 'S1'"                -> "2 3 4 6 7",
        "label IN ('nord', 'alpha')"   -> "3 6"
      )
    )
  }

  it should "find a number by its value where the other index of a pattern maps a text" in {
    verify(
      cells(s"$na,$nb")(
        "price = '5'"  -> "a1 b1",
        "price <> '5'" -> "a2 b2"
      )
    )
  }

  it should "do so over a text sub-field, whose value is its parent's" in {
    verify(
      cells(sub)(
        "content.english = 'alpha'"                       -> "1",
        "content.english <> 'alpha'"                      -> "2 3 4",
        "content.english = 'Paris Nord'"                  -> "2",
        "content.english = 'nord'"                        -> "3",
        "content.english = 'The Running'"                 -> "4",
        "content.english NOT IN ('alpha', 'The Running')" -> "2 3",
        "content.keyword = 'Paris Nord'"                  -> "2",
        "content.keyword <> 'Paris Nord'"                 -> "1 3 4"
      )
    )
  }

  "A VARCHAR _source does not hold" should "be compared by its words, as in 0.25.0" in {
    verify(
      cells(copied)(
        "everything = 'alpha'"            -> "c1 c2",
        "everything <> 'alpha'"           -> "c3",
        "everything IN ('alpha', 'beta')" -> "c1 c2 c3",
        // the source of the copy holds its own value
        "title = 'Paris Nord'" -> "c2"
      ) ++
      cells(excluded)(
        "label = 'alpha'"     -> "3",
        "label <> 'alpha'"    -> "1 2 4 6 7 8",
        "label = 'x'"         -> "8",
        "label IN ('alpha')"  -> "3",
        "NOT label = 'alpha'" -> "1 2 4 6 7 8"
      ) ++
      cells(aliased)(
        "other = 'alpha'"  -> "3",
        "other <> 'alpha'" -> "1 2 4 6 7 8"
      )
    )
  }

  "=, <>, IN and NOT IN over a VARCHAR, any analyzer," should "find each value" in {
    // over `edge`, whose rows are searched with another analyzer, the index's own must be sent: the
    // emoji has no word there, and one for the standard analyzer
    def spelledIn(table: String, copies: Int) =
      spellings.map { case (id, v) =>
        val where = s"label = '${v.replace("'", "''")}'"
        (s"$table: $where", () => idsOf(table, where), Seq.fill(copies)(id))
      }
    verify(spelledIn(english, 1) ++ spelledIn(edge, 1) ++ spelledIn(s"$ma,$mb", 2))
  }

  it should "count, group, limit and take a long list" in {
    val many = (1 to 1200).map(i => s"'v$i'").mkString(", ")
    def one(sql: String): Seq[String] =
      rowsOf(sql).map(r => r.toSeq.sortBy(_._1).map(c => text(c._2)).mkString("=")).sorted
    verify(
      Seq(plain, raw).flatMap { t =>
        Seq[(String, () => Seq[String], Seq[String])](
          (
            s"$t: COUNT",
            () => one(s"SELECT COUNT(*) AS n FROM $t WHERE label <> 'S1'"),
            Seq("5")
          ),
          (
            s"$t: GROUP BY",
            () => one(s"SELECT id AS a, COUNT(*) AS n FROM $t WHERE label = 'S1' GROUP BY id"),
            Seq("1=1", "8=1")
          ),
          (
            s"$t: LIMIT 1",
            () => Seq(rowsOf(s"SELECT id FROM $t WHERE label = 'S1' LIMIT 1").size.toString),
            Seq("1")
          ),
          (s"$t: 1,201 literals", () => idsOf(t, s"label IN ($many, 'S1')"), Seq("1", "8")),
          (
            s"$t: NOT IN 1,201 literals",
            () => idsOf(t, s"label NOT IN ($many, 'S1')"),
            Seq("2", "3", "4", "6", "7")
          )
        )
      }
    )
  }

  private def reload(label: String): Unit = {
    drop(written)
    load(written, label, flat)
  }

  private def left(where: String = ""): Seq[String] = {
    client.refresh(written)
    rowsOf(s"SELECT id FROM $written $where LIMIT 100").map(r => text(r("id"))).sorted
  }

  "A DELETE WHERE c <> v over a VARCHAR" should "keep the rows that hold v, and the NULLs" in {
    Seq(""""label": {"type": "text"}""", withRaw).foreach { label =>
      withClue(label) {
        reload(label)
        run(s"DELETE FROM $written WHERE label <> 'Paris Nord'") match {
          case ElasticSuccess(result: DmlResult) => result.deleted shouldBe 6L
          case other                             => fail(s"deleted: $other")
        }
        left() shouldBe Seq("2", "5")
      }
    }
  }

  it should "keep the row that holds v in a text sub-field" in {
    drop(written)
    load(written, withTexts, contents)
    run(s"DELETE FROM $written WHERE content.english <> 'alpha'") match {
      case ElasticSuccess(result: DmlResult) => result.deleted shouldBe 3L
      case other                             => fail(s"deleted: $other")
    }
    left() shouldBe Seq("1", "5")
  }

  "A table created from a pattern mapping a column keyword, then text" should "map it keyword, and group and sort by it" in {
    // the WHERE compares the whole value in both indices; the copy is the first index's KEYWORD
    ddl(s"CREATE TABLE $grouped AS SELECT id, label FROM txeq_k* WHERE label <> 'nord'")
    client.refresh(grouped)
    client.getMapping(grouped) match {
      case ElasticSuccess(mapping) => mapping should not include "merged_members"
      case ElasticFailure(error)   => fail(s"mapping of $grouped: ${error.message}")
    }
    rowsOf(s"SELECT label AS l, COUNT(*) AS n FROM $grouped GROUP BY label")
      .map(r => text(r("l")) -> text(r("n")))
      .toMap shouldBe Map("S1" -> "3", "Paris Nord" -> "2")
    rowsOf(s"SELECT label FROM $grouped ORDER BY label LIMIT 10").map(r =>
      text(r("label"))
    ) shouldBe
    Seq("Paris Nord", "Paris Nord", "S1", "S1", "S1")
  }

  "An UPDATE WHERE over a VARCHAR" should "write the rows whose whole value matches" in {
    Seq(""""label": {"type": "text"}""", withRaw).foreach { label =>
      withClue(label) {
        reload(label)
        run(s"UPDATE $written SET tag = 'u' WHERE label IN ('S1', 'nord')") match {
          case ElasticSuccess(result: DmlResult) => result.updated shouldBe 3L
          case other                             => fail(s"updated: $other")
        }
        left("WHERE tag = 'u'") shouldBe Seq("1", "6", "8")
      }
    }
  }

  "A VARCHAR inside a nested object" should "be compared in its sub-field, else by its words" in {
    verify(
      cells(nested)(
        "items.title = 'Paris Nord'"          -> "n1",
        "items.title = 'nord'"                -> "n2",
        "items.title IN ('S1', 'Paris Nord')" -> "n1 n2",
        // no sub-field: 0.25.0's rows, never a refusal; no word is `Paris Nord`
        "items.product = 'alpha'"       -> "n2",
        "items.product = 'Paris Nord'"  -> "",
        "items.product <> 'Paris Nord'" -> "n1 n2",
        "items.product <> ''"           -> "n1 n2"
      ) ++
      // n1 and n2 were loaded before the sub-field was added: their words answer
      cells(nestedLate)(
        "items.product = 'alpha'"      -> "n1 n3",
        "items.product <> 'alpha'"     -> "n2 n4",
        "items.product = 'alpha beta'" -> "n4"
      )
    )
  }
}
