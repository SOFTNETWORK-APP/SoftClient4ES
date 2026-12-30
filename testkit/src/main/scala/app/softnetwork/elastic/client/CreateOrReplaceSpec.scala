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
import app.softnetwork.elastic.sql.schema.TableAlias
import app.softnetwork.persistence.generateUUID
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.{MissingNode, ObjectNode}
import com.sun.net.httpserver.{HttpExchange, HttpHandler, HttpServer}
import com.typesafe.config.ConfigFactory
import org.apache.http.util.EntityUtils
import org.elasticsearch.client.{Request, ResponseException}
import org.scalatest.flatspec.AnyFlatSpecLike
import org.scalatest.matchers.should.Matchers
import org.slf4j.{Logger, LoggerFactory}

import java.net.InetSocketAddress
import java.util.concurrent.{ConcurrentLinkedQueue, Executors}
import java.util.concurrent.atomic.AtomicBoolean
import scala.collection.immutable.ListMap
import scala.concurrent.duration._
import scala.concurrent.{Await, Future}
import scala.jdk.CollectionConverters._
import scala.util.Try

/** `CREATE OR REPLACE TABLE` on a real index: a statement that fails, whenever it fails, leaves the
  * table it would replace as it was; one that succeeds puts a plain, writable, complete index in
  * its place.
  *
  * The expected rows are SQL's, written by hand; `t` holds the row `t1` before each refusal. What
  * is read raw (`GET`, `_count`) says what Elasticsearch holds, whatever the client remembers.
  */
trait CreateOrReplaceSpec extends AnyFlatSpecLike with ElasticDockerTestKit with Matchers {

  lazy val log: Logger = LoggerFactory.getLogger(getClass.getName)

  implicit val system: ActorSystem = ActorSystem(generateUUID())

  lazy val client: ElasticClientApi = ElasticClientFactory.create(elasticConfig)

  private val json = new ObjectMapper()

  private lazy val es6: Boolean = ElasticsearchVersion.isEs6(elasticVersion)

  /** An index can be cloned: a table is replaced without copying its rows. */
  private lazy val clones: Boolean = ElasticsearchVersion.isAtLeast(elasticVersion, 7, 4)

  // ---- requests ---------------------------------------------------------------------------------

  private def run(sql: String): ElasticResult[QueryResult] =
    Await.result(client.run(sql), 180.seconds)

  private def ok(sql: String): QueryResult =
    run(sql) match {
      case ElasticSuccess(result) => result
      case ElasticFailure(error)  => fail(s"[$sql] failed: ${error.message}")
    }

  private def refusal(sql: String): ElasticError =
    run(sql) match {
      case ElasticFailure(error) => error
      case ElasticSuccess(other) => fail(s"[$sql] expected a refusal, got $other")
    }

  /** A request as it is, its status and its body. */
  private def raw(method: String, path: String, body: String = ""): (Int, JsonNode) = {
    val request = new Request(method, path)
    if (body.nonEmpty) request.setJsonEntity(body)
    val response =
      try restClient.performRequest(request)
      catch { case e: ResponseException => e.getResponse }
    val text = Option(response.getEntity).map(e => EntityUtils.toString(e)).getOrElse("")
    val node: JsonNode = Try(json.readTree(text)).toOption
      .flatMap(Option(_))
      .getOrElse(MissingNode.getInstance())
    (response.getStatusLine.getStatusCode, node)
  }

  private def put(index: String, documents: Iterable[(String, String)]): Unit =
    documents.grouped(20000).foreach { some =>
      val body = some.map { case (id, source) =>
        s"""{"index":{"_id":"$id"}}\n$source\n"""
      }.mkString
      val (status, answer) =
        raw("POST", s"/$index${if (es6) "/_doc" else ""}/_bulk?refresh=true", body)
      withClue(s"loading $index: ") {
        status shouldBe 200
        answer.path("errors").asBoolean(true) shouldBe false
      }
    }

  private def create(index: String, properties: String, aliases: String = "{}"): Unit = {
    val mapping = s"""{"properties":{$properties}}"""
    val (status, answer) = raw(
      "PUT",
      s"/$index",
      s"""{"settings":{"number_of_shards":1,"number_of_replicas":0},"aliases":$aliases,
         |"mappings":${if (es6) s"""{"_doc":$mapping}""" else mapping}}""".stripMargin
    )
    withClue(s"creating $index: $answer ") { status shouldBe 200 }
    client.invalidateSchema(index)
  }

  private def drop(index: String): Unit = {
    raw("DELETE", s"/$index")
    client.invalidateSchema(index)
  }

  // ---- reading ----------------------------------------------------------------------------------

  private def rowsOf(sql: String): Seq[Map[String, Any]] =
    ok(sql) match {
      case QueryRows(rows, _, _)        => rows.map(_.toMap)
      case QueryStructured(response, _) => response.results.map(_.toMap)
      case QueryStream(stream, _, _) =>
        Await.result(stream.map(_._1.toMap).runWith(Sink.seq), 180.seconds)
      case other => fail(s"[$sql] did not answer rows: $other")
    }

  private def text(v: Any): String = v match {
    case null    => "NULL"
    case None    => "NULL"
    case Some(x) => text(x)
    case n: java.lang.Number =>
      java.math.BigDecimal.valueOf(n.doubleValue()).stripTrailingZeros.toPlainString
    case other => other.toString
  }

  /** The rows of `sql`, each as the text of its `columns`, sorted. */
  private def cells(sql: String, columns: String*): Seq[Seq[String]] =
    rowsOf(sql).map(r => columns.map(c => text(r.getOrElse(c, null)))).sortBy(_.mkString("|"))

  private def count(index: String): Long = {
    raw("POST", s"/$index/_refresh")
    raw("GET", s"/$index/_count")._2.path("count").asLong(-1L)
  }

  private def settingsOf(index: String): JsonNode =
    raw("GET", s"/$index/_settings")._2.path(index).path("settings").path("index")

  private def uuidOf(index: String): String = settingsOf(index).path("uuid").asText()

  private def keys(answer: JsonNode): Seq[String] =
    answer.properties().asScala.map(_.getKey).toList

  /** What tells the rows `actual` from `expected`, `none` when they are the same. A failure's
    * message goes from the forked test JVM to sbt whole: thousands of rows in it hang the run.
    */
  private def differences(actual: Seq[Seq[String]], expected: Seq[Seq[String]]): String = {
    def some(rows: Seq[Seq[String]]): String =
      s"${rows.size} (${rows.take(3).map(_.mkString("|")).mkString(", ")})"
    val missing = expected.diff(actual)
    val unexpected = actual.diff(expected)
    if (missing.isEmpty && unexpected.isEmpty) "none"
    else
      s"${actual.size} rows for ${expected.size}, missing ${some(missing)}, unexpected ${some(unexpected)}"
  }

  /** Every document of `index`, its `_id` then its `id` and `n`, page by page: a SELECT answers at
    * most 10,000 rows without a licence.
    */
  private def documentsOf(index: String): Seq[Seq[String]] = {
    raw("POST", s"/$index/_refresh")
    Iterator
      .iterate((Seq.empty[Seq[String]], Option("-1"))) { case (_, after) =>
        val hits = raw(
          "POST",
          s"/$index/_search",
          s"""{"size":5000,"sort":[{"n":"asc"}],"search_after":[${after.getOrElse("")}]}"""
        )._2.path("hits").path("hits").elements().asScala.toList
        val page = hits.map { hit =>
          val source = hit.path("_source")
          Seq(hit.path("_id").asText(), source.path("id").asText(), source.path("n").asText())
        }
        (page, page.lastOption.map(_.last))
      }
      .drop(1)
      .takeWhile(_._1.nonEmpty)
      .flatMap(_._1)
      .toList
  }

  /** Every temporary index and pipeline, hidden ones included. */
  private def leftovers(): Seq[String] =
    (keys(raw("GET", "/_all/_settings?expand_wildcards=all")._2) ++
      keys(raw("GET", "/_ingest/pipeline")._2))
      .filter(name => Seq("~tmp~", "_tmp_").exists(name.contains(_)) || name.startsWith("tmp"))

  // ---- the table a refusal leaves as it was -----------------------------------------------------

  private val t = "cort_t"

  private val pipeline = s"/_ingest/pipeline/${t}_ddl_default_pipeline"

  private def failures(cells: Seq[(String, () => Unit)]): Unit = {
    val failed = cells.flatMap { case (label, cell) =>
      Try(cell()).failed.toOption.map(e => s"$label: ${e.getMessage}")
    }
    withClue(failed.mkString("\n", "\n", "\n")) { failed shouldBe empty }
    ()
  }

  /** `t`, holding `t1`: `sql`, which replaces it, is refused, and `t` is as it was: its row, the
    * same index (its uuid), its pipeline, and nothing left beside it.
    */
  private def refusedWithoutLoss(sql: String): ElasticError = {
    drop(t)
    ok(s"CREATE TABLE $t (id KEYWORD, v INT, PRIMARY KEY (id))")
    put(t, Seq("t1" -> """{"id":"t1","v":1}"""))
    val uuid = uuidOf(t)
    val before = raw("GET", pipeline)._2
    val error = refusal(sql)
    withClue(s"[$sql] refused by ${error.message}, then: ") {
      cells(s"SELECT id, v FROM $t", "id", "v") shouldBe Seq(Seq("t1", "1"))
      uuidOf(t) shouldBe uuid
      raw("GET", pipeline)._2 shouldBe before
      leftovers() shouldBe empty
      error.message should endWith(s"Index '$t' is unchanged.")
    }
    error
  }

  // ---- fixtures ---------------------------------------------------------------------------------

  private val ya = "cort_ya"
  private val yb = "cort_yb"
  private val ia = "cort_ia"
  private val ib = "cort_ib"
  private val na = "cort_na"
  private val nb = "cort_nb"
  private val big = "cort_big"
  private val many = 12000

  private lazy val indices: Seq[String] = Seq(
    t,
    ya,
    yb,
    ia,
    ib,
    na,
    nb,
    big,
    "cort_bigt",
    "cort_plain",
    "cort_self",
    "cort_sales",
    "cort_sales_1",
    "cort_sales_2",
    "cort_logs_0",
    "cort_logs_1",
    "cort_a",
    "cort_a2",
    "cort_ctl",
    "cort_dates",
    "cort_read",
    "cort_tpl_t",
    "cort_ok",
    "cort_star",
    "cort_und",
    "cort_w",
    "cort_set",
    "cort_pipe",
    "cort_exact",
    "cort_alt",
    "cort_lost",
    "cort_lost_1",
    "cort_lost_2"
  )

  override def beforeAll(): Unit = {
    super.beforeAll()
    indices.foreach(drop)
    val idK = """"id":{"type":"keyword"}"""
    create(ya, s"""$idK,"v":{"type":"boolean"}""")
    put(ya, Seq("ya1" -> """{"id":"ya1","v":true}"""))
    create(yb, s"""$idK,"v":{"type":"integer"}""")
    put(yb, Seq("yb1" -> """{"id":"yb1","v":3}"""))
    create(ia, s"""$idK,"v":{"type":"integer"}""")
    put(ia, Seq("ia1" -> """{"id":"ia1","v":1}"""))
    create(ib, s"""$idK,"v":{"type":"keyword"}""")
    put(ib, Seq("ib1" -> """{"id":"ib1","v":"abc"}"""))
    create(na, s"""$idK,"n":{"type":"integer"}""")
    put(na, Seq("na1" -> """{"id":"na1","n":1}"""))
    create(nb, s"""$idK,"n":{"type":"integer"},"d":{"type":"date"}""")
    put(nb, Seq("nb1" -> """{"id":"nb1","n":1,"d":"2026-01-01"}"""))
    ok(
      s"CREATE TABLE $big (id KEYWORD, n INT, PRIMARY KEY (id)) " +
      "OPTIONS (settings = (number_of_shards = 1, number_of_replicas = 0, refresh_interval = '3s'))"
    )
    put(big, (1 to many).map(i => s"k$i" -> s"""{"id":"k$i","n":$i}"""))
    client.addAlias(TableAlias(big, s"${big}_all")).get shouldBe true
    client
      .addAlias(
        TableAlias(
          big,
          s"${big}_first",
          filter = ListMap[String, Any]("term" -> ListMap("n" -> ListMap("value" -> 1)))
        )
      )
      .get shouldBe true
    client.invalidateSchema(big)
  }

  override def afterAll(): Unit = {
    indices.foreach(drop)
    super.afterAll()
  }

  // ---- a refusal leaves the table as it was -----------------------------------------------------

  "A CREATE OR REPLACE TABLE ... AS SELECT Elasticsearch fails" should "leave the table as it was (I1)" in {
    failures(
      Seq(
        s"SELECT id, v + 1 AS x FROM $yb,$ya",
        "SELECT id, v + 1 AS x FROM cort_y*"
      ).map(select =>
        select -> { () =>
          refusedWithoutLoss(s"CREATE OR REPLACE TABLE $t AS $select")
          ()
        }
      )
    )
  }

  it should "leave the table as it was when a row is refused (I2)" in {
    // the table takes its columns from the first index: `v` an integer
    val error = refusedWithoutLoss(s"CREATE OR REPLACE TABLE $t AS SELECT id, v FROM $ia,$ib")
    error.statusCode shouldBe Some(400)
    error.message should startWith(
      s"CREATE OR REPLACE TABLE $t AS SELECT: Elasticsearch refused 1 of 2 rows (first: "
    )
  }

  it should "leave the table as it was when a WHERE subquery is refused (I3)" in {
    val error = refusedWithoutLoss(
      s"CREATE OR REPLACE TABLE $t AS SELECT id, n FROM $na WHERE n IN (SELECT n FROM $nb WHERE d + d > 0)"
    )
    error.statusCode shouldBe Some(400)
  }

  "A CREATE OR REPLACE TABLE whose definition Elasticsearch refuses" should "leave the table as it was (I4)" in {
    failures(
      Seq(
        s"CREATE OR REPLACE TABLE $t (id KEYWORD, w TEXT OPTIONS (analyzer = 'cort_nope'), PRIMARY KEY (id, w))",
        s"CREATE OR REPLACE TABLE $t (id KEYWORD, w INT, PRIMARY KEY (id, w)) OPTIONS (settings = (cort_nope = 'x'))"
      ).map(sql =>
        sql -> { () =>
          refusedWithoutLoss(sql).message should include("cort_nope")
          ()
        }
      )
    )
  }

  "A CREATE OR REPLACE TABLE one of whose aliases is refused" should "leave the table as it was" in {
    create(
      "cort_w",
      """"id":{"type":"keyword"}""",
      """{"cort_wa":{"is_write_index":true}}"""
    )
    put("cort_w", Seq("w1" -> """{"id":"w1"}"""))
    def aliased(alias: String) =
      s"CREATE OR REPLACE TABLE $t (id KEYWORD, d TIMESTAMP, PRIMARY KEY (id)) " +
      s"OPTIONS (aliases = ($alias))"
    failures(
      Seq(
        // a name core refuses, one Elasticsearch does, a filter it does
        aliased("Recent = (routing = 'r')")                                 -> "lowercase",
        aliased(s"$ia = (routing = 'r')")                                   -> ia,
        aliased("cort_f = (filter = (range = (d = (gte = 'not a date'))))") -> "cort_f",
        // the table would inherit the write alias of its source
        s"CREATE OR REPLACE TABLE $t AS SELECT id FROM cort_w" ->
        "'cort_w' is the write index of alias 'cort_wa'"
      ).map { case (sql, reason) =>
        sql -> { () =>
          val error = refusedWithoutLoss(sql)
          error.message should include(reason)
          error.statusCode shouldBe Some(400)
          ()
        }
      }
    )
  }

  "A definition Elasticsearch accepts" should "replace the table" in {
    ok("CREATE TABLE cort_ok (id KEYWORD, v INT, PRIMARY KEY (id))")
    put("cort_ok", Seq("o1" -> """{"id":"o1","v":1}"""))
    ok("CREATE OR REPLACE TABLE cort_ok (id KEYWORD, w INT, PRIMARY KEY (id))") shouldBe
    DdlResult(true)
    count("cort_ok") shouldBe 0L
    leftovers() shouldBe empty
    ok("INSERT INTO cort_ok (id, w) VALUES ('o2', 2)")
    count("cort_ok") shouldBe 1L
    cells("SELECT id, w FROM cort_ok", "id", "w") shouldBe Seq(Seq("o2", "2"))
  }

  // ---- a statement that reads the table it replaces ---------------------------------------------

  "A CREATE OR REPLACE TABLE ... AS SELECT from the table it replaces" should "store its rows transformed (I5)" in {
    ok("CREATE TABLE cort_self (id INT, v INT, PRIMARY KEY (id))")
    ok("INSERT INTO cort_self (id, v) VALUES (1, 1), (2, 2)")
    count("cort_self") shouldBe 2L
    val read = "SELECT id, v FROM cort_self"
    // twice: the second one replaces a table that was itself put in place
    Seq(Seq(Seq("1", "2"), Seq("2", "3")), Seq(Seq("1", "3"), Seq("2", "4"))).foreach { expected =>
      ok("CREATE OR REPLACE TABLE cort_self AS SELECT id, v + 1 AS v FROM cort_self") shouldBe
      DmlResult(inserted = 2L)
      cells(read, "id", "v") shouldBe expected
    }
    // read by a WHERE subquery
    ok(
      "CREATE OR REPLACE TABLE cort_self AS SELECT id, v FROM cort_self " +
      "WHERE v IN (SELECT v FROM cort_self WHERE v > 3)"
    ) shouldBe DmlResult(inserted = 1L)
    cells(read, "id", "v") shouldBe Seq(Seq("2", "4"))
    leftovers() shouldBe empty
  }

  "A CREATE OR REPLACE TABLE ... AS SELECT from a pattern" should "never read the rows it writes (I6)" in {
    val idK = """"id":{"type":"keyword"}"""
    def table(index: String, id: String): Unit = {
      create(index, idK)
      put(index, Seq(id -> s"""{"id":"$id"}"""))
    }
    table("cort_sales", "s0")
    table("cort_sales_1", "s1")
    table("cort_sales_2", "s2")
    table("cort_logs_0", "l0")
    table("cort_logs_1", "l1")
    Seq(
      ("cort_sales", "cort_sales_*", Seq(Seq("s1"), Seq("s2"))),
      // the pattern reads the table replaced, too
      ("cort_logs_1", "cort_logs_*", Seq(Seq("l0"), Seq("l1"))),
      // and the name a temporary index is given by default
      ("cort_sales", "cort_sales*", Seq(Seq("s1"), Seq("s1"), Seq("s2"), Seq("s2")))
    ).foreach { case (target, pattern, expected) =>
      withClue(s"$target from $pattern: ") {
        cells(s"SELECT id FROM $pattern", "id") shouldBe expected
        ok(s"CREATE OR REPLACE TABLE $target AS SELECT id FROM $pattern") shouldBe
        DmlResult(inserted = expected.size.toLong)
        cells(s"SELECT id FROM $target", "id") shouldBe expected
        leftovers() shouldBe empty
      }
    }
  }

  // ---- what takes the table's place -------------------------------------------------------------

  /** The settings an index declares: not what Elasticsearch generates, nor the default a clone
    * writes out (`routing_partition_size`). Its pipeline, named from the index, reads `<index>_…`.
    */
  private def declared(index: String): JsonNode = {
    val settings = json.readTree(client.loadSettings(index).get).asInstanceOf[ObjectNode]
    Seq("uuid", "creation_date", "provided_name", "version", "routing_partition_size")
      .foreach(key => settings.remove(key))
    Option(settings.path("default_pipeline").textValue())
      .filter(_.startsWith(s"${index}_"))
      .foreach(name => settings.put("default_pipeline", s"<index>${name.stripPrefix(index)}"))
    settings
  }

  "The table put in place" should "be complete, concrete, writable and visible (I7, I9)" in {
    val target = "cort_bigt"
    create(target, """"id":{"type":"keyword"}""")
    put(target, (1 to 3).map(i => s"old$i" -> s"""{"id":"old$i"}"""))

    // a reader counting its rows meanwhile
    val stop = new AtomicBoolean(false)
    val seen = new ConcurrentLinkedQueue[(Long, Option[Long])]()
    val reader = Future {
      while (!stop.get()) {
        val (status, answer) = raw("GET", s"/$target/_count")
        val shards = answer.path("_shards")
        val answered =
          if (
            status == 200 && shards.path("failed").asInt(1) == 0 &&
            shards.path("successful").asInt(0) > 0
          ) Some(answer.path("count").asLong())
          else None
        seen.add(System.currentTimeMillis() -> answered)
      }
    }(system.dispatcher)
    Thread.sleep(200)
    ok(s"CREATE OR REPLACE TABLE $target AS SELECT id, n FROM $big") shouldBe
    DmlResult(inserted = many.toLong)
    Thread.sleep(200)
    stop.set(true)
    Await.result(reader, 60.seconds)

    val answers = seen.asScala.toList
    withClue(s"what a reader saw: ${answers.map(_._2).distinct}: ") {
      answers.head._2 shouldBe Some(3L)
      answers.last._2 shouldBe Some(many.toLong)
      // the old rows, the new rows, or nothing at all; where the rows must be copied to the new
      // table, it is filled under the reader's eyes
      if (clones)
        answers.map(_._2).toSet.diff(Set(Some(3L), Some(many.toLong), None)) shouldBe empty
    }
    val without = answers.dropWhile(_._2.contains(3L)).takeWhile(!_._2.contains(many.toLong))
    info(
      s"between the old rows and the new ones: ${without.lastOption.map(_._1 - without.head._1).getOrElse(0L)} ms"
    )

    count(target) shouldBe many.toLong
    differences(
      documentsOf(target),
      (1 to many).map(i => Seq(s"k$i", s"k$i", s"$i"))
    ) shouldBe "none"
    withClue("a concrete index, no alias: ") {
      keys(raw("GET", s"/$target")._2) shouldBe Seq(target)
    }
    withClue("a pattern reads it: ") {
      keys(raw("GET", s"/${target.dropRight(1)}*/_settings")._2) should contain(target)
    }
    withClue("its aliases, their filters included: ") {
      def aliases(index: String) = raw("GET", s"/$index/_alias")._2.path(index).path("aliases")
      aliases(target) shouldBe aliases(big)
      aliases(target).properties().size() shouldBe 2
    }
    leftovers() shouldBe empty

    // the same definition as a table created by the same SELECT
    ok(s"CREATE TABLE cort_plain AS SELECT id, n FROM $big WHERE n <= 1")
    client.invalidateSchema(target)
    declared(target) shouldBe declared("cort_plain")
    declared(target).path("refresh_interval").asText() shouldBe "3s"
    raw("GET", s"/$target/_mapping")._2.path(target) shouldBe
    raw("GET", "/cort_plain/_mapping")._2.path("cort_plain")

    // its pipeline is its own: the key gives the document its id
    ok(s"INSERT INTO $target (id, n) VALUES ('new', 0)")
    count(target) shouldBe many + 1L
    raw("GET", s"/$target/_doc/new")._1 shouldBe 200
  }

  it should "be altered, copied and described as any other (I8)" in {
    create("cort_dates", """"id":{"type":"keyword"},"d":{"type":"date"}""")
    put(
      "cort_dates",
      Seq("d1" -> """{"id":"d1","d":"2026-01-01"}""", "d2" -> """{"id":"d2","d":"2026-02-01"}""")
    )
    create("cort_a", """"id":{"type":"keyword"}""")
    ok("CREATE OR REPLACE TABLE cort_a AS SELECT id, d FROM cort_dates") shouldBe
    DmlResult(inserted = 2L)
    client.invalidateSchema("cort_a")
    val ids = Seq(Seq("d1"), Seq("d2"))

    ok("SHOW CREATE TABLE cort_a") match {
      case SQLResult(sql) =>
        Seq("resize", "hidden", "blocks", "initial_recovery").filter(sql.contains(_)) shouldBe empty
      case other => fail(s"SHOW CREATE TABLE: $other")
    }
    rowsOf("DESCRIBE TABLE cort_a").size shouldBe 2

    // copied: the settings of the copy are the table's
    ok("CREATE TABLE cort_a2 AS SELECT id, d FROM cort_a") shouldBe DmlResult(inserted = 2L)
    cells("SELECT id FROM cort_a2", "id") shouldBe ids

    // altered by a reindex (its index is created again with its settings), as a table that was
    // never replaced
    ok("CREATE TABLE cort_ctl AS SELECT id, d FROM cort_dates")
    Seq("cort_ctl", "cort_a").foreach { table =>
      ok(
        s"ALTER TABLE $table ALTER COLUMN d SET OPTIONS (format = 'date_optional_time||epoch_millis')"
      ) shouldBe DdlResult(true)
      count(table) shouldBe 2L
      cells(s"SELECT id FROM $table", "id") shouldBe ids
    }
    leftovers() shouldBe empty

    // a setting, by either of its names, then a column (a reindex): both stay
    drop("cort_ctl")
    ok("CREATE TABLE cort_ctl AS SELECT id, d FROM cort_dates")
    ok("CREATE OR REPLACE TABLE cort_a AS SELECT id, d FROM cort_dates")
    Seq("cort_ctl", "cort_a").foreach { table =>
      withClue(s"$table: ") {
        val uuid = uuidOf(table)
        ok(s"ALTER TABLE $table SET SETTING index.refresh_interval = '7s'") shouldBe DdlResult(true)
        settingsOf(table).path("refresh_interval").asText() shouldBe "7s"
        withClue("in place: ") { uuidOf(table) shouldBe uuid }
        ok(s"ALTER TABLE $table SET SETTING refresh_interval = '8s'") shouldBe DdlResult(true)
        ok(s"ALTER TABLE $table ADD COLUMN w INT") shouldBe DdlResult(true)
        count(table) shouldBe 2L
        settingsOf(table).path("refresh_interval").asText() shouldBe "8s"
        ok(s"SHOW CREATE TABLE $table") match {
          case SQLResult(sql) =>
            sql should include("refresh_interval")
            sql should not include "index ="
          case other => fail(s"SHOW CREATE TABLE: $other")
        }
        ok(s"ALTER TABLE $table DROP SETTING index.refresh_interval") shouldBe DdlResult(true)
        settingsOf(table).path("refresh_interval").asText("") should (be("") or be("null"))
      }
    }
    drop("cort_ctl")
    ok(
      "CREATE TABLE cort_ctl (id KEYWORD, PRIMARY KEY (id)) " +
      "OPTIONS (settings = (index.refresh_interval = '9s'))"
    ) shouldBe DdlResult(true)
    settingsOf("cort_ctl").path("refresh_interval").asText() shouldBe "9s"
  }

  "An ALTER TABLE that changes a setting and a column" should "apply both" in {
    ok(s"CREATE TABLE cort_set AS SELECT id, v FROM $ia") shouldBe DmlResult(inserted = 1L)
    def columns: Seq[String] = {
      val mappings = raw("GET", "/cort_set/_mapping")._2.path("cort_set").path("mappings")
      keys((if (es6) mappings.path("_doc") else mappings).path("properties")).sorted
    }
    def codec: String = settingsOf("cort_set").path("codec").asText("")
    val shards = settingsOf("cort_set").path("number_of_shards").asText()
    def kept(): Unit = {
      count("cort_set") shouldBe 1L
      cells("SELECT id, v FROM cort_set", "id", "v") shouldBe Seq(Seq("ia1", "1"))
      settingsOf("cort_set").path("number_of_shards").asText() shouldBe shards
      leftovers() shouldBe empty
      ()
    }

    // a default is a pipeline, attached once the rows are copied
    ok(
      "ALTER TABLE cort_set (ADD COLUMN w INT DEFAULT 7, " +
      "SET SETTING index.codec = 'best_compression', SET SETTING index.refresh_interval = '7s')"
    ) shouldBe DdlResult(true)
    columns shouldBe Seq("id", "v", "w")
    codec shouldBe "best_compression"
    settingsOf("cort_set").path("refresh_interval").asText() shouldBe "7s"
    kept()

    val uuid = uuidOf("cort_set")
    val error =
      refusal("ALTER TABLE cort_set (ADD COLUMN x INT, SET SETTING index.codec = 'cort_nope')")
    error.message should include("cort_nope")
    error.message should endWith("Index 'cort_set' is unchanged.")
    error.statusCode shouldBe Some(400)
    uuidOf("cort_set") shouldBe uuid
    columns shouldBe Seq("id", "v", "w")
    codec shouldBe "best_compression"
    kept()

    ok("ALTER TABLE cort_set DROP SETTING index.codec") shouldBe DdlResult(true)
    codec shouldBe ""
    columns shouldBe Seq("id", "v", "w")
    kept()
  }

  // ---- index templates --------------------------------------------------------------------------

  "An index template by prefix" should "apply to the table put in place, as to a new one" in {
    val template = "cort_tpl"
    client
      .createTemplate(
        template,
        """{"index_patterns":["cort_tpl_*"],"order":1,
          |"settings":{"number_of_shards":1,"number_of_replicas":0,"max_result_window":12345},
          |"aliases":{"cort_tpl_all":{}}}""".stripMargin
      )
      .get shouldBe true
    try {
      ok("CREATE TABLE cort_tpl_t (id KEYWORD, v INT, PRIMARY KEY (id))")
      def applied(): (String, Seq[String]) = (
        settingsOf("cort_tpl_t").path("max_result_window").asText(),
        keys(raw("GET", "/cort_tpl_t/_alias")._2.path("cort_tpl_t").path("aliases"))
      )
      val expected = ("12345", Seq("cort_tpl_all"))
      applied() shouldBe expected
      ok(s"CREATE OR REPLACE TABLE cort_tpl_t AS SELECT id, v FROM $ia") shouldBe
      DmlResult(inserted = 1L)
      applied() shouldBe expected
      cells("SELECT id, v FROM cort_tpl_t", "id", "v") shouldBe Seq(Seq("ia1", "1"))
    } finally {
      Try(client.deleteTemplate(template, ifExists = true))
      ()
    }
  }

  private def withTemplate(name: String, pattern: String, settings: String, alias: String)(
    test: => Unit
  ): Unit = {
    client
      .createTemplate(
        name,
        s"""{"index_patterns":["$pattern"],"order":1,
           |"settings":{"number_of_shards":1,"number_of_replicas":0,$settings},
           |"aliases":{"$alias":{}}}""".stripMargin
      )
      .get shouldBe true
    try test
    finally {
      Try(client.deleteTemplate(name, ifExists = true))
      ()
    }
  }

  private def aliasesOf(index: String): Seq[String] =
    keys(raw("GET", s"/$index/_alias")._2.path(index).path("aliases"))

  "An index template for every index" should "apply to the table put in place, as to a new one" in {
    withTemplate(
      "cort_every",
      "*",
      """"analysis":{"analyzer":{"cort_folded":{"type":"custom","tokenizer":"standard","filter":["lowercase","asciifolding"]}}}""",
      "cort_every_a"
    ) {
      val columns = "(id KEYWORD, w TEXT OPTIONS (analyzer = 'cort_folded'), PRIMARY KEY (id))"
      ok(s"CREATE TABLE cort_star $columns") shouldBe DdlResult(true)
      ok(s"CREATE OR REPLACE TABLE cort_star $columns") shouldBe DdlResult(true)
      ok(s"CREATE OR REPLACE TABLE cort_star AS SELECT id, v FROM $ia") shouldBe
      DmlResult(inserted = 1L)
      settingsOf("cort_star").path("analysis").path("analyzer").has("cort_folded") shouldBe true
      aliasesOf("cort_star") shouldBe Seq("cort_every_a")
      withClue("the temporary index is gone with its alias: ") { leftovers() shouldBe empty }
    }
  }

  "An index template for the names that begin with the table's" should "not apply to it" in {
    withTemplate("cort_after", "cort_und_*", """"max_result_window":12345""", "cort_und_a") {
      ok("CREATE TABLE cort_und (id KEYWORD, v INT, PRIMARY KEY (id))")
      ok(s"CREATE OR REPLACE TABLE cort_und AS SELECT id, v FROM $ia") shouldBe
      DmlResult(inserted = 1L)
      settingsOf("cort_und").has("max_result_window") shouldBe false
      aliasesOf("cort_und") shouldBe empty
    }
  }

  /** Renaming twice refuses the row: the field is no longer there. Below 7.4 the rows are copied to
    * the new table, whose template gives the pipeline again; a template on the exact name of the
    * table runs on that copy alone, and does not apply from 7.4.
    */
  "The pipeline of an index template" should "run once on each row" in {
    val rename = "cort_rename"
    raw(
      "PUT",
      s"/_ingest/pipeline/$rename",
      """{"processors":[{"rename":{"field":"v","target_field":"renamed"}}]}"""
    )._1 shouldBe 200
    try Seq(
      ("cort_pipe", "cort_pipe*", true),
      ("cort_exact", "cort_exact", !clones)
    ).foreach { case (table, pattern, renamed) =>
      withClue(s"$table by $pattern: ") {
        create(table, """"id":{"type":"keyword"}""")
        withTemplate(
          s"${table}_tpl",
          pattern,
          s""""default_pipeline":"$rename"""",
          s"${table}_a"
        ) {
          ok(s"CREATE OR REPLACE TABLE $table AS SELECT id, v FROM $ia") shouldBe
          DmlResult(inserted = 1L)
          count(table) shouldBe 1L
          val source =
            raw("GET", s"/$table/_search")._2.path("hits").path("hits").path(0).path("_source")
          (source.path("renamed").asInt(-1), source.path("v").asInt(-1)) shouldBe
          (if (renamed) (1, -1) else (-1, 1))
          leftovers() shouldBe empty
        }
      }
    } finally {
      raw("DELETE", s"/_ingest/pipeline/$rename")
      ()
    }
  }

  // ---- a copy whose answer is lost --------------------------------------------------------------

  /** `test`, given a client whose `_reindex` Elasticsearch carries out and never answers: a local
    * server passes every request on, and closes the connection of that one.
    */
  private def withReindexUnanswered(test: ElasticClientApi => Unit): Unit = {
    val threads = Executors.newCachedThreadPool()
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.setExecutor(threads)
    server.createContext(
      "/",
      new HttpHandler {
        override def handle(exchange: HttpExchange): Unit =
          try {
            val request = new Request(exchange.getRequestMethod, exchange.getRequestURI.toString)
            // text unless JSON is asked, which Jest does by a header (its version of Elasticsearch)
            if (exchange.getRequestURI.getPath.startsWith("/_cat"))
              request.addParameter("format", "json")
            val body = scala.io.Source.fromInputStream(exchange.getRequestBody, "UTF-8").mkString
            if (body.nonEmpty) request.setJsonEntity(body)
            val response =
              try restClient.performRequest(request)
              catch { case e: ResponseException => e.getResponse }
            if (!exchange.getRequestURI.getPath.endsWith("/_reindex")) {
              val answer = Option(response.getEntity)
                .map(e => EntityUtils.toByteArray(e))
                .filter(_.nonEmpty)
              response.getHeaders
                .filterNot(h =>
                  Set("content-length", "transfer-encoding").contains(h.getName.toLowerCase)
                )
                .foreach(h => exchange.getResponseHeaders.add(h.getName, h.getValue))
              exchange.sendResponseHeaders(
                response.getStatusLine.getStatusCode,
                answer.map(_.length.toLong).getOrElse(-1L)
              )
              answer.foreach(bytes => exchange.getResponseBody.write(bytes))
            }
          } finally exchange.close()
      }
    )
    server.start()
    val unanswered = ElasticClientFactory.create(
      ConfigFactory
        .parseString(
          s"""elastic.credentials { host = "127.0.0.1", port = ${server.getAddress.getPort} }"""
        )
        .withFallback(elasticConfig)
    )
    try test(unanswered)
    finally {
      Try(unanswered.close())
      server.stop(0)
      threads.shutdownNow()
      ()
    }
  }

  "A copy whose answer is lost" should "be waited for, and its source kept" in {
    val rows = 300
    val mapping = """"id":{"type":"keyword"},"n":{"type":"integer"}"""
    create("cort_lost", mapping)
    put("cort_lost", (1 to rows).map(i => s"$i" -> s"""{"id":"$i","n":$i}"""))
    Seq("cort_lost_1", "cort_lost_2").foreach(create(_, mapping))
    ok("CREATE TABLE cort_alt AS SELECT id, n FROM cort_lost") shouldBe
    DmlResult(inserted = rows.toLong)

    withReindexUnanswered { unanswered =>
      withClue("the control, the answer is lost: ") {
        unanswered.reindex("cort_lost", "cort_lost_1") match {
          case ElasticFailure(error) => IndicesApi.answerLost(error) shouldBe true
          case other                 => fail(s"answered: $other")
        }
      }
      unanswered.copyDocuments(
        "cort_lost",
        "cort_lost_2",
        refresh = true,
        pipeline = None,
        alone = true
      ) match {
        case ElasticSuccess(answered) => answered shouldBe false
        case ElasticFailure(error)    => fail(error.message)
      }
      count("cort_lost_2") shouldBe rows.toLong

      // an ALTER TABLE copies the rows to a temporary index, and back
      Await.result(
        unanswered.run("ALTER TABLE cort_alt ALTER COLUMN n SET DATA TYPE BIGINT"),
        180.seconds
      ) match {
        case ElasticSuccess(result) => result shouldBe DdlResult(true)
        case ElasticFailure(error)  => fail(error.message)
      }
      count("cort_alt") shouldBe rows.toLong
      val kept = leftovers().filter(_.startsWith("cort_alt~tmp~"))
      kept.map(count(_)) shouldBe Seq(rows.toLong)
      kept.foreach(drop)
    }
  }
}
