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
  ElasticFailure,
  ElasticResult,
  ElasticSuccess,
  QueryResult
}
import app.softnetwork.elastic.client.spi.ElasticClientFactory
import app.softnetwork.elastic.scalatest.ElasticTestKit
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.{Criteria, SingleSearch}
import app.softnetwork.elastic.sql.schema.Schema
import app.softnetwork.elastic.sql.serialization.JacksonConfig
import app.softnetwork.elastic.sql.transform.{
  Delay,
  Frequency,
  MaxTransformAggregation,
  TermsGroupBy,
  TransformConfig,
  TransformDest,
  TransformPivot,
  TransformSource
}
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import com.typesafe.config.ConfigFactory
import org.apache.http.util.EntityUtils
import org.elasticsearch.client.{Request, ResponseException}

// `_root_`: inside package app.softnetwork.elastic.client, `java` may resolve to a client's own
// `app.softnetwork.elastic.client.java` package
import _root_.java.net.ServerSocket
import _root_.java.nio.charset.StandardCharsets
import _root_.java.util.Base64

import scala.collection.immutable.ListMap
import scala.collection.mutable.ListBuffer
import scala.concurrent.Await
import scala.concurrent.duration._
import scala.util.Try

/** A materialized view's `WHERE` deploys the bytes the query of its body runs (story TF-3), on a
  * real cluster: `TransformApi.transformSourceQuery` -- the function `createTransform` deploys --
  * is the `query` node the same SELECT runs as a query, and keeps the query's rows as a search on
  * the source index AND through `_transform/_preview`. Each id's rows are the answer DuckDB 1.5.5
  * gives for the same statement over the same rows (the query re-runs live beside them).
  *
  * The source query rendered in a Transform context of its own: `WHERE YEAR(dt) = 2024` compared
  * the raw date with 2024 and kept no row where the query keeps five; a `COALESCE` or a `GREATEST`
  * over a DATE, an aliased column and a clock read by a script failed (HTTP 400 at preview, 500 at
  * CREATE); a condition on a nested column of a statement typed with one schema per table, as
  * softclient4es-extensions types a view's body, was sent unwrapped and matched no document.
  *
  * Fixtures `tf3_typed` (8 rows), `tf3_empty`, `tf3_nested` (4 rows). The byte pins are the
  * bridge's `TransformSourceQuerySpec`; this spec runs them.
  */
trait TransformSourceQueryIntegrationSpec extends GatewayIntegrationTestKit {
  self: ElasticTestKit =>

  private lazy val api: ElasticClientApi = client.asInstanceOf[ElasticClientApi]

  /** ONE mapper re-parses every node compared (R-5). */
  private val mapper = JacksonConfig.objectMapper

  private def canon(n: JsonNode): JsonNode = mapper.readTree(mapper.writeValueAsString(n))

  private def exec(sql: String): ElasticResult[QueryResult] =
    Await.result(client.run(sql), 60.seconds)

  private def ddl(sql: String): Unit = exec(sql) match {
    case ElasticSuccess(_)     =>
    case ElasticFailure(error) => fail(s"[$sql] failed: ${error.message}")
  }

  // ---------------------------------------------------------------------------- the fixtures

  private val typedColumns: String =
    "(id INT, k KEYWORD, n INT, l BIGINT, dbl DOUBLE, dt DATE, ts TIMESTAMP, b BOOLEAN, sid INT, " +
    "tags ARRAY<KEYWORD>, PRIMARY KEY (id))"

  /** 1-6 dated in 2023 / 2024; 7: `n` explicit NULL, `dt` / `ts` / `b` missing; 8: `dt` / `b` /
    * `dbl` explicit NULL; `tags` on rows 3 and 5 only.
    */
  private val typedDocs: Seq[String] = Seq(
    """{"id":1,"k":"0","n":0,"l":10,"dbl":1.5,"dt":"2024-01-01","ts":"2024-01-01T06:00:00Z","b":true,"sid":1}""",
    """{"id":2,"k":"1","n":1,"l":2,"dbl":2.25,"dt":"2024-02-01","ts":"2024-02-01T10:30:00Z","b":false,"sid":2}""",
    """{"id":3,"k":"a","n":2,"l":3,"dbl":-0.5,"dt":"2024-03-01","ts":"2024-03-02T23:59:59Z","b":true,"sid":1,"tags":["a","b"]}""",
    """{"id":4,"k":"1.5","l":4,"dbl":0.0,"dt":"2024-04-01","ts":"2024-04-01T00:00:00Z","b":false,"sid":2}""",
    """{"id":5,"k":"2","n":5,"l":5,"dbl":3.75,"dt":"2023-12-31","ts":"2023-12-31T12:00:00Z","b":true,"sid":1,"tags":["A"]}""",
    """{"id":6,"k":"00","n":3,"l":6,"dbl":10.0,"dt":"2024-01-15","ts":"2024-01-15T08:00:00Z","b":false,"sid":2}""",
    """{"id":7,"k":"7","n":null,"l":7,"dbl":7.0,"sid":1}""",
    """{"id":8,"k":"8","n":8,"l":8,"dbl":null,"dt":null,"ts":"2025-06-01T00:00:00Z","b":null,"sid":2}"""
  )

  private val nestedDocs: Seq[String] = Seq(
    """{"id":1,"items":[{"sku":"a","qty":1}]}""",
    """{"id":2,"items":[{"sku":"b","qty":2},{"sku":"c","qty":0}]}""",
    """{"id":3,"items":[{"sku":"d","qty":0}]}""",
    """{"id":4}"""
  )

  private def indexAll(table: String, docs: Seq[String]): Unit = {
    docs.zipWithIndex.foreach { case (source, i) =>
      api.index(table, (i + 1).toString, source) match {
        case ElasticFailure(error) => fail(s"index $table #${i + 1} failed: ${error.message}")
        case _                     =>
      }
    }
    api.refresh(table)
  }

  /** Loaded on first use: a runner mixes `ElasticDockerTestKit` in last, and its `beforeAll` does
    * not call this trait's.
    */
  private lazy val fixtures: Unit = {
    Seq("tf3_typed", "tf3_empty", "tf3_nested").foreach(t => Try(exec(s"DROP TABLE IF EXISTS $t")))
    ddl(s"CREATE TABLE tf3_typed $typedColumns")
    indexAll("tf3_typed", typedDocs)
    ddl(s"CREATE TABLE tf3_empty $typedColumns")
    ddl(
      "CREATE TABLE tf3_nested (id INT, items ARRAY<STRUCT> FIELDS (sku KEYWORD, qty INT), " +
      "PRIMARY KEY (id))"
    )
    indexAll("tf3_nested", nestedDocs)
  }

  // ---------------------------------------------------------------------------- the population

  final case class Shape(id: String, table: String, sql: String, ids: Seq[Int])

  private def where(id: String, condition: String, ids: Int*): Shape =
    Shape(id, "tf3_typed", s"SELECT id, n FROM tf3_typed WHERE $condition", ids)

  /** AC 1's single-table population and AC 2's N1, each with DuckDB's ids (V29: the query's, DuckDB
    * has no scalar UPPER of a list).
    */
  private val population: Seq[Shape] = Seq(
    where("V1", "YEAR(dt) = 2024", 1, 2, 3, 4, 6),
    where("V2", "MONTH(dt) = 1", 1, 6),
    where("V3", "YEAR(ts) = 2024", 1, 2, 3, 4, 6),
    where("V4", "COALESCE(dt, '2024-01-15') = '2024-01-15'", 6, 7, 8),
    where("V5", "COALESCE(dt, '2024-01-15') > '2024-01-15'", 2, 3, 4),
    where("V7", "b <> n", 1, 2, 3, 5, 6),
    where("V8", "n > 1", 3, 5, 6, 8),
    where("V9", "UPPER(k) = 'A'", 3),
    where("V10", "n + 1 > 3", 5, 6, 8),
    where("V11", "l > n", 1, 2, 3, 6),
    where("V12", "ABS(n) >= 2", 3, 5, 6, 8),
    where("V13", "GREATEST(n, l) > 5", 1, 6, 7, 8),
    where("V14", "GREATEST(dt, '2024-02-01') > '2024-02-15'", 3, 4),
    where("V15", "dt > '2024-01-15'", 2, 3, 4),
    where("V16", "n IS NULL", 4, 7),
    where("V17", "COALESCE(n, 0) = 0", 1, 4, 7),
    where("V18", "DATEDIFF(CURRENT_DATE, dt) > 0", 1, 2, 3, 4, 5, 6),
    where("V19", "dt < CURRENT_DATE", 1, 2, 3, 4, 5, 6),
    where("V20", "DATE_TRUNC(dt, MONTH) = '2024-01-01'", 1, 6),
    where("V21", "CASE WHEN n IS NULL THEN 9 ELSE n END > 1", 3, 4, 5, 6, 7, 8),
    where("V23", "ROUND(dbl, 0) = 2", 1, 2),
    where("V24", "CASE WHEN dt::DATE IS NULL THEN 'n' ELSE dt::VARCHAR END = '2024-01-15'", 6),
    where(
      "V25",
      "CASE WHEN ts::TIME IS NULL THEN 'n' ELSE ts::VARCHAR END = '2024-01-15 08:00:00'",
      6
    ),
    where(
      "V26",
      "CASE WHEN ts::DATE IS NULL THEN 'n' ELSE ts::VARCHAR END = '2024-01-15 08:00:00'",
      6
    ),
    where("V27", "CASE WHEN dt::TIME IS NULL THEN 'n' ELSE dt::VARCHAR END = '2024-01-15'", 6),
    where("V28", "GREATEST(dt, '2024-02-01') - dt > 10", 1, 5, 6),
    where("V29", "UPPER(tags) = 'A'", 3, 5),
    Shape("A1", "tf3_typed", "SELECT id, n AS m FROM tf3_typed WHERE n + 1 > 3", Seq(5, 6, 8)),
    Shape(
      "A2",
      "tf3_typed",
      "SELECT id, dt AS d FROM tf3_typed WHERE YEAR(dt) = 2024",
      Seq(1, 2, 3, 4, 6)
    ),
    Shape("E1", "tf3_empty", "SELECT id, n FROM tf3_empty WHERE YEAR(dt) = 2024", Nil),
    Shape(
      "E3",
      "tf3_empty",
      "SELECT id, n FROM tf3_empty WHERE COALESCE(dt, '2024-01-15') = '2024-01-15'",
      Nil
    ),
    Shape("N1", "tf3_nested", "SELECT id FROM tf3_nested WHERE items.qty > 1", Seq(2))
  )

  // ---------------------------------------------------------------------------- typings, renders

  private def parsed(sql: String): SingleSearch = Parser(sql) match {
    case Right(s: SingleSearch) => s
    case other                  => fail(s"[$sql] expected a SingleSearch, got $other")
  }

  private def schemaOf(table: String): Schema = api.loadSchema(table) match {
    case ElasticSuccess(schema) => schema
    case ElasticFailure(error)  => fail(s"no schema for $table: ${error.message}")
  }

  /** The statement's WHERE typed as softclient4es-extensions types a view's body (one schema per
    * table) and as the query path attaches its one schema.
    */
  private def typings(shape: Shape): Seq[(String, Criteria)] = {
    val schema = schemaOf(shape.table)
    Seq(
      "one schema per table" -> parsed(shape.sql).updateAll(Map(shape.table -> schema)),
      "its one schema"       -> parsed(shape.sql).update(Some(schema))
    ).map { case (typing, s) =>
      typing -> s.where.flatMap(_.criteria).getOrElse(fail(s"[${shape.sql}] has no WHERE"))
    }
  }

  /** The `query` node the SELECT runs as a query: `resolveWithSchema` + the client's own render. */
  private def queryNode(sql: String, timestamp: Long): JsonNode = {
    val resolved = api.resolveWithSchema(parsed(sql)) match {
      case ElasticSuccess(r)     => r
      case ElasticFailure(error) => fail(s"[$sql] refused: ${error.message}")
    }
    canon(mapper.readTree(api.singleSearchToJsonQuery(resolved)(timestamp)).path("query"))
  }

  private def sourceQuery(result: ElasticResult[JsonNode], what: String): JsonNode = result match {
    case ElasticSuccess(node)  => canon(node)
    case ElasticFailure(error) => fail(s"$what: source query failed: ${error.message}")
  }

  /** `node` with every clock it binds (`params.__now__`) set to 0. */
  private def withoutClock(node: JsonNode): JsonNode = {
    val copy = node.deepCopy[JsonNode]()
    def walk(n: JsonNode): Unit = n match {
      case o: ObjectNode =>
        if (o.has("__now__")) o.put("__now__", 0L)
        val it = o.elements()
        while (it.hasNext) walk(it.next())
      case other =>
        val it = other.elements()
        while (it.hasNext) walk(it.next())
    }
    walk(copy)
    canon(copy)
  }

  // ---------------------------------------------------------------------------- the runs

  private def post(path: String, body: JsonNode): Either[String, JsonNode] = {
    val request = new Request("POST", path)
    request.setJsonEntity(mapper.writeValueAsString(body))
    Try(restClient.performRequest(request)).toEither match {
      case Right(response) => Right(mapper.readTree(EntityUtils.toString(response.getEntity)))
      case Left(e: ResponseException) =>
        Left(
          s"HTTP ${e.getResponse.getStatusLine.getStatusCode}: " + Try(
            EntityUtils.toString(e.getResponse.getEntity)
          ).getOrElse(e.getMessage).take(600)
        )
      case Left(e) => Left(s"${e.getClass.getSimpleName}: ${e.getMessage}")
    }
  }

  /** A hit's or a preview row's id; -1 when it has none (reported as a mismatch). */
  private def idOf(node: JsonNode): Int = Try(node.asText().toDouble.toInt).getOrElse(-1)

  /** The ids `query` keeps as a search on `table`. */
  private def searchIds(table: String, query: JsonNode): Either[String, Seq[Int]] = {
    val body = mapper.createObjectNode()
    body.put("size", 100)
    body.putArray("_source").add("id")
    body.set[JsonNode]("query", query)
    post(s"/$table/_search", body).map { response =>
      val hits = response.path("hits").path("hits")
      (0 until hits.size()).map(i => idOf(hits.get(i).path("_source").path("id"))).sorted
    }
  }

  /** The ids a pivot over `table` filtered by `query` previews (`_transform/_preview`). */
  private def previewIds(table: String, query: JsonNode): Either[String, Seq[Int]] = {
    val body = mapper.createObjectNode()
    val source = body.putObject("source")
    source.putArray("index").add(table)
    source.set[JsonNode]("query", query)
    val pivot = body.putObject("pivot")
    pivot.putObject("group_by").putObject("id").putObject("terms").put("field", "id")
    pivot.putObject("aggregations").putObject("c").putObject("value_count").put("field", "id")
    post("/_transform/_preview", body).map { response =>
      val rows = response.path("preview")
      (0 until rows.size()).map(i => idOf(rows.get(i).path("id"))).sorted
    }
  }

  private def queryIds(sql: String): Either[String, Seq[Int]] = {
    fixtures
    exec(sql) match {
      case ElasticFailure(error) => Left(s"query failed: ${error.message}")
      case ok =>
        Right(
          collectRows(System.nanoTime(), ok)
            .map(r =>
              r.getOrElse("id", null) match {
                case n: Number => n.intValue()
                case other     => String.valueOf(other).toDouble.toInt
              }
            )
            .sorted
        )
    }
  }

  /** Every mismatch of a test, reported at once. */
  private def collecting(body: ListBuffer[String] => Unit): Unit = {
    val mismatches = ListBuffer.empty[String]
    body(mismatches)
    withClue(mismatches.mkString("\n", "\n", "\n"))(mismatches shouldBe empty)
  }

  // ---------------------------------------------------------------------------- AC 1, AC 2, AC 4

  "the source query of a view's WHERE" should "be the query node its SELECT sends, under both typings" in {
    fixtures
    val ts = System.currentTimeMillis()
    collecting { mismatches =>
      population.foreach { shape =>
        val query = queryNode(shape.sql, ts)
        typings(shape).foreach { case (typing, criteria) =>
          val source =
            sourceQuery(api.executeTransformSourceQuery(criteria, ts), s"${shape.id} $typing")
          if (source != query)
            mismatches += s"${shape.id} [$typing]: source $source != query $query"
        }
      }
    }
  }

  it should "keep the query's rows, as a search and through _transform/_preview" in {
    fixtures
    collecting { mismatches =>
      population.foreach { shape =>
        val expected = Right(shape.ids.sorted)
        val live = queryIds(shape.sql)
        if (live != expected) mismatches += s"${shape.id} query: $live, DuckDB ${shape.ids}"
        typings(shape).foreach { case (typing, criteria) =>
          val source = sourceQuery(api.transformSourceQuery(criteria), s"${shape.id} $typing")
          val searched = searchIds(shape.table, source)
          if (searched != expected)
            mismatches += s"${shape.id} [$typing] search: $searched, DuckDB ${shape.ids}"
          val previewed = previewIds(shape.table, source)
          if (previewed != expected)
            mismatches += s"${shape.id} [$typing] preview: $previewed, DuckDB ${shape.ids}"
        }
      }
    }
  }

  it should "bind a clock read by a script to the instant it is rendered at (DS-4)" in {
    fixtures
    val v18 = population.find(_.id == "V18").get
    val (_, criteria) = typings(v18).head
    val before = System.currentTimeMillis()
    val source = sourceQuery(api.transformSourceQuery(criteria), "V18")
    val after = System.currentTimeMillis()
    val now = source.findValue("__now__")
    now should not be null
    now.asLong() should (be >= before and be <= after)
    withoutClock(source) shouldBe withoutClock(queryNode(v18.sql, before))
  }

  // ---------------------------------------------------------------------------- fidelity

  /** The source query stored by a transform: ES 7's client sends it as a `wrapper` of its bytes. */
  private def storedSourceQuery(transformId: String): JsonNode = {
    val response =
      restClient.performRequest(new Request("GET", s"/_transform/$transformId"))
    val stored = mapper
      .readTree(EntityUtils.toString(response.getEntity))
      .path("transforms")
      .path(0)
      .path("source")
      .path("query")
    val wrapped = stored.path("wrapper").path("query")
    if (wrapped.isTextual)
      mapper.readTree(
        new String(Base64.getDecoder.decode(wrapped.asText()), StandardCharsets.UTF_8)
      )
    else stored
  }

  "a transform created over a view's WHERE" should "store the source query transformSourceQuery answers" in {
    fixtures
    collecting { mismatches =>
      Seq("V1", "V4", "V8").foreach { id =>
        val shape = population.find(_.id == id).get
        val (_, criteria) = typings(shape).head
        val transformId = s"tf3_fidelity_${id.toLowerCase}"
        val config = TransformConfig(
          id = transformId,
          viewName = transformId,
          source = TransformSource(Seq(shape.table), Some(criteria)),
          dest = TransformDest(s"${transformId}_dest"),
          pivot = Some(
            TransformPivot(
              groupBy = Map("id" -> TermsGroupBy("id")),
              aggregations = ListMap("n" -> MaxTransformAggregation("n"))
            )
          ),
          delay = Delay.Default,
          frequency = Frequency.Default
        )
        Try(api.deleteTransform(transformId, force = true))
        try {
          api.createTransform(config) match {
            case ElasticFailure(error) => mismatches += s"$id: CREATE failed: ${error.message}"
            case ElasticSuccess(_) =>
              val stored = canon(storedSourceQuery(transformId))
              val rendered = sourceQuery(api.transformSourceQuery(criteria), id)
              if (stored != rendered) mismatches += s"$id: stored $stored != rendered $rendered"
          }
        } finally {
          Try(api.deleteTransform(transformId, force = true))
          Try(api.deleteIndex(s"${transformId}_dest"))
        }
      }
    }
  }

  // ---------------------------------------------------------------------------- AC 6

  private def closedPort: Int = {
    val socket = new ServerSocket(0)
    val port = socket.getLocalPort
    socket.close()
    port
  }

  "transformSourceQuery" should "send no request and answer through a delegating client" in {
    fixtures
    val dead = ElasticClientFactory.createWithMetrics(
      ConfigFactory
        .parseString(
          s"""elastic {
             |  credentials { scheme = "http", host = "127.0.0.1", port = $closedPort }
             |  connection-timeout = 250 ms
             |  socket-timeout = 250 ms
             |}""".stripMargin
        )
        .withFallback(elasticConfig)
    )
    collecting { mismatches =>
      Seq("V1", "V8", "N1").foreach { id =>
        val shape = population.find(_.id == id).get
        val (_, criteria) = typings(shape).head
        val live = sourceQuery(api.transformSourceQuery(criteria), s"$id live")
        dead.transformSourceQuery(criteria) match {
          case ElasticSuccess(node) =>
            if (canon(node) != live)
              mismatches += s"$id: unreachable client ${canon(node)} != $live"
          case ElasticFailure(error) =>
            mismatches += s"$id: unreachable client failed: ${error.message}"
        }
      }
    }
  }

  it should "fail with a 400 carrying the rendering's message when the WHERE does not render" in {
    fixtures
    val sql = "SELECT id FROM tf3_typed WHERE id IN (SELECT id FROM tf3_typed)"
    val criteria = parsed(sql)
      .updateAll(Map("tf3_typed" -> schemaOf("tf3_typed")))
      .where
      .flatMap(_.criteria)
      .getOrElse(fail(s"[$sql] has no WHERE"))
    api.transformSourceQuery(criteria) match {
      case ElasticSuccess(node) => fail(s"[$sql] rendered $node")
      case ElasticFailure(error) =>
        error.statusCode shouldBe Some(400)
        error.operation shouldBe Some("transformSourceQuery")
        error.message should include("Unresolved WHERE subquery reached the query builder")
    }
  }
}
