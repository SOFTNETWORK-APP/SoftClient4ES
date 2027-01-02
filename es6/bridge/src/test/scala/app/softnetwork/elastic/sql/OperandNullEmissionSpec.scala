package app.softnetwork.elastic.sql

import app.softnetwork.elastic.schema.Index
import app.softnetwork.elastic.sql.bridge._
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query._
import app.softnetwork.elastic.sql.schema.Schema
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.time.ZonedDateTime
import scala.collection.JavaConverters._

/** What a statement that asks whether an operand is NULL sends: `COUNT(x)`, `ISNULL(x)`,
  * `ISNOTNULL(x)`, `x IS [NOT] NULL`. The column answers (`value_count` / `exists` on its field)
  * wherever the operand is NULL exactly where the column is; the operand's script answers for every
  * other (`Identifier.nullOnlyInScript`). And what an aggregate over a TEXT column a script makes a
  * number of sends: the script without the field. The template bridge holds the same rows.
  *
  * The answers are asserted on every major by the shared testkit trait `NullSemanticsPainlessSpec`.
  */
class OperandNullEmissionSpec extends AnyFlatSpec with Matchers {

  implicit def timestamp: Long = ZonedDateTime.parse("2025-12-31T00:00:00Z").toInstant.toEpochMilli

  private val mapper = new ObjectMapper()

  private val properties: String =
    """{"id": {"type": "keyword"}, "g": {"type": "keyword"}, "s": {"type": "keyword"},
      | "n": {"type": "integer"}, "d": {"type": "date"}}""".stripMargin

  private val schema: Schema =
    Index(
      "t",
      s"""{"t": {"aliases": {}, "mappings": {"properties": $properties}, """ +
      s""""settings": {"index": {"number_of_shards": "1"}}}}"""
    ).schema

  /** The request of `sql`, with the mapping attached as core attaches it. */
  private def body(sql: String): JsonNode = {
    val parsed: SingleSearch = Parser(sql) match {
      case Right(s: SingleSearch) => s
      case other                  => fail(s"[$sql] did not parse as a SingleSearch: $other")
    }
    val request: ElasticSearchRequest = parsed.update(Some(schema))
    mapper.readTree(request.query)
  }

  /** The aggregation `v` of `SELECT <aggregate> AS v FROM t`. */
  private def aggregation(aggregate: String): JsonNode =
    Option(body(s"SELECT $aggregate AS v FROM t").path("aggs").get("v"))
      .getOrElse(fail(s"no aggregation for $aggregate"))

  private val doc = "def param1 = (doc['s'].size() == 0 ? null : doc['s'].value); "

  private val number = "def safe1 = null; try { safe1 = (param1 != null ? " +
    "(def)(Double.parseDouble(param1).doubleValue()) : null); } catch (Exception e) {} "

  // ------------------------------------------------------------------------------ COUNT

  "COUNT" should "count the values its script answers, over a TRY_CAST" in {
    // the field was counted: every text of the column, convertible or not
    aggregation("COUNT(TRY_CAST(s AS DOUBLE))").toString shouldBe
    s"""{"value_count":{"script":{"lang":"painless","source":"$doc${number}safe1"}}}"""
  }

  it should "count the values its script answers, over an operand that names no column" in {
    // each of these was sent with neither a field nor a script, which Elasticsearch refuses
    Seq(
      "COUNT(COALESCE(s, 'z'))",
      "COUNT(NULLIF(n, 0))",
      "COUNT(CASE WHEN n > 0 THEN 1 END)",
      "COUNT(n + 1)",
      "COUNT(n / n)",
      "COUNT(UPPER(s))",
      "COUNT(COALESCE(TRY_CAST(s AS DOUBLE), 0))"
    ).foreach { count =>
      val sent = aggregation(count).path("value_count")
      withClue(s"[$count] $sent: ") {
        sent.fieldNames().asScala.toSeq shouldBe Seq("script")
        sent.path("script").path("source").asText() should not be empty
      }
    }
  }

  it should "count the field where the operand is NULL exactly where its column is" in {
    Seq(
      "COUNT(s)"                    -> "s",
      "COUNT(n)"                    -> "n",
      "COUNT(CAST(s AS DATE))"      -> "s",
      "COUNT(n::DOUBLE)"            -> "n",
      "COUNT(YEAR(d))"              -> "d",
      "COUNT(DATE_TRUNC(d, MONTH))" -> "d",
      "COUNT(*)"                    -> "_index",
      "COUNT(1)"                    -> "_index"
    ).foreach { case (count, field) =>
      withClue(s"[$count] ") {
        aggregation(count).toString shouldBe s"""{"value_count":{"field":"$field"}}"""
      }
    }
    aggregation("COUNT(DISTINCT s)").toString shouldBe """{"cardinality":{"field":"s"}}"""
  }

  // ------------------------------------------------------------------------------ the null tests

  private def sources(node: JsonNode): Seq[String] =
    node.findValues("source").asScala.map(_.asText()).toSeq

  "ISNULL / ISNOTNULL in a WHERE" should "run the script of a TRY_CAST, never test its column" in {
    Seq("ISNULL" -> "== null", "ISNOTNULL" -> "!= null").foreach { case (function, test) =>
      val query = body(s"SELECT id FROM t WHERE $function(TRY_CAST(s AS DOUBLE))").path("query")
      withClue(s"$function: $query: ") {
        sources(query) shouldBe Seq(s"$doc${number}def left2 = safe1; left2 $test")
        query.toString should not include "exists"
      }
    }
  }

  it should "test the column where the function is NULL exactly where it is" in {
    Seq("s" -> "s", "s::DATE" -> "s", "CAST(s AS DOUBLE)" -> "s", "n::VARCHAR" -> "n").foreach {
      case (operand, field) =>
        val query = body(s"SELECT id FROM t WHERE ISNOTNULL($operand)").path("query")
        withClue(s"[$operand] $query: ") {
          query.toString should include(s"""{"exists":{"field":"$field"}}""")
          sources(query) shouldBe empty
        }
    }
  }

  "f(x) IS [NOT] NULL" should "send what ISNULL(f(x)) and ISNOTNULL(f(x)) send" in {
    Seq(
      "TRY_CAST(s AS DOUBLE)",
      "TRY_CAST(s AS DATE)",
      "CAST(s AS DOUBLE)",
      "UPPER(s)",
      "COALESCE(s, 'z')",
      "NULLIF(n, 0)",
      "CASE WHEN n > 0 THEN 1 END",
      "YEAR(d)"
    ).foreach { operand =>
      Seq("IS NULL" -> "ISNULL", "IS NOT NULL" -> "ISNOTNULL").foreach { case (test, function) =>
        withClue(s"[$operand $test] ") {
          body(s"SELECT id FROM t WHERE $operand $test") shouldBe
          body(s"SELECT id FROM t WHERE $function($operand)")
        }
      }
    }
    sources(body("SELECT id FROM t WHERE TRY_CAST(s AS DOUBLE) IS NULL").path("query")) shouldBe
    Seq(s"$doc${number}def left2 = safe1; left2 == null")
  }

  /** `x NOT IN (SELECT TRY_CAST(s AS DOUBLE) ...)` builds the null test of a column over the inner
    * item, to ask whether the inner set holds a NULL.
    */
  "the null test of a column, built over an expression" should "read the same rule" in {
    def operand(expression: String): Identifier =
      Parser(s"SELECT $expression FROM t") match {
        case Right(s: SingleSearch) => s.update(Some(schema)).select.fields.head.identifier
        case other                  => fail(s"[$expression] did not parse: $other")
      }
    // read back from its text: the script is a raw value of the node, which no walk of it enters
    def node(criteria: Criteria): JsonNode = mapper.readTree(criteriaToNode(criteria).toString)
    val scripted = node(IsNullExpr(operand("TRY_CAST(s AS DOUBLE)")))
    withClue(s"$scripted: ") {
      sources(scripted) shouldBe Seq(s"$doc${number}def left2 = safe1; left2 == null")
      scripted.toString should not include "exists"
    }
    val column = node(IsNotNullExpr(operand("s::DATE")))
    withClue(s"$column: ") {
      column.toString should include("""{"exists":{"field":"s"}}""")
      sources(column) shouldBe empty
    }
  }

  // ------------------------------------------------------------------------------ SUM, AVG, MIN...

  "an aggregate" should "send its script alone where it makes a number of a text" in {
    // beside the field, Elasticsearch reads the values as the keyword's and refuses the request
    Seq("SUM" -> "sum", "AVG" -> "avg", "MIN" -> "min", "MAX" -> "max").foreach {
      case (function, sent) =>
        Seq(
          s"$function(TRY_CAST(s AS DOUBLE))" -> s"$doc${number}safe1",
          s"$function(CAST(s AS DOUBLE))" ->
          (doc + "(param1 != null ? (def)(Double.parseDouble(param1).doubleValue()) : null)")
        ).foreach { case (aggregate, source) =>
          withClue(s"[$aggregate] ") {
            aggregation(aggregate).toString shouldBe
            s"""{"$sent":{"script":{"lang":"painless","source":"$source"}}}"""
          }
        }
    }
  }

  it should "keep the field beside its script everywhere else" in {
    Seq("SUM(n::DOUBLE)" -> "n", "MAX(YEAR(d))" -> "d", "AVG(TRY_CAST(n AS DOUBLE))" -> "n")
      .foreach { case (aggregate, field) =>
        val sent = aggregation(aggregate).elements().next()
        withClue(s"[$aggregate] $sent: ") {
          sent.path("field").asText() shouldBe field
          sent.has("script") shouldBe true
        }
      }
    // no metric reads a date its script makes of a text: the field stays, and Elasticsearch refuses
    // the request by the type of the column
    aggregation("MAX(TRY_CAST(s AS DATE))").path("max").path("field").asText() shouldBe "s"
  }

  it should "send both under a GROUP BY as it does over the whole table" in {
    val node = body(
      "SELECT g, COUNT(TRY_CAST(s AS DOUBLE)) AS c, SUM(TRY_CAST(s AS DOUBLE)) AS total FROM t GROUP BY g"
    ).path("aggs").path("g").path("aggs")
    node.path("c").toString shouldBe
    s"""{"value_count":{"script":{"lang":"painless","source":"$doc${number}safe1"}}}"""
    node.path("total").toString shouldBe
    s"""{"sum":{"script":{"lang":"painless","source":"$doc${number}safe1"}}}"""
  }
}
