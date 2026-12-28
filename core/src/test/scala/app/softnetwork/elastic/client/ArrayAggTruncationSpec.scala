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

import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.SingleSearch
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.collection.immutable.ListMap

/** TF-2d (D11, lead A-4) -- an `ARRAY_AGG` that answers every value of its partition or group (no
  * inline LIMIT: `ClientAggregation.completeList`) fails loudly when its `top_hits` holds fewer
  * hits than the documents it counts (`hits.total`, ES 6's number and ES 7+'s object):
  * Elasticsearch returns at most the source's `index.max_inner_result_window` hits, and the list
  * used to be answered truncated with HTTP 200. A list with an inline LIMIT asked for its first n
  * and answers them; ranking windows and FIRST / LAST are never judged.
  *
  * On parsed responses of every route that reads a `top_hits`: the global row and a GROUP BY bucket
  * (the window cache reads its partitions through the same function).
  */
class ArrayAggTruncationSpec extends AnyFlatSpec with Matchers with ElasticConversion {

  implicit val context: ConversionContext = NativeContext

  private def hits(n: Int): String =
    (1 to n)
      .map(i => s"""{"_index": "tf2d_big", "_id": "$i", "_source": {"id": "$i"}}""")
      .mkString(", ")

  private def es7Total(n: Long): String = s"""{"value": $n, "relation": "eq"}"""

  /** A `top_hits` node of `returned` hits counting `total` documents. */
  private def topHits(total: String, returned: Int): String =
    s"""{"hits": {"total": $total, "max_score": null, "hits": [${hits(returned)}]}}"""

  private def global(node: String): String =
    s"""{"hits": {"total": ${es7Total(150)}, "hits": []}, "aggregations": {"l": $node}}"""

  private def grouped(node: String): String =
    s"""{"hits": {"total": ${es7Total(150)}, "hits": []}, "aggregations": {"p": {"buckets": [
       |  {"key": "a", "doc_count": 150, "l": $node}]}}}""".stripMargin

  private def aggregation(
    aggType: AggregationType.AggregationType = AggregationType.ArrayAgg,
    completeList: Boolean
  ): ListMap[String, ClientAggregation] =
    ListMap(
      "l" -> ClientAggregation(
        "l",
        aggType = aggType,
        distinct = false,
        "id",
        windowing = false,
        "",
        "",
        completeList = completeList
      )
    )

  private def failure(body: => Any): String = {
    val e = intercept[Exception](body)
    Option(e.getCause).fold(e.getMessage)(_.getMessage)
  }

  private val truncated: String =
    "ARRAY_AGG(id) has 150 values in one partition or group, more than the 100 Elasticsearch " +
    "returns (index.max_inner_result_window). Write LIMIT n inside its OVER clause to answer its " +
    "first n values."

  "A complete ARRAY_AGG list" should "fail when Elasticsearch returned fewer hits than its total (ES 7+, X3)" in {
    failure(
      parseResponse(
        global(topHits(es7Total(150), 100)),
        ListMap.empty,
        aggregation(completeList = true)
      ).get
    ) shouldBe truncated
  }

  it should "fail on ES 6's numeric total too" in {
    failure(
      parseResponse(
        global(topHits("150", 100)),
        ListMap.empty,
        aggregation(completeList = true)
      ).get
    ) shouldBe truncated
  }

  it should "fail in a GROUP BY bucket (Y1 over 150 values)" in {
    failure(
      parseResponse(
        grouped(topHits(es7Total(150), 100)),
        ListMap.empty,
        aggregation(completeList = true)
      ).get
    ) shouldBe truncated
  }

  it should "answer when every value came back, or no total is stated" in {
    val whole =
      parseResponse(
        global(topHits(es7Total(3), 3)),
        ListMap.empty,
        aggregation(completeList = true)
      ).get
    whole.head("l") shouldBe List("1", "2", "3")
    val noTotal = parseResponse(
      global(s"""{"hits": {"hits": [${hits(3)}]}}"""),
      ListMap.empty,
      aggregation(completeList = true)
    ).get
    noTotal.head("l") shouldBe List("1", "2", "3")
  }

  "A list with an inline LIMIT" should "answer its first n values (K4, K9w)" in {
    val rows =
      parseResponse(
        global(topHits(es7Total(150), 100)),
        ListMap.empty,
        aggregation(completeList = false)
      ).get
    rows.head("l").asInstanceOf[Seq[_]].size shouldBe 100
  }

  "A ranking window's top_hits" should "never be judged" in {
    parseResponse(
      global(topHits(es7Total(150), 100)),
      ListMap.empty,
      aggregation(AggregationType.RowNumber, completeList = false)
    ).isSuccess shouldBe true
  }

  "ClientAggregation.completeList" should "be set for an ARRAY_AGG without an inline LIMIT only" in {
    def clients(sql: String): Map[String, ClientAggregation] =
      Parser(sql) match {
        case Right(single: SingleSearch) =>
          single.sqlAggregations.map { case (k, v) => k -> sqlAggregationToClientAggregation(v) }
        case other => fail(s"$other")
      }
    clients("SELECT ARRAY_AGG(id) AS l FROM t")("l").completeList shouldBe true
    clients("SELECT ARRAY_AGG(id) AS l FROM t LIMIT 100")("l").completeList shouldBe true
    clients("SELECT id, ARRAY_AGG(id) OVER (PARTITION BY p LIMIT 100) AS l FROM t")(
      "l"
    ).completeList shouldBe false
    clients("SELECT id, FIRST_VALUE(id) OVER (PARTITION BY p ORDER BY id) AS f FROM t")(
      "f"
    ).completeList shouldBe false
    clients("SELECT COUNT(*) AS c FROM t")("c").completeList shouldBe false
  }

  "The truncation message" should "carry no work-item id" in {
    truncatedListMessage("id", 150, 100) shouldBe truncated
    truncatedListMessage("id", 150, 100) should not include "TF-"
  }
}
