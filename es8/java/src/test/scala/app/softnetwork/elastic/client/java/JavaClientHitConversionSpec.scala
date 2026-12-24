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

package app.softnetwork.elastic.client.java

import app.softnetwork.elastic.scalatest.ElasticDockerTestKit
import app.softnetwork.elastic.sql.serialization.JacksonConfig
import co.elastic.clients.elasticsearch.core.{
  MsearchRequest,
  MsearchResponse,
  SearchRequest,
  SearchResponse
}
import co.elastic.clients.elasticsearch.core.msearch.{
  MultisearchBody,
  MultisearchHeader,
  RequestItem
}
import co.elastic.clients.elasticsearch.core.search.Hit
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.{BigIntegerNode, ObjectNode}
import com.typesafe.config.Config
import org.apache.http.entity.ContentType
import org.apache.http.nio.entity.NStringEntity
import org.apache.http.util.EntityUtils
import org.elasticsearch.client.Request
import org.scalatest.flatspec.AnyFlatSpecLike
import org.scalatest.matchers.should.Matchers
import org.slf4j.{Logger, LoggerFactory}

import _root_.java.io.StringReader
import _root_.java.math.BigInteger
import _root_.java.nio.charset.StandardCharsets
import _root_.java.util.{Arrays, Collections, List => JList, Locale}

/** The single-parse hit envelope on real Elasticsearch 8 hits (TF-1d).
  *
  * Every hit the row parser reads goes through `hitsToResponseNode`. On R (`_id`, `_index`,
  * `_source`, `_ignored`, `inner_hits`, `fields`: every key the row parser reads per hit), each
  * envelope hit answers what the whole-hit conversion (`convertToTree(hit)`) answers, node classes
  * included; a hit without `inner_hits` carries the transport's own `_source` node; a hit with
  * `inner_hits` keeps the whole-hit conversion; and a `fields` integer beyond the long range (an
  * `unsigned_long` doc value >= 2^63, on which the whole-hit conversion throws) answers the raw
  * body's value. Bodies: doc values of every mapped type, script fields, the `fields` API, inner
  * hits, every hit section outside R, numeric `_source`, and one multi search.
  */
class JavaClientHitConversionSpec extends AnyFlatSpecLike with ElasticDockerTestKit with Matchers {

  lazy val log: Logger = LoggerFactory.getLogger(getClass.getName)

  private class Client(conf: Config) extends JavaClientApi {
    override def config: Config = conf
    def searchTree(response: SearchResponse[ObjectNode]): JsonNode = searchResponseToTree(response)
    def msearchTree(response: MsearchResponse[ObjectNode]): JsonNode =
      msearchResponseToTree(response)
    def tree(hit: Hit[ObjectNode]): JsonNode = convertToTree(hit)
  }

  private lazy val client = new Client(elasticConfig)

  private val mapper = JacksonConfig.objectMapper

  private val Index = "tf1d_shapes"

  private val Docs = 40

  /** The documents holding `i` (every 7th lacks it): on a body whose only doc value is `i`, the
    * hits with `fields`.
    */
  private val DocsWithI = (1 to Docs).count(_ % 7 != 0)

  private val Mapping =
    """{"properties":{"id":{"type":"keyword"},"kw":{"type":"keyword"},"i":{"type":"integer"},"l":{"type":"long"},"ln":{"type":"long"},"ul":{"type":"unsigned_long"},"f":{"type":"float"},"hf":{"type":"half_float"},"sf":{"type":"scaled_float","scaling_factor":100},"dbl":{"type":"double"},"b":{"type":"boolean"},"d":{"type":"date"},"dn":{"type":"date_nanos"},"dm":{"type":"date","ignore_malformed":true},"ip":{"type":"ip"},"gp":{"type":"geo_point"},"ck":{"type":"constant_keyword","value":"K"},"txt":{"type":"text"},"mkw":{"type":"keyword"},"mi":{"type":"integer"},"obj":{"properties":{"a":{"type":"keyword"},"n":{"type":"integer"}}},"items":{"type":"nested","properties":{"p":{"type":"keyword"},"q":{"type":"integer"},"u":{"type":"unsigned_long"}}}}}"""

  private val UlMax = BigInt("18446744073709551615")

  /** Every 7th document lacks `i` / `kw` / `d`, every 5th holds a malformed `dm` (`_ignored`),
    * every 4th multi-valued `mkw` / `mi`, every 6th `ln: null`; `ul` = 2^64 - 1 - i.
    */
  private def doc(i: Int): String = {
    val sb = new StringBuilder
    sb.append(
      s"""{"id":"s$i","b":${i % 2 == 0},"dbl":${i * 1.1},"ul":${UlMax - i},"f":${i + 0.5},"hf":${i + 0.25},"sf":${i + 0.01},"l":${i * 10000000000L},"dn":"2020-01-02T03:04:05.123456789Z","ip":"10.0.0.$i","gp":{"lat":48.8,"lon":2.3},"txt":"hello $i","obj":{"a":"x$i","n":$i},"items":[{"p":"p1","q":1,"u":${UlMax - i}},{"p":"p2","q":2,"u":5}]"""
    )
    if (i % 7 != 0)
      sb.append(
        s""","i":$i,"kw":"k${i % 3}","d":"2020-01-${"%02d".formatLocal(Locale.ROOT, i % 28 + 1)}""""
      )
    sb.append(if (i % 5 == 0) ""","dm":"not-a-date"""" else ""","dm":"2021-01-01"""")
    if (i % 4 == 0) sb.append(""","mkw":["a","b"],"mi":[1,2,3]""")
    else sb.append(s""","mkw":"c","mi":$i""")
    if (i % 6 == 0) sb.append(""","ln":null""") else sb.append(s""","ln":$i""")
    sb.append("}")
    sb.toString
  }

  private def http(method: String, path: String, body: String, contentType: String): String = {
    val request = new Request(method, path)
    request.setEntity(
      new NStringEntity(body, ContentType.create(contentType, StandardCharsets.UTF_8))
    )
    EntityUtils.toString(restClient.performRequest(request).getEntity)
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    deleteIndex(Index)
    http(
      "PUT",
      s"/$Index",
      s"""{"settings":{"number_of_shards":1,"number_of_replicas":0},"mappings":$Mapping}""",
      "application/json"
    )
    val bulk = new StringBuilder
    (1 to Docs).foreach { i =>
      bulk.append(s"""{"index":{"_id":"$i"}}""").append('\n').append(doc(i)).append('\n')
    }
    val response =
      http("POST", s"/$Index/_bulk?refresh=true", bulk.toString, "application/x-ndjson")
    assert(!mapper.readTree(response).path("errors").asBoolean(true), response.take(500))
  }

  // The request bodies (the client refuses the `_source` array form: object form everywhere).
  private val B1a =
    """{"size":100,"_source":{"includes":["id"]},"sort":["_doc"],"docvalue_fields":["kw","i","l","ln","ul","f","hf","sf","dbl","b",{"field":"d","format":"epoch_millis"},"dn","mkw","mi"]}"""
  private val B1b =
    """{"size":100,"_source":{"includes":["id"]},"sort":["_doc"],"docvalue_fields":["ip","gp","ck","dm"]}"""
  private val B1c =
    """{"size":100,"_source":{"includes":["id"]},"sort":["_doc"],"docvalue_fields":["kw","i","l","ln","f","hf","sf","dbl","b",{"field":"d","format":"epoch_millis"},"dn","mkw","mi"]}"""
  private val B2a =
    """{"size":100,"_source":{"includes":["id"]},"sort":["_doc"],"script_fields":{"si":{"script":{"source":"doc['i'].size()==0 ? null : doc['i'].value"}},"sl":{"script":{"source":"doc['l'].value"}},"sd":{"script":{"source":"doc['dbl'].value * 2"}},"sfl":{"script":{"source":"(float) 1.5"}},"ss":{"script":{"source":"'x' + doc['id'].value"}},"sb":{"script":{"source":"doc['b'].value"}},"sn":{"script":{"source":"null"}},"sbig":{"script":{"source":"Long.MAX_VALUE"}},"sdt":{"script":{"source":"doc['d'].size()==0 ? null : doc['d'].value"}}}}"""
  private val B2b =
    """{"size":100,"_source":{"includes":["id"]},"sort":["_doc"],"script_fields":{"slist":{"script":{"source":"[1, 'a', null, 2.5]"}},"smap":{"script":{"source":"['k': 1, 'n': null, 'arr': [1, 2]]"}},"sempty":{"script":{"source":"[]"}}}}"""
  private val B3a = """{"size":100,"_source":false,"sort":["_doc"],"fields":["*"]}"""
  private val B3c =
    """{"size":100,"_source":false,"sort":["_doc"],"fields":["id","kw","i","l","ln","f","hf","sf","dbl","b","d","dn","dm","ip","gp","ck","txt","mkw","mi","obj.*","items.p","items.q"]}"""
  private val B4 =
    """{"size":100,"_source":{"includes":["id"]},"sort":["_doc"],"docvalue_fields":["i"],"query":{"nested":{"path":"items","query":{"match_all":{}},"inner_hits":{"_source":{"includes":["items.p"]},"docvalue_fields":["items.q"]}}}}"""
  private val B5 =
    """{"size":100,"_source":{"includes":["id","dm"]},"docvalue_fields":["i"],"track_scores":true,"sort":[{"id":{"order":"asc"}}],"version":true,"seq_no_primary_term":true,"explain":true,"highlight":{"fields":{"txt":{}}},"query":{"bool":{"should":[{"match":{"txt":{"query":"hello","_name":"q1"}}}],"minimum_should_match":0}}}"""
  private val B6 = """{"size":100,"_source":{"includes":["id","dm","i"]},"sort":["_doc"]}"""
  private val B7 =
    """{"size":100,"_source":{"includes":["id","f","hf","sf","dbl","l","ul","b","ln"]},"sort":["_doc"],"docvalue_fields":["i"]}"""

  private val bodies: Seq[(String, String)] = Seq(
    "B1a" -> B1a,
    "B1b" -> B1b,
    "B1c" -> B1c,
    "B2a" -> B2a,
    "B2b" -> B2b,
    "B3a" -> B3a,
    "B3c" -> B3c,
    "B4"  -> B4,
    "B5"  -> B5,
    "B6"  -> B6,
    "B7"  -> B7
  )

  private def search(body: String): SearchResponse[ObjectNode] =
    client
      .apply()
      .search(
        new SearchRequest.Builder()
          .index(Collections.singletonList(Index))
          .withJson(new StringReader(body))
          .build(),
        classOf[ObjectNode]
      )

  private def msearch(items: Seq[String]): MsearchResponse[ObjectNode] = {
    val requests = items.map { body =>
      new RequestItem.Builder()
        .header(new MultisearchHeader.Builder().index(Collections.singletonList(Index)).build())
        .body(new MultisearchBody.Builder().withJson(new StringReader(body)).build())
        .build()
    }
    client
      .apply()
      .msearch(
        new MsearchRequest.Builder().searches(Arrays.asList(requests: _*)).build(),
        classOf[ObjectNode]
      )
  }

  /** The raw response body of the same request, read by the mapper the conversion reads with. */
  private def raw(body: String): JsonNode =
    mapper.readTree(http("POST", s"/$Index/_search", body, "application/json"))

  /** R: every key the row parser reads per hit. */
  private val R = Seq("_id", "_index", "_source", "_ignored", "inner_hits", "fields")

  private def project(hit: JsonNode): ObjectNode = {
    val node = mapper.createObjectNode()
    R.foreach { key =>
      Option(hit.get(key)).foreach(value => node.set[JsonNode](key, value))
    }
    node
  }

  private def rawHits(raw: JsonNode): Map[String, JsonNode] = {
    val it = raw.path("hits").path("hits").elements()
    var byId = Map.empty[String, JsonNode]
    while (it.hasNext) {
      val hit = it.next()
      byId += hit.path("_id").asText() -> hit
    }
    byId
  }

  /** Each envelope hit against its oracle: the whole-hit conversion on R (and whole, for a hit with
    * inner hits); the raw body's `fields.ul` where the whole-hit conversion throws.
    */
  private def check(
    label: String,
    hits: JList[Hit[ObjectNode]],
    envelopeHits: JsonNode,
    raw: JsonNode
  ): Unit = {
    hits.size() shouldBe Docs
    envelopeHits.size() shouldBe hits.size()
    val rawById = rawHits(raw)
    var i = 0
    while (i < hits.size()) {
      val hit = hits.get(i)
      val got = envelopeHits.get(i)
      val rawUl = rawById.get(hit.id()).map(_.path("fields").path("ul"))
      withClue(s"$label hit _id=${hit.id()}: ") {
        rawUl.isDefined shouldBe true
        if (!hit.innerHits().isEmpty) got shouldBe client.tree(hit)
        else {
          if (hit.source() != null) got.get("_source") should be theSameInstanceAs hit.source()
          else got.has("_source") shouldBe false
          rawUl.get match {
            case ul if ul.isMissingNode => project(got) shouldBe project(client.tree(hit))
            case ul =>
              got.path("fields").path("ul") shouldBe ul
              got.path("fields").path("ul").get(0) shouldBe a[BigIntegerNode]
              got.path("fields").path("ul").get(0).bigIntegerValue() shouldBe
              new BigInteger("18446744073709551615").subtract(new BigInteger(hit.id()))
          }
        }
      }
      i += 1
    }
  }

  private def count(hits: JList[Hit[ObjectNode]])(p: Hit[ObjectNode] => Boolean): Int = {
    var n = 0
    hits.forEach(hit => if (p(hit)) n += 1)
    n
  }

  behavior of "hitsToResponseNode on real Elasticsearch 8 hits (TF-1d)"

  bodies.foreach { case (name, body) =>
    it should s"answer on R what the whole-hit conversion answers, for body $name" in {
      val response = search(body)
      val hits = response.hits().hits()
      // the population is the one the body names: hits with `fields` (none on B6; on B4, B5 and
      // B7, whose only doc value is `i`, the hits holding `i`), inner hits (B4)
      val withFields = name match {
        case "B6"               => 0
        case "B4" | "B5" | "B7" => DocsWithI
        case _                  => Docs
      }
      count(hits)(!_.fields().isEmpty) shouldBe withFields
      count(hits)(!_.innerHits().isEmpty) shouldBe (if (name == "B4") Docs else 0)
      check(name, hits, client.searchTree(response).path("hits").path("hits"), raw(body))
    }
  }

  it should "answer on R what the whole-hit conversion answers, for every msearch item" in {
    val items = Seq("B1c" -> B1c, "B2a" -> B2a, "B1a" -> B1a)
    val response = msearch(items.map(_._2))
    val responses = client.msearchTree(response).path("responses")
    responses.size() shouldBe items.size
    items.zipWithIndex.foreach { case ((name, body), k) =>
      val item = response.responses().get(k)
      item.isResult shouldBe true
      check(
        s"msearch item $k ($name)",
        item.result().hits().hits(),
        responses.get(k).path("hits").path("hits"),
        raw(body)
      )
    }
  }
}
