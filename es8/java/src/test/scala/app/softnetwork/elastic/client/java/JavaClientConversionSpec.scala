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

import app.softnetwork.elastic.client.ElasticConfig
import app.softnetwork.elastic.sql.serialization.JacksonConfig
import co.elastic.clients.elasticsearch._types.aggregations.Aggregate
import co.elastic.clients.elasticsearch.core.{MsearchResponse, SearchResponse}
import co.elastic.clients.elasticsearch.core.msearch.MultiSearchResponseItem
import co.elastic.clients.elasticsearch.core.search.Hit
import co.elastic.clients.json.{JsonData, JsonpDeserializer}
import co.elastic.clients.json.jackson.JacksonJsonpMapper
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.{BigIntegerNode, ObjectNode}
import com.typesafe.config.ConfigFactory
import org.scalatest.matchers.should.Matchers
import org.scalatest.wordspec.AnyWordSpec

import _root_.java.io.StringReader
import _root_.java.math.BigInteger
import _root_.java.util.{Arrays, Collections, List => JList}

/** Pins the envelope contract of the single-parse hits path (softclient4es-arrow#160).
  *
  * The row parser (`ElasticConversion.parseSimpleHits`) reads exactly `_id`, `_index`, `_source`,
  * `_ignored`, `inner_hits` and `fields` per hit — `hitsToResponseNode` must provide those and may
  * omit everything else (`_index` names the hit's index in a several-valued cell's failure,
  * SCHEMA-6). A hit carrying `fields` keeps the transport's `_source` node and reads each `fields`
  * value once (TF-1d); a hit carrying `inner_hits` falls back to a full-fidelity node, and
  * `convertToTree` must produce the same tree `convertToJson` round-trips to.
  */
class JavaClientConversionSpec extends AnyWordSpec with Matchers {

  private object Companion extends JavaClientCompanion with JavaClientConversion {
    override def elasticConfig: ElasticConfig = ElasticConfig(ConfigFactory.load())
    def envelope(hits: JList[Hit[ObjectNode]]): ObjectNode = hitsToResponseNode(hits)
    def tree(hit: Hit[ObjectNode]): JsonNode = convertToTree(hit)
    def json(hit: Hit[ObjectNode]): String = convertToJson(hit)
    def searchTree(response: SearchResponse[ObjectNode]): JsonNode = searchResponseToTree(response)
    def msearchTree(response: MsearchResponse[ObjectNode]): JsonNode =
      msearchResponseToTree(response)
    def searchJson(response: SearchResponse[ObjectNode]): String = convertToJson(response)
  }

  private val mapper = JacksonConfig.objectMapper

  /* Real Elasticsearch 8.18.3 response bodies (index `tf1d_shapes`, 40 documents, the index
   * `JavaClientHitConversionSpec` builds), at most 3 hits each, bytes as recorded. Every 7th
   * document lacks `i` / `kw` / `d`, every 5th holds a malformed `dm` (`_ignored`), every 4th
   * multi-valued `mkw` / `mi`, every 6th `ln: null`; `ul` = 2^64 - 1 - id.
   */
  // ---- corpus (generated) ----
  // B1a: doc values incl. unsigned_long >= 2^63 (AC9)
  private val B1a: String =
    """{"took":43,"timed_out":false,"_shards":{"total":1,"successful":1,"skipped":0,"failed":0},"hits":{"total":{"value":40,"relation":"eq"},"max_score":null,"hits":[
      {"_index":"tf1d_shapes","_id":"1","_score":null,"_source":{"id":"s1"},"fields":{"ln":[1],"b":[false],"d":["1577923200000"],"f":[1.5],"i":[1],"dn":["2020-01-02T03:04:05.123456789Z"],"kw":["k1"],"l":[10000000000],"dbl":[1.1],"sf":[1.01],"ul":[18446744073709551614],"mkw":["c"],"mi":[1],"hf":[1.25]},"sort":[2]},
      {"_index":"tf1d_shapes","_id":"4","_score":null,"_source":{"id":"s4"},"fields":{"ln":[4],"b":[true],"d":["1578182400000"],"f":[4.5],"i":[4],"dn":["2020-01-02T03:04:05.123456789Z"],"kw":["k1"],"l":[40000000000],"dbl":[4.4],"sf":[4.01],"ul":[18446744073709551611],"mkw":["a","b"],"mi":[1,2,3],"hf":[4.25]},"sort":[11]},
      {"_index":"tf1d_shapes","_id":"7","_score":null,"_source":{"id":"s7"},"fields":{"ln":[7],"b":[false],"f":[7.5],"dn":["2020-01-02T03:04:05.123456789Z"],"l":[70000000000],"dbl":[7.700000000000001],"sf":[7.01],"ul":[18446744073709551608],"mkw":["c"],"mi":[7],"hf":[7.25]},"sort":[20]}
      ]}}"""

  // B1b: ip, geo_point, constant_keyword, ignore_malformed date
  private val B1b: String =
    """{"took":6,"timed_out":false,"_shards":{"total":1,"successful":1,"skipped":0,"failed":0},"hits":{"total":{"value":40,"relation":"eq"},"max_score":null,"hits":[
      {"_index":"tf1d_shapes","_id":"1","_score":null,"_source":{"id":"s1"},"fields":{"ip":["10.0.0.1"],"ck":["K"],"gp":["48.79999996628612, 2.2999999299645424"],"dm":["2021-01-01T00:00:00.000Z"]},"sort":[2]},
      {"_index":"tf1d_shapes","_id":"5","_score":null,"_ignored":["dm"],"_source":{"id":"s5"},"fields":{"ip":["10.0.0.5"],"ck":["K"],"gp":["48.79999996628612, 2.2999999299645424"]},"sort":[14]},
      {"_index":"tf1d_shapes","_id":"7","_score":null,"_source":{"id":"s7"},"fields":{"ip":["10.0.0.7"],"ck":["K"],"gp":["48.79999996628612, 2.2999999299645424"],"dm":["2021-01-01T00:00:00.000Z"]},"sort":[20]}
      ]}}"""

  // B1c: B1a's doc values without the unsigned_long
  private val B1c: String =
    """{"took":1,"timed_out":false,"_shards":{"total":1,"successful":1,"skipped":0,"failed":0},"hits":{"total":{"value":40,"relation":"eq"},"max_score":null,"hits":[
      {"_index":"tf1d_shapes","_id":"4","_score":null,"_source":{"id":"s4"},"fields":{"ln":[4],"b":[true],"d":["1578182400000"],"f":[4.5],"i":[4],"dn":["2020-01-02T03:04:05.123456789Z"],"kw":["k1"],"l":[40000000000],"dbl":[4.4],"sf":[4.01],"mkw":["a","b"],"mi":[1,2,3],"hf":[4.25]},"sort":[11]},
      {"_index":"tf1d_shapes","_id":"6","_score":null,"_source":{"id":"s6"},"fields":{"b":[true],"d":["1578355200000"],"f":[6.5],"i":[6],"dn":["2020-01-02T03:04:05.123456789Z"],"kw":["k0"],"l":[60000000000],"dbl":[6.6000000000000005],"sf":[6.01],"mkw":["c"],"mi":[6],"hf":[6.25]},"sort":[17]},
      {"_index":"tf1d_shapes","_id":"7","_score":null,"_source":{"id":"s7"},"fields":{"ln":[7],"b":[false],"f":[7.5],"dn":["2020-01-02T03:04:05.123456789Z"],"l":[70000000000],"dbl":[7.700000000000001],"sf":[7.01],"mkw":["c"],"mi":[7],"hf":[7.25]},"sort":[20]}
      ]}}"""

  // B2a: script fields: scalar return shapes
  private val B2a: String =
    """{"took":28,"timed_out":false,"_shards":{"total":1,"successful":1,"skipped":0,"failed":0},"hits":{"total":{"value":40,"relation":"eq"},"max_score":null,"hits":[
      {"_index":"tf1d_shapes","_id":"1","_score":null,"_source":{"id":"s1"},"fields":{"ss":["xs1"],"sd":[2.2],"sdt":["2020-01-02T00:00:00.000Z"],"si":[1],"sfl":[1.5],"sbig":[9223372036854775807],"sl":[10000000000],"sn":[null],"sb":[false]},"sort":[2]},
      {"_index":"tf1d_shapes","_id":"6","_score":null,"_source":{"id":"s6"},"fields":{"ss":["xs6"],"sd":[13.200000000000001],"sdt":["2020-01-07T00:00:00.000Z"],"si":[6],"sfl":[1.5],"sbig":[9223372036854775807],"sl":[60000000000],"sn":[null],"sb":[true]},"sort":[17]},
      {"_index":"tf1d_shapes","_id":"7","_score":null,"_source":{"id":"s7"},"fields":{"ss":["xs7"],"sd":[15.400000000000002],"sdt":[null],"si":[null],"sfl":[1.5],"sbig":[9223372036854775807],"sl":[70000000000],"sn":[null],"sb":[false]},"sort":[20]}
      ]}}"""

  // B2b: script fields: list / map / empty list
  private val B2b: String =
    """{"took":7,"timed_out":false,"_shards":{"total":1,"successful":1,"skipped":0,"failed":0},"hits":{"total":{"value":40,"relation":"eq"},"max_score":null,"hits":[
      {"_index":"tf1d_shapes","_id":"1","_score":null,"_source":{"id":"s1"},"fields":{"slist":[1,"a",null,2.5],"smap":[{"arr":[1,2],"k":1,"n":null}]},"sort":[2]},
      {"_index":"tf1d_shapes","_id":"2","_score":null,"_source":{"id":"s2"},"fields":{"slist":[1,"a",null,2.5],"smap":[{"arr":[1,2],"k":1,"n":null}]},"sort":[5]}
      ]}}"""

  // B3a: fields API `*`, _source:false (AC9)
  private val B3a: String =
    """{"took":13,"timed_out":false,"_shards":{"total":1,"successful":1,"skipped":0,"failed":0},"hits":{"total":{"value":40,"relation":"eq"},"max_score":null,"hits":[
      {"_index":"tf1d_shapes","_id":"1","_score":null,"fields":{"obj.a":["x1"],"b":[false],"ln":[1],"d":["2020-01-02T00:00:00.000Z"],"f":[1.5],"ip":["10.0.0.1"],"ck":["K"],"dm":["2021-01-01T00:00:00.000Z"],"gp":[{"coordinates":[2.3,48.8],"type":"Point"}],"i":[1],"dn":["2020-01-02T03:04:05.123456789Z"],"kw":["k1"],"l":[10000000000],"dbl":[1.1],"txt":["hello 1"],"sf":[1.01],"ul":[18446744073709551614],"mkw":["c"],"id":["s1"],"mi":[1],"obj.n":[1],"items":[{"p":["p1"],"q":[1],"u":[18446744073709551614]},{"p":["p2"],"q":[2],"u":[5]}],"hf":[1.25]},"sort":[2]},
      {"_index":"tf1d_shapes","_id":"5","_score":null,"_ignored":["dm"],"fields":{"obj.a":["x5"],"b":[false],"ln":[5],"d":["2020-01-06T00:00:00.000Z"],"f":[5.5],"ip":["10.0.0.5"],"ck":["K"],"gp":[{"coordinates":[2.3,48.8],"type":"Point"}],"i":[5],"dn":["2020-01-02T03:04:05.123456789Z"],"kw":["k2"],"l":[50000000000],"dbl":[5.5],"txt":["hello 5"],"sf":[5.01],"ul":[18446744073709551610],"mkw":["c"],"id":["s5"],"mi":[5],"obj.n":[5],"items":[{"p":["p1"],"q":[1],"u":[18446744073709551610]},{"p":["p2"],"q":[2],"u":[5]}],"hf":[5.25]},"ignored_field_values":{"dm":["not-a-date"]},"sort":[14]},
      {"_index":"tf1d_shapes","_id":"7","_score":null,"fields":{"obj.a":["x7"],"b":[false],"ln":[7],"f":[7.5],"ip":["10.0.0.7"],"ck":["K"],"dm":["2021-01-01T00:00:00.000Z"],"gp":[{"coordinates":[2.3,48.8],"type":"Point"}],"dn":["2020-01-02T03:04:05.123456789Z"],"l":[70000000000],"dbl":[7.700000000000001],"txt":["hello 7"],"sf":[7.01],"ul":[18446744073709551608],"mkw":["c"],"id":["s7"],"mi":[7],"obj.n":[7],"items":[{"p":["p1"],"q":[1],"u":[18446744073709551608]},{"p":["p2"],"q":[2],"u":[5]}],"hf":[7.25]},"sort":[20]}
      ]}}"""

  // B3b: fields API: formatted date, object, nested sub-field
  private val B3b: String =
    """{"took":3,"timed_out":false,"_shards":{"total":1,"successful":1,"skipped":0,"failed":0},"hits":{"total":{"value":40,"relation":"eq"},"max_score":null,"hits":[
      {"_index":"tf1d_shapes","_id":"1","_score":null,"_source":{"obj":{"a":"x1","n":1},"id":"s1"},"fields":{"obj.a":["x1"],"d":["1577923200000"],"obj.n":[1],"items":[{"p":["p1"]},{"p":["p2"]}]},"sort":[2]},
      {"_index":"tf1d_shapes","_id":"7","_score":null,"_source":{"obj":{"a":"x7","n":7},"id":"s7"},"fields":{"obj.a":["x7"],"obj.n":[7],"items":[{"p":["p1"]},{"p":["p2"]}]},"sort":[20]}
      ]}}"""

  // B3c: fields API, every type but unsigned_long
  private val B3c: String =
    """{"took":3,"timed_out":false,"_shards":{"total":1,"successful":1,"skipped":0,"failed":0},"hits":{"total":{"value":40,"relation":"eq"},"max_score":null,"hits":[
      {"_index":"tf1d_shapes","_id":"1","_score":null,"fields":{"obj.a":["x1"],"b":[false],"ln":[1],"d":["2020-01-02T00:00:00.000Z"],"f":[1.5],"ip":["10.0.0.1"],"ck":["K"],"dm":["2021-01-01T00:00:00.000Z"],"gp":[{"coordinates":[2.3,48.8],"type":"Point"}],"i":[1],"dn":["2020-01-02T03:04:05.123456789Z"],"kw":["k1"],"l":[10000000000],"dbl":[1.1],"txt":["hello 1"],"sf":[1.01],"mkw":["c"],"id":["s1"],"mi":[1],"obj.n":[1],"items":[{"p":["p1"],"q":[1]},{"p":["p2"],"q":[2]}],"hf":[1.25]},"sort":[2]},
      {"_index":"tf1d_shapes","_id":"5","_score":null,"_ignored":["dm"],"fields":{"obj.a":["x5"],"b":[false],"ln":[5],"d":["2020-01-06T00:00:00.000Z"],"f":[5.5],"ip":["10.0.0.5"],"ck":["K"],"gp":[{"coordinates":[2.3,48.8],"type":"Point"}],"i":[5],"dn":["2020-01-02T03:04:05.123456789Z"],"kw":["k2"],"l":[50000000000],"dbl":[5.5],"txt":["hello 5"],"sf":[5.01],"mkw":["c"],"id":["s5"],"mi":[5],"obj.n":[5],"items":[{"p":["p1"],"q":[1]},{"p":["p2"],"q":[2]}],"hf":[5.25]},"ignored_field_values":{"dm":["not-a-date"]},"sort":[14]},
      {"_index":"tf1d_shapes","_id":"7","_score":null,"fields":{"obj.a":["x7"],"b":[false],"ln":[7],"f":[7.5],"ip":["10.0.0.7"],"ck":["K"],"dm":["2021-01-01T00:00:00.000Z"],"gp":[{"coordinates":[2.3,48.8],"type":"Point"}],"dn":["2020-01-02T03:04:05.123456789Z"],"l":[70000000000],"dbl":[7.700000000000001],"txt":["hello 7"],"sf":[7.01],"mkw":["c"],"id":["s7"],"mi":[7],"obj.n":[7],"items":[{"p":["p1"],"q":[1]},{"p":["p2"],"q":[2]}],"hf":[7.25]},"sort":[20]}
      ]}}"""

  // B4: inner hits + fields (AC7)
  private val B4: String =
    """{"took":29,"timed_out":false,"_shards":{"total":1,"successful":1,"skipped":0,"failed":0},"hits":{"total":{"value":40,"relation":"eq"},"max_score":null,"hits":[
      {"_index":"tf1d_shapes","_id":"1","_score":null,"_source":{"id":"s1"},"fields":{"i":[1]},"sort":[2],"inner_hits":{"items":{"hits":{"total":{"value":2,"relation":"eq"},"max_score":1.0,"hits":[{"_index":"tf1d_shapes","_id":"1","_nested":{"field":"items","offset":0},"_score":1.0,"_source":{"p":"p1"},"fields":{"items.q":[1]}},{"_index":"tf1d_shapes","_id":"1","_nested":{"field":"items","offset":1},"_score":1.0,"_source":{"p":"p2"},"fields":{"items.q":[2]}}]}}}},
      {"_index":"tf1d_shapes","_id":"2","_score":null,"_source":{"id":"s2"},"fields":{"i":[2]},"sort":[5],"inner_hits":{"items":{"hits":{"total":{"value":2,"relation":"eq"},"max_score":1.0,"hits":[{"_index":"tf1d_shapes","_id":"2","_nested":{"field":"items","offset":0},"_score":1.0,"_source":{"p":"p1"},"fields":{"items.q":[1]}},{"_index":"tf1d_shapes","_id":"2","_nested":{"field":"items","offset":1},"_score":1.0,"_source":{"p":"p2"},"fields":{"items.q":[2]}}]}}}}
      ]}}"""

  // B5: fields + every section outside R + _ignored
  private val B5: String =
    """{"took":36,"timed_out":false,"_shards":{"total":1,"successful":1,"skipped":0,"failed":0},"hits":{"total":{"value":40,"relation":"eq"},"max_score":0.012270093,"hits":[
      {"_shard":"[tf1d_shapes][0]","_node":"PIarE-QFQy-j-vcI5XGn6w","_index":"tf1d_shapes","_id":"1","_version":1,"_seq_no":0,"_primary_term":1,"_score":0.012270093,"_source":{"id":"s1","dm":"2021-01-01"},"fields":{"i":[1]},"highlight":{"txt":["<em>hello</em> 1"]},"sort":["s1"],"matched_queries":["q1"],"_explanation":{"value":0.012270093,"description":"weight(txt:hello in 2) [PerFieldSimilarity], result of:","details":[{"value":0.012270093,"description":"score(freq=1.0), computed as boost * idf * tf from:","details":[{"value":2.2,"description":"boost","details":[]},{"value":0.012270093,"description":"idf, computed as log(1 + (N - n + 0.5) / (n + 0.5)) from:","details":[{"value":40,"description":"n, number of documents containing term","details":[]},{"value":40,"description":"N, total number of documents with field","details":[]}]},{"value":0.45454544,"description":"tf, computed as freq / (freq + k1 * (1 - b + b * dl / avgdl)) from:","details":[{"value":1.0,"description":"freq, occurrences of term within document","details":[]},{"value":1.2,"description":"k1, term saturation parameter","details":[]},{"value":0.75,"description":"b, length normalization parameter","details":[]},{"value":2.0,"description":"dl, length of field","details":[]},{"value":2.0,"description":"avgdl, average length of field","details":[]}]}]}]}},
      {"_shard":"[tf1d_shapes][0]","_node":"PIarE-QFQy-j-vcI5XGn6w","_index":"tf1d_shapes","_id":"10","_version":1,"_seq_no":9,"_primary_term":1,"_score":0.012270093,"_ignored":["dm"],"_source":{"id":"s10","dm":"not-a-date"},"fields":{"i":[10]},"highlight":{"txt":["<em>hello</em> 10"]},"sort":["s10"],"matched_queries":["q1"],"_explanation":{"value":0.012270093,"description":"weight(txt:hello in 29) [PerFieldSimilarity], result of:","details":[{"value":0.012270093,"description":"score(freq=1.0), computed as boost * idf * tf from:","details":[{"value":2.2,"description":"boost","details":[]},{"value":0.012270093,"description":"idf, computed as log(1 + (N - n + 0.5) / (n + 0.5)) from:","details":[{"value":40,"description":"n, number of documents containing term","details":[]},{"value":40,"description":"N, total number of documents with field","details":[]}]},{"value":0.45454544,"description":"tf, computed as freq / (freq + k1 * (1 - b + b * dl / avgdl)) from:","details":[{"value":1.0,"description":"freq, occurrences of term within document","details":[]},{"value":1.2,"description":"k1, term saturation parameter","details":[]},{"value":0.75,"description":"b, length normalization parameter","details":[]},{"value":2.0,"description":"dl, length of field","details":[]},{"value":2.0,"description":"avgdl, average length of field","details":[]}]}]}]}}
      ]}}"""

  // B6: no fields
  private val B6: String =
    """{"took":1,"timed_out":false,"_shards":{"total":1,"successful":1,"skipped":0,"failed":0},"hits":{"total":{"value":40,"relation":"eq"},"max_score":null,"hits":[
      {"_index":"tf1d_shapes","_id":"1","_score":null,"_source":{"id":"s1","i":1,"dm":"2021-01-01"},"sort":[2]},
      {"_index":"tf1d_shapes","_id":"5","_score":null,"_ignored":["dm"],"_source":{"id":"s5","i":5,"dm":"not-a-date"},"sort":[14]},
      {"_index":"tf1d_shapes","_id":"7","_score":null,"_source":{"id":"s7","dm":"2021-01-01"},"sort":[20]}
      ]}}"""

  // B7: numeric _source on a fields hit
  private val B7: String =
    """{"took":1,"timed_out":false,"_shards":{"total":1,"successful":1,"skipped":0,"failed":0},"hits":{"total":{"value":40,"relation":"eq"},"max_score":null,"hits":[
      {"_index":"tf1d_shapes","_id":"1","_score":null,"_source":{"id":"s1","b":false,"dbl":1.1,"ul":18446744073709551614,"f":1.5,"hf":1.25,"sf":1.01,"l":10000000000,"ln":1},"fields":{"i":[1]},"sort":[2]},
      {"_index":"tf1d_shapes","_id":"6","_score":null,"_source":{"id":"s6","b":true,"dbl":6.6000000000000005,"ul":18446744073709551609,"f":6.5,"hf":6.25,"sf":6.01,"l":60000000000,"ln":null},"fields":{"i":[6]},"sort":[17]},
      {"_index":"tf1d_shapes","_id":"7","_score":null,"_source":{"id":"s7","b":false,"dbl":7.700000000000001,"ul":18446744073709551608,"f":7.5,"hf":7.25,"sf":7.01,"l":70000000000,"ln":7},"sort":[20]}
      ]}}"""

  /** Bodies today's whole-hit conversion converts: the AC1 oracle. */
  private val treeComparable: Seq[(String, String)] =
    Seq(
      "B1b" -> B1b,
      "B1c" -> B1c,
      "B2a" -> B2a,
      "B2b" -> B2b,
      "B3b" -> B3b,
      "B3c" -> B3c,
      "B4"  -> B4,
      "B5"  -> B5,
      "B6"  -> B6,
      "B7"  -> B7
    )

  /** Bodies whose every hit holds an unsigned_long >= 2^63 in `fields` (AC9). */
  private val beyondLong: Seq[(String, String)] = Seq("B1a" -> B1a, "B3a" -> B3a)

  /** The msearch case's items (D8: B1c, B2a). */
  private val msearchItems: Seq[(String, String)] = Seq("B1c" -> B1c, "B2a" -> B2a)
  // ---- end of corpus ----

  /** R: every key the row parser reads per hit (TF-1d D1). */
  private val R = Seq("_id", "_index", "_source", "_ignored", "inner_hits", "fields")

  private def project(hit: JsonNode): ObjectNode = {
    val node = mapper.createObjectNode()
    R.foreach { key =>
      Option(hit.get(key)).foreach(value => node.set[JsonNode](key, value))
    }
    node
  }

  /** The transport's mapper and document deserializer (`new JacksonJsonpMapper()`,
    * `JsonpDeserializer.of(classOf[ObjectNode])`): `fields` values are buffered as the transport
    * buffers them.
    */
  private val transportMapper = new JacksonJsonpMapper()

  private def documents: JsonpDeserializer[ObjectNode] =
    JsonpDeserializer.of[ObjectNode](classOf[ObjectNode])

  private def hitsOf(body: String): JList[Hit[ObjectNode]] = {
    val parser = transportMapper.jsonProvider().createParser(new StringReader(body))
    try SearchResponse
      .createSearchResponseDeserializer[ObjectNode](documents)
      .deserialize(parser, transportMapper)
      .hits()
      .hits()
    finally parser.close()
  }

  /** A multi search response whose items are the given search response bodies. */
  private def msearchOf(bodies: Seq[String]): MsearchResponse[ObjectNode] = {
    val json = bodies
      .map(body => body.trim.dropRight(1) + ""","status":200}""")
      .mkString("""{"took":1,"responses":[""", ",", "]}")
    val parser = transportMapper.jsonProvider().createParser(new StringReader(json))
    try MsearchResponse
      .createMsearchResponseDeserializer[ObjectNode](documents)
      .deserialize(parser, transportMapper)
    finally parser.close()
  }

  private def rawHit(body: String, id: String): JsonNode = {
    val hits = mapper.readTree(body).path("hits").path("hits").elements()
    var found: JsonNode = null
    while (found == null && hits.hasNext) {
      val hit = hits.next()
      if (hit.path("_id").asText() == id) found = hit
    }
    withClue(s"no raw hit _id=$id: ")(found should not be null)
    found
  }

  /** AC1: on R, each envelope hit answers what the whole-hit conversion answers (class-sensitive
    * node equality), and a hit without `inner_hits` carries the transport's own `_source` node.
    */
  private def assertEnvelopeOnR(
    label: String,
    hits: JList[Hit[ObjectNode]],
    envelopeHits: JsonNode
  ): Unit = {
    envelopeHits.size() shouldBe hits.size()
    var i = 0
    while (i < hits.size()) {
      val hit = hits.get(i)
      val got = envelopeHits.get(i)
      withClue(s"$label hit _id=${hit.id()}: ") {
        project(got) shouldBe project(Companion.tree(hit))
        if (hit.innerHits().isEmpty) {
          if (hit.source() != null) got.get("_source") should be theSameInstanceAs hit.source()
          else got.has("_source") shouldBe false
        }
      }
      i += 1
    }
  }

  private def sourceNode(): ObjectNode = {
    val node = mapper.createObjectNode()
    node.put("name", "a")
    node.put("amount", 1.5)
    node
  }

  private def hitOf(
    id: Option[String],
    source: Option[ObjectNode],
    fields: Map[String, JsonData] = Map.empty
  ): Hit[ObjectNode] =
    Hit.of[ObjectNode] { builder =>
      builder.index("idx")
      id.foreach(builder.id)
      source.foreach(builder.source)
      fields.foreach { case (name, value) =>
        builder.fields(Collections.singletonMap(name, value))
      }
      builder
    }

  "hitsToResponseNode" should {

    "build the minimal envelope and re-parent the _source node untouched" in {
      val src = sourceNode()
      val envelope = Companion.envelope(Collections.singletonList(hitOf(Some("1"), Some(src))))

      val hits = envelope.path("hits").path("hits")
      hits.isArray shouldBe true
      hits.size() shouldBe 1
      val hitNode = hits.get(0)
      hitNode.path("_id").asText() shouldBe "1"
      hitNode.get("_source") should be theSameInstanceAs src
      // the hit's own index, never the statement's pattern (SCHEMA-6 D6)
      hitNode.path("_index").asText() shouldBe "idx"
    }

    "omit _id when the hit has none" in {
      val hitNode = Companion
        .envelope(Collections.singletonList(hitOf(None, Some(sourceNode()))))
        .path("hits")
        .path("hits")
        .get(0)
      hitNode.has("_id") shouldBe false
      hitNode.has("_source") shouldBe true
    }

    "omit _source when the hit has none" in {
      val hitNode = Companion
        .envelope(Collections.singletonList(hitOf(Some("2"), None)))
        .path("hits")
        .path("hits")
        .get(0)
      hitNode.path("_id").asText() shouldBe "2"
      hitNode.has("_source") shouldBe false
    }

    "carry the fields Elasticsearch ignored on the fast branch (SCHEMA-2, D8)" in {
      val src = sourceNode()
      val hit = Hit.of[ObjectNode] { builder =>
        builder.index("idx")
        builder.id("5")
        builder.source(src)
        builder.ignored("dm")
        builder
      }
      val hitNode = Companion
        .envelope(Collections.singletonList(hit))
        .path("hits")
        .path("hits")
        .get(0)
      hitNode.get("_source") should be theSameInstanceAs src
      hitNode.path("_ignored").isArray shouldBe true
      hitNode.path("_ignored").size() shouldBe 1
      hitNode.path("_ignored").get(0).asText() shouldBe "dm"
      // a hit Elasticsearch ignored nothing of carries no `_ignored`
      Companion
        .envelope(Collections.singletonList(hitOf(Some("6"), Some(sourceNode()))))
        .path("hits")
        .path("hits")
        .get(0)
        .has("_ignored") shouldBe false
    }

    "produce an empty hits array for no hits" in {
      val hits = Companion
        .envelope(Collections.emptyList[Hit[ObjectNode]]())
        .path("hits")
        .path("hits")
      hits.isArray shouldBe true
      hits.size() shouldBe 0
    }

    "preserve explicit nulls in _source" in {
      val src = mapper.createObjectNode()
      src.putNull("maybe")
      val hitNode = Companion
        .envelope(Collections.singletonList(hitOf(Some("3"), Some(src))))
        .path("hits")
        .path("hits")
        .get(0)
      hitNode.path("_source").get("maybe").isNull shouldBe true
    }

    "re-parent _source and read fields once (TF-1d)" in {
      val src = sourceNode()
      val hit = hitOf(Some("4"), Some(src), fields = Map("f" -> JsonData.of("v")))
      val hitNode = Companion
        .envelope(Collections.singletonList(hit))
        .path("hits")
        .path("hits")
        .get(0)
      hitNode.path("_id").asText() shouldBe "4"
      hitNode.path("_index").asText() shouldBe "idx"
      hitNode.path("fields").path("f").asText() shouldBe "v"
      hitNode.get("_source") should be theSameInstanceAs src
    }

    "convert a fields value the transport did not buffer as today (TF-1d)" in {
      val src = sourceNode()
      val hit = Hit.of[ObjectNode] { builder =>
        builder.index("idx")
        builder.id("7")
        builder.source(src)
        builder.fields(Collections.singletonMap("f", JsonData.of("v")))
        builder.fields(Collections.singletonMap("g", JsonData.of(Arrays.asList(1, 2))))
        builder
      }
      val hitNode = Companion
        .envelope(Collections.singletonList(hit))
        .path("hits")
        .path("hits")
        .get(0)
      project(hitNode) shouldBe project(Companion.tree(hit))
      hitNode.path("fields").path("g").size() shouldBe 2
      hitNode.get("_source") should be theSameInstanceAs src
    }

    treeComparable.foreach { case (name, body) =>
      s"answer on R what the whole-hit conversion answers, for body $name (TF-1d)" in {
        val hits = hitsOf(body)
        hits.size() should be > 0
        assertEnvelopeOnR(name, hits, Companion.envelope(hits).path("hits").path("hits"))
      }
    }

    beyondLong.foreach { case (name, body) =>
      s"read a fields integer beyond the long range, for body $name (TF-1d)" in {
        val hits = hitsOf(body)
        hits.size() should be > 0
        val envelopeHits = Companion.envelope(hits).path("hits").path("hits")
        envelopeHits.size() shouldBe hits.size()
        var i = 0
        while (i < hits.size()) {
          val hit = hits.get(i)
          val ul = envelopeHits.get(i).path("fields").path("ul")
          withClue(s"$name hit _id=${hit.id()}: ") {
            ul shouldBe rawHit(body, hit.id()).path("fields").path("ul")
            ul.size() shouldBe 1
            ul.get(0) shouldBe a[BigIntegerNode]
            ul.get(0).bigIntegerValue() shouldBe
            new BigInteger("18446744073709551615").subtract(new BigInteger(hit.id()))
          }
          i += 1
        }
      }
    }

    "keep the whole-hit conversion for a hit with inner hits (TF-1d)" in {
      val hits = hitsOf(B4)
      hits.size() should be > 0
      val envelopeHits = Companion.envelope(hits).path("hits").path("hits")
      envelopeHits.size() shouldBe hits.size()
      var i = 0
      while (i < hits.size()) {
        hits.get(i).innerHits().isEmpty shouldBe false
        envelopeHits.get(i) shouldBe Companion.tree(hits.get(i))
        i += 1
      }
    }
  }

  "convertToTree" should {
    "produce the same tree convertToJson round-trips to" in {
      val hit = hitOf(Some("5"), Some(sourceNode()), fields = Map("f" -> JsonData.of("v")))
      Companion.tree(hit) shouldBe mapper.readTree(Companion.json(hit))
    }
  }

  private def searchResponseOf(
    hits: JList[Hit[ObjectNode]],
    aggregations: Map[String, Aggregate] = Map.empty
  ): SearchResponse[ObjectNode] =
    SearchResponse.of[ObjectNode] { builder =>
      builder
        .took(1)
        .timedOut(false)
        .shards(s => s.total(1).successful(1).failed(0))
        .hits(h => h.hits(hits))
      aggregations.foreach { case (name, aggregate) => builder.aggregations(name, aggregate) }
      builder
    }

  "searchResponseToTree" should {

    "re-parent hits through the minimal envelope when the response has no aggregations" in {
      val src = sourceNode()
      val tree = Companion.searchTree(
        searchResponseOf(Collections.singletonList(hitOf(Some("1"), Some(src))))
      )
      val hitNode = tree.path("hits").path("hits").get(0)
      hitNode.path("_id").asText() shouldBe "1"
      hitNode.get("_source") should be theSameInstanceAs src
      tree.has("took") shouldBe false
    }

    "keep the exact convertToJson shape when aggregations are present" in {
      val response = searchResponseOf(
        Collections.singletonList(hitOf(Some("1"), Some(sourceNode()))),
        aggregations = Map("avg_price" -> Aggregate.of(a => a.avg(v => v.value(2.5))))
      )
      // normalize both sides through the same parse: the token-level tree may carry
      // LongNode/IntNode artifacts that are value-equal but not node-class-equal
      mapper.readTree(Companion.searchTree(response).toString) shouldBe
      mapper.readTree(Companion.searchJson(response))
    }
  }

  "msearchResponseToTree" should {

    "rebuild the responses array with per-item envelopes and full-fidelity failures" in {
      val src = sourceNode()
      val response = MsearchResponse.of[ObjectNode] { builder =>
        builder
          .took(1)
          .responses(
            MultiSearchResponseItem.of[ObjectNode](item =>
              item.result(r =>
                r.took(1)
                  .timedOut(false)
                  .shards(s => s.total(1).successful(1).failed(0))
                  .hits(h => h.hits(Collections.singletonList(hitOf(Some("1"), Some(src)))))
                  .status(200)
              )
            ),
            MultiSearchResponseItem.of[ObjectNode](item =>
              item.failure(f =>
                f.error(e => e.`type`("search_phase_execution_exception").reason("boom"))
                  .status(500)
              )
            )
          )
      }

      val tree = Companion.msearchTree(response)
      val responses = tree.path("responses")
      responses.isArray shouldBe true
      responses.size() shouldBe 2

      val first = responses.get(0)
      first.path("hits").path("hits").get(0).get("_source") should be theSameInstanceAs src

      val second = responses.get(1)
      second.path("error").path("reason").asText() shouldBe "boom"
      second.path("status").asInt() shouldBe 500
    }

    "answer on R what the whole-hit conversion answers, for every item (TF-1d)" in {
      val response = msearchOf(msearchItems.map(_._2))
      val responses = Companion.msearchTree(response).path("responses")
      responses.size() shouldBe msearchItems.size
      var k = 0
      while (k < msearchItems.size) {
        val item = response.responses().get(k)
        item.isResult shouldBe true
        val hits = item.result().hits().hits()
        hits.size() should be > 0
        assertEnvelopeOnR(
          s"msearch item $k (${msearchItems(k)._1})",
          hits,
          responses.get(k).path("hits").path("hits")
        )
        k += 1
      }
    }
  }
}
