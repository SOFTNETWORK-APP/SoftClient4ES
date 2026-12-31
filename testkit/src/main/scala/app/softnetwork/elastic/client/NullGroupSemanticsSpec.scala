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

import akka.NotUsed
import akka.stream.scaladsl.Source
import app.softnetwork.elastic.client.bulk._
import app.softnetwork.elastic.client.result.{
  DmlResult,
  ElasticFailure,
  ElasticResult,
  ElasticSuccess,
  QueryResult,
  SQLResult
}
import app.softnetwork.elastic.scalatest.ElasticTestKit
import app.softnetwork.elastic.sql.Value
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.{CreateTable, SelectStatement}
import app.softnetwork.elastic.sql.schema.{
  copyableSettings,
  mapper,
  CompositeKey,
  PrimaryKeyProcessor,
  Table,
  TableType
}
import org.apache.http.entity.ContentType
import org.apache.http.nio.entity.NStringEntity
import org.apache.http.util.EntityUtils
import org.elasticsearch.client.{Request, ResponseException}

import scala.collection.immutable.ListMap
import scala.collection.mutable.ArrayBuffer
import scala.concurrent.Await
import scala.concurrent.duration._
import scala.language.implicitConversions

/** A GROUP BY's NULL group and a window's NULL partition (story TF-2c), on a real cluster: every
  * expected row is the answer DuckDB 1.5.5 gives for the same statement over the same documents.
  *
  * The documents with no value for a key -- the field absent, an explicit `null`, an object path
  * whose object is absent or holds `null`, a nested item without it -- form ONE group whose key is
  * NULL, as SQL's GROUP BY does. Before, the `terms` level built no bucket for them and their rows
  * were dropped, HTTP 200. The NULL group sorts LAST under ASC and under DESC, a window partition
  * over a NULL key holds those rows, `NOT IN` / `ALL` over a subquery read its NULL, and a write
  * keeps the row -- or, into a PRIMARY KEY, refuses the statement by name.
  *
  * The differences with DuckDB, each asserted as such:
  *   - a SUM over no value answers 0 (SUM's documented rule) where DuckDB answers NULL: every SUM
  *     of the population is aliased `s`;
  *   - the text of a date key is not compared (`Dated`), its NULL group and the counts are;
  *   - a `keyword` value over its `ignore_above` has no doc value, so it groups as NULL (`ka`, the
  *     expected rows say so);
  *   - LIMIT without ORDER BY picks no defined groups: the count, and each row is one of the whole
  *     answer's (`Counted`).
  *
  * Each statement runs as written and, when it has no LIMIT, with `LIMIT 1000` appended. Fixtures
  * `ngs_*` and `group_by_completeness_nulls`, loaded on first use: a runner mixes
  * `ElasticDockerTestKit` in last, and its `beforeAll` does not call this trait's.
  */
trait NullGroupSemanticsSpec extends GatewayIntegrationTestKit {
  self: ElasticTestKit =>

  private lazy val api: ElasticClientApi = client.asInstanceOf[ElasticClientApi]

  private def exec(sql: String): ElasticResult[QueryResult] =
    Await.result(client.run(sql), 60.seconds)

  private def run(sql: String): ElasticResult[QueryResult] = {
    fixtures
    exec(sql)
  }

  private def ddl(sql: String): Unit = exec(sql) match {
    case ElasticSuccess(_)     =>
    case ElasticFailure(error) => fail(s"[$sql] failed: ${error.message}")
  }

  private def rows(sql: String): Seq[Map[String, Any]] = run(sql) match {
    case ElasticFailure(error) => fail(s"[$sql] failed: ${error.message}")
    case ok                    => collectRows(System.nanoTime(), ok)
  }

  // ---- fixtures ---------------------------------------------------------------------------------

  private val oneShard = """{"number_of_shards": 1, "number_of_replicas": 0}"""

  private val threeShards = """{"number_of_shards": 3, "number_of_replicas": 0}"""

  private def load(index: String, settings: String, mapping: String, docs: List[String]): Unit = {
    api.deleteIndex(index)
    withClue(s"create $index: ")(api.createIndex(index, settings = settings).get shouldBe true)
    withClue(s"map $index: ")(api.setMapping(index, mapping).get shouldBe true)
    implicit val bulkOptions: BulkOptions = BulkOptions(defaultIndex = index, logEvery = 100000)
    implicit def listToSource[T](list: List[T]): Source[T, NotUsed] =
      Source.fromIterator(() => list.iterator)
    api.bulk[String](docs, identity, idKey = Some(Set("id"))) match {
      case ElasticSuccess(_)     =>
      case ElasticFailure(error) => fail(s"bulk into $index failed: ${error.message}")
    }
    api.refresh(index)
  }

  private val wMapping =
    """{"properties":{"id":{"type":"keyword"},"n":{"type":"integer"},"x":{"type":"double"},""" +
    """"pz":{"type":"keyword"},"pk":{"type":"keyword"},"g":{"type":"keyword"},"d":{"type":"date"},""" +
    """"addr":{"properties":{"city":{"type":"keyword"}}}}}"""

  /** `pz`: absent (w5), an explicit null (w6); `g`: an explicit null (w6), absent (w8); `n`: absent
    * (w7), an explicit null (w8); `addr.city`: the object absent (w4), a null member (w6).
    */
  private val wDocs: List[String] = List(
    """{"id":"w1","n":1,"x":1.5,"pz":"a","pk":"k1","g":"x","d":"2024-01-31","addr":{"city":"paris"}}""",
    """{"id":"w2","n":2,"x":2.5,"pz":"a","pk":"k2","g":"y","d":"2024-01-31","addr":{"city":"paris"}}""",
    """{"id":"w3","n":4,"x":null,"pz":"b","pk":"k1","g":"x","d":"2024-02-01","addr":{"city":"lyon"}}""",
    """{"id":"w4","n":8,"x":4.0,"pz":"b","pk":"k2","g":"y","d":"2024-02-01"}""",
    """{"id":"w5","n":16,"x":5.0,"pk":"k1","g":"x","addr":{"city":"lyon"}}""",
    """{"id":"w6","n":32,"x":6.0,"pz":null,"pk":"k3","g":null,"d":"2024-03-01","addr":{"city":null}}""",
    """{"id":"w7","x":7.0,"pz":"a","pk":"k3","g":"x","d":"2024-01-31","addr":{"city":"paris"}}""",
    """{"id":"w8","n":null,"x":8.0,"pz":"c","pk":"k1","d":"2024-03-01","addr":{"city":"marseille"}}"""
  )

  private val sMapping =
    """{"properties":{"id":{"type":"keyword"},"n":{"type":"integer"},"pz":{"type":"keyword"}}}"""

  private val sDocs: List[String] = List(
    """{"id":"s1","n":1,"pz":"a"}""",
    """{"id":"s2","n":2,"pz":"a"}""",
    """{"id":"s3","n":4,"pz":"b"}""",
    """{"id":"s4","n":8}"""
  )

  private val tMapping =
    """{"properties":{"id":{"type":"keyword"},"kw":{"type":"keyword"},"i":{"type":"integer"},""" +
    """"l":{"type":"long"},"x":{"type":"double"},"b":{"type":"boolean"},"ip":{"type":"ip"},""" +
    """"d":{"type":"date"},"ka":{"type":"keyword","ignore_above":3}}}"""

  /** Per column: a value, another value, an explicit null (t3), absent (t4), the empty / zero /
    * false value (t5), and `ka` 'abcd' over its `ignore_above` (t2).
    */
  private val tDocs: List[String] = List(
    """{"id":"t1","kw":"a","i":1,"l":10000000000,"x":1.5,"b":true,"ip":"10.0.0.1","d":"2024-01-31","ka":"abc"}""",
    """{"id":"t2","kw":"a","i":2,"l":2,"x":2.5,"b":false,"ip":"10.0.0.2","d":"2024-02-01","ka":"abcd"}""",
    """{"id":"t3","kw":null,"i":null,"l":null,"x":null,"b":null,"ip":null,"d":null,"ka":null}""",
    """{"id":"t4"}""",
    """{"id":"t5","kw":"","i":0,"l":0,"x":0.0,"b":false,"ip":"::1","d":"2024-01-31","ka":""}""",
    """{"id":"t6","kw":"b","i":1,"l":10000000000,"x":1.5,"b":true,"ip":"10.0.0.1","d":"2024-03-01","ka":"ef"}"""
  )

  private val nMapping =
    """{"properties":{"id":{"type":"keyword"},"cat":{"type":"keyword"},""" +
    """"items":{"type":"nested","properties":{"sku":{"type":"keyword"},"qty":{"type":"integer"}}}}}"""

  private val nDocs: List[String] = List(
    """{"id":"n1","cat":"a","items":[{"sku":"a","qty":1},{"sku":null,"qty":2}]}""",
    """{"id":"n2","cat":"b","items":[{"sku":"b","qty":3}]}""",
    """{"id":"n3","items":[{"sku":"a","qty":4},{"qty":5}]}""",
    """{"id":"n4","cat":"a"}""",
    """{"id":"n5","cat":"c","items":[]}"""
  )

  private val hkMapping =
    """{"properties":{"id":{"type":"keyword"},"s":{"type":"keyword"},"n":{"type":"integer"},""" +
    """"x":{"type":"double"},"d":{"type":"date"}}}"""

  /** GroupByCompletenessSpec's `group_by_having_keys` documents: h6 has no `n` and no `x`. */
  private val hkDocs: List[String] = List(
    """{"id":"h1","s":"a","n":1,"x":1.0,"d":"2024-01-03"}""",
    """{"id":"h2","s":"a","n":5,"x":5.0,"d":"2024-03-11"}""",
    """{"id":"h3","s":"b","n":-3,"x":2.5,"d":"2024-02-05"}""",
    """{"id":"h4","s":"axb","n":3,"x":5.0,"d":"2024-03-20"}""",
    """{"id":"h5","s":"a.b","n":4,"x":-1.0,"d":"2024-01-31"}""",
    """{"id":"h6","s":"bb","d":"2024-05-01"}""",
    """{"id":"h7","s":"ba","n":0,"x":0.0,"d":"2024-03-01"}"""
  )

  private val gbcIndex = "group_by_completeness_nulls"

  private val gbcMapping =
    """{"properties":{"id":{"type":"keyword"},"category":{"type":"keyword"},"amount":{"type":"integer"}}}"""

  /** GroupByCompletenessSpec's fixture over three shards (`cat_i` holds `i` documents, amounts
    * 1..i) and 7 documents with no category (4 without the field, 3 with an explicit null), amounts
    * 1..7.
    */
  private val gbcDocs: List[String] =
    (for {
      c <- 1 to 37
      d <- 1 to c
    } yield {
      val cat = "cat_%02d".format(c)
      s"""{"id":"${cat}_$d","category":"$cat","amount":$d}"""
    }).toList ++ (1 to 7).map { d =>
      if (d <= 4) s"""{"id":"nul_$d","amount":$d}"""
      else s"""{"id":"nul_$d","category":null,"amount":$d}"""
    }

  private val mbIndex = "ngs_mb"

  private val mbMapping = """{"properties":{"id":{"type":"keyword"},"k":{"type":"keyword"}}}"""

  /** 40 keys of one document each, and two documents with no key (absent, an explicit null). */
  private val mbDocs: List[String] =
    (1 to 40).map(i => "{\"id\":\"m%02d\",\"k\":\"k_%02d\"}".format(i, i)).toList ++ List(
      """{"id":"m41"}""",
      """{"id":"m42","k":null}"""
    )

  private val nvMapping =
    """{"properties":{"id":{"type":"keyword"},"pz":{"type":"keyword"},"g":{"type":"keyword"},""" +
    """"y":{"type":"double"},"d":{"type":"date"}}}"""

  /** A-14: only the documents with no `pz` (v6 absent, v7 an explicit null) have no `y`, so only
    * the NULL group has no MIN / MAX / AVG; `d`: three in January, one in February, two in March,
    * two without (v7, v8).
    */
  private val nvDocs: List[String] = List(
    """{"id":"v1","pz":"a","g":"x","y":1.0,"d":"2024-01-05"}""",
    """{"id":"v2","pz":"a","g":"y","y":7.0,"d":"2024-01-10"}""",
    """{"id":"v3","pz":"b","g":"x","y":3.0,"d":"2024-01-15"}""",
    """{"id":"v4","pz":"c","g":"x","y":6.0,"d":"2024-02-01"}""",
    """{"id":"v5","pz":"c","g":"y","y":9.0,"d":"2024-03-01"}""",
    """{"id":"v6","g":"x","d":"2024-03-02"}""",
    """{"id":"v7","pz":null,"g":"y"}""",
    """{"id":"v8","pz":"b","g":"y","y":3.0}"""
  )

  private val ogMapping =
    """{"properties":{"id":{"type":"keyword"},"k":{"type":"keyword"},"g":{"type":"keyword"},""" +
    """"n":{"type":"integer"},"q":{"type":"integer"},"d":{"type":"date"}}}"""

  /** 1,300 groups `k_0001` to `k_1300`: one in three has no `n` and no `d` (433 of them), the
    * others `n` = their number and `d` = 2020-01-01 and as many days; `g` is `e` for the even ones,
    * `o` for the odd ones; `q` is 10. `k_0400`, `k_0800` and `k_1200` hold a second document, with
    * no `n`.
    */
  private val ogDocs: List[String] = {
    def start(id: String, i: Int): String =
      s"""{"id":"$id$i","k":"${"k_%04d".format(i)}","g":"${if (i % 2 == 0) "e" else "o"}","q":10"""
    (1 to 1300).map { i =>
      val day = _root_.java.time.LocalDate.of(2020, 1, 1).plusDays(i.toLong)
      start("o", i) + (if (i % 3 == 0) "}" else s""","n":$i,"d":"$day"}""")
    }.toList ++ List(400, 800, 1200).map(start("p", _) + "}")
  }

  /** 200 groups of six documents over three shards, ONE of which holds a value of `n`, but in three
    * groups: on most shards, a group has no value.
    */
  private val osDocs: List[String] =
    (1 to 200).toList.flatMap { i =>
      val k = "k_%03d".format(i)
      val value = if (i % 50 == 0 && i < 200) "" else s""","n":$i"""
      s"""{"id":"v$i","k":"$k"$value}""" ::
      (1 to 5).toList.map(j => s"""{"id":"w${i}_$j","k":"$k"}""")
    }

  private lazy val fixtures: Unit = {
    load("ngs_w", oneShard, wMapping, wDocs)
    load("ngs_nv", oneShard, nvMapping, nvDocs)
    load("ngs_s", oneShard, sMapping, sDocs)
    load("ngs_t", oneShard, tMapping, tDocs)
    load("ngs_n", oneShard, nMapping, nDocs)
    load("ngs_hk", oneShard, hkMapping, hkDocs)
    load(gbcIndex, threeShards, gbcMapping, gbcDocs)
    load(mbIndex, oneShard, mbMapping, mbDocs)
    load("ngs_og", oneShard, ogMapping, ogDocs)
    load("ngs_os", threeShards, ogMapping, osDocs)
  }

  // ---- the population and its oracle -----------------------------------------------------------

  private sealed trait Kind

  /** The rows, as a multiset. */
  private case object Grouped extends Kind

  /** The rows, in their order. */
  private case object Ordered extends Kind

  /** LIMIT without ORDER BY: the count, and each row is one of the whole answer's. */
  private case object Counted extends Kind

  /** A date key: the count, the NULL group's row and the groups' counts. */
  private case object Dated extends Kind

  /** A window: the rows, as a multiset (each row holds its document's `id`). */
  private case object Windowed extends Kind

  /** LIMIT over rows the statement gives no defined order -- ties, an ORDER BY no level sorts by,
    * none at all: the count, the rows every answer holds (`expected`'s), each row one of `pool`'s
    * (DuckDB's whole answer); the columns of `unasserted` are not compared.
    */
  private case class Among(pool: String, unasserted: Set[String] = Set.empty) extends Kind

  /** `expected` is DuckDB 1.5.5's answer: `OK <rows> {column=value,...} ...`, NULL for a NULL. */
  private case class Shape(id: String, kind: Kind, sql: String, expected: String)

  /** The whole answer a `Counted` shape's rows are taken from. */
  private val wholeOf: Map[String, String] = Map("O5" -> "G1", "P2" -> "P1")

  // format: off
  private lazy val population: Seq[Shape] = Seq(
    Shape("G1", Grouped, "SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz", "OK 4 {c=1,pz=c} {c=2,pz=NULL} {c=2,pz=b} {c=3,pz=a}"),
    Shape("G2", Grouped, "SELECT pz, SUM(n) AS s, MAX(x) AS mx, MIN(n) AS mn, AVG(x) AS av, COUNT(n) AS cn FROM ngs_w GROUP BY pz", "OK 4 {av=3.666667,cn=2,mn=1,mx=7,pz=a,s=3} {av=4,cn=2,mn=4,mx=4,pz=b,s=12} {av=5.5,cn=2,mn=16,mx=6,pz=NULL,s=48} {av=8,cn=0,mn=NULL,mx=8,pz=c,s=NULL}"),
    Shape("G3", Grouped, "SELECT g, pz, COUNT(*) AS c FROM ngs_w GROUP BY g, pz", "OK 7 {c=1,g=NULL,pz=NULL} {c=1,g=NULL,pz=c} {c=1,g=x,pz=NULL} {c=1,g=x,pz=b} {c=1,g=y,pz=a} {c=1,g=y,pz=b} {c=2,g=x,pz=a}"),
    Shape("G4", Grouped, "SELECT pz FROM ngs_w GROUP BY pz", "OK 4 {pz=NULL} {pz=a} {pz=b} {pz=c}"),
    Shape("G5", Grouped, "SELECT UPPER(pz) AS u, COUNT(*) AS c FROM ngs_w GROUP BY UPPER(pz)", "OK 4 {c=1,u=C} {c=2,u=B} {c=2,u=NULL} {c=3,u=A}"),
    Shape("G6", Grouped, "SELECT COALESCE(pz, 'z') AS z, COUNT(*) AS c FROM ngs_w GROUP BY COALESCE(pz, 'z')", "OK 4 {c=1,z=c} {c=2,z=b} {c=2,z=z} {c=3,z=a}"),
    Shape("G9", Grouped, "SELECT n, COUNT(*) AS c FROM ngs_w GROUP BY n", "OK 7 {c=1,n=16} {c=1,n=1} {c=1,n=2} {c=1,n=32} {c=1,n=4} {c=1,n=8} {c=2,n=NULL}"),
    Shape("G10", Grouped, "SELECT addr.city AS city, COUNT(*) AS c FROM ngs_w GROUP BY addr.city", "OK 4 {c=1,city=marseille} {c=2,city=NULL} {c=2,city=lyon} {c=3,city=paris}"),
    Shape("G11", Grouped, "SELECT pz, COUNT(*) AS c FROM ngs_w WHERE n > 1 GROUP BY pz", "OK 3 {c=1,pz=a} {c=2,pz=NULL} {c=2,pz=b}"),
    Shape("G12", Grouped, "SELECT pz, COUNT(*) AS c FROM ngs_w WHERE pz IS NULL GROUP BY pz", "OK 1 {c=2,pz=NULL}"),
    Shape("G13", Grouped, "SELECT pz, COUNT(*) AS c FROM ngs_w WHERE pz IS NOT NULL GROUP BY pz", "OK 3 {c=1,pz=c} {c=2,pz=b} {c=3,pz=a}"),
    Shape("G14", Grouped, "SELECT g, pz, n, COUNT(*) AS c FROM ngs_w GROUP BY g, pz, n", "OK 8 {c=1,g=NULL,n=32,pz=NULL} {c=1,g=NULL,n=NULL,pz=c} {c=1,g=x,n=1,pz=a} {c=1,g=x,n=16,pz=NULL} {c=1,g=x,n=4,pz=b} {c=1,g=x,n=NULL,pz=a} {c=1,g=y,n=2,pz=a} {c=1,g=y,n=8,pz=b}"),
    Shape("G15", Grouped, "SELECT n, x, COUNT(*) AS c FROM ngs_w GROUP BY n, x", "OK 8 {c=1,n=1,x=1.5} {c=1,n=16,x=5} {c=1,n=2,x=2.5} {c=1,n=32,x=6} {c=1,n=4,x=NULL} {c=1,n=8,x=4} {c=1,n=NULL,x=7} {c=1,n=NULL,x=8}"),
    Shape("H1", Grouped, "SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz HAVING COUNT(*) > 1", "OK 3 {c=2,pz=NULL} {c=2,pz=b} {c=3,pz=a}"),
    Shape("H2", Grouped, "SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz HAVING pz IS NOT NULL", "OK 3 {c=1,pz=c} {c=2,pz=b} {c=3,pz=a}"),
    Shape("H4", Grouped, "SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz HAVING pz <> 'a'", "OK 2 {c=1,pz=c} {c=2,pz=b}"),
    Shape("H5", Grouped, "SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz HAVING pz IN ('a', 'b')", "OK 2 {c=2,pz=b} {c=3,pz=a}"),
    Shape("H7", Grouped, "SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz HAVING COUNT(*) > 1 AND pz <> 'a'", "OK 1 {c=2,pz=b}"),
    Shape("H8", Grouped, "SELECT pz, SUM(n) AS s FROM ngs_w GROUP BY pz HAVING SUM(n) > 40", "OK 1 {pz=NULL,s=48}"),
    Shape("H13", Grouped, "SELECT g, pz, COUNT(*) AS c FROM ngs_w GROUP BY g, pz HAVING COUNT(*) > 1", "OK 1 {c=2,g=x,pz=a}"),
    Shape("H15", Grouped, "SELECT g, pz, COUNT(*) AS c FROM ngs_w GROUP BY g, pz HAVING g <> 'y'", "OK 3 {c=1,g=x,pz=NULL} {c=1,g=x,pz=b} {c=2,g=x,pz=a}"),
    Shape("H16", Grouped, "SELECT g, pz, COUNT(*) AS c FROM ngs_w GROUP BY g, pz HAVING pz IN ('a', 'b')", "OK 4 {c=1,g=x,pz=b} {c=1,g=y,pz=a} {c=1,g=y,pz=b} {c=2,g=x,pz=a}"),
    Shape("H17", Grouped, "SELECT g, pz, COUNT(*) AS c FROM ngs_w WHERE g IS NOT NULL GROUP BY g, pz", "OK 5 {c=1,g=x,pz=NULL} {c=1,g=x,pz=b} {c=1,g=y,pz=a} {c=1,g=y,pz=b} {c=2,g=x,pz=a}"),
    Shape("T1", Grouped, "SELECT kw, COUNT(*) AS c FROM ngs_t GROUP BY kw", "OK 4 {c=1,kw=b} {c=1,kw=} {c=2,kw=NULL} {c=2,kw=a}"),
    Shape("T2", Grouped, "SELECT i, COUNT(*) AS c FROM ngs_t GROUP BY i", "OK 4 {c=1,i=0} {c=1,i=2} {c=2,i=1} {c=2,i=NULL}"),
    Shape("T3", Grouped, "SELECT l, COUNT(*) AS c FROM ngs_t GROUP BY l", "OK 4 {c=1,l=0} {c=1,l=2} {c=2,l=10000000000} {c=2,l=NULL}"),
    Shape("T4", Grouped, "SELECT x, COUNT(*) AS c FROM ngs_t GROUP BY x", "OK 4 {c=1,x=0} {c=1,x=2.5} {c=2,x=1.5} {c=2,x=NULL}"),
    Shape("T5", Grouped, "SELECT b, COUNT(*) AS c FROM ngs_t GROUP BY b", "OK 3 {b=NULL,c=2} {b=false,c=2} {b=true,c=2}"),
    Shape("T6", Grouped, "SELECT ip, COUNT(*) AS c FROM ngs_t GROUP BY ip", "OK 4 {c=1,ip=10.0.0.2} {c=1,ip=::1} {c=2,ip=10.0.0.1} {c=2,ip=NULL}"),
    Shape("T10", Grouped, "SELECT UPPER(kw) AS u, COUNT(*) AS c FROM ngs_t GROUP BY UPPER(kw)", "OK 4 {c=1,u=B} {c=1,u=} {c=2,u=A} {c=2,u=NULL}"),
    Shape("T11", Grouped, "SELECT i, SUM(l) AS s, COUNT(*) AS c FROM ngs_t GROUP BY i", "OK 4 {c=1,i=0,s=0} {c=1,i=2,s=2} {c=2,i=1,s=20000000000} {c=2,i=NULL,s=NULL}"),
    Shape("N3", Grouped, "SELECT i.sku AS sku, MIN(i.qty) AS m FROM ngs_n t JOIN UNNEST(t.items) AS i GROUP BY i.sku", "OK 3 {m=1,sku=a} {m=2,sku=NULL} {m=3,sku=b}"),
    Shape("N4", Grouped, "SELECT t.cat AS cat, i.sku AS sku, MIN(i.qty) AS m FROM ngs_n t JOIN UNNEST(t.items) AS i GROUP BY t.cat, i.sku", "OK 5 {cat=NULL,m=4,sku=a} {cat=NULL,m=5,sku=NULL} {cat=a,m=1,sku=a} {cat=a,m=2,sku=NULL} {cat=b,m=3,sku=b}"),
    Shape("P1", Grouped, "SELECT category, COUNT(*) AS cnt FROM group_by_completeness_nulls GROUP BY category", "OK 38 {category=NULL,cnt=7} {category=cat_01,cnt=1} {category=cat_02,cnt=2} {category=cat_03,cnt=3} {category=cat_04,cnt=4} {category=cat_05,cnt=5} {category=cat_06,cnt=6} {category=cat_07,cnt=7} {category=cat_08,cnt=8} {category=cat_09,cnt=9} {category=cat_10,cnt=10} {category=cat_11,cnt=11} {category=cat_12,cnt=12} {category=cat_13,cnt=13} {category=cat_14,cnt=14} {category=cat_15,cnt=15} {category=cat_16,cnt=16} {category=cat_17,cnt=17} {category=cat_18,cnt=18} {category=cat_19,cnt=19} {category=cat_20,cnt=20} {category=cat_21,cnt=21} {category=cat_22,cnt=22} {category=cat_23,cnt=23} {category=cat_24,cnt=24} {category=cat_25,cnt=25} {category=cat_26,cnt=26} {category=cat_27,cnt=27} {category=cat_28,cnt=28} {category=cat_29,cnt=29} {category=cat_30,cnt=30} {category=cat_31,cnt=31} {category=cat_32,cnt=32} {category=cat_33,cnt=33} {category=cat_34,cnt=34} {category=cat_35,cnt=35} {category=cat_36,cnt=36} {category=cat_37,cnt=37}"),
    Shape("P4", Grouped, "SELECT category FROM group_by_completeness_nulls GROUP BY category", "OK 38 {category=NULL} {category=cat_01} {category=cat_02} {category=cat_03} {category=cat_04} {category=cat_05} {category=cat_06} {category=cat_07} {category=cat_08} {category=cat_09} {category=cat_10} {category=cat_11} {category=cat_12} {category=cat_13} {category=cat_14} {category=cat_15} {category=cat_16} {category=cat_17} {category=cat_18} {category=cat_19} {category=cat_20} {category=cat_21} {category=cat_22} {category=cat_23} {category=cat_24} {category=cat_25} {category=cat_26} {category=cat_27} {category=cat_28} {category=cat_29} {category=cat_30} {category=cat_31} {category=cat_32} {category=cat_33} {category=cat_34} {category=cat_35} {category=cat_36} {category=cat_37}"),
    Shape("P5", Grouped, "SELECT category, amount FROM group_by_completeness_nulls WHERE amount <= 3 GROUP BY category, amount", "OK 111 {amount=1,category=NULL} {amount=1,category=cat_01} {amount=1,category=cat_02} {amount=1,category=cat_03} {amount=1,category=cat_04} {amount=1,category=cat_05} {amount=1,category=cat_06} {amount=1,category=cat_07} {amount=1,category=cat_08} {amount=1,category=cat_09} {amount=1,category=cat_10} {amount=1,category=cat_11} {amount=1,category=cat_12} {amount=1,category=cat_13} {amount=1,category=cat_14} {amount=1,category=cat_15} {amount=1,category=cat_16} {amount=1,category=cat_17} {amount=1,category=cat_18} {amount=1,category=cat_19} {amount=1,category=cat_20} {amount=1,category=cat_21} {amount=1,category=cat_22} {amount=1,category=cat_23} {amount=1,category=cat_24} {amount=1,category=cat_25} {amount=1,category=cat_26} {amount=1,category=cat_27} {amount=1,category=cat_28} {amount=1,category=cat_29} {amount=1,category=cat_30} {amount=1,category=cat_31} {amount=1,category=cat_32} {amount=1,category=cat_33} {amount=1,category=cat_34} {amount=1,category=cat_35} {amount=1,category=cat_36} {amount=1,category=cat_37} {amount=2,category=NULL} {amount=2,category=cat_02} {amount=2,category=cat_03} {amount=2,category=cat_04} {amount=2,category=cat_05} {amount=2,category=cat_06} {amount=2,category=cat_07} {amount=2,category=cat_08} {amount=2,category=cat_09} {amount=2,category=cat_10} {amount=2,category=cat_11} {amount=2,category=cat_12} {amount=2,category=cat_13} {amount=2,category=cat_14} {amount=2,category=cat_15} {amount=2,category=cat_16} {amount=2,category=cat_17} {amount=2,category=cat_18} {amount=2,category=cat_19} {amount=2,category=cat_20} {amount=2,category=cat_21} {amount=2,category=cat_22} {amount=2,category=cat_23} {amount=2,category=cat_24} {amount=2,category=cat_25} {amount=2,category=cat_26} {amount=2,category=cat_27} {amount=2,category=cat_28} {amount=2,category=cat_29} {amount=2,category=cat_30} {amount=2,category=cat_31} {amount=2,category=cat_32} {amount=2,category=cat_33} {amount=2,category=cat_34} {amount=2,category=cat_35} {amount=2,category=cat_36} {amount=2,category=cat_37} {amount=3,category=NULL} {amount=3,category=cat_03} {amount=3,category=cat_04} {amount=3,category=cat_05} {amount=3,category=cat_06} {amount=3,category=cat_07} {amount=3,category=cat_08} {amount=3,category=cat_09} {amount=3,category=cat_10} {amount=3,category=cat_11} {amount=3,category=cat_12} {amount=3,category=cat_13} {amount=3,category=cat_14} {amount=3,category=cat_15} {amount=3,category=cat_16} {amount=3,category=cat_17} {amount=3,category=cat_18} {amount=3,category=cat_19} {amount=3,category=cat_20} {amount=3,category=cat_21} {amount=3,category=cat_22} {amount=3,category=cat_23} {amount=3,category=cat_24} {amount=3,category=cat_25} {amount=3,category=cat_26} {amount=3,category=cat_27} {amount=3,category=cat_28} {amount=3,category=cat_29} {amount=3,category=cat_30} {amount=3,category=cat_31} {amount=3,category=cat_32} {amount=3,category=cat_33} {amount=3,category=cat_34} {amount=3,category=cat_35} {amount=3,category=cat_36} {amount=3,category=cat_37}"),
    Shape("P6", Grouped, "SELECT amount FROM group_by_completeness_nulls WHERE amount <= 3 GROUP BY amount", "OK 3 {amount=1} {amount=2} {amount=3}"),
    Shape("P8", Grouped, "SELECT category AS cat FROM group_by_completeness_nulls GROUP BY cat", "OK 38 {cat=NULL} {cat=cat_01} {cat=cat_02} {cat=cat_03} {cat=cat_04} {cat=cat_05} {cat=cat_06} {cat=cat_07} {cat=cat_08} {cat=cat_09} {cat=cat_10} {cat=cat_11} {cat=cat_12} {cat=cat_13} {cat=cat_14} {cat=cat_15} {cat=cat_16} {cat=cat_17} {cat=cat_18} {cat=cat_19} {cat=cat_20} {cat=cat_21} {cat=cat_22} {cat=cat_23} {cat=cat_24} {cat=cat_25} {cat=cat_26} {cat=cat_27} {cat=cat_28} {cat=cat_29} {cat=cat_30} {cat=cat_31} {cat=cat_32} {cat=cat_33} {cat=cat_34} {cat=cat_35} {cat=cat_36} {cat=cat_37}"),
    Shape("P9", Grouped, "SELECT category AS cat FROM group_by_completeness_nulls GROUP BY category HAVING category <> 'cat_01'", "OK 36 {cat=cat_02} {cat=cat_03} {cat=cat_04} {cat=cat_05} {cat=cat_06} {cat=cat_07} {cat=cat_08} {cat=cat_09} {cat=cat_10} {cat=cat_11} {cat=cat_12} {cat=cat_13} {cat=cat_14} {cat=cat_15} {cat=cat_16} {cat=cat_17} {cat=cat_18} {cat=cat_19} {cat=cat_20} {cat=cat_21} {cat=cat_22} {cat=cat_23} {cat=cat_24} {cat=cat_25} {cat=cat_26} {cat=cat_27} {cat=cat_28} {cat=cat_29} {cat=cat_30} {cat=cat_31} {cat=cat_32} {cat=cat_33} {cat=cat_34} {cat=cat_35} {cat=cat_36} {cat=cat_37}"),
    Shape("P10", Grouped, "SELECT category FROM group_by_completeness_nulls GROUP BY category HAVING COUNT(*) > 30", "OK 7 {category=cat_31} {category=cat_32} {category=cat_33} {category=cat_34} {category=cat_35} {category=cat_36} {category=cat_37}"),
    Shape("P14", Grouped, "SELECT n, COUNT(*) AS c FROM ngs_hk GROUP BY n", "OK 7 {c=1,n=-3} {c=1,n=0} {c=1,n=1} {c=1,n=3} {c=1,n=4} {c=1,n=5} {c=1,n=NULL}"),
    Shape("P15", Grouped, "SELECT x, COUNT(*) AS c FROM ngs_hk GROUP BY x", "OK 6 {c=1,x=-1} {c=1,x=0} {c=1,x=1} {c=1,x=2.5} {c=1,x=NULL} {c=2,x=5}"),
    Shape("P16", Grouped, "SELECT n, COUNT(*) AS c FROM ngs_hk GROUP BY n HAVING n IS NOT NULL", "OK 6 {c=1,n=-3} {c=1,n=0} {c=1,n=1} {c=1,n=3} {c=1,n=4} {c=1,n=5}"),
    Shape("SQ1", Grouped, "SELECT id FROM ngs_w WHERE pz IN (SELECT pz FROM ngs_w)", "OK 6 {id=w1} {id=w2} {id=w3} {id=w4} {id=w7} {id=w8}"),
    Shape("SQ2", Grouped, "SELECT id FROM ngs_w WHERE pz NOT IN (SELECT pz FROM ngs_w)", "OK 0 "),
    Shape("SQ3", Grouped, "SELECT id FROM ngs_w WHERE n > ALL (SELECT n FROM ngs_hk)", "OK 0 "),
    Shape("SQ4", Grouped, "SELECT id FROM ngs_w WHERE pz NOT IN (SELECT pz FROM ngs_s GROUP BY pz)", "OK 0 "),
    Shape("O1", Ordered, "SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz ORDER BY pz", "OK 4 {c=3,pz=a} {c=2,pz=b} {c=1,pz=c} {c=2,pz=NULL}"),
    Shape("O2", Ordered, "SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz ORDER BY pz DESC", "OK 4 {c=1,pz=c} {c=2,pz=b} {c=3,pz=a} {c=2,pz=NULL}"),
    Shape("O3", Ordered, "SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz ORDER BY pz DESC LIMIT 2", "OK 2 {c=1,pz=c} {c=2,pz=b}"),
    Shape("O4", Ordered, "SELECT pz, SUM(n) AS s FROM ngs_w GROUP BY pz ORDER BY s DESC LIMIT 1", "OK 1 {pz=NULL,s=48}"),
    Shape("O6", Ordered, "SELECT g, pz, COUNT(*) AS c FROM ngs_w GROUP BY g, pz ORDER BY g, pz", "OK 7 {c=2,g=x,pz=a} {c=1,g=x,pz=b} {c=1,g=x,pz=NULL} {c=1,g=y,pz=a} {c=1,g=y,pz=b} {c=1,g=NULL,pz=c} {c=1,g=NULL,pz=NULL}"),
    Shape("O7", Ordered, "SELECT g, pz, COUNT(*) AS c FROM ngs_w GROUP BY g, pz ORDER BY c DESC, g, pz", "OK 7 {c=2,g=x,pz=a} {c=1,g=x,pz=b} {c=1,g=x,pz=NULL} {c=1,g=y,pz=a} {c=1,g=y,pz=b} {c=1,g=NULL,pz=c} {c=1,g=NULL,pz=NULL}"),
    Shape("O8", Ordered, "SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz ORDER BY pz LIMIT 2 OFFSET 2", "OK 2 {c=1,pz=c} {c=2,pz=NULL}"),
    Shape("O9", Ordered, "SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz ORDER BY c DESC, pz", "OK 4 {c=3,pz=a} {c=2,pz=b} {c=2,pz=NULL} {c=1,pz=c}"),
    Shape("O11", Ordered, "SELECT g, pz, COUNT(*) AS c FROM ngs_w GROUP BY g, pz ORDER BY g DESC, pz DESC", "OK 7 {c=1,g=y,pz=b} {c=1,g=y,pz=a} {c=1,g=x,pz=b} {c=2,g=x,pz=a} {c=1,g=x,pz=NULL} {c=1,g=NULL,pz=c} {c=1,g=NULL,pz=NULL}"),
    Shape("O12", Ordered, "SELECT pz, AVG(x) AS a FROM ngs_w GROUP BY pz ORDER BY a DESC LIMIT 2", "OK 2 {a=8,pz=c} {a=5.5,pz=NULL}"),
    Shape("P3", Ordered, "SELECT category, COUNT(*) AS cnt FROM group_by_completeness_nulls GROUP BY category ORDER BY category DESC LIMIT 3", "OK 3 {category=cat_37,cnt=37} {category=cat_36,cnt=36} {category=cat_35,cnt=35}"),
    Shape("P7", Ordered, "SELECT category FROM group_by_completeness_nulls GROUP BY 1 ORDER BY 1 ASC LIMIT 3", "OK 3 {category=cat_01} {category=cat_02} {category=cat_03}"),
    Shape("P11", Ordered, "SELECT category, SUM(amount) AS s FROM group_by_completeness_nulls GROUP BY category ORDER BY s DESC LIMIT 3", "OK 3 {category=cat_37,s=703} {category=cat_36,s=666} {category=cat_35,s=630}"),
    Shape("P12", Ordered, "SELECT category, COUNT(*) AS cnt FROM group_by_completeness_nulls GROUP BY category ORDER BY cnt ASC LIMIT 3", "OK 3 {category=cat_01,cnt=1} {category=cat_02,cnt=2} {category=cat_03,cnt=3}"),
    Shape("G16", Ordered, "SELECT g, pz, COUNT(*) AS c FROM ngs_w GROUP BY g, pz ORDER BY g, pz LIMIT 4", "OK 4 {c=2,g=x,pz=a} {c=1,g=x,pz=b} {c=1,g=x,pz=NULL} {c=1,g=y,pz=a}"),
    Shape("O5", Counted, "SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz LIMIT 3", "OK 3 {c=2,pz=NULL} {c=2,pz=b} {c=3,pz=a}"),
    Shape("P2", Counted, "SELECT category, COUNT(*) AS cnt FROM group_by_completeness_nulls GROUP BY category LIMIT 5", "OK 5 {category=cat_01,cnt=1} {category=cat_11,cnt=11} {category=cat_17,cnt=17} {category=cat_35,cnt=35} {category=cat_36,cnt=36}"),
    Shape("G7", Dated, "SELECT DATE_TRUNC(d, MONTH) AS m, COUNT(*) AS c FROM ngs_w GROUP BY DATE_TRUNC(d, MONTH)", "OK 4 {c=1,m=NULL} {c=2,m=2024-02-01 00:00:00} {c=2,m=2024-03-01 00:00:00} {c=3,m=2024-01-01 00:00:00}"),
    Shape("G8", Dated, "SELECT d, COUNT(*) AS c FROM ngs_w GROUP BY d", "OK 4 {c=1,d=NULL} {c=2,d=2024-02-01} {c=2,d=2024-03-01} {c=3,d=2024-01-31}"),
    Shape("T7", Dated, "SELECT d, COUNT(*) AS c FROM ngs_t GROUP BY d", "OK 4 {c=1,d=2024-02-01} {c=1,d=2024-03-01} {c=2,d=2024-01-31} {c=2,d=NULL}"),
    Shape("T8", Grouped, "SELECT ka, COUNT(*) AS c FROM ngs_t GROUP BY ka", "OK 4 {c=1,ka=abc} {c=1,ka=ef} {c=1,ka=} {c=3,ka=NULL}"),
    Shape("T9", Grouped, "SELECT kw, ka, COUNT(*) AS c FROM ngs_t GROUP BY kw, ka", "OK 5 {c=1,ka=,kw=} {c=1,ka=NULL,kw=a} {c=1,ka=abc,kw=a} {c=1,ka=ef,kw=b} {c=2,ka=NULL,kw=NULL}"),
    Shape("C1", Windowed, "SELECT id, n, pz, SUM(n) OVER (PARTITION BY pz) AS s FROM ngs_w", "OK 8 {id=w1,n=1,pz=a,s=3} {id=w2,n=2,pz=a,s=3} {id=w3,n=4,pz=b,s=12} {id=w4,n=8,pz=b,s=12} {id=w5,n=16,pz=NULL,s=48} {id=w6,n=32,pz=NULL,s=48} {id=w7,n=NULL,pz=a,s=3} {id=w8,n=NULL,pz=c,s=NULL}"),
    Shape("C2", Windowed, "SELECT id, n AS n2, pz, SUM(n) OVER (PARTITION BY pz) AS s FROM ngs_w", "OK 8 {id=w1,n2=1,pz=a,s=3} {id=w2,n2=2,pz=a,s=3} {id=w3,n2=4,pz=b,s=12} {id=w4,n2=8,pz=b,s=12} {id=w5,n2=16,pz=NULL,s=48} {id=w6,n2=32,pz=NULL,s=48} {id=w7,n2=NULL,pz=a,s=3} {id=w8,n2=NULL,pz=c,s=NULL}"),
    Shape("C3", Windowed, "SELECT id, n, pz, COUNT(*) OVER (PARTITION BY pz) AS c FROM ngs_w", "OK 8 {c=1,id=w8,n=NULL,pz=c} {c=2,id=w3,n=4,pz=b} {c=2,id=w4,n=8,pz=b} {c=2,id=w5,n=16,pz=NULL} {c=2,id=w6,n=32,pz=NULL} {c=3,id=w1,n=1,pz=a} {c=3,id=w2,n=2,pz=a} {c=3,id=w7,n=NULL,pz=a}"),
    Shape("C4", Windowed, "SELECT id, n, pz, MAX(x) OVER (PARTITION BY pz) AS mx FROM ngs_w", "OK 8 {id=w1,mx=7,n=1,pz=a} {id=w2,mx=7,n=2,pz=a} {id=w3,mx=4,n=4,pz=b} {id=w4,mx=4,n=8,pz=b} {id=w5,mx=6,n=16,pz=NULL} {id=w6,mx=6,n=32,pz=NULL} {id=w7,mx=7,n=NULL,pz=a} {id=w8,mx=8,n=NULL,pz=c}"),
    Shape("D1", Windowed, "SELECT id, pz, COUNT(*) OVER (PARTITION BY pz) AS c FROM ngs_w", "OK 8 {c=1,id=w8,pz=c} {c=2,id=w3,pz=b} {c=2,id=w4,pz=b} {c=2,id=w5,pz=NULL} {c=2,id=w6,pz=NULL} {c=3,id=w1,pz=a} {c=3,id=w2,pz=a} {c=3,id=w7,pz=a}"),
    Shape("D2", Windowed, "SELECT id, n, g, pz, SUM(n) OVER (PARTITION BY g, pz) AS s FROM ngs_w", "OK 8 {g=NULL,id=w6,n=32,pz=NULL,s=32} {g=NULL,id=w8,n=NULL,pz=c,s=NULL} {g=x,id=w1,n=1,pz=a,s=1} {g=x,id=w3,n=4,pz=b,s=4} {g=x,id=w5,n=16,pz=NULL,s=16} {g=x,id=w7,n=NULL,pz=a,s=1} {g=y,id=w2,n=2,pz=a,s=2} {g=y,id=w4,n=8,pz=b,s=8}"),
    Shape("D3", Windowed, "SELECT id, n, pz, SUM(n) OVER (PARTITION BY pz) AS s FROM ngs_w WHERE pz IS NULL", "OK 2 {id=w5,n=16,pz=NULL,s=48} {id=w6,n=32,pz=NULL,s=48}"),
    Shape("J4", Windowed, "SELECT *, SUM(n) OVER (PARTITION BY pz) AS s FROM ngs_s", "OK 4 {id=s1,n=1,pz=a,s=3} {id=s2,n=2,pz=a,s=3} {id=s3,n=4,pz=b,s=4} {id=s4,n=8,pz=NULL,s=8}"),
    Shape("WT1", Windowed, "SELECT id, kw, COUNT(*) OVER (PARTITION BY kw) AS c FROM ngs_t", "OK 6 {c=1,id=t5,kw=} {c=1,id=t6,kw=b} {c=2,id=t1,kw=a} {c=2,id=t2,kw=a} {c=2,id=t3,kw=NULL} {c=2,id=t4,kw=NULL}"),
    Shape("WT2", Windowed, "SELECT id, i, COUNT(*) OVER (PARTITION BY i) AS c FROM ngs_t", "OK 6 {c=1,i=0,id=t5} {c=1,i=2,id=t2} {c=2,i=1,id=t1} {c=2,i=1,id=t6} {c=2,i=NULL,id=t3} {c=2,i=NULL,id=t4}"),
    Shape("WT5", Windowed, "SELECT id, b, COUNT(*) OVER (PARTITION BY b) AS c FROM ngs_t", "OK 6 {b=NULL,c=2,id=t3} {b=NULL,c=2,id=t4} {b=false,c=2,id=t2} {b=false,c=2,id=t5} {b=true,c=2,id=t1} {b=true,c=2,id=t6}"),
    Shape("O13", Ordered, "SELECT pz FROM ngs_w GROUP BY pz ORDER BY COUNT(*) DESC LIMIT 1", "OK 1 {pz=a}"),
    Shape("O14", Ordered, "SELECT pz, MAX(n) AS m FROM ngs_w GROUP BY pz ORDER BY MAX(n) DESC LIMIT 2", "OK 2 {m=32,pz=NULL} {m=8,pz=b}"),
    // A-14: the NULL group's own NULL value LAST under both directions, one level or two (on ngs_nv only the NULL group has no `y`)
    Shape("O15", Ordered, "SELECT pz, MIN(y) AS m FROM ngs_nv GROUP BY pz ORDER BY m DESC LIMIT 1", "OK 1 {m=6,pz=c}"),
    Shape("O16", Ordered, "SELECT pz, MAX(y) AS m FROM ngs_nv GROUP BY pz ORDER BY m ASC LIMIT 1", "OK 1 {m=3,pz=b}"),
    Shape("O17", Ordered, "SELECT pz, AVG(y) AS a FROM ngs_nv GROUP BY pz ORDER BY a DESC", "OK 4 {a=7.5,pz=c} {a=4,pz=a} {a=3,pz=b} {a=NULL,pz=NULL}"),
    Shape("O18", Ordered, "SELECT g, pz, MIN(y) AS m FROM ngs_nv GROUP BY g, pz ORDER BY m DESC LIMIT 1", "OK 1 {g=y,m=9,pz=c}"),
    // A-14: two aggregates in the SELECT's order, the order Elasticsearch sends the level in: the NULL row placed among its rows
    Shape("O19", Ordered, "SELECT pz, COUNT(*) AS c, SUM(n) AS s FROM ngs_w GROUP BY pz ORDER BY c DESC, s DESC", "OK 4 {c=3,pz=a,s=3} {c=2,pz=NULL,s=48} {c=2,pz=b,s=12} {c=1,pz=c,s=NULL}"),
    // a UNION ALL whose legs each keep their order and cut (A-9): O2's first three rows, then ngs_s's groups
    Shape("U1", Grouped, "SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz ORDER BY pz DESC LIMIT 3 UNION ALL SELECT pz, COUNT(*) AS c FROM ngs_s GROUP BY pz ORDER BY pz LIMIT 3", "OK 6 {c=1,pz=NULL} {c=1,pz=b} {c=1,pz=c} {c=2,pz=a} {c=2,pz=b} {c=3,pz=a}"),
    // R0-2: a LIMIT over groups no level orders -- an ORDER BY over an expression, a window, a root and an UNNEST level --
    // cuts the rows the NULL group joins all the same (the NULL row last): LIMIT rows, never LIMIT + 1
    Shape("L3", Among("OK 3 {c=3,pz=a} {c=2,pz=b} {c=1,pz=c}"), "SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz ORDER BY LENGTH(pz) LIMIT 2", "OK 2 "),
    Shape("L5", Grouped, "SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz ORDER BY UPPER(pz) LIMIT 2", "OK 2 {c=2,pz=b} {c=3,pz=a}"),
    Shape("L6", Among("OK 3 {c=3,pz=a} {c=2,pz=b} {c=2,pz=NULL}"), "SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz ORDER BY COUNT(*) + 1 DESC LIMIT 2", "OK 2 {c=3,pz=a}"),
    Shape("L14", Among("OK 5 {cat=NULL,m=4,sku=a} {cat=NULL,m=5,sku=NULL} {cat=a,m=1,sku=a} {cat=a,m=2,sku=NULL} {cat=b,m=3,sku=b}"), "SELECT t.cat AS cat, i.sku AS sku, MIN(i.qty) AS m FROM ngs_n t JOIN UNNEST(t.items) AS i GROUP BY t.cat, i.sku LIMIT 2", "OK 2 "),
    Shape("L17", Among("OK 4 {c=1,pz=c,r=4} {c=2,pz=NULL,r=2} {c=2,pz=b,r=2} {c=3,pz=a,r=1}"), "SELECT pz, COUNT(*) AS c, RANK() OVER (ORDER BY COUNT(*) DESC) AS r FROM ngs_w GROUP BY pz LIMIT 2", "OK 2 "),
    Shape("N3L", Among("OK 3 {m=1,sku=a} {m=2,sku=NULL} {m=3,sku=b}"), "SELECT i.sku AS sku, MIN(i.qty) AS m FROM ngs_n t JOIN UNNEST(t.items) AS i GROUP BY i.sku LIMIT 2", "OK 2 "),
    // the L5 shape as the legs of a UNION ALL (A-9: each leg's order is `GroupedRowOrder.of(leg)`), each leg cut as written
    Shape("U2", Grouped, "SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz ORDER BY UPPER(pz) LIMIT 2 UNION ALL SELECT pz, COUNT(*) AS c FROM ngs_s GROUP BY pz ORDER BY UPPER(pz) LIMIT 2", "OK 4 {c=1,pz=b} {c=2,pz=a} {c=2,pz=b} {c=3,pz=a}"),
    // the order of the groups, key by key: a key before an aggregate, ties by a key DESC, aggregates in another order than the SELECT's
    Shape("OT1", Ordered, "SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz ORDER BY pz, c LIMIT 2", "OK 2 {c=3,pz=a} {c=2,pz=b}"),
    Shape("O20", Ordered, "SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz ORDER BY pz, c DESC", "OK 4 {c=3,pz=a} {c=2,pz=b} {c=1,pz=c} {c=2,pz=NULL}"),
    Shape("OT2", Ordered, "SELECT s AS k, COUNT(*) AS c FROM ngs_hk GROUP BY s ORDER BY c DESC, s DESC LIMIT 3", "OK 3 {c=2,k=a} {c=1,k=bb} {c=1,k=ba}"),
    Shape("O21", Ordered, "SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz ORDER BY c DESC, pz DESC", "OK 4 {c=3,pz=a} {c=2,pz=b} {c=2,pz=NULL} {c=1,pz=c}"),
    Shape("OT4", Ordered, "SELECT s AS k, SUM(n) AS t, COUNT(*) AS c FROM ngs_hk WHERE n IS NOT NULL GROUP BY s ORDER BY c, t DESC", "OK 5 {c=1,k=a.b,t=4} {c=1,k=axb,t=3} {c=1,k=ba,t=0} {c=1,k=b,t=-3} {c=2,k=a,t=6}"),
    Shape("OT4b", Ordered, "SELECT s AS k, SUM(n) AS t, COUNT(*) AS c, MIN(n) AS mn, MAX(n) AS mx, AVG(n) AS av FROM ngs_hk WHERE n IS NOT NULL GROUP BY s ORDER BY c, t DESC, mn, mx, av", "OK 5 {av=4,c=1,k=a.b,mn=4,mx=4,t=4} {av=3,c=1,k=axb,mn=3,mx=3,t=3} {av=0,c=1,k=ba,mn=0,mx=0,t=0} {av=-3,c=1,k=b,mn=-3,mx=-3,t=-3} {av=3,c=2,k=a,mn=1,mx=5,t=6}"),
    // a group with no value (`c`, whose only document has no `n`) last under both directions, or first where the ORDER BY says so
    Shape("OT5a", Ordered, "SELECT pz, MIN(n) AS m FROM ngs_w WHERE pz IS NOT NULL GROUP BY pz ORDER BY m DESC LIMIT 1", "OK 1 {m=4,pz=b}"),
    Shape("OT5b", Ordered, "SELECT pz, MAX(n) AS m FROM ngs_w WHERE pz IS NOT NULL GROUP BY pz ORDER BY m ASC LIMIT 2", "OK 2 {m=2,pz=a} {m=8,pz=b}"),
    Shape("OT5c", Ordered, "SELECT pz, AVG(n) AS a FROM ngs_w WHERE pz IS NOT NULL GROUP BY pz ORDER BY a DESC", "OK 3 {a=6,pz=b} {a=1.5,pz=a} {a=NULL,pz=c}"),
    Shape("O23", Ordered, "SELECT pz, AVG(n) AS a FROM ngs_w GROUP BY pz ORDER BY a DESC", "OK 4 {a=24,pz=NULL} {a=6,pz=b} {a=1.5,pz=a} {a=NULL,pz=c}"),
    Shape("OT5d", Ordered, "SELECT pz, COUNT(*) AS c, MIN(n) AS m FROM ngs_w WHERE pz IS NOT NULL GROUP BY pz ORDER BY m DESC LIMIT 1 OFFSET 1", "OK 1 {c=3,m=1,pz=a}"),
    Shape("ON1", Ordered, "SELECT pz, MIN(n) AS m FROM ngs_w WHERE pz IS NOT NULL GROUP BY pz ORDER BY m NULLS FIRST LIMIT 1", "OK 1 {m=NULL,pz=c}"),
    Shape("ON2", Ordered, "SELECT pz, MIN(n) AS m FROM ngs_w WHERE pz IS NOT NULL GROUP BY pz ORDER BY m DESC NULLS FIRST LIMIT 2", "OK 2 {m=NULL,pz=c} {m=4,pz=b}"),
    Shape("ON3", Ordered, "SELECT pz, AVG(n) AS a FROM ngs_w GROUP BY pz ORDER BY a DESC NULLS FIRST LIMIT 2", "OK 2 {a=NULL,pz=c} {a=24,pz=NULL}"),
    Shape("O10", Ordered, "SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz ORDER BY pz NULLS FIRST LIMIT 2", "OK 2 {c=2,pz=NULL} {c=3,pz=a}"),
    Shape("ON4", Ordered, "SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz ORDER BY pz DESC NULLS LAST", "OK 4 {c=1,pz=c} {c=2,pz=b} {c=3,pz=a} {c=2,pz=NULL}"),
    // the HAVING before the LIMIT
    Shape("OH1", Ordered, "SELECT category, COUNT(*) AS c FROM group_by_completeness_nulls GROUP BY category HAVING COUNT(*) > 30 ORDER BY category LIMIT 3", "OK 3 {c=31,category=cat_31} {c=32,category=cat_32} {c=33,category=cat_33}"),
    Shape("OH2", Ordered, "SELECT category, COUNT(*) AS c FROM group_by_completeness_nulls WHERE category IS NOT NULL GROUP BY category HAVING COUNT(*) < 4 ORDER BY c DESC LIMIT 2", "OK 2 {c=3,category=cat_03} {c=2,category=cat_02}"),
    // ...which keeps the first groups of its own ORDER BY: the group it removes is after them
    Shape("OH3", Ordered, "SELECT pz, COUNT(*) AS c FROM ngs_w WHERE pz IS NOT NULL GROUP BY pz HAVING COUNT(*) > 2 ORDER BY c DESC LIMIT 2", "OK 1 {c=3,pz=a}"),
    Shape("OH4", Ordered, "SELECT pz, AVG(n) AS a FROM ngs_w WHERE pz IS NOT NULL GROUP BY pz HAVING AVG(n) > 1 ORDER BY a DESC LIMIT 2", "OK 2 {a=6,pz=b} {a=1.5,pz=a}"),
    // several levels
    Shape("OL2", Ordered, "SELECT g, pz, COUNT(*) AS c FROM ngs_w GROUP BY g, pz ORDER BY c DESC, g DESC, pz DESC LIMIT 3", "OK 3 {c=2,g=x,pz=a} {c=1,g=y,pz=b} {c=1,g=y,pz=a}"),
    Shape("OL5", Ordered, "SELECT s AS k, id, MIN(n) AS m FROM ngs_hk GROUP BY s, id ORDER BY m DESC LIMIT 1", "OK 1 {id=h2,k=a,m=5}"),
    Shape("OLH", Ordered, "SELECT g, pz, COUNT(*) AS c FROM ngs_w WHERE g IS NOT NULL AND pz IS NOT NULL GROUP BY g, pz HAVING SUM(n) > 3 ORDER BY g, pz LIMIT 1", "OK 1 {c=1,g=x,pz=b}"),
    // the legs of a UNION ALL
    Shape("OU5", Grouped, "SELECT pz, MIN(n) AS m FROM ngs_w WHERE pz IS NOT NULL GROUP BY pz ORDER BY m DESC LIMIT 1 UNION ALL SELECT pz, MIN(n) AS m FROM ngs_s GROUP BY pz ORDER BY m DESC LIMIT 1", "OK 2 {m=4,pz=b} {m=8,pz=NULL}"),
    Shape("OUH", Grouped, "SELECT s AS k, COUNT(*) AS c FROM ngs_hk GROUP BY s ORDER BY c DESC, s DESC LIMIT 2 UNION ALL SELECT category AS k, COUNT(*) AS c FROM group_by_completeness_nulls GROUP BY category HAVING COUNT(*) > 30 ORDER BY category LIMIT 1", "OK 3 {c=1,k=bb} {c=2,k=a} {c=31,k=cat_31}"),
    // the elements of an UNNEST
    Shape("ON", Ordered, "SELECT i.sku AS sku, COUNT(i.qty) AS c FROM ngs_n t JOIN UNNEST(t.items) AS i GROUP BY i.sku ORDER BY c DESC, sku DESC LIMIT 2", "OK 2 {c=2,sku=a} {c=2,sku=NULL}"),
    Shape("ONH", Ordered, "SELECT i.sku AS sku, MIN(i.qty) AS m FROM ngs_n t JOIN UNNEST(t.items) AS i GROUP BY i.sku HAVING MIN(i.qty) > 2 ORDER BY sku LIMIT 1", "OK 1 {m=3,sku=b}"),
    // a level of the document ordered by an aggregate of the elements
    Shape("ONR", Ordered, "SELECT t.cat AS cat, MIN(i.qty) AS m FROM ngs_n t JOIN UNNEST(t.items) AS i GROUP BY t.cat ORDER BY m DESC LIMIT 2", "OK 2 {cat=NULL,m=4} {cat=b,m=3}"),
    // rankings of the groups
    Shape("R1", Ordered, "SELECT pz, COUNT(*) AS c, RANK() OVER (ORDER BY COUNT(*) DESC) AS r FROM ngs_w GROUP BY pz ORDER BY r, pz", "OK 4 {c=3,pz=a,r=1} {c=2,pz=b,r=2} {c=2,pz=NULL,r=2} {c=1,pz=c,r=4}"),
    Shape("R2", Ordered, "SELECT pz, DENSE_RANK() OVER (ORDER BY COUNT(*) DESC) AS r FROM ngs_w GROUP BY pz ORDER BY r, pz", "OK 4 {pz=a,r=1} {pz=b,r=2} {pz=NULL,r=2} {pz=c,r=3}"),
    Shape("R3", Ordered, "SELECT pz, ROW_NUMBER() OVER (ORDER BY COUNT(*) DESC, pz) AS r FROM ngs_w GROUP BY pz ORDER BY r", "OK 4 {pz=a,r=1} {pz=b,r=2} {pz=NULL,r=3} {pz=c,r=4}"),
    Shape("R4", Ordered, "SELECT pz, RANK() OVER (ORDER BY SUM(n) DESC) AS r FROM ngs_w WHERE n IS NOT NULL GROUP BY pz ORDER BY r LIMIT 2", "OK 2 {pz=NULL,r=1} {pz=b,r=2}"),
    Shape("R5", Ordered, "SELECT g, pz, COUNT(*) AS c, RANK() OVER (PARTITION BY g ORDER BY COUNT(*) DESC, pz) AS r FROM ngs_w GROUP BY g, pz ORDER BY g, r", "OK 7 {c=2,g=x,pz=a,r=1} {c=1,g=x,pz=b,r=2} {c=1,g=x,pz=NULL,r=3} {c=1,g=y,pz=a,r=1} {c=1,g=y,pz=b,r=2} {c=1,g=NULL,pz=c,r=1} {c=1,g=NULL,pz=NULL,r=2}"),
    Shape("R6", Ordered, "SELECT pz, MIN(n) AS m, RANK() OVER (ORDER BY MIN(n) DESC) AS r FROM ngs_w GROUP BY pz ORDER BY pz LIMIT 3", "OK 3 {m=1,pz=a,r=3} {m=4,pz=b,r=2} {m=NULL,pz=c,r=4}"),
    // an ORDER BY no column of the groups answers orders nothing: the ranks are there all the same
    Shape("R7", Grouped, "SELECT pz, COUNT(*) AS c, RANK() OVER (ORDER BY COUNT(*) DESC) AS r FROM ngs_w GROUP BY pz ORDER BY LENGTH(pz)", "OK 4 {c=3,pz=a,r=1} {c=2,pz=b,r=2} {c=2,pz=NULL,r=2} {c=1,pz=c,r=4}"),
    // many groups, 433 of them with no value, which Elasticsearch orders first or last as it likes: an aggregate of a column, of a function of it, of two columns
    Shape("OGa", Ordered, "SELECT k, MIN(n) AS m FROM ngs_og GROUP BY k ORDER BY m DESC LIMIT 3", "OK 3 {k=k_1300,m=1300} {k=k_1298,m=1298} {k=k_1297,m=1297}"),
    Shape("OGb", Ordered, "SELECT k, MAX(n) AS m FROM ngs_og GROUP BY k ORDER BY m ASC LIMIT 3", "OK 3 {k=k_0001,m=1} {k=k_0002,m=2} {k=k_0004,m=4}"),
    Shape("OGc", Ordered, "SELECT k, AVG(n) AS a FROM ngs_og GROUP BY k ORDER BY a DESC LIMIT 2 OFFSET 1", "OK 2 {a=1298,k=k_1298} {a=1297,k=k_1297}"),
    Shape("OGd", Ordered, "SELECT k, MIN(ABS(n)) AS m FROM ngs_og GROUP BY k ORDER BY m DESC LIMIT 2", "OK 2 {k=k_1300,m=1300} {k=k_1298,m=1298}"),
    Shape("OGe", Ordered, "SELECT k, MAX(n + q) AS m FROM ngs_og GROUP BY k ORDER BY m ASC LIMIT 2", "OK 2 {k=k_0001,m=11} {k=k_0002,m=12}"),
    Shape("OGf", Ordered, "SELECT k, AVG(n + q) AS a FROM ngs_og GROUP BY k ORDER BY a DESC LIMIT 2", "OK 2 {a=1310,k=k_1300} {a=1308,k=k_1298}"),
    Shape("OGg", Ordered, "SELECT k FROM ngs_og GROUP BY k ORDER BY MIN(d) DESC LIMIT 2", "OK 2 {k=k_1300} {k=k_1298}"),
    Shape("OGh", Ordered, "SELECT g, k, MIN(n) AS m FROM ngs_og GROUP BY g, k ORDER BY m DESC LIMIT 3", "OK 3 {g=e,k=k_1300,m=1300} {g=e,k=k_1298,m=1298} {g=o,k=k_1297,m=1297}"),
    Shape("OGi", Ordered, "SELECT k, COUNT(*) AS c, MIN(n) AS m FROM ngs_og GROUP BY k ORDER BY c DESC, m DESC LIMIT 4", "OK 4 {c=2,k=k_0800,m=800} {c=2,k=k_0400,m=400} {c=2,k=k_1200,m=NULL} {c=1,k=k_1300,m=1300}"),
    // ...first by the statement
    Shape("OGj", Ordered, "SELECT k, MIN(n) AS m FROM ngs_og GROUP BY k ORDER BY m NULLS FIRST, k LIMIT 2", "OK 2 {k=k_0003,m=NULL} {k=k_0006,m=NULL}"),
    Shape("OGk", Ordered, "SELECT k, AVG(n) AS a FROM ngs_og GROUP BY k ORDER BY a DESC NULLS FIRST, k DESC LIMIT 2", "OK 2 {a=NULL,k=k_1299} {a=NULL,k=k_1296}"),
    Shape("OGl", Ordered, "SELECT k, MAX(n + q) AS m FROM ngs_og GROUP BY k ORDER BY m DESC NULLS FIRST, k LIMIT 2 OFFSET 432", "OK 2 {k=k_1299,m=NULL} {k=k_1300,m=1310}"),
    Shape("OGm", Ordered, "SELECT g, k, MIN(n) AS m FROM ngs_og GROUP BY g, k ORDER BY m NULLS FIRST, k LIMIT 2", "OK 2 {g=o,k=k_0003,m=NULL} {g=e,k=k_0006,m=NULL}"),
    Shape("OGn", Ordered, "SELECT k, MIN(n) AS m FROM ngs_og GROUP BY k ORDER BY m NULLS FIRST, k LIMIT 1 UNION ALL SELECT k, MIN(n) AS m FROM ngs_og GROUP BY k ORDER BY m DESC LIMIT 1", "OK 2 {k=k_0003,m=NULL} {k=k_1300,m=1300}"),
    // the groups a HAVING keeps far from the first ones: spread, one, last of all, beside groups with no value
    Shape("OGo", Ordered, "SELECT k, COUNT(*) AS c FROM ngs_og GROUP BY k HAVING COUNT(*) > 1 ORDER BY k LIMIT 3", "OK 3 {c=2,k=k_0400} {c=2,k=k_0800} {c=2,k=k_1200}"),
    Shape("OGp", Ordered, "SELECT k, MIN(n) AS m FROM ngs_og GROUP BY k HAVING MIN(n) = 1250 ORDER BY k LIMIT 1", "OK 1 {k=k_1250,m=1250}"),
    Shape("OGq", Ordered, "SELECT k, COUNT(*) AS c, MIN(n) AS m FROM ngs_og GROUP BY k HAVING COUNT(*) > 1 ORDER BY m DESC LIMIT 3", "OK 3 {c=2,k=k_0800,m=800} {c=2,k=k_0400,m=400} {c=2,k=k_1200,m=NULL}"),
    Shape("OGr", Ordered, "SELECT k, AVG(n) AS a FROM ngs_og GROUP BY k HAVING AVG(n) > 1296 ORDER BY a DESC LIMIT 5", "OK 3 {a=1300,k=k_1300} {a=1298,k=k_1298} {a=1297,k=k_1297}"),
    Shape("OGs", Ordered, "SELECT g, k, COUNT(*) AS c FROM ngs_og GROUP BY g, k HAVING COUNT(*) > 1 ORDER BY g, k LIMIT 2", "OK 2 {c=2,g=e,k=k_0400} {c=2,g=e,k=k_0800}"),
    // the first groups of a ranking, their ties at the cut, and one that counts every group
    Shape("OGt", Ordered, "SELECT k, COUNT(*) AS c, RANK() OVER (ORDER BY COUNT(*) DESC) AS r FROM ngs_og GROUP BY k ORDER BY r, k LIMIT 5", "OK 5 {c=2,k=k_0400,r=1} {c=2,k=k_0800,r=1} {c=2,k=k_1200,r=1} {c=1,k=k_0001,r=4} {c=1,k=k_0002,r=4}"),
    Shape("OGu", Ordered, "SELECT k, DENSE_RANK() OVER (ORDER BY MIN(n) DESC) AS r FROM ngs_og GROUP BY k ORDER BY r LIMIT 2", "OK 2 {k=k_1300,r=1} {k=k_1298,r=2}"),
    Shape("OGv", Ordered, "SELECT k, RANK() OVER (ORDER BY MIN(n) DESC NULLS FIRST, k) AS r FROM ngs_og GROUP BY k ORDER BY r LIMIT 2", "OK 2 {k=k_0003,r=1} {k=k_0006,r=2}"),
    Shape("OGw", Ordered, "SELECT k, MAX(n) AS m, ROW_NUMBER() OVER (ORDER BY MAX(n) DESC) AS r FROM ngs_og GROUP BY k ORDER BY m DESC LIMIT 2 OFFSET 1", "OK 2 {k=k_1298,m=1298,r=2} {k=k_1297,m=1297,r=3}"),
    Shape("OGx", Ordered, "SELECT k, RANK() OVER (ORDER BY MIN(n)) AS r FROM ngs_og GROUP BY k HAVING COUNT(*) > 1 ORDER BY r LIMIT 3", "OK 3 {k=k_0400,r=1} {k=k_0800,r=2} {k=k_1200,r=3}"),
    Shape("OGy", Ordered, "SELECT g, k, COUNT(*) AS c, RANK() OVER (ORDER BY COUNT(*) DESC, k DESC) AS r FROM ngs_og GROUP BY g, k ORDER BY r LIMIT 4", "OK 4 {c=2,g=e,k=k_1200,r=1} {c=2,g=e,k=k_0800,r=2} {c=2,g=e,k=k_0400,r=3} {c=1,g=e,k=k_1300,r=4}"),
    Shape("OGz", Ordered, "SELECT k, RANK() OVER (ORDER BY MIN(n) DESC) AS r FROM ngs_og GROUP BY k ORDER BY k LIMIT 3", "OK 3 {k=k_0001,r=867} {k=k_0002,r=866} {k=k_0003,r=868}"),
    // the first groups of a ranking inside those of another level, once a HAVING removed some
    Shape("OG1", Ordered, "SELECT g, k, COUNT(*) AS c, ROW_NUMBER() OVER (ORDER BY g) AS rn FROM ngs_og GROUP BY g, k HAVING COUNT(*) > 1 ORDER BY rn, k LIMIT 3", "OK 3 {c=2,g=e,k=k_0400,rn=1} {c=2,g=e,k=k_0800,rn=2} {c=2,g=e,k=k_1200,rn=3}"),
    // over several shards, a group with no value on one of them has one on another
    Shape("OG4", Ordered, "SELECT k, MIN(n) AS m FROM ngs_os GROUP BY k ORDER BY m NULLS FIRST, k LIMIT 4", "OK 4 {k=k_050,m=NULL} {k=k_100,m=NULL} {k=k_150,m=NULL} {k=k_001,m=1}"),
    Shape("OG5", Ordered, "SELECT k, MIN(n) AS m FROM ngs_os GROUP BY k ORDER BY m DESC NULLS FIRST, k LIMIT 4", "OK 4 {k=k_050,m=NULL} {k=k_100,m=NULL} {k=k_150,m=NULL} {k=k_200,m=200}"),
    // over an aggregate no level can be ordered by
    Shape("OG3", Ordered, "SELECT k, MAX(n) - MIN(n) AS d, RANK() OVER (ORDER BY d) AS r FROM ngs_og GROUP BY k ORDER BY r, k LIMIT 2", "OK 2 {d=0,k=k_0001,r=1} {d=0,k=k_0002,r=1}")
  )
  // format: on

  private def parse(expected: String): Seq[Map[String, String]] = {
    val rest = expected.drop(3).dropWhile(_ != ' ').drop(1).trim
    if (rest.isEmpty) Nil
    else
      rest.stripPrefix("{").stripSuffix("}").split("\\} \\{", -1).toSeq.map { r =>
        r.split(",(?=[A-Za-z0-9_.]+=)", -1)
          .toSeq
          .map { kv =>
            val i = kv.indexOf('=')
            kv.take(i) -> kv.drop(i + 1)
          }
          .toMap
      }
  }

  /** A number by its value (`2`, `2.0` and `2L` alike), six decimals at most, as DuckDB prints it.
    */
  private def numText(n: _root_.java.lang.Number): String = n match {
    case d: _root_.java.lang.Double if d.isNaN || d.isInfinite => d.toString
    case f: _root_.java.lang.Float if f.isNaN || f.isInfinite  => f.toString
    case _ =>
      val bd: _root_.java.math.BigDecimal = n match {
        case b: scala.math.BigDecimal       => b.bigDecimal
        case b: scala.math.BigInt           => new _root_.java.math.BigDecimal(b.bigInteger)
        case b: _root_.java.math.BigDecimal => b
        case b: _root_.java.math.BigInteger => new _root_.java.math.BigDecimal(b)
        case d: _root_.java.lang.Double     => new _root_.java.math.BigDecimal(d.toString)
        case f: _root_.java.lang.Float      => new _root_.java.math.BigDecimal(f.toString)
        case other => _root_.java.math.BigDecimal.valueOf(other.longValue())
      }
      if (bd.signum == 0 || bd.stripTrailingZeros.scale <= 0) bd.toBigInteger.toString
      else
        bd.setScale(6, _root_.java.math.RoundingMode.HALF_UP).stripTrailingZeros.toPlainString
  }

  private def norm(v: Any): String = v match {
    case null | None                => "NULL"
    case Some(x)                    => norm(x)
    case b: Boolean                 => b.toString
    case n: _root_.java.lang.Number => numText(n)
    case other                      => String.valueOf(other)
  }

  private def text(r: Map[String, String]): String =
    r.toSeq.sortBy(_._1).map { case (k, v) => s"$k=$v" }.mkString("{", ",", "}")

  /** `ours` answers `expected`'s row: every value equal, or -- the SUM rule -- 0 for DuckDB's NULL
    * on `s`.
    */
  private def answers(expected: Map[String, String], ours: Map[String, String]): Boolean =
    expected.forall { case (k, v) =>
      ours.get(k).contains(v) || (k == "s" && v == "NULL" && ours.get(k).contains("0"))
    }

  /** The rows of `expected` no row of `pool` answers (`missing`), then the rows of `pool` left. */
  private def unmatched(
    expected: Seq[Map[String, String]],
    pool: Seq[Map[String, String]]
  ): (Seq[String], Seq[String]) = {
    val left = ArrayBuffer(pool: _*)
    val missing = Seq.newBuilder[String]
    expected.foreach { e =>
      val exact = left.indexWhere(_ == e)
      val i = if (exact >= 0) exact else left.indexWhere(o => answers(e, o))
      if (i >= 0) left.remove(i) else missing += text(e)
    }
    (missing.result(), left.map(text).toList)
  }

  private def judge(shape: Shape, ours: Seq[Map[String, Any]]): Unit = shape.kind match {
    case among: Among => judgeAmong(shape, among, ours)
    case _            => judgeWhole(shape, ours)
  }

  /** An [[Among]] shape: `OK <n>` rows, `expected`'s all among them, every one a row of the pool.
    */
  private def judgeAmong(shape: Shape, among: Among, ours: Seq[Map[String, Any]]): Unit = {
    val columns = parse(among.pool).flatMap(_.keySet).toSet -- among.unasserted
    def asked(rows: Seq[Map[String, String]]) = rows.map(_.filter { case (k, _) => columns(k) })
    val pool = asked(parse(among.pool))
    val required = asked(parse(shape.expected))
    val count = shape.expected.drop(3).takeWhile(_ != ' ').toInt
    ours.foreach(r =>
      withClue(s"columns of $r: ")((r.keySet -- columns -- among.unasserted) shouldBe empty)
    )
    val got = ours.map(r => columns.toSeq.map(c => c -> norm(r.getOrElse(c, null))).toMap)
    withClue(s"ours ${got.map(text).mkString(" ")}: ") {
      got.size shouldBe count
      withClue("rows of no answer: ")(unmatched(got, pool)._1 shouldBe Nil)
      withClue("rows every answer holds: ")(unmatched(required, got)._1 shouldBe Nil)
    }
  }

  private def judgeWhole(shape: Shape, ours: Seq[Map[String, Any]]): Unit = {
    val expected = parse(shape.expected)
    if (expected.isEmpty) ours shouldBe empty
    else {
      val columns = expected.flatMap(_.keySet).toSet
      ours.foreach(r => withClue(s"columns of $r: ")((r.keySet -- columns) shouldBe empty))
      val got = ours.map(r => columns.toSeq.map(c => c -> norm(r.getOrElse(c, null))).toMap)
      withClue(s"ours ${got.map(text).mkString(" ")}: ") {
        shape.kind match {
          case Grouped | Windowed =>
            unmatched(expected, got) shouldBe ((Nil, Nil))
          case Ordered =>
            got.size shouldBe expected.size
            got.zip(expected).foreach { case (o, e) =>
              withClue(s"${text(o)} for ${text(e)}: ")(answers(e, o) shouldBe true)
            }
          case Counted =>
            val whole = parse(population.find(_.id == wholeOf(shape.id)).get.expected)
            got.size shouldBe expected.size
            unmatched(got, whole)._1 shouldBe Nil
          case Dated =>
            val key = (columns - "c").head
            got.size shouldBe expected.size
            got.filter(_(key) == "NULL") shouldBe expected.filter(_(key) == "NULL")
            got.map(_("c")).sorted shouldBe expected.map(_("c")).sorted
          case _: Among =>
            fail(s"${shape.id} is judged among its pool (judgeAmong)")
        }
      }
    }
  }

  private def routes(sql: String): Seq[String] =
    if (sql.toUpperCase.contains(" LIMIT ")) Seq(sql) else Seq(sql, s"$sql LIMIT 1000")

  behavior of "A GROUP BY's NULL group and a window's NULL partition (TF-2c)"

  population.foreach { shape =>
    it should s"answer ${shape.id} as DuckDB does: ${shape.sql}" in {
      routes(shape.sql).foreach { sql =>
        withClue(s"[${shape.id}] [$sql] ")(judge(shape, rows(sql)))
      }
    }
  }

  /** The statements 0.25.0 refuses stay refused, by the same message. */
  private lazy val refusals: Seq[(String, String, Seq[String])] = {
    val key = "a condition over the GROUP BY key is applied by the terms filter"
    val remedy = "Compare the key itself, or filter in WHERE."
    Seq(
      (
        "H3",
        "SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz HAVING pz IS NULL",
        Seq("HAVING cannot filter on pz IS NULL", key, remedy)
      ),
      (
        "H6",
        "SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz HAVING pz = 'a' OR pz IS NULL",
        Seq("HAVING cannot filter on pz IS NULL", key, remedy)
      ),
      (
        "H11",
        "SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz HAVING pz IS NULL AND COUNT(*) > 1",
        Seq("HAVING cannot filter on pz IS NULL", key, remedy)
      ),
      (
        "H12",
        "SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz HAVING pz IS NULL OR COUNT(*) > 2",
        Seq("HAVING cannot filter on pz IS NULL", key, remedy)
      ),
      (
        "H14",
        "SELECT g, pz, COUNT(*) AS c FROM ngs_w GROUP BY g, pz HAVING g IS NULL",
        Seq("HAVING cannot filter on g IS NULL", key, remedy)
      ),
      (
        "H9",
        "SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz HAVING COUNT(*) > 2 OR pz = 'c'",
        Seq(
          "HAVING cannot OR conditions",
          "Split the query, or restate the condition as an AND."
        )
      ),
      (
        "H10",
        "SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz HAVING NOT (pz = 'a')",
        Seq("end of input expected")
      )
    )
  }

  it should "keep refusing what 0.25.0 refuses over a NULL group, by the same message" in {
    refusals.foreach { case (id, sql, parts) =>
      withClue(s"[$id] [$sql] ") {
        run(sql) match {
          case ElasticFailure(error) => parts.foreach(p => error.message should include(p))
          case other                 => fail(s"answered $other")
        }
      }
    }
  }

  // ---- the order of the groups -------------------------------------------------------------------

  behavior of "The order of a GROUP BY's groups"

  it should "refuse a HAVING that reads a ranking of the groups, by name" in {
    val sql =
      "SELECT pz, COUNT(*) AS c, RANK() OVER (ORDER BY COUNT(*) DESC) AS r FROM ngs_w GROUP BY pz " +
      "HAVING r <= 3"
    run(sql) match {
      case ElasticFailure(error) =>
        error.message should include("RANK() beside a GROUP BY cannot be read by HAVING")
        error.message should include("filter on it in the WHERE of an enclosing SELECT")
      case other => fail(s"answered $other")
    }
  }

  it should "answer no group for a LIMIT 0" in {
    rows("SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz ORDER BY c DESC LIMIT 0") shouldBe empty
  }

  /** A date histogram has no size and orders by its key: the months, their text up to the month,
    * and their counts, in the answer's order.
    */
  it should "order and cut a date histogram as DuckDB does" in {
    def months(index: String, rest: String): Seq[(String, String)] = {
      val month = "DATE_TRUNC(d, MONTH)"
      val (where, order) =
        if (rest.startsWith("WHERE")) rest.splitAt(rest.indexOf(" ORDER BY ") max 0) else ("", rest)
      val sql =
        s"SELECT $month AS m, COUNT(*) AS c FROM $index $where GROUP BY $month $order".trim
      rows(sql).map { r =>
        val m = r.getOrElse("m", null)
        (if (m == null) "NULL" else String.valueOf(m).take(7), norm(r("c")))
      }
    }
    val (jan, feb, mar, may) = ("2024-01", "2024-02", "2024-03", "2024-05")
    months("ngs_hk", "ORDER BY c DESC LIMIT 2") shouldBe Seq(mar -> "3", jan -> "2")
    months("ngs_hk", "ORDER BY c DESC, m DESC") shouldBe
    Seq(mar -> "3", jan -> "2", may -> "1", feb -> "1")
    months("ngs_hk", "ORDER BY m DESC LIMIT 2 OFFSET 1") shouldBe Seq(mar -> "3", feb -> "1")
    // no NULL group beside it: cut all the same
    months("ngs_hk", "WHERE d IS NOT NULL ORDER BY c DESC LIMIT 2") shouldBe
    Seq(mar -> "3", jan -> "2")
    rows(
      "SELECT DATE_TRUNC(d, MONTH) AS m, COUNT(*) AS c FROM ngs_hk WHERE d IS NOT NULL " +
      "GROUP BY DATE_TRUNC(d, MONTH) LIMIT 3"
    ) should have size 3
    // its NULL group among them
    months("ngs_nv", "ORDER BY c DESC, m") shouldBe
    Seq(jan -> "3", mar -> "2", "NULL" -> "2", feb -> "1")
  }

  it should "rank by the month the first groups a HAVING keeps inside the months" in {
    fixtures
    val sql =
      "SELECT DATE_TRUNC(d, MONTH) AS mo, k, RANK() OVER (ORDER BY mo DESC) AS r FROM ngs_og " +
      "WHERE d IS NOT NULL GROUP BY DATE_TRUNC(d, MONTH), k " +
      "HAVING MIN(n) > 1290 OR MIN(n) < 5 ORDER BY r, k LIMIT 2"
    // the first groups of the last month are not among them
    rows(sql).map(r => (String.valueOf(r("mo")).take(7), norm(r("k")), norm(r("r")))) shouldBe
    Seq(("2023-07", "k_1291", "1"), ("2023-07", "k_1292", "1"))
  }

  it should "be the order an INSERT ... SELECT writes the first groups of" in {
    fixtures
    val table = "ngs_ins_order"
    def written(select: String): Seq[Map[String, String]] = {
      ddl(s"DROP TABLE IF EXISTS $table")
      ddl(s"CREATE TABLE $table (k KEYWORD, v BIGINT)")
      inserted(s"INSERT INTO $table (k, v) AS $select")
      api.refresh(table)
      rows(s"SELECT k, v FROM $table").map(r => Map("k" -> norm(r("k")), "v" -> norm(r("v"))))
    }
    written(
      "SELECT s AS k, COUNT(*) AS v FROM ngs_hk GROUP BY s ORDER BY v DESC, s DESC LIMIT 2"
    ) should contain theSameElementsAs Seq(
      Map("k" -> "a", "v"  -> "2"),
      Map("k" -> "bb", "v" -> "1")
    )
    written(
      "SELECT pz AS k, MIN(n) AS v FROM ngs_w WHERE pz IS NOT NULL GROUP BY pz ORDER BY v DESC " +
      "LIMIT 1"
    ) shouldBe Seq(Map("k" -> "b", "v" -> "4"))
    written(
      "SELECT category AS k, COUNT(*) AS v FROM group_by_completeness_nulls GROUP BY category " +
      "HAVING COUNT(*) > 30 ORDER BY category LIMIT 1"
    ) shouldBe Seq(Map("k" -> "cat_31", "v" -> "31"))
  }

  // ---- writes (AC8, A-3) ------------------------------------------------------------------------

  private val written =
    Shape("W1", Grouped, "", "OK 4 {c=1,pz=c} {c=2,pz=NULL} {c=2,pz=b} {c=3,pz=a}")

  private def inserted(sql: String): Long = run(sql) match {
    case ElasticSuccess(d: DmlResult) => d.inserted
    case other                        => fail(s"[$sql] answered $other")
  }

  behavior of "A write fed by a GROUP BY's NULL group (TF-2c)"

  it should "keep the NULL group's row in INSERT ... SELECT and CREATE TABLE AS SELECT" in {
    fixtures
    ddl("DROP TABLE IF EXISTS ngs_ins")
    ddl("CREATE TABLE ngs_ins (pz KEYWORD, c BIGINT)")
    inserted(
      "INSERT INTO ngs_ins (pz, c) AS SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz"
    ) shouldBe 4L
    api.refresh("ngs_ins")
    withClue("[INSERT ... SELECT] ")(judge(written, rows("SELECT pz, c FROM ngs_ins")))

    ddl("DROP TABLE IF EXISTS ngs_ctas")
    ddl("CREATE TABLE ngs_ctas AS SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz")
    api.refresh("ngs_ctas")
    withClue("[CREATE TABLE AS SELECT] ")(judge(written, rows("SELECT pz, c FROM ngs_ctas")))
  }

  it should "refuse a NULL group into a PRIMARY KEY with a 400 naming the column, writing nothing" in {
    fixtures
    ddl("DROP TABLE IF EXISTS ngs_ins_pk")
    ddl("CREATE TABLE ngs_ins_pk (pz KEYWORD, c BIGINT, PRIMARY KEY (pz))")
    val sql = "INSERT INTO ngs_ins_pk (pz, c) AS SELECT pz, COUNT(*) AS c FROM ngs_w GROUP BY pz"
    run(sql) match {
      case ElasticFailure(error) =>
        error.statusCode shouldBe Some(400)
        error.message should include("primary key column 'pz'")
        error.message should include("nothing was written")
      case other => fail(s"[$sql] answered $other")
    }
    api.refresh("ngs_ins_pk")
    rows("SELECT pz, c FROM ngs_ins_pk") shouldBe empty
    // the remedy the message names
    inserted(
      "INSERT INTO ngs_ins_pk (pz, c) AS SELECT pz, COUNT(*) AS c FROM ngs_w " +
      "WHERE pz IS NOT NULL GROUP BY pz"
    ) shouldBe 3L
  }

  /** A-13: the key a CREATE TABLE AS SELECT inherits from its source's PRIMARY KEY, checked before
    * any pipeline, index or -- OR REPLACE -- delete: `a` is the source's key (`a`, `b`) column the
    * SELECT projects, and one source document has none.
    */
  it should "refuse a NULL group into an inherited PRIMARY KEY before CREATE TABLE AS SELECT creates or replaces anything" in {
    fixtures
    val target = "ngs_ctas_pk"
    val pipeline = s"${target}_ddl_default_pipeline"
    ddl(s"DROP TABLE IF EXISTS $target")
    api.deletePipeline(pipeline, ifExists = true)
    ddl("DROP TABLE IF EXISTS ngs_pk_src")
    ddl("CREATE TABLE ngs_pk_src (id KEYWORD, a KEYWORD, b KEYWORD, n INT, PRIMARY KEY (a, b))")
    implicit val bulkOptions: BulkOptions =
      BulkOptions(defaultIndex = "ngs_pk_src", logEvery = 100000)
    implicit def listToSource[T](list: List[T]): Source[T, NotUsed] =
      Source.fromIterator(() => list.iterator)
    api.bulk[String](
      List(
        """{"id":"s1","a":"x","b":"p","n":1}""",
        """{"id":"s2","a":"y","b":"p","n":2}""",
        """{"id":"s3","b":"q","n":3}"""
      ),
      identity
    ) match {
      case ElasticSuccess(_)     =>
      case ElasticFailure(error) => fail(s"bulk into ngs_pk_src failed: ${error.message}")
    }
    api.refresh("ngs_pk_src")
    withClue("the source, its document with no `a` included: ")(
      rows("SELECT id FROM ngs_pk_src").size shouldBe 3
    )
    val grouped = "SELECT a, COUNT(*) AS c FROM ngs_pk_src GROUP BY a"
    def refused(sql: String, parts: String*): Unit = run(sql) match {
      case ElasticFailure(error) =>
        withClue(s"[$sql] ") {
          error.statusCode shouldBe Some(400)
          parts.foreach(p => error.message should include(p))
        }
      case other => fail(s"[$sql] answered $other")
    }
    val ctas = Seq(
      s"CREATE TABLE $target AS SELECT",
      "'a'",
      "inherits from its source's PRIMARY KEY",
      "nothing was created or replaced",
      "WHERE ... IS NOT NULL"
    )
    val kept = Shape("W2", Grouped, "", "OK 2 {a=x,c=1} {a=y,c=1}")

    // (1) CREATE: refused, no index and no pipeline left behind
    refused(s"CREATE TABLE $target AS $grouped", ctas: _*)
    api.indexExists(target, pattern = false) shouldBe ElasticSuccess(false)
    api.getPipeline(pipeline) shouldBe ElasticSuccess(None)

    // (3) the remedy the message names: created, its rows answered, its pipeline created
    run(
      s"CREATE TABLE $target AS SELECT a, COUNT(*) AS c FROM ngs_pk_src WHERE a IS NOT NULL GROUP BY a"
    ) match {
      case ElasticSuccess(d: DmlResult) => d.inserted shouldBe 2L
      case other                        => fail(s"[CREATE ... IS NOT NULL] answered $other")
    }
    api.refresh(target)
    withClue("[CREATE ... IS NOT NULL] ")(judge(kept, rows(s"SELECT a, c FROM $target")))
    api.getPipeline(pipeline).toOption.flatten should not be empty

    // (2) CREATE OR REPLACE: refused, the existing table and its rows kept
    refused(s"CREATE OR REPLACE TABLE $target AS $grouped", ctas: _*)
    api.refresh(target)
    withClue("[after CREATE OR REPLACE] ")(judge(kept, rows(s"SELECT a, c FROM $target")))

    // (4) INSERT ... SELECT: refused as before, by its own message, nothing written
    refused(
      s"INSERT INTO $target (a, c) AS $grouped",
      "primary key column 'a'",
      "nothing was written"
    )
    api.refresh(target)
    withClue("[after INSERT] ")(judge(kept, rows(s"SELECT a, c FROM $target")))
  }

  // ---- A-15: a view's NULL-aware key, deployed from its DDL text ------------------------------

  /** The `_id` of every document of `index`, as Elasticsearch stores it. */
  private def idsOf(index: String): Set[String] = {
    api.refresh(index)
    val request = new Request("POST", s"/$index/_search")
    request.setEntity(new NStringEntity("""{"size":100}""", ContentType.APPLICATION_JSON))
    val hits = mapper
      .readTree(EntityUtils.toString(restClient.performRequest(request).getEntity))
      .path("hits")
      .path("hits")
    (0 until hits.size()).map(i => hits.get(i).path("_id").asText()).toSet
  }

  /** The processors of `index`'s stored default pipeline that write `_id`: (kind, source). */
  private def idWriters(index: String): Seq[(String, String)] =
    api.getPipeline(s"${index}_ddl_default_pipeline") match {
      case ElasticSuccess(Some(json)) =>
        val processors = mapper.readTree(json).path("processors")
        (0 until processors.size()).map(i => processors.get(i)).flatMap { p =>
          val kind = p.fieldNames().next()
          val body = p.get(kind)
          val source = body.path("source").asText()
          if (body.path("field").asText() == "_id" || source.contains("ctx._id"))
            Some(kind -> source)
          else None
        }
      case other => fail(s"the pipeline of $index: $other")
    }

  behavior of "A view's NULL-aware key (TF-2c, A-15)"

  /** A view whose GROUP BY keeps its NULL groups, deployed from its DDL text alone --
    * `view.update().sql` run as any CREATE TABLE, as the extension runs it, and its `SHOW CREATE
    * TABLE` replayed: `_meta.primary_key_null_aware` makes its `_id` processor the NULL-aware
    * `script`, so (x, NULL) and (x, '') stay two documents where the template merges them. Not on
    * Elasticsearch 6, which has no transforms, hence no view to carry the key.
    */
  it should "deploy a view's NULL-aware key from its DDL text, and replay it from SHOW CREATE TABLE" in {
    val es6 = api.version match {
      case ElasticSuccess(v) => ElasticsearchVersion.isEs6(v)
      case other             => fail(s"version: $other")
    }
    assume(!es6, "a view needs transforms, which Elasticsearch 6 does not have")

    def view(name: String, columns: String, key: Seq[String]): Table = {
      val sql = s"CREATE TABLE $name ($columns, PRIMARY KEY (${key.mkString(", ")}))"
      val table = Parser(sql) match {
        case Right(ct: CreateTable) => ct.schema
        case other                  => fail(s"[$sql] $other")
      }
      table
        .copy(
          processors = Seq(PrimaryKeyProcessor(column = "_id", value = key, nullAware = true)),
          tableType = TableType.MaterializedView
        )
        .update()
    }
    def deployed(table: Table): Unit = {
      ddl(s"DROP TABLE IF EXISTS ${table.name}")
      api.deletePipeline(s"${table.name}_ddl_default_pipeline", ifExists = true)
      ddl(table.sql)
    }
    def indexed(index: String, docs: List[String]): Set[String] = {
      implicit val bulkOptions: BulkOptions = BulkOptions(defaultIndex = index, logEvery = 100000)
      implicit def listToSource[T](list: List[T]): Source[T, NotUsed] =
        Source.fromIterator(() => list.iterator)
      // no `_id` sent: the index's pipeline writes it
      api.bulk[String](docs, identity) match {
        case ElasticSuccess(_)     =>
        case ElasticFailure(error) => fail(s"bulk into $index failed: ${error.message}")
      }
      idsOf(index)
    }

    /** `text` run as the CREATE TABLE of a new index `target`, as a backup is restored: without the
      * settings Elasticsearch generated for the source index, which a create request refuses (=
      * main), and without its pipeline's name, so `target` gets a pipeline of its own.
      */
    def replayed(text: String, target: String): Unit = {
      val statement = Parser(text) match {
        case Right(ct: CreateTable) => ct
        case other                  => fail(s"[$text] does not re-parse: $other")
      }
      val settings = copyableSettings(statement.settings) - "default_pipeline" - "final_pipeline"
      val options: ListMap[String, Value[_]] =
        if (statement.settings.isEmpty) statement.options
        else
          statement.options.updated("settings", app.softnetwork.elastic.sql.ObjectValue(settings))
      ddl(s"DROP TABLE IF EXISTS $target")
      api.deletePipeline(s"${target}_ddl_default_pipeline", ifExists = true)
      ddl(statement.copy(table = target, options = options).sql)
    }

    val index = "ngs_vk2"
    val keyEntry = s"${CompositeKey.NullAwareMetaKey} = true"
    val script = Seq("script" -> CompositeKey.nullAwareScript(Seq("a", "b")))
    // {x, null}, {x, absent}, {x, ''}
    val docs = List(
      """{"a":"x","b":null,"c":1}""",
      """{"a":"x","c":2}""",
      """{"a":"x","b":"","c":3}"""
    )
    val twoKeys = view(index, "a KEYWORD, b KEYWORD, c BIGINT", Seq("a", "b"))

    // the counterfactual: the same view without its key (0.25.0's text) writes the template, under
    // which (x, NULL), (x, absent) and (x, '') are one document
    val template = twoKeys.copy(processors = Nil).update()
    template.sql should not include CompositeKey.NullAwareMetaKey
    deployed(template)
    withClue("[the text without the key] ") {
      idWriters(index).map(_._1) shouldBe Seq("set")
      indexed(index, docs) shouldBe Set("x||")
      // SHOW CREATE TABLE reads no pipeline (`loadSchema`): no key in `_meta`, none in its text
      exec(s"SHOW CREATE TABLE $index") match {
        case ElasticSuccess(SQLResult(sql)) => sql should not include CompositeKey.NullAwareMetaKey
        case other                          => fail(s"SHOW CREATE TABLE $index: $other")
      }
    }

    twoKeys.sql should include(keyEntry)
    deployed(twoKeys)
    withClue("[the view's text] ") {
      idWriters(index) shouldBe script
      indexed(index, docs) shouldBe Set("x||\u0000", "x||")
    }

    // one key: its NULL is the NUL alone
    val oneKey = view("ngs_vk1", "k KEYWORD, c BIGINT", Seq("k"))
    deployed(oneKey)
    val oneKeyDocs = List("""{"k":null,"c":1}""", """{"c":2}""", """{"k":"y","c":3}""")
    withClue("[one key] ")(indexed("ngs_vk1", oneKeyDocs) shouldBe Set("\u0000", "y"))

    // SHOW CREATE TABLE carries the key, and its text replayed writes the script
    val shown = exec(s"SHOW CREATE TABLE $index") match {
      case ElasticSuccess(SQLResult(sql)) => sql
      case other                          => fail(s"SHOW CREATE TABLE $index: $other")
    }
    shown should include(keyEntry)
    val restored = "ngs_vk2_copy"
    replayed(shown, restored)
    withClue("[SHOW CREATE TABLE replayed] ") {
      idWriters(restored) shouldBe script
      indexed(restored, docs) shouldBe Set("x||\u0000", "x||")
    }
  }

  /** The `c` of every document of `index`, by its `_id`, as Elasticsearch stores it. */
  private def storedOf(index: String): Map[String, Long] = {
    api.refresh(index)
    val request = new Request("POST", s"/$index/_search")
    request.setEntity(new NStringEntity("""{"size":100}""", ContentType.APPLICATION_JSON))
    val hits = mapper
      .readTree(EntityUtils.toString(restClient.performRequest(request).getEntity))
      .path("hits")
      .path("hits")
    (0 until hits.size())
      .map(i => hits.get(i))
      .map(hit => hit.path("_id").asText() -> hit.path("_source").path("c").asLong())
      .toMap
  }

  /** Amendment 2 -- every write into a table whose `_id` is NULL-aware addresses the document its
    * pipeline stores, E = `x||` for (x, ''), N = `x||\u0000` for (x, NULL): `VALUES` with a NULL
    * key column, an upsert from a SELECT and from a file (`BulkApi`'s `_id`, `CompositeKey.idOf`),
    * and a GROUP BY's NULL group, which CREATE TABLE AS SELECT stores where a template key refuses
    * it (the A-13 cell above). The counterfactual: the same upserts into the template key land on
    * E, overwriting (x, ''). Not on Elasticsearch 6, as the cell above.
    */
  it should "address every write into a NULL-aware key by its pipeline's _id (Amendment 2)" in {
    val es6 = api.version match {
      case ElasticSuccess(v) => ElasticsearchVersion.isEs6(v)
      case other             => fail(s"version: $other")
    }
    assume(!es6, "a NULL-aware key comes with views, which Elasticsearch 6 does not have")
    fixtures
    val e = "x||"
    val n = "x||\u0000"
    def keyed(name: String): Table = {
      val sql = s"CREATE TABLE $name (a KEYWORD, b KEYWORD, c BIGINT, PRIMARY KEY (a, b))"
      Parser(sql) match {
        case Right(ct: CreateTable) => ct.schema
        case other                  => fail(s"[$sql] $other")
      }
    }
    def deployed(table: Table): Unit = {
      ddl(s"DROP TABLE IF EXISTS ${table.name}")
      api.deletePipeline(s"${table.name}_ddl_default_pipeline", ifExists = true)
      ddl(table.sql)
    }
    val nullAware = keyed("ngs_nk")
      .copy(processors =
        Seq(PrimaryKeyProcessor(column = "_id", value = Seq("a", "b"), nullAware = true))
      )
      .update()
    val template = keyed("ngs_nk_t").update()

    // the upserts' sources: a SELECT answering (x, NULL, 9), a file holding (x, absent, 7)
    load(
      "ngs_nk_src",
      oneShard,
      """{"properties":{"id":{"type":"keyword"},"a":{"type":"keyword"},""" +
      """"b":{"type":"keyword"},"c":{"type":"long"}}}""",
      List("""{"id":"u1","a":"x","b":null,"c":9}""")
    )
    val file = java.io.File.createTempFile("ngs_nk", ".jsonl")
    file.deleteOnExit()
    val writer = new java.io.PrintWriter(file)
    writer.println("""{"a":"x","c":7}""")
    writer.close()
    def upsertFromSelect(target: String): Long = inserted(
      s"INSERT INTO $target (a, b, c) AS SELECT a, b, c FROM ngs_nk_src ON CONFLICT DO UPDATE"
    )
    def upsertFromFile(target: String): Long =
      inserted(s"""COPY INTO $target FROM "${file.getAbsolutePath}" ON CONFLICT DO UPDATE""")

    deployed(nullAware)
    withClue("[NULL-aware] ") {
      idWriters("ngs_nk") shouldBe Seq("script" -> CompositeKey.nullAwareScript(Seq("a", "b")))
      inserted("INSERT INTO ngs_nk (a, b, c) VALUES ('x', '', 1), ('x', NULL, 2)") shouldBe 2L
      withClue("[VALUES] ")(storedOf("ngs_nk") shouldBe Map(e -> 1L, n -> 2L))
      upsertFromSelect("ngs_nk") shouldBe 1L
      withClue("[INSERT ... SELECT upsert] ")(storedOf("ngs_nk") shouldBe Map(e -> 1L, n -> 9L))
      upsertFromFile("ngs_nk") shouldBe 1L
      withClue("[COPY INTO upsert] ")(storedOf("ngs_nk") shouldBe Map(e -> 1L, n -> 7L))
    }

    // the counterfactual: the template key gives a NULL component the `_id` of ''
    deployed(template)
    withClue("[template] ") {
      idWriters("ngs_nk_t").map(_._1) shouldBe Seq("set")
      inserted("INSERT INTO ngs_nk_t (a, b, c) VALUES ('x', '', 1)") shouldBe 1L
      upsertFromSelect("ngs_nk_t") shouldBe 1L
      withClue("[INSERT ... SELECT upsert] ")(storedOf("ngs_nk_t") shouldBe Map(e -> 9L))
      upsertFromFile("ngs_nk_t") shouldBe 1L
      withClue("[COPY INTO upsert] ")(storedOf("ngs_nk_t") shouldBe Map(e -> 7L))
    }

    // a GROUP BY's NULL group into the NULL-aware key the table inherits: stored, under N
    val target = "ngs_nk_g"
    ddl(s"DROP TABLE IF EXISTS $target")
    api.deletePipeline(s"${target}_ddl_default_pipeline", ifExists = true)
    withClue("[CREATE TABLE AS SELECT ... GROUP BY] ") {
      inserted(
        s"CREATE TABLE $target AS SELECT a, b, SUM(c) AS c FROM ngs_nk GROUP BY a, b"
      ) shouldBe 2L
      idWriters(target).map(_._1) shouldBe Seq("script")
      storedOf(target) shouldBe Map(e -> 1L, n -> 7L)
    }
  }

  // ---- R-2c-1: the NULL group's bucket over search.max_buckets ------------------------------------

  private def putMaxBuckets(value: String): Unit = {
    val request = new Request("PUT", "/_cluster/settings")
    request.setEntity(
      new NStringEntity(
        s"""{"persistent":{"search.max_buckets":$value}}""",
        ContentType.APPLICATION_JSON
      )
    )
    val code =
      try restClient.performRequest(request).getStatusLine.getStatusCode
      catch { case e: ResponseException => e.getResponse.getStatusLine.getStatusCode }
    withClue(s"search.max_buckets=$value: ")(code should be < 300)
  }

  behavior of "A GROUP BY whose NULL group passes search.max_buckets (TF-2c)"

  it should "answer as 0.25.0 does, its NULL group left out, rather than fail" in {
    val sql = s"SELECT k, COUNT(*) AS c FROM $mbIndex GROUP BY k"
    val whole = rows(sql)
    whole.size shouldBe 41
    whole.filter(r => r.getOrElse("k", null) == null).map(r => norm(r("c"))) shouldBe Seq("2")
    // 40 key buckets fit, the NULL group's 41st does not: the statement is sent again without it
    putMaxBuckets("40")
    try {
      val capped = rows(sql)
      capped.size shouldBe 40
      capped.filter(r => r.getOrElse("k", null) == null) shouldBe empty
      capped.map(r => norm(r.getOrElse("c", null))).toSet shouldBe Set("1")
    } finally putMaxBuckets("null")
  }

  /** R0-1: a UNION ALL's legs go in ONE `_msearch`, whose refused item Elasticsearch answers inside
    * the multi-search response -- every leg refused (both on `ngs_mb`), or one leg only (`g` on
    * `ngs_w` fits). Answered as 0.25.0 answers them, every leg without its NULL group, by the
    * gateway and by both direct doors.
    */
  it should "answer a UNION ALL of such GROUP BYs as 0.25.0 does, sync and async" in {
    val leg = s"SELECT k, COUNT(*) AS c FROM $mbIndex GROUP BY k"
    val statements = Seq(
      // (statement, rows by default, rows under search.max_buckets=40, the counts then)
      (s"$leg UNION ALL $leg", 82, 80, Set("1")),
      (
        s"SELECT g AS k, COUNT(*) AS c FROM ngs_w GROUP BY g UNION ALL $leg",
        44,
        42,
        Set("1", "2", "4")
      )
    )
    statements.foreach { case (sql, whole, _, _) =>
      withClue(s"[$sql] ")(rows(sql).size shouldBe whole)
    }
    putMaxBuckets("40")
    try {
      statements.foreach { case (sql, _, capped, counts) =>
        def judged(door: String, answer: Seq[Map[String, Any]]): Unit =
          withClue(s"[$door] [$sql] ") {
            answer.size shouldBe capped
            answer.filter(r => r.getOrElse("k", null) == null) shouldBe empty
            answer.map(r => norm(r.getOrElse("c", null))).toSet shouldBe counts
          }
        judged("gateway", rows(sql))
        def direct(result: ElasticResult[ElasticResponse]): Seq[Map[String, Any]] = result match {
          case ElasticSuccess(response) => response.results
          case ElasticFailure(error)    => fail(s"failed: ${error.message}")
        }
        judged("search", direct(api.search(SelectStatement(sql))(NativeContext)))
        judged(
          "searchAsync",
          direct(
            Await.result(
              api.searchAsync(SelectStatement(sql))(system.dispatcher, NativeContext),
              60.seconds
            )
          )
        )
      }
    } finally putMaxBuckets("null")
  }

  /** F3: a subquery whose values pass `search.max_buckets` is refused by Elasticsearch, not counted
    * by the resolver: the message names the setting, and its limit where Elasticsearch states it in
    * what the client keeps (MEASURED on 8.18.3: "[39]") -- never a count of values nobody saw (the
    * branch said "more than 65536 distinct values (65537 or more)" whatever the setting).
    */
  it should "report a subquery's values past search.max_buckets by the cluster's limit" in {
    val sql = s"SELECT id FROM $mbIndex WHERE k IN (SELECT k FROM $mbIndex)"
    withClue("[the control, by default] ")(rows(sql).size shouldBe 40)
    putMaxBuckets("39")
    try {
      run(sql) match {
        case ElasticFailure(error) =>
          withClue(s"[${error.message}] ") {
            error.statusCode shouldBe Some(400)
            error.message should include("search.max_buckets")
            error.message should include("JOIN")
            error.message should not include "65537"
            val major8 = api.version match {
              case ElasticSuccess(v) => !v.trim.startsWith("6.") && !v.trim.startsWith("7.")
              case _                 => false
            }
            if (major8) error.message should include("search.max_buckets (39) allows")
          }
        case ElasticSuccess(_) => fail(s"[$sql] answered past search.max_buckets=39")
      }
    } finally putMaxBuckets("null")
  }
}
