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

import app.softnetwork.elastic.schema.Index
import app.softnetwork.elastic.sql.{ObjectValue, StringValue, Value}
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.{AlterTable, AlterTableAlias, CreateTable}
import app.softnetwork.elastic.sql.serialization._
import com.fasterxml.jackson.databind.JsonNode
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.collection.immutable.ListMap
import scala.jdk.CollectionConverters._

/** Story TF-4 (D1, D2, A-5; AC4, B2 + R-77): an alias filter read back is raw, renders as it is
  * stored, and its `ddl` parses back to the same filter -- on both read paths (an `_alias` body,
  * `AliasApi.getAliases`, through [[TableAlias.fromJson]]; a table's alias, `Table.indexAliases`,
  * through the A-5 builder and [[TableAlias.apply]]).
  */
class TableAliasSpec extends AnyFlatSpec with Matchers {

  /** The filters of the population (archive F.6): f1-f7, then f8 (a nested array). */
  private val filters: Seq[(String, String)] = Seq(
    "f1" -> """{"term":{"k":{"value":"a"}}}""",
    "f2" -> """{"bool":{"should":[{"term":{"k":"a"}},{"term":{"k":"b"}}]}}""",
    "f3" -> """{"terms":{"k":["a","b"]}}""",
    "f4" -> """{"terms":{"n":[1,2]}}""",
    "f5" -> """{"range":{"n":{"gte":1,"lte":2}}}""",
    "f6" -> """{"term":{"k":"null"}}""",
    "f7" -> """{"bool":{"filter":[{"term":{"k":"a"}},{"range":{"n":{"gte":1}}}],"must_not":{"exists":{"field":"m"}}}}"""
  )

  private val f8 = """{"terms":{"k":[["a"],["b"]]}}"""

  private def tree(json: String): JsonNode = mapper.readTree(json)

  private def text(node: JsonNode): String = mapper.writeValueAsString(node)

  /** An `_alias` body as Elasticsearch answers it. */
  private def body(filter: String): String = s"""{"filter":$filter,"routing":"r1"}"""

  /** Read back by `getAliases`. */
  private def fromJson(filter: String): TableAlias =
    TableAlias.fromJson("t", "a", tree(body(filter)))

  /** Read back by `loadSchema(...).indexAliases`: `GET /t` through `Index(...).schema`. */
  private def fromTable(filter: String): TableAlias = {
    val document =
      s"""{"t":{"aliases":{"a":${body(
        filter
      )}},"mappings":{"properties":{"k":{"type":"keyword"},"n":{"type":"integer"}}},"settings":{"index":{"number_of_shards":"1"}}}}"""
    val aliases = Index("t", document).schema.indexAliases
    aliases.map(_.alias) shouldBe Seq("a")
    aliases.head
  }

  /** No [[Value]] anywhere in a filter: raw Scala values only (D1). */
  private def valuesIn(value: Any): Seq[Any] = value match {
    case v: Value[_]                   => Seq(v)
    case m: scala.collection.Map[_, _] => m.values.toSeq.flatMap(valuesIn)
    case i: Iterable[_]                => i.toSeq.flatMap(valuesIn)
    case _                             => Nil
  }

  /** The filter `ddl` parses back to, as [[TableAlias.apply]] builds it from the statement. */
  private def reparsed(alias: TableAlias): TableAlias =
    Parser(alias.ddl) match {
      case Right(AlterTable(table, _, List(AlterTableAlias(name, value: ObjectValue)), _)) =>
        TableAlias(table, name, value)
      case other => fail(s"${alias.ddl} -> $other")
    }

  behavior of "an alias filter read back (TF-4 D1, D2)"

  for {
    (label, filter) <- filters
    (path, readBack) <- Seq[(String, String => TableAlias)](
      "getAliases" -> fromJson,
      "loadSchema" -> fromTable
    )
  } it should s"be raw, render as stored and parse back from its ddl [$label · $path]" in {
    val alias = readBack(filter)
    withClue(s"filter=${alias.filter} ") {
      valuesIn(alias.filter) shouldBe empty
      // the ONE render: the stored tree (v0.25.0: Values walked as beans)
      text(alias.node.get("filter")) shouldBe text(tree(filter))
      alias.node.get("routing").asText() shouldBe "r1"
      alias.node.has("is_write_index") shouldBe false
      // the ddl parses, and to the same body
      val back = reparsed(alias)
      text(back.node) shouldBe text(alias.node)
    }
  }

  it should "read the same filter on both paths, the text \"null\" kept (A-5)" in {
    filters.foreach { case (label, filter) =>
      withClue(s"[$label] ") {
        fromTable(filter).node.toString shouldBe fromJson(filter).node.toString
      }
    }
    fromTable(filters(5)._2).filter shouldBe ListMap("term" -> ListMap("k" -> "null"))
    fromJson("""{"terms":{"k":["null","a"]}}""").filter shouldBe
    ListMap("terms" -> ListMap("k" -> List("null", "a")))
  }

  it should "keep a nested array on the getAliases path, and refuse it in the ddl (f8, pre-existing)" in {
    val alias = fromJson(f8)
    text(alias.node.get("filter")) shouldBe text(tree(f8))
    // the A-5 builder types an array by its first element, as `Value.apply` does (U4.f8)
    an[Exception] should be thrownBy alias.ddl
  }

  it should "render the flags only when true" in {
    val node = TableAlias
      .fromJson(
        "t",
        "a",
        tree(
          """{"is_write_index":true,"is_hidden":false,"index_routing":"i","search_routing":"s"}"""
        )
      )
      .node
    text(node) shouldBe """{"index_routing":"i","search_routing":"s","is_write_index":true}"""
    TableAlias("t", "a").node.toString shouldBe "{}"
  }

  behavior of "TableAlias.node (TF-4 D2)"

  it should "render a bean-free filter as v0.25.0's valueToTree did (parity)" in {
    val filter: ListMap[String, Any] = ListMap(
      "bool" -> ListMap(
        "filter" -> List(
          ListMap("term"  -> ListMap("k" -> "a")),
          ListMap("range" -> ListMap("n" -> ListMap("gte" -> 1, "lt" -> 2L, "boost" -> 1.5)))
        ),
        "must"                 -> Vector(ListMap("exists" -> Map("field" -> "m"))),
        "minimum_should_match" -> Some(1),
        "flag"                 -> true,
        "dropped"              -> null
      )
    )
    // v0.25.0's render, verbatim: `mapper.valueToTree[JsonNode](filter.asJava)`
    text(TableAlias("t", "a", filter = filter).node.get("filter")) shouldBe
    text(mapper.valueToTree[JsonNode](filter.asJava))
  }

  it should "unwrap a Value at any depth" in {
    val filter: ListMap[String, Any] = ListMap(
      "term" -> ObjectValue(ListMap("k" -> ObjectValue(ListMap("value" -> StringValue("a")))))
    )
    text(TableAlias("t", "a", filter = filter).node.get("filter")) shouldBe
    """{"term":{"k":{"value":"a"}}}"""
  }

  it should "refuse a value it cannot render, naming its class (#457)" in {
    final class Bean(val x: Int)
    val error = intercept[IllegalArgumentException] {
      TableAlias("t", "a", filter = ListMap("term" -> ListMap("k" -> new Bean(1)))).node
    }
    error.getMessage should include("an alias filter cannot hold a value of")
    error.getMessage should include("Bean")
  }

  behavior of "an alias filter declared in DDL (TF-4 D2)"

  private val declared: Seq[(String, String, String)] = Seq(
    ("f1", "(term = (k = (value = \"a\")))", """{"term":{"k":{"value":"a"}}}"""),
    ("f3", "(terms = (k = [\"a\",\"b\"]))", """{"terms":{"k":["a","b"]}}"""),
    ("f5", "(range = (n = (gte = 1, lte = 2)))", """{"range":{"n":{"gte":1,"lte":2}}}""")
  )

  for ((label, ddl, json) <- declared)
    it should s"store the declared JSON tree [$label · CREATE TABLE, SET ALIAS]" in {
      val created = Parser(
        s"CREATE TABLE t (k KEYWORD, n INT) OPTIONS (aliases = (a = (filter = $ddl)))"
      ) match {
        case Right(ct: CreateTable) => ct.schema.indexAliases
        case other                  => fail(s"$other")
      }
      created.map(_.alias) shouldBe Seq("a")
      text(created.head.node.get("filter")) shouldBe json

      val set = Parser(s"ALTER TABLE t SET ALIAS a = (filter = $ddl)") match {
        case Right(AlterTable(_, _, List(AlterTableAlias(name, value)), _)) =>
          TableAlias("t", name, value)
        case other => fail(s"$other")
      }
      text(set.node.get("filter")) shouldBe json
      text(reparsed(set).node) shouldBe text(set.node)
    }
}
