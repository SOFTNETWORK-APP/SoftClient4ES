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

package app.softnetwork.elastic.client.jest

import app.softnetwork.elastic.client.AliasApi
import app.softnetwork.elastic.client.result.ElasticResult
import app.softnetwork.elastic.sql.schema.TableAlias
import com.fasterxml.jackson.databind.JsonNode
import io.searchbox.client.JestResult
import io.searchbox.indices.aliases.{
  AddAliasMapping,
  AliasMapping,
  GetAliases,
  ModifyAliases,
  RemoveAliasMapping
}

import scala.jdk.CollectionConverters._

/** Alias management API for Jest (Elasticsearch HTTP Client).
  * @see
  *   [[AliasApi]] for generic API documentation
  */
trait JestAliasApi extends AliasApi with JestClientHelpers {
  _: JestIndicesApi with JestClientCompanion =>

  /** Add an alias to an index.
    * @see
    *   [[AliasApi.addAlias]]
    */
  private[client] def executeAddAlias(alias: TableAlias): ElasticResult[Boolean] =
    executeJestBooleanAction(
      operation = "addAlias",
      index = Some(s"${alias.table} -> ${alias.alias}"),
      retryable = false // Aliases operations can not be retried
    ) {
      // TF-4 (D2): the alias's whole `_alias` body (filter, routing, the flags), as Java
      // collections Gson serialises: `AddAliasMapping` cannot carry `is_write_index`
      new ModifyAliases.Builder(
        new JestAliasApi.NodeAliasMapping(
          alias.table,
          alias.alias,
          javaOf(alias.node).asInstanceOf[java.util.Map[String, AnyRef]]
        )
      ).build()
    }

  /** A JSON node as the Java collections and values Gson serialises. */
  private def javaOf(node: JsonNode): AnyRef =
    if (node.isObject) {
      val map = new java.util.LinkedHashMap[String, AnyRef]()
      node.properties().asScala.foreach(entry => map.put(entry.getKey, javaOf(entry.getValue)))
      map
    } else if (node.isArray) {
      val list = new java.util.ArrayList[AnyRef]()
      node.elements().asScala.foreach(element => list.add(javaOf(element)))
      list
    } else if (node.isTextual) node.asText()
    else if (node.isBoolean) java.lang.Boolean.valueOf(node.asBoolean())
    else if (node.isNumber) node.numberValue()
    else null

  /** Remove an alias from an index.
    * @see
    *   [[AliasApi.removeAlias]]
    */
  private[client] def executeRemoveAlias(index: String, alias: String): ElasticResult[Boolean] =
    executeJestBooleanAction(
      operation = "removeAlias",
      index = Some(s"$index -> $alias"),
      retryable = false
    ) {
      new ModifyAliases.Builder(
        new RemoveAliasMapping.Builder(index, alias).build()
      ).build()
    }

  /** Check if an alias exists.
    * @see
    *   [[AliasApi.aliasExists]]
    */
  override private[client] def executeAliasExists(alias: String): ElasticResult[Boolean] =
    executeJestAction(
      operation = "aliasExists",
      index = Some(alias),
      retryable = true
    ) {
      new GetAliases.Builder()
        .addAlias(alias)
        .build()
    }(result => !result.getJsonObject.getAsJsonObject().entrySet().isEmpty)

  /** Get aliases for a given index.
    * @see
    *   [[AliasApi.getAliases]]
    */
  private[client] def executeGetAliases(index: String): ElasticResult[String] =
    executeJestAction[JestResult, String](
      operation = "getAliases",
      index = Some(index),
      retryable = true
    ) {
      new GetAliases.Builder()
        .addIndex(index)
        .build()
    } { result =>
      result.getJsonString
    }

  /** Swap an alias from an old index to a new index atomically.
    * @see
    *   [[AliasApi.swapAlias]]
    */
  override private[client] def executeSwapAlias(
    oldIndex: String,
    newIndex: String,
    alias: String
  ): ElasticResult[Boolean] =
    executeJestBooleanAction(
      operation = "swapAlias",
      index = Some(s"$oldIndex -> $newIndex"),
      retryable = false
    ) {
      new ModifyAliases.Builder(
        Seq(
          // ✅ Remove from old index
          new RemoveAliasMapping.Builder(oldIndex, alias).build(),
          // ✅ Add to new index
          new AddAliasMapping.Builder(newIndex, alias).build()
        ).asJava
      ).build()
    }
}

object JestAliasApi {

  /** Story TF-4 (D2) -- an `add` alias action carrying a whole `_alias` body: `{"add": {"index",
    * "alias", <body>}}`.
    */
  private[jest] final class NodeAliasMapping(
    index: String,
    aliasName: String,
    body: java.util.Map[String, AnyRef]
  ) extends AliasMapping {

    override def getType: String = "add"

    override def getData: java.util.List[java.util.Map[String, AnyRef]] = {
      val params = new java.util.LinkedHashMap[String, AnyRef]()
      params.put("index", index)
      params.put("alias", aliasName)
      params.putAll(body)
      val action = new java.util.LinkedHashMap[String, AnyRef]()
      action.put(getType, params)
      java.util.Collections.singletonList[java.util.Map[String, AnyRef]](action)
    }
  }
}
