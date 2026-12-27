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

import app.softnetwork.elastic.sql.serialization.JacksonConfig
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.ObjectNode
import org.slf4j.{Logger, LoggerFactory}

import scala.jdk.CollectionConverters._

object MappingConverter {

  private val logger: Logger = LoggerFactory.getLogger(getClass)

  private lazy val mapper: ObjectMapper = JacksonConfig.objectMapper

  def convert(mapping: String, elasticVersion: String): String = {
    val root = mapper.readTree(mapping).asInstanceOf[ObjectNode]
    mapper.writeValueAsString(convert(root, elasticVersion))
  }

  def convert(mapping: ObjectNode, elasticVersion: String): ObjectNode = {
    val stripped = withoutCoreFieldMeta(mapping, elasticVersion)
    if (ElasticsearchVersion.requiresDocTypeWrapper(elasticVersion) && !stripped.has("_doc")) {
      wrapDocType(stripped)
    } else if (
      !ElasticsearchVersion.requiresDocTypeWrapper(elasticVersion) && stripped.has("_doc")
    ) {
      unwrapDocType(stripped)
    } else stripped
  }

  /** SCHEMA-17 (A-170) -- `mapping` without core's keys in its fields' `meta` (`FieldMeta.Keys`),
    * and without a `meta` they leave empty, below Elasticsearch 7.6 (`supportsFieldMeta`), which
    * has no `meta` mapping parameter; `mapping` itself from 7.6 on. A user's own `meta` keys still
    * reach Elasticsearch, and fail there as they always did. A COPY is changed: the table's own
    * mapping (`Table.indexMappings`, a lazy value) is never touched.
    */
  def withoutCoreFieldMeta(mapping: ObjectNode, elasticVersion: String): ObjectNode =
    if (ElasticsearchVersion.supportsFieldMeta(elasticVersion)) mapping
    else {
      val copy = mapping.deepCopy()
      def strip(fields: JsonNode): Unit =
        if (fields != null && fields.isObject)
          fields.elements().asScala.foreach { field =>
            field match {
              case node: ObjectNode =>
                node.get("meta") match {
                  case meta: ObjectNode =>
                    app.softnetwork.elastic.schema.FieldMeta.Keys.foreach(key => meta.remove(key))
                    if (meta.size() == 0) node.remove("meta")
                  case _ =>
                }
                strip(node.get("properties"))
                strip(node.get("fields"))
              case _ =>
            }
          }
      strip(copy.get("properties"))
      Option(copy.get("_doc")).foreach(doc => strip(doc.get("properties")))
      copy
    }

  /** Story TF-4 (D3, #292) -- `mapping` as the writer sends it, typeless: [[withoutCoreFieldMeta]]
    * (what Elasticsearch below 7.6 is sent), then a `_doc` type unwrapped (its keys at the root,
    * after the other root keys). The form every `getMappingProperties` answers, so a wanted mapping
    * and an index's compare key by key; the comparison of `updateMapping` and the `_source` check
    * of a migration read both sides through it. A mapping that is not a JSON object is returned
    * unchanged.
    */
  def typeless(mapping: String, elasticVersion: String): String =
    scala.util.Try(mapper.readTree(mapping)).toOption match {
      case Some(root: ObjectNode) =>
        val typed = typeless(root, elasticVersion)
        if (typed eq root) mapping else mapper.writeValueAsString(typed)
      case _ => mapping
    }

  /** [[typeless]] of a parsed mapping: `mapping` itself when there is nothing to change, else a
    * changed copy (never `mapping`).
    */
  def typeless(mapping: ObjectNode, elasticVersion: String): ObjectNode =
    typeless(mapping, Some(elasticVersion))

  /** [[typeless]] by a version that may be unknown: `None` leaves out the per-major step
    * ([[withoutCoreFieldMeta]]), the one that needs the version, and only unwraps a `_doc` type:
    * `updateMapping`'s comparison when no side holds core's field `meta` ([[holdsCoreFieldMeta]]),
    * or when no version can be read (TF-4 F1); a migration's `_source` check, which reads a root
    * key that step never touches (TF-4 D11, D-TF-71).
    */
  def typeless(mapping: ObjectNode, elasticVersion: Option[String]): ObjectNode = {
    val stripped = elasticVersion.fold(mapping)((v: String) => withoutCoreFieldMeta(mapping, v))
    stripped.get("_doc") match {
      case doc: ObjectNode =>
        val root = mapper.createObjectNode()
        stripped.properties().asScala.foreach { entry =>
          if (entry.getKey != "_doc") root.set[JsonNode](entry.getKey, entry.getValue)
        }
        doc.properties().asScala.foreach(entry => root.set[JsonNode](entry.getKey, entry.getValue))
        root
      case _ => stripped
    }
  }

  /** Story TF-4 (F1) -- whether [[withoutCoreFieldMeta]] below 7.6 changes `mapping`: a field,
    * where it looks (`properties`, a `_doc` type's, object fields, multi-fields), whose `meta`
    * holds one of core's keys or is empty. Otherwise the version changes nothing in [[typeless]],
    * so `updateMapping`'s comparison reads none. Read, never copied.
    */
  def holdsCoreFieldMeta(mapping: ObjectNode): Boolean = {
    def changed(meta: ObjectNode): Boolean =
      meta.size() == 0 || app.softnetwork.elastic.schema.FieldMeta.Keys.exists(k => meta.has(k))
    def holds(fields: JsonNode): Boolean =
      fields != null && fields.isObject && fields.elements().asScala.exists {
        case node: ObjectNode =>
          (node.get("meta") match {
            case meta: ObjectNode => changed(meta)
            case _                => false
          }) || holds(node.get("properties")) || holds(node.get("fields"))
        case _ => false
      }
    val doc = Option(mapping.get("_doc")).map(_.get("properties")).orNull
    holds(mapping.get("properties")) || holds(doc)
  }

  /** [[withoutCoreFieldMeta]] of a mapping as text (`MappingApi.setMapping`). */
  def withoutCoreFieldMeta(mapping: String, elasticVersion: String): String =
    if (ElasticsearchVersion.supportsFieldMeta(elasticVersion)) mapping
    else
      mapper.readTree(mapping) match {
        case root: ObjectNode =>
          mapper.writeValueAsString(withoutCoreFieldMeta(root, elasticVersion))
        case _ => mapping
      }

  private def wrapDocType(mappingsNode: ObjectNode): ObjectNode = {
    if (!mappingsNode.has("_doc")) {
      logger.info(s"Wrapping mappings from '_doc' type")
      val root = mapper.createObjectNode()
      // Wrap into _doc
      root.set("_doc", mappingsNode)
      root
    } else {
      mappingsNode
    }
  }

  private def unwrapDocType(mappingsNode: ObjectNode): ObjectNode = {
    val root = mapper.createObjectNode()

    if (mappingsNode.has("_doc")) {
      logger.info(s"Unwrapping mappings from '_doc' type")
      val doc = mappingsNode.get("_doc").asInstanceOf[ObjectNode]
      doc
        .properties()
        .forEach(entry => {
          root.set(entry.getKey, entry.getValue)
        })
      root
    } else {
      mappingsNode
    }
  }
}
