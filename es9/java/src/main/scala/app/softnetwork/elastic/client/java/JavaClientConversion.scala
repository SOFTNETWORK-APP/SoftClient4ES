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

import app.softnetwork.elastic.sql.serialization.JacksonConfig
import co.elastic.clients.elasticsearch.core.{MsearchResponse, SearchResponse}
import co.elastic.clients.elasticsearch.core.search.Hit
import co.elastic.clients.json.{JsonBuffer, JsonData, JsonpSerializable}
import co.elastic.clients.json.jackson.{
  JacksonJsonpGenerator,
  JacksonJsonpMapper,
  JacksonJsonpParser
}
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.{NullNode, ObjectNode}
import com.fasterxml.jackson.databind.util.TokenBuffer

import java.io.{IOException, StringWriter}
import scala.util.Try
import scala.util.control.NonFatal

trait JavaClientConversion { _: JavaClientCompanion =>
  private[this] val jsonpMapper = new JacksonJsonpMapper(JacksonConfig.objectMapper)

  /** Convert any Elasticsearch response to JSON string */
  protected def convertToJson[T <: JsonpSerializable](response: T): String = {
    val stringWriter = new StringWriter()
    val generator = jsonpMapper.jsonProvider().createGenerator(stringWriter)
    try {
      response.serialize(generator, jsonpMapper)
      generator.flush()
      stringWriter.toString
    } catch {
      case ex: Exception =>
        logger.error(s"Failed to convert response to JSON: ${ex.getMessage}", ex)
        throw new IOException("Failed to serialize Elasticsearch response", ex)
    } finally {
      try generator.close()
      catch {
        case NonFatal(ex) =>
          logger.warn(s"Failed to close JSON generator: ${ex.getMessage}")
      }
    }
  }

  /** Convert any Elasticsearch response to a Jackson tree without going through a JSON string.
    *
    * The response is serialized into a [[TokenBuffer]] — a token-level copy with no character
    * writing, no string escaping and no re-parsing — and the tree is read back from those tokens.
    * On the scroll hot path the string round-trip (serialize to `StringWriter`, then
    * `mapper.readTree`) was measured at ~19% of the sidecar CPU during JOIN leg extraction
    * (softclient4es-arrow#160), dominated by per-character string writing and re-parsing costs that
    * both scale with the number and width of the selected columns.
    */
  protected def convertToTree[T <: JsonpSerializable](response: T): JsonNode = {
    val buffer = new TokenBuffer(JacksonConfig.objectMapper, false)
    val generator = new JacksonJsonpGenerator(buffer)
    try {
      response.serialize(generator, jsonpMapper)
      generator.flush()
      val parser = buffer.asParser()
      try {
        val tree: JsonNode = JacksonConfig.objectMapper.readTree(parser)
        tree
      } finally {
        try parser.close()
        catch {
          case NonFatal(ex) =>
            logger.warn(s"Failed to close token-buffer parser: ${ex.getMessage}")
        }
      }
    } catch {
      case ex: Exception =>
        logger.error(s"Failed to convert response to a Jackson tree: ${ex.getMessage}", ex)
        throw new IOException("Failed to convert Elasticsearch response to a Jackson tree", ex)
    } finally {
      try generator.close()
      catch {
        case NonFatal(ex) =>
          logger.warn(s"Failed to close JSON generator: ${ex.getMessage}")
      }
    }
  }

  /** Build the minimal response-envelope tree the row parser consumes, from hits whose `_source`
    * was already parsed as a Jackson tree by the transport (document type [[ObjectNode]]).
    *
    * This is the single-parse hits path (softclient4es-arrow#160): each `_source` node is
    * re-parented into the envelope untouched — no serialization, no re-parse. The row parser reads
    * exactly `_id`, `_index`, `_source`, `_ignored`, `inner_hits` and `fields` per hit, and the
    * envelope carries nothing else. A hit carrying `fields` (doc values, script fields, the
    * `fields` API) takes the same path (TF-1d): its `_source` is re-parented, and each `fields`
    * value is read once from the tokens the transport buffered (see [[fieldValueTree]]). A hit
    * carrying `inner_hits` (UNNEST legs) falls back to a whole-hit [[convertToTree]] to keep full
    * shape fidelity — still token-level, never a string.
    */
  protected def hitsToResponseNode(hits: _root_.java.util.List[Hit[ObjectNode]]): ObjectNode = {
    val root = JacksonConfig.objectMapper.createObjectNode()
    val hitsArray = root.putObject("hits").putArray("hits")
    hits.forEach { hit =>
      if (hit.innerHits().isEmpty) {
        val hitNode = hitsArray.addObject()
        Option(hit.id()).foreach(id => hitNode.put("_id", id))
        // SCHEMA-6 (D6) -- the index the hit came from: a several-valued cell names it, and the
        // `ALTER TABLE` remedy it proposes, never the statement's pattern (which no ALTER accepts)
        Option(hit.index()).foreach(index => hitNode.put("_index", index))
        Option(hit.source()).foreach(source => hitNode.set[JsonNode]("_source", source))
        // SCHEMA-2 (D8) -- the fields Elasticsearch ignored (`ignore_malformed`): core answers a
        // date it ignored as NULL, as the clients reading the raw body do
        val ignored = hit.ignored()
        if (ignored != null && !ignored.isEmpty) {
          val paths = hitNode.putArray("_ignored")
          ignored.forEach { path =>
            paths.add(path)
            ()
          }
        }
        // TF-1d (D5) -- the values in the order the hit holds them, the order a whole-hit
        // conversion writes them; a hit without `fields` carries no `fields` key
        val fields = hit.fields()
        if (fields != null && !fields.isEmpty) {
          val fieldsNode = hitNode.putObject("fields")
          val entries = fields.entrySet().iterator()
          while (entries.hasNext) {
            val entry = entries.next()
            fieldsNode.set[JsonNode](entry.getKey, fieldValueTree(entry.getValue))
          }
        }
      } else {
        hitsArray.add(convertToTree(hit))
      }
    }
    root
  }

  /** TF-1d (D3) -- a `fields` value as a tree, read once.
    *
    * The transport buffers each `fields` value as Jackson tokens (a [[JsonBuffer]] whose parser is
    * a [[JacksonJsonpParser]]): the tree is read from those tokens by the mapper [[convertToTree]]
    * reads with, so the node classes are the ones a whole-hit conversion answers, and nothing is
    * copied. An integer beyond the long range (an `unsigned_long` doc value of 2^63 or more), which
    * the buffer holds as its text, is read as a big integer; serializing the buffer back, as a
    * whole-hit [[convertToTree]] does, casts that text to a number and throws. Any other value
    * (built in code, or buffered by another mapper) is converted by [[convertToTree]], as before.
    */
  private[this] def fieldValueTree(value: JsonData): JsonNode =
    value match {
      case buffer: JsonBuffer =>
        buffer.asParser() match {
          case parser: JacksonJsonpParser =>
            val tokens = parser.jacksonParser()
            try {
              val tree: JsonNode = JacksonConfig.objectMapper.readTree(tokens)
              if (tree == null) NullNode.getInstance() else tree
            } finally {
              // a plain catch, not `Try(...).failed`: on a successful close that one builds an
              // exception, stack trace included, for every value read
              try tokens.close()
              catch {
                case NonFatal(ex) =>
                  logger.warn(s"Failed to close fields-value parser: ${ex.getMessage}")
              }
            }
          case other =>
            Try(other.close())
            convertToTree(value)
        }
      case _ => convertToTree(value)
    }

  /** Response tree of a one-shot search (#228), single-parse.
    *
    * Hits-only responses — the common row-shaped case — re-parent the `_source` trees the transport
    * already parsed (see [[hitsToResponseNode]]) and carry the typed `_shards` section (see
    * [[withShards]]); aggregation-bearing responses serialize the whole envelope once at token
    * level via [[convertToTree]], never through a String.
    */
  protected def searchResponseToTree(response: SearchResponse[ObjectNode]): JsonNode =
    if (response.aggregations() != null && !response.aggregations().isEmpty)
      convertToTree(response)
    else withShards(hitsToResponseNode(response.hits().hits()), response.shards())

  /** Carry a one-shot response's `_shards` into its hits-only tree: core reads it to answer a
    * search on which some shards failed as an error, not as the rows of the shards that succeeded.
    * The typed section is converted at token level, never through a String (#228).
    */
  protected def withShards[S <: JsonpSerializable](root: ObjectNode, shards: S): ObjectNode = {
    if (shards != null) root.set[JsonNode]("_shards", convertToTree(shards))
    root
  }

  /** Response tree of a multi search (#228), single-parse.
    *
    * The `responses` array is rebuilt item by item with the same policy as
    * [[searchResponseToTree]]; a failed item keeps full fidelity so core still sees its `error`
    * object.
    */
  protected def msearchResponseToTree(response: MsearchResponse[ObjectNode]): JsonNode = {
    val root = JacksonConfig.objectMapper.createObjectNode()
    val responses = root.putArray("responses")
    response.responses().forEach { item =>
      if (item.isResult) {
        val result = item.result()
        if (result.aggregations() != null && !result.aggregations().isEmpty) {
          responses.add(convertToTree(result))
        } else {
          responses.add(withShards(hitsToResponseNode(result.hits().hits()), result.shards()))
        }
      } else {
        responses.add(convertToTree(item))
      }
    }
    root
  }
}
