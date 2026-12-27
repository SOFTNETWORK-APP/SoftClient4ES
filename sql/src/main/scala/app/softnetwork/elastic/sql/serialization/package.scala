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

package app.softnetwork.elastic.sql

import com.fasterxml.jackson.annotation.JsonInclude
import com.fasterxml.jackson.core.`type`.TypeReference
import com.fasterxml.jackson.databind.node.{ArrayNode, ObjectNode}
import com.fasterxml.jackson.databind.{
  DeserializationFeature,
  JsonNode,
  ObjectMapper,
  SerializationFeature
}
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule
import com.fasterxml.jackson.module.scala.{ClassTagExtensions, DefaultScalaModule}

import scala.collection.immutable.ListMap
import scala.language.implicitConversions
import scala.jdk.CollectionConverters._

package object serialization {

  /** Jackson ObjectMapper configuration */
  object JacksonConfig {
    lazy val objectMapper: ObjectMapper = {
      val mapper = new ObjectMapper() with ClassTagExtensions

      // Scala module for native support of Scala types
      mapper.registerModule(DefaultScalaModule)

      // Java Time module for java.time.Instant, LocalDateTime, etc.
      mapper.registerModule(new JavaTimeModule())

      // Setup for performance
      mapper.configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
      mapper.configure(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS, false)
      mapper.configure(SerializationFeature.FAIL_ON_EMPTY_BEANS, false)

      // Ignores null values in serialization
      mapper.setSerializationInclusion(JsonInclude.Include.NON_NULL)

      // Optimizations
      mapper.configure(SerializationFeature.INDENT_OUTPUT, false) // No pretty print
      mapper.configure(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS, false)

      mapper
    }
  }

  implicit def mapToJsonNode(value: Map[String, Any]): JsonNode = {
    import JacksonConfig.{objectMapper => mapper}
    mapper.valueToTree[JsonNode](value.asJava)
  }

  implicit def jsonNodeToString(node: JsonNode): String = {
    import JacksonConfig.{objectMapper => mapper}
    mapper.writeValueAsString(node)
  }

  implicit def jsonNodeToMap(value: JsonNode): ListMap[String, Any] = {
    import JacksonConfig.{objectMapper => mapper}
    import java.util.{Map => JMap, List => JList}

    def toScala(value: Any): Any = value match {
      case m: JMap[_, _] =>
        ListMap(m.asScala.toSeq.map { case (k, v) => k.toString -> toScala(v) }: _*)
      case l: JList[_] => l.asScala.toList.map(toScala)
      case other       => other
    }

    toScala(
      mapper.convertValue(
        value,
        new TypeReference[java.util.LinkedHashMap[String, AnyRef]] {}
      )
    ).asInstanceOf[ListMap[String, Any]]
  }

  implicit def objectValueToObjectNode(value: ObjectValue): ObjectNode = {
    import JacksonConfig.{objectMapper => mapper}
    val node = mapper.createObjectNode()
    updateNode(node, value.value)
    node
  }

  implicit def objectValuesToObjectNode(values: ObjectValues): ArrayNode = {
    import JacksonConfig.{objectMapper => mapper}
    val node = mapper.createArrayNode()
    values.values.foreach { value =>
      node.add(value)
    }
    node
  }

  implicit def objectValueToMap(value: ObjectValue): ListMap[String, Any] = {
    val node: ObjectNode = value
    node
  }

  private[sql] def updateNode(node: ObjectNode, updates: Map[String, Value[_]]): ObjectNode = {
    import JacksonConfig.{objectMapper => mapper}

    updates.foreach { case (k, v) =>
      v match {
        case Null                 => node.putNull(k)
        case BooleanValue(b)      => node.put(k, b)
        case StringValue(s)       => node.put(k, s)
        case ByteValue(b)         => node.put(k, b)
        case ShortValue(s)        => node.put(k, s)
        case IntValue(i)          => node.put(k, i)
        case LongValue(l)         => node.put(k, l)
        case DoubleValue(d)       => node.put(k, d)
        case FloatValue(f)        => node.put(k, f)
        case IdValue              => node.put(k, s"${v.value}")
        case IngestTimestampValue => node.put(k, s"${v.value}")
        case v: Values[_, _] =>
          val arrayNode = mapper.createArrayNode()
          v.values.foreach {
            case Null            => arrayNode.addNull()
            case BooleanValue(b) => arrayNode.add(b)
            case StringValue(s)  => arrayNode.add(s)
            case ByteValue(b)    => arrayNode.add(b)
            case ShortValue(s)   => arrayNode.add(s)
            case IntValue(i)     => arrayNode.add(i)
            case LongValue(l)    => arrayNode.add(l)
            case DoubleValue(d)  => arrayNode.add(d)
            case FloatValue(f)   => arrayNode.add(f)
            case ObjectValue(o)  => arrayNode.add(updateNode(mapper.createObjectNode(), o))
            case _               => // do nothing
          }
          node.set(k, arrayNode)
        case ObjectValue(value) =>
          if (value.nonEmpty)
            node.set(k, updateNode(mapper.createObjectNode(), value))
        case _ => // do nothing
      }
    }
    node
  }

  implicit def jsonNodeToObjectValue(
    node: JsonNode
  )(implicit ignoredKeys: Set[String] = Set.empty): ObjectValue = {
    ObjectValue(extractObject(node, ignoredKeys))
  }

  private[elastic] def extractObject(
    node: JsonNode,
    ignoredKeys: Set[String] = Set.empty
  ): ListMap[String, Value[_]] = {
    val conversion: Seq[(String, Value[_])] =
      node
        .properties()
        .asScala
        .flatMap { entry =>
          val key = entry.getKey
          val value = entry.getValue

          if (ignoredKeys.contains(key)) {
            None
          } else {
            Value(value).map(key -> Value(_))
          }
        }
        .toList
    ListMap(conversion: _*)
  }

  /** Story TF-4 (A-5) -- an alias body (`filter`, routing, flags) as [[extractObject]] lifts it,
    * with ONE difference: the JSON text `"null"` stays the text, `StringValue("null")`, at any
    * depth. [[Value.apply]] reads that text as SQL NULL, so a filter on the text `"null"` (a term
    * on a keyword holding `"null"`) lost its value, and an array holding it (`["null","a"]`) threw.
    * The keys keep the order of the JSON object. Every other value is read as `extractObject` reads
    * it (an array is typed by its first element; an array of arrays throws as there).
    *
    * The one builder of an alias body read from Elasticsearch into a table
    * (`schema.Index.toTable`), and of the filter `TableAlias.ddl` renders (#292).
    */
  private[elastic] def aliasBody(node: JsonNode): ObjectValue =
    ObjectValue(aliasEntries(node))

  private def aliasEntries(node: JsonNode): ListMap[String, Value[_]] =
    listMapOf[String, Value[_]](
      node
        .properties()
        .asScala
        .iterator
        .flatMap(entry => aliasValue(entry.getValue).map(entry.getKey -> _))
    )

  private def aliasValue(node: JsonNode): Option[Value[_]] =
    if (node.isTextual && node.asText() == "null") Some(StringValue("null"))
    else if (node.isObject) Some(ObjectValue(aliasEntries(node)))
    else if (node.isArray) Some(aliasArray(node.elements().asScala.flatMap(aliasValue).toList))
    else Value(node).map(raw => Value(raw))

  /** The values of an array, typed by the first one as [[Value.apply]] types a sequence. */
  private def aliasArray(values: Seq[Value[_]]): Value[_] =
    values.headOption match {
      case None                  => EmptyValues()
      case Some(_: StringValue)  => StringValues(values.asInstanceOf[Seq[StringValue]])
      case Some(_: ByteValue)    => ByteValues(values.asInstanceOf[Seq[ByteValue]])
      case Some(_: ShortValue)   => ShortValues(values.asInstanceOf[Seq[ShortValue]])
      case Some(_: IntValue)     => IntValues(values.asInstanceOf[Seq[IntValue]])
      case Some(_: LongValue)    => LongValues(values.asInstanceOf[Seq[LongValue]])
      case Some(_: FloatValue)   => FloatValues(values.asInstanceOf[Seq[FloatValue]])
      case Some(_: DoubleValue)  => DoubleValues(values.asInstanceOf[Seq[DoubleValue]])
      case Some(_: BooleanValue) => BooleanValues(values.asInstanceOf[Seq[BooleanValue]])
      case Some(_: ObjectValue)  => ObjectValues(values.asInstanceOf[Seq[ObjectValue]])
      case _                     => throw new IllegalArgumentException("Unsupported Values type")
    }

  private[elastic] def extractArray(
    node: JsonNode
  ): Seq[Value[_]] = {
    node
      .elements()
      .asScala
      .flatMap { element =>
        Value(element).map(Value(_))
      }
      .toSeq
  }

  implicit def toJson(json: String): JsonNode = {
    import JacksonConfig.{objectMapper => mapper}
    mapper.readTree(json)
  }

  implicit def stringToObjectValue(json: String): ObjectValue = {
    import JacksonConfig.{objectMapper => mapper}
    mapper.readTree(json)
  }

}
