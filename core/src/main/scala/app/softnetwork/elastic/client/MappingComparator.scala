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

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import com.typesafe.scalalogging.StrictLogging

import scala.jdk.CollectionConverters._
import scala.util.{Failure, Success, Try}

/** Story TF-4 (D10) -- what an index's mapping needs to become a wanted one. */
private[client] sealed trait MappingVerdict

private[client] object MappingVerdict {

  /** Nothing to change. */
  case object Equal extends MappingVerdict

  /** `properties` are equal; every differing root key is a PUT mapping parameter the index takes in
    * place (D10's per-key rule passed). `keys` in the wanted mapping's order; `body` is the PUT
    * mapping request, `{key: wanted value}` for each of them.
    */
  final case class RootOnly(keys: Seq[String], body: String) extends MappingVerdict

  /** A migration: `properties` differ, or a root key no PUT mapping applies as sent. */
  case object Different extends MappingVerdict
}

object MappingComparator extends StrictLogging {
  import MappingVerdict._

  /** The root keys a PUT mapping request takes (8.18.3 / 9.0.3 `PutMappingRequest`, which refuses
    * any other client-side, e.g. `subobjects`).
    */
  private[client] val PutMappingKeys: Set[String] = Set(
    "_meta",
    "dynamic",
    "date_detection",
    "numeric_detection",
    "dynamic_date_formats",
    "dynamic_templates",
    "runtime",
    "_source",
    "_routing",
    "_field_names"
  )

  private def parse(json: String): ObjectNode =
    Try(mapper.readTree(json)) match {
      case Success(root: ObjectNode) => root
      case Success(other) =>
        logger.error(s"Failed to parse JSON mapping $json: not an object")
        mapper.createObjectNode()
      case Failure(f) =>
        logger.error(s"Failed to parse JSON mapping $json: ${f.getMessage}", f)
        mapper.createObjectNode()
    }

  private def propertiesOf(mapping: ObjectNode): Map[String, JsonNode] =
    mapping.get("properties") match {
      case properties: ObjectNode =>
        properties.properties().asScala.map(e => e.getKey -> e.getValue).toMap
      case _ => Map.empty
    }

  private def rootKeysOf(mapping: ObjectNode): Seq[String] =
    mapping.fieldNames().asScala.filter(_ != "properties").toList

  /** JSON equality as v0.25.0's comparator (Gson) judged it: objects by key, order ignored; arrays
    * element by element; two numbers by value (`256` and `256.0` are equal), whatever their node
    * type; anything else by value.
    */
  private def same(a: JsonNode, b: JsonNode): Boolean =
    if (a.isObject && b.isObject)
      a.size() == b.size() && a.fieldNames().asScala.forall { key =>
        val other = b.get(key)
        other != null && same(a.get(key), other)
      }
    else if (a.isArray && b.isArray)
      a.size() == b.size() && (0 until a.size()).forall(i => same(a.get(i), b.get(i)))
    else if (a.isNumber && b.isNumber)
      if (a.isIntegralNumber && b.isIntegralNumber) a.bigIntegerValue() == b.bigIntegerValue()
      else a.doubleValue() == b.doubleValue()
    else a == b

  private def compareProperties(
    current: Map[String, JsonNode],
    wanted: Map[String, JsonNode]
  ): Map[String, (Option[JsonNode], Option[JsonNode])] = {
    val allKeys = current.keySet union wanted.keySet
    allKeys.flatMap { key =>
      (current.get(key), wanted.get(key)) match {
        case (Some(oldVal), Some(newVal)) if same(oldVal, newVal) =>
          None // equal
        case (a, b) =>
          Some(key -> (a, b)) // mismatch or missing
      }
    }.toMap
  }

  private def formatDiff(diff: Map[String, (Option[JsonNode], Option[JsonNode])]): String = {
    diff
      .map {
        case (key, (Some(oldV), Some(newV))) =>
          s"Field [$key] changed:\n  old: $oldV\n  new: $newV"
        case (key, (Some(oldV), None)) =>
          s"Field [$key] removed:\n  old: $oldV"
        case (key, (None, Some(newV))) =>
          s"Field [$key] added:\n  new: $newV"
        case _ => ""
      }
      .mkString("\n")
  }

  /** Whether every runtime field name of `current`'s root `runtime` is one of `wanted`'s: a lookup
    * per name in `wanted`'s object, no set built (AC9: the rule is ≤ 5 µs on 50 names).
    */
  private def runtimeNamesKept(current: ObjectNode, wanted: ObjectNode): Boolean =
    current.get("runtime") match {
      case runtime: ObjectNode =>
        wanted.get("runtime") match {
          case kept: ObjectNode =>
            val names = runtime.fieldNames()
            var all = true
            while (all && names.hasNext) all = kept.has(names.next())
            all
          case _ => runtime.size() == 0
        }
      case _ => true
    }

  /** D-TF-62's per-key rule (0 RPC, no version check): the root keys `differing` go in place when
    * each is a PUT mapping parameter, none is `_routing` (ES 6.8 acknowledges the PUT and drops it,
    * ES 8 refuses it), and a differing `runtime` drops no name the index has (ES 8 merges `runtime`
    * by name).
    */
  private[client] def inPlace(
    current: ObjectNode,
    wanted: ObjectNode,
    differing: Seq[String]
  ): Boolean =
    differing.forall(PutMappingKeys.contains) &&
    !differing.contains("_routing") &&
    (!differing.contains("runtime") || runtimeNamesKept(current, wanted))

  /** THE verdict (D3, D10): `properties` compared field by field, as v0.25.0 compared them (added,
    * removed or changed = different); then each root key in `keys`, by value (a key absent from
    * both is equal). A root key only `current` carries is never in `keys`: a key the caller omits
    * is not a change.
    *
    * Equal properties and differing root keys are [[MappingVerdict.RootOnly]] when every differing
    * key is a PUT mapping parameter and D-TF-62's per-key rule (0 RPC, no version check) passes: a
    * differing `_routing` is a migration (ES 6.8 acknowledges the PUT and drops it, ES 8 refuses
    * it), and so is a differing `runtime` dropping a name the index has (ES 8 merges `runtime` by
    * name). Anything else is [[MappingVerdict.Different]].
    *
    * @param keys
    *   the root keys to compare, in the order of the body
    * @param valueOf
    *   the value the PUT body sends for a key (none: the key is left out of the body)
    */
  private[client] def verdictOf(
    current: ObjectNode,
    wanted: ObjectNode,
    keys: Seq[String],
    valueOf: String => Option[JsonNode]
  ): MappingVerdict = {
    val propertiesDiff = compareProperties(propertiesOf(current), propertiesOf(wanted))
    val differing = keys.distinct.filter { key =>
      (Option(current.get(key)), Option(wanted.get(key))) match {
        case (None, None)       => false
        case (Some(a), Some(b)) => !same(a, b)
        case _                  => true
      }
    }
    if (propertiesDiff.nonEmpty) {
      logger.info(formatDiff(propertiesDiff))
      Different
    } else if (differing.isEmpty) Equal
    else {
      logger.info(
        s"Root mapping keys differ: ${differing
          .map(k => s"[$k] old: ${Option(current.get(k)).getOrElse("-")} new: ${Option(wanted.get(k)).getOrElse("-")}")
          .mkString("; ")}"
      )
      if (!inPlace(current, wanted, differing)) Different
      else {
        val body = mapper.createObjectNode()
        differing.foreach(key => valueOf(key).foreach(v => body.set[JsonNode](key, v)))
        RootOnly(differing, mapper.writeValueAsString(body))
      }
    }
  }

  /** The local verdict of `updateMapping` (D3 (1)-(2)): `wanted` against `current`, both parsed and
    * typeless; the root keys `wanted` carries, plus `extraRootKeys`, in that order.
    */
  private[client] def verdictOf(
    current: ObjectNode,
    wanted: ObjectNode,
    extraRootKeys: Seq[String]
  ): MappingVerdict =
    verdictOf(
      current,
      wanted,
      rootKeysOf(wanted) ++ extraRootKeys,
      key => Option(wanted.get(key))
    )

  /** The verdict after D3's probe: `probed` (the wanted mapping as the server stored it) against
    * `current`, on the root keys of `asked` (the wanted mapping, typeless) and the probe's; a key's
    * value from the probe, else from `asked` (what a re-create stores, else what was asked).
    */
  private[client] def probedVerdictOf(
    current: ObjectNode,
    probed: ObjectNode,
    asked: ObjectNode
  ): MappingVerdict =
    verdictOf(
      current,
      probed,
      rootKeysOf(asked) ++ rootKeysOf(probed),
      key => Option(probed.get(key)).orElse(Option(asked.get(key)))
    )

  /** [[verdictOf]] of two mappings as text (typeless both). */
  private[client] def verdict(
    current: String,
    wanted: String,
    extraRootKeys: Set[String] = Set.empty
  ): MappingVerdict =
    verdictOf(parse(current), parse(wanted), extraRootKeys.toSeq.sorted)

  /** Compares two JSON mappings and logs the differences.
    *
    * @param current
    *   - the index's mapping as a JSON string, typeless
    * @param wanted
    *   - the wanted mapping as a JSON string, typeless
    * @param extraRootKeys
    *   - root keys compared beside those `wanted` carries
    * @return
    *   true if there are differences (`properties`, or a root key `wanted` carries), false
    *   otherwise
    */
  def isMappingDifferent(
    current: String,
    wanted: String,
    extraRootKeys: Set[String] = Set.empty
  ): Boolean =
    verdict(current, wanted, extraRootKeys) != Equal
}
