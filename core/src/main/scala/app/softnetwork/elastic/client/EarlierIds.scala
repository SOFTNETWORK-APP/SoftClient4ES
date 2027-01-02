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

import app.softnetwork.elastic.client.bulk.{BulkAction, BulkItem}
import app.softnetwork.elastic.client.result.ElasticError
import app.softnetwork.elastic.sql.schema.{CompositeKey, NullKeyColumn}
import com.fasterxml.jackson.databind.JsonNode

import scala.jdk.CollectionConverters._

/** Where an upserted row goes. ONE rule ([[EarlierIds.placed]]):
  *
  *   1. where a row of the SAME key already is; 2. else under the `_id` its table gives it, if
  *      Elasticsearch can hold that one and no row of another key is there; 3. else under a digest
  *      of its key (`CompositeKey.digestOf`), which is one of the places 1. looks at.
  *
  * Two keys never end on one `_id`: that would lose a row, silently.
  *
  * A row that is only created (`DO NOTHING`) follows the same rule: one of its key found by 1. is
  * left as it is, and nothing is sent.
  *
  * An upsert addresses its row by the `_id` its table's pipeline writes (`CompositeKey.idOf`).
  * 0.25.0 addressed a key holding `"`, `\` or a control character, a dotted key and an array one by
  * another text (`CompositeKey.earlierIdOf`), and the rows of a JOIN by a digest of the key: a row
  * a table holds only through such upserts is stored there, and must be updated there, or it is
  * stored twice. `BulkApi` asks Elasticsearch for those rows, once per bulk request that holds such
  * an item; this object holds the question, its answer and the choice.
  */
private[client] object EarlierIds {

  /** The writes that address the row of their key: an upsert updates it, a `create` leaves it. */
  def addressesRow(action: BulkAction.BulkAction): Boolean =
    action == BulkAction.UPDATE || action == BulkAction.CREATE

  /** An item under the `_id` its table gives it, and the other ones its row may be stored under.
    *
    * @param earlier
    *   the ones an earlier version wrote, the first being the one 0.25.0 would write
    * @param digest
    *   the last resort; `None` for an item with nothing to look for, which goes where it says
    */
  final case class Keyed(
    item: BulkItem,
    earlier: List[String] = Nil,
    digest: Option[String] = None
  ) {

    def asked: Boolean = digest.isDefined

    /** Every `_id` the row may be stored under, in the order they are preferred. */
    def places: List[String] = item.id.toList ++ earlier ++ digest
  }

  /** The hits one search answers (`index.max_result_window`). */
  val MaxHits: Int = 10000

  /** `item` under `id`, looked for under `earlier` too. An empty `id` is no key: the caller's `_id`
    * stands, and without one Elasticsearch refuses the item.
    */
  def keyed(item: BulkItem, id: String, earlier: List[String], digest: => String): Keyed =
    if (id.isEmpty) Keyed(item.copy(id = earlier.headOption.orElse(Some(id))))
    else {
      val under = item.copy(id = Some(id))
      if (earlier.isEmpty && CompositeKey.writable(id)) Keyed(under)
      else Keyed(under, earlier, Some(digest))
    }

  /** Where a row is: its index -- "" when only one is asked, whose name may be an alias, not the
    * hits' -- and its `_id`.
    */
  type Place = (String, String)

  /** The rows found, each with the `_id` its table gives its own key; `Left` when the table may not
    * be read.
    */
  type Found = Either[ElasticError, Map[Place, String]]

  /** The search for the rows stored under `ids`, with their key columns: in `indices` when the
    * table is partitioned, each on its own.
    */
  def query(ids: Seq[String], indices: Seq[String], columns: Seq[String]): String = {
    val body = mapper.createObjectNode()
    body.put("size", asked(ids, indices).min(MaxHits.toLong).toInt)
    val source = body.putObject("_source").putArray("includes")
    columns.foreach(column => source.add(column))
    val filter = body.putObject("query").putObject("bool").putArray("filter")
    val values = filter.addObject().putObject("ids").putArray("values")
    ids.foreach(id => values.add(id))
    if (indices.nonEmpty) {
      val names = filter.addObject().putObject("terms").putArray("_index")
      indices.foreach(index => names.add(index))
    }
    mapper.writeValueAsString(body)
  }

  /** The rows [[query]] may find: one per `_id` and index. */
  def asked(ids: Seq[String], indices: Seq[String]): Long =
    ids.size.toLong * math.max(1, indices.size)

  def hits(response: JsonNode): JsonNode = response.path("hits").path("hits")

  /** The rows found, each with the `_id` its table gives its OWN key: a row found under an `_id` is
    * the item's only if both have the same key (`q"t` is stored under `q\"t`, which is the text of
    * another key). "" for a row whose key is not in its `_source`, which is then no item's.
    */
  def stored(
    response: JsonNode,
    indices: Seq[String],
    columns: Seq[String],
    form: CompositeKey.Form
  ): Map[Place, String] =
    hits(response)
      .elements()
      .asScala
      .map { hit =>
        val index = if (indices.isEmpty) "" else hit.path("_index").asText()
        (index, hit.path("_id").asText()) -> ownId(hit.path("_source"), columns, form)
      }
      .toMap

  private def ownId(source: JsonNode, columns: Seq[String], form: CompositeKey.Form): String =
    if (source.isObject)
      try CompositeKey.idOf(
        mapper.convertValue(source, classOf[Map[String, Any]]),
        columns,
        form
      )
      catch { case _: NullKeyColumn => "" }
    else ""

  /** The item where the rule above puts its row, `stored` being the rows found; `None` for a
    * `create` whose row is one of them.
    *
    * Under a digest it goes as a [[BulkAction.CREATE_AT]]: the table's pipeline would write its own
    * `_id` over the one a `create` is sent with.
    */
  def placed(
    keyed: Keyed,
    indices: Seq[String],
    stored: Map[Place, String]
  ): Option[BulkItem] =
    (keyed.item.id, keyed.digest) match {
      case (Some(id), Some(digest)) =>
        val index = if (indices.isEmpty) "" else keyed.item.index
        def at(place: String): Option[String] = stored.get((index, place))
        val created = keyed.item.action == BulkAction.CREATE
        keyed.places.find(at(_).contains(id)) match {
          case Some(_) if created => None
          case Some(found)        => Some(keyed.item.copy(id = Some(found)))
          case None if CompositeKey.writable(id) && at(id).isEmpty => Some(keyed.item)
          case None =>
            val action = if (created) BulkAction.CREATE_AT else keyed.item.action
            Some(keyed.item.copy(id = Some(digest), action = action))
        }
      case _ => Some(keyed.item)
    }

  /** The item as 0.25.0 wrote it: what is left when its row cannot be looked for. */
  def unchecked(keyed: Keyed): BulkItem =
    keyed.earlier.headOption.fold(keyed.item)(earlier => keyed.item.copy(id = Some(earlier)))
}
