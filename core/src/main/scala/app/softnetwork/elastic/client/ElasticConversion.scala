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

import app.softnetwork.elastic.sql.query.{
  Bucket,
  Desc,
  GroupedRowOrder,
  NullGroup,
  RankedGroups,
  SQLAggregation,
  SingleSearch
}
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode
import org.json4s.{Extraction, Formats}

import java.time.{Instant, LocalDate, LocalDateTime, LocalTime, ZoneId, ZonedDateTime}
import java.time.format.DateTimeFormatter
import scala.collection.immutable.ListMap
import scala.collection.mutable.ListBuffer
import scala.util.Try
import scala.jdk.CollectionConverters._

trait ElasticConversion {

  import ElasticConversion.DocumentIdField

  // Distinctly named to avoid colliding with the `logger` member that
  // `ClientCompanion`'s self-type contributes where this trait is mixed in.
  private val conversionLogger: org.slf4j.Logger =
    org.slf4j.LoggerFactory.getLogger(getClass)

  /** Whether result rows surface the Elasticsearch document id as an `_id` column. Disabled by
    * default; wired to the `elastic.include-document-id` HOCON setting through
    * [[ElasticClientApi]].
    */
  protected def includeDocumentId: Boolean = false

  /** Whether result rows keep an `_id` column: either the document-id column is enabled, or the
    * query selects `_id` explicitly. Evaluated once per parse / per stream — never per row. Only
    * window-enrichment base rows ever carry an `_id` the user did not ask for (the ordinal lookup
    * matches rows by document id — see `retainDocumentId` on the parse methods); the enrichment
    * paths hoist this decision and drop the id while rebuilding each row. Plain search and scroll
    * rows never get one injected in the first place, keeping the hot paths free of any per-row
    * strip.
    */
  private[client] def keepsDocumentId(requestedFields: Seq[String]): Boolean =
    includeDocumentId || requestedFields.contains(DocumentIdField)

  def convertTo[T](map: Map[String, Any])(implicit m: Manifest[T], formats: Formats): T = {
    val jValue = Extraction.decompose(map)
    jValue.extract[T]
  }

  def convertTo[T](response: ElasticResponse)(implicit
    m: Manifest[T],
    formats: Formats
  ): Try[Seq[T]] = {
    Try(
      response.results.map { row =>
        convertTo[T](row)(m, formats)
      }
    )
  }

  // Formatters for elasticsearch ISO 8601 date/time strings
  private val isoDateTimeFormatter = DateTimeFormatter.ISO_DATE_TIME
  private val isoDateFormatter = DateTimeFormatter.ISO_DATE
  private val isoTimeFormatter = DateTimeFormatter.ISO_TIME

  /** main entry point : parse json response from elasticsearch Handles both single search and
    * multi-search (msearch/UNION ALL) responses
    *
    * @param fields
    *   all requested fields in their original SQL SELECT order (output column names after alias
    *   resolution). When non-empty, rows are normalized to include all fields (with null for
    *   missing ones) and ordered to match the SQL SELECT order.
    */
  def parseResponse(
    results: String,
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, ClientAggregation],
    fields: Seq[String] = Seq.empty,
    nestedHits: Map[String, Seq[(String, String)]] = Map.empty,
    explodeNested: Boolean = true,
    retainDocumentId: Boolean = false
  )(implicit context: ConversionContext): Try[Seq[ListMap[String, Any]]] =
    Try(mapper.readTree(results)).flatMap { json =>
      parseResponseTree(
        json,
        fieldAliases,
        aggregations,
        fields,
        nestedHits,
        explodeNested,
        retainDocumentId
      )
    }

  /** Node-level twin of [[parseResponse]] (#228): same single/multi dispatch, but the caller hands
    * over an already-parsed Jackson tree. This is the entry the client executors use so each
    * Elasticsearch response is parsed exactly once — never serialized back to a String for core to
    * re-parse.
    */
  /** `rowInvariants` carries one constant map PER RESPONSE, aligned with the queries that produced
    * them (#253 FOLD-IN 1). A UNION ALL leg has its OWN constants -- `SELECT category, 2 AS flag
    * ... UNION ALL SELECT category, 3 AS flag ...` must project 2 into the first leg's rows and 3
    * into the second's -- so they cannot be applied to the concatenated result after the fact.
    * Empty (the default) means project nothing, which is what every scroll-page caller wants.
    */
  def parseResponseTree(
    results: JsonNode,
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, ClientAggregation],
    fields: Seq[String] = Seq.empty,
    nestedHits: Map[String, Seq[(String, String)]] = Map.empty,
    explodeNested: Boolean = true,
    retainDocumentId: Boolean = false,
    rowInvariants: Seq[ListMap[String, Any]] = Seq.empty,
    legProjections: Seq[LegProjection] = Seq.empty
  )(implicit context: ConversionContext): Try[Seq[ListMap[String, Any]]] = {
    var json = results
    if (json.has("responses")) {
      json = json.get("responses")
    }
    // Check if it's a multi-search response (array of responses)
    if (json.isArray) {
      parseMultiSearchResponse(
        json,
        fieldAliases,
        aggregations,
        fields,
        nestedHits,
        explodeNested,
        retainDocumentId,
        rowInvariants,
        legProjections
      )
    } else {
      // Single search response
      parseSingleSearchResponse(
        json,
        fieldAliases,
        aggregations,
        fields,
        nestedHits,
        explodeNested,
        retainDocumentId,
        rowInvariants.headOption.getOrElse(ListMap.empty)
      )
    }
  }

  /** Parse a multi-search response (array of search responses) Used for UNION ALL queries
    */
  def parseMultiSearchResponse(
    jsonArray: JsonNode,
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, ClientAggregation],
    fields: Seq[String] = Seq.empty,
    nestedHits: Map[String, Seq[(String, String)]] = Map.empty,
    explodeNested: Boolean = true,
    retainDocumentId: Boolean = false,
    rowInvariants: Seq[ListMap[String, Any]] = Seq.empty,
    legProjections: Seq[LegProjection] = Seq.empty
  )(implicit context: ConversionContext): Try[Seq[ListMap[String, Any]]] =
    Try {
      val responses = jsonArray.elements().asScala.toList

      // 🔴 One seed per response, or none at all. A short `rowInvariants` would silently give the
      // unmatched legs a NULL constant column -- the defect class issue #253 exists to close --
      // so a misalignment fails here instead of reaching the caller. `Seq.empty` is the only
      // legitimate short form and means "this caller declares no constants" (every scroll page).
      require(
        rowInvariants.isEmpty || rowInvariants.size == responses.size,
        s"rowInvariants must carry one entry per response (got ${rowInvariants.size} " +
        s"for ${responses.size} responses)"
      )

      // Same contract, same reason (issue #354): a short list would silently give the unmatched
      // legs ANOTHER leg's projection, which is the defect the per-leg projections exist to close.
      require(
        legProjections.isEmpty || legProjections.size == responses.size,
        s"legProjections must carry one entry per response (got ${legProjections.size} " +
        s"for ${responses.size} responses)"
      )

      // Collect all errors
      val errors = responses.zipWithIndex.collect {
        case (response, idx) if response.has("error") =>
          val errorMsg = Option(response.get("error").get("reason"))
            .map(_.asText())
            .getOrElse("Unknown error")
          s"Query ${idx + 1}: $errorMsg"
      }

      if (errors.nonEmpty) {
        throw new Exception(s"Elasticsearch errors in multi-search:\n${errors.mkString("\n")}")
      } else {
        // Parse each response and combine all rows
        // Each leg carries its OWN row-invariant constants (#253 FOLD-IN 1): a UNION of
        // `SELECT category, 2 AS flag ...` and `SELECT category, 3 AS flag ...` seeds 2 into the
        // first leg's rows and 3 into the second's. They are placed as each leg's rows are BUILT,
        // which is also why the legs being concatenated afterwards costs nothing.
        val allRows = responses.zipWithIndex.flatMap { case (response, leg) =>
          if (!response.has("error")) {
            // 🔴 Issue #354 — a leg builds its rows from ITS OWN projection, then column `i`
            // takes the name the FIRST branch gave column `i` (SQL-92 §7.10). Handing every leg
            // the first branch's names and aliases was the defect: `multiple.fieldAliases` merges
            // the branches' maps keyed by SOURCE field, so `SELECT id AS x … UNION ALL SELECT id
            // AS y …` kept ONE of the two and BOTH branches' rows came back as `y`, with the `x`
            // the analyst asked for null-filled — branch 1's own rows included.
            val leg0 = legProjections.lift(leg)
            val byName = leg0.flatMap(_.rows)
            val legRows = jsonToRows(
              response,
              leg0.map(_.fieldAliases).getOrElse(fieldAliases),
              // and from ITS OWN aggregation plan: the merged one keeps the LAST branch's
              // aggregation per name, which may not be the one THIS branch's request emitted
              leg0.map(_.aggregations).getOrElse(aggregations),
              leg0.map(_.fields).getOrElse(fields),
              leg0.map(_.nestedHits).getOrElse(nestedHits),
              explodeNested,
              retainDocumentId,
              rowInvariants.lift(leg).getOrElse(ListMap.empty),
              outputFields = leg0.map(_ => fields).getOrElse(Seq.empty),
              // ...and in the type the result gives each column (`SetOperationValues`)
              converters = leg0.flatMap(_.converters).orNull
            )(leg0.flatMap(_.context).getOrElse(context))
            // TF-2c (A-9): the leg's groups ordered, skipped and cut as its own search does, by the
            // names its rows now carry
            val ordered = leg0.flatMap(_.order).fold(legRows) { order =>
              groupedRows(
                response,
                legRows,
                legOrderAsNamed(order, leg0.map(_.fields).getOrElse(fields), fields)
              )
            }
            // SCHEMA-17 (A-165 N): rows matched by name, converted per name
            byName.fold(ordered)(convert => ordered.map(convert))
          } else {
            Seq.empty
          }
        }
        allRows
      }
    }

  /** TF-2c (A-9) -- a `UNION ALL` leg's order by the names its rows carry once `jsonToRows` has
    * renamed its column `i` to the first branch's (`outputFields`, issue #354): a column of the
    * leg's projection by its new name -- its GROUP BY key columns too (A-14), by which its NULL
    * group's row is told -- any other (an aggregate only the ORDER BY reads) as it is.
    */
  private def legOrderAsNamed(
    order: GroupedRowOrder,
    legFields: Seq[String],
    outputFields: Seq[String]
  ): GroupedRowOrder =
    if (legFields.size != outputFields.size || legFields == outputFields) order
    else {
      val renamed = legFields.zip(outputFields).toMap
      order.renamed(column => renamed.getOrElse(column, column))
    }

  /** Parse a single search response
    */
  def parseSingleSearchResponse(
    json: JsonNode,
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, ClientAggregation],
    fields: Seq[String] = Seq.empty,
    nestedHits: Map[String, Seq[(String, String)]] = Map.empty,
    explodeNested: Boolean = true,
    retainDocumentId: Boolean = false,
    rowInvariants: ListMap[String, Any] = ListMap.empty
  )(implicit context: ConversionContext): Try[Seq[ListMap[String, Any]]] =
    Try {
      // check if it is an error response
      if (json.has("error")) {
        val errorMsg = Option(json.get("error").get("reason"))
          .map(_.asText())
          .getOrElse("Unknown Elasticsearch error")
        throw new Exception(s"Elasticsearch error: $errorMsg")
      } else {
        jsonToRows(
          json,
          fieldAliases,
          aggregations,
          fields,
          nestedHits,
          explodeNested,
          retainDocumentId,
          rowInvariants
        )
      }
    }

  /** Cross-join the per-root aggregation rows into result rows.
    *
    * 🔴 NO ROWS IN, NO ROWS OUT. The fold's initial value is one EMPTY row, so an aggregation that
    * matched nothing -- `"buckets": []` over an empty index or a `WHERE` that excludes everything
    * -- used to fall straight through it and yield that seed, which `rowNormalizer` then
    * null-filled into a phantom all-NULL row. MEASURED: `SELECT category FROM t GROUP BY category`
    * over an empty index returned 1 row of `ListMap(category -> null)`, and with issue #253's
    * seeded constants the phantom row carried REAL values, which is worse.
    *
    * The phantom predates 0.22.0 for the aggregate-BEARING spelling; issue #253 moved the
    * aggregate-free spelling off the scroll path (which returned no rows) onto this one. The guard
    * is applied to BOTH, because a rule justified by correctness takes no "except" -- one all-null
    * row is wrong for either spelling.
    */
  private def combineAggregationRows(
    rows: Seq[ListMap[String, Any]]
  ): Seq[ListMap[String, Any]] =
    if (rows.isEmpty) Seq.empty
    else
      rows
        .groupBy(_.getOrElse("bucket_root", "").toString)
        .values
        .foldLeft(Seq(ListMap.empty[String, Any])) { (acc, group) =>
          for {
            accMap   <- acc
            groupMap <- group
          } yield accMap ++ groupMap
        }
        .map(_ - "bucket_root")

  /** The rows of ONE aggregation response of a GROUP BY as the statement asks for them: its
    * rankings computed (`GroupedRowOrder.ranks`), then [[orderGroupedRows]], then without the
    * columns read only for them.
    *
    * @throws HiddenGroups
    *   when the response does not tell the statement's first groups (`GroupedRowOrder.page`):
    *   Elasticsearch left groups out of a level, and one of them may belong on the page. The
    *   response is read only then: a page that can hide nothing pays nothing. The rows of a
    *   statement with a HAVING go with it ([[HiddenGroups.page]]), and what the levels that hide
    *   some answered: what to ask next is decided on it ([[GroupsRequest.next]]).
    */
  private[client] def groupedRows(
    response: JsonNode,
    rows: Seq[ListMap[String, Any]],
    order: GroupedRowOrder
  ): Seq[ListMap[String, Any]] =
    if (order.page.isEmpty && order.ranks.isEmpty)
      orderGroupedRows(rows, order)(identity).map(withoutCarried(order))
    else {
      val levels = order.page
        .map(_.levels.size)
        .getOrElse(order.presorted match {
          case GroupedRowOrder.Presorted.Sorted(keys) => keys.size
          case _                                      => 1
        })
      val groups = new Array[Long](levels)
      val cuts = cutLevelsOf(response, levels, groups)
      if (cuts.isEmpty) {
        if (order.ranks.isEmpty)
          orderGroupedRows(rows, order)(identity).map(withoutCarried(order))
        else rankedRows(rows, order)
      } else {
        // a level that must answer every group did not: no other request tells more
        order.page
          .fold(order.asksEveryGroup) { page =>
            page.every.filter(_ => cuts.exists(cut => page.whole.contains(cut.level)))
          }
          .foreach(why => throw HiddenGroups(why))
        // groups with no value first: only one shard tells them
        if (response.path("_shards").path("total").asInt(1) > 1)
          order.page.flatMap(_.oneShard).foreach { case (why, from) =>
            if (cuts.exists(_.level >= from))
              throw HiddenGroups(why.copy(ranked = order.ranks.nonEmpty), whole = Some(from))
          }
        // every row in the statement's order, then the page once it is known to hold its groups
        val all = orderGroupedRows(rows, order.copy(limit = None, offset = None))(identity)
        val hiding = order.page.toList.flatMap(hiddenGroupsOf(rows, all, order, _, cuts))
        val ranked = order.ranks.nonEmpty
        def answer: Seq[ListMap[String, Any]] =
          if (ranked) rankedRows(rows, order)
          else skippedAndCut(all, order).map(withoutCarried(order))
        if (hiding.isEmpty) answer
        else {
          val short = hiding.groupBy { case (cut, _) => cut.level }.toList.sortBy(_._1).map {
            case (level, hidden) =>
              HiddenGroups.Short(
                level,
                parents = hidden.size,
                rows = hidden.map { case (cut, _) => (cut.until - cut.from).toLong }.sum,
                heads = hidden.map { case (_, heads) => heads.rows.toLong }.sum
              )
          }
          throw HiddenGroups(
            GroupedRowOrder.Hidden(hiding.flatMap(_._2.column.toList).headOption, ranked),
            // a rank counts groups the HAVING may have hidden
            if (!ranked && order.page.exists(_.filtered)) Some(answer) else None,
            short,
            groups.toList
          )
        }
      }
    }

  /** A level that holds, inside one parent, more groups than it answers.
    *
    * @param level
    *   its place in the GROUP BY, 0 the outermost
    * @param from
    *   the place, among the rows of the response, of the first row of the groups it answers
    * @param until
    *   the place after their last one: the groups it left out come there, in the order the level is
    *   sent with (the row of its NULL group comes after them)
    * @param answered
    *   how many of the groups it answers have a row
    * @param fewest
    *   the documents of the last group it answers
    */
  private case class CutLevel(level: Int, from: Int, until: Int, answered: Int, fewest: Long)

  /** The [[CutLevel]] s of `response`, a GROUP BY of `levels` levels: `sum_other_doc_count` counts
    * the documents of the groups a `terms` level holds and does not answer (0 when it answers them
    * all, on every major). The levels are walked in the order the reader flattens them in
    * ([[parseAggregationsWith]]), the root guard of the NULL groups merged in them, so that a row
    * is told by its place. The buckets of the last level are counted, never read. `answered`
    * receives the groups each level answers, all its parents together.
    */
  private def cutLevelsOf(
    response: JsonNode,
    levels: Int,
    answered: Array[Long]
  ): Seq[CutLevel] = {
    val last = levels - 1
    val cuts = Seq.newBuilder[CutLevel]
    var row = 0

    // `raw` is `level` as Elasticsearch answered it, before the guard's groups were merged after
    // its own, or null where none was: the groups left out come after its own
    def readLevel(level: JsonNode, raw: JsonNode, depth: Int): Unit = {
      val buckets = level.get("buckets")
      val own = if (raw eq null) buckets else raw.get("buckets")
      val from = row
      if (depth <= last) answered(depth) += own.size()
      var groups = 0
      var i = 0
      if (depth == last) {
        i = own.size()
        row += i
        groups = i
      } else
        while (i < own.size()) {
          val before = row
          read(buckets.get(i), if (raw eq null) null else own.get(i), depth + 1)
          if (row > before) groups += 1
          i += 1
        }
      val others = level.get("sum_other_doc_count")
      if ((others ne null) && others.asLong() > 0L) {
        val fewest = if (i == 0) None else docCountOf(own.get(i - 1), "doc_count")
        cuts += CutLevel(depth, from, row, groups, fewest.getOrElse(Long.MaxValue))
      }
      while (i < buckets.size()) {
        inside(buckets.get(i), depth)
        i += 1
      }
    }

    // a bucket no other one was merged with
    def inside(bucket: JsonNode, depth: Int): Unit =
      if (depth == last) row += 1 else read(bucket, null, depth + 1)

    // the levels `aggs` holds, then their NULL groups (`raw` as above)
    def read(aggs: JsonNode, raw: JsonNode, depth: Int): Unit = {
      var nested = false
      var nulls = 0
      val entries = aggs.properties().iterator()
      while (entries.hasNext) {
        val entry = entries.next()
        val value = entry.getValue
        if (value.has("buckets")) {
          nested = true
          if (isNullSibling(entry.getKey)) nulls += 1
          else
            readLevel(value, if (raw eq null) null else raw.get(entry.getKey), depth)
        } else if (value.isObject && value.has("doc_count")) {
          // a `nested` level, or the filter inside it
          nested = true
          read(value, null, depth)
        }
      }
      if (nulls > 0) {
        val siblings = aggs.properties().iterator()
        while (siblings.hasNext) {
          val entry = siblings.next()
          if (entry.getValue.has("buckets") && isNullSibling(entry.getKey)) {
            val each = entry.getValue.get("buckets").elements()
            while (each.hasNext) {
              val bucket = each.next()
              if (!docCountOf(bucket, "doc_count").contains(0L)) inside(bucket, depth)
            }
          }
        }
      }
      // a bucket with no level below it is a row
      if (!nested) row += 1
    }

    val aggs = response.path("aggregations")
    if (aggs.isObject) {
      val merged = withNullGuardsMerged(aggs)
      read(merged, if (merged eq aggs) null else aggs, 0)
    }
    cuts.result()
  }

  /** The levels that keep the page from being told by `rows`, the rows of a response as they come,
    * `cuts` being the levels of it that left groups out, and `all` the same rows in the statement's
    * order -- each with the groups that hide some of its own because they have no value --, or
    * none: it is told.
    *
    * ONE rule: a level that left groups out hides one of the first n + m when one of those could
    * come before the page's last row. They come after every group the level answers, in the order
    * it is sent with, which is the statement's inside its parent; but for the groups with no value,
    * which Elasticsearch may put first there where the statement wants them last. So nothing is
    * hidden:
    *   - by a level that answers n + m groups whose place is known (an upper level is taken at its
    *     count: past every bucket, one the ORDER BY does not order may hide a group, as
    *     `known_limitations.md` says);
    *   - by a level the HAVING does not leave short (`Page.having`): those it left out fail it;
    *   - by a level whose last group known to be in its place is no earlier than the page's last
    *     row ([[comesAfterThePage]]).
    */
  private def hiddenGroupsOf(
    rows: Seq[ListMap[String, Any]],
    all: Seq[ListMap[String, Any]],
    order: GroupedRowOrder,
    page: GroupedRowOrder.Page,
    cuts: Seq[CutLevel]
  ): Seq[(CutLevel, HeadNulls)] =
    if (page.unordered && all.size >= page.groups) Nil
    else {
      val items = rows.toIndexedSeq
      val end = all.lift(page.groups - 1)
      val last = page.levels.size - 1
      def hides(cut: CutLevel): Option[(CutLevel, HeadNulls)] =
        if (cut.level < last) {
          val told = cut.level >= page.having || cut.answered >= page.groups ||
            page.fewest.get(cut.level).exists(cut.fewest < _) ||
            comesAfterThePage(cut, items, end, order, page, None)
          if (told) None else Some(cut -> HeadNulls(0, None, None))
        } else {
          val heads = headNullsOf(items, cut.from, cut.until, order)
          val told = cut.answered - heads.rows >= page.groups ||
            (cut.answered < page.groups && page.having <= last) ||
            comesAfterThePage(cut, items, end, order, page, heads.blind)
          if (told) None else Some(cut -> heads)
        }
      cuts.flatMap(cut => hides(cut).toList)
    }

  /** Do the groups `cut` left out all come after `end`, the page's last row -- `None`: there are
    * fewer rows than the page asks for -- or tie with it, by the sort keys of `order`?
    *
    * They come no earlier than the last row `cut` answers: equal to it on the keys of the levels
    * above, then after it by the keys the level is ordered by. `blind` is the sort column that row
    * tells nothing by (`HeadNulls.blind`). A level no row of which is left is told by the row
    * before it, as far as the ORDER BY is the levels' keys in their order: the parents come in it.
    * A level the ORDER BY does not order (an upper one, sent with every bucket) is told by none.
    *
    * With no sort key, the rows come in the statement's order: a place among them is enough.
    */
  private def comesAfterThePage(
    cut: CutLevel,
    rows: IndexedSeq[ListMap[String, Any]],
    end: Option[ListMap[String, Any]],
    order: GroupedRowOrder,
    page: GroupedRowOrder.Page,
    blind: Option[String]
  ): Boolean =
    if (!order.sorts) cut.until >= page.groups
    else if (end.isEmpty || cut.until == 0) false
    else {
      val row = rows(cut.until - 1)
      val emptied = cut.until == cut.from
      val last = page.levels.size - 1
      // negative: one may come before the page's last row; positive: none does; 0: a tie so far
      var place = 0
      val keys = order.sortKeys.iterator.zipWithIndex
      while (place == 0 && keys.hasNext) {
        val ((column, direction), i) = keys.next()
        val level = page.levels.indexOf(column)
        val nullFirst = order.nullsFirst.contains(column)
        val told =
          if (emptied) level == i && level < cut.level && !nullFirst
          else !blind.contains(column) && (cut.level == last || (level >= 0 && level <= cut.level))
        if (!told) place = -1
        else {
          place = compareSortCells(
            unwrapCell(row.getOrElse(column, null)),
            unwrapCell(end.get.getOrElse(column, null)),
            nullFirst,
            direction == Desc
          )
          // the level's own key, or the parent of a level with no row: strictly after that row's
          if (place == 0 && level == (if (emptied) cut.level - 1 else cut.level)) place = 1
        }
      }
      place >= 0
    }

  /** The groups of ONE level that have no value for a sort key and came first for it, among those
    * that tie, on the keys before it, with the last group answered: the groups that have a value
    * there are not all seen.
    *
    * @param rows
    *   how many there are
    * @param column
    *   the first such key's column
    * @param blind
    *   the column the last group answered has no value for: its tie shows none
    */
  private case class HeadNulls(rows: Int, column: Option[String], blind: Option[String])

  /** The [[HeadNulls]] of `rows(from)` to `rows(until - 1)`, the groups ONE level answers in the
    * order Elasticsearch gives them. None where the groups with no value came last: the rows say
    * where this major puts them.
    */
  private def headNullsOf(
    rows: IndexedSeq[ListMap[String, Any]],
    from: Int,
    until: Int,
    order: GroupedRowOrder
  ): HeadNulls = {
    val columns = order.sortKeys.map(_._1).toArray
    val last = columns.lastIndexWhere(order.headNulls.contains)
    def cell(i: Int, column: String): Any = unwrapCell(rows(i).getOrElse(column, null))
    var doubtful = 0
    var found: Option[String] = None
    var blind: Option[String] = None
    var start = from
    var i = 0
    while (i <= last && start < until) {
      val column = columns(i)
      if (order.headNulls.contains(column)) {
        var j = start
        while (j < until && (cell(j, column).asInstanceOf[AnyRef] eq null)) j += 1
        if (j > start) {
          doubtful += j - start
          found = found.orElse(Some(column))
          if (j == until) blind = Some(column)
          start = j
        }
      }
      if (start < until && i < last) {
        // the rows that tie with the last one on this key too
        val end = cell(until - 1, column)
        var j = until - 1
        while (
          j > start &&
          compareSortCells(cell(j - 1, column), end, nullFirst = false, desc = false) == 0
        ) j -= 1
        start = j
      }
      i += 1
    }
    HeadNulls(doubtful, found, blind)
  }

  /** `rows` with its rankings (`GroupedRowOrder.ranks`), then ordered, past the OFFSET and cut to
    * the LIMIT. A ranking counts every group before the ones it ranks: `rows` are every group of
    * the statement, or, in the order its rankings read, the first ones (`GroupedRowOrder.placed`):
    * that order then numbers the ties of a ROW_NUMBER too. The rows are rebuilt with their ranks
    * only once they are the answer's, unless the ORDER BY names one.
    */
  private def rankedRows(
    rows: Seq[ListMap[String, Any]],
    order: GroupedRowOrder
  ): Seq[ListMap[String, Any]] = {
    val items = (
      if (order.asksEveryGroup.isDefined) rows
      else orderGroupedRows(rows, order.copy(limit = None, offset = None))(identity)
    ).toIndexedSeq
    val ordinals: Map[String, Array[Long]] =
      order.ranks.map(rank => rank.column -> ordinalsOf(items, rank)).toMap
    def ranked(i: Int): ListMap[String, Any] = {
      val row = items(i)
      val inPlace = row.map { case (column, value) =>
        column -> ordinals.get(column).fold(value)(values => values(i))
      }
      ordinals.foldLeft(inPlace) { case (answer, (column, values)) =>
        if (row.contains(column)) answer else answer + (column -> (values(i): Any))
      }
    }
    val byRank = order.sortKeys.exists { case (column, _) => ordinals.contains(column) }
    val indices: Seq[Int] = items.indices
    orderGroupedRows(indices, order)(i => if (byRank) ranked(i) else items(i))
      .map(i => withoutCarried(order)(ranked(i)))
  }

  /** The ordinal of each row of `rows` in the ranking `rank`: the rows sorted by its PARTITION BY,
    * then its ORDER BY -- by the comparison every ORDER BY of the groups uses --, each partition
    * numbered by the window's own tie rule (`RankingWindow.assignOrdinals`).
    */
  private def ordinalsOf(
    rows: IndexedSeq[ListMap[String, Any]],
    rank: RankedGroups.Rank
  ): Array[Long] = {
    val p = rank.partitionBy.size
    val columns = (rank.partitionBy ++ rank.sortKeys.map(_._1)).toArray
    val k = columns.length
    val desc = new Array[Boolean](k)
    val nullFirst = new Array[Boolean](k)
    rank.sortKeys.zipWithIndex.foreach { case ((column, direction), i) =>
      desc(p + i) = direction == Desc
      nullFirst(p + i) = rank.nullsFirst.contains(column)
    }
    val sorted = new Array[Array[Any]](rows.size)
    var i = 0
    while (i < rows.size) {
      val values = new Array[Any](k + 1)
      sortCellsOf(rows(i), columns, values)
      values(k) = i
      sorted(i) = values
      i += 1
    }
    java.util.Arrays.sort(sorted, sortCellsOrder(k, nullFirst, desc))
    val partitions = sortCellsOrder(p, nullFirst, desc)
    val ordinals = new Array[Long](rows.size)
    var from = 0
    while (from < sorted.length) {
      var until = from + 1
      while (until < sorted.length && partitions.compare(sorted(from), sorted(until)) == 0)
        until += 1
      val keyed = sorted.slice(from, until).toSeq.map(cells => ("", cells.slice(p, k).toSeq))
      val numbers = rank.window.assignOrdinals(keyed).iterator
      var at = from
      while (at < until) {
        ordinals(sorted(at)(k).asInstanceOf[Int]) = numbers.next()._2
        at += 1
      }
      from = until
    }
    ordinals
  }

  /** The cells of `row` at `columns`, into the first of `into`: a lookup in a row is linear in its
    * columns, so a row is read once per pass and the comparisons read none.
    */
  private def sortCellsOf(
    row: ListMap[String, Any],
    columns: Array[String],
    into: Array[Any]
  ): Array[Any] = {
    var i = 0
    while (i < columns.length) {
      into(i) = unwrapCell(row.getOrElse(columns(i), null))
      i += 1
    }
    into
  }

  /** The ONE order of the rows of a GROUP BY, by the first `k` cells of each ([[sortCellsOf]]): for
    * the sort, the placement of a NULL group's row and the rankings alike.
    */
  private def sortCellsOrder(
    k: Int,
    nullFirst: Array[Boolean],
    desc: Array[Boolean]
  ): java.util.Comparator[Array[Any]] =
    new java.util.Comparator[Array[Any]] {
      override def compare(a: Array[Any], b: Array[Any]): Int = {
        var i = 0
        var c = 0
        while (c == 0 && i < k) {
          c = compareSortCells(a(i), b(i), nullFirst(i), desc(i))
          i += 1
        }
        c
      }
    }

  /** The rows of a GROUP BY, in the order and to the count the statement asks for
    * (`GroupedRowOrder`): sorted by its ORDER BY when the levels' own bucket order cannot give it,
    * then past its OFFSET, then cut to its LIMIT. Run once over the rows of ONE aggregation
    * response, which is already whole in memory, and only for a statement that needs it
    * (`GroupedRowOrder.of`).
    *
    * Every NULL sorts LAST under both directions, as DuckDB places it, or first for a column of
    * `GroupedRowOrder.nullsFirst` ([[compareSortCells]]). Two numbers compare as numbers whatever
    * their class (a key may come back a Long, a metric a Double), two values of one comparable
    * class by their order, anything else by its text. The sort is stable. The columns read only for
    * the sort (`GroupedRowOrder.carried`) are left to [[withoutCarried]].
    *
    * The rows of ONE level (`Presorted.Placed`) come in that order, as the level is sent ordered by
    * the ORDER BY: only the LAST row, the level's NULL group that the reader appends after them, is
    * placed among them, before the first row it sorts strictly before, found by bisection (the
    * cells of about log2(n) rows read). Every row is sorted only where the rows show a group with
    * no value before the others (`GroupedRowOrder.headNulls`).
    */
  def orderGroupedRows[T](items: Seq[T], order: GroupedRowOrder)(
    row: T => ListMap[String, Any]
  ): Seq[T] =
    if (!order.sorts) skippedAndCut(items, order)
    else {
      val columns = order.sortKeys.map(_._1).toArray
      val k = columns.length
      val comparator = sortCellsOrder(
        k,
        columns.map(order.nullsFirst.contains),
        order.sortKeys.map(_._2 == Desc).toArray
      )
      def read(item: T, into: Array[Any]): Array[Any] = sortCellsOf(row(item), columns, into)
      // every row sorted, each row's sort values read ONCE, beside the row (one array per row).
      // `Arrays.sort` over objects is a stable merge sort (TimSort): the levels' own order (ties
      // included) is kept wherever the ORDER BY does not reorder it
      def sorted: Seq[T] = {
        val decorated = new Array[Array[Any]](items.size)
        val it = items.iterator
        var n = 0
        while (it.hasNext) {
          val item = it.next()
          val values = read(item, new Array[Any](k + 1))
          values(k) = item
          decorated(n) = values
          n += 1
        }
        java.util.Arrays.sort(decorated, comparator)
        skippedAndCut(decorated.iterator.map(_(k).asInstanceOf[T]).toVector, order)
      }
      order.presorted match {
        case GroupedRowOrder.Presorted.Placed(level) =>
          val rows = items.toIndexedSeq
          val n = rows.size
          // the level's own rows: all but the last when it is its NULL group's
          val nullRow = n > 0 && isNullKey(row(rows(n - 1)), level)
          val own = if (nullRow) n - 1 else n
          if (order.headNulls.nonEmpty && nullsAhead(rows, own, columns, order)(row)) sorted
          else {
            // the NULL group's place: last under a key-first order that says no `NULLS FIRST`
            val place =
              if (!nullRow || n < 2 || (columns(0) == level && !order.nullsFirst(level))) n - 1
              else {
                val last = read(rows(n - 1), new Array[Any](k))
                // the first row it sorts strictly before (the upper bound a stable sort keeps)
                val probe = new Array[Any](k)
                var lo = 0
                var hi = n - 1
                while (lo < hi) {
                  val mid = (lo + hi) >>> 1
                  if (comparator.compare(last, read(rows(mid), probe)) < 0) hi = mid
                  else lo = mid + 1
                }
                lo
              }
            if (place >= n - 1) skippedAndCut(rows, order)
            else withLastAt(rows, n, place, rows(n - 1), order)
          }
        case _ => sorted
      }
    }

  /** Does one of the first `own` rows of a level have no value where Elasticsearch may have put it
    * before the groups with one (`GroupedRowOrder.headNulls`)? For the first sort key, the first
    * row tells; for a later one, whose values start again in each tie, every row is looked at.
    */
  private def nullsAhead[T](
    rows: IndexedSeq[T],
    own: Int,
    columns: Array[String],
    order: GroupedRowOrder
  )(row: T => ListMap[String, Any]): Boolean = {
    def noValue(i: Int, column: String): Boolean =
      unwrapCell(row(rows(i)).getOrElse(column, null)).asInstanceOf[AnyRef] eq null
    own > 0 && ((order.headNulls.contains(columns(0)) && noValue(0, columns(0))) || {
      val later = columns.drop(1).filter(order.headNulls.contains)
      later.nonEmpty && (0 until own).exists(i => later.exists(noValue(i, _)))
    })
  }

  /** The `n` rows of `rows` with the last, `lastRow`, moved to `place` (before the row at that
    * index, `place < n - 1`), past the OFFSET of `order`, then cut to its LIMIT: one pass over the
    * rows as they come, no cell read. Row i of the answer is `rows(i)` before the place, the last
    * row at it, `rows(i - 1)` after it.
    */
  private def withLastAt[T](
    rows: Seq[T],
    n: Int,
    place: Int,
    lastRow: T,
    order: GroupedRowOrder
  ): Seq[T] = {
    val from = math.min(n, order.offset.fold(0)(math.max(_, 0)))
    val until = order.limit.fold(n)(l => math.min(n.toLong, from.toLong + math.max(l, 0)).toInt)
    val placed = Vector.newBuilder[T]
    placed.sizeHint(math.max(0, until - from))
    val it = rows.iterator
    var i = 0
    while (i < until) {
      val next = if (i == place) lastRow else it.next()
      if (i >= from) placed += next
      i += 1
    }
    placed.result()
  }

  /** `rows` past the OFFSET of `order`, then cut to its LIMIT. */
  private def skippedAndCut[T](rows: Seq[T], order: GroupedRowOrder): Seq[T] = {
    val skipped = order.offset.fold(rows)(m => rows.drop(math.max(m, 0)))
    order.limit.fold(skipped)(n => skipped.take(math.max(n, 0)))
  }

  /** `row` without the columns `order` read only to sort the rows by (`GroupedRowOrder.carried`):
    * an aggregate the SELECT does not return. `row` itself when there is none.
    */
  def withoutCarried(order: GroupedRowOrder)(row: ListMap[String, Any]): ListMap[String, Any] =
    if (order.carried.isEmpty) row else row -- order.carried

  private def unwrapCell(value: Any): Any = value match {
    // a number or a text, the cells of nearly every sort key, by a class test first (the `Seq`
    // test is an interface one, slower when it fails)
    case _: java.lang.Number | _: String => value
    case Seq(one)                        => one
    case other                           => other
  }

  /** Two values of a sort column, neither NULL, by their order. */
  private def compareGroupedValues(a: Any, b: Any): Int =
    a match {
      // two doubles -- a metric's class -- compared as the next case compares them
      case x: java.lang.Double if b.isInstanceOf[java.lang.Double] =>
        java.lang.Double.compare(x.doubleValue(), b.asInstanceOf[java.lang.Double].doubleValue())
      case x: java.lang.Number if b.isInstanceOf[java.lang.Number] =>
        val y = b.asInstanceOf[java.lang.Number]
        if (wholeNumber(x) && wholeNumber(y))
          java.lang.Long.compare(x.longValue(), y.longValue())
        else java.lang.Double.compare(x.doubleValue(), y.doubleValue())
      case x: Comparable[_] if x.getClass == b.getClass =>
        x.asInstanceOf[Comparable[Any]].compareTo(b)
      case _ => String.valueOf(a).compareTo(String.valueOf(b))
    }

  /** Does `cells` hold a NULL key at `level`: the row of that level's NULL group? */
  private def isNullKey(cells: ListMap[String, Any], level: String): Boolean =
    cells.get(level) match {
      case Some(key) => key.asInstanceOf[AnyRef] eq null
      case None      => false
    }

  /** The ONE order of two sort values of a column (`a` first when negative): a NULL after every
    * value under both directions, as DuckDB places it, or before (`nullFirst`); two NULLs tie. A
    * total preorder, as the stable sort requires.
    */
  private def compareSortCells(a: Any, b: Any, nullFirst: Boolean, desc: Boolean): Int =
    if (a.asInstanceOf[AnyRef] eq null) {
      if (b.asInstanceOf[AnyRef] eq null) 0 else if (nullFirst) -1 else 1
    } else if (b.asInstanceOf[AnyRef] eq null) { if (nullFirst) 1 else -1 }
    else {
      val c = compareGroupedValues(a, b)
      if (desc) -c else c
    }

  private def wholeNumber(x: java.lang.Number): Boolean = x match {
    case _: java.lang.Long | _: java.lang.Integer | _: java.lang.Short | _: java.lang.Byte => true
    case _                                                                                 => false
  }

  /** convert JsonNode to Rows
    */
  /** `rowInvariants` are the statement's ROW-INVARIANT SELECT items -- constants, which cannot vary
    * within a group (issue #253, FOLD-IN 1). An aggregation response carries no hits, so the
    * `script_fields` entry a constant is emitted as is never fetched under `"size": 0` and the
    * column would come back NULL; the value is taken from the AST instead.
    *
    * 🔴 They SEED `parseAggregations`' `parentContext`, so each constant is placed ONCE at the top
    * of the recursion and carried into every leaf row by the `parentContext ++ ...` the recursion
    * already performs -- no extra traversal and no extra allocation. A second pass over the
    * assembled rows would be `O(rows x cols)` on the largest collection the engine produces
    * (`Bucket.DefaultSize` is 65,536 per level, multiplied on a multi-level grouping).
    *
    * Seeding also makes precedence structural: a bucket key or metric of the same name is merged on
    * the RIGHT of `++` and therefore WINS, so a value Elasticsearch computed always beats a
    * constant -- including a computed `null`.
    *
    * Only the AGGREGATION arms are seeded. On the row path (Case 1) and the mixed hits+aggs path
    * (Case 4) a constant already arrives through `script_fields`, and double-handling it is exactly
    * the divergence this exists to avoid.
    */
  def jsonToRows(
    json: JsonNode,
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, ClientAggregation],
    fields: Seq[String] = Seq.empty,
    nestedHits: Map[String, Seq[(String, String)]] = Map.empty,
    explodeNested: Boolean = true,
    retainDocumentId: Boolean = false,
    rowInvariants: ListMap[String, Any] = ListMap.empty,
    outputFields: Seq[String] = Seq.empty,
    converters: Array[Any => Any] = null
  )(implicit context: ConversionContext): Seq[ListMap[String, Any]] = {
    val hitsNode = Option(json.path("hits").path("hits"))
      .filter(_.isArray)
      .map(_.elements().asScala.toList)

    val aggsNode = Option(json.path("aggregations"))
      .filter(!_.isMissingNode)

    // Story 22.2 — how many documents a top-level aggregation actually aggregated over. `size: 0`
    // still reports `hits.total`, so this is present on every aggregation response and on every
    // major (a bare number on ES 6, `{value, relation}` on ES 7+).
    val rootDocCount: Option[Long] = docCountOf(json.path("hits"), "total")

    // SCHEMA-12 — the rows below are `_source` documents (Case 1 and Case 4) exactly when the
    // response carries hits; the aggregation arms (Cases 2 and 3) build bucket rows, which never
    // hold a nested `_source` shape, so they keep the projector alone.
    val fromHits = hitsNode.exists(_.nonEmpty)

    // the levels the statement sends as a numeric `terms` of doubles (`SingleSearch.doubleKeyLevels`)
    val doubleKeys: Set[String] = context match {
      case s: SchemaColumns => s.doubleKeys
      case _                => Set.empty
    }

    // SCHEMA-2b (B1) -- the statement's aggregation values by type; 0.24.0's reading elsewhere
    val reading: AggregateReading = context match {
      case s: SchemaColumns => s.aggregates
      case _                => AggregateReading.Empty
    }

    val rows = (hitsNode, aggsNode) match {
      case (Some(hits), None) if hits.nonEmpty =>
        // Case 1 : only hits
        val parsed = parseSimpleHits(hits, fieldAliases, fields, retainDocumentId)
        if (explodeNested) flattenInnerHits(parsed, nestedHits)
        else parsed

      case (None, Some(aggs)) =>
        // Case 2 : only aggregations
        val ret =
          parseAggregationsWith(
            aggs,
            rowInvariants,
            fieldAliases,
            aggregations,
            rootDocCount,
            doubleKeys,
            reading
          )
        combineAggregationRows(ret)

      case (Some(hits), Some(aggs)) if hits.isEmpty =>
        // Case 3 : aggregations with no hits
        val ret =
          parseAggregationsWith(
            aggs,
            rowInvariants,
            fieldAliases,
            aggregations,
            rootDocCount,
            doubleKeys,
            reading
          )
        combineAggregationRows(ret)

      case (Some(hits), Some(aggs)) if hits.nonEmpty =>
        // Case 4 : Hits + global aggregations + top_hits aggregations
        // TF-2b (D8, A-TF2) -- no validated SQL statement builds its rows this way any more: an
        // aggregate written OVER () is a window (its value joined per row), a plain aggregate beside
        // a column is refused at parse (R4), a constant sort key is dropped (D11) and a sort key
        // varying by row is refused before any request (A-11). A statement's response reaching
        // this arm would put one whole-table value on every row, so it fails loudly here; a raw
        // DSL caller (native, entity, a bare document context) keeps the arm.
        context match {
          case _: SchemaColumns => throw ElasticConversion.mixedRowsRefusal()
          case _                =>
        }
        val globalMetrics = extractGlobalMetricsWith(aggs, aggregations, reading)
        val allTopHits = extractAggregationValues(
          extractAllTopHitsWith(aggs, fieldAliases, aggregations, reading),
          aggregations
        )
        val parsed = parseSimpleHits(hits, fieldAliases, fields, retainDocumentId)
        val flattened =
          if (explodeNested) flattenInnerHits(parsed, nestedHits)
          else parsed
        flattened.map { row =>
          globalMetrics ++ allTopHits ++ row
        }
      case _ =>
        Seq.empty
    }

    // Normalize all rows at the end, after all transformations (flattening, aggregation merging)
    // Filter out "*" from fields — it is an artifact of COUNT(*) and not a real column.
    // `outputFields` (issue #354) renames column `i` to what the result calls it; the "*" filter
    // runs on the PAIRS so a dropped source name takes its target with it and the two lists cannot
    // drift out of alignment.
    val pairs =
      if (outputFields.size == fields.size) fields.zip(outputFields)
      else fields.map(f => (f, f))
    val effective = pairs.filterNot(_._1 == "*")
    // `converters` (a `UNION ALL` leg's, aligned with `fields`) follow the same "*" filter
    val convs: Array[Any => Any] =
      if ((converters ne null) && converters.length == fields.size)
        fields.indices.filterNot(i => fields(i) == "*").map(i => converters(i)).toArray
      else null
    if (effective.isEmpty) rows
    else {
      val project = rowProjector(effective.map(_._1), effective.map(_._2), convs)
      // SCHEMA-12 — an un-aliased dotted column reads its value through the nested path before
      // the projection places it. The SOURCE names are handed over before the "*" filter: a star
      // keeps every parent (D5 c). Decided once per response; `project` itself when nothing
      // qualifies, so every other statement runs exactly the projection above.
      val shape =
        if (fromHits) withNestedPaths(fields, fieldAliases, nestedHits)(project) else project
      rows.map(shape)
    }
  }

  def findKeyValue(path: String, map: Map[String, Any]): Option[Any] =
    findKeyValue(path.split("\\."), map)

  /** [[findKeyValue]] over a path split once (SCHEMA-12: per stream, never per row). Same rule:
    * each segment is looked up in the map the previous one reached; anything else than a map before
    * the last segment, or an absent key, is `None`.
    */
  private[client] def findKeyValue(segments: Array[String], map: Map[String, Any]): Option[Any] =
    if (map eq null) None
    else {
      var current: Any = map
      var i = 0
      var found = true
      while (found && i < segments.length) {
        current match {
          case m: Map[_, _] =>
            m.asInstanceOf[Map[String, Any]].get(segments(i)) match {
              case Some(v) => current = v
              case None    => found = false
            }
          case _ => found = false
        }
        i += 1
      }
      if (found) Some(current) else None
    }

  /** SCHEMA-6 (A-26) -- the values the path `segments` holds in `map` where a list stands on it (a
    * list of objects): every list met flattened, in order, as Elasticsearch indexes the path; one
    * value is that value, several a `List`, none `None`. A read with no reader of its own (a
    * ranking window's sort key), as read.
    */
  private[client] def collectedValue(
    segments: Array[String],
    map: Map[String, Any]
  ): Option[Any] = {
    val out = ListBuffer.empty[Any]
    def walk(v: Any, i: Int): Unit = v match {
      case null      => ()
      case l: Seq[_] => l.foreach(walk(_, i))
      case m: Map[_, _] if i < segments.length =>
        m.asInstanceOf[Map[String, Any]].get(segments(i)).foreach(walk(_, i + 1))
      case other if i == segments.length => out += other
      case _                             => ()
    }
    walk(map, 0)
    out.toList match {
      case Nil        => None
      case one :: Nil => Some(one)
      case several    => Some(several)
    }
  }

  /** The value a row carries under a FLAT key, when it holds one (SCHEMA-12, A-3). A flat `null` is
    * no value: Elasticsearch indexes none for it (a document `{"obj.a": null, "obj": {"a": 4}}`
    * holds 4 in doc values, the `fields` API, SUM and COUNT), so the nested spelling is read
    * instead. The one precedence rule of the row path and of the ranking-window sort key
    * (`SearchApi.resolveSortKey`).
    */
  private[client] def flatValue(map: Map[String, Any], path: String): Option[Any] =
    map.get(path) match {
      case found @ Some(v) if v != null => found
      case _                            => None
    }

  /** SCHEMA-12 — the un-aliased dotted columns of ONE projection, and the parents the reader may
    * drop, decided once per stream (per response on the one-shot routes) from the names both row
    * sites already hold (D2, D5):
    *
    *   - a column qualifies when its name contains `.`, no `*`, is not an alias (a value of
    *     `fieldAliases`, which includes the computed `__cN`) and is not an UNNEST output (a value
    *     of `nestedHits`): its output name IS its source path;
    *   - its top-level parent `P` is droppable in NATIVE rows only when (a) the projection does not
    *     request `P` as a source or an output name, (c) it has no `*` / `x.*`, (d) `P` is not an
    *     inner-hits key, and (f) no aliased source lies under `P` and no segment of a qualifying
    *     column under `P` is an alias key or value -- `jsonNodeToMap` renames an alias source at
    *     every depth, so such a parent may be a value's only carrier (A-5). (b) and (e) are per row
    *     (see [[ElasticConversion.NestedPathColumns]]);
    *   - a qualifying path that is also an aliased source reads its alias's value (A-6).
    *
    * `None` when nothing qualifies, and in the document plan (`HitReading.document`, built for
    * [[DocumentContext]]): an INSERT ... SELECT writes documents, not SQL rows, and keeps main's
    * document shape (D13).
    */
  private[client] def nestedPathColumns(
    sourceFields: Seq[String],
    fieldAliases: ListMap[String, String],
    nestedHits: Map[String, Seq[(String, String)]]
  )(implicit context: ConversionContext): Option[ElasticConversion.NestedPathColumns] =
    context match {
      case s: SchemaColumns if s.reading.document => None
      case _ =>
        val aliasValues: Set[String] = fieldAliases.values.toSet
        val unnestOutputs: Set[String] = nestedHits.valuesIterator.flatMap(_.map(_._2)).toSet
        val paths: Seq[String] = sourceFields
          .filter(f =>
            f.indexOf('.') >= 0 && f.indexOf('*') < 0 && !aliasValues.contains(f) &&
            !unnestOutputs.contains(f)
          )
          .distinct
        if (paths.isEmpty) None
        else {
          val segments: Array[Array[String]] = paths.map(_.split("\\.")).toArray
          val aliasOf: Array[String] = paths.map(p => fieldAliases.getOrElse(p, null)).toArray
          val parentOf: Array[Int] = Array.fill(paths.size)(-1)
          val parents: Array[String] = context match {
            case EntityContext =>
              // entity rows feed case-class extraction, which reads the document's shape
              Array.empty[String]
            case _ =>
              val star = sourceFields.exists(f => f == "*" || f.endsWith(".*"))
              val requested: Set[String] = sourceFields.toSet ++ fieldAliases.keySet
              val aliasNames: Set[String] = aliasValues ++ fieldAliases.keySet
              def keeps(parent: String): Boolean =
                star || // (c)
                requested.contains(parent) || // (a)
                nestedHits.contains(parent) || // (d)
                fieldAliases.keysIterator.exists(source =>
                  source == parent || source.startsWith(parent + ".")
                ) || // (f) an aliased source under the parent
                segments.exists(s => s(0) == parent && s.exists(aliasNames.contains)) // (f)
              val droppable = segments
                .map(_(0))
                .distinct
                .filterNot(keeps)
                // one bit per parent in the reader's per-row mask: a parent past the 64th is kept
                .take(64)
              var i = 0
              while (i < segments.length) {
                parentOf(i) = droppable.indexOf(segments(i)(0))
                i += 1
              }
              droppable
          }
          Some(
            new ElasticConversion.NestedPathColumns(
              paths.toArray,
              segments,
              aliasOf,
              parentOf,
              parents
            )
          )
        }
    }

  /** SCHEMA-12 — `project`, preceded by the reader of the projection's un-aliased dotted columns
    * ([[nestedPathColumns]]). Returns the `project` INSTANCE itself when nothing qualifies, or in
    * the document plan, so a statement without such a column runs the projection it ran before, and
    * no per-row work is added (D7). The only way core builds a row from hits against a projection:
    * `jsonToRows`' tail (hit rows) and `ScrollApi.scroll`'s normalizer.
    */
  private[client] def withNestedPaths(
    sourceFields: Seq[String],
    fieldAliases: ListMap[String, String],
    nestedHits: Map[String, Seq[(String, String)]]
  )(
    project: ListMap[String, Any] => ListMap[String, Any]
  )(implicit context: ConversionContext): ListMap[String, Any] => ListMap[String, Any] =
    nestedPathColumns(sourceFields, fieldAliases, nestedHits) match {
      case Some(read) => read.andThen(project)
      case None       => project
    }

  /** Parse simple hits (without aggregations)
    *
    * @param requestedFields
    *   all requested fields in their original SQL SELECT order (output column names). When
    *   non-empty, each row is normalized to include all requested fields (with null for missing
    *   ones) and ordered to match the SQL SELECT order.
    * @param retainDocumentId
    *   force the `_id` row key even when [[keepsDocumentId]] does not hold — used by
    *   window-enrichment base queries, whose ordinal lookup matches rows by document id.
    */
  def parseSimpleHits(
    hits: List[JsonNode],
    fieldAliases: ListMap[String, String],
    requestedFields: Seq[String] = Seq.empty,
    retainDocumentId: Boolean = false
  )(implicit context: ConversionContext): Seq[ListMap[String, Any]] = {
    // One decision per parse — the per-row hot path does no `_id` work when it is not kept
    val withDocumentId = retainDocumentId || keepsDocumentId(requestedFields)
    context match {
      // SCHEMA-2 (D4) -- every value read by its column's declared type, where it is first read
      case s: SchemaColumns => parseHitsByPlan(hits, fieldAliases, withDocumentId, s.reading)
      case _                => parseHitsAsRead(hits, fieldAliases, withDocumentId)
    }
  }

  /** The hits of a statement read in a context that types none of its values (an entity, a context
    * with no plan): every value as `jsonNodeToAny` reads it. A document's hits are read by its plan
    * (`HitReading.document`), whose `_source` keys are read as stored: text exact, dates typed
    * (D-TF-16).
    */
  private def parseHitsAsRead(
    hits: List[JsonNode],
    fieldAliases: ListMap[String, String],
    withDocumentId: Boolean
  ): Seq[ListMap[String, Any]] =
    hits.map { hit =>
      var source = extractSource(hit, fieldAliases)
      fieldAliases.foreach(entry => {
        if (!source.contains(entry._2)) {
          findKeyValue(entry._1, source) match {
            case Some(value) => source += (entry._2 -> value)
            case None        =>
          }
        }
      })
      val metadata =
        if (withDocumentId) extractHitId(hit) else ListMap.empty[String, Any]
      val innerHits = extractInnerHits(hit, fieldAliases)
      val fieldsNode = Option(hit.path("fields"))
        .filter(!_.isMissingNode)
      val fields = fieldsNode
        .map(n => jsonNodeToMap(n, fieldAliases))
        .getOrElse(ListMap.empty)
      source ++ metadata ++ innerHits ++ fields
    }

  /** SCHEMA-2 (D4, D6-D8) -- the hits of a statement read through its plan ([[HitReading]]): each
    * `_source` key the projection touches, each computed column's `fields` entry and each UNNEST
    * element field by its column's reader, before any re-read as a temporal; every other key as it
    * always was. A top-level column the hit's `_ignored` names follows Elasticsearch's verdict, per
    * value, for every kind that takes `ignore_malformed` -- a date, a number, an `ip`, a
    * `geo_point`, a `boolean` (SCHEMA-17 fix R-172) --: a cell of one value is NULL, an array keeps
    * the elements the kind's own parse accepts and answers the others NULL
    * ([[HitReading.onIgnored]], the one lookup); a keyword or a wildcard over `ignore_above` keeps
    * its text. A several-element cell a scalar column refuses ([[MultiValued.Fail]]) fails the
    * statement, naming the document.
    */
  private def parseHitsByPlan(
    hits: List[JsonNode],
    fieldAliases: ListMap[String, String],
    withDocumentId: Boolean,
    reading: HitReading
  ): Seq[ListMap[String, Any]] =
    hits.map { hit =>
      try {
        val ignored: java.util.Set[String] =
          if (reading.readsIgnored) ignoredOf(hit) else null
        var source = hit.get("_source") match {
          case node if node != null && node.isObject =>
            readSource(node, fieldAliases, reading, ignored)
          case _ => ListMap.empty[String, Any]
        }
        fieldAliases.foreach(entry => {
          if (!source.contains(entry._2)) {
            findKeyValue(entry._1, source) match {
              case Some(value) => source += (entry._2 -> value)
              case None        =>
            }
          }
        })
        val metadata =
          if (withDocumentId) extractHitId(hit) else ListMap.empty[String, Any]
        val innerHits = extractInnerHits(hit, fieldAliases, reading.inner)
        val fieldsNode = hit.get("fields")
        val fields =
          if (fieldsNode != null && fieldsNode.isObject)
            readScripted(fieldsNode, fieldAliases, reading)
          else ListMap.empty[String, Any]
        source ++ metadata ++ innerHits ++ fields
      } catch {
        case cell: HitReading.MultiValuedCell =>
          throw new IllegalArgumentException(
            HitReading.multiValuedMessage(
              cell,
              Option(hit.get("_id")).map(_.asText()),
              Option(hit.get("_index")).map(_.asText())
            )
          )
        // SCHEMA-17 (LEAD-Q1 b): a read-only user's date of no declared format, not ISO 8601
        case cell: HitReading.UnreadableDateCell =>
          throw new IllegalArgumentException(
            HitReading.unreadableDateMessage(
              cell,
              Option(hit.get("_id")).map(_.asText()),
              Option(hit.get("_index")).map(_.asText())
            )
          )
      }
    }

  /** The paths a hit's `_ignored` names (D8): `null` when it names none. */
  private def ignoredOf(hit: JsonNode): java.util.Set[String] = {
    val node = hit.get("_ignored")
    if (node == null || !node.isArray || node.size() == 0) null
    else {
      val paths = new java.util.HashSet[String]()
      val it = node.elements()
      while (it.hasNext) paths.add(it.next().asText())
      paths
    }
  }

  /** A hit's `_source` through the plan (D4): a key it holds by its reader, a flat dotted key under
    * `*` folded into its mapped parent (a non-null flat value wins, A-3), an unmapped key under `*`
    * dropped, any other key as read -- under the document plan of a mapped statement as its stored
    * text ([[storedValue]]; a date-mapped key has its reader, `HitReading.storedDateReaders`).
    */
  private def readSource(
    node: JsonNode,
    fieldAliases: ListMap[String, String],
    reading: HitReading,
    ignored: java.util.Set[String]
  ): ListMap[String, Any] = {
    val entries = ListMap.newBuilder[String, Any]
    var folds: ListBuffer[(String, String, JsonNode)] = null
    // SCHEMA-6 (A-26) -- the selected paths of a parent read whole that holds a list of objects
    var collectedPaths: ListBuffer[(String, Any)] = null
    val listPaths = reading.listPaths
    // TF-1a (A-2, D-TF-16) -- one decision per hit: the document plan of a mapped statement writes
    // a key it has no reader for as its stored text (a date-mapped key has one)
    val storedText = reading.storedText
    val it = node.properties().iterator()
    while (it.hasNext) {
      val e = it.next()
      val key = e.getKey
      val reader = reading.source.get(key)
      if (reader ne null) {
        val onIgnored =
          if ((ignored ne null) && ignored.contains(key)) reading.onIgnored(key) else null
        val value = if (onIgnored ne null) onIgnored(e.getValue) else reader(e.getValue)
        entries += fieldAliases.getOrElse(key, key) -> value
        // SCHEMA-17 (A-181): a path under a declared list of objects is collected whatever the
        // parent's value is -- one object holds a list of one value --, a point as one value
        if (!listPaths.isEmpty && (e.getValue.isArray || reading.collectsAlways)) {
          val selected = listPaths.get(key)
          if (selected ne null) {
            val list = e.getValue.isArray
            selected.foreach { path =>
              if (list || path.always) {
                if (collectedPaths eq null) collectedPaths = ListBuffer.empty
                val values = HitReading.collected(e.getValue, path.segments, path.points)
                // R-150 (A-183): the cause of a several-valued cell picks its rule (`read`)
                collectedPaths += path.key -> (if (values eq null) null
                                               else path.read(e.getValue, values))
              }
            }
          }
        }
      } else {
        val parent = reading.foldsUnder(key)
        if (parent ne null) {
          if (folds eq null) folds = ListBuffer.empty
          folds += ((parent, key, e.getValue))
        } else if (!reading.star)
          entries += fieldAliases.getOrElse(key, key) -> (
            if (storedText) storedValue(e.getValue, fieldAliases)
            else jsonNodeToAny(e.getValue, fieldAliases)
          )
      }
    }
    val read = entries.result()
    // a path collected under a list of objects answers under its own key, unless the hit holds a
    // non-null flat value of it (A-3 precedence, `flatValue`)
    val row =
      if (collectedPaths eq null) read
      else
        collectedPaths.foldLeft(read) { case (acc, (key, value)) =>
          if (ElasticConversion.flatValue(acc, key).isDefined) acc else acc + (key -> value)
        }
    if (folds eq null) row
    else
      folds.foldLeft(row) { case (acc, (parent, key, value)) =>
        reading.flatReaders(key)(value) match {
          case null => acc
          case v =>
            val path = key.substring(parent.length + 1).split("\\.").toList
            acc + (parent -> ElasticConversion.withPath(acc.getOrElse(parent, null), path, v))
        }
      }
  }

  /** TF-1a (A-2, D-TF-16) -- a `_source` value the document plan has no reader for, as a write
    * stores it: the shape of [[jsonNodeToAny]] (a number, a boolean, a list, a map whose keys
    * `fieldAliases` names), except that a text is its own text at every depth, never re-read as a
    * temporal ([[tryParseAsDateTime]]). The target receives the text its source stored -- a
    * date-like keyword's fraction and offset included, as the query answers it -- and no row pays
    * the temporal parse attempts. A field mapped as a date never reaches it: it has its reader
    * (`HitReading.storedDateReaders`, [[storedTyped]]).
    */
  private[client] def storedValue(node: JsonNode, fieldAliases: ListMap[String, String]): Any =
    if (node == null || node.isNull) null
    else if (node.isTextual) node.asText()
    else if (node.isNumber) node.numberValue()
    else if (node.isBoolean) node.booleanValue()
    else if (node.isArray) {
      val values = ListBuffer.empty[Any]
      val it = node.elements()
      while (it.hasNext) values += storedValue(it.next(), fieldAliases)
      values.toList
    } else if (node.isObject) {
      val entries = ListMap.newBuilder[String, Any]
      val it = node.properties().iterator()
      while (it.hasNext) {
        val e = it.next()
        entries += fieldAliases.getOrElse(e.getKey, e.getKey) -> storedValue(
          e.getValue,
          fieldAliases
        )
      }
      entries.result()
    } else node.asText()

  /** TF-1a (D-TF-16) -- the `_source` value of an object or nested column holding date fields
    * (`dates`), as the document plan writes it: each date field as 0.25.0 read it
    * ([[jsonNodeToAny]], its typed value, which the write prints as 0.25.0 printed it), every other
    * value as its stored text ([[storedValue]]); a list, element by element. Text exact, dates
    * typed, at every depth.
    */
  private[client] def storedTyped(
    node: JsonNode,
    dates: HitReading.StoredDates,
    fieldAliases: ListMap[String, String]
  ): Any =
    if (node == null || node.isNull) null
    else if (node.isArray) {
      val values = ListBuffer.empty[Any]
      val it = node.elements()
      while (it.hasNext) values += storedTyped(it.next(), dates, fieldAliases)
      values.toList
    } else if (node.isObject) {
      val entries = ListMap.newBuilder[String, Any]
      val it = node.properties().iterator()
      while (it.hasNext) {
        val e = it.next()
        val key = e.getKey
        val value =
          if (dates.dates.contains(key)) jsonNodeToAny(e.getValue, fieldAliases)
          else {
            val under = dates.under.get(key)
            if (under ne null) storedTyped(e.getValue, under, fieldAliases)
            else storedValue(e.getValue, fieldAliases)
          }
        entries += fieldAliases.getOrElse(key, key) -> value
      }
      entries.result()
    } else storedValue(node, fieldAliases)

  /** A hit's `fields` through the plan: a computed column's entry by its reader (one value, not
    * Elasticsearch's array), any other entry as read.
    *
    * TF-2a (D4, D5) -- on the base side of a window join, each entry the join asked (a partition
    * level's doc value, under its field path, or its script field, under its hidden name) is read
    * through each level's reader under the level's hidden key ([[WindowJoin.partKey]],
    * [[HitReading.windowKeys]]), and never by the generic arm, which would put it over a selected
    * column's `_source` value -- but where the base reads that entry for a column itself (a
    * `constant_keyword` asked as a doc value), which keeps its reader too. A computed column the
    * join renamed (its name was a requested doc value's, [[WindowJoin.outKey]]) is read back under
    * its own name.
    */
  private def readScripted(
    node: JsonNode,
    fieldAliases: ListMap[String, String],
    reading: HitReading
  ): ListMap[String, Any] = {
    val entries = ListMap.newBuilder[String, Any]
    val windowKeys = reading.windowKeys
    val renamed = reading.renamed
    val it = node.properties().iterator()
    while (it.hasNext) {
      val e = it.next()
      val windowKey = if (windowKeys.isEmpty) null else windowKeys.get(e.getKey)
      if (windowKey ne null) {
        val targets = windowKey.targets
        var i = 0
        while (i < targets.length) {
          val target = targets(i)
          entries += target.rowKey -> WindowJoin.keyOf(e.getValue, target.reader)
          i += 1
        }
      }
      if ((windowKey eq null) || windowKey.column) {
        val name = {
          val back = if (renamed.isEmpty) null else renamed.get(e.getKey)
          if (back ne null) back else e.getKey
        }
        val reader = reading.scripted.get(name)
        entries += fieldAliases.getOrElse(name, name) -> (
          if (reader ne null) reader(e.getValue) else jsonNodeToAny(e.getValue, fieldAliases)
        )
      }
    }
    entries.result()
  }

  /** Normalize a row to ensure all requested fields are present in the original SQL SELECT order.
    * Fields missing from the row are added with null value. Extra fields (such as the internally
    * carried `_id`) are appended after the requested fields.
    *
    * Every `row.get` here is a linear scan of the `ListMap` — O(fields × row) per call. Fine for a
    * single row; any loop or stream must hoist a [[rowNormalizer]] instead.
    */
  protected def normalizeRow(
    row: ListMap[String, Any],
    requestedFields: Seq[String]
  )(implicit context: ConversionContext): ListMap[String, Any] = {
    if (requestedFields.isEmpty) row
    else normalizeRowOrdered(row, requestedFields, requestedFields.toSet)
  }

  /** Legacy normalization body, with the requested-name set supplied by the caller so loops can
    * hoist it — shared by [[normalizeRow]] and [[rowNormalizer]] 's duplicate-name fallback.
    */
  private def normalizeRowOrdered(
    row: ListMap[String, Any],
    requestedFields: Seq[String],
    requestedSet: Set[String]
  )(implicit context: ConversionContext): ListMap[String, Any] = {
    // Build ordered entries for requested fields, with null for missing ones
    val ordered =
      context match {
        case EntityContext => requestedFields.flatMap(f => row.get(f).map(v => f -> v))
        case _             => requestedFields.map(f => f -> row.getOrElse(f, null))
      }
    // Append any extra fields from the row that aren't in the requested fields list
    val extra = row.filterNot { case (k, _) => requestedSet.contains(k) }
    ListMap(ordered: _*) ++ extra
  }

  /** Build a single-pass normalizer over a fixed list of requested fields, for row loops and
    * streams. Same output contract as [[normalizeRow]]: requested fields first, in SQL SELECT order
    * — missing ones null-filled, or skipped under [[EntityContext]] — then the row's extra entries
    * in their original order.
    *
    * All stream-constant work (the field order array, the name → position index, the context
    * decision) happens once here; the returned function walks each row exactly once. A row that
    * already carries the requested fields in order is returned as-is — possibly the SAME instance,
    * never a copy — without any rebuild. Degenerate duplicate requested names fall back to the
    * legacy per-row scan (with the name set still hoisted), trading speed for the exact
    * [[normalizeRow]] semantics on that shape.
    *
    * The `*` item of `SELECT *, col` is never requested: `*` is no column (issue #43), as
    * [[jsonToRows]] drops it, so a stream row carries no `*` key its schema does not name.
    */
  protected def rowNormalizer(
    requestedFields: Seq[String]
  )(implicit context: ConversionContext): ListMap[String, Any] => ListMap[String, Any] = {
    val requested =
      if (requestedFields.contains("*")) requestedFields.filterNot(_ == "*") else requestedFields
    rowProjector(requested, requested)
  }

  /** [[rowNormalizer]] with the OUTPUT names decoupled from the names LOOKED UP in the row — the
    * mechanism SQL-92 §7.10 positional matching needs (issue #354).
    *
    * `sourceFields` is the projection the rows were BUILT from (the branch's own declared SELECT
    * list); `targetFields` is what column `i` is called in the result (the FIRST branch's names).
    * Column `i` of the output is therefore whatever column `i` of the branch produced, whatever
    * either side called it — which is what `SELECT a, b FROM x UNION ALL SELECT b, a FROM y` asks
    * for, and what a by-name lookup answered with a NULL.
    *
    * 🔴 "Position" here means the index into the branch's DECLARED projection, NEVER an index into
    * whatever order the row map happens to enumerate. The two are the same word and only one is
    * correct: a re-key derived from `row.keys` put values under the wrong column names on real ES
    * 8.18, HTTP 200, and is strictly harder to detect than the raggedness it replaced. That is why
    * the caller passes a name list and this walks the row looking those names up.
    *
    * When the two lists are equal — every branch naming its columns the same way, which is the
    * overwhelmingly common case and every shape any captured BI workload emits — this IS
    * [[rowNormalizer]], including its "already shaped, return the same instance" fast path, and
    * every guard below is inert by construction. Renaming disables that fast path: a row that is
    * already in order under its own names still has to be rebuilt under the result's.
    *
    * Two things a row MAP cannot express, decided once per stream rather than per row (see
    * `outFirst` / `targetNames` in the body): a result column name repeated at two positions keeps
    * the FIRST, and an unrequested row entry that happens to carry a result column's name is
    * dropped rather than appended over it.
    */
  protected def rowProjector(
    sourceFields: Seq[String],
    targetFields: Seq[String]
  )(implicit context: ConversionContext): ListMap[String, Any] => ListMap[String, Any] =
    rowProjector(sourceFields, targetFields, null)

  /** [[rowProjector]] that also CONVERTS the value of some columns as it places them -- a `UNION
    * ALL` leg whose column has another type than the result's (`SetOperationValues`).
    *
    * `converters` is aligned with `sourceFields`: the function for the column at that position, or
    * `null` for none; `null` itself when nothing converts, which is the projection above,
    * unchanged. A converting projection always rebuilds the row -- a value changes -- and does it
    * in the one rebuild the projection performs, never as a second pass over the rows.
    */
  protected def rowProjector(
    sourceFields: Seq[String],
    targetFields: Seq[String],
    converters: Array[Any => Any]
  )(implicit context: ConversionContext): ListMap[String, Any] => ListMap[String, Any] = {
    if (sourceFields.isEmpty) identity
    else {
      val fieldArr: Array[String] = sourceFields.toArray
      val len = fieldArr.length
      // decided once per stream: `null` unless at least one column of THIS projection converts
      val convs: Array[Any => Any] =
        if ((converters ne null) && converters.length == len && converters.exists(_ ne null))
          converters
        else null
      // A target list of a different length cannot be matched positionally against this one, so
      // the projection degrades to a plain normalization rather than guessing an alignment.
      val outArr: Array[String] =
        if (targetFields.size == len) targetFields.toArray else fieldArr
      var renames = false
      var k = 0
      while (k < len && !renames) {
        renames = fieldArr(k) != outArr(k)
        k += 1
      }
      val fieldIndex = new java.util.HashMap[String, Integer](len * 2)
      var i = 0
      while (i < len) {
        fieldIndex.putIfAbsent(fieldArr(i), i)
        i += 1
      }
      // 🔴 TWO hazards that only exist once the two name lists differ, both decided ONCE per
      // stream so the row loop pays nothing for them.
      //
      //   * `outFirst` — a row map cannot hold the SAME column name twice, so when the FIRST
      //     branch projects one name at two positions (`SELECT amount, amount`) only the first
      //     position can be emitted. Without this the builder wrote both and the LAST won, so
      //     column 1 displayed column 2's value; it also diverged across cross-builds, because
      //     2.13's `ListMap` builder replaces a duplicate key in place while 2.12's removes and
      //     re-appends it.
      //   * `targetNames` — an entry the row carries that is NOT one of this branch's columns
      //     but IS the name of a result column. Before the lists could differ such a key was
      //     always found by `fieldIndex` and could never become an "extra"; now it can, and
      //     appending it CLOBBERED the column the projection had just filled. Reachable, and not
      //     exotically: the parent object of a dotted path (`addr` beside `addr.city -> city`),
      //     `_id` when the document-id column is on, and the internal aggregation keys a metric
      //     leaves behind. The declared column wins and the stray entry is dropped — it is not
      //     that column, it only shares its name.
      val outFirst: Array[Boolean] = new Array[Boolean](len)
      if (renames) {
        val emitted = new java.util.HashSet[String](len * 2)
        var j = 0
        while (j < len) {
          outFirst(j) = emitted.add(outArr(j))
          j += 1
        }
      } else java.util.Arrays.fill(outFirst, true)
      val targetNames: java.util.HashSet[String] =
        if (renames) new java.util.HashSet[String](java.util.Arrays.asList(outArr: _*))
        else null
      val nullFillMissing = context match {
        case EntityContext => false
        case _             => true
      }
      // SCHEMA-2 (D9) -- a hit-row statement read by its plan is projected STRICTLY: an entry no
      // column declares is dropped, but `_id` and the nested-hit keys (`HitReading.keep`). Decided
      // once per stream; `null` (every extra kept, as before) for every other context.
      val strictKeep: java.util.Set[String] = context match {
        case s: SchemaColumns if s.reading.strict =>
          new java.util.HashSet[String](java.util.Arrays.asList(s.reading.keep.toSeq: _*))
        case _ => null
      }
      val strict = strictKeep ne null
      // a converted value changes the row, so a converting projection never hands a row back as is
      val rebuilds = renames || (convs ne null)
      if (fieldIndex.size() != len) {
        // Duplicate SOURCE names cannot hold distinct positions in a row map.
        //   * without a rename this is the historical degenerate shape — keep the exact legacy
        //     per-row semantics, name set hoisted per stream;
        //   * WITH a rename the duplicates are well defined after all: `SELECT amount, amount`
        //     feeding a result whose columns are called `a, b` means both read `amount`. The
        //     index cannot express that (it maps a name to its FIRST position), so this shape
        //     walks the target list instead — `O(cols x row)` per row, on a shape nothing but a
        //     hand-written duplicate projection reaches.
        if (!renames) {
          val requestedSet = sourceFields.toSet
          if (strict)
            row =>
              normalizeRowOrdered(row, sourceFields, requestedSet)
                .filter(entry => requestedSet.contains(entry._1) || strictKeep.contains(entry._1))
                .map { entry =>
                  if (convs eq null) entry
                  else {
                    val j = sourceFields.indexOf(entry._1)
                    if (j >= 0 && (convs(j) ne null)) entry._1 -> convs(j)(entry._2) else entry
                  }
                }
          else if (convs eq null) row => normalizeRowOrdered(row, sourceFields, requestedSet)
          else {
            // the column a repeated name keeps is its FIRST position, and so is its conversion
            val convertByName = new java.util.HashMap[String, Any => Any](len * 2)
            var j = 0
            while (j < len) {
              if (!convertByName.containsKey(fieldArr(j)) && (convs(j) ne null))
                convertByName.put(fieldArr(j), convs(j))
              j += 1
            }
            row =>
              normalizeRowOrdered(row, sourceFields, requestedSet).map { entry =>
                val convert = convertByName.get(entry._1)
                if (convert eq null) entry else entry._1 -> convert(entry._2)
              }
          }
        } else {
          val sourceSet = sourceFields.toSet
          row => {
            val builder = ListMap.newBuilder[String, Any]
            var j = 0
            while (j < len) {
              if (outFirst(j)) {
                row.get(fieldArr(j)) match {
                  case Some(v) =>
                    builder += outArr(j) -> (if ((convs eq null) || (convs(j) eq null)) v
                                             else convs(j)(v))
                  case None => if (nullFillMissing) builder += outArr(j) -> null
                }
              }
              j += 1
            }
            row.foreach { entry =>
              if (
                !sourceSet.contains(entry._1) && !targetNames.contains(entry._1) &&
                (!strict || strictKeep.contains(entry._1))
              )
                builder += entry
            }
            builder.result()
          }
        }
      } else { row =>
        {
          val values = new Array[Any](len)
          val seen = new Array[Boolean](len)
          var extras: ListBuffer[(String, Any)] = null
          var inOrder = true
          var passthrough = false
          var p = 0
          val it = row.iterator
          while (!passthrough && it.hasNext) {
            val entry = it.next()
            if (inOrder && fieldArr(p) == entry._1) {
              values(p) = entry._2
              seen(p) = true
              p += 1
              // Every source field matched in order. Without a rename the row IS its normalized
              // form and whatever the iterator still holds are extras already in their final
              // position; WITH one the row still has to be rebuilt, and those trailing entries are
              // drained below instead. 🔴 Leaving the loop either way is what keeps this condition
              // — the only one on the per-ENTRY path — identical to the pre-#354 one: a `p < len`
              // guard here MEASURED +3.6% on the commonest shape of all, a five-column projection
              // Elasticsearch returns in SELECT order, which is a tax on every row of every query
              // for a case only a `UNION ALL` can reach.
              if (p == len) passthrough = true
            } else {
              inOrder = false
              val idx = fieldIndex.get(entry._1)
              if (idx ne null) {
                values(idx.intValue) = entry._2
                seen(idx.intValue) = true
              } else if (renames && targetNames.contains(entry._1)) {
                // a stray entry wearing a result column's name — dropped, see `targetNames`
              } else if (!strict || strictKeep.contains(entry._1)) {
                if (extras eq null) extras = new ListBuffer[(String, Any)]
                extras += entry
              }
            }
          }
          // SCHEMA-2 (D9) -- under the strict projection, the entries after an in-order match are
          // read here, OFF the per-entry path above (#354's +3.6 %): an undeclared one drops it
          var dropped = false
          if (strict && !rebuilds && passthrough)
            while (it.hasNext) {
              val entry = it.next()
              if (strictKeep.contains(entry._1)) {
                if (extras eq null) extras = new ListBuffer[(String, Any)]
                extras += entry
              } else dropped = true
            }
          // Under a rename -- or a conversion -- the loop may have stopped on `passthrough` with
          // entries still to come; none of them can be a source name (a row map's keys are unique
          // and all `len` of them were just consumed), so they are extras -- subject, under a
          // rename, to the same `targetNames` rule.
          if (rebuilds) {
            while (it.hasNext) {
              val entry = it.next()
              if (
                (!renames || !targetNames.contains(entry._1)) &&
                (!strict || strictKeep.contains(entry._1))
              ) {
                if (extras eq null) extras = new ListBuffer[(String, Any)]
                extras += entry
              }
            }
          }
          // An in-order strict prefix needs no rebuild either when missing fields are skipped
          if (!rebuilds && !dropped && (passthrough || (inOrder && !nullFillMissing))) row
          else {
            val builder = ListMap.newBuilder[String, Any]
            var j = 0
            if (convs eq null)
              while (j < len) {
                if (outFirst(j)) {
                  if (seen(j)) builder += outArr(j) -> values(j)
                  else if (nullFillMissing) builder += outArr(j) -> null
                }
                j += 1
              }
            else
              while (j < len) {
                if (outFirst(j)) {
                  if (seen(j)) {
                    val convert = convs(j)
                    builder += outArr(j) -> (if (convert eq null) values(j) else convert(values(j)))
                  } else if (nullFillMissing) builder += outArr(j) -> null
                }
                j += 1
              }
            if (extras ne null) extras.foreach(builder += _)
            builder.result()
          }
        }
      }
    }
  }

  /** Flatten inner hits arrays into individual rows. Each inner hit element produces its own row
    * with parent fields duplicated. Recursive for multi-level nesting.
    */
  protected def flattenInnerHits(
    rows: Seq[ListMap[String, Any]],
    nestedHits: Map[String, Seq[(String, String)]]
  )(implicit context: ConversionContext): Seq[ListMap[String, Any]] = {
    if (nestedHits.isEmpty) rows
    else {
      // the reader of each conversion of a bare element column (`ElementConversions`), decided
      // once per call: an empty map adds no per-row work
      val conversions = context.elementConversions
      rows.flatMap(row => explodeRow(row, nestedHits, conversions))
    }
  }

  private def explodeRow(
    row: ListMap[String, Any],
    nestedHits: Map[String, Seq[(String, String)]],
    conversions: Map[String, Any => Any]
  ): Seq[ListMap[String, Any]] = {
    // Find first inner hit array in the row that matches nestedHits keys
    nestedHits.find { case (hitName, _) =>
      row.get(hitName).exists(_.isInstanceOf[List[_]])
    } match {
      case Some((hitName, fieldMappings)) =>
        val innerHitsList = row(hitName).asInstanceOf[List[ListMap[String, Any]]]
        val baseRow = row - hitName // Remove inner hits array from row
        val remainingNestedHits = nestedHits - hitName

        if (innerHitsList.isEmpty) Seq(baseRow)
        else
          innerHitsList.flatMap { innerHitElement =>
            // Map sub-fields to output field names -- a converted column through its reader
            val mappedFields =
              if (conversions.isEmpty)
                fieldMappings.map { case (subField, outputName) =>
                  outputName -> innerHitElement.getOrElse(subField, null)
                }
              else
                fieldMappings.map { case (subField, outputName) =>
                  val value = innerHitElement.getOrElse(subField, null)
                  outputName -> (conversions.get(outputName) match {
                    case Some(convert) => convert(value)
                    case None          => value
                  })
                }
            // Carry forward any nested inner hit arrays from this element for recursive processing
            val subInnerHits = remainingNestedHits.keys.flatMap { subHitName =>
              innerHitElement.get(subHitName).map(subHitName -> _)
            }
            val newRow = baseRow ++ ListMap(mappedFields: _*) ++ subInnerHits
            // Recurse for deeper nesting levels
            explodeRow(newRow, remainingNestedHits, conversions)
          }

      case None => Seq(row) // No more inner hits to explode
    }
  }

  /** Extract the hit `_id`.
    *
    * This is the only hit metadata ever extracted: `_index`, `_score` and `_sort` are never
    * surfaced. A parsed row carries `_id` only when [[includeDocumentId]] is enabled, the query
    * selects `_id` explicitly, or the parse serves a window-enrichment base query (the ranking
    * ordinal lookup in `WindowJoin.enricher` matches rows by document id — `retainDocumentId` on
    * the parse methods).
    */
  def extractHitId(hit: JsonNode): ListMap[String, Any] =
    Option(hit.get("_id")) match {
      case Some(id) => ListMap(DocumentIdField -> id.asText())
      case None     => ListMap.empty
    }

  /** Extract hit _source
    */
  def extractSource(hit: JsonNode, fieldAliases: ListMap[String, String]): ListMap[String, Any] = {
    Option(hit.get("_source"))
      .filter(_.isObject)
      .map(jsonNodeToMap(_, fieldAliases))
      .getOrElse(ListMap.empty)
  }

  /** Extract inner_hits from a hit (for nested or parent-child queries) */
  private def extractInnerHits(
    hit: JsonNode,
    fieldAliases: ListMap[String, String],
    readers: Map[String, java.util.HashMap[String, JsonNode => Any]] = Map.empty
  ): ListMap[String, Any] = {
    Option(hit.get("inner_hits")) match {
      case Some(n: ObjectNode) =>
        var entries: Seq[(String, Any)] = Seq.empty
        n.forEachEntry { case (innerHitName, innerHitData) =>
          // SCHEMA-2 (D4) -- an UNNEST element's fields by their columns' readers
          val byField = readers.getOrElse(innerHitName, null)
          // Extract the hits array from inner_hits
          val innerHitsList = Option(innerHitData.path("hits").path("hits"))
            .filter(_.isArray)
            .map { hitsArray =>
              hitsArray
                .elements()
                .asScala
                .map { innerHit =>
                  // Inner-hit `_id` is never needed internally: only expose it when the
                  // document-id column is enabled (nested rows are out of reach of the
                  // top-level egress strip).
                  val source =
                    if (byField eq null) extractSource(innerHit, fieldAliases)
                    else readElement(innerHit, fieldAliases, byField)
                  val metadata =
                    if (includeDocumentId) extractHitId(innerHit) else ListMap.empty[String, Any]

                  // Recursively handle nested inner_hits if present
                  val nestedInnerHits = extractInnerHits(innerHit, fieldAliases, readers)

                  source ++ metadata ++ nestedInnerHits
                }
                .toList
            }
            .getOrElse(List.empty)

          entries ++= Seq(innerHitName -> innerHitsList)
        }
        ListMap(entries: _*)
      case _ => ListMap.empty
    }
  }

  /** An inner hit's `_source`, its element fields by their readers, every other key as read. */
  private def readElement(
    innerHit: JsonNode,
    fieldAliases: ListMap[String, String],
    byField: java.util.HashMap[String, JsonNode => Any]
  ): ListMap[String, Any] =
    innerHit.get("_source") match {
      case node if node != null && node.isObject =>
        val entries = ListMap.newBuilder[String, Any]
        val it = node.properties().iterator()
        while (it.hasNext) {
          val e = it.next()
          val reader = byField.get(e.getKey)
          entries += fieldAliases.getOrElse(e.getKey, e.getKey) -> (
            if (reader ne null) reader(e.getValue) else jsonNodeToAny(e.getValue, fieldAliases)
          )
        }
        entries.result()
      case _ => ListMap.empty
    }

  /** Parse recursively aggregations from Elasticsearch response with parent context
    */
  /** @param docCount
    *   how many documents the enclosing scope aggregated over, threaded so an aggregate over ZERO
    *   documents can answer ANSI NULL (story 22.2). `hits.total` at the root, a bucket's
    *   `doc_count` inside one, a wrapper aggregation's own `doc_count` under that.
    * @param doubleKeys
    *   the names of the levels the statement sends as a numeric `terms` of doubles, whose
    *   non-finite keys a response writes as text ([[extractBucketKey]]).
    */
  def parseAggregations(
    aggsNode: JsonNode,
    parentContext: ListMap[String, Any],
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, ClientAggregation],
    docCount: Option[Long] = None,
    doubleKeys: Set[String] = Set.empty
  ): Seq[ListMap[String, Any]] =
    parseAggregationsWith(
      aggsNode,
      parentContext,
      fieldAliases,
      aggregations,
      docCount,
      doubleKeys,
      AggregateReading.Empty
    )

  /** [[parseAggregations]], each bucket key, metric and top_hits value read by `reading`
    * (SCHEMA-2b, B2-B5) -- the statement's [[AggregateReading]], or [[AggregateReading.Empty]] for
    * 0.24.0's.
    */
  private[client] def parseAggregationsWith(
    rawAggsNode: JsonNode,
    parentContext: ListMap[String, Any],
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, ClientAggregation],
    docCount: Option[Long],
    doubleKeys: Set[String],
    reading: AggregateReading
  ): Seq[ListMap[String, Any]] = {

    if (rawAggsNode.isMissingNode || !rawAggsNode.isObject) {
      return Seq.empty
    }

    // TF-2c (D4, AC10e) -- does a name of this object hold a NUL (a NULL group or a guard)? One
    // character test per aggregation entry: an object with none -- every object of a response with
    // no NULL group -- is read exactly as before, with no merge, prefix test or reordering
    val nulNamed = holdsNulName(rawAggsNode)

    // TF-2c (D4) -- a root guard's chain merged into the levels it copies, by key
    val aggsNode = if (nulNamed) withNullGuardsMerged(rawAggsNode) else rawAggsNode

    // Find all buckets
    val foundBucketAggs = aggsNode
      .properties()
      .asScala
      .flatMap { entry =>
        val key = normalizeAggregationKey(entry.getKey)
        // TF-2c (D4) -- a level's NULL group (`NullGroup.siblingOf`) is read as the level, its one
        // bucket under the key NULL
        val nullGroup = nulNamed && key.startsWith(NullGroup.SiblingPrefix)
        val aggName = if (nullGroup) NullGroup.levelOf(key) else key
        val aggValue = entry.getValue

        // Détecter les agrégations avec buckets
        Option(aggValue.get("buckets"))
          .filter(n => n.isArray || n.isObject)
          .map { buckets =>
            val bucketsList = if (buckets.isArray) {
              buckets.elements().asScala.toList
            } else {
              // Named buckets (filters aggregation)
              buckets
                .properties()
                .asScala
                // TF-2c (D4) -- an empty NULL group answers no row
                .filterNot(bucketEntry =>
                  nullGroup && docCountOf(bucketEntry.getValue, "doc_count").contains(0L)
                )
                .map { bucketEntry =>
                  val bucketNode = mapper.createObjectNode()
                  if (nullGroup) bucketNode.putNull("key")
                  else bucketNode.put("key", bucketEntry.getKey)
                  bucketNode.setAll(
                    bucketEntry.getValue
                      .asInstanceOf[com.fasterxml.jackson.databind.node.ObjectNode]
                  )
                  bucketNode
                }
                .toList
            }
            (aggName, bucketsList, aggValue, nullGroup)
          }
      }
      .toList

    // TF-2c (D4) -- the NULL groups of one object after its levels' buckets: the NULL row last
    // (the levels' own order kept on both sides)
    val bucketAggs =
      if (nulNamed && foundBucketAggs.exists(_._4))
        foundBucketAggs.filterNot(_._4) ::: foundBucketAggs.filter(_._4)
      else foundBucketAggs

    val wrapperAggs = aggsNode
      .properties()
      .asScala
      .filter { entry =>
        val aggValue = entry.getValue
        // These aggregations have a doc_count but no buckets, and contain sub-aggregations
        aggValue.has("doc_count") &&
        !aggValue.has("buckets") &&
        !aggValue.has("value") &&
        hasSubAggregations(aggValue)
      }
      .toList

    if (wrapperAggs.nonEmpty) {
      // Process wrapper aggregations
      wrapperAggs.flatMap { entry =>
        val aggName = normalizeAggregationKey(entry.getKey)
        val aggValue = entry.getValue
        val currentContext = parentContext

        // Extract subaggregations (excluding doc_count)
        val subAggsNode = mapper.createObjectNode()

        val subAggFields = aggValue
          .properties()
          .asScala
          .filterNot { subEntry =>
            Set("doc_count", "doc_count_error_upper_bound", "sum_other_doc_count")
              .contains(subEntry.getKey)
          }
          .toList

        // Use a Java iterator to avoid casting problems
        val jSubAggFields = subAggFields.asJava.iterator()
        while (jSubAggFields.hasNext) {
          val subEntry = jSubAggFields.next()
          subAggsNode.set(subEntry.getKey, subEntry.getValue)
        }

        // Recursively parse subaggregations
        parseAggregationsWith(
          subAggsNode,
          currentContext,
          fieldAliases,
          aggregations,
          docCountOf(aggValue, "doc_count").orElse(docCount),
          doubleKeys,
          reading
        )
      }
    } else if (bucketAggs.isEmpty) {
      // No buckets : it is a leaf aggregation (metrics or top_hits)
      val metrics = extractMetricsWith(aggsNode, aggregations, docCount, reading)
      val allTopHits = extractAllTopHitsWith(aggsNode, fieldAliases, aggregations, reading)

      if (allTopHits.nonEmpty) {
        Seq(parentContext ++ metrics ++ allTopHits)
      } else if (metrics.nonEmpty || parentContext.nonEmpty) {
        Seq(parentContext ++ metrics)
      } else {
        Seq.empty
      }
    } else {
      // Handle each aggregation with buckets
      bucketAggs.flatMap { case (aggName, buckets, _, nullGroup) =>
        // SCHEMA-2b (B2) -- the level's key reader, looked up once per level
        val keyReader = reading.key(aggName)
        val doubleLevel = doubleKeys.contains(aggName)
        buckets.flatMap { bucket =>
          val bucketDocCount = docCountOf(bucket, "doc_count")
          val metrics = extractMetricsWith(bucket, aggregations, bucketDocCount, reading)
          val allTopHits = extractAllTopHitsWith(bucket, fieldAliases, aggregations, reading)

          val bucketKey =
            if (nullGroup) null // TF-2c (D4): the SQL NULL, never the text "null"
            else if (keyReader eq null) extractBucketKey(bucket, doubleLevel)
            else
              keyReader.read(bucket, doubleLevel) match {
                case AggregateReading.Unread => extractBucketKey(bucket, doubleLevel)
                case typed                   => typed
              }

          // The synthetic whole-table bucket a `HAVING` with no `GROUP BY` is wrapped in is
          // TRANSPARENT: it exists only to give the `having_filter` bucket_selector a multi-bucket
          // parent, and its key names nothing the user selected. Contributing it would surface as
          // an extra result column -- `rowNormalizer` APPENDS keys it was not asked for rather than
          // dropping them. Its bucket disappearing (a false predicate) still yields no row, which
          // is the whole point.
          val bucketEntry =
            if (aggName == SingleSearch.WholeTableHavingAgg) ListMap.empty[String, Any]
            else ListMap[String, Any](aggName -> bucketKey)

          val currentContext = parentContext ++ bucketEntry ++ metrics ++ allTopHits

          // Check for sub-aggregations
          val subAggFields = bucket
            .properties()
            .asScala
            .filterNot { entry =>
              Set("key", "key_as_string", "doc_count", "from", "to").contains(entry.getKey)
            }
            .toList

          if (subAggFields.nonEmpty) {
            val subAggsNode = mapper.createObjectNode()
            val jsubAggFields = subAggFields.asJava.iterator()
            while (jsubAggFields.hasNext) {
              val entry = jsubAggFields.next()
              subAggsNode.set(entry.getKey, entry.getValue)
            }
            /*subAggFields.foreach { entry =>
              subAggsNode.set(entry.getKey, entry.getValue) // FIXME
            }*/
            parseAggregationsWith(
              subAggsNode,
              currentContext,
              fieldAliases,
              aggregations,
              bucketDocCount,
              doubleKeys,
              reading
            )
          } else {
            Seq(currentContext)
          }
        }
      }
    }
  }

  /** TF-2a (D6) -- a window aggregation response read per ROOT aggregation, before the roots are
    * cross-joined ([[combineAggregationRows]], which the window join must not read: a partition
    * path's cache is the rows of the ONE root tree holding the path). The response's error and
    * every value are read as [[jsonToRows]] reads them, in `context`.
    *
    * @return
    *   each root aggregation's rows (a bucket tree, or a wrapper such as a `nested` level), by its
    *   name; and the root-level row -- the root's metrics and top hits, with the first row of each
    *   root wrapper --, which a window with no PARTITION BY reads.
    */
  private[client] def parseAggregationRoots(
    json: JsonNode,
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, ClientAggregation]
  )(implicit
    context: ConversionContext
  ): (ListMap[String, Seq[ListMap[String, Any]]], ListMap[String, Any]) = {
    if (json.has("error")) {
      val errorMsg = Option(json.get("error").get("reason"))
        .map(_.asText())
        .getOrElse("Unknown Elasticsearch error")
      throw new Exception(s"Elasticsearch error: $errorMsg")
    }
    val aggsNode = json.path("aggregations")
    if (!aggsNode.isObject) (ListMap.empty, ListMap.empty)
    else {
      val rootDocCount: Option[Long] = docCountOf(json.path("hits"), "total")
      val doubleKeys: Set[String] = context match {
        case s: SchemaColumns => s.doubleKeys
        case _                => Set.empty
      }
      val reading: AggregateReading = context match {
        case s: SchemaColumns => s.aggregates
        case _                => AggregateReading.Empty
      }
      val roots = ListMap.newBuilder[String, Seq[ListMap[String, Any]]]
      var global: ListMap[String, Any] =
        extractMetricsWith(aggsNode, aggregations, rootDocCount, reading) ++
        extractAllTopHitsWith(aggsNode, fieldAliases, aggregations, reading)
      // TF-2c (F1) -- a root level's NULL group and guard (`NullGroup.levelOf`, the ONE
      // prefix-to-level function the reader reads them with) are parsed in ONE object with the
      // level and keyed under it: the level's cache holds its NULL partition
      val grouped = scala.collection.mutable.LinkedHashMap.empty[String, (ObjectNode, Boolean)]
      val it = aggsNode.properties().iterator()
      while (it.hasNext) {
        val entry = it.next()
        val value = entry.getValue
        val buckets = value.get("buckets")
        val bucketed = buckets != null && (buckets.isArray || buckets.isObject)
        val wrapper =
          !bucketed && value.has("doc_count") && !value.has("value") && hasSubAggregations(value)
        if (bucketed || wrapper) {
          val name = NullGroup.levelOf(normalizeAggregationKey(entry.getKey))
          val (root, wrapped) =
            grouped.getOrElseUpdate(name, (mapper.createObjectNode(), wrapper))
          root.replace(entry.getKey, value)
          if (wrapper && !wrapped) grouped.update(name, (root, true))
        }
      }
      grouped.foreach { case (name, (root, wrapper)) =>
        val rows = parseAggregationsWith(
          root,
          ListMap.empty,
          fieldAliases,
          aggregations,
          rootDocCount,
          doubleKeys,
          reading
        ).map(_ - "bucket_root")
        roots += name -> rows
        if (wrapper) rows.headOption.foreach(row => global = global ++ row)
      }
      (roots.result(), global - "bucket_root")
    }
  }

  /** TF-2c (D4) -- `node`, an aggregations object, with each root guard (`NullGroup.guardOf`, the
    * documents with a NULL key at a Keep level of a GROUP BY of several root levels) merged into
    * the level it copies, by key: a bucket of a key the level holds joins its sub-levels (the NULL
    * group a sub-level adds included; the level's own metrics, counted over every document of the
    * key, kept), a bucket of another key is appended, and the guard's NULL group of the level is
    * placed beside it. The reader then reads each NULL group after its level's buckets: the NULL
    * row last in each parent, with no sort.
    *
    * `node` itself, untouched, when no name holds a NUL (one character test per aggregation entry);
    * otherwise a new object, the response tree left as it is.
    */
  private[client] def withNullGuardsMerged(node: JsonNode): JsonNode = {
    var guarded = false
    val names = node.fieldNames()
    while (!guarded && names.hasNext) {
      val name = names.next()
      guarded = name.indexOf('\u0000') >= 0 && isNullGuard(name)
    }
    if (!guarded) node
    else {
      val merged = mapper.createObjectNode()
      val levels = node.properties().iterator()
      while (levels.hasNext) {
        val entry = levels.next()
        if (!isNullGuard(entry.getKey)) merged.set[JsonNode](entry.getKey, entry.getValue)
      }
      val guards = node.properties().iterator()
      while (guards.hasNext) {
        val entry = guards.next()
        if (isNullGuard(entry.getKey)) {
          val buckets = entry.getValue.path("buckets")
          val bucket =
            if (buckets.isObject && buckets.size() > 0) buckets.elements().next()
            else if (buckets.isArray && buckets.size() > 0) buckets.get(0)
            else null
          if (bucket != null && !docCountOf(bucket, "doc_count").contains(0L))
            mergeNullGuard(merged, bucket)
        }
      }
      merged
    }
  }

  private def isNullGuard(name: String): Boolean =
    normalizeAggregationKey(name).startsWith(NullGroup.GuardPrefix)

  /** Does `name` name a level's NULL group (`NullGroup.siblingOf`), typed or not? */
  private def isNullSibling(name: String): Boolean =
    name.indexOf('\u0000') >= 0 &&
    normalizeAggregationKey(name).startsWith(NullGroup.SiblingPrefix)

  /** TF-2c (D4, AC10e) -- does a name of `node`, an aggregations object, hold a NUL: a NULL group
    * or a guard, typed (`filters#...`) or not. One character test per aggregation entry.
    */
  private def holdsNulName(node: JsonNode): Boolean = {
    var nul = false
    val names = node.fieldNames()
    while (!nul && names.hasNext) nul = names.next().indexOf('\u0000') >= 0
    nul
  }

  private val BucketOwnFields: Set[String] =
    Set("key", "key_as_string", "doc_count", "doc_count_error_upper_bound", "sum_other_doc_count")

  /** The aggregations of a guard's bucket (or of one of its buckets) merged into `target`, a fresh
    * object: a level both hold, by key ([[mergeNullGuardLevel]]); a level or a NULL group only the
    * guard holds, added; anything else (metrics, a `nested` wrapper of a key `target` holds) left
    * as `target` has it, counted over every document of the key.
    */
  private def mergeNullGuard(target: ObjectNode, guard: JsonNode): Unit = {
    val entries = guard.properties().iterator()
    while (entries.hasNext) {
      val entry = entries.next()
      if (!BucketOwnFields.contains(entry.getKey)) {
        val name = normalizeAggregationKey(entry.getKey)
        val value = entry.getValue
        var held: String = null
        val names = target.fieldNames()
        while ((held eq null) && names.hasNext) {
          val n = names.next()
          if (normalizeAggregationKey(n) == name) held = n
        }
        if (held eq null) {
          if (value.has("buckets")) target.set[JsonNode](entry.getKey, value)
        } else {
          val mine = target.get(held)
          if (mine.path("buckets").isArray && value.path("buckets").isArray)
            target.set[JsonNode](held, mergeNullGuardLevel(mine, value))
        }
      }
    }
  }

  /** `level` (a level's aggregation in the main tree) with the buckets of its copy in a guard
    * merged in, by key: a new object, `level` left as it is.
    */
  private def mergeNullGuardLevel(level: JsonNode, copy: JsonNode): JsonNode = {
    val copied = copy.get("buckets")
    if (copied.size() == 0) level
    else {
      val own = level.get("buckets")
      val out = mapper.createObjectNode()
      out.setAll[JsonNode](level.asInstanceOf[ObjectNode])
      val buckets = mapper.createArrayNode()
      val byKey = new java.util.HashMap[JsonNode, Integer]()
      var i = 0
      while (i < own.size()) {
        val bucket = own.get(i)
        buckets.add(bucket)
        val key = bucket.get("key")
        if (key != null) byKey.put(key, i)
        i += 1
      }
      var j = 0
      while (j < copied.size()) {
        val bucket = copied.get(j)
        val at = Option(bucket.get("key")).flatMap(k => Option(byKey.get(k)))
        at match {
          case Some(index) =>
            val joined = mapper.createObjectNode()
            joined.setAll[JsonNode](buckets.get(index.intValue()).asInstanceOf[ObjectNode])
            mergeNullGuard(joined, bucket)
            buckets.set(index.intValue(), joined)
          case None => buckets.add(bucket)
        }
        j += 1
      }
      out.set[JsonNode]("buckets", buckets)
      out
    }
  }

  /** The document count a scope aggregated over, when the response states it.
    *
    * Handles both shapes Elasticsearch uses for `hits.total`: a bare number (ES 6) and `{"value":
    * n, "relation": "eq"}` (ES 7+). A `doc_count` is always a bare number.
    */
  private[client] def docCountOf(node: JsonNode, field: String): Option[Long] = {
    val n = node.path(field)
    if (n.isMissingNode) None
    else if (n.isNumber) Some(n.asLong())
    else if (n.isObject) {
      val v = n.path("value")
      if (v.isNumber) Some(v.asLong()) else None
    } else None
  }

  /** Extract the bucket key with proper typing (String, Long, Double, DateTime, etc.)
    */
  def extractBucketKey(bucket: JsonNode): Any = extractBucketKey(bucket, doubleLevel = false)

  /** [[extractBucketKey]] on a level that is, or is not, a numeric `terms` of doubles
    * (`SingleSearch.doubleKeyLevels`).
    *
    * On such a level a non-finite key is the Double it is. JSON has no number for it, so a response
    * writes it as the text Java prints (`"Infinity"`, `"-Infinity"`, `"NaN"`): MEASURED on
    * Elasticsearch 6.8.23, `GROUP BY EXP(n)` answered the String `"Infinity"` beside Doubles, a
    * column of two classes, where DuckDB answers the DOUBLE `inf`. On any other level the text is
    * the key's value, whatever it spells.
    */
  def extractBucketKey(bucket: JsonNode, doubleLevel: Boolean): Any = {
    // Préférer key_as_string pour les dates
    val keyAsString = bucket.get("key_as_string")
    if (keyAsString != null) {
      val strValue = keyAsString.asText()
      // Try to parse as an ISO 8601 date
      tryParseAsDateTime(strValue).getOrElse(strValue)
    } else keyValue(bucket.get("key"), doubleLevel)
  }

  /** The `key` arm of [[extractBucketKey]]: a key value read without `key_as_string` -- a bucket's
    * `key`, or (TF-2a, D3) the base side's doc value or script value of a partition level a window
    * join covers, which both sides read with this ONE function where the level's reader reads
    * nothing (`AggregateReading.CoveredKey`). `""` for no key, as [[extractBucketKey]] answers.
    */
  private[client] def keyValue(keyNode: JsonNode, doubleLevel: Boolean): Any =
    if (keyNode == null) ""
    else if (keyNode.isTextual) {
      val text = keyNode.asText()
      if (doubleLevel && ElasticConversion.NonFiniteKeys.contains(text))
        java.lang.Double.valueOf(text)
      else tryParseAsDateTime(text).getOrElse(text)
    } else if (keyNode.isIntegralNumber) {
      val longValue = keyNode.asLong()
      // If it looks like a timestamp in milliseconds, convert to Instant
      if (longValue > 1000000000000L && longValue < 9999999999999L) {
        Instant.ofEpochMilli(longValue).atZone(ZoneId.of("UTC"))
      } else {
        longValue
      }
    } else if (keyNode.isFloatingPointNumber) {
      keyNode.asDouble()
    } else if (keyNode.isBoolean) {
      keyNode.asBoolean()
    } else {
      keyNode.asText()
    }

  /** Helper method to check if a node contains sub-aggregations */
  private def hasSubAggregations(node: JsonNode): Boolean = {
    node.properties().asScala.exists { entry =>
      val key = entry.getKey
      val value = entry.getValue
      // Une sous-agrégation est un objet qui n'est pas un champ métadata
      !Set("doc_count", "doc_count_error_upper_bound", "sum_other_doc_count", "bg_count", "score")
        .contains(key) && value.isObject
    }
  }

  /** Cheap shape check run before any temporal parse attempt. Every value the ISO formatters can
    * parse starts with "dddd-" (date / date-time), "dd:" (time), or an explicit '+'/'-' year sign —
    * anything else ("FR", "ok", UUIDs, …) would cost four DateTimeParseException constructions per
    * value, which dominated extraction CPU at 1M rows (arrow#139).
    */
  private def looksLikeTemporal(text: String): Boolean = {
    val len = text.length
    if (len < 5) false
    else {
      val c0 = text.charAt(0)
      if (c0 == '+' || c0 == '-') true // extended (>4-digit) or negative ISO years
      else if (c0 < '0' || c0 > '9') false
      else {
        val c1 = text.charAt(1)
        val c2 = text.charAt(2)
        (len >= 10 &&
        c1 >= '0' && c1 <= '9' &&
        c2 >= '0' && c2 <= '9' &&
        text.charAt(3) >= '0' && text.charAt(3) <= '9' &&
        text.charAt(4) == '-') ||
        (c1 >= '0' && c1 <= '9' && c2 == ':')
      }
    }
  }

  /** Whether `text` can be a date-time: `ISO_DATE_TIME` parses the separator between the date and
    * the time as the literal 'T', case-insensitively, and only 'T' and 't' match it (pinned in
    * `ElasticConversionSpec`). A text holding neither, a date-only text included, can only be a
    * date or a time.
    */
  private def mayBeDateTime(text: String): Boolean =
    text.indexOf('T') >= 0 || text.indexOf('t') >= 0

  /** Try to parse a string as ZonedDateTime, LocalDateTime, LocalDate or LocalTime.
    *
    * The two date-time attempts run only when the text can be one ([[mayBeDateTime]]): a date-only
    * text goes straight to its `LocalDate` parse instead of paying two failed date-time parses
    * first. Same values, the attempts that are skipped cannot succeed.
    */
  def tryParseAsDateTime(text: String): Option[Any] = {
    if ((text eq null) || !looksLikeTemporal(text)) None
    else {
      val dateTime: Option[Any] =
        if (mayBeDateTime(text))
          Try(ZonedDateTime.parse(text, isoDateTimeFormatter)).toOption
            .orElse(Try(LocalDateTime.parse(text, isoDateTimeFormatter)).toOption)
        else None
      dateTime
        .orElse(Try(LocalDate.parse(text, isoDateFormatter)).toOption)
        .orElse(Try(LocalTime.parse(text, isoTimeFormatter)).toOption)
    }
  }

  /** TF-1e (D1, AC5) -- a text as core reads a text as a date: its temporal value where it parses
    * as one ([[tryParseAsDateTime]]), the text itself otherwise. THE function of both
    * [[jsonNodeToAny]] 's text arm and the write's cast of a text into a column its target indexes
    * as a date (`WriteDates.cast`), so the target receives 0.25.0's value.
    */
  private[client] def readTextAsTemporal(text: String): Any =
    tryParseAsDateTime(text).getOrElse(text)

  private def parseDoubleOpt(s: String): Option[Double] = Try(s.toDouble).toOption

  /** Project a multi-key result field (set via `ClientAggregation.aggResultField`) out of an
    * aggregation node. Tries the exact key top-level (extended_stats, e.g. "variance") then nested
    * under the `values` object (percentiles, e.g. "99.0").
    *
    * When the exact key is absent from `values`, falls back to numeric-proximity matching:
    * Elasticsearch labels percentile keys from the requested percent, and a fractional percentile
    * sent as a float (`0.07 → 7.000000000000001`) can be echoed under a slightly different string.
    * Matching the closest `values` key within a small epsilon keeps the column populated instead of
    * silently nulling it.
    */
  private def projectAggResultField(value: JsonNode, resultField: String): Option[Double] = {
    val direct = Option(value.get(resultField)).filterNot(_.isNull)
    val valuesNode = Option(value.get("values"))
    val nested = valuesNode.flatMap(vs => Option(vs.get(resultField))).filterNot(_.isNull)
    // A statistic Elasticsearch could not compute is NULL, never a number: a percentile of a group
    // with no value, a sample deviation of one value (`"NaN"` on 7.17).
    direct
      .orElse(nested)
      .map(_.asDouble())
      .filter(finite)
      .orElse(derivedSample(value, resultField))
      .orElse {
        (valuesNode, parseDoubleOpt(resultField)) match {
          case (Some(vs: ObjectNode), Some(want)) =>
            var best: Option[(Double, JsonNode)] = None
            vs.forEachEntry { (k, v) =>
              parseDoubleOpt(k).foreach { kd =>
                if (!v.isNull && best.forall(b => Math.abs(kd - want) < Math.abs(b._1 - want)))
                  best = Some(kd -> v)
              }
            }
            best
              .collect { case (kd, node) if Math.abs(kd - want) <= 1e-6 => node.asDouble() }
              .filter(finite)
          case _ => None
        }
      }
  }

  private def finite(d: Double): Boolean = !d.isNaN && !d.isInfinite

  /** A SAMPLE variance or standard deviation the `extended_stats` response does not carry -- its
    * `_sampling` keys exist from Elasticsearch 7.7 on -- derived from the `count`, `sum` and
    * `sum_of_squares` every release reports, as 7.7 computes it: `(sum_of_squares - sum² / count) /
    * (count - 1)`, never below 0, and its square root for the deviation. `None` under two values
    * (the statistic is NULL there, as in DuckDB: `withoutValues`) or when a key is absent.
    *
    * Read only where the `_sampling` key is absent, so a response that carries it is read as
    * before.
    */
  private def derivedSample(value: JsonNode, resultField: String): Option[Double] = {
    def number(key: String): Option[Double] =
      Option(value.get(key)).filter(_.isNumber).map(_.asDouble()).filter(finite)
    resultField match {
      case "variance_sampling" | "std_deviation_sampling" =>
        for {
          count   <- number("count") if count >= 2
          sum     <- number("sum")
          squares <- number("sum_of_squares")
        } yield {
          val variance = math.max(0.0, (squares - sum * sum / count) / (count - 1))
          if (resultField == "variance_sampling") variance else math.sqrt(variance)
        }
      case _ => None
    }
  }

  /** Whether the aggregation `agg` of this node computed its value over NO value of its field, read
    * from the field's value count wherever the response states it -- never from the value itself:
    * Elasticsearch 8's typed client has already turned a `null` value into `0.0`.
    *
    *   - a STDDEV / VARIANCE (`extended_stats`) reports its `count`: no value, or one value for a
    *     SAMPLE statistic, which needs two (DuckDB answers NULL for both);
    *   - a `MIN` / `MAX` of a date or a timestamp reports a `value_as_string` exactly when it has a
    *     value (Elasticsearch formats only a value it has);
    *   - a `MIN` / `MAX` of a number, and an `AVG`, is sent with the count of its values beside it
    *     where the client reads `null` as `0.0` (`SQLAggregation.readsValueCount`) -- its own, or
    *     the one it shares with the other aggregates of its expression (`valueCountOwner`): a count
    *     of 0 is no value. Elsewhere its value states it -- the raw `null` of 6.8 and 7.17, no
    *     value at all on 9 -- and the NULL is made explicit, so a whole table of such documents
    *     answers its one row.
    */
  private def withoutValues(
    node: ObjectNode,
    name: String,
    value: JsonNode,
    agg: ClientAggregation
  ): Boolean =
    if (agg.temporal) {
      val text = value.get("value_as_string")
      text == null || text.isNull
    } else
      agg.aggType match {
        case AggregationType.Stddev | AggregationType.StddevSamp | AggregationType.StddevPop |
            AggregationType.Variance | AggregationType.VarSamp | AggregationType.VarPop =>
          val count = value.path("count")
          count.isNumber && (count.asLong() == 0L ||
          (count.asLong() < 2L && agg.aggResultField.exists(_.endsWith("_sampling"))))
        case AggregationType.Min | AggregationType.Max | AggregationType.Avg =>
          val metric = value.get("value")
          metric == null || metric.isNull ||
          valueCountOf(node, agg.valueCountOwner.getOrElse(name)).contains(0.0)
        case _ => false
      }

  /** The count of the values of the aggregation named `name`, from the `value_count` sent beside it
    * ([[SQLAggregation.valueCountName]]) -- under its own name, or under its typed key, which the
    * Java client of Elasticsearch 8 answers (`value_count#<name>`). `None` where none was sent.
    */
  private def valueCountOf(node: ObjectNode, name: String): Option[Double] = {
    val countName = SQLAggregation.valueCountName(name)
    Option(node.get(countName))
      .orElse(Option(node.get(s"value_count#$countName")))
      .map(_.path("value"))
      .filter(_.isNumber)
      .map(_.asDouble())
  }

  /** The value of a `MIN` / `MAX` of a date or a timestamp: the `value_as_string` Elasticsearch
    * formats, read as a temporal exactly as a date bucket key is; a format no ISO reader takes (a
    * custom date format of the mapping) is read from the epoch milliseconds, at UTC.
    */
  private def temporalValueOf(value: JsonNode, metricValue: JsonNode): Any =
    Option(value.get("value_as_string"))
      .filter(_.isTextual)
      .flatMap(text => tryParseAsDateTime(text.asText()))
      .getOrElse(Instant.ofEpochMilli(metricValue.asDouble().toLong).atZone(ZoneId.of("UTC")))

  /** Extract metrics from an aggregation node
    */
  /** @param docCount
    *   how many documents the enclosing scope aggregated over, when the response states it
    *   (`hits.total` at the root, a bucket's `doc_count` inside one). `Some(0)` is what makes an
    *   aggregate ANSI-NULL — see [[ClientAggregation.nullOverEmptyInput]].
    */
  def extractMetrics(
    aggsNode: JsonNode,
    aggregations: ListMap[String, ClientAggregation],
    docCount: Option[Long] = None
  ): ListMap[String, Any] =
    extractMetricsWith(aggsNode, aggregations, docCount, AggregateReading.Empty)

  /** [[extractMetrics]], each metric's `value` read by `reading` (SCHEMA-2b, B3 / B4) AFTER the
    * empty-input and no-value arms, which stay first: Elasticsearch 8's typed client has turned a
    * `null` into `0.0` before any reader could see it.
    */
  private[client] def extractMetricsWith(
    aggsNode: JsonNode,
    aggregations: ListMap[String, ClientAggregation],
    docCount: Option[Long],
    reading: AggregateReading
  ): ListMap[String, Any] = {
    aggsNode match {
      case n: ObjectNode =>
        var bucketRoot: Option[String] = None
        var metrics: Seq[(String, Any)] = Seq.empty
        n.forEachEntry { (key, value) =>
          val name = normalizeAggregationKey(key)
          aggregations.get(name) match {
            case Some(agg) =>
              bucketRoot = Some(agg.bucketRoot)
            case _ =>
          }
          // 🔴 Story 22.2 — ANSI: an aggregate computed over ZERO documents is NULL (COUNT and SUM
          // excepted — `ClientAggregation.nullOverEmptyInput` is the ONE place that rule lives).
          //
          // This arm comes FIRST, before the value is read, because on ES 8 the value CANNOT be
          // trusted here: that module reads the TYPED response, `SingleMetricAggregateBase` holds a
          // primitive `double`, and Elasticsearch's `null` has already become `0.0` inside the
          // vendor's model before any of our code runs. MEASURED: identical wire responses on 6.8 /
          // 7.17 / 8.18 / 9.0 (`{"value":null}`), but ES 8 alone converted it to `0.0` — so
          // `WHERE x > (SELECT MAX(y) FROM t WHERE <no match>)` reduced to `x > 0` and returned
          // EVERY row there while returning none elsewhere.
          //
          // The document count is the recoverable signal and it is EXACT, not a heuristic: a
          // genuine `MAX` of `0.0` needs at least one document, where this rule cannot fire. On the
          // majors that were already correct the value is `null` anyway, so this is a no-op for
          // them beyond making the NULL explicit rather than an absent key.
          //
          // A calculation (`bucket_script`) is not forced: over no document Elasticsearch skips one
          // that reads any other value than a count or a sum -- it is absent, NULL -- and evaluates
          // one over counts and sums only (`_count`, and `keep_values` from 7.17), whose answer is
          // the calculation's (`COUNT(*) * 2` is 0), issue #413.
          //
          // A GROUP with documents but no value of the field (`docCount` > 0) is the same NULL, and
          // ES 8 has turned its `null` into `0.0` too: that is read from the field's value count
          // (`withoutValues`).
          val emptyInput =
            (docCount.contains(0L) && aggregations
              .get(name)
              .exists(agg =>
                agg.nullOverEmptyInput && agg.aggType != AggregationType.BucketScript
              )) || aggregations.get(name).exists(withoutValues(n, name, value, _))
          Option(value.get("value"))
            .filter(_ => !emptyInput)
            .filter(!_.isNull)
            .map { metricValue =>
              // SCHEMA-2b (B3) -- by its column's type, exactly; a value the class does not hold
              // unchanged is kept as stored, below
              val reader = reading.metric(name)
              val typed = if (reader eq null) AggregateReading.Unread else reader(metricValue)
              val numericValue = if (AggregateReading.Unread != typed) {
                typed
              } else if (aggregations.get(name).exists(_.temporal)) {
                temporalValueOf(value, metricValue)
              } else if (metricValue.isIntegralNumber) {
                metricValue.asLong()
              } else if (metricValue.isFloatingPointNumber) {
                metricValue.asDouble()
              } else {
                metricValue.asText()
              }
              name -> numericValue
            }
            .orElse {
              // Multi-key projection — project the SQL-requested field via
              // ClientAggregation.aggResultField, set at SQLAggregation →
              // ClientAggregation conversion time. Covers:
              //   * extended_stats (STDDEV / VARIANCE) — key is top-level, e.g.
              //     "variance"; the `_sampling` sample keys exist from ES 7.7 on, and
              //     are derived from count / sum / sum_of_squares before (`derivedSample`).
              //   * percentiles (PERCENTILE_CONT / PERCENTILE_DISC) — key is
              //     nested under the response `values` object, e.g. "99.0".
              // When the key is absent, logs a warning and yields None so the
              // column appears as null — the Stats branch below is skipped for
              // these aggregations (see its `aggResultField.isEmpty` guard) to
              // avoid emitting a stats-shaped struct in place of the null.
              aggregations.get(name).flatMap(_.aggResultField).filter(_ => !emptyInput).flatMap {
                resultField =>
                  projectAggResultField(value, resultField) match {
                    case Some(d) => Some(name -> d)
                    case None =>
                      conversionLogger.warn(
                        s"Aggregation '$name' requested result field '$resultField' " +
                        "which is absent from the response; the column will be null."
                      )
                      None
                  }
              }
            }
            .orElse {
              // Stats aggregations — skipped when this aggregation projects a
              // specific extended_stats field (handled above; an absent key
              // yields a null column rather than a stats-shaped struct).
              if (
                aggregations.get(name).flatMap(_.aggResultField).isEmpty &&
                value.has("count") && value.has("sum") && value.has("avg")
              ) {
                Some(
                  name -> ListMap(
                    "count" -> value.get("count").asLong(),
                    "sum"   -> Option(value.get("sum")).filterNot(_.isNull).map(_.asDouble()),
                    "avg"   -> Option(value.get("avg")).filterNot(_.isNull).map(_.asDouble()),
                    "min"   -> Option(value.get("min")).filterNot(_.isNull).map(_.asDouble()),
                    "max"   -> Option(value.get("max")).filterNot(_.isNull).map(_.asDouble())
                  ).collect { case (k, Some(v)) => k -> v; case (k, v: Long) => k -> v }
                )
              } else {
                None
              }
            }
            .orElse {
              // Percentiles -- a percentile COLUMN projects its percent above (`aggResultField`) and
              // is NULL when that percent has no value: it never answers the whole map.
              if (aggregations.get(name).flatMap(_.aggResultField).isEmpty && value.has("values")) {
                Option(value.get("values")) match {
                  case Some(valuesNode: ObjectNode) =>
                    var percentiles: Seq[(String, Any)] = Seq.empty
                    valuesNode.forEachEntry { (k, v) => percentiles ++= Seq(k -> v.asDouble()) }
                    Some(name -> ListMap(percentiles: _*))
                  case _ => None
                }
              } else {
                None
              }
            }
            // An empty input yields an EXPLICIT null column rather than an absent key, so every
            // consumer sees the same thing on every major (an absent key was the pre-existing
            // behaviour on 6.8 / 7.17 / 9.0 and reads as NULL only because `rowNormalizer`
            // null-fills under NativeContext).
            .orElse(if (emptyInput) Some(name -> (null: Any)) else None) match {
            case Some(m) =>
              // Skip auxiliary aggregations (from HAVING/WHERE/ORDER BY only, not in SELECT), the
              // value count sent beside a MIN / MAX, which only `withoutValues` reads, and the key
              // a level is ordered by to place its groups with no value
              val isAuxiliary = aggregations.get(m._1) match {
                case Some(agg) => agg.auxiliary
                case None      => SQLAggregation.isCompanionName(m._1)
              }
              if (!isAuxiliary) metrics ++= Seq(m._1 -> m._2)
            case _ =>
          }
          // Coalesced percentile delegates: sibling columns whose `sourceAgg`
          // points at THIS node read their own percentile from its `values`
          // object (the owner column was projected by the aggResultField branch
          // above). Set on delegates by SearchApi.toClientAggregations.
          // Skip auxiliary delegates (HAVING/WHERE/ORDER BY only, not in SELECT)
          // so they do not leak into the result columns — mirrors the !isAuxiliary
          // guard on the main projection branch above.
          aggregations.foreach { case (delegateName, ca) =>
            if (ca.sourceAgg.contains(name) && !ca.auxiliary) {
              ca.aggResultField.foreach { resultField =>
                projectAggResultField(value, resultField)
                  .foreach(d => metrics ++= Seq(delegateName -> d))
              }
            }
          }
        }
        ListMap((bucketRoot match {
          case Some(root) => metrics ++ Seq("bucket_root" -> root)
          case None       => metrics
        }): _*)

      case _ =>
        ListMap.empty
    }

  }

  /** Extract all top_hits aggregations with their names and hits */
  def extractAllTopHits(
    aggsNode: JsonNode,
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, ClientAggregation]
  ): ListMap[String, Any] =
    extractAllTopHitsWith(aggsNode, fieldAliases, aggregations, AggregateReading.Empty)

  /** [[extractAllTopHits]], each `FIRST_VALUE` / `LAST_VALUE` / `ARRAY_AGG` hit's aggregated column
    * read by its column's reader (SCHEMA-2b, B5) -- before `distinct`, which then runs on canonical
    * values. A ranking window's hits are read as today (internal, never projected).
    */
  private[client] def extractAllTopHitsWith(
    aggsNode: JsonNode,
    fieldAliases: ListMap[String, String],
    aggregations: ListMap[String, ClientAggregation],
    reading: AggregateReading
  ): ListMap[String, Any] = {
    aggsNode match {
      case n: ObjectNode =>
        var bucketRoot: Option[String] = None
        var allTopHits: Seq[(String, Seq[JsonNode], JsonNode)] = Seq.empty
        n.forEachEntry { (name, value) =>
          if (value.has("hits")) {
            val normalizedKey = normalizeAggregationKey(name)
            val hitsNode = value.path("hits").path("hits")
            val hits = if (hitsNode.isArray) {
              hitsNode.elements().asScala.toSeq
            } else {
              Seq.empty
            }
            allTopHits ++= Seq((normalizedKey, hits, value))
          }
        }

        // Process each top_hits aggregation with their names
        val row = allTopHits.map { case (topHitName, hits, topHitsNode) =>
          // Determine if it is a multivalued aggregation (array_agg, ...)
          val agg = aggregations.get(topHitName)
          val hasMultipleValues = agg match {
            case Some(agg) => agg.multivalued
            case None      =>
              // Fallback on naming convention if aggregation is not found
              !topHitName.toLowerCase.matches("(first|last)_.*")
          }

          agg match {
            case Some(agg) =>
              bucketRoot = Some(agg.bucketRoot)
              // TF-2d (D11, lead A-4) -- an ARRAY_AGG that answers every value of its partition or
              // group fails when Elasticsearch returned fewer hits than the documents it holds: a
              // truncated list is never answered. One count read, one compare, per node
              if (agg.completeList) truncatedListRefusal(agg, topHitsNode, hits.size)
            case _ =>
          }

          // Ranking windows need every hit's `_id` for the per-row ordinal
          // lookup in `WindowJoin.enricher`. Skip the
          // "single-source-field → return the scalar" shortcut so the
          // per-hit map preserves both the ORDER BY columns AND the id.
          // Everywhere else the per-hit `_id` is only exposed when the
          // document-id column is enabled (these maps are nested inside
          // aggregation values, out of reach of the top-level egress strip).
          val isRanking = agg.exists(_.ranking)
          def optionalHitId(hit: JsonNode): ListMap[String, Any] =
            if (includeDocumentId) extractHitId(hit) else ListMap.empty
          // SCHEMA-2b (B5) -- the aggregated column's reader, looked up once per top_hits
          val byField = if (isRanking) null else reading.top(topHitName)
          val processedHits = hits.map { hit =>
            val source =
              if (byField eq null) extractSource(hit, fieldAliases)
              else
                try readElement(hit, fieldAliases, byField)
                catch {
                  // SCHEMA-6 (D6) -- a several-valued scalar column of a top hit (FIRST_VALUE,
                  // LAST_VALUE, ARRAY_AGG) fails as a row's does: the top hit's document and index,
                  // and the ALTER that declares the column a list
                  case cell: HitReading.MultiValuedCell =>
                    throw new IllegalArgumentException(
                      HitReading.multiValuedMessage(
                        cell,
                        Option(hit.get("_id")).map(_.asText()),
                        Option(hit.get("_index")).map(_.asText())
                      )
                    )
                  case cell: HitReading.UnreadableDateCell =>
                    throw new IllegalArgumentException(
                      HitReading.unreadableDateMessage(
                        cell,
                        Option(hit.get("_id")).map(_.asText()),
                        Option(hit.get("_index")).map(_.asText())
                      )
                    )
                }
            if (hasMultipleValues) {
              if (isRanking) {
                val metadata = extractHitId(hit)
                val innerHits = extractInnerHits(hit, fieldAliases)
                source ++ metadata ++ innerHits
              } else {
                source.size match {
                  case 0 => null
                  case 1 =>
                    // If only one field in source and multivalued, return the value directly
                    val value = source.head._2
                    value match {
                      case list: List[_]  => list
                      case map: Map[_, _] => map
                      case other          => other
                    }
                  case _ =>
                    // Multiple fields: return as object
                    val metadata = optionalHitId(hit)
                    val innerHits = extractInnerHits(hit, fieldAliases)
                    source ++ metadata ++ innerHits
                }
              }
            } else {
              val metadata = optionalHitId(hit)
              val innerHits = extractInnerHits(hit, fieldAliases)
              source ++ metadata ++ innerHits ++ ListMap("bucket_root" -> bucketRoot)
            }
          }

          // If multipleValues = true OR more than one hit, return a list
          // If multipleValues = false AND only one hit, return an object
          topHitName -> {
            if (!hasMultipleValues && processedHits.size == 1)
              processedHits.head
            else {
              if (aggregations.get(topHitName).exists(_.distinct))
                processedHits.distinct
              else
                processedHits
            }
          }
        }

        ListMap((bucketRoot match {
          case Some(root) => row ++ Seq("bucket_root" -> root)
          case None       => row
        }): _*)
      case _ =>
        ListMap.empty
    }

  }

  /** TF-2d (D11, lead A-4) -- throws when the `top_hits` node `topHits` of the complete list `agg`
    * (`ClientAggregation.completeList`) holds `returned` hits of more documents (`hits.total`: ES
    * 6's number, ES 7+'s object, [[docCountOf]]): Elasticsearch returns at most the source's
    * `index.max_inner_result_window` hits, so the list would be silently truncated. The remedy, an
    * inline `LIMIT n`, answers its first n values. A node with no total is not judged.
    */
  private def truncatedListRefusal(agg: ClientAggregation, topHits: JsonNode, returned: Int): Unit =
    docCountOf(topHits.path("hits"), "total") match {
      case Some(total) if total > returned =>
        throw new IllegalArgumentException(truncatedListMessage(agg.sourceField, total, returned))
      case _ =>
    }

  /** TF-2d (D11) -- the message of a truncated `ARRAY_AGG(column)`: `total` values in one partition
    * or group, `returned` of them answered.
    */
  private[client] def truncatedListMessage(column: String, total: Long, returned: Int): String =
    s"ARRAY_AGG($column) has $total values in one partition or group, more than the $returned " +
    "Elasticsearch returns (index.max_inner_result_window). Write LIMIT n inside its OVER clause " +
    "to answer its first n values."

  /** Extract global metrics from aggregations (for hits + aggs case)
    */
  def extractGlobalMetrics(aggsNode: JsonNode): ListMap[String, Any] =
    extractGlobalMetrics(aggsNode, ListMap.empty[String, ClientAggregation])

  /** [[extractGlobalMetrics]], reading the value count an aggregation shares with another of its
    * expression where `aggregations` says so (`ClientAggregation.valueCountOwner`).
    */
  def extractGlobalMetrics(
    aggsNode: JsonNode,
    aggregations: ListMap[String, ClientAggregation]
  ): ListMap[String, Any] =
    extractGlobalMetricsWith(aggsNode, aggregations, AggregateReading.Empty)

  /** [[extractGlobalMetrics]], each `value` read by `reading` (SCHEMA-2b, B6), looked up by the
    * normalized name, under today's key. A temporal metric without `value_as_string` keeps today's
    * reading: this path has no no-value arm, and Elasticsearch 8's missing `0.0` must not become
    * the epoch.
    */
  private[client] def extractGlobalMetricsWith(
    aggsNode: JsonNode,
    aggregations: ListMap[String, ClientAggregation],
    reading: AggregateReading
  ): ListMap[String, Any] = {
    aggsNode match {
      case n: ObjectNode =>
        var entries: Seq[(String, Any)] = Seq.empty
        n.forEachEntry { (name, value) =>
          // the value count sent beside a MIN / MAX / AVG is no column, and a count of 0 is the
          // NULL of its aggregate (`withoutValues`), which this reading leaves out as it leaves a
          // null out
          val key = normalizeAggregationKey(name)
          if (
            !value.has("buckets") && value.has("value") &&
            !SQLAggregation.isValueCountName(key) &&
            !valueCountOf(n, aggregations.get(key).flatMap(_.valueCountOwner).getOrElse(key))
              .contains(0.0)
          ) {
            val metricValue = value.get("value")
            if (!metricValue.isNull) {
              val reader = reading.metric(key)
              val typed =
                if (
                  (reader eq null) || (aggregations.get(key).exists(_.temporal) && {
                    val text = value.get("value_as_string")
                    text == null || text.isNull
                  })
                ) AggregateReading.Unread
                else reader(metricValue)
              val read = if (AggregateReading.Unread != typed) {
                typed
              } else if (metricValue.isIntegralNumber) {
                metricValue.asLong()
              } else if (metricValue.isFloatingPointNumber) {
                metricValue.asDouble()
              } else {
                metricValue.asText()
              }
              entries ++= Seq(name -> read)
            }
          }
        }
        ListMap(entries: _*)
      case _ =>
        ListMap.empty
    }
  }

  def extractAggregationValues(
    row: ListMap[String, Any],
    aggregations: ListMap[String, ClientAggregation]
  ): ListMap[String, Any] = {
    val values = aggregations
      .map { wf =>
        val fieldName = wf._1

        val aggType = wf._2.aggType

        val sourceField = wf._2.sourceField

        // Get value from row (already processed by ElasticConversion)
        val value = row.get(fieldName).orElse {
          None
        }

        val validatedValue =
          value match {
            case Some(m: Map[String, Any]) =>
              m.get(sourceField) match {
                case Some(v) =>
                  aggType match {
                    case AggregationType.ArrayAgg =>
                      v match {
                        case l: List[_] =>
                          Some(l)
                        case other =>
                          Some(List(other)) // Wrap into a List
                      }
                    case _ => Some(v)
                  }
                case None =>
                  None
              }
            case other =>
              other
          }

        fieldName -> validatedValue
      }
      .collect { case (name, Some(value)) =>
        name -> value
      }
    values
  }

  /** Convert recursively a JsonNode to ListMap
    */
  def jsonNodeToMap(node: JsonNode, fieldAliases: ListMap[String, String]): ListMap[String, Any] = {
    node match {
      case n: ObjectNode =>
        var entries: Seq[(String, Any)] = Seq.empty
        n.forEachEntry { (name, e) =>
          entries ++= Seq(fieldAliases.getOrElse(name, name) -> jsonNodeToAny(e, fieldAliases))
        }
        ListMap(entries: _*)
      case _ =>
        ListMap.empty
    }
  }

  /** Convert a JsonNode to Any (primitive types, List, Map)
    */
  def jsonNodeToAny(node: JsonNode, fieldAliases: ListMap[String, String]): Any = {
    if (node == null || node.isNull) null
    else if (node.isBoolean) node.booleanValue()
    else if (node.isNumber) node.numberValue()
    else if (node.isTextual) readTextAsTemporal(node.asText())
    else if (node.isArray) {
      node.elements().asScala.map(jsonNodeToAny(_, fieldAliases)).toList
    } else if (node.isObject) {
      jsonNodeToMap(node, fieldAliases)
    } else {
      node.asText()
    }
  }

  /** Normalize aggregation key by removing ES type prefix Examples: "cardinality#c" -> "c"
    * "terms#category" -> "category" "c" -> "c" (unchanged)
    */
  private[this] def normalizeAggregationKey(key: String): String = {
    key.split('#') match {
      case Array(_, suffix) if suffix.nonEmpty => suffix
      case _                                   => key
    }
  }
}

object ElasticConversion extends ElasticConversion {

  /** Name of the opt-in document-id column surfaced on result rows when
    * `elastic.include-document-id` is enabled.
    */
  val DocumentIdField: String = "_id"

  /** TF-2b (D8, A-TF2) -- the message of a statement's response holding document rows and
    * aggregations together (`jsonToRows` Case 4 under a statement context): no statement the engine
    * translates asks for it, and merging the two would put one whole-table value on every row.
    */
  private[client] val MixedRowsMessage: String =
    "Internal error: Elasticsearch answered this statement with document rows and aggregations " +
    "together, which the engine never asks for; merging them would put one whole-table value on " +
    "every row, so no row is returned. Please report the statement."

  /** The internal error (HTTP 500) [[MixedRowsMessage]] names, thrown where the rows are built: the
    * one-shot route answers it as is (`SearchApi`'s parse arms keep a named failure's status), a
    * paged route fails its stream on the first page, before any row.
    */
  private[client] def mixedRowsRefusal(): result.ElasticError =
    result.ElasticError(
      message = MixedRowsMessage,
      statusCode = Some(500),
      operation = Some("search")
    )

  /** `current` (a map, or nothing) with `value` placed at `path` (SCHEMA-2, A-3: a flat dotted key
    * folded into its parent).
    */
  private[client] def withPath(current: Any, path: List[String], value: Any): Any =
    path match {
      case Nil => value
      case head :: tail =>
        current match {
          case m: Map[_, _] =>
            val map = m.asInstanceOf[Map[String, Any]]
            map + (head -> withPath(map.getOrElse(head, null), tail, value))
          case _ => ListMap(head -> withPath(null, tail, value))
        }
    }

  /** The texts a response writes a non-finite double key as (`extractBucketKey`). */
  private[client] val NonFiniteKeys: Set[String] = Set("Infinity", "-Infinity", "NaN")

  /** SCHEMA-12 — the reader of ONE projection's un-aliased dotted columns, built once per stream by
    * `nestedPathColumns` and composed BEFORE the projector, so `SELECT obj.a FROM t` carries the
    * value of `obj.a` under the output name `obj.a`, as `SELECT obj.a AS k` carries it under `k`.
    *
    * For each column `i`, in order:
    *   - an alias twin (`aliasOf(i)` set, A-6) takes its alias's value; absent stays absent;
    *   - a non-null FLAT key (a flat `_source` spelling, a `fields` / docvalue entry) wins and the
    *     row is left as it is (A-3, `flatValue`): the walk did not read the parent;
    *   - else the nested path is walked (`findKeyValue`) and its value placed under the output
    *     name, replacing a flat `null`;
    *   - on a miss, a second walk -- on the miss path only -- classifies the stop: an absent key in
    *     objects holding no dotted key means the document has no such value (the parent was read);
    *     a list, a scalar or an object holding a dotted key before the leaf may carry it (not
    *     read).
    *
    * Then each droppable parent (`parents`, decided once per stream) every column under which was
    * READ in this row is removed when its value is an object (D5 b, e). Walks run before drops, on
    * the original parent. Per-row state is one `Long` mask -- bit `j` set = `parents(j)` not read
    * -- never a per-row split or set.
    */
  private[client] final class NestedPathColumns(
    val paths: Array[String],
    val segments: Array[Array[String]],
    val aliasOf: Array[String],
    val parentOf: Array[Int],
    val parents: Array[String]
  ) extends (ListMap[String, Any] => ListMap[String, Any]) {

    private[this] val len: Int = paths.length

    override def apply(in: ListMap[String, Any]): ListMap[String, Any] = {
      var row = in
      var notRead = 0L
      var i = 0
      while (i < len) {
        val alias = aliasOf(i)
        if (alias ne null) {
          row.get(alias) match {
            case Some(v) => row = row + (paths(i) -> v)
            case None    =>
          }
        } else if (flatValue(row, paths(i)).isDefined) {
          if (parentOf(i) >= 0) notRead |= 1L << parentOf(i)
        } else {
          findKeyValue(segments(i), row) match {
            case Some(v) => row = row + (paths(i) -> v)
            case None =>
              if (parentOf(i) >= 0 && !absentFrom(segments(i), row))
                notRead |= 1L << parentOf(i)
          }
        }
        i += 1
      }
      var j = 0
      while (j < parents.length) {
        if ((notRead & (1L << j)) == 0L) {
          row.get(parents(j)) match {
            case Some(_: Map[_, _]) => row = row - parents(j)
            case _                  =>
          }
        }
        j += 1
      }
      row
    }

    /** On a miss: `true` when the walk stopped on a key absent from objects holding no dotted key
      * (nothing under the parent can be this column's value), `false` when it met anything that may
      * carry it -- a list or a scalar before the leaf, or an object holding a dotted key (`obj:
      * {"x.y": 10}` read as `obj.x.y`). A parent absent from the row has nothing to lose.
      */
    private[this] def absentFrom(path: Array[String], row: ListMap[String, Any]): Boolean =
      row.get(path(0)) match {
        case None => true
        case Some(top) =>
          var current: Any = top
          var k = 1
          // 0 = still walking, 1 = absent (read), 2 = may carry the value (not read)
          var verdict = 0
          while (verdict == 0 && k < path.length) {
            current match {
              case m: Map[_, _] =>
                val map = m.asInstanceOf[Map[String, Any]]
                if (map.keysIterator.exists(_.indexOf('.') >= 0)) verdict = 2
                else
                  map.get(path(k)) match {
                    case Some(v) => current = v
                    case None    => verdict = 1
                  }
              case _ => verdict = 2
            }
            k += 1
          }
          // a walk that reached the leaf found it: unreachable on the miss path, and harmless
          verdict != 2
      }
  }
}
