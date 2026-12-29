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

import app.softnetwork.elastic.sql.`type`.SQLTypes
import app.softnetwork.elastic.sql.function.aggregate.RankingWindow
import app.softnetwork.elastic.sql.query.{Bucket, MultiSearch, SingleSearch}
import app.softnetwork.elastic.sql.serialization.JacksonConfig
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.{ArrayNode, ObjectNode}
import org.slf4j.Logger

import java.util.concurrent.atomic.AtomicBoolean
import scala.collection.immutable.ListMap
import scala.util.Try

/** TF-2a (D1) -- the join plan of ONE window-enriched statement, built once, after its window
  * aggregation is translated ([[WindowJoin.of]]): every route (one-shot, async, scroll, the rows a
  * write stores) takes this one plan.
  *
  * The base rows and the window values join on ONE partition key per partition path, which both
  * sides read from what the path's `terms` aggregation reads:
  *
  *   - a plain level from its doc value (a date as `epoch_millis`), a `date_histogram` one from its
  *     field's doc value floored to its unit (TF-2e), a scripted one from a hidden script field
  *     holding the level's own script (D2); the base request asks both ([[baseRequest]]) and the
  *     base reading reads each under the level's hidden row key ([[WindowJoin.partKey]],
  *     [[hitKeys]]) with the reader the window aggregation reads the level's buckets with (D3,
  *     `AggregateReading.CoveredKey`);
  *   - a level the plan does not cover ([[uncovered]]: a scripted `date_histogram`, a nested level,
  *     a level typed `ANY` -- a run without a schema, a name the mapping lacks, a field the indices
  *     map differently within one type family (two `date` formats, `boolean` beside `long`) --, a
  *     name two partition keys share, and every level outside `NativeContext` / `DocumentContext`,
  *     A-5 / A-6) is read from the base row as 0.25.0 read it; ONE list for every reader of such a
  *     level's `_source` path (#292).
  *
  * A level whose key is a list as projected -- a column declared `ARRAY`, a field under a list of
  * objects -- never reaches the plan: `SingleSearch.validateResolved` refuses it (TF-2d D5). Typed
  * by its element (`MultiSearch.partitionType`), it would be covered: a row of one element would
  * take the window of every document holding that element, a row of several would read NULL, with
  * no error. An unvalidated statement that brings one fails in [[WindowJoin.of]] instead.
  *
  * Each distinct partition path, a window with no PARTITION BY included (`Global`), has its own
  * cache ([[caches]], D6), and a row missing its partition there gets NULL under that path's window
  * outputs only -- never under their operand --, with ONE warning per statement ([[enricher]], D7).
  */
private[client] final class WindowJoin private (
  private[client] val paths: Array[WindowJoin.Path],
  private[client] val levels: Seq[WindowJoin.Level],
  /** The window aggregation response's reading (`SchemaColumns.ofWindowAggregation`). */
  private[client] val aggregationContext: ConversionContext,
  /** The base request's doc values: field path, and whether the level is a date. */
  docValues: Seq[(String, Boolean)],
  /** The base request's hidden script fields: wire name and script node. */
  scripts: Seq[(String, JsonNode)],
  /** Whether a non-date doc value is asked with `use_field_mapping` (Elasticsearch 6.x, D4). */
  useFieldMapping: () => Boolean,
  firstMiss: AtomicBoolean
) {

  /** The levels the plan does not cover: the ONE list every reader of a level's `_source` path
    * reads (D1, D9) -- the base reading's carried columns (`HitReading.of(carried)`),
    * [[sourceColumns]], and the write projection's unselected partition keys.
    */
  lazy val uncovered: Seq[Bucket] = levels.filterNot(_.covered).map(_.bucket)

  /** The hit `fields` entries the base request asks, each with the levels it feeds (D5). */
  lazy val hitKeys: WindowJoin.HitKeys = {
    val wire = new java.util.HashMap[String, Array[WindowJoin.Target]]()
    val fields = new java.util.HashSet[String]()
    levels.foreach { level =>
      if (level.covered) {
        val key = level.source match {
          case WindowJoin.DocValue(field, _) =>
            fields.add(field)
            field
          case _ => WindowJoin.partKey(level.name)
        }
        val target = new WindowJoin.Target(WindowJoin.partKey(level.name), level.reader)
        val known = wire.get(key)
        // two names over one field: one doc value feeds both (R7)
        wire.put(key, if (known eq null) Array(target) else known :+ target)
      }
    }
    if (wire.isEmpty) WindowJoin.HitKeys.Empty else new WindowJoin.HitKeys(wire, fields)
  }

  /** The row keys the final projection drops (D5): each covered level's hidden key. */
  lazy val hiddenKeys: Seq[String] =
    levels.collect { case level if level.covered => WindowJoin.partKey(level.name) }.distinct

  /** The `_source` paths a COMPUTED-ONLY base request asks (`SingleSearch.sourceless`, D4 of
    * TF-1e): the distinct, non-empty name of each PARTITION BY column the plan does not cover --
    * with or without a function, a dotted path kept --, whose base value is read from `_source`. A
    * covered level is read from its doc value or script field: it asks no `_source`.
    */
  lazy val sourceColumns: Seq[String] =
    levels.filterNot(_.covered).flatMap(_.columns).filter(_.nonEmpty).distinct

  /** The search body `query` of the base request asking, in ONE parse (D4): each covered plain
    * level's doc value (`docvalue_fields`: a date as `epoch_millis`; on Elasticsearch 6.x any other
    * as `use_field_mapping`, which spares a deprecation warning per request; a field the base asks
    * already named once), each covered scripted level's script field under its hidden name
    * (`script_fields`), and, when `includes` is not empty, the `_source` of those paths only (in
    * place of the `false` a sourceless base is sent with, [[sourceColumns]]). A script field of the
    * base named as a requested doc value travels as [[WindowJoin.outKey]] (Elasticsearch answers a
    * script field and a doc value of one name as ONE entry, the doc value's): the base reading
    * reads it back under its name. `query` itself when nothing is asked.
    */
  def baseRequest(query: String, includes: Seq[String] = Nil): String =
    if (docValues.isEmpty && scripts.isEmpty && includes.isEmpty) query
    else
      JacksonConfig.objectMapper.readTree(query) match {
        case root: ObjectNode =>
          if (docValues.nonEmpty) {
            val asked = root.get("docvalue_fields") match {
              case existing: ArrayNode => existing
              case _                   => root.putArray("docvalue_fields")
            }
            val named = new java.util.HashSet[String]()
            val it = asked.elements()
            while (it.hasNext) {
              val entry = it.next()
              if (entry.isTextual) named.add(entry.asText())
              else if (entry.isObject && entry.hasNonNull("field"))
                named.add(entry.get("field").asText())
            }
            docValues.foreach { case (field, date) =>
              if (named.add(field)) {
                val entry = asked.addObject().put("field", field)
                if (date) entry.put("format", "epoch_millis")
                else if (useFieldMapping()) entry.put("format", "use_field_mapping")
              }
            }
            root.get("script_fields") match {
              case fields: ObjectNode if docValues.exists { case (field, _) =>
                    fields.has(field)
                  } =>
                val renamed = JacksonConfig.objectMapper.createObjectNode()
                val entries = fields.properties().iterator()
                while (entries.hasNext) {
                  val e = entries.next()
                  val name =
                    if (docValues.exists(_._1 == e.getKey)) WindowJoin.outKey(e.getKey)
                    else e.getKey
                  renamed.replace(name, e.getValue)
                }
                root.replace("script_fields", renamed)
              case _ =>
            }
          }
          if (scripts.nonEmpty) {
            val fields = root.get("script_fields") match {
              case existing: ObjectNode => existing
              case _                    => root.putObject("script_fields")
            }
            scripts.foreach { case (name, script) =>
              fields.putObject(name).replace("script", script.deepCopy[JsonNode]())
            }
          }
          if (includes.nonEmpty) {
            val paths = root.putObject("_source").putArray("includes")
            includes.foreach(path => paths.add(path))
          }
          JacksonConfig.objectMapper.writeValueAsString(root)
        case _ => query
      }

  /** Caches that hold no partition: every row misses. */
  def emptyCaches: WindowJoin.Caches =
    new WindowJoin.Caches(
      paths.map(_ => new java.util.HashMap[ListMap[String, Any], WindowJoin.Entry]())
    )

  /** The cache of each partition path (D6), from the ONE window aggregation response read per root
    * (`ElasticConversion.parseAggregationRoots`): a path's cache is the rows of the root tree
    * holding the path, keyed by the path's levels and holding its window outputs, the first row of
    * a key kept (every row of one partition holds the same values of its path); the Global path's
    * is the root-level row. `rankings` reads a row's ranking windows (`SearchApi.extractRankings`).
    */
  def caches(
    roots: ListMap[String, Seq[ListMap[String, Any]]],
    global: ListMap[String, Any],
    aggregations: ListMap[String, ClientAggregation],
    rankings: (ListMap[String, Any], Seq[(String, RankingWindow)]) => Map[String, Map[String, Long]]
  ): WindowJoin.Caches =
    new WindowJoin.Caches(paths.map { path =>
      val cache = new java.util.HashMap[ListMap[String, Any], WindowJoin.Entry]()
      val outputs = path.outputs.toSet
      val own = aggregations.filter { case (name, _) => outputs.contains(name) }
      val keys = PartitionKeys.of(path.levels, aggregationContext, base = false)
      val rows: Seq[ListMap[String, Any]] =
        if (path.levels.isEmpty) Seq(global)
        else
          roots
            .get(path.root)
            .orElse(
              roots.values
                .find(_.headOption.exists(row => path.levels.forall(l => row.contains(l.name))))
            )
            .getOrElse(Nil)
      rows.foreach { row =>
        val key = keys.of(row)
        if (!cache.containsKey(key))
          cache.put(
            key,
            new WindowJoin.Entry(
              ElasticConversion.extractAggregationValues(row, own),
              if (path.rankings.isEmpty) Map.empty else rankings(row, path.rankings)
            )
          )
      }
      cache
    })

  /** The enrichment of a base row read in `baseContext` (`SchemaColumns.ofWindowBase`), built once
    * per statement (D7): per path, ONE lookup of the row's partition key -- a hit adds the path's
    * window values and the row's rankings (by `_id`); a miss leaves the path's window outputs
    * ABSENT (a base key of the same name removed: the projection fills NULL under them, its operand
    * untouched) and its rankings NULL. The first miss of the statement is logged, once.
    */
  def enricher(
    caches: WindowJoin.Caches,
    baseContext: ConversionContext,
    logger: Logger
  ): ListMap[String, Any] => ListMap[String, Any] = {
    val keys = paths.map(path => PartitionKeys.of(path.levels, baseContext, base = true))
    val byPath = caches.byPath
    row => {
      var enriched = row
      var rowId: String = null
      var i = 0
      while (i < paths.length) {
        val path = paths(i)
        val key = keys(i).of(row)
        val entry = if (i < byPath.length) byPath(i).get(key) else null
        if (entry ne null) {
          enriched = enriched ++ entry.values
          if (path.rankings.nonEmpty) {
            if (rowId eq null)
              rowId = row.get(ElasticConversion.DocumentIdField).map(_.toString).getOrElse("")
            val id = rowId
            enriched = enriched ++ path.rankings.map { case (name, _) =>
              name -> entry.rankings.get(name).flatMap(_.get(id)).map(Long.box(_): Any).orNull
            }
          }
        } else {
          if (firstMiss.compareAndSet(false, true))
            logger.warn(s"⚠️ No window values found for partition: $key")
          if (path.outputs.nonEmpty) enriched = enriched -- path.outputs
          if (path.rankings.nonEmpty)
            enriched = enriched ++ path.rankings.map { case (name, _) => name -> (null: Any) }
        }
        i += 1
      }
      enriched
    }
  }
}

private[client] object WindowJoin {

  /** The base row key of a covered level's value, and the wire name of a scripted level's script
    * field: led by a NUL, so no column's name; dropped by the final projection ([[hiddenKeys]]).
    */
  private[client] def partKey(name: String): String = "\u0000part:" + name

  /** The wire name of a base script field named as a requested doc value (D4), read back under its
    * name (`HitReading.renamed`).
    */
  private[client] def outKey(name: String): String = "\u0000out:" + name

  /** Where a level's partition key comes from (D2). */
  sealed trait KeySource

  /** A plain `terms.field` level: the doc value of `field`, a date one as `epoch_millis`. */
  final case class DocValue(field: String, date: Boolean) extends KeySource

  /** A scripted level: a script field holding the level's own `terms.script`. */
  final case class Script(script: JsonNode) extends KeySource

  /** A level read from the base row as 0.25.0 read it. */
  case object Uncovered extends KeySource

  /** A partition level: its name (`partitionBy.aliasOrName`, the cache key name), bucket, the
    * PARTITION BY columns naming it, its source and -- covered -- the reader both sides read it
    * with; `unpairable` (A-7) for an uncovered level a computed item of the base names.
    */
  final class Level(
    val name: String,
    val bucket: Bucket,
    val columns: Seq[String],
    val source: KeySource,
    val reader: AggregateReading.KeyReader,
    val unpairable: Boolean
  ) {
    def covered: Boolean = source != Uncovered
  }

  /** A distinct partition path: its levels (none: the Global path), its root aggregation, its
    * non-ranking window outputs and its ranking windows by output name.
    */
  final class Path(
    val levels: Seq[Level],
    val root: String,
    val outputs: Seq[String],
    val rankings: Seq[(String, RankingWindow)]
  )

  /** A level a hit `fields` entry feeds: the row key, and the level's reader. */
  final class Target(val rowKey: String, val reader: AggregateReading.KeyReader)

  /** The hit `fields` entries the base request asks (`wire`), and the doc values among them. */
  final class HitKeys(
    val wire: java.util.HashMap[String, Array[Target]],
    val docValues: java.util.Set[String]
  )

  object HitKeys {
    val Empty: HitKeys =
      new HitKeys(new java.util.HashMap[String, Array[Target]](), java.util.Collections.emptySet())
  }

  /** One partition's window values and, per ranking window, each row's ordinal by `_id`. */
  final class Entry(val values: ListMap[String, Any], val rankings: Map[String, Map[String, Long]])

  /** The cache of each partition path, in the plan's order. */
  final class Caches(
    private[client] val byPath: Array[java.util.HashMap[ListMap[String, Any], Entry]]
  ) {

    /** The partitions over every path (AC6). */
    def size: Int = byPath.foldLeft(0)(_ + _.size())
  }

  /** The partition key of one hit `fields` entry (an array of values) through a covered level's
    * `reader` (D5): one value is read; none, or a JSON `null`, is a NULL component (no bucket at
    * 0.25.0; the level's NULL partition since TF-2c); several are [[AggregateReading.Unread]],
    * which pairs with no bucket.
    */
  private[client] def keyOf(node: JsonNode, reader: AggregateReading.KeyReader): Any =
    if (node == null || node.isNull) null
    else if (node.isArray)
      node.size() match {
        case 0 => null
        case 1 =>
          val value = node.get(0)
          if (value.isNull) null else reader.value(value)
        case _ => AggregateReading.Unread
      }
    else reader.value(node)

  /** The plan of the window-enriched statement `request`, whose window aggregation is `aggRequest`
    * translated to `aggQuery`, its rows read in `context` (D1). `version` is the Elasticsearch
    * version the statement reads dates as (`VersionApi.dateDialectVersion`), asked at most once.
    *
    * @throws IllegalStateException
    *   when two scripted levels of one name hold different scripts (R7): their buckets could not be
    *   told apart; when a statement with a schema brings a level whose key is a list as projected,
    *   which `SingleSearch.validateResolved` refuses before any plan (TF-2d D5): an internal error.
    */
  def of(
    request: SingleSearch,
    aggRequest: SingleSearch,
    aggQuery: String,
    context: ConversionContext,
    version: => Option[String]
  ): WindowJoin = {
    lazy val elasticVersion: Option[String] = version
    // NativeContext and DocumentContext cover levels; any other context none (A-6)
    val covers = context match {
      case NativeContext | _: DocumentContext => true
      case _                                  => false
    }
    // TF-2d (D5) -- a level whose key is a list as projected never reaches the plan:
    // `validateResolved` refuses it first, on the same levels of a statement with a schema
    // (`partitionKeyRefusal`). Planned, it would be covered and answer per-element values with no
    // error: an unvalidated statement fails here instead. Plan time only: one call per window
    // level, the levels `partitionKeyRefusal` reads.
    if (request.schema.isDefined)
      request.windowFunctions.iterator.flatMap(_.buckets).foreach { bucket =>
        MultiSearch.listLevelRefusal(bucket).foreach { reason =>
          throw new IllegalStateException(
            s"Internal error: the window level PARTITION BY ${bucket.identifier.sql} reached the " +
            s"join plan; the statement should have been refused before planning. $reason"
          )
        }
      }
    // the distinct levels of every window, in order: name, bucket, the PARTITION BY columns naming
    // it, and whether two keys share the name (`PARTITION BY pk2` and `PARTITION BY UPPER(pk2)`:
    // one row key, one hidden key, two keys -- read as 0.25.0 read them, never one through the
    // other's source)
    val distinct = request.windowFunctions
      .flatMap(wf => wf.partitionBy.zip(wf.buckets))
      .foldLeft(Vector.empty[(String, Bucket, Seq[String], Boolean)]) { case (acc, (id, bucket)) =>
        val name = id.aliasOrName
        acc.indexWhere(_._1 == name) match {
          case -1 => acc :+ ((name, bucket, Seq(id.name), false))
          case i =>
            val (_, known, columns, shared) = acc(i)
            acc.updated(i, (name, known, columns :+ id.name, shared || !known.sameKeyAs(bucket)))
        }
      }
    // A-7: the output names `withoutWindows`' SELECT computes, read only where an uncovered level
    // of a statement with a schema could take one
    lazy val computed: Set[String] =
      request.select
        .copy(fields = request.select.fields.filterNot(_.identifier.hasWindow))
        .fieldsWithComputedAliases
        .filter(HitReading.isComputed)
        .map(_.outputName)
        .toSet
    // D2: what each level's terms aggregation reads -- a level uncovered by its kind: a nested
    // level, a level typed ANY (A-5: no schema, a name the mapping lacks, a field mapped
    // differently within one type family). An ARRAY level is typed by its element, never ANY: the
    // check above keeps it out of the plan.
    // TF-2e (H1) -- a `date_histogram` level is covered where it buckets a FIELD (the bridges'
    // `.field(bucket.identifier.path)`), in a covering context, with a schema: its key is that
    // field's doc value floored to its unit (`AggregateReading.TruncatedInstantKey`); a scripted
    // one, and every one outside `NativeContext` / `DocumentContext`, stays uncovered by its kind
    // (so A-7 below still reads it).
    val kinds = distinct.map { case (name, bucket, columns, shared) =>
      val typed = Try(MultiSearch.partitionType(bucket).sqlType).toOption
      val histogram = bucket.isDateHistogram
      val uncoverable = shared || bucket.identifier.nested || typed.forall(_ == SQLTypes.Any) ||
        (histogram && (!covers || bucket.isScriptedKey || request.schema.isEmpty))
      val date = histogram ||
        typed.exists(t => t == SQLTypes.Date || t == SQLTypes.Timestamp || t == SQLTypes.Time)
      (name, bucket, columns, uncoverable, date)
    }
    // the scripted levels' `terms.script`, from the translated body: parsed only when one exists
    val scriptsByName: Map[String, JsonNode] =
      if (
        !covers || !kinds.exists { case (_, b, _, uncoverable, _) =>
          !uncoverable && b.isScriptedKey
        }
      )
        Map.empty
      else termsScripts(aggQuery)
    val sources: Seq[KeySource] = kinds.map { case (_, bucket, _, uncoverable, date) =>
      if (!covers || uncoverable) Uncovered
      else if (bucket.isScriptedKey)
        scriptsByName.get(bucket.name).fold[KeySource](Uncovered)(Script)
      else DocValue(bucket.identifier.path, date)
    }
    // the window aggregation's reading: each covered level by the reader both sides read it with
    val covered = kinds.zip(sources).collect { case (k, s) if s != Uncovered => k._2.name }.toSet
    val instants = kinds.zip(sources).collect { case (k, DocValue(_, true)) => k._2.name }.toSet
    val aggregationContext =
      SchemaColumns.ofWindowAggregation(aggRequest, context, elasticVersion, instants, covered)
    val readerOf: Bucket => AggregateReading.KeyReader = aggregationContext match {
      case s: SchemaColumns => b => s.aggregates.key(b.name)
      case _                => _ => null
    }
    val levels: Seq[Level] =
      kinds.zip(sources).map { case ((name, bucket, columns, uncoverable, _), source) =>
        val reader = if (source == Uncovered) null else readerOf(bucket)
        // a covered level the aggregation reading reads no key of is read as 0.25.0 read it: so is
        // a window's first level over a column another window's first level partitions under
        // another name (`DATE_TRUNC(d, YEAR) AS y` after `DATE_TRUNC(d, MONTH) AS m`), as
        // `BucketTree.fromBuckets` keeps one root per column, the first window's
        val kept = if (reader eq null) Uncovered else source
        // A-7: an uncovered level of a statement with a schema a computed item of the base names
        val unpairable = uncoverable && request.schema.isDefined && computed.contains(name)
        new Level(name, bucket, columns, kept, reader, unpairable)
      }
    val byName = levels.map(l => l.name -> l).toMap
    // the distinct partition paths, in order, the Global path included
    val paths = request.windowFields
      .flatMap(field => field.identifier.windows.map(field -> _))
      .foldLeft(Vector.empty[(Seq[String], Seq[(String, Option[RankingWindow])], String)]) {
        case (acc, (field, wf)) =>
          val names = wf.partitionBy.map(_.aliasOrName)
          val output = field.outputName -> (wf match {
            case r: RankingWindow => Some(r)
            case _                => None
          })
          acc.indexWhere(_._1 == names) match {
            case -1 =>
              acc :+ ((names, Seq(output), wf.buckets.headOption.map(_.name).getOrElse("")))
            case i => acc.updated(i, (names, acc(i)._2 :+ output, acc(i)._3))
          }
      }
      .map { case (names, outputs, root) =>
        new Path(
          names.distinct.map(byName),
          root,
          outputs.collect { case (name, None) => name }.distinct,
          outputs.collect { case (name, Some(r)) => name -> r }
        )
      }
      .toArray
    val docValues = levels.flatMap { level =>
      level.source match {
        case DocValue(field, date) => Seq(field -> date)
        case _                     => Nil
      }
    }.distinct
    val scripts = levels.flatMap { level =>
      level.source match {
        case Script(script) => Seq(partKey(level.name) -> script)
        case _              => Nil
      }
    }
    lazy val legacy: Boolean =
      elasticVersion.exists(v =>
        Try(ElasticsearchVersion.parse(v)._1).toOption.exists(major => major > 0 && major < 7)
      )
    new WindowJoin(
      paths,
      levels,
      aggregationContext,
      docValues,
      scripts,
      () => legacy,
      new AtomicBoolean(false)
    )
  }

  /** Every `terms.script` of the search body `query`, by aggregation name, at any depth.
    *
    * @throws IllegalStateException
    *   for two aggregations of one name holding different scripts (R7)
    */
  private def termsScripts(query: String): Map[String, JsonNode] = {
    val found = scala.collection.mutable.LinkedHashMap.empty[String, JsonNode]
    def walk(node: JsonNode): Unit =
      if (node != null && node.isObject) {
        val it = node.properties().iterator()
        while (it.hasNext) {
          val e = it.next()
          if ((e.getKey == "aggs" || e.getKey == "aggregations") && e.getValue.isObject) {
            val aggs = e.getValue.properties().iterator()
            while (aggs.hasNext) {
              val agg = aggs.next()
              val terms = agg.getValue.get("terms")
              val script = if (terms == null) null else terms.get("script")
              if (script != null && !script.isNull)
                found.get(agg.getKey) match {
                  case Some(known) if known != script =>
                    throw new IllegalStateException(
                      s"Two window partitions named '${agg.getKey}' hold different scripts"
                    )
                  case Some(_) =>
                  case None    => found.put(agg.getKey, script)
                }
              walk(agg.getValue)
            }
          } else if (e.getValue.isObject) walk(e.getValue)
        }
      }
    walk(JacksonConfig.objectMapper.readTree(query))
    found.toMap
  }
}
