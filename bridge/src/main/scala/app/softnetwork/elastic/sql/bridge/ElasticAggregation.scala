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

package app.softnetwork.elastic.sql.bridge

import app.softnetwork.elastic.sql.{PainlessContext, PainlessContextType, PainlessTarget}
import app.softnetwork.elastic.sql.query.{
  Asc,
  BucketIncludesExcludes,
  BucketNode,
  Criteria,
  Desc,
  Field,
  MetricSelectorScript,
  NestedElement,
  NestedElements,
  SQLAggregation,
  SortOrder
}
import app.softnetwork.elastic.sql.function._
import app.softnetwork.elastic.sql.function.aggregate._
import app.softnetwork.elastic.sql.time.TimeUnit
import com.sksamuel.elastic4s.ElasticApi.{
  avgAgg,
  bucketScriptAggregation,
  bucketSelectorAggregation,
  cardinalityAgg,
  extendedStatsAgg,
  matchAllQuery,
  maxAgg,
  minAgg,
  nestedAggregation,
  percentilesAgg,
  sumAgg,
  termsAgg,
  topHitsAgg,
  valueCountAgg
}
import com.sksamuel.elastic4s.requests.common.ValueType
import com.sksamuel.elastic4s.requests.script.Script
import com.sksamuel.elastic4s.requests.searches.DateHistogramInterval
import com.sksamuel.elastic4s.requests.searches.aggs.{
  AbstractAggregation,
  Aggregation,
  AvgAggregation,
  CardinalityAggregation,
  DateHistogramAggregation,
  ExtendedStatsAggregation,
  FilterAggregation,
  HistogramOrder,
  KeyedFiltersAggregation,
  MaxAggregation,
  MinAggregation,
  NestedAggregation,
  StatsAggregation,
  TermsAggregation,
  TermsOrder,
  ValueCountAggregation
}
import com.sksamuel.elastic4s.requests.searches.aggs.pipeline.BucketScriptPipelineAgg
import com.sksamuel.elastic4s.requests.searches.queries.Query
import com.sksamuel.elastic4s.requests.searches.sort.FieldSort

import scala.collection.immutable.ListMap
import scala.language.implicitConversions

case class ElasticAggregation(
  aggName: String,
  field: String,
  sourceField: String,
  sources: Seq[String] = Seq.empty,
  query: Option[String] = None,
  distinct: Boolean = false,
  nestedAgg: Option[NestedAggregation] = None,
  filteredAgg: Option[FilterAggregation] = None,
  aggType: AggregateFunction,
  agg: AbstractAggregation,
  direction: Option[SortOrder] = None,
  nestedElement: Option[NestedElement] = None,
  bucketPath: String = "",
  /** The ORDER BY name [[direction]] was read under: the place of this aggregation in the `order`
    * of its level ([[ElasticAggregation.levelOrder]]).
    */
  sortKey: Option[String] = None
) {
  val nested: Boolean = nestedElement.nonEmpty
  val filtered: Boolean = filteredAgg.nonEmpty

  // CHECK if it is a "global" metric (cardinality, etc.) or a bucket metric (avg, sum, etc.)
  val isGlobalMetric: Boolean = agg match {
    case _: CardinalityAggregation           => true
    case _: StatsAggregation                 => true
    case _: ExtendedStatsAggregation         => true
    case _: ScriptedExtendedStatsAggregation => true
    case _                                   => false
  }

  /** True when this aggregation is `STDDEV` / `VARIANCE` (any of the `extended_stats` family) over
    * a TRANSFORMED expression -- the shape a client module must either render with its script or
    * refuse (issue #222).
    *
    * Nothing in the emission path consults this: on both doors the decision is taken by the
    * injected [[SearchBodySerializer]], off the `SearchRequest` it is handed. This is the
    * per-aggregation view of the same predicate, for a caller holding an [[ElasticAggregation]] --
    * the client-module tests assert it on the `sqlQueryToAggregations` door.
    */
  def hasTransformExtendedStats: Boolean = ScriptedExtendedStatsAggregation.existsIn(Seq(agg))

  /** The `buckets_path` / terms `order` value that reads THIS aggregation: its node's local name --
    * and, for a percentile, the percent it asks for as well, `<node>[<percent>]`.
    *
    * 🔴 A `percentiles` node is MULTI-VALUE even when it carries one percent, and the percentiles
    * over one value column share ONE node (the percent merge), so a bare name cannot read one of
    * them. MEASURED on Elasticsearch 6.8.23, 7.17.29, 8.18.3 and 9.0.3 (story IDENT-1): over a
    * merged node a bare name is refused by a `bucket_selector`, a `bucket_script` and a terms
    * `order` ("contains multiple values", "Missing value key"), and over a single-percent node by a
    * terms `order` on all four and by a `bucket_selector` on 6.8 and 7.17; the keyed form reads one
    * percent of either node, for all three, on all four. A merged percentile is bound to the node
    * that carries it before this is read (the bridge's `coalescePercentileAggs`).
    */
  def valuePath: String =
    aggType match {
      case percentile: PercentileAgg => s"${agg.name}[${percentile.resultField}]"
      case _                         => agg.name
    }
}

/** The terms `order` a bucket asks for, looked up under BOTH spellings a sort can be keyed by: the
  * bucket's resolved column (`identifier.identifierName`) and its OUTPUT name (`Bucket.name`, i.e.
  * the SELECT alias when there is one, else the path).
  *
  * The metric path (`ElasticAggregation.apply`) has had this fallback all along; the BUCKET path
  * had only the first lookup, so a sort naming the SELECT alias of a grouped column silently
  * produced NO `order` at all: `SELECT country AS pays FROM t GROUP BY country ORDER BY pays` came
  * back in an arbitrary doc_count order with HTTP 200, and with a LIMIT that is a different SET of
  * groups.
  *
  * ⚠️ TWO spellings, not three. A third `.orElse` on `identifier.fieldAlias` would be unreachable:
  * `Bucket.name` IS `identifier.fieldAlias.getOrElse(path)`, so whenever an alias exists the second
  * lookup already used that key. (The metric path's three arms are NOT redundant -- they read two
  * different members -- so the shape must not be copied blindly from it.)
  */
private[bridge] object BucketOrder {
  def apply(
    bucketsDirection: Map[String, SortOrder],
    bucket: app.softnetwork.elastic.sql.query.Bucket
  ): Option[SortOrder] =
    bucketsDirection
      .get(bucket.identifier.identifierName)
      .orElse(bucketsDirection.get(bucket.name))
}

object ElasticAggregation {
  def apply(
    sqlAgg: Field,
    having: Option[Criteria],
    bucketsDirection: Map[String, SortOrder],
    allAggregations: Map[String, SQLAggregation]
  )(implicit
    timestamp: Long,
    contextType: PainlessContextType,
    target: PainlessTarget
  ): ElasticAggregation = {
    import sqlAgg._
    val sourceField = identifier.path

    // the FIRST sort key that names this aggregate, by its expression or by its alias
    val sortKey: Option[String] =
      if (bucketsDirection.isEmpty) None
      else
        bucketsDirection.keysIterator.find(name =>
          name == identifier.identifierName || name == identifier.aliasOrName ||
          fieldAlias.exists(_.alias == name)
        )

    val direction = sortKey.flatMap(bucketsDirection.get)

    val field = fieldAlias match {
      case Some(alias) => alias.alias
      case _           => sourceField
    }

    val distinct = identifier.distinct

    var aggType = {
      if (isBucketScript) {
        BucketScriptAggregation(identifier)
      } else
        aggregateFunction.getOrElse(
          throw new IllegalArgumentException("Aggregation function is required")
        )
    }

    val aggName = {
      if (fieldAlias.isDefined)
        field
      else {
        aggType match {
          case COUNT if sourceField == "*" =>
            if (distinct) "count_distinct_all" else "count_all"
          case _ if distinct =>
            s"${aggType}_distinct_${sourceField.replace(".", "_")}"
          case th: WindowFunction =>
            s"${th.window.sql.toLowerCase}_${sourceField.replace(".", "_")}"
          case _ =>
            s"${aggType}_${sourceField.replace(".", "_")}"
        }
      }
    }

    var aggPath = Seq[String]()

    val (aggFuncs, transformFuncs) = FunctionUtils.aggregateAndTransformFunctions(identifier)

    if (!isBucketScript)
      require(aggFuncs.size == 1, s"Multiple aggregate functions not supported: $aggFuncs")

    def aggWithFieldOrScript(
      buildField: (String, String) => Aggregation,
      buildScript: (String, Script) => Aggregation
    ): Aggregation = {
      if (transformFuncs.nonEmpty) {
        val context = PainlessContext(context = contextType, target = target)
        val scriptSrc = identifier.painless(Some(context))
        val script = now(Script(s"$context$scriptSrc").lang("painless"))
        buildScript(aggName, script)
      } else {
        aggType match {
          case th: WindowFunction if th.shouldBeScripted =>
            val context = PainlessContext(context = contextType, target = target)
            val scriptSrc = th.identifier.painless(Some(context))
            val script = now(Script(s"$context$scriptSrc").lang("painless"))
            buildScript(aggName, script)
          case _ => buildField(aggName, sourceField)
        }
      }
    }

    /** The field an aggregation is given beside its script: none where the script makes a number of
      * a TEXT column. Elasticsearch takes the type of the values from the field, and refuses the
      * SUM of a keyword whatever the script answers ("Script yielding [unknown type] is not
      * supported for aggregation [sum]"). The script reads the column itself, and answers NULL for
      * a document without a value.
      */
    val valuesField: String =
      if (
        app.softnetwork.elastic.sql.query.Bucket.columnType(identifier).isText &&
        AggregateFunction.outputTypeOf(identifier).exists(_.isNumber)
      ) ""
      else sourceField

    /** A COUNT: of the values of its column, or of those its script answers where only the script
      * says which are NULL (`Identifier.nullOnlyInScript`).
      */
    def countOperand: Aggregation =
      if (distinct || !identifier.nullOnlyInScript)
        countAggregation(aggName, sourceField, distinct)
      else
        aggWithFieldOrScript(valueCountAgg, (name, s) => valueCountAgg(name, "").script(s))

    val _agg =
      aggType match {
        case COUNT => countOperand
        case MIN   => aggWithFieldOrScript(minAgg, (name, s) => minAgg(name, valuesField).script(s))
        case MAX   => aggWithFieldOrScript(maxAgg, (name, s) => maxAgg(name, valuesField).script(s))
        case AVG   => aggWithFieldOrScript(avgAgg, (name, s) => avgAgg(name, valuesField).script(s))
        case SUM   => aggWithFieldOrScript(sumAgg, (name, s) => sumAgg(name, valuesField).script(s))
        case STDDEV | STDDEV_SAMP | STDDEV_POP | VARIANCE | VAR_SAMP | VAR_POP =>
          aggWithFieldOrScript(
            extendedStatsAgg,
            // Issue #222 -- a transform-bearing extended_stats is bound to the bridge's own marker:
            // elastic4s's ExtendedStatsAggregationBuilder drops `script`, so the library type
            // would serialise as the statistic of the raw field. See ScriptedExtendedStatsAggregation.
            (name, s) =>
              ScriptedExtendedStatsAggregation(extendedStatsAgg(name, valuesField).script(s))
          )
        case th: WindowFunction =>
          th.window match {
            case COUNT => countOperand
            case MIN =>
              aggWithFieldOrScript(minAgg, (name, s) => minAgg(name, valuesField).script(s))
            case MAX =>
              aggWithFieldOrScript(maxAgg, (name, s) => maxAgg(name, valuesField).script(s))
            case AVG =>
              aggWithFieldOrScript(avgAgg, (name, s) => avgAgg(name, valuesField).script(s))
            case SUM =>
              aggWithFieldOrScript(sumAgg, (name, s) => sumAgg(name, valuesField).script(s))
            case STDDEV | STDDEV_SAMP | STDDEV_POP | VARIANCE | VAR_SAMP | VAR_POP =>
              aggWithFieldOrScript(
                extendedStatsAgg,
                // Issue #222 -- a transform-bearing extended_stats is bound to the bridge's own marker:
                // elastic4s's ExtendedStatsAggregationBuilder drops `script`, so the library type
                // would serialise as the statistic of the raw field. See ScriptedExtendedStatsAggregation.
                (name, s) =>
                  ScriptedExtendedStatsAggregation(extendedStatsAgg(name, valuesField).script(s))
              )
            case PERCENTILE_CONT | PERCENTILE_DISC =>
              // Both map to ES `percentiles` (TDigest). One call → one percent;
              // the requested value column is `sourceField` (PercentileAgg.identifier).
              val pct: Seq[Double] = th match {
                case p: PercentileAgg => Seq(p.percent)
                case _                => Seq.empty
              }
              aggWithFieldOrScript(
                (name, field) => percentilesAgg(name, field).percents(pct),
                (name, s) => percentilesAgg(name, valuesField).percents(pct).script(s)
              )
            case _ =>
              val isRanking = th.isInstanceOf[RankingWindow]
              val limit = {
                th match {
                  case _: LastValue | _: FirstValue => Some(1)
                  // Ranking: top_hits.size driven by the AST's `limit`,
                  // populated by the inline `LIMIT N` inside OVER (the shipped
                  // top-N push-down syntax). When absent, default to ES
                  // `index.max_inner_result_window` (100); push the desired N
                  // via `LIMIT N` inside OVER for larger partitions. A
                  // non-positive LIMIT is meaningless for top-N, so it falls
                  // back to the default cap rather than emitting size:0.
                  case _: RankingWindow =>
                    Some(
                      th.limit
                        .map(_.limit)
                        .filter(_ > 0)
                        .getOrElse(NestedElements.DefaultInnerHitsSize)
                    )
                  // TF-2d (D1, D2) -- ARRAY_AGG: its inline LIMIT, else every value up to the
                  // source's `index.max_inner_result_window` (100 by default); never the
                  // statement's LIMIT, never Elasticsearch's default of 3. One size function (#292)
                  case a: ArrayAgg => Some(a.topHitsSize)
                  case _           => th.limit.map(_.limit)
                }
              }
              // Ranking emits fetchSource = only the ORDER BY columns (used
              // by the in-memory ordinal assigner to detect ties); `_id`
              // comes back automatically as hit metadata. The aggregation
              // window (LAST_VALUE / FIRST_VALUE / ARRAY_AGG) keeps the
              // existing identifier-name-based fetchSource.
              val fetchSourceCols: Array[String] =
                if (isRanking) {
                  th.orderBy.toSeq
                    .flatMap(_.sorts.map(_.field.name))
                    .distinct
                    .toArray
                } else {
                  (th.identifier.name +: th.fields
                    .filterNot(_.isScriptField)
                    .filterNot(_.sourceField == th.identifier.name)
                    .map(_.sourceField)
                    .distinct).toArray
                }
              val topHits =
                topHitsAgg(aggName)
                  .fetchSource(fetchSourceCols, Array.empty)
                  .copy(
                    scripts = th.fields
                      .filter(_.isScriptField)
                      .groupBy(_.sourceField)
                      .map(_._2.head)
                      .map(f => f.sourceField -> now(Script(f.painless(None)).lang("painless")))
                      .toMap,
                    size = limit,
                    sorts = th.orderBy
                      .map(
                        _.sorts.map { sort =>
                          val fieldSort = FieldSort(sort.field.name)
                          val directed = sort.order match {
                            case Some(Desc) =>
                              th.window match {
                                case LAST_VALUE => fieldSort.asc()
                                case _          => fieldSort.desc()
                              }
                            case _ =>
                              th.window match {
                                case LAST_VALUE => fieldSort.desc()
                                case _          => fieldSort.asc()
                              }
                          }
                          // The row sort's `unmapped_type` (see `FieldSort.unmappedType`).
                          directed.copy(unmappedType = sort.unmappedType)
                        }
                      )
                      .getOrElse(Seq.empty)
                  )
              topHits
          }
        case script: BucketScriptAggregation =>
          val params = allAggregations.get(aggName) match {
            case Some(sqlAgg) =>
              sqlAgg.aggType match {
                case bsa: BucketScriptAggregation =>
                  aggType = bsa
                  extractMetricsPathForBucketScript(bsa, allAggregations.values.toSeq)
                case _ => Map.empty
              }
            case None => Map.empty
          }
          val painless = script.identifier.painless(None)
          bucketScriptAggregation(
            aggName,
            now(Script(s"$painless").lang("painless")),
            params.toMap
          )
        case _ =>
          throw new IllegalArgumentException(s"Unsupported aggregation type: $aggType")
      }

    val nestedElement = sqlAgg.nestedElement

    val nestedElements: Seq[NestedElement] =
      nestedElement.map(n => NestedElements.buildNestedTrees(Seq(n))).getOrElse(Nil)

    val nestedAgg =
      nestedElements match {
        case Nil =>
          aggPath ++= Seq(aggName)
          None
        case nestedElements =>
          def buildNested(n: NestedElement): NestedAggregation = {
            aggPath ++= Seq(n.innerHitsName)
            val children = n.children
            if (children.nonEmpty) {
              val innerAggs = children.map(buildNested)
              val combinedAgg = if (innerAggs.size == 1) {
                innerAggs.head
              } else {
                innerAggs.reduceLeft { (agg1, agg2) =>
                  agg1.copy(subaggs = agg1.subaggs ++ Seq(agg2))
                }
              }
              nestedAggregation(
                n.innerHitsName,
                n.path
              ) subaggs Seq(combinedAgg)
            } else {
              nestedAggregation(
                n.innerHitsName,
                n.path
              )
            }
          }

          val root = nestedElements.head
          val nestedAgg = buildNested(root) subaggs Seq(_agg)
          having match {
            case Some(_) => aggPath ++= Seq("filtered_agg")
            case _       =>
          }
          aggPath ++= Seq(aggName)
          Some(nestedAgg)
      }

    val bucketPath =
      aggType.bucketPath match {
        case paths if paths.isEmpty => identifier.bucketPath
        case other                  => other
      }

    ElasticAggregation(
      aggPath.mkString("."),
      field,
      sourceField,
      distinct = distinct,
      nestedAgg = nestedAgg,
      aggType = aggType,
      agg = _agg,
      direction = direction,
      nestedElement = nestedElement,
      bucketPath = bucketPath,
      sortKey = sortKey
    )
  }

  /** The `order` of the last of `levels` -- the levels of `request`'s GROUP BY one aggregation tree
    * is built from, outermost first -- when `sorted`, the aggregations its ORDER BY names, are read
    * by it: the ORDER BY's keys in their order, an aggregate by the path a terms `order` reads it
    * by ([[ElasticAggregation.valuePath]]), the level's own key as `_key`. Elasticsearch then
    * orders the level, and cuts it, as the statement says.
    *
    *   - It ends at `_key`: a key is unique in its level, so no later sort key orders anything
    *     (`ORDER BY k, COUNT(*) DESC` is the order of the keys).
    *   - A last `_key` ascending after an aggregate is left out: Elasticsearch breaks its ties so.
    *   - The key of a level above is left out: it is constant inside a parent bucket. So is a key
    *     that is neither a level nor an aggregate, which no bucket order can say.
    *
    * Empty when no aggregate is sorted: a level's own key orders it already ([[BucketOrder]]).
    */
  def levelOrder(
    request: app.softnetwork.elastic.sql.query.SingleSearch,
    levels: Seq[app.softnetwork.elastic.sql.query.Bucket],
    sorted: Seq[ElasticAggregation]
  ): ListMap[String, SortOrder] =
    if (sorted.isEmpty) ListMap.empty
    else {
      val grouped = request.groupBy.map(_.buckets).getOrElse(Seq.empty)
      val last = levels.lastOption
      val sorts = request.orderBy.map(_.sorts).getOrElse(Seq.empty).iterator
      var order = ListMap.empty[String, SortOrder]
      var keyed = false
      while (!keyed && sorts.hasNext) {
        val sort = sorts.next()
        def names(level: app.softnetwork.elastic.sql.query.Bucket): Boolean =
          app.softnetwork.elastic.sql.query.GroupedRowOrder.namesLevel(sort, level)
        if (last.exists(names)) {
          keyed = true
          if (order.isEmpty || sort.direction != Asc) order += ("_key" -> sort.direction)
        } else if (!grouped.exists(names))
          sorted.filter(_.sortKey.contains(sort.name)).foreach { aggregation =>
            if (!order.contains(aggregation.valuePath))
              order += (aggregation.valuePath -> sort.direction)
          }
      }
      order
    }

  /** The aggregation of a `COUNT`, plain or windowed.
    *
    * `COUNT(DISTINCT *)` counts DOCUMENTS, exactly as `COUNT(*)` does -- the number of distinct
    * documents IS the number of documents -- so it is the same `value_count` on `_index`, a field
    * every document carries exactly once (a view's transform counts the same field,
    * `transform.CountAllDocumentsField`).
    *
    * `COUNT(DISTINCT _id)` is that same count of documents: exact within one index, where an `_id`
    * is unique; across several indices, an id present in two of them is counted twice. (An exact
    * distinct count on `_id` needs field data, which Elasticsearch 8 disallows.)
    *
    * 🔴 Both were the `cardinality` of `_index`: the number of distinct INDICES, so every group
    * answered 1, with HTTP 200. That remains what `COUNT(DISTINCT _index)` names, and what
    * `COUNT(DISTINCT _type)` answers: the number of mapping types, 1.
    */
  private def countAggregation(
    aggName: String,
    sourceField: String,
    distinct: Boolean
  ): Aggregation = {
    val field =
      sourceField match {
        case "*" | "_id" | "_index" | "_type" => "_index"
        case _                                => sourceField
      }
    val countsDocuments = sourceField == "*" || sourceField == "_id"
    if (distinct && !countsDocuments) cardinalityAgg(aggName, field)
    else valueCountAgg(aggName, field)
  }

  def buildBuckets(
    buckets: Seq[Seq[BucketNode]],
    bucketsDirection: Map[String, SortOrder],
    aggs: Seq[ElasticAggregation],
    aggregationsDirection: Map[String, SortOrder],
    having: Option[Criteria],
    nested: Option[NestedElement],
    allElasticAggregations: Seq[ElasticAggregation],
    // the size of a level, over its own (`GroupedRowOrder.levelSize`): every bucket for a level
    // whose own cut could leave out a group of the rows' global order
    levelSize: app.softnetwork.elastic.sql.query.Bucket => Option[Int] = _ => None,
    // the fields a level's key reads that the mapping does not map
    // (`SingleSearch.unmappedKeyFields`), read guarded by its key script
    unmappedFields: app.softnetwork.elastic.sql.query.Bucket => Set[String] = _ => Set.empty
  )(implicit
    timestamp: Long,
    contextType: PainlessContextType = PainlessContextType.Query,
    target: PainlessTarget = PainlessTarget.Default
  ): Seq[Aggregation] = {
    for (tree <- buckets) yield {
      val treeNodes =
        tree.sortBy(_.level).reverse.foldLeft(Seq.empty[NodeAggregation]) { (current, node) =>
          val currentBucketPath = node.bucketPath

          val bucket = node.bucket

          val aggregations =
            aggs.filter(agg => agg.bucketPath == currentBucketPath).map(_.agg)

          // Determine the nested path of the current bucket
          val currentBucketNestedPath = bucket.identifier.path

          val aggScript =
            levelKeySource(bucket, unmappedFields(bucket)).toOption.map(_.keyScript)

          var agg: Aggregation = {
            // Story IDENT-4 -- ONE derivation of "this level is a date histogram", shared with the
            // HAVING classifier (`SingleSearch.dateHistogramLevelOf`), which refuses a key filter
            // this level could not carry. `Bucket.isDateHistogram` alone decides the level type
            // (#292): a `date_histogram` only for a key that has an interval, a `terms` level for
            // every other key -- a bare date column on its field, any function of a column on its
            // script. Whether a key filter on a scripted DATE key can match its values
            // (`Bucket.isTemporalScriptKey`) is a different fact, asked by that classifier alone:
            // no bridge reads it.
            if (bucket.isDateHistogram) {
              // MINUTE by name: the ES 8/9 Java client's withJson reads "1m" as MONTH (alias "1M")
              val interval: Option[DateHistogramInterval] =
                bucket.dateHistogramUnit.flatMap {
                  case TimeUnit.YEARS    => Option(DateHistogramInterval.Year)
                  case TimeUnit.QUARTERS => Option(DateHistogramInterval.Quarter)
                  case TimeUnit.MONTHS   => Option(DateHistogramInterval.Month)
                  case TimeUnit.WEEKS    => Option(DateHistogramInterval.Week)
                  case TimeUnit.DAYS     => Option(DateHistogramInterval.Day)
                  case TimeUnit.HOURS    => Option(DateHistogramInterval.Hour)
                  case TimeUnit.MINUTES  => Option(DateHistogramInterval.fromString("minute"))
                  case TimeUnit.SECONDS  => Option(DateHistogramInterval.Second)
                  case _                 => None
                }

              aggScript match {
                case Some(script) =>
                  // Scripted date histogram
                  BucketOrder(bucketsDirection, bucket) match {
                    case Some(direction) =>
                      DateHistogramAggregation(bucket.name, calendarInterval = interval)
                        .script(script)
                        .minDocCount(1)
                        .order(direction match {
                          case Asc => HistogramOrder("_key", asc = true)
                          case _   => HistogramOrder("_key", asc = false)
                        })
                    case _ =>
                      DateHistogramAggregation(bucket.name, calendarInterval = interval)
                        .script(script)
                        .minDocCount(1)
                  }
                case _ =>
                  // Standard date histogram
                  BucketOrder(bucketsDirection, bucket) match {
                    case Some(direction) =>
                      DateHistogramAggregation(bucket.name, calendarInterval = interval)
                        .field(currentBucketNestedPath)
                        .minDocCount(1)
                        .order(direction match {
                          case Asc => HistogramOrder("_key", asc = true)
                          case _   => HistogramOrder("_key", asc = false)
                        })
                    case _ =>
                      DateHistogramAggregation(bucket.name, calendarInterval = interval)
                        .field(currentBucketNestedPath)
                        .minDocCount(1)
                  }
              }

            } else {
              aggScript match {
                case Some(script) =>
                  // Scripted terms aggregation
                  BucketOrder(bucketsDirection, bucket) match {
                    case Some(direction) =>
                      TermsAggregation(bucket.name)
                        .script(script)
                        .minDocCount(1)
                        .order(Seq(direction match {
                          case Asc => TermsOrder("_key", asc = true)
                          case _   => TermsOrder("_key", asc = false)
                        }))
                    case _ =>
                      TermsAggregation(bucket.name)
                        .script(script)
                        .minDocCount(1)
                  }
                case _ =>
                  // Standard terms aggregation
                  BucketOrder(bucketsDirection, bucket) match {
                    case Some(direction) =>
                      termsAgg(bucket.name, currentBucketNestedPath)
                        .minDocCount(1)
                        .order(Seq(direction match {
                          case Asc => TermsOrder("_key", asc = true)
                          case _   => TermsOrder("_key", asc = false)
                        }))
                    case _ =>
                      termsAgg(bucket.name, currentBucketNestedPath)
                        .minDocCount(1)
                  }
              }
            }
          }
          agg match {
            case termsAgg: TermsAggregation =>
              // each step must chain on the previous one — restarting from `termsAgg`
              // would silently discard the earlier updates (issue #205)
              var terms = termsAgg
              levelSize(bucket).orElse(bucket.size).foreach(s => terms = terms.size(s))
              val (include, exclude) = having match {
                case Some(criteria) =>
                  (
                    criteria.includes(bucket, not = false, BucketIncludesExcludes()),
                    criteria.excludes(bucket, not = false, BucketIncludesExcludes())
                  )
                case _ => (BucketIncludesExcludes(), BucketIncludesExcludes())
              }
              include match {
                case BucketIncludesExcludes(_, Some(regex)) if regex.nonEmpty =>
                  terms = terms.includeRegex(regex)
                case BucketIncludesExcludes(values, _) if values.nonEmpty =>
                  terms = terms.includeExactValues(values.toArray)
                case _ =>
              }
              exclude match {
                case BucketIncludesExcludes(_, Some(regex)) if regex.nonEmpty =>
                  terms = terms.excludeRegex(regex)
                case BucketIncludesExcludes(values, _) if values.nonEmpty =>
                  terms = terms.excludeExactValues(values.toArray)
                case _ =>
              }
              // A scripted key that reports a number is a numeric `terms`, beside a key filter of
              // exact numbers of its type too (`Bucket.scriptedKeyValueTypeBeside`). elastic4s does
              // not write the parameter: `BucketScriptParams.bind` does, from this field.
              bucket.scriptedKeyValueTypeBeside(include, exclude).foreach {
                case "long"   => terms = terms.valueType(ValueType.LONG)
                case "double" => terms = terms.valueType(ValueType.DOUBLE)
                case _        =>
              }
              agg = terms
            case _ =>
          }
          current match {
            case nodes if nodes.nonEmpty =>
              val childNodes =
                nodes.filter(_.node.parentBucketPath.getOrElse("") == node.bucketPath)
              agg match {
                case termsAgg: TermsAggregation =>
                  agg = termsAgg.subaggs(aggregations ++ childNodes.map(_.agg))
                case dateHistogramAgg: DateHistogramAggregation =>
                  agg = dateHistogramAgg.subaggs(aggregations ++ childNodes.map(_.agg))
                case _ =>
              }
              NodeAggregation(node, agg) +: nodes
            case Nil =>
              val subaggs =
                having match {
                  case Some(criteria) =>
                    val script = metricSelectorForBucket(
                      criteria,
                      nested,
                      allElasticAggregations
                    )

                    if (script.nonEmpty) {
                      val bucketSelector =
                        bucketSelectorAggregation(
                          "having_filter",
                          now(Script(script)),
                          extractMetricsPathForBucket(
                            criteria,
                            nested,
                            allElasticAggregations
                          )
                        )
                      aggregations :+ bucketSelector
                    } else {
                      aggregations
                    }
                  case None =>
                    aggregations
                }

              agg match {
                case termsAgg: TermsAggregation =>
                  val aggregationsWithOrder: Seq[TermsOrder] =
                    aggregationsDirection.toSeq.map { kv =>
                      kv._2 match {
                        case Asc => TermsOrder(kv._1, asc = true)
                        case _   => TermsOrder(kv._1, asc = false)
                      }
                    }
                  if (aggregationsWithOrder.nonEmpty)
                    agg = termsAgg.order(aggregationsWithOrder).copy(subaggs = subaggs)
                  else
                    agg = termsAgg.copy(subaggs = subaggs)
                case dateHistogramAggregation: DateHistogramAggregation =>
                  agg = dateHistogramAggregation.copy(subaggs = subaggs)
              }

              Seq(NodeAggregation(node, agg))
          }
        }

      treeNodes.headOption.map(_.agg)

    }
  }.flatten

  /** The synthetic whole-table bucket for a `HAVING` with NO `GROUP BY`
    * ([[app.softnetwork.elastic.sql.query.SingleSearch.wholeTableHaving]]).
    *
    * Standard SQL treats the whole table as ONE implicit group, but a whole-table aggregation has
    * no buckets, so the `having_filter` `bucket_selector` the GROUP BY path attaches to each bucket
    * had nothing to attach to and the predicate was SILENTLY DROPPED -- HTTP 200 carrying the
    * unfiltered aggregate.
    *
    * The fix gives the selector a parent instead of giving `HAVING` a second implementation: the
    * root metric aggregations move inside a keyed `filters` aggregation holding one `match_all`
    * bucket, and the very same `metricSelectorForBucket` / `extractMetricsPathForBucket` pair
    * builds the selector. A false predicate therefore removes the only bucket, Elasticsearch
    * answers `"buckets": {}`, and `parseAggregations` yields NO row -- which is what standard SQL
    * says.
    *
    * 🔴 It must be a `filters` aggregation, not a `filter` one. MEASURED on Elasticsearch 8.18.3: a
    * `bucket_selector` inside a single-bucket `filter` fails the search with `class_cast_exception:
    * InternalFilter cannot be cast to InternalMultiBucketAggregation`; a `bucket_selector` inside a
    * keyed `filters` works and drops the bucket exactly as required.
    *
    * Returns `None` -- leaving the emission untouched -- when the statement is not this shape, or
    * when the selector script comes back empty (no condition of the predicate resolves against this
    * level's metrics, the same guard the bucket path applies). `aggs` are the aggregations as
    * EMITTED, `references` as a pipeline READS them (a merged percentile bound to the node that
    * carries it), exactly as the bucket path takes them.
    */
  def wholeTableHavingAggregation(
    request: app.softnetwork.elastic.sql.query.SingleSearch,
    aggs: Seq[ElasticAggregation],
    references: Seq[ElasticAggregation]
  )(implicit
    timestamp: Long,
    contextType: PainlessContextType,
    target: PainlessTarget
  ): Option[Aggregation] =
    request.having.flatMap(_.criteria) match {
      case Some(criteria) if request.wholeTableHaving && aggs.nonEmpty =>
        val script = metricSelectorForBucket(criteria, None, references)
        if (script.isEmpty) None
        else {
          val documentCounts = documentCountNames(aggs)
          val bucketSelector =
            bucketSelectorAggregation(
              "having_filter",
              now(Script(script)),
              readingDocumentCount(
                extractMetricsPathForBucket(criteria, None, references),
                documentCounts
              )
            )
          Some(
            KeyedFiltersAggregation(
              app.softnetwork.elastic.sql.query.SingleSearch.WholeTableHavingAgg,
              Seq(
                app.softnetwork.elastic.sql.query.SingleSearch.WholeTableHavingBucket ->
                matchAllQuery()
              ),
              subaggs = aggs.map(agg => readingDocumentCount(agg.agg, documentCounts)) :+
                bucketSelector
            )
          )
        }
      case _ => None
    }

  /** The names of the aggregations of the whole-table bucket that count its DOCUMENTS: `COUNT(*)`
    * (and `COUNT(_id)`, `COUNT(DISTINCT *)`), the `value_count` on `_index` that
    * [[countAggregation]] emits -- a field every document carries exactly once.
    */
  private def documentCountNames(aggs: Seq[ElasticAggregation]): Set[String] =
    aggs
      .map(_.agg)
      .collect {
        case count: ValueCountAggregation
            if count.field.contains("_index") && count.script.isEmpty =>
          count.name
      }
      .toSet

  /** A pipeline of the whole-table bucket reads `COUNT(*)` as the bucket's own document count,
    * `_count` -- equal to it by construction -- because Elasticsearch never takes `_count` for a
    * gap. Over ZERO documents every other `buckets_path` is one, so `COUNT(*) * 2` was skipped
    * (NULL) and `HAVING COUNT(*) = 0` dropped the bucket (no row); SQL answers `0` and one row.
    * MEASURED on 6.8.23, 7.17.29 and 8.18.3: `_count` is `0` there on every major.
    */
  private def readingDocumentCount(
    paths: Map[String, String],
    documentCounts: Set[String]
  ): Map[String, String] =
    if (documentCounts.isEmpty) paths
    else
      paths.map { case (param, path) =>
        param -> (if (documentCounts.contains(path)) "_count" else path)
      }

  private def readingDocumentCount(
    agg: AbstractAggregation,
    documentCounts: Set[String]
  ): AbstractAggregation =
    agg match {
      case script: BucketScriptPipelineAgg
          if script.bucketsPaths.values.exists(documentCounts.contains) =>
        script.copy(bucketsPaths = readingDocumentCount(script.bucketsPaths, documentCounts))
      case other => other
    }

  /** The synthetic whole-table bucket for a calculation over aggregates with NO `GROUP BY` (issue
    * #413, [[app.softnetwork.elastic.sql.query.SingleSearch.wholeTableCalculation]]).
    *
    * The calculation is a `bucket_script`, and Elasticsearch accepts one only inside a multi-bucket
    * aggregation: at the top level of `aggs` the search was refused on every major (6.8: `Only
    * sibling pipeline aggregations are allowed at the top level`; 7.17 and 8.18: `must be declared
    * inside of another aggregation`). The root aggregations therefore move inside the keyed
    * `filters` aggregation [[wholeTableHavingAggregation]] builds -- the same name, the same one
    * `match_all` bucket, which `parseAggregations` already reads as transparent -- and the
    * calculation is evaluated in that bucket exactly as it is in a `GROUP BY` bucket.
    *
    * Not under a `HAVING`: that statement is [[wholeTableHavingAggregation]] 's, and when that one
    * declines (no condition of the predicate resolves at this level) wrapping here would hang the
    * calculation WITHOUT the predicate -- a filter silently dropped. It keeps the emission it had.
    */
  def wholeTableCalculationAggregation(
    request: app.softnetwork.elastic.sql.query.SingleSearch,
    aggs: Seq[ElasticAggregation]
  ): Option[Aggregation] =
    if (
      request.wholeTableCalculation && request.having.flatMap(_.criteria).isEmpty &&
      aggs.exists(_.aggType.isBucketScript)
    ) {
      val documentCounts = documentCountNames(aggs)
      Some(
        KeyedFiltersAggregation(
          app.softnetwork.elastic.sql.query.SingleSearch.WholeTableHavingAgg,
          Seq(
            app.softnetwork.elastic.sql.query.SingleSearch.WholeTableHavingBucket ->
            matchAllQuery()
          ),
          subaggs = aggs.map(agg => readingDocumentCount(agg.agg, documentCounts))
        )
      )
    } else None

  /** Generates the bucket_selector script for a given bucket
    */
  def metricSelectorForBucket(
    criteria: Criteria,
    nested: Option[NestedElement],
    allElasticAggregations: Seq[ElasticAggregation]
  ): String = {

    val currentNestedPath = nested.map(_.nestedPath).getOrElse("")

    // No filtering at this level is `None`, never a placeholder to strip out of a script: a
    // rendered comparison can hold the placeholder's text (`params.max_c1 == 1`).
    //
    // F1 -- the NULL-AWARE script: an aggregate of a group that has none of its values reads as
    // NULL, as SELECT returns it. The ONE function `Having.script` reads too (#292).
    val fullScript =
      MetricSelectorScript.nullAwareSelectorScript(criteria).map(_.trim).getOrElse("")

    //    println(s"[DEBUG] currentNestedPath = $currentNestedPath")
    //    println(s"[DEBUG] fullScript (complete) = $fullScript")

    if (fullScript.isEmpty) {
      return ""
    }

    // Parse the script to extract the conditions
    val conditions = parseConditions(fullScript)
    //    println(s"[DEBUG] conditions = $conditions")

    // Keep a condition only when every metric it reads is one extractMetricsPathForBucket publishes
    // for this very bucket -- both go through resolveBucketMetric, so the emitted script can never
    // read a `params.<x>` that buckets_path does not declare. A name no aggregation carries is an
    // opaque script parameter (`params.__now__`) at root level and unresolvable inside a nested one.
    val relevantConditions = conditions.filter { condition =>
      extractMetricNames(condition).forall { metricName =>
        resolveBucketMetric(metricName, currentNestedPath, allElasticAggregations) match {
          case Resolved(_) => true
          case Unknown     => currentNestedPath.isEmpty
          case OutOfScope  => false
        }
      }
    }

    //    println(s"[DEBUG] relevantConditions = $relevantConditions")

    if (relevantConditions.isEmpty) {
      ""
    } else {
      relevantConditions.mkString(" && ")
    }
  }

  /** HELPER: Parse the conditions of a script (separated by &&)
    */
  private def parseConditions(script: String): Seq[String] = {
    // Simple parsing : split by " && "
    // ⚠️ This simple implementation does not handle parentheses.
    script.split(" && ").map(_.trim).toSeq
  }

  /** HELPER: Extracts the metric names from a condition Example: "params.ingredient_count >= 3" =>
    * Seq("ingredient_count")
    */
  private def extractMetricNames(condition: String): Seq[String] = {
    // Pattern to extract "params.XXX"
    val pattern = "params\\.([a-zA-Z_][a-zA-Z0-9_]*)".r
    // `params.__now__` is the request clock the bridge binds itself, not a metric: left in, it
    // resolved Unknown and made every nested-level HAVING with `now - interval ...` drop its
    // condition silently (Unknown is only tolerated at root level).
    pattern.findAllMatchIn(condition).map(_.group(1)).filterNot(_ == "__now__").toSeq
  }

  // HELPER: Check if a path is a direct child
  private def isDirectChild(childPath: String, parentPath: String): Boolean = {
    if (parentPath.isEmpty) {
      childPath.nonEmpty && !childPath.contains(">")
    } else {
      childPath.startsWith(parentPath + ">") &&
      childPath.count(_ == '>') == parentPath.count(_ == '>') + 1
    }
  }

  /** How a metric a bucket pipeline reads (`params.<metricName>`) resolves against the aggregations
    * of the bucket being built. ONE resolver feeds both the `bucket_selector` script (which
    * conditions survive) and its `buckets_path` (which names are published), so the two cannot
    * drift.
    */
  private sealed trait MetricResolution

  /** Addressable from this bucket. `path` is the `buckets_path` value: the aggregation's LOCAL name
    * -- `agg.name`, the name the elastic4s aggregation was built with, never the `.`-joined
    * `aggName` a nested aggregation carries (issue #54), keyed by its percent for a percentile
    * ([[ElasticAggregation.valuePath]]) -- or `<child nested agg>><local name>` for a global metric
    * of a direct nested child.
    */
  private case class Resolved(path: String) extends MetricResolution

  /** Exists, but at a level this bucket cannot address (a bucket-level metric of a child, or
    * another branch entirely).
    */
  private case object OutOfScope extends MetricResolution

  /** No aggregation carries this name. */
  private case object Unknown extends MetricResolution

  private def resolveBucketMetric(
    metricName: String,
    currentNestedPath: String,
    allElasticAggregations: Seq[ElasticAggregation]
  ): MetricResolution =
    allElasticAggregations.find(agg => agg.aggName == metricName || agg.field == metricName) match {
      case Some(elasticAgg) =>
        val metricBucketPath = elasticAgg.nestedElement.map(_.nestedPath).getOrElse("")
        if (metricBucketPath == currentNestedPath)
          Resolved(elasticAgg.valuePath)
        else if (isDirectChild(metricBucketPath, currentNestedPath) && elasticAgg.isGlobalMetric) {
          val childNestedName = elasticAgg.nestedElement.map(_.innerHitsName).getOrElse("")
          Resolved(s"$childNestedName>${elasticAgg.valuePath}")
        } else
          OutOfScope
      case None => Unknown
    }

  def extractMetricsPathForBucketScript(
    bucketScriptAggregation: BucketScriptAggregation,
    allAggregations: Seq[SQLAggregation]
  ): Map[String, String] = {
    val currentBucketPath =
      bucketScriptAggregation.identifier.nestedElement.map(_.nestedPath).getOrElse("")
    // Extract ALL metrics paths
    val allMetricsPaths = bucketScriptAggregation.params
    val result =
      allMetricsPaths.flatMap { metric =>
        allAggregations.find(agg => agg.aggName == metric._2 || agg.field == metric._2) match {
          case Some(sqlAgg) =>
            val metricBucketPath = sqlAgg.nestedElement
              .map(_.nestedPath)
              .getOrElse("")
            if (metricBucketPath == currentBucketPath) {
              // Metric of the same level
              Some(metric._1 -> metric._2)
            } else if (isDirectChild(metricBucketPath, currentBucketPath)) {
              // Metric of a direct child
              // CHECK if it is a "global" metric (cardinality, etc.) or a bucket metric (avg, sum, etc.)
              val isGlobalMetric = sqlAgg.isGlobalMetric

              if (isGlobalMetric) {
                // Global metric: can be referenced from the parent
                val childNestedName = sqlAgg.nestedElement
                  .map(_.innerHitsName)
                  .getOrElse("")
                //              println(
                //                s"[DEBUG extractMetricsPath] Direct child (global metric): $metricName -> $childNestedName>$metricName"
                //              )
                Some(metric._1 -> s"$childNestedName>${metric._2}")
              } else {
                // Bucket metric: cannot be referenced from the parent
                //              println(
                //                s"[DEBUG extractMetricsPath] Direct child (bucket metric): $metricName -> SKIP (bucket-level metric)"
                //              )
                None
              }
            } else {
              None
            }
          case _ => None
        }
      }
    result.toMap
  }

  /** A `bucket_script`'s `buckets_path`, re-read against the aggregations as REFERENCED: each
    * operand resolves to the aggregation [[extractMetricsPathForBucketScript]] found under the same
    * name, and a percentile operand is read through [[ElasticAggregation.valuePath]] -- by key, on
    * the node that carries it. The script's paths are extracted as each aggregation is BUILT,
    * before the percent merge decides which node carries a percentile; this runs after it. Any
    * other aggregation is returned unchanged.
    */
  def withOperandValuePaths(
    aggregation: ElasticAggregation,
    references: Seq[ElasticAggregation]
  ): ElasticAggregation =
    aggregation.agg match {
      case script: BucketScriptPipelineAgg =>
        aggregation.copy(agg = script.copy(bucketsPaths = script.bucketsPaths.map {
          case (param, path) =>
            param -> references
              .find(reference => reference.aggName == path || reference.field == path)
              .collect {
                case reference if reference.aggType.isInstanceOf[PercentileAgg] =>
                  reference.valuePath
              }
              .getOrElse(path)
        }))
      case _ => aggregation
    }

  /** The aggregations as EMITTED, each `MIN` / `MAX` that answers a number, and each `AVG`,
    * followed by the `value_count` of the values it computes over -- the same field, the same
    * script -- where the client module reads a metric's `null` as `0.0`
    * (`PainlessTarget.readsNullMetricAsZero`, Elasticsearch 8). The response parser reads NULL for
    * the aggregate when that count is 0 (`SQLAggregation.readsValueCount`); nothing else reads it.
    * The aggregates of one expression at one place share ONE count, the first one's
    * (`SQLAggregation.valueCountOwner`): `MIN(n + 0)` and `MAX(n + 0)` run their script for one
    * count, not two.
    *
    * The count is a copy of its aggregation under its own name ([[SQLAggregation.valueCountName]]),
    * so every placement of the aggregation -- a bucket level, a nested scope, the whole-table
    * bucket, a window partition -- places the count beside it. It is never a REFERENCE: no
    * pipeline, `order` or HAVING reads it. Elsewhere, and for every other aggregation, `aggs` is
    * returned unchanged.
    */
  def withValueCounts(
    aggs: Seq[ElasticAggregation],
    sqlAggregations: Map[String, SQLAggregation]
  )(implicit target: PainlessTarget): Seq[ElasticAggregation] =
    if (!target.readsNullMetricAsZero) aggs
    else
      aggs.flatMap { aggregation =>
        // the count of an aggregate that shares another's (`SQLAggregation.valueCountOwner`) is
        // that other's: it is sent once
        val values: Option[(Option[String], Option[Script])] =
          if (
            !sqlAggregations
              .get(aggregation.aggName)
              .exists(a => a.readsValueCount && a.valueCountOwner.isEmpty)
          ) None
          else
            aggregation.agg match {
              case min: MinAggregation => Some((min.field, min.script))
              case max: MaxAggregation => Some((max.field, max.script))
              case avg: AvgAggregation => Some((avg.field, avg.script))
              case _                   => None
            }
        aggregation +: values.toSeq.map { case (field, script) =>
          val name = SQLAggregation.valueCountName(aggregation.agg.name)
          aggregation.copy(
            aggName = aggregation.aggName.stripSuffix(aggregation.agg.name) + name,
            field = name,
            aggType = COUNT,
            agg = ValueCountAggregation(name, field = field, script = script),
            direction = None,
            nestedAgg = None
          )
        }
      }

  /** Extracts the buckets_path for a given bucket
    */
  def extractMetricsPathForBucket(
    criteria: Criteria,
    nested: Option[NestedElement],
    allElasticAggregations: Seq[ElasticAggregation]
  ): Map[String, String] = {

    val currentBucketPath = nested.map(_.nestedPath).getOrElse("")

    // Extract ALL metrics paths
    val allMetricsPaths = criteria.extractAllMetricsPath

    //    println(s"[DEBUG extractMetricsPath] currentBucketPath = $currentBucketPath")
    //    println(s"[DEBUG extractMetricsPath] allMetricsPaths = $allMetricsPaths")

    // Publish, under the name the script reads, the path of the aggregation that carries it --
    // resolved by the very rule metricSelectorForBucket filtered the script with.
    allMetricsPaths.flatMap { case (metricName, _) =>
      resolveBucketMetric(metricName, currentBucketPath, allElasticAggregations) match {
        case Resolved(path) => Some(metricName -> path)
        case _              => None
      }
    }
  }

  // ========================================================================
  // TF-2c -- the NULL group of a GROUP BY level (D1, D2, D3)
  // ========================================================================

  /** TF-2c (D2) -- what a GROUP BY level's key reads: the field its `terms` / `date_histogram`
    * reads (`Left`, `Bucket.identifier.path`), or its key script (`Right`). Built ONCE, for the
    * level's own aggregation ([[buildBuckets]]) and for its NULL group's predicate
    * ([[nullPredicate]]), so both read the same key (#292).
    */
  private[bridge] def levelKeySource(
    bucket: app.softnetwork.elastic.sql.query.Bucket,
    unmappedFields: Set[String]
  )(implicit
    contextType: PainlessContextType,
    target: PainlessTarget
  ): Either[String, LevelKeyScript] =
    if (bucket.isScriptedKey) {
      val context = PainlessContext(context = contextType, target = target)
        .readingUnmapped(unmappedFields)
      val painless = bucket.painless(Some(context))
      Right(LevelKeyScript(s"$context", painless))
    } else Left(bucket.identifier.path)

  /** TF-2c (D2) -- the documents a Keep level's NULL group holds: WHERE's `<key> IS NULL` on the
    * key the level reads -- `must_not exists` on its field (a value over `ignore_above` included,
    * as WHERE reads it), or its key script returning null. `None` -- no NULL group emitted, the
    * level answered as before -- for a key that cannot be NULL (`Bucket.keyMayBeNull`) or a key
    * script that is not one expression (`PainlessOperandForm.placeable`).
    */
  private[bridge] def nullPredicate(
    bucket: app.softnetwork.elastic.sql.query.Bucket,
    request: app.softnetwork.elastic.sql.query.SingleSearch
  )(implicit
    timestamp: Long,
    contextType: PainlessContextType,
    target: PainlessTarget
  ): Option[Query] =
    if (bucket.isBucketScript || !bucket.keyMayBeNull) None
    else
      levelKeySource(bucket, request.unmappedKeyFields(bucket)) match {
        case Left(field) if field.trim.nonEmpty =>
          Some(
            com.sksamuel.elastic4s.ElasticApi
              .not(com.sksamuel.elastic4s.ElasticApi.existsQuery(field))
          )
        case Right(key)
            if app.softnetwork.elastic.sql.PainlessOperandForm.placeable(key.expression) =>
          Some(com.sksamuel.elastic4s.ElasticApi.scriptQuery(key.nullTest))
        case _ => None
      }

  /** TF-2c (D1, D3) -- `aggs`, the aggregations of `request`'s body once its root, scoped and
    * nested aggregations are assembled, with the NULL group of each level the statement keeps
    * (`SingleSearch.nullGroupOf`) that has a predicate ([[nullPredicate]]):
    *   - ONE root level: a keyed `filters` aggregation named `NullGroup.siblingOf(level)` beside
    *     it, holding the level's finished sub-tree;
    *   - several root levels: main's tree byte for byte, plus ONE root guard named
    *     `NullGroup.guardOf(first level)`, a keyed `filters` of the documents with a NULL key at
    *     any Keep root level, holding a copy of the chain with a NULL group beside each Keep level
    *     in each of its parent buckets, each level with its size, order and include / exclude;
    *   - a nested Keep level: its NULL group beside it inside `nested`, in every parent bucket.
    *
    * Sub-aggregations first, then the copy: the leaf metrics and the `having_filter` a level holds
    * are its NULL group's too, and a `bucket_selector` inside a keyed `filters` drops its bucket. A
    * `filters` aggregation, never a typed `missing` value (which would merge with `""` or 0) nor a
    * `filter` (a `bucket_selector` needs a multi-bucket parent). `aggs` itself when no level keeps
    * a NULL group.
    */
  def withNullGroups(
    aggs: Seq[AbstractAggregation],
    request: app.softnetwork.elastic.sql.query.SingleSearch
  )(implicit
    timestamp: Long,
    contextType: PainlessContextType,
    target: PainlessTarget
  ): Seq[AbstractAggregation] =
    if (aggs.isEmpty || request.buckets.isEmpty) aggs
    else {
      val predicates: Map[String, Query] = request.buckets.iterator
        .filter(b => request.nullGroupOf(b) == app.softnetwork.elastic.sql.query.NullGroup.Keep)
        .flatMap(b => nullPredicate(b, request).map(b.name -> _))
        .toMap
      if (predicates.isEmpty) aggs
      else {
        val rootLevels: Set[String] = request.buckets.filterNot(_.nested).map(_.name).toSet
        aggs.flatMap(withRootNullGroups(_, predicates, rootLevels))
      }
    }

  /** The key of the one bucket of a NULL group's `filters` aggregation. */
  private val NullGroupBucket: String = "null"

  private def levelOf(agg: AbstractAggregation): Option[String] = agg match {
    case terms: TermsAggregation             => Some(terms.name)
    case histogram: DateHistogramAggregation => Some(histogram.name)
    case _                                   => None
  }

  private def subaggsOf(agg: AbstractAggregation): Seq[AbstractAggregation] = agg match {
    case terms: TermsAggregation             => terms.subaggs
    case histogram: DateHistogramAggregation => histogram.subaggs
    case nested: NestedAggregation           => nested.subaggs
    case filter: FilterAggregation           => filter.subaggs
    case _                                   => Nil
  }

  private def withSubaggs(
    agg: AbstractAggregation,
    subaggs: Seq[AbstractAggregation]
  ): AbstractAggregation = agg match {
    case terms: TermsAggregation             => terms.copy(subaggs = subaggs)
    case histogram: DateHistogramAggregation => histogram.copy(subaggs = subaggs)
    case nested: NestedAggregation           => nested.copy(subaggs = subaggs)
    case filter: FilterAggregation           => filter.copy(subaggs = subaggs)
    case other                               => other
  }

  private def nullGroupAggregation(
    level: String,
    predicate: Query,
    subaggs: Seq[AbstractAggregation]
  ): KeyedFiltersAggregation =
    KeyedFiltersAggregation(
      app.softnetwork.elastic.sql.query.NullGroup.siblingOf(level),
      Seq(NullGroupBucket -> predicate),
      subaggs = subaggs
    )

  /** A NULL group beside every Keep level of `aggs`, in every parent bucket, its sub-tree first. */
  private def everywhere(
    aggs: Seq[AbstractAggregation],
    predicates: Map[String, Query]
  ): Seq[AbstractAggregation] =
    aggs.flatMap { agg =>
      val subaggs = subaggsOf(agg)
      val inner = if (subaggs.isEmpty) agg else withSubaggs(agg, everywhere(subaggs, predicates))
      levelOf(agg).flatMap(predicates.get) match {
        case Some(predicate) =>
          Seq(inner, nullGroupAggregation(agg.name, predicate, subaggsOf(inner)))
        case None => Seq(inner)
      }
    }

  /** `aggs` as they are, but inside a `nested` aggregation: there, [[everywhere]]. */
  private def insideNested(
    aggs: Seq[AbstractAggregation],
    predicates: Map[String, Query]
  ): Seq[AbstractAggregation] =
    aggs.map {
      case nested: NestedAggregation =>
        nested.copy(subaggs = everywhere(nested.subaggs, predicates))
      case agg =>
        val subaggs = subaggsOf(agg)
        if (subaggs.isEmpty) agg else withSubaggs(agg, insideNested(subaggs, predicates))
    }

  /** One root aggregation of the body with its NULL groups (D1). */
  private def withRootNullGroups(
    root: AbstractAggregation,
    predicates: Map[String, Query],
    rootLevels: Set[String]
  ): Seq[AbstractAggregation] = {
    // the root levels from `root` down: the level, then the first of its sub-aggregations that is one
    def chain(agg: AbstractAggregation): List[String] = levelOf(agg).filter(rootLevels) match {
      case Some(name) =>
        name :: subaggsOf(agg).iterator.map(chain).find(_.nonEmpty).getOrElse(Nil)
      case None => Nil
    }
    val levels = chain(root)
    val kept = levels.flatMap(predicates.get)
    val main = insideNested(Seq(root), predicates)
    if (kept.isEmpty) main
    else if (levels.size == 1)
      main :+ nullGroupAggregation(root.name, kept.head, subaggsOf(main.head))
    else
      main :+ KeyedFiltersAggregation(
        app.softnetwork.elastic.sql.query.NullGroup.guardOf(root.name),
        Seq(
          NullGroupBucket ->
          com.sksamuel.elastic4s.ElasticApi.boolQuery().should(kept).minimumShouldMatch(1)
        ),
        subaggs = everywhere(Seq(root), predicates)
      )
  }
}

/** TF-2c (D2) -- a scripted level's key: the Painless prologue its expression reads (the
  * declarations, `PainlessContext`) and the expression, rendered once.
  */
private[bridge] final case class LevelKeyScript(prologue: String, expression: String) {

  /** The level's key script, as a scripted level has always been sent. */
  def keyScript(implicit timestamp: Long, contextType: PainlessContextType): Script =
    now(Script(s"$prologue$expression").lang("painless"))

  /** TRUE on the documents whose key is NULL: the same prologue, the expression compared with null.
    * The expression is read as `def` first: Painless refuses to compare a primitive with null
    * ("Cannot cast from [boolean] to [java.lang.Object]", MEASURED on Elasticsearch 8.18.3), and a
    * key expression may render one.
    */
  def nullTest(implicit timestamp: Long, contextType: PainlessContextType): Script =
    now(Script(s"$prologue((def) ($expression)) == null").lang("painless").scriptType("source"))
}

private case class NodeAggregation(node: BucketNode, agg: Aggregation)
