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

import app.softnetwork.elastic.sql.`type`.{
  SQLBigInt,
  SQLDouble,
  SQLNumeric,
  SQLTemporal,
  SQLTypes,
  SQLVarchar
}
import app.softnetwork.elastic.sql.config.ElasticSqlConfig
import app.softnetwork.elastic.sql.function.aggregate.{COUNT, PercentileAgg}
import app.softnetwork.elastic.sql.function.geo.{Distance, Meters}
import app.softnetwork.elastic.sql.operator._
import app.softnetwork.elastic.sql.query._
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.NullNode
import com.sksamuel.elastic4s.ElasticApi
import com.sksamuel.elastic4s.ElasticApi._
import com.sksamuel.elastic4s.json.JacksonBuilder
import com.sksamuel.elastic4s.requests.script.Script
import com.sksamuel.elastic4s.requests.script.ScriptType.Source
import com.sksamuel.elastic4s.requests.searches.aggs.{
  AbstractAggregation,
  FilterAggregation,
  NestedAggregation,
  PercentilesAggregation,
  TermsAggregation
}
import com.sksamuel.elastic4s.requests.searches.queries.compound.BoolQuery
import com.sksamuel.elastic4s.requests.searches.queries.{InnerHit, Query}
import com.sksamuel.elastic4s.requests.searches.sort.{FieldSort, ScriptSort, ScriptSortType}
import com.sksamuel.elastic4s.requests.searches.{
  MultiSearchRequest,
  SearchBodyBuilderFn,
  SearchRequest
}

import scala.language.implicitConversions

package object bridge {

  lazy val sqlConfig: ElasticSqlConfig = ElasticSqlConfig()

  def now(script: Script)(implicit
    timestamp: Long,
    contextType: PainlessContextType = PainlessContextType.Query
  ): Script = {
    if (!script.script.contains("params.__now__")) {
      return script
    }
    // A transform's source query is a query too (story TF-3, DS-4): it binds the timestamp its
    // caller passes, the instant the transform is created at
    contextType match {
      case PainlessContextType.Query => script.param("__now__", timestamp)
      case _                         => script
    }
  }

  implicit def requestToNestedFilterAggregation(
    request: SingleSearch,
    innerHitsName: String
  )(implicit
    timestamp: Long,
    contextType: PainlessContextType = PainlessContextType.Query,
    target: PainlessTarget = PainlessTarget.Default
  ): Option[FilterAggregation] = {
    val having: Option[Query] =
      request.having.flatMap(_.criteria) match {
        case Some(f) =>
          f.nestedCriteria(innerHitsName) match {
            case Nil => None
            case cs =>
              val boolQuery = ElasticBoolQuery(group = true)
              cs.map(c => boolQuery.filter(c.asFilter(Option(boolQuery))))
              boolQuery.query(
                request.aggregates.flatMap(_.identifier.innerHitsName).toSet,
                Option(boolQuery)
              ) match {
                case q: BoolQuery
                    if q.filters.forall(p =>
                      p == matchAllQuery()
                    ) && q.must.isEmpty && q.should.isEmpty && q.not.isEmpty =>
                  None
                case other => Some(other)
              }
          }
        case _ =>
          None
      }
    val where: Option[Query] =
      request.where.flatMap(_.criteria) match {
        case Some(f) =>
          f.nestedCriteria(innerHitsName) match {
            case Nil => None
            case cs =>
              val boolQuery = ElasticBoolQuery(group = true)
              cs.map(c => boolQuery.filter(c.asFilter(Option(boolQuery))))
              boolQuery.query(
                request.aggregates.flatMap(_.identifier.innerHitsName).toSet,
                Option(boolQuery)
              ) match {
                case q: BoolQuery
                    if q.filters.forall(p =>
                      p == matchAllQuery()
                    ) && q.must.isEmpty && q.should.isEmpty && q.not.isEmpty =>
                  None
                case other => Some(other)
              }
          }
        case _ =>
          None
      }
    (having, where) match {
      case (Some(h), Some(w)) =>
        Some(
          filterAgg(
            s"filtered_$innerHitsName",
            boolQuery().filter(h, w)
          )
        )
      case (Some(h), None) =>
        Some(
          filterAgg(
            s"filtered_$innerHitsName",
            h
          )
        )
      case (None, Some(w)) =>
        Some(
          filterAgg(
            s"filtered_$innerHitsName",
            w
          )
        )
      case _ =>
        None
    }
  }

  implicit def requestToFilterAggregation(
    request: SingleSearch
  )(implicit
    timestamp: Long,
    contextType: PainlessContextType = PainlessContextType.Query,
    target: PainlessTarget = PainlessTarget.Default
  ): Option[FilterAggregation] =
    request.having.flatMap(_.criteria) match {
      case Some(f) =>
        val boolQuery = Option(ElasticBoolQuery(group = true))
        Some(
          filterAgg(
            "filtered_agg",
            f.asFilter(boolQuery)
              .query(request.aggregates.flatMap(_.identifier.innerHitsName).toSet, boolQuery)
          )
        )
      case _ =>
        None
    }

  /** @param aggregations
    *   the aggregations as EMITTED
    * @param references
    *   the same aggregations as a pipeline or a terms `order` READS them -- every one, a percentile
    *   merged into another's node bound to that node (see `coalescePercentileAggs`)
    */
  implicit def requestToRootAggregations(
    request: SingleSearch,
    aggregations: Seq[ElasticAggregation],
    references: Seq[ElasticAggregation]
  )(implicit
    timestamp: Long,
    contextType: PainlessContextType = PainlessContextType.Query,
    target: PainlessTarget = PainlessTarget.Default
  ): Seq[AbstractAggregation] = {
    val notNestedAggregations = aggregations.filterNot(_.nested)

    val notNestedBuckets = request.bucketTree.filterNot(_.bucket.nested)

    val rootAggregations = notNestedAggregations match {
      case Nil =>
        val buckets = ElasticAggregation.buildBuckets(
          notNestedBuckets,
          request.sorts,
          Seq.empty,
          Map.empty,
          request.having.flatMap(_.criteria),
          None,
          references,
          levelSize = GroupedRowOrder.levelSize(request),
          unmappedFields = request.unmappedKeyFields
        ) match {
          case Nil  => Seq.empty
          case aggs => aggs
        }
        buckets
      case aggs =>
        val notNestedReferences = references.filterNot(_.nested)

        // An `ORDER BY` reads its aggregation as a pipeline does: by `valuePath` -- a percentile by
        // key, on the node that carries it.
        val ordered = notNestedReferences.filter(_.direction.isDefined)

        val directions: Map[String, SortOrder] = ElasticAggregation.levelOrder(
          request,
          request.groupBy.map(_.buckets).getOrElse(Seq.empty).filterNot(_.nested),
          ordered
        )

        val aggregations = aggs.map(_.agg)

        val buckets = ElasticAggregation.buildBuckets(
          notNestedBuckets,
          request.sorts -- ordered.map(_.agg.name),
          aggs,
          directions,
          request.having.flatMap(_.criteria),
          None,
          notNestedReferences,
          levelSize = GroupedRowOrder.levelSize(request),
          unmappedFields = request.unmappedKeyFields
        ) match {
          // No buckets. A `HAVING` with no `GROUP BY` filters the ONE implicit whole-table group,
          // so the metric aggregations move inside a synthetic single-bucket `filters` aggregation
          // that the `having_filter` bucket_selector can hang from; without it the predicate was
          // silently discarded (see ElasticAggregation.wholeTableHavingAggregation). A calculation
          // over the aggregates needs the same parent, its `bucket_script` being refused at the top
          // level (issue #413, ElasticAggregation.wholeTableCalculationAggregation).
          case Nil =>
            ElasticAggregation
              .wholeTableHavingAggregation(request, aggs, notNestedReferences)
              .orElse(ElasticAggregation.wholeTableCalculationAggregation(request, aggs))
              .map(Seq(_))
              .getOrElse(aggs.map(_.agg))
          case aggs =>
            if (request.groupBy.isEmpty && request.windowFunctions.exists(_.isWindowing))
              notNestedAggregations.filter(_.bucketPath.isEmpty).map(_.agg) ++ aggs
            else
              aggs
        }
        buckets
    }
    rootAggregations
  }

  /** @param aggregations
    *   the aggregations as EMITTED
    * @param references
    *   the same aggregations as a pipeline or a terms `order` READS them (see
    *   [[requestToRootAggregations]])
    */
  implicit def requestToScopedAggregations(
    request: SingleSearch,
    aggregations: Seq[ElasticAggregation],
    references: Seq[ElasticAggregation]
  )(implicit
    timestamp: Long,
    contextType: PainlessContextType = PainlessContextType.Query,
    target: PainlessTarget = PainlessTarget.Default
  ): Seq[NestedAggregation] = {
    // Group nested aggregations by their nested path
    val nestedAggregations: Map[String, Seq[ElasticAggregation]] = aggregations
      .filter(_.nested)
      .groupBy(
        _.nestedElement
          .map(_.path)
          .getOrElse(
            throw new IllegalArgumentException("Nested aggregation must have a nested element")
          )
      )

    // Group nested buckets by their nested path
    val nestedGroupedBuckets =
      request.bucketTree
        .filter(_.bucket.nested)
        .map(tree =>
          tree.groupBy(
            _.bucket.nestedBucket.getOrElse(
              throw new IllegalArgumentException(
                "Nested bucket must have a nested element"
              )
            )
          )
        )

    // Having criteria or none
    val havingCriteria = request.having.flatMap(_.criteria)

    // Build nested aggregations
    val scopedAggregations = NestedElements
      .buildNestedTrees(
        nestedAggregations.values.flatMap(_.flatMap(_.nestedElement)).toSeq.distinct
      )
      .map { tree => // For each nested tree, build the nested aggregation
        def buildNestedAgg(n: NestedElement): NestedAggregation = {
          // Get the aggregations for this nested path
          val elasticAggregations = nestedAggregations.getOrElse(n.path, Seq.empty)

          // Get the buckets for this nested element
          val nestedBuckets =
            nestedGroupedBuckets.map(_.getOrElse(n.innerHitsName, Seq.empty))

          // An aggregation over a GROUP BY key of this element is emitted BESIDE the buckets only
          // when no bucket of this element is its own: one whose `bucketPath` names a node goes to
          // `buildBuckets`, which places it under that node by the very same test. Emitted beside,
          // it was one value over every group, which the response reader never looks for inside a
          // bucket: `MIN(i.qty) ... GROUP BY i.qty` answered NULL on every group.
          def emittedBesideTheBuckets(ea: ElasticAggregation): Boolean =
            nestedBuckets.flatten.exists(nb => nb.bucket.identifier.path == ea.sourceField) &&
            !nestedBuckets.flatten.exists(nb => nb.bucketPath == ea.bucketPath)

          val notRelatedAggregationsToBuckets =
            elasticAggregations.filterNot(emittedBesideTheBuckets)

          val relatedAggregationsToBuckets =
            elasticAggregations.filter(emittedBesideTheBuckets).map(_.agg)

          // Get the directions for this nested aggregation -- read by `valuePath`, as the root's
          val ordered = references
            .filter(_.nestedElement.exists(_.path == n.path))
            .filter(_.direction.isDefined)

          val directions: Map[String, SortOrder] = ElasticAggregation.levelOrder(
            request,
            request.groupBy
              .map(_.buckets)
              .getOrElse(Seq.empty)
              .filter(_.nestedBucket.contains(n.innerHitsName)),
            ordered
          )

          // Build filter aggregation for this nested aggregation
          val nestedFilteredAgg: Option[FilterAggregation] =
            requestToNestedFilterAggregation(request, n.innerHitsName)

          // Build buckets for this nested aggregation
          val buckets: Seq[AbstractAggregation] =
            ElasticAggregation.buildBuckets(
              nestedBuckets,
              request.sorts -- ordered.map(_.agg.name),
              notRelatedAggregationsToBuckets,
              directions,
              havingCriteria,
              Some(n),
              references,
              levelSize = GroupedRowOrder.levelSize(request),
              unmappedFields = request.unmappedKeyFields
            ) match {
              case Nil => notRelatedAggregationsToBuckets.map(_.agg)
              case aggs =>
                if (request.groupBy.isEmpty && request.windowFunctions.exists(_.isWindowing))
                  notRelatedAggregationsToBuckets.filter(_.bucketPath.isEmpty).map(_.agg) ++ aggs
                else
                  aggs
            }

          val children = n.children
          if (children.nonEmpty) {
            val innerAggs = children.map(buildNestedAgg)
            val combinedAgg = if (innerAggs.size == 1) {
              innerAggs.head
            } else {
              innerAggs.reduceLeft { (agg1, agg2) =>
                agg1.copy(subaggs = agg1.subaggs ++ Seq(agg2))
              }
            }
            val combinedBuckets =
              buckets match {
                case Nil => Seq(combinedAgg)
                case b if b.size == 1 =>
                  addNestedAggregationsToTermsAggregation(b.head, Seq(combinedAgg)) match {
                    case Some(updated) => Seq(updated)
                    case _             => b ++ Seq(combinedAgg)
                  }
                case _ => buckets ++ Seq(combinedAgg)
              }
            nestedAggregation(
              n.innerHitsName,
              n.path
            ) subaggs (nestedFilteredAgg match {
              case Some(filteredAgg) =>
                Seq(filteredAgg subaggs relatedAggregationsToBuckets ++ combinedBuckets)
              case _ => relatedAggregationsToBuckets ++ combinedBuckets
            })
          } else {
            nestedAggregation(
              n.innerHitsName,
              n.path
            ) subaggs (nestedFilteredAgg match {
              case Some(filteredAgg) =>
                Seq(filteredAgg subaggs relatedAggregationsToBuckets ++ buckets)
              case _ => relatedAggregationsToBuckets ++ buckets
            })
          }
        }
        buildNestedAgg(tree)
      }
    scopedAggregations
  }

  implicit def requestToNestedWithoutCriteriaQuery(request: SingleSearch): Option[Query] =
    NestedElements.buildNestedTrees(request.nestedElementsWithoutCriteria) match {
      case Nil => None
      case nestedTrees =>
        def nestedInner(n: NestedElement): InnerHit = {
          var inner = innerHits(n.innerHitsName)
          n.size match {
            case Some(s) =>
              inner = inner.from(0).size(s)
            case _ =>
          }
          if (n.sources.nonEmpty) {
            inner = inner.docValueFields(n.sources)
          }
          inner
        }

        def buildNestedQuery(n: NestedElement): Query = {
          val children = n.children
          if (children.nonEmpty) {
            val innerQueries = children.map(child => buildNestedQuery(child))
            val combinedQuery = if (innerQueries.size == 1) {
              innerQueries.head
            } else {
              must(innerQueries)
            }
            nestedQuery(
              n.path,
              combinedQuery
            ) /*.scoreMode(ScoreMode.None)*/
              .inner(
                nestedInner(n)
              )
              .copy(ignoreUnmapped = n.ignoreUnmapped)
          } else {
            nestedQuery(
              n.path,
              matchAllQuery()
            ) /*.scoreMode(ScoreMode.None)*/
              .inner(
                nestedInner(n)
              )
              .copy(ignoreUnmapped = n.ignoreUnmapped)
          }
        }

        if (nestedTrees.size == 1) {
          Some(buildNestedQuery(nestedTrees.head))
        } else {
          val innerQueries = nestedTrees.map(nested => buildNestedQuery(nested))
          Some(boolQuery().filter(innerQueries))
        }
    }

  private def addNestedAggregationsToTermsAggregation(
    agg: AbstractAggregation,
    nested: Seq[NestedAggregation]
  ): Option[TermsAggregation] = {
    agg match {
      case termsAgg: TermsAggregation =>
        termsAgg.subaggs.find(subAgg =>
          subAgg match {
            case _: TermsAggregation => true
            case _                   => false
          }
        ) match {
          case Some(t: TermsAggregation) =>
            val ret = addNestedAggregationsToTermsAggregation(t, nested)
            val updated =
              termsAgg.copy(subaggs = termsAgg.subaggs.filterNot(_ == t) ++ ret.toList)
            Some(updated)
          case _ => Some(termsAgg subaggs termsAgg.subaggs ++ nested)
        }
      case _ => None
    }
  }

  // `serializer` is the seam of issue #222: an ES-major-aware client module puts its own
  // SearchBodySerializer in implicit scope of this conversion; with none in scope the default
  // argument applies (the one-argument elastic4s builder, refusing a transform-bearing
  // extended_stats). Same defaulted-implicit pattern as `contextType`.
  //
  // `target` is the same seam for SCRIPTS: the Elasticsearch major the client module talks to
  // (`PainlessTarget`), which every conversion below hands to the `PainlessContext`s it creates.
  // With none in scope a script renders as for the majors from 7 on; the ES 6 client modules
  // give 6, whose query scripts compare a `date` doc value differently.
  implicit def requestToElasticSearchRequest(request: SingleSearch)(implicit
    timestamp: Long,
    contextType: PainlessContextType = PainlessContextType.Query,
    serializer: SearchBodySerializer = SearchBodySerializer.Default,
    target: PainlessTarget = PainlessTarget.Default
  ): ElasticSearchRequest =
    ElasticSearchRequest(
      request.sql,
      request.select.fields,
      request.select.except,
      request.sources,
      request.where.flatMap(_.criteria),
      request.limit.map(_.limit),
      request.limit.flatMap(_.offset.map(_.offset)).orElse(Some(0)),
      request,
      request.buckets,
      request.having.flatMap(_.criteria),
      request.orderBy.map(_.sorts).getOrElse(Seq.empty),
      serializer = serializer
    ).minScore(request.score)

  /** Merge percentile ElasticAggregations that share a value column / `cont` flag / partition into
    * the FIRST of them (the owner): set the owner's ES `percentiles` `percents` to the group's
    * sorted-distinct union and drop the delegates. `.percents` is called on the owner's existing
    * `PercentilesAggregation`, preserving its field/script. Mirrors
    * `SearchApi.toClientAggregations` (both call [[PercentileAgg.coalescePlan]] on the same
    * SELECT-ordered items, so they pick the same owner). Only percentiles sharing the same
    * partition merge, so a merged agg always distributes to one bucket.
    *
    * Returns the aggregations twice: as EMITTED (the delegates dropped), and as a
    * `bucket_selector`, a `bucket_script` or a terms `order` REFERENCES them -- every one, a
    * delegate bound to its owner's merged node, so it is read as `<owner>[<percent>]`
    * (`ElasticAggregation.valuePath`). 🔴 Only the response side used to redirect a merged
    * percentile to its owner; a pipeline or an order read the delegate by its own name, which named
    * no node: zero groups at HTTP 200, a lost terms `order` (story IDENT-1, MEASURED on
    * Elasticsearch 8.18.3). The emitted `bucket_script`s read their operands through the references
    * too, merged or not.
    */
  private def coalescePercentileAggs(
    aggs: Seq[ElasticAggregation]
  ): (Seq[ElasticAggregation], Seq[ElasticAggregation]) = {
    val items = aggs.collect {
      case ea if ea.aggType.isInstanceOf[PercentileAgg] =>
        ea.aggName -> ea.aggType.asInstanceOf[PercentileAgg]
    }
    val (emitted, references) =
      if (items.size < 2) (aggs, aggs)
      else {
        val plan = PercentileAgg.coalescePlan(items)
        val nodes: Map[String, AbstractAggregation] = aggs.collect {
          case ea if plan.isOwner(ea.aggName) =>
            ea.aggName ->
              ea.agg.asInstanceOf[PercentilesAggregation].percents(plan.mergedPercents(ea.aggName))
        }.toMap
        val references = aggs.map { ea =>
          plan.ownerOf.get(ea.aggName).flatMap(nodes.get).fold(ea)(node => ea.copy(agg = node))
        }
        (references.filterNot(ea => plan.isDelegate(ea.aggName)), references)
      }
    (emitted.map(ElasticAggregation.withOperandValuePaths(_, references)), references)
  }

  implicit def requestToSearchRequest(
    request: SingleSearch
  )(implicit
    timestamp: Long,
    contextType: PainlessContextType = PainlessContextType.Query,
    target: PainlessTarget = PainlessTarget.Default
  ): SearchRequest = {
    import request._

    val (emitted, references) = coalescePercentileAggs(
      request.sentAggregates.map(
        ElasticAggregation(
          _,
          request.having.flatMap(_.criteria),
          request.sorts,
          request.sqlAggregations
        )
      )
    )

    // a MIN / MAX of a number is sent with the count of its values beside it where the client
    // reads a metric's null as 0.0 (Elasticsearch 8): an emitted aggregation, never a reference
    val aggregations = ElasticAggregation.withValueCounts(emitted, request.sqlAggregations)

    val rootAggregations = requestToRootAggregations(request, aggregations, references)

    val scopedAggregations = requestToScopedAggregations(request, aggregations, references)

    // TF-2c (D3) -- once the root, scoped and nested aggregations are assembled, the NULL group of
    // each level the statement keeps: ONE post-pass at the seam every SingleSearch body passes
    val allAggregations = ElasticAggregation.withNullGroups(
      rootAggregations match {
        case Nil => scopedAggregations
        case r if r.size == 1 =>
          addNestedAggregationsToTermsAggregation(r.head, scopedAggregations) match {
            case Some(agg) =>
              Seq(agg)
            case _ => r ++ scopedAggregations
          }
        case _ => rootAggregations ++ scopedAggregations
      },
      request
    )

    val nestedWithoutCriteriaQuery: Option[Query] = requestToNestedWithoutCriteriaQuery(request)

    var _search: SearchRequest = search("") query {
      where.flatMap(_.criteria.map(_.asQuery())) match {
        case Some(c) =>
          val baseQuery = c
          nestedWithoutCriteriaQuery match {
            case Some(nc) => boolQuery().filter(baseQuery, nc)
            case _        => baseQuery
          }
        case _ =>
          nestedWithoutCriteriaQuery.getOrElse(matchAllQuery())
      }
    }

    if (!request.deleteByQuery && !request.updateByQuery) {
      // a computed-only row statement reads no `_source` key (#418): its rows hold its columns only
      _search =
        if (request.sourceless) _search fetchSource false
        else _search sourceFiltering (fields, excludes)
      // SCHEMA-7 (D5): a column whose value is not in `_source` (`constant_keyword`) is read from
      // its doc value, asked here for every page, leg and window base that renders through here
      if (request.indexedColumns.nonEmpty) _search = _search docValues request.indexedColumns
    }

    _search = if (allAggregations.nonEmpty) {
      _search aggregations {
        allAggregations
      }
    } else {
      _search
    }

    _search = scriptFields.filterNot(_.isAggregation) match {
      case Nil => _search
      case _ =>
        _search scriptfields scriptFields.map { field =>
          val context = PainlessContext(context = contextType, target = target)
          val script = field.painless(Some(context))
          scriptField(
            field.scriptName,
            now(
              Script(script = s"$context$script")
                .lang("painless")
                .scriptType("source")
                .params(field.identifier.functions.headOption match {
                  case Some(f: PainlessParams) => f.params
                  case _                       => Map.empty[String, Any]
                })
            )
          )
        }
    }

    _search = orderBy match {
      case Some(o) if aggregates.isEmpty && buckets.isEmpty =>
        _search sortBy o.sorts.map { sort =>
          if (sort.isScriptSort) {
            val context = PainlessContext(context = contextType, target = target)
            val painless = sort.field.painless(Some(context))
            val painlessScript = s"$context$painless"
            val script =
              sort.out match {
                case _: SQLTemporal if !painless.endsWith("toEpochMilli()") =>
                  val parts = painlessScript.split(";").toSeq
                  if (parts.size > 1) {
                    val lastPart = parts.last.trim.stripPrefix("return ")
                    if (lastPart.split(" ").toSeq.size == 1) {
                      val newLastPart =
                        s"""($lastPart != null) ? $lastPart.toInstant().toEpochMilli() : null"""
                      s"${parts.dropRight(1).mkString(";")}; return $newLastPart"
                    } else {
                      painlessScript
                    }
                  } else {
                    s"$painlessScript.toInstant().toEpochMilli()"
                  }
                case _ => painlessScript
              }
            val scriptSort =
              ScriptSort(
                script = now(
                  Script(script = script)
                    .lang("painless")
                    .scriptType(Source)
                ),
                scriptSortType = sort.field.out match {
                  case _: SQLTemporal | _: SQLNumeric => ScriptSortType.Number
                  case _                              => ScriptSortType.String
                }
              )
            sort.order match {
              case Some(Desc) => scriptSort.desc()
              case _          => scriptSort.asc()
            }
          } else {
            // `unmapped_type` from the resolved column type: an index of a pattern or list that
            // does not map the column sorts its documents as having no value instead of failing
            // its shards. `None` without a schema, so a schema-less request keeps its bytes.
            val baseSort = (sort.order match {
              case Some(Desc) => FieldSort(sort.field.aliasOrName).desc()
              case _          => FieldSort(sort.field.aliasOrName).asc()
            }).copy(unmappedType = sort.unmappedType)
            sort.nullOrdering match {
              case Some(NullsFirst) => baseSort.missing("_first")
              case Some(NullsLast)  => baseSort.missing("_last")
              case None             => baseSort
            }
          }
        }
      case _ => _search
    }

    if (allAggregations.nonEmpty && fields.isEmpty) {
      _search size 0 fetchSource false
    } else {
      limit match {
        case Some(l) => _search limit l.limit from l.offset.map(_.offset).getOrElse(0)
        case _       => _search
      }
    }
  }

  implicit def requestToMultiSearchRequest(
    request: MultiSearch
  )(implicit
    timestamp: Long,
    contextType: PainlessContextType = PainlessContextType.Query,
    target: PainlessTarget = PainlessTarget.Default
  ): MultiSearchRequest = {
    // Story 22.6 — a NAMED backstop, never a silent `UNION ALL`. Only `UNION ALL` is an
    // Elasticsearch `_msearch`; every other set operator needs the relational engine and is
    // refused at `SearchApi.resolveWithSchema` / `CoreDqlExtension` long before this conversion.
    // Reachable only through the public `singleSearch(ElasticQuery)`-style bypasses, where an
    // unresolved node must throw rather than render as its cheaper cousin.
    require(
      request.isUnionAllOnly,
      "A UNION / INTERSECT / EXCEPT set operation cannot be rendered as an Elasticsearch " +
      "_msearch; only UNION ALL can. This statement must be executed by the relational engine " +
      "(softclient4es-arrow-extensions)."
    )
    MultiSearchRequest(
      request.requests.map(implicitly[SearchRequest](_))
    )
  }

  /** True when the ES query DSL cannot address this operand by field NAME -- it is a computed
    * value, so the predicate has to run as a script.
    *
    * 🔴 Story BIDC-8 (review L-8). This condition was inline in `expressionToQuery` only, so `IN`
    * and `BETWEEN` over a function-wrapped operand fell through to `termsQuery` / `rangeQuery`
    * keyed on `identifier.name` -- which is the EMPTY STRING for a function wrapper. MEASURED on
    * live ES 8.18.3: `WHERE UPPER(status) IN ('A','B')` emitted `{"terms":{"":["A","B"]}}` and
    * `WHERE ABS(amount) BETWEEN 1 AND 100` emitted `{"range":{"":{...}}}`, both rejected with the
    * opaque `x_content_parse_exception: [bool] failed to parse field [filter]`. `Distance` is
    * excluded because the geo-distance query DOES address it natively.
    */
  private[bridge] def requiresScript(identifier: Identifier): Boolean =
    identifier.functions.nonEmpty && (identifier.functions.size > 1 || (identifier.functions.head match {
      case _: Distance => false
      case _           => true
    }))

  /** The same question asked of BOTH operands (issue #373).
    *
    * 🔴 `requiresScript` only ever inspected the LEFT identifier, so a comparison of one column
    * with another -- which the ES query DSL cannot express at all -- fell through to `rangeQuery`
    * keyed on the left field NAME, with the RIGHT column rendered as DATE MATH. MEASURED: `WHERE d
    * > DATE_TRUNC(ts, MONTH)` emitted `{"range":{"d":{"gt":"ts||/M"}}}` and Elasticsearch answered
    * `parse_exception: failed to parse date field [ts] with format
    * [strict_date_optional_time||epoch_millis]` -- it read the column NAME as a date literal. A
    * range can only compare a field with a CONSTANT; two fields need the script path, which renders
    * both sides and already emits a correct comparison.
    */
  private[bridge] def requiresScript(identifier: Identifier, maybeValue: Option[Token]): Boolean =
    requiresScript(identifier) || maybeValue.exists {
      case id: Identifier => id.name.trim.nonEmpty
      case _              => false
    }

  private[bridge] def scriptQueryOf(criteria: Criteria)(implicit
    timestamp: Long,
    contextType: PainlessContextType,
    target: PainlessTarget
  ): Query = {
    val context = PainlessContext(context = contextType, target = target)
    val script = criteria.painless(Some(context))
    scriptQuery(
      now(Script(script = s"$context$script").lang("painless").scriptType("source"))
    )
  }

  def applyNumericOp[A](n: NumericValue[_])(
    longOp: Long => A,
    doubleOp: Double => A
  ): A = n.toEither.fold(longOp, doubleOp)

  /** 🔴 The negation of a comparison on a column, as SQL reads it: TRUE only where the comparison
    * is FALSE, and a column with no value makes it NULL, so such a document is left out -- `n <> 0`
    * does not keep the rows whose `n` is NULL, as DuckDB 1.5.5 and every SQL engine answer. A
    * `must_not` alone matched every document the comparison did not, the ones missing the column
    * included, on every major and every field type. The column's `exists` stands beside it.
    *
    * ⚠️ Several `queries` are negated EACH (`must_not` of every one: NOT a AND NOT b). A condition
    * of two halves -- `NOT BETWEEN`, `NOT (a AND b)` -- is passed as ONE query, `must(a, b)`.
    */
  private[bridge] def negationOf(field: String, queries: Query*): Query =
    not(queries: _*).filter(existsQuery(field))

  /** [[negationOf]] over several columns: a negated MATCH over each of them. */
  private[bridge] def negationOnAll(fields: Seq[String], query: Query): Query =
    not(query).filter(fields.map(existsQuery))

  /** `column = value`: the ONE rendering of an equality with a literal, whichever its type. A
    * `term` on the column's own field, but over a text Elasticsearch analyzes, whose terms are
    * words: there the whole value is compared, as on a KEYWORD (`TextEquality`).
    */
  private[bridge] def equalTo(identifier: Identifier, value: Any): Query =
    equalToOneOf(identifier, Seq(value))(termQuery(identifier.name, value))

  /** [[equalTo]] for `column IN (values)`; `terms` is the query of a column that is not analyzed,
    * which makes no text of `values`.
    */
  private[bridge] def equalToOneOf(identifier: Identifier, values: => Seq[Any])(
    terms: => Query
  ): Query =
    TextEquality
      .query(identifier, values.map(v => String.valueOf(v)))
      .fold(terms)(json => rawQuery(json))

  implicit def expressionToQuery(expression: GenericExpression)(implicit
    timestamp: Long,
    contextType: PainlessContextType = PainlessContextType.Query,
    target: PainlessTarget = PainlessTarget.Default
  ): Query = {
    import expression._
    if (isAggregation)
      return matchAllQuery()
    if (requiresScript(identifier, maybeValue)) return scriptQueryOf(expression)
    // Geo distance special case
    identifier.functions.headOption match {
      case Some(d: Distance) =>
        operator match {
          case o: ComparisonOperator =>
            (value match {
              case l: LongValue =>
                Some(GeoDistance(l, Meters))
              case g: GeoDistance =>
                Some(g)
              case _ => None
            }) match {
              case Some(g) =>
                maybeNot match {
                  // `maybeNegated` is total (story BIDC-8, review M-6): a comparison with no
                  // negated spelling declines the geo shortcut and falls through to the generic
                  // path rather than dying with a `MatchError`.
                  case Some(_) if o.maybeNegated.isDefined =>
                    return geoDistanceToQuery(
                      DistanceCriteria(
                        d,
                        o.maybeNegated.get,
                        g
                      )
                    )
                  case _ =>
                    return geoDistanceToQuery(
                      DistanceCriteria(
                        d,
                        o,
                        g
                      )
                    )
                }
              case _ =>
            }
        }
      case _ =>
    }
    value match {
      case n: NumericValue[_] =>
        operator match {
          case GE =>
            maybeNot match {
              case Some(_) =>
                applyNumericOp(n)(
                  l => rangeQuery(identifier.name) lt l,
                  d => rangeQuery(identifier.name) lt d
                )
              case _ =>
                applyNumericOp(n)(
                  l => rangeQuery(identifier.name) gte l,
                  d => rangeQuery(identifier.name) gte d
                )
            }
          case GT =>
            maybeNot match {
              case Some(_) =>
                applyNumericOp(n)(
                  l => rangeQuery(identifier.name) lte l,
                  d => rangeQuery(identifier.name) lte d
                )
              case _ =>
                applyNumericOp(n)(
                  l => rangeQuery(identifier.name) gt l,
                  d => rangeQuery(identifier.name) gt d
                )
            }
          case LE =>
            maybeNot match {
              case Some(_) =>
                applyNumericOp(n)(
                  l => rangeQuery(identifier.name) gt l,
                  d => rangeQuery(identifier.name) gt d
                )
              case _ =>
                applyNumericOp(n)(
                  l => rangeQuery(identifier.name) lte l,
                  d => rangeQuery(identifier.name) lte d
                )
            }
          case LT =>
            maybeNot match {
              case Some(_) =>
                applyNumericOp(n)(
                  l => rangeQuery(identifier.name) gte l,
                  d => rangeQuery(identifier.name) gte d
                )
              case _ =>
                applyNumericOp(n)(
                  l => rangeQuery(identifier.name) lt l,
                  d => rangeQuery(identifier.name) lt d
                )
            }
          case EQ =>
            maybeNot match {
              case Some(_) =>
                applyNumericOp(n)(
                  l => negationOf(identifier.name, equalTo(identifier, l)),
                  d => negationOf(identifier.name, equalTo(identifier, d))
                )
              case _ =>
                applyNumericOp(n)(
                  l => equalTo(identifier, l),
                  d => equalTo(identifier, d)
                )
            }
          case NE | DIFF =>
            maybeNot match {
              case Some(_) =>
                applyNumericOp(n)(
                  l => equalTo(identifier, l),
                  d => equalTo(identifier, d)
                )
              case _ =>
                applyNumericOp(n)(
                  l => negationOf(identifier.name, equalTo(identifier, l)),
                  d => negationOf(identifier.name, equalTo(identifier, d))
                )
            }
          case _ => matchAllQuery()
        }
      case l: StringValue =>
        // R-54 -- a quoted number beside a whole-declared column is the whole number it rounds to,
        // half away from zero: the one comparison rule's reading (`queryText`), so Elasticsearch
        // compares what the type rule and every scripted rendering compare. A whole-number text,
        // and LIKE / RLIKE, keep the literal's own text.
        lazy val text: String = queryText(l).getOrElse(l.value)
        operator match {
          case LIKE =>
            maybeNot match {
              case Some(_) =>
                negationOf(identifier.name, regexQuery(identifier.name, toRegex(l.value)))
              case _ =>
                regexQuery(identifier.name, toRegex(l.value))
            }
          case RLIKE =>
            maybeNot match {
              case Some(_) =>
                negationOf(identifier.name, regexQuery(identifier.name, l.value))
              case _ =>
                regexQuery(identifier.name, l.value)
            }
          case GE =>
            maybeNot match {
              case Some(_) =>
                rangeQuery(identifier.name) lt text
              case _ =>
                rangeQuery(identifier.name) gte text
            }
          case GT =>
            maybeNot match {
              case Some(_) =>
                rangeQuery(identifier.name) lte text
              case _ =>
                rangeQuery(identifier.name) gt text
            }
          case LE =>
            maybeNot match {
              case Some(_) =>
                rangeQuery(identifier.name) gt text
              case _ =>
                rangeQuery(identifier.name) lte text
            }
          case LT =>
            maybeNot match {
              case Some(_) =>
                rangeQuery(identifier.name) gte text
              case _ =>
                rangeQuery(identifier.name) lt text
            }
          case EQ =>
            maybeNot match {
              case Some(_) =>
                negationOf(identifier.name, equalTo(identifier, text))
              case _ =>
                equalTo(identifier, text)
            }
          case NE | DIFF =>
            maybeNot match {
              case Some(_) =>
                equalTo(identifier, text)
              case _ =>
                negationOf(identifier.name, equalTo(identifier, text))
            }
          case _ => matchAllQuery()
        }
      case b: BooleanValue =>
        operator match {
          case EQ =>
            maybeNot match {
              case Some(_) =>
                negationOf(identifier.name, equalTo(identifier, b.value))
              case _ =>
                equalTo(identifier, b.value)
            }
          case NE | DIFF =>
            maybeNot match {
              case Some(_) =>
                equalTo(identifier, b.value)
              case _ =>
                negationOf(identifier.name, equalTo(identifier, b.value))
            }
          case _ => matchAllQuery()
        }
      case i: Identifier =>
        operator match {
          case op: ComparisonOperator =>
            i.script match {
              case Some(script) =>
                // `maybeNegated` is total (story BIDC-8, review M-6). A comparison the range
                // query cannot express -- one with no negated spelling, or any operator outside
                // the six below -- runs as a script instead of reaching a `MatchError`.
                val o = if (maybeNot.isDefined) op.maybeNegated.getOrElse(op) else op
                o match {
                  case GT => rangeQuery(identifier.name) gt script
                  case GE => rangeQuery(identifier.name) gte script
                  case LT => rangeQuery(identifier.name) lt script
                  case LE => rangeQuery(identifier.name) lte script
                  case EQ => rangeQuery(identifier.name) gte script lte script
                  case NE | DIFF =>
                    negationOf(identifier.name, rangeQuery(identifier.name) gte script lte script)
                  case _ => scriptQueryOf(expression)
                }
              case _ =>
                val context = PainlessContext(context = contextType, target = target)
                val script = painless(Some(context))
                scriptQuery(
                  now(
                    Script(script = s"$context$script")
                      .lang("painless")
                      .scriptType("source")
                  )
                )
            }
          case _ =>
            val context = PainlessContext(context = contextType, target = target)
            val script = painless(Some(context))
            scriptQuery(
              now(
                Script(script = s"$context$script")
                  .lang("painless")
                  .scriptType("source")
              )
            )
        }
      case _ => matchAllQuery()
    }
  }

  /** The null test `test` (`x IS [NOT] NULL`, `ISNULL(x)`, `ISNOTNULL(x)`): the column of its
    * operand answers, by an `exists` on its field, unless only the operand's own script says where
    * it is NULL (`Identifier.nullOnlyInScript`).
    */
  private def nullTestQuery(test: Expression, forNull: Boolean)(implicit
    timestamp: Long,
    contextType: PainlessContextType,
    target: PainlessTarget
  ): Query =
    if (test.identifier.nullOnlyInScript) scriptQueryOf(test)
    else if (forNull) not(existsQuery(test.identifier.name))
    else existsQuery(test.identifier.name)

  implicit def isNullToQuery(
    isNull: IsNullExpr
  )(implicit
    timestamp: Long,
    contextType: PainlessContextType = PainlessContextType.Query,
    target: PainlessTarget = PainlessTarget.Default
  ): Query = nullTestQuery(isNull, forNull = true)

  implicit def isNotNullToQuery(
    isNotNull: IsNotNullExpr
  )(implicit
    timestamp: Long,
    contextType: PainlessContextType = PainlessContextType.Query,
    target: PainlessTarget = PainlessTarget.Default
  ): Query = nullTestQuery(isNotNull, forNull = false)

  implicit def isNullCriteriaToQuery(
    isNull: IsNullCriteria
  )(implicit
    timestamp: Long,
    contextType: PainlessContextType = PainlessContextType.Query,
    target: PainlessTarget = PainlessTarget.Default
  ): Query = nullTestQuery(isNull, forNull = true)

  implicit def isNotNullCriteriaToQuery(
    isNotNull: IsNotNullCriteria
  )(implicit
    timestamp: Long,
    contextType: PainlessContextType = PainlessContextType.Query,
    target: PainlessTarget = PainlessTarget.Default
  ): Query = nullTestQuery(isNotNull, forNull = false)

  implicit def inToQuery[R, T <: Value[R]](in: InExpr[R, T])(implicit
    timestamp: Long,
    contextType: PainlessContextType = PainlessContextType.Query,
    target: PainlessTarget = PainlessTarget.Default
  ): Query = {
    if (requiresScript(in.identifier)) return scriptQueryOf(in)
    import in._
    // R-54 -- each quoted number beside a whole-declared column as the whole number it rounds to
    val _values: Seq[Any] = queryValues
    val t = equalToOneOf(identifier, _values) {
      _values.headOption match {
        case Some(_: Double) =>
          termsQuery(identifier.name, _values.asInstanceOf[Seq[Double]])
        case Some(_: Integer) =>
          termsQuery(identifier.name, _values.asInstanceOf[Seq[Integer]])
        case Some(_: Long) =>
          termsQuery(identifier.name, _values.asInstanceOf[Seq[Long]])
        case _ => termsQuery(identifier.name, _values.map(_.toString))
      }
    }
    maybeNot match {
      case Some(_) => negationOf(identifier.name, t)
      case _       => t
    }
  }

  implicit def betweenToQuery(
    between: BetweenExpr
  )(implicit
    timestamp: Long,
    contextType: PainlessContextType = PainlessContextType.Query,
    target: PainlessTarget = PainlessTarget.Default
  ): Query = {
    import between._
    // ⚠️ NOT the two-operand form: `BetweenExpr.maybeValue` is always a `FromTo`, never an
    // `Identifier`, so passing it here would be dead code. `d BETWEEN ts AND ts` therefore still
    // fails -- LOUDLY, at query-build time (`Unsupported out type for range query: ANY`) -- and
    // is recorded as a residual rather than silently half-fixed.
    if (requiresScript(identifier)) return scriptQueryOf(between)
    // Geo distance special case
    identifier.functions.headOption match {
      case Some(d: Distance) =>
        fromTo match {
          case ft: GeoDistanceFromTo =>
            val fq =
              geoDistanceToQuery(
                DistanceCriteria(
                  d,
                  GE,
                  ft.from
                )
              )
            val tq =
              geoDistanceToQuery(
                DistanceCriteria(
                  d,
                  LE,
                  ft.to
                )
              )
            maybeNot match {
              case Some(_) => return not(must(fq, tq))
              case _       => return must(fq, tq)
            }
          case _ =>
        }
      case _ =>
    }
    val r =
      fromTo.out match {
        case _: SQLDouble =>
          rangeQuery(identifier.name) gte fromTo.from.value.asInstanceOf[Double] lte fromTo.to.value
            .asInstanceOf[Double]
        case _: SQLBigInt =>
          rangeQuery(identifier.name) gte fromTo.from.value.asInstanceOf[Long] lte fromTo.to.value
            .asInstanceOf[Long]
        case _: SQLVarchar =>
          // R-54 -- a quoted bound beside a whole-declared column as the whole number it rounds to
          rangeQuery(identifier.name) gte boundQueryText(fromTo.from)
            .getOrElse(String.valueOf(fromTo.from.value)) lte boundQueryText(fromTo.to)
            .getOrElse(String.valueOf(fromTo.to.value))
        case _: SQLTemporal =>
          fromTo match {
            case ft: IdentifierFromTo =>
              (ft.from.script, ft.to.script) match {
                case (Some(from), Some(to)) =>
                  rangeQuery(identifier.name) gte from lte to
                case (Some(from), None) =>
                  val fq = rangeQuery(identifier.name) gte from
                  val tq = GenericExpression(identifier, LE, ft.to, None)
                  maybeNot match {
                    case Some(_) => return negationOf(identifier.name, must(fq, tq))
                    case _       => return must(fq, tq)
                  }
                case (None, Some(to)) =>
                  val fq = GenericExpression(identifier, GE, ft.from, None)
                  val tq = rangeQuery(identifier.name) lte to
                  maybeNot match {
                    case Some(_) => return negationOf(identifier.name, must(fq, tq))
                    case _       => return must(fq, tq)
                  }
                case _ =>
                  val fq = GenericExpression(identifier, GE, ft.from, None)
                  val tq = GenericExpression(identifier, LE, ft.to, None)
                  maybeNot match {
                    case Some(_) => return negationOf(identifier.name, must(fq, tq))
                    case _       => return must(fq, tq)
                  }
              }
            case other =>
              throw new IllegalArgumentException(s"Unsupported type for range query: $other")
          }
        case _ =>
          throw new IllegalArgumentException(s"Unsupported out type for range query: ${fromTo.out}")
      }
    maybeNot match {
      case Some(_) => negationOf(identifier.name, r)
      case _       => r
    }
  }

  implicit def geoDistanceToQuery(
    distanceCriteria: DistanceCriteria
  ): Query = {
    import distanceCriteria._
    operator match {
      case LE | LT if distance.oneIdentifier =>
        val identifier = distance.identifiers.head
        val point = distance.points.head
        // `ignore_unmapped` only for a column the schema resolved as a GEO_POINT: an index of a
        // pattern or list that does not map it then matches nothing instead of failing its shards.
        (geoDistanceQuery(
          identifier.name,
          point.lat.value,
          point.lon.value
        ) distance geoDistance.geoDistance).copy(ignoreUnmapped =
          if (identifier.declaredType == SQLTypes.GeoPoint && !identifier.nested) Some(true)
          else None
        )
      case _ =>
        scriptQuery(
          Script(
            script = distanceCriteria.painless(None),
            lang = Some("painless"),
            scriptType = Source,
            params = distance.params
          )
        )
    }
  }

  implicit def matchToQuery(
    matchExpression: MatchCriteria
  ): Query = {
    import matchExpression._
    matchQuery(identifier.name, value.value)
  }

  implicit def criteriaToElasticCriteria(
    criteria: Criteria
  ): ElasticCriteria = {
    ElasticCriteria(
      criteria
    )
  }

  implicit def queryToJson(
    query: Query
  ): JsonNode = {
    // Query-only body (no aggregations): audited exempt from the SearchBodySerializer seam
    // (issue #222) -- there is no extended_stats here for a serializer to render or refuse.
    JacksonBuilder.toNode(
      SearchBodyBuilderFn(
        ElasticApi.search("") query {
          query
        }
      ).value
    ) match {
      case Left(node: JsonNode) =>
        if (node.has("query")) {
          node.get("query")
        } else {
          node
        }
      case Right(_) => NullNode.instance
    }
  }

  implicit def criteriaToQuery(criteria: Criteria)(implicit
    timestamp: Long,
    contextType: PainlessContextType = PainlessContextType.Query,
    target: PainlessTarget = PainlessTarget.Default
  ): Query = {
    ElasticCriteria(criteria).asQuery()
  }

  implicit def criteriaToNode(criteria: Criteria)(implicit
    timestamp: Long,
    contextType: PainlessContextType = PainlessContextType.Query,
    target: PainlessTarget = PainlessTarget.Default
  ): JsonNode = {
    queryToJson(criteriaToQuery(criteria))
  }

  /** The source query of a transform: the `query` node `criteria` renders as the statement's own
    * query, for the major `target` (story TF-3, DS-1).
    *
    * 🔴 The ONE producer of a transform's source query (#292): the 7 / 8 / 9 clients deploy through
    * it (`createTransform`) and answer it (`TransformApi.transformSourceQuery`), so the bytes a
    * caller checks are the bytes deployed. A source query filters the documents of the source
    * index, as a search does, so it renders in the QUERY context: the Transform context it had read
    * the destination's names and dropped every conversion of the query -- `WHERE YEAR(dt) = 2024`
    * compared the raw date with 2024 and the view stored no row.
    *
    * A clock binds `timestamp` (`now`), as a search binds its request time: a transform built from
    * it compares with the instant it was created at (DS-4).
    */
  def transformSourceNode(criteria: Criteria)(implicit
    timestamp: Long,
    target: PainlessTarget
  ): JsonNode =
    criteriaToNode(criteria)(timestamp, PainlessContextType.Query, target)

  implicit def filterToQuery(
    filter: ElasticFilter
  ): ElasticBridge = {
    ElasticBridge(filter)
  }

  // The second serialisation door (issue #222): each aggregation's own single-aggregation body is
  // rendered through the same injected SearchBodySerializer as ElasticSearchRequest.query.
  implicit def sqlQueryToAggregations(
    query: SelectStatement
  )(implicit
    timestamp: Long,
    contextType: PainlessContextType = PainlessContextType.Query,
    serializer: SearchBodySerializer = SearchBodySerializer.Default,
    target: PainlessTarget = PainlessTarget.Default
  ): Seq[ElasticAggregation] = {
    import query._
    statement
      .map {
        case l: SingleSearch =>
          val filteredAgg: Option[FilterAggregation] = requestToFilterAggregation(l)
          l.aggregates
            .map(ElasticAggregation(_, l.having.flatMap(_.criteria), l.sorts, l.sqlAggregations))
            .map(aggregation => {
              val queryFiltered =
                l.where
                  .flatMap(_.criteria.map(ElasticCriteria(_).asQuery()))
                  .getOrElse(matchAllQuery())

              val body: SearchRequest =
                aggregation.aggType match {
                  case COUNT if aggregation.sourceField.equalsIgnoreCase("_id") =>
                    ElasticApi.search("") query {
                      queryFiltered
                    }
                  case _ =>
                    ElasticApi.search("") query {
                      queryFiltered
                    } aggregations {
                      val filtered =
                        filteredAgg match {
                          case Some(filtered) => filtered.subAggregations(aggregation.agg)
                          case _              => aggregation.agg
                        }
                      aggregation.nestedAgg match {
                        case Some(nested) => nested.subAggregations(filtered)
                        case _            => filtered
                      }
                    } size 0
                }

              aggregation.copy(
                sources = l.sources,
                query = Some(
                  BucketScriptParams.bind(
                    serializer.serialize(body).replace("\"version\":true,", ""), /*FIXME*/
                    body
                  )
                )
              )
            })

        case _ => Seq.empty

      }
      .getOrElse(Seq.empty)
  }
}
