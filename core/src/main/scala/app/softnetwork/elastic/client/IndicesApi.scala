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

import akka.actor.ActorSystem
import akka.stream.scaladsl.{Sink, Source}
import app.softnetwork.elastic.client.bulk.{BulkAction, BulkCallbacks, BulkOptions, BulkResult}
import app.softnetwork.elastic.client.result._
import app.softnetwork.elastic.schema.Index
import app.softnetwork.elastic.sql.PainlessContextType
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.{
  Delete,
  FileFormat,
  From,
  Insert,
  OnConflict,
  SingleSearch,
  Table,
  Unknown,
  Update,
  Where
}
import app.softnetwork.elastic.sql.schema.{
  mergedSchema,
  CompositeKey,
  GenericProcessor,
  IngestPipeline,
  Schema,
  SchemaCacheTtl,
  TableAlias
}
import app.softnetwork.elastic.sql.serialization._
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.{ArrayNode, ObjectNode}
import org.apache.hadoop.conf.Configuration

import java.util.concurrent.ConcurrentHashMap

import scala.collection.immutable.ListSet
import scala.concurrent.{ExecutionContext, Future}
import scala.jdk.CollectionConverters._

/** Index management API.
  *
  * This implementation provides:
  *   - Robust error handling with [[ElasticResult]]
  *   - Detailed logging for debugging
  *   - Parameter validation
  *   - Automatic retry for transient errors
  */
trait IndicesApi extends ElasticClientHelpers with SchemaCacheTtlApi {
  _: RefreshApi with PipelineApi with BulkApi with ScrollApi with VersionApi with TemplateApi =>

  private val schemaCache = new ConcurrentHashMap[String, CachedSchema]()

  /** Above this many entries a cache miss also purges the expired ones. Keyed by index name, this
    * map was unbounded while it was cold; since #306 every executed query writes to it, and a
    * deployment that mints dated indices (`logs-2025.03`) would otherwise grow without bound. Same
    * threshold and same precedent as #238's `shardCountCache` and #276's `schemaMisses`.
    */
  private val schemaCachePurgeThreshold = 256

  /** The resolved TTL for `index`: what the index itself declares in its mapping metadata (`ALTER
    * TABLE … SET SCHEMA CACHE TTL`), else the client default.
    *
    * Read off the cache ENTRY, which was stamped when the schema was fetched — answering costs no
    * round trip, so `ScrollApi` may call it per extraction. An index whose schema is not cached
    * (yet, or any more) resolves to the default; it will be re-resolved the moment its schema is.
    *
    * 🔴 Self-referential, and bounded because of it: change an index's TTL and another client
    * notices only when ITS current entry expires, i.e. after at most one OLD period. Shortening a
    * TTL therefore takes effect one old period later, never sooner.
    */
  override protected def schemaCacheTtlMsFor(index: String): Long =
    schemaCache.get(index) match {
      case null  => schemaCacheTtlMs
      case entry => entry.ttlMs
    }

  /** The TTL an index declares, or the default — and a WARN, once per fetch, for a declared value
    * that is not a duration (the DDL sugar validates it, but `SET MAPPING` and a hand-written
    * `_meta` do not).
    */
  private def resolveTtlMs(index: String, schema: Schema): Long =
    SchemaCacheTtl.of(schema) match {
      case Some(Right(ms))    => ms
      case Some(Left(reason)) =>
        // Called from inside `schemaCache.compute`, so this log holds a bin lock — deliberately
        // acceptable here: the blocking `GET <index>` that produced this schema runs there too
        // (see `loadSchema`), so the lock is already held across far more than a log line.
        logger.warn(
          s"⚠️ Index '$index' declares an invalid ${SchemaCacheTtl.MetadataPath}: $reason — using the default TTL"
        )
        schemaCacheTtlMs
      case None => schemaCacheTtlMs
    }

  /** Alias -> the CONCRETE index its cached schema was resolved from (issue #276). Without it an
    * `ALTER TABLE <index>` would leave a stale mapping -- and therefore a stale date `format` --
    * reachable through the alias for the rest of the TTL (review R4-21).
    */
  private val schemaAliasTargets = new ConcurrentHashMap[String, String]()

  // ========================================================================
  // PUBLIC METHODS
  // ========================================================================

  /** Default settings for indices. This is used when creating an index without providing specific
    * settings. It includes ngram tokenizer and analyzer, as well as some default limits.
    */
  val defaultSettings: String =
    """
      |{
      |  "index": {
      |    "max_ngram_diff": "20",
      |    "mapping" : {
      |      "total_fields" : {
      |        "limit" : "2000"
      |      }
      |    },
      |    "analysis": {
      |      "analyzer": {
      |        "ngram_analyzer": {
      |          "tokenizer": "ngram_tokenizer",
      |          "filter": [
      |            "lowercase",
      |            "asciifolding"
      |          ]
      |        },
      |        "search_analyzer": {
      |          "type": "custom",
      |          "tokenizer": "standard",
      |          "filter": [
      |            "lowercase",
      |            "asciifolding"
      |          ]
      |        }
      |      },
      |      "tokenizer": {
      |        "ngram_tokenizer": {
      |          "type": "ngram",
      |          "min_gram": 1,
      |          "max_gram": 20,
      |          "token_chars": [
      |            "letter",
      |            "digit"
      |          ]
      |        }
      |      }
      |    }
      |  }
      |}
    """.stripMargin

  /** Create an index with the provided name and settings.
    * @param index
    *   - the name of the index to create
    * @param settings
    *   - the settings to apply to the index (default is defaultSettings)
    * @param mappings
    *   - optional mappings to apply to the index
    * @param aliases
    *   - optional aliases to apply to the index
    * @return
    *   true if the index was created successfully, false otherwise
    */
  def createIndex(
    index: String,
    settings: String = defaultSettings,
    mappings: Option[String] = None,
    aliases: Seq[TableAlias] = Nil
  ): ElasticResult[Boolean] = {
    validateIndexName(index) match {
      case Some(error) =>
        return ElasticFailure(
          error.copy(
            operation = Some("createIndex"),
            statusCode = Some(400),
            index = Some(index),
            message = s"Invalid index: ${error.message}"
          )
        )
      case None => // OK
    }

    validateJsonSettings(settings) match {
      case Some(error) =>
        return ElasticFailure(
          error.copy(
            operation = Some("createIndex"),
            statusCode = Some(400),
            message = s"Invalid settings: ${error.message}"
          )
        )
      case None => // OK
    }

    mappings.map(validateJsonMappings) match {
      case Some(Some(error)) =>
        return ElasticFailure(
          error.copy(
            operation = Some("createIndex"),
            statusCode = Some(400),
            message = s"Invalid mappings: ${error.message}"
          )
        )
      case _ => // OK
    }

    aliases.flatMap(alias => validateAliasName(alias.alias)) match {
      case error :: _ =>
        return ElasticFailure(
          error.copy(
            operation = Some("createIndex"),
            statusCode = Some(400),
            message = s"Invalid alias: ${error.message}"
          )
        )
      case Nil => // OK
    }

    logger.info(s"Creating index '$index' with settings: $settings")

    // Get Elasticsearch version
    val elasticVersion = {
      this.version match {
        case ElasticSuccess(v) => v
        case ElasticFailure(error) =>
          logger.error(s"❌ Failed to retrieve Elasticsearch version: ${error.message}")
          return ElasticFailure(error)
      }
    }

    val updatedMappings =
      mappings.map(mapping => MappingConverter.convert(mapping, elasticVersion))

    executeCreateIndex(index, settings, updatedMappings, aliases) match {
      case success @ ElasticSuccess(true) =>
        indexCreated(index)
        logger.info(s"✅ Index '$index' created successfully")
        success
      case success @ ElasticSuccess(_) =>
        logger.info(s"✅ Index '$index' not created")
        success
      case failure @ ElasticFailure(error) =>
        logger.error(s"❌ Failed to create index '$index': ${error.message}")
        failure
    }
  }

  /** What a client remembers that an index named `index`, now created ([[createIndex]],
    * [[cloneIndex]]), makes stale.
    */
  private def indexCreated(index: String): Unit = {
    // #238 — a shard count cached for an expression this index is the stem of (a name probed
    // before it existed, `orders*` before the load) must not survive the creation
    invalidateShardCounts(Some(index))
    // ...nor a pattern's merged schema that did not read this index yet
    invalidatePatternsOf(index)
    // ...nor a 404 remembered before it existed, for it or for a pattern it now matches
    withSchemaMisses(_.forgetSchemaMissesOf(index))
  }

  /** Clones the index `source` as a new index `target` (Elasticsearch 7.4,
    * [[ElasticsearchVersion.supportsClone]]): its segments are linked, no document is copied.
    * `source` must be write-blocked.
    *
    * @param body
    *   the settings that differ from the source's, and the aliases
    * @return
    *   whether the primary shards of `target` are active: until they are, they are read from
    *   `source`, which must not be deleted
    */
  private[client] def cloneIndex(
    source: String,
    target: String,
    body: String
  ): ElasticResult[Boolean] =
    validateIndexName(target) match {
      case Some(error) =>
        ElasticFailure(
          error.copy(
            operation = Some("cloneIndex"),
            statusCode = Some(400),
            index = Some(target),
            message = s"Invalid index: ${error.message}"
          )
        )
      case None =>
        logger.info(s"Cloning index '$source' to '$target' with: $body")
        val cloned = executeCloneIndex(source, target, body)
        // the target may exist whatever was answered
        indexCreated(target)
        cloned match {
          case ElasticSuccess(active) =>
            logger.info(s"✅ Index '$source' cloned to '$target' (shards active: $active)")
          case ElasticFailure(error) =>
            logger.error(s"❌ Failed to clone index '$source' to '$target': ${error.message}")
        }
        cloned
    }

  /** Load the schema for the provided index, with caching.
    * @param index
    *   - the name of the index to load the schema for
    * @return
    *   the schema if the index exists, an error otherwise
    */
  def loadSchema(index: String): ElasticResult[Schema] = {
    // An index PATTERN or a comma list is resolved by `loadPatternSchema`, the ONE function for that
    // cache key (#292). Through the single-index path below, a cold cache refused it (it is not a
    // concrete index name) while a warm one answered the entry `loadPatternSchema` had written: the
    // same call answered or failed depending on which statement ran before it.
    if (IndicesApi.isPattern(index)) return loadPatternSchema(index)
    val now = System.currentTimeMillis()
    // `compute`, not get/fetch/put: the plain form let N concurrent statements over one index each
    // issue their own `GET <index>` and parse the whole mapping on a cold cache or at TTL expiry.
    // Before issue #306 almost nothing triggered that — the lookup happened only for a statement
    // with a temporal WHERE literal — and #306 makes EVERY statement trigger it, which turns a
    // rare stampede into the common path. Same fix and same precedent as #238's `shardCountCache`
    // (`ScrollApi`): the map is a ConcurrentHashMap, so `compute` serialises the miss per KEY and
    // the losers of the race read the winner's value instead of re-fetching.
    //
    // Only a SUCCESS is cached, exactly as before, so a failure is retried on the next statement
    // rather than being remembered here (the 404 negative cache lives in `SearchApi`).
    var result: ElasticResult[Schema] = null
    var fetched = false
    schemaCache.compute(
      index,
      (_, existing) =>
        existing match {
          // SCHEMA-7 (D7): an entry typed from `_field_caps` types a query, never DDL -- a miss here,
          // which keeps it when the mapping cannot be read. SCHEMA-17 (A-161): so does the merge of
          // an alias or a data stream over several indices (`members`), so DDL through it keeps
          // main's 404
          case entry: CachedSchema
              if !entry.isExpired(now) && !IndicesApi.fromFieldCaps(entry) &&
                entry.members.size <= 1 =>
            logger.debug(s"📦 Schema cache hit for '$index'")
            result = ElasticSuccess(entry.schema)
            entry
          case _ =>
            fetched = true
            fetchSchemaFromES(index) match {
              case success @ ElasticSuccess(schema) =>
                result = success
                CachedSchema(schema, now, resolveTtlMs(index, schema))
              case failure =>
                result = failure
                existing // null when absent -> the entry stays absent
            }
        }
    )
    if (fetched && schemaCache.size() > schemaCachePurgeThreshold) purgeExpiredSchemas(now)
    result
  }

  /** The schema an index PATTERN or a comma list answers with (`FROM logs-*`, `FROM a,b`): the
    * columns of every index it matches, merged field by field (`schema.mergedSchema`), so a
    * statement over a pattern is typed as one over a single index is. A field the indices map with
    * two number types takes the wider one; any other field they map differently is left untyped:
    * nothing is refused on it, and Elasticsearch answers for it.
    *
    * ONE mapping read per pattern -- `GET <pattern>` answers every matched index at once -- through
    * the SAME cache as [[loadSchema]], keyed by the pattern, so a hit costs no round trip. A
    * pattern that matches no index answers a `404` failure: no schema is attached, and `SearchApi`
    * remembers the miss for its TTL as it does an unknown index's.
    *
    * ⚠️ A merged schema carries the columns and nothing else -- no settings, no pipeline, no
    * primary key: it types a QUERY, never a DDL statement. An elasticsql DDL statement that
    * creates, alters or drops an index the pattern matches drops the entry, as it refreshes the
    * single index's ([[invalidatePatternsOf]]): the next statement reads the members again.
    */
  private[client] def loadPatternSchema(pattern: String): ElasticResult[Schema] = {
    val now = System.currentTimeMillis()
    var result: ElasticResult[Schema] = null
    var fetched = false
    schemaCache.compute(
      pattern,
      (_, existing) =>
        existing match {
          case entry: CachedSchema if !entry.isExpired(now) && !IndicesApi.fromFieldCaps(entry) =>
            logger.debug(s"📦 Schema cache hit for '$pattern'")
            result = ElasticSuccess(entry.schema)
            entry
          case _ =>
            fetched = true
            fetchPatternSchema(pattern) match {
              case success @ ElasticSuccess(schema) =>
                result = success
                CachedSchema(schema, now, schemaCacheTtlMs)
              case failure =>
                result = failure
                existing
            }
        }
    )
    if (fetched && schemaCache.size() > schemaCachePurgeThreshold) purgeExpiredSchemas(now)
    result
  }

  /** SCHEMA-7 (D7) -- THE schema lookup of a QUERY's source (`SearchApi.lookupSchema`, which every
    * query consumer reaches: the attach, a subquery's scope, `describe`, the reload of an explicit
    * unmapped path): ONE `schemaCache.compute` on the source key, the single-flight of
    * [[loadSchema]]. A live entry of either origin answers with no round trip. On a miss the
    * mapping is read as [[loadSchema]] / [[loadPatternSchema]] read it; when Elasticsearch refuses
    * it (403: a user who may search the index but not read its mapping), or when a pattern matches
    * no index, the schema is typed from `_field_caps` instead ([[fetchFieldCapsSchema]]), in the
    * same `compute`, cached under the same key, TTL and invalidation. A `_field_caps` answer naming
    * no index is the 404 main answered, remembered as one. An expression with an exclusion
    * (`e*,-e1`, [[IndicesApi.hasExclusion]]) is read from `_field_caps` alone, so a `_field_caps`
    * failure is its lookup's failure, its status kept (TF-2d-F6).
    *
    * DDL never reads here: [[loadSchema]] reads a `_field_caps` entry as a miss, and keeps its 403.
    */
  private[client] def loadQuerySchema(source: String): ElasticResult[Schema] = {
    val pattern = IndicesApi.isPattern(source)
    val now = System.currentTimeMillis()
    var result: ElasticResult[Schema] = null
    var fetched = false
    schemaCache.compute(
      source,
      (_, existing) =>
        existing match {
          case entry: CachedSchema if !entry.isExpired(now) =>
            logger.debug(s"📦 Schema cache hit for '$source'")
            result = ElasticSuccess(entry.schema)
            entry
          case _ =>
            fetched = true
            def cached(schema: Schema): CachedSchema =
              CachedSchema(
                schema,
                now,
                if (pattern) schemaCacheTtlMs else resolveTtlMs(source, schema)
              )
            // SCHEMA-17 (A-161): a concrete source reads the member map of its ONE `GET <source>`
            // ([[fetchSourceSchema]]): an alias or a data stream over several indices is merged as a
            // pattern is, its entry recording its members, on the default TTL a pattern takes
            (if (pattern) fetchPatternSchema(source).map(_ -> Set.empty[String])
             else fetchSourceSchema(source)) match {
              case ElasticSuccess((schema, members)) =>
                result = ElasticSuccess(schema)
                if (members.size > 1) CachedSchema(schema, now, schemaCacheTtlMs, members)
                else cached(schema)
              case ElasticFailure(error)
                  if error.statusCode
                    .contains(403) || (pattern && error.statusCode.contains(404)) =>
                fetchFieldCapsSchema(source) match {
                  case success @ ElasticSuccess(schema) =>
                    logger.info(
                      s"📦 Schema of '$source' typed from _field_caps: its mapping is not readable " +
                      s"(${error.message})"
                    )
                    result = success
                    cached(schema)
                  case ElasticFailure(capsError) if capsError.statusCode.contains(404) =>
                    result = ElasticFailure(capsError)
                    existing
                  // TF-2d-F6 -- an expression with an exclusion (`e*,-e1`) sent no `GET`: `error`,
                  // its 404, is the client's own refusal of the `-` part and says nothing of the
                  // indices. `_field_caps` alone asked Elasticsearch, so its failure is the
                  // lookup's: a transient 5xx stays one -- never read as "no index matches", which
                  // `run` would remember and both modes would type as an EMPTY table
                  case ElasticFailure(capsError) if pattern && IndicesApi.hasExclusion(source) =>
                    result = ElasticFailure(capsError)
                    existing
                  case _ =>
                    result = ElasticFailure(error)
                    existing
                }
              case ElasticFailure(error) =>
                result = ElasticFailure(error)
                existing
            }
        }
    )
    if (fetched && schemaCache.size() > schemaCachePurgeThreshold) purgeExpiredSchemas(now)
    result
  }

  /** SCHEMA-7 (D7) -- `source`'s schema typed from `_field_caps` ([[executeFieldCaps]]): each index
    * it describes as the document `GET <index>` would answer (`schema.FieldCaps.read`), read by
    * `Index(name, document).schema` and merged by `mergedSchema`, as a pattern's mappings are -- so
    * both origins type a field the same way --, made a `TableType.FieldCapabilities` table by
    * `schema.FieldCaps.table`, which carries the leaves no index declares (SCHEMA-17 fix R-150,
    * A-184). A 404 when the answer describes no index.
    */
  private def fetchFieldCapsSchema(source: String): ElasticResult[Schema] =
    executeFieldCaps(source) match {
      case ElasticSuccess(Some(json)) =>
        val answer = app.softnetwork.elastic.schema.FieldCaps.read(source, mapper.readTree(json))
        answer.members match {
          case Seq() =>
            ElasticFailure(
              ElasticError(
                message = s"No index matches '$source'",
                statusCode = Some(404),
                index = Some(source),
                operation = Some("loadSchema")
              )
            )
          case members =>
            ElasticSuccess(
              app.softnetwork.elastic.schema.FieldCaps.table(answer, membersSchema(source, members))
            )
        }
      case ElasticSuccess(None) =>
        ElasticFailure(ElasticError.notFound(index = source, operation = "loadSchema"))
      case ElasticFailure(error) => ElasticFailure(error.copy(operation = Some("loadSchema")))
    }

  private def fetchPatternSchema(pattern: String): ElasticResult[Schema] = {
    def notFound(message: String): ElasticResult[Schema] =
      ElasticFailure(
        ElasticError(
          message = message,
          statusCode = Some(404),
          index = Some(pattern),
          operation = Some("loadSchema")
        )
      )
    pattern
      .split(",")
      .map(_.trim)
      .find(part => validateIndexName(part, pattern = true).isDefined) match {
      case Some(part) => return notFound(s"Invalid index pattern '$part' in '$pattern'")
      case None       =>
    }
    executeGetIndex(pattern) match {
      case ElasticSuccess(Some(json)) =>
        val root = mapper.readTree(json)
        val members: Seq[(String, JsonNode)] =
          if (root.has(pattern)) Seq(pattern -> root.get(pattern)) else Index.indexDocuments(root)
        if (members.isEmpty) notFound(s"No index matches '$pattern'")
        else ElasticSuccess(membersSchema(pattern, members))
      case ElasticSuccess(None) => notFound(s"No index matches '$pattern'")
      case ElasticFailure(error) if error.statusCode.contains(404) =>
        notFound(s"No index matches '$pattern'")
      case ElasticFailure(error) => ElasticFailure(error)
    }
  }

  /** The ONE merge of several indices' documents into the schema a query over `source` is typed by
    * (`schema.mergedSchema`, its disagreements logged): a pattern or a list
    * ([[fetchPatternSchema]]), a `_field_caps` answer ([[fetchFieldCapsSchema]]), an alias or a
    * data stream over several indices ([[fetchSourceSchema]], SCHEMA-17 A-161) -- one rule for
    * every multi-index source (#292).
    */
  private def membersSchema(source: String, members: Seq[(String, JsonNode)]): Schema = {
    val (schema, disagreements) = mergedSchema(
      source,
      members.map { case (name, document) => name -> Index(name, document).schema }
    )
    if (disagreements.nonEmpty)
      logger.info(
        s"⚠️ The indices of '$source' disagree on ${disagreements.mkString(", ")}: " +
        "statements are typed by Elasticsearch on those fields"
      )
    schema
  }

  /** SCHEMA-17 (A-161) -- the schema of a CONCRETE source a query reads ([[loadQuerySchema]]), from
    * the member map of its ONE `GET <source>`, and the indices merged into it:
    *
    *   - one document, or one member (an alias or a data stream over ONE index, #276): that index,
    *     its alias target remembered, as [[getIndex]] / [[fetchSchemaFromES]] answer it;
    *   - several members (an alias, a rollover alias, a data stream past its first rollover): a
    *     template named like the source keeps main's schema (#292: on both paths); else the members
    *     merged ([[membersSchema]]), as a pattern is, with their names;
    *   - none: the template lookup, as [[fetchSchemaFromES]] does it.
    *
    * Main's requests: one GET, then the template lookup. [[getIndex]] and [[loadSchema]] (DDL) keep
    * their answer, `None` / 404, for several members.
    */
  private def fetchSourceSchema(source: String): ElasticResult[(Schema, Set[String])] =
    if (validateIndexName(source).isDefined) fetchSchemaFromES(source).map(_ -> Set.empty[String])
    else
      executeGetIndex(source) match {
        case ElasticSuccess(Some(json)) =>
          val root = mapper.readTree(json)
          val members = if (root.has(source)) Nil else Index.indexDocuments(root)
          if (members.size <= 1)
            ElasticSuccess(indexSchema(source, Index(source, root)) -> Set.empty[String])
          else
            templateSchema(source) match {
              case ElasticSuccess(Some(schema)) => ElasticSuccess(schema -> Set.empty[String])
              case ElasticSuccess(None) =>
                logger.info(
                  s"📦 '$source' is an alias over ${members.size} indices " +
                  s"(${members.map(_._1).mkString(", ")}): its query schema is their merge"
                )
                ElasticSuccess(membersSchema(source, members) -> members.map(_._1).toSet)
              case ElasticFailure(error) => ElasticFailure(error)
            }
        case ElasticSuccess(None) => notFoundOrTemplate(source).map(_ -> Set.empty[String])
        case ElasticFailure(error) if error.statusCode.contains(404) =>
          notFoundOrTemplate(source).map(_ -> Set.empty[String])
        case ElasticFailure(error) =>
          logger.error(s"❌ Failed to load schema for index '$source': ${error.message}")
          ElasticFailure(error.copy(operation = Some("loadSchema")))
      }

  /** Drop every expired entry — each on ITS own clock, through the single `isExpired` rule — plus
    * the alias->target rows for exactly those entries.
    *
    * 🔴 The alias rows are keyed by what this sweep ACTUALLY removed, never by "no schema is cached
    * under this alias". `fetchSchemaFromES` writes `schemaAliasTargets` from INSIDE the
    * `schemaCache.compute` lambda, i.e. before `compute` installs the entry, so a concurrent sweep
    * that asked `schemaCache.containsKey(alias)` would delete the row a fetch had just written —
    * and an alias whose target is later altered would then keep serving a stale mapping (a stale
    * date `format`, and a stale `baseType` for #306's emission) for a full TTL, silently. That is
    * the defect the row exists to prevent (#276 / review R4-21).
    *
    * ⚠️ NOT covered by a test, and it cannot be from outside: the divergent state exists only
    * between that `put` and `compute` installing the entry, and every seam a test can override
    * (`executeGetIndex`, `getIndex`, `getTemplate`) runs BEFORE the `put`. Adding a hook that
    * exists only to be parked in would be worse than the finding. The structural cure is to carry
    * the target ON the cache entry so there is no second map to keep in sync — worth doing,
    * deliberately not done here (it rewrites #276's invalidation path).
    *
    * Above four times the threshold the whole cache is dropped instead: values here are entire
    * `Table`s, not the `Int` of #238's shard counts, and expiry alone bounds nothing when an index
    * asks for a long TTL (`SET SCHEMA CACHE TTL = '30d'`) and the names keep changing — dated
    * indices, per-tenant indices. The worst case of dropping is today's cost, one re-fetch.
    */
  private def purgeExpiredSchemas(now: Long): Unit = {
    val expired = scala.collection.mutable.Set.empty[String]
    schemaCache
      .entrySet()
      .removeIf((e: java.util.Map.Entry[String, CachedSchema]) =>
        e.getValue.isExpired(now) && { expired += e.getKey; true }
      )
    schemaAliasTargets.keySet().removeIf((alias: String) => expired.contains(alias))
    if (schemaCache.size() > schemaCachePurgeThreshold * 4) {
      logger.info(
        s"🗑️ Schema cache above ${schemaCachePurgeThreshold * 4} live entries; dropping it (the next statement per index re-reads its mapping)"
      )
      schemaCache.clear()
      schemaAliasTargets.clear()
    }
    ()
  }

  /** Current size of the schema cache (tests). */
  private[client] def schemaCacheSize: Int = schemaCache.size()

  /** Drop every cached ALIAS schema resolved from `index` (#276 / review R4-21), and the 404 the
    * alias may have answered since (a miss is remembered for the alias's own key only).
    */
  private def invalidateAliasesOf(index: String): Unit = {
    schemaAliasTargets
      .entrySet()
      .asScala
      .collect { case e if e.getValue == index => e.getKey }
      .toList
      .foreach { alias =>
        schemaCache.remove(alias)
        schemaAliasTargets.remove(alias)
        withSchemaMisses(_.forgetSchemaMiss(alias))
        logger.debug(s"📦 Schema cache invalidated for alias '$alias' (target '$index')")
      }
    // SCHEMA-17 (A-161): the merge of an alias or a data stream over several indices carries its
    // members on its entry -- a change of any of them drops it
    schemaCache
      .entrySet()
      .asScala
      .collect { case e if e.getValue.members.contains(index) => e.getKey }
      .toList
      .foreach { alias =>
        schemaCache.remove(alias)
        withSchemaMisses(_.forgetSchemaMiss(alias))
        logger.debug(s"📦 Schema cache invalidated for alias '$alias' (member '$index')")
      }
  }

  /** Drop every cached PATTERN schema ([[loadPatternSchema]]) whose pattern matches `index`: its
    * merged columns read `index`'s mapping, so an elasticsql DDL statement that creates, alters or
    * drops `index` changes the pattern's answer exactly as it changes the single index's -- and,
    * like the single index's, it is read again on the next statement rather than served stale for
    * its TTL. A pattern this one does not match keeps its entry. Which keys match is
    * [[IndicesApi.patternKeysReading]], the rule the remembered misses are forgotten by too.
    */
  private def invalidatePatternsOf(index: String): Unit =
    IndicesApi.patternKeysReading(schemaCache.keySet().asScala, index).foreach { pattern =>
      schemaCache.remove(pattern)
      logger.debug(s"📦 Schema cache invalidated for pattern '$pattern' (index '$index')")
    }

  /** The remembered 404 misses of this client ([[SearchApi.forgetSchemaMissesOf]]), when it is a
    * [[SearchApi]] -- every client is. Called wherever an elasticsql DDL statement refreshes or
    * drops a schema-cache entry: a lookup the miss skips would now find the mapping, and skipping
    * it would leave every statement over the new table untyped until the miss expires.
    */
  private def withSchemaMisses(forget: SearchApi => Unit): Unit =
    this match {
      case search: SearchApi => forget(search)
      case _                 => ()
    }

  def updateSchema(index: String, schema: Schema): Unit = {
    val now = System.currentTimeMillis()
    schemaCache.put(index, CachedSchema(schema, now, resolveTtlMs(index, schema)))
    invalidateAliasesOf(index)
    invalidatePatternsOf(index)
    withSchemaMisses(_.forgetSchemaMissesOf(index))
    // #238 — ALTER TABLE may have reindexed into a different shard count
    invalidateShardCounts(Some(index))
    logger.debug(s"📦 Schema cache updated for '$index'")
  }

  def invalidateSchema(index: String): Unit = {
    schemaCache.remove(index)
    val _ = schemaAliasTargets.remove(index)
    invalidateAliasesOf(index)
    invalidatePatternsOf(index)
    withSchemaMisses(_.forgetSchemaMissesOf(index))
    invalidateShardCounts(Some(index)) // #238 — the sliced-paging shard counts follow the schema
    logger.info(s"🗑️ Schema cache invalidated for '$index'")
  }

  def invalidateAllSchemas(): Unit = {
    schemaCache.clear()
    schemaAliasTargets.clear()
    withSchemaMisses(_.forgetAllSchemaMisses())
    invalidateShardCounts()
    logger.info("🗑️ All schema caches invalidated")
  }

  private def fetchSchemaFromES(index: String): ElasticResult[Schema] = {
    getIndex(index) match {
      case ElasticSuccess(Some(idx)) => ElasticSuccess(indexSchema(index, idx))
      case ElasticSuccess(None) =>
        logger.warn(s"Index '$index' not found for schema loading")
        notFoundOrTemplate(index)
      case ElasticFailure(error) =>
        logger.error(s"❌ Failed to load schema for index '$index': ${error.message}")
        ElasticFailure(error.copy(operation = Some("loadSchema")))
    }
  }

  /** `idx`'s schema, read for `index` -- remembering, #276, which concrete index an ALIAS resolved
    * to, so invalidating that index also drops the alias entry.
    */
  private def indexSchema(index: String, idx: Index): Schema = {
    idx.resolvedFrom.filter(_ != index) match {
      case Some(concrete) => val _ = schemaAliasTargets.put(index, concrete)
      case None           => val _ = schemaAliasTargets.remove(index)
    }
    idx.schema
  }

  /** The schema of the template named `index` when one exists, else the 404 of an unknown index:
    * the lookup after a `GET <index>` that resolved no single index.
    */
  private def notFoundOrTemplate(index: String): ElasticResult[Schema] =
    templateSchema(index) match {
      case ElasticSuccess(Some(schema)) => ElasticSuccess(schema)
      case ElasticSuccess(None) =>
        logger.warn(s"Template '$index' not found for schema loading")
        ElasticFailure(
          ElasticError.notFound(
            index = index,
            operation = "loadSchema"
          )
        )
      case ElasticFailure(error) => ElasticFailure(error)
    }

  /** The schema of the template named `index`; `None` when there is no such template. */
  private def templateSchema(index: String): ElasticResult[Option[Schema]] =
    getTemplate(index) match {
      case ElasticSuccess(Some(template)) =>
        logger.info(s"✅ Template '$index' found for schema loading")
        var templateNode = mapper.readTree(template).asInstanceOf[ObjectNode]
        if (templateNode.has("index_template")) {
          // Index template
          templateNode = templateNode.get("index_template").asInstanceOf[ObjectNode]
        }
        if (templateNode.has("template")) {
          // Composable template
          templateNode = templateNode.get("template").asInstanceOf[ObjectNode]
        }
        val root = mapper.createObjectNode()
        if (templateNode.has("mappings")) {
          root.set("mappings", templateNode.get("mappings"))
        }
        if (templateNode.has("settings")) {
          root.set("settings", templateNode.get("settings"))
        }
        if (templateNode.has("aliases")) {
          root.set("aliases", templateNode.get("aliases"))
        }
        loadIndexAsSchema(index, root.toString) match {
          case ElasticSuccess(Some(idx)) =>
            ElasticSuccess(Some(idx.schema))
          case ElasticSuccess(None) =>
            val error =
              ElasticError(
                message = s"Failed to load schema from template for index '$index'",
                cause = None,
                statusCode = Some(404),
                index = Some(index),
                operation = Some("loadSchema")
              )
            logger.error(s"❌ ${error.message}")
            ElasticFailure(error)
          case ElasticFailure(error) =>
            logger.error(
              s"❌ Failed to load schema from template for index '$index': ${error.message}"
            )
            ElasticFailure(error.copy(operation = Some("loadSchema")))
        }
      case ElasticSuccess(None) => ElasticSuccess(None)
      case ElasticFailure(error) =>
        logger.error(
          s"❌ Failed to load template for schema of index '$index': ${error.message}"
        )
        ElasticFailure(error.copy(operation = Some("loadSchema")))
    }

  /** Get an index with the provided name.
    * @param index
    *   - the name of the index to get
    * @return
    *   the index if it exists, None otherwise
    */
  def getIndex(index: String): ElasticResult[Option[Index]] = {
    validateIndexName(index) match {
      case Some(error) =>
        return ElasticFailure(
          error.copy(
            operation = Some("getIndex"),
            statusCode = Some(400),
            index = Some(index),
            message = s"Invalid index: ${error.message}"
          )
        )
      case None => // OK
    }

    logger.info(s"Getting index '$index'")

    executeGetIndex(index) match {
      case ElasticSuccess(Some(json)) =>
        logger.info(s"✅ Index '$index' retrieved successfully")
        loadIndexAsSchema(index, json)
      case ElasticSuccess(None) =>
        logger.warn(s"✅ Index '$index' not found")
        ElasticSuccess(None)
      case ElasticFailure(error) if error.statusCode.contains(404) =>
        logger.info(s"✅ Index '$index' not found")
        ElasticSuccess(None)
      case failure @ ElasticFailure(error) =>
        logger.error(s"❌ Failed to get index '$index': ${error.message}")
        failure
    }
  }

  private def loadIndexAsSchema(index: String, json: String): ElasticResult[Option[Index]] = {
    val root = mapper.readTree(json)
    // Issue #276 -- `index` may be an ALIAS. `Index.apply` resolves an alias over exactly ONE
    // index; an alias over several is ambiguous (which mapping?) and is reported as NOT FOUND
    // rather than as an empty schema, on every client alike.
    if (!root.has(index)) {
      val members = Index.indexDocuments(root)
      if (members.size > 1) {
        logger.warn(
          s"⚠️ '$index' is an alias over ${members.size} indices (${members.map(_._1).mkString(", ")}); its schema cannot be resolved"
        )
        return ElasticSuccess(None)
      }
    }
    val tempIndex = Index(index, root)
    ElasticSuccess(Some(tempIndex))
  }

  /** Delete an index with the provided name.
    *
    * @param index
    *   - the name of the index to delete
    * @return
    *   true if the index was deleted successfully, false otherwise
    */
  def deleteIndex(index: String): ElasticResult[Boolean] = {
    validateIndexName(index) match {
      case Some(error) =>
        return ElasticFailure(
          error.copy(
            operation = Some("deleteIndex"),
            statusCode = Some(400),
            index = Some(index),
            message = s"Invalid index: ${error.message}"
          )
        )
      case None => // OK
    }

    logger.info(s"Deleting index '$index'")

    executeDeleteIndex(index) match {
      case success @ ElasticSuccess(true) =>
        invalidateSchema(index)
        logger.info(s"✅ Index '$index' deleted successfully")
        success
      case success @ ElasticSuccess(_) =>
        logger.info(s"✅ Index '$index' not deleted")
        success
      case failure @ ElasticFailure(error) =>
        logger.error(s"❌ Failed to delete index '$index': ${error.message}")
        failure
    }
  }

  /** Close an index with the provided name.
    * @param index
    *   - the name of the index to close
    * @return
    *   true if the index was closed successfully, false otherwise
    */
  def closeIndex(index: String): ElasticResult[Boolean] = {
    validateIndexName(index) match {
      case Some(error) =>
        return ElasticFailure(
          error.copy(
            operation = Some("closeIndex"),
            statusCode = Some(400),
            index = Some(index),
            message = s"Invalid index: ${error.message}"
          )
        )
      case None => // OK
    }

    logger.info(s"Closing index '$index'")

    executeCloseIndex(index) match {
      case success @ ElasticSuccess(true) =>
        logger.info(s"✅ Index '$index' closed successfully")
        success
      case success @ ElasticSuccess(_) =>
        logger.info(s"✅ Index '$index' not closed")
        success
      case failure @ ElasticFailure(error) =>
        logger.error(s"❌ Failed to close index '$index': ${error.message}")
        failure
    }
  }

  /** Open an index with the provided name.
    * @param index
    *   - the name of the index to open
    * @return
    *   true if the index was opened successfully, false otherwise
    */
  def openIndex(index: String): ElasticResult[Boolean] = {
    validateIndexName(index) match {
      case Some(error) =>
        return ElasticFailure(
          error.copy(
            operation = Some("openIndex"),
            statusCode = Some(400),
            index = Some(index),
            message = s"Invalid index: ${error.message}"
          )
        )
      case None => // OK
    }

    logger.info(s"Opening index '$index'")

    executeOpenIndex(index) match {
      case success @ ElasticSuccess(true) =>
        logger.info(s"✅ Index '$index' opened successfully")
        success
      case success @ ElasticSuccess(_) =>
        logger.info(s"✅ Index '$index' not opened")
        success
      case failure @ ElasticFailure(error) =>
        logger.error(s"❌ Failed to open index '$index': ${error.message}")
        failure
    }
  }

  /** Reindex from source index to target index.
    * @param sourceIndex
    *   - the name of the source index
    * @param targetIndex
    *   - the name of the target index
    * @param refresh
    *   - true to refresh the target index after reindexing, false otherwise
    * @return
    *   true and the number of documents re indexed if the reindexing was successful, false
    *   otherwise
    */
  def reindex(
    sourceIndex: String,
    targetIndex: String,
    refresh: Boolean = true,
    pipeline: Option[String] = None
  ): ElasticResult[(Boolean, Option[Long])] =
    reindexed(sourceIndex, targetIndex, refresh, pipeline)(ElasticFailure(_))

  /** [[reindex]], and what an answer lost in transport comes to ([[IndicesApi.answerLost]]). */
  private def reindexed(
    sourceIndex: String,
    targetIndex: String,
    refresh: Boolean,
    pipeline: Option[String]
  )(
    lost: ElasticError => ElasticResult[(Boolean, Option[Long])]
  ): ElasticResult[(Boolean, Option[Long])] = {
    // Validation...
    validateIndexName(sourceIndex) match {
      case Some(error) =>
        return ElasticFailure(
          error.copy(
            operation = Some("reindex"),
            statusCode = Some(400),
            index = Some(sourceIndex),
            message = s"Invalid source index: ${error.message}"
          )
        )
      case None => // OK
    }

    validateIndexName(targetIndex) match {
      case Some(error) =>
        return ElasticFailure(
          error.copy(
            operation = Some("reindex"),
            statusCode = Some(400),
            index = Some(targetIndex),
            message = s"Invalid target index: ${error.message}"
          )
        )
      case None => // OK
    }

    if (sourceIndex == targetIndex) {
      return ElasticFailure(
        ElasticError(
          message = "Source and target index cannot be the same",
          cause = None,
          statusCode = Some(400),
          index = Some(sourceIndex),
          operation = Some("reindex")
        )
      )
    }

    logger.info(s"Reindexing from '$sourceIndex' to '$targetIndex' (refresh=$refresh)")

    // Existence checks...
    indexExists(sourceIndex, pattern = false) match {
      case ElasticSuccess(false) =>
        return ElasticFailure(
          ElasticError(
            message = s"Source index '$sourceIndex' does not exist",
            cause = None,
            statusCode = Some(404),
            index = Some(sourceIndex),
            operation = Some("reindex")
          )
        )
      case ElasticFailure(error) => return ElasticFailure(error)
      case _                     => // OK
    }

    indexExists(targetIndex, pattern = false) match {
      case ElasticSuccess(false) =>
        return ElasticFailure(
          ElasticError(
            message = s"Target index '$targetIndex' does not exist",
            cause = None,
            statusCode = Some(404),
            index = Some(targetIndex),
            operation = Some("reindex")
          )
        )
      case ElasticFailure(error) => return ElasticFailure(error)
      case _                     => // OK
    }

    // ✅ Performing the reindex with extracting the number of documents
    val copy = executeReindex(sourceIndex, targetIndex, refresh, pipeline) match {
      case ElasticFailure(error) if IndicesApi.answerLost(error) => lost(error)
      case answer                                                => answer
    }
    copy match {
      case ElasticFailure(error) =>
        logger.error(s"Reindex failed for index '$targetIndex': ${error.message}")
        ElasticFailure(error)

      case ElasticSuccess((true, docsCount)) =>
        val countStr = docsCount.map(c => s" ($c documents)").getOrElse("")
        logger.info(s"✅ Reindex from '$sourceIndex' to '$targetIndex' succeeded$countStr")

        if (refresh) {
          this.refresh(targetIndex) match {
            case ElasticSuccess(_) =>
              logger.debug(s"✅ Target index '$targetIndex' refreshed")
              ElasticSuccess((true, docsCount))
            case ElasticFailure(error) =>
              logger.warn(
                s"✅ Refresh failed but reindex succeeded for index '$targetIndex': ${error.message}"
              )
              ElasticSuccess((true, docsCount))
          }
        } else {
          ElasticSuccess((true, docsCount))
        }

      case ElasticSuccess((false, _)) =>
        ElasticFailure(
          ElasticError(
            message = s"Reindex failed for index '$targetIndex'",
            cause = None,
            statusCode = None,
            index = Some(targetIndex),
            operation = Some("reindex")
          )
        )
    }
  }

  /** Milliseconds between two counts of [[awaitDocuments]]. */
  private[client] def reindexPollMillis: Long = 1000L

  /** Milliseconds without a new document after which [[awaitDocuments]] gives up. */
  private[client] def reindexStallMillis: Long = 60000L

  /** Milliseconds after which [[awaitDocuments]] gives up, whatever it counts: a writer that never
    * stops cannot hold it.
    */
  private[client] def reindexLimitMillis: Long = 3600000L

  /** The copy of `source` to `target` a migration or a replacement makes: [[reindex]], but an
    * answer lost in transport, a socket timeout most of all, is waited for. Elasticsearch goes on
    * copying whatever became of the connection: the target is counted until it holds as many
    * documents as the source, twice in a row. A copy that stops growing, or that Elasticsearch
    * stopped (a refused document), is the failure that lost the answer.
    *
    * @param alone
    *   nothing but this copy writes into `target`: it must then hold exactly what `source` still
    *   does, so that a source written meanwhile never makes it look complete
    * @return
    *   whether Elasticsearch ANSWERED that every document is copied. `false`: they were only
    *   counted, which an application writing into `target` makes meaningless. 🔴 `source` must then
    *   be kept.
    */
  private[client] def copyDocuments(
    source: String,
    target: String,
    refresh: Boolean,
    pipeline: Option[String],
    alone: Boolean
  ): ElasticResult[Boolean] = {
    var answered = true
    reindexed(source, target, refresh, pipeline) { lost =>
      answered = false
      documentsOf(source) match {
        case None => ElasticFailure(lost)
        case Some(expected) =>
          logger.warn(
            s"The answer of the reindex from '$source' to '$target' was lost (${lost.message}): waiting for its $expected documents"
          )
          val (complete, copied) = awaitDocuments(target, refresh = true) { (previous, n) =>
            n == previous &&
            (if (alone) n == expected && documentsOf(source).contains(n) else n >= expected)
          }
          if (complete) ElasticSuccess((true, Some(copied)))
          else
            ElasticFailure(
              lost.copy(message =
                s"${lost.message}; the copy from '$source' to '$target' then stopped at $copied of $expected documents"
              )
            )
      }
    }.map(_ => answered)
  }

  /** Makes the `documents` documents just written into `index` visible to a search. A user who may
    * not refresh an index (403) waits until a search counts them: Elasticsearch refreshes it by
    * itself.
    */
  private[client] def searchable(index: String, documents: Long): ElasticResult[Boolean] =
    this.refresh(index) match {
      case denied @ ElasticFailure(error) if error.statusCode.contains(403) =>
        if (documentsOf(index).exists(_ >= documents)) ElasticSuccess(true)
        else {
          val (all, seen) = awaitDocuments(index, refresh = false)((_, n) => n >= documents)
          if (all) ElasticSuccess(true)
          else {
            logger.error(s"❌ A search sees $seen of the $documents documents of index '$index'")
            denied
          }
        }
      case answer => answer
    }

  /** The documents a search sees in `index`. */
  private def documentsOf(index: String): Option[Long] =
    this match {
      case counter: CountApi =>
        counter.count(ElasticQuery("""{"query":{"match_all":{}}}""", Seq(index))) match {
          case ElasticSuccess(Some(n)) => Some(n.toLong)
          case _                       => None
        }
      case _ => None
    }

  /** Counts the documents of `index` until `complete` (given the count before, and the count):
    * whether it was, and the last count. It gives up [[reindexStallMillis]] after the last new
    * document, and [[reindexLimitMillis]] after it started; both are elapsed time, that of the
    * requests included.
    */
  private def awaitDocuments(index: String, refresh: Boolean)(
    complete: (Long, Long) => Boolean
  ): (Boolean, Long) = {
    val started = System.nanoTime()
    var grown = started
    var seen = -1L
    var done = false
    def since(instant: Long): Long = (System.nanoTime() - instant) / 1000000L
    while (!done && since(grown) < reindexStallMillis && since(started) < reindexLimitMillis) {
      scala.concurrent.blocking(Thread.sleep(reindexPollMillis))
      if (refresh) this.refresh(index)
      documentsOf(index).foreach { n =>
        done = complete(seen, n)
        if (n > seen) {
          seen = n
          grown = System.nanoTime()
        }
      }
    }
    (done, math.max(seen, 0L))
  }

  /** Check if an index exists.
    * @param index
    *   - the name of the index to check
    * @return
    *   true if the index exists, false otherwise
    */
  def indexExists(index: String, pattern: Boolean): ElasticResult[Boolean] = {
    validateIndexName(index, pattern) match {
      case Some(error) =>
        return ElasticFailure(
          error.copy(
            operation = Some("indexExists"),
            statusCode = Some(400),
            index = Some(index),
            message = s"Invalid index: ${error.message}"
          )
        )
      case None => // OK
    }

    logger.debug(s"Checking if index '$index' exists")

    executeIndexExists(index) match {
      case success @ ElasticSuccess(exists) =>
        val existenceStr = if (exists) "exists" else "does not exist"
        logger.debug(s"✅ Index '$index' $existenceStr")
        success
      case f: ElasticFailure if f.isNotFound =>
        logger.debug(s"✅ Index '$index' does not exist")
        ElasticSuccess(false)
      case failure @ ElasticFailure(error) =>
        logger.error(s"❌ Failed to check existence of index '$index': ${error.message}")
        failure
    }
  }

  def isIndexClosed(index: String): ElasticResult[Boolean] = {
    val result = for {
      // 1. Validate index name
      _ <- validateIndexName(index)
        .toLeft(())
        .left
        .map(err =>
          err.copy(
            operation = Some("isIndexClosed"),
            statusCode = Some(400),
            index = Some(index),
            message = s"Invalid index: ${err.message}"
          )
        )
      // 2. Check index exists
      _ <- indexExists(index, pattern = false) match {
        case ElasticSuccess(true) => Right(())
        case ElasticSuccess(false) =>
          Left(
            ElasticError(
              message = s"Index '$index' does not exist",
              statusCode = Some(404),
              index = Some(index),
              operation = Some("isIndexClosed")
            )
          )
        case ElasticFailure(err) => Left(err)
      }
      // 3. Retrieve index status
      closed <- executeIsIndexClosed(index).toEither

    } yield closed

    result match {
      case Right(closed) =>
        val statusStr = if (closed) "closed" else "open"
        logger.info(s"✅ Index '$index' is $statusStr")
        ElasticSuccess(closed)
      case Left(err) =>
        logger.error(s"❌ Failed to check if index '$index' is closed: ${err.message}")
        ElasticFailure(err)
    }
  }

  /** Truncate an index by deleting all its documents.
    * @param index
    *   - the name of the index to truncate
    * @return
    *   the number of documents deleted
    */
  def truncateIndex(index: String): ElasticResult[Long] =
    deleteByQuery(index, """{"query": {"match_all": {}}}""")

  /** Delete documents by query from an index.
    * @param index
    *   - the name of the index to delete from
    * @param query
    *   - the query to delete documents by (can be JSON or SQL)
    * @param refresh
    *   - true to refresh the index after deletion, false otherwise
    * @return
    *   the number of documents deleted
    */
  def deleteByQuery(
    index: String,
    query: String,
    refresh: Boolean = true
  ): ElasticResult[Long] = {
    val result = for {
      _         <- validateDeleteIndex(index)
      jsonQuery <- parseQueryForDeletion(index, query)
      deleted   <- runDeleteByQuery(index, jsonQuery, refresh)
    } yield deleted
    finalizeDeleteByQuery(index, result)
  }

  /** Delete documents using an already-parsed [[Delete]] AST. Skips the SQL parser entirely.
    *
    * Same motivation as the [[updateByQuery]] AST overload: avoid the AST → `Delete.sql` → re-parse
    * round-trip when [[GatewayApi.run]] already has the AST.
    */
  def deleteByQuery(
    index: String,
    delete: Delete,
    refresh: Boolean
  ): ElasticResult[Long] = {
    val result = for {
      _ <- validateDeleteIndex(index)
      _ <-
        if (delete.table.name != index)
          Left(
            sqlErrorFor(
              operation = "deleteByQuery",
              index = index,
              message =
                s"SQL query index '${delete.table.name}' does not match provided index '$index'"
            )
          )
        else Right(())
      jsonQuery <- (delete.where match {
        case None =>
          logger.info(
            s"SQL delete query has no WHERE clause, deleting all documents from index '$index'"
          )
          Right("""{"query": {"match_all": {}}}""")
        case Some(where) =>
          implicit val timestamp: Long = System.currentTimeMillis()
          // #276 -- the same temporal-literal resolution the equivalent SELECT gets
          resolveDmlWithSchema(
            SingleSearch(
              from = From(tables = Seq(delete.table)),
              where = Some(where),
              deleteByQuery = true
            ),
            "deleteByQuery"
          ).map { resolved =>
            val search: String = resolved
            logger.info(s"✅ Converted SQL delete query to search for deleteByQuery: $search")
            search
          }
      }): Either[ElasticError, String]
      deleted <- runDeleteByQuery(index, jsonQuery, refresh)
    } yield deleted
    finalizeDeleteByQuery(index, result)
  }

  /** Issue #276 -- resolve the WHERE clause's temporal literals (and, since #306, attach the
    * schema) for a DELETE / UPDATE by-query search body exactly as [[SearchApi.resolveWithSchema]]
    * does for a SELECT (same rule, same schema-absent boundaries), so `DELETE FROM t WHERE ts >=
    * '2026-06-04 00:00:00'` affects the rows the equivalent SELECT matches instead of failing with
    * a raw shard error.
    */
  private def resolveDmlWithSchema(
    single: SingleSearch,
    operation: String
  ): Either[ElasticError, SingleSearch] =
    this match {
      case api: SearchApi =>
        api.resolveWithSchema(single) match {
          case ElasticSuccess(resolved) => Right(resolved)
          case ElasticFailure(error)    => Left(error.copy(operation = Some(operation)))
        }
      case _ => Right(single)
    }

  /** The search an UPDATE's WHERE is resolved through ([[resolveDmlWithSchema]]). */
  private def updateSearch(update: Update, where: Option[Where]): SingleSearch =
    SingleSearch(
      from = From(tables = Seq(Table(update.table))),
      where = where,
      updateByQuery = true
    )

  /** The schema whose declared types an UPDATE's SET pipeline reads (story TF-1c, D-TF-35;
    * `Update.customPipelineFor`): the one its WHERE was resolved against, so no read is added.
    * Without a WHERE it is read through that same resolution -- the schema cache and its TTL --
    * ONLY when a SET column writes a text (`Update.textSetColumns`), the one case a declared type
    * changes what is written; every other statement reads none. A schema that cannot be read leaves
    * the pipeline as it was: the statement is never refused for it.
    */
  private def setSchema(update: Update, whereSchema: Option[Schema]): Option[Schema] =
    if (update.where.isDefined) whereSchema
    else if (update.textSetColumns.isEmpty) None
    else
      resolveDmlWithSchema(updateSearch(update, None), "updateByQuery").toOption.flatMap(_.schema)

  private def validateDeleteIndex(index: String): Either[ElasticError, Unit] =
    validateIndexName(index)
      .toLeft(())
      .left
      .map(err =>
        err.copy(
          operation = Some("deleteByQuery"),
          statusCode = Some(400),
          index = Some(index),
          message = s"Invalid index: ${err.message}"
        )
      )

  private def runDeleteByQuery(
    index: String,
    jsonQuery: String,
    refresh: Boolean
  ): Either[ElasticError, Long] =
    for {
      _ <- indexExists(index, pattern = false) match {
        case ElasticSuccess(true) => Right(())
        case ElasticSuccess(false) =>
          Left(
            ElasticError(
              message = s"Index '$index' does not exist",
              statusCode = Some(404),
              index = Some(index),
              operation = Some("deleteByQuery")
            )
          )
        case ElasticFailure(err) => Left(err)
      }
      tuple <- openIfNeeded(index)
      (_, restore) = tuple
      deleted <- executeDeleteByQuery(index, jsonQuery, refresh).toEither
      _ <- restore().toEither.left.map { restoreErr =>
        logger.warn(s"❌ Failed to restore index state for '$index': ${restoreErr.message}")
        restoreErr
      }
    } yield deleted

  private def finalizeDeleteByQuery(
    index: String,
    result: Either[ElasticError, Long]
  ): ElasticResult[Long] = result match {
    case Right(count) =>
      logger.info(s"✅ Deleted $count documents from index '$index'")
      ElasticSuccess(count)
    case Left(err) =>
      logger.error(s"❌ Failed to delete by query on index '$index': ${err.message}")
      ElasticFailure(err)
  }

  /** Update documents by query from an index.
    *
    * @param index
    *   - the name of the index to update
    * @param query
    *   - the query to update documents by (can be JSON or SQL)
    * @param pipelineId
    *   - optional ingest pipeline id to use for the update
    * @param refresh
    *   - true to refresh the index after update, false otherwise
    * @return
    *   the number of documents updated
    */
  def updateByQuery(
    index: String,
    query: String,
    pipelineId: Option[String] = None,
    refresh: Boolean = true
  ): ElasticResult[Long] = {

    val result = for {
      // 1. Validate index name
      _ <- validateIndexName(index)
        .toLeft(())
        .left
        .map(err =>
          err.copy(
            operation = Some("updateByQuery"),
            statusCode = Some(400),
            index = Some(index)
          )
        )

      // 2. Parse SQL or JSON
      parsed <- parseQueryForUpdate(index, query).toEither

      count <- runUpdateByQuery(index, parsed, pipelineId, refresh)
    } yield count

    result match {
      case Right(count) => ElasticSuccess(count)
      case Left(err)    => ElasticFailure(err)
    }
  }

  /** Update documents by query using an already-parsed [[Update]] AST.
    *
    * Skips the SQL parser entirely — used by [[GatewayApi.run]] when the dispatcher has already
    * parsed the SQL once. Avoids the round-trip AST → `Update.sql` → re-parse that historically
    * lost the syntactic shape of string literals (see issue #92).
    */
  def updateByQuery(
    index: String,
    update: Update,
    pipelineId: Option[String],
    refresh: Boolean
  ): ElasticResult[Long] = {
    val result = for {
      _ <- validateIndexName(index)
        .toLeft(())
        .left
        .map(err =>
          err.copy(
            operation = Some("updateByQuery"),
            statusCode = Some(400),
            index = Some(index)
          )
        )

      _ <-
        if (update.table != index)
          Left(
            sqlErrorFor(
              operation = "updateByQuery",
              index = index,
              message = s"SQL query index '${update.table}' does not match provided index '$index'"
            )
          )
        else Right(())

      count <- runUpdateByQuery(index, Left(update), pipelineId, refresh)
    } yield count

    result match {
      case Right(count) => ElasticSuccess(count)
      case Left(err)    => ElasticFailure(err)
    }
  }

  /** Shared execution path for both [[updateByQuery]] overloads. Runs everything from the
    * post-parse step (pipeline extraction → WHERE → JSON conversion → execute).
    *
    * @param parsed
    *   Left(Update) for SQL update statements; Right(jsonQuery) for JSON passthrough or for a
    *   SELECT that [[parseQueryForUpdate]] has already converted into JSON.
    */
  private def runUpdateByQuery(
    index: String,
    parsed: Either[Update, String],
    pipelineId: Option[String],
    refresh: Boolean
  ): Either[ElasticError, Long] = {
    for {
      // 3. Build the JSON query to execute, with the schema its WHERE was resolved against
      query <- (parsed match {
        case Left(u: Update) =>
          u.where match {
            case None =>
              logger.info(
                s"SQL update query has no WHERE clause, updating all documents from index '$index'"
              )
              Right(("""{"query": {"match_all": {}}}""", None))

            case Some(where) =>
              implicit val timestamp: Long = System.currentTimeMillis()
              // #276 -- the same temporal-literal resolution the equivalent SELECT gets
              resolveDmlWithSchema(updateSearch(u, Some(where)), "updateByQuery").map { resolved =>
                val search: String = resolved
                logger.info(
                  s"✅ Converted SQL update query to search for updateByQuery: $search"
                )
                (search, resolved.schema)
              }
          }

        case Right(jsonOrConverted) =>
          Right((jsonOrConverted, None))
      }): Either[ElasticError, (String, Option[Schema])]
      (jsonQuery, whereSchema) = query

      // 4. Extract SQL pipeline (optional)
      sqlPipeline <- Right(parsed match {
        case Left(u: Update) if u.values.nonEmpty =>
          Some(setSchema(u, whereSchema).fold(u.customPipeline)(u.customPipelineFor))
        case _ => None
      })

      // 5. Load user pipeline if provided
      userPipeline <- pipelineId match {
        case Some(id) =>
          getPipeline(id).toEither.flatMap {
            case Some(json) => Right(Some(IngestPipeline(id, json)))
            case None =>
              Left(
                ElasticError(
                  message = s"Pipeline '$id' not found",
                  index = Some(index),
                  operation = Some("updateByQuery"),
                  statusCode = Some(404)
                )
              )
          }
        case None => Right(None)
      }

      // 6. Resolve final pipeline (merge if needed)
      elasticVersion <- this.version.toEither

      resolved <- resolveFinalPipeline(userPipeline, sqlPipeline, elasticVersion).toEither
      (finalPipelineId, mustDelete) = resolved

      // 7. Ensure index exists
      _ <- indexExists(index, pattern = false) match {
        case ElasticSuccess(true) => Right(())
        case ElasticSuccess(false) =>
          Left(
            ElasticError(
              message = s"Index '$index' does not exist",
              statusCode = Some(404),
              index = Some(index),
              operation = Some("updateByQuery")
            )
          )
        case ElasticFailure(err) => Left(err)
      }

      // 8. Open index if needed
      tuple <- openIfNeeded(index)
      (_, restore) = tuple

      // 9. Execute update-by-query
      updated <- executeUpdateByQuery(index, jsonQuery, finalPipelineId, refresh).toEither

      // 10. Cleanup temporary pipeline
      _ <-
        if (mustDelete && finalPipelineId.isDefined)
          deletePipeline(finalPipelineId.get, ifExists = true).toEither
        else Right(())

      // 11. Restore index state
      _ <- restore().toEither

    } yield updated
  }

  /** Insert documents by query into an index.
    * @param index
    *   - the name of the index to insert into
    * @param query
    *   - the query to insert documents from (can be SQL INSERT ... VALUES or INSERT ... AS SELECT)
    * @param refresh
    *   - true to refresh the index after insertion, false otherwise
    * @return
    *   the number of documents inserted
    */
  def insertByQuery(
    index: String,
    query: String,
    refresh: Boolean = true
  )(implicit system: ActorSystem): Future[ElasticResult[DmlResult]] = {
    implicit val ec: ExecutionContext = system.dispatcher
    val result = for {
      _      <- Future.fromTry(validateInsertIndex(index).toTry)
      parsed <- parseInsertQuery(index, query).toFuture
      out    <- runInsertByQuery(index, parsed, refresh)
    } yield out
    insertResultFinalize(index, result)
  }

  /** Insert documents using an already-parsed [[Insert]] AST. Skips the SQL parser entirely.
    *
    * Same motivation as the [[updateByQuery]] AST overload — avoid the AST → `Insert.sql` →
    * re-parse round-trip when [[GatewayApi.run]] already has the AST.
    */
  def insertByQuery(
    index: String,
    insert: Insert,
    refresh: Boolean
  )(implicit system: ActorSystem): Future[ElasticResult[DmlResult]] = {
    implicit val ec: ExecutionContext = system.dispatcher
    val result = for {
      _ <- Future.fromTry(validateInsertIndex(index).toTry)
      _ <- Future.fromTry {
        if (insert.table != index)
          Left(
            ElasticError(
              operation = Some("insertByQuery"),
              statusCode = Some(400),
              index = Some(index),
              message = s"SQL table '${insert.table}' does not match index '$index'"
            )
          ).toTry
        else
          insert.validate() match {
            case Left(msg) =>
              Left(
                ElasticError(
                  operation = Some("insertByQuery"),
                  statusCode = Some(400),
                  index = Some(index),
                  message = msg
                )
              ).toTry
            case Right(_) => Right(()).toTry
          }
      }
      out <- runInsertByQuery(index, insert, refresh)
    } yield out
    insertResultFinalize(index, result)
  }

  private def validateInsertIndex(index: String): Either[ElasticError, Unit] =
    validateIndexName(index)
      .toLeft(())
      .left
      .map(err =>
        err.copy(
          operation = Some("insertByQuery"),
          statusCode = Some(400),
          index = Some(index)
        )
      )

  private def insertResultFinalize(
    index: String,
    result: Future[BulkResult]
  )(implicit ec: ExecutionContext): Future[ElasticResult[DmlResult]] =
    insertOutcome(
      index,
      result.map(r => DmlResult(inserted = r.successCount, rejected = r.failedCount))
    )

  private def insertOutcome[T](
    index: String,
    result: Future[T]
  )(implicit ec: ExecutionContext): Future[ElasticResult[T]] =
    result
      .map(r => ElasticResult.success(r))
      .recover {
        case e: ElasticError =>
          ElasticFailure(
            e.copy(
              operation = Some("insertByQuery"),
              index = Some(index)
            )
          )
        case e =>
          ElasticFailure(
            ElasticError(
              message = e.getMessage,
              operation = Some("insertByQuery"),
              index = Some(index),
              cause = Some(e),
              statusCode = statusOrServerError(e)
            )
          )
      }

  /** TF-2c (A-13) -- [[insertByQuery]] whose SELECT's rows were already read and their PRIMARY KEY
    * checked ([[keyedAggregationDocuments]]): `documents` are bulked as they are, no second search.
    * The population of a `CREATE TABLE ... AS SELECT` -- `insert`, the statement `TableExecutor`
    * judged (TF-2d-F6), already parsed -- whose key it checked before any DDL; every other step is
    * [[insertByQuery]] 's.
    */
  private[client] def insertCheckedByQuery(
    index: String,
    insert: Insert,
    documents: Array[String]
  )(implicit system: ActorSystem): Future[ElasticResult[DmlResult]] = {
    implicit val ec: ExecutionContext = system.dispatcher
    val result = for {
      _   <- Future.fromTry(validateInsertIndex(index).toTry)
      out <- runInsertByQuery(index, insert, refresh = true, checked = Some(documents))
    } yield out
    insertResultFinalize(index, result)
  }

  /** The rows of a `CREATE OR REPLACE TABLE ... AS SELECT` written into `index`, the temporary
    * index that replaces the table once they are all there: [[insertByQuery]] (or, given `checked`,
    * [[insertCheckedByQuery]]) answering what the caller judges the build by, each document refused
    * with its reason.
    *
    * @param insert
    *   the judged population statement, whose target is `index`
    * @param built
    *   the schema of `index`, which its caller loaded
    */
  private[client] def populate(
    index: String,
    insert: Insert,
    checked: Option[Array[String]],
    built: Schema
  )(implicit system: ActorSystem): Future[ElasticResult[BulkResult]] = {
    implicit val ec: ExecutionContext = system.dispatcher
    val result = for {
      _ <- Future.fromTry(validateInsertIndex(index).toTry)
      out <- runInsertByQuery(
        index,
        insert,
        refresh = true,
        checked = checked,
        loaded = Some(built)
      )
    } yield out
    insertOutcome(index, result)
  }

  /** TF-2c (A-3, A-13) -- the rows `single` answers, written into `target` -- an AGGREGATION into a
    * table with a PRIMARY KEY ([[IndicesApi.checksNullKeys]]) --, each converted to the document it
    * is written as (`target`'s dates, `WriteDates.target`) and its key read there
    * ([[IndicesApi.nullKeyOf]]): `Left(column)`, the first key column a row holds no value for (a
    * GROUP BY's NULL group, which no document `_id` can hold), checked on every row before any is
    * written -- the rows are ONE search's, in memory already. ONE function for both writes: `INSERT
    * ... SELECT` runs it before its first bulk item, `CREATE TABLE ... AS SELECT` before any DDL,
    * then bulks the documents it answers ([[insertCheckedByQuery]]).
    */
  private[client] def keyedAggregationDocuments(
    single: SingleSearch,
    target: Schema
  )(implicit system: ActorSystem): Future[Either[String, Array[String]]] = {
    implicit val ec: ExecutionContext = system.dispatcher
    implicit val context: ConversionContext = DocumentContext(WriteDates.target(target))
    val keys = target.primaryKey.toArray
    scroll(single).runWith(Sink.seq).map { rows =>
      val documents = new Array[String](rows.size)
      val it = rows.iterator
      var missing: Option[String] = None
      var n = 0
      while (missing.isEmpty && it.hasNext) {
        // Even with `elastic.include-document-id` enabled, the id column must never be written
        // into the target documents' _source.
        val document: JsonNode = it.next()._1 - ElasticConversion.DocumentIdField
        missing = IndicesApi.nullKeyOf(document, keys)
        documents(n) = document.toString
        n += 1
      }
      missing.toLeft(documents)
    }
  }

  /** Shared post-parse path for both [[insertByQuery]] overloads -- and for
    * [[insertCheckedByQuery]], whose `checked` documents replace the SELECT's search (A-13), and
    * [[populate]], which gives it the schema of `index` (`loaded`).
    */
  private def runInsertByQuery(
    index: String,
    parsed: Insert,
    refresh: Boolean,
    checked: Option[Array[String]] = None,
    loaded: Option[Schema] = None
  )(implicit system: ActorSystem): Future[BulkResult] = {
    implicit val ec: ExecutionContext = system.dispatcher
    for {
      // 3. Load index metadata, and where its rows are sent
      read <- loaded match {
        case Some(schema) => Future.successful((schema, (_: BulkAction.BulkAction) => index))
        case None =>
          Future.fromTry(getIndex(index).toEither.flatMap {
            case Some(i) => Right((i.schema, sentTo(index, i, _: BulkAction.BulkAction)))
            case None =>
              Left(ElasticError.notFound(index, "insertByQuery"))
          }.toTry)
      }
      (idx, destinationOf) = read

      // 3.b Compute effective insert columns (handles INSERT ... AS SELECT without column list)
      val effectiveInsertCols: Seq[String] = parsed.values match {
        case Left(single: SingleSearch) =>
          if (parsed.cols.isEmpty)
            single.select.fields.map { f =>
              f.fieldAlias.map(_.alias).getOrElse(f.sourceField)
            }
          else parsed.cols

        case _ =>
          parsed.cols
      }

      // 3.c How the rows are sent, the ON CONFLICT clause checked against the table's key, every
      // column of which an upsert gives. A DO NOTHING that names the key may leave to the table a
      // column the table fills.
      action <- Future.fromTry {
        lazy val unfilled =
          if (effectiveInsertCols.contains("*") || !parsed.onConflict.exists(_.target.nonEmpty)) Nil
          else
            idx.primaryKey.filterNot { key =>
              effectiveInsertCols.contains(key) ||
              idx.find(key).exists(c => c.defaultValue.nonEmpty || c.script.nonEmpty)
            }
        val checked: Either[ElasticError, BulkAction.BulkAction] =
          IndicesApi.actionOf(parsed.onConflict, idx) match {
            case Right(BulkAction.UPDATE) if !idx.primaryKey.forall(effectiveInsertCols.contains) =>
              Left(
                ElasticError(
                  message =
                    s"INSERT must include all primary key columns [${idx.primaryKey.mkString(",")}] when using ON CONFLICT DO UPDATE",
                  operation = Some("insertByQuery"),
                  index = Some(index),
                  statusCode = Some(400)
                )
              )
            case Right(BulkAction.CREATE) if unfilled.nonEmpty =>
              Left(
                ElasticError(
                  message =
                    s"ON CONFLICT names the primary key column(s) [${unfilled.mkString(",")}], which " +
                    "the INSERT does not give and the table does not fill: add them to the INSERT.",
                  operation = Some("insertByQuery"),
                  index = Some(index),
                  statusCode = Some(400)
                )
              )
            case other => other
          }
        checked.toTry
      }

      // 3.d Validate SELECT columns for INSERT ... AS SELECT
      _ <- Future.fromTry {
        parsed.values match {

          // INSERT ... VALUES → rien à valider
          case Right(_) =>
            Right(()).toTry

          // INSERT ... AS SELECT
          case Left(single: SingleSearch) =>
            val selectCols = single.select.fields.map { f =>
              f.fieldAlias.map(_.alias).getOrElse(f.sourceField)
            }

            // Vérifier que toutes les colonnes de l'INSERT sont présentes dans le SELECT
            val missing = effectiveInsertCols.filterNot(selectCols.contains)

            // A-38 -- a COMPUTED-ONLY SELECT fetches no `_source` (`SingleSearch.sourceless`, the
            // predicate both bridges' source filter reads), so its rows hold only its columns: a
            // target key it does not project would be read from nowhere (`_id` "", every row on
            // one document, no partition suffix). Refused by name before any write; a SELECT with
            // a plain column keeps its outcome.
            lazy val missingKeys: Seq[String] =
              if (!single.sourceless) Nil
              else
                (idx.primaryKey ++ idx.partitionBy.map(_.column)).distinct
                  .filterNot(effectiveInsertCols.contains)

            if (missing.nonEmpty)
              Left(
                ElasticError(
                  message =
                    s"INSERT columns [${effectiveInsertCols.mkString(",")}] must all be present in SELECT output columns [${selectCols
                      .mkString(",")}]. Missing: ${missing.mkString(",")}",
                  operation = Some("insertByQuery"),
                  index = Some(index),
                  statusCode = Some(400)
                )
              ).toTry
            else if (missingKeys.nonEmpty)
              Left(
                ElasticError(
                  message =
                    s"INSERT INTO $index ... SELECT computes every column it writes, so it must project the target's key column(s) " +
                    s"[${missingKeys.mkString(",")}] (PRIMARY KEY / PARTITION BY): a computed-only SELECT reads no other column " +
                    "of the source documents. Add them to the SELECT.",
                  operation = Some("insertByQuery"),
                  index = Some(index),
                  statusCode = Some(400)
                )
              ).toTry
            else
              Right(()).toTry

          case Left(_) =>
            Left(
              ElasticError(
                message = "INSERT AS SELECT requires a SELECT statement",
                operation = Some("insertByQuery"),
                index = Some(index),
                statusCode = Some(400)
              )
            ).toTry
        }
      }

      // 4. Derive bulk options -- the key in its DECLARED order, which is the order of the values in
      // the `_id` the table's pipeline writes (`CompositeKey`): a plain `Set` loses it past 4 columns
      idKey = idx.primaryKey match {
        case Nil => None
        case pk  => Some(ListSet(pk: _*))
      }
      suffixKey = idx.partitionBy.map(_.column)
      suffixPattern = idx.partitionBy.flatMap(_.dateFormats.headOption)

      // 5. Build source of documents
      source <- parsed.values match {
        // TF-2c (A-13) -- a CREATE TABLE ... AS SELECT's rows, read and their key checked before
        // any DDL (`TableExecutor`): bulked as they are, no second search
        case Left(_: SingleSearch) if checked.isDefined =>
          val documents = checked.get
          Future.successful(Source.fromIterator(() => documents.iterator))
        // TF-2c (A-3) -- an AGGREGATION's rows into a target with a template PRIMARY KEY: its NULL
        // group answers a row whose key is NULL, which the template `_id` cannot hold. Checked on
        // every row before the first bulk item ([[keyedAggregationDocuments]]): refused with HTTP
        // 400 naming the column, nothing written, as DuckDB refuses the statement
        case Left(single: SingleSearch) if IndicesApi.checksNullKeys(single, idx) =>
          keyedAggregationDocuments(single, idx).flatMap {
            case Right(documents) =>
              Future.successful(Source.fromIterator(() => documents.iterator))
            case Left(column) =>
              Future.failed(
                ElasticError(
                  message =
                    s"INSERT INTO $index ... SELECT answers a row with no value for its primary " +
                    s"key column '$column' (a GROUP BY answers one row for its NULL key): a " +
                    "document key cannot be NULL, so nothing was written. Filter that row out " +
                    "of the SELECT (WHERE ... IS NOT NULL).",
                  operation = Some("insertByQuery"),
                  index = Some(index),
                  statusCode = Some(400)
                )
              )
          }
        case values =>
          Future.fromTry((values match {

            // INSERT … VALUES
            case Right(_) =>
              parsed.toJson match {
                case Some(jsonNode) =>
                  val arrayNode = jsonNode.asInstanceOf[ArrayNode]
                  val docs: Seq[JsonNode] = arrayNode.elements().asScala.toSeq
                  // a NULL key is refused before any row is written, as DuckDB refuses the
                  // statement; a key column that is not listed may be the pipeline's to fill
                  // (DEFAULT, SCRIPT), and a NULL-aware key stores its NULL
                  val keys =
                    if (idx.keyForm == CompositeKey.Form.NullAware) Array.empty[String]
                    else idx.primaryKey.filter(parsed.cols.contains).toArray
                  docs.collectFirst(
                    Function.unlift((doc: JsonNode) => IndicesApi.nullKeyOf(doc, keys))
                  ) match {
                    case Some(column) =>
                      Left(
                        ElasticError(
                          message =
                            s"INSERT INTO $index ... VALUES gives no value for its primary key " +
                            s"column '$column': a document key cannot be NULL, so nothing was " +
                            "written. Give the column a value.",
                          operation = Some("insertByQuery"),
                          index = Some(index),
                          statusCode = Some(400)
                        )
                      )
                    case None =>
                      Right(Source.fromIterator(() => docs.map(_.toString).toIterator))
                  }
                case None =>
                  Left(
                    ElasticError(
                      message = "Invalid INSERT ... VALUES clause",
                      operation = Some("insertByQuery"),
                      index = Some(index),
                      statusCode = Some(400)
                    )
                  )
              }

            // INSERT … AS SELECT
            case Left(single: SingleSearch) =>
              // SCHEMA-12 (D13): the rows become DOCUMENTS, written in main's shape -- the marker
              // of the document plan: `scroll` reads the rows the query answers (`RowRoute`).
              // TF-1e (D3): with the target's date tree, from the index loaded above (no request
              // added), so a text is written as a date where the target indexes one
              implicit val context: ConversionContext = DocumentContext(WriteDates.target(idx))
              Right(
                scroll(single).map { case (row, _) =>
                  // Even with `elastic.include-document-id` enabled, the id column must never be
                  // written into the target documents' _source.
                  val jsonNode: JsonNode = row - ElasticConversion.DocumentIdField
                  jsonNode.toString
                }
              )

            case Left(_) =>
              Left(
                ElasticError(
                  message = "INSERT AS SELECT requires a SELECT statement",
                  operation = Some("insertByQuery"),
                  index = Some(index),
                  statusCode = Some(400)
                )
              )
          }).toTry)
      }

      // 6. Bulk insert -- each row's `_id` as the table's pipeline writes it, so an upsert
      // addresses the document it stored
      destination = destinationOf(action)
      bulkResult <- bulkWithResultOf[String](
        items = source,
        toDocument = identity,
        indexKey = Some(destination),
        idKey = idKey,
        suffixDateKey = suffixKey,
        suffixDatePattern = suffixPattern,
        action = action,
        parentIdKey = None,
        callbacks = BulkCallbacks.default,
        keyForm = idx.keyForm
      )(BulkOptions(defaultIndex = destination, disableRefresh = !refresh), system)

    } yield bulkResult
  }

  /** Where the rows written into `index`, loaded as `read`, are sent.
    *
    * Elasticsearch 6 loses the pipeline of the table for an update sent through an alias, MEASURED
    * on 6.8.23: refused beside a row that is no update (`pipeline with id [null] does not exist`),
    * and written without it else. A row sent so names the index behind the alias, but where
    *   - the alias routes its writes, or takes none (`is_write_index`);
    *   - the table is partitioned: its rows go to `<name>-<date>`, and the index behind the alias
    *     is one of its partitions;
    *   - nothing is lost: an upsert (every row an update) of a table whose pipeline writes no more
    *     than the `_id`, which the update carries. A user may have rights on the alias alone.
    */
  private def sentTo(index: String, read: Index, action: BulkAction.BulkAction): String = {
    def writesMoreThanTheKey(pipeline: String): Boolean =
      executeGetPipeline(pipeline) match {
        case ElasticSuccess(Some(json)) =>
          scala.util
            .Try(IngestPipeline(pipeline, json).processors.exists(_.column != "_id"))
            .getOrElse(true)
        case ElasticSuccess(None) => false
        // it may not be read: what the table declares
        case _ => read.schema.columns.exists(c => c.defaultValue.isDefined || c.script.isDefined)
      }
    def losesThePipeline: Boolean =
      action != BulkAction.UPDATE ||
      read.schema.defaultPipelineName.exists(writesMoreThanTheKey)
    def takesItsRows(behind: String): Boolean =
      executeGetIndex(index) match {
        case ElasticSuccess(Some(json)) =>
          val alias = mapper.readTree(json).path(behind).path("aliases").path(index)
          !alias.has("index_routing") && alias.path("is_write_index").asBoolean(true)
        case _ => false
      }
    read.resolvedFrom match {
      case Some(behind)
          if action != BulkAction.INDEX && read.schema.partitionBy.isEmpty &&
            dateDialectVersion.exists(ElasticsearchVersion.isEs6) && losesThePipeline &&
            takesItsRows(behind) =>
        behind
      case _ => index
    }
  }

  /** Copy documents from files into an index.
    *
    * @param source
    *   - the source file path (can be local or remote)
    * @param target
    *   - the target index name
    * @param doUpdate
    *   - true to update existing documents, false to replace them
    * @param fileFormat
    *   - optional file format (if not provided, will be inferred from file extension)
    * @return
    *   the number of documents inserted/updated
    */
  def copyInto(
    source: String,
    target: String,
    doUpdate: Boolean,
    fileFormat: Option[FileFormat] = None,
    hadoopConf: Option[Configuration] = None
  )(implicit
    system: ActorSystem
  ): Future[ElasticResult[DmlResult]] =
    copyIntoOf(
      source,
      target,
      if (doUpdate) Some(OnConflict(None, doUpdate = true)) else None,
      fileFormat,
      hadoopConf
    )

  /** [[copyInto]] with the ON CONFLICT clause of the `COPY INTO` statement, which a Boolean cannot
    * hold: no clause replaces a stored row, `DO NOTHING` leaves it ([[IndicesApi.actionOf]]).
    */
  private[client] def copyIntoOf(
    source: String,
    target: String,
    onConflict: Option[OnConflict],
    fileFormat: Option[FileFormat],
    hadoopConf: Option[Configuration]
  )(implicit
    system: ActorSystem
  ): Future[ElasticResult[DmlResult]] = {
    implicit val ec: ExecutionContext = system.dispatcher

    val result = for {
      // 1. Validate target index
      _ <- Future.fromTry(
        validateIndexName(target)
          .toLeft(())
          .left
          .map(err =>
            err.copy(
              operation = Some("copyInto"),
              statusCode = Some(400),
              index = Some(target)
            )
          )
          .toTry
      )

      // 2 Load target metadata
      read <- Future.fromTry(getIndex(target).toEither.flatMap {
        case Some(i) => Right(i)
        case None =>
          Left(ElasticError.notFound(target, "copyInto"))
      }.toTry)
      idx = read.schema

      // 2.b How the rows are sent, the ON CONFLICT clause checked before the file is opened
      action <- Future.fromTry(IndicesApi.actionOf(onConflict, idx).toTry)

      // 3. Derive bulk options -- the key in its declared order (see `runInsertByQuery`)
      idKey = idx.primaryKey match {
        case Nil => None
        case pk  => Some(ListSet(pk: _*))
      }
      suffixKey = idx.partitionBy.map(_.column)
      suffixPattern = idx.partitionBy.flatMap(_.dateFormats.headOption)

      // 4. Bulk file copy -- each row's `_id` as the table's pipeline writes it (see
      // `runInsertByQuery`)
      destination = sentTo(target, read, action)
      bulkResult <- bulkFromFileOf(
        filePath = source,
        indexKey = Some(destination),
        idKey = idKey,
        suffixDateKey = suffixKey,
        suffixDatePattern = suffixPattern,
        action = action,
        parentIdKey = None,
        callbacks = BulkCallbacks.default,
        bufferSize = 500,
        validateJson = true,
        skipInvalid = true,
        format = fileFormat.getOrElse(Unknown),
        hadoopConf = Some(hadoopConf.getOrElse(file.HadoopConfigurationFactory.forPath(source))),
        keyForm = idx.keyForm
      )(BulkOptions(defaultIndex = destination), system)

    } yield bulkResult

    result
      .map(r => ElasticSuccess(DmlResult(inserted = r.successCount, rejected = r.failedCount)))
      .recover {
        case e: ElasticError =>
          ElasticFailure(
            e.copy(
              operation = Some("copyInto"),
              index = Some(target)
            )
          )
        case e =>
          ElasticFailure(
            ElasticError(
              message = e.getMessage,
              operation = Some("copyInto"),
              index = Some(target),
              cause = Some(e),
              statusCode = statusOrServerError(e)
            )
          )
      }
  }

  /** Parse a query for update, determining if it's SQL or JSON.
    *
    * @param index
    *   - the name of the index to update
    * @param query
    *   - the query (SQL or JSON)
    * @return
    *   either the parsed SQL Update statement or the validated JSON query
    */
  private def parseQueryForUpdate(
    index: String,
    query: String
  ): ElasticResult[Either[Update, String]] = {
    val trimmed = query.trim.toUpperCase
    val isSql = trimmed.startsWith("UPDATE")
    if (isSql) {
      logger.info(s"Processing SQL query for updateByQuery on index '$index': $query")

      Parser(query) match {
        case Left(err) =>
          ElasticFailure(
            ElasticError(
              // #250 AD-10 - carry the cause. It is set ONLY by `Parser.apply`'s NonFatal
              // boundary catch (a fault raised BELOW the grammar, in the AST update pass), and
              // `ElasticError extends Throwable(message, cause.orNull)`, so this is the only
              // stack trace an internal parser fault ever produces. A grammar rejection leaves it
              // None. Before #250 this site took a raw throw instead.
              operation = Some("updateByQuery"),
              cause = err.cause,
              statusCode = Some(400),
              index = Some(index),
              message = s"Invalid SQL query: ${err.msg}"
            )
          )

        case Right(statement) =>
          statement match {

            case updateStmt: Update =>
              if (updateStmt.table != index)
                ElasticFailure(
                  sqlErrorFor(
                    operation = "updateByQuery",
                    index = index,
                    message =
                      s"SQL query index '${updateStmt.table}' does not match provided index '$index'"
                  )
                )
              else
                ElasticSuccess(Left(updateStmt))

            case search: SingleSearch =>
              val tables = search.from.tables
              if (tables.size != 1 || tables.head.name != index)
                ElasticFailure(
                  sqlErrorFor(
                    operation = "updateByQuery",
                    index = index,
                    message =
                      s"SQL query index '${tables.map(_.name).mkString(",")}' does not match provided index '$index'"
                  )
                )
              else {
                implicit val timestamp: Long = System.currentTimeMillis()
                resolveDmlWithSchema(
                  search.copy(deleteByQuery = false),
                  "updateByQuery"
                ) match {
                  case Right(resolved) =>
                    val query: String = resolved
                    logger.info(s"✅ Converted SQL search query to JSON for updateByQuery: $query")
                    ElasticSuccess(Right(query))
                  case Left(error) => ElasticFailure(error)
                }
              }

            case _ =>
              ElasticFailure(
                sqlErrorFor(
                  operation = "updateByQuery",
                  index = index,
                  message = s"Invalid SQL query for updateByQuery"
                )
              )
          }
      }
    } else {
      logger.info(s"Processing JSON query for updateByQuery on index '$index': $query")
      ElasticSuccess(Right(query))
    }
  }

  /** Parse a query for deletion, determining if it's SQL or JSON.
    *
    * @param index
    *   - the name of the index to delete from
    * @param query
    *   - the query (SQL or JSON)
    * @return
    *   the validated JSON query
    */
  private def parseQueryForDeletion(index: String, query: String): Either[ElasticError, String] = {
    val trimmed = query.trim.toUpperCase
    val isSql = trimmed.startsWith("SELECT") ||
      trimmed.startsWith("DELETE") ||
      trimmed.startsWith("WITH")
    if (isSql) parseSqlQueryForDeletion(index, query)
    else parseJsonQueryForDeletion(index, query)
  }

  /** Validate a JSON query for deletion.
    *
    * @param index
    *   - the name of the index to delete from
    * @param query
    *   - the JSON query
    * @return
    *   the validated JSON query
    */
  private def parseJsonQueryForDeletion(
    index: String,
    query: String
  ): Either[ElasticError, String] = {
    validateJson("deleteByQuery", query) match {
      case None =>
        logger.info(s"Processing JSON query for deleteByQuery on index '$index': $query")
        Right(query)

      case Some(err) =>
        Left(
          err.copy(
            operation = Some("deleteByQuery"),
            statusCode = Some(400),
            index = Some(index),
            message = s"Invalid JSON query: ${err.message}"
          )
        )
    }
  }

  /** Parse an SQL query for deletion and convert it to Elasticsearch JSON.
    *
    * @param index
    *   - the name of the index to delete from
    * @param query
    *   - the SQL query
    * @return
    *   the Elasticsearch JSON query
    */
  private def parseSqlQueryForDeletion(
    index: String,
    query: String
  ): Either[ElasticError, String] = {
    logger.info(s"Processing SQL query for deleteByQuery on index '$index': $query")

    Parser(query) match {
      case Left(err) =>
        Left(
          ElasticError(
            // #250 AD-10 - see the updateByQuery site above.
            operation = Some("deleteByQuery"),
            cause = err.cause,
            statusCode = Some(400),
            index = Some(index),
            message = s"Invalid SQL query: ${err.msg}"
          )
        )

      case Right(statement) =>
        statement match {

          case deleteStmt: Delete =>
            if (deleteStmt.table.name != index)
              Left(
                sqlErrorFor(
                  operation = "deleteByQuery",
                  index = index,
                  message =
                    s"SQL query index '${deleteStmt.table.name}' does not match provided index '$index'"
                )
              )
            else
              deleteStmt.where match {
                case None =>
                  logger.info(
                    s"SQL delete query has no WHERE clause, deleting all documents from index '$index'"
                  )
                  Right("""{"query": {"match_all": {}}}""")

                case Some(where) =>
                  implicit val timestamp: Long = System.currentTimeMillis()
                  resolveDmlWithSchema(
                    SingleSearch(
                      from = From(tables = Seq(deleteStmt.table)),
                      where = Some(where),
                      deleteByQuery = true
                    ),
                    "deleteByQuery"
                  ).map { resolved =>
                    val search: String = resolved
                    logger.info(
                      s"✅ Converted SQL delete query to search for deleteByQuery: $search"
                    )
                    search
                  }
              }

          case search: SingleSearch =>
            val tables = search.from.tables
            if (tables.size != 1 || tables.head.name != index)
              Left(
                sqlErrorFor(
                  operation = "deleteByQuery",
                  index = index,
                  message =
                    s"SQL query index '${tables.map(_.name).mkString(",")}' does not match provided index '$index'"
                )
              )
            else {
              implicit val timestamp: Long = System.currentTimeMillis()
              resolveDmlWithSchema(search.copy(deleteByQuery = true), "deleteByQuery").map {
                resolved =>
                  val query: String = resolved
                  logger.info(s"✅ Converted SQL search query to search for deleteByQuery: $query")
                  query
              }
            }

          case _ =>
            Left(
              sqlErrorFor(
                operation = "deleteByQuery",
                index = index,
                message = s"Invalid SQL query for deleteByQuery"
              )
            )
        }
    }
  }

  /** Open an index if it is closed, returning a function to restore its state.
    *
    * @param index
    *   - the name of the index to open if needed
    * @return
    *   a tuple containing a boolean indicating if the index was opened and a function to restore
    *   its state
    */
  private def openIfNeeded(
    index: String
  ): Either[ElasticError, (Boolean, () => ElasticResult[Boolean])] = {
    for {
      // Detect initial state
      isClosed <- isIndexClosed(index).toEither

      // Open only if needed
      _ <- if (isClosed) openIndex(index).toEither else Right(())
      _ <- if (isClosed) waitForShards(index).toEither else Right(())

    } yield {
      val restore = () =>
        if (isClosed) closeIndex(index)
        else ElasticSuccess(true)

      (isClosed, restore)
    }
  }

  /** Resolve the final ingest pipeline to use for updateByQuery, merging user and SQL pipelines if
    * needed.
    *
    * @param user
    *   - optional user-provided ingest pipeline
    * @param sql
    *   - optional SQL-derived ingest pipeline
    * @param elasticVersion
    *   - Elasticsearch version
    * @return
    *   a tuple containing the final pipeline id to use (if any) and a boolean indicating if the
    *   pipeline is temporary and must be deleted after use
    */
  private def resolveFinalPipeline(
    user: Option[IngestPipeline],
    sql: Option[IngestPipeline],
    elasticVersion: String
  ): ElasticResult[(Option[String], Boolean)] = {

    (user, sql) match {

      // No pipeline
      case (None, None) =>
        ElasticSuccess((None, false))

      // User pipeline only
      case (Some(u), None) =>
        ElasticSuccess((Some(u.name), false))

      // Only SQL pipeline → temporary pipeline
      case (None, Some(sqlPipe)) =>
        val tmpId = s"_tmp_update_${System.nanoTime()}"
        val json =
          if (ElasticsearchVersion.isEs6(elasticVersion)) {
            sqlPipe
              .copy(
                processors = sqlPipe.processors.map { processor =>
                  GenericProcessor(
                    processorType = processor.processorType,
                    properties =
                      processor.properties.filterNot(_._1 == "description").filterNot(_._1 == "if")
                  )
                }
              )
              .json
          } else {
            sqlPipe
              .copy(
                processors = sqlPipe.processors.map { processor =>
                  GenericProcessor(
                    processorType = processor.processorType,
                    properties = processor.properties.filterNot(_._1 == "if")
                  )
                }
              )
              .json
          }
        logger.info(s"Creating temporary pipeline for updateByQuery: $json")
        createPipeline(tmpId, json) match {
          case ElasticSuccess(_) => ElasticSuccess((Some(tmpId), true))
          case ElasticFailure(e) => ElasticFailure(e)
        }

      // Merge user + SQL pipeline → temporary pipeline
      case (Some(u), Some(sqlPipe)) =>
        val merged = u.merge(sqlPipe)
        val tmpId = s"_tmp_update_${System.nanoTime()}"
        val json =
          if (ElasticsearchVersion.isEs6(elasticVersion)) {
            merged
              .copy(
                processors = merged.processors.map { processor =>
                  GenericProcessor(
                    processorType = processor.processorType,
                    properties =
                      processor.properties.filterNot(_._1 == "description").filterNot(_._1 == "if")
                  )
                }
              )
              .json
          } else {
            merged
              .copy(
                processors = merged.processors.map { processor =>
                  GenericProcessor(
                    processorType = processor.processorType,
                    properties = processor.properties.filterNot(_._1 == "if")
                  )
                }
              )
              .json
          }
        logger.info(s"Creating merged temporary pipeline for updateByQuery: $json")
        createPipeline(tmpId, json) match {
          case ElasticSuccess(_) => ElasticSuccess((Some(tmpId), true))
          case ElasticFailure(e) => ElasticFailure(e)
        }
    }
  }

  /** Parse an SQL INSERT query.
    *
    * Also the parse of a `CREATE TABLE … AS SELECT`'s population statement, which `TableExecutor`
    * judges before it touches the target and then runs through the AST [[insertByQuery]]
    * (TF-2d-F6): one parse, one statement.
    *
    * @param index
    *   - the name of the index to insert into
    * @param query
    *   - the SQL INSERT query
    * @return
    *   the parsed Insert statement
    */
  private[client] def parseInsertQuery(
    index: String,
    query: String
  ): ElasticResult[Insert] = {

    Parser(query) match {
      case Left(err) =>
        ElasticFailure(
          ElasticError(
            // #250 AD-10 - see the updateByQuery site above.
            operation = Some("insertByQuery"),
            cause = err.cause,
            statusCode = Some(400),
            index = Some(index),
            message = s"Invalid SQL: ${err.msg}"
          )
        )

      case Right(insert: Insert) =>
        if (insert.table != index)
          ElasticFailure(
            ElasticError(
              operation = Some("insertByQuery"),
              statusCode = Some(400),
              index = Some(index),
              message = s"SQL table '${insert.table}' does not match index '$index'"
            )
          )
        else
          insert.validate() match {
            case Left(msg) =>
              ElasticFailure(
                ElasticError(
                  operation = Some("insertByQuery"),
                  statusCode = Some(400),
                  index = Some(index),
                  message = msg
                )
              )
            case Right(_) =>
              ElasticSuccess(insert)
          }

      case Right(_) =>
        ElasticFailure(
          ElasticError(
            operation = Some("insertByQuery"),
            statusCode = Some(400),
            index = Some(index),
            message = "Only INSERT statements are allowed"
          )
        )
    }
  }

  private def sqlErrorFor(operation: String, index: String, message: String): ElasticError =
    ElasticError(
      operation = Some(operation),
      statusCode = Some(400),
      index = Some(index),
      message = message
    )

  // ================================================================================
  // IMPLICIT CONVERSIONS
  // ================================================================================

  /** Implicit conversion of an SQL query to Elasticsearch JSON. Used for query serialization.
    *
    * @param sqlSearch
    *   the SQL search request to convert
    * @return
    *   JSON string representation of the query
    */
  private[client] implicit def singleSearchToJsonQuery(sqlSearch: SingleSearch)(implicit
    timestamp: Long,
    contextType: PainlessContextType = PainlessContextType.Query
  ): String

  // ========================================================================
  // METHODS TO IMPLEMENT
  // ========================================================================

  private[client] def executeCreateIndex(
    index: String,
    settings: String,
    mappings: Option[String],
    aliases: Seq[TableAlias]
  ): ElasticResult[Boolean]

  private[client] def executeGetIndex(index: String): ElasticResult[Option[String]]

  /** SCHEMA-7 (D7) -- `GET <source>/_field_caps?fields=*`, its raw JSON body: the field types a
    * user who may search `source` reads even when its mapping is refused to him (403 mapped to
    * `statusCode = Some(403)` by the client). The default answers a 501 failure -- the fallback is
    * absent -- so a client that does not implement it, and every test stub, keeps compiling.
    */
  private[client] def executeFieldCaps(source: String): ElasticResult[Option[String]] =
    ElasticFailure(
      ElasticError(
        message = s"_field_caps is not implemented by ${getClass.getSimpleName}",
        statusCode = Some(501),
        index = Some(source),
        operation = Some("fieldCaps")
      )
    )

  /** `PUT <source>/_clone/<target>` with `body` as it is, its JSON nulls included (they reset a
    * setting of the source): whether it was acknowledged AND the shards of `target` are active. The
    * default answers a 501 failure: Elasticsearch 6 has no `_clone`, and the caller copies the
    * documents instead.
    */
  private[client] def executeCloneIndex(
    source: String,
    target: String,
    body: String
  ): ElasticResult[Boolean] =
    ElasticFailure(
      ElasticError(
        message = s"_clone is not implemented by ${getClass.getSimpleName}",
        statusCode = Some(501),
        index = Some(target),
        operation = Some("cloneIndex")
      )
    )

  private[client] def executeDeleteIndex(index: String): ElasticResult[Boolean]

  private[client] def executeCloseIndex(index: String): ElasticResult[Boolean]

  private[client] def executeOpenIndex(index: String): ElasticResult[Boolean]

  private[client] def executeReindex(
    sourceIndex: String,
    targetIndex: String,
    refresh: Boolean,
    pipeline: Option[String]
  ): ElasticResult[(Boolean, Option[Long])]

  private[client] def executeIndexExists(index: String): ElasticResult[Boolean]

  private[client] def executeDeleteByQuery(
    index: String,
    query: String,
    refresh: Boolean
  ): ElasticResult[Long]

  private[client] def executeIsIndexClosed(index: String): ElasticResult[Boolean]

  private[client] def waitForShards(
    index: String,
    status: String = "yellow",
    timeout: Int = 30
  ): ElasticResult[Unit] = {
    // Default implementation does nothing
    ElasticSuccess(())
  }

  private[client] def executeUpdateByQuery(
    index: String,
    query: String,
    pipelineId: Option[String],
    refresh: Boolean
  ): ElasticResult[Long]
}

object IndicesApi {

  /** How a write into `target` sends its rows, given its ON CONFLICT clause: `DO UPDATE` updates
    * the row stored under the same PRIMARY KEY, `DO NOTHING` leaves it as it is, no clause replaces
    * it. `Left` where the clause names other columns than that key, in any order: a table compares
    * its rows by nothing else, and would answer as if the clause had not named them.
    *
    * A table without a PRIMARY KEY has no row a new one conflicts with: `DO NOTHING` takes every
    * row there, and a clause that needs a key is refused.
    */
  private[client] def actionOf(
    onConflict: Option[OnConflict],
    target: Schema
  ): Either[ElasticError, BulkAction.BulkAction] = {
    val key = target.primaryKey
    def refused(message: String): Either[ElasticError, BulkAction.BulkAction] =
      Left(ElasticError(message = message, statusCode = Some(400)))
    onConflict match {
      case None => Right(BulkAction.INDEX)
      case Some(clause) if key.isEmpty =>
        if (clause.doUpdate || clause.target.isDefined)
          refused(
            s"ON CONFLICT needs the PRIMARY KEY of ${target.name}, which has none: leave the " +
            "clause out to insert every row, or create the table with a PRIMARY KEY."
          )
        else Right(BulkAction.INDEX)
      case Some(clause) if !clause.target.forall(target.isKeyedBy) =>
        refused(
          s"Conflict target columns [${clause.target.toSeq.flatten.mkString(",")}] must match " +
          s"primary key [${key.mkString(",")}]: name these columns, or leave the columns out."
        )
      case Some(clause) => Right(if (clause.doUpdate) BulkAction.UPDATE else BulkAction.CREATE)
    }
  }

  /** TF-2c (A-3, A-13) -- THE condition under which the rows `single` writes into `target` are read
    * and their key checked before any is written ([[IndicesApi#keyedAggregationDocuments]]): an
    * AGGREGATION (its NULL group answers a row whose key is NULL) into a table with a PRIMARY KEY
    * whose `_id` is the template's. Read by `INSERT ... SELECT` and by `CREATE TABLE ... AS SELECT`
    * alike (#292); a SELECT of hits keeps main's streamed route.
    *
    * Amendment 2 -- a NULL-aware key (`Table.nullAwareKey`, the decision its pipeline reads) gives
    * a NULL component an `_id` of its own, its script's, which `BulkApi` builds too
    * (`CompositeKey.idOf`): such a target stores the NULL group's row, streamed as a SELECT's.
    */
  private[client] def checksNullKeys(single: SingleSearch, target: Schema): Boolean =
    target.primaryKey.nonEmpty && !single.returnsRows && target.nullAwareKey.isEmpty

  /** TF-2c (A-3) -- the first primary key column `document` holds no value for (NULL, or no such
    * field), read as the `_id` is (`CompositeKey.idOf`): the top-level field of that name, else,
    * for a dotted one, the value along its path. `None` when it holds them all. One field lookup
    * per key column, on the document the row is written as: never a lookup in the row itself, which
    * is linear in its columns.
    */
  private[client] def nullKeyOf(document: JsonNode, keys: Array[String]): Option[String] = {
    var missing: Option[String] = None
    var i = 0
    while (missing.isEmpty && i < keys.length) {
      var value = document.get(keys(i))
      if (value == null && keys(i).indexOf('.') > 0) {
        val path = keys(i).split('.')
        value = document
        var j = 0
        while (value != null && j < path.length) {
          value = value.get(path(j))
          j += 1
        }
      }
      if (value == null || value.isNull) missing = Some(keys(i))
      i += 1
    }
    missing
  }

  /** A failure that says nothing of the request's effect: the connection was lost, or timed out,
    * after it was sent (no HTTP status). A connection refused sent nothing.
    */
  private[client] def answerLost(error: ElasticError): Boolean =
    error.statusCode.isEmpty && {
      val causes = Iterator
        .iterate[Throwable](error.cause.orNull)(_.getCause)
        .take(10)
        .takeWhile(_ != null)
        .toList
      causes.exists(_.isInstanceOf[java.io.IOException]) &&
      !causes.exists(_.isInstanceOf[java.net.ConnectException])
    }

  /** A FROM expression that names several indices: a `*` wildcard or a comma list. */
  private[client] def isPattern(source: String): Boolean =
    app.softnetwork.elastic.sql.query.Table.isPattern(source)

  /** SCHEMA-17 (A-163 b) -- a FROM expression every comma part of which holds a `*`: one that
    * matches no index is searched as Elasticsearch's `allow_no_indices` answers it, 0 rows, never a
    * 404 -- a concrete part matching no index is the search's 404 (`ignore_unavailable = false`).
    *
    * TF-2d-F6 -- an EXCLUSION part (`-logs-old`) names no index, so it keeps the expression one of
    * wildcards only, read as Elasticsearch reads it (`IndexNameExpressionResolver`): a `-` part
    * excludes only after a wildcard part, so the FIRST part must be a wildcard (`-x,e*` names the
    * index `-x`). Before, `describe` answered `e*,-e1` matching no index with a concrete part's 404
    * where the search answers 0 rows -- a refusal a `CREATE TABLE … AS SELECT`, which judges its
    * population in describe's mode, would have inherited.
    */
  private[client] def wildcardsOnly(source: String): Boolean = {
    val parts = source.split(",").map(_.trim)
    parts.headOption.exists(first => first.contains("*") && !exclusion(first)) &&
    parts.forall(part => part.contains("*") || exclusion(part))
  }

  /** TF-2d-F6 -- a FROM expression holding an EXCLUSION part, wherever it stands: the pattern read
    * sends no `GET` for it (`fetchPatternSchema` refuses a `-` part client-side), so only
    * `_field_caps` asks Elasticsearch which indices it matches -- its failure is the lookup's
    * (`loadQuerySchema`).
    */
  private[client] def hasExclusion(source: String): Boolean =
    source.split(",").exists(part => exclusion(part.trim))

  /** An exclusion part of a FROM expression, as Elasticsearch writes one (`-logs-old`): ONE test
    * for [[wildcardsOnly]] and [[hasExclusion]] (#292).
    */
  private def exclusion(part: String): Boolean = part.startsWith("-")

  /** SCHEMA-7 (D7) -- a cache entry typed from `_field_caps`, which types a query and never DDL. */
  private[client] def fromFieldCaps(entry: CachedSchema): Boolean =
    entry.schema.tableType == app.softnetwork.elastic.sql.schema.TableType.FieldCapabilities

  /** THE rule for the cached keys an index's change reaches beyond its own (#292): the PATTERN and
    * LIST keys among `keys` that match `index` ([[patternMatches]]). Both maps an elasticsql DDL
    * statement refreshes read it -- the schema cache (`invalidatePatternsOf`) and the remembered
    * 404 misses ([[SearchApi.forgetSchemaMissesOf]]) -- so the two never disagree on what `CREATE
    * TABLE logs-1` makes stale. A pattern is never the subject of a DDL statement: its own entry,
    * written through `updateSchema(<pattern>, …)`, reaches no other key.
    */
  private[client] def patternKeysReading(keys: Iterable[String], index: String): List[String] =
    if (isPattern(index)) Nil
    else keys.filter(key => isPattern(key) && patternMatches(key, index)).toList

  /** Does the FROM expression `parts` (its names and patterns, `a, b` and `logs_*,-logs_1` alike)
    * read `index`: one of them names or matches it, and none EXCLUDES it?
    */
  private[client] def reads(parts: Seq[String], index: String): Boolean =
    parts.exists(patternMatches(_, index)) &&
    !parts.exists(p => p.startsWith("-") && patternMatches(p.drop(1), index))

  /** Does the index `pattern` -- a comma list of names and `*` wildcards, as Elasticsearch reads
    * one -- match `index`? An EXCLUSION (`-logs-old`) is not read: a pattern that matches `index`
    * through another part is matched, and one matched only through a part an exclusion would remove
    * is matched too -- reading a mapping again costs one request, serving it stale a wrong type.
    */
  private[client] def patternMatches(pattern: String, index: String): Boolean =
    pattern.split(",").iterator.map(_.trim).filter(p => p.nonEmpty && !p.startsWith("-")).exists {
      part =>
        part
          .split("\\*", -1)
          .map(java.util.regex.Pattern.quote)
          .mkString(".*")
          .r
          .pattern
          .matcher(index)
          .matches()
    }
}
