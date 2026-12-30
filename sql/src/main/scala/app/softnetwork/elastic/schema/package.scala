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

package app.softnetwork.elastic

import app.softnetwork.elastic.sql.{
  BooleanValue,
  ObjectValue,
  ObjectValues,
  StringValue,
  StringValues,
  Value
}
import app.softnetwork.elastic.sql.`type`.{SQLTypeUtils, SQLTypes}
import app.softnetwork.elastic.sql.schema.{
  Column,
  CompositeKey,
  DateIndexNameProcessor,
  IngestPipelineType,
  IngestProcessor,
  PartitionDate,
  PrimaryKeyProcessor,
  Schema,
  ScriptProcessor,
  SetProcessor,
  Table,
  TableType
}
import app.softnetwork.elastic.sql.serialization._
import app.softnetwork.elastic.sql.time.TimeUnit
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode

import java.security.MessageDigest
import scala.collection.immutable.ListMap
import scala.jdk.CollectionConverters._

package object schema {

  final case class IndexField(
    name: String,
    `type`: String,
    script: Option[ScriptProcessor] = None,
    null_value: Option[Value[_]] = None,
    not_null: Option[Boolean] = None,
    comment: Option[String] = None,
    fields: List[IndexField] = Nil,
    options: ListMap[String, Value[_]] = ListMap.empty,
    lineage: ListMap[String, Seq[(String, String)]] = ListMap.empty // ✅ Added
  ) {
    lazy val ddlColumn: Column = {
      Column(
        name = name,
        dataType = SQLTypes(this),
        script = script,
        multiFields = fields.map(_.ddlColumn),
        defaultValue = null_value,
        notNull = not_null.getOrElse(false),
        comment = comment,
        options = options,
        lineage = lineage // ✅ Added
      )
    }
  }

  object IndexField {

    /** The type of a field elasticsql never DECLARED -- no `_meta` `data_type` -- read off its
      * Elasticsearch mapping type: an index created by a bulk load or Logstash, or a field a bulk
      * load added later to a table elasticsql created (dynamic mapping).
      *
      * 🔴 THE declaration seam (the lead's ruling of 2026-10-05): such a `date` field holds
      * INSTANTS
      * -- Elasticsearch stores every temporal as one, and nobody said it was a calendar date -- so
      * it is a TIMESTAMP, everywhere: DESCRIBE, the type a CTAS declares, comparisons, functions
      * and date arithmetic all read it from here, and an `ALTER TABLE` that writes the table's
      * `_meta` declares it TIMESTAMP, keeping its time. A field elasticsql DECLARED keeps its
      * declaration, a DATE included.
      *
      * ⚠️ Deliberately NOT in `SQLTypes.apply`: that maps a TYPE NAME, the declared `DATE` as well
      * as the mapping's `date`, and story 21.5 learned there that conflating the two rewrites the
      * declaration of every DATE column (`ColumnMetaDiffSpec`). Only this seam knows that no
      * declaration exists.
      */
    private[schema] def undeclaredType(mappingType: String): String =
      if (mappingType == "date") "timestamp" else mappingType

    /** SCHEMA-17 fix R-155 (A-187) -- the declarations of `_meta.columns`, or of a column's
      * `multi_fields`, by name, read ONCE per document (per parent): what a lookup of each field in
      * that `ListMap` answered -- an entry that is not an object declares nothing -- without
      * walking every earlier entry for each field.
      */
    private[schema] def declarations(columns: ObjectValue): Map[String, ObjectValue] =
      columns.value.iterator.collect { case (name, declared: ObjectValue) =>
        name -> declared
      }.toMap

    def apply(name: String, node: JsonNode, _meta: Option[ObjectValue]): IndexField = {
      val declaredType = _meta
        .flatMap {
          case m: ObjectValue =>
            m.value.get("data_type") match {
              case Some(v: StringValue) => Some(v.value)
              case _                    => None
            }
          case _ => None
        }
      val mappedType = Option(node.get("type")).map(_.asText()).getOrElse("object")
      val tpe = declaredType.getOrElse(undeclaredType(mappedType))

      val nullValue =
        Option(node.get("null_value"))
          .flatMap(Value(_))
          .map(Value(_))
          .orElse(_meta.flatMap {
            case m: ObjectValue =>
              m.value.get("default_value") match {
                case Some(v: Value[_]) => Some(v)
                case _                 => None
              }
            case _ => None
          })

      // SCHEMA-17 fix R-155 (A-187): the sub-fields' declarations indexed ONCE for this parent
      val fields_meta: Map[String, ObjectValue] = _meta
        .flatMap {
          case m: ObjectValue =>
            m.value.get("multi_fields") match {
              case Some(f: ObjectValue) => Some(declarations(f))
              case _                    => None
            }
          case _ => None
        }
        .getOrElse(Map.empty)

      // in MAPPING order (SCHEMA-6 D9): a `Set` of the entries, mapped, lost it to a hash order
      val mapped =
        Option(node.get("fields")) // multi-fields
          .orElse(Option(node.get("properties"))) // object/nested fields
          .map(_.properties().asScala.toList.map { entry =>
            val name = entry.getKey
            val value = entry.getValue
            apply(name, value, fields_meta.get(name))
          })
          .getOrElse(Nil)

      // SCHEMA-6 (D9): the sub-fields in the order the column DECLARED them (`_meta.field_order`),
      // a name it does not list after them in mapping order, a listed name the mapping lacks
      // ignored; without the list, the mapping's order (Elasticsearch's sorted `properties`)
      val fields = _meta.flatMap(_.value.get("field_order")) match {
        case Some(order: StringValues) if mapped.nonEmpty =>
          val declared = order.values.map(_.value)
          val byName = mapped.map(f => f.name -> f).toMap
          declared.distinct.flatMap(byName.get).toList ++
          mapped.filterNot(f => declared.contains(f.name))
        case _ => mapped
      }

      // SCHEMA-7 (D2): the mapping's `type` is kept, as an option, exactly when it is not the one
      // elasticsql writes for the field's SQL type -- a type elasticsql never writes (`ip`,
      // `scaled_float`, `date_nanos`, `flattened`, `geo_shape`, ...); no field elasticsql created
      // carries it, but one a DDL `type` option wrote (A-73: a `VARCHAR` mapped `keyword` reads back
      // `keyword`). `Column.mappingType` reads it back: the field's Elasticsearch type for every
      // consumer that turns it into an Elasticsearch-side decision, so an ALTER re-sends the field
      // as it is mapped instead of the `object` its SQL type would give it
      //
      // SCHEMA-17 (A-169): core's keys in the field's `meta` (`FieldMeta`) are core's own copy of
      // the declaration for `_field_caps`, never an option of the column -- `SHOW CREATE TABLE`, a
      // diff and the column's options see the user's keys alone, and no `meta` when only core's
      // were there. Rebuilt entry by entry, so the options keep their order on every Scala version
      val options =
        ListMap(
          extractObject(node, ignoredKeys = Set("type", "null_value", "fields", "properties")).toSeq
            .flatMap { entry =>
              val kept: Option[(String, Value[_])] = entry match {
                case ("meta", meta: ObjectValue) => FieldMeta.userOnly(meta).map(m => "meta" -> m)
                case other                       => Some(other)
              }
              kept
            }: _*
        ) ++
        Some(mappedType)
          .filter(_ != SQLTypeUtils.elasticType(SQLTypes(tpe)))
          .map(kept => "type" -> StringValue(kept))

      val comment = _meta.flatMap {
        case m: ObjectValue =>
          m.value.get("comment") match {
            case Some(c: StringValue) => Some(c.value)
            case _                    => None
          }
        case _ => None
      }

      val notNull = _meta.flatMap {
        case m: ObjectValue =>
          m.value.get("not_null") match {
            case Some(c: BooleanValue) => Some(c.value)
            case Some(c: StringValue)  => Some(c.value.toBoolean)
            case _                     => None
          }
        case _ => None
      }

      val script = _meta.flatMap {
        case m: ObjectValue =>
          m.value.get("script") match {
            case Some(st: ObjectValue) =>
              val map = st.value
              map.get("sql") match {
                case Some(script: StringValue) =>
                  map.get("painless") match {
                    case Some(source: StringValue) =>
                      // 🔴 `materialized` MUST be read back. It is absent from the DDL text by
                      // design (`Column.sql` omits `SCRIPT AS` for it), so `_meta` is its only
                      // carrier; losing it here would re-arm the processor on the next render of a
                      // schema loaded from Elasticsearch -- exactly the diff/ALTER path.
                      val materialized = map.get("materialized") match {
                        case Some(b: BooleanValue) => b.value
                        case Some(v: StringValue)  => v.value.toBoolean
                        case _                     => false
                      }
                      Some(
                        ScriptProcessor(
                          script = script.value,
                          column = name,
                          dataType = SQLTypes(tpe),
                          source = source.value,
                          materialized = materialized
                        )
                      )
                  }
                case _ => None
              }
            case _ => None
          }
        case _ => None
      }

      // ✅ Extract lineage from _meta
      val lineage = _meta
        .flatMap {
          case m: ObjectValue =>
            m.value.get("lineage") match {
              case Some(lin: ObjectValue) =>
                Some(
                  lin.value.flatMap {
                    case (pathId, pathValue: ObjectValues) =>
                      // Parse the chain of (table, column) pairs
                      val chain = pathValue.values.flatMap {
                        case obj: ObjectValue =>
                          val tableOpt = obj.value.get("table") match {
                            case Some(StringValue(t)) => Some(t)
                            case _                    => None
                          }
                          val columnOpt = obj.value.get("column") match {
                            case Some(StringValue(c)) => Some(c)
                            case _                    => None
                          }
                          for {
                            table  <- tableOpt
                            column <- columnOpt
                          } yield (table, column)
                        case _ => None
                      }

                      if (chain.nonEmpty) Some(pathId -> chain)
                      else None

                    case _ => None
                  }
                )
              case _ => None
            }
          case _ => None
        }
        .getOrElse(ListMap.empty)

      IndexField(
        name = name,
        `type` = tpe,
        script = script,
        null_value = nullValue,
        not_null = notNull,
        comment = comment,
        fields = fields,
        options = options,
        lineage = lineage
      )

    }
  }

  final case class IndexMappings(
    fields: List[IndexField] = Nil,
    primaryKey: List[String] = Nil,
    partitionBy: Option[IndexDatePartition] = None,
    options: ListMap[String, Value[_]] = ListMap.empty,
    materializedViews: Option[List[String]] = None,
    tableType: TableType = TableType.Regular
  )

  object IndexMappings {
    def apply(json: String): IndexMappings = {
      val root: JsonNode = json
      apply(root)
    }

    def apply(root: JsonNode): IndexMappings = {
      if (root.has("mappings")) {
        val mappingsNode = root.path("mappings")
        return apply(mappingsNode)
      }
      if (root.has("_doc")) {
        val docNode = root.path("_doc")
        return apply(docNode)
      }
      // Elasticsearch 6 wraps the mapping in its single TYPE, whatever its name: `doc` for the
      // indices Logstash and Beats 6.x create. Without this such an index loaded ZERO columns, so
      // every statement over it ran untyped. Unwrapped only when the root has no `properties` and
      // exactly one object-valued key that is not a `_` metadata key nor the 7+ `runtime` section,
      // and that key holds a mapping (`properties` or `_meta`): a typeless root (7+) holding only
      // `_meta` / `dynamic` / `runtime` is not one.
      if (!root.has("properties")) {
        root
          .properties()
          .asScala
          .filter(e => !e.getKey.startsWith("_") && e.getKey != "runtime" && e.getValue.isObject)
          .toList match {
          case single :: Nil if single.getValue.has("properties") || single.getValue.has("_meta") =>
            return apply(single.getValue)
          case _ =>
        }
      }
      val options = extractObject(root, ignoredKeys = Set("properties"))
      val meta = options.get("_meta")
      // SCHEMA-17 fix R-155 (A-187): the columns' declarations indexed ONCE for this document
      val columns: Map[String, ObjectValue] = meta
        .flatMap {
          case m: ObjectValue =>
            m.value.get("columns") match {
              case Some(cols: ObjectValue) => Some(IndexField.declarations(cols))
              case _                       => None
            }
          case _ => None
        }
        .getOrElse(Map.empty)
      val fields = Option(root.get("properties"))
        .map(_.properties().asScala.map { entry =>
          val name = entry.getKey
          val value = entry.getValue
          IndexField(name, value, columns.get(name))
        }.toList)
        .getOrElse(Nil)

      val primaryKey: List[String] = meta
        .map {
          case m: ObjectValue =>
            m.value.get("primary_key") match {
              case Some(pk: StringValues) => pk.values.map(_.ddl.replaceAll("\"", "")).toList
              case Some(pk: StringValue)  => List(pk.ddl.replaceAll("\"", ""))
              case _                      => List.empty
            }
          case _ => List.empty
        }
        .getOrElse(List.empty)

      val partitionBy: Option[IndexDatePartition] = meta.flatMap {
        case m: ObjectValue =>
          m.value.get("partition_by") match {
            case Some(pb: ObjectValue) =>
              pb.value.get("column") match {
                case Some(column: StringValue) => // valid
                  pb.value.get("granularity") match {
                    case Some(granularity: StringValue) =>
                      Some(IndexDatePartition(column.value, granularity.value))
                    case _ => Some(IndexDatePartition(column.value, "d"))
                  }
                case _ => None
              }
            case _ => None
          }
        case _ => None
      }

      val materializedViews: Option[List[String]] = meta
        .map {
          case m: ObjectValue =>
            m.value.get("materialized_views") match {
              case Some(mvs: StringValues) => mvs.values.map(_.ddl.replaceAll("\"", "")).toList
              case Some(mv: StringValue)   => List(mv.ddl.replaceAll("\"", ""))
              case _                       => List.empty
            }
          case _ => List.empty
        }
        .filter(_.nonEmpty)

      val tableType: TableType = meta
        .flatMap {
          case m: ObjectValue =>
            m.value.get("type") match {
              case Some(mv: StringValue) => Some(TableType(mv.value))
              case _                     => None
            }
          case _ => None
        }
        .getOrElse(TableType.Regular)

      IndexMappings(
        fields = fields,
        primaryKey = primaryKey,
        partitionBy = partitionBy,
        options = options,
        materializedViews = materializedViews,
        tableType = tableType
      )
    }

  }

  final case class IndexDatePartition(
    column: String,
    granularity: String // "d", "M", "y", etc.
  )

  final case class IndexSettings(
    options: ListMap[String, Value[_]] = ListMap.empty
  )

  object IndexSettings {
    def apply(settings: JsonNode): IndexSettings = {
      if (settings.has("settings")) {
        val settingsNode = settings.path("settings")
        return apply(settingsNode)
      }
      val index = read(settings.path("index"))

      val options = extractObject(index)

      IndexSettings(
        options = options
      )
    }

    /** The `index` object of an index's settings as an index created from them could carry it: THE
      * one reading (#292) of a table's settings (`GET <index>`, a template) and of
      * `SettingsApi.loadSettings`.
      *
      * An index made by `_clone` keeps in its settings what the request reset, as an explicit JSON
      * null (`"hidden": null`, `"blocks": {"write": null}`; a typed client answers `"blocks": {}`),
      * and, by version, the traces of the copy: `resize.source.*`, which a create request refuses,
      * and `routing.allocation.initial_recovery`. A null, and an object left empty, are a setting
      * that is not set (Elasticsearch stores flat keys: it has no empty object).
      */
    private[elastic] def read(index: JsonNode): JsonNode =
      index match {
        case node: ObjectNode =>
          val settings = node.deepCopy()
          settings.remove("resize")
          settings.path("routing").path("allocation") match {
            case allocation: ObjectNode => allocation.remove("initial_recovery")
            case _                      =>
          }
          removeUnset(settings)
          settings
        case other => other
      }

    /** [[read]] over the text of the `index` object: the same text when nothing is left out. */
    private[elastic] def read(index: String): String = {
      val node = JacksonConfig.objectMapper.readTree(index)
      val settings = read(node)
      if (settings == node) index else JacksonConfig.objectMapper.writeValueAsString(settings)
    }

    private def removeUnset(node: ObjectNode): Unit =
      node.properties().asScala.toList.foreach { entry =>
        val unset = entry.getValue match {
          case child: ObjectNode =>
            removeUnset(child)
            child.isEmpty
          case value => value.isNull
        }
        if (unset) node.remove(entry.getKey)
      }
  }

  final case class IndexIngestProcessor(
    pipelineType: IngestPipelineType,
    processor: JsonNode
  ) {
    lazy val ddlProcesor: IngestProcessor = IngestProcessor(pipelineType, processor)
  }

  final case class IndexIngestPipeline(
    pipelineType: IngestPipelineType,
    pipeline: JsonNode
  ) {
    lazy val processors: Seq[IngestProcessor] = {
      val processorsNode = pipeline.get("processors")
      if (processorsNode != null && processorsNode.isArray) {
        processorsNode
          .elements()
          .asScala
          .toSeq
          .map(IndexIngestProcessor(pipelineType, _).ddlProcesor)
      } else {
        Seq.empty
      }
    }
  }

  final case class IndexAlias(
    name: String,
    filter: Map[String, Any] = Map.empty,
    routing: Option[String] = None,
    indexRouting: Option[String] = None,
    searchRouting: Option[String] = None,
    isWriteIndex: Boolean = false,
    isHidden: Boolean = false,
    node: JsonNode
  )

  object IndexAlias {
    def apply(name: String, node: JsonNode): IndexAlias = {
      if (node.has(name)) {
        val aliasNode = node.path(name)
        return apply(name, aliasNode)
      }
      val filter: Map[String, Any] =
        if (node.has("filter")) node.path("filter")
        else Map.empty
      val routing =
        Option(node.get("routing")).map(_.asText())
      val indexRouting =
        Option(node.get("index_routing")).map(_.asText())
      val searchRouting =
        Option(node.get("search_routing")).map(_.asText())
      val isWriteIndex =
        Option(node.get("is_write_index")).exists(_.asBoolean())
      val isHidden =
        Option(node.get("is_hidden")).exists(_.asBoolean())
      IndexAlias(
        name = name,
        filter = filter,
        routing = routing,
        indexRouting = indexRouting,
        searchRouting = searchRouting,
        isWriteIndex = isWriteIndex,
        isHidden = isHidden,
        node = node
      )
    }
  }

  final case class IndexAliases(
    aliases: ListMap[String, IndexAlias] = ListMap.empty
  )

  object IndexAliases {
    def apply(nodes: Seq[(String, JsonNode)]): IndexAliases = {
      IndexAliases(ListMap(nodes.map(entry => entry._1 -> IndexAlias(entry._1, entry._2)): _*))
    }
  }

  final case class Index(
    name: String,
    mappings: JsonNode,
    settings: JsonNode,
    aliases: Map[String, JsonNode] = Map.empty,
    defaultPipeline: Option[JsonNode] = None,
    finalPipeline: Option[JsonNode] = None,
    /** Set when [[name]] is an ALIAS this index was resolved from: the concrete index name (issue
      * #276). The caller uses it to invalidate the alias entry when the concrete index's schema
      * changes.
      */
    resolvedFrom: Option[String] = None
  ) {

    lazy val esMappings: IndexMappings = IndexMappings(mappings)

    lazy val esSettings: IndexSettings = IndexSettings(settings)

    lazy val esAliases: IndexAliases = IndexAliases(aliases.toSeq)

    lazy val esDefaultPipeline: Option[IndexIngestPipeline] =
      defaultPipeline.map(IndexIngestPipeline(IngestPipelineType.Default, _))

    lazy val esFinalPipeline: Option[IndexIngestPipeline] =
      finalPipeline.map(IndexIngestPipeline(IngestPipelineType.Final, _))

    lazy val esProcessors: Seq[IngestProcessor] = {
      val defaultProcessors = esDefaultPipeline.map(_.processors).getOrElse(Seq.empty)
      val finalProcessors = esFinalPipeline.map(_.processors).getOrElse(Seq.empty)
      defaultProcessors ++ finalProcessors
    }

    lazy val schema: Schema = {
      // 1. Columns from the mapping
      val initialCols: Map[String, Column] =
        esMappings.fields.map { field =>
          val name = field.name
          name -> field.ddlColumn
        }.toMap

      // 2. PK + partition + pipelines from index mappings and settings
      var primaryKey: List[String] = esMappings.primaryKey
      var partitionBy: Option[PartitionDate] = esMappings.partitionBy.map { p =>
        val granularity = TimeUnit(p.granularity)
        PartitionDate(p.column, granularity)
      }

      // 3. Enrichment from the pipeline (if provided)
      val enrichedCols = scala.collection.mutable.Map(initialCols.toSeq: _*)

      var processors: collection.mutable.Seq[IngestProcessor] = collection.mutable.Seq.empty

      esProcessors.foreach {
        case p: ScriptProcessor =>
          val col = p.column
          enrichedCols.get(col).foreach { c =>
            enrichedCols.update(col, c.copy(script = Some(p)))
          }

        case p: SetProcessor if p.isDefault =>
          val col = p.column
          enrichedCols.get(col).foreach { c =>
            enrichedCols.update(col, c.copy(defaultValue = Some(p.value)))
          }

        case p: DateIndexNameProcessor =>
          if (partitionBy.isEmpty) {
            val granularity = TimeUnit(p.dateRounding)
            partitionBy = Some(PartitionDate(p.column, granularity))
          }

        case p: PrimaryKeyProcessor =>
          if (primaryKey.isEmpty) {
            primaryKey = p.value.toList
          }
          // TF-2c (D10) -- a NULL-aware key (a view's) is kept as it is: `Table.tableProcessors`
          // takes it in place of the template one, so a reloaded view renders the same pipeline
          if (p.nullAware) processors = processors :+ p

        case p: IngestProcessor => processors = processors :+ p

      }

      // TF-2c (A-15) -- no pipeline read (`loadSchema`): the key `_meta` declares, by the ONE
      // reader (#292)
      if (defaultPipeline.isEmpty)
        processors =
          processors ++ CompositeKey.declaredNullAware(esMappings.options, primaryKey).toList

      // TF-4 (A-5): each alias body through the ONE builder that keeps the text "null"
      val aliases = esAliases.aliases.map(entry => entry._1 -> (aliasBody(entry._2.node): Value[_]))

      // 4. Final construction of the Table
      Table(
        name = name,
        columns = enrichedCols.values.toList.sortBy(_.name),
        primaryKey = primaryKey,
        partitionBy = partitionBy,
        mappings = esMappings.options,
        settings = esSettings.options,
        processors = processors.toSeq,
        aliases = aliases,
        materializedViews = esMappings.materializedViews.getOrElse(Nil),
        tableType = esMappings.tableType
      ).update()
    }
  }

  object Index {
    def apply(name: String, json: String): Index = {
      val root: JsonNode = json
      apply(name, root)
    }

    /** Top-level keys of an index-document MAP: what `GET /<alias>` answers, one entry per index
      * behind the alias, each keyed by the index's own name (never by the alias).
      *
      * Returns EVERY object-valued entry -- not only the ones carrying `mappings` -- so an alias
      * over several indices is detected as ambiguous even when a member has no mapping at all
      * (counting mapping-bearing documents would let such an alias resolve silently to the other
      * member: review R4-18).
      *
      * Empty when `root` is itself ONE index document (`{"mappings": …, "settings": …}`, what a
      * typed client returns for a concrete index). The discriminator is a top-level `mappings` /
      * `settings` / `aliases` key; an alias over an index literally NAMED one of those three would
      * be misread, which no real deployment does.
      */
    def indexDocuments(root: JsonNode): Seq[(String, JsonNode)] =
      if (
        root == null || !root.isObject ||
        root.has("mappings") || root.has("settings") || root.has("aliases")
      ) Seq.empty
      else
        root
          .properties()
          .asScala
          .toSeq
          .collect { case entry if entry.getValue.isObject => entry.getKey -> entry.getValue }

    def apply(name: String, root: JsonNode): Index = {
      if (root.has(name)) {
        val indexNode = root.path(name)
        return apply(name, indexNode)
      }
      // Issue #276 -- `name` is an ALIAS: `GET /<alias>` answers with the concrete index/indices
      // keyed by THEIR names. An alias over exactly one index resolves to that index's document
      // (the schema keeps the alias as its name); an alias over several is ambiguous and falls
      // through to the mapping-less shape below -- callers detect it with [[indexDocuments]].
      indexDocuments(root) match {
        case Seq((concrete, single)) =>
          val resolved = apply(name, single)
          // `name` is an alias OF `concrete`, not of itself: dropping the self-entry keeps
          // `SHOW CREATE TABLE <alias>` from rendering the alias among its own ALIASES (R4-17).
          return resolved.copy(aliases = resolved.aliases - name, resolvedFrom = Some(concrete))
        case _ =>
      }
      val mappings = root.path("mappings")
      val settings = root.path("settings")
      val aliasesNode = root.path("aliases")
      val aliases: Map[String, JsonNode] =
        if (aliasesNode != null && aliasesNode.isObject) {
          aliasesNode
            .properties()
            .asScala
            .map { entry =>
              val aliasName = entry.getKey
              val aliasValue = entry.getValue
              aliasName -> aliasValue
            }
            .toMap
        } else {
          Map.empty
        }
      Index(
        name = name,
        mappings = mappings,
        settings = settings,
        aliases = aliases
      )
    }
  }

  object NamingUtils {

    /** Normalizes Elasticsearch object names (indices, pipelines, transforms, policies)
      *
      * Rules:
      *   - Only lowercase alphanumeric + underscore + dot
      *   - Max 255 characters
      *   - If too long, truncates with readable prefix + hash suffix
      */
    def normalizeObjectName(name: String, maxLength: Int = 255): String = {
      require(maxLength > 10, "maxLength must be > 10 to allow prefix + hash")

      // Step 1: Normalize to Elasticsearch-safe characters
      // Keep: a-z, 0-9, underscore, dot
      val normalized = name.toLowerCase
        .replaceAll("[^a-zA-Z0-9_.]", "_") // caractères invalides -> "_"
        .replaceAll("_+", "_") // compacter plusieurs "_"
        .stripPrefix("_")
        .stripSuffix("_")

      // Step 2: If within limit, return as-is
      if (normalized.length <= maxLength) {
        return normalized
      }

      // Step 3: Generate readable truncated name with hash
      // Format: <prefix>_<hash8>
      // Example: orders_with_customers_mv_orders_enri_a1b2c3d4

      val hashLength = 8 // Short hash for readability
      val prefixLength = maxLength - hashLength - 1 // -1 for underscore

      val prefix = normalized.take(prefixLength)
      val hash = generateShortHash(normalized, hashLength)

      s"${prefix}_${hash}"
    }

    /** Generates a short deterministic hash from a string
      *
      * Uses MD5 for consistency, takes first N hex chars
      */
    private def generateShortHash(input: String, length: Int = 8): String = {
      val digest = MessageDigest.getInstance("MD5")
      val hashBytes = digest.digest(input.getBytes("UTF-8"))
      hashBytes.map("%02x".format(_)).mkString.take(length)
    }

    /** Validates an Elasticsearch object name
      *
      * @return
      *   Right(name) if valid, Left(error) otherwise
      */
    def validateObjectName(name: String): Either[String, String] = {
      if (name.isEmpty) {
        Left("Name cannot be empty")
      } else if (name.length > 255) {
        Left(s"Name exceeds 255 characters: ${name.length}")
      } else if (!name.matches("^[a-z0-9_.]+$")) {
        Left(
          s"Name contains invalid characters. Only lowercase alphanumeric, underscore and dot allowed: $name"
        )
      } else if (name.startsWith("_") || name.startsWith("-") || name.startsWith("+")) {
        Left(s"Name cannot start with _, - or +: $name")
      } else if (name == "." || name == "..") {
        Left("Name cannot be . or ..")
      } else {
        Right(name)
      }
    }
  }
}
