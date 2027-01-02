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

import app.softnetwork.elastic.sql.`type`.{SQLArray, SQLLiteral, SQLType, SQLTypeUtils, SQLTypes}
import app.softnetwork.elastic.sql.config.ElasticSqlConfig
import app.softnetwork.elastic.sql.function.{
  Function => SQLFunction,
  FunctionChain,
  FunctionN,
  FunctionWithIdentifier
}
import app.softnetwork.elastic.sql.function.convert
import app.softnetwork.elastic.sql.function.cond.{Case, NullIf}
import app.softnetwork.elastic.sql.operator.math.ArithmeticExpression
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query._
import app.softnetwork.elastic.sql.serialization._
import app.softnetwork.elastic.sql.time.TimeUnit
import com.fasterxml.jackson.core.io.JsonStringEncoder
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.ObjectNode
import org.slf4j.{Logger, LoggerFactory}

import scala.annotation.tailrec
import scala.collection.immutable.ListMap
import scala.jdk.CollectionConverters._
import scala.language.implicitConversions
import scala.util.control.NonFatal

package object schema {
  val mapper: ObjectMapper = JacksonConfig.objectMapper

  type Schema = Table

  /** The receipt for the two places this module DEGRADES a computed column instead of rejecting it:
    * a projection that drops a script whose operands it does not carry ([[Table.mergeWithSearch]]),
    * and a stored expression this grammar can no longer parse ([[ScriptProcessor.validationExpr]]).
    * Both are deliberate fail-opens, and silent degradation is the failure mode this area keeps
    * paying for -- the WARN is what makes each one reviewable in a log.
    *
    * Named explicitly rather than derived from `getClass`: a package object's runtime name is
    * `...schema.package$`, which is neither what an operator would configure nor what a log-capture
    * assertion can bind to by reading the source.
    */
  private[schema] val logger: Logger =
    LoggerFactory.getLogger("app.softnetwork.elastic.sql.schema")

  lazy val sqlConfig: ElasticSqlConfig = ElasticSqlConfig()

  /** `fields` with `field` in place of the sub-field of its name, which keeps its POSITION
    * (SCHEMA-6 D9: the declared order is persisted, so `SET FIELD` -- the remedy a several-valued
    * sub-field fails with -- must not move the field it rewrites); a new name is appended.
    */
  private[schema] def replacedSubField(fields: List[Column], field: Column): List[Column] =
    if (fields.exists(_.name == field.name))
      fields.map(f => if (f.name == field.name) field else f)
    else fields :+ field

  /** The refusal of a column -- or of one of its sub-fields, at any depth -- declared a list of
    * lists (SCHEMA-6 D2): Elasticsearch flattens a nested array into one list of values, so an
    * `ARRAY<ARRAY<X>>` cannot hold what it declares. ONE check, read by every DDL statement that
    * declares a type and by `Table.mergeWithSearch` (CTAS). `None` when the column is accepted.
    */
  private[elastic] def nestedArrayRefusal(column: Column): Option[String] = {
    def nestedArray(t: SQLType): Boolean = t match {
      case SQLTypes.Array(inner) =>
        inner match {
          case _: SQLArray => true
          case other       => nestedArray(other)
        }
      case _ => false
    }
    def walk(c: Column, path: String): Option[String] =
      if (nestedArray(c.dataType))
        Some(
          s"$path: ${c.dataType.typeId} is not supported: Elasticsearch flattens nested arrays; " +
          "declare ARRAY<X>"
        )
      else
        c.multiFields.iterator.map(f => walk(f, s"$path.${f.name}")).collectFirst {
          case Some(refusal) => refusal
        }
    walk(column, column.name)
  }

  // ========================================================================
  // PIPELINE COMPONENTS
  // ========================================================================

  sealed trait IngestProcessorType {
    def name: String
  }

  object IngestProcessorType {
    case object Script extends IngestProcessorType {
      val name: String = "script"
    }
    case object Rename extends IngestProcessorType {
      val name: String = "rename"
    }
    case object Remove extends IngestProcessorType {
      val name: String = "remove"
    }
    case object Set extends IngestProcessorType {
      val name: String = "set"
    }
    case object DateIndexName extends IngestProcessorType {
      val name: String = "date_index_name"
    }
    case object Enrich extends IngestProcessorType {
      val name: String = "enrich"
    }
    def apply(n: String): IngestProcessorType = new IngestProcessorType {
      override val name: String = n
    }

    /** The case object named `n`, else [[apply]]: the type a stored processor's key names. */
    def named(n: String): IngestProcessorType =
      Seq(Script, Rename, Remove, Set, DateIndexName, Enrich).find(_.name == n).getOrElse(apply(n))
  }

  sealed trait IngestProcessor extends DdlToken {
    def column: String
    def ignoreFailure: Boolean
    def node: ObjectNode = {
      val node = mapper.createObjectNode()
      node.set(processorType.name, properties)
      node
    }
    def json: String = mapper.writeValueAsString(node)
    def pipelineType: IngestPipelineType
    def processorType: IngestProcessorType
    def sql: String // = s"${processorType.name.toUpperCase}${Value(properties).ddl}"
    def description: Option[String]
    def name: String = processorType.name
    def properties: ListMap[String, Any]
    def boolToString(b: Boolean): String = if (b) "yes" else "no"
    def describe: ListMap[String, Any] = {
      ListMap(
        "processor_type" -> processorType.name,
        "description"    -> description.getOrElse(sql),
        "field"          -> column,
        "ignore_failure" -> boolToString(ignoreFailure)
      ) ++ ListMap(
        "options" -> ObjectValue(
          properties
            .filterNot(p =>
              Set(
                "processor_type",
                "description",
                "field",
                "ignore_failure"
              ).contains(p._1)
            )
            .map(kv => kv._1 -> Value(kv._2))
        ).ddl
      )
    }

    private def normalizeValue(v: Any): Any = v match {
      case s: String     => s.trim
      case b: Boolean    => b
      case i: Int        => i
      case l: Long       => l
      case d: Double     => d
      case o: ObjectNode => mapper.writeValueAsString(o) // canonical JSON
      case seq: Seq[_]   => seq.map(normalizeValue) // recursive
      case other         => other
    }

    private def normalizeProperties(): Map[String, Any] = {
      properties
        .filterNot { case (k, _) => k == "description" } // we should not compare description
        .toSeq
        .sortBy(_._1) // order properties by key
        .map { case (k, v) => (k, normalizeValue(v)) }
        .toMap
    }

    def diff(to: IngestProcessor): Option[ProcessorDiff] = {

      val from = this

      // 1. Diff of the type
      val typeChanged: Option[ProcessorTypeChanged] =
        if (from.processorType != to.processorType)
          Some(ProcessorTypeChanged(from.processorType, to.processorType))
        else
          None

      // 2. Diff of the properties
      val fromProps = from.normalizeProperties()
      val toProps = to.normalizeProperties()

      val allKeys = fromProps.keySet ++ toProps.keySet

      val propertyDiffs: List[ProcessorPropertyDiff] =
        allKeys.toList.flatMap { key =>
          (fromProps.get(key), toProps.get(key)) match {

            case (None, Some(v)) =>
              Some(ProcessorPropertyAdded(key, v))

            case (Some(_), None) =>
              Some(ProcessorPropertyRemoved(key))

            case (Some(v1), Some(v2)) if v1 != v2 =>
              Some(ProcessorPropertyChanged(key, v1, v2))

            case _ =>
              None
          }
        }

      // 3. If nothing has changed → None
      if (typeChanged.isEmpty && propertyDiffs.isEmpty)
        None
      else
        Some(ProcessorDiff(typeChanged, propertyDiffs))
    }

    override def ddl: String = s"${processorType.name.toUpperCase}${Value(properties).ddl}"
  }

  object IngestProcessor {
    private val ScriptDescRegex =
      """^\s*([a-zA-Z0-9_\\.]+)\s([a-zA-Z]+)\s+SCRIPT\s+AS\s*\((.*)\)\s*$""".r

    /** Read a stored processor value back WITHOUT changing its type.
      *
      * 🔴 21.8 Part F.1, second half. This was `Value(v.asText())`, which renders every JSON scalar
      * as text, so `reputation DOUBLE DEFAULT 0.0` was declared as the number `0.0` and read back
      * as the string `"0.0"`. `IngestProcessor.diff` compares `properties`, so that processor
      * reported `ProcessorPropertyChanged("value", "0.0", 0.0)` on EVERY ALTER — the same churn as
      * the anonymous script processor, and unlike it not confined to Elasticsearch 6.8: it did not
      * depend on `description`, so it fired on every version. It also reads identically in the log,
      * both sides rendering as `0.0`.
      *
      * `Value(node)` is the typed read `IndexField` already uses for `null_value`; using it here is
      * the same derivation rather than a second one.
      *
      * Containers are included, and the write side is what makes that safe. `Values.value` and
      * `ObjectValue.value` hold WRAPPED elements, so handing either to `mapToJsonNode` serialises
      * Jackson BEANS; `SetProcessor.defaultValue` therefore goes through `Value.unwrap`, and an
      * array read here is written back as `["a","b"]`. Before this story a container value was lost
      * to the EMPTY STRING, because Jackson's `asText()` on a container node is `""`.
      *
      * 🔴 The `Try` is not defensive padding. `Value.apply(Any)` THROWS
      * `IllegalArgumentException("Unsupported Values type")` for a list whose head has no `Values`
      * companion — MEASURED on `"value": [null, "a"]`, where the head is `Null` and no arm of the
      * sealed hierarchy matches. That read runs inside `PipelineApi`'s pipeline load and inside
      * `IndicesApi`'s schema cache, neither of which catches it, so without the guard a value that
      * was merely wrong would become an ALTER that dies. Such a value keeps the old text read, i.e.
      * exactly today's behaviour.
      */
    private def readValue(node: JsonNode): Value[_] =
      Value(node)
        .flatMap(v => scala.util.Try(Value(v)).toOption)
        .getOrElse(Value(node.asText()))

    def apply(processorType: IngestProcessorType, properties: ObjectValue): IngestProcessor = {
      val node = mapper.createObjectNode()
      node.set(processorType.name, properties.toJson)
      apply(IngestPipelineType.Default, node)
    }

    def apply(pipelineType: IngestPipelineType, processor: JsonNode): IngestProcessor = {
      val processorType = processor.fieldNames().next() // "set", "script", "date_index_name", etc.
      val props = processor.get(processorType)

      processorType match {
        case IngestProcessorType.Set.name =>
          val field = Option(props.get("field"))
            .map(_.asText())
            .getOrElse(
              throw new IllegalArgumentException(
                s"SET processor must have a 'field' property, got: $props"
              )
            )
          val desc = Option(props.get("description")).map(_.asText())
          val valueNode = Option(props.get("value"))
          val ignoreFailure = Option(props.get("ignore_failure")).exists(_.asBoolean())

          if (field == "_id" && valueNode.isDefined) {
            // DdlPrimaryKeyProcessor
            PrimaryKeyProcessor(
              pipelineType = pipelineType,
              description = desc,
              column = "_id",
              value = CompositeKey.columns(valueNode.get.asText()),
              ignoreFailure = ignoreFailure
            )
          } else {
            val copyFrom = Option(props.get("copy_from")).map(_.asText())
            val doOverride = Option(props.get("override")).map(_.asBoolean())
            val ignoreEmptyValue = Option(props.get("ignore_empty_value")).map(_.asBoolean())
            val doIf =
              if (props.has("if")) {
                val cond = props.get("if")
                if (cond.has("source")) {
                  Option(cond.get("source")).map(_.asText())
                } else Option(cond).map(_.asText())
              } else None
            SetProcessor(
              pipelineType = pipelineType,
              description = desc,
              column = field,
              value = valueNode.map(readValue).getOrElse(Null),
              copyFrom = copyFrom,
              doOverride = doOverride,
              ignoreEmptyValue = ignoreEmptyValue,
              doIf = doIf match {
                case Some(condition) if condition.nonEmpty => Some(condition)
                case _                                     => None
              },
              ignoreFailure = ignoreFailure
            )
          }

        // A STORED script (`{"script": {"id": "<stored script>", "params": {...}}}`) has no
        // `source`: no column declares it, so it is kept as it is stored, as any processor the
        // table does not declare (it used to throw a NullPointerException on `source`, which made
        // every ALTER TABLE of such a table fail).
        case IngestProcessorType.Script.name if !props.hasNonNull("source") =>
          GenericProcessor(
            pipelineType = pipelineType,
            processorType = IngestProcessorType.Script,
            properties = props
          )

        case IngestProcessorType.Script.name =>
          val desc = Option(props.get("description")).map(_.asText())
          val lang = Option(props.get("lang")).map(_.asText()).getOrElse("painless")
          require(lang == "painless", s"Only painless supported, got $lang")
          val source = props.get("source").asText()
          val ignoreFailure = Option(props.get("ignore_failure")).exists(_.asBoolean())

          // TF-2c (D10) -- a NULL-aware `_id` (a view's key) reads back as the processor that
          // wrote it, recognised by its source whatever its description (6.8 keeps none)
          lazy val nullAwareKey = CompositeKey.nullAwareColumns(source)
          desc match {
            case _ if nullAwareKey.isDefined =>
              PrimaryKeyProcessor(
                pipelineType = pipelineType,
                description = desc,
                column = "_id",
                value = nullAwareKey.get,
                ignoreFailure = ignoreFailure,
                nullAware = true
              )
            case Some(ScriptDescRegex(col, dataType, script)) =>
              ScriptProcessor(
                pipelineType = pipelineType,
                description = desc,
                script = script,
                column = col,
                dataType = SQLTypes(dataType),
                source = source,
                ignoreFailure = ignoreFailure
              )
            case _ =>
              GenericProcessor(
                pipelineType = pipelineType,
                processorType = IngestProcessorType.Script,
                properties = props
              )
          }

        case IngestProcessorType.DateIndexName.name =>
          val field = Option(props.get("field"))
            .map(_.asText())
            .getOrElse(
              throw new IllegalArgumentException(
                s"date_index_name processor must have a 'field' property, got: $props"
              )
            )
          val desc = Option(props.get("description")).map(_.asText())
          val rounding = Option(props.get("date_rounding"))
            .map(_.asText())
            .getOrElse(
              throw new IllegalArgumentException(
                s"date_index_name processor must have a 'date_rounding' property, got: $props"
              )
            )
          val formats = Option(props.get("date_formats"))
            .map(_.elements().asScala.toList.map(_.asText()))
            .getOrElse(Nil)
          val prefix = Option(props.get("index_name_prefix"))
            .map(_.asText())
            .getOrElse(
              throw new IllegalArgumentException(
                s"date_index_name processor must have an 'index_name_prefix' property, got: $props"
              )
            )

          DateIndexNameProcessor(
            pipelineType = pipelineType,
            description = desc,
            column = field,
            dateRounding = rounding,
            dateFormats = formats,
            prefix = prefix
          )

        case IngestProcessorType.Remove.name =>
          val field = Option(props.get("field"))
            .map(_.asText())
            .getOrElse(
              throw new IllegalArgumentException(
                s"remove processor must have a 'field' property, got: $props"
              )
            )
          val desc = Option(props.get("description")).map(_.asText())

          RemoveProcessor(
            pipelineType = pipelineType,
            description = desc,
            column = field
          )

        case IngestProcessorType.Rename.name =>
          val field = props.get("field").asText()
          val desc = Option(props.get("description")).map(_.asText())
          val targetField = Option(props.get("target_field"))
            .map(_.asText())
            .getOrElse(
              throw new IllegalArgumentException(
                s"rename processor must have a 'target_field' property, got: $props"
              )
            )

          RenameProcessor(
            pipelineType = pipelineType,
            description = desc,
            column = field,
            newName = targetField
          )

        case IngestProcessorType.Enrich.name =>
          val field = Option(props.get("field"))
            .map(_.asText())
            .getOrElse(
              throw new IllegalArgumentException(
                s"enrich processor must have a 'field' property, got: $props"
              )
            )
          val desc = Option(props.get("description")).map(_.asText())
          val policyName = Option(props.get("policy_name"))
            .map(_.asText())
            .getOrElse(
              throw new IllegalArgumentException(
                s"enrich processor must have a 'policy_name' property, got: $props"
              )
            )
          val targetField = Option(props.get("target_field"))
            .map(_.asText())
            .getOrElse(
              throw new IllegalArgumentException(
                s"enrich processor must have a 'target_field' property, got: $props"
              )
            )
          val maxMatches = Option(props.get("max_matches")).map(_.asInt()).getOrElse(1)
          val ignoreFailure = Option(props.get("ignore_failure")).exists(_.asBoolean())
          val ignoreMissing = Option(props.get("ignore_missing")).map(_.asBoolean())
          val overrideTarget = Option(props.get("override")).map(_.asBoolean())
          val shapeRelation =
            Option(props.get("shape_relation")).map(_.asText()).map(EnrichShapeRelation.apply)
          EnrichProcessor(
            pipelineType = pipelineType,
            description = desc,
            column = targetField,
            policyName = policyName,
            field = field,
            maxMatches = maxMatches,
            ignoreFailure = ignoreFailure,
            ignoreMissing = ignoreMissing,
            overrideTarget = overrideTarget,
            shapeRelation = shapeRelation
          )

        case other =>
          GenericProcessor(
            pipelineType = pipelineType,
            processorType = IngestProcessorType(other),
            properties = props
          )

      }
    }
  }

  /** A processor exactly as Elasticsearch returned it: `stored` is its `{"<type>": {...}}` node.
    * [[IngestPipeline.rewrite]] writes the processors a table does not declare as these.
    *
    * 🔴 `node` IS the stored node. Rebuilding it from `properties` would go through a Scala map and
    * the shared mapper, whose `NON_NULL` inclusion drops null entries (`"params": {"d": null}` came
    * back as `{}`), and `PipelineApi` sends it untouched on every major: the per-major key
    * stripping is for the processors elasticsql renders, and the cluster already accepted this one.
    *
    * Its `sql` is TOTAL, never thrown: it serves only the `description` of the pipeline it is
    * written in and log lines, never a statement shown to be re-run, so a property the value model
    * cannot render (a list starting with `null`) is rendered as JSON text there.
    */
  final case class VerbatimProcessor(pipelineType: IngestPipelineType, stored: ObjectNode)
      extends IngestProcessor {
    override val processorType: IngestProcessorType =
      IngestProcessorType.named(stored.fieldNames().next())
    override lazy val properties: ListMap[String, Any] = stored.get(processorType.name)
    private lazy val generic = GenericProcessor(pipelineType, processorType, properties)
    override def column: String = generic.column
    override def ignoreFailure: Boolean = generic.ignoreFailure
    override def description: Option[String] = generic.description
    override def node: ObjectNode = stored.deepCopy()
    override def ddl: String = scala.util
      .Try(generic.ddl)
      .getOrElse(
        s"${processorType.name.toUpperCase}(${mapper.writeValueAsString(stored.get(processorType.name))})"
      )
    override def sql: String = ddl
  }

  case class GenericProcessor(
    pipelineType: IngestPipelineType = IngestPipelineType.Default,
    processorType: IngestProcessorType,
    properties: ListMap[String, Any]
  ) extends IngestProcessor {
    override def description: Option[String] = properties.get("description") match {
      case Some(s: String) => Some(s)
      case _               => None
    }

    override def sql: String = ddl

    /** 🔴 Deterministic, and identifier-safe. It was `UUID.randomUUID().toString`, which is
      * neither, and that single expression produced BOTH halves of the ALTER-pipeline defect —
      * MEASURED: three consecutive reads of one processor's `column` gave three different values.
      *
      *   - `Table.diff` keys processors by `"<pipeline>-<type>-<column>"`, so a processor whose
      *     column is random can never match its counterpart: every diff reports it as REMOVED and
      *     re-ADDED, on a processor nobody touched. That is the churn.
      *   - `ProcessorRemoved.stmt` renders `DROP PROCESSOR <TYPE>(<column>)`, so the statement came
      *     out as `DROP PROCESSOR SCRIPT(b18b1864-5e89-44fd-b4f8-191faa9e9e0c)` — a UUID's hyphens
      *     are not an `ident`, so the generated DDL did not parse. On ES 6.8 that is a hard ALTER
      *     failure; 7/8/9 never reach it because their processors keep the `description` that
      *     re-types them (processor `description` is ES 7.9+), so they stay `ScriptProcessor`.
      *
      * A processor with no `field` has no column, so the fallback is an identity derived from the
      * processor's own CONTENT: equal processors get equal ids, and the id is `[a-z0-9_]` so it
      * survives the DDL round trip. Nothing persists this value — it is computed at diff time —
      * which is why the change is backward compatible with pipelines already stored.
      *
      * 🔴 The content is CANONICALISED (pairs rendered, then sorted) before hashing, so equality is
      * a property rather than an observation. `properties` is a `ListMap`, i.e. INSERTION-ordered:
      * hashing `toString` directly would make the id depend on the order the JSON happened to be
      * parsed in, so two processors with identical content but different key order would get
      * different ids — and the diff keys on this string. Sorting removes that dependency, and
      * `String.hashCode` is specified by the JLS, so equal content yields equal ids across separate
      * JVM runs and not merely within one.
      *
      * Collisions: 32 bits over the handful of anonymous processors a pipeline can hold. If two DID
      * collide the diff would treat them as one processor and compare their properties, so the
      * failure mode is a spurious `ProcessorChanged` — noisy, not silent.
      *
      * ⚠️ That reassurance covers THIS fallback only. Once 21.8 Part F.1 keys a script processor by
      * the column its source assigns, two scripts writing the SAME column collide, and the diff
      * builds its side maps with `toMap`, so one is dropped SILENTLY. That is not new behaviour on
      * ES 7+ — `ScriptDescRegex` has always keyed them by their declared column there — so F.1
      * aligns 6.8 with every other version rather than introducing it. It is stated because the
      * paragraph above would otherwise read as a guarantee it does not give.
      */
    override def column: String = properties.get("field") match {
      case Some(s: String) => s
      case _               => s"anonymous_$canonicalContentId"
    }

    /** Order-independent identity of this processor's properties. See `column`. */
    private def canonicalContentId: String = {
      val canonical =
        properties.toSeq.map { case (k, v) => s"$k=$v" }.sorted.mkString("\u0000")
      f"${canonical.hashCode & 0xffffffffL}%08x"
    }
    override def ignoreFailure: Boolean = properties.get("ignore_failure") match {
      case Some(b: Boolean) => b
      case _                => false
    }
  }

  /** @param materialized
    *   the column's value is ALREADY materialized in this index -- the script records how it was
    *   DERIVED, and must not be executed here.
    *
    * 🔴 The distinction exists because `script` does two jobs: it is the provenance `DESCRIBE` and
    * `_meta` publish, and it is the ingest processor `Column.processors` emits. A stage downstream
    * of the one that computed the column needs the first and must not have the second — re-running
    * a projection over a document that already carries its result is redundant, and wrong whenever
    * the source operands did not survive the transform that produced it.
    *
    * ⚠️ The flag is carried by `_meta`, NOT by the DDL text: `Column.sql` omits `SCRIPT AS` when it
    * is set, precisely so that re-parsing the rendered DDL cannot resurrect the processor. Reading
    * it back is `IndexField`'s job (`elastic/schema/package.scala`), which is the path `DESCRIBE`
    * and `SHOW CREATE` take. The two surfaces have different authorities and that is deliberate.
    */
  case class ScriptProcessor(
    pipelineType: IngestPipelineType = IngestPipelineType.Default,
    description: Option[String] = None,
    script: String,
    column: String,
    dataType: SQLType,
    source: String,
    ignoreFailure: Boolean = true,
    materialized: Boolean = false,
    /** The parsed expression this processor's `source` was derived FROM, when it came from a
      * `SCRIPT AS (…)` in DDL rather than from a pipeline read back out of Elasticsearch.
      *
      * 🔴 It exists so the derivation can be RE-RUN once the sibling columns are known. At parse
      * time a `CREATE TABLE`'s column list does not exist yet, so every operand's `baseType` was
      * `Any` and no `SQLTypeUtils.coerce` arm fired: `CREATE TABLE t (zip_code KEYWORD, zip_n
      * BIGINT SCRIPT AS (CAST(zip_code AS BIGINT)))` stored `ctx.zip_n = param1` — the UNCONVERTED
      * keyword string into a `long`-mapped field. Elasticsearch never rewrites `_source` and
      * `coerce` defaults true, so the mapping stayed correct while the document was wrong
      * (`local-21.8-ddl-script-processor-has-no-schema.md`, the #205 silent-wrong-value family).
      *
      * Appended LAST and defaulted, so every positional construction keeps compiling; `None` for a
      * processor loaded from Elasticsearch, which has JSON and no AST, and whose stored `source` is
      * therefore left exactly as it was found.
      */
    expr: Option[PainlessScript] = None
  ) extends IngestProcessor {
    override def sql: String =
      s"$column $dataType SCRIPT AS ($script)${if (materialized) " STORED" else ""}"

    /** Re-derive `source` from [[expr]] with `schema` attached, so the conversion arms that `#306`
      * made reachable for a query are reachable for an ingest script too.
      *
      * Returns `this` unchanged whenever there is no expression to re-derive from — which is both
      * the Elasticsearch-load path and the lead's OQ-4 ruling for an operand the schema cannot
      * resolve: it stays SILENT and emits the identity, exactly as before. A DDL statement that
      * works today keeps working; it just stops storing the wrong value.
      *
      * @param keepsWrittenText
      *   whether a text written into the column is stored as it is written
      *   (`Column.keepsWrittenText`, story TF-1c A-10 / A-11), which the assignment cast reads
      */
    def resolvedAgainst(
      schema: Schema,
      columnPath: String,
      keepsWrittenText: Boolean
    ): ScriptProcessor =
      expr match {
        case Some(e) =>
          ScriptProcessor
            .fromScript(
              column = columnPath,
              script = resolveAgainstSchema(e, schema),
              dataType = Some(dataType),
              pipelineType = pipelineType,
              materialized = materialized,
              keepsWrittenText = keepsWrittenText
            )
            .copy(description = description, ignoreFailure = ignoreFailure)
        case None => this
      }

    /** Story TF-1c (D-TF-40) -- this processor, read back from Elasticsearch ([[expr]] `None`),
      * RE-DERIVED from its stored SQL ([[parseStoredScript]], the `_meta.script.sql` text parsed by
      * the production the DDL grammar uses, as [[validationExpr]] parses it) against `schema`, as
      * [[resolvedAgainst]] derives a DDL one. Called by `Table.merge` alone, for every ALTER: a
      * table created by an earlier version holds that version's Painless in its pipeline AND in
      * `_meta.columns.<c>.script.painless`, and a column whose `format` or mapping an ALTER changes
      * needs its script derived again. Never on a query path (`Table.update`, which `Index.schema`
      * runs on every schema load, does not call it).
      *
      * Only the Painless moves: the stored SQL text, the description, `ignore_failure`, the
      * pipeline type and the `STORED` flag are kept, so no processor is added, dropped or un-gated.
      * The result keeps `expr = None` -- the loaded shape -- so nothing after the merge renders it
      * again.
      *
      * 🔴 FAIL OPEN, on the parse and on the render: a stored text this grammar no longer accepts
      * ([[parseStoredScript]] warns) or whose render throws keeps the stored bytes, with a WARN, so
      * no ALTER that an earlier version accepted is refused for a column it does not touch (#385's
      * trap: a rule reaching a legacy column must not make every ALTER of its table fail).
      *
      * `this` for a processor that holds an expression: `Table.update` derives it. `this` for a
      * `STORED` one ([[materialized]]): its script records how the value WAS derived, upstream, and
      * is never executed here (`Column.processors` skips it) -- the carve-out every rule over a
      * computed column's operands makes (`validateScriptReferences`), since its operands need not
      * exist in this table.
      */
    private[elastic] def rederived(
      schema: Schema,
      columnPath: String,
      keepsWrittenText: Boolean
    ): ScriptProcessor =
      rederivedWith(e => copy(expr = Some(e)).resolvedAgainst(schema, columnPath, keepsWrittenText))

    /** [[rederived]] with its render given: the fail-open, apart from the render it guards.
      *
      * The stored text is parsed HERE, into a tree this ALTER owns ([[parseStoredScript]], the
      * production [[validationExpr]] parses with), never through the memo of the processor read
      * back: that processor may be a cached table's, which concurrent statements share, and a
      * render writes into the tree it renders (`PainlessParam.addPainlessMethod`). The processor
      * built carries the parse ([[rederivedFrom]]), so the ALTER's validation walks it instead of
      * parsing the same text again.
      */
    private[elastic] def rederivedWith(render: PainlessScript => ScriptProcessor): ScriptProcessor =
      if (expr.isDefined || materialized) this
      else
        parseStoredScript() match {
          case None => this
          case Some(e) =>
            try {
              val rederived = render(e).copy(script = script, expr = None)
              rederived.rederivedFrom = Some(e)
              rederived
            } catch {
              case NonFatal(t) =>
                logger.warn(
                  s"The stored expression of computed column '$column' cannot be re-derived " +
                  s"[$script]: ${t.getMessage}; its stored script is kept."
                )
                this
            }
        }

    /** Story TF-1c (D-TF-40, AC 8) -- the parse of the stored SQL that [[rederivedWith]] rendered
      * this processor from, carried by every copy [[retargeted]] makes of it ([[Column.update]]),
      * so the same ALTER's validation (`validateScriptReferences`, through [[validationExpr]])
      * walks it instead of parsing the same text again: ONE parse per computed column per ALTER, as
      * before the re-derivation, which adds its render alone (AC 8's per-column budget). It is a
      * parse of [[script]] by the production [[validationExpr]] parses with, so a rule walking it
      * answers what it answers over a fresh parse (pinned).
      *
      * Set once, before the processor leaves [[rederivedWith]] or [[retargeted]]; not part of the
      * processor's equality. Any other `copy` drops it, which costs a parse and changes no answer.
      */
    @volatile private var rederivedFrom: Option[PainlessScript] = None

    /** This processor writing `column` with `source` ([[Column.update]] moves a column's path), the
      * parse it was re-derived from kept ([[rederivedFrom]]).
      */
    private[schema] def retargeted(column: String, source: String): ScriptProcessor =
      // itself where nothing moves: its parse ([[validationExpr]]) is kept too
      if (column == this.column && source == this.source) this
      else {
        val moved = copy(column = column, source = source)
        moved.rederivedFrom = rederivedFrom
        moved
      }

    /** The stored SQL text ([[script]], `_meta.script.sql`) parsed by the `scriptValue` production
      * the DDL grammar uses; `None`, with a WARN, for a text that grammar does not accept. The ONE
      * parse of a stored script: [[validationExpr]] 's and [[rederivedWith]] 's.
      */
    private def parseStoredScript(): Option[PainlessScript] = {
      val reparsed = Parser.parseScriptExpression(script)
      if (reparsed.isEmpty)
        logger.warn(
          s"The stored expression of computed column '$column' cannot be parsed [$script]; " +
          "its column references are not checked, its script is not re-derived and an UPDATE " +
          "leaves the column as it is."
        )
      reparsed
    }

    /** The expression to walk FOR VALIDATION, and to re-derive a stored script from at an ALTER.
      *
      * 🔴 [[expr]] is `None` for every processor read back out of Elasticsearch, so a rule that
      * walks `expr` alone is blind on exactly the path production takes: `ALTER TABLE t DROP COLUMN
      * n` on a LIVE table left an orphaned processor reading `ctx.n` behind, and a CTAS off a live
      * source copied one (issue #385). The SQL text survives the round-trip -- `_meta.script.sql`
      * carries it -- so the reference set is recoverable by re-parsing it through the SAME
      * `scriptValue` production the DDL grammar uses.
      *
      * 🔴 Its parse ([[parseStoredScript]]) feeds emission at ONE place, by the lead's decision
      * (story TF-1c, D-TF-40, reversing #385's "validation only" for it): `Table.merge`, through
      * [[rederived]], which parses into a tree of its own and hands it on, so every ALTER
      * re-derives a loaded computed column from its stored SQL. `expr` itself stays `None`, so
      * [[ScriptProcessor.resolvedAgainst]] keeps its documented behaviour ("returns `this`
      * unchanged whenever there is no expression to re-derive from") and no stored Painless moves
      * under a table that is merely LOADED (`Table.update`, every query's schema load).
      *
      * 🔴 A text this grammar does NOT accept is SKIPPED, with a WARN, not rejected. A legacy or
      * hand-written `_meta.script.sql` must not block every future ALTER on that table; the cost of
      * the fail-open is that such a column's references go unchecked and its script is kept as
      * stored, which is exactly today's behaviour for it. A reviewer will challenge this: it is
      * deliberate.
      *
      * `lazy`, because its consumers (the projection drop, `validateScriptReferences`) can ask the
      * same processor and the parse is not free; a processor an ALTER re-derived reuses the parse
      * it was rendered from ([[rederivedFrom]]).
      */
    private[elastic] lazy val validationExpr: Option[PainlessScript] =
      expr.orElse(rederivedFrom).orElse(parseStoredScript())

    override def baseType: SQLType = dataType

    def processorType: IngestProcessorType = IngestProcessorType.Script

    override def properties: ListMap[String, Any] = ListMap(
      "description"    -> description.getOrElse(sql),
      "lang"           -> "painless",
      "source"         -> source,
      "ignore_failure" -> ignoreFailure
    )

  }

  /** Every column a `SCRIPT AS (…)` expression READS, paired with the function that consumes it.
    *
    * Both DDL defects this answers are the same one seen from two sides: a reference the table does
    * not have, and a reference whose DECLARED type the consuming function cannot take. Either way
    * the emitted Painless is written for a value the document will not carry.
    *
    * 🔴 The discriminator is `name.nonEmpty`, and that is a property of the AST rather than a
    * guess: a container node (the wrapper an expression is parsed into), a literal (`functions =
    * [LongValue]`) and `CURRENT_DATE` (`functions = [CurrentDate]`) ALL carry an empty name, and
    * only a real column reference carries one. Measured over arithmetic, CASE, CONCAT, nested calls
    * and constants.
    *
    * 🔴 The consuming function is `functions.LAST`, not the head. The chain is stored outermost
    * first — `YEAR(DATE_TRUNC(d, MONTH))` is `[Year, DateTrunc]` — so the function that actually
    * receives the column is the innermost one. Taking the head would check `YEAR`'s input against
    * the column and pass, or fail, for the wrong reason.
    */
  private[sql] object ScriptReferences {

    def of(script: PainlessScript): Seq[(Identifier, Option[SQLFunction])] = of(script, None)

    private def of(
      script: PainlessScript,
      enclosing: Option[SQLFunction]
    ): Seq[(Identifier, Option[SQLFunction])] = script match {
      case i: Identifier =>
        // 🔴 Two shapes, and only one of them puts the consumer on the identifier.
        // `YEAR(d)` parses as the identifier `d` CARRYING the chain, so its consumer is the
        // innermost of its own functions. `UPPER(n)` parses as a container whose function holds
        // `n` as an ARGUMENT, and there `n` has no chain at all -- its consumer is the function
        // that encloses it. Reading only `functions.lastOption` left every argument-shaped operand
        // unchecked, which accepted `UPPER(n)` over an INTEGER.
        val consumer = i.functions.lastOption.orElse(enclosing)
        val here = if (i.name.nonEmpty) Seq(i -> consumer) else Nil
        // ...and ALWAYS recurse: a named identifier can still carry arguments of its own, as
        // `DATE_DIFF(a, b, YEAR)` does.
        // 🔴 `filterNot(_ eq i)` is load-bearing, not tidiness. A `FunctionWithIdentifier`
        // (`DATE_PARSE`, `DATE_FORMAT`, `LAST_DAY`, `ISNULL`, ...) lists its OWN receiver in
        // `args`, so without it every such node yielded itself twice and the walk was 2^depth:
        // measured 16,384 pairs and 148 ms at depth 14, with one rejection message repeated 8
        // times for a 3-deep expression.
        here ++ i.functions.flatMap(f => operandsOf(f, i).flatMap(of(_, Some(f))))
      // 🔴 A CASE's WHEN condition is a CRITERIA, not an identifier -- `nosuch > 0` parses as a
      // `GenericExpression`. Without these arms the walk bottomed out at the condition and
      // `CASE WHEN nosuch > 0 THEN 1 ELSE 0 END` was accepted with an undeclared column in it.
      case e: Expression =>
        of(e.identifier, enclosing) ++
          // 🔴 BETWEEN's bounds are NOT reachable as a `PainlessScript`: `BetweenExpr.maybeValue`
          // is a `FromTo`, which is not one, so `n BETWEEN lo AND nosuch` walked to `n` alone and
          // the undeclared bound was ACCEPTED -- the original defect, reached through a criteria
          // class instead of a function. Found by independent review; the completeness guard now
          // carries a BETWEEN row.
          e.maybeValue.toSeq
            .flatMap {
              case ft: FromTo => Seq(ft.from, ft.to)
              case other      => Seq(other)
            }
            .collect { case p: PainlessScript => p }
            .flatMap(of(_, enclosing))
      case p: Predicate =>
        Seq(p.leftCriteria, p.rightCriteria)
          .collect { case c: PainlessScript => c }
          .flatMap(of(_, enclosing))
      // 🔴 A function can also appear as an operand DIRECTLY, with no identifier wrapping it:
      // in `(a + b) * e` the left operand of `*` is the `ArithmeticExpression` for `a + b`. Without
      // this arm the walk saw only `e`.
      case f: SQLFunction => operandsOf(f).flatMap(of(_, Some(f)))
      case _              => Nil
    }

    /** The operands a function READS.
      *
      * 🔴 NOT `FunctionN.args`, which is a TYPE-COMPUTATION list and not an operand list:
      * `Case.args` deliberately omits the WHEN conditions (it feeds `leastCommonSuperType` over the
      * result branches), so a walk over `args` alone accepted `CASE WHEN nosuch > 0 THEN 1 ELSE 0
      * END`. Anything carrying operands some other way is likewise invisible here -- the #318
      * failure mode, where enumerating by type fails OPEN and no rejection test notices.
      * `ScriptReferenceValidationSpec` guards it by asserting this walk finds exactly the columns
      * the EMISSION reads, derived independently; that assertion is what caught the `Case`
      * omission.
      */
    /** The operands of `f`, EXCLUDING the receiver `self` already being visited.
      *
      * 🔴 A `FunctionWithIdentifier` (`DATE_PARSE`, `DATE_FORMAT`, `LAST_DAY`, `ISNULL`, ...) lists
      * its OWN receiver among its operands, so a naive walk yielded every such node twice and was
      * 2^depth -- measured 32 pairs at depth 5 for `LAST_DAY(LAST_DAY(...))`, and 16,384 at depth
      * 14. Reference equality does NOT catch it (the receiver is a distinct instance), so the
      * exclusion is by the trait that declares the relationship.
      */
    private def operandsOf(f: SQLFunction, self: Identifier): List[PainlessScript] =
      operandsOf(f).filterNot { arg =>
        f match {
          // the operand that IS this function's receiver -- `self` is already being visited
          case fwi: FunctionWithIdentifier => (fwi.identifier eq arg) || (fwi.identifier eq self)
          case _                           => false
        }
      }

    private def operandsOf(f: SQLFunction): List[PainlessScript] = f match {
      case c: Case =>
        c.expression.toList ++
          c.conditions.flatMap { case (cond, res) => List(cond, res) } ++
          c.default.toList
      case fn: FunctionN[_, _] => fn.args
      case _                   => Nil
    }
  }

  // `private[elastic]` and not `private[sql]`: the ALTER half of this rule lives in `core`
  // (`GatewayApi`), because only the point where an ALTER is APPLIED holds the whole table.
  /** May a column declared `declared` be handed to a function whose input type is `required`?
    *
    * 🔴 It takes BOTH relations because they answer complementary halves, and neither alone is
    * right -- measured:
    *
    *   - `matches` handles ABSTRACT input types. A function often declares `NUMERIC`, `TEMPORAL` or
    *     `ANY`, which no column is ever DECLARED as, and only `matches` relates a concrete type to
    *     its abstract supertype (`INT -> NUMERIC`, `ANY -> TEMPORAL`). `canConvert` says false.
    *   - `canConvert` handles CONCRETE widening inside one family. `DATE -> DATETIME` is the
    *     published `DATE_DIFF(birthdate, CURRENT_DATE, YEAR)` example, which stores `age` correctly
    *     on all four majors; `matches` says false, because it is a same-family IDENTITY check and
    *     deliberately not a conversion check. Using `matches` alone REJECTED that example.
    *
    * Both say false for every operand that must be refused (`KEYWORD -> TEMPORAL`, `INT ->
    * TEMPORAL`, `INT -> VARCHAR`, `BOOLEAN -> VARCHAR`, `KEYWORD -> NUMERIC`), so the union widens
    * what is ACCEPTED without weakening what is REJECTED.
    *
    * ⚠️ `canConvert` is READ here, never changed. Its "expansion only" numeric rule exists for
    * `TableDiff`, where loosening it would silently legalise a narrowing column-type change in an
    * ALTER. If this operand rule ever needs to be more permissive it needs its OWN relation --
    * widening `canConvert` would reach the schema-evolution check too.
    */
  private def acceptableOperand(declared: SQLType, required: SQLType): Boolean =
    // 🔴 A STRING-typed input is NOT checked, and that is a measured limit rather than an omission.
    // The declared `inputType` does not say whether the emission coerces: `CONCAT` and `UPPER` BOTH
    // declare VARCHAR, yet `CONCAT(a, n)` emits `String.valueOf(param2)` and stores `"ORD-42"`
    // correctly on ES 8.18.3, while `UPPER(n)` emits `param1.toUpperCase()` and breaks. Checking
    // the declared type rejected BOTH -- and `CONCAT(name, ' ', id)` is the most ordinary computed
    // column there is. `DATE_PARSE(d, 'yyyy-MM-dd')` over a declared DATE is the same shape: at
    // ingest `ctx.d` IS the raw JSON string, which is the reason the function exists.
    //
    // So the check is confined to the inputs where no coercion exists and the emission calls a
    // method straight on the operand -- temporal and numeric. That is also where the original
    // defect lives: a wrong declared type picks the wrong parse. `UPPER(n)` is knowingly left
    // accepted; catching it needs the EMISSION's coercion behaviour, not a declared type.
    required.isInstanceOf[SQLLiteral] ||
    SQLTypeUtils.matches(declared, required) ||
    SQLTypeUtils.canConvert(declared, required)

  /** The columns `column`'s EXECUTING script reads that `projection` does not carry, in the order
    * the walk finds them and without duplicates.
    *
    * 🔴 ONE walk, and ONE lookup: `ScriptReferences.of` over [[ScriptProcessor.validationExpr]],
    * then `schema.find(id.path)` -- the same pair `validateScriptReferences` uses, so the
    * projection rule and the rejection rule cannot disagree about what a reference IS or about how
    * a `STRUCT` path resolves. A second walk here would be a second answer to the same question.
    *
    * 🔴 A `materialized` (`STORED`) script is NOT considered. It emits nothing (`Column.processors`
    * is `script.filterNot(_.materialized)`), and carrying the derivation forward into an index
    * whose source operands deliberately did not survive is the documented POINT of `STORED` -- the
    * same carve-out `validateScriptReferences` makes.
    */
  private def unsatisfiedScriptReferences(column: Column, projection: Schema): Seq[String] =
    scriptReads(column).getOrElse(Nil).filter(path => projection.find(path).isEmpty)

  /** The columns `column`'s EXECUTING script reads, in the order the walk finds them and without
    * duplicates; `None` when it has no such script, or one whose stored text cannot be parsed.
    */
  private def scriptReads(column: Column): Option[Seq[String]] =
    column.script
      .filterNot(_.materialized)
      .flatMap(_.validationExpr)
      .map(expr => ScriptReferences.of(expr).map(_._1.path).distinct)

  /** The objects that hold `path`, outermost first: `a` and `a.b` for `a.b.c`. */
  private def holders(path: String): Seq[String] =
    path.indices.collect { case i if path.charAt(i) == '.' => path.substring(0, i) }

  /** Whether the object at `outer` holds `inner`. */
  private def holds(outer: String, inner: String): Boolean =
    inner.length > outer.length && inner.charAt(outer.length) == '.' && inner.startsWith(outer)

  /** A column a script or a `DEFAULT` gives its value.
    *
    * @param reads
    *   the columns its script reads ([[scriptReads]]); none without a script
    */
  private case class WrittenColumn(column: Column, reads: Seq[String]) {
    val path: String = MultiSearch.fullPath(column)

    /** Whether a value written at `written` changes this column: its script reads that column, a
      * part of it or the object that holds it, or `written` is the object that holds this column.
      */
    def follows(written: String): Boolean =
      holds(written, path) ||
      reads.exists(read => read == written || holds(written, read) || holds(read, written))

    /** Whether its script reads the value the column itself is given: `LOWER(email)` on `email`. */
    val readsItself: Boolean = reads.exists(read => read == path || holds(read, path))
  }

  private object WrittenColumn {

    /** `column` when it is computed here from columns `table` declares, with the script that writes
      * it at its path ([[placedScript]]). `None` for a `STORED` one, for one whose stored text
      * cannot be parsed, and for one whose script reads a column `table` does not declare (a
      * materialized view's reads its source's): the stored row does not hold that operand.
      */
    def computed(column: Column, table: Schema): Option[WrittenColumn] =
      for {
        reads <- scriptReads(column)
        if reads.forall(path => table.find(path).isDefined)
        script <- column.script
        placed <- placedScript(column, script, table)
      } yield WrittenColumn(
        if (placed eq script) column else column.copy(script = Some(placed)),
        reads
      )
  }

  /** `script`, the script of `column`, when it writes the column at its path. A stored script of a
    * `STRUCT`'s field may not, and never gave the field a value: versions before 0.27.0 wrote a
    * field three levels deep at its last two names, and their `ALTER TABLE` stored the references
    * of [[displacedSource]]. Such a script is derived again from its SQL; `None` when it cannot be.
    */
  private def placedScript(
    column: Column,
    script: ScriptProcessor,
    table: Schema
  ): Option[ScriptProcessor] =
    if (column.struct.isEmpty || script.expr.isDefined || script.materialized) Some(script)
    else {
      val path = MultiSearch.fullPath(column)
      def placed(s: ScriptProcessor): Boolean = ScriptTarget.of(s.source).contains(path)
      val derived = script.rederived(table, path, column.keepsWrittenText)
      if (placed(script) && !displaced(column, script.source, derived.source)) Some(script)
      else Some(derived).filter(placed)
    }

  /** What an `ALTER TABLE` of a version before 0.27.0 stored for `source`, the script of `column`,
    * a `STRUCT`'s field: every `ctx.<name>` in it replaced, the beginning of a longer name included
    * (`ctx.addr.a` became `ctx.addr.addr.a`, and `ctx.year_of` became `ctx.meta.year_of` in the
    * script of `meta.y`).
    */
  private def displacedSource(column: Column, source: String): String =
    source.replace(ScriptTarget.reference(column.name), ScriptTarget.reference(column.path))

  /** Whether `source`, a stored script of `column`, names a column where [[displacedSource]] sends
    * one that `right`, the script of the same SQL, names. The columns are compared and not the
    * texts: each version writes its own Painless for one expression.
    */
  private def displaced(column: Column, source: String, right: String): Boolean = {
    val named = ScriptTarget.pathsOf(right)
    val moved = ScriptTarget.pathsOf(displacedSource(column, right)) -- named
    moved.nonEmpty && ScriptTarget.pathsOf(source).exists(moved)
  }

  /** Whether `p`, a processor that computes `column`, is a script that writes another place than
    * its path, or reads a [[displaced]] column, `right` being the script of its SQL.
    */
  private def misplaced(column: Column, p: IngestProcessor, right: String): Boolean =
    ScriptTarget.sourceOf(p).exists { source =>
      ScriptTarget.of(source).exists(_ != MultiSearch.fullPath(column)) ||
      displaced(column, source, right)
    }

  /** What `columns` read of each other: THE order of every pipeline that computes them, the table's
    * own ([[Table.defaultPipeline]]) and an UPDATE's ([[Table.recomputing]]).
    *
    * A column that reads itself (`email SCRIPT AS (LOWER(email))`) holds two values in turn, the
    * one the row gives and the one computed from it, and the order alone says which one another
    * column reads: `raw SCRIPT AS (email)` declared before it keeps the value given. Such a reader
    * stays on the side of it where it is.
    *
    * @param stored
    *   the position of each column in the pipeline the table has, by path: it says on which side a
    *   reader is, before the order of `columns` does, which is the one of their names in a table
    *   read back from Elasticsearch. Empty for a new table
    */
  private class Dependencies(
    val columns: List[WrittenColumn],
    stored: Map[String, Int] = Map.empty
  ) {

    private val byPath: Map[String, WrittenColumn] = columns.map(c => c.path -> c).toMap

    private val rank: Map[String, Int] = columns.map(_.path).zipWithIndex.toMap

    /** Whether the column at `reader` reads the one at `path` before `path` is computed from
      * itself.
      */
    private def readsGiven(reader: String, path: String): Boolean =
      byPath(path).readsItself && ((stored.get(reader), stored.get(path)) match {
        case (Some(i), Some(j)) => i < j
        case _                  => rank(reader) < rank(path)
      })

    /** Each column with each one it follows ([[WrittenColumn.follows]]), itself left out. */
    private val reading: List[(String, String)] = {
      val held = columns
        .flatMap(c => holders(c.path).map(_ -> c.path))
        .groupBy(_._1)
        .map { case (holder, parts) => holder -> parts.map(_._2) }
      columns.flatMap { c =>
        val read = c.reads ++ c.reads.flatMap(holders) ++ holders(c.path) ++
          c.reads.flatMap(held.getOrElse(_, Nil))
        read.distinct.filter(p => p != c.path && rank.contains(p)).map(c.path -> _)
      }
    }

    /** The columns the one at `path` is computed after, directly or through others, `after` giving
      * those of each column.
      */
    private def upstreamOf(
      path: String,
      after: Map[String, Seq[String]],
      found: Set[String] = Set.empty
    ): Set[String] =
      after
        .getOrElse(path, Nil)
        .foldLeft(found)((seen, p) => if (seen(p)) seen else upstreamOf(p, after, seen + p))

    /** The columns each one is computed after: those it follows, and the readers of the value it is
      * given ([[readsGiven]]), which do not follow it. Beside them, these readers, each with the
      * column it reads. A reader that also follows the column through another one is not of them:
      * it comes after both, and reads the value computed.
      */
    private val (sources, readingGiven): (Map[String, Seq[String]], Set[(String, String)]) = {
      val (ofGiven, ofComputed) =
        reading.partition { case (reader, path) => readsGiven(reader, path) }
      val followed =
        ofComputed.groupBy(_._1).map { case (reader, edges) => reader -> edges.map(_._2) }
      val (after, kept) = ofGiven.foldLeft((followed, Set.empty[(String, String)])) {
        case ((known, readers), (reader, path)) =>
          if (upstreamOf(reader, known).contains(path)) (known, readers)
          else
            (known.updated(path, known.getOrElse(path, Nil) :+ reader), readers + (reader -> path))
      }
      (columns.map(c => c.path -> after.getOrElse(c.path, Nil).distinct.sortBy(rank)).toMap, kept)
    }

    /** The columns whose given value the one at `path` reads. */
    def givenTo(path: String): Set[String] =
      readingGiven.collect { case (reader, read) if reader == path => read }

    /** These columns in the order of a table whose pipeline computes them at the positions
      * `stored`.
      */
    def storedAt(stored: => Map[String, Int]): Dependencies =
      if (columns.exists(_.readsItself)) new Dependencies(columns, stored) else this

    private val upstream: Map[String, Set[String]] =
      columns.map(c => c.path -> upstreamOf(c.path, sources)).toMap

    /** The columns that read the one at `path` and that it reads, directly or through others. */
    def circleOf(path: String): Seq[String] =
      upstream(path).filter(p => p != path && upstream(p)(path)).toSeq.sortBy(rank)

    /** The columns to compute before the one at `path`: those it follows, but those that follow it
      * too, of which none comes first.
      */
    def before(path: String): Seq[String] = sources(path).filterNot(p => upstream(p)(path))

    /** [[columns]], each after the ones it follows and otherwise as declared: columns that are in
      * such an order already are answered in it.
      */
    lazy val inOrder: List[WrittenColumn] =
      if (byPath.size < columns.size) columns
      else {
        val placed = scala.collection.mutable.LinkedHashSet.empty[String]
        def place(path: String): Unit =
          if (!placed.contains(path)) {
            before(path).foreach(place)
            placed += path
            ()
          }
        columns.foreach(c => place(c.path))
        placed.toList.map(byPath)
      }

    /** [[inOrder]], the columns a write can compute again, then those that read each other: each
      * one's old value is an operand of the others.
      */
    lazy val (recomputable, circular): (List[WrittenColumn], List[WrittenColumn]) =
      inOrder.partition(c => circleOf(c.path).isEmpty)
  }

  /** A step of a pipeline: `processors` write `path`, from the columns `reads`. */
  private case class WriteStep(path: String, reads: Seq[String], processors: Seq[IngestProcessor])

  /** The processors of `steps`, a date one leaves to another as it is stored. An ingest script
    * reads a date as Elasticsearch stores it, a text or a number, and fails on the object another
    * script has just written: where a LATER step reads the date a script writes, that script leaves
    * its text instead ([[ScriptTarget.storingText]]), the very one Elasticsearch would store. Every
    * other step is answered as it is.
    */
  private def datesAsStored(
    steps: Seq[WriteStep],
    isDate: String => Boolean
  ): Seq[IngestProcessor] =
    steps
      .foldRight((List.empty[WriteStep], Set.empty[String])) { case (step, (later, read)) =>
        val readLater = read(step.path) || holders(step.path).exists(read)
        val written =
          if (readLater && isDate(step.path))
            step.copy(processors = step.processors.map(ScriptTarget.storingText(_, step.path)))
          else step
        (written :: later, read ++ step.reads)
      }
      ._1
      .flatMap(_.processors)

  /** TF-2d (D6) -- the key of a MERGED table's `_meta` ([[mergedSchema]]) carrying what its members
    * disagree on and the merged columns cannot say:
    *   - [[MergedWindowKey]]: the smallest `index.max_inner_result_window` of the members (an unset
    *     one counts as Elasticsearch's 100), written only when some member sets it -- the merged
    *     table's `settings` stay empty ([[mergedInnerResultWindow]]);
    *   - [[MergedMappingsKey]]: each field path whose members map it with different Elasticsearch
    *     types (`Column.mappingType`), with those types ([[mixedMappings]]);
    *   - [[MergedTextsKey]]: each field path some member maps as an analyzed text, with what a
    *     comparison of its whole value must know and the merged column does not say
    *     ([[AnalyzedText]]), or `false` where the whole value cannot be compared;
    *   - [[MergedComputedKey]]: each computed column the members do not compute alike, with the
    *     expressions they compute it by ([[Table.computedFrom]]);
    *   - [[MergedPipelinesKey]]: the pipelines the members compute their columns with.
    *
    * Private to the process: [[Table.indexMappings]] and [[Table.sql]] drop it, so a `CREATE TABLE
    * … AS SELECT … FROM <pattern>` never writes it into its target, nor does `SHOW CREATE TABLE`
    * print it. Kept by `Table.update()` and `FieldCaps.table`, which keep every other `_meta` key.
    */
  private[elastic] val MergedKey: String = "merged_members"

  /** [[MergedKey]]'s entry: the members' smallest `index.max_inner_result_window`. */
  private val MergedWindowKey: String = NestedElements.MaxInnerResultWindowSetting

  /** [[MergedKey]] 's entry: the field paths the members map with different types, each with ONE
    * string of those types, sorted and joined by [[MergedTypesSeparator]] (`date,keyword`).
    */
  private val MergedMappingsKey: String = "mappings"

  /** [[MergedKey]] 's entry: the [[AnalyzedText]] of each field path whose merged column does not
    * say it.
    */
  private val MergedTextsKey: String = "texts"

  /** [[MergedKey]] 's entry: the computed columns the members do not compute alike, by path, each
    * with the SQL texts of its scripts.
    */
  private val MergedComputedKey: String = "computed"

  /** [[MergedKey]] 's entry: the default pipelines of the members, by name. */
  private val MergedPipelinesKey: String = "pipelines"

  /** The separator of the types of one path in [[MergedMappingsKey]]: no Elasticsearch type name
    * holds it. One `StringValue` per path, never a `StringValues`: each `StringValues` built
    * materialises its `Values` context bound's `TypeTag`, on every schema load of the pattern.
    */
  private val MergedTypesSeparator: String = ","

  /** TF-2d (D6) -- the Elasticsearch types whose `terms` keys are NUMBERS (a date's and a boolean's
    * included): the members of an index pattern that map a field with types of this one family have
    * partition keys Elasticsearch merges, across families it cannot. ONE closed set.
    */
  private[elastic] val NumberKeyedTypes: Set[String] = Set(
    "byte",
    "short",
    "integer",
    "long",
    "unsigned_long",
    "half_float",
    "float",
    "double",
    "scaled_float",
    "date",
    "date_nanos",
    "boolean"
  )

  /** TF-2d (D6) -- the family of the `terms` keys of a field Elasticsearch maps as `mappingType`:
    * `number` ([[NumberKeyedTypes]]), `ip` (keyed by its 16-byte encoding) or `string` (any other
    * type). A window level whose column the members of its source map in more than one family has
    * no faithful partition key (`SingleSearch.partitionKeyRefusal`).
    */
  private[elastic] def keyFamily(mappingType: String): String =
    if (NumberKeyedTypes.contains(mappingType)) "number"
    else if (mappingType == "ip") "ip"
    else "string"

  /** TF-2d (D6) -- the Elasticsearch types the members of the merged `table` map the field `path`
    * with, when they differ; empty for a field they agree on, for a single index and for any table
    * [[mergedSchema]] did not build. One lookup in the table's parsed entry
    * (`Table.mergedMappingTypes`, memoised on the immutable table).
    */
  private[elastic] def mixedMappings(table: Schema, path: String): Set[String] =
    table.mergedMappingTypes.getOrElse(path, Set.empty)

  /** TF-2d (D2, A-8) -- the smallest `index.max_inner_result_window` of the members of the merged
    * `table` ([[MergedKey]]), when some member sets it; `None` for any other table.
    */
  private[elastic] def mergedInnerResultWindow(table: Schema): Option[Int] =
    table.mergedWindow

  /** The [[MergedKey]] entry of `mappings`' `_meta`, when it has one. */
  private def mergedEntryOf(
    mappings: ListMap[String, Value[_]]
  ): Option[ListMap[String, Value[_]]] =
    mappings.get("_meta") match {
      case Some(ObjectValue(meta)) =>
        meta.get(MergedKey) match {
          case Some(ObjectValue(entry)) => Some(entry)
          case _                        => None
        }
      case _ => None
    }

  /** [[mergedInnerResultWindow]], parsed from the table's `mappings` (`Table.mergedWindow`). */
  private def mergedWindowOf(mappings: ListMap[String, Value[_]]): Option[Int] =
    mergedEntryOf(mappings).flatMap(_.get(MergedWindowKey)).collect {
      case IntValue(n) if n > 0 => n
    }

  /** [[mixedMappings]] of every path, parsed from the table's `mappings`
    * (`Table.mergedMappingTypes`).
    */
  private def mergedMappingTypesOf(
    mappings: ListMap[String, Value[_]]
  ): Map[String, Set[String]] =
    mergedEntryOf(mappings).flatMap(_.get(MergedMappingsKey)) match {
      case Some(ObjectValue(paths)) =>
        paths.iterator.collect { case (path, StringValue(types)) =>
          path -> types.split(MergedTypesSeparator).toSet
        }.toMap
      case _ => Map.empty
    }

  /** The [[AnalyzedText]] of every path [[mergedSchema]] recorded one for, parsed from the table's
    * `mappings` (`Table.mergedTexts`).
    */
  private def mergedTextsOf(
    mappings: ListMap[String, Value[_]]
  ): Map[String, Option[AnalyzedText]] =
    mergedEntryOf(mappings).flatMap(_.get(MergedTextsKey)) match {
      case Some(ObjectValue(paths)) =>
        paths.iterator.map { case (path, text) => path -> AnalyzedText.read(text) }.toMap
      case _ => Map.empty
    }

  /** The computed columns the members of a merged table do not compute alike, by path, with the SQL
    * texts of their scripts, parsed from the table's `mappings` (`Table.computedApart`).
    */
  private def mergedComputedOf(mappings: ListMap[String, Value[_]]): Map[String, Seq[String]] =
    mergedEntryOf(mappings).flatMap(_.get(MergedComputedKey)) match {
      case Some(ObjectValue(paths)) =>
        paths.iterator.collect { case (path, ObjectValue(texts)) => path -> texts.keys.toSeq }.toMap
      case _ => Map.empty
    }

  /** The default pipelines of the members of a merged table, parsed from the table's `mappings`. */
  private def mergedPipelinesOf(mappings: ListMap[String, Value[_]]): Seq[String] =
    mergedEntryOf(mappings).flatMap(_.get(MergedPipelinesKey)) match {
      case Some(ObjectValue(names)) => names.keys.toSeq
      case _                        => Nil
    }

  /** `mappings` without the [[MergedKey]] entry of their `_meta`: what a table WRITES (its index
    * mapping, its DDL). The same `mappings` when they carry none.
    */
  private def withoutMergedKey(mappings: ListMap[String, Value[_]]): ListMap[String, Value[_]] =
    mappings.get("_meta") match {
      case Some(ObjectValue(meta)) if meta.contains(MergedKey) =>
        val without: Value[_] = ObjectValue(meta - MergedKey)
        mappings + ("_meta" -> without)
      case _ => mappings
    }

  /** `table` (a merged one, [[mergedSchema]]) carrying its members' [[MergedKey]] entry: `window`,
    * `mixed`, `texts`, `computed` and `pipelines`, each only when it holds something; `table`
    * itself when none does.
    */
  private def withMergedEntry(
    table: Table,
    window: Option[Int],
    mixed: Seq[(String, Set[String])],
    texts: Seq[(String, Option[AnalyzedText])],
    computed: Seq[(String, Seq[String])],
    pipelines: Seq[String]
  ): Table =
    if (window.isEmpty && mixed.isEmpty && texts.isEmpty && computed.isEmpty && pipelines.isEmpty)
      table
    else {
      // a set of names, as an object: no `StringValues` (see `MergedTypesSeparator`)
      def named(names: Seq[String]): Value[_] =
        ObjectValue(listMapOf[String, Value[_]](names.iterator.map(_ -> BooleanValue(true))))
      // each path's types as one string (`MergedTypesSeparator`), the paths in one pass
      val paths: ListMap[String, Value[_]] =
        listMapOf[String, Value[_]](mixed.iterator.map { case (path, types) =>
          path -> StringValue(types.toSeq.sorted.mkString(MergedTypesSeparator))
        })
      val entry: Seq[(String, Value[_])] =
        window.toList.map(w => MergedWindowKey -> (IntValue(w): Value[_])) ++
        (if (paths.isEmpty) Nil
         else List(MergedMappingsKey -> (ObjectValue(paths): Value[_]))) ++
        (if (texts.isEmpty) Nil
         else
           List(
             MergedTextsKey -> (ObjectValue(
               listMapOf[String, Value[_]](texts.iterator.map { case (path, text) =>
                 path -> AnalyzedText.written(text)
               })
             ): Value[_])
           )) ++
        (if (computed.isEmpty) Nil
         else
           List(
             MergedComputedKey -> (ObjectValue(
               listMapOf[String, Value[_]](computed.iterator.map { case (path, scripts) =>
                 path -> named(scripts)
               })
             ): Value[_])
           )) ++
        (if (pipelines.isEmpty) Nil else List(MergedPipelinesKey -> named(pipelines)))
      val meta: ListMap[String, Value[_]] = table.mappings.get("_meta") match {
        case Some(ObjectValue(value)) => value
        case _                        => ListMap.empty
      }
      val withEntry: Value[_] = ObjectValue(meta + (MergedKey -> ObjectValue(ListMap(entry: _*))))
      table.copy(mappings = table.mappings + ("_meta" -> withEntry))
    }

  /** The schema an index PATTERN or a comma list (`FROM logs-*`) answers with, so it is typed as
    * the single index is: the union of its indices' columns, merged FIELD BY FIELD (the lead's
    * ruling of 2026-10-05) -- whether the schemas were read from the mappings or from `_field_caps`
    * (SCHEMA-7 D7).
    *
    *   - A field every index that maps it maps the SAME way -- the same type (a field no index
    *     declared is typed at the declaration seam, `schema.IndexField`: an undeclared `date` is a
    *     TIMESTAMP, like a declared one), the same date `format` (the one mapping option a
    *     statement's meaning depends on: a temporal literal is read against it), the same
    *     Elasticsearch type (`Column.mappingType`) -- keeps that type, whatever the indices
    *     disagree on elsewhere. A field one index maps and another does not is the one index's.
    *   - A field the indices map DIFFERENTLY takes the type the set operations give their branches
    *     (SCHEMA-7 D6: `MultiSearch.latticeType`, DuckDB's types, the #420 lattice -- a `keyword`
    *     and a `long` are a VARCHAR, an `integer` and a `long` a BIGINT, a DATE and a TIMESTAMP of
    *     one format a TIMESTAMP), as the index that decides it maps it -- when every index's value
    *     is read as a value of that type (`MultiSearch.readsInto`) and no index maps it with a type
    *     elasticsql does not write (`Column.foreignMapping`: a merged column has ONE Elasticsearch
    *     type, and an `ip` beside a `keyword` is neither).
    *   - Any other field two indices map differently gets no type (`SQLTypes.Any`): the lattice
    *     refuses them, gives them no type, or nests them; a BOOLEAN beside a number (kept as stored
    *     under the number), two date formats, a foreign type beside another. Nothing is refused on
    *     it and Elasticsearch answers for it, as it does with no schema at all (the ruling's rule
    *     4). It stays IN the schema: the name exists, and a subquery's scope must know it does.
    *   - Sub-fields (multi-fields, object properties) merge by the same rule, under their parent.
    *
    * The members are read in index-name order and every index's column is typed at once, so the
    * answer does not depend on the order Elasticsearch lists the indices in.
    *
    * 🔴 Found by review, MEASURED on Elasticsearch 8.18.3: `SELECT g, MAX(d) - MIN(d) FROM zwild_*
    * GROUP BY g` answered 2592000000 (milliseconds) where the single index answered 30 (days) --
    * with no schema attached a pattern was typed `Any` throughout, and the date-arithmetic rules
    * could not see a date. A first merge attached NOTHING as soon as the indices disagreed on one
    * field, which left every other field of such a pattern in that state.
    *
    * @return
    *   the merged schema, and every field it leaves with no type, by path, with the types the
    *   indices give it
    */
  private[elastic] def mergedSchema(
    name: String,
    members: Seq[(String, Schema)]
  ): (Schema, Seq[String]) = {
    def format(c: Column): Option[Value[_]] = c.options.get("format")
    def sameMapping(a: Column, b: Column): Boolean =
      a.dataType == b.dataType && format(a) == format(b) && a.mappingType == b.mappingType
    val conflicts = scala.collection.mutable.LinkedHashMap.empty[String, Set[String]]
    // TF-2d (D6) -- each path the members map with different Elasticsearch types, with those types:
    // written by the disagreement branch only, so a field the members agree on pays nothing
    val mixed = scala.collection.mutable.LinkedHashMap.empty[String, Set[String]]
    // each path some member maps as an analyzed text whose merged column does not say how to
    // compare its whole value (`query.TextEquality`): it is the `keyword` of another member, names
    // an analyzer an index does not have, or a sub-field another index normalizes. The column
    // itself stays: a table created from the pattern is mapped as it, a sort reads its type.
    // `None` where another member maps the path as a number, a date...: Elasticsearch finds `5.0`
    // for '5' there, and the text of `_source` is not the literal's, so the comparison keeps the
    // `term` query in every index
    val texts = scala.collection.mutable.LinkedHashMap.empty[String, Option[AnalyzedText]]
    // the column the indices that disagree on a field give it, as the deciding index maps it; `None`
    // for a field left with no type
    def latticeColumn(columns: Seq[Column]): Option[Column] =
      if (columns.exists(_.foreignMapping)) None
      else {
        val types = columns.map(MultiSearch.columnType)
        MultiSearch.latticeType(types).flatMap { case (deciding, result) =>
          val own = types(deciding)
          val scalar = result.sqlType match {
            case SQLTypes.Any | SQLTypes.Null | SQLTypes.Struct | SQLTypes.GeoPoint => false
            case _: SQLArray                                                        => false
            case _                                                                  => true
          }
          if (
            scalar && own.sqlType == result.sqlType && types.forall(MultiSearch.readsInto(_, own))
          ) {
            val column = columns(deciding)
            Some(
              if (result.sqlType.isTemporal) column
              else column.copy(options = column.options - "format")
            )
          } else None
        }
      }
    // SCHEMA-17 (A-162): a list declared on some members beside its scalar on the others -- the same
    // element type, Elasticsearch type and date format -- is the list (a scalar reads into it as a
    // list of one): `ARRAY<X>` beside X, `ARRAY<STRUCT>` over `object` beside a STRUCT, whose
    // fields merge by the rule below. A list declared in place on the newest index of a rolling
    // series must not leave the whole column with no type
    def listed(columns: Seq[Column]): Option[Column] = {
      def element(c: Column): SQLType = c.dataType match {
        case list: SQLArray => list.elementType
        case scalar         => scalar
      }
      columns.find(_.dataType.isInstanceOf[SQLArray]).filter { list =>
        columns.forall(c =>
          element(c) == element(list) && format(c) == format(list) &&
          c.mappingType == list.mappingType
        )
      }
    }
    // the computed columns the members do not compute alike, which an UPDATE through the merged name
    // cannot compute again: one pipeline runs on the rows of every member
    val apart = scala.collection.mutable.LinkedHashMap.empty[String, Seq[String]]
    var computing = false
    lazy val pipelines = members.map(_._2.defaultPipelineName)
    // every member computes the column by one expression, over operands it maps alike. One Painless
    // in all of them says it at no cost; the operands are compared only where the texts differ, as
    // between two versions of elasticsql
    def computedAlike(mapped: Seq[Column]): Boolean = {
      val scripts = mapped.flatMap(_.script)
      val first = scripts.head
      def sameOperands: Boolean =
        mapped.forall(sameMapping(mapped.head, _)) &&
        scriptReads(mapped.head).exists(_.forall { read =>
          val operands = members.map(_._2.find(read))
          operands.forall(o => o.isDefined && sameMapping(operands.head.get, o.get))
        })
      scripts.size == members.size &&
      pipelines.forall(_.isDefined == pipelines.head.isDefined) &&
      scripts.forall(s => s.script == first.script && s.materialized == first.materialized) &&
      (scripts.forall(_.source == first.source) || sameOperands)
    }
    def merge(perMember: Seq[List[Column]], parent: String): List[Column] = {
      // each member's columns by name, built once: a lookup per field and member is linear in the
      // pattern's width (a `find` per field and member was quadratic: 2 s for 200 indices of 2,000
      // fields, on every schema load of the pattern). The first of a name wins, as `find` did
      val byName = perMember.map(_.reverseIterator.map(c => c.name -> c).toMap)
      perMember.flatten
        .map(_.name)
        .distinct
        .map { column =>
          val path = s"$parent$column"
          val mapped = byName.flatMap(_.get(column))
          val first = mapped.head
          val multiFields = merge(mapped.map(_.multiFields), s"$path.")
          val merged = if (mapped.tail.forall(sameMapping(first, _))) {
            first.copy(multiFields = multiFields)
          } else {
            // one pass over the members' columns, no copy of them: a type already seen adds nothing
            val mappingTypes = mapped.foldLeft(Set.empty[String])(_ + _.mappingType)
            if (mappingTypes.size > 1) mixed.put(path, mappingTypes)
            listed(mapped).orElse(latticeColumn(mapped)) match {
              case Some(decided) => decided.copy(multiFields = multiFields)
              case None =>
                conflicts.put(path, mapped.map(_.dataType.typeId).toSet)
                first.copy(
                  dataType = SQLTypes.Any,
                  options = first.options - "format" - "type",
                  multiFields = multiFields
                )
            }
          }
          if (mapped.exists(_.analyzed)) {
            val text =
              if (mapped.forall(_.holdsText))
                Some(AnalyzedText.of(mapped, everywhere = mapped.size == members.size))
              else None
            if (merged.analyzedText != text) texts.put(path, text)
          }
          if (mapped.exists(_.script.exists(!_.materialized))) {
            computing = true
            if (!computedAlike(mapped))
              apart.put(path, mapped.flatMap(_.script).map(_.script).distinct)
          }
          merged
        }
        .toList
    }
    val columns = merge(members.sortBy(_._1).map(_._2.columns), "")
    val disagreements = conflicts.toSeq.map { case (path, types) =>
      s"'$path' (${types.filterNot(_ == SQLTypes.Any.typeId).toSeq.sorted.mkString(", ")})"
    }
    // TF-2d (D2, A-8) -- the members' smallest `index.max_inner_result_window`, an unset one
    // counting as Elasticsearch's default, only when some member sets it
    val windows = members.map(m => NestedElements.maxInnerResultWindow(Some(m._2)))
    val window =
      if (windows.exists(_.isDefined))
        Some(windows.map(_.getOrElse(NestedElements.DefaultInnerHitsSize)).min)
      else None
    (
      withMergedEntry(
        Table(name, columns = columns.sortBy(_.name)).update(),
        window,
        mixed.toSeq,
        texts.toSeq,
        apart.toSeq,
        if (computing) pipelines.flatten.distinct else Nil
      ),
      disagreements
    )
  }

  /** Reject a computed column whose expression reads a column the table does not declare, or hands
    * a column to a function that cannot take its declared type.
    *
    * 🔴 Runs on the RESOLVED table -- after `Table.update()` has settled every path and re-derived
    * every script -- which is why a forward reference such as `CREATE TABLE t (c INTEGER SCRIPT AS
    * (n + 1), n INTEGER)` is accepted: at that point `n` is in the column list regardless of
    * declaration order. Validating the PARSED columns instead would reject it.
    *
    * 🔴 The type read is the column's DECLARED type, never `Identifier.baseType`: `runtimeType`
    * collapses every temporal declaration to `Timestamp`, and the declaration is exactly what the
    * ingest emission needs -- a DATE column parses as a `LocalDate`, a TIMESTAMP as a
    * `ZonedDateTime`, and getting that wrong is the defect this rejects.
    *
    * 🔴 Runs in the scope of the script it judges (`SQLTypeUtils.validatingComputedColumns`): the
    * processor reads `ctx.<c>`, the whole value, so an `ARRAY<X>` operand is its declared type here
    * as in the processor's render, never D7's element (SCHEMA-6, lead R-66). Judged as the element,
    * `CAST(arr AS BIGINT)` was refused ("declared ARRAY<INT> and not INT") on CREATE and on every
    * later ALTER of a table holding it, while 0.24.0 accepted it.
    */
  private[elastic] def validateScriptReferences(schema: Schema): Either[String, Unit] =
    SQLTypeUtils.validatingComputedColumns(scriptReferenceErrors(schema))

  /** [[validateScriptReferences]]'s rules, in the scope it sets. */
  private def scriptReferenceErrors(schema: Schema): Either[String, Unit] = {
    // 🔴 A REGULAR table only. Every other table type projects columns from somewhere else, so its
    // own column list is not the population a reference is checked against: a materialized view's
    // computed column legitimately reads a column of its SOURCE (`effective_date` from
    // `createdAt`), and at ingest that value is in the incoming document even though the view never
    // declares it. Validating those here rejected an MV round-trip -- and MV deployment RENDERS a
    // stage's schema to DDL and runs the text, so it would have broken deployment, not a test.
    // Reaching them needs the source schema, which this seam does not hold.
    // 🔴 Issue #384, item 1 — the TEMPORAL check runs FIRST, ABOVE the `isRegular` carve-out
    // below, and deliberately so. That carve-out is argued about the reference POPULATION (a
    // materialized view's computed column legitimately reads a column of its SOURCE); a comparison
    // between a TIME and a date-carrying value needs no population at all, so inheriting the
    // exemption would have left an MV's computed column with the defect while a regular table's is
    // refused. Raised after review measured exactly that.
    //
    // It has to be here at all because in an INGEST script every temporal collapses to a
    // `ZonedDateTime` (story 21.8 rule 3), which ERASES a `CAST(ts AS TIME)` rather than honouring
    // it: `SCRIPT AS (CASE WHEN CAST(ts AS TIME) > ts THEN 1 ELSE 0 END)` emits `ts > ts` and
    // stores a confident, WRONG `0` for every document (measured on ES 8.18.3). Without it, making
    // those scripts run at all (item 3) would have turned a column that was silently ABSENT into
    // one that is silently WRONG, which is strictly worse.
    def temporalErrors(column: Column): Seq[String] =
      column.script
        .filterNot(_.materialized)
        .toSeq
        .flatMap(_.validationExpr)
        .flatMap {
          case chain: FunctionChain => Case.conditionsOf(chain)
          case _                    => Nil
        }
        .flatMap(_.temporalComparisonErrors)
        .map(reason => s"Column '${column.path}': $reason") ++
      column.multiFields.flatMap(temporalErrors)

    schema.columns.flatMap(temporalErrors).distinct match {
      case Nil    =>
      case errors => return Left(errors.mkString("; "))
    }

    // 🔴 Issue #382, the LEAD RULING of 2026-09-23 — a `NULLIF` whose two arguments RENDER types
    // SQL does not compare is a TYPE ERROR, and it is refused HERE for the same two reasons the
    // temporal check above is: it needs the RESOLVED table (at parse time every column is `Any`,
    // which matches everything, so `NULLIF(s, 0)` is indistinguishable from `NULLIF(n, 0)`), and
    // it needs no reference POPULATION, so it sits ABOVE the `isRegular` carve-out -- a
    // materialized VIEW's computed column is a regular script, and is refused too.
    //
    // ⚠️ `filterNot(_.materialized)` below is NOT that carve-out and does not contradict it: a
    // `materialized` (`STORED`) script EMITS NOTHING -- `Column.processors` is
    // `script.filterNot(_.materialized)` -- so there is no Painless for this rule to be right or
    // wrong about. `STORED` and "materialized view" are different things, and a reviewer read the
    // two as one, so they are spelled apart here.
    //
    // Without it the emitted script fails PER DOCUMENT, and `ScriptProcessor.ignoreFailure`
    // defaults to `true` in a computed column, so the failure is SWALLOWED and the column simply
    // DISAPPEARS: HTTP 200 over a document missing the value it asked for. See
    // `NullIf.typeMismatchError` for the three arms and what each one does wrong.
    def nullIfErrors(column: Column): Seq[String] =
      column.script
        .filterNot(_.materialized)
        .toSeq
        .flatMap(_.validationExpr)
        .flatMap {
          case chain: FunctionChain => NullIf.mismatchesOf(chain)
          case _                    => Nil
        }
        .map(reason => s"Column '${column.path}': $reason") ++
      column.multiFields.flatMap(nullIfErrors)

    schema.columns.flatMap(nullIfErrors).distinct match {
      case Nil    =>
      case errors => return Left(errors.mkString("; "))
    }

    // Date arithmetic refused by name -- `d * 2`, `d + d2`, `2 - d` -- for the same two reasons as
    // the NULLIF rule above: it needs the RESOLVED table, and no reference population, so it sits
    // above the `isRegular` carve-out too. An ingest script would otherwise fail per document, and
    // `ignore_failure` would swallow it into an absent column.
    def arithmeticErrors(column: Column): Seq[String] =
      column.script
        .filterNot(_.materialized)
        .toSeq
        .flatMap(_.validationExpr)
        .flatMap {
          case chain: FunctionChain => ArithmeticExpression.typeErrorsOf(chain)
          case _                    => Nil
        }
        .map(reason => s"Column '${column.path}': $reason") ++
      column.multiFields.flatMap(arithmeticErrors)

    schema.columns.flatMap(arithmeticErrors).distinct match {
      case Nil    =>
      case errors => return Left(errors.mkString("; "))
    }

    // A number converted to a DATE -- `(d - d2)::DATE`, `CAST(n AS DATE)` -- refused by name for
    // the same reasons, as a query refuses it (`Conversion.typeError`): the script would store the
    // number itself in a DATE column.
    def conversionErrors(column: Column): Seq[String] =
      column.script
        .filterNot(_.materialized)
        .toSeq
        .flatMap(_.validationExpr)
        .flatMap {
          case chain: FunctionChain => convert.typeErrorsOf(chain)
          case _                    => Nil
        }
        .map(reason => s"Column '${column.path}': $reason") ++
      column.multiFields.flatMap(conversionErrors)

    schema.columns.flatMap(conversionErrors).distinct match {
      case Nil    =>
      case errors => return Left(errors.mkString("; "))
    }

    if (!schema.isRegular) return Right(())

    def columnErrors(column: Column): Seq[String] =
      // 🔴 A `STORED` column is skipped: `Column.processors` is `script.filterNot(_.materialized)`,
      // so it emits NOTHING that can run at ingest, and the whole justification for this check --
      // "the emitted Painless is written for a value the document will not carry" -- does not
      // apply. It is also the documented POINT of `STORED`: the same column is an executing
      // `SCRIPT AS` in the index that computes it and a `STORED` one in every index it flows into,
      // where the source columns deliberately did not survive the transform.
      column.script
        .filterNot(_.materialized)
        .toSeq
        .flatMap(_.validationExpr)
        .flatMap(ScriptReferences.of)
        .flatMap { case (id, consumer) =>
          schema.find(id.path) match {
            case None =>
              Seq(
                s"Column '${column.path}' reads '${id.path}', which does not exist " +
                s"in table '${schema.name}'"
              )
            case Some(referenced) =>
              consumer.collect { case fn: FunctionN[_, _] => fn }.toSeq.flatMap { fn =>
                if (acceptableOperand(referenced.dataType, fn.inputType)) Nil
                // A DATE, TIMESTAMP or DATETIME operand of `+` / `-` is date arithmetic, which the
                // rule above judges on BOTH operands -- a NUMERIC input type cannot say whether
                // `d - d2` is legal. A TIME is outside those rules and keeps this check.
                else if (
                  fn.isInstanceOf[ArithmeticExpression] && referenced.dataType.isTemporal &&
                  referenced.dataType != SQLTypes.Time
                )
                  Nil
                else
                  Seq(
                    s"Column '${column.path}' applies ${fn.sql} to '${id.path}', which is " +
                    s"declared ${referenced.dataType.typeId} and not ${fn.inputType.typeId}"
                  )
              }
          }
        } ++ column.multiFields.flatMap(columnErrors)

    schema.columns.flatMap(columnErrors).distinct match {
      case Nil    => Right(())
      case errors => Left(errors.mkString("; "))
    }
  }

  /** Attach `schema` to a DDL `SCRIPT AS (…)` expression, so each operand resolves to its declared
    * column and `SQLTypeUtils.coerce` can see a real type instead of `Any`.
    *
    * 🔴 It goes through the SAME `Identifier.update` every executed query uses, over a minimal
    * synthetic `SingleSearch`, rather than through a second identifier-resolution walk written for
    * DDL. A parallel walk would be a second derivation of "which column is this operand", and this
    * area has already paid for that four times over (story 21.3). Every `scriptValue` alternative
    * yields an `Identifier`, so one `update` call is the whole job.
    *
    * The synthetic statement carries no SELECT, no GROUP BY and one placeholder table: `update`
    * reads `request.schemas.get(<main table>)` first and falls back to `request.schema`, which is
    * the schema handed in here, so the table's NAME is irrelevant and no alias, bucket or field
    * alias can resolve. An operand the schema does not know simply keeps `col = None`.
    *
    * ⚠️ That was the lead's OQ-4 ruling, which also decided such a statement should be ACCEPTED.
    * The ACCEPTANCE half was overturned on 2026-09-20 ("Existence and type otherwise the painless
    * will not be accurate") and is now enforced by `validateScriptReferences`. RESOLUTION is
    * unchanged and still byte-for-byte today's emission: nothing rejected here, so nothing that
    * reaches emission behaves differently.
    *
    * 🔴 A temporal-SOURCE arm still must NOT fire here, and does not: the processor context makes
    * `SQLTypeUtils.coerce`'s `isProcessorContext` guard decline them, because in an ingest script
    * the operand is `ctx.<field>` — the raw JSON scalar — not the temporal object a query's
    * `doc['f'].value` yields. Attaching the schema is what makes those arms REACHABLE for the first
    * time, so that guard stops being theoretical the moment this function exists.
    */
  private[schema] def resolveAgainstSchema(
    script: PainlessScript,
    schema: Schema
  ): PainlessScript =
    script match {
      case id: Identifier =>
        id.update(
          SingleSearch(
            select = Select(Seq.empty),
            from = From(Seq(query.Table(schema.name))),
            where = None,
            schema = Some(schema)
          )
        )
      case other => other
    }

  /** The ONE place that knows how an ingest script names the column it computes.
    *
    * A `script` processor has no `field` property, so Elasticsearch stores nothing that says which
    * column it feeds. The only carrier was the processor `description` — an Elasticsearch **7.9+**
    * field, which 6.8 silently drops — and `IngestProcessor.apply` re-types a script processor from
    * it (`ScriptDescRegex`). Without it the read-back is an anonymous `GenericProcessor`, and
    * `IngestPipeline.diff` keys processors by `"<pipeline>-<type>-<column>"`, so it could never
    * match the processor that declared it: every ALTER reported it REMOVED and re-ADDED, on a
    * processor nobody had touched (21.8 Part F.1, the churn).
    *
    * 🔴 The identity was already in the script all along. `assign` is what `ScriptProcessor` emits
    * as the LAST statement of every generated source, so `of` reads back exactly what `assign`
    * wrote: ONE derivation of "which column does this script feed", used by both sides, rather than
    * a second one that can drift from it. `Column.update` relies on the same contract when it
    * rewrites the target of a nested column's script.
    *
    * `of` returns `None` for any source this object did not write — a hand-authored `ALTER PIPELINE
    * … ADD PROCESSOR SCRIPT(…)`, say — and the caller keeps its content-addressed fallback, i.e.
    * exactly today's behaviour for anything unrecognised.
    */
  private[schema] object ScriptTarget {

    /** How an ingest script NAMES a column. `assign` writes an assignment to it; `Column.update`
      * rewrites it when a nested column's path changes. Both go through here so the format has one
      * spelling — the claim this object's name makes.
      */
    def reference(column: String): String = s"ctx.$column"

    def assign(column: String, expression: String): String = s"${reference(column)} = $expression"

    /** An ingest script, assembled from the two halves its producer ALREADY HOLDS: the PROLOGUE the
      * `PainlessContext` accumulated and the EXPRESSION the script rendered (issue #382).
      *
      * 🔴 It used to be re-derived: `fromScript` concatenated the two, split the result on `;` and
      * called the last part the expression. That works only while the expression is `;`-free, and a
      * `TRY_CAST` renders a `try`/`catch` STATEMENT, so the assignment landed INSIDE the `catch`
      * with no right-hand side — `... catch (Exception e) { return null; ctx.c = }`, which
      * Elasticsearch rejects, so `TRY_CAST` in a computed column had never worked. The literal half
      * of the same re-derivation was #373/#375. The cure for both is not a smarter scanner: it is
      * to stop throwing the boundary away and then hunting for it.
      *
      * 🔴 BYTE-PRESERVING, and that is a CONTRACT, not a nicety. `ScriptProcessor.source` is
      * persisted in `_meta` and `IngestPipeline.diff` compares it, so a gratuitous byte move
      * reports every such processor as changed on the next ALTER (the 21.8 Part F churn family).
      * The old assembly emitted `<prologue up to its last `;`> ctx.<c> = <expr>` with a prologue,
      * and a LEADING SPACE — `" ctx.c = …"` — without one. One rule reproduces both: trim the
      * prologue's trailing whitespace, then join with exactly one space. Trimming rather than
      * relying on the trailing space every declaration happens to carry also keeps the output
      * well-formed if one ever forgets it. Pinned in `ScriptProcessorAssemblySpec` ("exactly as
      * before").
      */
    def assemble(prologue: String, expression: String, column: String): String =
      s"${trimRight(prologue)} ${assign(column, expression.trim)}"

    /** `String.stripTrailing`, which is JDK 11+ and this build targets 8. */
    private def trimRight(s: String): String = {
      var end = s.length
      while (end > 0 && s.charAt(end - 1).isWhitespace) end -= 1
      s.substring(0, end)
    }

    /** The LAST `ctx.<column> = …` in `source`, which is the one `assign` appended.
      *
      * Greedy on purpose: every statement before it is a `def paramN = …` preamble, and those read
      * `ctx.<path>` on the RIGHT of the `=`, never on the left, so anchoring on the assignment and
      * taking the last match cannot pick one of them up.
      */
    def of(source: String): Option[String] =
      // 🔴 On the literals-blanked source, never the raw one. A string literal may legitimately
      // CONTAIN `ctx.<name> = ` -- `CONCAT(name, '; ctx.d = 1')` is ordinary SQL -- and the greedy
      // match then took the one inside the literal, reporting this processor as another column's.
      // `IngestPipeline.diff` keys processors by this, and a `Map` drops the loser of a collision
      // (issue #373). Blanking preserves offsets and length, so the captured name is unchanged
      // wherever no literal is involved.
      PainlessOperandForm.withoutLiterals(source) match {
        case Assignment(column) => Some(column)
        case _                  => None
      }

    /** 🔴 The separator set is "a STATEMENT boundary", not "a `;`" (issue #382). A prologue entry
      * may be a BLOCK — the hoisted `try { … } catch (Exception e) {} ` a safe cast declares — and
      * a block statement needs no `;` after it, so the assignment that follows one is preceded by
      * `} `. With `;` alone `of` answered `None` for every `TRY_CAST` computed column, which is not
      * cosmetic: `IngestPipeline.diff` keys a processor by this, and an unreadable identity falls
      * back to a content-addressed one — the ALTER churn family (21.8 Part F). Found by the
      * round-trip assertion in `ScriptProcessorAssemblySpec`, which is why `assign` and `of` are
      * asserted together rather than each on its own.
      */
    private val Assignment = """(?s).*(?:^|;|\})\s*ctx\.([A-Za-z0-9_.]+)\s*=[^=].*""".r

    /** The Painless `p` holds, when it is a script processor with a source of its own. */
    def sourceOf(p: IngestProcessor): Option[String] =
      if (p.processorType == IngestProcessorType.Script)
        p.properties.get("source").collect { case source: String => source }
      else None

    /** The column `p` writes: the one its script assigns ([[of]]), else the one it names. */
    def columnOf(p: IngestProcessor): String = sourceOf(p).flatMap(of).getOrElse(p.column)

    /** `p` running `source`, every other key of it kept. */
    def withSource(p: IngestProcessor, source: String): IngestProcessor =
      p match {
        case script: ScriptProcessor => script.copy(source = source)
        case stored: VerbatimProcessor =>
          val node = stored.node
          node.path(IngestProcessorType.Script.name) match {
            case script: ObjectNode => script.put("source", source)
            case _                  => node
          }
          stored.copy(stored = node)
        case other => other
      }

    /** The columns `source` names, `ctx.<path>`, without the method it calls on one. */
    def pathsOf(source: String): Set[String] =
      NamedPath
        .findAllMatchIn(PainlessOperandForm.withoutLiterals(source).replace("?.", "."))
        .map { m =>
          val path = m.group(1)
          if (m.group(2) == null) path else path.substring(0, math.max(path.lastIndexOf('.'), 0))
        }
        .filter(_.nonEmpty)
        .toSet

    private val NamedPath = """\bctx\.([A-Za-z0-9_.]+)(\s*\()?""".r

    /** `p`, which writes `column`, leaving there the text Elasticsearch stores for a date instead
      * of the date its script made, which no other ingest script can read: a day as it prints, a
      * date and time by `strict_date_optional_time_nanos` (three decimals at least, nine at most),
      * its offset when it has one. `p` itself when its script makes no date, or leaves that text
      * already ([[storesText]]).
      */
    def storingText(p: IngestProcessor, column: String): IngestProcessor =
      sourceOf(p) match {
        case Some(source) if of(source).contains(column) =>
          val code = PainlessOperandForm.withoutLiterals(source)
          // `LocalDate` names `LocalDateTime` too
          val makesDate = Seq("ZoneId", "ZonedDateTime", "LocalDate").exists(code.contains(_))
          if (!makesDate || storesText(p, column)) p
          else {
            val body = source.trim
            val end = if (body.endsWith(";") || body.endsWith("}")) " " else "; "
            withSource(p, source + end + textOf(column))
          }
        case _ => p
      }

    /** Whether `p` leaves the text of the date it writes in `column` ([[storingText]]). */
    def storesText(p: IngestProcessor, column: String): Boolean =
      sourceOf(p).exists(_.trim.endsWith(textOf(column)))

    /** The end [[storingText]] gives a script. */
    private def textOf(column: String): String = {
      val ref = reference(column)
      def text(offset: String, nanos: String): String =
        s"{ $ref = $ref.getNano() % 1000000 == 0 ? " +
        s"""$ref.format(DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSS$offset")) : """ +
        s"$ref.format(DateTimeFormatter.$nanos); }"
      s"if ($ref instanceof ZonedDateTime) ${text("XXX", "ISO_OFFSET_DATE_TIME")} " +
      s"else if ($ref instanceof LocalDateTime) ${text("", "ISO_LOCAL_DATE_TIME")} " +
      s"else if ($ref instanceof LocalDate) { $ref = $ref.toString(); }"
    }
  }

  /** The PUBLISHED entry point to the ingest-script assembly, for a caller outside this package
    * that renders its own Painless into a `PainlessContext(Processor)` and must produce the same
    * processor source (issue #382).
    *
    * 🔴 Deliberately a façade over ONE method rather than a widening of [[ScriptTarget]].
    * `reference` / `assign` / `of` are an internal round-trip contract that `Column.update` and
    * `IngestPipeline.diff` also depend on; publishing the object would publish all of it and invite
    * a fourth derivation of "which column does this script feed". The derivation stays in
    * `ScriptTarget`, beside `assign` and `of`, which is what keeps writing and reading in step.
    *
    * The known caller is `softclient4es-extensions`' materialized-view enrichment (`RequiredField`
    * / `FieldAnalyzer`), which carried a THIRD copy of the assembly — a raw `split(";")`, so it
    * inherited BOTH the #373 literal defect and this block one.
    */
  object IngestScript {

    /** @param prologue
      *   the rendered `PainlessContext` — the `def …;` declarations, possibly empty
      * @param expression
      *   the rendered script body, which must be an EXPRESSION (see
      *   `PainlessOperandForm.placeable`)
      * @param column
      *   the computed column the script feeds
      */
    def assemble(prologue: String, expression: String, column: String): String =
      ScriptTarget.assemble(prologue, expression, column)

    /** The EXPRESSION an ingest script writes into a column declared `declared`: `script` rendered
      * in the processor scope of `ctx`, then cast to the column's type as SQL's assignment does
      * (story TF-1c, A-9, `SQLTypeUtils.assignmentCast`). Render the prologue (`ctx.toString`)
      * AFTER it: the cast binds its value as a parameter of `ctx`.
      *
      * 🔴 The ONE seam every producer of an ingest script goes through (#292): a computed column's
      * processor (`ScriptProcessor.fromScript`), an UPDATE's SET, a materialized view's computed
      * field. A text written into a DATE / TIME / TIMESTAMP / DATETIME column was written as SQL
      * spells it (`2025-01-06 10:30:00`), which the `date` mapping refuses.
      *
      * @param ctx
      *   a `PainlessContext(Processor)`, empty or holding what the caller already declared
      * @param keepsWrittenText
      *   whether a text written into the column is stored as it is written
      *   (`Column.keepsWrittenText`, story TF-1c A-10 / A-11: its own date `format`, or a mapping
      *   that is not a date): then nothing is cast
      */
    def render(
      script: PainlessScript,
      declared: SQLType,
      ctx: PainlessContext,
      keepsWrittenText: Boolean = false
    ): String =
      renderAs(script, Some(declared), keepsWrittenText, ctx)._1

    /** [[render]] and the column's type: `declared`, else the type `script` writes
      * ([[SQLTypeUtils.processorType]], read AFTER the render as the processor always read it), and
      * then nothing is cast. The cast reads what the script writes AS WRITTEN
      * ([[SQLTypeUtils.writtenType]], D-TF-37): `CAST(ts AS VARCHAR)` writes a VARCHAR.
      */
    private[schema] def renderAs(
      script: PainlessScript,
      declared: Option[SQLType],
      keepsWrittenText: Boolean,
      ctx: PainlessContext
    ): (String, SQLType) = {
      val rendered = SQLTypeUtils.renderingIn(Some(ctx))(script.painless(Some(ctx)))
      val column = declared.getOrElse(SQLTypeUtils.processorType(script))
      val cast = SQLTypeUtils.assignmentCast(
        rendered,
        SQLTypeUtils.writtenType(script),
        column,
        keepsWrittenText,
        ctx
      )
      (cast, column)
    }
  }

  object ScriptProcessor {

    /** @param keepsWrittenText
      *   whether a text written into the column is stored as it is written
      *   (`Column.keepsWrittenText`, story TF-1c A-10 / A-11): every producer that knows the column
      *   passes it beside `dataType`
      */
    def fromScript(
      column: String,
      script: PainlessScript,
      dataType: Option[SQLType] = None,
      pipelineType: IngestPipelineType = IngestPipelineType.Default,
      materialized: Boolean = false,
      keepsWrittenText: Boolean = false
    ): ScriptProcessor = {
      val ctx = PainlessContext(PainlessContextType.Processor)
      // 🔴 The body is rendered FIRST and bound: rendering is what REGISTERS the parameters and the
      // hoisted locals, so `ctx` is only complete afterwards. An inline `s"$ctx${script.painless…}"`
      // would print an EMPTY prologue (the same trap `PainlessResidualsSpec.fieldOf` records). The
      // value is cast to the declared column type there (TF-1c, A-9), which binds one more.
      val (expression, columnType) = IngestScript.renderAs(script, dataType, keepsWrittenText, ctx)
      val prologue = ctx.toString
      // 🔴 The old assembly had a `case Array(single) if single.trim.startsWith("return ")` arm
      // that stripped a leading `return `. It is gone because it was DEAD, and #293's lesson is
      // that a dead branch beside a live one is worse than no branch (issue #382):
      //
      //   - `sql/src/main` contains exactly ONE emitter of the text `return ` — the safe cast's
      //     `catch (Exception e) { return null; }` — and that is the CONTEXT-FREE arm;
      //   - `fromScript` always supplies a context, so that arm is unreachable from here, and in
      //     any case the token is in the middle of the rendering rather than at its start;
      //   - `ScriptProcessorAssemblySpec`'s sweep asserts the property rather than the reasoning:
      //     no assembled source contains `return ` at all.
      val source = ScriptTarget.assemble(prologue, expression, column)
      ScriptProcessor(
        pipelineType = pipelineType,
        script = script.sql,
        column = column,
        // the declared type, else the type THIS script writes, read in its scope like its render
        // (#292)
        dataType = columnType,
        source = source,
        materialized = materialized,
        expr = Some(script)
      )
    }
  }

  case class RenameProcessor(
    pipelineType: IngestPipelineType = IngestPipelineType.Default,
    description: Option[String] = None,
    column: String,
    newName: String,
    ignoreFailure: Boolean = true,
    ignoreMissing: Option[Boolean] = None
  ) extends IngestProcessor {
    def processorType: IngestProcessorType = IngestProcessorType.Rename

    override def sql: String = s"$column RENAME TO $newName"

    override def properties: ListMap[String, Any] = ListMap(
      "description"    -> description.getOrElse(sql),
      "field"          -> column,
      "target_field"   -> newName,
      "ignore_failure" -> ignoreFailure
    ) ++ ignoreMissing
      .map("ignore_missing" -> _)
      .toMap

  }

  case class RemoveProcessor(
    pipelineType: IngestPipelineType = IngestPipelineType.Default,
    description: Option[String] = None,
    column: String,
    ignoreFailure: Boolean = true,
    ignoreMissing: Option[Boolean] = None
  ) extends IngestProcessor {
    def processorType: IngestProcessorType = IngestProcessorType.Remove

    override def sql: String = s"REMOVE $column"

    override def properties: ListMap[String, Any] = ListMap(
      "description"    -> description.getOrElse(sql),
      "field"          -> column,
      "ignore_failure" -> ignoreFailure
    ) ++ ignoreMissing
      .map("ignore_missing" -> _)
      .toMap

  }

  /** The `_id` of a document whose table declares a PRIMARY KEY: each key column's value, in the
    * DECLARED order, joined by [[CompositeKey.separator]] -- `{{a}}||{{b}}` in the ingest pipeline,
    * `1||2` in the document. ONE definition for every place that builds or reads it:
    * [[PrimaryKeyProcessor]] renders the template, `IngestProcessor.apply` reads it back, and
    * `BulkApi` builds the same `_id` for a bulk upsert (`ON CONFLICT DO UPDATE`, `COPY INTO`),
    * which addresses the document by the `_id` it NAMES: MEASURED on 7.17.29 and 8.18.3, an upsert
    * whose `_id` differs from the pipeline's does not update the row, it adds a second one.
    *
    * 🔴 One mustache variable PER COLUMN. The template was `{{a\|\|b}}`: ONE variable, named
    * `a\|\|b`, that resolves to nothing, so the `_id` was empty and Elasticsearch rejected every
    * document ("if _id is specified it must not be empty") while `CREATE` reported success -- a
    * composite-key table, and every view with two GROUP BY keys, stored no rows.
    */
  object CompositeKey {

    /** `sql.composite-key-separator` is configured as a REGEX (`\|\|`); an `_id` is built with the
      * literal text that regex matches (`||`).
      */
    lazy val separator: String = literal(sqlConfig.compositeKeySeparator)

    /** The literal text of a separator regex: its backslash escapes removed, then CHECKED -- a
      * configured regex that does not match its own unescaped text (`[|]{2}`, `\Q||\E`) is refused
      * loudly instead of producing an `_id` layout nothing reads back.
      */
    def literal(regex: String): String = {
      val text = regex.replaceAll("""\\(\W)""", "$1")
      require(
        text.nonEmpty && java.util.regex.Pattern.matches(regex, text),
        s"sql.composite-key-separator must be a regex matching exactly one literal text: $regex"
      )
      text
    }

    /** The ingest template of the `_id`: one mustache variable per key column, in order. */
    def template(columns: Seq[String], separator: String = separator): String =
      columns.map(column => s"{{$column}}").mkString(separator)

    /** The key columns a template names, in order: the inverse of [[template]]. A template written
      * before the fix (`{{a\|\|b}}`) reads back as what it IS -- one variable -- so the pipeline
      * diff reports it as changed against the table's declared key.
      */
    def columns(template: String, separator: String = separator): Seq[String] =
      template.trim
        .split(java.util.regex.Pattern.quote(separator), -1)
        .toSeq
        .map(_.trim.stripPrefix("{{").stripSuffix("}}").trim)

    /** The `_id` of a document whose key columns hold `values`, in the declared order. */
    def id(values: Seq[String]): String = values.mkString(separator)

    /** Who writes a row's `_id`, hence the text of its key values: [[Table.keyForm]]. */
    sealed trait Form

    object Form {

      /** The table's pipeline renders [[template]]: Elasticsearch writes each value as the inside
        * of a JSON string (`a\b` as `a\\b`).
        *
        * A table NAMES its pipeline, and an `ALTER PIPELINE` or a user's own may hold anything: an
        * upsert reads it before it looks for a row ([[rendersTemplate]]).
        *
        * @param pipeline
        *   the table's default pipeline
        * @param finalPipeline
        *   the one run after it, if any ([[leavesKey]])
        */
      final case class Template(pipeline: String, finalPipeline: Option[String] = None) extends Form

      /** The table's pipeline runs [[nullAwareScript]]: a value's text, unescaped. */
      case object NullAware extends Form

      /** No pipeline writes the `_id`: the client's is stored, each value's text as it is. */
      case object ClientOnly extends Form
    }

    /** The `_id` of `document`, whose key is `columns` in their declared order: the one its table
      * stores it under, so that an upsert addresses the row its pipeline stored. The ONE rule for
      * every write built on the client.
      *
      * `Template` reads a column as Elasticsearch's mustache does: the top-level field of that
      * name, else, for a dotted one, the value along its path; an absent one is "". An explicit
      * NULL is refused ([[NullKeyColumn]]), except by `NullAware`, which writes [[NullComponent]]
      * for it.
      */
    def idOf(document: Map[String, Any], columns: Seq[String], form: Form): String =
      form match {
        case _: Form.Template =>
          id(columns.map { c =>
            valueOf(document, c) match {
              case Some(null)  => throw NullKeyColumn(c)
              case Some(value) => escaped(rendered(value))
              case None        => ""
            }
          })
        case Form.NullAware =>
          id(columns.map { c =>
            along(document, c.split('.').toList) match {
              case Some(value) if value != null => value.toString
              case _                            => NullComponent
            }
          })
        case Form.ClientOnly =>
          columns.find(c => document.get(c).exists(_ == null)).foreach(c => throw NullKeyColumn(c))
          textOf(document, columns)
      }

    /** The `_id` a plain INSERT sends: the key's text, which a pipeline that writes the `_id`
      * replaces, and under which any other table stores the row. A NULL is refused as [[idOf]]
      * refuses it.
      */
    def insertIdOf(document: Map[String, Any], columns: Seq[String], form: Form): String =
      form match {
        case _: Form.Template =>
          columns
            .find(c => valueOf(document, c).exists(_ == null))
            .foreach(c => throw NullKeyColumn(c))
          textOf(document, columns)
        case _ => idOf(document, columns, form)
      }

    /** The `_id` 0.25.0 gave `document`, whoever writes it: no escape, a top-level field only. */
    private def textOf(document: Map[String, Any], columns: Seq[String]): String =
      id(columns.map(c => String.valueOf(document.getOrElse(c, ""))))

    /** The `_id` 0.25.0 gave `document` in an upsert into a table whose `_id` is [[template]] 's,
      * where it may be another one than `id`, the one [[idOf]] gives it, or hold another row. A row
      * a table holds only through upserts is stored there. `None` when both are the one `_id` of
      * this key, and when it is empty: Elasticsearch stored nothing under it.
      */
    def earlierIdOf(
      document: Map[String, Any],
      columns: Seq[String],
      id: String
    ): Option[String] = {
      val earlier = textOf(document, columns)
      // 0.25.0 read no path: every value of a dotted column gave the text of an empty one
      def shared = columns.exists(c => c.indexOf('.') > 0 && !document.contains(c))
      if (earlier.isEmpty || (earlier == id && !shared)) None else Some(earlier)
    }

    /** The `_id` a row of a JOIN is given by the engine that runs it (`ArrowBulkAdapter.deriveId`,
      * softclient4es-arrow), the hex SHA-1 of its key's text, joined by the separator AS
      * CONFIGURED: the same text here, so that both address one row. `document` takes it where its
      * table's `_id` is not free: no other key has it.
      */
    def digestOf(document: Map[String, Any], columns: Seq[String]): String = {
      val text = columns
        .map(c => String.valueOf(valueOf(document, c).getOrElse("")))
        .mkString(sqlConfig.compositeKeySeparator)
      java.security.MessageDigest
        .getInstance("SHA-1")
        .digest(text.getBytes(java.nio.charset.StandardCharsets.UTF_8))
        .iterator
        .map(b => f"$b%02x")
        .mkString
    }

    /** Elasticsearch refuses a longer `_id` (in UTF-8 bytes), and an empty one. */
    private val MaxIdBytes = 512

    def writable(id: String): Boolean =
      id.nonEmpty &&
      (id.length * 3 <= MaxIdBytes ||
      id.getBytes(java.nio.charset.StandardCharsets.UTF_8).length <= MaxIdBytes)

    /** Whether `pipeline`, its JSON as Elasticsearch holds it, gives each row the `_id`
      * [[template]] renders from the key the client sent: it holds the table's own processor, and
      * no other may write the `_id` or a column of the key. One that comes after counts too: the
      * row would hold another key than the one it is addressed by.
      */
    def rendersTemplate(pipeline: String, columns: Seq[String]): Boolean = {
      val (own, others) = processorsOf(pipeline).partition(isTemplate(_, columns))
      own.nonEmpty && !others.exists(mayWriteKey(_, columns))
    }

    /** Whether no processor of `pipeline` may write the `_id` or a column of the key. */
    def leavesKey(pipeline: String, columns: Seq[String]): Boolean =
      !processorsOf(pipeline).exists(mayWriteKey(_, columns))

    private def processorsOf(pipeline: String): List[JsonNode] =
      mapper.readTree(pipeline).path("processors").elements().asScala.toList

    private def isTemplate(processor: JsonNode, columns: Seq[String]): Boolean = {
      val options = processor.path(IngestProcessorType.Set.name)
      options.path("field").asText() == "_id" &&
      options.path("value").asText() == template(columns) &&
      !Seq("if", "override", "copy_from", "media_type", "on_failure").exists(o => options.has(o))
    }

    /** Whether `processor` may write the `_id` or a column of the key: `true` for any whose writes
      * are not read here.
      */
    private def mayWriteKey(processor: JsonNode, columns: Seq[String]): Boolean = {
      val kind = processor.fieldNames().next()
      val options = processor.get(kind)
      def names(option: String): Seq[String] = {
        val value = options.path(option)
        val texts = if (value.isArray) value.elements().asScala.toList else List(value)
        texts.filter(_.isTextual).map(_.asText().stripPrefix("_source."))
      }
      val written: Option[Seq[String]] = kind match {
        case _ if options.has("on_failure")         => None
        case IngestProcessorType.DateIndexName.name => Some(Nil) // the `_index`
        case IngestProcessorType.Script.name        => scriptWrites(options.path("source").asText())
        case IngestProcessorType.Set.name | IngestProcessorType.Remove.name =>
          Some(names("field")).filter(_.nonEmpty)
        case IngestProcessorType.Rename.name => Some(names("field") ++ names("target_field"))
        case IngestProcessorType.Enrich.name => Some(names("target_field")).filter(_.nonEmpty)
        case "lowercase" | "uppercase" | "trim" | "convert" =>
          Seq(names("target_field"), names("field")).find(_.nonEmpty)
        case _ => None
      }
      written.forall(_.exists { name =>
        name.contains("{{") || ("_id" +: columns).exists { column =>
          column == name || column.startsWith(s"$name.") || name.startsWith(s"$column.")
        }
      })
    }

    /** The paths a Painless ingest script assigns; `None` when it uses `ctx` otherwise than through
      * a path (`ctx['a']`, `def d = ctx`), changes what a path holds by a method, or has no source
      * here (a stored script).
      */
    private def scriptWrites(source: String): Option[Seq[String]] = {
      val code = PainlessOperandForm.withoutLiterals(source)
      if (code.trim.isEmpty || UnreadWrite.findFirstIn(code).isDefined) None
      else Some(Assigned.findAllMatchIn(code).map(_.group(1).replace("?", "").drop(1)).toList)
    }

    private val UnreadWrite =
      """\bctx\b(?!\??\.\w)|\bctx(?:\??\.\w+)*\??\.(?:put|remove|clear|add)\w*\s*\(""".r

    private val Assigned =
      """\bctx((?:\??\.\w+)+)\s*(?:(?:[-+*/%&|^]|<<|>>>?)?=(?![=~])|\+\+|--)""".r

    /** The value of a key column as the template reads it, `Some(null)` for an explicit NULL. */
    private def valueOf(document: Map[String, Any], column: String): Option[Any] =
      document.get(column) match {
        case None if column.indexOf('.') > 0 => along(document, column.split('.').toList)
        case found                           => found
      }

    /** The value at `path`, `None` where a step is missing or is not an object. */
    @tailrec
    private def along(value: Any, path: List[String]): Option[Any] =
      value match {
        case fields: scala.collection.Map[_, _] =>
          val found = fields.asInstanceOf[scala.collection.Map[String, Any]].get(path.head)
          if (path.tail.isEmpty || found.isEmpty) found else along(found.get, path.tail)
        case _ => None
      }

    /** A value's text as mustache writes it: a list is a map of its positions (`{0=x, 1=y}`), what
      * it holds, and an object, the text of the Java collection Elasticsearch reads them into.
      */
    private def rendered(value: Any): String =
      value match {
        case text: String => text
        case items: scala.collection.Seq[_] =>
          items.iterator.zipWithIndex
            .map { case (item, i) => s"$i=${javaOf(item)}" }
            .mkString("{", ", ", "}")
        case other => String.valueOf(javaOf(other))
      }

    private def javaOf(value: Any): Any =
      value match {
        case items: scala.collection.Seq[_] =>
          val list = new java.util.ArrayList[Any](items.size)
          items.foreach(item => list.add(javaOf(item)))
          list
        case fields: scala.collection.Map[_, _] =>
          // a HashMap, as Elasticsearch parses a document: its order is the text's
          val map = new java.util.HashMap[Any, Any]()
          fields.foreach { case (name, field) => map.put(name, javaOf(field)) }
          map
        case other => other
      }

    /** `text` as Elasticsearch's mustache encodes it, with the encoder it uses: MEASURED equal on
      * 6.8.23, 7.17.29, 8.18.3 and 9.0.3. The very same String when nothing is escaped.
      */
    private[schema] def escaped(text: String): String = {
      var i = 0
      while (i < text.length && !isEscaped(text.charAt(i))) i += 1
      if (i == text.length) text
      else new String(JsonStringEncoder.getInstance().quoteAsString(text))
    }

    /** The characters `JsonStringEncoder.quoteAsString` escapes. */
    private[schema] def isEscaped(c: Char): Boolean = c < ' ' || c == '"' || c == '\\'

    /** TF-2c (D10, A-1) -- the `_id` component of a NULL key value in a NULL-aware key (a view's,
      * whose GROUP BY answers the NULL group): a NUL, which the template cannot write (a NULL
      * renders "" there, the `_id` of the key '') and no key value holds but a real NUL, which then
      * shares the NULL group's `_id`.
      */
    val NullComponent: String = "\u0000"

    /** TF-2c (D10, A-1) -- the Painless source of a NULL-aware `_id`: each key column's value as
      * the template reads it, `toString()`, which the template also escapes ([[Form]]) -- MEASURED
      * equal to the template on every key type a view groups by (Elasticsearch 8.18.3) -- or
      * [[NullComponent]] where the column is NULL or absent, joined by `separator`'s literal text
      * in the declared order. A dotted column is read along its path, as the template reads it. ONE
      * rendering: [[PrimaryKeyProcessor]] writes it, [[nullAwareColumns]] reads it back.
      */
    def nullAwareScript(columns: Seq[String], separator: String = separator): String = {
      val components = columns.zipWithIndex.map { case (column, i) =>
        val read = readOf(column)
        s"String c$i = $read == null ? nul : $read.toString();"
      }
      val joined = columns.indices.map(i => s"c$i").mkString(s" + '${painlessText(separator)}' + ")
      (("String nul = Character.toString((char) 0);" +: components) :+ s"ctx._id = $joined;")
        .mkString(" ")
    }

    /** The key columns of a NULL-aware `_id` source: the inverse of [[nullAwareScript]], `None` for
      * any other source.
      */
    def nullAwareColumns(source: String, separator: String = separator): Option[Seq[String]] = {
      val columns = NullAwareRead
        .findAllMatchIn(source)
        .map(m => PainlessSegment.findAllMatchIn(m.group(1)).map(s => unquoted(s.group(1))))
        .map(_.mkString("."))
        .toList
      Some(columns).filter(cs => cs.nonEmpty && nullAwareScript(cs, separator) == source)
    }

    /** TF-2c (D10, A-15) -- the `_meta` key of a table whose `_id` is NULL-aware
      * ([[PrimaryKeyProcessor.nullAware]]): `Table._meta` renders it `true`, `Table.update()`
      * re-derives it, [[declaredNullAware]] reads it back from a DDL text. Core-managed, like
      * `_meta.type`, not a user option.
      */
    val NullAwareMetaKey: String = "primary_key_null_aware"

    /** TF-2c (D10, A-15) -- the NULL-aware `_id` processor a DDL text declares: `_meta`'s
      * [[NullAwareMetaKey]] `true` over a non-empty PRIMARY KEY, else `None`. The ONE reader of
      * that key in a text (#292): `CreateTable.schema` passes it in `processors`, where
      * `Table.nullAwareKey` takes it, so the text of a view creates the pipeline the view reads
      * back with.
      */
    def declaredNullAware(
      mappings: ListMap[String, Value[_]],
      primaryKey: List[String]
    ): Option[PrimaryKeyProcessor] =
      mappings.get("_meta") match {
        case Some(ObjectValue(meta)) if primaryKey.nonEmpty =>
          meta.get(NullAwareMetaKey) match {
            case Some(BooleanValue(true)) =>
              Some(PrimaryKeyProcessor(column = "_id", value = primaryKey, nullAware = true))
            case _ => None
          }
        case _ => None
      }

    private val NullAwareRead =
      """String c\d+ = (ctx\['(?:[^'\\]|\\.)*'\](?:\?\.get\('(?:[^'\\]|\\.)*'\))*) == null""".r

    private val PainlessSegment = """'((?:[^'\\]|\\.)*)'""".r

    /** `ctx['a']`, or along a dotted path `ctx['a']?.get('b')`: NULL where any step is. */
    private def readOf(column: String): String = {
      val segments = column.split('.').toSeq.map(painlessText)
      s"ctx['${segments.head}']" + segments.tail.map(s => s"?.get('$s')").mkString
    }

    private def painlessText(text: String): String =
      text.replace("\\", "\\\\").replace("'", "\\'")

    /** The inverse of [[painlessText]], in one pass. */
    private def unquoted(text: String): String =
      PainlessEscape.replaceAllIn(text, m => scala.util.matching.Regex.quoteReplacement(m.group(1)))

    private val PainlessEscape = """\\(.)""".r
  }

  /** @param value
    *   the key columns in the DECLARED order, which is the order of the values in the `_id`
    * @param separator
    *   the `sql.composite-key-separator` REGEX; the `_id` joins with its literal text
    */
  case class PrimaryKeyProcessor(
    pipelineType: IngestPipelineType = IngestPipelineType.Default,
    description: Option[String] = None,
    column: String,
    value: Seq[String],
    ignoreFailure: Boolean = false,
    ignoreEmptyValue: Option[Boolean] = Some(false),
    separator: String = sqlConfig.compositeKeySeparator,
    /** TF-2c (D10, A-1) -- the `_id` written by a `script` processor
      * ([[CompositeKey.nullAwareScript]]) rather than the template, so a NULL key component is
      * [[CompositeKey.NullComponent]] and not "": the key of a view whose GROUP BY answers the NULL
      * group. Carried in `Table.processors`, which `Table.tableProcessors` takes it from; every
      * other key keeps the template.
      */
    nullAware: Boolean = false
  ) extends IngestProcessor {
    def processorType: IngestProcessorType =
      if (nullAware) IngestProcessorType.Script else IngestProcessorType.Set

    override def sql: String = s"PRIMARY KEY (${value.mkString(", ")})"

    override def properties: ListMap[String, Any] =
      if (nullAware)
        ListMap(
          "description"    -> description.getOrElse(sql),
          "lang"           -> "painless",
          "source"         -> CompositeKey.nullAwareScript(value, CompositeKey.literal(separator)),
          "ignore_failure" -> ignoreFailure
        )
      else
        ListMap(
          "description"    -> description.getOrElse(sql),
          "field"          -> column,
          "value"          -> CompositeKey.template(value, CompositeKey.literal(separator)),
          "ignore_failure" -> ignoreFailure
        ) ++ ignoreEmptyValue
          .map("ignore_empty_value" -> _)
          .toMap

  }

  case class SetProcessor(
    pipelineType: IngestPipelineType = IngestPipelineType.Default,
    description: Option[String] = None,
    column: String,
    value: Value[_],
    copyFrom: Option[String] = None,
    doOverride: Option[Boolean] = None,
    ignoreEmptyValue: Option[Boolean] = None,
    doIf: Option[String] = None,
    ignoreFailure: Boolean = true
  ) extends IngestProcessor {
    def processorType: IngestProcessorType = IngestProcessorType.Set

    def isDefault: Boolean = copyFrom.isEmpty && value != Null && (doIf match {
      case Some(i) if i.contains(s"ctx.$column == null") => true
      case _                                             => false
    })

    override def sql: String = {
      if (isDefault)
        return s"$column SET DEFAULT ${value.sql}"
      val base = copyFrom match {
        case Some(source) => s"$column COPY FROM $source"
        case None         => s"$column SET VALUE ${value.sql}"
      }
      val withOverride = doOverride match {
        case Some(overrideValue) => s"$base OVERRIDE $overrideValue"
        case None                => base
      }
      val withIgnoreEmpty = ignoreEmptyValue match {
        case Some(ignoreEmpty) => s"$withOverride IGNORE EMPTY VALUE $ignoreEmpty"
        case None              => withOverride
      }
      val withIf = doIf match {
        case Some(condition) => s"$withIgnoreEmpty IF $condition"
        case None            => withIgnoreEmpty
      }
      withIf
    }

    /** 🔴 `Value.unwrap`, not `value.value`. For a container the latter is the WRAPPED elements —
      * `Seq[Value[_]]` / `ListMap[String, Value[_]]` — and `properties` feeds this straight into
      * `mapToJsonNode`, which then serialises each element as a Jackson BEAN. `ALTER PIPELINE`
      * rewrites every processor of the merged pipeline, so an untouched list-valued processor would
      * be written back to Elasticsearch in that shape. For a scalar `unwrap` IS `value.value`, so
      * nothing else moves.
      */
    lazy val defaultValue: Option[Any] = {
      if (copyFrom.isDefined) None
      else
        value match {
          case IdValue | IngestTimestampValue => Some(s"{{${value.value}}}")
          case Null                           => None
          case _                              => Some(Value.unwrap(value))
        }
    }

    override def properties: ListMap[String, Any] = {
      ListMap(
        "description"               -> description.getOrElse(sql),
        "field"                     -> column,
        "ignore_failure"            -> ignoreFailure
      ) ++ defaultValue.map("value" -> _) ++
      copyFrom.map("copy_from" -> _) ++
      doOverride.map("override" -> _) ++
      doIf.map("if" -> _) ++
      ignoreEmptyValue.map("ignore_empty_value" -> _)
    }

    override def validate(): Either[String, Unit] = {
      for {
        _ <-
          if (value != Null && copyFrom.isDefined)
            Left(
              s"Only one of value or copy_from should be defined for SET processor on column $column"
            )
          else Right(())
      } yield ()
    }
  }

  case class DateIndexNameProcessor(
    pipelineType: IngestPipelineType = IngestPipelineType.Default,
    description: Option[String] = None,
    column: String,
    dateRounding: String,
    dateFormats: List[String],
    prefix: String,
    ignoreFailure: Boolean = true
  ) extends IngestProcessor {
    def processorType: IngestProcessorType = IngestProcessorType.DateIndexName

    override def sql: String = s"PARTITION BY $column (${TimeUnit(dateRounding).sql})"

    override def properties: ListMap[String, Any] = ListMap(
      "description"       -> description.getOrElse(sql),
      "field"             -> column,
      "date_rounding"     -> dateRounding,
      "date_formats"      -> dateFormats,
      "index_name_prefix" -> prefix,
      "ignore_failure"    -> ignoreFailure
    )

  }

  implicit def primaryKeyToDdlProcessor(
    primaryKey: List[String]
  ): Seq[IngestProcessor] = {
    if (primaryKey.nonEmpty) {
      Seq(
        PrimaryKeyProcessor(
          column = "_id",
          value = primaryKey,
          separator = sqlConfig.compositeKeySeparator
        )
      )
    } else {
      Nil
    }
  }

  sealed trait EnrichShapeRelation extends DdlToken {
    def name: String
    def sql: String = name.toUpperCase
  }

  object EnrichShapeRelation {
    case object Intersects extends EnrichShapeRelation {
      val name: String = "intersects"
    }

    case object Disjoint extends EnrichShapeRelation {
      val name: String = "disjoint"
    }

    case object Contains extends EnrichShapeRelation {
      val name: String = "contains"
    }

    case object Within extends EnrichShapeRelation {
      val name: String = "within"
    }

    case class Other(name: String) extends EnrichShapeRelation

    def apply(n: String): EnrichShapeRelation = n.toLowerCase match {
      case "intersects" => Intersects
      case "disjoint"   => Disjoint
      case "contains"   => Contains
      case "within"     => Within
      case other        => Other(other)
    }
  }

  case class EnrichProcessor(
    pipelineType: IngestPipelineType = IngestPipelineType.Default,
    description: Option[String] = None,
    column: String,
    policyName: String,
    field: String,
    maxMatches: Int = 1,
    ignoreFailure: Boolean = true,
    ignoreMissing: Option[Boolean] = None,
    overrideTarget: Option[Boolean] = None,
    shapeRelation: Option[EnrichShapeRelation] = None
  ) extends IngestProcessor {
    def processorType: IngestProcessorType = IngestProcessorType.Enrich

    def targetField: String = column

    override def sql: String = s"ENRICH USING POLICY $policyName FROM $field INTO $targetField"

    override def properties: ListMap[String, Any] = ListMap(
      "description"    -> description.getOrElse(sql),
      "policy_name"    -> policyName,
      "field"          -> field,
      "target_field"   -> targetField,
      "max_matches"    -> maxMatches,
      "ignore_failure" -> ignoreFailure
    ) ++ ignoreMissing.map("ignore_missing" -> _).toMap ++
      overrideTarget.map("override" -> _).toMap ++
      shapeRelation.map("shape_relation" -> _.sql).toMap
  }

  sealed trait IngestPipelineType {
    def name: String
  }

  object IngestPipelineType {
    case object Default extends IngestPipelineType {
      val name: String = "DEFAULT"
    }
    case object Final extends IngestPipelineType {
      val name: String = "FINAL"
    }
    case object Custom extends IngestPipelineType {
      val name: String = "CUSTOM"
    }
  }

  case class IngestPipeline(
    name: String,
    pipelineType: IngestPipelineType,
    processors: Seq[IngestProcessor]
  ) extends DdlToken {
    def sql: String =
      s"CREATE OR REPLACE PIPELINE $name WITH PROCESSORS (${processors.map(_.sql.trim).mkString(", ")})"

    def node: ObjectNode = {
      val node = mapper.createObjectNode()
      val processorsNode = mapper.createArrayNode()
      processors.foreach { processor =>
        processorsNode.add(processor.node)
        ()
      }
      node.put("description", sql)
      node.set("processors", processorsNode)
      node
    }

    override def ddl: String =
      s"CREATE OR REPLACE PIPELINE $name WITH PROCESSORS (${processors.map(_.ddl.trim).mkString(", ")})"

    def json: String = mapper.writeValueAsString(node)

    def diff(pipeline: IngestPipeline): List[PipelineDiff] = {

      val actual = this.processors

      val desired = pipeline.processors

      // 1. Index processors by logical key
      //
      // 🔴 21.8 Part F.1 — the churn lived in this one expression. A `script` processor is the only
      // kind Elasticsearch stores with no `field`, so an anonymous one has no column; processor
      // `description`, which `IngestProcessor.apply` re-types it from, is an ES 7.9+ field that 6.8
      // drops and that `PipelineApi` strips before sending on 6.x besides. Keyed by `column`, such
      // a processor could never match the one that DECLARED it: every ALTER reported it REMOVED and
      // re-ADDED, on a processor nobody had touched.
      //
      // The identity was in the script all along — `ScriptProcessor` writes `ctx.<column> = …` as
      // the last statement of every source it generates — so `ScriptTarget.of` reads back exactly
      // what `ScriptTarget.assign` wrote.
      //
      // 🔴 It is applied HERE and to BOTH sides, rather than inside `GenericProcessor.column`,
      // and that placement is the design. `column` is read by `Table.defaultPipeline`'s
      // `filterNot`, by `IngestPipeline.merge`, by `ProcessorRemoved.stmt` and by `describe`;
      // giving an anonymous processor a real column name there made a hand-added
      // `ADD PROCESSOR SCRIPT(ctx.age = 1)` collide with a declared `age SCRIPT AS (…)` column and
      // get DROPPED — data loss, to fix a cosmetic diff. Confined to the key, the recovery reaches
      // the only consumer that needs it, and because both sides derive it the same way from the
      // same string, a source `of` misreads still yields the SAME key on both sides and so cannot
      // manufacture a difference.
      def key(p: IngestProcessor) =
        s"${p.pipelineType.name}-${p.processorType.name}-${ScriptTarget.columnOf(p)}"

      /** 🔴 `Seq.toMap` DROPS the loser of a key collision, and the loser is a REAL processor: the
        * whole diff for it vanishes and the ALTER silently applies fewer changes than were asked
        * for (issue #382, F3, found by independent review).
        *
        * Two processors can share a key. A GENERATED script processor for column `c` sits beside a
        * hand-authored `ALTER PIPELINE … ADD PROCESSOR SCRIPT(… ctx.c = 2)`, and `columnOf`
        * recovers `c` from both -- correctly, since both really do assign that column. Issue #382
        * ENLARGED the population by widening the boundary set with `}`, so a foreign source whose
        * assignment follows a block now recovers an identity where it used to fall back to the
        * anonymous one; the CLASS pre-existed (a foreign source ending `…; ctx.c = 2` collided
        * before #382 too), so the repair is here, where the drop happens, rather than in the
        * boundary set -- and it closes the pre-existing half with it.
        *
        * 🔴 THE FALLBACK IS `p.column`, and the asymmetry is the whole design. Disambiguating a
        * colliding group by CONTENT looked right and is WRONG: only ONE side collides, so the
        * generated processor gained a suffix on the actual side that its unchanged counterpart on
        * the desired side did not, and a change became an add plus two removals (measured). A
        * colliding member falls back instead to the identity it had BEFORE the recovery --
        * `p.column`, which is the real column for a processor this codebase wrote and is already
        * content-addressed (`anonymous_<hash>`) for one it did not. Both sides derive it the same
        * way, and a side with no collision derives nothing at all, so an unchanged pair still
        * MATCHES.
        *
        * ⚠️ Keys that do not collide are untouched, so this is a no-op for every pipeline nobody
        * has hand-edited -- and the 21.8 Part F round trip stays an identity.
        *
        * ⚠️ RECORDED BOUNDARY: on Elasticsearch 6.8 a stored processor has no `description`, so the
        * GENERATED one reads back anonymous too and its fallback is a content hash rather than `c`.
        * A collision on 6.8 therefore still churns (remove + add) rather than reporting a change.
        * It no longer DROPS anything, which is what this repair is for; telling the two apart on
        * 6.8 would need content matching, which is a heuristic and a lead call.
        */
      def keyed(ps: Seq[IngestProcessor]): Map[String, IngestProcessor] = {
        def prefixed(id: String, p: IngestProcessor): String =
          s"${p.pipelineType.name}-${p.processorType.name}-$id"
        def collidingKeys(in: Seq[(String, IngestProcessor)]): Set[String] =
          in.groupBy(_._1).collect { case (k, group) if group.size > 1 => k }.toSet

        val recovered = ps.map(p => key(p) -> p)
        val colliding = collidingKeys(recovered)
        // 🔴 The fallback may land on a key a NON-colliding processor already holds, and that one
        // must keep it (issue #382, found by review). With `A`(column x, source recovers c),
        // `B`(column c, recovers c) and `C`(column x, recovers x), `A`'s fallback is `…-x`, which
        // is `C`'s untouched key: the residual ordinal below then renamed BOTH to `…-x#0`/`#1`, so
        // `C` -- unchanged, and still plain `…-x` on the other side, where nothing collides --
        // stopped matching and was reported Removed + Added. Reserving the keys nobody had to
        // derive keeps the promise three lines down true: a side with no collision derives nothing.
        val reserved = recovered.collect { case (k, _) if !colliding.contains(k) => k }.toSet
        val resolved = recovered.map { case (k, p) =>
          val fallback = prefixed(p.column, p)
          (if (colliding.contains(k)) {
             if (reserved.contains(fallback)) s"$fallback~" else fallback
           } else k) -> p
        }
        // ... and if the fallback ITSELF collides -- two script processors on ONE declared column,
        // the residual 21.8 Part F left open -- a deterministic content ordinal, so that nothing
        // is ever silently dropped even there.
        val residual = collidingKeys(resolved)
        resolved
          .groupBy(_._1)
          .toSeq
          .flatMap {
            case (k, group) if residual.contains(k) =>
              group
                .map(_._2)
                .sortBy(p => mapper.writeValueAsString(p.node))
                .zipWithIndex
                .map { case (p, i) => s"$k#$i" -> p }
            case (k, group) => Seq(k -> group.head._2)
          }
          .toMap
      }

      val desiredMap = keyed(desired)
      val actualMap = keyed(actual)

      val diffs = scala.collection.mutable.ListBuffer[PipelineDiff]()

      // 2. Added processors
      for ((k, p) <- desiredMap if !actualMap.contains(k)) {
        diffs += ProcessorAdded(p)
      }

      // 3. Removed processors
      for ((k, p) <- actualMap if !desiredMap.contains(k)) {
        diffs += ProcessorRemoved(p)
      }

      // 4. Modified processors
      for ((k, from) <- actualMap if desiredMap.contains(k)) {
        val to = desiredMap(k)
        from.diff(to) match {
          case Some(d) => diffs += ProcessorChanged(from, to, d)
          case None    => // identical → nothing
        }
      }

      // 5. Optional: detect reordering for processors where order matters
      diffs.toList
    }

    def merge(statements: Seq[AlterPipelineStatement]): IngestPipeline = {
      statements.foldLeft(this) { (current, alter) =>
        alter match {
          case AddPipelineProcessor(processor) =>
            current.copy(processors =
              current.processors.filterNot(p =>
                p.processorType == processor.processorType && p.column == processor.column
              ) :+ processor
            )
          case DropPipelineProcessor(processorType, column) =>
            current.copy(processors =
              current.processors.filterNot(p =>
                p.processorType == processorType && p.column == column
              )
            )
          case AlterPipelineProcessor(processor) =>
            current.copy(processors = current.processors.map { p =>
              if (p.processorType == processor.processorType && p.column == processor.column) {
                processor
              } else {
                p
              }
            })
        }
      }
    }

    /** This pipeline followed by `other`, whose processors take the place of this one's of the same
      * type and column. `other` is kept whole: two processors of it may write one column.
      */
    def merge(other: IngestPipeline): IngestPipeline =
      copy(processors =
        processors.filterNot(p =>
          other.processors.exists(processor =>
            p.processorType == processor.processorType && p.column == processor.column
          )
        ) ++ other.processors
      )

    def describe: Seq[ListMap[String, Any]] = processors.map(_.describe)

    /** What ALTER TABLE does to this pipeline, read live from Elasticsearch: change the processors
      * the table declares, and keep every other one, unchanged and in place.
      *
      * A live processor is OWNED when the table declared it BEFORE the statement (`before`, the
      * loaded table, not the merged one): the statement may change or remove only what the table
      * already had. Ownership is decided by [[diff]] 's own key (type plus identity, with the
      * script target recovery and the collision fallback), so this consumer of that key reads it
      * through the same function as every other one (#292).
      *
      * One fallback on content: a live processor the key does not match, whose content equals
      * (`IngestProcessor.diff` is empty) a declared processor no live one matched, is owned too;
      * pairs are 1:1. Elasticsearch 6.8 needs it: it keeps no processor `description`, so a
      * generated script reads back anonymous, and next to a user script assigning the same column
      * the two collide and fall back to their content ids. Without the pairing the generated script
      * is taken for a user one: every ALTER writes it twice, and DROP COLUMN keeps it.
      *
      * Every other live processor is UNDECLARED. The comparison puts them where they are, so they
      * never produce a diff entry and the diff on the owned processors is exactly the one against
      * `after` alone. The written pipeline is `after`'s processors, with the undeclared ones:
      *   - LEADING (before every owned processor) kept first, so a normalising processor still runs
      *     before the computed columns that read its output;
      *   - TRAILING (all the others) after them, in live order. An undeclared processor placed
      *     between two owned ones therefore moves after them when an owned processor changes;
      *   - written as Elasticsearch returned them ([[VerbatimProcessor]], from `verbatim`), never
      *     re-rendered through the typed model, which drops keys it does not model (`tag` and
      *     `on_failure` of a `set`, `ignore_missing` of a `rename`), nor through a Scala map: a
      *     re-rendered processor would be silently changed.
      *
      * @param before
      *   the pipeline the table declared before the statement
      * @param after
      *   the pipeline the table declares after it
      * @param stored
      *   the JSON this pipeline was read from, as Elasticsearch returned it; it is read again with
      *   [[IngestPipeline.verbatim]], position for position
      */
    def rewrite(
      before: IngestPipeline,
      after: IngestPipeline,
      stored: String
    ): PipelineRewrite = {
      val verbatim = IngestPipeline.verbatim(name, stored, pipelineType)
      require(
        verbatim.processors.size == processors.size,
        s"pipeline $name: the verbatim read holds ${verbatim.processors.size} processor(s), " +
        s"the typed read ${processors.size}"
      )
      def position(p: IngestProcessor): Int = processors.indexWhere(_ eq p)

      val declared = diff(before)
      val unpaired = scala.collection.mutable.ListBuffer[IngestProcessor]()
      unpaired ++= declared.collect { case ProcessorAdded(p) => p }
      val undeclared = declared
        .collect { case ProcessorRemoved(p) => p }
        .sortBy(position)
        .filterNot { p =>
          unpaired.indexWhere(q => p.diff(q).isEmpty) match {
            case -1 => false
            case i =>
              unpaired.remove(i)
              true
          }
        }
      val positions = undeclared.map(position)
      val leading = processors.indices.takeWhile(positions.contains)
      val trailing = positions.drop(leading.size)

      val compared = after.copy(processors =
        leading.map(processors) ++ after.processors ++ trailing.map(processors)
      )
      val written = after.copy(processors =
        leading.map(verbatim.processors) ++ after.processors ++ trailing.map(verbatim.processors)
      )
      val kept = before.copy(processors =
        leading.map(verbatim.processors) ++ before.processors ++ trailing.map(verbatim.processors)
      )
      // an ALTER applied in place leaves the processors in their own order
      val read = copy(processors = processors.zip(verbatim.processors).map { case (p, stored) =>
        if (undeclared.exists(_ eq p)) stored else p
      })
      val previous = Seq(before, kept).map(_.copy(name = name)) ++ Seq(this, read)
      PipelineRewrite(diff(compared), written, positions.map(verbatim.processors), stored, previous)
    }
  }

  object IngestPipeline {

    /** The pipeline `json` holds, read WITHOUT the typed model: each processor, in order, is a
      * [[VerbatimProcessor]] carrying its stored node, so writing it back writes what Elasticsearch
      * returned. [[IngestPipeline.rewrite]] writes the processors a table does not declare from
      * this read.
      */
    def verbatim(name: String, json: String, pipelineType: IngestPipelineType): IngestPipeline = {
      val processors = mapper.readTree(json).get("processors").elements().asScala.toList.map {
        processor => VerbatimProcessor(pipelineType, processor.deepCopy[ObjectNode]())
      }
      IngestPipeline(name = name, pipelineType = pipelineType, processors = processors)
    }

    def apply(
      name: String,
      json: String,
      pipelineType: Option[IngestPipelineType] = None
    ): IngestPipeline = {
      val ddlPipelineType = pipelineType.getOrElse(
        if (name.startsWith("default-")) IngestPipelineType.Default
        else if (name.startsWith("final-")) IngestPipelineType.Final
        else IngestPipelineType.Custom
      )
      val node = mapper.readTree(json)
      val processorsNode = node.get("processors")
      val processors = processorsNode.elements().asScala.toSeq.map { p =>
        IngestProcessor(ddlPipelineType, p)
      }
      IngestPipeline(
        name = name,
        pipelineType = ddlPipelineType,
        processors = processors
      )
    }
  }

  // ========================================================================
  // SCHEMA COMPONENTS
  // ========================================================================

  /** The Elasticsearch types of a field whose text is analyzed ([[Column.analyzed]]). */
  private val AnalyzedTypes: Set[String] =
    Set("text", "match_only_text", "search_as_you_type", "annotated_text")

  /** The Elasticsearch types of a field that holds properties, and no value of its own. */
  private val ObjectTypes: Set[String] = Set("object", "nested", "passthrough")

  /** The Elasticsearch types of a field whose value is the text `_source` holds. */
  private val TextTypes: Set[String] =
    AnalyzedTypes ++ Set("keyword", "constant_keyword", "wildcard")

  /** What a comparison of the whole value (`query.TextEquality`) must know of a text Elasticsearch
    * analyzes, in ONE index or in every index of a pattern.
    *
    * @param analyzer
    *   an `analyzer` the mapping declares; when `searched`, the one every index has for the field,
    *   `None` when they do not share one
    * @param searched
    *   whether an index searches the field with another analyzer than it indexes it with
    *   (`search_analyzer`): a `match` must then name `analyzer`
    * @param wholeFields
    *   the sub-fields whose terms are the values, in every index that maps them, each with the
    *   longest value it holds
    */
  private[sql] final case class AnalyzedText(
    analyzer: Option[String],
    searched: Boolean,
    wholeFields: Seq[(String, Int)]
  ) {

    /** The first sub-field that holds every value of `longest` characters or fewer. */
    def exactField(longest: Int): Option[String] = wholeFields.find(_._2 >= longest).map(_._1)

    /** As the entry of a table's `mappings` or of a column's options; [[AnalyzedText.read]] reads
      * it back.
      */
    private[schema] def value: Value[_] = {
      val fields: Value[_] = ObjectValue(
        listMapOf[String, Value[_]](wholeFields.iterator.map { case (name, longest) =>
          name -> IntValue(longest)
        })
      )
      val entry: Seq[(String, Value[_])] =
        analyzer.toList.map(a => "analyzer" -> (StringValue(a): Value[_])) ++
        List("searched" -> (BooleanValue(searched): Value[_]), "fields" -> fields)
      ObjectValue(ListMap(entry: _*))
    }
  }

  private[sql] object AnalyzedText {

    /** `None`, the whole value cannot be compared, as `false`; [[read]] reads both back. */
    private[schema] def written(text: Option[AnalyzedText]): Value[_] =
      text.fold[Value[_]](BooleanValue(false))(_.value)

    private[schema] def read(value: Value[_]): Option[AnalyzedText] = value match {
      case ObjectValue(entry) =>
        Some(
          AnalyzedText(
            analyzer = entry.get("analyzer").collect { case StringValue(a) => a },
            searched = entry.get("searched").exists {
              case BooleanValue(b) => b
              case _               => false
            },
            wholeFields = entry.get("fields") match {
              case Some(ObjectValue(fields)) =>
                fields.toList.collect { case (name, IntValue(longest)) => name -> longest }
              case _ => Nil
            }
          )
        )
      case _ => None
    }

    /** Of the ONE field `columns` map, an index each, one of them at least as an analyzed text;
      * `everywhere`: whether every index of the pattern maps it. An index that lacks the field may
      * lack its analyzer too, and Elasticsearch fails a `match` that names an analyzer the index
      * does not define, mapped or not.
      */
    private[schema] def of(columns: Seq[Column], everywhere: Boolean): AnalyzedText = {
      val analyzers = columns.map(_.optionText("analyzer")).distinct
      val searched = columns.exists(_.options.contains("search_analyzer"))
      AnalyzedText(
        analyzer =
          if (!searched) analyzers.flatten.headOption
          else if (everywhere && analyzers.size == 1) analyzers.head
          else None,
        searched = searched,
        wholeFields = wholeFields(columns)
      )
    }

    /** The sub-fields that hold the whole value in EVERY index that maps them, each with the
      * shortest of their limits: a `keyword` first, as a `terms` query over a `wildcard` is one
      * clause per value.
      */
    private def wholeFields(columns: Seq[Column]): Seq[(String, Int)] = {
      val fields = columns.flatMap(_.multiFields)
      val whole = fields.map(_.name).distinct.flatMap { name =>
        val named = fields.filter(_.name == name)
        val limits = named.flatMap(_.wholeValueLength.toList)
        if (limits.size == named.size)
          List((name, limits.min, named.exists(_.mappingType == "wildcard")))
        else Nil
      }
      val (wildcards, others) = whole.partition(_._3)
      (others ++ wildcards).map { case (name, longest, _) => name -> longest }
    }
  }

  /** Definition of a column within a table
    *
    * @param name
    *   the column name
    * @param dataType
    *   the column SQL type
    * @param script
    *   optional script processor associated to this column
    * @param multiFields
    *   optional multi fields associated to this column
    * @param defaultValue
    *   optional default value for this column
    * @param notNull
    *   whether this column is not null
    * @param comment
    *   optional comment for this column
    * @param options
    *   optional options for this column (search analyzer, ...)
    * @param struct
    *   optional parent struct column
    * @param lineage
    *   sequence of (table, column) pairs indicating the lineage of this column
    */
  case class Column(
    name: String,
    dataType: SQLType,
    script: Option[ScriptProcessor] = None,
    multiFields: List[Column] = Nil,
    defaultValue: Option[Value[_]] = None,
    notNull: Boolean = false,
    comment: Option[String] = None,
    options: ListMap[String, Value[_]] = ListMap.empty,
    struct: Option[Column] = None,
    lineage: ListMap[String, Seq[(String, String)]] =
      ListMap.empty // ✅ Key = path ID, Value = chain
  ) extends DdlToken {

    /** The column's name under its DIRECT parent's. Where the column is read or written in a
      * document, its path is `MultiSearch.fullPath`.
      */
    def path: String = struct.map(st => s"${st.name}.$name").getOrElse(name)
    private def level: Int = struct.map(_.level + 1).getOrElse(0)

    private def cols: ListMap[String, Column] = ListMap(
      multiFields.map(field => field.name -> field): _*
    )

    /* Recursive find */
    def find(path: String): Option[Column] = {
      if (path.contains(".")) {
        val parts = path.split("\\.")
        cols.get(parts.head).flatMap(col => col.find(parts.tail.mkString(".")))
      } else {
        cols.get(path)
      }
    }

    /** Flattens all lineage paths into a set of (table, column) pairs */
    def allLineageSources: Set[(String, String)] =
      lineage.values.flatten.toSet

    /** Gets the immediate sources (last element of each path) */
    def immediateSources: Set[(String, String)] =
      lineage.values.flatMap(_.lastOption).toSet

    /** Gets the original sources (first element of each path) */
    def originalSources: Set[(String, String)] =
      lineage.values.flatMap(_.headOption).toSet

    def _meta: ListMap[String, Value[_]] = {
      ListMap(
        "data_type" -> StringValue(dataType.typeId),
        "not_null"  -> StringValue(s"$notNull")
      ) ++ defaultValue.map(d => "default_value" -> d) ++ comment.map(ct =>
        "comment" -> StringValue(ct)
      ) ++ script
        .map { sc =>
          ObjectValue(
            // `column` is not the full path: nothing reads it, and another value would copy every
            // stored table that holds a field three levels deep at its next ALTER (`MappingsRules`)
            ListMap(
              "sql"      -> StringValue(sc.script),
              "column"   -> StringValue(path),
              "painless" -> StringValue(sc.source)
            ) ++ (if (sc.materialized) ListMap("materialized" -> BooleanValue(true))
                  else ListMap.empty[String, Value[_]])
          )
        }
        .map("script" -> _) ++ (if (multiFields.nonEmpty)
                                  ListMap(
                                    // SCHEMA-17 fix R-155 (A-188): built in one pass
                                    "multi_fields" -> ObjectValue(
                                      listMapOf[String, Value[_]](multiFields.iterator.map {
                                        field => field.name -> ObjectValue(field._meta)
                                      })
                                    ),
                                    // SCHEMA-6 (D9): the sub-fields in their DECLARED order --
                                    // Elasticsearch returns `properties` sorted and a `_meta`
                                    // object in no order, so only a list keeps it
                                    "field_order" -> StringValues(
                                      multiFields.map(field => StringValue(field.name))
                                    )
                                  )
                                else ListMap.empty[String, Value[_]]) ++ (if (lineage.nonEmpty) {
                                                                            // ✅ Lineage as map of paths
                                                                            ListMap(
                                                                              "lineage" -> ObjectValue(
                                                                                lineage.map { case (pathId, chain) =>
                                                                                  pathId -> ObjectValues(
                                                                                    chain.map {
                                                                                      case (
                                                                                            table,
                                                                                            column
                                                                                          ) =>
                                                                                        ObjectValue(
                                                                                          ListMap(
                                                                                            "table" -> StringValue(
                                                                                              table
                                                                                            ),
                                                                                            "column" -> StringValue(
                                                                                              column
                                                                                            )
                                                                                          )
                                                                                        )
                                                                                    }
                                                                                  )
                                                                                }
                                                                              )
                                                                            )
                                                                          } else ListMap.empty)
    }

    def updateStruct(): Column = {
      struct
        .map { st =>
          val updated = st.copy(multiFields = replacedSubField(st.multiFields, this))
          updated.updateStruct()
        }
        .getOrElse(this)
        .update()
    }

    def update(struct: Option[Column] = None): Column = {
      val updated = this.copy(struct = struct)
      val target = MultiSearch.fullPath(updated)
      // update script accordingly with new path (`retargeted`: a re-derived script keeps the
      // parse it was rendered from, which the ALTER's validation walks, story TF-1c, D-TF-40)
      val updated_script =
        script.map { sc =>
          sc.retargeted(
            column = target,
            source =
              // a script read back from Elasticsearch already writes the path: rewritten again, the
              // columns it reads whose name begins with this one's would be renamed
              if (struct.isDefined && ScriptTarget.of(sc.source).contains(name))
                sc.source.replace(ScriptTarget.reference(name), ScriptTarget.reference(target))
              else sc.source
          )
        }
      updated.copy(
        multiFields = multiFields.map { field =>
          field.update(Some(updated))
        },
        script = updated_script,
        options = options
      )
    }

    /** Re-derive this column's ingest script — and its sub-fields' — against `schema`.
      *
      * Runs AFTER [[update]], so `path` is settled and the derivation targets the final
      * `ctx.<path>` directly instead of patching a string that was built for a different name.
      */
    def resolveScript(schema: Schema): Column =
      copy(
        script =
          script.map(_.resolvedAgainst(schema, MultiSearch.fullPath(this), keepsWrittenText)),
        multiFields = multiFields.map(_.resolveScript(schema))
      )

    /** Story TF-1c (D-TF-40) -- this column with its computed script, and its sub-fields',
      * re-derived from the stored SQL when it was read back from Elasticsearch
      * ([[ScriptProcessor.rederived]]), against `schema`. For `Table.merge` alone. Runs, like
      * [[resolveScript]], on a column whose `path` is settled.
      */
    private[schema] def rederiveStoredScripts(schema: Schema): Column =
      copy(
        script = script.map(_.rederived(schema, MultiSearch.fullPath(this), keepsWrittenText)),
        multiFields = multiFields.map(_.rederiveStoredScripts(schema))
      )

    /** Whether this column, or a sub-field, holds a computed script read back from Elasticsearch
      * (no parsed expression) that it executes (not `STORED`): what `Table.merge` re-derives
      * (D-TF-40, [[ScriptProcessor.rederived]]).
      */
    private[schema] def holdsStoredScript: Boolean =
      script.exists(s => s.expr.isEmpty && !s.materialized) ||
      multiFields.exists(_.holdsStoredScript)

    /** This column, then its sub-fields at every depth, as declared. */
    private[schema] def withFields: List[Column] = this :: multiFields.flatMap(_.withFields)

    /** Story TF-1c (A-10, A-11) -- whether a text written into this column is stored AS IT IS
      * WRITTEN. THE predicate (#292) of the assignment cast's condition
      * (`SQLTypeUtils.assignmentCast`): a text written into a DATE / TIME / TIMESTAMP / DATETIME
      * column is cast to the instant it spells only when this is false. Every producer of the
      * column's ingest script reads it here: the DDL column, its re-derivation against the table
      * (`CREATE`, `ALTER`, a copied column), an `UPDATE`'s `SET`.
      *
      * True when the column
      *   - carries its OWN date `format`: the `format` option [[node]] writes into its mapping as
      *     it is (a column read back from Elasticsearch holds the option exactly when its mapping
      *     holds the attribute, `IndexField`); its format, not `strict_date_optional_time`, reads
      *     the text, and the cast's spelling is one it may refuse (A-10). Not the field `meta`'s
      *     `sql_format` (`FieldMeta`): it is written for a column with no format too
      *     (Elasticsearch's default) and left out past its value limit;
      *   - is not mapped as a date ([[mappingType]], the one Elasticsearch type of the column, is
      *     neither `date` nor `date_nanos`): `c TIMESTAMP ... OPTIONS (type = 'keyword')` stores
      *     the text itself, and a cast would change the stored value (A-11). `date_nanos` reads the
      *     cast's spelling as `date` does.
      */
    def keepsWrittenText: Boolean =
      options.contains("format") || (mappingType != "date" && mappingType != "date_nanos")

    def sql: String = {
      val opts = if (options.nonEmpty) {
        s" OPTIONS ${ObjectValue(options).ddl}"
      } else {
        ""
      }
      val defaultOpt = defaultValue.map(v => s" DEFAULT ${v.sql}").getOrElse("")
      val notNullOpt = if (notNull) " NOT NULL" else ""
      val commentOpt = comment.map(c => s" COMMENT '${escapeStringLiteral(c)}'").getOrElse("")
      val fieldsOpt = if (multiFields.nonEmpty) {
        s" FIELDS (\n\t${multiFields.mkString(s",\n\t")}\n\t)"
      } else {
        ""
      }
      // 🔴 The `STORED` marker MUST be rendered. The DDL text is the only carrier: `Table.update()`
      // rebuilds `_meta.columns` from the parsed columns, so a flag that lives only in `_meta` is
      // erased on the first round-trip and the suppressed processor comes back.
      val scriptOpt = script
        .map(s => s" SCRIPT AS (${s.script})${if (s.materialized) " STORED" else ""}")
        .getOrElse("")
      val tabs = "\t" * level
      s"$tabs${renderColumnName(name)} $dataType$fieldsOpt$scriptOpt$defaultOpt$notNullOpt$commentOpt$opts"
    }

    def asMap(table: Table): Seq[ListMap[String, Any]] = Seq(
      ListMap(
        "Field" -> path,
        "Type"  -> dataType.typeId,
        "Null" -> (if (notNull) {
                     "no"
                   } else {
                     "yes"
                   }),
        "Key"     -> (if (table.primaryKey.contains(path)) "PRI" else ""),
        "Default" -> defaultValue.map(_.value).getOrElse("NULL"),
        "Comment" -> comment.getOrElse(""),
        "Script"  -> script.map(_.script).getOrElse(""),
        "Extra"   -> ObjectValue(options).ddl
      )
    ) ++ multiFields.flatMap(_.asMap(table))

    def processors: Seq[IngestProcessor] =
      ownProcessors ++ multiFields.flatMap(_.processors)

    /** The processors that give this column its value, its sub-fields' not included: its script,
      * then its `DEFAULT`, for a value the script does not give.
      */
    private[schema] def ownProcessors: Seq[IngestProcessor] = {
      val target = MultiSearch.fullPath(this)
      val computed: Seq[IngestProcessor] =
        script.filterNot(_.materialized).map(st => st.copy(column = target)).toSeq
      computed ++ defaultAt(target).toSeq
    }

    /** The processor of this column's `DEFAULT`, writing it at `target`. */
    private[schema] def defaultAt(target: String): Option[SetProcessor] =
      defaultValue.map { dv =>
        SetProcessor(
          column = target,
          value = dv,
          doIf = Some {
            if (target.contains("."))
              s"""ctx.${target.split("\\.").mkString("?.")} == null"""
            else
              s"""ctx.$target == null"""
          }
        )
      }

    /** SCHEMA-7 (D2, A-60) -- THE Elasticsearch type of this column, for every consumer that turns
      * it into an Elasticsearch-side decision (#292): the mapping it is written with ([[node]]),
      * the `unmapped_type` of a sort over it, whether it is a proven key kind, its date format, its
      * doc-value reading, a type change of [[diff]].
      *
      * The column's `type` option when it has one, else the type elasticsql writes for its SQL type
      * (A-73). The option is the mapping's own `type`, kept by `IndexField.apply` when it is not
      * the one elasticsql writes (`ip`, `scaled_float`, `date_nanos`, ...), or the one a `CREATE
      * TABLE` / `ADD COLUMN` wrote (`c VARCHAR OPTIONS (type = 'keyword')`), which is written as it
      * was before the types were read. `ALTER ... SET DATA TYPE` -- the one change of a column's
      * type that keeps its options -- drops it for another type (`AlterColumnType`).
      */
    lazy val mappingType: String =
      options.get("type").map(_.value) match {
        case Some(kept: String) => kept
        case _                  => SQLTypeUtils.elasticType(dataType)
      }

    /** SCHEMA-7 (A-72) -- whether this column is a `date_nanos` field: THE predicate (#292) of the
      * date format it is read with (`TemporalLiterals.FieldFormat.of`) and of a day shift over it,
      * which keeps its nanoseconds (`ArithmeticExpression`).
      */
    lazy val dateNanos: Boolean = mappingType == "date_nanos"

    /** Whether [[mappingType]] is a type elasticsql does not write for [[dataType]] (SCHEMA-7 D2):
      * such a field's values are read by its SQL type, but Elasticsearch parses, sorts and filters
      * it its own way.
      */
    lazy val foreignMapping: Boolean = mappingType != SQLTypeUtils.elasticType(dataType)

    /** The option `name` as text. */
    private[schema] def optionText(name: String): Option[String] =
      options.get(name).map(v => String.valueOf(v.value))

    /** Whether Elasticsearch analyzes this column: its terms are the WORDS of a value, never the
      * value. A text whose `analyzer` is `keyword` holds the value itself.
      */
    private[sql] def analyzed: Boolean =
      AnalyzedTypes.contains(mappingType) && !optionText("analyzer").contains("keyword")

    /** What a comparison of the whole value must know of this column when Elasticsearch analyzes
      * it, `None` when a `term` query compares its value. THE answer (#292) for the comparisons
      * (`query.TextEquality`): read from the [[MergedKey]] option of a column `Table.asCompared`
      * answered, else from this column's own mapping.
      */
    private[sql] def analyzedText: Option[AnalyzedText] =
      options.get(MergedKey) match {
        case Some(text)       => AnalyzedText.read(text)
        case None if analyzed => Some(AnalyzedText.of(Seq(this), everywhere = true))
        case None             => None
      }

    /** The longest value the terms of this field hold as it is, `Int.MaxValue` when there is no
      * limit; `None` for a field whose terms are not the values: analyzed, normalized, holding a
      * `null_value` for a missing one, not indexed, or of no string type.
      */
    private[schema] def wholeValueLength: Option[Int] =
      if (optionText("index").contains("false")) None
      else
        mappingType match {
          case "keyword" | "wildcard" =>
            if (options.contains("normalizer") || defaultValue.isDefined) None
            else
              Some(
                optionText("ignore_above")
                  .flatMap(n => scala.util.Try(n.trim.toInt).toOption)
                  .getOrElse(Int.MaxValue)
              )
          case text if AnalyzedTypes.contains(text) && !analyzed => Some(Int.MaxValue)
          case _                                                 => None
        }

    /** Whether the value of this column is the text `_source` holds for it. */
    private[schema] def holdsText: Boolean = TextTypes.contains(mappingType)

    /** Whether this column is a multi-field: Elasticsearch fills it with the value of its parent,
      * and `_source` holds that value at the parent's path only. The other columns that have a
      * parent are the properties of an object.
      */
    private[sql] def multiField: Boolean =
      struct.exists(p => !ObjectTypes.contains(p.mappingType))

    /** Whether some ancestor of this column is mapped `nested`: Elasticsearch keeps the elements of
      * such a field as documents of their own, with no `_source`.
      */
    private[sql] def underNested: Boolean =
      struct.exists(parent => parent.mappingType == "nested" || parent.underNested)

    def node: ObjectNode = node(Nil)

    /** SCHEMA-17 (A-181) -- whether this column is a list of objects: its SQL type is
      * `ARRAY<STRUCT>`, whatever field Elasticsearch maps it as (`object` or `nested`). The ONE
      * predicate of a list of objects, read by the field `meta` core writes ([[listOverObject]])
      * and by the typing of a sub-path under it ([[underListOfObjects]]); never [[mappingType]].
      */
    def listOfObjects: Boolean = dataType == SQLTypes.Array(SQLTypes.Struct)

    /** SCHEMA-17 (A-181) -- whether some ancestor of this column is a list of objects
      * ([[listOfObjects]], `object` or `nested` alike): a sub-path under it holds the values its
      * objects hold, so a projection of it is a list (`MultiSearch.listedPath`). Read through the
      * ancestors `update` links ([[struct]]), as [[path]] is.
      */
    def underListOfObjects: Boolean =
      struct.exists(parent => parent.listOfObjects || parent.underListOfObjects)

    /** SCHEMA-17 (A-169) -- whether this column is a list of objects declared over an `object`
      * field (`ARRAY<STRUCT> OPTIONS (type = 'object')`, A-166): Elasticsearch refuses a `meta` on
      * the object, so its leaves carry the declaration ([[FieldMeta.ListsKey]]); a copy of it
      * writes the SQL type's own mapping, `nested` (A-167, [[Table.mergeWithSearch]]).
      */
    private[schema] def listOverObject: Boolean = listOfObjects && mappingType == "object"

    /** The ancestors' list depths of this column's sub-fields: each of this column's own one level
      * further up, and this column itself, one level up, when it is a list over `object`.
      */
    private def childListDepths(listDepths: Seq[Int]): Seq[Int] =
      (if (listOverObject) Seq(1) else Nil) ++ listDepths.map(_ + 1)

    /** The user's own `meta` keys of this field (the read side removed core's). */
    private def userMeta: Option[ListMap[String, Value[_]]] =
      options.get("meta") match {
        case Some(meta: ObjectValue) => Some(meta.value)
        case _                       => None
      }

    /** SCHEMA-17 (A-169) -- the paths, this column's and its sub-fields', whose core keys were left
      * out of the field's `meta`: with the user's own keys they would exceed Elasticsearch's
      * limits.
      */
    private[schema] def fieldMetaDropped(listDepths: Seq[Int]): Seq[String] = {
      val core = app.softnetwork.elastic.schema.FieldMeta.of(this, listDepths)
      val own =
        userMeta match {
          case Some(user)
              if core.nonEmpty &&
                app.softnetwork.elastic.schema.FieldMeta.merged(user, core).isEmpty =>
            Seq(path)
          case _ => Nil
        }
      own ++ multiFields.flatMap(_.fieldMetaDropped(childListDepths(listDepths)))
    }

    /** [[node]] of a column whose ancestors declared `ARRAY<STRUCT>` over an `object` field are
      * `listDepths` levels up: [[Table.indexMappings]] passes them down, the ONE mapping writer
      * every DDL path goes through (createIndex, `setMapping`, templates, migrations), so every
      * writer emits core's field `meta` (SCHEMA-17 A-169, [[FieldMeta]]).
      */
    private[schema] def node(listDepths: Seq[Int]): ObjectNode = {
      val root = mapper.createObjectNode()
      val esType = mappingType
      root.put("type", esType)
      dataType match {
        // `Char` joins them because story 21.5 gave it the same `elasticType` ("text"), and
        // Elasticsearch refuses `null_value` on a `text` field. The rule is "a text-mapped column
        // takes no null_value", with no "except" — leaving CHAR out would emit a mapping ES
        // rejects, which is a worse outcome than the `object` mapping it replaces.
        case SQLTypes.Varchar | SQLTypes.Text | SQLTypes.Char =>
        // do not set null_value for text types
        case _ =>
          defaultValue.foreach {
            case IngestTimestampValue => () // do not set null_value for ingest timestamp
            case dv => // set null_value for other types
              updateNode(root, ListMap("null_value" -> dv))
          }
      }
      if (multiFields.nonEmpty) {
        val name =
          esType match {
            case "object" | "nested" => "properties"
            case _                   => "fields"
          }
        val fieldsNode = mapper.createObjectNode()
        val depths = childListDepths(listDepths)
        multiFields.foreach { field =>
          fieldsNode.replace(field.name, field.node(depths))
        }
        root.set(name, fieldsNode)
      }
      // the kept `type` is [[mappingType]]'s to write: applied last, a stale one would undo a type
      // change (SCHEMA-7 D2)
      //
      // SCHEMA-17 (A-169): the field's `meta` is core's keys beside the user's own, all or none --
      // Elasticsearch REPLACES a field's `meta` on every mapping update, so the user's keys are sent
      // again each time, and core's are left out where together they would exceed its limits
      val core = app.softnetwork.elastic.schema.FieldMeta.of(this, listDepths)
      if (core.isEmpty) updateNode(root, options - "type")
      else
        options.get("meta") match {
          case Some(_: ObjectValue) | None =>
            updateNode(root, options - "type" - "meta")
            val user = userMeta.getOrElse(ListMap.empty[String, Value[_]])
            val meta = app.softnetwork.elastic.schema.FieldMeta.merged(user, core).getOrElse(user)
            if (meta.nonEmpty) updateNode(root, ListMap("meta" -> ObjectValue(meta)))
          // a `meta` that is no object is written as it is, as it always was
          case Some(_) => updateNode(root, options - "type")
        }
      root
    }

    def diff(desired: Column, parent: Option[Column] = None): List[ColumnDiff] = {
      val actual = this
      val diffs = scala.collection.mutable.ListBuffer[ColumnDiff]()

      // 1. Type: the Elasticsearch types (SCHEMA-7 A-61), `mappingType` -- a field elasticsql did
      // not create keeps its own type, and a change of it is a type change
      if (actual.mappingType != desired.mappingType) {
        parent match {
          case Some(p) =>
            diffs += FieldAltered(
              p.path,
              desired
            )
          case None =>
            diffs += ColumnTypeChanged(path, actual.dataType, desired.dataType)(
              actual.mappingType,
              desired.mappingType
            )
        }
      }

      // 2. Default
      (actual.defaultValue, desired.defaultValue) match {
        case (None, Some(v)) =>
          parent match {
            case Some(p) =>
              diffs += FieldAltered(
                p.path,
                desired
              )
            case None =>
              diffs += ColumnDefaultSet(path, v)
          }
        case (Some(_), None) =>
          parent match {
            case Some(p) =>
              diffs += FieldAltered(
                p.path,
                desired
              )
            case None => diffs += ColumnDefaultRemoved(path)
          }
        case (Some(a), Some(b)) if a != b =>
          parent match {
            case Some(p) =>
              diffs += FieldAltered(
                p.path,
                desired
              )
            case None => diffs += ColumnDefaultSet(path, b)
          }
        case _ =>
      }

      // 3. Script
      (actual.script, desired.script) match {
        case (None, Some(s)) =>
          parent match {
            case Some(p) =>
              diffs += FieldAltered(
                p.path,
                desired
              )
            case None =>
              diffs += ColumnScriptSet(path, s)
          }
        case (Some(_), None) =>
          parent match {
            case Some(p) =>
              diffs += FieldAltered(
                p.path,
                desired
              )
            case None => diffs += ColumnScriptRemoved(path)
          }
        case (Some(a), Some(b)) if a.sql != b.sql =>
          parent match {
            case Some(p) =>
              diffs += FieldAltered(
                p.path,
                desired
              )
            case None => diffs += ColumnScriptSet(path, b)
          }
        case _ =>
      }

      // 4. Comment
      (actual.comment, desired.comment) match {
        case (None, Some(c)) =>
          parent match {
            case Some(p) =>
              diffs += FieldAltered(
                p.path,
                desired
              )
            case None => diffs += ColumnCommentSet(path, c)
          }
        case (Some(_), None) =>
          parent match {
            case Some(p) =>
              diffs += FieldAltered(
                p.path,
                desired
              )
            case None => diffs += ColumnCommentRemoved(path)
          }
        case (Some(a), Some(b)) if a != b =>
          parent match {
            case Some(p) =>
              diffs += FieldAltered(
                p.path,
                desired
              )
            case None => diffs += ColumnCommentSet(path, b)
          }
        case _ =>
      }

      // 5. Not Null
      if (actual.notNull != desired.notNull) {
        parent match {
          case Some(p) =>
            diffs += FieldAltered(
              p.path,
              desired
            )
          case None =>
            if (desired.notNull) diffs += ColumnNotNullSet(path)
            else diffs += ColumnNotNullRemoved(path)
        }
      }

      // 6. Options -- but the kept `type`, which step 1 compares as `mappingType` (SCHEMA-7 D2)
      val optionDiffs =
        ObjectValue(actual.options - "type").diff(ObjectValue(desired.options - "type"))
      parent match {
        case Some(p) =>
          if (optionDiffs.nonEmpty) {
            diffs += FieldAltered(
              p.path,
              desired
            )
          }
        case None =>
          diffs ++= optionDiffs.map {
            case Altered(name, value) => ColumnOptionSet(path, name, value)
            case Removed(name)        => ColumnOptionRemoved(path, name)
          }
      }

      // 7. STRUCT / multi-fields
      val actualFields = actual.multiFields.map(f => f.name -> f).toMap
      val desiredFields = desired.multiFields.map(f => f.name -> f).toMap

      // 7.1. Fields added
      for ((name, f) <- desiredFields if !actualFields.contains(name)) {
        diffs += FieldAdded(path, f)
      }

      // 7.2. Fields removed
      for ((name, f) <- actualFields if !desiredFields.contains(name)) {
        diffs += FieldRemoved(path, name)
      }

      // 7.3. Fields modified
      for ((name, a) <- actualFields if desiredFields.contains(name)) {
        val d = desiredFields(name)
        diffs ++= a.diff(d, Some(desired))
      }

      diffs.toList
    }
  }

  case class PartitionDate(column: String, granularity: TimeUnit = TimeUnit.DAYS) extends DdlToken {
    def sql: String = s" PARTITION BY ${renderColumnName(column)} ($granularity)"

    val dateRounding: String = granularity.script.get

    val dateFormats: List[String] = granularity match {
      case TimeUnit.YEARS  => List("yyyy")
      case TimeUnit.MONTHS => List("yyyy-MM")
      case TimeUnit.DAYS   => List("yyyy-MM-dd")
      case TimeUnit.HOURS  => List("yyyy-MM-dd'T'HH", "yyyy-MM-dd HH")
      case TimeUnit.MINUTES =>
        List("yyyy-MM-dd'T'HH:mm", "yyyy-MM-dd HH:mm")
      case TimeUnit.SECONDS =>
        List("yyyy-MM-dd'T'HH:mm:ss", "yyyy-MM-dd HH:mm:ss")
      case _ => List.empty
    }

    def processor(table: Table): DateIndexNameProcessor =
      DateIndexNameProcessor(
        column = column,
        dateRounding = dateRounding,
        dateFormats = dateFormats,
        prefix = s"${table.name}-"
      )
  }

  case class ColumnNotFound(column: String, table: String)
      extends Exception(s"Column $column does not exist in table $table")

  case class ColumnAlreadyExists(column: String, table: String)
      extends Exception(s"Column $column already exists in table $table")

  /** A row whose primary key column `column` is NULL, where no `_id` holds one. */
  case class NullKeyColumn(column: String)
      extends Exception(s"Primary key column $column is NULL: a document key cannot be NULL")

  case class TableAlias(
    table: String,
    alias: String,
    filter: ListMap[String, Any] = ListMap.empty,
    routing: Option[String] = None,
    indexRouting: Option[String] = None,
    searchRouting: Option[String] = None,
    isWriteIndex: Boolean = false,
    isHidden: Boolean = false
  ) {

    /** Story TF-4 (D2) -- the ONE render of this alias, the `_alias` body every client sends at a
      * create and at an add. The filter is rendered as Jackson's `valueToTree` renders raw Scala
      * values (`TableAlias.plainJson`), a [[Value]] unwrapped first; anything else throws, naming
      * its class. The flags only when true.
      */
    def node: ObjectNode = {
      val node = mapper.createObjectNode()
      if (filter.nonEmpty) {
        node.set[JsonNode]("filter", TableAlias.plainJson(filter))
      }
      routing.foreach(r => node.put("routing", r))
      indexRouting.foreach(r => node.put("index_routing", r))
      searchRouting.foreach(r => node.put("search_routing", r))
      if (isWriteIndex) {
        node.put("is_write_index", true)
      }
      if (isHidden) {
        node.put("is_hidden", true)
      }
      node
    }

    def json: String = node

    def ddl: String = {
      val opts = scala.collection.mutable.ListBuffer[String]()
      if (filter.nonEmpty) {
        // TF-4 (D2, #292): the filter `node` renders, through the one alias-body builder (A-5)
        opts += s"filter = ${aliasBody(node.get("filter")).ddl}"
      }
      routing.foreach(r => opts += s"routing = '$r'")
      indexRouting.foreach(r => opts += s"index_routing = '$r'")
      searchRouting.foreach(r => opts += s"search_routing = '$r'")
      if (isWriteIndex) {
        opts += s"is_write_index = true"
      }
      if (isHidden) {
        opts += s"is_hidden = true"
      }
      // TF-4 (AC4): the statement the grammar parses back (`SET ALIAS <name> = (<options>)`);
      // v0.25.0 wrapped `<name> = …` in parentheses, which no parser production accepts
      s"ALTER TABLE $table SET ALIAS $alias = ${if (opts.nonEmpty) s"(${opts.mkString(", ")})"
      else "()"}"
    }
  }

  object TableAlias {

    /** Story TF-4 (D1 (a)) -- an alias as Elasticsearch answers it (its `_alias` body): the filter
      * as raw Scala values, the exact JSON text (`jsonNodeToMap`: maps, lists, strings, numbers,
      * booleans, `null`), never a [[Value]]. The text `"null"` stays the text.
      */
    def fromJson(table: String, alias: String, node: JsonNode): TableAlias = {
      val filter: ListMap[String, Any] = node.get("filter") match {
        case f: ObjectNode => jsonNodeToMap(f)
        case _             => ListMap.empty[String, Any]
      }
      def text(key: String): Option[String] =
        Option(node.get(key)).filter(n => n.isValueNode && !n.isNull).map(_.asText())
      def flag(key: String): Boolean =
        Option(node.get(key)).exists(n => n.isBoolean && n.asBoolean())
      TableAlias(
        table = table,
        alias = alias,
        filter = filter,
        routing = text("routing"),
        indexRouting = text("index_routing"),
        searchRouting = text("search_routing"),
        isWriteIndex = flag("is_write_index"),
        isHidden = flag("is_hidden")
      )
    }

    /** Story TF-4 (D2) -- a filter value as Jackson's `valueToTree` renders it with the core mapper
      * (`NON_NULL`: a `null` map entry is left out), TOTAL over what a filter holds: a [[Value]] is
      * unwrapped ([[Value.unwrap]]) and rendered; maps as objects (their order kept); iterables,
      * arrays and `Option` as arrays and values; strings, booleans, characters, numbers,
      * `java.time`, `java.util.Date`, `UUID` and enums as `valueToTree` renders them. Anything else
      * throws an `IllegalArgumentException` naming its class: a bean is never serialised (#457).
      */
    private[schema] def plainJson(value: Any): JsonNode = value match {
      case null        => mapper.getNodeFactory.nullNode()
      case None        => mapper.getNodeFactory.nullNode()
      case Some(v)     => plainJson(v)
      case v: Value[_] => plainJson(Value.unwrap(v))
      case s: String   => mapper.getNodeFactory.textNode(s)
      case b: Boolean  => mapper.getNodeFactory.booleanNode(b)
      case i: Int      => mapper.getNodeFactory.numberNode(i)
      case m: scala.collection.Map[_, _] =>
        val node = mapper.createObjectNode()
        m.foreach { case (k, v) =>
          if (v != null && v != None) node.set[JsonNode](String.valueOf(k), plainJson(v))
        }
        node
      case m: java.util.Map[_, _] =>
        val node = mapper.createObjectNode()
        m.asInstanceOf[java.util.Map[Any, Any]].asScala.foreach { case (k, v) =>
          if (v != null) node.set[JsonNode](String.valueOf(k), plainJson(v))
        }
        node
      case a: Array[_] =>
        val node = mapper.createArrayNode()
        a.foreach(v => node.add(plainJson(v)))
        node
      case i: Iterable[_] =>
        val node = mapper.createArrayNode()
        i.foreach(v => node.add(plainJson(v)))
        node
      case i: java.lang.Iterable[_] =>
        val node = mapper.createArrayNode()
        i.asInstanceOf[java.lang.Iterable[Any]].asScala.foreach(v => node.add(plainJson(v)))
        node
      case scalar
          if scalar.isInstanceOf[java.lang.Number] ||
            scalar.isInstanceOf[java.lang.Character] ||
            scalar.isInstanceOf[java.time.temporal.TemporalAccessor] ||
            scalar.isInstanceOf[java.time.temporal.TemporalAmount] ||
            scalar.isInstanceOf[java.util.Date] ||
            scalar.isInstanceOf[java.util.UUID] ||
            scalar.isInstanceOf[java.lang.Enum[_]] =>
        mapper.valueToTree[JsonNode](scalar)
      case other =>
        throw new IllegalArgumentException(
          s"an alias filter cannot hold a value of ${other.getClass.getName}: $other"
        )
    }

    /** An alias from its body as a [[Value]] (a table's alias, `Table.indexAliases`): the filter
      * unwrapped ALL the way down ([[Value.unwrap]], TF-4 D1 (b)): raw Scala values, never a
      * [[Value]] below its first key.
      */
    def apply(table: String, alias: String, value: Value[_]): TableAlias = {
      val obj = value.asInstanceOf[ObjectValue]
      val filter = obj.value.get("filter") match {
        case Some(ObjectValue(f)) =>
          f.map { case (k, v) => k -> Value.unwrap(v) }
        case _ => ListMap.empty[String, Any]
      }
      val routing = obj.value.get("routing") match {
        case Some(StringValue(r)) => Some(r)
        case _                    => None
      }
      val indexRouting = obj.value.get("index_routing") match {
        case Some(StringValue(r)) => Some(r)
        case _                    => None
      }
      val searchRouting = obj.value.get("search_routing") match {
        case Some(StringValue(r)) => Some(r)
        case _                    => None
      }
      val isWriteIndex = obj.value.get("is_write_index") match {
        case Some(BooleanValue(b)) => b
        case _                     => false
      }
      val isHidden = obj.value.get("is_hidden") match {
        case Some(BooleanValue(b)) => b
        case _                     => false
      }
      TableAlias(
        table = table,
        alias = alias,
        filter = filter,
        routing = routing,
        indexRouting = indexRouting,
        searchRouting = searchRouting,
        isWriteIndex = isWriteIndex,
        isHidden = isHidden
      )
    }
  }

  /** The index settings Elasticsearch generates itself and refuses in a create request: an index
    * read back carries them, a copy of it must not.
    *
    * 🔴 The ONE list (#292): the ALTER TABLE reindex, CREATE TABLE … AS SELECT and the restore of a
    * failed migration all read it, through one of the two faces of [[copyableSettings]].
    */
  val generatedIndexSettings: Set[String] =
    Set("uuid", "creation_date", "provided_name", "version")

  /** The settings of a table, without [[generatedIndexSettings]]: the face the [[Table]] paths read
    * (ALTER TABLE and CREATE TABLE … AS SELECT).
    */
  def copyableSettings(settings: ListMap[String, Value[_]]): ListMap[String, Value[_]] =
    settings -- generatedIndexSettings

  /** The settings `declared` in an `OPTIONS (settings = (...))`, under the names a [[Table]] holds
    * them by: see [[withSetting]]. A name without the `index` prefix is kept as it is written.
    */
  def declaredSettings(declared: ListMap[String, Value[_]]): ListMap[String, Value[_]] =
    declared.foldLeft(ListMap.empty[String, Value[_]]) {
      case (settings, (name, value)) if name == "index" || name.startsWith("index.") =>
        withSetting(settings, name, value)
      case (settings, setting) => settings + setting
    }

  /** `settings` with the setting a statement names `name` set to `value`.
    *
    * 🔴 A [[Table]] holds the content of Elasticsearch's `index` object, so a setting has no
    * `index` prefix there, whatever the statement wrote: `index.refresh_interval`,
    * `refresh_interval` and `index = (refresh_interval = ...)` are one setting. Kept under its
    * prefix, it would be sent as `index.index.refresh_interval`.
    */
  def withSetting(
    settings: ListMap[String, Value[_]],
    name: String,
    value: Value[_]
  ): ListMap[String, Value[_]] =
    (name, value) match {
      case ("index", ObjectValue(nested)) =>
        nested.foldLeft(settings) { case (all, (key, v)) => withSetting(all, key, v) }
      case _ => ObjectValue(settings).set(settingName(name), value).value
    }

  /** The name a [[Table]] holds the setting `name` by. */
  def settingName(name: String): String = name.stripPrefix("index.")

  /** Index settings as JSON, without [[generatedIndexSettings]]: the face the restore of a failed
    * migration reads, whose input is either a table's `{"index": {…}}` or the raw `index` object
    * `GET <index>/_settings` answers.
    *
    * The keys are removed from the object under `index` when there is one, else from the root;
    * every other key and value is left as it was, nested ones included, so settings this module
    * does not model are never round-tripped through [[Value]]. A document that is not a JSON object
    * is returned unchanged.
    */
  def copyableSettings(json: String): String =
    mapper.readTree(json) match {
      case root: ObjectNode =>
        val target = root.get("index") match {
          case index: ObjectNode => index
          case _                 => root
        }
        generatedIndexSettings.foreach(key => target.remove(key))
        mapper.writeValueAsString(root)
      case _ => json
    }

  /** The type of a table, as recorded in the index mapping's `_meta.type`.
    *
    * Two names, deliberately, because they answer two different questions and only one of them is
    * allowed to change:
    *
    *   - `name` is what is STORED. It is written into `_meta.type` and read back by
    *     `TableType.apply`, so an existing index whose mapping says `"regular"` depends on it byte
    *     for byte.
    *   - `sqlName` is what is SHOWN on the ENGINE surface — the `type` column of `SHOW TABLES` and
    *     the `SHOW TABLE <t>` header, i.e. what the REPL and anything reading `SHOW TABLES` through
    *     the gateway receives. It must be a table type a SQL user recognises.
    *
    * ⚠️ `sqlName` is not, by itself, the JDBC/Flight `TABLE_TYPE`. Those drivers map it onto the
    * two values their `getTableTypes` advertises (`TABLE` / `VIEW`) — see `MaterializedView` below,
    * where that mapping is permanent and load-bearing rather than a temporary shim.
    *
    * The projection used to be `name.toUpperCase`, which published the internal `REGULAR`.
    * Measured: the sidecar's ADBC leg failed `Expected 'TABLE' in ['REGULAR']`. Story BIDC-10a Part
    * D.
    *
    * `sqlName` is ABSTRACT on purpose: a seventh table type cannot compile until someone decides
    * what to call it. That decision must not default silently.
    *
    * ⚠️ EXACTLY ONE place outside storage reads `name`, and it is deliberate: `Table.merge` throws
    * `Cannot alter table <t> of type <name>` (below, in this file) when an ALTER targets a
    * non-regular table. That message is the ENGINE refusing an operation on its own construct, not
    * a catalogue answer to a client, so it legitimately names the engine's own type. It is listed
    * here rather than left silent, because the whole point of this split is that no display of a
    * table type may be discovered by surprise — that is how `REGULAR` reached clients, and how the
    * `SHOW TABLE` header (`ResultRenderer`) went on printing the Scala type name `Regular`
    * unnoticed: neither could be found by searching for `tableType.name`.
    *
    * A new read of `name` outside `_meta.type` and that one error message is a design change, not a
    * detail: use `sqlName`, or amend this list.
    */
  sealed trait TableType {
    def name: String
    def sqlName: String
  }

  object TableType {
    case object Regular extends TableType {
      override def name: String = "regular"
      override def sqlName: String = "TABLE"
    }
    case object External extends TableType {
      override def name: String = "external"
      override def sqlName: String = "EXTERNAL"
    }
    case object Changelog extends TableType {
      override def name: String = "changelog"
      override def sqlName: String = "CHANGELOG"
    }
    case object Enrichment extends TableType {
      override def name: String = "enrichment"
      override def sqlName: String = "ENRICHMENT"
    }
    case object View extends TableType {
      override def name: String = "view"
      override def sqlName: String = "VIEW"
    }

    /** A materialized view keeps its OWN name on the ENGINE surface (`SHOW TABLES`, the REPL)
      * rather than collapsing into `VIEW`: it has storage, a refresh schedule and (optionally) a
      * watcher, and collapsing it would lose information for the human reading the listing.
      *
      * 🔴 The spelling is SPACED, and the reason is self-consistency with our own SQL, not any
      * other engine's convention. Every statement that names this object is spaced - `CREATE
      * MATERIALIZED VIEW`, `SHOW MATERIALIZED VIEW`, `SHOW MATERIALIZED VIEW STATUS`, `SHOW CREATE
      * MATERIALIZED VIEW`, `DESCRIBE MATERIALIZED VIEW` (`sql/.../query/package.scala`). An
      * underscore here would be the only place the product spells its own object differently from
      * the statement that creates it.
      *
      * ⚠️ This is NOT what a JDBC or Flight SQL client sees. Those `TABLE_TYPE` contracts report
      * `VIEW` for a materialized view, because `getTableTypes` advertises exactly `TABLE` and
      * `VIEW` and `getTables` filters by EXACT string match - so a third value, with the advertised
      * list unchanged, makes every materialized view vanish from an object browser that asks for
      * the advertised types. The drivers own that collapse; it is PERMANENT and load-bearing, not a
      * shim to be cleaned up. Story BIDC-10a, AD-A-6-SUPERSEDED.
      */
    case object MaterializedView extends TableType {
      override def name: String = "materialized_view"
      override def sqlName: String = "MATERIALIZED VIEW"
    }

    /** SCHEMA-7 (D7) -- a table typed from `_field_caps`, for a user who may search an index but
      * not read its mapping: its columns and their Elasticsearch types only, no `_meta` (no
      * declared DATE, no ARRAY, no comment, no default), no date format, no settings. It types a
      * QUERY and never a DDL statement: `loadSchema` reads such an entry as a miss. Never stored.
      */
    case object FieldCapabilities extends TableType {
      override def name: String = "field_caps"
      override def sqlName: String = "TABLE"
    }

    /** Parses the STORED name (`_meta.type`), never the display `sqlName`. Widening it to accept
      * `"TABLE"` would make two spellings of the same type storable and is not what any caller
      * needs: every caller reads a mapping this engine wrote.
      */
    def apply(name: String): TableType =
      name.toLowerCase match {
        case "regular"           => Regular
        case "external"          => External
        case "changelog"         => Changelog
        case "enrichment"        => Enrichment
        case "view"              => View
        case "materialized_view" => MaterializedView
        case "field_caps"        => FieldCapabilities
        case other               => throw new Exception(s"Unknown table type: $other")
      }
  }

  /** Definition of a table within the schema
    *
    * @param name
    *   the table name
    * @param columns
    *   the list of columns within the table
    * @param primaryKey
    *   optional list of columns composing the primary key
    * @param partitionBy
    *   optional partition by date definition
    * @param mappings
    *   optional index mappings
    * @param settings
    *   optional index settings
    * @param processors
    *   optional list of ingest processors associated to this table (apart from column processors)
    * @param aliases
    *   optional map of aliases associated to this table
    * @param materializedViews
    *   optional list of materialized views associated to this table
    * @param materializedView
    *   whether this table is a materialized view
    */
  case class Table(
    name: String,
    columns: List[Column],
    primaryKey: List[String] = Nil,
    partitionBy: Option[PartitionDate] = None,
    mappings: ListMap[String, Value[_]] = ListMap.empty,
    settings: ListMap[String, Value[_]] = ListMap.empty,
    processors: Seq[IngestProcessor] = Seq.empty,
    aliases: ListMap[String, Value[_]] = ListMap.empty,
    materializedViews: List[String] = Nil,
    tableType: TableType = TableType.Regular
  ) extends DdlToken {
    lazy val isRegular: Boolean = tableType == TableType.Regular

    lazy val isPartitioned: Boolean = partitionBy.isDefined

    /** ⚠️ **Never put this on the DDL routing path.** It exists for ONE caller — the materialized
      * view generator, which needs a source index name to interpolate into a generated `INSERT INTO
      * … FROM <index>` — and there the table it is asked about already exists, so the lowercasing
      * is a no-op.
      *
      * Used anywhere that decides WHICH index a `CREATE TABLE` / `DROP TABLE` addresses, it is a
      * defect, because it silently repairs a name Elasticsearch would have refused. Tableau's
      * SQL-92 connection-capability probe is the live case: it issues `CREATE LOCAL TEMPORARY TABLE
      * "XT__…_Connect_CheckCreateTempTableCap"`, a name whose ONLY disqualifier is its uppercase
      * letters, so lowercasing it turns a deliberate `400` into a real index created in the
      * customer's cluster on every connect — with nobody deciding that it should be.
      * `ElasticClientHelpers.validateIndexName` is the layer that owns that decision and
      * `IndexNameProbeRefusalSpec` pins the outcome; this member must not pre-empt either.
      */
    lazy val indexName: String = name.toLowerCase
    // SCHEMA-17 fix R-155 (A-188): built in one pass (`listMapOf`)
    private[schema] lazy val cols: ListMap[String, Column] =
      listMapOf(columns.iterator.map(c => c.name -> c))

    def find(path: String): Option[Column] = {
      if (path.contains(".")) {
        val parts = path.split("\\.")
        cols.get(parts.head).flatMap(col => col.find(parts.tail.mkString(".")))
      } else {
        cols.get(path)
      }
    }

    private lazy val _meta: ListMap[String, Value[_]] = ListMap.empty ++ ListMap({
      if (primaryKey.nonEmpty)
        Option("primary_key" -> StringValues(primaryKey.map(StringValue)))
      else
        None
    }.toList: _*) ++ (
      // TF-2c (A-15) -- the key's kind in the DDL text, so a view prints as it reads back
      if (nullAwareKey.isDefined)
        ListMap[String, Value[_]](CompositeKey.NullAwareMetaKey -> BooleanValue(true))
      else ListMap.empty[String, Value[_]]
    ) ++ partitionBy
      .map(pb =>
        ListMap(
          "partition_by" -> ObjectValue(
            ListMap(
              "column"      -> StringValue(pb.column),
              "granularity" -> StringValue(pb.granularity.script.get)
            )
          )
        )
      )
      .getOrElse(ListMap.empty) ++
      ListMap(
        // SCHEMA-17 fix R-155 (A-188): `cols`' entries, in their order, into a ListMap built in
        // one pass (`listMapOf`), where `cols.map` checked each key against every earlier one
        "columns" -> ObjectValue(
          listMapOf[String, Value[_]](cols.iterator.map { case (name, col) =>
            name -> ObjectValue(col._meta)
          })
        )
      ) ++ ListMap(
        "type" -> StringValue(tableType.name)
      ) ++ (if (materializedViews.nonEmpty)
              ListMap(
                "materialized_views" -> StringValues(materializedViews.map(StringValue))
              )
            else ListMap.empty[String, Value[_]])

    def update(): Table = {
      val withPaths =
        this.copy(columns = columns.map(_.update())) // update columns first with struct info
      // ...THEN re-derive every `SCRIPT AS (…)` against the settled column list. This is the single
      // seam that covers BOTH DDL sites: `CreateTable.schema` builds its table from the parsed
      // columns and ends here, and `Table.merge` applies `ALTER … SET SCRIPT AS` to the LIVE table
      // and ends here too. The spec expected `ALTER` to need a client-side schema load, because the
      // STATEMENT carries no column list — but the point where it is APPLIED already holds the
      // whole table, so both are one derivation with no I/O and nothing new on the parse path.
      val updated = withPaths.copy(columns = withPaths.columns.map(_.resolveScript(withPaths)))
      updated.copy(
        mappings = updated.mappings ++ ListMap(
          "_meta" ->
          ObjectValue(updated.mappings.get("_meta") match {
            case Some(ObjectValue(value)) =>
              // the NULL-aware key's entry is re-derived as `type` is (A-15), never kept as stored
              (value - "primary_key" - "partition_by" - "columns" - "materialized_views" - "type" -
              CompositeKey.NullAwareMetaKey) ++ updated._meta
            case _ => updated._meta
          })
        )
      )
    }

    lazy val metadata: ListMap[String, Any] =
      mappings.get("_meta") match {
        case Some(ObjectValue(value)) => ObjectValue(value)
        case _                        => ListMap.empty
      }

    /** TF-2d (A-8) -- `NestedElements.maxInnerResultWindow` of this table, read once: the table is
      * immutable, and an `ARRAY_AGG`, an UNNEST and the window-LIMIT rule each ask it per
      * statement.
      */
    private[elastic] lazy val innerResultWindow: Option[Int] =
      NestedElements.innerResultWindowOf(this)

    /** TF-2d (D2) -- `mergedInnerResultWindow` of this table, parsed once. */
    private[elastic] lazy val mergedWindow: Option[Int] = mergedWindowOf(mappings)

    /** TF-2d (D6) -- `mixedMappings` of this table, every path, parsed once. */
    private[elastic] lazy val mergedMappingTypes: Map[String, Set[String]] =
      mergedMappingTypesOf(mappings)

    /** The [[AnalyzedText]] a pattern's merged columns do not say, by path, parsed once. */
    private lazy val mergedTexts: Map[String, Option[AnalyzedText]] = mergedTextsOf(mappings)

    /** `column`, at `path` of this table, as a RESOLVED identifier carries it: with the
      * [[AnalyzedText]] its mapping does not say, as its [[MergedKey]] option.
      *   - the indices of a pattern do not agree on it ([[mergedSchema]]);
      *   - `_field_caps` names no `normalizer`, `ignore_above` nor `null_value`: no sub-field of a
      *     text it types is known to hold the whole value.
      *
      * 🔴 For an identifier only: a table's own column, which is written, described and sorted by,
      * never holds that option.
      */
    private[sql] def asCompared(path: String, column: Column): Column = {
      val merged = mergedTexts.get(path)
      val fieldCaps = tableType == TableType.FieldCapabilities
      if (merged.isEmpty && !fieldCaps) column
      else
        merged.getOrElse(column.analyzedText) match {
          case text if text.isDefined || merged.isDefined =>
            val known = if (fieldCaps) text.map(_.copy(wholeFields = Nil)) else text
            column.copy(options = column.options + (MergedKey -> AnalyzedText.written(known)))
          case _ => column
        }
    }

    /** The columns a script or a `DEFAULT` gives a value when a row is inserted, and what their
      * scripts read of each other.
      */
    private lazy val written: Dependencies = new Dependencies(
      columns
        .flatMap(_.withFields)
        .filter(c => c.defaultValue.isDefined || c.script.exists(!_.materialized))
        .map(c => WrittenColumn(c, scriptReads(c).getOrElse(Nil)))
    )

    /** The columns a write can compute again ([[WrittenColumn.computed]]), and what their scripts
      * read of each other. Read once per table: a loaded one is kept by the schema cache.
      */
    private lazy val computedColumns: Dependencies =
      new Dependencies(columns.flatMap(_.withFields).flatMap(WrittenColumn.computed(_, this)))

    /** Where `pipeline`, this table's, gives each column its value, by path: the position of its
      * script, the one this table holds when others write the column too, or of the `set` of a
      * column without one.
      */
    private def positionsIn(pipeline: IngestPipeline): Map[String, Int] = {
      val writing = pipeline.processors.zipWithIndex.groupBy { case (p, _) =>
        ScriptTarget.columnOf(p)
      }
      written.columns.flatMap { c =>
        val found = writing.getOrElse(c.path, Nil)
        val position = c.column.script.filterNot(_.materialized) match {
          case Some(own) =>
            val scripts = found.flatMap { case (p, i) => ScriptTarget.sourceOf(p).map(_ -> i) }
            scripts
              // a date's script may leave its text after the script this table holds
              .find { case (source, _) => source.trim.startsWith(own.source.trim) }
              .orElse(scripts.headOption)
              .map(_._2)
          case None =>
            found.collectFirst {
              case (p, i) if p.processorType == IngestProcessorType.Set => i
            }
        }
        position.map(c.path -> _)
      }.toMap
    }

    /** The computed columns the indices of a merged table do not compute alike ([[mergedSchema]]),
      * with the columns their scripts read: no write through the merged name computes them again.
      */
    private lazy val computedApart: List[WrittenColumn] =
      mergedComputedOf(mappings).toList.flatMap { case (path, texts) =>
        find(path).map(
          WrittenColumn(
            _,
            texts.flatMap(Parser.parseScriptExpression).flatMap(ScriptReferences.of).map(_._1.path)
          )
        )
      }

    /** THE computed columns whose value changes when a write gives the columns `written` new values
      * in a stored row, in the order they are to be computed: those that read one of them, directly
      * or through another computed column. Each one's script is the one that writes it at its path.
      * Every write that changes a part of a row asks it ([[recomputing]]).
      *
      *   - A column that reads itself (`SCRIPT AS (LOWER(email))` on `email`) is computed when, and
      *     only when, the write gives it a value: from that value, as an INSERT does. Its stored
      *     value is a result, not an operand.
      *   - Any other computed column the write names keeps the value given, and the columns that
      *     read it read that value (an UPDATE); with `keepsGiven` false it is computed again, over
      *     the value given, as an INSERT does (an upsert).
      *   - A column that reads the clock alone follows no column: it keeps the time of the
      *     insertion, unless the write gives the whole object that holds it.
      *   - One the indices of an alias or a pattern do not compute alike is never answered.
      *
      * It says WHICH columns to compute. What computes them is [[recomputing]] 's: the processors
      * of the live pipeline, a date left as the text the next script reads. The scripts answered
      * here hold neither.
      *
      * @param written
      *   the paths the write gives a value, a sub-field's dotted (`address.city`): the LEAVES it
      *   writes, when it merges an object into the stored one. An object's own path says that the
      *   write replaces it whole, and a field of it that reads itself is then computed again, over
      *   its stored result if the write does not give it
      * @param keepsGiven
      *   whether a computed column the write names keeps the value given
      * @param computes
      *   whether the write can compute the column; the columns that read one it cannot are not
      *   changed by it
      */
    private[elastic] def computedFrom(
      written: Iterable[String],
      keepsGiven: Boolean = true,
      computes: Column => Boolean = _ => true
    ): Seq[Column] =
      changedBy(written.toSet, keepsGiven, computedColumns)(computes)

    /** [[computedFrom]], the columns computed in the order `order` sets. */
    private def changedBy(
      named: Set[String],
      keepsGiven: Boolean,
      order: Dependencies
    )(computes: Column => Boolean): Seq[Column] = {
      val apart = computedApart.map(_.path).toSet
      order.recomputable
        .foldLeft((named, Vector.empty[Column])) { case ((changed, columns), next) =>
          if (isDue(next, named, changed, keepsGiven) && !apart(next.path) && computes(next.column))
            (changed + next.path, columns :+ next.column)
          else (changed, columns)
        }
        ._2
    }

    /** Whether a write that gives the columns `named` a value, and so changes the columns
      * `changed`, has `column` computed again ([[computedFrom]]).
      */
    private def isDue(
      column: WrittenColumn,
      named: Set[String],
      changed: Set[String],
      keepsGiven: Boolean
    ): Boolean =
      if (column.readsItself) named(column.path) || holders(column.path).exists(named)
      else if (named(column.path)) !keepsGiven
      else changed.exists(column.follows)

    /** The pipelines to read for a write that gives the columns `written` new values
      * ([[recomputing]]): none when it changes no computed column. Two columns that read each other
      * here may not do so in the order of the pipeline ([[Dependencies]]).
      */
    private[elastic] def pipelinesFor(written: Iterable[String]): Seq[String] = {
      val named = written.toSet
      def changed = computedFrom(named).nonEmpty ||
        computedColumns.circular.exists(isDue(_, named, named, keepsGiven = true))
      if (changed) insertPipelines else Nil
    }

    /** The pipelines the rows of this table are inserted through: its own, or each of those of the
      * indices merged into it ([[mergedSchema]]).
      */
    private[elastic] def insertPipelines: Seq[String] =
      mergedPipelinesOf(mappings) match {
        case Nil    => defaultPipelineName.toSeq
        case merged => merged
      }

    /** Where versions before 0.27.0 may have written `column`, a field of a `STRUCT`, instead of
      * its path: at its last two names, and where [[displacedSource]] sends it. Never the path of
      * another column.
      */
    private def formerPlaces(column: Column): List[String] =
      if (column.struct.isEmpty) Nil
      else {
        val path = MultiSearch.fullPath(column)
        val moved = ScriptTarget.pathsOf(displacedSource(column, ScriptTarget.reference(path)))
        (column.path :: moved.toList).distinct.filter(at => at != path && find(at).isEmpty)
      }

    /** The processors `live`, a pipeline's by the column they write, holds for `column`: the
      * scripts that compute it and the `set` of its `DEFAULT`, as Elasticsearch returned them,
      * whatever was changed in them. `Nil` when no script of it computes the column. A script an
      * earlier version displaced ([[misplaced]]) runs the source of `column`, which is in its
      * place.
      */
    private def computing(
      column: Column,
      live: Map[String, Seq[IngestProcessor]]
    ): Seq[IngestProcessor] =
      column.script.toSeq.flatMap { computed =>
        val path = MultiSearch.fullPath(column)
        def placed(p: IngestProcessor): IngestProcessor =
          if (misplaced(column, p, computed.source)) ScriptTarget.withSource(p, computed.source)
          else p
        // those that write it at its path, else where an earlier version did
        val scripts = (path :: formerPlaces(column))
          .map(at => live.getOrElse(at, Nil).filter(p => ScriptTarget.sourceOf(p).isDefined))
          .find(_.nonEmpty)
          .getOrElse(Nil)
        if (scripts.isEmpty) Nil
        else if (scripts.exists(ScriptTarget.columnOf(_) == path)) live(path).map(placed)
        else {
          // no `if`: the processors elasticsql writes for an UPDATE are sent without theirs
          val default: Seq[IngestProcessor] = column.defaultValue.toSeq.map { value =>
            SetProcessor(
              pipelineType = IngestPipelineType.Custom,
              column = path,
              value = value,
              doOverride = Some(false)
            )
          }
          scripts.map(placed) ++ default
        }
      }

    /** `assigned`, the processors that give a stored row the values of a write, followed by those
      * that compute again the computed columns it changes ([[computedFrom]]), and the columns left
      * as they are, each with the reason.
      *
      * The processors are the ones an INSERT runs, read from its pipeline and not from this table,
      * which a cache may hold since before they were changed. Each old value is removed first: a
      * script that fails is ignored, and the column is then absent, not stale. But that of a column
      * that reads itself, which is the value given.
      *
      * For a row that is stored. One that a write adds is an INSERT's, for the whole pipeline of
      * the table: these processors give no `DEFAULT` to a column the write leaves out, nor the time
      * of the insertion, nor the `_id`.
      *
      * @param assigned
      *   one processor at least per path given, a leaf where an object is merged ([[computedFrom]])
      * @param live
      *   the [[insertPipelines]], as Elasticsearch returned them
      * @param keepsGiven
      *   whether a computed column the write names keeps the value given (an UPDATE), or is
      *   computed over it (an upsert, [[computedFrom]])
      */
    private[elastic] def recomputing(
      assigned: Seq[IngestProcessor],
      live: Seq[IngestPipeline],
      keepsGiven: Boolean = true
    ): (Seq[IngestProcessor], Seq[String]) = {
      val named = assigned.map(_.column).toSet
      // the order of a pipeline says what a column that reads itself gives its readers
      val orders = live.map(p => computedColumns.storedAt(positionsIn(p)))
      val order = orders.headOption.getOrElse(computedColumns)
      val columnsOf = changedBy(named, keepsGiven, order) _
      val due = columnsOf(_ => true)
      // by path, what each pipeline runs for the columns that are due
      val running: Map[String, Seq[Seq[IngestProcessor]]] =
        if (due.isEmpty) Map.empty
        else {
          val byColumn = live.map(
            _.processors
              .filter(p =>
                p.processorType == IngestProcessorType.Script ||
                p.processorType == IngestProcessorType.Set
              )
              // the typed model knows the column of a script by its description too
              .groupBy(p =>
                ScriptTarget.columnOf(
                  scala.util.Try(IngestProcessor(p.pipelineType, p.node)).getOrElse(p)
                )
              )
          )
          due.map(c => MultiSearch.fullPath(c) -> byColumn.map(computing(c, _))).toMap
        }
      def what(p: IngestProcessor): Map[String, Any] = p.properties - "description"
      def alike(path: String): Boolean = running(path) match {
        case first +: others =>
          first.nonEmpty && others.forall(_.map(what) == first.map(what)) &&
            orders.map(_.givenTo(path)).distinct.size == 1
        case _ => false
      }
      val columns = columnsOf(c => alike(MultiSearch.fullPath(c)))
      val changed = named ++ columns.map(MultiSearch.fullPath)
      val left =
        due.map(MultiSearch.fullPath).filterNot(alike).map { path =>
          val reason =
            if (running(path).isEmpty) s"no ingest pipeline of '$name' can be read"
            else if (running(path).forall(_.isEmpty)) s"no ingest script of '$name' computes it"
            else apartReason
          s"'$path' ($reason)"
        } ++ order.circular.filter(isDue(_, named, changed, keepsGiven)).map { c =>
          val others = order.circleOf(c.path).map(path => s"'$path'").mkString(", ")
          s"'${c.path}' (it and $others read each other)"
        } ++ computedApart
          .filter(isDue(_, named, changed, keepsGiven))
          .map(c => s"'${c.path}' ($apartReason)")
      if (columns.isEmpty) (assigned, left)
      else {
        val steps = assigned.map(p => WriteStep(p.column, Nil, Seq(p))) ++ columns.map { c =>
          val column = WrittenColumn(c, scriptReads(c).getOrElse(Nil))
          val old =
            if (column.readsItself) Nil
            else
              Seq(
                RemoveProcessor(
                  pipelineType = IngestPipelineType.Custom,
                  column = column.path,
                  ignoreMissing = Some(true)
                )
              )
          WriteStep(column.path, column.reads, old ++ running(column.path).head)
        }
        (datesAsStored(steps, isDate), left)
      }
    }

    private def apartReason: String =
      s"the indices of '$name' do not compute it alike: update each of them by its own name"

    /** Whether an ingest script parses the column at `path` into a date. */
    private def isDate(path: String): Boolean =
      find(path).exists(c => SQLTypeUtils.parsesInProcessor(c.dataType))

    def sql: String = {
      // TF-2d (D6) -- a merged table's members' entry never leaves the process
      val mappings = withoutMergedKey(this.mappings)
      val opts =
        if (mappings.nonEmpty || settings.nonEmpty || aliases.nonEmpty) {
          val mappingOpts =
            if (mappings.nonEmpty) {
              s"mappings = ${ObjectValue(mappings).ddl}"
            } else {
              ""
            }
          val settingsOpts =
            if (settings.nonEmpty) {
              s"settings = ${ObjectValue(settings).ddl}"
            } else {
              ""
            }
          val aliasesOpts =
            if (aliases.nonEmpty) {
              s"aliases = ${ObjectValue(aliases).ddl}"
            } else {
              ""
            }
          val separator = if (partitionBy.nonEmpty) "," else ""
          s"$separator\nOPTIONS ${Seq(
            mappingOpts,
            settingsOpts,
            aliasesOpts
          )
            .filter(_.nonEmpty)
            .mkString("(\n\t", ",\n\t", "\n)")}"
        } else {
          ""
        }
      val cols = columns.map(_.sql).mkString(",\n\t")
      val pkStr = if (primaryKey.nonEmpty) {
        s",\n\tPRIMARY KEY (${primaryKey.mkString(", ")})"
      } else {
        ""
      }
      s"CREATE OR REPLACE TABLE $name (\n\t$cols$pkStr\n)${partitionBy.map(p => s"\n$p").getOrElse("")}$opts"
    }

    /** The processors of the columns in the order `order` sets: each column after those its script
      * reads, whatever the order they are declared in, and a date another script reads left as the
      * text it is stored as.
      *
      *   - The columns are declared, described and mapped in their own order all the same, and a
      *     table that needs neither keeps its pipeline.
      *   - A REGULAR table only: a script of a materialized view reads the column of that name of
      *     the view's SOURCE, which the view's own column would replace.
      */
    private def columnProcessorsIn(order: Dependencies): Seq[IngestProcessor] =
      if (!isRegular || !columns.exists(_.withFields.exists(_.script.exists(!_.materialized))))
        columns.flatMap(_.processors)
      else
        datesAsStored(
          order.inOrder.map(c => WriteStep(c.path, c.reads, c.column.ownProcessors)),
          storesText
        )

    /** Whether the script of the date at `path` leaves its text in the pipeline of this table.
      * Never where the date says the place of a row, its `_id` or the index of its partition: the
      * processor that reads it there takes another spelling.
      */
    private def storesText(path: String): Boolean =
      isDate(path) && !primaryKey.contains(path) && !partitionBy.exists(_.column == path)

    private def tableProcessorsIn(order: Dependencies): Seq[IngestProcessor] =
      columnProcessorsIn(order) ++ partitionBy
        .map(_.processor(this))
        .toSeq ++ primaryKeyProcessors

    def tableProcessors: Seq[IngestProcessor] = tableProcessorsIn(written)

    /** What an ALTER TABLE that makes this table of `before` writes in place of `live`, a pipeline
      * of `before`.
      *
      *   - One that copies the rows writes the whole pipeline, and the rows go through it: each
      *     takes the `_id` it gives. So are corrected the pipelines of versions before 0.27.0,
      *     which computed a column before one it reads, left a date the next script cannot read, or
      *     wrote a field of a `STRUCT` at another place.
      *   - One applied in place changes what it says and nothing else ([[inPlace]]).
      *
      * @param stored
      *   the JSON `live` was read from ([[IngestPipeline.rewrite]])
      * @param copied
      *   whether the ALTER copies the rows
      */
    private[elastic] def rewriting(
      before: Table,
      live: IngestPipeline,
      stored: String,
      copied: Boolean
    ): PipelineRewrite =
      if (live.pipelineType != IngestPipelineType.Default)
        live.rewrite(
          before.declaredPipeline(live.pipelineType),
          declaredPipeline(live.pipelineType),
          stored
        )
      else {
        val order = written.storedAt(positionsIn(live))
        val declared = defaultPipelineIn(order)
        val own = live.rewrite(before.defaultPipeline, declared, stored)
        val former = before.formerIn(live)
        val rewrite =
          if (former.isEmpty) own
          else {
            val owned = before.defaultPipeline.processors ++ former
            val replacing =
              live.rewrite(before.defaultPipeline.copy(processors = owned), declared, stored)
            // what an earlier version wrote with those processors, as ones it did not declare
            replacing.copy(previous = replacing.previous ++ own.previous)
          }
        if (!copied) before.inPlace(this, live, rewrite)
        else if (rewrite.diff.isEmpty && early(rewrite.written, order).isEmpty) {
          // a diff compares the processors, not their order: they take each other's places, and one
          // the table does not declare keeps its own, before the `_id` if it was
          val stored =
            IngestPipeline.verbatim(live.name, rewrite.stored, live.pipelineType).processors
          val places = stored.indices.filterNot(i => rewrite.undeclared.contains(stored(i)))
          rewrite.copy(
            diff = early(live, order).map(p => ProcessorChanged(p, p, ProcessorDiff(None, Nil))),
            written =
              if (places.size != declared.processors.size) rewrite.written
              else
                rewrite.written.copy(processors = places.zip(declared.processors).foldLeft(stored) {
                  case (processors, (i, p)) =>
                    processors.updated(i, p)
                })
          )
        } else rewrite
      }

    /** `rewrite`, of `live`, the default pipeline of this table, for an ALTER TABLE that makes
      * `altered` of it and copies no row: `live` in its order, as Elasticsearch returned it, but
      * for the columns the statement gives another script or `DEFAULT`, or none, and the scripts
      * derived again from the same SQL. What it adds runs after the other columns, and before the
      * partition and the `_id`.
      *
      * What an earlier version wrote wrong stays so: corrected, it might give a column of the key
      * another value, and a row written again would be stored a second time, beside the first.
      */
    private def inPlace(
      altered: Table,
      live: IngestPipeline,
      rewrite: PipelineRewrite
    ): PipelineRewrite = {
      def isOf(p: IngestProcessor)(q: IngestProcessor): Boolean =
        p.processorType == q.processorType && ScriptTarget.columnOf(p) == ScriptTarget.columnOf(q)
      def ofColumns(t: Table): IngestPipeline =
        t.defaultPipeline.copy(processors = t.columns.flatMap(_.processors))
      def declared(t: Table, p: IngestProcessor) =
        t.find(p.column).map(c => (c.script.map(_.script), c.defaultValue))
      val asked = ofColumns(this)
        .diff(ofColumns(altered))
        .filter { change =>
          val p = change.processor
          declared(this, p) != declared(altered, p) || (change match {
            case ProcessorChanged(from, to, _) =>
              !find(to.column).exists(c => ScriptTarget.sourceOf(to).exists(misplaced(c, from, _)))
            case _ => false
          })
        }
        .sortBy(change => altered.defaultPipeline.processors.indexWhere(isOf(change.processor)))
      val stored = IngestPipeline.verbatim(live.name, rewrite.stored, live.pipelineType).processors
      def owned(p: IngestProcessor): Boolean = !rewrite.undeclared.contains(p)
      // the typed processor where it says all that is stored: the description names it
      val running = live.processors.zip(stored).map { case (p, q) =>
        if (owned(q) && p.node == q.node) p else q
      }
      val result = asked.foldLeft(running) { (processors, change) =>
        val p = change.processor
        (change, processors.indexWhere(q => owned(q) && isOf(p)(q))) match {
          case (ProcessorAdded(_), -1) =>
            val end = processors.indexWhere(q =>
              q.processorType == IngestProcessorType.DateIndexName ||
              ScriptTarget.columnOf(q) == "_id"
            )
            processors.patch(if (end < 0) processors.size else end, Seq(p), 0)
          case (_, -1)                  => processors
          case (ProcessorRemoved(_), i) => processors.patch(i, Nil, 1)
          // a date left as a text stays so, and no other is
          case (_, i) if ScriptTarget.storesText(processors(i), p.column) =>
            processors.updated(i, ScriptTarget.storingText(p, p.column))
          case (_, i) => processors.updated(i, p)
        }
      }
      rewrite.copy(
        diff = if (result.map(_.node) == stored.map(_.node)) Nil else asked,
        written = rewrite.written.copy(processors = result)
      )
    }

    /** The processors of `live`, the pipeline of this table, that an earlier version wrote for a
      * field of a `STRUCT` and that this table, as it was loaded, does not declare: those at one of
      * the [[formerPlaces]], and the script at the path of a field whose own, displaced since, is
      * the one recorded.
      */
    private def formerIn(live: IngestPipeline): Seq[IngestProcessor] = {
      val fields = columns.flatMap(_.withFields).filter(_.struct.isDefined)
      val computed = fields.filter(_.script.exists(!_.materialized))
      val scripts =
        computed.flatMap(c => MultiSearch.fullPath(c) :: formerPlaces(c)).toSet --
        computed.flatMap(_.script).flatMap(s => ScriptTarget.of(s.source))
      val defaults =
        fields.filter(c => c.defaultValue.isDefined && formerPlaces(c).contains(c.path)).map(_.path)
      live.processors.filter { p =>
        if (ScriptTarget.sourceOf(p).isDefined) scripts(ScriptTarget.columnOf(p))
        else p.processorType == IngestProcessorType.Set && defaults.contains(p.column)
      }
    }

    /** The processors of `pipeline`, the default one of this table, that compute a column before
      * one that comes first in `order`.
      */
    private def early(pipeline: IngestPipeline, order: Dependencies): List[IngestProcessor] =
      if (!isRegular) Nil
      else {
        val at = positionsIn(pipeline)
        for {
          column <- order.columns
          i      <- at.get(column.path).toList
          if order.before(column.path).exists(p => at.get(p).exists(_ > i))
        } yield pipeline.processors(i)
      }

    /** TF-2c (D10, A-15) -- the NULL-aware `_id` processor of [[primaryKey]] this table carries in
      * `processors` (`PrimaryKeyProcessor.nullAware`): a view's, passed by the extension or read
      * from a DDL text (`CompositeKey.declaredNullAware`) or from the stored pipeline
      * (`Index.schema`). `None` for every other table, and for a key of other columns. The ONE
      * decision both [[primaryKeyProcessors]] (the pipeline) and `_meta`
      * (`CompositeKey.NullAwareMetaKey`, the text) read.
      */
    lazy val nullAwareKey: Option[PrimaryKeyProcessor] =
      if (primaryKey.isEmpty) None
      else
        processors.collectFirst {
          case p: PrimaryKeyProcessor if p.nullAware && p.value == primaryKey => p
        }

    /** Who writes the `_id` of a row keyed by [[primaryKey]]: the pipeline this table names, or,
      * where it names none (`default_pipeline` removed, or `_none`), the client.
      */
    lazy val keyForm: CompositeKey.Form =
      if (nullAwareKey.isDefined) CompositeKey.Form.NullAware
      else
        defaultPipelineName match {
          case Some(pipeline) => CompositeKey.Form.Template(pipeline, finalPipelineName)
          case None           => CompositeKey.Form.ClientOnly
        }

    /** Whether this table's PRIMARY KEY is made of `columns`, in any order. */
    def isKeyedBy(columns: Seq[String]): Boolean =
      primaryKey.nonEmpty && columns.toSet == primaryKey.toSet

    /** The `_id` a write addressing its rows by `columns` (`ON CONFLICT (columns) DO UPDATE`) gives
      * `row`. `None` when this table has no PRIMARY KEY of these columns, or Elasticsearch cannot
      * hold that `_id` (`row` has no value for the only key column, or a text over 512 bytes): the
      * caller's own `_id` stands. An explicit NULL is refused ([[NullKeyColumn]]).
      *
      * @param row
      *   the document written, as its JSON holds it: an `_id` is the text of the JSON values, not
      *   of the typed ones they were written from
      */
    def documentId(row: Map[String, Any], columns: Seq[String]): Option[String] =
      if (isKeyedBy(columns))
        Some(CompositeKey.idOf(row, primaryKey, keyForm)).filter(CompositeKey.writable)
      else None

    /** TF-2c (D10) -- the `_id` processor of [[primaryKey]]: [[nullAwareKey]], kept as it is, else
      * the template one every table has.
      */
    private def primaryKeyProcessors: Seq[IngestProcessor] =
      nullAwareKey match {
        case Some(nullAware) => Seq(nullAware)
        case None            => implicitly[Seq[IngestProcessor]](primaryKey)
      }

    def merge(statements: Seq[AlterTableStatement]): Table =
      applied(statements).rederivingStoredScripts.update()

    /** Story TF-1c (A-13) -- index `settings` applied to this table as [[merge]] applies them (the
      * same fold, [[applied]]), then `update()`, and NOTHING re-derived: the settings step of a
      * migrating ALTER (`GatewayApi.migrateToNewSchema`, and the restore of a failed one), which
      * runs over the table that ALTER's own [[merge]] already re-derived and reads the result's
      * `indexSettings` alone. A setting changes nothing a computed column's script reads, so
      * [[rederivingStoredScripts]] there would only parse and render every computed column a second
      * time, for bytes nobody reads (measured: +167 µs per computed column per ALTER).
      *
      * Typed to settings, so a statement that changes a column cannot skip the re-derivation: it
      * goes through [[merge]]. Not a flag on the re-derived processors either: the client caches
      * the table an ALTER merged, and a flag carried by it would make the next ALTER keep a stale
      * script.
      */
    private[elastic] def mergeSettings(settings: Seq[AlterTableSetting]): Table =
      applied(settings).update()

    /** `statements` applied to this table one after the other: the fold [[merge]] and
      * [[mergeSettings]] share. Nothing settled or re-derived yet.
      */
    private def applied(statements: Seq[AlterTableStatement]): Table = {
      if (!isRegular)
        // BIDC-10a Part D - the deliberate exception recorded in TableType's scaladoc: this is the
        // engine refusing an operation on its own construct, so it names the STORED type. Every
        // client-facing rendering of a table type uses `TableType.sqlName` instead.
        throw new Exception(s"Cannot alter table $name of type ${tableType.name}")
      statements
        .foldLeft(this) { (table, statement) =>
          statement match {
            // table columns
            case AddColumn(column, ifNotExists) =>
              if (ifNotExists && table.cols.contains(column.name)) table
              else if (!table.cols.contains(column.name))
                table.copy(columns = table.columns :+ column)
              else throw ColumnAlreadyExists(column.name, table.name)
            case DropColumn(columnName, ifExists) =>
              if (ifExists && !table.cols.contains(columnName)) table
              else if (table.cols.contains(columnName))
                table.copy(columns = table.columns.filterNot(_.name == columnName))
              else throw ColumnNotFound(columnName, table.name)
            case RenameColumn(oldName, newName) =>
              if (table.cols.contains(oldName))
                table.copy(
                  columns = table.columns.map { col =>
                    if (col.name == oldName) col.copy(name = newName) else col
                  }
                )
              else throw ColumnNotFound(oldName, table.name)
            // column type
            case AlterColumnType(columnName, newType, ifExists) =>
              if (ifExists && !table.cols.contains(columnName)) table
              else if (table.cols.contains(columnName))
                table.copy(
                  columns = table.columns.map { col =>
                    if (col.name == columnName) {
                      val retyped = col.copy(dataType = newType)
                      // SCHEMA-7 (A-73): the one place a column changes type while keeping its
                      // options, so the one place its `type` option goes stale. It stays when the
                      // new type -- or its element -- is still the old element type or the type the
                      // option reads as (`ARRAY<X>` of its own type, A-60's remedy; a retype to
                      // itself), and is dropped for any other, which the field is reindexed into
                      // (A-61) or refused (A-62)
                      def element(t: SQLType): SQLType = t match {
                        case list: SQLArray => list.elementType
                        case scalar         => scalar
                      }
                      val keeps = col.options.get("type").map(_.value).exists {
                        case kept: String =>
                          element(newType) == element(col.dataType) ||
                            element(newType) == SQLTypes(kept)
                        case _ => false
                      }
                      // SCHEMA-17 (A-166): a retype to ARRAY of its own type keeps the field's
                      // Elasticsearch type -- a list declaration is no type change (SCHEMA-6 D4) --
                      // which, for a STRUCT, is `type = 'object'`: the `object` field becomes a list
                      // of objects in place, where its SQL type alone would write `nested`
                      val listOfItself = newType match {
                        case list: SQLArray => list.elementType == col.dataType
                        case _              => false
                      }
                      if (
                        listOfItself && !col.options.contains("type") &&
                        SQLTypeUtils.elasticType(newType) != col.mappingType
                      )
                        retyped.copy(options =
                          col.options + ("type" -> (StringValue(col.mappingType): Value[_]))
                        )
                      else if (keeps || !col.options.contains("type")) retyped
                      else retyped.copy(options = col.options - "type")
                    } else col
                  }
                )
              else throw ColumnNotFound(columnName, table.name)
            // column script
            case AlterColumnScript(columnName, newScript, ifExists) =>
              if (ifExists && !table.cols.contains(columnName)) table
              else if (table.cols.contains(columnName))
                table.copy(
                  columns = table.columns.map { col =>
                    if (col.name == columnName)
                      // A column is either multi-field or script-defined, never both — the grammar
                      // says so (`ident ~ extension_type ~ (script | optionalMultiFields)`), so a
                      // column carrying both renders DDL that cannot be parsed back.
                      col.copy(
                        script = Some(newScript.copy(dataType = col.dataType)),
                        multiFields = Nil
                      )
                    else col
                  }
                )
              else throw ColumnNotFound(columnName, table.name)
            case DropColumnScript(columnName, ifExists) =>
              if (ifExists && !table.cols.contains(columnName)) table
              else if (table.cols.contains(columnName))
                table.copy(
                  columns = table.columns.map { col =>
                    if (col.name == columnName) col.copy(script = None)
                    else col
                  }
                )
              else throw ColumnNotFound(columnName, table.name)
            // column default value
            case AlterColumnDefault(columnName, newDefault, ifExists) =>
              if (ifExists && !table.cols.contains(columnName)) table
              else if (table.cols.contains(columnName))
                table.copy(
                  columns = table.columns.map { col =>
                    if (col.name == columnName) col.copy(defaultValue = Some(newDefault))
                    else col
                  }
                )
              else throw ColumnNotFound(columnName, table.name)
            case DropColumnDefault(columnName, ifExists) =>
              if (ifExists && !table.cols.contains(columnName)) table
              else if (table.cols.contains(columnName))
                table.copy(
                  columns = table.columns.map { col =>
                    if (col.name == columnName) col.copy(defaultValue = None)
                    else col
                  }
                )
              else throw ColumnNotFound(columnName, table.name)
            // column not null
            case AlterColumnNotNull(columnName, ifExists) =>
              if (!table.cols.contains(columnName) && ifExists) table
              else if (table.cols.contains(columnName))
                table.copy(
                  columns = table.columns.map { col =>
                    if (col.name == columnName) col.copy(notNull = true)
                    else col
                  }
                )
              else throw ColumnNotFound(columnName, table.name)
            case DropColumnNotNull(columnName, ifExists) =>
              if (!table.cols.contains(columnName) && ifExists) table
              else if (table.cols.contains(columnName))
                table.copy(
                  columns = table.columns.map { col =>
                    if (col.name == columnName) col.copy(notNull = false)
                    else col
                  }
                )
              else throw ColumnNotFound(columnName, table.name)
            // column options
            case AlterColumnOptions(columnName, newOptions, ifExists) =>
              if (ifExists && !table.cols.contains(columnName)) table
              else if (table.cols.contains(columnName))
                table.copy(
                  columns = table.columns.map { col =>
                    if (col.name == columnName)
                      col.copy(options = col.options ++ newOptions)
                    else col
                  }
                )
              else throw ColumnNotFound(columnName, table.name)
            case AlterColumnOption(
                  columnName,
                  optionKey,
                  optionValue,
                  ifExists
                ) =>
              if (ifExists && !table.cols.contains(columnName)) table
              else if (table.cols.contains(columnName))
                table.copy(
                  columns = table.columns.map { col =>
                    if (col.name == columnName)
                      col.copy(
                        options = ObjectValue(col.options).set(optionKey, optionValue).value
                      )
                    else col
                  }
                )
              else throw ColumnNotFound(columnName, table.name)
            case DropColumnOption(
                  columnName,
                  optionKey,
                  ifExists
                ) =>
              if (ifExists && !table.cols.contains(columnName)) table
              else if (table.cols.contains(columnName))
                table.copy(
                  columns = table.columns.map { col =>
                    if (col.name == columnName)
                      col.copy(
                        options = ObjectValue(col.options).remove(optionKey).value
                      )
                    else col
                  }
                )
              else throw ColumnNotFound(columnName, table.name)
            // column comments
            case AlterColumnComment(columnName, newComment, ifExists) =>
              if (ifExists && !table.cols.contains(columnName)) table
              else if (table.cols.contains(columnName))
                table.copy(
                  columns = table.columns.map { col =>
                    if (col.name == columnName)
                      col.copy(comment = Some(newComment))
                    else col
                  }
                )
              else throw ColumnNotFound(columnName, table.name)
            case DropColumnComment(columnName, ifExists) =>
              if (ifExists && !table.cols.contains(columnName)) table
              else if (table.cols.contains(columnName))
                table.copy(
                  columns = table.columns.map { col =>
                    if (col.name == columnName)
                      col.copy(comment = None)
                    else col
                  }
                )
              else throw ColumnNotFound(columnName, table.name)
            // multi-fields
            case AlterColumnFields(columnName, newFields, ifExists) =>
              val col = table.find(columnName)
              val exists = col.isDefined
              if (ifExists && !exists) table
              else {
                col match {
                  case Some(c) =>
                    // …and symmetrically: declaring sub-fields drops a script the column had.
                    val updated = c
                      .copy(
                        multiFields = newFields.toList.map(_.update(Some(c))),
                        script = None
                      )
                      .updateStruct()
                    table.copy(
                      columns = table.columns.map { col =>
                        if (col.name == updated.name) updated else col
                      }
                    )
                  case _ => throw ColumnNotFound(columnName, table.name)
                }
              }
            case AlterColumnField(
                  columnName,
                  field,
                  ifExists
                ) =>
              val col = table.find(columnName)
              val exists = col.isDefined
              if (ifExists && !exists) table
              else {
                col match {
                  case Some(c) =>
                    // The copy is the whole point of the branch: assigning it to nothing and
                    // returning `table` made SET|ADD FIELD a no-op that still reported success.
                    val updated = c
                      .copy(
                        multiFields = replacedSubField(c.multiFields, field.update(Some(c))),
                        script = None
                      )
                      .updateStruct()
                    table.copy(
                      columns = table.columns.map { existing =>
                        if (existing.name == updated.name) updated else existing
                      }
                    )
                  case _ => throw ColumnNotFound(columnName, table.name)
                }
              }
            case DropColumnField(
                  columnName,
                  fieldName,
                  ifExists
                ) =>
              val col = table.find(columnName)
              val exists = col.isDefined
              if (ifExists && !exists) table
              else {
                col match {
                  case Some(c) =>
                    val updated = c
                      .copy(
                        multiFields = c.multiFields.filterNot(_.name == fieldName)
                      )
                      .updateStruct()
                    table.copy(
                      columns = table.columns.map { existing =>
                        if (existing.name == updated.name) updated else existing
                      }
                    )
                  case _ => throw ColumnNotFound(columnName, table.name)
                }
              }
            // mappings / settings
            case AlterTableMapping(optionKey, optionValue) =>
              table.copy(
                mappings = ObjectValue(table.mappings).set(optionKey, optionValue).value
              )
            case DropTableMapping(optionKey) =>
              table.copy(
                mappings = ObjectValue(table.mappings).remove(optionKey).value
              )
            case AlterTableSetting(optionKey, optionValue) =>
              table.copy(settings = withSetting(table.settings, optionKey, optionValue))
            case DropTableSetting(optionKey) =>
              table.copy(
                settings = ObjectValue(table.settings).remove(settingName(optionKey)).value
              )
            case AlterTableAlias(aliasName, aliasValue) =>
              table.copy(
                aliases = table.aliases + (aliasName -> aliasValue)
              )
            case DropTableAlias(aliasName) =>
              table.copy(
                aliases = table.aliases - aliasName
              )
            case _ => table
          }
        }
    }

    /** Story TF-1c (D-TF-40) -- every computed column read back from Elasticsearch (but a `STORED`
      * one), RE-DERIVED from its stored SQL against this table, as the column's script would be
      * derived if it were declared now ([[Column.rederiveStoredScripts]]). The ALTER seam:
      * [[merge]] calls it once every statement is applied, so the column's altered `format`,
      * mapping or path is the one it reads, and then `update()` writes `_meta` from the re-derived
      * bytes. The ALTER writes them in place: the pipeline, and `_meta`'s copy of the Painless, a
      * key `MappingsRules` holds safe -- no reindex.
      *
      * Why every column at every ALTER: a table created by an earlier version holds that version's
      * Painless both in its pipeline and in `_meta.columns.<c>.script.painless`, and a processor
      * read back carries no expression, so before this no ALTER ever re-derived it -- the next
      * `ALTER TABLE` did not repair it, and `ALTER COLUMN c SET OPTIONS (format = ...)` kept a
      * script written for the column without its format. A table this version wrote is a fixed
      * point: its re-derived bytes are its stored bytes, so the ALTER changes nothing for it.
      *
      * NOT in [[update]]: `Index.schema` runs it on every schema load of a query, and `Table.diff`
      * runs it on the table it compares against, whose stored `_meta` it would hide.
      *
      * Cost: one render per computed column read back, per ALTER, and its parse, which the ALTER's
      * validation then walks instead of parsing the text itself (`ScriptProcessor.rederivedFrom`);
      * nothing for a table without one.
      */
    private def rederivingStoredScripts: Table =
      if (!columns.exists(_.holdsStoredScript)) this
      else {
        // the paths settled as `update()` settles them (a renamed STRUCT moves its sub-fields)
        val settled = copy(columns = columns.map(_.update()))
        settled.copy(columns = settled.columns.map(_.rederiveStoredScripts(settled)))
      }

    def mergeWithSearch(search: SingleSearch): Table = {
      val resolved = search.update(Some(this))
      val fields = resolved.select.fields
      val cols =
        fields.foldLeft(List.empty[Column]) { (cols, field) =>
          val colName = field.fieldAlias.map(_.alias).getOrElse(field.sourceField)
          val col = this.find(colName) match {
            case Some(c) if field.functions.isEmpty => copiedColumn(c)
            case _ =>
              Column(
                name = colName,
                // 🔴 The REPORTED type, not `out`. This is core's own place where a column's type
                // is DERIVED from an expression rather than declared by the user, so it is exactly
                // the consumer `Token.reportedType` exists for: `out` answers what a QUERY hands
                // Painless, and for a schema-resolved column that is `runtimeType`, which collapses
                // every temporal to TIMESTAMP because Elasticsearch has no timestamp type. Writing
                // that into `_meta.columns.<c>.data_type` recorded `CREATE TABLE x AS SELECT
                // DATE_TRUNC(d, MONTH) AS c FROM t` as TIMESTAMP for a DATE column `d` -- and since
                // DATE and TIMESTAMP map to the SAME `date` mapping, the label was the only thing
                // that ever carried the difference.
                dataType = field.identifier.reportedType
              )
          }
          cols :+ col
        }
      // 🔴 Decided AFTER the fold, over the COMPLETE projection. A script may legitimately read a
      // column that appears LATER in the SELECT list (`SELECT c, d FROM t1`), so an in-fold
      // decision would drop a script the projection does in fact satisfy -- measured, and pinned.
      //
      // 🔴 ...and BEFORE `update()`, which re-derives every SURVIVING script against the settled
      // column list. Applying the drop afterwards would leave `update()` deriving Painless for an
      // operand that is about to be taken away.
      val projected = this.copy(columns = cols)
      val retained = cols.map(withSatisfiableScripts(projected, _))
      val primaryKey = inheritedKey(resolved, this.primaryKey)
      val partitionBy =
        this.partitionBy match {
          case Some(partition) =>
            if (cols.exists(_.name == partition.column))
              Some(partition)
            else
              None
          case _ => None
        }
      this
        .copy(
          columns = retained,
          primaryKey = primaryKey,
          partitionBy = partitionBy,
          // the `_id` of a key the target does not have would still be written. A pipeline may write
          // one from columns no key declares: it follows the same rule
          processors = retainedProcessors(projected).filter {
            case key: PrimaryKeyProcessor =>
              key.value.nonEmpty && inheritedKey(resolved, key.value.toList) == key.value.toList
            case _ => true
          },
          // 🔴 A CTAS target is a PLAIN INDEX, whatever it was projected FROM. Inheriting the
          // source's type made `CREATE TABLE t AS SELECT … FROM <a materialized view>` produce a
          // table typed `materialized_view`, which then:
          //   - short-circuits `validateScriptReferences` (its `isRegular` carve-out), so the
          //     computed-column rule is inert on exactly that target;
          //   - makes `Table.merge` THROW ("Cannot alter table … of type materialized_view") for
          //     every later ALTER on an ordinary index;
          //   - publishes `_meta.type = materialized_view`, so `SHOW TABLES` reports it as a view
          //     and the extension's metadata lookup can claim it.
          // `CREATE MATERIALIZED VIEW` is a different statement, owned by the extension, and it
          // builds its own schema with the type set explicitly. Verified 2026-09-21 against
          // softclient4es-extensions: nothing there calls `mergeWithSearch`, and every MV /
          // changelog / enrichment schema sets `tableType` itself.
          tableType = TableType.Regular,
          // ...and the source's OWN materialized views do not refresh from the copy.
          materializedViews = Nil
        )
        .update()
    }

    /** What the target of `CREATE TABLE ... AS search` inherits of `key`, the PRIMARY KEY of this
      * table or the columns its pipeline writes the `_id` from, `search` resolved over this table:
      * only what tells every row of the SELECT from the others. Two rows of one key are one
      * document, so any other key loses rows, silently; without one each row has a generated `_id`.
      *
      *   - A key column is inherited when the SELECT outputs it as ITSELF: `b AS a` is not the key
      *     column `a`. An object carries the columns in it. `*` names no column and inherits none:
      *     it copies every document, whatever its key holds.
      *   - The rows of this table are told apart by its WHOLE key, read from it alone: another
      *     index may hold the same key, and an UNNEST or a JOIN repeats a row.
      *   - The rows of a GROUP BY are told apart by its columns too.
      */
    private def inheritedKey(search: SingleSearch, key: List[String]): List[String] = {
      def itself(path: String): Boolean = {
        val items = search.select.fields.filter { f =>
          path == f.outputName || path.startsWith(s"${f.outputName}.")
        }
        items.nonEmpty &&
        items.forall(f => f.functions.isEmpty && f.identifier.path == f.outputName)
      }
      val kept = key.filter(itself)
      lazy val wholeKey = kept == key && search.sources.size == 1 &&
        !search.sources.exists(app.softnetwork.elastic.sql.query.Table.isPattern)
      search.groupBy match {
        case None => if (wholeKey && search.from.joins.isEmpty) kept else Nil
        case Some(groupBy) =>
          val groupedByKey = groupBy.buckets.forall { bucket =>
            bucket.identifier.functions.isEmpty && kept.contains(bucket.identifier.path)
          }
          lazy val repeated = groupBy.nestedElements.nonEmpty ||
            search.from.joins.exists(_.isInstanceOf[StandardJoin]) ||
            UnnestScope.rowExplosion(search).nonEmpty
          if (groupedByKey || (wholeKey && !repeated)) kept else Nil
      }
    }

    /** SCHEMA-17 (A-167) -- `c` as a CTAS target carries it: a list of objects declared over an
      * `object` field ([[Column.listOverObject]], at any depth) is written as its SQL type's own
      * mapping, `nested`, so its `type = 'object'` option (A-166) -- the source field's, not the
      * copy's -- is left out. Every other kept `type` (`ip`, `scaled_float`, a CREATE's `type =
      * 'keyword'`) is copied as it is (SCHEMA-7). The sub-fields' `struct` links are re-derived by
      * the `update()` that ends [[mergeWithSearch]].
      */
    private def copiedColumn(column: Column): Column = {
      // a script an earlier version displaced would be as wrong in the copy
      val placed = column.script.map(s => placedScript(column, s, this).getOrElse(s))
      val c =
        if (placed.map(_.source) == column.script.map(_.source)) column
        else column.copy(script = placed)
      val fields = c.multiFields.map(copiedColumn)
      if (c.listOverObject) c.copy(options = c.options - "type", multiFields = fields)
      else if (fields.corresponds(c.multiFields)(_ eq _)) c
      else c.copy(multiFields = fields)
    }

    /** The TABLE-level processors (`Table.processors`, i.e. the ones a pipeline declares rather
      * than a column) a projection can carry.
      *
      * 🔴 The invariant: **a CTAS target's pipeline must not contain a processor that reads, or
      * writes, a column the target does not carry.** `mergeWithSearch` inherited `processors`
      * WHOLESALE, and `defaultPipeline` admits a table-level processor exactly when no COLUMN
      * contributes one for the same name -- so `CREATE TABLE t2 AS SELECT c FROM t1` over a source
      * carrying `set {field: c, copy_from: d}` shipped a pipeline reading `ctx.d` into an index
      * with no `d`. Measured, not reasoned: the processor was present in `t2.defaultPipeline` and
      * `validateScriptReferences` could not see it, because that rule walks COLUMNS.
      *
      * 🔴 The predicate is deliberately narrow: a dependency is disqualifying ONLY when it names a
      * column the SOURCE table declares and the projection did not carry. A name the source never
      * declared -- `_id`, an enrich target, any metadata field -- is none of the projection's
      * business, and treating it as missing would drop every primary-key processor. Filtering by
      * `p.column` alone does NOT fix the measured example either: there `column = c` IS projected
      * and the lost operand is `copy_from: d`.
      *
      * ⚠️ `GenericProcessor` is the one arm whose READS cannot be determined -- it is an arbitrary
      * JSON body read back from Elasticsearch with no schema. Its WRITE target is known
      * (`properties("field")`) and is checked; a `GenericProcessor` whose target survives while an
      * operand of its own does not is CARRIED, exactly as before. That is stated rather than
      * hidden, and pinned by a test.
      */
    private def retainedProcessors(projection: Schema): Seq[IngestProcessor] =
      processors.filter { processor =>
        val lost = processorDependencies(processor)
          .filter(name => this.find(name).isDefined && projection.find(name).isEmpty)
          .distinct
        if (lost.isEmpty) true
        else {
          logger.warn(
            s"Processor '${processor.sql}' of table '$name' is NOT carried into the table created " +
            s"from it: the projection does not select ${lost.map(m => s"'$m'").mkString(", ")}."
          )
          false
        }
      }

    /** Every column `processor` reads or writes, as far as its type allows that to be determined.
      *
      * `IngestProcessor` is `sealed`, so this match is exhaustive by construction and a new
      * processor type cannot be added without the compiler asking what it depends on -- the #318
      * failure mode (enumerating by type and failing OPEN) in the one place it would be silent.
      */
    private def processorDependencies(processor: IngestProcessor): Seq[String] =
      processor match {
        case s: ScriptProcessor =>
          s.column +: s.validationExpr.toSeq.flatMap(ScriptReferences.of).map(_._1.path)
        case r: RenameProcessor        => Seq(r.column, r.newName)
        case r: RemoveProcessor        => Seq(r.column)
        case k: PrimaryKeyProcessor    => k.column +: k.value
        case s: SetProcessor           => s.column +: s.copyFrom.toSeq
        case d: DateIndexNameProcessor => Seq(d.column)
        case e: EnrichProcessor        => Seq(e.column, e.field)
        // the write target only -- see `retainedProcessors`: an arbitrary JSON body has no
        // determinable operands, and guessing at key names would be a second, weaker answer.
        case g: GenericProcessor => Seq(g.column)
      }

    /** `column` as the projection can carry it: a copied column whose EXECUTING script reads
      * operands the projection does not select keeps everything EXCEPT that script.
      *
      * 🔴 The script is DROPPED, not rejected. `CREATE TABLE t2 AS SELECT c FROM t1` populates `c`
      * from the `INSERT INTO … AS SELECT` that follows, so the data is right and the statement
      * works today; refusing it would break a statement the user never wrote a script for. What
      * does NOT work is the processor: it reads a column `t2` has no mapping for, throws on every
      * document, `ignore_failure` swallows it, and `SHOW CREATE TABLE t2` advertises a derivation
      * the index cannot perform. Copying it as a plain stored column is the honest shape.
      *
      * Recurses into `multiFields` for the same reason `validateScriptReferences` does: a computed
      * column can be declared inside a `STRUCT`, and its operands can be top-level columns the
      * projection dropped. ⚠️ MEASURED, because the recursion's lookup looks asymmetric and is not:
      * inside a `STRUCT`, `y INTEGER SCRIPT AS (YEAR(dt))` resolves `dt` to the TOP-LEVEL column of
      * that name -- the emission itself reads `ctx.dt`, not `ctx.meta.dt` -- so a top-level lookup
      * is the right one and there is no struct-relative resolution in this engine to be wrong
      * about. `validateScriptReferences` reads it the same way, which is why that shape is rejected
      * at parse time today (`Column 'meta.y' reads 'dt', which does not exist in table 's'`) and
      * can only be met on a table stored by an older version.
      *
      * 🔴 There is NO `isRegular` carve-out here, and the asymmetry with `validateScriptReferences`
      * is deliberate. That rule's carve-out exists because a non-regular table's computed column
      * legitimately reads a column of its SOURCE, which the INCOMING DOCUMENT carries at ingest
      * even though the table never declares it. A projection is the opposite situation: the rows
      * come from this statement's own `INSERT INTO … AS SELECT`, and a column the SELECT does not
      * project is not in them -- for a view exactly as for a table. Adding the carve-out here would
      * keep a script that is guaranteed to read `null`. (`mergeWithSearch` also types its target
      * `Regular`, so the backstop applies to it either way.)
      */
    private def withSatisfiableScripts(projection: Schema, column: Column): Column = {
      val kept = unsatisfiedScriptReferences(column, projection) match {
        case Nil => column
        case missing =>
          logger.warn(
            s"Computed column '${column.path}' is copied from table '$name' WITHOUT its script: " +
            s"the projection does not select ${missing.map(m => s"'$m'").mkString(", ")}. " +
            "The column keeps the values the query produces."
          )
          column.copy(script = None)
      }
      kept.copy(multiFields = kept.multiFields.map(withSatisfiableScripts(projection, _)))
    }

    override def validate(): Either[String, Unit] = {
      var errors = Seq[String]()
      // check that primary key columns exist
      primaryKey.foreach { pk =>
        if (!cols.contains(pk)) {
          errors = errors :+ s"Primary key column $pk does not exist in table $name"
        }
      }
      // check that partition column exists
      partitionBy.foreach { partition =>
        if (!cols.contains(partition.column)) {
          errors = errors :+ s"Partition column ${partition.column} does not exist in table $name"
        }
      }
      // A column is either multi-field or script-defined, never both: the grammar offers one or the
      // other (`ident ~ extension_type ~ (script | optionalMultiFields)`), so such a column renders
      // `name TEXT FIELDS (…) SCRIPT AS (…)`, which cannot be parsed back — and that rendering is
      // what SHOW CREATE TABLE and the diff statements emit. Loud here beats invalid DDL there.
      columns.filter(c => c.script.isDefined && c.multiFields.nonEmpty).foreach { c =>
        errors = errors :+
          s"Column ${c.name} of table $name cannot declare both FIELDS and SCRIPT AS"
      }
      if (errors.isEmpty) Right(()) else Left(errors.mkString("\n"))
    }

    private[schema] lazy val diffPipeline: IngestPipeline = {
      val processorsFromColumns = tableProcessors.map(p => p.column -> p).toMap
      IngestPipeline(
        name = s"${name}_ddl_diff_pipeline",
        pipelineType = IngestPipelineType.Custom,
        processors =
          tableProcessors ++ processors.filterNot(p => processorsFromColumns.contains(p.column))
      )
    }

    lazy val defaultPipeline: IngestPipeline = defaultPipelineIn(written)

    /** [[defaultPipeline]], its columns computed in the order `order` sets. */
    private def defaultPipelineIn(order: Dependencies): IngestPipeline = {
      val own = tableProcessorsIn(order)
      val processorsFromColumns = own.map(p => p.column -> p).toMap
      IngestPipeline(
        name = defaultPipelineName.getOrElse(s"${name}_ddl_default_pipeline"),
        pipelineType = IngestPipelineType.Default,
        processors = own ++ processors
          .filter(p => p.pipelineType == IngestPipelineType.Default)
          .filterNot(p => processorsFromColumns.contains(p.column))
      )
    }

    lazy val finalPipeline: IngestPipeline = {
      IngestPipeline(
        name = finalPipelineName.getOrElse(s"${name}_ddl_final_pipeline"),
        pipelineType = IngestPipelineType.Final,
        processors = processors.filter(p => p.pipelineType == IngestPipelineType.Final)
      )
    }

    /** The pipeline this table DECLARES for `pipelineType`.
      *
      * 🔴 21.8 Part F.1. `GatewayApi.loadTablePipelineDiff` takes the pipeline type, uses it to
      * READ the right pipeline out of Elasticsearch, and then compared what it read against
      * `defaultPipeline` for BOTH types.
      *
      * MEASURED, because the obvious reading of that is wrong in both directions. Filtered to the
      * Final-typed entries the caller actually applies, comparing a stored final pipeline against
      * `defaultPipeline` and against `finalPipeline` order the SAME `ProcessorRemoved` — so this is
      * not, as first recorded, a change that turns churn into a deletion; the deletion is already
      * there. What the old comparison ADDS is a set of Default-typed `ProcessorAdded` entries drawn
      * from the default pipeline, which `alterExistingIndex` splices into `diff.pipeline` and then
      * applies as DEFAULT-pipeline changes. Comparing like with like removes those.
      *
      * ⚠️ It does not make final-pipeline handling correct. A table never DECLARES a final script
      * processor — the parser has no syntax for one, and the `Index -> Table` load attaches a final
      * pipeline's `ScriptProcessor` to its COLUMN, which puts it in `tableProcessors` and hence in
      * the DEFAULT pipeline — so a stored final script still diffs as removed. Only `rename`,
      * `remove` and a non-default `set` survive the load as Final-typed. Fixing that is a change to
      * the load path, not to this choice.
      *
      * Exhaustive on purpose: a catch-all answered `Custom` with the default pipeline, which is the
      * same defect one enum value over.
      */
    def declaredPipeline(pipelineType: IngestPipelineType): IngestPipeline =
      pipelineType match {
        case IngestPipelineType.Final   => finalPipeline
        case IngestPipelineType.Default => defaultPipeline
        case IngestPipelineType.Custom  => diffPipeline
      }

    def setDefaultPipelineName(pipelineName: String): Table = {
      this.copy(
        settings = this.settings + ("default_pipeline" -> StringValue(pipelineName))
      )
    }

    lazy val defaultPipelineName: Option[String] =
      settings
        .get("default_pipeline")
        .map(_.value)
        .flatMap {
          case v: String if v != "_none" => Some(v)
          case _                         => None
        }

    def setFinalPipelineName(pipelineName: String): Table = {
      this.copy(
        settings = this.settings + ("final_pipeline" -> StringValue(pipelineName))
      )
    }

    lazy val finalPipelineName: Option[String] =
      settings
        .get("final_pipeline")
        .map(_.value)
        .flatMap {
          case v: String if v != "_none" => Some(v)
          case _                         => None
        }

    lazy val indexMappings: ObjectNode = {
      val node = mapper.createObjectNode()
      val fields = mapper.createObjectNode()
      columns.foreach { column =>
        fields.replace(column.name, column.node)
      }
      // SCHEMA-17 (A-169): ONE warning per mapping written, naming every field whose own `meta`
      // left no room for core's keys
      val dropped = columns.flatMap(_.fieldMetaDropped(Nil))
      if (dropped.nonEmpty)
        logger.warn(
          s"⚠️ Table '$name': the SQL declaration of ${dropped.mkString(", ")} is not copied into " +
          s"the field's mapping `meta`: with the field's own `meta` keys it would exceed " +
          s"Elasticsearch's limits (${app.softnetwork.elastic.schema.FieldMeta.MaxEntries} " +
          "entries). A user who may not read the mapping reads these fields undeclared."
        )
      node.set("properties", fields)
      // TF-2d (D6) -- a merged table's members' entry is never written into an index (a `CREATE
      // TABLE … AS SELECT … FROM <pattern>` target would read it back, and be refused as a pattern)
      updateNode(node, withoutMergedKey(mappings))
      node
    }

    lazy val indexSettings: ObjectNode = {
      val node = mapper.createObjectNode()
      val index = mapper.createObjectNode()
      updateNode(index, settings)
      node.set("index", index)
      node
    }

    lazy val indexAliases: Seq[TableAlias] = {
      val temp = aliases.map { case (aliasName, value) =>
        TableAlias(name, aliasName, value)
      }.toSeq
      // add default read only alias name for partitioned tables
      /*if(isPartitioned){
        temp :+ TableAlias(
          table = name,
          alias = name,
          isWriteIndex = false
        )
      } else*/
      temp
    }

    lazy val indexTemplate: ObjectNode = {
      val node = mapper.createObjectNode()
      val patterns = mapper.createArrayNode()
      patterns.add(s"$name-*")
      node.set("index_patterns", patterns)
      node.put("priority", 1)
      val template = mapper.createObjectNode()
      template.set("mappings", indexMappings)
      template.set("settings", indexSettings)
      if (indexAliases.nonEmpty) {
        val aliasesNode = mapper.createObjectNode()
        indexAliases.foreach { alias =>
          aliasesNode.set(alias.alias, alias.node)
          // Same value-discard trap as #211: `foreach`'s `U` and `ObjectNode.set`'s `T` are both
          // free, so together they infer `Nothing` and the call site gets a cast that throws.
          // Without this `()`, every partitioned CREATE TABLE declaring an alias died with a
          // ClassCastException before its template was sent.
          ()
        }
        template.set("aliases", aliasesNode)
      }
      node.set("template", template)
      node
    }

    lazy val defaultPipelineNode: ObjectNode = defaultPipeline.node

    lazy val finalPipelineNode: ObjectNode = finalPipeline.node

    def diff(desired: Table): TableDiff = {
      val actual = this.update()
      val desiredUpdated = desired.update()

      val columnDiffs = scala.collection.mutable.ListBuffer[ColumnDiff]()

      // 1. Columns added
      val actualCols = actual.cols
      val desiredCols = desiredUpdated.cols

      for ((name, col) <- desiredCols if !actualCols.contains(name)) {
        columnDiffs += ColumnAdded(col)
      }

      // 2. Columns removed
      for ((name, col) <- actualCols if !desiredCols.contains(name)) {
        columnDiffs += ColumnRemoved(col.name)
      }

      // 3. Columns modified
      for ((name, a) <- actualCols if desiredCols.contains(name)) {
        val d = desiredCols(name)
        columnDiffs ++= a.diff(d)
      }

      // 4. Mappings
      val mappingDiffs = scala.collection.mutable.ListBuffer[MappingDiff]()
      mappingDiffs ++= ObjectValue(actual.mappings).diff(ObjectValue(desired.mappings)).map {
        case Altered(name, value) => MappingSet(name, value)
        case Removed(name)        => MappingRemoved(name)
      }

      // 5. Settings
      val settingDiffs = scala.collection.mutable.ListBuffer[SettingDiff]()
      settingDiffs ++= ObjectValue(actual.settings).diff(ObjectValue(desired.settings)).map {
        case Altered(name, value) => SettingSet(name, value)
        case Removed(name)        => SettingRemoved(name)
      }

      // 6. Aliases
      val aliasDiffs = scala.collection.mutable.ListBuffer[AliasDiff]()
      aliasDiffs ++= ObjectValue(actual.aliases).diff(ObjectValue(desired.aliases)).map {
        case Altered(name, value) => AliasSet(name, value)
        case Removed(name)        => AliasRemoved(name)
      }

      // 7. Default Pipeline
      val pipelineDiffs = scala.collection.mutable.ListBuffer[PipelineDiff]()
      val actualPipeline = actual.diffPipeline
      val desiredPipeline = desiredUpdated.diffPipeline
      actualPipeline.diff(desiredPipeline).foreach { d =>
        pipelineDiffs += d
      }

      TableDiff(
        columns = columnDiffs.toList,
        mappings = mappingDiffs.toList,
        settings = settingDiffs.toList,
        pipeline = pipelineDiffs.toList,
        aliases = aliasDiffs.toList
      )
    }

    def describe: Seq[ListMap[String, Any]] = columns.flatMap(_.asMap(this))
  }

}
