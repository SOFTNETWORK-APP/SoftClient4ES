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

package app.softnetwork.elastic.sql.schema

object MappingsRules {

  // Options can be modified without reindexing
  private val safeOptions = Set(
    "ignore_above",
    "null_value",
    "store",
    "boost",
    "coerce",
    "copy_to",
    "meta"
  )

  // Options requiring a reindex
  private val unsafeOptions = Set(
    "analyzer",
    "search_analyzer",
    "normalizer",
    "index",
    "doc_values",
    "format",
    "fields",
    "similarity",
    "eager_global_ordinals"
  )

  /** A column's declared type and its sub-fields' declared order in the table's `_meta`
    * (`_meta.columns.<c>[.multi_fields.<f>]*.data_type` / `.field_order`): written in place with
    * the mapping, nothing indexed changes (SCHEMA-6 D4). A declared type whose Elasticsearch type
    * changes is a column diff of its own (`ColumnTypeChanged`, `FieldAltered`), never this key
    * alone. Every other `_meta` key keeps its safety.
    */
  private val declarationKey =
    """_meta\.columns\.[^.]+(\.multi_fields\.[^.]+)*\.(data_type|field_order)""".r

  /** Story TF-1c (D-TF-40) -- the Painless a computed column's `_meta` records beside its SQL text
    * (`_meta.columns.<c>[.multi_fields.<f>]*.script.painless`): a copy of the script the ingest
    * pipeline executes, whose own change is the pipeline's diff. Written in place with the mapping,
    * nothing indexed changes -- what an ALTER writes when it re-derives a stored script from its
    * SQL (`Table.merge`), which the next documents are computed by; the documents already indexed
    * keep their values, as a pipeline change leaves them. The SQL text (`.script.sql`, a new
    * expression) and every other `_meta` key keep their safety.
    */
  private val storedPainlessKey =
    """_meta\.columns\.[^.]+(\.multi_fields\.[^.]+)*\.script\.painless""".r

  /** The parameters of a mapping itself, beside its `properties`. */
  private val rootParameters = Set(
    "_meta",
    "_routing",
    "_size",
    "_source",
    "date_detection",
    "dynamic",
    "dynamic_date_formats",
    "dynamic_templates",
    "numeric_detection",
    "runtime",
    "subobjects"
  )

  /** Is `name`, or the object a dotted `name` is in, a parameter of the mapping itself? */
  private[elastic] def isRootParameter(name: String): Boolean =
    rootParameters.contains(name.takeWhile(_ != '.'))

  def isSafe(key: String): Boolean = {

    if (safeOptions.contains(key)) return true

    if (declarationKey.pattern.matcher(key).matches()) return true

    if (storedPainlessKey.pattern.matcher(key).matches()) return true

    if (unsafeOptions.contains(key)) return false

    // Default: cautious → UNSAFE
    false
  }
}
