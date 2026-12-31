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

/** Elasticsearch version comparison utilities
  */
object ElasticsearchVersion {

  /** Parse Elasticsearch version string (e.g., "7.10.2", "8.11.0")
    *
    * @return
    *   (major, minor, patch)
    */
  def parse(versionString: String): (Int, Int, Int) = {
    try {
      val parts = versionString.split('.').take(3)
      val major = parts.headOption.map(_.toInt).getOrElse(0)
      val minor = parts.lift(1).map(_.toInt).getOrElse(0)
      val patch = parts.lift(2).map(_.toInt).getOrElse(0)
      (major, minor, patch)
    } catch {
      case _: NumberFormatException =>
        throw new IllegalArgumentException(s"Invalid version format: $versionString")
    }
  }

  /** Check if version is >= target version
    */
  def isAtLeast(
    version: String,
    targetMajor: Int,
    targetMinor: Int = 0,
    targetPatch: Int = 0
  ): Boolean = {
    val (major, minor, patch) = parse(version)

    if (major > targetMajor) true
    else if (major < targetMajor) false
    else { // major == targetMajor
      if (minor > targetMinor) true
      else if (minor < targetMinor) false
      else { // minor == targetMinor
        patch >= targetPatch
      }
    }
  }

  /** Check if version is <= target version
    */
  def isAtMost(
    version: String,
    targetMajor: Int,
    targetMinor: Int = 0,
    targetPatch: Int = 0
  ): Boolean = {
    val (major, minor, patch) = parse(version)

    if (major < targetMajor) true
    else if (major > targetMajor) false
    else { // major == targetMajor
      if (minor < targetMinor) true
      else if (minor > targetMinor) false
      else { // minor == targetMinor
        patch <= targetPatch
      }
    }
  }

  /** Check if PIT is usable for paging (ES >= 7.12).
    *
    * The PIT API itself exists from 7.10, but our PIT paging relies on the `_shard_doc` sort field
    * and on ES appending `_shard_doc` as an automatic tiebreaker under a PIT — both exist only from
    * 7.12. On 7.10/7.11 a `_doc`-sorted PIT search returns HTTP 200 with NO tiebreaker and silently
    * drops rows across shards (#197), so those versions must fall back to the classic `_id`-sorted
    * search_after path.
    */
  def supportsPit(version: String): Boolean = {
    isAtLeast(version, 7, 12)
  }

  /** Check if PIT slicing is usable (ES >= 7.15).
    *
    * `slice` + `pit` in one search request exists from 7.15 (elastic/elasticsearch#74457); on
    * 7.12–7.14 a PIT extraction pages sequentially (#238). Under a PIT, slices are contiguous
    * doc-id ranges split first across shards — not the `_id` hash filter of sliced scroll.
    */
  def supportsPitSlicing(version: String): Boolean = {
    isAtLeast(version, 7, 15)
  }

  /** Check if version is ES 8+
    */
  def isEs8OrHigher(version: String): Boolean = {
    isAtLeast(version, 8)
  }

  /** Check if version is ES 7+
    */
  def isEs7OrHigher(version: String): Boolean = {
    isAtLeast(version, 7)
  }

  /** Check if version is ES 6
    */
  def isEs6(version: String): Boolean = {
    val (major, _, _) = parse(version)
    major == 6
  }

  /** Check if version is ES 7
    */
  def isEs7(version: String): Boolean = {
    val (major, _, _) = parse(version)
    major == 7
  }

  /** Check if a field's mapping parameter `meta` is supported (ES >= 7.6; 7.5's mapping parameters
    * have none). Core copies a field's SQL declaration there (SCHEMA-17 A-169), the one place
    * `_field_caps` returns it to a user who may not read the mapping; below 7.6 every mapping
    * writer leaves core's keys out (`MappingConverter`).
    */
  def supportsFieldMeta(version: String): Boolean = {
    isAtLeast(version, 7, 6)
  }

  /** Check if an index can be cloned, `PUT <index>/_clone/<target>` (ES >= 7.4): a table's new rows
    * are put under its name without copying them. Below, only a reindex can.
    */
  def supportsClone(version: String): Boolean = {
    isAtLeast(version, 7, 4)
  }

  /** Check if an index can be hidden, `index.hidden` (ES >= 7.7): a pattern (`sales_*`) then skips
    * it. Below, the setting does not exist and a create request holding it is refused.
    */
  def supportsHiddenIndices(version: String): Boolean = {
    isAtLeast(version, 7, 7)
  }

  /** Check if Data Streams are supported (ES >= 7.9)
    */
  def supportsDataStreams(version: String): Boolean = {
    isAtLeast(version, 7, 9)
  }

  /** Check if deprecation INDEXING is supported (ES >= 7.16).
    *
    * From 7.16 Elasticsearch writes its own deprecation warnings into the
    * `.logs-deprecation.elasticsearch-default` data stream, creating a hidden `.ds-…` backing
    * index. ⚠️ The setting that governs it (`cluster.deprecation_indexing.enabled`) does not exist
    * before 7.16, and Elasticsearch REFUSES TO START on an unknown setting in `elasticsearch.yml` —
    * so anything writing that key must gate on this.
    */
  def supportsDeprecationIndexing(version: String): Boolean = {
    isAtLeast(version, 7, 16)
  }

  /** Painless REGULAR EXPRESSIONS are usable in a script (ES >= 7.0).
    *
    * 🔴 A CONFIGURATION gate, not a feature one, and that is why it is easy to get wrong. Regex
    * literals exist in every supported Painless, but `script.painless.regex.enabled` defaults to
    * `false` on Elasticsearch 6.x and to `limited` from 7.0. So on a STOCK 6.8 cluster a script
    * carrying `==~ /…/` is rejected at COMPILE time with `illegal_state_exception: Regexes are
    * disabled. Set [script.painless.regex.enabled] to [true]`, while the identical script runs on
    * 7.x and later. A cluster whose operator has turned the setting on would accept it — this
    * predicate deliberately answers for the DEFAULT, because a test suite must certify the
    * configuration users actually have.
    *
    * Story BIDC-8: `WHERE UPPER(x) LIKE 'A_'` is the shape that needs one — the engine compiles a
    * `LIKE` to whitelisted `String` methods only when the pattern has no `_` and uses `%` at the
    * ends alone; everything else becomes a regex.
    */
  def supportsPainlessRegex(version: String): Boolean = {
    isAtLeast(version, 7, 0)
  }

  /** Check if Composable Templates are supported (ES >= 7.8)
    */
  def supportsComposableTemplates(version: String): Boolean = {
    isAtLeast(version, 7, 8)
  }

  /** Check if Searchable Snapshots are supported (ES >= 7.10)}
    */
  def supportsSearchableSnapshots(version: String): Boolean = {
    isAtLeast(version, 7, 10)
  }

  /** Check if Elasticsearch version requires _doc type wrapper in mappings
    *
    * ES 6.x requires mappings to be wrapped in a type name (e.g., "_doc") ES 7.x removed mapping
    * types
    *
    * @param version
    *   the Elasticsearch version (e.g., "6.8.0")
    * @return
    *   true if _doc wrapper is required
    */
  def requiresDocTypeWrapper(version: String): Boolean = {
    !isAtLeast(version, 6, 8)
  }

  /** Check if deletion by query on closed indices is supported (ES >= 7.5)
    */
  def supportsDeletionByQueryOnClosedIndices(version: String): Boolean = {
    isAtLeast(version, 7, 5)
  }

  /** Check if enrich processor is supported (ES >= 7.5)
    */
  def supportsEnrich(version: String): Boolean = {
    isAtLeast(version, 7, 5)
  }

  /** Check if latest transform features are supported (ES >= 7.8)
    */
  def supportsLatestTransform(version: String): Boolean = {
    isAtLeast(version, 7, 8)
  }

  /** Check if materialized views are supported (enrich + latest transform)
    */
  def supportsMaterializedView(version: String): Boolean = {
    supportsEnrich(version) && supportsLatestTransform(version)
  }

  /** Check if scheduling transform to run now is supported (ES >= 8.0)
    */
  def supportsScheduleTransformNow(version: String): Boolean = {
    isAtLeast(version, 8, 7)
  }

  /** Check if query watchers are supported (ES >= 7.11)
    */
  def supportsQueryWatchers(version: String): Boolean = {
    isAtLeast(version, 7, 11)
  }
}
