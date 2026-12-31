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

import app.softnetwork.elastic.schema.Index
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** The settings of an index made by `_clone`, as `GET <index>` answers them: a setting the clone
  * reset is an explicit JSON null, and 7.17 adds the marks of the copy (`resize.source.*`, which a
  * create request refuses, and `routing.allocation.initial_recovery`). A table reads the settings
  * that are set, so SHOW CREATE TABLE, DESCRIBE, ALTER TABLE and CREATE TABLE ... AS SELECT over
  * such a table say and copy nothing else.
  */
class ClonedIndexSettingsSpec extends AnyFlatSpec with Matchers {

  private def document(settings: String): String =
    s"""{"t":{"aliases":{},"mappings":{"properties":{"id":{"type":"keyword"}}},"settings":{"index":$settings}}}"""

  /** MEASURED, 7.17.29, after `PUT src/_clone/dst` with `index.blocks.write`, `index.hidden` null.
    */
  private val es7 =
    """{"routing":{"allocation":{"include":{"_tier_preference":"data_content"},"initial_recovery":{"_id":null}}},"hidden":null,"number_of_shards":"1","routing_partition_size":"1","blocks":{"write":null},"resize":{"source":{"name":"src","uuid":"Gun4i6IQSTCDLPyiK8wEDQ"}},"number_of_replicas":"0","version":{"created":"7172999"}}"""

  /** MEASURED, 8.18.3 (and 9.0.3, but for `version`). */
  private val es8 =
    """{"routing":{"allocation":{"include":{"_tier_preference":"data_content"}}},"hidden":null,"number_of_shards":"1","routing_partition_size":"1","blocks":{"write":null},"number_of_replicas":"0","version":{"created":"8525000"}}"""

  /** The same through a typed client, which drops a null and keeps the object that held it. */
  private val typed =
    """{"routing":{"allocation":{"include":{"_tier_preference":"data_content"}}},"number_of_shards":"1","routing_partition_size":"1","blocks":{},"number_of_replicas":"0","version":{"created":"8525000"}}"""

  /** What the table declares, whatever the version and the client. */
  private val declared =
    """{"index":{"routing":{"allocation":{"include":{"_tier_preference":"data_content"}}},"number_of_shards":"1","routing_partition_size":"1","number_of_replicas":"0"}}"""

  private val bodies = Seq("7.17" -> es7, "8.18" -> es8, "8.18, typed client" -> typed)

  private def table(settings: String): Table = Index("t", document(settings)).schema

  "A table made by a clone" should "read the settings that are set" in {
    bodies.foreach { case (label, settings) =>
      withClue(s"$label: ") {
        val loaded = table(settings)
        val copy = loaded.copy(settings = copyableSettings(loaded.settings))
        mapper.readTree(copy.indexSettings.toString) shouldBe mapper.readTree(declared)
      }
    }
  }

  it should "say them in its CREATE TABLE" in {
    bodies.foreach { case (label, settings) =>
      withClue(s"$label: ") {
        val sql = table(settings).sql
        Seq("hidden", "blocks", "resize", "initial_recovery", "Gun4i6IQSTCDLPyiK8wEDQ")
          .filter(word => sql.contains(word)) shouldBe empty
        sql should include("number_of_replicas")
      }
    }
  }

  "A setting that is set" should "be read, whatever stands beside it" in {
    val settings =
      """{"routing":{"allocation":{"require":{"box":"hot"},"initial_recovery":{"_id":null}}},"hidden":"true","blocks":{"write":null,"read_only_allow_delete":"true"},"analysis":{"analyzer":{"resize":{"type":"custom","tokenizer":"standard"}}}}"""
    mapper.readTree(table(settings).indexSettings.toString) shouldBe mapper.readTree(
      """{"index":{"routing":{"allocation":{"require":{"box":"hot"}}},"hidden":"true","blocks":{"read_only_allow_delete":"true"},"analysis":{"analyzer":{"resize":{"type":"custom","tokenizer":"standard"}}}}}"""
    )
  }
}
