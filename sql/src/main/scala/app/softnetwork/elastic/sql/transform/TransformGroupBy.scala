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

package app.softnetwork.elastic.sql.transform

import app.softnetwork.elastic.sql.DdlToken
import app.softnetwork.elastic.sql.schema.mapper
import com.fasterxml.jackson.databind.JsonNode

sealed trait TransformGroupBy extends DdlToken {
  def node: JsonNode
}

/** A `terms` group source of a transform.
  *
  * @param missingBucket
  *   TF-2c (D10) -- whether the documents with no value for `field` form a group of their own, the
  *   NULL group a GROUP BY answers (`"missing_bucket": true`, Elasticsearch 7.10 and later).
  *   Written only when set, so every other group source keeps its bytes.
  */
case class TermsGroupBy(field: String, missingBucket: Boolean = false) extends TransformGroupBy {
  override def sql: String = s"TERMS($field)"

  override def node: JsonNode = {
    val node = mapper.createObjectNode()
    val termsNode = mapper.createObjectNode()
    termsNode.put("field", field)
    if (missingBucket) termsNode.put("missing_bucket", true)
    node.set("terms", termsNode)
    node
  }
}
