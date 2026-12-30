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

import app.softnetwork.elastic.client.bulk.{BulkMetrics, BulkResult}
import app.softnetwork.elastic.client.result.ElasticResult
import app.softnetwork.elastic.schema.Index

/** The requests that put a built table in the place of the one it replaces, answered as
  * Elasticsearch 8 answers them, for a stub whose documents do not matter: the temporary index
  * reads back, its settings are updated and it is cloned. The stub says what its
  * [[IndicesApi.populate]] does ([[ReplacementStub.written]]).
  */
trait ReplacementStub extends NopeClientApi {

  override private[client] def executeVersion(): ElasticResult[String] =
    ElasticResult.success("8.18.3")

  override def getIndex(index: String): ElasticResult[Option[Index]] =
    if (IndexCluster.roleOf(index) == "tmp")
      ElasticResult.success(
        Some(
          Index(
            index,
            mapper.readTree(
              s"""{"$index":{"aliases":{},"mappings":{"properties":{}},"settings":{"index":{}}}}"""
            )
          )
        )
      )
    else super.getIndex(index)

  override private[client] def executeUpdateSettings(
    index: String,
    settings: String
  ): ElasticResult[Boolean] = ElasticResult.success(true)

  override private[client] def executeCloneIndex(
    source: String,
    target: String,
    body: String
  ): ElasticResult[Boolean] = ElasticResult.success(true)
}

object ReplacementStub {

  /** One document written into `index`. */
  def written(index: String): BulkResult =
    BulkResult(
      successCount = 1,
      successIds = Set("1"),
      failedCount = 0,
      failedDocuments = Nil,
      indices = Set(index),
      metrics = BulkMetrics()
    )
}
