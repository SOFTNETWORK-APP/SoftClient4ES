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

import app.softnetwork.elastic.client.bulk.{BulkItem, FailedDocument, SuccessfulDocument}
import app.softnetwork.elastic.client.jest.JestClientApi
import com.google.gson.Gson
import com.typesafe.config.{Config, ConfigFactory}
import io.searchbox.core.Bulk

class JestBulkActionSpec extends BulkActionSpec {

  override lazy val client: JestClientApi = new JestClientApi {
    override lazy val config: Config = ConfigFactory.load()
  }

  override protected def sentAs(item: BulkItem): String =
    client.toBulkAction(item).getBulkMethodName

  override protected def updateBody(item: BulkItem): String =
    client.toBulkAction(item).getData(new Gson())

  override protected def outcomes(
    answer: String,
    batch: Seq[BulkItem]
  ): Seq[Either[FailedDocument, SuccessfulDocument]] =
    client.extractBulkResults(
      new Bulk.Builder().build().createNewElasticSearchResult(answer, 200, "OK", new Gson()),
      batch
    )

  override protected def createNeedsId: Boolean = true
}
