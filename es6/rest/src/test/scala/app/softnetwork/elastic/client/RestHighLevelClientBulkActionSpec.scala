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
import app.softnetwork.elastic.client.rest.RestHighLevelClientApi
import com.typesafe.config.{Config, ConfigFactory}
import org.elasticsearch.action.bulk.BulkResponse
import org.elasticsearch.action.update.UpdateRequest
import org.elasticsearch.common.Strings
import org.elasticsearch.common.xcontent.{DeprecationHandler, NamedXContentRegistry, XContentType}

class RestHighLevelClientBulkActionSpec extends BulkActionSpec {

  override lazy val client: RestHighLevelClientApi = new RestHighLevelClientApi {
    override def config: Config = ConfigFactory.load()
  }

  override protected def sentAs(item: BulkItem): String =
    client.toBulkAction(item).opType().getLowercase

  override protected def updateBody(item: BulkItem): String =
    client.toBulkAction(item) match {
      case update: UpdateRequest => Strings.toString(update)
      case other                 => fail(s"not an update: $other")
    }

  override protected def outcomes(
    answer: String,
    batch: Seq[BulkItem]
  ): Seq[Either[FailedDocument, SuccessfulDocument]] =
    client.extractBulkResults(
      BulkResponse.fromXContent(
        XContentType.JSON
          .xContent()
          .createParser(
            NamedXContentRegistry.EMPTY,
            DeprecationHandler.THROW_UNSUPPORTED_OPERATION,
            answer
          )
      ),
      batch
    )

  override protected def createNeedsId: Boolean = true
}
