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
import app.softnetwork.elastic.client.java.JavaClientApi
import co.elastic.clients.elasticsearch.core.BulkResponse
import co.elastic.clients.json.JsonpUtils
import co.elastic.clients.json.jackson.JacksonJsonpMapper
import com.fasterxml.jackson.databind.JsonNode
import com.typesafe.config.{Config, ConfigFactory}

class JavaClientBulkActionSpec extends BulkActionSpec {

  override lazy val client: JavaClientApi = new JavaClientApi {
    override def config: Config = ConfigFactory.load()
  }

  override protected def sentAs(item: BulkItem): String =
    client.toBulkAction(item)._kind().jsonValue()

  override protected def updateBody(item: BulkItem): String =
    JsonpUtils.toJsonString(
      client.toBulkAction(item).update[JsonNode, JsonNode]().action(),
      new JacksonJsonpMapper()
    )

  override protected def outcomes(
    answer: String,
    batch: Seq[BulkItem]
  ): Seq[Either[FailedDocument, SuccessfulDocument]] = {
    val mapper = new JacksonJsonpMapper()
    val parser = mapper.jsonProvider().createParser(new _root_.java.io.StringReader(answer))
    client.extractBulkResults(BulkResponse._DESERIALIZER.deserialize(parser, mapper), batch)
  }
}
