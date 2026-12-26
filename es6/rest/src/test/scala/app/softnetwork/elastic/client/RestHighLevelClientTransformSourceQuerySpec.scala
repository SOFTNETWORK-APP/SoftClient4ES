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

import app.softnetwork.elastic.client.result.{ElasticFailure, ElasticSuccess}
import app.softnetwork.elastic.client.spi.{ElasticClientFactory, RestHighLevelClientSpi}
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.{Criteria, SingleSearch}
import com.typesafe.config.{Config, ConfigFactory}
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import java.net.ServerSocket

/** Elasticsearch 6 has no transforms: `createTransform` answers 501, and so does
  * `TransformApi.transformSourceQuery` (story TF-3, AC 5), directly and through a delegating
  * client.
  *
  * No Docker: nothing is listening on the port the client is configured with, and the answer needs
  * no request.
  */
class RestHighLevelClientTransformSourceQuerySpec extends AnyFlatSpec with Matchers {

  private def closedPort: Int = {
    val socket = new ServerSocket(0)
    val port = socket.getLocalPort
    socket.close()
    port
  }

  private def deadEndpoint: Config = ConfigFactory.parseString(
    s"""elastic {
       |  credentials { scheme = "http", host = "127.0.0.1", port = $closedPort }
       |  connection-timeout = 250 ms
       |  socket-timeout = 250 ms
       |}""".stripMargin
  )

  private val criteria: Criteria = Parser("SELECT id FROM t WHERE n > 1") match {
    case Right(s: SingleSearch) => s.where.flatMap(_.criteria).getOrElse(fail("no WHERE"))
    case other                  => fail(s"expected a SingleSearch, got $other")
  }

  "transformSourceQuery on the ES 6 REST client" should "answer 501, as createTransform does" in {
    Seq(
      "the client"          -> new RestHighLevelClientSpi().client(deadEndpoint),
      "a delegating client" -> ElasticClientFactory.createWithMetrics(deadEndpoint)
    ).foreach { case (which, client) =>
      withClue(s"$which: ") {
        client.transformSourceQuery(criteria) match {
          case ElasticSuccess(node) => fail(s"rendered $node")
          case ElasticFailure(error) =>
            error.statusCode shouldBe Some(501)
            error.operation shouldBe Some("transformSourceQuery")
        }
      }
    }
  }
}
