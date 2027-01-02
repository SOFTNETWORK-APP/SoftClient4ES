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

import akka.actor.ActorSystem
import akka.stream.scaladsl.{Sink, Source}
import app.softnetwork.elastic.client.result._
import app.softnetwork.elastic.client.scroll.ScrollMetrics
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.Statement
import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.collection.immutable.ListMap
import scala.concurrent.duration._

/** A regular expression Elasticsearch refuses to run in a script, or stops, is answered with the
  * way out, and with what Elasticsearch said.
  */
class ScriptRegexFailureSpec
    extends AnyFlatSpec
    with Matchers
    with ScalaFutures
    with BeforeAndAfterAll {

  implicit private val system: ActorSystem = ActorSystem("script-regex-failure")
  override implicit val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = scaled(5.seconds))

  override def afterAll(): Unit = {
    system.terminate()
    super.afterAll()
  }

  private val disabled =
    "[script_exception] compile error: Regexes are disabled. Set [script.painless.regex.enabled] " +
    "to [true] in elasticsearch.yaml to allow them."

  private val stopped =
    "[scripting] Regular expression considered too many characters, pattern: [a+b], limit factor: [6]"

  private def statement(sql: String): Statement =
    Parser(sql).fold(error => fail(error.msg), identity)

  private val withRegexp = statement("SELECT id FROM t WHERE REGEXP_LIKE(s, 'a+b')")
  private val without = statement("SELECT id FROM t WHERE s = 'a'")

  private val statusOf: Throwable => Option[Int] = _ => Some(400)

  private def explained(error: ElasticError, of: Statement = withRegexp): ElasticError =
    ScriptRegexFailure.explained(of, ElasticFailure(error))(statusOf) match {
      case ElasticFailure(e) => e
      case other             => fail(s"expected a failure, got $other")
    }

  "A cluster that runs no regular expression" should "be told apart, with the way out" in {
    val error = explained(
      ElasticError(disabled, statusCode = Some(400), index = Some("t"), operation = Some("dql"))
    )
    error.message should include("RLIKE")
    error.message should include("script.painless.regex.enabled")
    error.message should endWith(s"Elasticsearch said: $disabled")
    error.statusCode shouldBe Some(400)
    error.index shouldBe Some("t")
    error.operation shouldBe Some("dql")
  }

  "A regular expression Elasticsearch stopped" should "be explained by its limit" in {
    val error = explained(ElasticError(stopped))
    error.message should include("script.painless.regex.limit-factor")
    error.message should endWith(s"Elasticsearch said: $stopped")
  }

  "The reason of a shard" should "be read below the message" in {
    val shard = new RuntimeException("all shards failed")
    shard.addSuppressed(new RuntimeException(new IllegalStateException(disabled)))
    explained(ElasticError("all shards failed", cause = Some(shard))).message should
    (include("RLIKE") and endWith("Elasticsearch said: all shards failed"))
  }

  "An explained failure" should "be explained once" in {
    val once = explained(ElasticError(disabled))
    explained(once) shouldBe once
  }

  "Every other result" should "be returned as it is" in {
    val failure = ElasticFailure(ElasticError("no such index [t]", statusCode = Some(404)))
    ScriptRegexFailure.explained(withRegexp, failure)(statusOf) should be theSameInstanceAs failure
    val rows = ElasticSuccess(QueryRows(Seq(ListMap("id" -> 1))))
    ScriptRegexFailure.explained(withRegexp, rows)(statusOf) should be theSameInstanceAs rows
  }

  "A stream" should "explain its failure when it runs" in {
    def failing(message: String): ElasticResult[QueryResult] =
      ElasticSuccess(
        QueryStream(
          Source.failed[(ListMap[String, Any], ScrollMetrics)](new RuntimeException(message))
        )
      )
    def failureOf(result: ElasticResult[QueryResult]): Throwable = result match {
      case ElasticSuccess(QueryStream(stream, _, _)) =>
        stream.runWith(Sink.ignore).failed.futureValue
      case other => fail(s"expected a stream, got $other")
    }
    // a LIKE over a function is a regular expression too, unless its % are at its ends
    Seq(withRegexp, statement("SELECT id FROM t WHERE UPPER(s) LIKE 'A%B'")).foreach { of =>
      failureOf(ScriptRegexFailure.explained(of, failing(disabled))(statusOf)) match {
        case e: ElasticError =>
          e.message should include("RLIKE")
          e.statusCode shouldBe Some(400)
        case other => fail(s"expected an ElasticError, got $other")
      }
    }
    failureOf(
      ScriptRegexFailure.explained(withRegexp, failing("connection reset"))(statusOf)
    ).getMessage shouldBe "connection reset"
    // the stream of a statement that holds none is not touched
    val other = failing(disabled)
    ScriptRegexFailure.explained(without, other)(statusOf) should be theSameInstanceAs other
  }

  /** A cluster that stops the regular expression of an UPDATE on its one row. */
  private class Stopping(status: Option[Int] = Some(400)) extends IndexCluster() {
    var sent: Option[String] = None

    stage(
      "t",
      """{"properties":{"s":{"type":"keyword"},"ok":{"type":"boolean"}}}""",
      """{"number_of_shards":"1"}""",
      Nil,
      Seq("1" -> """{"s":"aaaa","ok":true}""")
    )

    override private[client] def executeUpdateByQuery(
      index: String,
      query: String,
      pipelineId: Option[String],
      refresh: Boolean
    ): ElasticResult[Long] = {
      sent = pipelineId.flatMap(live.get)
      ElasticFailure(
        ReindexFailure.updateError(
          index,
          Seq(
            ReindexFailure.Item(
              "script_exception",
              "runtime error",
              Some("circuit_breaking_exception" -> stopped),
              status
            )
          )
        )
      )
    }
  }

  "An UPDATE whose regular expression is stopped" should "fail, explained, and leave no pipeline" in {
    val cluster = new Stopping
    cluster.run("UPDATE t SET ok = REGEXP_LIKE(s, '[a-z]+@')").futureValue match {
      case ElasticFailure(error) =>
        error.message should include("script.painless.regex.limit-factor")
        error.message should include(stopped)
        error.statusCode shouldBe Some(400)
      case other => fail(s"expected a failure, got $other")
    }
    val script = mapper
      .readTree(cluster.sent.getOrElse(fail("no pipeline was sent")))
      .path("processors")
      .path(0)
      .path("script")
    script.path("source").asText() should include("=~ /[a-z]+@/")
    script.path("ignore_failure").asBoolean(true) shouldBe false
    cluster.live.size shouldBe 0
  }

  "An UPDATE whose answer does not come in time" should "leave its pipeline to Elasticsearch, which goes on" in {
    Seq(None, Some(408), Some(502), Some(503), Some(504), Some(524)).foreach { status =>
      withClue(s"[$status] ") {
        val cluster = new Stopping(status)
        cluster
          .run("UPDATE t SET ok = REGEXP_LIKE(s, '[a-z]+@')")
          .futureValue
          .isFailure shouldBe true
        cluster.live.size shouldBe 1
      }
    }
  }

  "An UPDATE of an index that cannot be opened" should "leave no pipeline: nothing runs" in {
    val cluster = new Stopping {
      override private[client] def executeIsIndexClosed(index: String): ElasticResult[Boolean] =
        ElasticFailure(ElasticError("no answer"))
    }
    cluster.run("UPDATE t SET ok = REGEXP_LIKE(s, '[a-z]+@')").futureValue.isFailure shouldBe true
    cluster.sent shouldBe None
    cluster.live.size shouldBe 0
  }
}
