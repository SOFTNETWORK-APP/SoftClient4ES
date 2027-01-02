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

import akka.NotUsed
import akka.actor.ActorSystem
import akka.stream.scaladsl.{Flow, Source}
import app.softnetwork.elastic.client.bulk._
import app.softnetwork.elastic.sql.schema.CompositeKey
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.slf4j.{Logger, LoggerFactory}

import scala.concurrent.Await
import scala.concurrent.duration._
import scala.language.implicitConversions

/** An item Elasticsearch had no room for (429) is sent again as the item it is. An UPDATE sent
  * again as an index replaced its row, which lost every column the item did not hold, and a DELETE
  * stored one.
  */
class BulkRetrySpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll {

  implicit private val system: ActorSystem = ActorSystem("bulk-retry")

  override def afterAll(): Unit = {
    Await.result(system.terminate(), 10.seconds)
    super.afterAll()
  }

  /** Answers 429 to the items `busy`, given the rank of the bulk request and the item's position in
    * it. An action is no more than `this`: the items a request holds are the last ones converted.
    *
    * @param size
    *   the items of the first request; each other holds one
    * @param successes
    *   whether the first answer holds the items stored, or the refused ones only
    * @param conflicts
    *   whether an item sent again finds its `_id` taken
    * @param held
    *   the `_id`s taken before
    */
  private class BusyClient(
    size: Int = 1,
    successes: Boolean = true,
    conflicts: Boolean = false,
    held: Set[String] = Set.empty
  )(
    busy: (Int, Int) => Boolean
  ) extends NopeClientApi {

    override protected def logger: Logger = LoggerFactory.getLogger(getClass.getName)

    @volatile private var converted: Vector[BulkItem] = Vector.empty

    @volatile private var taken = 0

    /** The items of each bulk request. */
    @volatile var sent: Vector[Seq[BulkItem]] = Vector.empty

    /** The document stored last under each `_id`. */
    @volatile var stored: Map[String, String] = Map.empty

    override private[client] def toBulkAction(bulkItem: BulkItem): BulkActionType = {
      converted = converted :+ bulkItem
      this
    }

    override private[client] implicit def toBulkElasticAction(
      a: BulkActionType
    ): BulkElasticAction = new BulkElasticAction {
      override def index: String = converted.last.index
    }

    override private[client] def actionToBulkItem(action: BulkActionType): BulkItem = {
      taken += 1
      converted.takeRight(size)(taken - 1)
    }

    override private[client] def bulkFlow(implicit
      bulkOptions: BulkOptions,
      system: ActorSystem
    ): Flow[Seq[BulkActionType], BulkResultType, NotUsed] =
      Flow[Seq[BulkActionType]].map { actions =>
        sent = sent :+ converted.takeRight(actions.size)
        this: BulkResultType
      }

    override private[client] def extractBulkResults(
      result: BulkResultType,
      originalBatch: Seq[BulkItem]
    ): Seq[Either[FailedDocument, SuccessfulDocument]] = {
      val request = sent.size - 1
      val outcomes = originalBatch.zipWithIndex.map { case (item, position) =>
        val id = item.id.getOrElse("")
        def refused(error: BulkError, retryable: Boolean) =
          Left(FailedDocument(id, item.index, item.document, error, retryable))
        if (busy(request, position))
          refused(BulkError("no room", "es_rejected_execution_exception", 429), retryable = true)
        else if (held(id) || (conflicts && request > 0))
          refused(
            BulkError("document already exists", "version_conflict_engine_exception", 409),
            retryable = false
          )
        else {
          stored = stored + (id -> item.document)
          Right(SuccessfulDocument(id, item.index))
        }
      }
      if (successes || request > 0) outcomes else outcomes.filter(_.isLeft)
    }
  }

  private def write(client: BusyClient, items: BulkItem*): BulkResult = {
    implicit val options: BulkOptions = BulkOptions(defaultIndex = "t", retryDelay = 1.milli)
    Await.result(client.bulkStreamWithResult(Source(items.toList)), 30.seconds)
  }

  "A bulk item" should "be sent again with its own action, _id, index and parent" in {
    BulkAction.values.foreach { action =>
      val item = BulkItem("t-2024", action, """{"k":"a","v":1}""", Some("a"), Some("p"))
      val client = new BusyClient()((request, _) => request == 0)
      val result = write(client, item)
      withClue(s"[$action] ") {
        client.sent shouldBe Seq(Seq(item), Seq(item))
        (result.successIds, result.failedCount) shouldBe ((Set("a"), 0))
      }
    }
  }

  it should "fail once it was sent again as many times as asked" in {
    val item = BulkItem("t", BulkAction.UPDATE, """{"k":"a"}""", Some("a"), None)
    val client = new BusyClient()((_, _) => true)
    val result = write(client, item)
    client.sent shouldBe Seq.fill(4)(Seq(item))
    result.failedDocuments.map(_.id) shouldBe Seq("a")
  }

  /** Writes a row per key, as a statement does. */
  private def writeKeys(
    client: BusyClient,
    action: BulkAction.BulkAction,
    keys: String*
  ): BulkResult = {
    implicit val options: BulkOptions = BulkOptions(defaultIndex = "t", retryDelay = 1.milli)
    Await.result(
      client.bulkWithResultOf[String](
        items = Source(keys.toList.map(key => s"""{"k":"$key"}""")),
        toDocument = identity,
        indexKey = None,
        idKey = Some(Set("k")),
        suffixDateKey = None,
        suffixDatePattern = None,
        action = action,
        parentIdKey = None,
        callbacks = BulkCallbacks.default,
        keyForm = CompositeKey.Form.ClientOnly
      ),
      30.seconds
    )
  }

  it should "not be sent once more where a CREATE finds its row stored: its first try may have" in {
    def sentTimes(action: BulkAction.BulkAction): (Int, (Int, Int)) = {
      val client = new BusyClient(conflicts = true)((request, _) => request == 0)
      val result = writeKeys(client, action, "a")
      (client.sent.size, (result.successCount, result.failedCount))
    }
    // the row is there, neither created nor failed
    sentTimes(BulkAction.CREATE) shouldBe ((2, (0, 0)))
    sentTimes(BulkAction.CREATE_AT) shouldBe ((2, (0, 0)))
    // another writer updates the row at the same time: a failure, as before
    sentTimes(BulkAction.UPDATE) shouldBe ((4, (0, 1)))
  }

  it should "be created, left or sent again on its own, whatever the others of its request" in {
    // 201, 409 and 429
    val client = new BusyClient(size = 3, held = Set("b"))((request, position) =>
      request == 0 && position == 2
    )
    val result = writeKeys(client, BulkAction.CREATE, "a", "b", "c")
    client.sent.map(_.flatMap(_.id)) shouldBe Seq(Seq("a", "b", "c"), Seq("c"))
    (result.successIds, result.failedCount) shouldBe ((Set("a", "c"), 0))
    result.metrics.totalDocuments shouldBe 3
  }

  private val older = BulkItem("t", BulkAction.UPDATE, """{"k":"a","v":1}""", Some("a"), None)
  private val newer = older.copy(document = """{"k":"a","v":2}""")
  private val other = older.copy(document = """{"k":"b","v":3}""", id = Some("b"))

  it should "be the one refused where its request holds its _id twice: the newer values win" in {
    val client = new BusyClient(size = 3)((request, position) => request == 0 && position == 1)
    val result = write(client, older, newer, other)
    client.sent shouldBe Seq(Seq(older, newer, other), Seq(newer))
    client.stored shouldBe Map("a" -> newer.document, "b" -> other.document)
    (result.successIds, result.failedCount) shouldBe ((Set("a", "b"), 0))
  }

  it should "be told from the other one of its _id where the answer gives no position" in {
    // two failures for three items
    val client =
      new BusyClient(size = 3, successes = false)((request, position) =>
        request == 0 && position < 2
      )
    write(client, older, newer, other).failedCount shouldBe 0
    client.sent shouldBe Seq(Seq(older, newer, other), Seq(older), Seq(newer))
    client.stored("a") shouldBe newer.document
  }
}
