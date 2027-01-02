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

import app.softnetwork.elastic.client.bulk.{
  BulkAction,
  BulkItem,
  FailedDocument,
  SuccessfulDocument
}
import com.fasterxml.jackson.databind.ObjectMapper
import org.scalatest.flatspec.AnyFlatSpecLike
import org.scalatest.matchers.should.Matchers

/** An item of a bulk request as a client sends it, and as it reads it back to send it again: with
  * its own action, `_id` and document; and the outcome it reads in an answer of Elasticsearch.
  *
  * No Elasticsearch: a client is opened by its first request, and none is sent.
  */
trait BulkActionSpec extends AnyFlatSpecLike with Matchers {

  val client: ElasticClientApi

  /** The name of the action `item` is sent with. */
  protected def sentAs(item: BulkItem): String

  /** The body an item sent as an update is sent with, a JSON text. */
  protected def updateBody(item: BulkItem): String

  /** The outcomes the client reads in `answer`, Elasticsearch's to a request of `batch`. */
  protected def outcomes(
    answer: String,
    batch: Seq[BulkItem]
  ): Seq[Either[FailedDocument, SuccessfulDocument]]

  /** Whether the Elasticsearch of this client refuses a whole request that holds a `create` without
    * an `_id`, as an empty one is sent.
    */
  protected def createNeedsId: Boolean = false

  private val actions: Seq[(BulkAction.BulkAction, String)] = Seq(
    BulkAction.INDEX     -> "index",
    BulkAction.UPDATE    -> "update",
    BulkAction.DELETE    -> "delete",
    BulkAction.CREATE    -> "create",
    BulkAction.CREATE_AT -> "update"
  )

  private def item(action: BulkAction.BulkAction, id: String): BulkItem =
    BulkItem("t", action, """{"k":"a"}""", Some(id), None)

  private def readBack(item: BulkItem): BulkItem =
    client.actionToBulkItem(client.toBulkAction(item))

  "A bulk item" should "be sent with its own action" in {
    actions.foreach { case (action, name) =>
      sentAs(item(action, "a")) shouldBe name
    }
  }

  it should "be read back as itself" in {
    actions.foreach { case (action, _) =>
      val sent = item(action, "a")
      // a DELETE sends no document
      val document = if (action == BulkAction.DELETE) "" else sent.document
      readBack(sent).copy(document = document) shouldBe sent.copy(document = document)
      if (action != BulkAction.DELETE) readBack(sent).document shouldBe sent.document
    }
  }

  it should "insert its row or change nothing, as a CREATE under an _id of its own" in {
    val json = new ObjectMapper()
    def body(action: BulkAction.BulkAction) = json.readTree(updateBody(item(action, "a")))
    body(BulkAction.CREATE_AT) shouldBe json.readTree("""{"doc":{},"upsert":{"k":"a"}}""")
    // an upsert's stays what it was
    body(BulkAction.UPDATE) shouldBe json.readTree("""{"doc":{"k":"a"},"doc_as_upsert":true}""")
  }

  it should "be read as created, left as it was, or refused" in {
    def taken(id: String, action: String, result: String, status: Int): String =
      s"""{"$action":{"_index":"t","_type":"_doc","_id":"$id","_version":1,"result":"$result",""" +
      """"_shards":{"total":2,"successful":1,"failed":0},"_seq_no":0,"_primary_term":1,""" +
      s""""status":$status}}"""
    def refused(id: String, action: String, kind: String, status: Int): String =
      s"""{"$action":{"_index":"t","_type":"_doc","_id":"$id","status":$status,""" +
      s""""error":{"type":"$kind","reason":"refused"}}}"""
    // the action of each item, its answer, and the status it is refused with
    val cells: Seq[(BulkItem, String, Option[Int])] = Seq(
      (item(BulkAction.CREATE_AT, "d"), taken("d", "update", "created", 201), None),
      // the second row of its key: the 409 a CREATE gets
      (item(BulkAction.CREATE_AT, "d"), taken("d", "update", "noop", 200), Some(409)),
      (
        item(BulkAction.CREATE_AT, "e"),
        refused("e", "update", "mapper_parsing_exception", 400),
        Some(400)
      ),
      (item(BulkAction.CREATE, "f"), taken("f", "create", "created", 201), None),
      (
        item(BulkAction.CREATE, "f"),
        refused("f", "create", "version_conflict_engine_exception", 409),
        Some(409)
      ),
      // an upsert of the values the row holds is a success
      (item(BulkAction.UPDATE, "g"), taken("g", "update", "noop", 200), None)
    )
    val answer = cells.map(_._2).mkString("""{"took":1,"errors":true,"items":[""", ",", "]}")
    val read = outcomes(answer, cells.map(_._1))
    read.map(_.left.toOption.map(_.error.status)) shouldBe cells.map(_._3)
    read.map(_.fold(f => (f.index, f.id), s => (s.index, s.id))) shouldBe
    cells.map { case (sent, _, _) => (sent.index, sent.id.getOrElse("")) }
    // none is sent again
    read.flatMap(_.left.toOption).filter(_.retryable) shouldBe empty
  }

  it should "be created under an _id where Elasticsearch needs one" in {
    // a row whose key the client does not hold: the table's pipeline writes the `_id`
    readBack(item(BulkAction.INDEX, "")).id shouldBe Some("")
    val created = readBack(item(BulkAction.CREATE, "")).id
    if (createNeedsId) created.getOrElse("") should not be empty
    else created shouldBe Some("")
  }
}
