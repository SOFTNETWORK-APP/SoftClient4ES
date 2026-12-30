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

package app.softnetwork.elastic.arrow

import akka.actor.ActorSystem
import akka.stream.scaladsl.Source
import app.softnetwork.elastic.client.{BulkApi, GatewayApi, UpsertDouble}
import app.softnetwork.elastic.client.bulk.{BulkAction, BulkCallbacks, BulkItem, BulkOptions}
import app.softnetwork.elastic.sql.schema.Schema
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.concurrent.Await
import scala.concurrent.duration._

/** The `_id` of an upsert's row as the callers that build their own items reach it, from outside
  * the client's package: the relational engine and the JDBC driver, whose `INSERT ... SELECT ...
  * JOIN ... ON CONFLICT DO UPDATE` gives each row a digest of its key.
  */
class UpsertIdsConsumerSmokeSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll {

  implicit private val system: ActorSystem = ActorSystem("upsert-ids-consumer")

  override def afterAll(): Unit = {
    Await.result(system.terminate(), 10.seconds)
    super.afterAll()
  }

  private def schemaOf(gateway: GatewayApi): Schema = gateway.getIndex("t").get.get.schema

  /** One item per row: its digest (the caller's `_id`) and its document. */
  private def upsert(
    double: UpsertDouble,
    columns: Seq[String],
    rows: (String, String)*
  ): Seq[String] = {
    val gateway: GatewayApi = double
    val items = rows.toList.map { case (digest, document) =>
      BulkItem("t", BulkAction.UPDATE, document, Some(digest), None)
    }
    implicit val bulkOptions: BulkOptions = BulkOptions(defaultIndex = "t")
    val bulk = gateway.asInstanceOf[BulkApi]
    val result = Await.result(
      bulk.bulkUpsertWithResult(Source(items), schemaOf(gateway), columns, BulkCallbacks.default),
      30.seconds
    )
    result.failedCount shouldBe 0
    double.writtenIds
  }

  private val bob = """{"k":"DOM\\bob","v":1}"""
  private val eve = """{"k":"eve","v":2}"""

  "The rows of a JOIN" should "take the _id their table gives them" in {
    val fresh = new UpsertDouble()
    upsert(fresh, Seq("k"), "sha-bob" -> bob, "sha-eve" -> eve) shouldBe
    Seq("""DOM\\bob""", "eve")
    // every row has another `_id` it may be stored under: one search for the bulk request, and one
    // read of the pipeline
    fresh.searches should have size 1
    fresh.pipelinesRead should have size 1
  }

  they should "be updated where an earlier version stored them" in {
    // `bob` under its digest, `eve` under the table's, `ann` under 0.25.0's upsert
    val ann = """{"k":"a\\nn","v":3}"""
    val held =
      new UpsertDouble(rows = Seq(("t", "sha-bob", bob), ("t", "eve", eve), ("t", """a\nn""", ann)))
    upsert(held, Seq("k"), "sha-bob" -> bob, "sha-eve" -> eve, "sha-ann" -> ann) shouldBe
    Seq("sha-bob", "eve", """a\nn""")
  }

  they should "keep their caller's _id where the table has no PRIMARY KEY of these columns" in {
    val keyless = new UpsertDouble(UpsertDouble.document(Nil, None))
    upsert(keyless, Seq("k"), "sha-bob" -> bob) shouldBe Seq("sha-bob")
    keyless.searches shouldBe empty
    val other = new UpsertDouble(UpsertDouble.document(Seq("k", "c")))
    upsert(other, Seq("k"), "sha-bob" -> bob) shouldBe Seq("sha-bob")
    other.searches shouldBe empty
    // a pipeline that is no longer the table's: the `_id` it gives the row is not known here
    val edited = new UpsertDouble(
      pipelines =
        Map(UpsertDouble.Pipeline -> UpsertDouble.pipeline("k", """{"lowercase":{"field":"k"}}"""))
    )
    upsert(edited, Seq("k"), "sha-bob" -> bob, "sha-eve" -> eve) shouldBe Seq("sha-bob", "sha-eve")
    edited.searches shouldBe empty
    // no value for the only key column: no `_id` but the caller's
    val absent = new UpsertDouble()
    upsert(absent, Seq("k"), "sha-null" -> """{"v":1}""") shouldBe Seq("sha-null")
  }

  "A table" should "give a row its _id, or none, from the columns of the ON CONFLICT clause" in {
    val keyed = schemaOf(new UpsertDouble(UpsertDouble.document(Seq("k", "c"))))
    val row = Map[String, Any]("k" -> """DOM\bob""", "c" -> 7, "v" -> 1)
    // in the DECLARED order of the key
    keyed.documentId(row, Seq("c", "k")) shouldBe Some("""DOM\\bob||7""")
    keyed.documentId(row, Seq("k")) shouldBe None
    schemaOf(new UpsertDouble(UpsertDouble.document(Nil))).documentId(row, Seq("k")) shouldBe None
  }
}
