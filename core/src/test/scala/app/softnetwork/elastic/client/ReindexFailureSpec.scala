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

import app.softnetwork.elastic.client.ReindexFailure.Item
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Story TF-4 (D6): the ONE message of a reindex Elasticsearch refused document by document. */
class ReindexFailureSpec extends AnyFlatSpec with Matchers {

  private val parse = Item(
    "document_parsing_exception",
    "[1:5] failed to parse field [d] of type [date] in document with id '9'",
    Some("illegal_argument_exception" -> "failed to parse date field [x]"),
    Some(400)
  )

  behavior of "ReindexFailure.error"

  it should "name Elasticsearch's reasons, grouped, with the first failure's status" in {
    val error = ReindexFailure.error("t", "t_tmp_1", Seq(parse, parse.copy(reason = "other")))
    error.message shouldBe
    "Reindex from 't' to 't_tmp_1' failed: 2 document(s) refused: document_parsing_exception: [1:5] failed to parse field [d] of type [date] in document with id '9' (caused by illegal_argument_exception: failed to parse date field [x])"
    error.statusCode shouldBe Some(400)
    error.index shouldBe Some("t_tmp_1")
    error.operation shouldBe Some("reindex")
    error.message should not include "host ["
  }

  it should "name at most 3 groups, in the order they came, then how many are left" in {
    val items = (1 to 5).map(i => Item(s"type_$i", s"reason $i", None, Some(400 + i)))
    val error = ReindexFailure.error("s", "t", items)
    error.message shouldBe
    "Reindex from 's' to 't' failed: 5 document(s) refused: type_1: reason 1; type_2: reason 2; type_3: reason 3; and 2 more"
    error.statusCode shouldBe Some(401)
    // the same type with another caused_by is another group
    ReindexFailure
      .error("s", "t", Seq(parse, parse.copy(causedBy = None)))
      .message should endWith(
      "(caused by illegal_argument_exception: failed to parse date field [x]); document_parsing_exception: [1:5] failed to parse field [d] of type [date] in document with id '9'"
    )
  }

  behavior of "ReindexFailure.updateError"

  it should "say the same of an update by query" in {
    val error = ReindexFailure.updateError("t", Seq(parse))
    error.message shouldBe
    "Update of 't' failed: 1 document(s) refused: document_parsing_exception: [1:5] failed to parse field [d] of type [date] in document with id '9' (caused by illegal_argument_exception: failed to parse date field [x])"
    error.statusCode shouldBe Some(400)
    error.index shouldBe Some("t")
    error.operation shouldBe Some("updateByQuery")
    // the rows before the one in conflict are written: SET n = n + 1 would count twice
    ReindexFailure
      .updateError(
        "t",
        Seq(Item("version_conflict_engine_exception", "[9]: conflict", None, Some(409)))
      )
      .message should endWith(
      "run the UPDATE again only if that gives them the same ones (SET a = 1, not SET n = n + 1)"
    )
  }

  behavior of "ReindexFailure.itemsOf"

  it should "read a refused document and a search failure, and nothing from a body without failures" in {
    val body =
      """{"took":3,"failures":[
        |{"index":"t_tmp_1","id":"9","cause":{"type":"document_parsing_exception","reason":"bad","caused_by":{"type":"illegal_argument_exception","reason":"worse"}},"status":400},
        |{"shard":0,"reason":{"type":"search_phase_execution_exception","reason":"all shards failed"},"status":503}
        |]}""".stripMargin
    ReindexFailure.itemsOf(body) shouldBe Seq(
      Item(
        "document_parsing_exception",
        "bad",
        Some("illegal_argument_exception" -> "worse"),
        Some(400)
      ),
      Item("search_phase_execution_exception", "all shards failed", None, Some(503))
    )
    ReindexFailure.itemsOf("""{"took":3,"failures":[]}""") shouldBe empty
    ReindexFailure.itemsOf("""{"took":3}""") shouldBe empty
    ReindexFailure.itemsOf("<html>") shouldBe empty
  }
}
