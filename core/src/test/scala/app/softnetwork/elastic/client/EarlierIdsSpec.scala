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
import akka.stream.scaladsl.Source
import app.softnetwork.elastic.client.bulk.{BulkAction, BulkCallbacks, BulkOptions, BulkResult}
import app.softnetwork.elastic.client.result.{
  DmlResult,
  ElasticError,
  ElasticFailure,
  ElasticResult,
  ElasticSuccess
}
import app.softnetwork.elastic.client.spi.ClientLogCapture
import app.softnetwork.elastic.sql.schema.CompositeKey
import org.scalatest.BeforeAndAfterAll
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

import scala.collection.immutable.{ListMap, ListSet}
import scala.concurrent.Await
import scala.concurrent.duration._
import scala.util.{Failure, Try}

/** An upsert addresses the `_id` its table's pipeline writes; a row an earlier version stored under
  * another `_id` is updated there, asked for once per bulk request that may hold one.
  *
  * The `_id`s are written out: `DOM\bob` is stored under `DOM\\bob` by the pipeline, and was
  * upserted under `DOM\bob` by 0.25.0.
  */
class EarlierIdsSpec extends AnyFlatSpec with Matchers with BeforeAndAfterAll {

  implicit private val system: ActorSystem = ActorSystem("earlier-ids")

  override def afterAll(): Unit = {
    Await.result(system.terminate(), 10.seconds)
    super.afterAll()
  }

  private val template: CompositeKey.Form = CompositeKey.Form.Template(UpsertDouble.Pipeline)

  private val bob = """DOM\bob"""
  private val bobId = """DOM\\bob"""

  private def doc(k: String, v: Int, more: (String, Any)*): String =
    mapper.writeValueAsString(ListMap[String, Any]("k" -> k, "v" -> v) ++ more)

  private def write(
    client: UpsertDouble,
    documents: Seq[String],
    keys: Seq[String] = Seq("k"),
    action: BulkAction.BulkAction = BulkAction.UPDATE,
    partitionedBy: Option[String] = None,
    form: CompositeKey.Form = template,
    maxBulkSize: Int = 1000,
    refresh: Boolean = true
  ): BulkResult =
    Await.result(
      client.bulkWithResultOf[String](
        items = Source(documents.toList),
        toDocument = identity,
        indexKey = Some("t"),
        idKey = Some(ListSet(keys: _*)),
        suffixDateKey = partitionedBy,
        suffixDatePattern = partitionedBy.map(_ => "yyyy-MM-dd"),
        action = action,
        parentIdKey = None,
        callbacks = BulkCallbacks.default,
        keyForm = form
      )(
        BulkOptions(
          defaultIndex = "t",
          maxBulkSize = maxBulkSize,
          disableRefresh = !refresh,
          retryDelay = 1.milli
        ),
        system
      ),
      60.seconds
    )

  "An upsert" should "ask nothing for keys earlier versions gave the same _id" in {
    val client = new UpsertDouble()
    val plain = (1 to 999).map(i => s"key-$i") :+ "/<&'=é😀"
    write(client, plain.map(doc(_, 1)))
    client.searches shouldBe empty
    client.pipelinesRead shouldBe empty
    client.writtenIds shouldBe plain
  }

  it should "ask once per bulk request that holds a key they gave another _id" in {
    val one = new UpsertDouble()
    write(one, doc(bob, 1) +: (1 to 999).map(i => doc(s"key-$i", 1)))
    one.searches.map(_._1) shouldBe Seq("t")
    // only the item that has an earlier `_id` is asked for, under the table's, 0.25.0's and the
    // digest of its key
    val body = mapper.readTree(one.searches.head._2)
    val ids = body.path("query").path("bool").path("filter").get(0).path("ids").path("values")
    ids.toString shouldBe
    """["DOM\\\\bob","DOM\\bob","0a2d34d7b9b048fac103e099223799078b48bb9a"]"""
    body.path("size").asInt() shouldBe 3
    body.path("_source").toString shouldBe """{"includes":["k"]}"""
    one.writtenIds.head shouldBe bobId
    one.writtenIds should have size 1000

    val three = new UpsertDouble()
    write(three, (1 to 2500).map(i => doc(s"""a\\$i""", i)))
    three.searches should have size 3
    three.pipelinesRead should have size 1
    three.writtenIds.take(2) shouldBe Seq("""a\\1""", """a\\2""")
  }

  /** `a`, n backslashes, `b`: the table's `_id` of one is the text of the next. */
  private def b(n: Int): String = "a" + "\\" * n + "b"

  /** Hex SHA-1 of `b(2)`, written out. */
  private val digestOfB2 = "d5457f3d5e76129c750d9be3e7d258c3ce5727a7"

  it should "never put two keys under one _id" in {
    // `b(4)` upserted by 0.25.0 under its own text, the `_id` the table gives `b(2)`
    val before = Seq(("t", b(4), doc(b(4), 0)))
    val expected = Map(b(4) -> b(4), b(2) -> b(1), digestOfB2 -> b(2))
    def heldBy(client: UpsertDouble): Map[String, String] =
      client.held.map { case (_, id, source) =>
        id -> mapper.readTree(source).path("k").asText()
      }.toMap

    val one = new UpsertDouble(rows = before)
    write(one, Seq(doc(b(1), 1), doc(b(2), 2)))
    heldBy(one) shouldBe expected

    Seq(Seq(b(1), b(2)), Seq(b(2), b(1))).foreach { keys =>
      val two = new UpsertDouble(rows = before)
      keys.foreach(key => write(two, Seq(doc(key, 1))))
      heldBy(two) shouldBe expected
      // found again, where each is
      write(two, (1 to 4).filter(_ != 3).map(n => doc(b(n), 2)))
      heldBy(two) shouldBe expected
      two.held.map(row => mapper.readTree(row._3).path("v").asInt()) shouldBe Seq(2, 2, 2)
    }
  }

  it should "update a row stored under its earlier _id there, and only that row" in {
    val stored = new UpsertDouble(rows = Seq(("t", bob, doc(bob, 0))))
    write(stored, Seq(doc(bob, 1), doc("""DOM\eve""", 2), doc("plain", 3)))
    stored.writtenIds shouldBe Seq(bob, """DOM\\eve""", "plain")

    // `q\"t` is the earlier `_id` of the key `q\"t`, and the pipeline's of the key `q"t`: the row
    // found there is another one
    val other = new UpsertDouble(rows = Seq(("t", """q\"t""", doc("""q"t""", 0))))
    write(other, Seq(doc("""q\"t""", 1)))
    other.writtenIds shouldBe Seq("""q\\\"t""")
  }

  it should "leave alone a row an earlier version stored under the _id of another key" in {
    // the key `q\"t`, upserted by 0.25.0, holds the `_id` the pipeline gives the key `q"t`, which
    // then takes the digest of its own
    val client = new UpsertDouble(rows = Seq(("t", """q\"t""", doc("""q\"t""", 0))))
    write(client, Seq(doc("""q"t""", 1), doc("""q\"t""", 2)))
    client.writtenIds shouldBe Seq("8feadf5918e43e47253882ea81601f6bbf39b034", """q\"t""")
  }

  it should "find the rows of a dotted key and of an array key" in {
    val keys = Seq("a.b", "c")
    def nested(b: String, v: Int): String = s"""{"a":{"b":"$b"},"c":"c","v":$v}"""
    // 0.25.0 gave every row of one `c` the `_id` `||c`: the last one written is the one it holds
    def double(): UpsertDouble = new UpsertDouble(
      rows = Seq(("t", "||c", nested("2", 0))),
      pipelines = Map(UpsertDouble.Pipeline -> UpsertDouble.pipeline("a.b}}||{{c"))
    )
    val client = double()
    write(client, Seq(nested("1", 1), nested("2", 2)), keys)
    client.writtenIds shouldBe Seq("1||c", "||c")
    // the `_id` of an empty `a.b`: its row is not that one
    val empty = double()
    write(empty, Seq(nested("", 1)), keys)
    empty.writtenIds shouldBe Seq("ca12ffdaacb94ae995b618f2ff8aff45c7fc13fc")

    val array = """{"k":["x","y"],"v":1}"""
    val fresh = new UpsertDouble()
    write(fresh, Seq(array))
    fresh.writtenIds shouldBe Seq("{0=x, 1=y}")
    val held = new UpsertDouble(rows = Seq(("t", "List(x, y)", array)))
    write(held, Seq(array))
    held.writtenIds shouldBe Seq("List(x, y)")
  }

  it should "keep the earlier _ids of a table it may not read, with one warning" in {
    val refused = ElasticError("security_exception", statusCode = Some(403))
    val client = new UpsertDouble(refusal = Some(refused))
    val (_, events) =
      ClientLogCapture.capture(write(client, (1 to 1500).map(i => doc(s"""a\\$i""", i))))
    client.writtenIds should have size 1500
    client.writtenIds.last shouldBe """a\1500"""
    client.pipelinesRead should have size 1
    client.searches should have size 1
    val warnings = events.filter(_.level == "WARN").map(_.message)
    warnings.filter(_.contains("could not check")) shouldBe Seq(
      "⚠️ The write into t could not check the ids earlier versions wrote for its keys (no read " +
      "privilege): a row stored under one of them may be stored twice."
    )
  }

  it should "write nothing when the rows could not be read for another reason" in {
    val down = ElasticError("all shards failed", statusCode = Some(503))
    val failing = new UpsertDouble(refusal = Some(down))
    Try(write(failing, Seq(doc(bob, 1)))) match {
      case Failure(e: ElasticError) =>
        (e.message, e.statusCode) shouldBe (("all shards failed", Some(503)))
      case other => fail(s"expected the failure, got $other")
    }
    failing.written shouldBe empty
    // the statement's own retries: 3
    failing.searches should have size 4

    // an answer some shards are missing from may miss the row
    val partial = new UpsertDouble(partial = List("node_not_connected_exception"))
    Try(write(partial, Seq(doc(bob, 1)))).isFailure shouldBe true
    partial.written shouldBe empty
    partial.searches should have size 1

    // nor is the pipeline guessed
    val unread = new UpsertDouble(pipelineRefusals = List(500))
    Try(write(unread, Seq(doc(bob, 1)))).isFailure shouldBe true
    unread.written shouldBe empty
  }

  it should "ask again while Elasticsearch is busy, as a bulk item is sent again" in {
    val client = new UpsertDouble(
      busy = List(429, 503),
      partial = List("", "", "es_rejected_execution_exception"),
      pipelineRefusals = List(429)
    )
    write(client, Seq(doc(bob, 1)))
    client.writtenIds shouldBe Seq(bobId)
    client.pipelinesRead should have size 2
    client.searches should have size 4
  }

  it should "ask for fewer rows where the index answers fewer" in {
    // 501 keys, three `_id`s each, for the 1,000 rows this index answers
    def key(i: Int): String = s"a\\$i"
    val rows = (1 to 501).map(i => ("t", key(i), doc(key(i), 0)))
    val client = new UpsertDouble(rows = rows, window = 1000)
    write(client, (1 to 501).map(i => doc(key(i), 1)))
    client.writtenIds shouldBe (1 to 501).map(key)
    client.searches should have size 3

    // a search refused for itself is asked no more than its halves, and fails the write
    val refused = new UpsertDouble(refusal = Some(ElasticError("refused", statusCode = Some(400))))
    Try(write(refused, Seq(doc(bob, 1)))).isFailure shouldBe true
    refused.searches should have size 2
    refused.written shouldBe empty
  }

  it should "keep 0.25.0's _ids where the pipeline does not write the table's" in {
    import UpsertDouble.{pipeline, pipelineOf, Pipeline}
    val documents = doc(bob, 1) +: (1 to 1500).map(i => doc(s"a\\$i", i))
    val raw = bob +: (1 to 1500).map(i => s"a\\$i")
    Seq(
      "the user's own" -> Some(pipelineOf("""{"set":{"field":"v","value":1}}""")),
      "unescaped"      -> Some(pipelineOf("""{"set":{"field":"_id","value":"{{{k}}}"}}""")),
      "the key rewritten before" -> Some(pipeline("k", """{"lowercase":{"field":"k"}}""")),
      "the key rewritten after" -> Some(
        pipelineOf(
          """{"set":{"field":"_id","value":"{{k}}"}}""",
          """{"lowercase":{"field":"k"}}"""
        )
      ),
      "deleted" -> None
    ).foreach { case (which, json) =>
      withClue(s"[$which] ") {
        // a row of the key where the table would put it: not known to be this one
        val client = new UpsertDouble(
          rows = Seq(("t", bobId, doc("""dom\bob""", 0))),
          pipelines = json.map(Pipeline -> _).toMap
        )
        write(client, documents)
        client.writtenIds shouldBe raw
        client.pipelinesRead shouldBe Seq(Pipeline)
        client.searches shouldBe empty
      }
    }
    // one that may not be read is taken for the table's
    val unreadable = new UpsertDouble(pipelineRefusals = List(403))
    write(unreadable, Seq(doc(bob, 1)))
    unreadable.writtenIds shouldBe Seq(bobId)
  }

  it should "read a final pipeline too" in {
    import UpsertDouble.{pipeline, pipelineOf, Pipeline}
    def upsert(last: String): UpsertDouble = {
      val client =
        new UpsertDouble(pipelines = Map(Pipeline -> pipeline("k"), "last" -> pipelineOf(last)))
      write(client, Seq(doc(bob, 1)), form = CompositeKey.Form.Template(Pipeline, Some("last")))
      client.pipelinesRead shouldBe Seq(Pipeline, "last")
      client
    }
    upsert("""{"set":{"field":"v","value":1}}""").writtenIds shouldBe Seq(bobId)
    upsert("""{"uppercase":{"field":"k"}}""").writtenIds shouldBe Seq(bob)
  }

  it should "give a key the table's _id cannot hold (512 bytes) a digest, and find it again" in {
    def key(length: Int): String = "\\" * length
    val digest = "174bc8d74aaf25da4496b47d95a61469c50bd98e"
    // 256 backslashes are 512 bytes once escaped, 257 are 514
    val client = new UpsertDouble()
    Seq(1, 2).foreach { v =>
      write(client, Seq(doc(key(256), v), doc(key(257), v)))
      client.held.map { case (_, id, source) => id -> source } shouldBe
      Seq(key(512) -> doc(key(256), v), digest -> doc(key(257), v))
    }
    // the row 0.25.0 stored under its text stays there
    val earlier = new UpsertDouble(rows = Seq(("t", key(257), doc(key(257), 0))))
    write(earlier, Seq(doc(key(257), 1)))
    earlier.writtenIds shouldBe Seq(key(257))
    // a key too long as it is
    val long = new UpsertDouble()
    write(long, Seq(doc("k" * 513, 1), doc("k" * 512, 2)))
    long.writtenIds shouldBe Seq("8459ccad325dfb9b8316edd4e9cfd345d378dd18", "k" * 512)
  }

  it should "look for a partitioned table's rows in the partition each is written to" in {
    val client = new UpsertDouble(rows = Seq(("t-2024-01-15", bob, doc(bob, 0))))
    write(
      client,
      Seq(doc(bob, 1, "d" -> "2024-01-15"), doc(bob, 2, "d" -> "2024-01-16")),
      partitionedBy = Some("d")
    )
    client.written.map { case (index, id, _) => index -> id } shouldBe Seq(
      "t-2024-01-15" -> bob,
      "t-2024-01-16" -> bobId
    )
    client.searches.map(_._1) shouldBe Seq("t-*")
    mapper
      .readTree(client.searches.head._2)
      .path("query")
      .path("bool")
      .path("filter")
      .get(1)
      .path("terms")
      .path("_index")
      .toString shouldBe """["t-2024-01-15","t-2024-01-16"]"""
  }

  it should "find every row when one search cannot answer them all" in {
    // 1,000 keys, each in 11 partitions: 11,000 rows for the 10,000 a search answers. Two halves
    val days = (10 to 20).map(day => s"2024-01-$day")
    def key(i: Int): String = s"""a\\$i"""
    val rows = for (day <- days; i <- 1 to 1000) yield (s"t-$day", key(i), doc(key(i), 0))
    val client = new UpsertDouble(rows = rows)
    write(
      client,
      (1 to 1000).map(i => doc(key(i), 1, "d" -> days(i % days.size))),
      partitionedBy = Some("d")
    )
    client.writtenIds shouldBe (1 to 1000).map(key)
    client.searches should have size 3
  }

  "A write that is not an upsert into such a table" should "ask nothing" in {
    // an INSERT: 0.25.0's text, which the table's pipeline overrides
    val insert = new UpsertDouble()
    write(insert, Seq(doc(bob, 1), doc("\\" * 257, 2)), action = BulkAction.INDEX)
    insert.writtenIds shouldBe Seq(bob, "\\" * 257)
    // a table no pipeline is attached to, and the public methods, which know no table: the text
    Seq(CompositeKey.Form.ClientOnly, CompositeKey.Form.NullAware).foreach { form =>
      val client = new UpsertDouble()
      write(client, Seq(doc(bob, 1)), form = form)
      client.writtenIds shouldBe Seq(bob)
      client.searches shouldBe empty
    }
    val public = new UpsertDouble()
    implicit val options: BulkOptions = BulkOptions(defaultIndex = "t")
    Await.result(
      public.bulkWithResult[String](
        Source(List(doc(bob, 1))),
        identity,
        idKey = Some(Set("k")),
        update = Some(true)
      ),
      10.seconds
    )
    public.writtenIds shouldBe Seq(bob)
    (insert.searches ++ public.searches) shouldBe empty
    (insert.pipelinesRead ++ public.pipelinesRead) shouldBe empty
  }

  private def create(
    client: UpsertDouble,
    documents: Seq[String],
    keys: Seq[String] = Seq("k"),
    partitionedBy: Option[String] = None,
    form: CompositeKey.Form = template,
    maxBulkSize: Int = 1000,
    refresh: Boolean = true
  ): BulkResult =
    write(client, documents, keys, BulkAction.CREATE, partitionedBy, form, maxBulkSize, refresh)

  /** What a write answers: the rows it created, the ones it failed. */
  private def counts(result: BulkResult): (Int, Int) = (result.successCount, result.failedCount)

  "A row that is only created" should "be left as it is where its _id holds one, and counted" in {
    val client = new UpsertDouble(rows = Seq(("t", "a", doc("a", 0)), ("t", "b", doc("b", 0))))
    val (result, events) = ClientLogCapture.capture(
      // `c` twice: the first one is the row
      create(client, Seq(doc("a", 1), doc("c", 1), doc("b", 1), doc("c", 2)))
    )
    counts(result) shouldBe ((1, 0))
    // not kept: a repeated load holds no document of the rows it leaves
    (result.failedDocuments, result.metrics.failuresByStatus) shouldBe ((Nil, Map.empty))
    client.held shouldBe Seq(
      ("t", "a", doc("a", 0)),
      ("t", "b", doc("b", 0)),
      ("t", "c", doc("c", 1))
    )
    client.actions shouldBe Seq(BulkAction.CREATE)
    client.conflicts shouldBe Seq("a", "b", "c")
    events.map(_.message).filter(_.contains("row(s)")) shouldBe Seq(
      "3 row(s) not inserted into t: a row with the same primary key is already there, left as " +
      "it is (ON CONFLICT DO NOTHING)."
    )
    (client.searches, client.pipelinesRead) shouldBe ((Nil, Nil))

    val (_, none) =
      ClientLogCapture.capture(create(new UpsertDouble(), Seq(doc("a", 1), doc("b", 1))))
    none.map(_.message).filter(_.contains("row(s)")) shouldBe empty
  }

  it should "be left where an earlier version stored its row, and nothing sent for it" in {
    val client = new UpsertDouble(rows = Seq(("t", bob, doc(bob, 0))))
    val documents = Seq(doc(bob, 1), doc("""DOM\eve""", 2), doc("plain", 3))
    counts(create(client, documents)) shouldBe ((2, 0))
    client.writtenIds shouldBe Seq("""DOM\\eve""", "plain")
    client.conflicts shouldBe empty
    client.searches should have size 1
    client.pipelinesRead should have size 1
    // the same rows again: all three found, or refused
    counts(create(client, documents)) shouldBe ((0, 0))
    client.held should have size 3
  }

  it should "be created beside the row of another key that holds its _id, the first one only" in {
    val other = ("t", """q\"t""", doc("""q\"t""", 0))
    val digest = "8feadf5918e43e47253882ea81601f6bbf39b034"
    // both rows in one request, then the second in the next one, whose search misses the first
    Seq(1000, 1).foreach { size =>
      val client = new UpsertDouble(rows = Seq(other))
      val documents = Seq(doc("""q"t""", 1), doc("""q"t""", 2))
      counts(create(client, documents, maxBulkSize = size)) shouldBe ((1, 0))
      client.held shouldBe Seq(other, ("t", digest, doc("""q"t""", 1)))
      // the pipeline would put its own `_id` over a create's
      client.actions shouldBe Seq(BulkAction.CREATE_AT)
      client.conflicts shouldBe Seq(digest)
      counts(create(client, Seq(doc("""q"t""", 3)))) shouldBe ((0, 0))
      client.held should have size 2
    }
  }

  it should "be the next one of its key where the first one is refused" in {
    // the first key is over 512 bytes: its rows go under its digest
    Seq("k" * 513, "short").foreach { key =>
      withClue(s"[${key.length} characters] ") {
        val client = new UpsertDouble(refuses = _.contains("abc"))
        val refused = doc(key, 0, "v" -> "abc")
        counts(create(client, Seq(refused, doc(key, 2), doc(key, 3)))) shouldBe ((1, 1))
        client.held.map(_._3) shouldBe Seq(doc(key, 2))
      }
    }
  }

  it should "be left where another write stored it after it was looked for" in {
    Seq("k" * 513, "short").foreach { key =>
      withClue(s"[${key.length} characters] ") {
        val client = new UpsertDouble()
        // no search finds a row before a refresh
        counts(create(client, Seq(doc(key, 1)), refresh = false)) shouldBe ((1, 0))
        client.held shouldBe empty
        counts(create(client, Seq(doc(key, 2)))) shouldBe ((0, 0))
        client.held.map(_._3) shouldBe Seq(doc(key, 1))
      }
    }
  }

  it should "be looked for in the partition it is written to" in {
    val client = new UpsertDouble(rows = Seq(("t-2024-01-15", bob, doc(bob, 0))))
    counts(
      create(
        client,
        Seq(doc(bob, 1, "d" -> "2024-01-15"), doc(bob, 2, "d" -> "2024-01-16")),
        partitionedBy = Some("d")
      )
    ) shouldBe ((1, 0))
    client.written.map { case (index, id, _) => index -> id } shouldBe Seq("t-2024-01-16" -> bobId)
  }

  it should "be created under the _id an INSERT sends where its row cannot be looked for" in {
    // a pipeline that is not the table's, a table that may not be read: an INSERT's text
    val own = new UpsertDouble(
      pipelines =
        Map(UpsertDouble.Pipeline -> UpsertDouble.pipelineOf("""{"set":{"field":"v","value":1}}"""))
    )
    val unreadable =
      new UpsertDouble(refusal = Some(ElasticError("security_exception", statusCode = Some(403))))
    Seq(own, unreadable).foreach { client =>
      counts(create(client, Seq(doc(bob, 1), doc(bob, 2)))) shouldBe ((1, 0))
      client.held shouldBe Seq(("t", bob, doc(bob, 1)))
      client.actions shouldBe Seq(BulkAction.CREATE)
    }
    // no pipeline writes the `_id`
    Seq(CompositeKey.Form.ClientOnly, CompositeKey.Form.NullAware).foreach { form =>
      val client = new UpsertDouble(rows = Seq(("t", bob, doc(bob, 0))))
      counts(create(client, Seq(doc(bob, 1), doc("b", 1)), form = form)) shouldBe ((1, 0))
      client.writtenIds shouldBe Seq("b")
      client.searches shouldBe empty
    }
  }

  // ------------------------------------------------------------------------- through a statement

  private def insertInto(client: UpsertDouble, sql: String): Either[ElasticError, Long] =
    Await.result(client.insertByQuery("t", sql), 30.seconds) match {
      case ElasticSuccess(r)     => Right(r.inserted)
      case ElasticFailure(error) => Left(error)
    }

  "INSERT ... ON CONFLICT DO UPDATE" should "write the _id its table's pipeline writes" in {
    val sql = """INSERT INTO t (k, v) VALUES ('DOM\\bob', 1) ON CONFLICT DO UPDATE"""
    val piped = new UpsertDouble()
    insertInto(piped, sql) shouldBe Right(1L)
    piped.writtenIds shouldBe Seq(bobId)
    // `default_pipeline` detached: the client's own, as every INSERT into it stored
    Seq(None, Some("_none")).foreach { pipeline =>
      val detached = new UpsertDouble(UpsertDouble.document(Seq("k"), pipeline))
      insertInto(detached, sql) shouldBe Right(1L)
      detached.writtenIds shouldBe Seq(bob)
      detached.searches shouldBe empty
    }
  }

  "ON CONFLICT DO NOTHING" should "create the new rows of INSERT and COPY INTO only" in {
    val file = java.io.File.createTempFile("do_nothing", ".jsonl")
    file.deleteOnExit()
    java.nio.file.Files.write(
      file.toPath,
      Seq(doc("a", 1), doc("b", 1), doc("b", 2)).mkString("", "\n", "\n").getBytes("UTF-8")
    )
    val values = "INSERT INTO t (k, v) VALUES ('a', 1), ('b', 1), ('b', 2)"
    val copy = s"COPY INTO t FROM '${file.getAbsolutePath}'"
    def run(client: UpsertDouble, sql: String): DmlResult =
      Await.result(client.run(sql), 30.seconds) match {
        case ElasticSuccess(result: DmlResult) => result
        case other                             => fail(s"[$sql] $other")
      }
    for {
      statement <- Seq(values, copy)
      clause    <- Seq(" ON CONFLICT DO NOTHING", " ON CONFLICT (k) DO NOTHING")
    } withClue(s"[$statement$clause] ") {
      val client = new UpsertDouble(rows = Seq(("t", "a", doc("a", 0))))
      run(client, statement + clause) shouldBe DmlResult(inserted = 1L)
      client.held.map(_._3) shouldBe Seq(doc("a", 0), doc("b", 1))
      run(client, statement + clause) shouldBe DmlResult()
      client.held.map(_._3) shouldBe Seq(doc("a", 0), doc("b", 1))
    }
    // the other clauses, and a table without a PRIMARY KEY, which holds no row to conflict with
    Seq(values, copy).foreach { statement =>
      withClue(s"[$statement] ") {
        def actions(clause: String, key: Seq[String] = Seq("k")): Seq[BulkAction.BulkAction] = {
          val client = new UpsertDouble(UpsertDouble.document(key))
          run(client, statement + clause)
          client.actions.distinct
        }
        actions("") shouldBe Seq(BulkAction.INDEX)
        actions(" ON CONFLICT DO UPDATE") shouldBe Seq(BulkAction.UPDATE)
        actions("", Nil) shouldBe Seq(BulkAction.INDEX)
        actions(" ON CONFLICT DO NOTHING", Nil) shouldBe Seq(BulkAction.INDEX)
      }
    }
  }

  it should "take a key the table fills, and refuse by name one that nobody gives" in {
    // a DEFAULT: the table's pipeline writes it
    val client = new UpsertDouble(
      UpsertDouble
        .document(Seq("k"))
        .replace(
          """"_meta":{""",
          """"_meta":{"columns":{"k":{"data_type":"KEYWORD","default_value":"d"}},"""
        )
    )
    insertInto(client, "INSERT INTO t (v) VALUES (1) ON CONFLICT (k) DO NOTHING") shouldBe Right(1L)
    client.actions shouldBe Seq(BulkAction.CREATE)
    client.writtenIds shouldBe Seq("")
    Seq(
      (Seq("k"), "(v) VALUES (1) ON CONFLICT (k) DO NOTHING", "k"),
      (Seq("k", "c"), "(k, v) VALUES ('1', 2), ('1', 3) ON CONFLICT (k, c) DO NOTHING", "c")
    ).foreach { case (key, statement, missing) =>
      withClue(s"[$statement] ") {
        val table = new UpsertDouble(UpsertDouble.document(key))
        Await.result(table.run(s"INSERT INTO t $statement"), 30.seconds) match {
          case ElasticFailure(error) =>
            error.statusCode shouldBe Some(400)
            error.message should include(
              s"primary key column(s) [$missing], which the INSERT does not"
            )
          case other => fail(s"$other")
        }
        table.written shouldBe empty
      }
    }
  }

  // Elasticsearch 6 loses the pipeline of the table for an update sent through an alias
  "A row written through an alias" should "name the index behind it on Elasticsearch 6, where its pipeline would be lost" in {
    val nothing = " ON CONFLICT DO NOTHING"
    val update = " ON CONFLICT DO UPDATE"
    val key = UpsertDouble.pipeline("k")
    val filled = UpsertDouble.pipeline(
      "k",
      """{"set":{"field":"v","value":3,"ignore_failure":true,"if":"ctx.v == null"}}"""
    )
    def sentTo(
      major: Option[String],
      clause: String,
      pipeline: String = filled,
      alias: String = "{}",
      partitionBy: String = ""
    ): Seq[String] = {
      val document = UpsertDouble
        .document(Seq("k"))
        .replace(""""aliases":{}""", s""""aliases":{"a":$alias}""")
        .replace(""""_meta":{""", s""""_meta":{$partitionBy""")
      val client =
        new UpsertDouble(document, pipelines = Map(UpsertDouble.Pipeline -> pipeline)) {
          override private[client] def executeVersion(): ElasticResult[String] =
            major.fold[ElasticResult[String]](UpsertDouble.refused(403))(v =>
              ElasticResult.success(v)
            )
          override private[client] def buildElasticMajor: Option[Int] = Some(6)
        }
      Await.result(
        client.run(s"INSERT INTO a (k, d, v) VALUES ('1', '2025-12-10', 1)$clause"),
        30.seconds
      ) match {
        case ElasticSuccess(_)     => client.written.map(_._1)
        case ElasticFailure(error) => fail(s"[$major, $clause] ${error.message}")
      }
    }
    val six = Some("6.8.23")
    sentTo(six, nothing) shouldBe Seq("t")
    sentTo(six, update) shouldBe Seq("t")
    // whoever may not read the version: the one the client is built for
    sentTo(None, update) shouldBe Seq("t")
    // a pipeline that writes the `_id` alone: an update carries it, and loses nothing
    sentTo(six, update, key) shouldBe Seq("a")
    sentTo(six, nothing, key) shouldBe Seq("t")
    // a processor the table does not declare is its pipeline's too
    val added = UpsertDouble.pipeline("k", """{"lowercase":{"field":"c"}}""")
    sentTo(six, update, added) shouldBe Seq("t")
    // an alias that routes its writes, or takes none
    sentTo(six, update, alias = """{"index_routing":"1","search_routing":"1"}""") shouldBe Seq("a")
    sentTo(six, update, alias = """{"is_write_index":false}""") shouldBe Seq("a")
    // the index behind the alias of a partitioned table is one of its partitions
    val byDay = """"partition_by":{"column":"d","granularity":"d"},"""
    Seq(nothing, update).foreach { clause =>
      withClue(s"[$clause] ") {
        sentTo(six, clause, partitionBy = byDay) shouldBe Seq("a-2025-12-10")
      }
    }
    sentTo(Some("7.17.29"), update) shouldBe Seq("a")
    sentTo(six, "") shouldBe Seq("a")
  }

  "ON CONFLICT (columns)" should "name the PRIMARY KEY, in any order, or be refused" in {
    def answer(key: Seq[String], statement: String): (Either[(Option[Int], String), Long], Int) = {
      val client = new UpsertDouble(UpsertDouble.document(key))
      val result = Await.result(client.run(statement), 30.seconds) match {
        case ElasticSuccess(r: DmlResult) => Right(r.inserted)
        case ElasticSuccess(other)        => fail(s"[$statement] $other")
        case ElasticFailure(error)        => Left((error.statusCode, error.message))
      }
      (result, client.written.size)
    }
    val file = java.io.File.createTempFile("conflict_columns", ".jsonl")
    file.deleteOnExit()
    java.nio.file.Files.write(file.toPath, doc("a", 1, "c" -> "x").getBytes("UTF-8"))
    val values = "INSERT INTO t (k, c, v) VALUES ('a', 'x', 1)"
    val copy = s"COPY INTO t FROM '${file.getAbsolutePath}'"
    // refused before the file is opened
    val noFile = s"COPY INTO t FROM '${file.getAbsolutePath}.none'"
    def others(columns: String, key: String) =
      s"Conflict target columns [$columns] must match primary key [$key]: name these columns, or " +
      "leave the columns out."
    val keyless =
      "ON CONFLICT needs the PRIMARY KEY of t, which has none: leave the clause out to " +
      "insert every row, or create the table with a PRIMARY KEY."
    Seq("DO NOTHING", "DO UPDATE").foreach { action =>
      withClue(s"[$action] ") {
        Seq(values, copy).foreach { statement =>
          Seq("(k, c) ", "(c, k) ", "").foreach { columns =>
            answer(Seq("k", "c"), s"$statement ON CONFLICT $columns$action") shouldBe (
              (
                Right(1L),
                1
              )
            )
          }
        }
        Seq(values, noFile).foreach { statement =>
          // a part of the key, another column, both
          Seq("k" -> Seq("k", "c"), "v" -> Seq("k"), "k,v" -> Seq("k")).foreach {
            case (columns, key) =>
              answer(key, s"$statement ON CONFLICT ($columns) $action") shouldBe (
                (
                  Left((Some(400), others(columns, key.mkString(",")))),
                  0
                )
              )
          }
          answer(Nil, s"$statement ON CONFLICT (k) $action") shouldBe (
            (
              Left((Some(400), keyless)),
              0
            )
          )
        }
      }
    }
    // without a key: an upsert has no row to update, DO NOTHING takes every row
    Seq(values, noFile).foreach { statement =>
      answer(Nil, s"$statement ON CONFLICT DO UPDATE") shouldBe ((Left((Some(400), keyless)), 0))
    }
    Seq(values, copy).foreach { statement =>
      answer(Nil, s"$statement ON CONFLICT DO NOTHING") shouldBe ((Right(1L), 1))
    }
  }

  "A NULL key" should "be refused by INSERT ... VALUES before any row is written" in {
    val client = new UpsertDouble(UpsertDouble.document(Seq("k", "c")))
    Seq("", " ON CONFLICT DO UPDATE", " ON CONFLICT DO NOTHING").foreach { conflict =>
      insertInto(
        client,
        s"INSERT INTO t (k, c, v) VALUES ('0', '0', 0), ('1', NULL, 1)$conflict"
      ).left.map(e => (e.statusCode, e.message)) shouldBe Left(
        (
          Some(400),
          "INSERT INTO t ... VALUES gives no value for its primary key column 'c': a document key " +
          "cannot be NULL, so nothing was written. Give the column a value."
        )
      )
    }
    client.written shouldBe empty
    // the counterfactual: a NULL in a column that is no key
    insertInto(client, "INSERT INTO t (k, c, v) VALUES ('1', '1', NULL)") shouldBe Right(1L)
    client.writtenIds shouldBe Seq("1||1")
  }

  it should "be refused by any other write, naming the column" in {
    Seq(BulkAction.UPDATE, BulkAction.CREATE, BulkAction.INDEX).foreach { action =>
      val client = new UpsertDouble()
      Try(write(client, Seq("""{"k":null,"v":1}"""), action = action)) match {
        case Failure(e: ElasticError) =>
          e.statusCode shouldBe Some(400)
          e.message shouldBe "A row written to t has no value for its primary key column 'k': a " +
          "document key cannot be NULL."
        case other => fail(s"expected a refusal, got $other")
      }
      client.written shouldBe empty
    }
  }
}
