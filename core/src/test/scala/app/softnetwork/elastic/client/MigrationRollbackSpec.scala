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
import app.softnetwork.elastic.client.IndexCluster._
import app.softnetwork.elastic.client.MigrationStep._
import app.softnetwork.elastic.client.RollbackOutcome._
import app.softnetwork.elastic.client.result._
import app.softnetwork.elastic.sql.parser.Parser
import app.softnetwork.elastic.sql.query.CreateTable
import app.softnetwork.elastic.sql.schema.Table
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.{ArrayNode, ObjectNode}
import org.mockito.Mockito
import org.scalatest.BeforeAndAfterAll
import org.scalatest.concurrent.ScalaFutures
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers
import org.slf4j.Logger

import scala.concurrent.duration._
import scala.io.Source
import scala.jdk.CollectionConverters._

/** A failed reindex migration never loses the index, Docker-free, on [[IndexCluster]].
  *
  *   - every cell: two callers (`updateMapping`, ALTER TABLE through `run`) × the step that fails
  *     (and how it fails) × the rollback step that fails too, each asserting I1-I5:
  *     - I1: every document exists in at least one index, also once every queued deletion landed;
  *     - I2: an original never deleted is untouched, and a temporary index left is named;
  *     - I3: a restore gives back the original definition (aliases and their filter included) and
  *       every document, and no temporary index; a failed deletion of the temporary index answers
  *       success with the migrated index;
  *     - I4: the temporary index holding the only copy is never deleted, and named; after a failed
  *       deletion of one copy, the other is never deleted; no alias names a temporary index, after
  *       any request (TF-4 D4: it is created without alias, the index re-created with them);
  *     - I5: one state sentence, and the status that goes with it;
  *   - the controls: main's rollback, on the same cluster, loses the documents or the index;
  *   - the census: a successful migration sends the requests main sent, in the same order, but for
  *     what TF-4 changes (D3's probe, D4's aliases);
  *   - TF-4 D11: a migration that would lose documents through `_source` is refused before its
  *     first step;
  *   - the messages and the mapping a restore creates.
  */
class MigrationRollbackSpec
    extends AnyFlatSpec
    with Matchers
    with ScalaFutures
    with BeforeAndAfterAll {

  implicit private val system: ActorSystem = ActorSystem("migration-rollback")
  override implicit val patienceConfig: PatienceConfig =
    PatienceConfig(timeout = scaled(10.seconds))

  override def afterAll(): Unit = {
    system.terminate()
    super.afterAll()
  }

  // ----------------------------------------------------------------------------------------------
  // fixtures
  // ----------------------------------------------------------------------------------------------

  private val live = "t_ddl_default_pipeline"

  private val filter = """{"term":{"k":{"value":"a"}}}"""

  /** A plain alias and a filtered one, the filter as Elasticsearch hands it back. */
  private val aliases = Seq("t_a" -> "{}", "t_f" -> s"""{"filter":$filter}""")

  private val docs: Seq[(String, String)] =
    (1 to 3).map(i => i.toString -> s"""{"id":"$i","k":"a","d":"2024-01-0$i"}""")

  /** A document the new mapping (`d` as `yyyy-MM-dd`) refuses: the copy to the temporary index
    * fails on it, after the documents before it.
    */
  private val badDoc = "9" -> """{"id":"9","k":"b","d":"2024-01-09T10:00:00Z"}"""

  private val origMapping =
    """{"properties":{"d":{"type":"date"},"id":{"type":"keyword"},"k":{"type":"keyword"}}}"""
  private val newMapping =
    """{"properties":{"d":{"type":"date","format":"yyyy-MM-dd"},"id":{"type":"keyword"},"k":{"type":"keyword"}}}"""
  private val origSettings =
    """{"number_of_shards":"1","number_of_replicas":"0","refresh_interval":"2s","analysis":{"analyzer":{"a":{"type":"custom","tokenizer":"standard"}}}}"""

  private lazy val table: Table =
    Parser("CREATE TABLE t (id KEYWORD, k KEYWORD, d TIMESTAMP, PRIMARY KEY (id))") match {
      case Right(ct: CreateTable) => ct.schema.setDefaultPipelineName(live)
      case other                  => fail(s"$other")
    }

  private val alter = "ALTER TABLE t ALTER COLUMN d SET OPTIONS (format = 'yyyy-MM-dd')"

  sealed trait Caller
  case object ByUpdateMapping extends Caller { override def toString = "updateMapping" }
  case object ByAlter extends Caller { override def toString = "ALTER TABLE" }
  private val callers = Seq(ByUpdateMapping, ByAlter)

  private def clusterFor(caller: Caller, logger: Logger, withBadDoc: Boolean): IndexCluster = {
    val all = if (withBadDoc) docs :+ badDoc else docs
    caller match {
      case ByUpdateMapping =>
        val c = new IndexCluster(log = logger)
        c.stage("t", origMapping, origSettings, aliases, all)
        c
      case ByAlter =>
        val c = new IndexCluster(Map(live -> table.defaultPipeline.json), logger)
        c.stage(
          "t",
          mapper.writeValueAsString(table.indexMappings),
          mapper.writeValueAsString(table.indexSettings.path("index")),
          aliases,
          all
        )
        c
    }
  }

  private def migrate(caller: Caller, c: IndexCluster): ElasticResult[_] = caller match {
    case ByUpdateMapping => c.updateMapping("t", newMapping)
    case ByAlter         => c.run(alter).futureValue
  }

  /** What an index holds, for comparisons. */
  final case class Snap(
    uuid: String,
    properties: JsonNode,
    settings: JsonNode,
    aliases: Map[String, JsonNode],
    docs: Map[String, JsonNode]
  )

  private def withoutGenerated(settings: ObjectNode): JsonNode = {
    val copy = settings.deepCopy()
    refusedKeys.foreach(k => copy.remove(k))
    copy
  }

  private def snap(c: IndexCluster, index: String): Option[Snap] =
    c.indices.get(index).map { idx =>
      Snap(
        idx.uuid,
        idx.mapping.path("properties"),
        withoutGenerated(idx.settings),
        idx.aliases.toMap.map { case (k, v) => k -> (v: JsonNode) },
        idx.docs.toMap.map { case (k, v) => k -> (v: JsonNode) }
      )
    }

  private def tmpOf(c: IndexCluster): Option[String] = c.indices.keys.find(_.contains("~tmp~"))

  /** The log lines a mock logger received, by level. */
  private def lines(logger: Logger, level: String): Seq[String] =
    Mockito
      .mockingDetails(logger)
      .getInvocations
      .asScala
      .toSeq
      .filter(_.getMethod.getName == level)
      .flatMap(_.getArguments.headOption.collect { case s: String => s })

  // ----------------------------------------------------------------------------------------------
  // the cells
  // ----------------------------------------------------------------------------------------------

  private val steps =
    Seq(
      CreateTemp,
      CopyToTemp,
      DeleteOriginal,
      RecreateOriginal,
      CopyBack,
      OpenOriginal,
      DeleteTemp
    )

  private type Rule = PartialFunction[(String, String, Int), Fault]

  /** How the forward fails.
    *
    * @param tempExists
    *   the temporary index exists once the forward stopped
    * @param origPresent
    *   the original index is still there when the rollback looks (a refused deletion, or one that
    *   lands after the probe)
    * @param indexLeft
    *   the forward left an index named `t` that the restore must delete first
    */
  final case class FailAt(
    label: String,
    step: MigrationStep,
    fault: Rule = PartialFunction.empty,
    badDoc: Boolean = false,
    partial: Option[(String, Int)] = None,
    tempExists: Boolean = true,
    origPresent: Boolean = false,
    indexLeft: Boolean = false
  ) {
    def reached(s: MigrationStep): Boolean = steps.indexOf(step) >= steps.indexOf(s)
  }

  private val failAts = Seq(
    FailAt(
      "CreateTemp, refused",
      CreateTemp,
      { case ("create", "tmp", 1) => Refuse },
      tempExists = false
    ),
    FailAt(
      "CreateTemp, created but unacknowledged",
      CreateTemp,
      { case ("create", "tmp", 1) => Unacknowledged }
    ),
    FailAt("CopyToTemp, not refreshed", CopyToTemp, { case ("refresh", "t", 1) => Refuse }),
    FailAt(
      "CopyToTemp, a shard not refreshed",
      CopyToTemp,
      { case ("refresh", "t", 1) => Unacknowledged }
    ),
    FailAt("CopyToTemp, a document refused", CopyToTemp, badDoc = true),
    FailAt("CopyToTemp, an error", CopyToTemp, { case ("copy", "t>tmp", 1) => ErrorAfterEffect }),
    FailAt("CopyToTemp, thrown", CopyToTemp, { case ("copy", "t>tmp", 1) => Throws }),
    FailAt(
      "DeleteOriginal, refused",
      DeleteOriginal,
      { case ("delete", "t", 1) => Refuse },
      origPresent = true
    ),
    FailAt(
      "DeleteOriginal, took effect",
      DeleteOriginal,
      { case ("delete", "t", 1) => ErrorAfterEffect }
    ),
    FailAt(
      "DeleteOriginal, lands after the probe",
      DeleteOriginal,
      { case ("delete", "t", 1) => Late },
      origPresent = true
    ),
    FailAt("RecreateOriginal, refused", RecreateOriginal, { case ("create", "t", 1) => Refuse }),
    FailAt(
      "RecreateOriginal, created but unacknowledged",
      RecreateOriginal,
      { case ("create", "t", 1) => Unacknowledged },
      indexLeft = true
    ),
    FailAt("RecreateOriginal, thrown", RecreateOriginal, { case ("create", "t", 1) => Throws }),
    FailAt("CopyBack, partial", CopyBack, partial = Some(("tmp>t", 1)), indexLeft = true),
    FailAt(
      "OpenOriginal, refused",
      OpenOriginal,
      { case ("open", "t", 1) => Refuse },
      indexLeft = true
    ),
    FailAt("DeleteTemp, refused", DeleteTemp, { case ("delete", "tmp", 1) => Refuse }),
    FailAt("DeleteTemp, lands after the answer", DeleteTemp, { case ("delete", "tmp", 1) => Late })
  )

  /** A rollback request that fails too. Its number is counted after the forward's. */
  final case class RollbackFault(label: String, rule: (FailAt, IndexCluster) => Rule)

  private def forwardCount(f: FailAt, op: String): Int = op match {
    case "delete" => if (f.reached(DeleteOriginal)) 1 else 0
    case "create" => if (f.reached(RecreateOriginal)) 1 else 0
    case "copy"   => if (f.reached(CopyBack)) 1 else 0
    case "open"   => if (f.reached(OpenOriginal)) 1 else 0
    case _        => 0
  }

  private val noFault = RollbackFault("none", (_, _) => PartialFunction.empty)
  private val deleteIndexFault = RollbackFault(
    "delete index",
    (f, _) => { case ("delete", "t", n) if n == forwardCount(f, "delete") + 1 => Refuse }
  )
  private val createFault = RollbackFault(
    "create",
    (f, _) => { case ("create", "t", n) if n == forwardCount(f, "create") + 1 => Refuse }
  )
  private val copyBackFault = RollbackFault(
    "copy back",
    (f, _) => { case ("copy", "tmp>t", n) if n == forwardCount(f, "copy") + 1 => Refuse }
  )

  /** A transport failure as a client reports it: a text that names no step (TF-4 F3). */
  private def transportFailure(operation: String): Fault =
    Fails(ElasticError("Connection reset by peer", statusCode = None, operation = Some(operation)))

  // the restore's open fails in transport: on ALTER TABLE, the open updateSettings sends after a
  // successful update, so the index may be left closed
  private val openFault = RollbackFault(
    "open",
    (f, _) => {
      case ("open", "t", n) if n == forwardCount(f, "open") + 1 => transportFailure("openIndex")
    }
  )
  // the second alias: the first one is already back on the index
  private val addAliasFault =
    RollbackFault("add alias", (_, _) => { case ("addAlias", "t", 2) => Refuse })
  private val deleteTempFault =
    RollbackFault("delete temp", (_, _) => { case ("delete", "tmp", 1) => Refuse })
  private val probeFault = RollbackFault(
    "probe",
    (_, c) => { case ("exists", "t", _) if c.count("delete", "t") >= 1 => Refuse }
  )
  // the original's pipelines attached back after the copy back (close, put, open): the put fails,
  // the index stays closed
  private val reattachFault = RollbackFault(
    "attach the pipelines back",
    (_, _) => { case ("updateSettings", "t", 1) => Refuse }
  )
  // the close of that attach-back (the forward closes nothing): in transport it may have closed
  // the index and nothing re-opens it; refused with a status, it closed nothing (TF-4 D8)
  private val closeTransportFault = RollbackFault(
    "close in transport",
    (_, _) => { case ("close", "t", 1) => transportFailure("closeIndex") }
  )
  private val closeRefusedFault = RollbackFault(
    "close refused",
    (_, _) => { case ("close", "t", 1) =>
      Fails(
        ElasticError(
          "action [indices:admin/close] is unauthorized for user [u]",
          statusCode = Some(403),
          operation = Some("closeIndex")
        )
      )
    }
  )

  private def faultsFor(f: FailAt, caller: Caller): Seq[RollbackFault] = {
    // only the ALTER TABLE original carries a pipeline (since TF-4 D4 no temporary index carries
    // an alias: v0.25.0's "remove alias" fault has no request left to fail)
    val reattach =
      if (caller == ByAlter) Seq(reattachFault, closeTransportFault, closeRefusedFault) else Nil
    f.step match {
      case CreateTemp if !f.tempExists     => Seq(noFault)
      case CreateTemp | CopyToTemp         => Seq(noFault, deleteTempFault)
      case DeleteOriginal if f.origPresent => Seq(noFault, probeFault)
      case DeleteTemp                      => Seq(noFault)
      case _ =>
        Seq(noFault) ++
          (if (f.step == DeleteOriginal) Seq(probeFault) else Nil) ++
          (if (f.indexLeft) Seq(deleteIndexFault) else Nil) ++
          Seq(createFault, copyBackFault, openFault) ++ reattach ++
          Seq(addAliasFault, deleteTempFault)
    }
  }

  private def expectedState(f: FailAt, r: RollbackFault): String = f.step match {
    case DeleteTemp => "success"
    case CreateTemp | CopyToTemp =>
      if (r == deleteTempFault) "unchanged, temp kept" else "unchanged"
    case DeleteOriginal if f.origPresent =>
      if (r == probeFault) "kept" else "unchanged, temp kept"
    case _ =>
      r match {
        case `noFault`         => "restored"
        case `deleteTempFault` => "restored, temp kept"
        case _                 => "kept"
      }
  }

  private def stateOf(message: String): String =
    if (message.contains("Index 't' is unchanged"))
      if (message.contains("was kept")) "unchanged, temp kept" else "unchanged"
    else if (message.contains("Index 't' was restored with its documents"))
      if (message.contains("was kept")) "restored, temp kept" else "restored"
    else if (message.contains("Index 't' could not be restored")) "kept"
    else if (message.contains("Index 't' was left as it is")) "no temporary copy"
    else s"none in [$message]"

  private def runCell(caller: Caller, f: FailAt, r: RollbackFault): Unit = {
    val logger = Mockito.mock(classOf[Logger])
    val c = clusterFor(caller, logger, f.badDoc)
    val origin = snap(c, "t").get
    val forward = f.fault
    val rollback = r.rule(f, c)
    c.fault = forward orElse rollback
    f.partial.foreach(c.partialCopies += _)
    // TF-4 D4: the temporary indices holding an alias, before each request
    val tmpAliased = scala.collection.mutable.Set[String]()
    def aliasedTemps(): Unit =
      c.indices.foreach { case (name, idx) =>
        if (name.contains("tmp") && idx.aliases.nonEmpty) tmpAliased += name
      }
    c.hook = { case _ => aliasedTemps() }

    val result = migrate(caller, c)
    val messageNow = result.error.map(_.message).getOrElse("")
    // a queued deletion lands
    c.landAll()
    aliasedTemps()

    val t = snap(c, "t")
    val tmp = tmpOf(c)
    val all = c.indices.values.flatMap(_.docs.keySet).toSet
    val cluePrefix =
      s"[$caller · ${f.label} · rollback fault: ${r.label}] result=$result calls=${c.calls.mkString(" | ")} "

    withClue(cluePrefix) {
      // the failure is the cell's, not one the cluster raised by itself
      c.unplanned shouldBe empty

      // I1
      origin.docs.keySet.subsetOf(all) shouldBe true

      if (f.step == DeleteTemp) {
        // I3 (DeleteTemp): success, the index holds every document under the new definition
        result.isSuccess shouldBe true
        t.map(_.docs.keySet) shouldBe Some(origin.docs.keySet)
        t.get.properties.path("d").path("format").asText() shouldBe "yyyy-MM-dd"
        val warnings = lines(logger, "warn")
        warnings.exists(w =>
          w.contains("could not be deleted") && w.contains("t~tmp~")
        ) shouldBe true
        // TF-4 D4 (A8b): the migrated index carries its aliases, bodies included
        t.get.aliases shouldBe origin.aliases
      } else {
        result.isFailure shouldBe true
        val error = result.error.get
        val state = stateOf(error.message)
        state shouldBe expectedState(f, r)

        // I5: one state sentence, and its status
        error.message.split("Index 't' ", -1).length - 1 shouldBe 1
        error.message should not include "Rollback failed"
        state match {
          case "kept" | "no temporary copy" => error.statusCode shouldBe Some(500)
          case _                            => error.statusCode should not be Some(500)
        }
        if (caller == ByAlter) error.operation shouldBe Some("schema")

        // I2: an original never deleted is untouched
        t.filter(_.uuid == origin.uuid).foreach(_ shouldBe origin)
        if (!f.reached(DeleteOriginal)) t shouldBe Some(origin)

        // I3: a restore gives back the original definition and every document
        if (state.startsWith("restored")) {
          val restored = t.getOrElse(fail("no index after a restore"))
          restored.properties shouldBe origin.properties
          restored.settings shouldBe origin.settings
          restored.aliases shouldBe origin.aliases
          restored.docs shouldBe origin.docs
          if (state == "restored") tmp shouldBe None
        }

        // I4 (a): a temporary index left is named
        tmp.foreach(name => messageNow should include(s"'$name'"))
        if (state == "kept") tmp should not be empty

        // a failed attach-back of the pipelines: the index holds the documents, and the temporary
        // index kept beside it holds no alias; an ALTER TABLE restore attaches them back through
        // updateSettings (close, put, open), so its refused open fails the attach-back too
        val attachBackFaults = Seq(reattachFault, closeTransportFault, closeRefusedFault)
        if (attachBackFaults.contains(r) || (r == openFault && caller == ByAlter)) {
          // TF-4 F3, D-TF-71: the index's state said once, per arm -- D8's re-open after the
          // refused update; "may be left closed" where nothing re-opened an index that may be
          // closed (the open after the successful update, the close, both in transport); nothing
          // after a close refused with a status, which closed nothing
          val (failed, said) = r match {
            case `reattachFault` =>
              ("failed: updateSettings refused on t; index 't' was re-opened", 1)
            case `closeRefusedFault` =>
              ("failed: action [indices:admin/close] is unauthorized for user [u]", 0)
            case _ => ("failed, the index may be left closed: Connection reset by peer", 1)
          }
          messageNow should include(
            s"re-attaching the original pipelines to index 't' (close, update the settings, open) $failed"
          )
          Seq("may be left closed", "was re-opened", "re-opening index")
            .map(s => messageNow.split(java.util.regex.Pattern.quote(s), -1).length - 1)
            .sum shouldBe said
          t.map(_.docs) shouldBe Some(origin.docs)
          tmp.flatMap(c.indices.get).map(_.aliases.isEmpty) shouldBe Some(true)
        }
      }

      // I4 (b): after a failed deletion of one copy, the other is never deleted
      c.failed.filter(_._2.startsWith("delete:")).foreach { case (position, opRole, _) =>
        val later = c.calls.zipWithIndex.drop(position + 1)
        if (opRole == "delete:tmp") later.map(_._1) should not contain "delete(t)"
        else
          later.find(_._1 == "delete(t~tmp~X)").foreach { case (_, at) =>
            // only once the documents are back in a re-created index
            val copiedBack = c.calls.zipWithIndex.slice(position + 1, at).exists { case (call, i) =>
              call.startsWith("copy(t~tmp~X, t,") && !c.failed.exists(_._1 == i)
            }
            copiedBack shouldBe true
          }
      }

      // I4 (c), TF-4 D4: no alias names a temporary index, after any request; none is removed
      tmpAliased shouldBe empty
      c.calls.exists(_.startsWith("removeAlias(")) shouldBe false

      // the log lines asserted elsewhere, each ONCE per failed migration
      if (f.step != DeleteTemp) {
        val errors = lines(logger, "error")
        val infos = lines(logger, "info")
        errors.count(_.startsWith("❌ Migration failed for")) shouldBe 1
        infos.count(_.startsWith("Attempting rollback for")) shouldBe 1
        val clean = Set("unchanged", "restored").contains(expectedState(f, r))
        infos.count(_.startsWith("✅ Rollback completed successfully for")) shouldBe (if (clean) 1
                                                                                     else 0)
        infos.count(_.startsWith("✅ Rollback index completed for")) shouldBe (if (clean) 1 else 0)
        errors.count(_.startsWith("❌ Rollback failed for")) shouldBe (if (clean) 0 else 1)
      }
    }
  }

  behavior of "a failed reindex migration"

  for {
    caller <- callers
    f      <- failAts
    r      <- faultsFor(f, caller)
  } it should s"keep every document [$caller · ${f.label} · rollback fault: ${r.label}]" in {
    runCell(caller, f, r)
  }

  it should "keep an index re-created behind a stale schema cache untouched" in {
    // the table is read once (cached), then re-created elsewhere with the same definition: a
    // failure copying to the temporary index leaves the LIVE index as it is
    val logger = Mockito.mock(classOf[Logger])
    val c = clusterFor(ByAlter, logger, withBadDoc = true)
    c.loadSchema("t").isSuccess shouldBe true
    val recreated = snap(c, "t").get
    val idx = c.indices("t")
    c.indices("t") = new c.Idx("uuid-external", idx.mapping, idx.settings, idx.aliases, idx.docs)
    val result = c.run(alter).futureValue
    withClue(s"$result ") {
      c.unplanned shouldBe empty
      stateOf(result.error.get.message) shouldBe "unchanged"
      c.indices("t").uuid shouldBe "uuid-external"
      snap(c, "t").get.copy(uuid = recreated.uuid) shouldBe recreated
      tmpOf(c) shouldBe None
    }
  }

  it should "touch nothing when the temporary index is gone at the restore" in {
    val logger = Mockito.mock(classOf[Logger])
    val c = clusterFor(ByUpdateMapping, logger, withBadDoc = false)
    c.fault = { case ("create", "t", 1) => Refuse }
    // deleted by someone else between the two requests
    c.hook = { case ("create", "t", 1) => tmpOf(c).foreach(c.indices.remove) }
    val result = c.updateMapping("t", newMapping)
    withClue(s"$result calls=${c.calls.mkString(" | ")} ") {
      c.unplanned shouldBe empty
      val error = result.error.get
      stateOf(error.message) shouldBe "no temporary copy"
      error.message should include("no temporary index 't~tmp~")
      error.statusCode shouldBe Some(500)
      val failedAt = c.calls.indexWhere(_.startsWith("create(t,"))
      c.calls
        .drop(failedAt + 1)
        .filter(call => call.startsWith("delete(") || call.startsWith("create(")) shouldBe empty
    }
  }

  /** The requests of a restore that succeeded: its create, then what follows the copy back up to
    * the first alias added back (refreshes and existence checks left out).
    */
  private def restoreRequests(c: IndexCluster): (String, Seq[String]) = {
    val restore = c.calls.drop(c.calls.lastIndexWhere(_.startsWith("create(t,"))).toList
    val copyBack = restore.indexWhere(_.startsWith("copy(t~tmp~X, t,"))
    (
      restore.head,
      restore
        .drop(copyBack + 1)
        .takeWhile(!_.startsWith("addAlias("))
        .filterNot(call => call.startsWith("refresh(") || call.startsWith("exists("))
    )
  }

  it should "copy the documents back through no pipeline, then attach the original's back" in {
    callers.foreach { caller =>
      val c = clusterFor(caller, Mockito.mock(classOf[Logger]), withBadDoc = false)
      val origin = snap(c, "t").get
      c.partialCopies += (("tmp>t", 1))
      val result = migrate(caller, c)
      withClue(s"[$caller] $result calls=${c.calls.mkString(" | ")} ") {
        c.unplanned shouldBe empty
        stateOf(result.error.get.message) shouldBe "restored"
        val (create, afterCopyBack) = restoreRequests(c)
        caller match {
          case ByAlter =>
            // the original's default pipeline, set to `_none` at the create
            create should include(""""default_pipeline":"_none"""")
            create should not include live
            // attached back after the copy back, in place of the open
            afterCopyBack shouldBe Seq(
              "close(t)",
              s"""updateSettings(t, {"index":{"default_pipeline":"$live"}})""",
              "open(t)"
            )
          case ByUpdateMapping =>
            // no pipeline in the original: the restore opens the index, as before
            create should not include "_pipeline"
            afterCopyBack shouldBe Seq("open(t)")
        }
        snap(c, "t").get.settings shouldBe origin.settings
      }
    }
  }

  it should "detach and attach back both pipelines of a raw settings backup" in {
    val c = new IndexCluster(log = Mockito.mock(classOf[Logger]))
    c.stage(
      "t",
      origMapping,
      """{"number_of_shards":"1","default_pipeline":"p_default","final_pipeline":"p_final"}""",
      aliases,
      docs
    )
    val origin = snap(c, "t").get
    c.partialCopies += (("tmp>t", 1))
    val result = c.updateMapping("t", newMapping)
    withClue(s"$result calls=${c.calls.mkString(" | ")} ") {
      c.unplanned shouldBe empty
      stateOf(result.error.get.message) shouldBe "restored"
      val (create, afterCopyBack) = restoreRequests(c)
      create should include(""""default_pipeline":"_none"""")
      create should include(""""final_pipeline":"_none"""")
      afterCopyBack shouldBe Seq(
        "close(t)",
        """updateSettings(t, {"index":{"default_pipeline":"p_default","final_pipeline":"p_final"}})""",
        "open(t)"
      )
      snap(c, "t").get shouldBe origin.copy(uuid = c.indices("t").uuid)
    }
  }

  // ----------------------------------------------------------------------------------------------
  // the controls: main's migration and rollback, on the same cluster
  // ----------------------------------------------------------------------------------------------

  /** Main's `performMigration` + `rollbackMigration` (the updateMapping caller), verbatim but for
    * the receiver.
    */
  private def mainMigration(c: IndexCluster): ElasticResult[Boolean] = {
    val tmp = "t~tmp~0badc0de"
    val (origM, origS, origA) = (for {
      m <- c.getMapping("t")
      s <- c.loadSettings("t")
      a <- c.getAliases("t")
    } yield (m, s, a)).get
    val forward = for {
      _ <- c.createIndex(tmp, c.defaultSettings, Some(newMapping), Nil).filter(_ == true)
      _ <- c.reindex("t", tmp, refresh = true).filter(_._1 == true)
      _ <- c.deleteIndex("t").filter(_ == true)
      _ <- c.createIndex("t", c.defaultSettings, Some(newMapping), Nil).filter(_ == true)
      _ <- c.reindex(tmp, "t", refresh = true).filter(_._1 == true)
      _ <- c.openIndex("t").filter(_ == true)
      _ <- c.deleteIndex(tmp)
    } yield true
    forward match {
      case failure @ ElasticFailure(_) =>
        for {
          tempExists <- c.indexExists(tmp, pattern = false)
          _ <- c.indexExists("t", pattern = false).flatMap {
            case true  => c.deleteIndex("t")
            case false => ElasticResult.success(true)
          }
          _ <- c.createIndex("t", origS, Some(origM), origA).filter(_ == true)
          _ <-
            if (tempExists) c.reindex(tmp, "t", refresh = true).filter(_._1 == true)
            else ElasticResult.success((true, None))
          _ <- c.openIndex("t")
          _ <- if (tempExists) c.deleteIndex(tmp) else ElasticResult.success(true)
        } yield true
        failure
      case success => success
    }
  }

  private val controls: Seq[(Int, FailAt)] = Seq(
    1 -> FailAt("create temp", CreateTemp, { case ("create", "tmp", 1) => Refuse }),
    2 -> FailAt("copy to temp", CopyToTemp, badDoc = true),
    3 -> FailAt("delete original", DeleteOriginal, { case ("delete", "t", 1) => Refuse }),
    4 -> FailAt("re-create", RecreateOriginal, { case ("create", "t", 1) => Refuse }),
    5 -> FailAt("copy back", CopyBack, partial = Some(("tmp>t", 1))),
    6 -> FailAt("open", OpenOriginal, { case ("open", "t", 1) => Refuse }),
    7 -> FailAt("delete temp", DeleteTemp, { case ("delete", "tmp", 1) => ErrorAfterEffect })
  )

  for ((row, f) <- controls)
    it should s"lose the index under main's rollback [control, row $row: ${f.label}]" in {
      val c = clusterFor(ByUpdateMapping, Mockito.mock(classOf[Logger]), f.badDoc)
      val origin = snap(c, "t").get
      c.fault = f.fault
      f.partial.foreach(c.partialCopies += _)
      mainMigration(c).isFailure shouldBe true
      val all = c.indices.values.flatMap(_.docs.keySet).toSet
      withClue(s"calls=${c.calls.mkString(" | ")} ") {
        // the re-create with the generated settings is refused: the index is gone
        c.indices.contains("t") shouldBe false
        // rows 1, 2 and 7 lose documents; rows 3 to 6 leave them only in the temporary index
        if (Set(1, 2, 7).contains(row)) origin.docs.keySet.subsetOf(all) shouldBe false
        else {
          origin.docs.keySet.subsetOf(all) shouldBe true
          tmpOf(c) should not be empty
        }
      }
    }

  // ----------------------------------------------------------------------------------------------
  // census: a successful migration is main's, request for request, but for what TF-4 changes
  // ----------------------------------------------------------------------------------------------

  private val status =
    """{"set":{"field":"status","value":"active","if":"ctx.status == null","ignore_failure":true}}"""

  private def censusTable(ddl: String): Table = Parser(ddl) match {
    case Right(ct: CreateTable) => ct.schema.setDefaultPipelineName(live)
    case other                  => fail(s"$other")
  }

  private def storedOf(of: Table, extra: String*): String = {
    val node = mapper.readTree(of.defaultPipeline.json).asInstanceOf[ObjectNode]
    val processors = node.get("processors").asInstanceOf[ArrayNode]
    extra.foreach(p => processors.add(mapper.readTree(p)))
    mapper.writeValueAsString(node)
  }

  private def censusCluster(
    of: Table,
    docs: Seq[(String, String)],
    extra: String*
  ): IndexCluster = {
    val c = new IndexCluster(Map(live -> storedOf(of, extra: _*)))
    c.stage(
      "t",
      mapper.writeValueAsString(of.indexMappings),
      mapper.writeValueAsString(of.indexSettings.path("index")),
      aliases,
      docs
    )
    c
  }

  private lazy val mainCensus: Map[String, Seq[String]] = {
    val source = Source.fromResource("migration-census-main.txt")
    try source
      .getLines()
      .toSeq
      .map(_.split("\\|", 3))
      .groupBy(_(0))
      .map { case (shape, ls) => shape -> ls.sortBy(_(1).toInt).map(_(2)) } finally source.close()
  }

  /** A `meta` object holding only core's keys (SCHEMA-17 A-169, `FieldMeta.Keys`), as the mapping
    * writer appends it to a leaf field's node.
    */
  private val coreFieldMeta =
    ""","meta":\{(?:"sql_(?:type|format|list_depths)":"[^"]*",?)+\}""".r

  /** SCHEMA-17 (A-169): every mapping writer, a migration's included, adds core's keys to each leaf
    * field's `meta` from Elasticsearch 7.6 (this cluster answers 8.18.3) -- the ONE difference from
    * main's requests. With those `meta` objects removed, a call is main's, request for request.
    */
  private def withoutCoreFieldMeta(calls: Seq[String]): Seq[String] =
    calls.map(coreFieldMeta.replaceAllIn(_, ""))

  /** The alias list of a create request (`[a,b]`, the names only), replaced. */
  private def withAliases(call: String, aliasList: String): String =
    call.replaceAll(
      ", \\[[^\\]]*\\]\\)$",
      java.util.regex.Matcher.quoteReplacement(s", $aliasList)")
    )

  /** TF-4: main's census, rewritten where the story changes it, and nowhere else (main's resource
    * stays the control):
    *   - D4: the temporary index is created without alias, the index re-created with `aliasList`;
    *   - D3 (`updateMapping` only): the verdict reads the version beside the index's mapping, then
    *     confirms the local difference with a probe index; the probe's three requests are checked
    *     apart ([[probeRequests]]);
    *   - the index is refreshed before it is copied: a document no search saw yet was lost;
    *   - the temporary index is named `<index>~tmp~<8 hex>`, which no pattern or template on the
    *     table's names matches; its pipelines keep main's names (a pipeline's name takes no `~`).
    */
  private def tf4Census(shape: String, aliasList: String): Seq[String] = {
    val main = mainCensus(shape).map(_.replaceAll("t_tmp_X(?!_ddl_)", "t~tmp~X"))
    val ordered =
      if (shape == "updateMapping") {
        // exists(t), getMapping(t): the verdict's read, then the version it needs
        val (head, tail) = main.filterNot(_ == "version").splitAt(2)
        head ++ ("version" +: tail)
      } else main
    ordered.flatMap {
      case create if create.startsWith("create(t~tmp~X,") =>
        Seq(withAliases(create, "[]"), "refresh(t)")
      case create if create.startsWith("create(t,") => Seq(withAliases(create, aliasList))
      case other                                    => Seq(other)
    }
  }

  /** D3's probe: created right after the verdict read the version, with 1 shard, 0 replicas and no
    * pipeline, read back, deleted; the requests without it.
    */
  private def probeRequests(calls: Seq[String]): Seq[String] = {
    val probe = calls.filter(_.contains("_tmp_cmp_X"))
    probe.map(_.takeWhile(c => c != '(' && c != ',')) shouldBe Seq(
      "create",
      "getMapping",
      "delete"
    )
    calls.indexOf(probe.head) shouldBe calls.indexOf("version") + 1
    probe.head should startWith("create(t_tmp_cmp_X, ")
    probe.head should include(""""number_of_shards":1""")
    probe.head should include(""""number_of_replicas":0""")
    probe.head should endWith(", [])")
    probe(1) shouldBe "getMapping(t_tmp_cmp_X)"
    probe(2) shouldBe "delete(t_tmp_cmp_X)"
    calls.filterNot(_.contains("_tmp_cmp_X"))
  }

  /** The aliases of each index, by name, as `_alias` answers them. */
  private def aliasBodies(c: IndexCluster, index: String): Map[String, JsonNode] =
    c.indices(index).aliases.toMap.map { case (k, v) => k -> (v: JsonNode) }

  /** The created indices' mappings carry each leaf's declared type, `field -> (ES type, SQL type)`.
    */
  private def declaresLeaves(calls: Seq[String], leaves: (String, (String, String))*): Unit = {
    val creates = calls.filter(_.startsWith("create("))
    creates should not be empty
    for (call <- creates; (field, (esType, sqlType)) <- leaves)
      call should include(s""""$field":{"type":"$esType","meta":{"sql_type":"$sqlType"}}""")
  }

  it should "send main's requests when an updateMapping migration succeeds [census]" in {
    val c = new IndexCluster()
    c.stage(
      "t",
      """{"properties":{"id":{"type":"keyword"},"n":{"type":"integer"}}}""",
      """{"number_of_shards":"1","number_of_replicas":"0"}""",
      aliases,
      Seq("1" -> """{"id":"1","n":1}""", "2" -> """{"id":"2","n":2}""")
    )
    val before = aliasBodies(c, "t")
    c.updateMapping(
      "t",
      """{"properties":{"id":{"type":"keyword"},"n":{"type":"long"}}}"""
    ) shouldBe
    ElasticSuccess(true)
    withClue(s"calls=${c.calls.mkString(" | ")} ") {
      probeRequests(c.calls.toList) shouldBe tf4Census("updateMapping", "[t_a,t_f]")
      // D4 (A8b): the index keeps its aliases, filter included; no temporary index is left
      aliasBodies(c, "t") shouldBe before
      c.indices.keys.filter(_.contains("tmp")) shouldBe empty
    }
  }

  it should "send main's requests when an ALTER TABLE migration succeeds [census]" in {
    val c = censusCluster(
      censusTable("CREATE TABLE t (id KEYWORD, n INT, PRIMARY KEY (id))"),
      Seq("1" -> """{"id":"1","n":1}""", "2" -> """{"id":"2","n":2}""")
    )
    val before = aliasBodies(c, "t")
    c.run("ALTER TABLE t ALTER COLUMN n SET DATA TYPE BIGINT").futureValue.isSuccess shouldBe true
    val calls = c.calls.toList
    withoutCoreFieldMeta(calls) shouldBe tf4Census("alter", "[t_f,t_a]")
    declaresLeaves(calls, "id" -> ("keyword" -> "KEYWORD"), "n" -> ("long" -> "BIGINT"))
    // D4 (A8b): v0.25.0 re-created the index without its aliases
    aliasBodies(c, "t") shouldBe before
  }

  it should "send main's requests when an ALTER TABLE migration through a routed pipeline succeeds [census]" in {
    val c = censusCluster(
      censusTable(
        "CREATE TABLE t (id KEYWORD, a INT, b INT, c INT SCRIPT AS (a + b), PRIMARY KEY (id))"
      ),
      Seq("1" -> """{"id":"1","a":1,"b":2,"c":3}""", "2" -> """{"id":"2","a":2,"b":2,"c":4}"""),
      status
    )
    val before = aliasBodies(c, "t")
    c.run("ALTER TABLE t ADD COLUMN x INT SCRIPT AS (a * 2)").futureValue.isSuccess shouldBe true
    val calls = c.calls.toList
    withoutCoreFieldMeta(calls) shouldBe tf4Census("routed", "[t_f,t_a]")
    aliasBodies(c, "t") shouldBe before
    declaresLeaves(
      calls,
      "a"  -> ("integer" -> "INT"),
      "c"  -> ("integer" -> "INT"),
      "id" -> ("keyword" -> "KEYWORD"),
      "x"  -> ("integer" -> "INT")
    )
  }

  /** A routed ALTER TABLE (it creates `<tmp>_ddl_default_pipeline`) whose copy to the temporary
    * index fails, with `fault` on top.
    */
  private def failedRoutedAlter(fault: Rule): (IndexCluster, ElasticResult[_]) = {
    val c = censusCluster(
      censusTable(
        "CREATE TABLE t (id KEYWORD, a INT, b INT, c INT SCRIPT AS (a + b), PRIMARY KEY (id))"
      ),
      Seq("1" -> """{"id":"1","a":1,"b":2,"c":3}""", "2" -> """{"id":"2","a":2,"b":2,"c":4}"""),
      status
    )
    c.partialCopies += (("t>tmp", 1))
    c.fault = fault
    (c, c.run("ALTER TABLE t ADD COLUMN x INT SCRIPT AS (a * 2)").futureValue)
  }

  it should "delete the temporary pipelines of a failed ALTER TABLE that left no temporary index (TF-4 D7)" in {
    val (c, result) = failedRoutedAlter(PartialFunction.empty)
    withClue(s"$result calls=${c.calls.mkString(" | ")} ") {
      c.unplanned shouldBe empty
      result.isFailure shouldBe true
      stateOf(result.error.get.message) shouldBe "unchanged"
      result.error.get.message should not include "temporary pipelines"
      c.calls should contain("deletePipeline(t_tmp_X_ddl_default_pipeline, true)")
      // v0.25.0 left `<tmp>_ddl_default_pipeline` behind
      c.live.keys.filter(_.contains("_tmp_")) shouldBe empty
      c.live.keySet should contain(live)
    }
  }

  it should "keep, and name, the temporary pipelines of a failed ALTER TABLE that kept its temporary index (TF-4 D7)" in {
    val (c, result) = failedRoutedAlter { case ("delete", "tmp", 1) => Refuse }
    withClue(s"$result calls=${c.calls.mkString(" | ")} ") {
      c.unplanned shouldBe empty
      stateOf(result.error.get.message) shouldBe "unchanged, temp kept"
      val tmp = tmpOf(c).getOrElse(fail("no temporary index kept"))
      val pipelines = c.live.keys.filter(_.contains("_tmp_")).toSeq
      // the index's name, `~` replaced: a pipeline's name takes none
      val pipeline = s"t_tmp_${tmp.stripPrefix("t~tmp~")}_ddl_default_pipeline"
      pipelines shouldBe Seq(pipeline)
      result.error.get.message should endWith(
        s" The temporary pipelines '$pipeline' are kept with the temporary index '$tmp'."
      )
      c.calls.exists(_.startsWith("deletePipeline(t_tmp_X")) shouldBe false
    }
  }

  // ----------------------------------------------------------------------------------------------
  // what the user reads, the alias filters, the mapping a restore creates
  // ----------------------------------------------------------------------------------------------

  behavior of "IndexMigration.migrationError"

  private val cause =
    ElasticError(
      "Reindex failed for index 't_tmp_1'",
      statusCode = Some(400),
      operation = Some("reindex")
    )

  it should "answer the cause plus one state sentence, with the status of the state" in {
    def error(outcome: RollbackOutcome): ElasticError =
      IndexMigration.migrationError("t", "t_tmp_1", cause, outcome)
    val tempError = ElasticError("delete refused.")

    error(
      Unchanged(None)
    ).message shouldBe "Reindex failed for index 't_tmp_1'. Index 't' is unchanged."
    error(Unchanged(Some(tempError))).message shouldBe
    "Reindex failed for index 't_tmp_1'. Index 't' is unchanged; the temporary index 't_tmp_1' was kept: delete refused."
    error(Restored(None)).message shouldBe
    "Reindex failed for index 't_tmp_1'. Index 't' was restored with its documents."
    error(Restored(Some(tempError))).message shouldBe
    "Reindex failed for index 't_tmp_1'. Index 't' was restored with its documents; the temporary index 't_tmp_1' was kept: delete refused."
    error(Kept(ElasticError("create refused"))).message shouldBe
    "Reindex failed for index 't_tmp_1'. Index 't' could not be restored: create refused; its documents are kept in index 't_tmp_1'."
    error(NoTemporaryCopy).message shouldBe
    "Reindex failed for index 't_tmp_1'. Index 't' was left as it is: no temporary index 't_tmp_1' exists."

    Seq(Unchanged(None), Unchanged(Some(tempError)), Restored(None), Restored(Some(tempError)))
      .foreach(o => error(o).statusCode shouldBe Some(400))
    Seq(Kept(tempError), NoTemporaryCopy).foreach(o => error(o).statusCode shouldBe Some(500))
    error(NoTemporaryCopy).operation shouldBe Some("reindex")
  }

  // ----------------------------------------------------------------------------------------------
  // TF-4 D11: a migration that would lose documents through `_source` is refused first
  // ----------------------------------------------------------------------------------------------

  behavior of "a reindex migration and _source (TF-4 D11)"

  private val instead = "; load a new index from the original documents instead"

  /** `mapping` with a root `_source`. */
  private def withSource(mapping: String, source: String): String =
    mapping.stripSuffix("}") + s""","_source":$source}"""

  /** The requests after the backup (`getAliases(t)`, the last one it sends). */
  private def afterBackup(c: IndexCluster): Seq[String] =
    c.calls.drop(c.calls.lastIndexWhere(_.startsWith("getAliases(t)")) + 1).toList

  private def refused(
    c: IndexCluster,
    result: ElasticResult[_],
    origin: Snap,
    reason: String
  ): Unit =
    withClue(s"$result calls=${c.calls.mkString(" | ")} ") {
      c.unplanned shouldBe empty
      result.isFailure shouldBe true
      val error = result.error.get
      error.statusCode shouldBe Some(400)
      error.message should include(reason)
      error.message should endWith(s"$instead. Index 't' is unchanged.")
      // nothing after the backup but the count that found documents to lose
      afterBackup(c) shouldBe Seq("refresh(t)", "count(t)")
      // no temporary index was ever created (D3's probe, `_tmp_cmp_`, is deleted)
      c.calls.exists(_.startsWith("create(t~tmp~X")) shouldBe false
      c.indices.keys.filter(_.contains("tmp")) shouldBe empty
      snap(c, "t") shouldBe Some(origin)
    }

  it should "refuse a target whose _source is disabled (1)" in {
    val c = clusterFor(ByUpdateMapping, Mockito.mock(classOf[Logger]), withBadDoc = false)
    val origin = snap(c, "t").get
    val result = c.updateMapping("t", withSource(newMapping, """{"enabled":false}"""))
    refused(
      c,
      result,
      origin,
      """Index 't' cannot be migrated to a mapping whose _source is disabled ({"enabled":false})"""
    )
  }

  // A-6: Elasticsearch parses the exact text "false" as the boolean, and stores it as `false`
  it should "refuse a target whose _source is disabled by the text \"false\" (1, A-6)" in {
    val c = clusterFor(ByUpdateMapping, Mockito.mock(classOf[Logger]), withBadDoc = false)
    val origin = snap(c, "t").get
    val result = c.updateMapping("t", withSource(newMapping, """{"enabled":"false"}"""))
    refused(
      c,
      result,
      origin,
      """Index 't' cannot be migrated to a mapping whose _source is disabled ({"enabled":"false"})"""
    )
  }

  it should "refuse a target whose _source filter differs from the index's (2)" in {
    val c = clusterFor(ByUpdateMapping, Mockito.mock(classOf[Logger]), withBadDoc = false)
    val origin = snap(c, "t").get
    val result = c.updateMapping("t", withSource(newMapping, """{"excludes":["k"]}"""))
    refused(
      c,
      result,
      origin,
      """Index 't' cannot be migrated to a mapping whose _source is filtered ({"excludes":["k"]})"""
    )
  }

  it should "refuse an index whose own _source is filtered (3), updateMapping and ALTER TABLE" in {
    val source = """{"excludes":["k"]}"""
    val reason =
      """Index 't' cannot be migrated: its own _source is filtered ({"excludes":["k"]})"""
    val c = new IndexCluster(log = Mockito.mock(classOf[Logger]))
    c.stage("t", withSource(origMapping, source), origSettings, aliases, docs)
    val origin = snap(c, "t").get
    refused(c, c.updateMapping("t", withSource(newMapping, source)), origin, reason)

    val a = new IndexCluster(Map(live -> table.defaultPipeline.json), Mockito.mock(classOf[Logger]))
    a.stage(
      "t",
      withSource(mapper.writeValueAsString(table.indexMappings), source),
      mapper.writeValueAsString(table.indexSettings.path("index")),
      aliases,
      docs
    )
    val alterOrigin = snap(a, "t").get
    val result = a.run(alter).futureValue
    withClue(s"$result calls=${a.calls.mkString(" | ")} ") {
      result.isFailure shouldBe true
      result.error.get.statusCode shouldBe Some(400)
      result.error.get.message should include(reason)
      a.calls.exists(_.startsWith("create(t~tmp~X")) shouldBe false
      a.calls.exists(_.startsWith("copy(")) shouldBe false
      a.calls should contain("count(t)")
      a.live.keys.filter(_.contains("_tmp_")) shouldBe empty
      snap(a, "t") shouldBe Some(alterOrigin)
    }
  }

  it should "migrate an index holding no document whatever its _source (D-TF-67)" in {
    val c = new IndexCluster(log = Mockito.mock(classOf[Logger]))
    c.stage("t", origMapping, origSettings, aliases, Nil)
    val result = c.updateMapping("t", withSource(newMapping, """{"enabled":false}"""))
    withClue(s"$result calls=${c.calls.mkString(" | ")} ") {
      result shouldBe ElasticSuccess(true)
      afterBackup(c).take(2) shouldBe Seq("refresh(t)", "count(t)")
      afterBackup(c)(2) should startWith("create(t~tmp~X, ")
      c.indices("t").mapping.path("_source").path("enabled").asBoolean(true) shouldBe false
    }
  }

  it should "not refuse a disabled index _source toward a whole target, and send nothing more" in {
    val c = new IndexCluster(log = Mockito.mock(classOf[Logger]))
    c.stage("t", withSource(origMapping, """{"enabled":false}"""), origSettings, aliases, docs)
    val result = c.updateMapping("t", newMapping)
    withClue(s"$result calls=${c.calls.mkString(" | ")} ") {
      c.unplanned shouldBe empty
      // the cluster copies what it holds; Elasticsearch fails the first copy (integration)
      result shouldBe ElasticSuccess(true)
      afterBackup(c).head should startWith("create(t~tmp~X, ")
      c.calls.exists(_.startsWith("count(")) shouldBe false
    }
  }

  // D-TF-71: the check reads no version, so no failed `GET /` lets the loss through (r3 read it
  // there: two failed reads, then one that answers, and the index was re-created `_source`-off)
  private val transientVersion =
    ElasticError("Connection refused", statusCode = None, operation = Some("version"))

  /** A cluster whose first `failures` reads of the version (`GET /`) fail, the next ones answer. */
  private def versionFailing(failures: Int): IndexCluster =
    new IndexCluster(log = Mockito.mock(classOf[Logger])) {
      private var reads = 0
      override private[client] def executeVersion(): ElasticResult[String] = {
        calls += "version"
        reads += 1
        if (reads <= failures) ElasticFailure(transientVersion)
        else ElasticResult.success("8.18.3")
      }
    }

  Seq(0, 1, 2, 3, Int.MaxValue).foreach { failures =>
    val times = if (failures == Int.MaxValue) "every time" else s"$failures time(s)"
    it should s"refuse a target whose _source is disabled whatever GET / answers (D-TF-71) [GET / fails $times]" in {
      val c = versionFailing(failures)
      c.stage("t", origMapping, origSettings, aliases, docs.take(2))
      val origin = snap(c, "t").get
      // a new field, so a migration
      val withField = origMapping.stripSuffix("}}") + ""","n":{"type":"integer"}}}"""
      val result = c.updateMapping("t", withSource(withField, """{"enabled":false}"""))
      refused(
        c,
        result,
        origin,
        """Index 't' cannot be migrated to a mapping whose _source is disabled ({"enabled":false})"""
      )
    }
  }

  // ----------------------------------------------------------------------------------------------
  // TF-4 F1: a role denied the cluster's version (`GET /`, cluster:monitor/main)
  // ----------------------------------------------------------------------------------------------

  behavior of "updateMapping for a role denied the cluster's version (TF-4 F1)"

  private val versionDenied = ElasticError(
    "action [cluster:monitor/main] is unauthorized for user [ro]",
    statusCode = Some(403)
  )

  /** A cluster that refuses `GET /`, its client module built for `major` (`None`: core). */
  private def deniedCluster(major: Option[Int]): IndexCluster = {
    val c = new IndexCluster(log = Mockito.mock(classOf[Logger])) {
      override private[client] def executeVersion(): ElasticResult[String] = {
        calls += "version"
        ElasticFailure(versionDenied)
      }
      override private[client] def buildElasticMajor: Option[Int] = major
    }
    c.stage("t", origMapping, origSettings, aliases, docs)
    c
  }

  it should "answer an equal mapping with main's requests, the version never read" in {
    val c = deniedCluster(None)
    withClue(s"calls=${c.calls.mkString(" | ")} ") {
      c.updateMapping("t", origMapping) shouldBe ElasticSuccess(true)
      c.shouldUpdateMapping("t", origMapping) shouldBe ElasticSuccess(false)
      c.calls.toList shouldBe List("exists(t)", "getMapping(t)", "getMapping(t)")
    }
  }

  it should "answer a different mapping as main did: the version's refusal, the index unchanged" in {
    val c = deniedCluster(None)
    val origin = snap(c, "t").get
    val result = c.updateMapping("t", newMapping)
    withClue(s"$result calls=${c.calls.mkString(" | ")} ") {
      c.unplanned shouldBe empty
      result.isFailure shouldBe true
      result.error.get.statusCode shouldBe Some(403)
      result.error.get.message shouldBe s"${versionDenied.message}. Index 't' is unchanged."
      // nothing was created: every create reads the version first
      c.calls.exists(_.startsWith("create(")) shouldBe false
      snap(c, "t") shouldBe Some(origin)
    }
  }

  it should "compare without core's field meta by the module's major only when it decides" in {
    // core's field `meta` asked (SCHEMA-17), on an index that stores none (ES 6 never does)
    val withMeta =
      """{"properties":{"d":{"type":"date","meta":{"sql_type":"TIMESTAMP"}},"id":{"type":"keyword"},"k":{"type":"keyword"}}}"""
    val es6 = deniedCluster(Some(6))
    withClue(s"calls=${es6.calls.mkString(" | ")} ") {
      es6.shouldUpdateMapping("t", withMeta) shouldBe ElasticSuccess(false)
      // the version is read only because a side holds core's field meta
      es6.calls.toList shouldBe List("getMapping(t)", "version")
    }
    // 7 splits at 7.6, 8 stores the field meta, core builds for no major: a difference
    Seq(Some(7), Some(8), None).foreach { major =>
      val c = deniedCluster(major)
      withClue(s"major=$major calls=${c.calls.mkString(" | ")} ") {
        c.shouldUpdateMapping("t", withMeta) shouldBe ElasticSuccess(true)
      }
    }
    // an index that stores it (ES 8), asked the same, with no major to fall back on: equal
    val stored = deniedCluster(None)
    stored.stage("t", withMeta, origSettings, aliases, docs)
    withClue(s"calls=${stored.calls.mkString(" | ")} ") {
      stored.updateMapping("t", withMeta) shouldBe ElasticSuccess(true)
      stored.calls.exists(_.startsWith("create(")) shouldBe false
    }
  }

  // A-7: the in-place PUT reads the version only where it changes the body. A root-only body
  // holds no `properties`, so only `_meta` meets a per-major step (its `_doc` wrap below 6.8)

  /** `origMapping` with a root key. */
  private def withRoot(key: String, value: String): String =
    origMapping.stripSuffix("}") + s""","$key":$value}"""

  /** A.m7c: a root `dynamic` the server stores in another form (ES 6.8 the boolean as text, ES 8
    * the text as a boolean): `(stored, asked, the PUT body)`.
    */
  private val m7cForms = Seq(
    (withRoot("dynamic", "\"true\""), withRoot("dynamic", "true"), """{"dynamic":true}"""),
    (withRoot("dynamic", "true"), withRoot("dynamic", "\"true\""), """{"dynamic":"true"}""")
  )

  it should "apply a root-only body without _meta in place, the version never read (A-7)" in {
    for {
      major                 <- Seq(Some(6), Some(7), Some(8), None)
      (stored, asked, body) <- m7cForms
    } {
      val c = deniedCluster(major)
      c.stage("t", stored, origSettings, aliases, docs)
      withClue(s"major=$major asked=$asked calls=${c.calls.mkString(" | ")} ") {
        c.updateMapping("t", asked) shouldBe ElasticSuccess(true)
        // exactly one PUT, the body as the verdict built it, and no `GET /`
        c.calls.toList shouldBe List("exists(t)", "getMapping(t)", s"setMapping(t, $body)")
      }
    }
  }

  it should "send an in-place _meta unwrapped by the module's major where it decides (A-7)" in {
    Seq(7, 8, 9).foreach { major =>
      val c = deniedCluster(Some(major))
      withClue(s"major=$major calls=${c.calls.mkString(" | ")} ") {
        c.updateMapping("t", withRoot("_meta", """{"v":1}""")) shouldBe ElasticSuccess(true)
        c.calls.toList shouldBe List(
          "exists(t)",
          "getMapping(t)",
          "version",
          """setMapping(t, {"_meta":{"v":1}})"""
        )
      }
    }
  }

  it should "answer the version's refusal for an in-place _meta where no major decides (A-7)" in {
    // 6 splits at 6.8 (the `_doc` wrap), core builds for no major: main dropped this change
    Seq(Some(6), None).foreach { major =>
      val c = deniedCluster(major)
      val origin = snap(c, "t").get
      withClue(s"major=$major calls=${c.calls.mkString(" | ")} ") {
        c.updateMapping("t", withRoot("_meta", """{"v":1}""")) shouldBe ElasticFailure(
          versionDenied
        )
        c.calls.toList shouldBe List("exists(t)", "getMapping(t)", "version")
        snap(c, "t") shouldBe Some(origin)
      }
    }
  }

  it should "send the in-place requests unchanged when the version is read (A-7)" in {
    val (stored, asked, body) = m7cForms.head
    val m7c = new IndexCluster(log = Mockito.mock(classOf[Logger]))
    m7c.stage("t", stored, origSettings, aliases, docs)
    withClue(s"calls=${m7c.calls.mkString(" | ")} ") {
      m7c.updateMapping("t", asked) shouldBe ElasticSuccess(true)
      // the same PUT; the version it never needed is not read
      m7c.calls.toList shouldBe List("exists(t)", "getMapping(t)", s"setMapping(t, $body)")
    }
    val meta = clusterFor(ByUpdateMapping, Mockito.mock(classOf[Logger]), withBadDoc = false)
    withClue(s"calls=${meta.calls.mkString(" | ")} ") {
      meta.updateMapping("t", withRoot("_meta", """{"v":1}""")) shouldBe ElasticSuccess(true)
      meta.calls.toList shouldBe List(
        "exists(t)",
        "getMapping(t)",
        "version",
        """setMapping(t, {"_meta":{"v":1}})"""
      )
    }
    // the step the version is read for: below 6.8, `_meta` is wrapped in `_doc`
    val es67 = new IndexCluster(log = Mockito.mock(classOf[Logger])) {
      override private[client] def executeVersion(): ElasticResult[String] = {
        calls += "version"
        ElasticResult.success("6.7.0")
      }
    }
    es67.stage("t", origMapping, origSettings, aliases, docs)
    withClue(s"calls=${es67.calls.mkString(" | ")} ") {
      es67.updateMapping("t", withRoot("_meta", """{"v":1}""")) shouldBe ElasticSuccess(true)
      es67.calls.last shouldBe """setMapping(t, {"_doc":{"_meta":{"v":1}}})"""
    }
  }

  // ----------------------------------------------------------------------------------------------
  // TF-4 D5 (B5d): the backup is the create body, whatever the fields are named
  // ----------------------------------------------------------------------------------------------

  behavior of "the mapping a restore creates (TF-4 D5)"

  it should "restore an index whose object field is named `mappings`" in {
    val mapping =
      """{"properties":{"d":{"type":"date"},"id":{"type":"keyword"},"k":{"type":"keyword"},"mappings":{"properties":{"x":{"type":"keyword"}}}}}"""
    val target =
      """{"properties":{"d":{"type":"date","format":"yyyy-MM-dd"},"id":{"type":"keyword"},"k":{"type":"keyword"},"mappings":{"properties":{"x":{"type":"keyword"}}}}}"""
    val c = new IndexCluster(log = Mockito.mock(classOf[Logger]))
    c.stage("t", mapping, origSettings, aliases, docs)
    val origin = snap(c, "t").get
    c.partialCopies += (("tmp>t", 1))
    val result = c.updateMapping("t", target)
    withClue(s"$result calls=${c.calls.mkString(" | ")} ") {
      c.unplanned shouldBe empty
      stateOf(result.error.get.message) shouldBe "restored"
      snap(c, "t").get shouldBe origin.copy(uuid = c.indices("t").uuid)
      // the restore's create sends the index's mapping as Elasticsearch stored it, no wrapper
      val (create, _) = restoreRequests(c)
      create should include(s", $mapping, [])")
    }
  }

  behavior of "IndexMigration.detachPipelines"

  it should "set each pipeline setting carried to _none, and attach the original values back" in {
    // a table's settings, under `index`
    IndexMigration.detachPipelines(
      """{"index":{"number_of_shards":"1","default_pipeline":"p","analysis":{"a":{"b":"c"}}}}"""
    ) shouldBe (
      (
        """{"index":{"number_of_shards":"1","default_pipeline":"_none","analysis":{"a":{"b":"c"}}}}""",
        Some("""{"index":{"default_pipeline":"p"}}""")
      )
    )
    // the raw `index` object GET _settings answers, both settings
    IndexMigration.detachPipelines(
      """{"final_pipeline":"f","number_of_shards":"1","default_pipeline":"p"}"""
    ) shouldBe (
      (
        """{"final_pipeline":"_none","number_of_shards":"1","default_pipeline":"_none"}""",
        Some("""{"index":{"default_pipeline":"p","final_pipeline":"f"}}""")
      )
    )
    // none carried: the settings as they were, nothing to attach back
    val none = """{"index":{"number_of_shards":"1"}}"""
    IndexMigration.detachPipelines(none) shouldBe ((none, None))
    IndexMigration.detachPipelines("[]") shouldBe (("[]", None))
  }
}
