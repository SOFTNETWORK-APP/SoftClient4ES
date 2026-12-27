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

import app.softnetwork.elastic.client.MappingVerdict._
import com.fasterxml.jackson.databind.node.ObjectNode
import org.scalatest.flatspec.AnyFlatSpec
import org.scalatest.matchers.should.Matchers

/** Story TF-4 (D3, D10): what an index's mapping needs to become a wanted one, locally (no RPC). */
class MappingComparatorSpec extends AnyFlatSpec with Matchers {

  private val fields = """{"id":{"type":"keyword"},"n":{"type":"integer"}}"""
  private val plain = s"""{"properties":$fields}"""

  private def typeless(json: String, version: String = "8.18.3"): ObjectNode =
    MappingConverter.typeless(mapper.readTree(json).asInstanceOf[ObjectNode], version)

  private def verdictOf(current: String, wanted: String): MappingVerdict =
    MappingComparator.verdictOf(typeless(current), typeless(wanted), Nil)

  behavior of "MappingComparator.verdictOf (TF-4 D3)"

  it should "take the body each client answers for a plain mapping as equal" in {
    // what getMappingProperties answers on each client (T0-1): bare, `_doc`-wrapped (ES 6 Jest),
    // with the field order changed, and core's field `meta` written from 7.6
    Seq(
      plain,
      s"""{"_doc":{"properties":$fields}}""",
      """{"properties":{"n":{"type":"integer"},"id":{"type":"keyword"}}}""",
      """{"properties":{"id":{"type":"keyword"},"n":{"type":"integer"}},"_meta":{"type":"regular"}}"""
    ).foreach(current => withClue(current)(verdictOf(current, plain) shouldBe Equal))
    // a wrapped wanted mapping is the same mapping
    verdictOf(plain, s"""{"_doc":{"properties":$fields}}""") shouldBe Equal
    // core's field meta is invisible below 7.6
    MappingComparator.verdictOf(
      typeless(plain, "6.8.23"),
      typeless(
        """{"properties":{"id":{"type":"keyword","meta":{"sql_type":"KEYWORD"}},"n":{"type":"integer"}}}""",
        "6.8.23"
      ),
      Nil
    ) shouldBe Equal
  }

  it should "compare numbers by value, as v0.25.0 did" in {
    val a = """{"properties":{"k":{"type":"keyword","ignore_above":256}}}"""
    verdictOf(a, """{"properties":{"k":{"type":"keyword","ignore_above":256.0}}}""") shouldBe Equal
    verdictOf(
      a,
      """{"properties":{"k":{"type":"keyword","ignore_above":300}}}"""
    ) shouldBe Different
    // a scalar coercion is a local difference: the probe settles it (D3)
    verdictOf(
      a,
      """{"properties":{"k":{"type":"keyword","ignore_above":"256"}}}"""
    ) shouldBe Different
  }

  it should "not compare a root key only the index carries" in {
    verdictOf(
      s"""{"properties":$fields,"dynamic":"strict","_meta":{"x":1}}""",
      plain
    ) shouldBe Equal
  }

  it should "answer RootOnly, with the PUT body of the differing keys, for root keys a PUT takes" in {
    verdictOf(plain, s"""{"properties":$fields,"date_detection":true}""") shouldBe
    RootOnly(Seq("date_detection"), """{"date_detection":true}""")
    verdictOf(
      s"""{"properties":$fields,"dynamic":"strict","_meta":{"type":"regular"}}""",
      s"""{"properties":$fields,"_meta":{"type":"regular"},"dynamic":"true","numeric_detection":true}"""
    ) shouldBe RootOnly(
      Seq("dynamic", "numeric_detection"),
      """{"dynamic":"true","numeric_detection":true}"""
    )
    verdictOf(plain, s"""{"properties":$fields,"_source":{"enabled":false}}""") shouldBe
    RootOnly(Seq("_source"), """{"_source":{"enabled":false}}""")
  }

  it should "answer RootOnly for a runtime that adds a name, Different for one that drops one" in {
    val current = s"""{"properties":$fields,"runtime":{"a":{"type":"long"}}}"""
    verdictOf(
      current,
      s"""{"properties":$fields,"runtime":{"a":{"type":"long"},"b":{"type":"keyword"}}}"""
    ) shouldBe RootOnly(
      Seq("runtime"),
      """{"runtime":{"a":{"type":"long"},"b":{"type":"keyword"}}}"""
    )
    verdictOf(current, s"""{"properties":$fields,"runtime":{"b":{"type":"keyword"}}}""") shouldBe
    Different
    // an index without runtime fields drops nothing; an empty wanted runtime drops `a`
    verdictOf(plain, s"""{"properties":$fields,"runtime":{"b":{"type":"keyword"}}}""") shouldBe
    RootOnly(Seq("runtime"), """{"runtime":{"b":{"type":"keyword"}}}""")
    verdictOf(current, s"""{"properties":$fields,"runtime":{}}""") shouldBe Different
    // the rule alone (AC9's P1k): the index's names kept or not, whatever their order
    val rc = typeless(s"""{"properties":{},"runtime":{"a":{},"b":{}}}""")
    MappingComparator.inPlace(
      rc,
      typeless("""{"properties":{},"runtime":{"b":{},"a":{}}}"""),
      Seq("runtime")
    ) shouldBe true
    MappingComparator.inPlace(
      rc,
      typeless("""{"properties":{},"runtime":{"a":{}}}"""),
      Seq("runtime")
    ) shouldBe false
    MappingComparator.inPlace(
      rc,
      typeless("""{"properties":{},"runtime":"x"}"""),
      Seq("runtime")
    ) shouldBe false
    MappingComparator.inPlace(
      typeless("""{"properties":{},"runtime":{}}"""),
      typeless("""{"properties":{},"runtime":"x"}"""),
      Seq("runtime")
    ) shouldBe true
  }

  it should "answer Different for a field change, a root key no PUT applies, and _routing" in {
    Seq(
      // a removed field
      """{"properties":{"id":{"type":"keyword"}}}""",
      // a changed field
      """{"properties":{"id":{"type":"keyword"},"n":{"type":"long"}}}""",
      // not a PUT mapping parameter
      s"""{"properties":$fields,"subobjects":false}""",
      // a root key and a field
      """{"properties":{"id":{"type":"keyword"},"n":{"type":"long"}},"date_detection":true}""",
      // ES 6.8 acknowledges and drops it, ES 8 refuses it (T0-9)
      s"""{"properties":$fields,"_routing":{"required":true}}"""
    ).foreach(wanted => withClue(wanted)(verdictOf(plain, wanted) shouldBe Different))
  }

  behavior of "MappingComparator.probedVerdictOf (TF-4 D3)"

  it should "judge what Elasticsearch stored, on the keys asked and the keys it added" in {
    val asked =
      typeless("""{"properties":{"id":{"type":"keyword","index":true},"n":{"type":"integer"}}}""")
    // the default dropped on both sides: equal
    MappingComparator.probedVerdictOf(typeless(plain), typeless(plain), asked) shouldBe Equal
    // a root key the probe carries and the index does not: in place
    MappingComparator.probedVerdictOf(
      typeless(plain),
      typeless(s"""{"properties":$fields,"date_detection":true}"""),
      asked
    ) shouldBe RootOnly(Seq("date_detection"), """{"date_detection":true}""")
  }

  behavior of "MappingComparator.isMappingDifferent"

  it should "keep its answers: true for a difference, false otherwise" in {
    MappingComparator.isMappingDifferent(plain, plain) shouldBe false
    MappingComparator.isMappingDifferent(
      plain,
      """{"properties":{"id":{"type":"keyword"}}}"""
    ) shouldBe
    true
    MappingComparator.isMappingDifferent(
      plain,
      s"""{"properties":$fields,"dynamic":"strict"}"""
    ) shouldBe
    true
    // a key only the index carries, unless asked
    val current = s"""{"properties":$fields,"dynamic":"strict"}"""
    MappingComparator.isMappingDifferent(current, plain) shouldBe false
    MappingComparator.isMappingDifferent(current, plain, Set("dynamic")) shouldBe true
  }

  behavior of "MappingConverter.typeless"

  it should "unwrap _doc after the other root keys, and leave anything else as it is" in {
    MappingConverter.typeless(s"""{"_doc":{"properties":$fields}}""", "8.18.3") shouldBe plain
    MappingConverter.typeless(plain, "8.18.3") shouldBe plain
    MappingConverter.typeless("[]", "8.18.3") shouldBe "[]"
    MappingConverter.typeless("not json", "8.18.3") shouldBe "not json"
  }

  behavior of "MappingConverter.holdsCoreFieldMeta (TF-4 F1)"

  // #292: the comparison reads no version exactly where the step below 7.6 changes nothing
  it should "say true exactly where withoutCoreFieldMeta below 7.6 changes the mapping" in {

    /** A mapping whose one field `d` is `json`. */
    def field(json: String): String = s"""{"properties":{"d":$json}}"""
    val population = Seq(
      (plain, false),
      (field("""{"type":"date","meta":{"sql_type":"TIMESTAMP"}}"""), true),
      (field("""{"type":"date","meta":{"owner":"me"}}"""), false),
      (field("""{"type":"date","meta":{"owner":"me","sql_type":"DATE"}}"""), true),
      (field("""{"type":"date","meta":{}}"""), true),
      (field("""{"type":"date","meta":"x"}"""), false),
      // an object field's field, a multi-field, a `_doc` type's field
      (field("""{"properties":{"x":{"type":"date","meta":{"sql_format":"x"}}}}"""), true),
      (
        field("""{"type":"text","fields":{"r":{"type":"keyword","meta":{"sql_type":"x"}}}}"""),
        true
      ),
      ("""{"_doc":{"properties":{"d":{"meta":{"sql_list_depths":"1"}}}}}""", true),
      // a root `_meta` is no field's
      ("""{"_meta":{"sql_type":"x"},"properties":{"d":{"type":"date"}}}""", false)
    )
    population.foreach { case (json, holds) =>
      val root = mapper.readTree(json).asInstanceOf[ObjectNode]
      withClue(s"$json ") {
        MappingConverter.holdsCoreFieldMeta(root) shouldBe holds
        (MappingConverter.withoutCoreFieldMeta(root, "7.5.2") != root) shouldBe holds
      }
    }
  }
}
