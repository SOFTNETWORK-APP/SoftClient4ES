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

import app.softnetwork.elastic.client.result.{
  ElasticError,
  ElasticFailure,
  ElasticResult,
  ElasticSuccess,
  QueryResult,
  QueryStream
}
import app.softnetwork.elastic.sql.query.Statement

/** A regular expression Elasticsearch refused to run in a script, or stopped, with the way out.
  *
  * Elasticsearch names a setting of `elasticsearch.yml` only, which who writes a statement seldom
  * owns. Its own answer is read, never its version: `script.painless.regex.enabled` is `false` by
  * default on 6.8 and on the first 7.x, and set by its operator on any major, so a cluster that
  * runs the expression is never refused, and one that does not is explained whatever its major.
  */
private[client] object ScriptRegexFailure {

  private val explanations: Seq[(String, String)] = Seq(
    "Regexes are disabled" ->
    ("This cluster runs no regular expression in a script (script.painless.regex.enabled is " +
    "false, the default of Elasticsearch 6 and of the first 7.x), and REGEXP_LIKE needs one, as " +
    "LIKE and RLIKE over a function do. In a WHERE, use RLIKE over a KEYWORD column: it is an " +
    "index query, and compares its pattern with the whole value, so REGEXP_LIKE(name, 'smith') " +
    "is name RLIKE '.*smith.*'"),
    "Regular expression considered too many characters" ->
    ("The regular expression of this statement reads a value more often than this cluster allows " +
    "(script.painless.regex.limit-factor, 6 readings per character by default). Start the " +
    "pattern with ^ if it can, write a long alternation as several REGEXP_LIKE joined by OR, " +
    "or, in a WHERE, use RLIKE over a KEYWORD column, an index query with no such limit: it " +
    "compares its pattern with the whole value, so REGEXP_LIKE(name, 'smith') is " +
    "name RLIKE '.*smith.*'")
  )

  /** `failure` explained, once: the text is read in its message, its causes and what it suppressed
    * -- the REST clients hang the reason of a shard under "all shards failed". Bounded, a chain can
    * be cyclic.
    */
  private def explanationOf(failure: Throwable): Option[String] = {
    def mentions(t: Throwable, text: String, depth: Int): Boolean =
      t != null && depth > 0 &&
      (Option(t.getMessage).exists(_.contains(text)) ||
      t.getSuppressed.exists(mentions(_, text, depth - 1)) ||
      mentions(t.getCause, text, depth - 1))
    explanations.collectFirst {
      case (text, explanation)
          if mentions(failure, text, depth = 10) &&
            !Option(failure.getMessage).exists(_.contains(explanation)) =>
        s"$explanation. Elasticsearch said: ${failure.getMessage}"
    }
  }

  /** `result` of `statement`, its failure explained. A stream fails once it runs, so it explains
    * its own; only the stream of a statement that can hold a regular expression is touched (`LIKE`,
    * `RLIKE`, `REGEXP_LIKE`).
    */
  def explained(statement: Statement, result: ElasticResult[QueryResult])(
    statusOf: Throwable => Option[Int]
  ): ElasticResult[QueryResult] =
    result match {
      case ElasticFailure(error) =>
        explanationOf(error).map(m => ElasticFailure(error.copy(message = m))).getOrElse(result)
      case ElasticSuccess(streamed: QueryStream) if statement.sql.toUpperCase.contains("LIKE") =>
        ElasticSuccess(
          streamed.copy(stream =
            streamed.stream.mapError(
              Function.unlift((t: Throwable) =>
                explanationOf(t).map(m =>
                  ElasticError(message = m, cause = Some(t), statusCode = statusOf(t))
                )
              )
            )
          )
        )
      case _ => result
    }
}
