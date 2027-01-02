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

package app.softnetwork.elastic.sql

import java.util.regex.{Matcher, Pattern, PatternSyntaxException}

import scala.annotation.tailrec
import scala.util.control.NonFatal

/** A pattern no script can hold, found when the statement is rendered: the parser refuses the
  * others, but it does not see the value of a `?`, nor that a `CASE` reads a column in a script.
  * The statement is at fault, so who runs it answers a 400.
  */
private[elastic] final class UnreadablePattern(message: String)
    extends IllegalArgumentException(message)

/** A Java regular expression as the `/…/` literal of a Painless script: the only form in which
  * Painless takes one (it allows no `Pattern.compile`).
  *
  * 🔴 The pattern is the user's text inside a script. A literal ends at its first `/` that no
  * backslash escapes, and holds no line feed, so [[literal]] writes every `/` as `\/` and every
  * line end by its code, reads the pattern one escape at a time -- the backslash of `\\` escapes
  * nothing after it -- and refuses a pattern whose last backslash would escape the closing `/`.
  * Nothing else is rewritten: a pattern with no such character keeps its bytes.
  */
private[sql] object RegexLiteral {

  private val DanglingBackslash: String =
    "it ends with a backslash that escapes nothing; to match a backslash, write \\\\\\\\: a " +
    "string literal reads \\\\ as one"

  /** An inline flag group that turns `x` on: white space and comments are then ignored. */
  private val IgnoringSpaces: Pattern =
    Pattern.compile("\\(\\?[a-zA-Z]*x[a-zA-Z]*(?:-[a-zA-Z]*)?[:)]")

  private def isLineEnd(c: Char): Boolean = c.toInt match {
    case 0x0a | 0x0d | 0x85 | 0x2028 | 0x2029 => true
    case _                                    => false
  }

  private def isSpecial(c: Char): Boolean = c == '/' || isLineEnd(c)

  private def byCode(c: Int): String = "\\" + "u%04X".format(c)

  private def escaped(c: Char): String = if (c == '/') "\\/" else byCode(c.toInt)

  /** Why `pattern` is refused when its last backslash escapes nothing: no engine reads it, neither
    * Java nor the `regexp` query of Elasticsearch.
    */
  def dangling(pattern: String): Option[String] =
    if (pattern.reverseIterator.takeWhile(_ == '\\').size % 2 == 1) Some(DanglingBackslash)
    else None

  /** `pattern` between its slashes, followed by `flags`, or why it cannot be written. Its syntax is
    * not checked: Elasticsearch compiles it ([[find]] checks it first).
    */
  def literal(pattern: String, flags: String = ""): Either[String, String] = {
    val n = pattern.length
    val out = new StringBuilder(n + 8).append('/')
    // between `\Q` and `\E` a backslash is a character of the text
    var quoted = false
    var ignoringSpaces = false
    var lineEnd = false
    var refusal: Option[String] = None
    var i = 0
    while (i < n && refusal.isEmpty) {
      val c = pattern.charAt(i)
      if (quoted) {
        if (pattern.startsWith("\\E", i)) {
          out.append("\\E")
          quoted = false
          i += 2
        } else {
          if (isSpecial(c)) out.append("\\E").append(escaped(c)).append("\\Q")
          else out.append(c)
          i += 1
        }
      } else if (c == '\\') {
        if (i + 1 == n) refusal = Some(DanglingBackslash)
        else {
          val e = pattern.charAt(i + 1)
          if (e == 'c' && i + 2 < n) {
            // `\cX`, a control character: X is taken as it is, even a slash
            val x = pattern.charAt(i + 2)
            if (x == '\\') refusal = Some("it holds \\c before a backslash; write \\x1C")
            else if (isSpecial(x)) out.append(byCode(x ^ 64))
            else out.append("\\c").append(x)
            i += 3
          } else {
            if (isSpecial(e)) out.append(escaped(e)) else out.append('\\').append(e)
            quoted = e == 'Q'
            i += 2
          }
        }
      } else {
        if (c == '(' && !ignoringSpaces)
          ignoringSpaces = IgnoringSpaces.matcher(pattern).region(i, n).lookingAt()
        if (isSpecial(c)) {
          lineEnd = lineEnd || isLineEnd(c)
          out.append(escaped(c))
        } else out.append(c)
        i += 1
      }
    }
    // under the flag `x` a line end matches nothing and ends a comment: its code would do neither
    if (ignoringSpaces && lineEnd)
      refusal = Some("it holds a line end beside the inline flag x; write it on one line")
    if (quoted) out.append("\\E")
    // `//` opens a comment
    if (n == 0) out.append("(?:)")
    refusal.toLeft(out.append('/').append(flags).toString)
  }

  /** The names of the POSIX classes, and Java's. */
  private val PosixNames: Map[String, String] = Map(
    "alnum"  -> "Alnum",
    "alpha"  -> "Alpha",
    "ascii"  -> "ASCII",
    "blank"  -> "Blank",
    "cntrl"  -> "Cntrl",
    "digit"  -> "Digit",
    "graph"  -> "Graph",
    "lower"  -> "Lower",
    "print"  -> "Print",
    "punct"  -> "Punct",
    "space"  -> "Space",
    "upper"  -> "Upper",
    "xdigit" -> "XDigit"
  )

  /** What tells where a class of characters opens and ends, and where the flag `i` holds: a quoted
    * text, an escape, a POSIX class (its `^`, its name), a `[` with the `]` that is a character
    * right after it, a `]`, an inline group of flags (those it turns on, those it turns off, its
    * `:` or its `)`), a parenthesis.
    */
  private val ClassElement =
    ("""(?s)\\Q.*?(?:\\E|\z)|\\c?.|\[:(\^?)([^:\]]*):\]|\[\^?\]?|\]|""" +
      """\(\?([a-zA-Z]*)(?:-([a-zA-Z]*))?([:)])|\(|\)""").r

  private def javaClass(name: String, negated: Boolean, anyCase: Boolean): Option[String] =
    if (name == "word") Some(if (negated) "\\W" else "\\w")
    else {
      // in any case an upper-case letter is a letter, and not every version of Java reads
      // `\p{Upper}` so under the flag `i`
      val anyLetter = anyCase && (name == "upper" || name == "lower")
      PosixNames
        .get(if (anyLetter) "alpha" else name)
        .map(java => (if (negated) "\\P{" else "\\p{") + java + "}")
    }

  /** `pattern`, each POSIX class (`[:alpha:]`) it holds between the brackets of a class of
    * characters in the spelling of Java, which reads it as a set of its letters and matches
    * something else without an error. Outside those brackets it is that set for every engine.
    */
  private def withJavaClasses(pattern: String, anyCase: Boolean): Either[String, String] =
    if (!pattern.contains("[:")) Right(pattern)
    else {
      var depth = 0
      var unknown: Option[String] = None
      // of each group open here, the innermost first: does the case not count?
      var caseless = List(anyCase)
      val written = ClassElement.replaceAllIn(
        pattern,
        m => {
          val element = m.matched
          val java =
            if (m.group(2) != null) {
              if (depth == 0) element
              else
                javaClass(
                  m.group(2),
                  negated = m.group(1).nonEmpty,
                  anyCase = caseless.head
                ).getOrElse {
                  unknown = unknown.orElse(Some(element))
                  element
                }
            } else if (depth == 0 && element.startsWith("(")) {
              val off = Option(m.group(4)).exists(_.contains("i"))
              val on = Option(m.group(3)).exists(_.contains("i"))
              val here = !off && (on || caseless.head)
              // `(?i)` holds to the end of the group it stands in, any other opens one
              caseless = here :: (if (m.group(5) == ")") caseless.tail else caseless)
              element
            } else if (depth == 0 && element == ")") {
              if (caseless.tail.nonEmpty) caseless = caseless.tail
              element
            } else {
              if (element.startsWith("[")) depth += 1
              else if (element == "]" && depth > 0) depth -= 1
              element
            }
          Matcher.quoteReplacement(java)
        }
      )
      unknown
        .map { name =>
          val names = (PosixNames.keys.toSeq :+ "word").sorted.mkString(", ")
          s"$name is no class of characters; the classes are $names"
        }
        .toLeft(written)
    }

  /** Why Java refuses `pattern`, if it does. */
  private def syntaxError(pattern: String, flags: String): Option[String] =
    try {
      Pattern.compile(
        pattern,
        flags.foldLeft(0) {
          case (all, 'i') => all | Pattern.CASE_INSENSITIVE
          case (all, 'u') => all | Pattern.UNICODE_CASE
          case (all, 's') => all | Pattern.DOTALL
          case (all, 'm') => all | Pattern.MULTILINE
          case (all, _)   => all
        }
      )
      None
    } catch {
      case e: PatternSyntaxException => Some(e.getDescription)
      case _: StackOverflowError     => Some("it is nested too deeply")
      case NonFatal(e)               => Some(String.valueOf(e.getMessage))
    }

  /** A leading `.*` says nothing of a PARTIAL match -- the rest matches where it matched after it
    * -- and makes a value that does not match be read again from each of its characters, where
    * Elasticsearch stops a script after 6 readings per character
    * (`script.painless.regex.limit-factor`). A possessive `.*+` is not one.
    */
  @tailrec
  private def withoutLeadingAny(pattern: String): String =
    if (pattern.startsWith(".*") && !pattern.startsWith(".*+"))
      withoutLeadingAny(pattern.substring(if (pattern.startsWith(".*?")) 3 else 2))
    else pattern

  /** Java ends a line at a carriage return and at three other characters too, where SQL's engines
    * know the line feed alone: `a.b` is in `a\rb`. Its flag `d` does as they do, for `.`, `^` and
    * `$`; Painless has no letter for it, so it opens the pattern that holds one of them.
    */
  private def withLineFeedOnly(pattern: String): String =
    if (pattern.exists(c => c == '.' || c == '^' || c == '$')) "(?d)" + pattern else pattern

  /** `pattern` as the literal of a match of the whole value (Painless's `==~`), or why it cannot be
    * written. Its syntax is not checked: Elasticsearch compiles it.
    */
  def whole(pattern: String): Either[String, String] =
    withJavaClasses(pattern, anyCase = false).flatMap(literal(_))

  /** `pattern` as the literal of a partial match (Painless's `=~`), or why it is refused. What Java
    * does not read is refused before any request; a class and a line end, which it reads otherwise
    * than SQL, are written in its own spelling. [[literal]] writes last, whatever was rewritten.
    */
  def find(pattern: String, flags: String): Either[String, String] =
    for {
      java    <- withJavaClasses(pattern, anyCase = flags.contains("i"))
      written <- literal(withLineFeedOnly(withoutLeadingAny(java)), flags)
      _       <- syntaxError(java, flags).toLeft(())
    } yield written
}
