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

package app.softnetwork.elastic.sql.query

import app.softnetwork.elastic.sql.operator.{AND, EQ}
import app.softnetwork.elastic.sql.schema.{mergedInnerResultWindow, Schema}
import app.softnetwork.elastic.sql.{
  asString,
  renderName,
  Alias,
  Expr,
  Identifier,
  NamePart,
  Source,
  Token,
  TokenRegex,
  Updateable
}

import scala.annotation.tailrec
import scala.collection.immutable.ListMap
import scala.util.Try

case object From extends Expr("FROM") with TokenRegex

sealed trait JoinType extends TokenRegex

case object InnerJoin extends Expr("INNER") with JoinType

// ANSI SQL allows the optional `OUTER` keyword after LEFT / RIGHT / FULL — `LEFT OUTER JOIN`
// is the same as `LEFT JOIN`. The `words` override extends the parser-side regex to accept
// both forms while keeping the SQL round-trip rendering (`sql` value) on the short form.
// Longer alternatives come first so regex alternation prefers them on longest-match.
case object LeftJoin extends Expr("LEFT") with JoinType {
  override def words: List[String] = List("LEFT\\s+OUTER", "LEFT")
}

case object RightJoin extends Expr("RIGHT") with JoinType {
  override def words: List[String] = List("RIGHT\\s+OUTER", "RIGHT")
}

case object FullJoin extends Expr("FULL") with JoinType {
  override def words: List[String] = List("FULL\\s+OUTER", "FULL")
}

case object CrossJoin extends Expr("CROSS") with JoinType

case object On extends Expr("ON") with TokenRegex

case class JoinKey(table: String, tableAlias: String, field: String) extends Token {
  def sql: String = s"$tableAlias.$field"
  lazy val key: String = s"${table}_$field"
}

object JoinKey {
  def apply(identifier: Identifier): Option[JoinKey] = {
    identifier.table match {
      case Some(ta) if identifier.name.nonEmpty =>
        Some(JoinKey(ta, identifier.tableAlias.getOrElse(ta), identifier.name))
      case _ => None
    }
  }
}

case class JoinKeyMatch(left: JoinKey, right: JoinKey) extends Token {
  def sql: String = s"${left.sql} = ${right.sql}"

  lazy val joinKeys: Seq[JoinKey] = Seq(left, right)
}

object JoinKeyMatch {
  def apply(expression: Expression): Option[JoinKeyMatch] = {
    if (expression.operator != EQ) return None
    (expression.identifier, expression.maybeValue) match {
      case (leftId: Identifier, Some(rightId: Identifier)) =>
        (JoinKey(leftId), JoinKey(rightId)) match {
          case (Some(leftKey), Some(rightKey)) =>
            Some(JoinKeyMatch(leftKey, rightKey))
          case _ => None
        }
      case _ => None
    }
  }
}

case class On(criteria: Criteria) extends Updateable {
  override def sql: String = s" $On $criteria"
  def update(request: SingleSearch): On = this.copy(criteria = criteria.update(request))

  private def extractJoinKeyMatches(criteria: Criteria): Seq[JoinKeyMatch] = {
    criteria match {
      case e: Expression if e.operator == EQ => JoinKeyMatch(e).toSeq
      case p: Predicate if p.operator == AND =>
        extractJoinKeyMatches(p.leftCriteria) ++ extractJoinKeyMatches(p.rightCriteria)
      case _ => Seq.empty
    }
  }

  /* Extracted join keys from the ON criteria */
  lazy val joinKeyMatches: Seq[JoinKeyMatch] = extractJoinKeyMatches(criteria)

  private def validateOnCriteria(criteria: Criteria): Either[String, Unit] = {
    criteria match {
      case e: Expression if e.operator == EQ =>
        if (e.identifier.name.isEmpty) Left(s"ON clause $this identifier cannot be empty")
        else if (e.identifier.functions.nonEmpty)
          Left(s"ON clause $this cannot use functions in equality expressions")
        else if (e.maybeNot.isDefined)
          Left(s"ON clause $this cannot use NOT operator in equality expressions")
        else if (e.maybeValue.isEmpty)
          Left(s"ON clause $this equality expressions must compare two identifiers")
        else {
          e.maybeValue.get match {
            case id: Identifier =>
              if (id.name.isEmpty)
                Left(s"ON clause $this identifier cannot be empty")
              else if (id.functions.nonEmpty)
                Left(s"ON clause $this cannot use functions in equality expressions")
              else Right(())
            case _ => Left(s"ON clause $this equality expressions must compare two identifiers")
          }
        }
      case p: Predicate =>
        p.operator match {
          case AND =>
            for {
              _ <- validateOnCriteria(p.leftCriteria)
              _ <- validateOnCriteria(p.rightCriteria)
            } yield ()
          case _ => Left(s"ON clause $this must use AND predicate operator")
        }
      case _ => Left(s"ON clause $this must use either equality operator or AND predicate")
    }
  }

  override def validate(): Either[String, Unit] = {
    for {
      _ <- super.validate()
      _ <- criteria.validate()
      _ <- validateOnCriteria(criteria)
    } yield ()
  }
}

case object Join extends Expr("JOIN") with TokenRegex

sealed trait Join extends Updateable {
  def source: Source
  def joinType: Option[JoinType]
  def on: Option[On]
  def alias: Option[Alias]
  override def sql: String =
    s" ${asString(joinType)} $Join $source${asString(alias)}${asString(on)}"

  override def update(request: SingleSearch): Join

  /** The ON requirement lives on `StandardJoin` alone (story 21.2 AD-7).
    *
    * This method used to carry a `joinType.isDefined && on.isEmpty && joinType.get != CrossJoin`
    * arm, and that predicate was unsatisfiable for EVERY input, before and after AD-7: `Unnest`
    * fixes `joinType = None` so `joinType.isDefined` is never true for it, and `StandardJoin`
    * overrides `validate` and returns on its own `on` match before delegating here, so by the time
    * this runs either `on` is defined or the join is a CROSS JOIN. AD-7 made the exemption real by
    * reproducing it in `StandardJoin.validate`; the copy here was left behind as dead code and is
    * deleted rather than kept as a second, unreachable statement of the same rule.
    */
  override def validate(): Either[String, Unit] = source.validate()
}

case object Unnest extends Expr("UNNEST") with TokenRegex

case class Unnest(
  identifier: Identifier,
  limit: Option[Limit],
  alias: Option[Alias] = None,
  parent: Option[Unnest] = None
) extends Source
    with Join {
  override def sql: String = s"$Join $Unnest($identifier)${asString(alias)}"
  def update(request: SingleSearch): Unnest = {
    val updated = this.copy(
      identifier = identifier.withNested(true).update(request),
      limit = limit.orElse(request.limit)
    )
    updated.identifier.tableAlias match {
      case Some(alias) if updated.identifier.nested =>
        request.unnests.get(alias) match {
          case Some(parent) /*if parent.path != updated.path*/ =>
            val unnest = updated.copy(parent = Some(parent))
            request.unnests += unnest.alias.map(_.alias).getOrElse(unnest.name) -> unnest
            return unnest
          case _ =>
        }
      case _ =>
    }
    updated
  }

  override val name: String = {
    val parts = identifier.name.split('.')
    if (parts.length <= 1) identifier.name
    else parts.tail.mkString(".")
  }

  def innerHitsName: String = alias.map(_.alias).getOrElse(name)

  def path: String = parent match {
    case Some(p) => s"${p.path}.$name"
    case None    => name
  }

  override def source: Source = identifier

  override def joinType: Option[JoinType] = None

  override def on: Option[On] = None

  override def validate(): Either[String, Unit] =
    for {
      _ <- super.validate()
      _ <-
        if (identifier.name.contains('.')) Right(())
        else Left(s"UNNEST identifier $identifier must be a nested field")
    } yield ()

}

case class StandardJoin(
  source: Source,
  joinType: Option[JoinType], // INNER JOIN by default
  on: Option[On],
  alias: Option[Alias] = None,
  /** The JOIN source as the ordered part list the statement wrote — same contract as `Table.parts`
    * (#85, story 21.2 AD-1/AD-5). Empty for a programmatic construction.
    */
  parts: Seq[NamePart] = Nil
) extends Join {

  /** The full dotted reference, un-quoted — the alias-map key when a bare name is ambiguous (AD-6).
    * Equals `source.name` whenever the reference carries no qualifier.
    */
  lazy val qualifiedName: String = Table.qualifiedName(parts, source.name)

  /** Overridden because `Join.sql` renders `$source` through `Identifier.sql`, which quotes per
    * dot-separated part (story 21.2 AD-5). A JOIN source is a TABLE name, whose dots are literal,
    * so it takes `Table.render` — the same whole-lexeme rule the FROM side uses.
    */
  override def sql: String = {
    // Story 22.1 — a DERIVED source carries its OWN alias and its own parenthesised render
    // (`Table.render` would emit the bare correlation name and drop the whole subquery).
    val ref = source match {
      case d: DerivedTable => d.sql
      case _               => s"${Table.render(parts, source.name)}${asString(alias)}"
    }
    s" ${asString(joinType)} $Join $ref${asString(on)}"
  }

  override def update(request: SingleSearch): StandardJoin = {
    // The source of a JOIN is a TABLE name, not a column expression — `Identifier.update`
    // would treat the bare table name as `alias.column` and strip the (nonexistent) column
    // part, leaving `name=""`. Only the ON clause needs to be updated for column resolution.
    this.copy(on = on.map(_.update(request)))
  }

  /** 🔴 FIX (story 21.2 AD-7) — the ON requirement now honours the `CrossJoin` exemption that
    * `Join.validate` has always carried but could never reach. This arm returned BEFORE
    * `Join.validate` ran, so `SELECT o.id FROM orders o CROSS JOIN customers c` was rejected with
    * *"Standard JOIN CROSS JOIN customers AS c requires an ON clause"* while the exemption sat
    * there as dead code.
    *
    * `joinType.contains(CrossJoin)`, never `on.isEmpty` alone: a bare `JOIN x` with no ON
    * (`joinType = None`) must STAY rejected, and `Join.validate`'s own guard skips it
    * (`joinType.isDefined` is false there), so this arm is its only rejection.
    */
  override def validate(): Either[String, Unit] = {
    for {
      // Story 22.1 AD-1, ENFORCED rather than narrated: a derived JOIN source OWNS its alias, so a
      // programmatic `StandardJoin(derived, …, alias = Some(y))` would bind `y` in `joinReferences`
      // while `sql` renders the derived table's own alias — one reference, two names.
      _ <- source match {
        case d: DerivedTable if alias.nonEmpty || parts.nonEmpty =>
          Left(
            s"A derived table owns its alias: the JOIN of '${d.name}' must carry no separate " +
            "alias and no qualifier parts"
          )
        case _ => Right(())
      }
      _ <- on match {
        case Some(o)                              => o.validate()
        case None if joinType.contains(CrossJoin) => Right(()) // CROSS JOIN needs no ON clause
        case None => Left(s"Standard JOIN $this requires an ON clause")
      }
      _ <- super.validate()
    } yield ()
  }
}

/** A derived table — a parenthesised query used as a table reference (SQL-92 §7.6, `<derived table>
  * ::= <table subquery>`, always followed by a `<correlation name>`). Story 22.1.
  *
  * `name` IS the correlation name. That is not a shortcut: in the OUTER scope a derived table is
  * known ONLY by its alias, so `From.tableAliases`' `table -> alias` binding collapses to `alias ->
  * alias`, `Identifier.table` becomes the alias, and every consumer that keys on a source name
  * (`aliasKey`, `joinSourceKeys`, `aliasesToTable`, `Identifier.update`'s resolution,
  * `TemporalLiterals`' join-leg guard) works with no new arm. A synthetic or empty name was
  * rejected: an empty `Identifier.name` already means "a literal" in this AST, and a synthesised
  * alias would make the rendered text differ from the input.
  *
  * `query` is a `DqlStatement` rather than a `SearchStatement` because the body may be a FROM-less
  * SELECT (`FromlessSelect` is a `DqlStatement`, #251) — Tableau's connection probe is exactly
  * `FROM (SELECT 1 AS COL) AS SUBQUERY`. The grammar produces only `SearchStatement |
  * FromlessSelect`; `validate()` rejects any other kind a programmatic construction could inject.
  *
  * 🔴 `SingleSearch.sources` yields this ALIAS for a derived table. It is NOT an index name, and
  * nothing in core may hand it to Elasticsearch: `SearchApi.resolveWithSchema` refuses a
  * closure-shaped statement before any router sees it, and `CoreDqlExtension` refuses it at the
  * gateway. A consumer OUTSIDE core that reads `sources` / `from.tables.head.name` as an index —
  * arrow's `JoinPlanner` does today — is the story-22.4 hand-off, guarded meanwhile by the loud arm
  * this story adds there.
  */
case class DerivedTable(
  query: DqlStatement,
  alias: Alias,
  /** Story 22.5 — `Some(part)` when this derived table is a CTE REFERENCE substituted out of the
    * statement's WITH list; `part` is the CTE's name exactly as written. `None` for a literal
    * `(SELECT …) AS x`.
    *
    * A RENDER MARKER and nothing more: every resolver, scope check, guard and planner reads `query`
    * / `alias` / `outputNames` exactly as it does for a literal derived table — that is the whole
    * point of "a CTE reference IS a derived table" and is why this story adds no consumer arm
    * anywhere.
    */
  cte: Option[NamePart] = None
) extends Source {

  override val name: String = alias.alias

  /** `(<body>) AS <alias>` — the body through its OWN `.sql`, so nesting, `UNION ALL` and the
    * FROM-less form all round-trip by construction. `Alias.sql` already carries the leading ` AS `
    * and re-quotes a quoted alias with the canonical double quote (story 21.1 AD-1).
    *
    * For a CTE REFERENCE the render is the CTE NAME, plus ` AS <alias>` only when the statement
    * gave the reference an alias of its own. `SingleSearch.sql` re-emits the WITH list, so this is
    * what makes `Parser(stmt.sql) == Right(stmt)` hold WITHOUT expanding the statement — an
    * expanded render would be persisted by `MaterializedViewExtension` and re-parsed as a DIFFERENT
    * statement (an unreferenced CTE beside a literal derived table).
    */
  override def sql: String = cte match {
    case Some(part) =>
      val ref = renderName(Seq(part), part.value)
      if (alias.alias == part.value) ref else s"$ref$alias"
    case None => s"(${query.sql})$alias"
  }

  /** The body is its OWN scope. Nothing in it is resolved against the enclosing statement here:
    * that would be SQL:1999 `LATERAL`, which `SingleSearch.validate()` rejects by name. The inner
    * statement was already `.update()`-d by `Parser.single` when it was parsed.
    */
  def update(request: SingleSearch): DerivedTable = this

  /** The output column names an OUTER reference may name — `Field.outputName` per SELECT item (the
    * alias when there is one, else the source field), i.e. the SAME derivation `SearchApi` uses for
    * a result row.
    *
    * `None` means the projection cannot be enumerated and the derived table is OPAQUE: a bare
    * `SELECT *` (no schema is attached at parse time and this story never guesses a field), or a
    * body kind the grammar cannot build. A `UNION ALL` body takes the FIRST branch's names, which
    * is what SQL specifies for a set operation's column names.
    */
  lazy val outputNames: Option[Seq[String]] = query match {
    case s: SingleSearch   => DerivedTable.projected(s)
    case m: MultiSearch    => m.requests.headOption.flatMap(DerivedTable.projected)
    case f: FromlessSelect => Some(f.columnNames)
    case _                 => None
  }

  override def validate(): Either[String, Unit] =
    for {
      _ <-
        if (alias.alias.isEmpty) Left("A derived table requires a non-empty alias")
        else Right(())
      // `Parser.single` runs `.update()` inside its action but `Parser.apply` validates the
      // TOP-LEVEL statement only, so an inner GROUP BY / HAVING / ORDER BY rule would be silently
      // skipped one nesting level down — the #253 family, one level in.
      _ <- query match {
        case s: SearchStatement => s.validate()
        case f: FromlessSelect  => f.validate()
        case other =>
          Left(s"A derived table body must be a SELECT, got ${other.getClass.getSimpleName}")
      }
    } yield ()
}

object DerivedTable {

  /** A column a derived table's body projects WITHOUT an alias is named by its SHORT name — the
    * last part of the column reference, as SQL names a column reference: `item.product` (an UNNEST
    * column) is `product`, `o.address.city` is `city`. A qualified top-level column (`o.id`)
    * already carries its short name, and an aliased column keeps its alias.
    *
    * The name is given as an ALIAS on the body's own SELECT item, not only to [[outputNames]]: the
    * body executes from its RENDER (the relational engine hands `query.sql` to the gateway), so the
    * keys of the rows it returns are the output names of the RE-PARSED body. Declaring a name the
    * render does not carry is the defect this closes: `item.product` was declared `product` while
    * every row carried `item.product`, so `SELECT *` grew an all-NULL `product` column and
    * `UPPER(product)` answered NULL with HTTP 200. The alias is emitted QUOTED so that it re-parses
    * whatever the column is called — a bare alias cannot be a reserved word (`count`, `day`), a
    * quoted one can.
    *
    * Two columns of one body named alike through this rule (`t.id` and `item.id` are both `id`) are
    * REFUSED with a message asking for an alias: a row is keyed by column name, so one of the two
    * would be lost. The comparison is case-insensitive, like every derived-column match
    * (`SubqueryScope.projects`), and runs over the SEQUENCE of names — a map would already have
    * collapsed the duplicate it is looking for.
    *
    * Applied where a body becomes a derived table's body: `FromParser.derivedTable` and a CTE
    * definition (whose body every reference substitutes). `owner` opens the refusal (`Derived table
    * 'd'`, `CTE 'monthly'`).
    */
  def withShortNames(body: DqlStatement, owner: String): Either[String, DqlStatement] =
    body match {
      case s: SingleSearch => shortNamed(s, owner)
      case m: MultiSearch  =>
        // EVERY branch: a `UNION ALL` body executes branch by branch, and a branch keeping
        // `item.product` beside a first branch named `product` would disagree on the column.
        m.requests
          .foldLeft(Right(Vector.empty): Either[String, Vector[SingleSearch]]) {
            case (left @ Left(_), _) => left
            case (Right(done), b)    => shortNamed(b, owner).map(done :+ _)
          }
          .map { branches =>
            if (branches.zip(m.requests).forall { case (a, b) => a eq b }) m
            else m.copy(requests = branches)
          }
      case other => Right(other) // a FROM-less body names no column
    }

  /** The short name of a SELECT item that takes one: a plain column reference (no function, no
    * alias) whose output name is a dotted path. `*` is never a name.
    */
  private def shortNameOf(f: Field): Option[String] =
    if (f.fieldAlias.nonEmpty || f.identifier.functions.nonEmpty || f.identifier.name.isEmpty)
      None
    else {
      val n = f.outputName
      val dot = n.lastIndexOf('.')
      if (dot < 0) None
      else Some(n.substring(dot + 1)).filter(s => s.nonEmpty && s != "*")
    }

  private def shortNamed(s: SingleSearch, owner: String): Either[String, SingleSearch] = {
    val named: Seq[(Field, Boolean)] = s.select.fields.map { f =>
      shortNameOf(f) match {
        case Some(short) => (f.copy(fieldAlias = Some(Alias(short, quoted = true))), true)
        case None        => (f, false)
      }
    }
    if (!named.exists(_._2)) Right(s)
    else {
      val names = named.map(_._1.outputName)
      def same(n: String): Seq[Int] = names.indices.filter(i => names(i).equalsIgnoreCase(n))
      named.zipWithIndex.collectFirst {
        case ((f, true), _) if same(f.outputName).size > 1 => same(f.outputName)
      } match {
        case Some(clashing) =>
          val written = clashing.map(i => s.select.fields(i).identifier.sql.trim)
          val renamed = clashing.filter(named(_)._2).last
          val original = s.select.fields(renamed)
          Left(
            s"$owner projects two columns named '${names(renamed)}' " +
            s"(${written.mkString(", ")}): alias one of them, e.g. " +
            s"${original.identifier.sql.trim} AS ${original.outputName.replace('.', '_')}"
          )
        case None =>
          Right(s.copy(select = s.select.copy(fields = named.map(_._1))).update())
      }
    }
  }

  /** SCHEMA-6 (D10) -- the table a derived table's body projects, each column typed as the
    * projection item of the body that projects it ([[MultiSearch.fieldType]], the result schema's
    * and the set operations' rule, #292), built by [[MultiSearch.columnOf]] and named by the body's
    * output names: a `UNION ALL` body's columns typed over its branches
    * ([[MultiSearch.columnTypes]], `Left` when the body is refused) under its first branch's names;
    * a FROM-less body's items.
    *
    * `Right(None)` for an OPAQUE body, whose columns stay `ANY` (R-7): a bare `SELECT *` (no
    * projection to type), a JOIN or several tables. The body is typed as it is: attach its own
    * sources first ([[attach]]).
    */
  private[elastic] def typedSchema(dt: DerivedTable): Either[String, Option[Schema]] = {
    def single(s: SingleSearch): Option[Seq[(String, MultiSearch.SetOperationType)]] =
      if (
        s.from.tables.size != 1 ||
        s.from.tables.exists(_.joins.exists(_.isInstanceOf[StandardJoin])) ||
        s.select.fields.exists(bareStar)
      ) None
      else
        projected(s).map(names => names.zip(s.select.fields.map(f => MultiSearch.fieldType(f, s))))
    val columns: Either[String, Option[Seq[(String, MultiSearch.SetOperationType)]]] =
      dt.query match {
        case s: SingleSearch => Right(single(s))
        case m: MultiSearch =>
          m.requests.headOption
            .filterNot(_.select.fields.exists(bareStar))
            .flatMap(projected) match {
            case Some(names) =>
              MultiSearch
                .columnTypes(m.requests, m.resolvedOperators)
                .map(typed =>
                  if (typed.size == names.size) Some(names.zip(typed.map(_.result))) else None
                )
            case None => Right(None)
          }
        case f: FromlessSelect =>
          Right(Some(f.columnNames.zip(f.select.fields.map(f => MultiSearch.fieldType(f)))))
        case _ => Right(None)
      }
    columns.map(_.map { typed =>
      app.softnetwork.elastic.sql.schema.Table(
        dt.name,
        typed.map { case (name, t) => MultiSearch.columnOf(name, t) }.toList
      )
    })
  }

  /** SCHEMA-6 (D10) -- `s` with every FROM and JOIN source typed: each derived table's body -- a
    * CTE reference is one -- attached first, innermost first, then its [[typedSchema]] registered
    * under its alias (the key `From.tableAliases` gives it), and as `schema` when it is the main
    * source; every index source with `lookup`'s schema. `Left` when a `UNION ALL` body is refused,
    * with that refusal. Pure: nothing is executed, routed or refused beyond the typing, and plain
    * `update` never types a derived table (R-6). WHERE-subquery bodies are not visited (A-24).
    */
  private[elastic] def attach(
    s: SingleSearch,
    lookup: Seq[String] => Option[Schema]
  ): Either[String, SingleSearch] = {
    def attachBody(body: DqlStatement): Either[String, DqlStatement] =
      body match {
        case inner: SingleSearch => attach(inner, lookup)
        case m: MultiSearch =>
          m.requests
            .foldLeft[Either[String, Vector[SingleSearch]]](Right(Vector.empty)) {
              case (Right(done), branch) => attach(branch, lookup).map(done :+ _)
              case (refused, _)          => refused
            }
            .map(branches => m.copy(requests = branches))
        case other => Right(other)
      }
    def attachDerived(dt: DerivedTable): Either[String, (DerivedTable, Option[Schema])] =
      for {
        body  <- attachBody(dt.query)
        typed <- typedSchema(dt.copy(query = body))
      } yield (dt.copy(query = body), typed)
    val schemas = scala.collection.mutable.LinkedHashMap.empty[String, Schema]
    def register(key: String, schema: Option[Schema]): Unit =
      schema.foreach(t => schemas.put(key, t))
    def attachJoins(joins: Seq[Join]): Either[String, Vector[Join]] =
      joins.foldLeft[Either[String, Vector[Join]]](Right(Vector.empty)) {
        case (Right(done), sj: StandardJoin) =>
          sj.source match {
            case dt: DerivedTable =>
              attachDerived(dt).map { case (attached, typed) =>
                register(attached.name, typed)
                done :+ sj.copy(source = attached)
              }
            case other =>
              register(other.name, lookup(Seq(other.name)))
              Right(done :+ sj)
          }
        case (Right(done), other) => Right(done :+ other)
        case (refused, _)         => refused
      }
    val attachedTables =
      s.from.tables.foldLeft[Either[String, Vector[Table]]](Right(Vector.empty)) {
        case (Right(done), table) =>
          val source: Either[String, Table] = table.derived match {
            case Some(dt) =>
              attachDerived(dt).map { case (attached, typed) =>
                register(attached.name, typed)
                table.copy(derived = Some(attached))
              }
            case None =>
              register(table.name, lookup(Seq(table.name)))
              Right(table)
          }
          for {
            t     <- source
            joins <- attachJoins(t.joins)
          } yield done :+ t.copy(joins = joins)
        case (refused, _) => refused
      }
    attachedTables.map { tables =>
      val attached = s.copy(from = s.from.copy(tables = tables))
      val main = schemas.get(attached.from.mainTable.name).orElse(attached.schema)
      attached.copy(schema = main, schemas = attached.schemas ++ schemas).update()
    }
  }

  private def bareStar(f: Field): Boolean =
    f.identifier.name == "*" && f.identifier.functions.isEmpty

  /** A bare `SELECT *` projects an un-enumerable list; anything else projects its items' output
    * names. The `*` test is `identifierName` with no functions — the same spelling
    * `SearchApi.extractOutputFieldNames` uses.
    */
  private[query] def projected(s: SingleSearch): Option[Seq[String]] = {
    def bareStar(f: Field): Boolean = f.identifier.name == "*" && f.identifier.functions.isEmpty
    if (!s.select.fields.exists(bareStar)) Some(s.select.fields.map(_.outputName))
    else
      // Story 22.5 — `SELECT * FROM <one derived source>` (a CTE chained on a CTE, `WITH a AS (…),
      // b AS (SELECT * FROM a)`) projects exactly what that source projects: KNOWN when the
      // source's own projection is known, opaque otherwise. This never guesses — it forwards a
      // projection another derived table already declared (story 22.1 PD-3 stands).
      //
      // Only the shape whose select list is EXACTLY the bare star over a SOLE derived source with
      // no JOIN and no EXCEPT is claimed: `SELECT *, 1 AS extra FROM a` would otherwise be typed
      // WITHOUT `extra` and a legal `d.extra` REJECTED.
      (s.select.fields, s.from.tables) match {
        case (Seq(f), Seq(t)) if bareStar(f) && t.joins.isEmpty && s.select.except.isEmpty =>
          t.derived.flatMap(_.outputNames)
        case _ => None
      }
  }
}

object Table {

  /** The full dotted reference, un-quoted, qualifier parts included. Equals `name` whenever the
    * reference carries no qualifier — and for a programmatic construction, which has no `parts`.
    */
  def qualifiedName(parts: Seq[NamePart], name: String): String =
    if (parts.isEmpty) name else parts.map(_.value).mkString(".")

  /** Renders a table reference from its ordered part list (story 21.2 AD-1 rule 5).
    *
    * The rules and the reasons live with the ONE implementation, `sql.renderName` — story 21.7
    * needed the same rendering for every DDL/DML statement that names an object, and a second copy
    * here is exactly the "one key, two derivations" drift story 21.3 paid for four times. This
    * alias is kept because `Table.render` is the name the FROM/JOIN surface documents.
    */
  def render(parts: Seq[NamePart], name: String): String = renderName(parts, name)

  /** Whether `name` names several indices: a `*` wildcard or a comma list. */
  private[elastic] def isPattern(name: String): Boolean = name.contains("*") || name.contains(",")
}

case class Table(
  name: String,
  tableAlias: Option[Alias] = None,
  joins: Seq[Join] = Nil,
  /** The table reference as the ordered part list the statement wrote — never split, never
    * role-assigned, never dropped (#85, story 21.2 AD-1). Empty for a programmatic construction.
    *
    * 🔴 `name` stays byte-for-byte the value it has always had and is what every consumer reads
    * (`SingleSearch.sources = from.tables.map(_.name)`). `parts` is new information read by NOTHING
    * in `sql`, `core`, `bridge` or any ES client: it exists for a resolver that knows the venue —
    * jdbc/Flight read one qualifier as the schema (= the cluster; the catalog is the constant
    * `elasticsearch`), Federation reads it as a server alias, and a resolver that knows the
    * registered catalogs may split a quoted lexeme's internal dots (BigQuery's `proj.ds.tbl`).
    * Today Federation re-derives this with a regex over raw SQL (`JoinPlanner.extractCatalogList`,
    * #85).
    *
    * ⚠️ A consumer that resolves it must treat an UNREGISTERED qualifier as "no qualifier", not as
    * an error: after story 20.3 the JDBC driver advertises the cluster name as the schema, so a BI
    * tool's qualifier is routinely a name no registry knows.
    */
  parts: Seq[NamePart] = Nil,
  /** Story 22.1 — set when this FROM item is `(SELECT …) [AS] alias`. Then `name == derived.name`
    * (the alias), `tableAlias` is `None` and `parts` is `Nil`: the alias has ONE owner, not two
    * (story 21.3's one-key-two-derivations lesson). The invariant is ENFORCED in `validate()`.
    */
  derived: Option[DerivedTable] = None
) extends Source {

  /** The full dotted reference (qualifier parts included), un-quoted — the alias-map key when a
    * bare name is ambiguous (AD-6). Equals `name` whenever the reference carries no qualifier.
    */
  lazy val qualifiedName: String = Table.qualifiedName(parts, name)

  override def sql: String = {
    val ref = derived match {
      case Some(d) => d.sql // carries its own parentheses and its own alias
      case None    => s"${Table.render(parts, name)}${asString(tableAlias)}"
    }
    s"$ref ${joins.map(_.sql).mkString(" ")}".trim
  }
  def update(request: SingleSearch): Table =
    this.copy(joins = joins.map(_.update(request)))

  override def validate(): Either[String, Unit] =
    for {
      // Story 22.1 AD-1, ENFORCED rather than narrated: a programmatic
      // `Table("x", Some(y), derived = Some(dt))` would bind `x -> y` in `tableAliases` while the
      // render drops `y` entirely.
      _ <- derived match {
        case Some(d) if tableAlias.nonEmpty || parts.nonEmpty || name != d.name =>
          Left(
            s"A derived table owns its alias: Table.name must be '${d.name}', tableAlias None, " +
            "parts Nil"
          )
        case Some(d) => d.validate()
        case None    => Right(())
      }
      _ <- tableAlias match {
        case Some(a) if a.alias.isEmpty => Left(s"Table $name alias cannot be empty")
        case _                          => Right(())
      }
      _ <- joins.map(_.validate()).filter(_.isLeft) match {
        case Nil    => Right(())
        case errors => Left(errors.map { case Left(err) => err }.mkString("\n"))
      }
    } yield ()

  lazy val joinedTables: Seq[String] = joins.collect { case sj: StandardJoin =>
    sj.source.name
  }

  lazy val enrichmentRequired: Boolean = joinedTables.nonEmpty

}

case class From(tables: Seq[Table]) extends Updateable {
  override def sql: String = s" $From ${tables.map(_.sql).mkString(",")}"
  lazy val unnests: Seq[Unnest] = joins.collect { case u: Unnest => u }

  /** Every TABLE-shaped reference in this FROM as (bare name, qualified reference), in statement
    * order: the FROM tables first, then every standard JOIN leg. UNNEST is deliberately absent —
    * its operand is a column path, not a table.
    */
  private lazy val tableReferences: Seq[(String, String)] =
    tables.map(t => t.name -> t.qualifiedName) ++ joins.collect { case sj: StandardJoin =>
      sj.source.name -> sj.qualifiedName
    }

  /** Bare index names this FROM uses for MORE THAN ONE distinct qualified reference — the only case
    * where keying the alias maps by the bare name silently drops an alias (story 21.2 AD-6).
    */
  private lazy val ambiguousTableNames: Set[String] =
    tableReferences
      .groupBy(_._1)
      .collect { case (name, refs) if refs.map(_._2).distinct.size > 1 => name }
      .toSet

  /** 🔴 FIX (story 21.2 AD-6) — the alias-map key.
    *
    * MEASURED before this story: `SELECT a FROM "prod_us".orders o, "prod_eu".orders p` produced
    * `ListMap(orders -> p)`. Both tables stripped to the bare index `orders`, the `ListMap` kept
    * the last, and alias `o` was **silently gone** — so `o.a` resolved against nothing and queried
    * a field literally named `o.a`. This story makes the backtick and JOIN spellings of that
    * statement reachable too, i.e. exactly the cross-qualifier shape Federation exists for.
    *
    * The key is therefore the QUALIFIED reference — but **only for a bare name this FROM uses more
    * than once under different qualifiers**, which is the only shape where the bare key has no
    * correct answer. Keying every qualified table by its qualified name unconditionally was the
    * simpler spelling and was rejected on measurement: `tableAliases` is read by KEY and by REVERSE
    * lookup outside this file, and both readings expect the bare INDEX name — softclient4es-
    * extensions' `JoinDependencyGraph`/`FieldAnalyzer` look tables up in a `schemas` map keyed by
    * the bare index name, so under an unconditional qualified key a MATERIALIZED VIEW over `FROM
    * "elastic".orders o JOIN …` — which parses today — would silently plan with no fields. "No
    * regression" is half of the ruling, not a footnote to it.
    *
    * ⚠️ **Narrowing the rule does not by itself keep the rest of `sql` in step — a companion change
    * was needed and is `joinSourceKeys` below.** `Identifier.update` (`sql/package.scala`) resolves
    * a qualifier through `aliasesToTable` (since story BIDC-8; it used to reverse-scan this map)
    * and puts the resulting KEY — the same `aliasKey` language — into `Identifier.table`, so in the
    * ambiguous branch that value is the qualified reference. Anything inside `sql` that compares
    * `Identifier.table` against an index name must therefore speak the same key language:
    * `TemporalLiterals` did not, and its cross-index join-leg guard stopped firing for `FROM orders
    * o JOIN "prod_eu".orders p` until it was routed through `joinSourceKeys`. **Any new consumer of
    * `Identifier.table` inherits that obligation.**
    */
  private def aliasKey(name: String, qualified: String): String =
    if (ambiguousTableNames.contains(name)) qualified else name

  lazy val tableAliases: ListMap[String, String] = ListMap(
    tables
      .flatMap((table: Table) =>
        table.tableAlias match {
          case Some(alias) if alias.alias.nonEmpty =>
            Some(aliasKey(table.name, table.qualifiedName) -> alias.alias)
          case _ => Some(aliasKey(table.name, table.qualifiedName) -> table.name)
        }
      ): _*
  ) ++ unnestAliases.map(unnest => unnest._2._1 -> unnest._1) ++ joinReferences.map {
    case (alias, (name, qualified)) =>
      // The SAME key rule as the tables above, which is what keeps two same-name JOIN legs under
      // different qualifiers apart here: MEASURED, `FROM x JOIN "a".orders p JOIN "b".orders q`
      // yields `ListMap(x -> x, a.orders -> p, b.orders -> q)`. Keying them by the bare name is
      // what would collapse them, even though `joinAliases` (keyed by the ALIAS) keeps them apart.
      aliasKey(name, qualified) -> alias
  }

  /** The join-leg index names AS THIS MAP KEYS THEM — `aliasKey` applied to every standard JOIN
    * leg, so a consumer holding an `Identifier.table` (which IS a `tableAliases` key) can compare
    * against it.
    *
    * 🔴 It exists because `joinAliases`' bare `sj.source.name` and `Identifier.table` are the same
    * thing only while the key is bare. MEASURED before this accessor, on `SELECT o.a, p.b FROM
    * orders o JOIN "prod_eu".orders p ON o.cid = p.id`: `identifier.table` was `prod_eu.orders`
    * while the bare set was `{orders}`, so `TemporalLiterals`' guard — "this column belongs to a
    * cross-index JOIN source, its mapping is not the one in hand" — stopped firing and the literal
    * was resolved against the WRONG index's schema.
    */
  lazy val joinSourceKeys: Set[String] =
    joinReferences.values.map { case (name, qualified) => aliasKey(name, qualified) }.toSet

  /** The alias a table is referenced by in this statement: its SQL alias when it has a non-empty
    * one, its bare name otherwise — the VALUE `tableAliases` records for it.
    */
  private def effectiveAlias(table: Table): String =
    table.tableAlias.map(_.alias).filter(_.nonEmpty).getOrElse(table.name)

  /** The alias-map key of this FROM's main table — `aliasKey` applied to `mainTable` — so a
    * consumer holding an `Identifier.table` can tell "the main index" from a join source in the
    * SAME key language (story BIDC-8; `TemporalLiterals` needs it for a self-join, whose join
    * source IS the main index).
    */
  lazy val mainTableKey: String = aliasKey(mainTable.name, mainTable.qualifiedName)

  /** Story IDENT-4 -- the CORRELATION NAME of the main table: its SQL alias, else its bare name
    * (the value [[tableAliases]] records for it). What an UNQUALIFIED column is correlated with,
    * since an unqualified name resolves against the main table (`GenericIdentifier.update`).
    *
    * 🔴 NOT [[mainTableKey]]. That is the alias-map KEY -- the INDEX in `aliasKey`'s language --
    * and both legs of a self-join (`FROM orders a JOIN orders b`) share it. Something comparing two
    * COLUMNS of one statement keys on the correlation; only something addressing a MAPPING keys on
    * the index.
    */
  lazy val mainTableCorrelation: String = effectiveAlias(mainTable)

  /** 🔴 FIX (story BIDC-8, softclient4es-arrow#144) — alias -> table key, built DIRECTLY and
    * LOSSLESS. It used to be `tableAliases.map(_.swap)`.
    *
    * `tableAliases` is keyed by the TABLE, so by construction it holds exactly ONE alias per key:
    * for a self-join — `FROM idx a JOIN idx b` — both legs have the IDENTICAL qualified reference,
    * `aliasKey` returns the bare `idx` for both, and the `ListMap` keeps `idx -> b`. MEASURED at
    * the baseline (b37ef940): `aliasesToTable` was `ListMap(b -> idx)`, alias `a` was gone from
    * BOTH maps, `Identifier.update` could not resolve `a.id` (it stayed a literal dotted field name
    * with no `table`), `JoinKey.apply` therefore produced no key for it and `On.joinKeyMatches` was
    * EMPTY — which is the malformed `INNER JOIN "sq_b"` with no `ON` that the arrow issue saw as
    * DuckDB's "syntax error at end of input".
    *
    * The alias is the only identity that tells the two legs apart, so the lossless direction is
    * alias -> table. Every consumer that asks "which table does this alias name?" —
    * `Identifier.update` (`sql/package.scala`) and `FieldSort.update` (#159's `bareTableAlias`) —
    * reads THIS map. `tableAliases` keeps its documented single-alias-per-key semantics UNTOUCHED:
    * softclient4es-extensions' `JoinDependencyGraph` reads it FORWARD (table -> alias) and would
    * break under any other key language. The table side of every entry below uses the SAME
    * `aliasKey`, so the values here ARE `tableAliases` keys — `Identifier.table` stays a
    * `tableAliases` key (story 21.2 AD-6) and `schemas` / `joinSourceKeys` / `TemporalLiterals`
    * need no new language. Whenever no two aliases share a key this map equals the old `.swap`. Two
    * aliases share a key WITHOUT a self-join in one more shape (review L-2): an UNNEST whose nested
    * field is named like its table — `FROM orders o JOIN UNNEST(o.orders) AS i` put `orders -> o`
    * and `orders -> i` under one key, so `.swap` lost `o` and `o.id` stayed a literal field name;
    * it now resolves. Pinned in `SelfJoinAliasSpec`.
    *
    * Two legs sharing an ALIAS still collapse here (last wins), exactly as `joinReferences` does;
    * `validate()` rejects that shape since BIDC-8.
    */
  lazy val aliasesToTable: ListMap[String, String] = ListMap(
    (tables.map(table => effectiveAlias(table) -> aliasKey(table.name, table.qualifiedName)) ++
    unnestAliases.map { case (alias, (name, _)) => alias -> name } ++
    joinReferences.map { case (alias, (name, qualified)) =>
      alias -> aliasKey(name, qualified)
    }): _*
  )

  lazy val joins: Seq[Join] = tables.flatMap(_.joins)

  /** alias -> (bare index name, qualified reference) for every standard JOIN leg. Keyed by the
    * ALIAS and built exactly like `joinAliases` below, so two legs sharing an alias collapse here
    * the same way they always have; it exists only to carry the qualified reference the alias-map
    * key needs (AD-6).
    */
  private lazy val joinReferences: ListMap[String, (String, String)] = ListMap(
    joins.collect { case sj: StandardJoin =>
      sj.alias.map(_.alias).getOrElse(sj.source.name) -> (sj.source.name, sj.qualifiedName)
    }: _*
  )

  lazy val joinAliases: ListMap[String, (String, Option[On])] = ListMap(
    joins.collect { case sj: StandardJoin =>
      (
        sj.alias
          .map(_.alias)
          .getOrElse(
            sj.source.name
          ),
        (sj.source.name, sj.on)
      )
    }: _*
  )

  lazy val unnestAliases: ListMap[String, (String, Option[Limit])] = ListMap(
    unnests
      .map(u => // extract unnest info
        (u.alias.map(_.alias).getOrElse(u.name), (u.name, u.limit))
      ): _*
  )

  def update(request: SingleSearch): From =
    this.copy(tables = tables.map(_.update(request)))

  /** Story 22.1 — a DERIVED table's correlation name must name nothing else in the same FROM.
    *
    * 🔴 Built over the SEQUENCE of addressable names, never over `tableAliases`: that `ListMap` is
    * keyed by TABLE and has ALREADY collapsed a colliding key by the time anyone reads it (story
    * 21.2 AD-6), so a check written over the map is blind to the very case it exists to catch.
    * MEASURED: `FROM bi_events b JOIN (SELECT category FROM bi_events) bi_events` binds `bi_events
    * -> b` from the table and `bi_events -> bi_events` from the join, the `++` overwrites, alias
    * `b` is silently GONE, and `b.amount` then resolves against the DERIVED table. Tableau aliases
    * a derived table with the inner table's OWN name, so this is the default spelling, not a corner
    * case.
    *
    * A plain source contributes BOTH the KEY its index is filed under (`aliasKey`) and the alias
    * somebody wrote, because `Identifier.update` resolves a qualifier through `aliasesToTable` and
    * lands on the key: two sources sharing a key are indistinguishable downstream whatever they are
    * called. That is why this is not simply folded into the explicit-alias check above, which
    * compares written aliases only.
    *
    * SCOPE, deliberately narrow (epic 22 OQ-4, lead ruling NARROW): only a collision INVOLVING a
    * derived table is rejected. `FROM orders JOIN orders` collapses today and PARSES; making the
    * rule uniform is a breaking change on existing input that belongs to whoever schedules one.
    */
  private lazy val derivedNameCollision: Either[String, Unit] = {
    val derivedSeq: Seq[String] =
      tables.flatMap(_.derived.map(_.name)) ++ joins.collect {
        case sj: StandardJoin if sj.source.isInstanceOf[DerivedTable] => sj.source.name
      }
    if (derivedSeq.isEmpty) Right(())
    else {
      val plainNames: Seq[String] =
        tables
          .filter(_.derived.isEmpty)
          .flatMap(t =>
            Seq(aliasKey(t.name, t.qualifiedName)) ++ t.tableAlias.map(_.alias).filter(_.nonEmpty)
          ) ++
        joins
          .collect { case sj: StandardJoin if !sj.source.isInstanceOf[DerivedTable] => sj }
          .flatMap(sj =>
            Seq(aliasKey(sj.source.name, sj.qualifiedName)) ++
            sj.alias.map(_.alias).filter(_.nonEmpty)
          ) ++
        unnestAliases.keys
      derivedSeq
        .diff(derivedSeq.distinct)
        .headOption
        .orElse(derivedSeq.find(plainNames.contains)) match {
        case Some(n) =>
          Left(
            s"Alias '$n' is used by more than one source in FROM: a derived table's correlation " +
            "name must name nothing else in the same FROM. Rename the subquery's alias."
          )
        case None => Right(())
      }
    }
  }

  override def validate(): Either[String, Unit] = {
    if (tables.isEmpty) {
      Left("At least one table is required in FROM clause")
    } else if (tables.count(_.joins.nonEmpty) > 1) {
      Left("Only one table with joins is supported in FROM clause")
    } else if (derivedNameCollision.isLeft) {
      // Story 22.1 — FIRST, ahead of the BIDC-8 self-join arm below. `FROM t x, (SELECT a FROM u) t`
      // has two `Table`s whose `qualifiedName` is `t` under DIFFERENT effective aliases (`x`, `t`),
      // so that arm would fire and advise *"Write a self-join as FROM t x JOIN t t ON …"* — advice
      // that makes no sense for a subquery, and a DIFFERENT message from the one the alias-less
      // spelling of the same mistake gets.
      derivedNameCollision
    } else {
      // 🔴 Story BIDC-8, tripwire 2 (lead ruling: keep the behaviour or reject LOUDLY, never
      // change it silently). A comma-separated FROM is a MULTI-INDEX SEARCH — one query over every
      // index it names, no join engine behind it — so two aliases on the SAME table have no meaning
      // it can honour. MEASURED at the baseline: `SELECT a.x, b.y FROM t a, t b` resolved `b.y` and
      // left `a.x` a literal field name (the alias map kept only the last alias); with the alias
      // map made lossless both would resolve against ONE index — a DIFFERENT wrong answer, still
      // silent. The same alias twice (`FROM t, t`) changes nothing and stays accepted; two
      // DIFFERENT qualified references to one bare name (`FROM "a".orders o, "b".orders p`, story
      // 21.2) are distinct tables, not duplicates. A JOIN hangs off ONE table, so a self-JOIN can
      // never reach this branch.
      val duplicated: Option[Table] = tables.find { table =>
        tables.filter(_.qualifiedName == table.qualifiedName).map(effectiveAlias).distinct.size > 1
      }
      duplicated match {
        case Some(table) =>
          val rendered = Table.render(table.parts, table.name)
          val aliases =
            tables.filter(_.qualifiedName == table.qualifiedName).map(effectiveAlias).distinct
          // An alias-less occurrence has no alias token to repeat in the remedy (review N-7).
          val (a, b) = (aliases.head, aliases(1))
          def ref(alias: String): String =
            if (alias == table.name) rendered else s"$rendered $alias"
          Left(
            s"Table $rendered is listed more than once in FROM under different aliases ($a, $b); " +
            "a comma-separated FROM searches several indices and cannot join a table to itself. " +
            s"Write a self-join as FROM ${ref(a)} JOIN ${ref(b)} ON $a.<key> = $b.<key>"
          )
        case None =>
          // Story BIDC-8 (review M1) — one EXPLICIT alias for two SOURCES. `FROM orders o JOIN
          // customers o` parsed: the alias maps kept the LAST source under `o`, every `o.x`
          // resolved against it, and the arrow planner registered two legs as the same `sq_o`
          // (DuckDB: "Attempting to execute an unsuccessful or closed pending query result").
          // Only aliases somebody WROTE are compared (review NEW-4): an alias-less table's bare
          // name is not an alias, so `FROM "prod_us".orders, "prod_eu".orders` and `FROM t, t`
          // keep their multi-index-search acceptance (21.2 preserves, it does not interpret), and
          // the alias-less `FROM t JOIN t` is left to the join planner's own guard. The comparison
          // is case-INSENSITIVE (review NEW-3): DuckDB's catalog folds `sq_A` and `sq_a`.
          //
          val explicitAliases: Seq[(String, String)] =
            tables.flatMap(t =>
              t.tableAlias.map(_.alias).filter(_.nonEmpty).map(_ -> t.qualifiedName)
            ) ++
            joins.collect {
              case sj: StandardJoin if sj.alias.exists(_.alias.nonEmpty) =>
                sj.alias.get.alias -> sj.qualifiedName
            }
          val reusedAlias = explicitAliases
            .groupBy(_._1.toLowerCase(java.util.Locale.ROOT))
            .collectFirst { case (_, uses) if uses.size > 1 => (uses.head._1, uses.map(_._2)) }
          reusedAlias match {
            case Some((alias, names)) =>
              Left(
                s"Alias '$alias' is used for more than one table (${names.mkString(", ")}); give " +
                "each table its own alias"
              )
            case None =>
              for {
                _ <- tables.map(_.validate()).filter(_.isLeft) match {
                  case Nil    => Right(())
                  case errors => Left(errors.map { case Left(err) => err }.mkString("\n"))
                }
              } yield ()
          }
      }
    }
  }

  lazy val mainTable: Table = tables.head

  lazy val joinedTables: Seq[String] = tables.flatMap(_.joinedTables)

  lazy val enrichmentRequired: Boolean = joinedTables.nonEmpty

  /** correlation name -> derived table, for every FROM item and every standard JOIN leg that is a
    * subquery (story 22.1). The key IS `Source.name` for a `DerivedTable`, so it is the same
    * language as `tableAliases`' keys and as `Identifier.table`.
    */
  lazy val derivedTables: ListMap[String, DerivedTable] = ListMap(
    (tables.flatMap(t => t.derived.map(d => d.name -> d)) ++
    joins
      .collect { case sj: StandardJoin =>
        sj.source
      }
      .collect { case d: DerivedTable => d.name -> d }): _*
  )

  lazy val hasDerivedTables: Boolean = derivedTables.nonEmpty

  /** Epic 22 AD-4 — THE predicate every venue routes on: this FROM needs the relational engine
    * (DuckDB, shipped in `softclient4es-arrow-extensions`) because it carries a cross-index JOIN
    * leg (`enrichmentRequired`, meaning UNCHANGED) or a derived table.
    *
    * Read it through `SingleSearch.relationalClosureRequired` or the package-level
    * `relationalClosureRequired(statement)` rather than directly: later stories widen the
    * STATEMENT-level value with constructs a `From` cannot see (22.3's correlated subqueries,
    * 22.5's CTEs), and a consumer reading `from.` would silently miss them.
    */
  lazy val relationalClosureRequired: Boolean = enrichmentRequired || hasDerivedTables
}

case class NestedElement(
  path: String,
  innerHitsName: String,
  size: Option[Int],
  children: Seq[NestedElement] = Nil, // TODO remove and use parent instead
  sources: Seq[String] = Nil,
  parent: Option[NestedElement],
  mappedAsNested: Boolean = false
) {

  /** `ignore_unmapped` of this element's nested query: only when the statement's schema maps `path`
    * as nested.
    */
  lazy val ignoreUnmapped: Option[Boolean] = if (mappedAsNested) Some(true) else None

  lazy val root: NestedElement = {
    parent match {
      case Some(p) => p.root
      case None    => this
    }
  }

  lazy val level: Int = {
    parent match {
      case Some(p) => 1 + p.level
      case None    => 0
    }
  }

  lazy val nestedPath: String = {
    parent match {
      case Some(p) => s"${p.nestedPath}>$innerHitsName"
      case None    => innerHitsName
    }
  }
}

object NestedElements {

  /** Elements requested per parent by an UNNEST projection that carries no `LIMIT`, unless the
    * index sets a lower `index.max_inner_result_window` ([[innerHitsSize]]): Elasticsearch's
    * default for that setting, the most a nested `inner_hits` may return unless it is raised. Left
    * unset, `inner_hits` returns its own default of 3, and a five-element parent answered three
    * rows with HTTP 200. There is deliberately no truncation check (lead ruling): a parent holding
    * more elements returns the first 100. Also the values an `ARRAY_AGG` asks for over a source
    * that does not set the setting (TF-2d), and a ranking window's default `top_hits` size.
    */
  val DefaultInnerHitsSize: Int = 100

  /** The index setting that caps an `inner_hits` size, as `Table.settings` keys it (the keys under
    * `index.`).
    */
  val MaxInnerResultWindowSetting: String = "max_inner_result_window"

  /** Elements an UNNEST projection without a `LIMIT` requests per parent over `schema`'s index:
    * [[DefaultInnerHitsSize]], or the index's own `index.max_inner_result_window` when it is set
    * LOWER — Elasticsearch refuses an `inner_hits` block asking for more than that setting, so the
    * whole statement would fail. Read from the schema core attaches before rendering
    * (`SearchApi.resolveWithSchema`, #306) through [[maxInnerResultWindow]] -- over an index
    * pattern, the smallest setting of its members (TF-2d A-11) --; with no schema, or no readable
    * positive setting, [[DefaultInnerHitsSize]]. A higher setting is not followed.
    */
  def innerHitsSize(schema: Option[Schema]): Int =
    maxInnerResultWindow(schema).fold(DefaultInnerHitsSize)(math.min(DefaultInnerHitsSize, _))

  /** TF-2d (A-8) -- THE read of the source's `index.max_inner_result_window`, uncapped (#292): the
    * index's own setting (`Table.settings`, a positive number), else, over an index pattern or a
    * comma list, the smallest its members set (`schema.mergedInnerResultWindow`: the members'
    * settings never reach the merged table's). `None` with no schema, for a source no member of
    * which sets it, and for a `_field_caps` source, whose settings are unknown.
    *
    * Its readers: an UNNEST's inner hits ([[innerHitsSize]], which follows only a LOWER setting,
    * #406), an `ARRAY_AGG`'s default size (`ArrayAgg.defaultSize`, raised or lowered) and the
    * ceiling of its inline LIMIT (`SingleSearch.validateResolved`). Read once per schema
    * (`Table.innerResultWindow`, memoised on the immutable table).
    */
  def maxInnerResultWindow(schema: Option[Schema]): Option[Int] =
    schema.flatMap(_.innerResultWindow)

  /** [[maxInnerResultWindow]] of `table`, computed: what `Table.innerResultWindow` memoises. */
  private[elastic] def innerResultWindowOf(table: Schema): Option[Int] =
    table.settings
      .get(MaxInnerResultWindowSetting)
      .flatMap(v => Try(String.valueOf(v.value).trim.toInt).toOption)
      .filter(_ > 0)
      .orElse(mergedInnerResultWindow(table))

  /** Whether `schema` maps `path` (the full dotted path) as `nested`. Over an index pattern or list
    * the schema is the members' merge: a path one member maps keeps that member's type, and members
    * that disagree merge to no type. So `true` means some index maps the path as nested and none
    * maps it otherwise; an index that does not map it holds no element, and its nested query may
    * then tolerate it (`ignore_unmapped`). Without a schema, or for a path no index maps as nested,
    * `false`: the statement fails as before.
    *
    * SCHEMA-17 (A-167): the field's REAL Elasticsearch type (`Column.mappingType`, #292), never the
    * one its SQL type would write: a list of objects declared over an `object` field
    * (`ARRAY<STRUCT> OPTIONS (type = 'object')`) is no nested field, and a field mapped `nested` is
    * one whatever it is declared.
    */
  def mappedAsNested(schema: Option[Schema], path: String): Boolean =
    schema.flatMap(_.find(path)).exists(_.mappingType == "nested")

  def buildNestedTrees(nestedElements: Seq[NestedElement]): Seq[NestedElement] = {
    if (nestedElements.isEmpty) return Nil
    val nestedParentsPath: collection.mutable.Map[String, (NestedElement, Seq[NestedElement])] =
      collection.mutable.Map.empty

    val distinctNestedElements = nestedElements.groupBy(_.path).map(_._2.head).toList

    val distinctNestedElementsByRoot =
      distinctNestedElements
        .groupBy(_.root.path)
        .map(tree => tree._1 -> tree._2.sortBy(_.level).reverse)

    @tailrec
    def getNestedParents(
      n: NestedElement,
      parents: Seq[NestedElement]
    ): NestedElement = {
      n.parent match {
        case Some(p) =>
          if (!nestedParentsPath.contains(p.path)) {
            p.copy(children = Nil)
            nestedParentsPath += p.path -> (p, Seq(n))
            getNestedParents(p, p +: parents)
          } else {
            nestedParentsPath += p.path -> (p, nestedParentsPath(p.path)._2 :+ n)
            p
          }
        case _ => n
      }
    }

    val nestedParents =
      distinctNestedElementsByRoot.values.flatten
        .map(de => getNestedParents(de, Seq.empty))
        .toSeq
        .distinct

    def innerBuildNestedTree(n: NestedElement): NestedElement = {
      val children = nestedParentsPath.get(n.path).map(_._2).getOrElse(Seq.empty)
      if (children.nonEmpty) {
        val updatedChildren = children.map(innerBuildNestedTree)
        n.copy(children = updatedChildren.groupBy(_.path).map(_._2.head).toSeq)
      } else {
        n
      }
    }

    if (nestedParents.nonEmpty) {
      val trees = nestedParents.map(innerBuildNestedTree)
      trees
    } else {
      distinctNestedElements
    }
  }

  def walkNestedTree(n: NestedElement)(f: NestedElement => Unit): Unit = {
    f(n)
    n.children.foreach(child => walkNestedTree(child)(f))
  }
}
