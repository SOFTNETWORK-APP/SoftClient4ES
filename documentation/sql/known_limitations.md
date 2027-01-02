[Back to index](README.md)

# Known Limitations & Roadmap

SoftClient4ES runs a large, practical subset of ANSI SQL on Elasticsearch — including cross-index JOINs, and, since engine `0.24.0`, subqueries, derived tables, non-recursive CTEs and the `UNION` / `INTERSECT` / `EXCEPT` set operators, none of which Elasticsearch can do itself. This page tells you exactly what works **as of this release**, what's coming, and how to get unblocked today.

> **Since engine `0.24.0`:** subqueries, derived tables, non-recursive CTEs and set operators
> (`UNION`, `UNION ALL`, `INTERSECT`, `EXCEPT`, with or without `ALL`) all work, including the nested
> SQL BI tools generate for you.

## Using a BI tool? Read this first

Two different things can stop a BI tool here, and it is worth separating them.

### One tool has a path nobody has walked yet

- **Power BI** — Power Query's generic connectors are ODBC and OData, never JDBC. The one candidate path
  is a generic Arrow Flight SQL ODBC driver pointed at the sidecar. It is **unproven**: nobody has
  connected it, so treat it as a lead to follow rather than a supported route.
  See [Power BI](../client/bi_tools.md).

### Some tools cannot connect at all — and that is on their side

- **Metabase** — no generic JDBC database type exists; anything not on Metabase's own driver list needs a
  community driver plugin, which is code nobody has written for SoftClient4ES. See [Metabase](../client/bi_tools.md).
- **Looker** — Looker connects only through drivers it maintains itself, and it allowlists JDBC parameters
  per dialect, so a customer-supplied driver cannot be introduced. This gap is **structural, not
  commercial** — a licence would not close it.
- **dbt** — dbt requires a dedicated adapter plugin per platform. There is no generic JDBC or ODBC adapter,
  and no SoftClient4ES adapter.

None of these is a gap we can close from our side: each one needs either a change by the vendor or a driver
or adapter plugin that nobody has written.

*(Each blocker checked against the vendor's own connection documentation — Metabase, Microsoft Power Query,
Looker and dbt — on 2026-08-31 and 2026-09-01.)*

### Tools that generate nested SQL for you

Some BI tools auto-generate nested SQL (subqueries / derived tables) even when your logical query has none.
**Since engine `0.24.0` that form is accepted** — you no longer have to rewrite it as an explicit JOIN.

- **Apache Superset / DBeaver / Grafana** — you control the SQL. Subqueries, derived tables and explicit
  JOINs are all available; everything in **Works in this release** below applies.
- **Tableau** — connecting, browsing, previewing, aggregating, filtering and sorting work. Drag-and-drop
  worksheets quote and fully qualify every identifier (backticks under the MySQL dialect,
  `"schema"."table"` under Generic SQL-92) and wrap the query in a derived table; **both quoted forms
  parse since engine `0.23.0`, and since `0.24.0` the derived-table wrapper also EXECUTES**, on the
  relational engine. Tableau's **Custom SQL** wraps your statement too — it documents that it *"must wrap the custom
  SQL statement within a select statement"* (Tableau's Custom SQL documentation, checked 2026-09-01) — and
  that wrapper is a derived table, which now runs. **Extract** mode remains **untested** against
  SoftClient4ES. See [Tableau](../client/bi_tools.md).

> **One thing to check before you rely on it:** a derived table runs on the relational engine — **since
> engine `0.24.0` with arrow-extensions `0.3.4`** — so the venue executing your SQL must carry the
> `softclient4es-arrow-extensions` jar as well as the engine. See
> [Which forms need the relational engine](#which-forms-need-the-relational-engine) below. **You almost
> certainly have it already**: the JDBC driver, the ADBC driver and the Arrow Flight SQL sidecar all ship
> with it, and `install.sh` installs it with the REPL by default. Only a REPL installed explicitly with
> `--no-extensions` lacks it.

**Apache Superset** (dedicated dialect), **DBeaver**, and **Grafana** (via Arrow Flight SQL) are **Tested**.
**Tableau** is **Compatible** — the connection path works, but it is not yet in our formal regression suite.

## `CREATE OR REPLACE TABLE … AS SELECT` with a `JOIN` can destroy a table

⚠️ **Engine `0.26.0` and earlier, on every client.** It concerns a `SELECT` that holds a `JOIN`, a derived
table, a correlated subquery, or a set operation other than `UNION ALL`:

- **A table name is cut at its first dot.** `CREATE OR REPLACE TABLE logs.daily AS SELECT … JOIN …` drops
  the table `logs` if there is one, creates it again with the new rows, and answers a success. `logs.daily`
  is not created. Written `"logs"."daily"`, the statement fails and leaves `logs` empty. `INSERT INTO
  logs.daily SELECT … JOIN …` writes its rows into `logs`.
- **The existing table is dropped before the new definition is checked.** The statement then fails, and
  the table is gone, when a computed column has no name (`COUNT(*)` without `AS`), or when the name of the
  table holds a hyphen.

Write the result to a new table, with a name that holds no dot, no hyphen and no quote, then replace from
that table. A statement without a `JOIN` keeps the existing table until the new one is ready
([Replacing a table](ddl_statements.md#replacing-a-table)):

```sql
CREATE TABLE staged AS
SELECT d.dept_name, COUNT(*) AS headcount
FROM employees e JOIN departments d ON e.department_id = d.id
GROUP BY d.dept_name;

CREATE OR REPLACE TABLE logs.daily AS SELECT dept_name, headcount FROM staged;

DROP TABLE staged;
```

The next release corrects both.

## An `ALTER TABLE` that reindexes changes the stored rows

⚠️ **Engine `0.26.0` and earlier, on every client.** `ADD COLUMN`, `DROP COLUMN`, `RENAME COLUMN` and a
change of type copy the table ([ALTER TABLE](ddl_statements.md#alter-table)).
The copy does not leave the rows as they were:

- **Every computed column is computed again.** `created TIMESTAMP SCRIPT AS (CURRENT_TIMESTAMP)` takes the
  time of the `ALTER TABLE`, on every row. A column that keeps the value you insert beside another that
  normalises it takes the normalised one. `CREATE MATERIALIZED VIEW` has the same effect on a source table
  without an ingest timestamp, [to which it adds a column](materialized_views.md), and `CREATE TABLE … AS SELECT`
  on the table it creates, which takes the computed columns of its source.
- **A dropped or renamed column comes back.** Its values stay in the rows, so the column is there again,
  with the type Elasticsearch gives them (`TEXT` for a `KEYWORD`). After `RENAME COLUMN phone TO mobile`,
  `mobile` is `NULL` on every row.

To rename a column, or to change a table whose computed columns hold values you want to keep, copy it
yourself through a table that has no computed column:

```sql
CREATE TABLE users_copy (id INT, mobile KEYWORD, created TIMESTAMP, PRIMARY KEY (id));

INSERT INTO users_copy (id, mobile, created)
SELECT id, phone AS mobile, created FROM users;

CREATE OR REPLACE TABLE users AS SELECT id, mobile, created FROM users_copy;

DROP TABLE users_copy;
```

`users` keeps its values, and has no computed column any more: give `created` in the `INSERT`.

The next release corrects this.

## Works in this release

- **Cross-index JOINs**: `INNER` / `LEFT` / `RIGHT` / `FULL` / `CROSS`, plus `JOIN UNNEST` on nested arrays — something Elasticsearch cannot do natively. (See the [JOIN matrix walkthrough](joins.md) for the per-tier rows and worked examples.)
- **Subqueries in `WHERE`** — *since engine `0.24.0`*: `IN (SELECT …)` / `NOT IN`, `EXISTS` /
  `NOT EXISTS`, a scalar comparison against `(SELECT …)`, and the quantified forms `= ANY | SOME`,
  `<> ALL`, `> ALL`, `>= ANY`, `< ALL`, … — **correlated or not**. See
  [Subqueries and derived tables](#subqueries-and-derived-tables) below.
- **Derived tables** — *since engine `0.24.0`*: `FROM (SELECT …) d` and `JOIN (SELECT …) d ON …`, nested
  to any depth — including bodies that themselves carry a JOIN or another derived table.
- **Aggregations** + `GROUP BY` / `HAVING`.
- **Analytical SQL**: `ROW_NUMBER` / `RANK` / `DENSE_RANK`, over rows and, *since engine `0.26.0`*, over the groups of a `GROUP BY`; the `STDDEV` / `VARIANCE` family (`STDDEV_POP`, `STDDEV_SAMP`, `VAR_POP`, `VAR_SAMP`); `PERCENTILE_CONT` / `PERCENTILE_DISC`; window aggregates and `FIRST_VALUE` / `LAST_VALUE` / `ARRAY_AGG` over `OVER (PARTITION BY …)` and, *since engine `0.26.0`*, `OVER ()`.
- **Conditionals & null handling**: `CASE` / `COALESCE` / `NULLIF` / `GREATEST` / `LEAST` / `ISNULL` / `ISNOTNULL`.
- `ORDER BY … NULLS FIRST | NULLS LAST`.
- **Non-recursive CTEs** — *since engine `0.24.0`*: `WITH name AS (SELECT …)` at the top of a `SELECT`,
  chained left to right. A CTE reference *is* a derived table, so it runs where derived tables run.
- **Set operators** — *since engine `0.24.0`*: `UNION ALL`, `UNION` / `UNION DISTINCT`, `INTERSECT` /
  `INTERSECT ALL`, `EXCEPT` / `EXCEPT ALL`. See [Set operators](#set-operators) below.
- **BI dialect spellings** — *since engine `0.24.0`*: `CHAR_LENGTH` / `CHARACTER_LENGTH` (for
  `LENGTH`), `TIMESTAMPADD` (for `DATETIME_ADD`) and `TIMESTAMPDIFF` (for `DATE_DIFF`) including the
  ODBC unit-first argument order and the `SQL_TSI_*` interval names, and `SELECT TOP n` (for
  `LIMIT n`). These are spellings, not new behaviour — each renders as the canonical form.
- `SELECT * EXCEPT(col, …)` — drop named columns from `SELECT *`. This is the BigQuery-style **column-exclusion** clause. It removes *columns*; the `EXCEPT` **set operator** removes *rows*. Both work, and they are unrelated.

## Subqueries and derived tables

**Since engine `0.24.0`.** Earlier releases refuse every form below, so check your engine version
before planning around them. (Where they refuse it varies by release and by form — `0.23.0`, for
instance, parses a derived table and refuses it in the engine — so do not rely on the error you get,
only on the version.)

An **uncorrelated** `WHERE` subquery needs nothing but the engine: it executes on Elasticsearch itself, at
every venue. **Correlated subqueries and derived tables additionally need the relational engine — since
engine `0.24.0` with arrow-extensions `0.3.4`.** See
[Which forms need the relational engine](#which-forms-need-the-relational-engine).

Every form below **parses and executes**. The examples are literal — they are the shapes the engine
accepts.

```sql
-- IN / NOT IN over a subquery
SELECT name FROM employees
WHERE department_id IN (SELECT id FROM departments WHERE region = 'EU');

-- scalar comparison
SELECT name FROM employees
WHERE salary > (SELECT AVG(salary) FROM employees);

-- quantified comparison (= ANY | SOME, <> ALL, > ALL, >= ANY, < ALL, …)
SELECT name FROM employees
WHERE salary >= ALL (SELECT salary FROM employees WHERE department = 'IT');

-- EXISTS / NOT EXISTS, correlated against the outer row
SELECT c.name FROM customers c
WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.id);

-- derived table in FROM …
SELECT d.category, d.n
FROM (SELECT category, COUNT(*) AS n FROM bi_events GROUP BY category) d
WHERE d.n > 10;

-- … and in JOIN
SELECT o.id, c.name
FROM orders o
JOIN (SELECT id, name FROM customers WHERE tier = 'gold') c ON o.customer_id = c.id;
```

### Which forms need the relational engine

This is the distinction worth knowing before you plan around it.

| Form | Runs where | Needs `softclient4es-arrow-extensions`? |
| --- | --- | --- |
| **Uncorrelated** `WHERE` subquery — `IN` / `NOT IN` / `EXISTS` / `NOT EXISTS` / scalar / quantified | Elasticsearch, in two phases: the inner statement is executed first, then the outer one is rewritten against its values | **No** — works at every venue, including a plain REPL with no extensions |
| **Correlated** `WHERE` subquery (the body reads an outer alias) | The relational engine | **Yes** — arrow-extensions `0.3.4` |
| **Derived table** in `FROM` or `JOIN` | The relational engine | **Yes** — arrow-extensions `0.3.4` |
| **Non-recursive CTE** (`WITH name AS (SELECT …)`) | The relational engine — a CTE reference *is* a derived table | **Yes** — arrow-extensions `0.3.4` |
| **`UNION ALL`** | Elasticsearch: one `_msearch`, or one search per branch where a branch needs it; branches concatenated in order | **No** — works at every venue |
| **`UNION` / `INTERSECT` / `EXCEPT`** (with or without `ALL`) | The relational engine | **Yes** — arrow-extensions `0.3.4` |

A venue without that jar does not guess: it refuses the statement with an HTTP 400 naming the construct and
the jar, rather than executing it against the first index the statement mentions. **The default install has
the engine** — the JDBC driver, the ADBC driver and the Arrow Flight SQL sidecar all bundle it, and
`install.sh` installs it alongside the REPL unless you pass `--no-extensions`.

### The bound on an uncorrelated subquery

The two-phase path resolves the inner statement into a set of values, so it is bounded by what an
Elasticsearch `terms` query accepts by default — **65,536 distinct values**, a fixed bound that raising
`index.max_terms_count` does not lift. Past that, or past the cluster's `search.max_buckets` when it is
lower, the statement is refused with a `400` that names the subquery and the limit; it is never silently
truncated. Rewrite such a statement as a JOIN. A
plain `SELECT <column> FROM …` body is resolved with a single bounded `terms` aggregation, so the values are
already distinct and `DISTINCT` buys nothing.

`NULL` follows ANSI: `IN` ignores NULLs in the inner values, `NOT IN` over a set containing a NULL matches no
rows, and an `EXISTS` over an empty body is false while `NOT EXISTS` over one is true.

A `NULL` among the inner values is read as the inner query's `NULL` group, `GROUP BY` bodies included
(*since `0.26.0`*: a `GROUP BY` body formed no `NULL` group, so its `NULL` was invisible and `NOT IN`
returned rows). Where that group is omitted — a body near `search.max_buckets`, see
[the `NULL` group](#group-by-the-null-group-and-keys-over-unnest) — a plain `SELECT <column>` body is
checked with one more query, an `IS NULL` filter, while a `GROUP BY` body's `NULL` stays invisible:
filter it out explicitly in that body (`… WHERE <col> IS NOT NULL GROUP BY …`).

`DELETE` and `UPDATE` take the same `WHERE` subqueries as `SELECT`, with the same venue rules:

```sql
DELETE FROM orders WHERE customer_id IN (SELECT id FROM customers WHERE region = 'EU');
UPDATE orders SET status = 'eu' WHERE customer_id IN (SELECT id FROM customers WHERE region = 'EU');
```

### Subquery forms that are still refused

Each of these is refused, never silently mis-executed. Most are refused **by name**, with the rewrite
in the message; where the refusal is a bare `end of input expected` instead, it is said so, because a
message that names nothing is the one you will need this page for:

- **`LATERAL`** — a derived table that reads an alias from the enclosing `FROM`
  (`FROM orders o, (SELECT id FROM customers WHERE id = o.customer_id) d`). Move the condition to the outer
  `WHERE`, or write it as a correlated `WHERE` subquery. *Named only in that comma-`FROM` spelling: the
  `LATERAL` keyword itself (`FROM o, LATERAL (…)`, `JOIN LATERAL …`) is a bare syntax error.*
- **A subquery in `HAVING`** — any subquery, correlated or not. Compute the value separately, or move the
  condition to `WHERE`.
- **A subquery in the `SELECT` list** — `SELECT (SELECT MAX(amount) FROM orders) AS m …` does not parse.
- **A `UNION ALL` body** — `IN (SELECT a FROM t1 UNION ALL SELECT a FROM t2)`. Write one subquery per branch.
- **A `FROM`-less body** — `IN (SELECT 1)`. Write the literal list instead.
- **More than one projected column** — an `IN` / quantified / scalar body must project exactly one column, so
  `IN (SELECT * FROM customers)` is refused.
- **A QUOTED outer reference** — `WHERE o.customer_id = "c"."id"`. Write it unquoted; the engine rewrites
  an outer reference onto the extracted leg, and a quoted identifier is not rewritten.
- **A correlated body that is not a single Elasticsearch source** — its own `JOIN`, comma-separated `FROM`,
  `JOIN UNNEST`, derived table or window function. Move the construct to the outer `FROM` and correlate
  against it.
- **A scalar or quantified subquery on the LEFT of the comparison.** `WHERE (SELECT COUNT(*) FROM orders o
  WHERE o.customer_id = c.id) > 5` is rejected, and the message it produces (`Unbalanced parentheses`) does
  not say why. Flip the comparison — `WHERE 5 < (SELECT COUNT(*) …)` means the same thing and is accepted.
  The subquery must be the right-hand operand.
- **A column list on the derived table's correlation name** — `FROM (SELECT id FROM orders) AS d (x)`.
  Alias the columns inside the body instead: `(SELECT id AS x FROM orders) AS d`. *Syntax error, not
  a named refusal.*
- **A subquery in a `CASE WHEN` condition** — refused by name, with the rewrite: filter in `WHERE`, or
  compute the flag in a separate query.
- **A subquery in a `JOIN … ON` clause.** ⚠️ Its message names neither subqueries nor a rewrite — it
  reads *"ON clause … must use either equality operator or AND predicate"*. Join on a plain equality
  and move the subquery to `WHERE`.
- **A `WHERE` subquery in a `CREATE MATERIALIZED VIEW`** — refused by name: an Elasticsearch transform
  cannot run the inner query. Resolve the subquery into the view's own source, or keep it in the
  queries you run against the view.
- **A `FROM`-less `SELECT` as a set-operation branch** — `SELECT 1 UNION ALL SELECT id FROM orders`.
  *Syntax error, not a named refusal.* Note this is the one place the connection-handshake idiom
  `SELECT 1` does not compose.

> ⚠️ **One mistake in this family is NOT refused, and it is the easiest one to make.** An
> **unqualified** outer reference — `WHERE EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = id)`
> instead of `… = c.id` — is a perfectly legal statement, so nothing can reject it. The bare `id`
> binds to the subquery's OWN table, the statement stops being correlated, and it runs as an
> ordinary uncorrelated subquery: **HTTP 200, and different rows from the ones you meant.** It is
> the only item here that fails silently rather than loudly.
>
> Always qualify the outer reference with the outer query's alias, and leave it unquoted.

### Licensing

A **correlated** subquery counts as one relational operation against your plan's `maxJoins` allowance, the
same as a JOIN clause — it is a semi-, anti- or aggregate-join the engine executes over two extracted
sources. A **derived table** costs nothing on its own; the JOINs *inside* it count, at any nesting depth.

## Set operators

**Since engine `0.24.0`.** Earlier releases accept `UNION ALL` only and reject every other spelling at the
parser.

| Spelling | Duplicates | Runs where | Needs `softclient4es-arrow-extensions`? |
| --- | --- | --- | --- |
| `UNION ALL` | kept | Elasticsearch: one `_msearch`, or one search per branch where a branch needs it; results concatenated in branch order | **No** — every venue, a plain REPL included |
| `UNION` / `UNION DISTINCT` | removed | The relational engine | **Yes** — arrow-extensions `0.3.4` |
| `INTERSECT` / `INTERSECT ALL` | removed / kept | The relational engine | **Yes** — arrow-extensions `0.3.4` |
| `EXCEPT` / `EXCEPT ALL` | removed / kept | The relational engine | **Yes** — arrow-extensions `0.3.4` |

Elasticsearch has no operation that de-duplicates or intersects across independent searches, so everything
but `UNION ALL` is executed by the same relational engine that runs cross-index JOINs and derived tables. A
venue without that jar refuses the statement rather than answering from one branch.

A branch may carry anything a `SELECT` can carry — `GROUP BY`, a `JOIN`, a derived table, a CTE, a
correlated subquery. A branch that needs the relational engine on its own account routes the whole
statement there.

Full syntax, precedence and the matching rules: [Set operators](dql_statements.md#set-operators).

### Columns match by position

Branches are matched **column by column**, and the result takes the **first branch's** column names — the
standard's rule (SQL-92 §7.10), and what every other SQL engine does. Column names are never compared, so
`SELECT id AS x … UNION ALL SELECT id AS y …` returns **one** column named `x` carrying both branches' ids.

> **Changed in `0.24.0`:** before this release branches were matched **by name**, so a column
> the other branch did not name came back `NULL` — including for the first branch's own rows. If you have a
> `UNION ALL` written against the old behaviour, check that its branches project their columns in the same
> order.

A branch written as a bare `SELECT *` declares no column list, so there is nothing to match positionally;
such a branch is matched by name instead and its width cannot be checked. Name the columns explicitly
whenever a branch's shape matters.

### Set-operator forms that are still refused

Each is rejected by name, never silently mis-executed:

- **A set operation as a subquery body** — `WHERE a IN (SELECT … UNION SELECT …)`. Write one subquery per
  branch.
- **A parenthesised set operation** — both `(a UNION b) INTERSECT c` and a whole statement wrapped in
  parentheses. To group against the default precedence (`INTERSECT` binds tighter than `UNION` / `EXCEPT`),
  use a derived table: `SELECT * FROM (a UNION b) AS g INTERSECT c`.
- **A trailing `ORDER BY` / `LIMIT` after the last branch** of a `UNION`, `INTERSECT` or `EXCEPT` — it would
  silently bind to that branch alone. Parenthesise the branch to keep it there, or wrap the whole operation
  in a derived table to order or limit the result. `UNION ALL` is unchanged: its `ORDER BY` / `LIMIT` have
  always applied per branch.
- **A set operation across catalogs** — mixing branches with catalog-qualified names (`` `cluster_b`.orders ``).
  Catalogs are resolved by their position in the SQL text, so a branch could run on the wrong cluster; the
  planner refuses rather than risk it. Run each branch as its own statement, or drop the catalog prefix.
- **`CORRESPONDING` / `CORRESPONDING BY`** — SQL's opt-in for name-based matching. Not implemented;
  positional matching is the only mode.

### Licensing

A set operation costs **nothing** against your plan's `maxJoins` allowance — like a derived table, it is the
JOINs and correlated subqueries *inside* the branches that count, at any nesting depth.

## Quoted identifiers — residual limits

Quoted column names, aliases and **table names** work in both spellings, in every statement —
`SELECT`, `DELETE`, `INSERT`, `UPDATE`, `CREATE`, `DROP`, `ALTER` and the rest
(``INSERT INTO `prod_eu`.dest``, ``UPDATE `orders` SET "a" = 1``,
`CREATE TABLE "dest" ("c" INTEGER)`) — see
[Quoted identifiers](dql_statements.md#quoted-identifiers) and
[Qualified and quoted table names](dql_statements.md#qualified-and-quoted-table-names). Five things
they do **not** cover yet:

- **Quoting each part of a dotted index name splits it.** ``FROM `logs-2025`.`03` `` reads index
  `03` under the qualifier `logs-2025`, because a quoted part followed by a dot is a qualifier by
  definition. Write the whole name as one lexeme instead — ``FROM `logs-2025.03` `` or
  `FROM "logs-2025.03"` — or leave it bare (`FROM logs-2025.03`). All three read the index
  `logs-2025.03`.

- **A qualifier must be quoted from the FIRST part.** `FROM prod_eu."bi_events"` mixes the
  spellings, so the leading run of quoted parts is empty and the whole operand is read as ONE index
  name, `prod_eu.bi_events`. Quote the first part too (`FROM "prod_eu"."bi_events"`) if you meant
  `prod_eu` as a qualifier, or leave both bare if you meant the dotted index name.

- **A dot inside a quoted COLUMN name is still a qualifier.** `` SELECT `a.b` FROM t `` is read as
  the column `b` qualified by `a`, exactly as `SELECT a.b` is — there is no way to address an
  Elasticsearch field whose own name contains a dot. (A quoted *table* name is the opposite: its
  dots are literal.) Quoting makes it *look* as though there should be; there is not.

- **A dot and the name part after it must be adjacent — in a column name.** `SELECT a.b` is a
  qualified name; `SELECT a . b` is rejected, and so is a name left with a trailing dot
  (`ORDER BY b. DESC`). This is deliberate: when the dot was allowed to float, `ORDER BY b. DESC`
  silently parsed as a column named `b.DESC` sorted *ascending*. A **table**-name qualifier is
  deliberately more tolerant (`FROM "prod_eu" . bi_events` is accepted), because that spelling has
  always been accepted there and tightening it would have moved which index the statement reads.

- **A qualifier shares a namespace with a real dotted index name.** When one `FROM` names the same
  index under two different qualifiers, the engine tells the two apart by their qualified reference
  — so `SELECT a FROM a.orders q, "a".orders o, "b".orders p` uses `a.orders` both as a real index
  (what `q` reads) and as the qualified reference of `"a".orders`. Both readings of that statement
  are wrong, it was already wrong before, and it is not worth machinery: do not qualify two
  same-named indices with a name that is itself a real index.

> ⚠️ **Federation reads a qualifier differently from the engine.** A cross-cluster statement whose
> table names are FULLY quoted — ``FROM `prod_us`.`orders` `` rather than ``FROM `prod_us`.orders``
> — is not recognised by Federation's catalog pre-processor, so it is forwarded to the default
> cluster instead of the one you named. Before this release such a statement failed loudly in the
> parser; now it parses, so the mis-routing is silent. **On the federation path, leave the table
> name itself unquoted** (`` `prod_us`.orders ``) until this is fixed — see
> [joins.md](joins.md#row-2--cross-cluster-conveyor).

## Not yet supported

- **Recursive CTEs** (`WITH RECURSIVE …`) and **CTE column lists** (`WITH a (x, y) AS …`), both refused by name. Plain non-recursive CTEs work since engine `0.24.0`, with two further limits: a `WITH` clause is accepted only at the top of a `SELECT` (not inside a subquery body, CTAS, `INSERT … SELECT` or a materialized view), and a CTE body may not name the CTE itself — unlike PostgreSQL, which binds such a name to the base table, this engine rejects it.
- **Running totals and window frames** — an `ORDER BY`, a frame (`ROWS BETWEEN …`) or a `LIMIT` inside the
  `OVER` of an aggregate (`SUM(n) OVER (ORDER BY id)`) is refused by name (*since engine `0.26.0`*; earlier
  releases ignored it and answered a wrong value). An aggregate window takes `PARTITION BY` only, and its
  value is the whole partition's. See [Window Functions](dql_statements.md#window-functions).
- **Positional / tiling window functions**: `NTILE`, `LAG`, `LEAD` — not yet implemented. (Note: `PERCENTILE_CONT` / `PERCENTILE_DISC` — percentile *aggregates* — already work; the positional/tiling window functions are a different family.)
- **`SELECT TOP n PERCENT` and `SELECT TOP n WITH TIES`**, both refused *by name*. `TOP n` itself
  works and is a spelling of `LIMIT n`. Take the plain row count, or compute the percentage
  yourself. ⚠️ Because `PERCENT` is recognised in that position, a column of that name cannot be the
  sole select item directly after `TOP n` — write `SELECT TOP 5 t.percent FROM t AS t`, or quote it.
- **`SELECT DISTINCT TOP n`** — rejected. Write `SELECT DISTINCT … LIMIT n`. (The reverse order,
  `SELECT TOP n DISTINCT`, happens to parse, but it is not valid T-SQL and is not a supported
  spelling.)
- **The ODBC/JDBC escape sequences** — `{fn …}`, `{d '…'}`, `{ts '…'}`, `{oj …}`, `{escape '…'}`.
  A tool that emits `{fn TIMESTAMPADD(SQL_TSI_DAY, -89, CURRENT_DATE)}` is refused, even though the
  `TIMESTAMPADD(…)` inside it is now accepted on its own. Turn escape processing off in the client,
  or write the call without the braces.
- **MySQL's null-safe equality operator `<=>`** (`a <=> b`, i.e. `a = b OR (a IS NULL AND b IS NULL)`). A BI tool set to a MySQL dialect can emit it in a `JOIN … ON`. Write the expansion, or `=` when neither side is nullable.

When they arrive they will be a driver-side enhancement — single-cluster customers get them by upgrading the driver (JDBC / ADBC / sidecar), with no infrastructure change and no federation server required.

### What a not-yet-supported query looks like

A **recursive** CTE is rejected by the parser today, by name:

```sql
-- Not supported: WITH RECURSIVE is refused — only non-recursive CTEs are accepted.
WITH RECURSIVE subordinates AS (
  SELECT id, manager_id FROM employees WHERE id = 1
  UNION ALL
  SELECT e.id, e.manager_id FROM employees e JOIN subordinates s ON e.manager_id = s.id
)
SELECT id FROM subordinates;
```

There is no rewrite that recovers arbitrary-depth recursion. Flatten the hierarchy at index time (store a
path or a level on each document), or run one statement per level.

The **non-recursive** CTE and the set operator below, on the other hand, both run since engine `0.24.0` —
a CTE reference is a derived table, so each executes on the relational engine and carries the same venue
requirement:

```sql
WITH eu_departments AS (SELECT id FROM departments WHERE region = 'EU')
SELECT e.name FROM employees e JOIN eu_departments d ON e.department_id = d.id;

SELECT customer_id FROM orders_q1
INTERSECT
SELECT customer_id FROM orders_q2;
```

> ⚠️ **A CTE cannot be named inside a `WHERE` subquery body.**
> `WITH eu AS (…) SELECT name FROM employees WHERE department_id IN (SELECT id FROM eu)` parses, but
> the reference inside the body is not resolved: the body reaches Elasticsearch asking for an index
> called `eu`, and the statement fails with a `404 index_not_found_exception` naming it. Loud, never
> silent. Read the CTE in `FROM` or `JOIN`, as above.

## Temporary tables are not supported

`CREATE TEMPORARY TABLE` and `CREATE [LOCAL | GLOBAL] TEMPORARY TABLE`, with or without
`ON COMMIT { PRESERVE | DELETE } ROWS`, are **refused by intent**, and the error names the
construct. Two reasons, both structural:

- **An Elasticsearch index is cluster-global and has no session scope.** It is visible to every
  client that can read the cluster, and there is no session for it to belong to or be cleaned up
  with — the JDBC and ADBC drivers have no server process at all, so nothing can be told that a
  connection ended.
- **`ON COMMIT … ROWS` is transaction semantics, and Elasticsearch has no transactions.** There is
  nothing to honour, and accepting the clause to ignore it would silently change how long your data
  lives.

Use `CREATE TABLE` for a regular index and `DROP TABLE` it when you are done.

Tableau's connection-capability probe issues a `CREATE TABLE` / `DROP TABLE` pair against a
`#`-prefixed name, and its SQL-92 dialect issues `CREATE LOCAL TEMPORARY TABLE`. Every one of those
statements is refused, and Tableau then takes its documented fallback. For what that fallback costs —
and why a `.tdc` customization file cannot skip the probe — see
[Tableau: the temp-table probe](../client/bi_tools.md#tableau-the-temp-table-probe).

A plain `CREATE TABLE` against a probe-shaped name is refused too, but on Elasticsearch's index
naming rules rather than on the temporary-table grammar: an index name must be lowercase and cannot
contain `\`, `/`, `*`, `?`, `"`, `<`, `>`, `|`, a space, a comma or `#`. The error names every rule
the name breaks.

> **Note on what "not session-scoped" does and does not imply.** It is not that Tableau requires
> session scope — Tableau's own capability `CAP_TEMP_TABLES_NOT_SESSION_SCOPED` exists precisely for
> sources that *"use regular tables to simulate temp tables"*. So a future release could choose to
> serve temporary tables with something other than a session. The reason we do not is a cost and a
> safety argument, not an impossibility: every temporary table would be a cluster-state update
> serialised through the elected master, and anything that failed to clean them up would accumulate
> indices in your production cluster until the per-node shard limit refused **all** index creation,
> yours included.

## A table created with `PARTITION BY` is not reached by its name

`CREATE TABLE t (...) PARTITION BY d (DAY)` creates an index template, not an index. `INSERT INTO t`
and `COPY INTO t` answer a 404, and so do the other statements that name `t` (`SELECT`, `UPDATE`,
`DELETE`, `ALTER`, `TRUNCATE` and `DROP TABLE`). `DESCRIBE` and `SHOW CREATE TABLE` answer its
definition. Write to its partitions (`t-2025-12-10`) with another client: Elasticsearch creates each
one from the template with its first document. Read them with `SELECT ... FROM t-*`.

## Upserts and updates over `DEFAULT` and computed columns

In a table whose columns have a `DEFAULT` or are computed (`SCRIPT AS`), these writes store values you
did not ask for, and no error says so:

- `INSERT … ON CONFLICT DO UPDATE` that leaves out a column with a `DEFAULT` writes the default over the
  stored value. With `s KEYWORD DEFAULT 'new'` and a row whose `s` is `'paid'`,
  `INSERT INTO t (id, n) VALUES (1, 2) ON CONFLICT DO UPDATE` sets `s` back to `'new'`.
- The same statement computes the computed columns from the columns it gives alone: one whose source
  column is left out becomes `NULL`. Give the statement every column that has a `DEFAULT` and every
  column a computed column reads.
- `UPDATE … SET` does not compute the computed columns again: they keep the value of the last `INSERT`.
  Write the row with an upsert that gives its columns instead.
- `INSERT … ON CONFLICT DO NOTHING` (and the same clause of `COPY INTO`) does not keep the stored row: it
  replaces it, as a plain `INSERT` does. An `INSERT … SELECT … JOIN` refuses the clause. To write only
  the rows the table does not hold, filter them: `INSERT INTO t (id, n) AS SELECT id, n FROM src WHERE
  id NOT IN (SELECT id FROM t)`.

An upsert into a table with neither keeps the columns it leaves out.

## `STDDEV` / `VARIANCE` over a transformed expression — Elasticsearch 6 refuses it

`STDDEV(YEAR(hire_date))`, `VARIANCE(ABS(salary))` and the rest of the `extended_stats` family over
a transformed operand (plain or `OVER (PARTITION BY …)`) compute correctly on **Elasticsearch 7, 8
and 9**. On **Elasticsearch 6** the query is refused with a `400` — *"STDDEV/VARIANCE over a
transformed expression is not supported on Elasticsearch 6 …"* — because the client library the
driver builds on drops the aggregation script on that line (elastic4s#4100) and the 6.x line is
unmaintained, so the fix cannot reach it; until this rule, the query silently returned the statistic
of the **raw** field. Aggregate over a raw field there, or use Elasticsearch 7+. That refusal is
permanent. See [STDDEV / VARIANCE family](functions_aggregate.md#function-stddev--variance-family).

## A pattern and several values on one GROUP BY key — Elasticsearch 6 refuses it

A `HAVING` condition on the grouping key is applied by the `terms` filter, which holds one list of
kept terms and one of removed terms. **Elasticsearch 6** applies the two together only when both
are patterns (`LIKE` / `RLIKE`) or both are values, so a pattern in one list and **two or more**
values in the other is refused with a `400` — *"HAVING cannot filter the GROUP BY key … on
Elasticsearch 6 …"*:

```sql
-- refused on Elasticsearch 6; answered on 7.11 and later
SELECT city, COUNT(*) AS cnt FROM dql_users GROUP BY city
HAVING city LIKE 'P%' AND city NOT IN ('Pau', 'Pise');
```

Write the value list as ONE `RLIKE` pattern — a pattern too, so the pair is applied on every
release (escape any regular-expression metacharacter a value carries, e.g. `'a\.b'` for `a.b`):

```sql
SELECT city, COUNT(*) AS cnt FROM dql_users GROUP BY city
HAVING city LIKE 'P%' AND city NOT RLIKE 'Pau|Pise';
```

A single value in either list is unaffected, and so is every other combination.

## A fractional number compared with an integer GROUP BY key needs the mapping

`HAVING year = 2025.5` over an integer grouping key keeps no group, `HAVING year <> 2025.5` keeps
every group but the `NULL` one, as SQL answers: no integer equals that number, while Elasticsearch would round it down
and keep the group `2025`. The rule needs the index mapping; an index pattern or several indices
have one too, merged over the indices they match into the wider type. Where no mapping is known — a pattern that matches no index, or a key the matched indices map with
types a `UNION ALL` gives no common type (a `long` in one, a `date` in another) — the number is
rounded down by Elasticsearch, without an error. A user who may not read the mapping is typed from
`_field_caps` (*since `0.25.0`*), so the rule applies to that user too. A key grouped from an `UNNEST` keeps the refusal with a `400` — *"HAVING cannot compare the
integer GROUP BY key … with 2025.5 …"*: compare it with a whole number. See
[Conditions on the GROUP BY key](dql_statements.md#conditions-on-the-group-by-key).

## `DATE_FORMAT` / `DATETIME_FORMAT` of a bare date column as a GROUP BY key — Elasticsearch 6.8 refuses it

`DATE_FORMAT(created_at, '%Y-%m-%d')` and `DATETIME_FORMAT(ts, '%Y-%m-%d %H:%i:%s')` — the operand a
**bare `date` column** — work on every release in a `SELECT` and a `WHERE`. On **Elasticsearch 6.8**
a `date` doc-value reaches Painless as a `JodaCompatibleZonedDateTime`, which the formatter cannot
read, so there the column is first made the UTC `ZonedDateTime` it holds.

As a **`GROUP BY` key**, such a format is refused by name on 6.8. Wrap the column:
`GROUP BY DATE_FORMAT(DATE_TRUNC(created_at, DAY), '%Y-%m-%d')` or
`GROUP BY DATE_FORMAT(CAST(created_at AS DATE), '%Y-%m-%d')` returns exactly what the bare column
returns on 7+. See [DATE_FORMAT](functions_date_time.md#date_format) and
[DATETIME_FORMAT](functions_date_time.md#datetime_format).

## A boolean literal cast to a number — Elasticsearch 6.8 fails it

`CAST(TRUE AS INT)` fails on **Elasticsearch 6.8**, in a `SELECT` over an index and in a FROM-less
`SELECT` alike: Elasticsearch cannot compile the script it becomes (`(true ? 1 : 0)`), and the search
answers a `script_exception`. A boolean **column** cast to a number (`CAST(active AS INT)`) runs on
6.8, and so does `CASE WHEN active THEN 1 ELSE 0 END`. Elasticsearch 8 answers `1`.

## `COALESCE` over a function answers `NULL`

⚠️ **Engine `0.26.0` and earlier.** Where `name` is `NULL`, `COALESCE(UPPER(name), 'none')` answers `NULL`,
not `'none'`, without an error: a `WHERE` does not find the row, a `GROUP BY` leaves it out, a computed
column stores nothing. So it is over `LENGTH` and `TRIM`; over `ABS` or `ROUND` the query fails. `COALESCE`
over a column, a `CAST` or a part of a date (`YEAR`) is right. Put the default inside the function, or
write a `CASE`:

```sql
SELECT UPPER(COALESCE(name, 'none')) AS n FROM customers;
SELECT CASE WHEN name IS NULL THEN 'none' ELSE UPPER(name) END AS n FROM customers;
```

The next release corrects this.

## Arithmetic is not accepted inside a function, a `CAST` or a `CASE` branch

An arithmetic expression cannot be the **operand** of a function call, of a `CAST` or of a `CASE`
branch. The restriction is not specific to division, and parenthesising does not help:

| Written | Verdict |
|---------|---------|
| `CAST(a / b AS INTEGER)`, `CAST(a + b AS INTEGER)`, `CAST((a / b) AS INTEGER)` | Parse error |
| `FLOOR(a / b)`, `ABS(a / b)`, `COALESCE(a / b, 0)` | Parse error |
| `CASE WHEN b != 0 THEN a / b ELSE 0 END` | Parse error |
| `(a / b)::INTEGER`, `a / NULLIF(b, 0)`, `FLOOR(x)`, `CAST(x AS INTEGER)` | Accepted |

The rule is **directional**: arithmetic *over* a function call is fine, a function call *over*
arithmetic is not.

**The `::` spelling works.** Since `0.24.0`, `(a / b)::INTEGER` applies the cast, truncated toward
zero: `(n / m)::INTEGER` is `3` for 7 / 2 and `-3` for -7 / 2, and NULL for a zero divisor, in a
search and in a computed column. Before `0.24.0` the conversion was discarded and the result stayed
a DOUBLE. This holds for any operator (`(a + b)::BIGINT`), so a truncated quotient is one
expression:

```sql
-- instead of CAST(n / m AS INTEGER)
SELECT (n / m)::INTEGER AS whole FROM t;
```

## `%` by zero is not guarded by itself

The `0.24.0` rule that makes `a / 0` yield NULL covers `/` only. With integer operands `a % 0`
throws — HTTP 400 in a search, and in a computed column the ingest processor's `ignore_failure`
swallows it so the column is simply absent. With **floating** operands it produces `NaN`, which
Elasticsearch refuses to index, so **the whole document is rejected**.

Guard it with `NULLIF`: `a % NULLIF(b, 0)` answers NULL on the rows where `b` is `0` or missing, in
a search and in a computed column (before `0.24.0` it threw a `null_pointer_exception` on exactly
those rows). See [operators](operators.md#operator--mod).

## `ORDER BY` over arithmetic on a nullable column

`ORDER BY <arithmetic over a nullable column>` fails. The bridge emits a `number`-typed script sort,
and Elasticsearch rejects a sort script that can return null. Order by a stored column instead, or
make the expression a computed column and sort on that.

## `ORDER BY` a column the `SELECT` renames or computes

In a query over one table without a `GROUP BY`, `ORDER BY` takes the columns of the table. Elasticsearch
refuses, with a 400 (*No mapping found for [a] in order to sort on*), a sort on a name the `SELECT` gives:
a renamed column (`SELECT amount AS a … ORDER BY a`), or a computed one (`SELECT UPPER(city) AS u … ORDER BY
u`). It refuses the column's own name too, once the `SELECT` renames it (`SELECT amount AS a … ORDER BY
amount`). Leave the column you sort on under its own name, or sort around a [derived table](dql_statements.md#derived-tables):

```sql
SELECT d.a FROM (SELECT amount AS a FROM sales) AS d ORDER BY d.a;
```

## `ORDER BY` the alias of arithmetic over aggregates

`SELECT city, SUM(n) + 1 AS s FROM t GROUP BY city ORDER BY s` is refused by Elasticsearch with a `400`:
*Invalid aggregation order path [s]*. It orders groups by an aggregate, not by a calculation over
aggregates. Order by the aggregate (`ORDER BY SUM(n)`, or the alias of a plain `SUM(n)`), or sort the
result of a derived table, which runs on the
[relational engine](#which-forms-need-the-relational-engine):

```sql
SELECT d.city, d.s
FROM (SELECT city, SUM(n) + 1 AS s FROM t GROUP BY city) AS d
ORDER BY d.s DESC;
```

## `WHERE` does not read a `SELECT` alias

A condition of `WHERE` on an alias of the `SELECT` list answers no row, without an error: Elasticsearch
reads the alias as the name of a field the index does not hold. `GROUP BY`, `HAVING` and `ORDER BY` do
read an alias. Name the column in `WHERE`:

```sql
-- answers no row
SELECT city AS c, COUNT(*) AS cnt FROM t WHERE c <> 'Lyon' GROUP BY city;

-- answers the groups
SELECT city AS c, COUNT(*) AS cnt FROM t WHERE city <> 'Lyon' GROUP BY city;
```

## A function over an UNNEST column is refused

An `UNNEST` element is a separate (nested) Elasticsearch document, and a computed value is evaluated
against ONE document. A function **projected** over an UNNEST column — alone or beside a window
function — would be computed once per PARENT document, where the element's columns do not exist;
so would a WHERE condition whose function is not applied directly to the UNNEST column (unless the
column is only a `COALESCE` argument after a non-null literal, which `COALESCE` never returns).
Both used to answer HTTP 200 with wrong rows — the raw value, NULL, zero rows or every row — and are
now refused with a `400`: *"A function over an UNNEST column is not supported in …"*.

Answered: a cast or conversion of a bare UNNEST column (`CAST`, `TRY_CAST`, `SAFE_CAST`, `::`,
`CONVERT`, `DATE_TRUNC` of the column itself), its value converted as DuckDB does. A conversion
DuckDB refuses by type (a date to a number, a number to a `DATE` or `TIMESTAMP`, a text to a `DATE` /
`TIMESTAMP`), a `BOOLEAN` or `TIME` target, a chain of functions, a conversion beside a window
function, and an `ORDER BY` over a conversion stay unsupported.

```sql
-- refused
SELECT o.id, UPPER(items.product) AS product FROM dql_orders o JOIN UNNEST(o.items) AS items;

-- answered: select the column, compute the value from the returned rows
SELECT o.id, items.product FROM dql_orders o JOIN UNNEST(o.items) AS items LIMIT 100;
```

Without a `LIMIT`, an UNNEST projection, and a `WHERE` over an UNNEST element, return up to 100
elements per parent, or up to the index's own `index.max_inner_result_window` when that setting is
lower (over an index pattern, a list of indices or an alias over several indices, the lowest
setting among them). A parent holding more elements is
cut without an error: a 101-element parent returns 100 rows, its last element dropped.

Not affected by this refusal: a WHERE condition whose function is applied directly to the UNNEST
column and reads no parent column (`CAST(items.quantity AS VARCHAR) = '2'`, a date part such as
`YEAR(<column>) = 2025`), any condition without a function, aggregates over UNNEST columns, a
window function over an UNNEST column, over arithmetic of UNNEST columns or over a function applied
directly to one, and statements planned by the relational engine (cross-index JOIN, derived table,
CTE). See [JOIN UNNEST](dql_statements.md#join-unnest).

A derived table over `JOIN UNNEST` (answered by the arrow extension) names an inner column without
an alias by its short name (`items.product` is `product`), and needs no alias and no inner `LIMIT`,
within the elements an UNNEST projection returns per parent. Two inner columns whose short names
coincide (`o.id` and `items.id`) are refused: alias one of them (measured on Elasticsearch 8.18 and
6.8). See [JOIN UNNEST](dql_statements.md#join-unnest).

## `NOT` applies to one condition

`NOT` negates the one condition written after it, and only some spellings of it are accepted:

| Written | Verdict |
|---------|---------|
| `NOT price > 100`, `NOT status = 'x'` (before a comparison) | Accepted |
| `status NOT IN (...)`, `name NOT LIKE 'x%'`, `price NOT BETWEEN 1 AND 2`, `manager IS NOT NULL` | Accepted |
| `NOT (a = 1 OR b = 2)`, `NOT (price > 100)` (before a parenthesised group) | Parse error |
| `NOT is_active` (before a bare boolean column) | Parse error |
| `NOT status IN (...)`, `NOT name LIKE 'x%'`, `NOT manager IS NULL`, `NOT MATCH (...) AGAINST (...)`, `NOT ISNULL(x)` at the start of a condition | Parse error |
| `a = 1 AND NOT name LIKE 'x%'` (the same spellings right after `AND` / `OR`) | Accepted in some positions only: `a = 1 AND b = 2 AND NOT name LIKE 'x%'` is a parse error |
| `a = 1 OR NOT ISNULL(x) AND b = 2` (also with `ISNOTNULL(x)`) | Accepted, read as `a = 1 OR (ISNOTNULL(x) AND b = 2)` |
| `a = 1 OR NOT MATCH (t) AGAINST ('x') AND b = 2` | Refused: *"NOT ... cannot start conditions joined by AND after an OR"* |

Write the condition De Morgan's laws give instead of a `NOT` over a group (`NOT (a = 1 OR b = 2)` is
`NOT a = 1 AND NOT b = 2`), compare a boolean column (`is_active = false`), put the `NOT` of `IN`,
`LIKE`, `RLIKE`, `BETWEEN` and `IS NULL` after the column, write `ISNOTNULL(x)` for `NOT ISNULL(x)`
(and `ISNULL(x)` for `NOT ISNOTNULL(x)`), and move a negated `MATCH` to the end of its `AND` group
(`a = 1 OR (b = 2 AND NOT MATCH (t) AGAINST ('x'))`).

## Aggregates: what is refused, and what is not answered yet

Each of these is refused by name rather than answered wrongly, or is an answer this release does
not give yet:

- **`DISTINCT` inside an aggregate other than `COUNT` and `ARRAY_AGG` is refused** — `SUM(DISTINCT x)`,
  `AVG(DISTINCT x)`, the `STDDEV` / `VARIANCE` family and the percentiles, plain or over a window:
  Elasticsearch would compute them over every value. `COUNT(DISTINCT x)` is answered. See
  [Aggregate functions](functions_aggregate.md#function-count).
- **`GREATEST` / `LEAST` over an aggregate that can be NULL are refused in a `SELECT`**, per group
  and over the whole table (`GREATEST(MAX(n), 2)`, `GREATEST(MAX(d), MAX(d2))`): in a group with no
  value of the column Elasticsearch skips the calculation, so the group would answer NULL where SQL
  answers the largest of the other arguments. Over `COUNT` or `SUM`, and in a `HAVING`, they are
  answered. Select the aggregate on its own and apply `GREATEST` to the result.
- **A function over an aggregate in `HAVING` is refused** where the group filter cannot evaluate it —
  over a `SELECT` aggregate alias (`SELECT MAX(n) AS m … HAVING CAST(m AS VARCHAR) < '5'`), or one
  that rounds (`HAVING ROUND(AVG(x), 1) > 2`). Compare the aggregate itself. See
  [GROUP BY and HAVING](dql_statements.md#group-by-and-having).
- **`COALESCE(MAX(n), 0)` without a `GROUP BY`** fails with a script compile error. Read `MAX(n)` and
  apply the default to the result.
- **A computed constant beside an aggregate, without a `GROUP BY`, reads NULL**:
  `SELECT CURRENT_DATE AS t, COUNT(*) AS c FROM t`. Over a JOIN it is answered.
- **Beside a `GROUP BY`, an aggregate window reads the group's own aggregate**: in
  `SELECT city, COUNT(*) OVER () AS n FROM t GROUP BY city`, `n` is the group's number of rows, where SQL
  answers the number of groups. With a `PARTITION BY`, the window answers its value over the rows of the
  table. Give every window of such a statement the same `PARTITION BY`: two different ones add rows whose
  keys are `NULL`. Only the [rankings](dql_statements.md#row_number--rank--dense_rank-ranking-windows)
  are computed over the groups.
- **A scripted `MIN` alone** (`MIN(n + 1)`) runs its script twice per document on Elasticsearch 8: a
  cost, not a wrong answer.

## Windows: partitions that read NULL

A window statement joins each row to its partition's window values on what the partition's
`terms` aggregation reads: a `PARTITION BY` column's doc value (a `date` by its instant, as
Elasticsearch buckets it) and, for a function of a column named by a `SELECT` alias
(`SELECT UPPER(pk) AS up, SUM(n) OVER (PARTITION BY UPPER(pk))`), the function's own script. So a
partition column the `SELECT` list does not return is answered, whatever else the list holds, and
so is the column each window aggregates; a computed item of the `SELECT` list that takes the
partition column's name (`CONCAT(pz, '') AS pz`) is answered too, the window partitioning by the
column (*since `0.26.0`*: beside a plain column and without `*`, every window of the statement read
NULL, and so did the column it aggregates; a computed item taking the partition's name read NULL).
A `keyword` with a normalizer is partitioned by its normalized value, and a `DATE` value that is not
a whole day by its instant, as Elasticsearch buckets them. A `PARTITION BY DATE_TRUNC(d, <unit>)`
joins each row to the period its date is in, at UTC, weeks starting on Monday, whether `d` is in the
`SELECT` list or not, declared `DATE` or `TIMESTAMP`, a `date_nanos` or a date of any format, and
beside a computed item that takes `d`'s name (`UPPER(id) AS d`) (*since `0.26.0`*: only a row whose
date was exactly, to the millisecond, the first instant of its period was answered, the others read
NULL, and no row when `d` was not in the `SELECT` list or was declared `DATE`). A row that misses
its partition reads NULL under the windows of that partition only, the row's other windows and the
columns it returns keeping their values.

These partitions still read NULL:

- a partition named by a `SELECT` alias, on every row and without an error, in the ranking functions
  too: in `SELECT id, city AS c, COUNT(*) OVER (PARTITION BY c) AS n FROM t`, `n` is NULL. Write the
  column, or the function itself: `PARTITION BY city`, `PARTITION BY UPPER(city)`;
- a row with several values of the partition column reads NULL for the windows of that partition;
  a row with none (a missing field, a `null`, a `keyword` over its `ignore_above`) reads the
  windows of the partition of the rows with none, the `NULL` partition, as SQL does (*since
  `0.26.0`*: it read NULL), under a `PARTITION BY DATE_TRUNC(...)` too — except over a column the
  engine reads untyped, read into a class (`searchAs`, `scrollAs`), and where one column is
  partitioned both by a `DATE_TRUNC` of it and by itself or by another unit, the truncation not in
  the `SELECT` list (an item below), where it still reads NULL;
- a field of an `UNNEST` element (`PARTITION BY k.name` over `JOIN UNNEST(t.kids) AS k`), on every
  row;
- a column partitioned both by a `DATE_TRUNC` of it and by itself or by another unit, the
  truncation not in the `SELECT` list, in one window (`PARTITION BY d, DATE_TRUNC(d, MONTH)`) or in
  two (`PARTITION BY d` beside `PARTITION BY DATE_TRUNC(d, MONTH)`): a row whose date is not
  exactly the first instant of its period reads NULL, and one window can answer another's value
  (beside `PARTITION BY d`, the month window answers the count of `d`'s partition). Select the
  truncation under an alias (`DATE_TRUNC(d, MONTH) AS m`) and the one window is answered on every
  row; two windows are the next item;
- two windows partitioned by two keys of one column, the truncations selected under an alias
  (`PARTITION BY DATE_TRUNC(d, MONTH)` beside `PARTITION BY DATE_TRUNC(d, YEAR)`, or beside
  `PARTITION BY d`): the first of them in the `SELECT` list is answered, the other reads NULL on
  every row. Compute each of them in its own statement;
- read into a class (`searchAs`, `scrollAs`), a `PARTITION BY DATE_TRUNC(...)`, on a row whose date
  is not exactly the first instant of its period in UTC, and on every row when the column is not
  in the `SELECT` list, is declared `DATE` or has its name taken by a computed item of the `SELECT`
  list.

Beside `JOIN UNNEST`, a window partitioned by a column of the parent document is computed over the
parent documents, not over the rows the `UNNEST` produces: `COUNT(*) OVER (PARTITION BY t.g)` over
`idx AS t JOIN UNNEST(t.kids) AS k` counts a document with three elements once.

## Windows: partition keys that are refused, and `ARRAY_AGG`'s size

A window `PARTITION BY` Elasticsearch cannot partition as SQL does is refused with a 400 naming the
column, before anything runs (`run`, `DESCRIBE` and `CREATE TABLE … AS SELECT` alike; *since
`0.26.0`*: earlier versions answered NULL windows, per-element counts or Elasticsearch's own error). A `CREATE [OR
REPLACE] TABLE … AS SELECT` refused before anything runs leaves its target as it was (earlier
versions could empty an `OR REPLACE` target, or leave a new one behind empty, before refusing). A
`WHERE` subquery is the exception: its own query (a type refusal, an invalid date literal, a
`LIMIT`/`OFFSET` window beyond 65536 rows) and its answer (more than 65536 distinct values; several
rows, or a multi-valued cell, for a scalar subquery) are judged only when the statement runs. Such a
refusal, an Elasticsearch error on the query (on Elasticsearch 6.8, also a client-side refusal of the
translated query) or while copying, leaves the target of a `CREATE OR REPLACE TABLE … AS SELECT` as
it was (*since `0.26.0`*: earlier versions deleted it first; a partitioned target still is, see
[Replacing a table](ddl_statements.md#replacing-a-table), which also gives the rule for a query the
relational engine runs); a plain `CREATE TABLE … AS SELECT` leaves
its new table behind, empty or with the rows copied before the error. The partition keys refused:

- a column declared `ARRAY<X>`, or a field of a list of objects (`items.sku`): Elasticsearch puts
  a document in the partition of each of its values, where SQL partitions it by the whole list.
  Partition by a scalar column, or group the elements with `GROUP BY`. A column holding several
  values that no declaration names is not refused: its rows read NULL (see above);
- a column the indices of an index pattern, a list of indices or an alias over several indices map
  in different families of keys — numbers, dates and booleans; `ip`; text and `keyword` — such as
  a `date` in one index and a `keyword` in another, even when one of them holds no document or
  the `WHERE` keeps none of its documents. Partition by another column, or query the indices
  separately. A function over such a column (`PARTITION BY UPPER(pz)`) and a `GROUP BY` over it
  are not refused yet: Elasticsearch may drop the keys of one family, or fail the statement with
  its own error.

A function of a column that the `SELECT` list does not return
(`SELECT id, COUNT(*) OVER (PARTITION BY UPPER(k)) AS c FROM t`) is refused by Elasticsearch itself,
with a `400`: *Invalid aggregation name []*. Return it too:
`SELECT id, UPPER(k) AS uk, COUNT(*) OVER (PARTITION BY UPPER(k)) AS c FROM t`. `DATE_TRUNC` is the
exception: it needs no such item.

`ARRAY_AGG` answers every value of its partition or group, or fails (*since `0.26.0`*: it answered 2 or
3 values, or as many as the statement's `LIMIT`): without `LIMIT n` in its
`OVER` clause it asks for the source's `index.max_inner_result_window` values (100 by default; the
lowest of a pattern's indices), and a partition holding more fails the statement, naming the
setting and `LIMIT n`. `LIMIT n` answers the first n values and runs from 1 to the same setting;
outside that range the statement is refused before it runs. Over a source typed from `_field_caps`
(a user who may not read the mapping) the setting is unknown: the statement asks for 100 values,
and an index whose setting is lower fails at the first fetch with Elasticsearch's own error. See
[ARRAY_AGG](functions_aggregate.md#function-array_agg).

## GROUP BY: the NULL group, and keys over UNNEST

- **The `NULL` group is omitted where it would exceed `search.max_buckets`.** *Since `0.26.0`* a
  `GROUP BY` answers the `NULL` group, as SQL does (see
  [GROUP BY and HAVING](dql_statements.md#group-by-and-having)), and Elasticsearch counts the
  buckets that hold it against `search.max_buckets`, empty or not: one for one level, a few more
  for several levels or for a key of an `UNNEST` element. A `GROUP BY`
  that close to the limit — 65,536 groups of one level at the default — fails with *too many
  buckets* with them, so it is answered without its `NULL` group, as before `0.26.0`, and a warning
  naming `search.max_buckets` is logged. Raise `search.max_buckets` to keep it. A `NOT IN` over
  such a `GROUP BY` body does not see its `NULL` either. A statement that is asked again because its
  page could not tell its first groups, or that must read every group, follows the next point instead.
- ⚠️ **Past 65,536 groups, a `GROUP BY` without a `LIMIT` is cut without an error** (engine `0.26.0`).
  `SELECT customer_id, COUNT(*) FROM orders GROUP BY customer_id` over 65,600 customers answers
  65,536 of them. A derived table, a `WHERE` subquery or a `JOIN` that reads such a `GROUP BY` reads the
  same groups, so its rows may be missing too. When a key may have that many values, count them first
  (`SELECT COUNT(DISTINCT customer_id) FROM orders`, approximate), then group by parts with a `WHERE`
  on the key (`WHERE customer_id < 50000`, then the rest). The next release corrects it.
- **Past 65,536 groups in all, a `GROUP BY` with a `LIMIT` is answered, answered with a warning, or
  refused.** Elasticsearch answers no more groups than that, counted over all the levels of a
  multi-column `GROUP BY` (its `search.max_buckets`). The statement is answered as usual when the
  groups it does answer hold the first ones: `ORDER BY` the keys, or `COUNT`, `SUM`, `MIN`, `MAX`,
  `AVG` or a percentile, ascending or descending, `NULLS FIRST` or not, however many groups have no
  value. It is refused with a `400` that says why when every group must be read: `NULLS FIRST` over an
  index of several shards, with a `HAVING` or not (a group with no value on one shard may have one on
  another), a ranking of the
  groups [whose first ones do not carry their ranks](dql_statements.md#row_number--rank--dense_rank-ranking-windows), and an `ORDER BY` over an
  aggregate of the elements of an `UNNEST`; and, over several keys, when `NULLS FIRST` or a ranking
  needs every value of the first key and it has more. With a `HAVING`, and none of those, it is not
  refused, unless Elasticsearch refuses the first request itself (too many buckets): it is answered
  from the groups Elasticsearch gives, and where the `HAVING` may have removed some of the first ones a
  warning is logged, as a group it keeps may then be missing
  (`HAVING COUNT(*) = 100 ORDER BY COUNT(*) DESC`); `HAVING COUNT(*) >= 100 ORDER BY COUNT(*) DESC` and
  `HAVING AVG(n) > 5 ORDER BY AVG(n) DESC` are exact. One case is neither refused nor warned
  of: over several keys ordered by an aggregate, or by a key other than the first, where
  Elasticsearch accepts more buckets than that (6.8, or a raised `search.max_buckets`), only the
  65,536 values of the first key with the most rows are read. Narrow such a statement with a `WHERE`.
- **The first groups by an aggregate are approximate over an index of several shards.** For
  `GROUP BY city ORDER BY AVG(price) DESC LIMIT 10`, each shard sends its own first groups, ordered by
  its own part of their documents, and Elasticsearch merges those: a group whose documents are split
  between the shards may be missing, or its aggregate computed over some of them only. The ranks
  of `RANK() OVER (ORDER BY COUNT(*) DESC) ... LIMIT 10` count those first groups. An index of one
  shard, a `LIMIT` that covers every group, an `ORDER BY` of the keys, and one whose groups with no
  value come first (`NULLS FIRST`) are exact.
- **A key whose script is not one expression forms no `NULL` group**, as before `0.26.0`: a
  `GROUP BY` key the engine computes with a script it writes as several statements cannot be
  tested for `NULL` in a query condition. A materialized view stores no `NULL` group for such a key
  either, nor for any key with an `INNER JOIN` or below Elasticsearch 7.10 (see
  [Materialized Views](materialized_views.md#limitations)). Count those rows apart, with
  `WHERE <key> IS NULL`.
- **`RLIKE` beside another condition on the same key in `HAVING` is refused** — `HAVING k = 'a' OR k
  RLIKE 'b.*'`: the engine matches a regular expression against the whole key, as Elasticsearch
  does, where DuckDB matches part of it, and which reading such a combination should follow is not
  settled. An `RLIKE` alone, or combined by `AND` with an aggregate, is answered as a whole-key match.
- **A `float` or `half_float` key compared with a value no float holds is refused** (a
  `half_float` key since `0.25.0`: it was not checked, and such a comparison could keep no group).
  See [Conditions on the GROUP BY key](dql_statements.md#conditions-on-the-group-by-key).
- **A root aggregate beside an `UNNEST` key is not answered per group.** `COUNT(*)`, `COUNT(t.id)`
  or a `SUM` of a root field beside a `GROUP BY` key of an `UNNEST` element (`… JOIN UNNEST(t.items)
  AS i GROUP BY i.sku`) answers one count over the index, or NULL, instead of one per group. An
  aggregate of the array itself (`MIN(i.qty)`, `COUNT(i.sku)`) is answered per group.
- **Over two `UNNEST`s, an aggregate reads only its own array**: over `JOIN UNNEST(t.items) AS i
  JOIN UNNEST(t.tags) AS g`, `COUNT(i.qty)` counts the elements of `items`, not the rows of the join.

## Types and values

- **`LIKE`, `RLIKE`, `<`, `<=`, `>`, `>=` and `BETWEEN` over a `VARCHAR`, and an enrich policy's or a
  watcher's `WHERE` over one, compare its words**, not the whole value; use a `KEYWORD`. `=`, `<>`, `IN`
  and `NOT IN` compare the whole value (*since `0.26.0`*), but in the three cases below. To find a word
  in a text, use [`MATCH … AGAINST`](functions_string.md#full-text-search-function).
- **A `VARCHAR` of a nested object (`ARRAY<STRUCT>`) without a `KEYWORD` sub-field is compared word by
  word** by `=`, `<>`, `IN` and `NOT IN`: `items.product = 'Paris Nord'` finds nothing, and
  `items.product <> 'Paris Nord'` finds that row too. Give it a sub-field (`product VARCHAR FIELDS (raw
  KEYWORD)`) and reload the rows: a row loaded before the sub-field was added is still compared by its
  words.
- **A `VARCHAR` whose value `_source` does not hold is compared word by word** in the same way: a
  field filled by `copy_to`, an index whose `_source` is disabled or leaves the column out, an `alias`
  field. Use a `KEYWORD`. So is a column that an index pattern maps `VARCHAR` in one index and as a
  number or a date in another.
- **A `VARCHAR` list that holds a value with no letter nor digit beside one with words** (`['', 'x']`,
  `['--', 'alpha']`) is not found by `= ''` or `= '--'`, and is by `<>`. Use a `KEYWORD`, or give the
  column a `KEYWORD` sub-field.
- **A `CASE` / `COALESCE` whose arguments have no common type is refused**, with DuckDB's reason. See
  [The type of a conditional](functions_conditional.md#the-type-of-a-conditional).
- **A `date_nanos` column is a TIMESTAMP read to the nanosecond** (*since `0.25.0`*: it had no SQL
  type), and `dn + 1` / `dn - 1` move it by days keeping its nanoseconds, but an aggregate (`MIN`,
  `MAX`), a `GREATEST` / `LEAST` and a window partition over it compute in milliseconds, as
  Elasticsearch's doc values and aggregations do, and so does a number of days added to a
  function's result over it (`DATE_TRUNC(dn, MONTH) + 1`), to a per-group value or in an ingest
  script. Over Arrow Flight SQL and ADBC, where a timestamp travels as `Timestamp(MS)`, a `date_nanos`
  value arrives at millisecond precision (`…00.123456789Z` reads `…00.123`); through the relational
  engine (a JOIN, for instance) it arrived as its text, nanoseconds included, before
  arrow-extensions `0.3.5`. A plain query through the JDBC driver keeps the nanoseconds.
- **An `unsigned_long` value above 2^63-1 is answered as stored**, a `java.math.BigInteger` in a
  `BIGINT` column (core has no unsigned type); every smaller value is a `Long`. Three reads of such a
  value are not answered: a computed column over it reads the negative number Elasticsearch's scripts
  give (`-2` for 2^64-2); selecting it from an `UNNEST` element fails the statement on the
  Elasticsearch 8 and 9 clients; and a window partitioned by an `unsigned_long` column fails on
  Elasticsearch 8.
- **A `flattened` field, an `alias`, a `wildcard`, a `match_only_text`, a `version` or a `geo_shape`
  field has no SQL type** (`ANY`): its values are answered as read.
- **A `constant_keyword` value is read from its doc value** where a row reads the column; a
  `FIRST_VALUE` / `LAST_VALUE` over one reads `_source`, and answers NULL.
- **Arithmetic over an `ip` or a `constant_keyword` field is refused by type** (*since `0.25.0`*), as
  over any `KEYWORD`: `ip + 1` used to answer the text `'10.0.0.11'`. Cast it first.
- **A column of a mapping type core now types is compared and combined by that type** (*since
  `0.25.0`*), as a column declared with it: `u = k` (`unsigned_long` against `keyword`), `ip > n`,
  `sf > d`, `dn * 2` and `dn / 2` are refused, where they used to answer a text comparison or fail in
  Elasticsearch; so is a `CASE`, `COALESCE`, `NULLIF`, `GREATEST` or `LEAST` whose arms have no common
  type (`COALESCE(ip, 2)`, `COALESCE(sf, k)`, `GREATEST(dn, n)`), and the same over a field the
  indices of a pattern map as `keyword` and `long` (a VARCHAR). Cast one side first
  (`CAST(u AS VARCHAR) = k`).
- **A `type` written in a column's options is that field's mapping type** (`c VARCHAR OPTIONS (type
  = 'keyword')`): beside another mapping type in an index pattern, a native one included, the column
  has no type (*since `0.25.0`*: `w KEYWORD OPTIONS (type = 'wildcard')` in one index beside a
  `keyword` `w` in another read KEYWORD), as a field of a type core reads but never writes.
- **`ORDER BY` a column with a type core reads but never writes fails over an index list or pattern
  where an index lacks the column**: Elasticsearch answers "No mapping found for [`<column>`] in
  order to sort on". *Since `0.25.0`* this also holds where it answered before: a column declared
  with a `type` that reads as its declared SQL type (`DOUBLE OPTIONS (type = 'scaled_float')`,
  `TIMESTAMP OPTIONS (type = 'date_nanos')`, `REAL OPTIONS (type = 'half_float')`, `KEYWORD OPTIONS
  (type = 'ip')` or `(type = 'constant_keyword')`), and a column a pattern leaves with no type
  because one index declares it with a `type` and another does not. A column whose `type` does not
  read as its declared type (`KEYWORD` mapped `wildcard`, `INT` mapped `long`) sorts as before.
- **A field the indices of a pattern map as `keyword` and `text`** is typed as the index whose name
  sorts first maps it (`KEYWORD` or `TEXT`); a field they map as two other types takes the type a
  `UNION ALL` gives them, or none -- see [Index patterns](../client/gateway.md#index-patterns).
- **A user who may not read the mapping is typed from `_field_caps`**, which holds no `_meta`. On
  Elasticsearch 7.6 and later it holds each field's mapping `meta`, where core copies the field's
  declaration (*since `0.25.0`*): over one index such a field reads as for a privileged user (lists,
  `DATE`, `TIME`, its date format), over several indices only its list-ness applies. A field with no
  such declaration reads by its mapping type (a column declared `DATE` reads TIMESTAMP, `ARRAY<X>`
  reads X, and a several-valued cell of a leaf field answers its `List`, so a column can hold two classes). A date
  with no declared format is read as ISO 8601 text; a custom-format date or an epoch fails the
  statement, naming the remedy (*since `0.25.0`*; it was answered as stored). Temporal literals are
  forwarded verbatim, a `constant_keyword` column reads NULL in a projection and under `*`
  (and `ORDER BY` it answers over a list where one index lacks it, where a
  privileged user's statement fails), and a runtime field adds a NULL column to `*`. Such a user's un-`LIMIT`ed
  statements page by the client's Elasticsearch major (search_after on the ES 7 client, even over a
  7.17 cluster), unsliced where `_settings` is refused; a privilege granted later is seen once the
  schema-cache TTL expires, and the cluster's version once the client restarts. See
  [A user who may not read the mapping](../client/gateway.md#a-user-who-may-not-read-the-mapping).
- **A value that is not finite reads back as text**: a computed `DOUBLE` that is `Infinity` or `NaN`
  (`EXP(1000)`) answers the text `'Infinity'`, not a number.
- **Transcendental results can differ from DuckDB's by one unit in the last place** — `EXP(1)` is
  `2.7182818284590455` here and `2.718281828459045` in DuckDB — so an equality written with
  DuckDB's printed value can match nothing.
- **A materialized view computes over a `REAL` column's written value**: a function the view
  computes (`ROUND(r, 1)`, or a `GROUP BY ROUND(r, 1)` key) reads a `REAL` value as the number
  written in the document, a `DOUBLE`, not as the `REAL` the column stores. A value whose written
  text and stored value round differently then differs from DuckDB: `0.35` rounds to `0.4` in the
  view, where DuckDB rounds the `REAL` `0.35` (`0.3499999940…`) to `0.3`. A plain query over the
  same column answers as DuckDB. Declare the column `DOUBLE` to avoid it.
- **A JDBC driver or arrow-extensions older than `0.3.5` reads a plain query's column types from its
  values** (the first non-null value; JDBC reports a `TINYINT` or `SMALLINT` column as an
  `INTEGER`). Since `0.3.5` both report the engine's declared schema, read before any row: see [JDBC
  column types](../client/jdbc.md#supported-sql) and [Arrow type
  mapping](../client/arrow_flight_sql.md#arrow-type-mapping).

## Coming in the upcoming release (Quarter 1 2027)

- **Heterogeneous federation**: JOIN or correlate Elasticsearch with PostgreSQL, MySQL, ClickHouse, Snowflake, and more — plus cross-cluster subqueries (e.g. correlate one cluster's data against another's).
  **Not this**: correlating one Elasticsearch index against **another Elasticsearch index** already works in this release and is single-cluster — see [Subqueries and derived tables](#subqueries-and-derived-tables) above. What lands here is correlating across *heterogeneous* sources and across *clusters*.

## Deferred (a future release, demand-driven — tell us what you need)

- `MERGE`, `RETURNING`, `INFORMATION_SCHEMA`, non-materialized `CREATE VIEW`, `TIMESTAMP WITH TIME ZONE`, `INTERVAL` as a type, and `UUID`. (`DECIMAL` / `NUMERIC` are now accepted as cast targets and column types, but **approximately** — they map to `DOUBLE`, and a precision or scale is accepted and ignored. Elasticsearch has no exact decimal type.) No committed date — these are prioritised by customer demand. (Current-release DML already supports `INSERT … ON CONFLICT` upsert — a different feature from `MERGE`.)

## Roadmap timing

We do not commit firm external dates. The **Not yet supported** list above carries no target release: those items are planned, not scheduled. The upcoming heterogeneous-federation release is targeted for **Quarter 1 2027**; the deferred items are demand-driven with no committed date.

## See also

- The [JOIN matrix walkthrough](joins.md) — how the three JOIN tiers work, with worked examples.
- The [federation operator guide](../client/federation_operator_guide.md) — multi-cluster federation deployment.

---

*This page describes SoftClient4ES **as of engine `0.26.0`**. Availability lines name the release a feature landed in; the **Not yet supported** list shrinks as items ship — verify against your installed release.*
