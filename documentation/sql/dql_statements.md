[Back to index](README.md)

# 📘 DQL Statements — SQL Gateway for Elasticsearch

## Introduction

The SQL Gateway provides a Data Query Language (DQL) on top of Elasticsearch, centered around the `SELECT` statement.  
It offers a familiar SQL experience while translating queries into Elasticsearch search, aggregations, and scroll APIs.

DQL supports:

- `SELECT` with expressions, aliases, nested fields, STRUCT and ARRAY<STRUCT>
- `WHERE`, `GROUP BY`, `HAVING`, `ORDER BY`, `LIMIT`, `OFFSET`
- set operators: `UNION ALL`, `UNION` / `UNION DISTINCT`, `INTERSECT` / `INTERSECT ALL`, `EXCEPT` / `EXCEPT ALL`
- cross-index JOINs (`INNER` / `LEFT` / `RIGHT` / `FULL OUTER`) across indices and clusters — see [Cross-Index JOIN](joins.md)
- `JOIN UNNEST` on `ARRAY<STRUCT>` (the single-index nested form, handled natively inside one index)
- aggregations, parent-level aggregations on nested arrays
- window functions with `OVER`
- rich function support (numeric, string, date/time, geo, conditional, type conversion)

---

## Table of Contents

- [SELECT](#select)
- [Quoted identifiers](#quoted-identifiers)
- [Qualified and quoted table names](#qualified-and-quoted-table-names)
- [FROM-less SELECT (connection handshake)](#from-less-select-connection-handshake)
- [WHERE](#where)
- [Columns holding several values](#columns-holding-several-values)
- [ORDER BY](#order-by)
- [LIMIT / OFFSET](#limit--offset)
- [Set operators](#set-operators)
- [Subqueries and derived tables](#subqueries-and-derived-tables)
- [Common table expressions](#common-table-expressions)
- [JOIN UNNEST](#join-unnest)
- [Aggregations](#aggregations)
- [Parent-Level Aggregations on Nested Arrays](#parent-level-aggregations-on-nested-arrays)
- [Window Functions](#window-functions)
- [Functions](#functions)
- [Scroll & Pagination](#scroll--pagination)
- [Version Compatibility](#version-compatibility)
- [Limitations](#limitations)
- [SHOW TABLES](#show-tables)
- [SHOW TABLE](#show-table)
- [SHOW CREATE TABLE](#show-create-table)
- [DESCRIBE TABLE](#describe-table)
- [SHOW PIPELINES](#show-pipelines)
- [SHOW PIPELINE](#show-pipeline)
- [SHOW CREATE PIPELINE](#show-create-pipeline)
- [DESCRIBE PIPELINE](#describe-pipeline)
- [SHOW WATCHERS](#show-watchers)
- [SHOW WATCHER STATUS](#show-watcher-status)
- [SHOW ENRICH POLICIES](#show-enrich-policies)
- [SHOW ENRICH POLICY](#show-enrich-policy)
- [SHOW CLUSTER NAME](#show-cluster-name)
- [SHOW LICENSE](#show-license)
- [REFRESH LICENSE](#refresh-license)

---

## SELECT

#### Basic syntax

```sql
SELECT [DISTINCT] expr1, expr2, ...
FROM table_name [alias]
[WHERE condition]
[GROUP BY expr1, expr2, ...]
[HAVING condition]
[ORDER BY expr1 [ASC|DESC] [NULLS FIRST|NULLS LAST], ...]
[LIMIT n]
[OFFSET m];
```

#### Nested fields and aliases

```sql
SELECT id,
       name AS full_name,
       profile.city AS city,
       profile.followers AS followers
FROM dql_users
ORDER BY id ASC;
```

- `profile` is a `STRUCT` column.
- `profile.city` and `profile.followers` access nested fields.
- Aliases (`AS full_name`, `AS city`) are returned as column names.
- An un-aliased nested field is returned under its dotted name:
  `SELECT id, profile.city FROM dql_users` returns the columns `id` and `profile.city`. The parent
  object `profile` is in a row only when the `SELECT` list names `profile` or contains `*` (*since
  `0.25.0`*): reading another field of `profile`, under an alias or not (`profile.followers AS
  followers`), does not add it. Rows read into a typed entity (`searchAs`) keep the parent object.

---

## Quoted identifiers

A column name or an alias may be written **quoted**, in either of two spellings — the ANSI SQL-92
double quote or the MySQL backtick. Both are accepted everywhere an identifier is accepted, and both
denote the same column.

```sql
SELECT `category`, COUNT(id) AS `n`
FROM bi_events
WHERE "category" IS NOT NULL
GROUP BY `category`
ORDER BY `category` ASC;
```

Quoting is what lets a name be used that the bare spelling cannot express:

| Written | Meaning |
| ------- | ------- |
| `` SELECT `select` `` | a column literally named `select` — a quoted name bypasses the reserved-word rule |
| `` SELECT `my col` `` | a column whose name contains a space |
| `` SELECT `Category` `` | case is preserved **verbatim**; Elasticsearch field names are case-sensitive |
| `` SELECT `1` `` | the column *named* `1`, never the first column by position |
| `` SELECT `e`.`category` FROM bi_events e `` | each part of a qualified name may be quoted independently — `` e.`category` `` and `` `e`.category `` are the same thing |

#### Escaping

The delimiter is escaped by **doubling** it, in both spellings:

```sql
SELECT `a``b`,  -- the column named  a`b
       "a""b"   -- the column named  a"b
FROM t;
```

Inside a **double-quoted** name a backslash also escapes the next character (`"a\"b"` is the column
`a"b`). That form is not standard and is kept only because this engine has always accepted it; it is
deliberately **not** available inside backticks, where a backslash is an ordinary character.

An empty pair of double quotes (`""`) is **not** an identifier — it is the empty string literal, the
same as `''`. An empty pair of backticks is rejected.

#### How a quoted name is rendered back

Statements are re-rendered with **one** canonical delimiter, the ANSI double quote, whichever
spelling was written. A rendered statement always re-parses to the same query, so
`` SELECT `category` `` comes back as `SELECT "category"`. Only names that were *written* quoted are
re-emitted quoted; a bare name stays bare.

#### Double quotes are also string delimiters, in value position

This engine accepts a double-quoted string literal, so `"x"` is read as a **string** wherever a
value is expected and as a **column** wherever a name is expected:

```sql
SELECT MAX("amount")            -- column  amount
FROM   bi_events
WHERE  category = "premium";    -- string  'premium'
```

Use single quotes for strings and backticks for names if you would rather not rely on position.

---

## String literals

A string literal is written between **single quotes**. Double quotes also delimit a string, but only
in value position — see *Double quotes are also string delimiters* above — so single quotes are the
unambiguous spelling.

### Escaping the quote

The delimiter is escaped by **doubling** it, exactly as it is inside a quoted identifier. This is the
SQL standard and what every client and BI tool emits:

```sql
SELECT 'O''Brien' AS name FROM t;                 -- the value  O'Brien
SELECT id FROM t WHERE greeting = "say ""hi""";   -- the value  say "hi"
```

⚠️ The second example is in a **value** position. In a SELECT list the same lexeme is a **column**:
`SELECT "say ""hi""" FROM t` reads the field *named* `say "hi"`, per *Double quotes are also string
delimiters* above — and a reference to a field that does not exist returns nulls, not an error.
Single quotes have only one reading and are the safe spelling for a string.

A backslash before the delimiter or before another backslash is also accepted (`'it\'s'`, `'C:\\'`).
That form is not standard and is kept only because this engine has always accepted it. Any other
backslash sequence is **literal**: `'a\nb'` is the four characters `a`, `\`, `n`, `b` — there is no
`\n` newline escape, and a path such as `'C:\logs'` keeps its separator.

A value that ends in a single backslash must be written `'C:\\'`: a lone trailing backslash escapes
the closing quote and the literal never terminates.

### How a string literal is rendered back

Statements are re-rendered with the **backslash** form, whichever spelling was written, so
`SELECT 'O''Brien'` comes back as `SELECT 'O\'Brien'`. Both spellings parse, and a rendered
statement always re-parses to the same query.

---

## Qualified and quoted table names

The name after `FROM` (and after `JOIN`, and after `DELETE FROM`) may be written quoted, in either
spelling, and may carry a qualifier:

```sql
SELECT category FROM `bi_events`;
SELECT category FROM "bi_events";
SELECT category FROM `prod_eu`.`bi_events` `bi_events`;
SELECT category FROM "prod_eu"."bi_events" AS e;
SELECT o.id FROM `prod_eu`.`orders` o JOIN `prod_eu`.`customers` c ON o.cid = c.id;
```

### Quoting is what makes a dot a qualifier

Elasticsearch index names may themselves contain dots (`logs-2025.03`), so a bare dot can never be
a separator. **A qualifier is a leading run of parts that are each quoted AND each followed by a
dot; the index name is everything after that run.** Nothing else separates the two readings.

| Written | Index read | Qualifier |
| ------- | ---------- | --------- |
| `FROM bi_events` | `bi_events` | — |
| `FROM prod_eu.bi_events` | `prod_eu.bi_events` | — (a bare dot is part of the name) |
| `FROM logs-2025.03` | `logs-2025.03` | — |
| `FROM "prod_eu".bi_events` | `bi_events` | `prod_eu` |
| ``FROM `prod_eu`.bi_events`` | `bi_events` | `prod_eu` |
| `FROM "prod_eu"."bi_events"` | `bi_events` | `prod_eu` |
| `FROM "logs-2025.03"` | `logs-2025.03` | — (the dot is *inside* the quotes) |
| `FROM "elasticsearch"."prod-cluster"."bi_events"` | `bi_events` | `elasticsearch`, `prod-cluster` |

The rule is the same in `FROM`, in every `JOIN` form and in `DELETE FROM`, so one statement can
never read one index on one leg and a different one on another.

> ⚠️ **The two quote styles are interchangeable to the engine, but not yet on the federation
> path.** Federation recognises a cross-cluster prefix by matching ``` `catalog`.table ``` on the
> raw SQL before parsing — a BACKTICKED qualifier followed by a BARE table name. A fully quoted
> ``FROM `prod_us`.`orders` `` is not matched, so the leg is forwarded to the default cluster
> rather than the one named. Until that is fixed, leave the table name itself unquoted when you
> qualify it for Federation. See [known limitations](known_limitations.md).

### What the qualifier means

**The engine records it and does not interpret it.** The qualifier never becomes part of the index
name and is never resolved by the parser: what a leading qualifier *means* depends on who is
asking. The JDBC driver and the Flight SQL producer advertise it as the **schema** (the cluster
name; the catalog is the constant `elasticsearch`); Federation reads it as a **catalog** — a
`servers.<name>` alias, as in [joins.md](joins.md). A BI tool simply echoes back whatever schema
our own driver advertised, which is why a qualifier that names nothing in particular is accepted
rather than rejected.

Practically: send the qualifier your tool generates, and the engine will read the index you meant.

### What changed for a JOIN leg

Before this release a `JOIN` source went through the column-name rules, which JOIN the parts of a
dotted name — so `JOIN "prod_us".customers c` read the index `prod_us.customers` while the `FROM`
leg of the same statement dropped its qualifier. Both legs now follow the table rule and read
`customers`. **If you were relying on a quoted `JOIN` qualifier becoming part of the index name,
that statement now reads a different index** — write the dotted name unquoted
(`JOIN prod_us.customers c`) to keep the old reading.

### It is preserved when the statement is rendered back

Qualifiers used to be dropped from the re-rendered SQL. They are not any more — a rendered
statement carries the qualifier the original had, canonicalised to the ANSI double quote:

```sql
SELECT category FROM `prod_eu`.`bi_events`
-- renders as
SELECT category FROM "prod_eu"."bi_events"
```

Unlike a column name, a table name is quoted as **one lexeme** — `FROM "logs-2025.03"`, never
`FROM "logs-2025"."03"` — because a table name's dots are literal while a column name's separate
the alias from the field.

### The same rules bind DML and DDL

Everything above applies unchanged to `INSERT`, `UPDATE`, `CREATE`, `DROP`, `TRUNCATE`, `ALTER`,
`COPY INTO` and every `SHOW`/`DESCRIBE` — for the **table** name and for **column** names alike.
There is no per-statement-kind exception: a name you may write in a `SELECT` you may write
anywhere.

```sql
INSERT INTO `prod_eu`.dest SELECT a FROM src;
INSERT INTO "prod_eu".dest (`c`) VALUES ('a');
UPDATE `orders` SET "a" = 1 WHERE id = 1;
CREATE TABLE "dest" ("c" INTEGER);
DROP TABLE IF EXISTS `#Tableau_sid_1_Connect_Chec`;
ALTER TABLE "dest" ALTER COLUMN "c" SET DATA TYPE BIGINT;
DROP MATERIALIZED VIEW "mv1";
CREATE TABLE dest (c INTEGER) OPTIONS (settings = (`number_of_shards` = 1));
```

Three details worth knowing:

- **A column list is not a table reference.** A column name has no qualifier run, so every part of
  a dotted column name is kept: `INSERT INTO tbl ("sch".c)` names the single column `sch.c` — the
  same reading `SELECT "e"."c"` gives on the expression surface.
- **Renderings carry the quoting back.** A table, view, pipeline, watcher or enrich-policy name
  keeps the qualifier and the quoting it was written with, canonicalised to the ANSI double quote;
  a column name is re-quoted only when the bare spelling could not be read back as the same name
  (so `("c")` renders `(c)`, while `("my col")` renders `("my col")`).
- **Bare names are unchanged.** Every statement that parsed before this release still parses to the
  same statement, including the ones that name a table or column with a word this dialect reserves
  elsewhere (`DROP TABLE count`, `CREATE TABLE t (min INTEGER)`). Quoting is now simply also
  available for them.

Two spellings that were rejected before and still are: `CREATE LOCAL TEMPORARY TABLE …` (there is
no `LOCAL TEMPORARY` clause, quoted or not) and an empty quoted lexeme in any name position — an
empty pair of delimiters is a string literal, never a name.

---

## FROM-less SELECT (connection handshake)

`SELECT` without a `FROM` clause is the connection/health idiom of the JDBC/SQLAlchemy
ecosystem: Tableau re-issues `SELECT 1` on every interaction, Superset's connection test sends
`SELECT 1`, its engine probe sends `SELECT 1 LIMIT 100`, and connection pools use it as
`connectionTestQuery`. All of these are supported:

```sql
SELECT 1;
SELECT 1 AS x;
SELECT 1 LIMIT 100;
SELECT 1 AS ok, UPPER('x') AS u, 1+1 AS two;
SELECT CURRENT_TIMESTAMP AS ts;
SELECT '125'::BIGINT AS c;
```

Each returns **exactly one row**. Column names follow the usual convention: an explicit alias
wins, otherwise the rendered expression (`SELECT 1` yields a column named `1`).

### Connection-check semantics

A FROM-less `SELECT` **executes against the Elasticsearch cluster** — the select-list is
translated to Painless and evaluated by ES, exactly like the same expressions in a FROM-ful
query. Consequently, **with the cluster unreachable, `SELECT 1` fails** with the propagated
connection error. A green handshake genuinely means "connected"; a pool's
`connectionTestQuery = SELECT 1` is a real connection test.

### The handshake index

The first FROM-less `SELECT` on a client lazily creates a dedicated index in the cluster:

- name: `softclient4es_handshake`
- settings: 1 shard, 0 replicas (single-node clusters stay green); `index.hidden: true` on
  ES ≥ 7.7
- mapping: a single `dummy` keyword field
- content: one seeded document (`PUT /softclient4es_handshake/_doc/1 {"dummy": "dummy"}`)

Creation is race-safe and idempotent, and happens once per client lifecycle. The index is
**never listed by `SHOW TABLES`** (any pattern) — which also keeps it out of JDBC
`DatabaseMetaData.getTables` and Arrow Flight `GET_TABLES` browsing. `DESCRIBE TABLE
softclient4es_handshake` still works, deliberately, for debuggability. The index is never
deleted automatically.

#### Read-only BI service accounts

If the account the BI tool connects with cannot create indices, have an administrator
pre-create and seed the index once — lazy creation then becomes a no-op existence probe, and
the read-only account only needs the `read` privilege on `softclient4es_handshake`.

Through SoftClient4ES itself (REPL, JDBC, or any connected client, with a privileged account):

```sql
CREATE TABLE IF NOT EXISTS softclient4es_handshake (dummy KEYWORD)
OPTIONS (settings = (number_of_shards = "1", number_of_replicas = "0"));
INSERT INTO softclient4es_handshake (dummy) VALUES ('dummy');
```

The `CREATE TABLE IF NOT EXISTS` is a no-op when the index already exists; re-running the
`INSERT` just adds another row, which is harmless — the handshake reads a single one.

Or directly against Elasticsearch:

```
PUT /softclient4es_handshake
{
  "settings": {"number_of_shards": 1, "number_of_replicas": 0},
  "mappings": {"properties": {"dummy": {"type": "keyword"}}}
}

PUT /softclient4es_handshake/_doc/1
{"dummy": "dummy"}
```

Without pre-creation, a read-only session's first `SELECT 1` fails with the cluster's own
security error (status preserved) plus an appended message naming both routes of this
guidance.

### What stays rejected

The select-list must be constant scalar expressions — literals or Painless-translatable
functions of literals. Rejected with a named reason (`... requires a FROM clause`):

- column references — `SELECT col`, including embedded ones (`SELECT UPPER(col)`)
- `SELECT *`
- aggregations (`SELECT COUNT(*)`) and window functions
- `EXCEPT(...)`, duplicate output column names, unbound `?` parameters, array literals,
  negative `LIMIT`/`OFFSET`

Rejected at the grammar level: `WHERE` / `GROUP BY` / `HAVING` / `ORDER BY` / a set operator
after a FROM-less select-list, and `DISTINCT` literals. A constant cast works in every
spelling — `CAST('125' AS BIGINT)`, `CONVERT('125', BIGINT)` and `'125'::BIGINT` all parse.
Prefer `TRY_CAST('125' AS BIGINT)` when the value may not convert: `::` is always the
unsafe form and raises on a bad value.

---

## WHERE

The `WHERE` clause supports:

- comparison operators: `=`, `!=`, `<`, `<=`, `>`, `>=`
- logical operators: `AND`, `OR`, `NOT`
- `IN`, `NOT IN`
- `BETWEEN`
- `IS NULL`, `IS NOT NULL`
- `LIKE`, `RLIKE` (regex)
- `MATCH (column, ...) AGAINST ('text')` (full-text search)
- conditions on nested fields (`profile.city`, `profile.followers`)

`=`, `<>`, `IN` and `NOT IN` on a `VARCHAR` compare the whole value, as on a `KEYWORD` (*since
`0.26.0`*; they compared its words: `label = 'nord'` found `Paris Nord`, and `label = 'Paris Nord'`
found nothing). To find the rows whose text holds a word, write
[`MATCH (label) AGAINST ('nord')`](functions_string.md#full-text-search-function). `LIKE`, `RLIKE`,
`<`, `>` and `BETWEEN` still compare the words of a `VARCHAR`: see
[Known limitations](known_limitations.md#types-and-values).

> **A function in a `WHERE` predicate, and documents that do not carry the field.** A predicate that
> applies a function to a column (`WHERE UPPER(status) = 'A'`, `WHERE ABS(amount) > 10`) is executed
> by Elasticsearch as a Painless script. Since engine **0.23.0** such a predicate follows ANSI
> three-valued logic for a document in which the field is **absent**: the comparison is NULL, so the
> document does not match — and it does not match the negated form either (`WHERE NOT UPPER(status)
> = 'A'` leaves it out, because `NOT NULL` is NULL, not TRUE). Before 0.23.0 the emitted script did
> not compile at all and Elasticsearch rejected the whole query (`script_exception: compile error`,
> caused by `class_cast_exception: Cannot cast from [boolean] to [java.lang.Object]`), so no such
> predicate ever ran.
>
> This holds for the comparisons listed here, not only `=`: `<`, `>`, `<>`, `LIKE`, `NOT LIKE`,
> `IN`, `NOT IN`, `BETWEEN` and `NOT BETWEEN` over a function all follow the same rule,
> and a `NOT` written after `AND` / `OR` (`WHERE ABS(amount) > 10 AND NOT UPPER(status) = 'A'`)
> negates the criterion it qualifies, not the whole composite — so the same predicate returns the
> same rows whichever way round you write it. Before **0.23.0** several of these did not run at all:
> `LIKE` over a function produced an uncompilable script, `NOT LIKE` failed inside the engine, and
> `IN` / `BETWEEN` over a function were sent to Elasticsearch with an empty field name and rejected.
>
> A predicate with **no** function is not scripted — it becomes a term/range query, except that `=`,
> `<>`, `IN` and `NOT IN` on a `VARCHAR` without a `KEYWORD` sub-field also read the value in
> `_source` (see [its cost](ddl_statements.md#fields-for-multi-fields)) — and `NOT` over
> it is Elasticsearch's `must_not` beside the column's `exists`, so it leaves out the documents that
> lack the field, as SQL reads `NOT` over a `NULL`: `WHERE status <> 'A'`, `NOT IN`,
> `NOT BETWEEN`, `NOT LIKE` and a negated `MATCH` answer the same rows as the scripted route. Use
> `IS NULL` to keep the documents without a value.
>
> A **projected** function keeps its `NULL`: `SELECT UPPER(status) AS u` returns `u = NULL` for a
> document with no `status`, and a `GROUP BY UPPER(status)` counts it in its `NULL` group (*since
> `0.26.0`*: it was in no group). The collapse to "no match" applies to a **condition**, never to a
> value.
>
> 🔴 **`ORDER BY` over a function of a column some documents do not carry answers an error.** The
> engine emits a null-preserving sort script; Elasticsearch then fails every shard that holds such
> a document while building the comparator (`null_pointer_exception`). The statement fails
> whatever the shard count:
>
> - on a **single-shard** index Elasticsearch rejects the whole search (HTTP 500, `all shards
>   failed`);
> - on a **multi-shard** index Elasticsearch answers HTTP 200 with the other shards' documents only;
>   the engine reads `_shards` and answers an error instead, with no status code:
>   `1 of 3 shards failed: null_pointer_exception: Cannot invoke "java.lang.CharSequence.length()"
>   because "text" is null`. MEASURED on Elasticsearch 8.18.3, 3 shards, 7 documents with one
>   lacking the field (`_shards.failed: 1`, `hits.total: 5`). Before **0.24.0** the engine returned
>   those 5 rows as the whole result, with no error.
>
> A statement without `LIMIT` is read page by page and fails the same way
> (`PIT search_after failed: …`). This is not specific to sorting: since **0.24.0**, a search on
> which some shards fail answers an error — `n of m shards failed`, then the first failure's type
> and reason — never the rows of the shards that succeeded (see
> [Search: a search whose shards fail](../client/search.md#a-search-whose-shards-fail)). To sort
> such a column, sort by the bare column, or keep the field present on every document. The same
> applies to `ORDER BY` over a `CASE … END` with no `ELSE`, which is NULL-valued for the rows no
> branch matches.
>
> Since **0.24.0**, a sort by the bare column over an index pattern or list also answers the
> documents of an index that does not map that column, sorted as `NULL`, when the other indices map
> it as `keyword`, `boolean`, `date`, `byte`, `short`, `integer`, `long`, `float` or `double`.
>
> ⚠️ Two limits of the rule above, stated rather than implied. `NOT <function>(x) IS NULL` is a
> PARSE rejection — the grammar takes a bare name after `NOT` there — so the rule covers the
> comparisons listed, not literally every clause you can write. And on a **multi-valued** field the
> scripted and non-scripted routes differ for a reason that has nothing to do with NULL: the native
> query matches if ANY value matches, while the script reads a single value.
>
> ⚠️ **When a `LIKE` over a function needs a regular expression.** The engine compiles such a
> predicate to whitelisted string operations when the pattern contains **no `_`** and uses `%`
> **only at the ends** (`'A%'`, `'%A'`, `'%A%'`, `'A'`, `''`, `'%'`). Every other pattern — including
> one made only of `%`, such as `'A%B'` — compiles to a Painless regular expression, and
> Elasticsearch **6.8** disables those by default (`script.painless.regex.enabled`), answering
> `Regexes are disabled`. On 7.x and later every pattern works.
>
> 🔴 **Changed in 0.23.0 — `LIKE` reads only `%` and `_` as wildcards.** Every other character in a
> pattern is now matched literally, on the scripted **and** the native path. `WHERE status LIKE
> 'A.B%'` previously matched `AXB1`, because `.` reached Elasticsearch as a regular-expression
> wildcard; it now matches only values that really begin with `A.B`. Patterns that relied on the old
> reading must be rewritten with `_` (any single character) or `%` (any sequence). `RLIKE` is
> unaffected — its operand is a regular expression by definition.

**Example**

```sql
SELECT id, name, age
FROM dql_users
WHERE (age > 20 AND profile.followers >= 100)
   OR (profile.city = 'Lyon' AND age < 50)
ORDER BY age DESC;
```

Another example with multiple operators:

```sql
SELECT id,
       age + 10 AS age_plus_10,
       name
FROM dql_users
WHERE age BETWEEN 20 AND 50
  AND name IN ('Alice', 'Bob', 'Chloe')
  AND name IS NOT NULL
  AND (name.raw LIKE 'A%' OR name.raw RLIKE '.*o.*');
```

`name` is a `VARCHAR` with a `KEYWORD` sub-field, `raw`. `LIKE` and `RLIKE` are written over the
sub-field, which holds the whole value: over `name` they compare its words in lower case, and
`name LIKE 'A%'` finds nothing (`name LIKE 'a%'` finds Alice).

### Temporal literals against `date` columns

A string literal compared to a column mapped as `date` (with `=`, `<>`, `!=`, `<`, `<=`, `>`, `>=`,
`BETWEEN` or `IN`) is resolved against the column's mapping **format** before the query is sent to
Elasticsearch, so the SQL-standard spelling a BI tool emits selects the same rows as the ISO one:

```sql
WHERE event_ts >= '2026-06-04 00:00:00.000000'   -- what Superset / SQLAlchemy render
WHERE event_ts >= '2026-06-04 00:00:00'
WHERE event_ts >= '2026-06-04T00:00:00'          -- what Elasticsearch's default format accepts
```

- Under a format that accepts ISO dates (the default `strict_date_optional_time||epoch_millis`,
  `date_optional_time`, `strict_date_optional_time_nanos`) the space separator is rewritten to `T`;
  fraction digits and a trailing zone are preserved. ISO literals, date-only literals, epoch
  numbers and date math (`now-1d/d`, `2026-06-04||/M` -- whose date part is normalised the same way)
  are forwarded verbatim.
- A column with a custom `format` (for example `yyyy-MM-dd HH:mm:ss`) keeps working as before: a
  literal its format already parses is never rewritten.
- Under the default (strict) format a literal that cannot be a date at all (`'not-a-date'`) or
  carries an invalid calendar or time value (`'2026-02-30'`, `'2026-06-04 24:00:00'`) fails with
  an error naming the literal and the field (HTTP 400) instead of a raw Elasticsearch
  `search_phase_execution_exception`. A literal that starts like a date but has a shape the
  resolver does not model (a zone id, a signed year, `2026-6-4`) is forwarded verbatim and
  Elasticsearch decides; under `date_optional_time` or a custom format nothing is ever rejected.
- The same resolution applies to the `WHERE` clause of `UPDATE` and `DELETE`.
- `keyword`/`text` columns, `LIKE`/`RLIKE` patterns, function-wrapped columns (`YEAR(event_ts)`),
  columns qualified with a `JOIN` alias (the FROM table's own columns are resolved) and `HAVING`
  conditions are never touched. A `date_nanos` column is resolved against its own format, the
  `date_nanos` default (`strict_date_optional_time_nanos||epoch_millis`) unless it sets one (*since
  `0.25.0`*: it was never touched). For a user typed from `_field_caps` every literal is forwarded
  verbatim, even against a field whose mapping `meta` declares its format (one index, Elasticsearch
  7.6 and later).
- The resolution needs the index mapping, loaded through the schema cache (one lookup per index per
  TTL — `elastic.schema-cache.ttl`, 5 minutes by default, and an index may set its own with
  `ALTER TABLE … SET SCHEMA CACHE TTL`). An
  **index alias over exactly one index** resolves to that index's mapping (`SHOW TABLE` /
  `DESCRIBE` through such an alias resolve the same way); an alias over **several** indices is
  resolved against the merge of its members' mappings (*since `0.25.0`*; it was forwarded verbatim):
  a date field its members map with one format is resolved against that format, one they map with
  different formats has no type and its literal is forwarded verbatim.
  A comma list of indices or a wildcard is resolved the same way, against the merge of the mappings
  of the indices it names or matches (*since `0.24.0`*). When the mapping cannot be loaded, the
  literal is forwarded verbatim as in previous releases, and a
  failed mapping lookup is remembered for the DEFAULT TTL (a miss has no index metadata to read a
  per-index one from) so it is not retried on every statement.

---

## Columns holding several values

Elasticsearch has no list type: any field may hold one value or several (`"tags": ["a", "b"]`). A
column declared `ARRAY<X>` reads each value as a list of `X` values — a single value is a list of
one —, and `DESCRIBE TABLE` and the result schema type it `ARRAY<X>`.

A column **not** declared a list that holds several values in a document fails the statement
(*since `0.25.0`*; earlier versions answered the list as read), naming the column, the document,
its index (the index the document is stored in, also when the statement reads an index pattern or
an alias) and the statement that declares the column a list:

```sql
SELECT id, tags FROM logs;
-- Error: Column tags holds several values in document d1 of index logs, but is declared as one
-- value: declare it a list with ALTER TABLE logs ALTER COLUMN tags SET DATA TYPE ARRAY<KEYWORD>
```

That `ALTER` changes only the table's `_meta` and runs in place, with no reindex (see
[DDL: declaring an existing field a list](ddl_statements.md#declaring-an-existing-field-a-list));
the statement then answers `List(a, b)`. A sub-field is declared a list with `SET FIELD`, which the
message spells out with the sub-field's own options:
`ALTER TABLE logs ALTER COLUMN obj SET FIELD a ARRAY<INT>`. The same failure is raised by a top hit
of `FIRST_VALUE`, `LAST_VALUE` or `ARRAY_AGG`, naming that hit's document. A `WHERE` subquery's
inner statement is not affected. A user who may not read the mapping answers the `List` of a field
elasticsql has not declared to it (no declaration in the field's mapping `meta`), as earlier versions
did -- see [A user who may not read the mapping](../client/gateway.md#a-user-who-may-not-read-the-mapping).

A **list of objects** in a `STRUCT` column (an `object` mapping, `"obj": [{"a": 5}, {"a": 50}]`)
fails a statement that reads the column, as above, naming
`ALTER TABLE logs ALTER COLUMN obj SET DATA TYPE ARRAY<STRUCT>`, which declares the field a list of
objects in place (*since `0.25.0`*; earlier versions answered the list as read).

A path under a list of objects (`SELECT obj.a`) holds the values its objects hold, in order —
`[5, 50]`, as Elasticsearch indexes `obj.a` — and is typed and read as a list (`ARRAY<INT>`),
whether the parent is declared `ARRAY<STRUCT>` over an `object` field or mapped `nested`
(`items.p`): one object is a list of one, none is NULL (*since `0.25.0`*; earlier versions typed it
as one value). Under a `STRUCT` column not declared a list, a path that several objects hold fails
the statement naming the parent's `SET DATA TYPE ARRAY<STRUCT>`; one object whose own field holds
several values names the sub-field's `SET FIELD`. A `GROUP BY` key, a `WHERE` condition and an
`UNNEST` element field read each value, one at a time. A point stored as `[lon, lat]` is one
element of such a list (`ARRAY<GEO_POINT>`), and a path holds the same values when a path above it
is selected beside it (`SELECT obj.in, obj.in.q`).

A column declared `ARRAY<X>` is used as an `X` wherever Elasticsearch works on each element —
`WHERE arr = 5`, `arr > 5` and `arr IN (…)` match a document holding a matching element, a function
reads one element, `GROUP BY arr` groups by element and `MIN(arr)` is the smallest element.
`ARRAY_AGG(x)` answers `ARRAY<x's type>`.

A window `PARTITION BY` over a column declared `ARRAY<X>`, or over a field of a list of objects
(`items.sku`, `object` or `nested` alike), is refused with a 400 that names the column:
Elasticsearch puts a document in the partition of each of its values, where SQL partitions it by
the whole list, so no answer would be SQL's. Partition by a scalar column, or group the elements
with `GROUP BY` (*since `0.26.0`*: it answered NULL windows, or counted each element apart).

## ORDER BY

`ORDER BY` sorts the result set by one or more expressions.

- Supports multiple sort keys
- Supports `ASC` and `DESC`
- Supports `NULLS FIRST` / `NULLS LAST` per sort key (see below)
- Supports expressions and nested fields (e.g., `profile.city`), but not a name the `SELECT` gives to a column, outside a
  `GROUP BY`: see [Known limitations](known_limitations.md#order-by-a-column-the-select-renames-or-computes)
- When used inside a window function (`OVER`), `ORDER BY` defines the logical ordering of the window

**Example**

```sql
SELECT id, name, age
FROM dql_users
ORDER BY age DESC, name ASC
LIMIT 2 OFFSET 1;
```

### NULLS FIRST / NULLS LAST

Each sort key may declare where `NULL` values appear in the result:

```sql
SELECT id, name, bonus
FROM dql_users
ORDER BY bonus DESC NULLS LAST;
```

Mapped to Elasticsearch's `sort.missing` parameter:

- `NULLS FIRST` → `"missing": "_first"`
- `NULLS LAST`  → `"missing": "_last"`

When `NULLS FIRST` / `NULLS LAST` is omitted, nulls come **last**, under `ASC` and under `DESC`.

On a `GROUP BY` the clause orders the groups the same way: the group of the rows with no value for a
key, and an aggregate with no value (`ORDER BY MIN(bonus) DESC NULLS FIRST`) (*since `0.26.0`*: it
was refused). It is still refused beside a window function, in a materialized view, when a `GROUP BY`
key is over an `UNNEST` element, and over an expression that is neither a `GROUP BY` key nor an
aggregate.

Different null orderings can be combined within a single query:

```sql
SELECT id, name, bonus, hire_date
FROM dql_users
ORDER BY bonus DESC NULLS LAST, hire_date ASC NULLS FIRST;
```

**Caveat (ES6 Jest client)**: scroll / `search_after` queries in the ES6 Jest
client do not propagate `NULLS FIRST` / `NULLS LAST` reliably across batches
(search_after's null handling is implementation-defined in Jest). For ES6
scroll/search_after, prefer client-side null-bucketing or upgrade to ES7+.

---

## LIMIT / OFFSET

- `LIMIT n` restricts the number of returned rows.
- `OFFSET m` skips the first `m` rows.
- Translated to Elasticsearch `from` + `size`.

Example:

```sql
SELECT id, name, age
FROM dql_users
ORDER BY age DESC
LIMIT 10 OFFSET 20;
```

### SELECT TOP n — the same bound, spelled the T-SQL way

`SELECT TOP n` is accepted as a **spelling of `LIMIT n`**, because it is what BI tools emit in their
SQL-92 dialect. It is not a second row bound: the parser folds it into the statement's `LIMIT`, so
the two statements below are the same statement, and the engine renders both as `LIMIT`.

```sql
SELECT TOP 10 id, name FROM dql_users ORDER BY age DESC;
SELECT TOP (10) id, name FROM dql_users ORDER BY age DESC;   -- parenthesised, also T-SQL
SELECT id, name FROM dql_users ORDER BY age DESC LIMIT 10;   -- identical to both
```

Four things to know:

- **`TOP` is not reserved.** `SELECT top FROM t` still selects a column called `top`, and
  `SELECT top - 1 AS x FROM t` still computes it.
- **`TOP` and `LIMIT` together are refused by name.** They are two spellings of one bound, and
  guessing a precedence would be worse than saying so.
- **`TOP` carries no `OFFSET`.** For paging, use `LIMIT n OFFSET m`.
- **`TOP n PERCENT` and `TOP n WITH TIES` are refused by name** — they are real T-SQL that this
  engine does not implement. See [Known limitations](known_limitations.md).

`SELECT DISTINCT TOP n` is **not** accepted (write `SELECT DISTINCT … LIMIT n`); the order
`SELECT TOP n DISTINCT` happens to parse but is not valid T-SQL, so do not rely on it.

---

## Set operators

A set operator combines the rows of two or more `SELECT` branches. Seven spellings are accepted:

| Spelling | Rows | Duplicates | Where it runs |
| --- | --- | --- | --- |
| `UNION ALL` | every row of every branch | kept | **Elasticsearch** (`_msearch`, or one search per branch) — every venue |
| `UNION` / `UNION DISTINCT` | rows in either branch | removed | relational engine |
| `INTERSECT` | rows in **both** branches | removed | relational engine |
| `INTERSECT ALL` | rows in both branches | kept (per-branch multiplicity) | relational engine |
| `EXCEPT` | rows in the first branch and not the second | removed | relational engine |
| `EXCEPT ALL` | rows in the first branch and not the second | kept | relational engine |

`UNION` and `UNION DISTINCT` are the same operator — SQL's default for a bare `UNION` is
de-duplication, and `DISTINCT` just says so out loud. `UNION ALL` is the one that keeps duplicates,
and it is the only one Elasticsearch can answer by itself.

> **The `EXCEPT` set operator is not the `SELECT * EXCEPT(col, …)` column-exclusion clause.** The
> first removes *rows*, the second removes *columns* from `SELECT *`. Both work; they are unrelated.

**Example**

```sql
SELECT id, name FROM dql_users WHERE age > 30
UNION ALL
SELECT id, name FROM dql_users WHERE age <= 30;
```

```sql
-- Customers who ordered in both quarters, de-duplicated
SELECT customer_id FROM orders_q1
INTERSECT
SELECT customer_id FROM orders_q2;
```

### Columns match by position, not by name

Branches are matched **column by column, left to right** — SQL-92 §7.10 — and the result takes the
**first branch's** column names. The names the other branches use play no part in the matching:

```sql
SELECT id AS x FROM left_index
UNION ALL
SELECT id AS y FROM right_index;
-- One column, named x, carrying both branches' ids.
```

Two consequences worth knowing:

- Reordering a branch's `SELECT` list changes the result, even though the column names still look
  right. `SELECT a, b … UNION ALL SELECT b, a …` interleaves the two.
- A branch written as a bare `SELECT *` declares no column list, so there is nothing to match
  positionally. Such a branch is matched by name instead, and the engine cannot check its width.
  Name the columns explicitly whenever a branch's shape matters.

> **Changed in `0.24.0`:** before this release the engine matched branches **by name**,
> so a column the other branch did not name came back `NULL`. Positional matching is both the
> standard's rule and what every other SQL engine does.

### Compatibility rules

- **Same number of columns.** Checked at parse time, between the branches that declare a column list
  — a mismatch is rejected before anything runs, naming both branches and their projections.
- **Types that combine, position by position,** by the rule of [Column types](#column-types) below:
  a text branch beside any other type makes a `VARCHAR` column, a number beside a date with no text
  branch is refused. A bare column has no type until the index mapping is read, so the parser lets
  it through; the check runs again once the schema is attached, and a refused pair is refused
  **before any request is sent**.
- **Column names are never compared.** They are output labels, taken from the first branch.

### Precedence and grouping

`INTERSECT` binds tighter than `UNION` and `EXCEPT`; otherwise branches associate left to right
(SQL-92 §7.10). So this:

```sql
SELECT a FROM t1 UNION SELECT a FROM t2 INTERSECT SELECT a FROM t3
```

is `t1 UNION (t2 INTERSECT t3)`.

**Parenthesising a set operation is rejected** — both as a branch (`(a UNION b) INTERSECT c`) and as
a whole statement. To group differently, use a derived table:

```sql
SELECT * FROM (SELECT a FROM t1 UNION SELECT a FROM t2) AS g
INTERSECT
SELECT a FROM t3;
```

### ORDER BY and LIMIT

For `UNION ALL` they apply **per branch**, exactly as they always have — each `SELECT` is its own
Elasticsearch request, and the results are concatenated in branch order.

For every other operator a trailing `ORDER BY` / `LIMIT` after the **last** branch is **rejected**,
because a set has no branch order to inherit and an analyst writing it almost certainly meant the
whole result. Say which you meant:

```sql
-- this branch only
SELECT a FROM t1 UNION (SELECT a FROM t2 ORDER BY a LIMIT 10);

-- the whole result
SELECT * FROM (SELECT a FROM t1 UNION SELECT a FROM t2) AS g ORDER BY a LIMIT 10;
```

A first or middle branch carrying its own `ORDER BY` / `LIMIT` is unambiguous and is accepted without
parentheses.

### Execution model

`UNION ALL` is answered by Elasticsearch, branch by branch:

1. Each branch is translated into an independent ES search request.
2. When every branch is bounded — a `LIMIT` within `index.max_result_window` (10,000), or an
   aggregation — the requests are sent in one **Multi-Search (`_msearch`)** call.
3. A branch that returns rows with no `LIMIT` (or with one past that window) is read in full by its
   own paged search, and a branch whose rows the engine still orders, skips or cuts once they are
   read (a `GROUP BY` of several keys with an `ORDER BY`, a `LIMIT` or an `OFFSET`; a `WHERE` over an
   `UNNEST` element) runs as its own search too, so each branch answers what the same `SELECT`
   answers on its own. The branches then run one after the other.
4. Results are concatenated **in branch order**, without de-duplication or sorting. Within a branch
   read by a paged search, rows that no `ORDER BY` orders may come back in another order.

Every other operator needs de-duplication or set arithmetic across branches, which Elasticsearch has
no operation for, so the statement runs on the **relational engine** — engine `0.24.0` with
arrow-extensions `0.3.4`, the same engine that executes cross-index JOINs and derived tables. Each
branch is executed as its own Elasticsearch query and the set operation is applied to the results. A
venue without that engine refuses the statement with a clear error rather than answering from one
branch. See [Known Limitations & Roadmap](known_limitations.md#set-operators).

### Column types

Since `0.24.0`, a set operation is typed by ONE rule, the same at every depth: a column, each field
of an object (a `STRUCT`, a `GEO_POINT`), each element of a list (an `ARRAY`), and so on inside
them. The rule gives the type DuckDB gives — DuckDB being the engine that runs `UNION`,
`INTERSECT` and `EXCEPT`, so a statement answers the same types on both paths — `VARCHAR` where
DuckDB gives none, and refuses only what the relational engine fails on when the statement runs.
At one position, over the branches of one node (below):

| Branches | Type | Example |
|---|---|---|
| numbers, and `BOOLEAN` | the widest: `TINYINT` < `SMALLINT` < `INT` < `BIGINT` < `REAL` < `DOUBLE`; a `BOOLEAN` reads as `1` / `0` | `n` (`INT`) with `x` (`DOUBLE`) is `DOUBLE` |
| a `DATE` and a `TIMESTAMP` | `TIMESTAMP`, the date at midnight UTC | `d` with `ts` |
| a text branch (`KEYWORD`, `TEXT`, a string literal) with any other type | `VARCHAR`, each value spelled as DuckDB spells its type (below) | `id` with `n`, `1` with `'a'`, `ts` with `s` |
| a `VARBINARY` with text branches only | `VARBINARY` (bytes), DuckDB's `BLOB`: a binary value is the bytes of its base64 text, a text value is cast to bytes (below) | `payload` with `name` |
| a `NULL` literal | the other branches' type | `n` with `NULL` is `INT` |
| a `DATE` or a `TIMESTAMP` with a number or a `BOOLEAN`, and neither a text nor a `VARBINARY` branch | refused | `d` with `n` |
| any other pair DuckDB gives no type: a `VARBINARY` with a number, a temporal or a `BOOLEAN`; a `TIME` with a `DATE`, a `TIMESTAMP`, a number or a `BOOLEAN` | `VARCHAR`, each value spelled as text (below) | `payload` with `price`, `CAST(ts AS TIME)` with `d` |
| an `ARRAY`, a `STRUCT` or a `GEO_POINT` with a type of another family, text included | refused | `location` with `name` |
| lists | a list of the type this rule gives their elements | `ARRAY<INT>` with `ARRAY<KEYWORD>` is `ARRAY<VARCHAR>` |
| objects and points | DuckDB's merged `STRUCT`: every field of every branch, in the order it first appears, matched whatever its case; a field a branch does not have is `NULL`, and each field takes the type this rule gives it over the branches that have it; points alone stay a `GEO_POINT` | `location` with `address` |

So a field `a` that is an `INT` in one object and a `TIME` in another is a `VARCHAR`, as two such
columns are, and an `INT` beside a `DATE` is refused in a field as in a column, the field named by
its path. A `VARBINARY` counts as text beside a date and a number — the relational engine reads a
`binary` field as its base64 text — so `payload`, `d` and `n` make a `VARCHAR` column.

A `GEO_POINT` is DuckDB's `STRUCT(lat DOUBLE, lon DOUBLE)`: in a column of points, or of points and
objects, every point is a `{lat, lon}` map whatever way Elasticsearch stored it — an object, a
`"lat,lon"` text, an array `[lon, lat]`, a geohash (the south-west corner of its cell, as
Elasticsearch reads it), a WKT `POINT (lon lat)` or a GeoJSON point. A `STRUCT`'s fields are taken
by name, in name order. A value that cannot be read as its branch's point or object, or several of
them in one row, fails the statement. A column read without a type (`ANY`), such as a `flattened` field, refuses nothing; a column
declared `ARRAY<X>` is a list (*since `0.25.0`*: it was read without a type), typed by the rows above.

A whole number literal is an `INT` (`SELECT 1`), a `BIGINT` past the `INT` range. The type
compares every branch, so `d`, `n` and `'1'` make a `VARCHAR` column although `d` and `n` alone
are refused; and each branch's value goes to the column's type from its OWN type (`d`, `ts` and
`'1'` spell `d` as a date, not as a midnight timestamp).

A chain that mixes operators is typed as a tree, as DuckDB types it: `INTERSECT` binds first, then
the operators apply left to right, `INTERSECT` and `EXCEPT` typing their two sides, and a run of
ONE union kind (`UNION ALL` after `UNION ALL`, or `UNION` after `UNION`) is typed as one node,
whatever its order; a `UNION` beside a `UNION ALL`, a derived table, are separate nodes. Each node
of the tree takes the rule above, at every depth, over all its branches at once — a subtree's type
being one of them — so their order never changes the type. So `n UNION d UNION s` and `payload
INTERSECT d INTERSECT n` are `VARCHAR` columns, while `n INTERSECT d INTERSECT s`, `d INTERSECT n
INTERSECT payload` and `n EXCEPT x UNION ALL d` are refused: `n INTERSECT d`, and `n EXCEPT x`
beside `d`, are a number beside a date with no text. The relational engine runs these operators;
core runs `UNION ALL` itself.

Every value holds its position's type, at every depth: wherever the branches' types differ at a
position — a column, a field, an element — every branch's value there is converted, and the
position holds ONE class: a `DOUBLE` a `Double`, a `BIGINT` a `Long`, a `TIMESTAMP` a
`ZonedDateTime` (a date-only, zone-less or epoch-milliseconds value included), a `VARBINARY`
bytes, a `VARCHAR` a string, a list a list of its element's type, an object a map of its fields
in order — the type JDBC and Arrow report. A
position whose branches already have one type is returned as each branch reads it, nothing
converted, and a branch over an aggregate answers the class of the aggregate's type (*since
`0.25.0`*: a `Double` before). So, `n` being an `INT` column, `SELECT MAX(n) AS k FROM t UNION ALL
SELECT n AS k FROM t WHERE n < 10` is an `INT` column answering the `Integer`s `10`, `3` and `5`,
while `SUM(n)`, a `BIGINT`, in place of `MAX(n)` makes a `BIGINT` column of `Long`s.

Each value is first read as the type its field is declared with, as Elasticsearch indexed it, and
only then converted: a value Elasticsearch accepted as text is the value its queries see. In an
integer field `"5"`, `"5.0"`, `"5.5"` and `5.5` are `5` (truncated toward zero), `"5e2"` is `500`;
in a `DOUBLE` field `"5"` is `5.0` (spelled `5.0` in a `VARCHAR` position) and `"1e3"` is `1000.0`;
in a `BOOLEAN` field `"true"` is `true` and an empty text `false`; an empty text in a number field
is no value.

At a position that converts, a date field's value is read with the field's mapping `format` —
its own, or Elasticsearch's default `strict_date_optional_time||epoch_millis` — as the Elasticsearch major the statement runs
on reads that format: Elasticsearch 6 parses with Joda-Time, Elasticsearch 7 and later with
`java.time`, and the same mapping reads some texts differently across them. A `TIMESTAMP` is the
instant that major indexed, to the millisecond, as Elasticsearch keeps it, and a `DATE` its day, in
UTC. So `1706697000` in an `epoch_second` field is `2024-01-31 10:30:00`, not a moment of 1970;
`"1706697000.5"` there keeps its half second on Elasticsearch 7 and 8 and is truncated to the
second on Elasticsearch 6; `"2024/01/31"` in a `yyyy/MM/dd` field is a date, not a text; a format's
`||` alternatives are tried in order, and the first one that parses a value decides; in the default
format `"2024"` and `2024` are the year 2024. A value computed by the statement (a function, a
`CAST`) has no format: there, digits are epoch milliseconds and an ISO text is its instant. A date
whose branches already agree -- a column, or a field of an object or of a list of objects at any
depth -- is read the same way, in every branch, with its field's format, the default format
included (*since `0.25.0`*: a date whose branches all had the default format, and a multi-valued
date, were returned as stored); a multi-valued date in a column declared `ARRAY<DATE>` or `ARRAY<TIMESTAMP>` is the list of its
values, each read so (in any other column it fails the statement, see
[Columns holding several values](#columns-holding-several-values), except, for a user who may not
read the mapping, in a field with no declaration this user can read, which answers the `List` of
its values), and a
date core cannot read (below) is returned as stored.

A value is read only where its reading is the same on every Java version core runs on (8, 11, 17
and 21) and equal to the instant the Elasticsearch major indexed, measured value by value on
Elasticsearch 6.8.23, 7.17.29 and 8.18.3. That covers the built-in formats of each major's
documentation (the epoch, ISO, ordinal, week, time and `basic_` formats; in camel case on
Elasticsearch 6 and 7; with a leading `8`), and custom patterns — the pattern letters at each
width, alone and in the combinations measured, with `java.time` on Elasticsearch 7 and later and
in Elasticsearch 6.8's `8`-prefixed mode, with Joda-Time on Elasticsearch 6 — with a zone written
as `Z`, an offset, `UTC`, `GMT` or `UT`, together with epochs, negative ones included, and JSON
numbers. Elasticsearch's own readings are kept, however odd: in a `YYYY-MM-dd` field (a week-based year)
Elasticsearch 8 indexes `2024-01-31` as `2023-12-31`, the first day of the week-based year's first
week, and Elasticsearch 7 as `2024-01-01`; a year with no month and an hour (`2024T10` in a
`strict_date_optional_time` field) is `1970-01-01 10:00:00`.

A date field whose format core cannot read every value of for sure is read as its text as stored,
decided from the format before any row is read (*since `0.25.0`*: a position that converts failed):
the column is a `VARCHAR`, its other branches' values spelled as text (below), and at a field of an
object the value is returned as stored. Such a format is one with:

- a pattern letter, a width or a combination of letters that no measurement covers — two zone
  letters included (an offset beside a zone id, Joda-Time's `ZZ ZZZ`) — or a name of
  Elasticsearch 6.8's `8`-prefixed mode;
- a zone letter that reads a zone id or a zone name: a region id (`Europe/Paris` in a `VV` or a
  Joda-Time `ZZZ` letter, or in brackets after an offset, `+05:00[Europe/Paris]`) or an
  abbreviation or a long name (`CET`, `PST`, `Pacific Time`). Its offset comes from zone data, and
  the zone data core's Java version holds is not the one Elasticsearch indexed the value with:
  `2023-07-01T12:00:00 America/Mexico_City` is `17:00:00Z` on Elasticsearch 8.18.3 and `18:00:00Z`
  with older zone data, and `IST` is UTC on Elasticsearch 8 and Israel time on Elasticsearch 7;
- a letter whose reading would depend on the Java version core runs on: a localized offset (`O`,
  `OOOO`, `ZZZZ`: `GMT+1`), which Java 8 parses differently from later versions; a fraction right
  after digits of a variable width (`yyyyMMddHHmmssSSS`); and, in Elasticsearch 6.8's `8`-prefixed
  mode, an AM/PM with no hour (`8yyyy a`), which Java 16 and later set to 06:00 or 18:00.

A value Elasticsearch did not index — one its field's format does not read, kept in the document by
`ignore_malformed` — is `NULL` (*since `0.25.0`*: a position that converts failed). A value core
cannot read in a format it reads otherwise fails the statement at a position that converts, naming
the value, the field and the format, rather than be read as a date it may not be, and is returned as
stored where the branches agree:

- a zone id or a zone name other than `UTC`, `GMT` and `UT` in a format with no zone letter, the
  default format included (`2025-07-01T12:00:00America/Asuncion`);
- in Elasticsearch 6.8's `8`-prefixed mode, a week past the last of its week-based year
  (`2020-53-7` in a `8YYYY-ww-e` field), which Java 21 rejects;
- a value the response already gives as a date or a time, without the offset or the digits its
  format reads (`10:30:00Z` in a `time` field);
- a fractional JSON number (`1706697000.0`) whose digits, which Elasticsearch read, the number no
  longer pins to the millisecond.

```sql
-- s is a KEYWORD; ts is a date field
SELECT ts AS k FROM t UNION ALL SELECT s AS k FROM t;
-- ts of format 'yyyy-MM-dd'T'HH:mm:ss z' holding '2024-01-31T10:30:00 CET': one VARCHAR column ('2024-01-31T10:30:00 CET', ..., 'a', ...)
-- ts of format 'yyyy/MM/dd' with ignore_malformed holding '31-01-2024': NULL, beside 'a', ...
-- ts of the default format holding '2025-07-01T12:00:00America/Asuncion':
-- Error: Conversion Error: Could not read '2025-07-01T12:00:00America/Asuncion' as a TIMESTAMP when casting from source column k: core cannot read it with the date format 'strict_date_optional_time||epoch_millis' of field ts as Elasticsearch 8 does: the zone 'America/Asuncion' is a region id or a zone name, whose offset comes from the zone data of the JVM reading it, not Elasticsearch's: core reads only Z, an offset, UTC, GMT and UT
```

The readings were measured on Elasticsearch 6.8.23, 7.17.29 and 8.18.3. The other minor versions
of a major are read as its measured one, and Elasticsearch 9 as Elasticsearch 8.

The major is the cluster's version, asked once per client (`GET /`). For a user whose role may not
read it, dates are read as the major the client is built for (the Elasticsearch 8 client reads them
as Elasticsearch 8), at a position that converts as where the branches agree. The version is kept
for the life of the client: a privilege granted later is seen once the client restarts.

A value with several values — a multi-valued field — has no one value of its position's type, so
at a position that converts its values it fails the statement, in the words DuckDB uses for the
same failure: `Conversion Error: Unimplemented type for cast (INTEGER -> VARCHAR[]) when casting
from source column k` for a multi-valued keyword beside an `INT`. A position whose branches have
one type converts nothing, and answers such a value as its branch reads it: a list for a column
declared `ARRAY<X>`, and the failure of
[a column holding several values](#columns-holding-several-values) for any other (*since
`0.25.0`*).

```sql
-- id is a KEYWORD, n an INT: one VARCHAR column ('r1', ..., '3', ...)
SELECT id AS k FROM t UNION ALL SELECT n AS k FROM t;
-- n is an INT, x a DOUBLE: one DOUBLE column (3.0, ..., 0.25, ...)
SELECT n AS k FROM t UNION ALL SELECT x AS k FROM t;
-- refused, by name, before anything runs
SELECT d AS k FROM t UNION ALL SELECT n AS k FROM t;
-- Error: Set operation branches must project compatible types at column 1: branch 1 'k' is DATE, branch 2 'k' is INT
-- two objects whose field a is an INT and a DATE: refused, naming the field
SELECT oi AS k FROM t UNION ALL SELECT od AS k FROM t;
-- Error: Set operation branches must project compatible types at column 1: branch 1 'k' field 'a' is INT, branch 2 'k' field 'a' is DATE
```

Inside a `VARCHAR` column, each value is spelled as DuckDB spells its own type when it casts it to
text, so both paths answer the same string:

| Branch type | Text | Examples |
|---|---|---|
| a whole number | its digits | `3`, `-2`, `3000000000` |
| `DOUBLE`, `REAL` | the shortest digits, with a fractional part; an exponent below `1e-04` or from `1e+16` | `250000000000.0`, `-2.5`, `5.0`, `1e-05`, `1e+16` |
| `BOOLEAN` | `true` / `false` | |
| `DATE` | `YYYY-MM-DD` | `2024-01-31`, `0044-03-15 (BC)` |
| `TIMESTAMP` | `YYYY-MM-DD HH:MM:SS`, in UTC, the fraction of a second only when there is one | `2024-01-31 10:30:00`, `2023-12-25 23:59:59.999`, `2024-01-31 00:00:00` for a date-only value |
| `TIME` | `HH:MM:SS`, the same fraction | `10:30:00`, `06:00:00.5` |
| `VARBINARY` | its base64 text, as Elasticsearch holds a `binary` field | `YWI=` |

```sql
-- ts is a TIMESTAMP, s a KEYWORD: one VARCHAR column ('2024-01-31 10:30:00', ..., 'a', ...)
SELECT ts AS k FROM t UNION ALL SELECT s AS k FROM t;
-- x is a DOUBLE: ('250000000000.0', '1e-05', ..., 'a')
SELECT x AS k FROM t UNION ALL SELECT 'a' AS k FROM t;
```

A text value becomes bytes in a `VARBINARY` column as DuckDB casts a `VARCHAR` to a `BLOB`: each
ASCII character is its byte and `\xHH` (two hexadecimal digits) is the byte `HH`; a character
outside ASCII, or a backslash not followed by `x` and two hexadecimal digits, fails the statement,
as it fails in DuckDB (`Conversion Error: Invalid byte encountered in STRING -> BLOB conversion`).

A `DOUBLE` is spelled as DuckDB spells it, digit for digit, including the few values its algorithm
does not shorten (`7.168e25` is `7.1680000000000004e+25`). A decimal literal is a `DOUBLE` here
(`1.50` is `1.5`), where DuckDB keeps it a `DECIMAL` (`1.50`). A value Elasticsearch returns as
text, in a column of another type, stays that text.

The types are compared once each branch's mapping is read; with no mapping to read, nothing is
refused on types and Elasticsearch answers.

A branch may carry anything a `SELECT` can carry — `GROUP BY`, a `JOIN`, a derived table, a CTE, a
correlated subquery. A branch that needs the relational engine on its own account is planned as its
own nested query, so the whole statement routes there.

### What is not supported

- **A set operation as a `WHERE` subquery body.** `WHERE a IN (SELECT … UNION SELECT …)` is rejected;
  write one subquery per branch.
- **A set operation across catalogs.** Combining branches with catalog-qualified names
  (`` `cluster_b`.orders ``) is refused by name: catalogs are resolved by their position in the SQL
  text, so a branch could silently run on the wrong cluster. Run each branch as its own statement, or
  drop the catalog prefix.
- **`CORRESPONDING` / `CORRESPONDING BY`** — SQL's opt-in for name-based matching. Not implemented;
  positional matching is the only mode.

---

## Subqueries and derived tables

*Since engine `0.24.0`.* A subquery is a `SELECT` nested inside another statement. Two positions are
accepted, and they behave very differently — one runs on Elasticsearch, the other on the relational
engine:

| Position | Spelling | Where it runs |
| --- | --- | --- |
| `FROM` / `JOIN` — a **derived table** | `FROM (SELECT …) AS d`, `JOIN (SELECT …) AS d ON …` | relational engine (arrow-extensions `0.3.4`) |
| `WHERE`, **uncorrelated** | `IN` / `NOT IN` / `EXISTS` / `NOT EXISTS` / scalar / quantified | **Elasticsearch**, in two phases — every venue, the plain REPL included |
| `WHERE`, **correlated** (the body reads an outer alias) | the same spellings | relational engine |

That middle row is the one worth remembering: *"subqueries are supported"* is true everywhere for the
uncorrelated `WHERE` forms and only at an engine venue for the other two. See
[Known Limitations & Roadmap](known_limitations.md#which-forms-need-the-relational-engine) for the
per-venue table.

### Derived tables

A derived table is a `SELECT` in `FROM` or `JOIN` position. **The alias is mandatory** — SQL-92 calls
it a correlation name — and leaving it off is refused by name rather than guessed at:

```sql
SELECT d.country, d.total
FROM (SELECT country, SUM(amount) AS total FROM orders GROUP BY country) AS d
WHERE d.total > 1000;
```

`AS` is optional (`… ) d` is the same thing), so the SQL the BI tools generate on their own —
Tableau's connection and row-count probes, Superset's series limit — is accepted as written.

```sql
-- in JOIN position
SELECT o.id, d.total
FROM orders o
JOIN (SELECT customer_id, SUM(amount) AS total FROM orders GROUP BY customer_id) AS d
  ON o.customer_id = d.customer_id;
```

Bodies **nest to any depth**, and a body may itself carry a `JOIN`, a `GROUP BY`, its own `ORDER BY`
/ `LIMIT`, or a set operation:

```sql
-- a set operation grouped by a derived table, the spelling that replaces parentheses
SELECT * FROM (SELECT a FROM t1 UNION SELECT a FROM t2) AS g;

-- the body's LIMIT bounds the body; the outer statement is ordered and limited separately
SELECT d.total FROM (SELECT SUM(amount) AS total FROM orders GROUP BY country) AS d
ORDER BY d.total DESC LIMIT 5;
```

A body written as `SELECT *` is **opaque**: it declares no column list, so the engine cannot know its
width until the index mapping is read. That is legal and is exactly what the BI probes emit:

```sql
SELECT MAX(1) AS TblMax FROM (SELECT * FROM orders) t;
```

#### How an unqualified name resolves — a deliberate deviation from SQL-92

When a name in the outer query is **not** qualified with an alias, it resolves to the sole plain
index in the `FROM` clause, **not** to the derived table — even though the derived table is also in
scope:

```sql
SELECT country, SUM(amount) AS total
FROM orders
JOIN (SELECT country AS c2 FROM orders GROUP BY country) AS d ON country = c2
GROUP BY country;
-- `country` and `amount` resolve against `orders`; `c2` is the only name `d` projects.
```

Strict SQL-92 would call `country` ambiguous. Resolving it this way is what makes Superset's
series-limit query — which projects renamed columns from its inner query precisely so the outer names
stay unambiguous — run as written. **Qualify the name** (`orders.country`, `d.c2`) whenever you want
to be explicit; a qualified name always wins.

#### Column aliases on the derived table itself

`FROM (SELECT id FROM orders) AS d (x)` — a column list on the correlation name — is **not
supported**. Alias the columns inside the body instead: `(SELECT id AS x FROM orders) AS d`.

### Subqueries in `WHERE`

Six spellings, all accepted in a `SELECT`, a `DELETE` and an `UPDATE`:

```sql
SELECT name FROM employees WHERE department_id IN     (SELECT id FROM departments WHERE region = 'EU');
SELECT name FROM employees WHERE department_id NOT IN (SELECT id FROM departments WHERE region = 'EU');
SELECT name FROM customers c WHERE EXISTS     (SELECT 1 FROM orders o WHERE o.customer_id = c.id);
SELECT name FROM customers c WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.id);
SELECT name FROM employees WHERE salary > (SELECT AVG(salary) FROM employees);
SELECT name FROM employees WHERE department_id = ANY  (SELECT id FROM departments);
SELECT name FROM employees WHERE department_id <> ALL (SELECT id FROM departments);
```

`SOME` is a synonym for `ANY`. The ordering quantifiers (`> ALL`, `>= ANY`, `< ALL`, `<= SOME`, …) are
accepted too and are reduced against the value list rather than sent to Elasticsearch as such.

```sql
DELETE FROM orders WHERE customer_id IN (SELECT id FROM customers WHERE region = 'EU');
UPDATE orders SET status = 'eu' WHERE customer_id IN (SELECT id FROM customers WHERE region = 'EU');
```

#### The comparison must be written subquery-on-the-right

A scalar or quantified subquery is accepted only on the **right-hand side** of the comparison.
`WHERE (SELECT COUNT(*) FROM orders o WHERE o.customer_id = c.id) > 5` is rejected — and the message
it produces (`Unbalanced parentheses`) does not say why. Flip the comparison:

```sql
-- rejected
-- SELECT c.name FROM customers c WHERE (SELECT COUNT(*) FROM orders o WHERE o.customer_id = c.id) > 5;

-- accepted, same meaning
SELECT c.name FROM customers c WHERE 5 < (SELECT COUNT(*) FROM orders o WHERE o.customer_id = c.id);
```

#### How an uncorrelated `WHERE` subquery executes

In **two phases**, both on Elasticsearch, which is why these forms work at every venue including the
plain REPL:

1. The inner query runs first, and its distinct values are collected.
2. Those values are injected into the outer query as a literal `terms` filter, and the outer query
   runs as an ordinary search.

The inner result set is therefore **bounded**: past **65,536** distinct values the
statement fails loudly rather than truncating silently. The bound is fixed: it is the default of
Elasticsearch's `index.max_terms_count`, and raising that setting does not lift it. Narrow the inner
query, or rewrite the statement as a JOIN.

Elasticsearch's own `terms` lookup is not what this uses and could not be: it reads **one document by
id**, and cannot express a query.

#### `NOT IN` and `NULL`

Standard SQL three-valued logic applies. If the inner query returns **any** `NULL`, `x NOT IN
(SELECT …)` is UNKNOWN for every row and the statement returns nothing. That is correct SQL and a
frequent surprise — add `WHERE <col> IS NOT NULL` to the inner query when the column is nullable.

> **A `GROUP BY` body follows the same rule** (*since `0.26.0`*): the rows whose key is `NULL` form a
> group, so `x NOT IN (SELECT k … GROUP BY k)` returns nothing when one of them has no `k`. Before
> `0.26.0` that `NULL` was not seen and the statement returned rows. One exception is left, close to
> `search.max_buckets`: see
> [The bound on an uncorrelated subquery](known_limitations.md#the-bound-on-an-uncorrelated-subquery).

### Correlated subqueries

A subquery whose body reads a column from the enclosing query is **correlated**, and it runs on the
relational engine:

```sql
SELECT c.name FROM customers c
WHERE EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.id);
```

One rule the engine enforces by name, and one convention nothing can enforce for you:

- ⚠️ **The outer reference must be QUALIFIED — and this one is not refused.** A bare name inside the
  body is read as the body's own column, which is a perfectly legal statement, so nothing rejects it:
  `… WHERE o.customer_id = id` stops being correlated and runs as an ordinary uncorrelated subquery,
  returning **different rows with HTTP 200**. It is the only mistake in this family that fails
  silently. Always write the outer alias — `… WHERE o.customer_id = c.id`.
- **The outer reference must be UNQUOTED** — `"c"."id"` is refused by name. The engine rewrites an
  outer reference onto the extracted leg, and a quoted identifier is not rewritten.
- **The body must be a single Elasticsearch source.** Its own `JOIN`, a comma-separated `FROM`, a
  `JOIN UNNEST`, a derived table or a window function inside the body are refused; move the construct
  to the outer `FROM` and correlate against it.

A correlated subquery costs one relational operation against your plan's `maxJoins` allowance; a
derived table costs nothing on its own. See
[Known Limitations & Roadmap](known_limitations.md#licensing).

### What is not supported

- **A subquery in the `SELECT` list** — `SELECT (SELECT MAX(amount) FROM orders) AS m …` does not
  parse.
- **A subquery in `HAVING`** — any subquery, correlated or not, refused by name. Compute the value
  separately or move the condition to `WHERE`.
- **`LATERAL`** — a derived table that reads an alias from the enclosing `FROM`. Refused by name, with
  the rewrite in the message.
- **A set-operation body** — `IN (SELECT … UNION ALL SELECT …)`. Write one subquery per branch.
- **A `FROM`-less body** — `IN (SELECT 1)`. Write the literal list.
- **More than one projected column** in an `IN` / quantified / scalar body.
- **A subquery in a `CASE WHEN` condition** — refused by name; filter in `WHERE`, or compute the flag
  in a separate query.
- **A subquery in a `JOIN … ON` clause.** ⚠️ Its message names neither subqueries nor a rewrite — it
  reads *"ON clause … must use either equality operator or AND predicate"*. Join on a plain equality
  and move the subquery to `WHERE`.
- **A `WHERE` subquery inside `CREATE MATERIALIZED VIEW`** — refused by name: an Elasticsearch
  transform cannot run the inner query. Resolve it into the view's source, or keep it in the queries
  you run against the view.
- **A `FROM`-less `SELECT` used as a set-operation branch** — `SELECT 1 UNION ALL SELECT id FROM t`
  is a syntax error. Worth knowing because `SELECT 1` is the connection-handshake idiom; it does not
  compose into a set operation.

---

## Common table expressions

*Since engine `0.24.0`.* A `WITH` clause names one or more subqueries at the top of a `SELECT`:

```sql
WITH monthly AS (SELECT category, SUM(amount) AS total FROM orders GROUP BY category)
SELECT category, total FROM monthly;
```

A CTE reference **is** a derived table — the same construct under a name — so a statement carrying a
`WITH` runs where derived tables run: on the relational engine, at a venue that has it.

### Scope is left to right

Each CTE may reference the CTEs declared **before** it, never itself and never a later one:

```sql
WITH a AS (SELECT id FROM orders),
     b AS (SELECT id FROM a)
SELECT id FROM b;
```

A CTE may be referenced wherever the statement reads a table — in `FROM` and in a `JOIN`:

```sql
WITH eu AS (SELECT id FROM departments WHERE region = 'EU')
SELECT e.name FROM employees e JOIN eu ON e.department_id = eu.id;
```

Naming a CTE inside a **`WHERE` subquery body** parses but does **not** run: the reference inside the
body is never resolved, so the body reaches Elasticsearch asking for an index with the CTE's name and
the statement fails with a `404 index_not_found_exception` naming it. Loud, never silent. Read the
CTE in `FROM` or `JOIN` instead.

### A CTE referenced twice is executed twice

The semantics are **inline**, not materialised: naming a CTE does not cache it. A CTE referenced
twice runs twice, which costs twice and — on a changing index — may not return identical rows both
times.

```sql
WITH m AS (SELECT category, SUM(amount) AS total FROM orders GROUP BY category)
SELECT l.category, l.total, r.total AS again FROM m l JOIN m r ON l.category = r.category;
```

### What is not supported

- **`WITH RECURSIVE`** — refused by name. There is no rewrite that recovers arbitrary-depth
  recursion; flatten the hierarchy at index time (store a path or a level on each document), or run
  one statement per level.
- **CTE column lists** — `WITH a (x, y) AS (…)`. Alias the columns in the CTE's own `SELECT` list.
- **A body that names the CTE itself** — `WITH orders AS (SELECT … FROM orders)` is refused, with a
  rename suggested in the message. PostgreSQL binds such a name to the base table; this engine does
  not guess. Give the CTE a different name.
- **`WITH` anywhere but the top of a `SELECT`** — not in a subquery body, not in `CREATE TABLE … AS
  SELECT`, not in `INSERT … SELECT`, not in a materialized view.

A column or alias genuinely named `recursive` still works — quote it (`WITH "recursive" AS (…)`).

---

## JOIN UNNEST

The Gateway supports a specific form of join: `JOIN UNNEST` on `ARRAY<STRUCT>` columns.

### Table definition

```sql
CREATE TABLE IF NOT EXISTS dql_orders (
  id INT NOT NULL,
  customer_id INT,
  items ARRAY<STRUCT> FIELDS(
    product VARCHAR OPTIONS (fielddata = true),
    quantity INT,
    price DOUBLE
  ) OPTIONS (include_in_parent = false)
);
```

### Query with JOIN UNNEST and window function

```sql
SELECT
  o.id,
  items.product,
  items.quantity,
  SUM(items.price * items.quantity) OVER (PARTITION BY o.id) AS total_price
FROM dql_orders o
JOIN UNNEST(o.items) AS items
WHERE items.quantity >= 1
ORDER BY o.id ASC;
```

`JOIN UNNEST` behaves like a standard SQL UNNEST operation: each element of an `ARRAY<STRUCT>` becomes a separate output row, with parent fields duplicated — exactly like a relational unnest. Over an index pattern or list, an index that does not map the UNNEST path contributes no rows, when another index maps it as `nested`.

This means:

- the array's columns (`items.price`, `items.quantity`) can be projected and filtered
- a window over an arithmetic expression of UNNEST columns works (e.g.
  `SUM(items.price * items.quantity) OVER …`); a window over a bare UNNEST column currently returns
  NULL
- parent-level aggregations can be computed
- **full row-level expansion** produces one output row per array element
- multi-level nesting is handled recursively

### Functions over an UNNEST column

Each array element is a separate (nested) Elasticsearch document, and a computed value is evaluated
against ONE document — so:

- **In SELECT**, a cast or conversion of a bare UNNEST column — `CAST`, `TRY_CAST`, `SAFE_CAST`,
  `::`, `CONVERT` or `DATE_TRUNC` of the column itself (`CAST(items.product AS VARCHAR)`,
  `SAFE_CAST(items.quantity AS SHORT)`, `items.quantity::DOUBLE`, `items.date::DATE`) — is
  **answered**: each element's value is converted as DuckDB does (text, `TINYINT` … `BIGINT`,
  `DOUBLE` / `REAL`, `DATE`, `TIMESTAMP`; `TRY_CAST` to a number answers NULL where `CAST` fails). A date to a
  number, a number to a `DATE` or `TIMESTAMP`, a text to a `DATE` / `TIMESTAMP`, a `BOOLEAN` or `TIME` target,
  a chain of functions, a conversion beside a window function and an `ORDER BY` over a conversion are
  refused. Any other function over an UNNEST column (`UPPER(items.product)`,
  `items.price * items.quantity`) is **refused**, beside a window function too: it would be computed
  once per parent document, where the element's columns are not visible. Select the columns and
  compute the value from the returned rows.
- **In WHERE**, a condition whose function is applied directly to the UNNEST column —
  `CAST(items.quantity AS VARCHAR) = '2'`, `ISNULL(items.price) = FALSE`, a date part such as
  `YEAR(<column>) = 2025` or `EXTRACT(MONTH FROM <column>) = 2` — is evaluated on each element and
  works. A condition whose function is not (`UPPER(items.product) = 'A'`, `ABS(items.quantity) = 2`,
  a `CASE`, `COALESCE`, arithmetic), or that is evaluated on each element but also reads a parent
  column, is **refused**: filter the returned rows instead — unless the UNNEST column is only a
  `COALESCE` argument after a non-null literal, which `COALESCE` never returns
  (`COALESCE('n/a', items.product) = 'n/a'` works).
- A condition without a function (`items.quantity >= 1`, `items.product IN ('A', 'B')`), an
  aggregate over UNNEST columns, a window function over an UNNEST column, over arithmetic of UNNEST
  columns or over a function applied directly to one (`SUM(CAST(items.quantity AS DOUBLE)) OVER …`),
  and statements planned by the relational engine (cross-index JOIN, derived table, CTE) are not
  affected by this refusal.

> ⚠️ A **derived table** over `JOIN UNNEST` is answered by the arrow extension (the JDBC and ADBC
> drivers, the Flight SQL sidecar, federation, and the REPL when the extension is not excluded).
> An inner column without an alias is named by its **short name**, the last part of the reference:
> `items.product` is `product` — the name every clause of the outer query uses, and the label
> `SELECT *` gives the column. Two inner columns whose short names coincide (`o.id` and `items.id`)
> are refused with a message asking for an alias: alias one of them (`items.id AS item_id`).
> Otherwise the inner query needs no alias and no `LIMIT` — within the elements an UNNEST projection
> returns per parent (100 by default, see below). Measured on Elasticsearch 8.18 and 6.8:
>
> ```sql
> SELECT id, UPPER(product) AS product, total_price
> FROM (SELECT o.id, items.product,
>              SUM(items.price * items.quantity) OVER (PARTITION BY o.id) AS total_price
>       FROM dql_orders o JOIN UNNEST(o.items) AS items) d;
> ```

```sql
-- refused: A function over an UNNEST column is not supported in SELECT: UPPER(items.product) is
-- evaluated per parent document, where items.product is not visible. Select its columns and
-- compute it from the returned rows.
SELECT o.id, UPPER(items.product) AS product FROM dql_orders o JOIN UNNEST(o.items) AS items;

-- answered: select the column, upper-case it in the returned rows
SELECT o.id, items.product FROM dql_orders o JOIN UNNEST(o.items) AS items LIMIT 100;

-- refused as well: beside a window, the rows are computed the same way
SELECT o.id, UPPER(items.product) AS product,
       SUM(items.price * items.quantity) OVER (PARTITION BY o.id) AS total_price
FROM dql_orders o JOIN UNNEST(o.items) AS items;

-- answered: the window stays, only UPPER moves to the returned rows
SELECT o.id, items.product,
       SUM(items.price * items.quantity) OVER (PARTITION BY o.id) AS total_price
FROM dql_orders o JOIN UNNEST(o.items) AS items LIMIT 100;
```

A `WHERE` over an UNNEST element answers **one row per matching element**, as `JOIN UNNEST` does
everywhere (`SELECT o.id FROM dql_orders o JOIN UNNEST(o.items) AS items WHERE items.quantity >= 2`
answers an order once for each of its items with a quantity of 2 or more), whether or not the
`SELECT` reads an element column.

Without a `LIMIT`, an UNNEST projection, and a `WHERE` over an UNNEST element, return up to 100
elements per parent, or up to the index's own `index.max_inner_result_window` when that setting is
lower. A parent holding more elements is cut without an error: measured on Elasticsearch 6.8,
7.17, 8.18 and 9.0, a 101-element parent returns 100 rows, its last element dropped.

### A condition over a nested column, without JOIN UNNEST

Without a `JOIN UNNEST`, a `WHERE` condition over a column of a `nested` field keeps the **documents**
one of whose elements satisfies it, as `EXISTS` over the unnested list does in SQL — one row per
document, not one per element (*since `0.24.0`*):

```sql
-- the orders that hold at least one item with a quantity of 2 or more
SELECT id FROM dql_orders WHERE items.quantity >= 2;
```

Conditions over the same nested path, joined by `AND` or `OR`, are tested on **one** element, as over
a `JOIN UNNEST`; conditions over different paths are each tested on their own path, and so are two
`NESTED(…)` conditions over two paths. A function over the column (`UPPER(items.product) = 'A'`)
is tested on the element too. A condition no single nested query can test — one that reads two
nested paths, or a nested column beside a column of the document, or a path nested below another —
is refused by name before any request. Before `0.24.0`, such a condition matched no document, and a
`WHERE NESTED(…)` written without a `JOIN UNNEST` matched every document. A materialized view's `WHERE`
reads such a condition as the query does (*since `0.26.0`* with community-extensions `0.3.5`; the view
stored no row).

---

## Aggregations

Supported aggregate functions include:

- `COUNT(*)`, `COUNT(expr)`
- `SUM(expr)`
- `AVG(expr)`
- `MIN(expr)`
- `MAX(expr)`
- `STDDEV(expr)` / `STDDEV_SAMP(expr)` / `STDDEV_POP(expr)`
- `VARIANCE(expr)` / `VAR_SAMP(expr)` / `VAR_POP(expr)`

`STDDEV` defaults to **sample** standard deviation (Bessel-corrected, `STDDEV ≡ STDDEV_SAMP`) and
`VARIANCE` defaults to **sample** variance (`VARIANCE ≡ VAR_SAMP`). This matches PostgreSQL and
Snowflake; users coming from MySQL 5.5 or earlier should note that those releases defaulted
`STDDEV` to population.

```sql
SELECT department,
       STDDEV(salary)   AS sd,
       VAR_POP(salary)  AS vp
FROM emp
GROUP BY department;
```

All six map to a single Elasticsearch `extended_stats` aggregation per call; the requested field
(`std_deviation_sampling`, `variance_sampling` for the sample variants; the un-suffixed
`std_deviation`, `variance` for the population variants) is projected from the response. Both
work on Elasticsearch 6+: before 7.7 the response has no sample keys, and the sample variants are
computed from the `count`, `sum` and `sum_of_squares` it reports. A group with no value answers
`NULL`, and so does a sample variant over one value.

Over a **transformed** operand (`STDDEV(YEAR(hire_date))`, `VARIANCE(ABS(salary))`, plain or
windowed) the statistic is computed over the transform on **Elasticsearch 7 and later**; on
Elasticsearch 6 the query is **refused** with a `400` naming the release, because the client library
cannot emit the aggregation script there and used to return the statistic of the raw field silently.
See [STDDEV / VARIANCE family](functions_aggregate.md#function-stddev--variance-family).

### Percentiles — `PERCENTILE_CONT` / `PERCENTILE_DISC`

- `PERCENTILE_CONT(p) WITHIN GROUP (ORDER BY column)` — ANSI ordered-set aggregate (optionally with a top-level `GROUP BY`)
- `PERCENTILE_CONT(p) WITHIN GROUP (ORDER BY column) OVER (PARTITION BY ...)` — value column from `WITHIN GROUP`, partition from `OVER`
- `PERCENTILE_CONT(p) OVER (PARTITION BY ... ORDER BY column)` — value column from the `OVER` `ORDER BY`
- `PERCENTILE_CONT(column, p)` — column-first shorthand (many BI tools emit it)

The percentile literal `p` is a value in `[0, 1]` (e.g. `0.99` for p99); a value outside that range is
rejected at parse time. The **value column** is given by the `ORDER BY` clause (`WITHIN GROUP` or `OVER`),
or the shorthand's first argument; **grouping** is given by `OVER (PARTITION BY ...)` or a top-level
`GROUP BY` (or neither — a single percentile over the whole result set). Both functions map to the
Elasticsearch `percentiles` aggregation (TDigest). Elasticsearch has no native discrete percentile, so
`PERCENTILE_DISC` is **continuous-backed** — it returns the same interpolated value as `PERCENTILE_CONT`
rather than the nearest actual data point. All forms work on Elasticsearch 6+.

```sql
-- p99 request latency per endpoint (SRE latency analysis)
SELECT endpoint,
       PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY duration_ms) AS p99
FROM requests
GROUP BY endpoint;
```

### GROUP BY and HAVING

```sql
SELECT profile.city AS city,
       COUNT(*) AS cnt,
       AVG(age) AS avg_age
FROM dql_users
GROUP BY profile.city
HAVING COUNT(*) >= 1
ORDER BY COUNT(*) DESC;
```

- `GROUP BY` supports nested fields (`profile.city`).
- **A `NULL` key is a group** (*since `0.26.0`*: such rows formed no group, so the groups'
  `COUNT(*)` did not add up to the rows): at each level, the rows whose key is `NULL` — a missing
  field, a `null`, a function that answers `NULL`, a `keyword` over its `ignore_above` — form one
  group, as in SQL, while `''`, `0` and `false` stay groups of their own. A `WHERE` condition that
  a `NULL` key fails (`WHERE city = 'Paris'`, `WHERE city IS NOT NULL`) and any `HAVING` condition
  on the key remove it. Under an `ORDER BY` of the key it comes last, ascending and descending;
  under an `ORDER BY` of an aggregate it is placed by its value — last, ascending and descending,
  where that value is `NULL` — so a `LIMIT` may answer it in place of the n-th group, and a
  `LIMIT … OFFSET` page reaches it after the other groups; under any other
  order, or none, it comes after the other groups of its level, and a `LIMIT` answers at most its
  number of rows. A key of a window `PARTITION BY` reads the same way. Near `search.max_buckets`
  it is omitted, with a warning (see
  [Known limitations](known_limitations.md#group-by-the-null-group-and-keys-over-unnest)).
  `INSERT … SELECT` and `CREATE TABLE … AS SELECT` store its row; into a table with a `PRIMARY
  KEY` an aggregation whose key column is `NULL` in a row is refused with HTTP 400 naming the
  column, and nothing is written (a `CREATE TABLE … AS SELECT` creates and replaces nothing either,
  see [CREATE TABLE AS SELECT](ddl_statements.md#create-table-as-select)), unless the table's
  document id keeps a `NULL` key apart (`primary_key_null_aware = true` in its `SHOW CREATE
  TABLE`): it stores the row.
- Since **0.24.0**, a key over a date column, or over a function of any column, groups by the key's
  own value from a single index, an index pattern or a list of indices:
  - `DATE_TRUNC(created_at, MONTH)` is one Elasticsearch `date_histogram` level with that calendar
    interval (*since `0.26.0`* for `MINUTE` on Elasticsearch 8 and 9, which answered month groups);
  - a bare date column (`GROUP BY created_at`) is a `terms` level on the field: one group per
    stored value;
  - any other function of a column (`YEAR(created_at)`, `LAST_DAY(created_at)`,
    `WEEKDAY(created_at)`, `DATE_FORMAT(created_at, '%Y-%m')`, `ISNULL(city)`, `UPPER(city)`) is a
    `terms` level on the function's script: one group per value of the function.

  The key of such a function reads back as the type it reports, in that type's class: a number for a
  function that answers one (`YEAR(created_at)` answers the `BIGINT` `2024`, a `Long`; `n + 0` a
  number), ordered as a number (`ORDER BY DAY(created_at) DESC` answers `31, 20, 11, 5, 3`), beside
  a `HAVING` condition on the key too; a `BOOLEAN` for a predicate (`ISNULL(city)` answers `true`
  and `false`); a date for a function that answers one (`LAST_DAY(created_at)` answers the `DATE`
  `2024-01-31`, `DATE_TRUNC(created_at, MONTH)` the `TIMESTAMP` `2024-01-01T00:00Z`); and text for a
  function that answers text (`UPPER(city)`, `DATE_FORMAT(created_at, '%Y-%m')`) (*since `0.25.0`*:
  a `BOOLEAN` key read back as text, and so could a date key, depending on the function and the
  column's format). A conditional
  key (`COALESCE(n, 2)`, `GREATEST`, `LEAST`, a `CASE`) is grouped as a number only when every one
  of its arguments is that kind of number: over a `geo_point` column, or a column no mapping types,
  it keeps text keys, so no two values are merged; a `scaled_float` column is a `DOUBLE` (*since
  `0.25.0`*: it kept text keys), so `COALESCE(num, 2)` over one groups its numbers, and an `ip`
  column is a `KEYWORD`, so `COALESCE(ip, 2)` is refused by type, as over any keyword. A key over a field the
  index does not map reads that field as `NULL`, and its rows form the `NULL` group (*since
  `0.26.0`*: they formed no group). A bare column's key reads back as its column's type: a `BOOLEAN` key as `true`
  or `false`, a `BIGINT` key as a `Long`, an `INT` key as an `Integer`, a `TIMESTAMP` key as its
  instant at UTC, and a `DATE` key as its day, `2024-01-31` (*since `0.25.0`*: a `BOOLEAN` key read
  back as text, an `INT` key as a `Long`, a `BIGINT` key holding a value the size of epoch
  milliseconds as a timestamp, a date key of a custom format other than ISO as text, and a `DATE`
  key of the default format as a timestamp at midnight UTC). A key of a `DATE` column that
  is not a whole UTC day, the column holding a time of day, keeps the reading it had before
  `0.25.0`: a timestamp at UTC under the default format (`2024-01-31T10:30Z`), its text in the
  column's format under a format other than ISO (`1706697000` in an `epoch_second` column). On
  Elasticsearch 6, a key that formats a date column as stored
  (`DATE_FORMAT(created_at, …)`, `DATETIME_FORMAT(created_at, …)`) is refused: truncate the column
  first, `DATE_FORMAT(DATE_TRUNC(created_at, DAY), '%Y-%m')` or
  `DATETIME_FORMAT(DATE_TRUNC(created_at, SECOND), …)`.
- `HAVING` filters groups based on aggregate conditions.
- Translated to Elasticsearch aggregations.
- An aggregate referenced only in `HAVING` or `ORDER BY` needs no alias and no `SELECT` item: it is
  computed for the filter or the sort and kept out of the result columns. Distinct aggregates over
  the same column stay distinct (`HAVING COUNT(age) >= 1 AND MAX(age) > 45`), and the aggregate may
  wrap a transform (`HAVING MAX(YEAR(birthdate)) > 1990`, `ORDER BY MAX(ABS(age)) DESC`).
- Arithmetic over aggregates is computed per group (`MAX(price) - MIN(price) AS price_range`); the
  operands are computed as hidden aggregations of the group.
- With **no `GROUP BY`**, the whole table is one group and the statement answers **one row**,
  calculations included (since `0.24.0`): `SELECT MAX(price) - MIN(price) AS price_range FROM t`,
  `COUNT(*) * 2`, `MAX(created) + 1` (a `DATE`), `DATEDIFF(MAX(created), MIN(created))`. A
  calculation is evaluated as it is per group, with the same rules — a `GREATEST` / `LEAST` over an
  aggregate that can be NULL (`GREATEST(MAX(created), MAX(updated))`) is refused, as per group.
  Every `SELECT` item must then be an aggregate, a calculation over aggregates or a constant. A
  column beside a plain aggregate (`SELECT id, SUM(n) FROM t`, `SELECT id FROM t ORDER BY COUNT(*)`)
  is refused with a `400` naming both (*since `0.26.0`*; it used to answer a NULL, or the whole table's
  value on every row): add a `GROUP BY`, or write the aggregate as a window (`SUM(n) OVER ()`) to
  repeat the whole table's value on every row.
- Over **no matching document**, with no `GROUP BY`: a `MAX`, a `MIN` or an `AVG` is NULL, and so
  is a calculation that reads one; `COUNT(*)` is `0` (`COUNT(*) * 2` is `0`, and
  `HAVING COUNT(*) = 0` keeps the one row). A calculation over `COUNT(column)`,
  `COUNT(DISTINCT column)` or `SUM(column)` is evaluated too — `COUNT(n) * 2` is `0`, and `SUM`
  over no value is zero, `0` over an integer column and `0.0` over a `REAL` or a `DOUBLE` one, so
  `SUM(n) + 1` is `1` over an integer `n` (*since `0.25.0`*: `0.0` over every column) — on
  Elasticsearch 7.17 and later. Elasticsearch 6.8 cannot evaluate it (it refuses the `keep_values`
  gap policy), so such a calculation is NULL there.
- `HAVING` may reference a `SELECT` aggregate by its alias (`COUNT(*) AS cnt ... HAVING cnt > 1`),
  including the alias of an arithmetic expression over aggregates (`... AS price_range ... HAVING
  price_range > 10`); `BETWEEN`, `IN` and `NOT` apply to aggregates as to columns.
- Rejected with an explicit error: arithmetic over aggregates written inline in `HAVING`
  (`HAVING MAX(price) - MIN(price) > 10` — alias it in `SELECT` and reference the alias), an
  aggregate function inside `WHERE` (use `HAVING`, and this covers a wrapped one such as
  `WHERE ABS(COUNT(*)) > 1`), an alias that names one aggregate in `SELECT` and a different one
  in `HAVING` / `ORDER BY`, and a full-text `MATCH ... AGAINST` in `HAVING` over an aggregate
  (`HAVING MATCH (MAX(title)) AGAINST ('x')`, or over its `SELECT` alias) or over a column that is
  neither an aggregate nor a `GROUP BY` key (`GROUP BY city HAVING MATCH (title) AGAINST ('x')`)
  — put the `MATCH` in `WHERE`.
- A **function of an aggregate** in `HAVING` is applied to the group, or the statement is rejected
  by name — it is never ignored. `COALESCE`, `GREATEST`, `LEAST` and `SIGN` over an aggregate filter
  the groups (`HAVING COALESCE(COUNT(*), 0) > 30`, `HAVING GREATEST(MAX(price), 0) > 100`), on
  either side of the comparison and under `NOT`; `BETWEEN` and `IN` support them in the tested
  POSITION (`GREATEST(COUNT(*), 0) BETWEEN 1 AND 5`) but not as a BOUND
  (`COUNT(*) BETWEEN 1 AND ABS(MAX(price))` is refused). Everything the engine cannot evaluate as a
  group filter is refused with the reason:
  - a rendering that can be NULL — `HAVING NULLIF(COUNT(*), 0) > 1`;
  - a rendering that needs a local variable — `HAVING ROUND(SUM(price), 2) > 10`;
  - a rendering that boxes a number — `HAVING ABS(COUNT(*)) > 1` and the rest of the numeric
    function family (`FLOOR`, `CEIL`, `SQRT`, `EXP`, `LOG`, `POWER`). This is a deliberate
    over-approximation: the boxing conversion compiles in *some* positions of a group-filter script
    and not others, so the engine refuses it in all of them rather than guess. The same functions
    work normally in `WHERE`, in the `SELECT` list and in `ORDER BY`;
  - `CASE ... END` in `HAVING`, which needs a document and a group filter has none;
  - a function applied to a `SELECT` aggregate **alias** — `COUNT(*) AS c ... HAVING NULLIF(c, 0) > 1`;
  - an aggregate computed outside a nested grouping — `... JOIN UNNEST(t.emails) AS e GROUP BY
    e.name HAVING COALESCE(MAX(amount), 0) > 1`, where no level of the aggregation can read the
    metric.

  In every refused case the remedy is the same: **compare the aggregate itself** —
  `HAVING SUM(price) > 10` rather than `HAVING ROUND(SUM(price), 2) > 10` — and apply the function
  to the result outside the query. Aliasing the expression in `SELECT` does NOT help: a function of
  an aggregate is not a valid `SELECT` item under a `GROUP BY` either
  (`SELECT ABS(COUNT(*)) AS a ... GROUP BY city` is rejected as a non-aggregated field). That
  differs from arithmetic over aggregates, which IS a valid `SELECT` item
  (`MAX(price) - MIN(price) AS price_range`) and is the reason the rule above tells you to alias
  THAT one.

#### Comparing a DATE aggregate

A date aggregate compares with a date literal as a date column does: `HAVING MAX(created) >
'2019-01-01'` keeps the groups whose latest `created` falls after that day, and
`HAVING MIN(created) < '2020-01-01'` those whose earliest falls before it (*since `0.24.0`*:
Elasticsearch failed the whole search, the comparison reading the date as text against a number).

### Conditions on the GROUP BY key

A `HAVING` condition over the grouping key filters GROUPS, and it is applied by the `terms` filter —
so it is correct for a multi-valued field, where one document belongs to several groups. Since **0.24.0**, a
condition the `terms` filter cannot apply as written is refused (see the combinations below); before
it, several of them returned a plausible-looking but wrong set of groups, without an error.

```sql
SELECT city, COUNT(*) AS cnt FROM dql_users GROUP BY city HAVING city = 'Paris';
SELECT city, COUNT(*) AS cnt FROM dql_users GROUP BY city HAVING city LIKE 'P%';
SELECT city, COUNT(*) AS cnt FROM dql_users GROUP BY city HAVING city <> 'Lyon';
SELECT city, COUNT(*) AS cnt FROM dql_users GROUP BY city HAVING city IN ('Paris', 'Lyon');
SELECT city, COUNT(*) AS cnt FROM dql_users GROUP BY city HAVING city NOT IN ('Pau', 'Pise');
```

- Supported: a direct comparison of the key — `=`, `<>`, `IN`, `LIKE` / `RLIKE` — whether the key
  is a column or a function of columns written as in `GROUP BY`
  (`GROUP BY UPPER(city) HAVING UPPER(city) = 'PARIS'`, `GROUP BY LENGTH(code) HAVING LENGTH(code)
  IN (2, 3)`). Elasticsearch compares a function key with the condition as the text of its value,
  so such a condition is applied where that text is known, from the index mapping:
  - a function that returns a **number**, over whole-number, `double`, text, date or boolean
    columns, matches the number however it is written, quoted or not: the condition is sent in
    every text a number of that value prints (`5` as `"5"` and `"5.0"`), so `GROUP BY SQRT(n)
    HAVING SQRT(n) = 2`, `GROUP BY LENGTH(code) HAVING LENGTH(code) = 2.0` and `GROUP BY MONTH(d)
    HAVING MONTH(d) IN (1.0, 3.0)` are answered (*since `0.24.0`*);
  - a function that returns **text** computed from text columns alone (`UPPER`, `LOWER`,
    `SUBSTRING`, `CONCAT`, `TRIM` of text columns) matches the text written.

  Otherwise it is refused by name — a function over a `REAL` (`float`) column or a cast to `REAL`
  (`ABS(r) = 0.1`, `r * 10 = 1`), whose script computes in double where SQL computes in single
  precision; a function that returns text from a date or a number (`CONCAT(created, '')`); a key
  that returns a date (below); or any such condition where no mapping of the source can be read (an
  index that did not exist when it was last queried, a client that reads no mapping).
  On a `keyword`, `integer`, `long`, `double` or `boolean` key, `=`, `<>`, `IN` and `NOT IN` keep or
  remove **exactly** the values written, on every supported release: a `.`, `*`, `(`, `\` or `'` in a
  value is an ordinary character, and a numeric or boolean key is compared as a number or a boolean.
- The key may be written **with or without its table qualifier, on either side** — the spelling BI
  tools generate: `GROUP BY c.city HAVING c.city = 'Paris'`, `GROUP BY c.city HAVING city = 'Paris'`
  and `GROUP BY city HAVING c.city = 'Paris'` filter exactly the groups `GROUP BY city HAVING
  city = 'Paris'` does. An unqualified name is the main table's column, as everywhere else in a
  statement. In a JOIN, a column the `GROUP BY` does not group for that table (`GROUP BY a.city
  HAVING b.city = 'x'`) is refused as neither a GROUP BY key nor an aggregate. A table's own name is
  not a qualifier once the table is aliased (`FROM customers c … HAVING customers.city = 'x'` is
  refused). A key whose function renders its own argument (`CAST`, `TRY_CAST`, `SAFE_CAST`,
  `ISNULL`, `ISNOTNULL`) is matched by its spelling: write it the same way in `GROUP BY`
  and `HAVING` (`GROUP BY CAST(c.city AS VARCHAR) HAVING CAST(c.city AS VARCHAR) = 'x'`); a mixed
  spelling is refused, except in a JOIN, a derived table or a CTE, whose `HAVING` the relational
  engine evaluates.
- **An integer key compared with a number that has a fractional part** is answered as SQL answers
  it: no integer equals that number. `HAVING year = 2025.5` and `HAVING year IN (2024.5, 2025.5)`
  keep no group, `HAVING year <> 2025.5` and `HAVING year NOT IN (2025.5)` keep every group but the
  `NULL` one, and a list holding whole numbers too keeps them alone (`HAVING year IN
  (2024.5, 2025)` keeps `2025`) — whether the key is named by its column, its SELECT alias or its
  GROUP BY position. Sent as it is, Elasticsearch would round the number down and keep the group
  `2025`. A comparison the key filter cannot express (`HAVING year < 2025.5`) is refused as for any
  key, and so is a fractional comparison on a key grouped from an `UNNEST`, whose condition sits in
  a nested relation. The rule reads the index mapping: that of the index, or, over an index
  pattern or several indices, the mapping of every index they match, merged into the wider type
  (`integer` in one index and `long` in another is a `BIGINT`, `float` and `double` a `DOUBLE`, a
  whole-number type and `float` a `REAL`). It cannot apply where no mapping is known — a pattern
  that matches no index, or a key the matched indices map with types a `UNION ALL` gives no common
  type (a `long` in one, a `date` in another; a `long` beside a `keyword` is a `VARCHAR` since
  `0.25.0`). There, Elasticsearch rounds the number down and answers without an error (on
  Elasticsearch 6.8, a comparison with a single value used to fail instead). A user who may not
  read the mapping is typed from `_field_caps` (*since `0.25.0`*), so the rule applies to it too.
- ⚠️ **A `float` key compared with a value no `float` holds exactly is refused**
  (`GROUP BY r HAVING r = 0.1`, `r` mapped `float`, or `half_float` since `0.25.0`): Elasticsearch
  prints the key as the float
  widened to a double (`0.10000000149011612`) and reads the value as the double `0.1`, so no group
  would match, where SQL casts `0.1` to the key's `FLOAT` and keeps the group. The refusal names
  the widened value; filter in `WHERE` instead, where Elasticsearch reads the value as a float, or
  compare with a value a float holds exactly (`0.5`, `0.25`), which is answered.
- ⚠️ **Elasticsearch 6 only:** a pattern (`LIKE` / `RLIKE`) in one list and **two or more** values
  in the other (`city LIKE 'P%' AND city NOT IN ('Pau', 'Pise')`) is refused, because that release
  applies the kept and removed terms together only when both are patterns or both are values. Write
  the value list as one `RLIKE` pattern, escaping any regular-expression metacharacter a value
  carries — `city LIKE 'P%' AND city NOT RLIKE 'Pau|Pise'` — which is answered on every release.
  Elasticsearch 7.11 and later apply both as written. See
  [Known limitations](known_limitations.md#a-pattern-and-several-values-on-one-group-by-key--elasticsearch-6-refuses-it).
- ⚠️ **Which COMBINATIONS are supported follows from how Elasticsearch applies them.** The `terms`
  filter carries one list of kept values and one list of removed values, and each is a UNION:

  | combination | supported | why |
  |---|---|---|
  | `city = 'Paris' OR city = 'Lyon'` | ✅ | the kept list is a union, i.e. a disjunction |
  | `city <> 'Paris' AND city <> 'Lyon'` | ✅ | not-in-A and not-in-B is not-in-(A ∪ B) |
  | `city = 'Paris' AND city <> 'Lyon'` | ✅ | one kept list and one removed list, applied together |
  | `city LIKE 'P%' AND city NOT LIKE 'L%'` | ✅ | one pattern in each of the two lists |
  | `city <> 'Paris' OR city <> 'Lyon'` | ❌ refused | a union of removals is a conjunction, so this would be executed as one |
  | `city = 'Paris' AND city = 'Lyon'` | ❌ refused | a union of kept values is a disjunction, so this would be executed as one |
  | `city = 'Paris' OR city <> 'Lyon'` | ❌ refused | the two lists are applied together, i.e. ANDed |
  | `city = 'Paris' OR city LIKE 'L%'` | ❌ refused | ⚠️ a pattern REPLACES the list — see below |
  | `city LIKE 'P%' OR city LIKE 'L%'` | ❌ refused | one list holds one pattern, so the second is lost |

  ⚠️ **Being a union is necessary but not sufficient.** Each of the two lists holds either a set of
  values or ONE pattern (`LIKE` / `RLIKE`), and a pattern replaces the set — so a pattern meeting
  anything else in the SAME list loses a side, even where the combination itself is a disjunction.
  `HAVING city = 'Paris' OR city LIKE 'L%'` used to return only the `L…` groups. Use a single
  `RLIKE` covering both alternatives, or split the query.

  The refused rows previously returned a plausible-looking but WRONG set of groups. Otherwise:
  split the query, or restate the condition as an `OR` of equalities or an `AND` of inequalities.

  On a `keyword`, integer or `double` key, and on a function key of the kinds above, a combination
  is decided on the two lists Elasticsearch actually receives (*since `0.24.0`*): it is answered
  when they keep exactly the groups SQL keeps, whatever its shape, and refused by name otherwise.
  So `HAVING city = 'Lyon' OR city LIKE 'L%'` is answered — the pattern already covers the value —
  while `city = 'Paris' OR city LIKE 'L%'` stays refused. On an integer or `double` key, values are
  compared as numbers there: `HAVING n = 5 AND (n <> 7 OR NOT n = 5.0)` is refused, because the lists
  would keep and remove the same group. An `RLIKE` beside another condition on the key is refused
  (see [Known limitations](known_limitations.md#group-by-the-null-group-and-keys-over-unnest)).
- **`HAVING city IS NOT NULL` removes the `NULL` group only**, on any key (*since `0.24.0`*; it was
  refused), and so do `ISNOTNULL(city)` and `NOT ISNULL(city)` written after an operator (until
  `0.26.0` a `GROUP BY` level formed no `NULL` group, so it removed none). Beside an aggregate
  condition it removes the `NULL` group and keeps the aggregate condition
  (`HAVING city IS NOT NULL AND COUNT(*) > 1`). Beside a value of the same
  key it is decided like any combination below: `city IS NOT NULL AND city = 'Paris'` keeps
  `Paris`, while `city IS NOT NULL OR city = 'Paris'` is refused — it keeps every group but the
  `NULL` one, so remove the `OR`. `HAVING city IS NULL` is refused: filter in `WHERE`
  (`WHERE city IS NULL GROUP BY city`).
- ⚠️ **A FUNCTION of the key is refused when the `GROUP BY` key is the column itself**
  (`GROUP BY city HAVING UPPER(city) = 'PARIS'`, `GROUP BY status HAVING LENGTH(status) = 1`). The
  terms filter can only express a direct comparison, and the alternatives are unsound: filtering documents instead would keep or drop a multi-valued document
  WHOLE, and would change the counts of surviving groups whenever the key is itself a function of
  the column (`GROUP BY DAY(d) HAVING YEAR(d) = 2025`). Compare the key itself, or filter in
  `WHERE`.
- ⚠️ **A condition on a date grouping key is refused** when the key is computed:
  - a `DATE_TRUNC` key
    (`GROUP BY DATE_TRUNC(created, MONTH) HAVING DATE_TRUNC(created, MONTH) = '2024-01-01'`):
    Elasticsearch groups it with a date histogram, and a date histogram has no key filter;
  - any other key whose function returns a date, a time or a timestamp (`LAST_DAY`, `DATE_ADD`,
    `DATETIME_ADD`, `TIMESTAMPADD`, `TO_DATE`, `CAST(… AS DATE)`, `COALESCE` over a date column):
    Elasticsearch computes such a key with a script and compares the condition with the text of its
    value, which a date literal does not match.

  Restrict the rows in `WHERE` instead, with the same condition:
  `WHERE LAST_DAY(created) = '2024-01-31' GROUP BY LAST_DAY(created)`, or for a `DATE_TRUNC` key
  `WHERE created >= '2024-01-01' AND created < '2024-02-01' GROUP BY DATE_TRUNC(created, MONTH)`.
  A bare date or timestamp column key **is** filtered: `GROUP BY created HAVING created =
  '2024-01-03'`.
- A predicate naming a column that is **neither** the `GROUP BY` key **nor** an aggregate is refused
  (`HAVING UPPER(name) = 'X'` when the grouping is by `city`) — with or without a `GROUP BY`.
- ⚠️ An `OR` whose branches need **different stages** is refused, because Elasticsearch applies
  the stages one inside the other, which is a conjunction:
  - different MECHANISMS — a group filter (`bucket_selector`), a key filter (`terms`) and a nested
    filter: `HAVING COUNT(*) > 1 OR city = 'Paris'`;
  - different GROUPING KEYS — the two `terms` aggregations are NESTED, so
    `GROUP BY country, city HAVING country = 'FR' OR city = 'Paris'` would return only the groups
    matching BOTH. An `OR` on ONE key, within one mechanism, is supported subject to the table
    above; the corresponding `AND` is always fine, because the nesting IS the conjunction.
    The same holds for two functions of one column (`GROUP BY YEAR(created), MONTH(created) HAVING
    YEAR(created) = 2024 OR MONTH(created) = 1`): refused, while the `AND` of the two is accepted.

  A `MATCH (city) AGAINST ('…')` on the key is a key filter like `RLIKE` and follows the same
  rules: it can be combined with an aggregate by `AND`, not by `OR`; a `MATCH` over two grouping
  keys (`GROUP BY country, city HAVING MATCH (country, city) AGAINST ('x')`) is an `OR` across them
  and is refused; and a `MATCH` on a column that is not a `GROUP BY` key is refused, as stated
  above.
- An `AND` across mechanisms is fine — each stage applies its own half.
- A group whose compared metric has no value (for instance `MAX(age)` over a group whose documents
  all lack `age`) never passes a `HAVING` comparison, in either direction: the generated filter
  script null-checks every metric before comparing it. For such a group `IS NULL` is true and
  `IS NOT NULL` is false (written `ISNULL(MAX(age))` and `ISNOTNULL(MAX(age))` in `HAVING`).

> 🔴 **Changed in 0.24.0 — an empty group's aggregate is NULL in `HAVING`.** Before 0.24.0, `<>`, a
> negated comparison (`NOT MAX(age) = 30`, `NOT BETWEEN`, `NOT IN`), `IS [NOT] NULL` and `COALESCE`
> over the `MIN`, `MAX`, `AVG` or a percentile of a group with no value could keep or drop the wrong groups:
> the group filter was handed Elasticsearch's placeholder for an aggregate over no value (`NaN`),
> not NULL.

#### Keys from `JOIN UNNEST`

- An aggregate over the array is answered **per group**, including an aggregate of the grouping
  field itself: `MIN(items.quantity)` grouped by `items.quantity` returns each group's own value
  (since **0.24.0**; it answered NULL on every group before).
- When the index mapping is known, an `UNNEST` key listed **before** a root key is grouped exactly
  as the root-first spelling: `GROUP BY items.quantity, o.customer_id` and
  `GROUP BY o.customer_id, items.quantity` return the same groups and the same aggregates of the
  array (since **0.24.0**).
- ⚠️ An aggregate of a **root** field (`COUNT(*)`, `COUNT(o.id)`) beside an `UNNEST` key is not
  answered per group yet. Aggregate a field of the array instead (`COUNT(items.quantity)`).
- ⚠️ With two `UNNEST`s in one statement, an aggregate counts the entries of its own array only:
  the other array does not multiply its rows.

```sql
SELECT items.quantity, MIN(items.quantity) AS lowest, SUM(items.price) AS total
FROM dql_orders o JOIN UNNEST(o.items) AS items
GROUP BY items.quantity;

SELECT items.quantity, o.customer_id, COUNT(items.quantity) AS cnt, SUM(items.price) AS total
FROM dql_orders o JOIN UNNEST(o.items) AS items
GROUP BY items.quantity, o.customer_id;
```

#### GROUP BY without an aggregate

`GROUP BY` with no aggregate in the `SELECT` list returns **one row per group** — the SQL-standard
spelling of `DISTINCT`:

```sql
SELECT profile.city AS city
FROM dql_users
GROUP BY profile.city;
```

- Positions are supported: `GROUP BY 1` and `ORDER BY 1` name the first `SELECT` item. A position
  that names nothing (`0`, a negative, or one past the end of the `SELECT` list) is a parse error
  naming the position. A column genuinely named with digits is unaffected, and a column named `1`
  is addressed as `` GROUP BY `1` ``.
- `SELECT` aliases are supported: `SELECT country AS pays ... GROUP BY pays` groups by `country`,
  and `ORDER BY pays` / `HAVING pays <> 'x'` address that group by the same name.
- A constant is legal beside a `GROUP BY` and carries its value on every row
  (`SELECT category, 2 AS flag FROM t GROUP BY category`) — it does not vary within a group, so it
  needs no grouping.
- Grouping **by** a constant is also legal and means exactly one group
  (`SELECT 2 AS flag ... GROUP BY flag`, or the equivalent position `... GROUP BY 1`). It needs a
  `SELECT` alias, because the alias is the only name that group can be given.
- `LIMIT` on a `GROUP BY` bounds the number of **groups** — it is pushed down as the
  Elasticsearch `terms` size. On a multi-column `GROUP BY` it still answers at most `LIMIT`
  groups: each level is sent with that size, and the rows are cut to the `LIMIT` once they are put
  together (`GROUP BY a, b LIMIT 2` answers two rows, not two per value of `a`).
- The `LIMIT` counts the groups the `HAVING` keeps, and the groups of the `ORDER BY` as written
  (*since `0.26.0`*: a key beside an aggregate, a second aggregate and the aggregate order of a
  `DATE_TRUNC` key were not followed, so other groups could come first, and a `HAVING` could answer
  fewer groups than the `LIMIT`, or none).
  Elasticsearch applies a `HAVING` after it has cut a level to its size, and orders a group whose
  aggregate has no value as if it had an extreme one. When its answer shows that one of the first
  groups may be missing, it is asked again: for as many groups, those with no value after the
  others, or, under a `HAVING`, for more of them (1,000 at first, then as many as the part it keeps
  suggests), and for every group only when that is not enough. A `HAVING` that keeps the first groups
  of the `ORDER BY` (`HAVING COUNT(*) >= 100 ORDER BY COUNT(*) DESC`) needs one request, whatever the
  number of groups, and so does `ORDER BY MIN(bonus) NULLS FIRST` over an index of one shard (over several, every group
  is asked). Past 65,536 groups Elasticsearch
  does not answer them all: see [what is answered there, and what is refused](known_limitations.md#group-by-the-null-group-and-keys-over-unnest).
- `LIMIT 0` on a `GROUP BY` answers no row, without a search.
- On a multi-column `GROUP BY`, `ORDER BY` sorts the **whole result**, over a key other than the
  first or over an aggregate too — named by its alias (`ORDER BY c`) or by its expression
  (`ORDER BY COUNT(*)`, `ORDER BY MAX(amount)`), returned by the `SELECT` or not:
  `GROUP BY city, created_at ORDER BY created_at DESC` orders every group by its date, across the
  cities. When the levels cannot give that order themselves, the rows are sorted once they are put
  together, then cut to the `LIMIT`; an aggregate the `SELECT` does not return is read for the sort
  only. A `NULL` aggregate comes last, ascending and descending, unless the `ORDER BY` says
  `NULLS FIRST`. The levels above the first sort key's own level are asked for all their groups;
  that level and the ones below it keep the `LIMIT` (`GROUP BY city, created_at ORDER BY
  created_at DESC LIMIT 10` asks every city, and 10 dates in each).
- `LIMIT n OFFSET m` on a `GROUP BY` skips the first m groups, then answers n, in the order the
  statement asks for: a level is sent with n + m buckets, and the groups are skipped once the rows
  are put together. It is refused beside a window function other than a ranking, and over a
  `GROUP BY` key of an `UNNEST` element, where the groups cannot be skipped in that order.
- With no `LIMIT`, every level is sized at Elasticsearch's `search.max_buckets` ceiling (65,536).
  ⚠️ In engine `0.26.0`, a grouping wider than that on one key is **cut, without an error**: see
  [what to do](known_limitations.md#group-by-the-null-group-and-keys-over-unnest).

---

## Parent-Level Aggregations on Nested Arrays

The SQL Gateway supports computing aggregations **over nested arrays** (e.g., `ARRAY<STRUCT>`) while keeping one row per parent document (the original nested array is preserved).

This pattern:

- reads the nested array (`JOIN UNNEST`)
- computes aggregations per parent document (`PARTITION BY parent_id`)
- **returns one row per parent**
- **preserves the original nested array**
- **adds the aggregated value as a top-level field**

**Example**

```sql
SELECT
  o.id,
  o.items,
  SUM(items.price * items.quantity) OVER (PARTITION BY o.id) AS total_price
FROM dql_orders o
JOIN UNNEST(o.items) AS items
WHERE items.quantity >= 1
ORDER BY o.id ASC;
```

**Result**

```json
[
  {
    "id": 1,
    "items": [
      {"product": "A", "quantity": 2, "price": 10.0},
      {"product": "B", "quantity": 1, "price": 20.0}
    ],
    "total_price": 40.0
  },
  {
    "id": 2,
    "items": [
      {"product": "C", "quantity": 3, "price": 5.0}
    ],
    "total_price": 15.0
  }
]
```

### Notes

- This is **not** a standard SQL window function (which would return one row per item).
- This is **not** an Elasticsearch nested aggregation (which would not return the items).
- This is a **hybrid parent-level aggregation**, unique to the SQL Gateway.

---

## Window Functions

Window functions operate over a logical window of rows defined by `OVER (...)`: the whole result with
`OVER ()`, a partition with `OVER (PARTITION BY ...)`, and, for the value and ranking functions, an order
with `ORDER BY`.

Supported window functions include:

- `SUM(expr) OVER ()` / `SUM(expr) OVER (PARTITION BY ...)`
- `AVG(expr) OVER ()` / `AVG(expr) OVER (PARTITION BY ...)`
- `MIN(expr)` / `MAX(expr)`, `OVER ()` or `OVER (PARTITION BY ...)`
- `COUNT(expr)`, including `COUNT(*)` and `COUNT(DISTINCT expr)`, `OVER ()` or `OVER (PARTITION BY ...)`
- `STDDEV(expr)` and its `_SAMP` / `_POP` variants, `OVER ()` or `OVER (PARTITION BY ...)`
- `VARIANCE(expr)` and its `_SAMP` / `_POP` variants, `OVER ()` or `OVER (PARTITION BY ...)`
- `FIRST_VALUE(expr) OVER (...)`
- `LAST_VALUE(expr) OVER (...)`
- `ARRAY_AGG(expr) OVER (...)`
- `ROW_NUMBER() OVER ([PARTITION BY ...] ORDER BY ...)`
- `RANK() OVER ([PARTITION BY ...] ORDER BY ...)`
- `DENSE_RANK() OVER ([PARTITION BY ...] ORDER BY ...)`
- `PERCENTILE_CONT(p) OVER (PARTITION BY ... ORDER BY column)` and `PERCENTILE_DISC(p) OVER (PARTITION BY ... ORDER BY column)`

`PERCENTILE_CONT` / `PERCENTILE_DISC` accept four equivalent spellings — the `OVER (... ORDER BY column)`
form above, `WITHIN GROUP (ORDER BY column)`, the two combined, and the `(column, p)` shorthand. All four
**normalize to the same canonical rendering**, `PERCENTILE_CONT(p) WITHIN GROUP (ORDER BY column) [OVER
(PARTITION BY ...)]`, so a statement round-tripped through the engine comes back in that form rather than
the one you typed. See [Percentiles](#percentiles--percentile_cont--percentile_disc) below for the spellings themselves, and [Aggregate Functions](functions_aggregate.md#function-percentile_cont--percentile_disc) for the full reference.

A metric aggregate window (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`, the `STDDEV` / `VARIANCE` families and
the percentiles) answers **one value per partition**, the whole result's under `OVER ()`, repeated on
every row of it (*since `0.26.0`*: `OVER ()` is a window; it used to be read as a plain aggregate). Its
`OVER` takes `PARTITION BY` only:

- an `ORDER BY`, a frame (`ROWS` / `RANGE` / `GROUPS`) or a `LIMIT` inside it is refused with a `400` —
  no running total is computed (they used to be ignored silently). An `ORDER BY` that cannot change the
  value is accepted and ignored: a key reading only the `PARTITION BY` columns, or the aggregate's own
  column first, descending for `MAX` and ascending for `MIN`, without `NULLS FIRST`
  (`MAX(x) OVER (PARTITION BY g ORDER BY x DESC)`).
  A percentile's `OVER` `ORDER BY` names its value column and stays; only a frame or a `LIMIT` is refused;
- `PERCENTILE_CONT(p) OVER (ORDER BY column)` with no `PARTITION BY` is the `WITHIN GROUP` spelling — an
  aggregate, not a window. Beside a column, write `PERCENTILE_CONT(p) WITHIN GROUP (ORDER BY column) OVER ()`.

`FIRST_VALUE`, `LAST_VALUE`, `ARRAY_AGG` and the ranking functions keep their `ORDER BY` (and
`ARRAY_AGG` its `LIMIT`).

`PARTITION BY` takes columns, and functions of a column that the `SELECT` list returns
(`SELECT UPPER(k) AS u, COUNT(*) OVER (PARTITION BY UPPER(k)) AS c`; *since `0.26.0`*: before, the
function and its window read NULL): without that item Elasticsearch
refuses the statement with a `400`. `PARTITION BY DATE_TRUNC(d, MONTH)`
needs no such item and joins each row to the month its date is in, at UTC (*since `0.26.0`*: only a row dated
exactly at the start of its month was answered). The rows with no value of the column are one partition,
the `NULL` one, as in SQL (*since `0.26.0`*; before, their windows read NULL). Some partitions still read NULL, and
some keys are refused: see [Known limitations](known_limitations.md#windows-partitions-that-read-null).

In the statement's own `ORDER BY`, a window over the whole result (`ORDER BY COUNT(*) OVER ()`, or the
alias or position of a selected one) is the same on every row and is ignored. Any other window varies
by row (a partitioned aggregate or `FIRST_VALUE`, `LAST_VALUE`, `ARRAY_AGG`, a ranking) and cannot be
a sort key: written in `ORDER BY` (`ORDER BY SUM(n) OVER (PARTITION BY g)`), or named by the position
of a selected one (`ORDER BY 2`), it is refused with a `400` before any request; sorting on the alias
of a selected one is refused by Elasticsearch, also with a `400`. Beside a `GROUP BY`, a ranking of the
groups is a sort key (see [ranking windows](#row_number--rank--dense_rank-ranking-windows)).

Where the order of the rows cannot be seen, such a key (the window itself or its position) is ignored
instead, as long as there is no `LIMIT`: in the `SELECT` of `INSERT INTO … AS SELECT` and of
`CREATE TABLE … AS SELECT` (the rows are written as documents), and in the body of a derived table,
a CTE or a `WHERE` subquery (the statement around it reads its rows in no order). The rows written or
read are the ones the body answers without that key. With a `LIMIT`, the order decides which rows
are kept, and the statement is refused with a `400`.

#### Basic window example

```sql
SELECT
  product,
  customer,
  amount,
  SUM(amount) OVER (PARTITION BY product) AS sum_per_product,
  COUNT(_id) OVER (PARTITION BY product) AS cnt_per_product
FROM dql_sales
ORDER BY product, ts;
```

Since **0.24.0**, a statement without `LIMIT` whose window values cannot be computed — for instance
because shards of the window aggregation fail — answers an error,
`Window function computation failed: …`. Before 0.24.0 it answered its rows without their window
values (see [`failOnWindowError`](../client/scroll.md#scrollconfig)).

#### ROW_NUMBER / RANK / DENSE_RANK (ranking windows)

`ORDER BY` is REQUIRED inside `OVER` for ranking functions (ANSI). `PARTITION BY`
is optional — when absent, the entire result set is treated as one partition.

Beside a `GROUP BY` they rank the **groups**
(`SELECT city, COUNT(*) AS c, RANK() OVER (ORDER BY COUNT(*) DESC) AS r FROM t GROUP BY city`), by
the `GROUP BY` keys and by aggregates, returned by the `SELECT` or not (*since `0.26.0`*: the rank was
NULL on every row). Another key, and a rank inside an expression (`RANK() OVER (…) + 1`), are refused
with a `400`. A rank counts every group,
whatever the `LIMIT`, and the statement's `ORDER BY` may name it. With a `LIMIT`, only the first groups
are read when they carry their ranks: no `PARTITION BY`, and an `ORDER BY` that starts with the rank
(ascending) or with the keys of the `OVER` (`ORDER BY r LIMIT 10`), or none; and, over several `GROUP BY`
keys, when the `OVER` and the `ORDER BY` order the last one, by itself or by an aggregate. Any other
ranking reads every group. A `HAVING` filters the groups before they are ranked, so it cannot read the rank: filter
on it in the `WHERE` of an enclosing `SELECT`.

```sql
SELECT name, salary,
  ROW_NUMBER() OVER (PARTITION BY department ORDER BY salary DESC) AS rn,
  RANK()       OVER (PARTITION BY department ORDER BY salary DESC) AS r,
  DENSE_RANK() OVER (PARTITION BY department ORDER BY salary DESC) AS dr
FROM emp;
```

Tie semantics:

- `ROW_NUMBER` — sequential within partition; no ties recognized (1, 2, 3, 4, …)
- `RANK` — ties share rank, next rank skips (1, 2, 2, 4, …)
- `DENSE_RANK` — ties share rank, next rank does NOT skip (1, 2, 2, 3, …)

##### Top-N per group (push-down via `LIMIT` inside `OVER`)

Inline `LIMIT N` inside the OVER clause to limit the number of rows ranked per
partition. The engine pushes `N` down to the underlying Elasticsearch
`top_hits.size` parameter so only the top-N rows per partition are
materialised:

```sql
SELECT name, salary,
  RANK() OVER (PARTITION BY department ORDER BY salary DESC LIMIT 3) AS r
FROM emp;
```

Without an explicit `LIMIT`, `top_hits.size` defaults to 100 — the
Elasticsearch `index.max_inner_result_window` default. For larger partitions
either supply `LIMIT N` inline or raise the index setting.

#### FIRST_VALUE / LAST_VALUE / ARRAY_AGG

```sql
SELECT
  product,
  customer,
  amount,
  SUM(amount) OVER (PARTITION BY product) AS sum_per_product,
  COUNT(_id) OVER (PARTITION BY product) AS cnt_per_product,
  FIRST_VALUE(amount) OVER (PARTITION BY product ORDER BY ts ASC) AS first_amount,
  LAST_VALUE(amount) OVER (PARTITION BY product ORDER BY ts ASC) AS last_amount,
  ARRAY_AGG(amount) OVER (PARTITION BY product ORDER BY ts ASC LIMIT 10) AS amounts_array
FROM dql_sales
ORDER BY product, ts;
```

Notes:

- `PARTITION BY` defines the grouping key.
- `ORDER BY` inside `OVER` defines the window ordering.
- `LIMIT n` inside the `OVER` clause of `ARRAY_AGG` answers the first n values, in the window's
  `ORDER BY`; n runs from 1 to the source's `index.max_inner_result_window` (100 by default), and
  a value outside that range is refused before the statement runs. Without it, `ARRAY_AGG` answers
  every value of its partition, or fails when the partition holds more values than Elasticsearch
  returns (see [ARRAY_AGG](functions_aggregate.md#function-array_agg)). The statement's own `LIMIT`
  limits the rows, never the list.
- `ARRAY_AGG(x)` is typed `ARRAY<x's type>` (*since `0.25.0`*; it was typed as `x`): `DESCRIBE`,
  the result schema and a `CREATE TABLE … AS SELECT` column (`_meta` `ARRAY<KEYWORD>`, mapped
  `keyword`) all read the list. Beside a scalar column in a set operation it is refused.
- These functions take no frame clause (`ROWS BETWEEN ...` is a syntax error here) and read the whole
  partition: `LAST_VALUE` answers the partition's last value on every row, where SQL's default frame
  stops at the current row.

---

## Functions

The SQL Gateway provides a rich set of SQL functions covering:

- numeric and trigonometric operations
- string manipulation
- date and time extraction, arithmetic, formatting and parsing
- geospatial functions
- conditional expressions
- type conversion

All functions operate on Elasticsearch documents and are evaluated by the SQL engine.

---

#### Numeric & Trigonometric

##### **Arithmetic:**

| Function      | Description          |
|---------------|----------------------|
| `ABS(x)`      | Absolute value       |
| `CEIL(x)` / `CEILING(x)` | Round up  |
| `FLOOR(x)`    | Round down           |
| `ROUND(x, n)` | Round to n decimals  |
| `SQRT(x)`     | Square root          |
| `POW(x, y)` / `POWER(x, y)` | Power  |
| `EXP(x)`      | Exponential          |
| `LOG(x)`      | Natural logarithm    |
| `LOG10(x)`    | Base-10 logarithm    |
| `SIGN(x)`     | Sign of x (−1, 0, 1) |

*Since `0.25.0`*, `ROUND`, `POW`, `SQRT`, `EXP`, `LOG` and `LOG10` take DuckDB's result types:
`ROUND(x, n)` has the type of `x` (an integer column gives its integer type, a `REAL` a `REAL`, a
`DOUBLE` a `DOUBLE`; to a negative `n` a `TINYINT`, `SMALLINT` or `INT` gives a `BIGINT`, which its
rounded value always fits, where DuckDB keeps the operand's type), and `POW`, `SQRT`, `EXP`, `LOG`
and `LOG10` are a `DOUBLE` whatever their operand (they were `NUMERIC`, which a
`CREATE TABLE … AS SELECT` could not map). `ROUND` to tens, hundreds, … is exact for every whole
number: `ROUND(423789293, -5)` is `423800000`. See
[Mathematical functions](functions_math.md).


##### **Trigonometric:**

| Function      | Description                      |
|---------------|----------------------------------|
| `SIN(x)`      | Sine                             |
| `COS(x)`      | Cosine                           |
| `TAN(x)`      | Tangent                          |
| `ASIN(x)`     | Arc-sine                         |
| `ACOS(x)`     | Arc-cosine                       |
| `ATAN(x)`     | Arc-tangent                      |
| `ATAN2(y, x)` | Arc-tangent of y/x with quadrant |
| `PI`          | π constant (no parentheses)      |
| `RADIANS(x)`  | Degrees → radians                |
| `DEGREES(x)`  | Radians → degrees                |

**Example**

```sql
SELECT id,
       ABS(age) AS abs_age,
       SQRT(age) AS sqrt_age,
       POW(age, 2) AS pow_age,
       LOG(age) AS log_age,
       SIN(age) AS sin_age,
       ATAN2(age, 10) AS atan2_val
FROM dql_users;
```

---

#### String

##### **Manipulation:**


| Function                     | Description                   |
|------------------------------|-------------------------------|
| `CONCAT(a, b, ...)`          | Concatenate strings           |
| `SUBSTRING(str, start, len)` | Extract substring             |
| `LOWER(str)` / `LCASE(str)`  | Lowercase                     |
| `UPPER(str)` / `UCASE(str)`  | Uppercase                     |
| `TRIM(str)`                  | Trim both sides               |
| `LTRIM(str)`                 | Trim left                     |
| `RTRIM(str)`                 | Trim right                    |
| `LENGTH(str)` / `LEN(str)`   | String length                 |
| `REPLACE(str, from, to)`     | Replace substring             |
| `LEFT(str, n)`               | Left n chars                  |
| `RIGHT(str, n)`              | Right n chars                 |
| `REVERSE(str)`               | Reverse string                |
| `POSITION(substr IN str)`    | 1-based position of substring |

##### **Pattern matching:**

| Function                     | Description                                         |
|------------------------------|-----------------------------------------------------|
| `str RLIKE 'pattern'`        | True if the whole value matches, in a `WHERE`       |
| `MATCH(str) AGAINST (query)` | Full-text match, in a `WHERE`                       |

**Example:**

```sql
SELECT id,
       CONCAT(name.raw, '_suffix') AS name_concat,
       SUBSTRING(name.raw, 1, 2) AS name_sub,
       LOWER(name.raw) AS name_lower,
       LTRIM(name.raw) AS name_ltrim,
       POSITION('o' IN name.raw) AS pos_o
FROM dql_users
ORDER BY id ASC;
```

---

#### Date & Time

##### **Current :**

| Function                                  | Description                 |
|-------------------------------------------|-----------------------------|
| `CURRENT_DATE` / `CURDATE()`              | Current date (UTC)          |
| `TODAY()`                                 | Alias for CURRENT_DATE      |
| `CURRENT_TIMESTAMP`                       | Current timestamp (UTC)     |
| `NOW()`                                   | Alias for CURRENT_TIMESTAMP |
| `CURRENT_TIME` / `CURTIME()`              | Current time (UTC)          |

##### **Extraction:**

| Function          | Description  |
|-------------------|--------------|
| `YEAR(date)`      | Year         |
| `MONTH(date)`     | Month        |
| `DAY(date)`       | Day of month |
| `WEEKDAY(date)`   | Day of week  |
| `YEARDAY(date)`   | Day of year  |
| `HOUR(ts)`        | Hour         |
| `MINUTE(ts)`      | Minute       |
| `SECOND(ts)`      | Second       |
| `MILLISECOND(ts)` | Millisecond  |
| `MICROSECOND(ts)` | Microsecond  |
| `NANOSECOND(ts)`  | Nanosecond   |

##### **EXTRACT:**

```sql
EXTRACT(unit FROM date_or_timestamp)
```

Supported units include: `YEAR`, `MONTH`, `DAY`, `HOUR`, `MINUTE`, `SECOND`, etc.

**Example:**

```sql
SELECT id,
       EXTRACT(YEAR FROM birthdate) AS year_b,
       EXTRACT(MONTH FROM birthdate) AS month_b
FROM dql_users;
```

A date part compared with a quoted number reads it as DuckDB casts it to the date part's `BIGINT`:
the whole number it rounds to, half away from zero (*since `0.25.0`*: a fraction was refused):
`YEAR(d) = '2024'` and `YEAR(d) = '2024.4'` both compare with `2024`, `YEAR(d) = '2024.5'` with
`2025`. A text that spells no number is refused (*"'BIGINT' is not compatible with 'VARCHAR'"*).

##### **Arithmetic:**

| Function                            | Description                                                                                   |
|-------------------------------------|-----------------------------------------------------------------------------------------------|
| `DATE_ADD(date, INTERVAL n unit)`   | Add interval                                                                                  |
| `DATE_SUB(date, INTERVAL n unit)`   | Subtract interval                                                                             |
| `DATETIME_ADD(ts, INTERVAL n unit)` | Add interval to timestamp                                                                     |
| `DATETIME_SUB(ts, INTERVAL n unit)` | Subtract interval from timestamp                                                              |
| `TIMESTAMPADD(unit, n, ts)`         | Add `n` units, ODBC unit-first order; `n` may be negative, `SQL_TSI_*` unit names accepted    |
| `DATE_DIFF(date1, date2, unit)`     | `date1 - date2` in units: the calendar boundaries crossed (UTC, weeks start on Monday)        |
| `TIMESTAMPDIFF(unit, date1, date2)` | `date2 - date1` in units: the whole units elapsed, as MySQL counts them                       |
| `DATE_TRUNC(date, unit)`            | Truncate to unit                                                                              |

*Since `0.25.0`*: `DATE_DIFF`, `DATEDIFF` and `TIMESTAMPDIFF` are a `BIGINT` in every spelling, as
DuckDB's `date_diff` (they were `NUMERIC`: a `GROUP BY` key read `3.0`, and `SUM` was a `DOUBLE`);
`DATE_TRUNC` is a `TIMESTAMP` over every operand that is a date, at every unit, as DuckDB's
`date_trunc` (over `CURRENT_DATE`, `NOW()`, a cast to `DATE`, `DATE_PARSE` or `LAST_DAY` it was a
`DATE` or a temporal of unknown kind). An ingest processor (`SCRIPT AS`) and a materialized view
keep the script and the type they had. See
[Date and time functions](functions_date_time.md).

##### **Formatting & parsing:**

| Function                       | Description                 |
|--------------------------------|-----------------------------|
| `DATE_FORMAT(ts, pattern)`     | Format date as string       |
| `DATE_PARSE(str, pattern)`     | Parse string into date      |
| `DATETIME_FORMAT(ts, pattern)` | Format timestamp as string  |
| `DATETIME_PARSE(str, pattern)` | Parse string into timestamp |

**Supported MySQL-style Date/Time Patterns**

##### **Special functions:**

| Function               | Description                   |
|------------------------|-------------------------------|
| `LAST_DAY(date)`       | Last day of month             |
| `EPOCHDAY(date)`       | Days since epoch (1970-01-01) |
| `OFFSET_SECONDS(date)` | Epoch seconds                 |

**Example:**

```sql
SELECT id,
       YEAR(CURRENT_DATE) AS current_year,
       MONTH(CURRENT_DATE) AS current_month,
       DAY(CURRENT_DATE) AS current_day,
       YEAR(birthdate) AS year_b,
       DATE_DIFF(CURRENT_DATE, birthdate, YEAR) AS diff_years,
       DATE_TRUNC(birthdate, MONTH) AS trunc_month,
       DATETIME_FORMAT(birthdate, '%Y-%m-%d') AS birth_str
FROM dql_users;
```

---

#### Geospatial

##### **POINT:**

```sql
POINT(latitude, longitude)
```

Latitude comes first and longitude second — **not** the GeoJSON order. Latitude runs from -90 to 90,
longitude from -180 to 180, in the WGS84 (EPSG:4326) reference system. `POINT` has no standalone
form: it is only accepted as an argument to `ST_DISTANCE`. Each coordinate must be written with a
decimal point — `POINT(1.0, 2.0)` is accepted, `POINT(1, 2)` is not. Supported distance units: `km`,
`m`, `cm`, `mm`, `mi`, `yd`, `ft`, `in`, `nmi`.

##### **ST_DISTANCE:**

```sql
ST_DISTANCE(location, POINT(48.8566, 2.3522))
```

Example:

```sql
CREATE TABLE IF NOT EXISTS dql_geo (
  id INT NOT NULL,
  location GEO_POINT,
  PRIMARY KEY (id)
);

SELECT id,
       ST_DISTANCE(location, POINT(48.8566, 2.3522)) AS dist_paris
FROM dql_geo;
```

---

#### Conditional

##### CASE WHEN

```sql
CASE
  WHEN condition THEN value
  [WHEN condition2 THEN value2]
  [ELSE default]
END
```

##### COALESCE

```sql
COALESCE(a, b, c)
```

Returns the first non-null value.

##### NULLIF

```sql
NULLIF(a, b)
```

Returns NULL if `a = b`, otherwise `a`.

*Since `0.25.0`*, a query compares a text with a number or a boolean as DuckDB casts it (see
[Comparing values of different types](operators.md#comparing-values-of-different-types)):
`NULLIF(status, 0)` over a `KEYWORD` reads `status` as a `BIGINT`, and a `status` that spells no
number fails the query. A computed column keeps refusing a text against a number.

##### ISNULL / ISNOTNULL

```sql
ISNULL(expr)
ISNOTNULL(expr)
```

`ISNULL` is TRUE when `expr` is NULL, `ISNOTNULL` when it is not.

##### GREATEST / LEAST

```sql
GREATEST(e1, e2, ...)
LEAST(e1, e2, ...)
```

`GREATEST` returns the largest non-null value among the given expressions; `LEAST`
returns the smallest. The arguments are all numeric, or all dates and timestamps (a `DATE`
compares as the start of its day, UTC; the result is a `DATE` over dates and a `TIMESTAMP` when
they mix); *since `0.25.0`*, a quoted argument counts as the type of the arguments beside it
(`GREATEST(n, '1.5')`, `GREATEST(d, '2024-01-15')`), and a `BOOLEAN` beside whole numbers counts as
`1` / `0` (below). Over numbers the result is the common type of all the arguments on every row (a
quoted argument counting as the number it is read as): the
widest whole type when every argument is a whole number, a `DOUBLE` as soon as one is fractional.
NULL arguments are ignored (ANSI semantics); the result is NULL only
when every argument is NULL. Both are emitted as Painless ternary chains — over whole numbers the
winner is chosen by a comparison, over fractional numbers by `Math.max` / `Math.min`, over dates
over the epoch milliseconds each one denotes. They are
conditional functions, not aggregates — `GREATEST(...) OVER (...)` is not supported. Over
aggregates that are never NULL (`COUNT`, `SUM`) they are computed per group; over an aggregate that
can be NULL (`MAX`, `MIN`, `AVG`, ...) they are answered in a `HAVING` and refused in a `SELECT`,
where Elasticsearch would skip a group with no value and answer NULL for it.

```sql
SELECT GREATEST(price_us, price_eu, price_uk) AS max_price FROM products;
SELECT LEAST(base_price, promo_price)          AS best_price FROM orders;
```

**Quoted arguments and booleans** (*since `0.25.0`*). In `COALESCE`, `GREATEST`, `LEAST` and the
results of a `CASE`, a quoted argument is read as the type of the arguments beside it, as DuckDB
reads it: beside a number it is the number it spells (beside a whole type, the whole number it
rounds to, half away from zero), beside a `DATE` or a `TIMESTAMP` the date or the timestamp it
names, beside a `BOOLEAN` the boolean it spells. `GREATEST(n, '1.5')` over an `INT` column answers
`2`, an `INT` (it was refused); `COALESCE(n, '3')` answers `3`, an `INT`, where it answered the text
`'3'`; `COALESCE(d, '2024-01-15')` is a `DATE` (it was text). A quoted argument that does not spell
a value of that type leaves the expression as it was: `COALESCE(n, 'abc')` answers text and
`GREATEST(n, 'abc')` is refused. A `BOOLEAN` beside whole numbers answers `1` or `0`, their type:
`COALESCE(b, 1)`, `GREATEST(b, 1)` and `LEAST(b, 1)`. Every reader of the type follows —
`DESCRIBE`, JDBC and Arrow metadata, a `CREATE TABLE … AS SELECT` mapping, `ORDER BY`, a
`GROUP BY` key, a comparison or a cast of the result. A computed column renders a conditional as
before, apart from the shapes [The type of a conditional](functions_conditional.md#the-type-of-a-conditional)
lists, whose pipeline `ALTER TABLE` re-creates.

**Example:**

```sql
SELECT id,
       CASE
         WHEN age >= 50 THEN 'senior'
         WHEN age >= 30 THEN 'adult'
         ELSE 'young'
       END AS age_group,
       COALESCE(name, 'unknown') AS safe_name
FROM dql_users;
```

---

#### Type Conversion

##### CAST

```sql
CAST(value AS TYPE)
```

##### TRY_CAST

Returns NULL instead of failing on invalid conversion, except to `DATE`, `TIME` or `TIMESTAMP`, where a
text that does not convert fails the query.

```sql
TRY_CAST('123' AS INT)
```

##### SAFE_CAST

Alias for TRY_CAST.

##### PostgreSQL-style operator

```sql
value::TYPE
```

**Example:**

```sql
SELECT id,
       age::BIGINT AS age_bigint,
       CAST(age AS DOUBLE) AS age_double,
       TRY_CAST('123' AS INT) AS try_cast_ok,
       SAFE_CAST('abc' AS INT) AS safe_cast_null
FROM dql_users;
```

---

## Scroll & Pagination

For large result sets, the Gateway uses Elasticsearch scroll or search-after mechanisms depending on backend capabilities ([Scroll Search](../client/scroll.md)).

Notes:

- `LIMIT` and `OFFSET` are applied by the SQL engine after retrieving documents from Elasticsearch
- Deep pagination may require scroll
- `search_after` (Elasticsearch 6, and 7 before 7.12) needs no `ORDER BY`: without one the rows are
  paged in `_id` order, and with one `_id` is the tie-breaker. Since `0.24.0`, on Elasticsearch 6,
  a statement without `LIMIT` over a pattern that includes an index created without any mapping is
  read in full, even when that index is empty: the `_id` order no longer fails that index's shards
  (see [The `_id` order](../client/scroll.md#search_after))
- Without `ORDER BY`, result ordering is not guaranteed

### When some shards fail

Elasticsearch answers a search on which **some** shards fail with HTTP 200 and the rows of the
shards that succeeded. Since `0.24.0` such a search **answers an error instead**, never the partial
rows — a one-shot search, a `UNION ALL` branch, and every scroll, `search_after` or point-in-time
page alike:

- the message reads `n of m shards failed: <type>: <reason> (caused by <type>: <reason>)`, and a
  search on which every shard fails ends with the failed shard's own reason
  (`… all shards failed; runtime error: For input string: "x"`);
- the status is `400` when every failure is the query's own — a script error, a query that does not
  apply to a mapping — and is otherwise not set; such a page fails at once and is not retried;
- there is no setting that returns the partial rows.

Three shapes that would otherwise fail over an index pattern or a list are answered instead: a sort
over a column some of the indices do not map sorts their documents as `NULL`; a nested, `UNNEST`,
`CHILD(…)` or `PARENT(…)` condition matches none of the documents of an index that does not map its
path or relation, when another index of the pattern does; and a distance filter over a geo column
some indices do not map matches none of theirs. An un-`LIMIT`ed query with a window function whose
window computation fails answers an error too, instead of rows without their window values.

---

## Version Compatibility

| Feature                        | ES6 | ES7 | ES8 | ES9 |
|--------------------------------|-----|-----|-----|-----|
| Basic SELECT                   | ✔   | ✔   | ✔   | ✔   |
| Nested fields                  | ✔   | ✔   | ✔   | ✔   |
| Set operators                  | ✔   | ✔   | ✔   | ✔   |
| Derived tables                 | ✔   | ✔   | ✔   | ✔   |
| `WHERE` subqueries             | ✔   | ✔   | ✔   | ✔   |
| Correlated subqueries          | ✔   | ✔   | ✔   | ✔   |
| CTEs (non-recursive)           | ✔   | ✔   | ✔   | ✔   |
| Cross-index JOINs              | ✔   | ✔   | ✔   | ✔   |
| JOIN UNNEST                    | ✔   | ✔   | ✔   | ✔   |
| Aggregations                   | ✔   | ✔   | ✔   | ✔   |
| Parent-level nested array aggs | ✔   | ✔   | ✔   | ✔   |
| Window functions               | ✔   | ✔   | ✔   | ✔   |
| Geospatial functions           | ✔   | ✔   | ✔   | ✔   |
| Date/time functions            | ✔   | ✔   | ✔   | ✔   |
| String / math functions        | ✔   | ✔   | ✔   | ✔   |

A ✔ here means the Elasticsearch major does not stand in the way — every row was executed against
that version. It is not a statement about the venue: derived tables, CTEs, correlated subqueries and
the set operators other than `UNION ALL` need the relational engine wherever they run, on every one
of these versions alike. See
[Known Limitations & Roadmap](known_limitations.md#which-forms-need-the-relational-engine).

On Elasticsearch 6.8, two forms still fail: a `GROUP BY` key that formats a bare date column
(`GROUP BY DATE_FORMAT(created_at, '%Y-%m')`) is refused by name, so truncate the column first; and a
boolean literal cast to a number (`CAST(TRUE AS INT)`) fails to compile in Elasticsearch. The same
formats in a `SELECT` or a `WHERE`, and a date column compared with another, run on 6.8. See
[Known Limitations & Roadmap](known_limitations.md).

---

## Limitations

For the full picture of what works in this release, what is refused and why, and BI-tool notes, see [Known Limitations & Roadmap](known_limitations.md).

Even though the DQL engine is powerful, some SQL features are not (yet) supported:

- Cross-index JOINs (`INNER` / `LEFT` / `RIGHT` / `FULL OUTER`) are supported across indices and clusters — see [Cross-Index JOIN](joins.md). `JOIN UNNEST` on `ARRAY<STRUCT>` is the single-index nested form, handled natively inside one index.
- **Since engine `0.24.0`**, subqueries in `WHERE` (`IN` / `NOT IN` / `EXISTS` / `NOT EXISTS` / scalar / quantified) and derived tables in `FROM` / `JOIN` are supported, correlated or not — see [Subqueries and derived tables](#subqueries-and-derived-tables) for the reference and [Known Limitations & Roadmap](known_limitations.md#subqueries-and-derived-tables) for the venue requirements. Set operators — `UNION ALL`, `UNION` / `UNION DISTINCT`, `INTERSECT` / `INTERSECT ALL`, `EXCEPT` / `EXCEPT ALL` — are supported too; see [Set operators](#set-operators). Still not supported: a subquery in the `SELECT` list, a subquery in `HAVING`, `LATERAL`, and a set operation used as a subquery body.
- **Since engine `0.24.0`**, non-recursive CTEs (`WITH name AS (SELECT …)`) are supported at the top of a `SELECT`, each one able to reference the CTEs declared before it — see [Common table expressions](#common-table-expressions). Still not supported: `WITH RECURSIVE`, CTE column lists (`WITH a (x, y) AS …`), a CTE body that names the CTE itself, and a `WITH` clause anywhere other than the top of a `SELECT` (not in a subquery body, CTAS, `INSERT … SELECT` or a materialized view).
- No `GROUPING SETS`, `CUBE`, `ROLLUP`
- No `DISTINCT ON`
- No running total and no explicit window frame (`SUM(n) OVER (ORDER BY id)`, `ROWS BETWEEN ...`): both are refused, see [Window Functions](#window-functions)

These constraints keep the translation to Elasticsearch efficient and predictable.

---

## SHOW TABLES

```sql
SHOW TABLES [LIKE 'pattern'];
```

Returns a list of all tables with summary information (name, type, primary key, partitioning).

May be filtered using `LIKE` with SQL wildcard `%`.

**Example:*

```sql
CREATE TABLE IF NOT EXISTS show_users (
  id INT NOT NULL,
  name VARCHAR FIELDS(
    raw KEYWORD
  ) OPTIONS (fielddata = true),
  age INT DEFAULT 0,
  PRIMARY KEY (id)
);

SHOW TABLES LIKE 'show_%';
```

| name       | type    | pk | partitioned |
|------------|---------|----|-------------|
| show_users | TABLE   | id |             |
📊 1 row(s) (7ms)

---

## SHOW TABLE

Returns:

- schema summary
- primary key
- partitioning
- settings
- mappings
- ddl

```sql
CREATE TABLE IF NOT EXISTS users (
  id INT NOT NULL COMMENT 'user identifier',
  name VARCHAR FIELDS(raw Keyword COMMENT 'sortable') DEFAULT 'anonymous' OPTIONS (analyzer = 'french', search_analyzer = 'french'),
  birthdate DATE,
  age INT SCRIPT AS (TIMESTAMPDIFF(YEAR, birthdate, CURRENT_DATE)),
  ingested_at TIMESTAMP DEFAULT _ingest.timestamp,
  profile STRUCT FIELDS(
    bio VARCHAR,
    followers INT,
    join_date DATE,
    seniority INT SCRIPT AS (DATEDIFF(CURRENT_DATE, profile.join_date, DAY))
  ) COMMENT 'user profile',
  PRIMARY KEY (id)
) PARTITION BY birthdate (MONTH), OPTIONS (mappings = (dynamic = false));

SHOW TABLE users;
```

📋 Table: users [TABLE]

| Field             | Type      | Null | Key | Default           | Comment         | Script                                          | Extra                                             |
|-------------------|-----------|------|-----|-------------------|-----------------|-------------------------------------------------|---------------------------------------------------|
| age               | INT       | yes  |     | NULL              |                 | TIMESTAMPDIFF(YEAR, birthdate, CURRENT_DATE)    | ()                                                |
| birthdate         | DATE      | yes  |     | NULL              |                 |                                                 | ()                                                |
| id                | INT       | no   | PRI | NULL              | user identifier |                                                 | ()                                                |
| ingested_at       | TIMESTAMP | yes  |     | _ingest.timestamp |                 |                                                 | ()                                                |
| name              | VARCHAR   | yes  |     | anonymous         |                 |                                                 | (analyzer = "french", search_analyzer = "french") |
| name.raw          | KEYWORD   | yes  |     | NULL              | sortable        |                                                 | ()                                                |
| profile           | STRUCT    | yes  |     | NULL              | user profile    |                                                 | ()                                                |
| profile.bio       | VARCHAR   | yes  |     | NULL              |                 |                                                 | ()                                                |
| profile.followers | INT       | yes  |     | NULL              |                 |                                                 | ()                                                |
| profile.join_date | DATE      | yes  |     | NULL              |                 |                                                 | ()                                                |
| profile.seniority | INT       | yes  |     | NULL              |                 | DATE_DIFF(CURRENT_DATE, profile.join_date, DAY) | ()                                                |

🔑 PRIMARY KEY id
📅 PARTITION BY birthdate (MONTH)

⚙️ Settings:
default_pipeline: 'users_ddl_default_pipeline'


🗺️ Mappings:
dynamic: false
_meta: (primary_key = ('id'), partition_by = (column = 'birthdate', granularity = 'M'), columns = (...), type = 'regular')


📝 DDL:
```sql
CREATE OR REPLACE TABLE users (
	age INT SCRIPT AS (TIMESTAMPDIFF(YEAR, birthdate, CURRENT_DATE)),
	birthdate DATE,
	id INT NOT NULL COMMENT 'user identifier',
	ingested_at TIMESTAMP DEFAULT _ingest.timestamp,
	name VARCHAR FIELDS (
		raw KEYWORD COMMENT 'sortable'
	) DEFAULT 'anonymous' OPTIONS (analyzer = "french", search_analyzer = "french"),
	profile STRUCT FIELDS (
		bio VARCHAR,
		followers INT,
		join_date DATE,
		seniority INT SCRIPT AS (DATE_DIFF(CURRENT_DATE, profile.join_date, DAY))
	) COMMENT 'user profile',
	PRIMARY KEY (id)
)
PARTITION BY birthdate (MONTH),
OPTIONS (
	mappings = (dynamic = false, _meta = (primary_key = ["id"], partition_by = (column = "birthdate", granularity = "M"), columns = (...), type = "regular")),
	settings = (default_pipeline = "users_ddl_default_pipeline")
)
```

---

## SHOW CREATE TABLE

Returns the full, normalized DDL statement used to create the table, including all fields, types, options, comments, and scripts.

```sql
SHOW CREATE TABLE users;
```

```sql
CREATE OR REPLACE TABLE users (
	age INT SCRIPT AS (TIMESTAMPDIFF(YEAR, birthdate, CURRENT_DATE)),
	birthdate DATE,
	id INT NOT NULL COMMENT 'user identifier',
	ingested_at TIMESTAMP DEFAULT _ingest.timestamp,
	name VARCHAR FIELDS (
		raw KEYWORD COMMENT 'sortable'
	) DEFAULT 'anonymous' OPTIONS (analyzer = "french", search_analyzer = "french"),
	profile STRUCT FIELDS (
		bio VARCHAR,
		followers INT,
		join_date DATE,
		seniority INT SCRIPT AS (DATE_DIFF(CURRENT_DATE, profile.join_date, DAY))
	) COMMENT 'user profile',
	PRIMARY KEY (id)
)
PARTITION BY birthdate (MONTH),
OPTIONS (
	mappings = (dynamic = false, _meta = (primary_key = ["id"], partition_by = (column = "birthdate", granularity = "M"), columns = (...), type = "regular")),
	settings = (default_pipeline = "users_ddl_default_pipeline")
)
```

`columns = (...)` is shortened here: the statement holds each column's definition there. The printed
statement is accepted by the parser. It is a `CREATE OR REPLACE`: run on the same cluster, it empties the
table. For a table without `PARTITION BY`, its `settings` also hold what
Elasticsearch generates for an index (`uuid`, `creation_date`, `provided_name`, `version`): remove these
four before you run the statement, since Elasticsearch refuses to create an index with them.

## DESCRIBE TABLE

```sql
DESCRIBE TABLE users;
```

Returns the **normalized SQL schema**, including :

- fields
- types
- nulls
- keys
- defaults
- comments
- scripts
- STRUCT fields
- options

| Field             | Type      | Null | Key | Default           | Comment         | Script                                          | Extra                                             |
|-------------------|-----------|------|-----|-------------------|-----------------|-------------------------------------------------|---------------------------------------------------|
| age               | INT       | yes  |     | NULL              |                 | TIMESTAMPDIFF(YEAR, birthdate, CURRENT_DATE)    | ()                                                |
| birthdate         | DATE      | yes  |     | NULL              |                 |                                                 | ()                                                |
| id                | INT       | no   | PRI | NULL              | user identifier |                                                 | ()                                                |
| ingested_at       | TIMESTAMP | yes  |     | _ingest.timestamp |                 |                                                 | ()                                                |
| name              | VARCHAR   | yes  |     | anonymous         |                 |                                                 | (analyzer = "french", search_analyzer = "french") |
| name.raw          | KEYWORD   | yes  |     | NULL              | sortable        |                                                 | ()                                                |
| profile           | STRUCT    | yes  |     | NULL              | user profile    |                                                 | ()                                                |
| profile.bio       | VARCHAR   | yes  |     | NULL              |                 |                                                 | ()                                                |
| profile.followers | INT       | yes  |     | NULL              |                 |                                                 | ()                                                |
| profile.join_date | DATE      | yes  |     | NULL              |                 |                                                 | ()                                                |
| profile.seniority | INT       | yes  |     | NULL              |                 | DATE_DIFF(CURRENT_DATE, profile.join_date, DAY) | ()                                                |

---

## SHOW PIPELINES

```sql
SHOW PIPELINES;
```

**Description**

- Returns a list of all user-defined pipelines with summary information (name, number of processors)

**Example**

```sql
SHOW PIPELINES;
```

| name                                             | processors_count |
|--------------------------------------------------|------------------|
| users_alter4_ddl_default_pipeline                | 1                |
| user_pipeline                                    | 6                |
| metrics-apm.transaction@default-pipeline         | 3                |
| users_alter6_ddl_default_pipeline                | 1                |
| tmp_truncate_ddl_default_pipeline                | 1                |
| users_alter5_ddl_default_pipeline                | 3                |
| logs@default-pipeline                            | 2                |
| dql_users_ddl_default_pipeline                   | 1                |
| apm@pipeline                                     | 4                |
| logs-apm.error@default-pipeline                  | 3                |
| metrics-apm.service_transaction@default-pipeline | 3                |
| users_cr_ddl_default_pipeline                    | 1                |
| users_alter2_ddl_default_pipeline                | 1                |
| metrics-apm.internal@default-pipeline            | 6                |
| traces-apm.rum@default-pipeline                  | 3                |
| metrics-apm.app@default-pipeline                 | 3                |
| users_alter1_ddl_default_pipeline                | 2                |
| tmp_drop_ddl_default_pipeline                    | 1                |
| dql_sales_ddl_default_pipeline                   | 1                |
| ent-search-generic-ingestion                     | 6                |
| logs@json-message                                | 4                |
| users_alter3_ddl_default_pipeline                | 1                |
| dml_users_ddl_default_pipeline                   | 1                |
| traces-apm@default-pipeline                      | 3                |
| metrics-apm@pipeline                             | 3                |
| users_alter8_ddl_default_pipeline                | 5                |
| dml_chain_ddl_default_pipeline                   | 1                |
| users_ddl_default_pipeline                       | 6                |
| copy_into_test_ddl_default_pipeline              | 1                |
| accounts_src_ddl_default_pipeline                | 1                |
| users_alter7_ddl_default_pipeline                | 1                |
| dml_accounts_ddl_default_pipeline                | 1                |
| reindex-data-stream-pipeline                     | 1                |
| behavioral_analytics-events-final_pipeline       | 9                |
| logs@json-pipeline                               | 4                |
| logs-default-pipeline                            | 2                |
| dql_orders_ddl_default_pipeline                  | 1                |
| dml_logs_ddl_default_pipeline                    | 1                |
| search-default-ingestion                         | 6                |
| accounts_ddl_default_pipeline                    | 1                |
| dql_geo_ddl_default_pipeline                     | 1                |
| show_users_ddl_default_pipeline                  | 2                |
| logs-apm.app@default-pipeline                    | 3                |
| traces-apm@pipeline                              | 7                |
| desc_users_ddl_default_pipeline                  | 2                |
| metrics-apm.service_summary@default-pipeline     | 3                |
| metrics-apm.service_destination@default-pipeline | 3                |
📊 47 row(s) (10ms)

---

## SHOW PIPELINE

```sql
SHOW PIPELINE pipeline_name;
```

**Description**

- Returns a high‑level view of the pipeline processors

**Example**

```sql
SHOW PIPELINE user_pipeline;
```

🔄 Pipeline: user_pipeline

Processors: (6)
| processor_type  | description                                                                       | field             | ignore_failure | options                                                                                                                                                                                                                                                                                             |
|-----------------|-----------------------------------------------------------------------------------|-------------------|----------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| set             | DEFAULT 'anonymous'                                                               | name              | yes            | (value = "anonymous", if = "ctx.name == null")                                                                                                                                                                                                                                                      |
| script          | age INT SCRIPT AS (TIMESTAMPDIFF(YEAR, birthdate, CURRENT_DATE))                  | age               | yes            | (lang = "painless", source = "def param1 = ctx.birthdate; def param2 = ZonedDateTime.ofInstant(Instant.ofEpochMilli(ctx['_ingest']['timestamp']), ZoneId.of('Z')).toLocalDate(); ctx.age = (param1 == null) ? null : Long.valueOf(ChronoUnit.YEARS.between(param1, param2))")                       |
| set             | DEFAULT _ingest.timestamp                                                         | ingested_at       | yes            | (value = "_ingest.timestamp", if = "ctx.ingested_at == null")                                                                                                                                                                                                                                       |
| script          | profile.seniority INT SCRIPT AS (DATE_DIFF(CURRENT_DATE, profile.join_date, DAY)) | profile.seniority | yes            | (lang = "painless", source = "def param1 = ctx.profile?.join_date; def param2 = ZonedDateTime.ofInstant(Instant.ofEpochMilli(ctx['_ingest']['timestamp']), ZoneId.of('Z')).toLocalDate(); ctx.profile.seniority = (param1 == null) ? null : Long.valueOf(ChronoUnit.DAYS.between(param1, param2))") |
| date_index_name | PARTITION BY birthdate (MONTH)                                                    | birthdate         | yes            | (date_rounding = "M", date_formats = ["yyyy-MM"], index_name_prefix = "users-")                                                                                                                                                                                                                     |
| set             | PRIMARY KEY (id)                                                                  | _id               | no             | (value = "{{id}}", ignore_empty_value = false)                                                                                                                                                                                                                                                      |

📝 DDL:
```sql
CREATE OR REPLACE PIPELINE user_pipeline WITH PROCESSORS (
	SET(
		description = "DEFAULT 'anonymous'", 
		field = "name", 
		ignore_failure = true, 
		value = "anonymous", 
		if = "ctx.name == null"
	), 
	SCRIPT(
		description = "age INT SCRIPT AS (TIMESTAMPDIFF(YEAR, birthdate, CURRENT_DATE))", 
		lang = "painless", 
		source = "...", 
		ignore_failure = true
	), 
	SET(
		description = "DEFAULT _ingest.timestamp", 
		field = "ingested_at", 
		ignore_failure = true, 
		value = "_ingest.timestamp", 
		if = "ctx.ingested_at == null"
	), 
	SCRIPT(
		description = "profile.seniority INT SCRIPT AS (DATE_DIFF(CURRENT_DATE, profile.join_date, DAY))", 
		lang = "painless", 
		source = "...", 
		ignore_failure = true
	), 
	DATE_INDEX_NAME(
		description = "PARTITION BY birthdate (MONTH)", 
		field = "birthdate", 
		date_rounding = "M", 
		date_formats = ["yyyy-MM"], 
		index_name_prefix = "users-", 
		ignore_failure = true
	), 
	SET(
		description = "PRIMARY KEY (id)", 
		field = "_id", 
		value = "{{id}}", 
		ignore_failure = false, 
		ignore_empty_value = false
	)
)
```

---

## SHOW CREATE PIPELINE

```sql
SHOW CREATE PIPELINE pipeline_name;
```

**Description**

- Returns the full, normalized DDL statement used to create the pipeline, including all processors, options, and flags.
- The statement is printed on one line. It is laid out below, and its scripts are shortened to `source = "..."`.

**Example**

```sql
SHOW CREATE PIPELINE user_pipeline;
```

```sql
CREATE OR REPLACE PIPELINE user_pipeline WITH PROCESSORS (
	SET(
		description = "DEFAULT 'anonymous'", 
		field = "name", 
		ignore_failure = true, 
		value = "anonymous", 
		if = "ctx.name == null"
	), 
	SCRIPT(
		description = "age INT SCRIPT AS (TIMESTAMPDIFF(YEAR, birthdate, CURRENT_DATE))", 
		lang = "painless", 
		source = "...", 
		ignore_failure = true
	), 
	SET(
		description = "DEFAULT _ingest.timestamp", 
		field = "ingested_at", 
		ignore_failure = true, 
		value = "_ingest.timestamp", 
		if = "ctx.ingested_at == null"
	), 
	SCRIPT(
		description = "profile.seniority INT SCRIPT AS (DATE_DIFF(CURRENT_DATE, profile.join_date, DAY))", 
		lang = "painless", 
		source = "...", 
		ignore_failure = true
	), 
	DATE_INDEX_NAME(
		description = "PARTITION BY birthdate (MONTH)", 
		field = "birthdate", 
		date_rounding = "M", 
		date_formats = ["yyyy-MM"], 
		index_name_prefix = "users-", 
		ignore_failure = true
	), 
	SET(
		description = "PRIMARY KEY (id)", 
		field = "_id", 
		value = "{{id}}", 
		ignore_failure = false, 
		ignore_empty_value = false
	)
)
```

---

## DESCRIBE PIPELINE

```sql
DESCRIBE PIPELINE pipeline_name;
```

**Description**

- Returns the full, normalized definition of the pipeline:
	- processors in execution order
	- full configuration of each processor (`SET`, `SCRIPT`, `REMOVE`, `RENAME`, `DATE_INDEX_NAME`, etc.)
	- flags such as `ignore_failure`, `if`, `description`

**Example**

```sql
DESCRIBE PIPELINE user_pipeline;
```

| processor_type  | description                                                                       | field             | ignore_failure | options                                                                                                                                                                                                                                                                                             |
|-----------------|-----------------------------------------------------------------------------------|-------------------|----------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| set             | DEFAULT 'anonymous'                                                               | name              | yes            | (value = "anonymous", if = "ctx.name == null")                                                                                                                                                                                                                                                      |
| script          | age INT SCRIPT AS (TIMESTAMPDIFF(YEAR, birthdate, CURRENT_DATE))                  | age               | yes            | (lang = "painless", source = "def param1 = ctx.birthdate; def param2 = ZonedDateTime.ofInstant(Instant.ofEpochMilli(ctx['_ingest']['timestamp']), ZoneId.of('Z')).toLocalDate(); ctx.age = (param1 == null) ? null : Long.valueOf(ChronoUnit.YEARS.between(param1, param2))")                       |
| set             | DEFAULT _ingest.timestamp                                                         | ingested_at       | yes            | (value = "_ingest.timestamp", if = "ctx.ingested_at == null")                                                                                                                                                                                                                                       |
| script          | profile.seniority INT SCRIPT AS (DATE_DIFF(CURRENT_DATE, profile.join_date, DAY)) | profile.seniority | yes            | (lang = "painless", source = "def param1 = ctx.profile?.join_date; def param2 = ZonedDateTime.ofInstant(Instant.ofEpochMilli(ctx['_ingest']['timestamp']), ZoneId.of('Z')).toLocalDate(); ctx.profile.seniority = (param1 == null) ? null : Long.valueOf(ChronoUnit.DAYS.between(param1, param2))") |
| date_index_name | PARTITION BY birthdate (MONTH)                                                    | birthdate         | yes            | (date_rounding = "M", date_formats = ["yyyy-MM"], index_name_prefix = "users-")                                                                                                                                                                                                                     |
| set             | PRIMARY KEY (id)                                                                  | _id               | no             | (value = "{{id}}", ignore_empty_value = false)                                                                                                                                                                                                                                                      |
📊 6 row(s) (1ms)

---

## SHOW WATCHERS

```sql
SHOW WATCHERS;
```

Returns a list of all watchers with summary information (name, activation state, last execution time, ...).

**Example:**

```sql
CREATE OR REPLACE WATCHER my_watcher_interval AS
 EVERY 5 SECONDS
 FROM my_index WITHIN 1 MINUTE
 ALWAYS DO
 log_action AS LOG "Watcher triggered with {{ctx.payload.hits.total}} hits" AT INFO FOREACH "ctx.payload.hits.hits" LIMIT 500
 END;

CREATE OR REPLACE WATCHER my_watcher_cron AS
 AT SCHEDULE '* * * * * ?'
 WITH INPUTS search_data AS FROM my_index WITHIN 1 MINUTE, http_data AS GET "https://jsonplaceholder.typicode.com/todos/1" HEADERS ("Accept" = "application/json") TIMEOUT (connection = "5s", read = "10s")
 WHEN SCRIPT 'ctx.payload.hits.total > params.threshold' USING LANG 'painless' WITH PARAMS (threshold = 10) RETURNS TRUE
 DO
 log_action AS LOG "Watcher triggered with {{ctx.payload.hits.total}} hits" AT INFO FOREACH "ctx.payload.hits.hits" LIMIT 500
 END;

SHOW WATCHERS;
```

| id                  | active | status  | status_emoji | severity | is_healthy | is_operational | last_checked | time_since_last_check_seconds | frequency_seconds | created_at               | execution_status | execution_status_emoji | execution_severity | overall_status | overall_status_emoji | overall_severity |
|---------------------|--------|---------|--------------|----------|------------|----------------|--------------|-------------------------------|-------------------|--------------------------|------------------|------------------------|--------------------|----------------|----------------------|------------------|
| my_watcher_interval | true   | Healthy | 🟢           | 0        | true       | true           | never        | -1                            | 5                 | 2026-02-11T12:11:02.542Z | NULL             | NULL                   | -1                 | Healthy        | 🟢                   | 0                |
| my_watcher_cron     | true   | Healthy | 🟢           | 0        | true       | true           | never        | -1                            | 1                 | 2026-02-11T12:11:02.816Z | NULL             | NULL                   | -1                 | Healthy        | 🟢                   | 0                |
📊 2 row(s) (9ms)

**Query watchers require Elasticsearch 7.11+.**

---

## SHOW WATCHER STATUS

```sql
SHOW WATCHER STATUS watcher_name;
```

Returns:
- Activation state (active/inactive)
- Last execution time
- Last condition met time
- Execution statistics

**Example:**

```sql
SHOW WATCHER STATUS auto_refresh_orders_with_customers_mv_enrich_policies;
```

| id                                                    | active | status  | status_emoji | severity | is_healthy | is_operational | last_checked             | time_since_last_check_seconds | frequency_seconds | created_at               | execution_status | execution_status_emoji | execution_severity | overall_status | overall_status_emoji | overall_severity |
|-------------------------------------------------------|--------|---------|--------------|----------|------------|----------------|--------------------------|-------------------------------|-------------------|--------------------------|------------------|------------------------|--------------------|----------------|----------------------|------------------|
| auto_refresh_orders_with_customers_mv_enrich_policies | true   | Healthy | 🟢           | 0        | true       | true           | 2026-02-11T10:28:20.581Z | 5                             | 8                 | 2026-02-11T10:28:12.174Z | Executed         | 🟢                     | 0                  | Healthy        | 🟢                   | 0                |
📊 1 row(s) (9ms)

---

## SHOW ENRICH POLICIES

```sql
SHOW ENRICH POLICIES;
```

Returns a list of all enrich policies with their configurations.

**Example:*

```sql
CREATE TABLE IF NOT EXISTS dql_users (
  id INT NOT NULL,
  name VARCHAR FIELDS(
    raw KEYWORD
  ) OPTIONS (fielddata = true),
  age INT,
  birthdate DATE,
  profile STRUCT FIELDS(
    city VARCHAR OPTIONS (fielddata = true),
    followers INT
  )
);

CREATE OR REPLACE ENRICH POLICY my_policy
FROM dql_users
ON id
ENRICH name, profile.city
WHERE age > 10;

SHOW ENRICH POLICIES;

```

| name      | type  | indices   | match_field | enrich_fields     | query                                             |
|-----------|-------|-----------|-------------|-------------------|---------------------------------------------------|
| my_policy | match | dql_users | id          | name,profile.city | {"bool":{"filter":[{"range":{"age":{"gt":10}}}]}} |
📊 1 row(s) (4ms)


---

## SHOW ENRICH POLICY

```sql
SHOW ENRICH POLICY policy_name;
```

Returns policy details, including:
- Name
- Type
- Indices
- Match field
- Enrich fields
- Query criteria (if any)

**Example:**

```sql
SHOW ENRICH POLICY my_policy;
```

| name      | type  | indices   | match_field | enrich_fields     | query                                             |
|-----------|-------|-----------|-------------|-------------------|---------------------------------------------------|
| my_policy | match | dql_users | id          | name,profile.city | {"bool":{"filter":[{"range":{"age":{"gt":10}}}]}} |
📊 1 row(s) (4ms)

---

## SHOW CLUSTER NAME

```sql
SHOW CLUSTER NAME;
```

Returns the name of the Elasticsearch cluster. The cluster name is cached after the first call.

**Example:**

```sql
SHOW CLUSTER NAME;
```

| name           |
|----------------|
| docker-cluster |
📊 1 row(s) (3ms)

---

## SHOW LICENSE

```sql
SHOW LICENSE;
```

Returns the current license type, quota values, expiration date, and grace status.

**Columns returned:**

| Column | Description |
|--------|-------------|
| `license_type` | Current license tier (Community, Pro, Enterprise). Shows "(trial)" suffix for trial licenses, "(degraded)" suffix if degraded from a higher tier. |
| `trial` | `true` if the license is a Pro trial, `false` otherwise |
| `platform` | Platform scope of the current license key (PRODUCTION, STAGING, DEVELOPMENT, INTEGRATION). Defaults to "PRODUCTION" when not platform-scoped. |
| `max_materialized_views` | Maximum number of materialized views allowed, or "unlimited" |
| `max_clusters` | Maximum number of federated clusters allowed, or "unlimited" |
| `max_result_rows` | Maximum rows returned per query, or "unlimited" |
| `max_joins` | Maximum number of JOIN operations allowed per query, or "unlimited" |
| `expires_at` | License expiration timestamp, or "never" for Community |
| `days_remaining` | Days until expiration, or -1 for Community (no expiry) |
| `status` | "Active", or grace period details if expired |

**Example:**

```sql
SHOW LICENSE;
```

| license_type | trial | platform | max_materialized_views | max_clusters | max_result_rows | max_joins | expires_at | days_remaining | status |
|---|---|---|---|---|---|---|---|---|---|
| Community | false | PRODUCTION | 1 | 1 | 10000 | 2 | never | -1 | Active |
📊 1 row(s) (1ms)

---

## REFRESH LICENSE

```sql
REFRESH LICENSE;
```

Forces an immediate license refresh from the backend (API key fetch). Returns the previous and new tier information.

**Columns returned:**

| Column | Description |
|--------|-------------|
| `previous_tier` | License tier before refresh |
| `new_tier` | License tier after refresh |
| `trial` | `true` if the new license is a Pro trial, `false` otherwise |
| `expires_at` | New expiration timestamp |
| `status` | "Refreshed" on success, "Failed" on error |
| `message` | Error details (empty on success) |

**Example (no API key configured):**

```sql
REFRESH LICENSE;
```

| previous_tier | new_tier | trial | expires_at | status | message |
|---|---|---|---|---|---|
| Community | Community | false | never | Failed | License refresh is not supported in Community mode |
📊 1 row(s) (1ms)

> **Note:** Requires API key configuration. Without an API key, returns an informational failure message.

---

[Back to index](README.md)
