# 📘 **DDL Statements — SQL Gateway for Elasticsearch**

---

## Introduction

The SQL Gateway provides a full Data Definition Language (DDL) layer on top of Elasticsearch.  
It allows defining tables, schemas, pipelines, mappings, settings, watchers, enrich policies using a relational syntax while generating the appropriate Elasticsearch structures:

- **indices** (for non-partitioned tables)
- **index templates** (for partitioned tables)
- **ingest pipelines** (default or user-defined)
- **mappings** and **settings**
- **metadata** (primary key, generated columns, comments, options)
- **watchers** (scheduled monitoring and alerting)
- **enrich policies** (data enrichment from lookup indices)

The DDL engine is:

- **version-aware** (ES6 → ES9)
- **client-agnostic** (Jest, RHLC, Java Client)
- **schema-driven**
- **round-trip safe** (SHOW CREATE returns normalized SQL)

---

## Table of Contents

- [Table Model](#table-model)
- [Column Types & Mapping](#column-types--mapping)
- [Constraints & Column Options](#constraints--column-options)
- [Partitioning](#partitioning)
- [CREATE TABLE](#create-table)
- [CREATE TABLE AS SELECT](#create-table-as-select)
- [ALTER TABLE](#alter-table)
- [DROP TABLE](#drop-table)
- [TRUNCATE TABLE](#truncate-table)
- [CREATE PIPELINE](#create-pipeline)
- [ALTER PIPELINE](#alter-pipeline)
- [DROP PIPELINE](#drop-pipeline)
- [WATCHERS](#watchers)
- [CREATE WATCHER](#create-watcher)
- [DROP WATCHER](#drop-watcher)
- [ENRICH POLICIES](#enrich-policies)
- [CREATE ENRICH POLICY](#create-enrich-policy)
- [EXECUTE ENRICH POLICY](#execute-enrich-policy)
- [DROP ENRICH POLICY](#drop-enrich-policy)
- [USING ENRICH POLICIES IN PIPELINES](#using-enrich-policies-in-pipelines)
- [Index Migration Workflow](#index-migration-workflow)
- [VERSION COMPATIBILITY](#version-compatibility)
- [QUICK REFERENCE](#quick-reference)

---

## Table Model

A SQL table corresponds to:

| SQL Definition                          | Elasticsearch Structure                            |
|-----------------------------------------|----------------------------------------------------|
| `CREATE TABLE` without `PARTITION BY`   | **Concrete index**                                 |
| `CREATE TABLE` with `PARTITION BY`      | **Index template** (legacy ES6 or composable ES7+) |

### Index-backed table (no partitioning)

```sql
CREATE TABLE users (
  id INT,
  name VARCHAR,
  PRIMARY KEY (id)
);
```

Creates:

- index `users`
- default pipeline `users_ddl_default_pipeline`
- mapping + settings

### Template-backed table (with partitioning)

The clause is `PARTITION BY <column> (<granularity>)` — the column first, the granularity in
parentheses after it. The parentheses are required when a granularity is given; omit the
granularity entirely and it defaults to `DAY`.

```sql
CREATE TABLE users (
  id INT,
  birthdate DATE,
  PRIMARY KEY (id)
)
PARTITION BY birthdate (MONTH);
```

Creates:

- template `users`
- default pipeline with `date_index_name`
- indices generated dynamically:
	- `users-2025-01`
	- `users-2025-02`

---

## Column Types & Mapping

The SQL Gateway supports the following type system:

| SQL Type            | Elasticsearch Mapping                |
|---------------------|--------------------------------------|
| `NULL`              | `null`                               |
| `TINYINT`           | `byte`                               |
| `SMALLINT`          | `short`                              |
| `INT`               | `integer`                            |
| `BIGINT`            | `long`                               |
| `DOUBLE`            | `double`                             |
| `REAL`              | `float`                              |
| `BOOLEAN`           | `boolean`                            |
| `VARCHAR` \| `TEXT` | `text` + optional `keyword` subfield (see [`=` over a `VARCHAR`](#fields-for-multi-fields)) |
| `CHAR`              | `text`                               |
| `DECIMAL` \| `NUMERIC` \| `DEC` | `double` (approximate — no exact decimal type) |
| `SIGNED` \| `UNSIGNED`         | `long` (both are 64-bit **signed**; aliases of `BIGINT`) |
| `KEYWORD`           | `keyword`                            |
| `DATE`              | `date`                               |
| `TIMESTAMP`         | `date`                               |
| `STRUCT`            | `object` with nested properties      |
| `ARRAY<STRUCT>`     | `nested`                             |
| `GEO_POINT`         | `geo_point`                          |
| `VARBINARY`         | `binary`                             |
| `ARRAY<X>`          | the mapping of `X` (Elasticsearch has no list type: every field holds one value or several) |

`ARRAY<X>` is accepted for every type `X` above — `ARRAY<INT>`, `ARRAY<KEYWORD>`, `ARRAY<DATE>`,
`ARRAY<VARBINARY>` (`binary`), `ARRAY<GEO_POINT>` (`geo_point`), `ARRAY<STRUCT>` (`nested`) — and
reads back as `ARRAY<X>`: `DESCRIBE TABLE`, `SHOW CREATE TABLE`, the result schema and the type
checks all see the list, and each value of the column is a list of `X` values (a single value is
a list of one) (*since `0.25.0`*; the type read `ANY` before, and `CHAR` now reads back as `CHAR`).
A column declared `ARRAY<X>` is used as an `X` where Elasticsearch works on each element: a
comparison (`WHERE tags = 'a'` matches a document holding `a` among its values), a function, a
`GROUP BY` key (its groups are the elements), a metric (`MIN(arr)` is the smallest element).
A computed column is the exception: its `SCRIPT AS` expression runs at ingest on the whole list,
not on one element, so a numeric or temporal function of an `ARRAY<X>` column there
(`c INT SCRIPT AS (arr + 1)`, `SCRIPT AS (YEAR(ad))`) is refused by `CREATE TABLE` and by
`ALTER TABLE`, naming the column. So are a `NULLIF` that compares the list with a value
(`NULLIF(arr, arr)`, `NULLIF(n, arr)`, `NULLIF(tags, 'a')`) and date arithmetic on it
(`ad - d`): an `ALTER TABLE` of a table holding an `ARRAY<X>` column judges its computed columns
exactly as `CREATE TABLE` does (*since `0.25.0`*; such an `ALTER TABLE` used to re-map the list
column to an `object` field).

A **list of lists** (`ARRAY<ARRAY<INT>>`) is refused by every statement that declares a type —
`CREATE TABLE`, `ADD COLUMN`, `SET DATA TYPE`, `SET FIELD`, and a `CREATE TABLE … AS SELECT` whose
column would be one (`ARRAY_AGG` of a list column) —, naming the column: Elasticsearch flattens a
nested array into one list of values.

A length, precision or scale may be written on any type SQL parameterises — `c VARCHAR(255)`,
`c CHAR(1)`, `c DECIMAL(10,2)`, `c BIGINT(20)` — and is **accepted and ignored**, exactly as in a
cast: Elasticsearch has no length- or scale-constrained scalar type. `c VARCHAR(255)` creates the
same field as `c VARCHAR`, and the column re-renders without the parameter so `SHOW CREATE TABLE`
shows what was actually created.

---

### 🧩 Nested and Structured Data

#### FIELDS for Multi-fields

`FIELDS (...)` can be used to define **multi-fields** for text columns.  
This allows indexing the same column in multiple ways (e.g., with different analyzers).

`=`, `<>`, `IN` and `NOT IN` over a `VARCHAR` compare the whole value (*since `0.26.0`*). They use a
`KEYWORD` sub-field, or one with the `keyword` analyzer; without one they read `_source`, at a cost
per row that holds the words of the literal. That is every row that has a value when the literals
hold more than 500 words together (500 characters for a column that declares an `analyzer`) or only
words the analyzer drops, and over an index pattern whose indices do not all give the column the same
`analyzer` when one of them declares a `search_analyzer`. For a column often compared, declare it
`KEYWORD` or give it a `KEYWORD` sub-field. A `VARCHAR` inside a nested object, or whose value
`_source` does not hold, is compared by its words: see
[Known limitations](known_limitations.md#types-and-values).

**Example:**
```sql
CREATE TABLE docs (
  content VARCHAR FIELDS (
    keyword VARCHAR OPTIONS (analyzer = 'keyword'),
    english VARCHAR OPTIONS (analyzer = 'english')
  )
)
```

- `content` is indexed as text.
- `content.keyword` holds the whole value (`keyword` analyzer).
- `content.english` is a text sub-field with the English analyzer.

A column may declare its sub-fields **and** a computed value together, sub-fields first, as
`SHOW TABLE` renders it (*since `0.24.0`*):

```sql
CREATE TABLE docs (
  k KEYWORD,
  c VARCHAR FIELDS (raw KEYWORD) SCRIPT AS (UPPER(k))
)
```

The opposite order, `SCRIPT AS (…) FIELDS (…)`, is a syntax error.

---

#### FIELDS for STRUCT or NESTED OBJECTS

`FIELDS (...)` also enables the definition of **STRUCT** types, representing hierarchical data.

**Example:**

```sql
CREATE TABLE users (
  id INT NOT NULL,
  profile STRUCT FIELDS (
    first_name VARCHAR NOT NULL,
    last_name VARCHAR NOT NULL,
    address STRUCT FIELDS (
      street VARCHAR,
      city VARCHAR,
      zip VARCHAR
    ),
    join_date DATE,
    seniority INT SCRIPT AS (DATEDIFF(CURRENT_DATE, profile.join_date, DAY))
  )
)
```

- `profile` is a `STRUCT` column containing multiple fields.
- `address` is a nested `STRUCT` inside `profile`.

---

#### FIELDS for ARRAY<STRUCT>

**Example:**
```sql
CREATE TABLE store (
  id INT NOT NULL,
  products ARRAY<STRUCT> FIELDS (
    name VARCHAR NOT NULL,
    description VARCHAR NOT NULL,
    price BIGINT NOT NULL
  )
)
```

- `products` is an `ARRAY<STRUCT>` column.
- Maps naturally to Elasticsearch `nested`.
- `products ARRAY<STRUCT> FIELDS (...) OPTIONS (type = 'object')` declares a list of objects over
  an `object` field instead (*since `0.25.0`*): its documents are indexed as Elasticsearch indexes
  any object list (the paths of all the objects flattened, no per-object matching), and it is read
  as a list, one object being a list of one. `UNNEST`, nested queries and `inner_hits` apply to a
  `nested` field only; a filter on a sub-path (`products.price > 10`) is a plain one.
- A sub-path selected under a list of objects, `nested` or `object` alike (`SELECT products.price`),
  is a list of its objects' values, `ARRAY<BIGINT>` here (*since `0.25.0`*).

---

#### Notes

- On `VARCHAR` → defines **multi-fields**
- On `STRUCT` → defines **object fields**
- On `ARRAY<STRUCT>` → defines **nested fields**
- Sub-fields support:
	- nested `FIELDS`
	- `DEFAULT`
	- `NOT NULL`
	- `COMMENT`
	- `OPTIONS`
	- `SCRIPT AS` — optionally `STORED` (except inside ARRAY\<STRUCT>)
- Multi-level nesting is supported.
- Sub-fields keep the order they are **declared** in: `DESCRIBE TABLE`, `SHOW CREATE TABLE` and
  the result schema list `obj STRUCT FIELDS (y INT, b KEYWORD)` as `y, b` (*since `0.25.0`*).
  Elasticsearch returns a mapping's properties sorted by name, so the declared order is recorded
  in the table's `_meta` (`field_order`); a table that has none — created by an earlier version,
  or by a raw mapping — keeps its mapping's order, and `ALTER COLUMN … SET FIELD` rewrites a
  sub-field in place.

---

## Constraints & Column Options

### Primary Key

```sql
id INT,
PRIMARY KEY (id)
```

Used for:

- document ID generation
- upsert semantics
- COPY INTO conflict resolution

---

### 🔑 Composite Primary Keys

SoftClient4ES supports composite primary keys in SQL.

#### Syntax

```sql
CREATE TABLE users (
  id INT NOT NULL,
  birthdate DATE NOT NULL,
  name VARCHAR,
  PRIMARY KEY (id, birthdate)
);
```

#### Elasticsearch Translation

```json
{
  "processors": [
    {
      "set": {
        "field": "_id",
        "value": "{{id}}||{{birthdate}}"
      }
    }
  ]
}
```

#### Notes

- Composite PK fields must be immutable.
- Avoid long `_id` values.
- Mapping rules:
	- `PRIMARY KEY (id)` → `_id` = the value as text, `"`, `\` and control characters as JSON
	  escapes (`a\b` → `a\\b`)
	- `PRIMARY KEY (id, birthdate)` → `_id = "{{id}}||{{birthdate}}"`
- A `NULL` given to a key column is refused with a 400 naming the column, except where the document
  id keeps a `NULL` key apart (`primary_key_null_aware = true` in `SHOW CREATE TABLE`), which stores
  it. A column of a composite key that a row leaves out reads as an empty text; a row that leaves
  out a key of one column is refused by Elasticsearch.
- *Since `0.26.0`*, `ON CONFLICT DO UPDATE` writes the same `_id` as `INSERT`. Up to `0.25.0` it
  wrote another one for a key holding `"`, `\` or a control character, for a key read in an object
  (`a.b`) and for an array key. A row stored under that `_id` is still updated where it is, and two
  keys never share an `_id`: where the table's one holds the row of another key, or would be over
  512 bytes, `ON CONFLICT DO UPDATE` stores the row under a digest of its key and finds it there
  again.
- Two copies of a row may remain: a plain `INSERT` of a key whose row is under another `_id` than
  the table's stores a second one, as before, and so does an `ON CONFLICT DO UPDATE` without a
  `JOIN` over a row that an `INSERT ... SELECT ... JOIN ... ON CONFLICT DO UPDATE` of `0.25.0`
  stored. To keep one row per key, create a table of the same columns and `PRIMARY KEY` and copy the
  rows into it (of two copies, either may be the one kept):

  ```sql
  CREATE TABLE users2 (id KEYWORD, name VARCHAR, PRIMARY KEY (id));
  INSERT INTO users2 SELECT id, name FROM users;
  ```
- While a client of `0.25.0` and one of `0.26.0` write to the same table, a new key holding `"`, `\` or a
  control character can still be stored twice: upgrade them together.
- A pipeline that writes another `_id`, or that writes a key column (`LOWERCASE` on `id`, a
  `DEFAULT` or a `SCRIPT AS` declared on it), decides under which `_id` an `INSERT` stores its row:
  `ON CONFLICT DO UPDATE` then writes the key's text as it was sent, as before.

---

## Partitioning

Partitioning routes documents to time-based indices using `date_index_name`.

### Supported Granularities

| SQL Granularity | ES `date_rounding` | Example Index Name        |
|-----------------|--------------------|---------------------------|
| YEAR            | "y"                | users-2025                |
| MONTH           | "M"                | users-2025-12             |
| DAY (default)   | "d"                | users-2025-12-10          |
| HOUR            | "h"                | users-2025-12-10-09       |
| MINUTE          | "m"                | users-2025-12-10-09-46    |
| SECOND          | "s"                | users-2025-12-10-09-46-30 |

The routing is done by the table's pipeline, for a document written to one of these indices. The
table's own name is the template's, not an index's: `INSERT INTO` and `COPY INTO` it answer a 404, see
[known limitations](known_limitations.md#a-table-created-with-partition-by-is-not-reached-by-its-name).

---

## CREATE TABLE

### Basic Example

```sql
CREATE TABLE users (
  id INT,
  name VARCHAR DEFAULT 'anonymous',
  birthdate DATE,
  age INT SCRIPT AS (TIMESTAMPDIFF(YEAR, birthdate, CURRENT_DATE)),
  PRIMARY KEY (id)
);
```

### Partitioned Example

```sql
CREATE TABLE users (
  id INT,
  birthdate DATE,
  PRIMARY KEY (id)
)
PARTITION BY birthdate (MONTH);
```

### Table Options (index settings)

Index settings are declared in the `settings` entry of a table-level `OPTIONS (…)` clause, after the
column list:

```sql
CREATE TABLE users (
  id INT,
  name VARCHAR,
  PRIMARY KEY (id)
) OPTIONS (settings = (number_of_shards = 1, number_of_replicas = 0));
```

Any index setting can be given there. `OPTIONS` also takes `mappings = (…)` (`dynamic = false`, for
example) and `aliases = (…)`. A setting written outside `settings` (`OPTIONS (number_of_shards = 1)`)
is not applied.

To run a processor of your own on the rows of a table, add it to the table's pipeline
(`users_ddl_default_pipeline`) with `ALTER PIPELINE`, as in
[Using Enrich Policies in Pipelines](#using-enrich-policies-in-pipelines). Do not name a pipeline of
yours in `settings = (default_pipeline = '…')`: `CREATE TABLE` writes the table's own pipeline under
that name, in its place.

> ⚠️ `OPTIONS`, not `WITH` — `WITH (…)` belongs to `CREATE MATERIALIZED VIEW`. A
> `CREATE TABLE … WITH (…)` is rejected by the parser (the whole statement must parse).

---

## CREATE TABLE AS SELECT

```sql
CREATE TABLE new_users AS
SELECT id, name FROM users;
```

The gateway:

- infers the schema
- generates mappings
- creates index or template
- **populates data using the Bulk API**

> **A computed column keeps its script only if the projection carries every column it reads.**
> `CREATE TABLE monthly AS SELECT year FROM orders`, where `orders.year` is
> `SCRIPT AS (YEAR(order_date))`, creates `monthly.year` as an ordinary stored column: its values
> come from the query that populates the table, and no pipeline is created for it. Select
> `order_date` as well and the script travels with the column. The dropped script is reported at
> `WARN`, naming the column and the operands the projection does not select.
>
> The same applies to a pipeline processor the source table declares: one that **writes** — or,
> where the processor's operands are determinable, **reads** — a column the projection does not
> carry is not copied either.
> A processor the source's pipeline holds without the source table declaring it (one added with
> `ALTER PIPELINE … ADD PROCESSOR`, say) is not copied.
>
> If the copied script would otherwise be invalid in the new table — an operand whose declared
> type the function cannot take, say — the statement is **rejected**, and the reason is worded
> exactly as the equivalent `CREATE TABLE` / `ALTER TABLE` rejection words it (the surrounding
> sentence differs: each statement names itself, and the `ALTER` form adds a remedy that does not
> apply here). The check runs **before anything is created or replaced**, so a refused statement
> leaves the cluster exactly as it was.
>
> A `CREATE OR REPLACE` may select from the table it replaces (*since `0.26.0`*), by its name, by an
> index pattern that matches it or in a `WHERE` subquery: `CREATE OR REPLACE TABLE t AS SELECT id,
> v + 1 AS v FROM t` stores the rows of `t` transformed. So may a `JOIN` the relational engine runs:
> it reads its rows before `t` is deleted. The statement is refused (*"CREATE TABLE t cannot select
> from itself."*) in a `JOIN` without that engine, when the rows go to partitions, and where `t` would
> be deleted before its rows are written (see [Replacing a table](#replacing-a-table)) and, below
> Elasticsearch 7.7, when the pattern matches every index (`*`). So is a `CREATE TABLE t AS SELECT …
> FROM t` that creates `t`.
>
> The table inherits the source's `PRIMARY KEY` when that key tells every row of the query from the
> others: the query reads one index and selects all the key's columns, each as itself (`SELECT b AS a`
> does not select the key column `a`). A `GROUP BY` query inherits the key columns it selects when it
> groups by them alone, or the whole key. Any other query creates a table without a `PRIMARY KEY`, and
> every row is stored: a part of the key, a list of indices or a pattern, a `JOIN UNNEST` (*since
> `0.26.0`*: the table inherited whichever key columns the query selected, and rows of different keys
> replaced one another), and `SELECT *`, as before. To copy a table with its key, create the copy
> first, then fill it:
>
> ```sql
> CREATE TABLE users2 (id INT, name VARCHAR, PRIMARY KEY (id));
> INSERT INTO users2 SELECT id, name FROM users;
> ```
>
> A `GROUP BY` answers one row for the rows whose key is `NULL` (*since `0.26.0`*), and a document id
> cannot be `NULL`: a `GROUP BY` or aggregate query answering such a row for an inherited key column is
> refused with a 400 naming the column, **before anything is created or replaced**. Filter that row
> out (`WHERE <key> IS NOT NULL`). A source whose document id keeps a `NULL` key apart
> (`primary_key_null_aware = true` in its `SHOW CREATE TABLE`) passes that id on to a table that
> selects its whole key, which stores the row instead.
>
> A table created this way is an ordinary table, even when the query selects from a materialized
> view: it is not itself a view, and nothing refreshes it.

### Replacing a table

`CREATE OR REPLACE TABLE t AS SELECT …` builds the new table, with its rows, in a temporary index
beside `t`, and only then puts it in the place of `t` (*since `0.26.0`*). A statement that fails
before that (the query, the definition of the table, a row Elasticsearch refuses) leaves `t` as it
was, and its error says so: *"… Index 't' is unchanged."*

Where Elasticsearch takes no temporary index (see *Disk and shards* and *Rights* below), `t` is
deleted before its rows are written, as in earlier versions, and none of this holds: a warning in the
client's log says so. A table is never deleted when the statement reads it, or when Elasticsearch
would not let the user create it again or write into it: the statement is refused.

- **Every row, or none.** A row Elasticsearch refuses fails the statement: *"CREATE OR REPLACE TABLE
  t AS SELECT: Elasticsearch refused 3 of 1000 rows (first: …). Index 't' is unchanged."* Earlier
  versions answered a success with `rejected: 3`.
- **A query the relational engine runs** (a `JOIN` between two indices, a derived table, a correlated
  subquery, a set operation other than `UNION ALL`, which a `CREATE TABLE … AS SELECT` refuses) gets no
  temporary index. It runs first, and a query that fails leaves `t` as it was; then `t` is deleted,
  created again and filled, and an error while its rows are written leaves it with the rows written
  before the error. A statement that reads `t` cannot be run again then: copy `t` first.
- **Readers** see the old rows until the new ones take their place, then no table for the time
  Elasticsearch needs to delete `t` and put the new index under its name: well under a second,
  whatever the number of rows, on a node with disk to spare. Above the
  [low disk watermark](https://www.elastic.co/guide/en/elasticsearch/reference/current/modules-cluster.html#disk-based-shard-allocation)
  (85 % by default) Elasticsearch does not place the new index: after 10 seconds the rows are copied
  instead. **Writers**: a row written into `t` while the statement runs goes with the old table.
- **Disk and shards.** The old and the new rows are on disk together. In a cluster at its limit of
  shards (`cluster.max_shards_per_node`), which takes no temporary index, `t` is deleted first.
- **Rights.** The statement needs the rights it always did: read, write, create, delete and view
  the metadata of `t`. To keep `t` until its new rows are written, it needs them on the temporary
  index too, which is named `<t>~tmp~<8 hex>`: give a role limited to `t` those names (`<t>~tmp~*`).
  For a user who has no right on them, `t` is deleted first. With the `manage` privilege on them
  nothing is copied to put the new table in place. Without it, Elasticsearch copies the rows once
  more, as below 7.4, and `t` is deleted first when it has a final pipeline (its own, or an index
  template's), or when the user may index documents without the `write` privilege. When the
  statement reads a pattern that would match that name, the temporary index is named `tmp~<8 hex>`.
- **Below Elasticsearch 7.4** an index cannot be cloned: the rows are copied once more, by
  Elasticsearch, from the temporary index to the new `t`. The table is missing, then partly filled,
  while they are. When the answer of that copy is lost to the socket timeout, the client counts the
  rows until they are there; the statement then succeeds, and keeps the temporary index: a warning
  in the client's log names it, to delete once `t` is checked.
- **Patterns.** The temporary index is hidden from Elasticsearch 7.7, if the user may hide it.
  Otherwise a pattern another statement reads matches it while it exists if it matches any name that
  begins with the table's (`logs*`); `logs_*`, `logs-*` and `logs.*` never do.
- **Index templates** apply by the name of the temporary index from Elasticsearch 7.4: a template
  whose pattern is `*` or begins as `t` does (`logs*`) applies; one that names `t` exactly, or ends
  as `t` does (`*-events`), does not. A pipeline a template gives runs once on each row.
- **Aliases** the table declares, or takes from the source of its `AS SELECT`, are checked before `t`
  is deleted. So is a write alias another index already holds: *"CREATE OR REPLACE TABLE t: 'src' is
  the write index of alias 'w', which can have only one. Index 't' is unchanged."*
- A clone does not copy the setting `index.allocation.max_retries`: set it again if a table has it.
- **If the new table cannot be put in place** once `t` is deleted, its rows are kept, and the error
  names the index that holds them. The same index holds them if the client stops at that moment: a
  warning in its log names it before `t` is deleted. A client that stops earlier leaves `t` as it was
  and the temporary index behind, to delete.

Without `AS SELECT`, Elasticsearch checks the new definition on an empty temporary index before `t`
is deleted. So does the replacement of a table whose rows go to partitions (`<t>-<date>`), but an
error while its rows are written comes after the deletion.

---

### Computed columns: `SCRIPT AS` and `STORED`

A column declared `SCRIPT AS (expression)` is **computed on ingest**: the expression becomes a
script processor in the table's default pipeline, and every document written to the index has the
value derived for it.

```sql
CREATE TABLE users (
  id INT,
  birthdate DATE,
  age INT SCRIPT AS (TIMESTAMPDIFF(YEAR, birthdate, CURRENT_DATE))
);
```

Adding `STORED` keeps the expression as **documentation of how the column was derived**, without
computing it here:

```sql
CREATE TABLE users_view (
  id INT,
  birthdate DATE,
  age INT SCRIPT AS (TIMESTAMPDIFF(YEAR, birthdate, CURRENT_DATE)) STORED
);
```

| | ingest pipeline | `DESCRIBE` `Script` column | `SHOW CREATE` |
| --- | --- | --- | --- |
| `SCRIPT AS (...)` | runs the script | shows the expression | `SCRIPT AS (...)` |
| `SCRIPT AS (...) STORED` | **no processor** | shows the expression | `SCRIPT AS (...) STORED` |

Use `STORED` when the value **already arrives materialized** and only its lineage needs recording —
the value is written by whatever produced it upstream, not recomputed on arrival.

The primary consumer is the materialized-view pipeline. A view's computed column is calculated once,
in the stage that owns it; every index downstream of that stage carries the column with `STORED`, so
the value flows through unchanged. Recomputing it downstream would be redundant, and wrong whenever
the expression's source columns did not survive the transform — the projection would then overwrite
a good value with `NULL`.

> **Note** — `STORED` describes *this* index only. The same column can be an executing
> `SCRIPT AS` in the index that computes it and a `STORED` one in every index it flows into.

#### Conversions inside a computed column

The expression is resolved against the **columns of the same table**, so a `CAST` over a sibling
column converts on the way in:

```sql
CREATE TABLE orders (
  id INT,
  zip_code KEYWORD,
  zip_n BIGINT SCRIPT AS (CAST(zip_code AS BIGINT))    -- stores the NUMBER 75001
);
```

`ALTER TABLE ... ALTER COLUMN ... SET SCRIPT AS (...)` resolves the same way, against the table as
it currently exists.

**`TRY_CAST` / `SAFE_CAST` in a computed column.** A safe cast converts the values it can and yields
`NULL` for the ones it cannot, instead of failing the document:

```sql
CREATE TABLE orders (
  id INT,
  zip_code KEYWORD,
  zip_n BIGINT SCRIPT AS (TRY_CAST(zip_code AS BIGINT))
);
```

A row whose `zip_code` is `'75001'` stores `zip_n = 75001`. A row whose `zip_code` is `'N/A'` is
indexed with `zip_n` set to `NULL`: the stored `_source` carries `"zip_n": null`, no doc value is
written, so `WHERE zip_n IS NOT NULL` and any aggregation over `zip_n` skip that row, while
`SELECT zip_n` returns the row with an empty value rather than omitting it. Use a plain `CAST` when
a value that cannot be converted should be a loud failure instead.

A failed safe cast is a NULL operand for whatever wraps it, exactly like a column that is null:
`CONCAT(TRY_CAST(zip_code AS BIGINT), '-X')` is `'-X'` for that row — `CONCAT` skips a NULL
argument, as DuckDB does, never the text `null-X` — and `UPPER(...)`, `ABS(...)` or `ROUND(...)`
over it is `NULL`.

> **What "never rejected" rests on.** The generated `script` processor carries
> `ignore_failure: true`, so a document survives even a conversion the engine cannot express as a
> null. Turn `ignore_failure` off on that processor — through `ALTER PIPELINE` — and a failure
> rejects the document at index time like any other pipeline failure.

> Before **0.24.0** this never worked, in any shape: the generated script was malformed, so the
> `CREATE TABLE` itself failed. If you worked around it with a plain `CAST` plus a `CASE`, the safe
> cast now expresses it directly.

**Arithmetic over a cast.** From **0.24.0** the cast decides the arithmetic, in a computed column,
in a `WHERE` and in a projection alike. Two consequences, both of them changes to statements that
ran without error before:

- **A cast of a string column now COMPUTES.** `SCRIPT AS (CAST(amount_str AS BIGINT) + fee)` sums
  the two. Before 0.24.0 it concatenated the two renderings — `'125'` and `7` stored `1257` rather
  than `132`, with no error.
- **A cast of a NUMERIC column to a different numeric type now decides the OPERAND's type** in
  the arithmetic around it: `CAST(price AS INTEGER)` really is an integer. It does not decide a
  division: `/` always yields a `DOUBLE` whatever its operands are, so `CAST(price AS INTEGER) / 2`
  over `price = 5.0` is `2.5` — the cast narrows the operand, it does not make the division
  integral — and `CAST(qty AS DOUBLE) / 2` over an `INTEGER` column is `2.5` where it was `2`.
  Write `(a / b)::INTEGER` for a truncated quotient. `WHERE` clauses over such an expression
  therefore match a different set of rows.
- **A numeric column cast to a string now CONCATENATES.** `CAST(qty AS KEYWORD) + 2` yields
  `'42'`-style text; before 0.24.0 the string was silently parsed back to a number and the
  expression computed. Under `-`, `*` and `/` the same shape is now a runtime failure rather than a
  silently un-done cast.

Arithmetic with **no cast**, and a cast to the column's **own** type, are unchanged.

**`NULLIF` in a computed column.** From **0.24.0** `NULLIF` follows what each argument renders, the
same rule as the arithmetic above, and a function argument is evaluated once:

```sql
CREATE TABLE orders (
  id INT,
  zip_code KEYWORD,
  zip_n BIGINT SCRIPT AS (NULLIF(CAST(zip_code AS BIGINT), 0)),   -- 0 becomes NULL
  label KEYWORD SCRIPT AS (NULLIF(UPPER(zip_code), 'N/A'))
);
```

Before 0.24.0 both columns were rejected at `CREATE TABLE`: the first because the comparison was
decided by `zip_code`'s declared `KEYWORD` type rather than by the cast, the second because the
function argument was spliced into the comparison unparenthesised. A `CASE` as the first argument
compiled and could return the wrong value. See [NULLIF](functions_conditional.md#nullif).

Re-run `CREATE TABLE` / `ALTER TABLE ... SET SCRIPT AS` and reindex for any table whose computed
column uses one of these shapes; a stored computed column of a moved shape is also reported as
changed by the next `ALTER TABLE`.

**Dates in a computed column.** A computed column over a date stores what SQL answers for it,
including when the date is `NULL` or missing from the document:

```sql
CREATE TABLE orders (
  id INT,
  shipped DATE,
  shipped_year INT SCRIPT AS (COALESCE(YEAR(shipped), 0)),            -- 0 when shipped is NULL
  is_late INT SCRIPT AS (CASE WHEN shipped > '2025-01-31' THEN 1 ELSE 0 END),
  label VARCHAR SCRIPT AS (CONCAT('shipped ', CAST(shipped AS VARCHAR)))  -- 'shipped 2025-01-06'
);
```

- A `NULL` or missing date is a `NULL` operand, as in a query: `COALESCE(YEAR(d), 0)`,
  `CASE d WHEN … END`, `COALESCE(DATE_FORMAT(d, …), …)` and a date comparison inside a `CASE WHEN`
  store the SQL answer for that document. Earlier versions stored **nothing** for it: the script
  failed on the missing date, and the processor's `ignore_failure: true` dropped the value
  silently.
- A timestamp compared with a date text (`CASE WHEN ts > '2025-01-01' THEN 1 ELSE 0 END`) stores `1`
  or `0`. Earlier versions stored nothing on **every** document that had a value.
- A simple `CASE` over a function of a date (`CASE YEAR(d) WHEN 2025 THEN 1 ELSE 0 END`) stores `1`
  or `0`. Earlier versions stored nothing on **every** document that had a value.
- A date converted to text stores SQL's text, in UTC (`2025-01-06`, `2025-01-06 10:30:00`,
  `10:30:00`), as described in [String Conversions](functions_type_conversion.md); earlier
  versions stored the instant's ISO text (`2025-01-06T00:00Z`).
- A `date` value the pipeline cannot read as a date stores nothing for the column, now also under
  `CONCAT`, which used to concatenate the raw text.

The same applies to a materialized view's computed columns and to the columns that
`CREATE TABLE … AS SELECT` and `UPDATE … SET` compute with such an expression.

**Text written into a date column.** A `DATE`, `TIME`, `TIMESTAMP` or `DATETIME` computed column
whose expression produces a text stores the value that text spells, as SQL's assignment does:
`c TIMESTAMP SCRIPT AS (CAST(ts AS VARCHAR))` stores the timestamp, and `SELECT c` answers
`2025-01-06 10:30:00`. SQL's timestamp text `YYYY-MM-DD HH:MM:SS[.fraction]` is written to the
document as the UTC instant `YYYY-MM-DDTHH:MM:SS[.fraction]Z`; a `DATE` column receives its day
(`YYYY-MM-DD`), and a `TIME` column receives a time of day `HH:MM:SS` as `1970-01-01THH:MM:SSZ`.
Any other text is written as it is, and the column's mapping accepts or refuses it, as before. The
same holds for `UPDATE … SET` writing a text into such a column, with or without a `WHERE`. A
column declared with its own date `format` (`OPTIONS (format = 'yyyy-MM-dd HH:mm:ss')`), or a
non-date mapping such as `OPTIONS (type = 'keyword')`, receives the text as written, and its
mapping reads, stores or refuses it, as before.

**Picking up the change.** The next `ALTER TABLE` on a table whose computed column uses one of these
shapes rewrites its pipeline once, in place, whatever the `ALTER` changes (even an `ADD COLUMN IF
NOT EXISTS` of an existing column); the following one leaves it alone, and a table with no such
column is not rewritten. Every `ALTER TABLE` derives each computed column's script again from the
SQL expression the table stores, so a column also follows a change of its own `format` (`ALTER
COLUMN … SET OPTIONS (format = …)`, `ALTER COLUMN … DROP OPTION format`). Documents indexed before
keep the value they were stored with: reindex them. For a table written by `INSERT … SELECT` or
`CREATE TABLE … AS SELECT`, run the write again; for a materialized view, drop it and create it
again (a `CREATE OR REPLACE` with the same `SELECT` changes nothing).

> An operand must name a column the table declares, and must have a type the function can take.
> `CREATE TABLE t (c INTEGER SCRIPT AS (YEAR(nosuch)))` and
> `CREATE TABLE t (k KEYWORD, c INTEGER SCRIPT AS (YEAR(k)))` are both rejected with a message
> naming the column. Declaration ORDER does not matter — a computed column may reference one
> declared after it, and may reference another computed column.
>
> Two cases are deliberately **not** checked, because the generated script coerces the value and
> works: a string function's argument (`CONCAT(name, ' ', id)` over a numeric `id`), and a
> `STORED` column, whose source columns need not exist in the table that carries it.
>
> **The rule applies to a live table, and to EVERY `ALTER` on it.** A table is re-validated as a
> whole before an `ALTER` is applied — it is read back from Elasticsearch, where a computed
> column's SQL expression is stored — so `ALTER TABLE t DROP COLUMN n` is rejected while a computed
> column of `t` reads `n`, and so is any *other* alteration of `t` (`ADD COLUMN`, a setting, an
> alias) while `t` carries a computed column that does not satisfy the rule. In that case the
> message names the offending column rather than the one you altered, and says so. The remedy is to
> drop or redefine that column: `ALTER TABLE t DROP COLUMN <the computed column>` removes the
> reference along with the column, and is accepted **once no other computed column of `t` is still
> invalid** — validation reports every offending column, so a table with two of them has to lose
> (or fix) both before any other alteration is accepted.
>
> A stored expression this engine can no longer parse is reported at `WARN`, its references go
> unchecked and its stored script is kept as it is, so an unparseable one never makes a table
> un-alterable.

**Date and time functions in a computed column.** In an ingest script the operand is the raw JSON
value of the incoming document, not the temporal object a query sees, so `YEAR(created)`,
`DATE_TRUNC(...)`, `DATE_ADD(...)`, `DATE_FORMAT(...)` and `DATE_DIFF(...)` parse it first. Both
shapes Elasticsearch accepts into a `date` field work — an ISO string (`"2025-01-10"`,
`"2025-01-10 14:30:00"`, `"2025-01-10T14:30:00Z"`) and epoch milliseconds (`1736467200000`) — and
the column's DECLARED type chooses how a string is read: a `DATE` column reads a date-only
spelling as that day, and a date-time spelling (which Elasticsearch accepts into it) as the UTC day
of the instant it spells. `CURRENT_DATE`, `CURRENT_TIMESTAMP`, `NOW` and `TODAY` are the ingest time
of the document.

> A document that does not carry the source field leaves the computed column absent, unless the
> expression answers a value for `NULL` (`COALESCE(YEAR(created), 0)` stores `0`).

> Before `0.23.0` these functions failed at ingest and the column was silently missing from the
> stored document. If a table was created on an earlier version, re-run its `CREATE TABLE` (or
> `ALTER TABLE ... ALTER COLUMN ... SET SCRIPT AS`) so the pipeline is re-derived, and reindex any
> documents whose computed column is absent.

---

## ALTER TABLE

**Supported statements:**

- `ADD COLUMN [IF NOT EXISTS] column_definition`
- `DROP COLUMN [IF EXISTS] column_name`
- `RENAME COLUMN old_name TO new_name`
- `ALTER COLUMN column_name SET SCRIPT AS (sql) [STORED]`
- `ALTER COLUMN column_name DROP SCRIPT`
- `ALTER COLUMN column_name SET|ADD OPTION (key = value)`
- `ALTER COLUMN column_name DROP OPTION key`
- `ALTER COLUMN column_name SET COMMENT 'comment'`
- `ALTER COLUMN column_name DROP COMMENT`
- `ALTER COLUMN column_name SET DEFAULT value`
- `ALTER COLUMN column_name DROP DEFAULT`
- `ALTER COLUMN column_name SET NOT NULL`
- `ALTER COLUMN column_name DROP NOT NULL`
- `ALTER COLUMN column_name SET DATA TYPE new_type`
- `ALTER COLUMN column_name SET|ADD FIELD field_definition`
- `ALTER COLUMN column_name DROP FIELD field_name`
- `ALTER COLUMN column_name SET FIELDS (...)`
- `SET|ADD MAPPING key = value`
- `DROP MAPPING key`
- `SET|ADD SETTING key = value`
- `DROP SETTING key`
- `SET|ADD ALIAS alias_name = value`
- `DROP ALIAS alias_name`
- `SET SCHEMA CACHE TTL [=] 'duration'`
- `DROP SCHEMA CACHE TTL`

> **`ALTER TABLE` changes only the ingest processors the table declares**: those of its computed
> columns, defaults, primary key and partitioning. A processor its pipeline holds otherwise (added
> with `ALTER PIPELINE … ADD PROCESSOR`, through the Elasticsearch API, or in a pipeline named by
> `default_pipeline` / `final_pipeline`) — a `script` processor that runs a stored script by its
> `id` included — is not changed or removed by `ALTER TABLE` (one exception closes this note):
>
> - When no declared processor changes, the pipeline is not written.
> - When one does, the pipeline is written again, with each such processor as Elasticsearch
>   returned it (the same JSON values; a number or a string escape may be spelled differently,
>   `1.50` as `1.5`, `\/` as `/`). One placed before every declared processor stays first; every
>   other one, including one placed between two declared processors, follows the declared ones.
>   The pipeline's own `on_failure`, `version` and `_meta` are kept as Elasticsearch returned them,
>   and so is its `description`, unless it is one elasticsql wrote for the table with this
>   Elasticsearch major's rendering, whatever the pipeline is named: that one is written again for
>   the new declaration. A description written under another major, or by an older release, is kept.
> - When the statement reindexes, the documents are migrated through a pipeline holding only the
>   declared processors, or with no pipeline (`_none`) when the table declares none; the index then
>   gets its pipeline back. When the table declares no processor for a pipeline and that pipeline
>   holds nothing else, the index is left with `_none`.
> - If a step after the migration fails — it throws, or Elasticsearch answers it with an error,
>   such as a pipeline it refuses with a `400` — the index's pipeline settings are restored first,
>   then the temporary pipeline is dropped, and the statement answers that failure. If the restore
>   itself fails, the temporary pipeline is kept, since the index still names it.
>
> `SHOW CREATE TABLE` shows the declaration; `SHOW CREATE PIPELINE` shows every processor.
>
> elasticsql treats a change to `default_pipeline` or `final_pipeline` as requiring a reindex
> (Elasticsearch documents both settings as dynamic), and that reindex keeps the table's current
> pipelines: `ALTER TABLE … SET SETTING default_pipeline = '…'` does not rename the table's pipeline.
> In such a statement the current pipeline is compared against the one named, so the processors it
> holds without the table declaring them are not protected: a declared change rewrites it with the
> declared processors only.

### Table-level clauses take no parentheses

The table-level `MAPPING`, `SETTING` and `ALIAS` clauses are written as a bare `key = value`,
**without** parentheses — unlike the column-level `ALTER COLUMN … SET|ADD OPTION (key = value)`:

```sql
ALTER TABLE orders (
  SET MAPPING _meta.owner = 'analytics',
  SET SETTING index.refresh_interval = '1s',
  SET ALIAS recent_orders = (filter = (range = (order_date = (gte = 'now-7d'))))
);
```

The parentheses around the statement list are optional and independent of any single clause —
`ALTER TABLE orders SET SETTING index.refresh_interval = '1s'` is equally valid.

Settings and columns changed by one statement are both applied (*since `0.26.0`*: earlier versions
left out, without a word, the settings of a statement that reindexes), but for the pipelines (see the
note above). So is a setting that needs the reindex (`index.codec`), set or dropped alone. One
Elasticsearch refuses fails the statement, and the table is unchanged.

A value may be a scalar (`'1s'`, `true`, `2`), an array (`['a', 'b']`), or a nested object
written with **parentheses**: `(key = value, key = (nested = value))`. The `{…}` brace form is
for `STRUCT` column values in `INSERT`, and is not accepted here.

### SET SCHEMA CACHE TTL

How long a client may cache this table's schema before reading it from Elasticsearch again. The
volatility of a mapping is a property of the index, so the value lives with the index and overrides
the client's `elastic.schema-cache.ttl` default for this table alone:

```sql
ALTER TABLE orders SET SCHEMA CACHE TTL = '1h';
ALTER TABLE orders DROP SCHEMA CACHE TTL;
```

The `=` is optional (`SET SCHEMA CACHE TTL '1h'`). Durations use the HOCON spellings — `30s`,
`10m`, `1h`, or a bare number of milliseconds; anything else is rejected when the statement is
parsed, before it reaches the cluster.

This is sugar: it writes `_meta.schema_cache_ttl`, so it is exactly equivalent to

```sql
ALTER TABLE orders SET MAPPING _meta.schema_cache_ttl = '1h';
```

and a table can be created with one:

```sql
CREATE TABLE IF NOT EXISTS orders (
  id INT NOT NULL
) OPTIONS (mappings = (_meta = (schema_cache_ttl = '1h')));
```

Since the schema now reaches every executed statement, a stale entry means Painless emitted for the
*previous* mapping, not merely a stale column list — so shorten this for a table whose mapping
changes under a running client. Note that changing it is self-referential: another client notices
the new value only when its current entry expires, i.e. after at most one **old** period. The
primary shard-count cache used by sliced paging follows the same TTL. See
[client/search](../client/search.md#tuning).

### Type Changes and Safety

When applying `ALTER COLUMN column_name SET DATA TYPE new_type`, the SQL Gateway computes a structural diff between the current schema and the target schema.

Type changes fall into two categories:

- **Convertible types** (`SQLTypeUtils.canConvert(from, to) = true`)  
	The change is allowed but requires a full **reindex** of the underlying data.  
	The Gateway automatically performs the reindex operation through a temporary index. The table's index is re-created with its aliases; the temporary index never carries one. The index and its aliases are absent from the deletion of the index to its re-creation, and read part of the documents during the copy back.  
	A migration is refused before it starts (*since `0.26.0`*) when the new mapping disables or filters `_source`, or the index's own `_source` is filtered: a reindex copies each document only through its `_source`. The error ends with `Index '<table>' is unchanged.` A table holding no document is migrated all the same.  
	If the reindex fails, the statement fails with the cause and says where the documents are: `Index '<table>' is unchanged.` (the failure came before the table's index was deleted), `Index '<table>' was restored with its documents.` (it came after; the index is re-created with its definition, aliases included), or `Index '<table>' could not be restored: …; its documents are kept in index '<table>~tmp~…'.` (the restore failed too; copy them back once the cause is fixed). The rollback never deletes the last copy of the documents. A reindex copies the documents as they are when it starts: pause the writes to the table while it runs.  
	These changes are classified as `UnsafeReindex`.

- **Incompatible types** (`SQLTypeUtils.canConvert(from, to) = false`)  
	The change is **not allowed** and the `ALTER TABLE` statement fails.  
	These changes are classified as `Impossible`.

`ADD COLUMN`, `DROP COLUMN` and `RENAME COLUMN` reindex the table in the same way, and so does an option, a mapping or a setting the gateway does not know how to change in place (`default_pipeline` and `final_pipeline` included).

⚠️ In engine `0.26.0` and earlier, this reindex changes the stored rows: a computed column is computed
again, and a renamed column loses its values. [Read this first](known_limitations.md#an-alter-table-that-reindexes-changes-the-stored-rows).

Apart from a migration that would lose documents (above), this is the only case where an `ALTER TABLE` operation can be rejected for safety reasons.  
All other ALTER operations (adding/dropping columns, renaming, modifying options, modifying nested fields, etc.) are allowed.

#### Declaring an existing field a list

`ARRAY<X>` maps to the same Elasticsearch field as `X`, so declaring an existing field a list of
its own type changes only the table's `_meta`: it is applied **in place**, with no reindex
(*since `0.25.0`*):

```sql
ALTER TABLE logs ALTER COLUMN tags SET DATA TYPE ARRAY<KEYWORD>;
-- a sub-field: SET FIELD rewrites the whole sub-field, so it is written as declared, typed ARRAY<X>
ALTER TABLE logs ALTER COLUMN obj SET FIELD a ARRAY<INT>;
```

An `object` field is declared a list of objects the same way, in place, and keeps its `object`
mapping (*since `0.25.0`*): the column becomes `ARRAY<STRUCT> OPTIONS (type = 'object')`, which
`SHOW CREATE TABLE` prints and which re-parses to the same table. A `STRUCT` column whose documents
hold several objects fails a query that reads it, naming this statement:

```sql
ALTER TABLE logs ALTER COLUMN obj SET DATA TYPE ARRAY<STRUCT>;
-- a sub-field object: the option keeps it an object
ALTER TABLE logs ALTER COLUMN p SET FIELD obj ARRAY<STRUCT> FIELDS (a INT) OPTIONS (type = 'object');
```

`CREATE TABLE t (obj ARRAY<STRUCT> ...)` still creates a `nested` field. A `CREATE TABLE … AS
SELECT` or a materialized view writes the SQL type's own mapping, `nested`, for such a column.

This is the statement a query names when a column holds several values but is declared as one
(see [DQL: columns holding several values](dql_statements.md#columns-holding-several-values)).
Changing the element type of a list column (`ARRAY<INT>` → `ARRAY<BIGINT>` or `ARRAY<KEYWORD>`),
or declaring a list of another Elasticsearch type (`KEYWORD` → `ARRAY<INT>`), stays `Impossible`.

#### The declaration in each field's mapping `meta`

*Since `0.25.0`*, on Elasticsearch 7.6 and later, every `CREATE TABLE` and every `ALTER TABLE`
applied in place also copies each leaf field's SQL declaration into the field's mapping `meta` --
`sql_type` (`ARRAY<KEYWORD>`, `DATE`, `TIME`, ...), `sql_format` (a date's mapping format, the
default one included) and, under a list of objects declared over an `object` field,
`sql_list_depths` -- because a user who may search an index but not read its mapping sees a field's
`meta` (through `_field_caps`) and nothing of the table's `_meta`. A user's own `meta` keys are kept
and sent again with core's; where together they would exceed Elasticsearch's limits (5 entries,
50-character values) core's keys are left out of that field, with one warning per statement (a
format longer than 50 characters leaves out `sql_format` alone). `SHOW CREATE TABLE`, `DESCRIBE
TABLE` and a table diff never show core's keys. Below 7.6 no `meta` is written.

A table created before `0.25.0` gains the keys on its first `ALTER TABLE` applied in place. A date's
format is declared with the column option `OPTIONS (format = '<pattern>')`, the mapping's own
`format`.

For a user who may not read the mapping (see
[A user who may not read the mapping](../client/gateway.md#a-user-who-may-not-read-the-mapping)):

- over ONE index, each field declared this way is typed and read as for a privileged user (lists,
  lists of objects, `DATE`, `TIME`, a custom date format), but a temporal literal in `WHERE` is
  forwarded verbatim, as every literal of this user is;
- over several indices (a pattern, a list, an alias), only lists apply: Elasticsearch merges the
  `meta` of the indices that hold a key and hides the others, so a format or a narrower type of one
  index could be applied to another that has none; such a date is read as ISO 8601 only (see there);
- a field without such a declaration -- not written yet, or not applied over several indices --
  answers a several-valued cell as the `List` of its values, where a field declared as one value
  fails, naming the `ALTER TABLE` that declares it a list.

---

## DROP TABLE

```sql
DROP TABLE IF EXISTS users;
```

Deletes the table's index and its documents.

It does not delete a table created with `PARTITION BY`: the statement answers a 404, or with `IF EXISTS`
a success that deletes nothing (see
[known limitations](known_limitations.md#a-table-created-with-partition-by-is-not-reached-by-its-name)).
Delete its template and its partitions with the Elasticsearch API.

---

## TRUNCATE TABLE

```sql
TRUNCATE TABLE users;
```

Deletes all documents while keeping:

- mapping
- settings
- pipeline

---

## CREATE PIPELINE

```sql
CREATE OR REPLACE PIPELINE user_pipeline
WITH PROCESSORS (
    SET (
        field = "name",
        if = "ctx.name == null",
        description = "DEFAULT 'anonymous'",
        ignore_failure = true,
        value = "anonymous"
    ),
    SCRIPT (
        description = "age INT SCRIPT AS (TIMESTAMPDIFF(YEAR, birthdate, CURRENT_DATE))",
        lang = "painless",
        source = "...",
        ignore_failure = true
    ),
    DATE_INDEX_NAME (
        field = "birthdate",
        index_name_prefix = "users-",
        date_formats = ["yyyy-MM"],
        date_rounding = "M",
        separator = "-",
        ignore_failure = true
    )
);
```

## DROP PIPELINE

```sql
DROP PIPELINE IF EXISTS user_pipeline;
```

## ALTER PIPELINE

```sql
ALTER PIPELINE IF EXISTS user_pipeline (
    ADD PROCESSOR SET (
        field = "status",
        if = "ctx.status == null",
        description = "status DEFAULT 'active'",
        ignore_failure = true,
        value = "active"
    ),
    DROP PROCESSOR SET (_id)
);
```

---

## Watchers

Watchers provide scheduled monitoring and alerting on Elasticsearch data.  
A watcher consists of:

- **Trigger** — scheduling (cron or interval)
- **Input** — data source (search, simple, HTTP or chain)
- **Condition** — evaluation logic (always, never, compare, script)
- **Actions** — what to do when condition is met (logging, webhook)

---

### ⚠️ Limitations

The following Elasticsearch Watcher features are **not supported** in this DSL:

| Feature                      | Status          |
|------------------------------|-----------------|
| **Email action**             | ❌ Not supported |
| **Slack action**             | ❌ Not supported |
| **PagerDuty action**         | ❌ Not supported |
| **Jira action**              | ❌ Not supported |
| **Index action**             | ❌ Not supported |
| **Transform** (root level)   | ❌ Not supported |
| **Transform** (action level) | ❌ Not supported |

Only **logging** and **webhook** actions are currently implemented.

---

## CREATE WATCHER

### Syntax

```sql
CREATE [OR REPLACE] WATCHER watcher_name AS
  trigger_clause
  input_clause
  condition_clause
  DO
  action_name [AS] action_definition [, ...]
  END
```

> **Note:** The `AS` keyword before action definitions is **optional**.

---

### Triggers

Triggers define when the watcher executes.

| Trigger Type  | Syntax                     | Example                       |
|---------------|----------------------------|-------------------------------|
| Interval      | `EVERY n unit`             | `EVERY 5 MINUTES`             |
| Cron          | `AT SCHEDULE 'expression'` | `AT SCHEDULE '0 */5 * * * ?'` |

**Supported time units:**

| Unit         | Singular      | Plural         |
|--------------|---------------|----------------|
| Milliseconds | `MILLISECOND` | `MILLISECONDS` |
| Seconds      | `SECOND`      | `SECONDS`      |
| Minutes      | `MINUTE`      | `MINUTES`      |
| Hours        | `HOUR`        | `HOURS`        |
| Days         | `DAY`         | `DAYS`         |
| Weeks        | `WEEK`        | `WEEKS`        |
| Months       | `MONTH`       | `MONTHS`       |
| Years        | `YEAR`        | `YEARS`        |

**Examples:**

```sql
-- Execute every 30 seconds
EVERY 30 SECONDS

-- Execute every 5 minutes
EVERY 5 MINUTES

-- Execute daily
EVERY 1 DAY

-- Execute with cron expression (every day at 9 AM)
AT SCHEDULE '0 0 9 * * ?'
```

---

### Inputs

Inputs define the data source for the watcher.

A watcher needs an input: on Elasticsearch 8, a statement without one fails. For a watcher that reads no
data, give a static payload:

```sql
CREATE WATCHER heartbeat AS
  EVERY 1 HOUR
  WITH INPUT (source = "heartbeat")
  ALWAYS DO
  beat LOG "The watcher runs" AT INFO
END
```

---

#### Simple Input

```sql
WITH INPUT (key1 = value1, key2 = value2, ...)
```

Provides a static payload.

**Example:**

```sql
WITH INPUT (keys = ["value1", "value2"], threshold = 10)
```

**Generates:**

```json
{
  "input": {
    "simple": {
      "keys": ["value1", "value2"],
      "threshold": 10
    }
  }
}
```

---

#### Search Input

```sql
FROM index_name [, index_name2, ...] [WHERE criteria] [WITHIN n unit]
```

Queries Elasticsearch indices.

**Example:**

```sql
FROM my_index WITHIN 2 MINUTES
```

```sql
FROM logs-*, metrics-* WHERE level = 'ERROR' WITHIN 5 MINUTES
```

The `WHERE` compares a `VARCHAR` by its words, not by its whole value as a query does (see
[Known limitations](known_limitations.md#types-and-values)): filter on a `KEYWORD`.

> **`JOIN` is not supported in a search input.** A watcher input maps to a single Elasticsearch
> `search` request over a list of indices — there is no join engine behind it. A `FROM` clause
> containing `JOIN` (or `JOIN UNNEST(...)`) is rejected at parse time:
>
> ```text
> JOIN is not supported in a watcher input (JOIN customers AS c ON o.customer_id = c.id): a watcher
> input can only search one or more indices (FROM index1, index2). Pre-join the sources with a
> MATERIALIZED VIEW and have the watcher search the view.
> ```
>
> Pre-join the sources with a [`MATERIALIZED VIEW`](materialized_views.md) and point the watcher
> at the view instead.

A table alias may be used and is resolved in the `WHERE`, so `FROM orders o WHERE o.status =
'FAILED'` searches index `orders` for documents whose **`status`** field is `FAILED`.

> **Qualifiers are single-index only.** `FROM a, b` is a legitimate multi-index search, but one
> Elasticsearch search applies one query to *every* index it names — it can neither join them nor
> scope a predicate to one of them. A table-qualified column over a multi-index `FROM` is therefore
> rejected, whether it correlates the indices (a join in ANSI-89 clothing) or only looks like
> scoping:
>
> ```sql
> FROM orders o, customers c WHERE o.customer_id = c.id  -- rejected: a join
> FROM orders, refunds WHERE orders.status = 'FAILED'    -- rejected: would filter refunds too
> FROM logs-2025, logs-2024 WHERE level = 'ERROR'        -- fine: no qualifier
> ```

**Generates:**

```json
{
  "input": {
    "search": {
      "request": {
        "indices": ["my_index"],
        "body": {
          "query": {"match_all": {}}
        }
      },
      "timeout": "2m"
    }
  }
}
```

---

#### HTTP Input

HTTP requests can be defined in **two ways**:

##### Option 1: Full URL String

```sql
WITH INPUT method "full_url" [HEADERS (...)] [BODY "body"] [TIMEOUT (...)]
```

**Example:**

```sql
WITH INPUT GET "https://api.example.com:443/data?param=value" 
  HEADERS ("Authorization" = "Bearer token") 
  TIMEOUT (connection = "5s", read = "30s")
```

##### Option 2: Decomposed URL Components

```sql
WITH INPUT method PROTOCOL protocol HOST "hostname" [PORT port] [PATH "path"] [PARAMS (...)] [HEADERS (...)] [BODY "body"] [TIMEOUT (...)]
```

**Example:**

```sql
WITH INPUT GET PROTOCOL https HOST "api.example.com" PORT 443 PATH "/data" 
  PARAMS (param = "value")
  HEADERS ("Authorization" = "Bearer token") 
  TIMEOUT (connection = "5s", read = "30s")
```

**Components:**

| Component         | Required  | Description                                         |
|-------------------|-----------|-----------------------------------------------------|
| `method`          | ✔         | HTTP method: `GET`, `POST`, `PUT`, `DELETE`         |
| URL or `PROTOCOL` | ✔         | Either full URL string or protocol (`http`/`https`) |
| `HOST`            | ✔*        | Hostname (required if using decomposed format)      |
| `PORT`            | ✖         | Port number (default: 80 for http, 443 for https)   |
| `PATH`            | ✖         | URL path                                            |
| `PARAMS`          | ✖         | Query parameters as key-value pairs                 |
| `HEADERS`         | ✖         | HTTP headers as key-value pairs                     |
| `BODY`            | ✖         | Request body (quoted string)                        |
| `TIMEOUT`         | ✖         | Connection and read timeouts                        |

> ⚠️ **Note:** Any other method, `HEAD` included, is refused.

**Generates:**

```json
{
  "input": {
    "http": {
      "request": {
        "scheme": "https",
        "host": "api.example.com",
        "port": 443,
        "method": "get",
        "path": "/data",
        "params": {"param": "value"},
        "headers": {"Authorization": "Bearer token"},
        "connection_timeout": "5s",
        "read_timeout": "30s"
      }
    }
  }
}
```

---

#### Chain Input

```sql
WITH INPUTS name1 [AS] input1, name2 [AS] input2, ...
```

Combines multiple inputs. Each input is named and can reference previous inputs in the chain.

> **Note:** The `AS` keyword is **optional**.

**Example:**

```sql
WITH INPUTS 
  search_data FROM my_index WITHIN 2 MINUTES, 
  http_data GET "https://api.example.com/enrich" 
    HEADERS ("Authorization" = "Bearer token") 
    TIMEOUT (connection = "5s")
```

**Generates:**

```json
{
  "input": {
    "chain": {
      "inputs": [
        {
          "search_data": {
            "search": {
              "request": {
                "indices": ["my_index"],
                "body": {"query": {"match_all": {}}}
              },
              "timeout": "2m"
            }
          }
        },
        {
          "http_data": {
            "http": {
              "request": {
                "scheme": "https",
                "host": "api.example.com",
                "port": 443,
                "method": "get",
                "path": "/enrich",
                "headers": {"Authorization": "Bearer token"},
                "connection_timeout": "5s"
              }
            }
          }
        }
      ]
    }
  }
}
```

---

### Conditions

Conditions determine whether actions should execute.

| Condition Type | Syntax | Description |
|----------------|--------|-------------|
| `ALWAYS` | `ALWAYS DO` | Always triggers actions |
| `NEVER` | `NEVER DO` | Never triggers (useful for testing) |
| Compare | `WHEN path operator value DO` | Compare field to value |
| Compare (date math) | `WHEN path operator date_function DO` | Compare field to date math expression |
| Script | `WHEN SCRIPT '...' ... RETURNS TRUE DO` | Custom Painless condition |

---

#### Always / Never Conditions

```sql
ALWAYS DO
-- actions
END
```

```sql
NEVER DO
-- actions
END
```

---

#### Compare Condition

```sql
WHEN ctx.payload.hits.total > 100 DO
-- actions
END
```

**Supported operators:** `>`, `>=`, `<`, `<=`, `=`, `!=`

**With date math:**

```sql
WHEN ctx.execution_time > DATE_SUB(CURRENT_DATE, INTERVAL 5 DAY) DO
-- actions
END
```

**Generates:**

```json
{
  "condition": {
    "compare": {
      "ctx.execution_time": {
        "gt": "now-5d/d"
      }
    }
  }
}
```

---

#### Script Condition

```sql
WHEN SCRIPT 'ctx.payload.hits.total > params.threshold' 
  USING LANG 'painless' 
  WITH PARAMS (threshold = 10) 
  RETURNS TRUE 
DO
-- actions
END
```

**Generates:**

```json
{
  "condition": {
    "script": {
      "source": "ctx.payload.hits.total > params.threshold",
      "lang": "painless",
      "params": {
        "threshold": 10
      }
    }
  }
}
```

---

### Actions

Actions define what happens when the condition is met.

> **Note:** The `AS` keyword before action definitions is **optional**.

---

#### Logging Action

```sql
action_name [AS] LOG "message" [AT level] [FOREACH "path" LIMIT n]
```

| Component | Required | Description |
|-----------|----------|-------------|
| Message | ✔ | Log message (supports Mustache templates) |
| `AT level` | ✖ | Log level: `DEBUG`, `INFO`, `WARN`, `ERROR` (default: `INFO`) |
| `FOREACH` | ✖ | Path to iterate over |
| `LIMIT` | ✔* | Maximum iterations (required with `FOREACH`) |

**Example:**

```sql
log_action LOG "Alert: {{ctx.payload.hits.total}} errors detected" AT ERROR FOREACH "ctx.payload.hits.hits" LIMIT 500
```

**Generates:**

```json
{
  "actions": {
    "log_action": {
      "foreach": "ctx.payload.hits.hits",
      "max_iterations": 500,
      "logging": {
        "text": "Alert: {{ctx.payload.hits.total}} errors detected",
        "level": "error"
      }
    }
  }
}
```

---

#### Webhook Action

Webhook requests can be defined in **two ways**, similar to HTTP inputs:

##### Option 1: Full URL String

```sql
action_name [AS] WEBHOOK method "full_url" [HEADERS (...)] [BODY "body"] [TIMEOUT (...)] [FOREACH "path" LIMIT n]
```

**Example:**

```sql
webhook_action WEBHOOK POST "https://api.example.com:443/alert?source={{ctx.watch_id}}" 
  HEADERS ("Content-Type" = "application/json") 
  BODY "{\"message\": \"Alert triggered\"}" 
  TIMEOUT (connection = "10s", read = "30s")
```

##### Option 2: Decomposed URL Components

```sql
action_name [AS] WEBHOOK method PROTOCOL protocol HOST "hostname" [PORT port] [PATH "path"] [PARAMS (...)] [HEADERS (...)] [BODY "body"] [TIMEOUT (...)] [FOREACH "path" LIMIT n]
```

**Example:**

```sql
webhook_action WEBHOOK POST PROTOCOL https HOST "api.example.com" PORT 443 PATH "/alert"
  PARAMS (source = "{{ctx.watch_id}}")
  HEADERS ("Content-Type" = "application/json") 
  BODY "{\"message\": \"Alert triggered\"}" 
  TIMEOUT (connection = "10s", read = "30s")
```

| Component         | Required  | Description                                         |
|-------------------|-----------|-----------------------------------------------------|
| Method            | ✔         | HTTP method: `GET`, `POST`, `PUT`, `DELETE`         |
| URL or `PROTOCOL` | ✔         | Either full URL string or protocol                  |
| `HOST`            | ✔*        | Hostname (required if using decomposed format)      |
| `PORT`            | ✖         | Port number                                         |
| `PATH`            | ✖         | URL path                                            |
| `PARAMS`          | ✖         | Query parameters                                    |
| `HEADERS`         | ✖         | HTTP headers as key-value pairs                     |
| `BODY`            | ✖         | Request body (quoted string, supports Mustache)     |
| `TIMEOUT`         | ✖         | Connection and read timeouts                        |
| `FOREACH`         | ✖         | Path to iterate over                                |
| `LIMIT`           | ✔*        | Maximum iterations (required with `FOREACH`)        |

> ⚠️ **Note:** Any other method, `HEAD` included, is refused.

**Generates:**

```json
{
  "actions": {
    "webhook_action": {
      "webhook": {
        "scheme": "https",
        "host": "api.example.com",
        "port": 443,
        "method": "post",
        "path": "/alert",
        "params": {"source": "{{ctx.watch_id}}"},
        "headers": {"Content-Type": "application/json"},
        "body": "{\"message\": \"Alert triggered\"}",
        "connection_timeout": "10s",
        "read_timeout": "30s"
      }
    }
  }
}
```

---

### Complete Examples

#### Monitor with search input and logging

```sql
CREATE OR REPLACE WATCHER high_error_rate AS
  EVERY 5 MINUTES
  FROM logs-* WHERE level = 'ERROR' WITHIN 5 MINUTES
  WHEN ctx.payload.hits.total > 100 DO
  notify LOG "High error rate: {{ctx.payload.hits.total}} errors in the last 5 minutes" AT ERROR
END
```

---

#### Webhook with simple input and script condition

```sql
CREATE OR REPLACE WATCHER threshold_alert AS
  EVERY 1 HOUR
  WITH INPUT (keys = ["server1", "server2", "server3"])
  WHEN SCRIPT 'ctx.payload.keys.size() > params.threshold' 
    USING LANG 'painless' 
    WITH PARAMS (threshold = 2) 
    RETURNS TRUE 
  DO
  alert WEBHOOK POST "https://hooks.example.com/webhook" 
    HEADERS ("Content-Type" = "application/json") 
    BODY "{\"text\": \"Threshold exceeded for {{ctx.payload._value}}\"}" 
    FOREACH "ctx.payload.keys" 
    LIMIT 10
END
```

---

#### Daily report with cron trigger

```sql
CREATE OR REPLACE WATCHER daily_report AS
  AT SCHEDULE '0 0 9 * * ?'
  FROM orders WHERE status = 'completed' WITHIN 1 DAY
  ALWAYS DO
  send_report WEBHOOK POST "https://api.company.com/reports" 
    HEADERS ("Authorization" = "Bearer {{ctx.metadata.api_key}}") 
    BODY "{\"date\": \"{{ctx.execution_time}}\", \"total_orders\": {{ctx.payload.hits.total}}}" 
    TIMEOUT (connection = "10s", read = "60s")
END
```

---

#### Chain input with multiple actions

```sql
CREATE OR REPLACE WATCHER enriched_alert AS
  AT SCHEDULE '0 */15 * * * ?'
  WITH INPUTS 
    alerts FROM alerts-* WHERE severity = 'critical' WITHIN 15 MINUTES,
    context GET PROTOCOL https HOST "api.internal.com" PATH "/context" 
      HEADERS ("X-API-Key" = "secret123")
  WHEN ctx.payload.alerts.hits.total > 0 DO
  log_alert LOG "Critical alerts: {{ctx.payload.alerts.hits.total}}" AT ERROR,
  notify_ops WEBHOOK POST "https://alerting.example.com/alert" 
    HEADERS ("Content-Type" = "application/json") 
    BODY "{\"alerts\": {{ctx.payload.alerts.hits.total}}, \"context\": \"{{ctx.payload.context.environment}}\"}"
END
```

---

## DROP WATCHER

```sql
DROP WATCHER [IF EXISTS] watcher_name;
```

Deletes the watcher and stops its execution.

**Example:**

```sql
DROP WATCHER IF EXISTS high_error_rate;
```

---

## Enrich Policies

Enrich policies allow you to add data from existing indices to incoming documents during ingest.  
This is useful for:

- Adding user profile information to events
- Enriching logs with geo-location data
- Adding product details to order documents

---

### ⚠️ Requirements

- Enrich policies require **Elasticsearch 7.5+**
- The source index must exist before creating the policy
- The policy must be **executed** before it can be used in a pipeline

---

## CREATE ENRICH POLICY

### Syntax

```sql
CREATE [OR REPLACE] ENRICH POLICY policy_name
  [TYPE { MATCH | GEO_MATCH | RANGE }]
  FROM source_index [, source_index2, ...]
  ON match_field
  ENRICH field1, field2, ...
  [WHERE criteria]
```

| Component     | Required  | Description                                 |
|---------------|-----------|---------------------------------------------|
| `policy_name` | ✔         | Unique name for the policy                  |
| `TYPE`        | ✖         | Policy type (default: `MATCH`)              |
| `FROM`        | ✔         | Source index(es) containing enrichment data |
| `ON`          | ✔         | Field used to match documents               |
| `ENRICH`      | ✔         | Fields to add from the source index         |
| `WHERE`       | ✖         | Filter criteria for source documents        |

The `WHERE` of a policy compares a `VARCHAR` by its words, not by its whole value as a query does (see
[Known limitations](known_limitations.md#types-and-values)): filter on a `KEYWORD`.

---

### Policy Types

| Type | Description | Use Case |
|------|-------------|----------|
| `MATCH` | Exact value matching (default) | User IDs, product codes |
| `GEO_MATCH` | Geo-shape matching | Location-based enrichment |
| `RANGE` | Range-based matching | IP ranges, numeric ranges |

---

### Examples

#### Basic match policy (default type)

```sql
CREATE ENRICH POLICY user_enrichment
  FROM users
  ON user_id
  ENRICH name, email, department
```

**Generates:**

```json
{
  "match": {
    "indices": "users",
    "match_field": "user_id",
    "enrich_fields": ["name", "email", "department"]
  }
}
```

---

#### Match policy with WHERE clause

```sql
CREATE OR REPLACE ENRICH POLICY active_user_enrichment
  FROM users
  ON user_id
  ENRICH name, email, department
  WHERE account_status = 'active' AND email_verified = true
```

**Generates:**

```json
{
  "match": {
    "indices": "users",
    "match_field": "user_id",
    "enrich_fields": ["name", "email", "department"],
    "query": {
      "bool": {
        "must": [
          {"term": {"account_status": "active"}},
          {"term": {"email_verified": true}}
        ]
      }
    }
  }
}
```

---

#### Policy with multiple source indices

```sql
CREATE ENRICH POLICY contact_enrichment
  FROM users, customers, partners
  ON contact_id
  ENRICH name, email, company
```

---

#### Geo-match policy

```sql
CREATE ENRICH POLICY geo_enrichment
  TYPE GEO_MATCH
  FROM postal_codes
  ON location
  ENRICH city, region, country, timezone
```

**Generates:**

```json
{
  "geo_match": {
    "indices": "postal_codes",
    "match_field": "location",
    "enrich_fields": ["city", "region", "country", "timezone"]
  }
}
```

---

#### Range policy

```sql
CREATE ENRICH POLICY ip_enrichment
  TYPE RANGE
  FROM ip_ranges
  ON ip_range
  ENRICH network_name, datacenter, owner
```

**Generates:**

```json
{
  "range": {
    "indices": "ip_ranges",
    "match_field": "ip_range",
    "enrich_fields": ["network_name", "datacenter", "owner"]
  }
}
```

---

#### Complex WHERE clause

```sql
CREATE ENRICH POLICY premium_users
  FROM users
  ON user_id
  ENRICH name, email, tier, subscription_end_date
  WHERE status = 'active'
    AND tier IN ('premium', 'enterprise')
    AND created_at > '2023-01-01'
    AND (country = 'US' OR country = 'CA')
```

---

## EXECUTE ENRICH POLICY

After creating an enrich policy, you must **execute** it to create the enrich index.

```sql
EXECUTE ENRICH POLICY policy_name;
```

**Example:**

```sql
EXECUTE ENRICH POLICY user_enrichment;
```

> ⚠️ **Note:** The policy must be re-executed whenever the source index data changes.

---

## DROP ENRICH POLICY

```sql
DROP ENRICH POLICY [IF EXISTS] policy_name;
```

Deletes the enrich policy and its associated enrich index.

**Example:**

```sql
DROP ENRICH POLICY IF EXISTS user_enrichment;
```

---

## Using Enrich Policies in Pipelines

Once an enrich policy is created and executed, use it in an ingest pipeline with the `ENRICH` processor.

### Syntax

```sql
CREATE PIPELINE my_pipeline
WITH PROCESSORS (
    ENRICH (
        policy_name = "user_enrichment",
        field = "user_id",
        target_field = "user_info",
        max_matches = 1,
        ignore_missing = true
    )
)
```

| Option           | Required  | Description                                                   |
|------------------|-----------|---------------------------------------------------------------|
| `policy_name`    | ✔         | Name of the enrich policy                                     |
| `field`          | ✔         | Field in the incoming document to match                       |
| `target_field`   | ✔         | Field to store enrichment data                                |
| `max_matches`    | ✖         | Maximum matching documents (default: 1)                       |
| `ignore_missing` | ✖         | Ignore if match field is missing (default: false)             |
| `override`       | ✖         | Override existing target field (default: true)                |
| `shape_relation` | ✖         | For geo_match: `INTERSECTS`, `DISJOINT`, `WITHIN`, `CONTAINS` |

---

### Complete Example

#### 1. Create source index

```sql
CREATE TABLE users (
  user_id KEYWORD,
  name VARCHAR,
  email VARCHAR,
  department KEYWORD,
  PRIMARY KEY (user_id)
);

INSERT INTO users (user_id, name, email, department) VALUES 
  ('U001', 'Alice Smith', 'alice@example.com', 'Engineering'),
  ('U002', 'Bob Jones', 'bob@example.com', 'Marketing');
```

#### 2. Create enrich policy

```sql
CREATE ENRICH POLICY user_enrichment
  FROM users
  ON user_id
  ENRICH name, email, department;
```

#### 3. Execute the policy

```sql
EXECUTE ENRICH POLICY user_enrichment;
```

#### 4. Create the table

```sql
CREATE TABLE events (
  id INT,
  user_id KEYWORD,
  event_type KEYWORD,
  timestamp TIMESTAMP,
  PRIMARY KEY (id)
);
```

#### 5. Add the enrich processor to the table's pipeline

```sql
ALTER PIPELINE events_ddl_default_pipeline
    ADD PROCESSOR ENRICH (
        policy_name = "user_enrichment",
        field = "user_id",
        target_field = "user",
        max_matches = 1,
        ignore_missing = true
    );
```

#### 6. Insert data

```sql
INSERT INTO events (id, user_id, event_type, timestamp)
VALUES (1, 'U001', 'login', '2025-02-05T10:00:00Z');
```

#### Result

The document is enriched with user data:

```json
{
  "id": 1,
  "user_id": "U001",
  "event_type": "login",
  "timestamp": "2025-02-05T10:00:00Z",
  "user": {
    "user_id": "U001",
    "name": "Alice Smith",
    "email": "alice@example.com",
    "department": "Engineering"
  }
}
```

---

## Index Migration Workflow

### Initial Creation

```sql
CREATE TABLE users (...);
```

Creates:

- index or template
- default pipeline
- mapping + settings
- metadata (PK, defaults, scripts)

---

### Schema Evolution

#### Add a column

```sql
ALTER TABLE users ADD COLUMN last_login TIMESTAMP;
```

#### Modify a column

```sql
ALTER TABLE users ALTER COLUMN name SET OPTIONS (analyzer = 'french');
```

#### Add a STRUCT field

```sql
ALTER TABLE users ALTER COLUMN profile ADD FIELD followers INT;
```

#### Drop a column

```sql
ALTER TABLE users DROP COLUMN old_field;
```

---

### Migration Safety

The Gateway ensures:

- non-destructive updates
- mapping compatibility checks
- pipeline regeneration when needed
- index updates for non-partitioned tables (an `ALTER TABLE` of a partitioned one answers a 404)

---

### Full Replacement (CTAS)

```sql
CREATE OR REPLACE TABLE users AS
SELECT id, name FROM old_users;
```

Steps:

1. infer schema
2. create the new index beside the existing one
3. bulk-copy data
4. put it in the place of the existing one, which a failure before that leaves as it was (see
   [Replacing a table](#replacing-a-table))

---

## Version Compatibility

| Feature              | ES6  | ES7  | ES8  | ES9  |
|----------------------|------|------|------|------|
| Legacy templates     | ✔    | ✔    | ✖    | ✖    |
| Composable templates | ✖    | ✔    | ✔    | ✔    |
| date_index_name      | ✔    | ✔    | ✔    | ✔    |
| Generated scripts    | ✔    | ✔    | ✔    | ✔    |
| STRUCT               | ✔    | ✔    | ✔    | ✔    |
| ARRAY\<STRUCT>       | ✔    | ✔    | ✔    | ✔    |
| Watchers             | ✔    | ✔    | ✔    | ✔    |
| Enrich Policies      | ✖    | ✔*   | ✔    | ✔    |
| Materialized Views   | ✖    | ✔*   | ✔    | ✔    |

\* Enrich policies and materialized views require ES 7.5+

See [Materialized Views](materialized_views.md) for full documentation on materialized views.

---

## Quick Reference

### Watcher Syntax Summary

```sql
CREATE [OR REPLACE] WATCHER name AS
  -- Trigger (required)
  EVERY n {MILLISECONDS|SECONDS|MINUTES|HOURS|DAYS|WEEKS|MONTHS|YEARS}
  | AT SCHEDULE 'cron'
  
  -- Input (required: on Elasticsearch 8, a statement without one fails)
  WITH INPUT (key = value, ...)
  | FROM index [WHERE criteria] [WITHIN n unit]
  | WITH INPUT method "url" [HEADERS (...)] [BODY "..."] [TIMEOUT (...)]
  | WITH INPUT method PROTOCOL scheme HOST "host" [PORT n] [PATH "path"] [PARAMS (...)] [HEADERS (...)] [BODY "..."] [TIMEOUT (...)]
  | WITH INPUTS name [AS] input, name [AS] input, ...
  
  -- Condition (required)
  NEVER DO | ALWAYS DO
  | WHEN path op value DO
  | WHEN SCRIPT '...' USING LANG '...' WITH PARAMS (...) RETURNS TRUE DO
  
  -- Actions (at least one, AS is optional)
  name [AS] LOG "message" [AT level] [FOREACH "path" LIMIT n]
  | name [AS] WEBHOOK method "url" [HEADERS (...)] [BODY "..."] [TIMEOUT (...)] [FOREACH "path" LIMIT n]
  | name [AS] WEBHOOK method PROTOCOL scheme HOST "host" [PORT n] [PATH "path"] [PARAMS (...)] [HEADERS (...)] [BODY "..."] [TIMEOUT (...)] [FOREACH "path" LIMIT n]
  [, ...]
END
```

**Supported HTTP methods:** `GET`, `POST`, `PUT`, `DELETE`

### Enrich Policy Syntax Summary

```sql
-- Create policy
CREATE [OR REPLACE] ENRICH POLICY name
  [TYPE {MATCH|GEO_MATCH|RANGE}]
  FROM source_index [, source_index2, ...]
  ON match_field
  ENRICH field1, field2, ...
  [WHERE criteria]

-- Execute policy (required before use)
EXECUTE ENRICH POLICY name;

-- Drop policy
DROP ENRICH POLICY [IF EXISTS] name;

-- Show policy
SHOW ENRICH POLICY name;
```

---

[Back to index](README.md)