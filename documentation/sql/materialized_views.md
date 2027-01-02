[Back to index](README.md)

# Materialized Views — SQL Gateway for Elasticsearch

---

## Introduction

Materialized views provide **precomputed, automatically refreshed query results** stored as Elasticsearch indices. They are ideal for:

- **Denormalizing joins** — flatten data from multiple indices into a single queryable index
- **Precomputing aggregations** — store GROUP BY results for fast dashboard queries
- **Enriching data** — combine lookup data with transactional data
- **Computed columns** — add scripted fields to the materialized result

Unlike regular views, materialized views persist their results and refresh automatically at a configurable interval.

---

## Architecture

Under the hood, a materialized view translates into a pipeline of Elasticsearch primitives:

| SQL Concept             | Elasticsearch Primitive                                           |
|-------------------------|-------------------------------------------------------------------|
| Source tables            | Source indices                                                   |
| JOIN                    | Enrich policies + ingest pipelines                                |
| Computed columns        | Script processors in ingest pipelines                             |
| Continuous refresh      | Transforms (latest mode) with configurable frequency              |
| Aggregations (GROUP BY) | Transforms (pivot mode)                                          |
| Auto-refresh watcher    | Watcher (re-executes enrich policies on source data changes)      |

### Deployment Sequence

When a materialized view is created, the engine deploys artifacts in this order:

1. **Alter source schemas** — add an ingest timestamp (`_last_updated`) to a source table that has none
2. **Create intermediate indices** — changelog indices, enriched indices, final view index
3. **Preload changelogs** — copy existing data into changelog indices
4. **Create enrich policies** — define lookup enrichment from source indices
5. **Create watcher** — schedule automatic re-execution of enrich policies
6. **Execute enrich policies** — build initial enrich indices
7. **Create ingest pipelines** — define enrichment + computed field processors
8. **Create transforms** — changelog, enrichment, computed fields, aggregation
9. **Start transforms** — sequentially, with checkpoint waits between groups
10. **Save metadata** — persist MV definition for SHOW/DESCRIBE/DROP

Rollback is automatic on deployment failure.

The statement answers once the view is deployed, and the waits of step 9 take most of the time: about
30 seconds for a view over one table with the default options, 12 seconds with `REFRESH EVERY 8 SECONDS
WITH (delay = '1s')`, and more with a `JOIN`. The REPL stops waiting after 30 seconds: run `timeout 120`
in the session before you create a view.

---

## Table of Contents

- [CREATE MATERIALIZED VIEW](#create-materialized-view)
- [DROP MATERIALIZED VIEW](#drop-materialized-view)
- [REFRESH MATERIALIZED VIEW](#refresh-materialized-view)
- [DESCRIBE MATERIALIZED VIEW](#describe-materialized-view)
- [SHOW MATERIALIZED VIEW](#show-materialized-view)
- [SHOW CREATE MATERIALIZED VIEW](#show-create-materialized-view)
- [SHOW MATERIALIZED VIEW STATUS](#show-materialized-view-status)
- [SHOW MATERIALIZED VIEWS](#show-materialized-views)
- [Complete Example](#complete-example)
- [Version Compatibility](#version-compatibility)
- [Limitations](#limitations)
- [Quick Reference](#quick-reference)

---

## CREATE MATERIALIZED VIEW

### Syntax

```sql
CREATE MATERIALIZED VIEW [IF NOT EXISTS] view_name
[REFRESH EVERY interval time_unit]
[WITH (option = value [, ...])]
AS select_statement
```

`OR REPLACE` is a **separate form**, and it does **not** accept `IF NOT EXISTS` — the parser rejects
`CREATE OR REPLACE MATERIALIZED VIEW IF NOT EXISTS ...`:

```sql
CREATE OR REPLACE MATERIALIZED VIEW view_name
[REFRESH EVERY interval time_unit]
[WITH (option = value [, ...])]
AS select_statement
```

The clause order is fixed: `REFRESH EVERY` comes **before** `WITH (...)`. The reverse order is
rejected.

`view_name` may be written bare (`orders_mv`), double-quoted (`"orders_mv"`) or back-quoted
(`` `orders_mv` ``) — all three name the same view.

> ⚠️ A **qualifier** is not interpreted, and the two spellings are **not** equivalent. The parser
> records a *quoted* qualifier without making it part of the name, so
> `CREATE MATERIALIZED VIEW "analytics"."orders_mv"` creates the view **`orders_mv`**; a *bare*
> dotted name is a single legal index name, so `CREATE MATERIALIZED VIEW analytics.orders_mv`
> creates the view **`analytics.orders_mv`**. The two statements create two different indices.

| Component          | Required | Description                                                    |
|--------------------|----------|----------------------------------------------------------------|
| `view_name`        | Yes      | Unique name for the materialized view                          |
| `OR REPLACE`       | No       | Replace existing view (drops and recreates artifacts). Cannot be combined with `IF NOT EXISTS`. With the same `SELECT` it does nothing, even when `REFRESH EVERY` or `WITH` differ. A new definition that is refused, or whose source tables cannot be loaded, leaves the existing view in place; a failure while deploying the new definition comes after the existing view has been dropped |
| `IF NOT EXISTS`    | No       | Skip creation if view already exists. Accepted only on `CREATE MATERIALIZED VIEW`, never after `OR REPLACE` |
| `REFRESH EVERY`    | No       | Automatic refresh interval (default: engine-defined)           |
| `WITH (...)`       | No       | Additional options (see below)                                 |
| `AS select`        | Yes      | The SELECT query defining the view                             |

### Refresh Interval

The `REFRESH EVERY` clause controls how frequently transforms check for new data.

```sql
REFRESH EVERY 30 SECONDS
REFRESH EVERY 5 MINUTES
REFRESH EVERY 1 HOUR
```

**Supported time units:** `MILLISECOND(S)`, `SECOND(S)`, `MINUTE(S)`, `HOUR(S)`, `DAY(S)`, `WEEK(S)`, `MONTH(S)`, `YEAR(S)`

> ⚠️ Unlike every other keyword in the dialect, the **unit is case-sensitive** and must be upper
> case, and the whitespace between the number and the unit is required: `REFRESH EVERY 30 seconds`
> and `REFRESH EVERY 30SECONDS` are both rejected, while `refresh every 30 SECONDS` is accepted.

### Options

| Option          | Type     | Description                                              | Example     |
|-----------------|----------|----------------------------------------------------------|-------------|
| `delay`         | Interval | Delay before processing new data (allows late arrivals)  | `'5s'`      |
| `user_latency`  | Interval | Maximum acceptable query latency for users               | `'1s'`      |

```sql
WITH (delay = '5s', user_latency = '1s')
```

---

### Single-table Materialized View (no JOIN)

A materialized view over a **single table is supported**. With no JOIN there is no enrichment chain:
the engine generates exactly **one** transform, reading the source table and writing the view index,
applying the `WHERE`, `GROUP BY` and aggregations of the definition. A `SELECT` that also computes a
column (`UPPER(name) AS name_upper`) adds a transform and an ingest pipeline before it.

```sql
CREATE MATERIALIZED VIEW large_orders_mv
REFRESH EVERY 30 SECONDS
AS
SELECT id, amount, status, created_at
FROM orders
WHERE amount > 1000;
```

This creates:
- One transform (source → view) — no changelog transform, no enrich policy, no ingest pipeline
- **No watcher** — nothing needs re-executing on a schedule, so a single-table view never touches
  Watcher at all and needs no automatic refresh (see
  [Watcher Dependency and Elasticsearch Licensing](#watcher-dependency-and-elasticsearch-licensing))
- The view index `large_orders_mv`

A single-table view whose `SELECT` has no `WHERE`, no `GROUP BY` and no aggregation is also accepted
when it computes no column (see [Limitations](#limitations)) — it materialises the projected columns of
the source table.

#### Minimum refresh interval

When `REFRESH EVERY` is given **without** an explicit `delay`, the engine derives the per-transform
delay from the frequency. Every transform must be able to run twice per refresh, so:

```
REFRESH EVERY  ≥  2 × (number of transforms) × 10 seconds
```

| View shape | Transforms | Minimum `REFRESH EVERY` |
|---|---|---|
| Single table (no JOIN) | 1 | 20 seconds |
| Single table + `WHERE` + computed columns | 2 (computed-fields + final) | 40 seconds |
| One JOIN + `WHERE` | 3 (changelog + enrichment + final) | 60 seconds |
| One JOIN + `WHERE` + computed columns | 4 (+ computed-fields) | 80 seconds |

Below that the statement is rejected with *"Calculated delay (N seconds) is too small … Minimum
required frequency: M seconds"*. Supply an explicit `WITH (delay = '…')` to use a shorter frequency —
the delay you give is then used as-is, subject only to `delay × 2 × transforms ≤ frequency`.

---

### Materialized View with JOIN

```sql
CREATE OR REPLACE MATERIALIZED VIEW orders_with_customers_mv
REFRESH EVERY 8 SECONDS
WITH (delay = '1s', user_latency = '1s')
AS
SELECT
  o.id,
  o.amount,
  c.name AS customer_name,
  c.email,
  c.department.zip_code AS customer_zip,
  UPPER(c.name) AS customer_name_upper,
  COALESCE(
    NULLIF(o.createdAt, DATE_PARSE('2025-09-11', '%Y-%m-%d') - INTERVAL 2 DAY),
    CURRENT_DATE
  ) AS effective_date
FROM orders AS o
JOIN customers AS c ON o.customer_id = c.id
WHERE o.status = 'completed';
```

This creates:
- A changelog transform to track changes in `customers`, the joined table
- An enrich policy on `customers` matching on `id`
- An ingest pipeline with enrich processor + script processors for computed columns
- An enrichment transform to apply the pipeline
- A compute fields transform (if scripted columns exist)
- The final materialized view index `orders_with_customers_mv`

---

### Materialized View with Aggregations

```sql
CREATE OR REPLACE MATERIALIZED VIEW orders_by_city_mv
AS
SELECT
  c.city,
  c.country,
  COUNT(*) AS order_count,
  SUM(o.amount) AS total_amount,
  AVG(o.amount) AS avg_amount,
  MAX(o.amount) AS max_amount
FROM orders o
JOIN customers c ON o.customer_id = c.id
WHERE o.status = 'completed'
GROUP BY c.city, c.country
HAVING SUM(o.amount) > 10000
ORDER BY total_amount DESC
LIMIT 100;
```

When a `GROUP BY` clause is present, the engine generates an additional **pivot transform** for the aggregation step.

The `LIMIT` of a view's definition is recorded with it, but the view stores **every** group: limit
the rows when you query the view. An `OFFSET` of groups is refused by name, for the same reason.

A view grouped by an **expression** — `SELECT YEAR(o.created_at) AS y, COUNT(*) AS n … GROUP BY
YEAR(o.created_at)`, or `GROUP BY y`, or `GROUP BY 1` — stores one row per group, keyed by the
`SELECT` alias. Its key column is declared with the type its expression reports: `BIGINT` for
`YEAR`, `MONTH`, `DAY` and the other date parts, the column's own type for `ABS`, and `VARCHAR` with
a `keyword` sub-field for `UPPER` and the other string functions. A view grouped by an aliased
column (`SELECT c.city AS town, COUNT(*) … GROUP BY town`, `GROUP BY c.city` or the ordinal) stores
the key under its alias, over one table or a JOIN. *Since engine `0.26.0` with community-extensions
`0.3.5`*, a view over one table or only `LEFT JOIN`s stores the `NULL` group its query answers, on
Elasticsearch 7.10 or later: see [Limitations](#limitations).
A `SUM` column is declared `BIGINT` over an integer column and `DOUBLE` over a
`REAL` or a `DOUBLE` column (*since engine `0.25.0`*; see [Aggregate functions](functions_aggregate.md)).

A `HAVING` in a view is more constrained than a `HAVING` in a `SELECT` — most importantly, every aggregate it reads must be published in the `SELECT` list **with an alias**, as `SUM(o.amount) AS total_amount` is above. See [HAVING in a materialized view](#having-in-a-materialized-view).

### Column types

*Since engine `0.25.0`*, a view declares each column of its `SELECT` list with the type a query of
its definition reports — the type `DESCRIBE` gives that column of the view's `SELECT` — over a
single table, and table by table over a JOIN, with two exceptions:

- A column keeps the type of its source mapping where that type says more: a `KEYWORD` or `TEXT`
  column, which a query reports as `VARCHAR`, is stored as `KEYWORD` or `TEXT`.
- A computed column (`UPPER(c.name) AS customer_name_upper`) keeps the type its script writes.

A per-group calculation over aggregates is declared with the type the query reports: a `DATEDIFF`
is a `BIGINT` (a view created before `0.25.0` declared it `DOUBLE`; the values are the same).

`DESCRIBE MATERIALIZED VIEW` reports the declared types. A query over the view reports a query's
types, as over any table: `VARCHAR` for a `KEYWORD` or `TEXT` column.

The view's `WHERE`, its `HAVING` and its per-group calculations read the definition with the source
tables' types, as a query does: a `BOOLEAN` column compared for equality with a number column
(`b = n`, `b <> n`) is answered, where it was refused (HTTP 400) before `0.25.0`. The transform
still applies some conditions differently from a query: see [Limitations](#limitations).

A view created before `0.25.0` keeps the types it was created with: a `CREATE OR REPLACE` with the
same definition leaves it as it is, and `DROP MATERIALIZED VIEW` followed by `CREATE` re-types it.

---

## DROP MATERIALIZED VIEW

### Syntax

```sql
DROP MATERIALIZED VIEW [IF EXISTS] view_name;
```

Drops the materialized view and all associated artifacts:
- Transforms (changelog, enrichment, compute, aggregate)
- Intermediate indices
- Ingest pipelines
- Enrich policies
- Watchers (enrich policy auto-refresh)

*Since community-extensions `0.3.5`*, a `DROP` that stopped half-way can be run again, and a view one of
whose transforms no longer exists is dropped.

**Example:**

```sql
DROP MATERIALIZED VIEW IF EXISTS orders_with_customers_mv;
```

---

## REFRESH MATERIALIZED VIEW

### Syntax

```sql
REFRESH MATERIALIZED VIEW [IF EXISTS] view_name [WITH SCHEDULE NOW];
```

Forces an immediate refresh of the materialized view by:
1. Refreshing changelog indices
2. Re-executing enrich policies

| Option               | Description                                        |
|----------------------|----------------------------------------------------|
| `IF EXISTS`          | Skip if view does not exist                        |
| `WITH SCHEDULE NOW`  | Accepted, and has no effect                        |

The view's transforms are not started by this statement: they run on the view's own schedule
(`REFRESH EVERY`). The rows of the `FROM` table written from then on read the refreshed data; a row
already stored keeps its joined values (see [Limitations](#limitations)).

**Example:**

```sql
REFRESH MATERIALIZED VIEW orders_with_customers_mv;
```

---

## DESCRIBE MATERIALIZED VIEW

### Syntax

```sql
DESCRIBE MATERIALIZED VIEW view_name;
```

Returns the schema of the materialized view index, showing columns, types, nullability, and other
metadata. The types are the ones the view declares (see [Column types](#column-types)).

Besides the `SELECT` items, the index of a view with a `JOIN` and no `GROUP BY` holds the other columns
of its `FROM` table, whether the view reads them or not (here `customer_id`, `status` and `createdAt`),
the `keyword` sub-field of each text column copied from a joined table (here `customer_name` and
`email`), and `_last_updated`, the time of the last write. A `SELECT *` over the view returns them all,
but the sub-fields.
*Since community-extensions `0.3.5`*, a view with a `GROUP BY` holds no column that only its `WHERE`
reads; in the others, such a column takes the name `<alias>_<column>` when another column has its own:
`c_id` for a `WHERE c.id IS NOT NULL` here.

**Example:**

```sql
DESCRIBE MATERIALIZED VIEW orders_with_customers_mv;
```

| Field                   | Type      | Null | Key | Default             | Comment                                      | Script                    | Extra |
|-------------------------|-----------|------|-----|---------------------|----------------------------------------------|---------------------------|-------|
| `_last_updated`         | TIMESTAMP | no   |     | `_ingest.timestamp` | Last update timestamp                        |                           | ()    |
| `amount`                | DOUBLE    | yes  |     | NULL                |                                              |                           | ()    |
| `createdAt`             | DATE      | yes  |     | NULL                |                                              |                           | ()    |
| `customer_id`           | INT       | yes  |     | NULL                |                                              |                           | ()    |
| `customer_name`         | VARCHAR   | yes  |     | NULL                | Enriched from customers.name                 |                           | ()    |
| `customer_name.keyword` | KEYWORD   | yes  |     | NULL                | Keyword multi-field for aggregations         |                           | ()    |
| `customer_name_upper`   | VARCHAR   | yes  |     | NULL                | Computed: UPPER(customer_name)               | `UPPER(customer_name)`    | ()    |
| `customer_zip`          | KEYWORD   | yes  |     | NULL                | Enriched from customers.department.zip_code  |                           | ()    |
| `effective_date`        | DATE      | yes  |     | NULL                | Computed: COALESCE(NULLIF(createdAt, …), …)  | `COALESCE(NULLIF(createdAt, DATE_PARSE('2025-09-11', '%Y-%m-%d') - INTERVAL 2 DAY), CURRENT_DATE)` | ()    |
| `email`                 | VARCHAR   | yes  |     | NULL                | Enriched from customers.email                |                           | ()    |
| `email.keyword`         | KEYWORD   | yes  |     | NULL                | Keyword multi-field for aggregations         |                           | ()    |
| `id`                    | INT       | yes  | PRI | NULL                |                                              |                           | ()    |
| `status`                | KEYWORD   | yes  |     | NULL                |                                              |                           | ()    |

---

## SHOW MATERIALIZED VIEW

### Syntax

```sql
SHOW MATERIALIZED VIEW view_name;
```

Returns metadata about the materialized view including its definition, refresh configuration, transform details, and step information.

**Example:**

```sql
SHOW MATERIALIZED VIEW orders_with_customers_mv;
```

---

## SHOW CREATE MATERIALIZED VIEW

### Syntax

```sql
SHOW CREATE MATERIALIZED VIEW view_name;
```

Returns the normalized SQL statement that would recreate the materialized view.

**Example:**

```sql
SHOW CREATE MATERIALIZED VIEW orders_with_customers_mv;
```

Returns:

```sql
CREATE OR REPLACE MATERIALIZED VIEW orders_with_customers_mv REFRESH EVERY 8 SECONDS WITH (delay = '1s', user_latency = '1s') AS SELECT o.id, o.amount, c.name AS customer_name, c.email FROM orders AS o JOIN customers AS c ON o.customer_id = c.id WHERE o.status = 'completed'
```

The statement is rendered from the stored definition, not replayed verbatim: clauses come back in
canonical order and on one line. It is itself accepted by the parser, so it can be run against
another cluster as-is.

---

## SHOW MATERIALIZED VIEW STATUS

### Syntax

```sql
SHOW MATERIALIZED VIEW STATUS view_name;
```

Returns the runtime status of all transforms backing the materialized view, including:
- Transform state (`STARTED`, `STOPPED`, `FAILED`)
- Documents processed and indexed
- Index failures and search failures
- Last checkpoint number
- Operations behind
- Processing time

**Example** (some of the columns; `transform_id` names the transform of each step):

```sql
SHOW MATERIALIZED VIEW STATUS orders_with_customers_mv;
```

| step_number | source_table | target_table                             | state   | documents_processed | documents_indexed | last_checkpoint |
|-------------|--------------|------------------------------------------|---------|---------------------|-------------------|-----------------|
| 1           | customers    | orders_with_customers_mv_step1_changelog | STARTED | 0                   | 0                 | 1               |
| 2           | orders       | orders_with_customers_mv_step2_enriched  | STARTED | 3                   | 3                 | 1               |
| 3           | orders_with_customers_mv_step2_enriched | orders_with_customers_mv_step3_computed | STARTED | 3 | 3 | 1               |
| 4           | orders_with_customers_mv_step3_computed | orders_with_customers_mv                | STARTED | 2 | 2 | 1               |

---

## SHOW MATERIALIZED VIEWS

### Syntax

```sql
SHOW MATERIALIZED VIEWS;
```

> ⚠️ **Not implemented today.** The statement parses, and the Materialized Views extension claims it,
> but the extension has no branch for the plural form and answers
> `400 Unsupported statement for Materialized Views extension`. Until that is implemented, inspect a
> view you can name with [`SHOW MATERIALIZED VIEW <name>`](#show-materialized-view).

---

## Complete Example

This example demonstrates a full materialized view workflow: creating source tables, loading data, creating the view, and querying it.

### 1. Create source tables

```sql
CREATE TABLE IF NOT EXISTS orders (
  id INT NOT NULL,
  customer_id INT NOT NULL,
  amount DOUBLE,
  status KEYWORD DEFAULT 'pending',
  items ARRAY<STRUCT> FIELDS (
    product_id INT,
    quantity INT,
    price DOUBLE
  ),
  createdAt TIMESTAMP DEFAULT _ingest.timestamp,
  PRIMARY KEY (id)
);

CREATE TABLE IF NOT EXISTS customers (
  id INT NOT NULL,
  name VARCHAR,
  email KEYWORD,
  department STRUCT FIELDS (
    name VARCHAR,
    zip_code KEYWORD
  ),
  PRIMARY KEY (id)
);
```

### 2. Load data

```sql
COPY INTO orders FROM '/data/orders.json' FILE_FORMAT = 'JSON';
COPY INTO customers FROM '/data/customers.json' FILE_FORMAT = 'JSON';
```

### 3. Create the materialized view

```sql
CREATE OR REPLACE MATERIALIZED VIEW orders_with_customers_mv
REFRESH EVERY 8 SECONDS
WITH (delay = '1s', user_latency = '1s')
AS
SELECT
  o.id,
  o.amount,
  c.name AS customer_name,
  c.email,
  c.department.zip_code AS customer_zip,
  UPPER(c.name) AS customer_name_upper,
  COALESCE(
    NULLIF(o.createdAt, DATE_PARSE('2025-09-11', '%Y-%m-%d') - INTERVAL 2 DAY),
    CURRENT_DATE
  ) AS effective_date
FROM orders AS o
JOIN customers AS c ON o.customer_id = c.id
WHERE o.status = 'completed';
```

### 4. Inspect the view

```sql
-- View the schema
DESCRIBE MATERIALIZED VIEW orders_with_customers_mv;

-- View the normalized SQL
SHOW CREATE MATERIALIZED VIEW orders_with_customers_mv;

-- Check transform status
SHOW MATERIALIZED VIEW STATUS orders_with_customers_mv;

-- View associated enrich policies
SHOW ENRICH POLICIES;
SHOW ENRICH POLICY orders_with_customers_mv_step1_policy;

-- View associated watchers
SHOW WATCHERS;
SHOW WATCHER STATUS auto_refresh_orders_with_customers_mv_enrich_policies;
```

### 5. Query the materialized view

Once the transforms have completed their first checkpoint, the materialized view can be queried like a regular table:

```sql
SELECT * FROM orders_with_customers_mv
WHERE customer_name = 'Alice'
ORDER BY amount DESC
LIMIT 10;
```

### 6. Force a refresh

```sql
REFRESH MATERIALIZED VIEW orders_with_customers_mv;
```

### 7. Drop the view

```sql
DROP MATERIALIZED VIEW IF EXISTS orders_with_customers_mv;
```

---

## Version Compatibility

| Feature                  | ES6 | ES7  | ES8 | ES9 |
|--------------------------|-----|------|-----|-----|
| Materialized Views       | No  | Yes* | Yes | Yes |

\* Requires Elasticsearch 7.5+ (transforms and enrich policies)

---

## Limitations

| Limitation                                  | Details                                                              |
|---------------------------------------------|----------------------------------------------------------------------|
| **`HAVING`**                                | More constrained than in a `SELECT`: every aggregate the clause reads must be published in the `SELECT` list with an alias, and it cannot filter on a grouping key (see below) |
| **`LIMIT` / `OFFSET`**                      | A `LIMIT` in the definition is only recorded: the view stores every row or group. An `OFFSET` of groups is refused by name. |
| **A `GROUP BY` key the view cannot compute** | A key whose function the engine does not script — `DATE_TRUNC` with an interval, `DATE_FORMAT`, … — is refused at creation, naming the key and its expression. So is a view whose aggregation would never write one of its key columns. |
| **The `NULL` group**                         | *Since engine `0.26.0` with community-extensions `0.3.5`* a view that reads one table or only `LEFT JOIN`s stores the `NULL` group its query answers (see [GROUP BY and HAVING](dql_statements.md#group-by-and-having)), on Elasticsearch 7.10 or later. With an `INNER JOIN` (a plain `JOIN` is one), or below Elasticsearch 7.10, a group whose key is `NULL` is not stored. |
| **A comparison only a query converts**      | *Since engine `0.25.0`* a query compares a text column with a number by converting the text (see [Comparing values of different types](operators.md#comparing-values-of-different-types)). A view keeps the earlier refusal where the comparison runs as a script — a computed column or `GROUP BY` key (`NULLIF(k, 0)`, `CASE WHEN k = 0 …` over a `KEYWORD` or `TEXT` column `k`), or a `WHERE` that compares the text column with a number column (`WHERE k = n`): the view is refused at creation with HTTP 400 and the engine's type message, for example *"NULLIF(k, 0) compares KEYWORD with BIGINT: NULLIF requires two arguments of comparable types, so cast one of them"*, before anything is created. Without the refusal, a view grouped by `CASE WHEN k = 0 …` stored a wrong group, without an error. A text column compared with a literal (`WHERE k = 0`) runs as before. |
| **A `BOOLEAN` ordered against a number in `WHERE`** | Measured on Elasticsearch `8.x`: `WHERE b > 0` over a `BOOLEAN` column `b` fails as a query too, with HTTP 400 *"Can't parse boolean value [0]"*; a view whose `WHERE` reads it fails at creation with HTTP 500 — *"Failed to deploy materialized view artifacts: Deployment failed and rolled back: …"* — and the deployment is rolled back. |
| **The clock in `WHERE`**                    | A `WHERE` condition that compares with the clock inside a script — `DATEDIFF(CURRENT_DATE, created_at) > 0` — is refused at creation with HTTP 400, naming the condition, before anything is created: the view would compare every document with the instant it was created. A condition Elasticsearch runs as date math — `created_at < CURRENT_DATE` — is accepted, and the creation answers a warning (*since community-extensions `0.3.5`*): the view re-checks a row only when it changes, so rows are not added or removed as time passes. In both cases, apply the condition when querying the view. |
| **A view created by an earlier version**    | It keeps what it deployed, such as groups without their `NULL` group, a `WHERE` that compares a `VARCHAR` by its words (before engine `0.26.0`), or a joined column stored with its table's `DEFAULT` (before community-extensions `0.3.5`). Drop the view and create it again. |
| **A view that neither filters nor groups**  | A view over one table that computes a column (`SELECT id, UPPER(name) AS name_upper FROM customers`), and a JOIN view that computes none, are refused without a `WHERE` or a `GROUP BY` (*"Columns without lineage in …"*), before anything is created. Add a `WHERE` every row meets: `WHERE id IS NOT NULL`. |
| **Every table needs its schema**             | A view one of whose tables has no schema under its index name is refused: *"Materialized view v cannot be typed: no schema was loaded for table t."* |
| **The name of a view**                      | In lower case, as the name of an index. *Since community-extensions `0.3.5`* a view whose name is already the name of a table is refused with HTTP 400, and the table is untouched; earlier versions deleted the table. |
| **The names of what a view creates**        | *Since community-extensions `0.3.5`* each step of a new view, or of one created again, is named after the view and the number `SHOW MATERIALIZED VIEW STATUS` shows: `<view>_step<N>_<kind>`, the kind being `changelog`, `enriched`, `computed`, `final`, `pipeline` or `policy`. When the name of the view is too long, or holds a character Elasticsearch does not take there, these names hold its beginning and a short hash of the whole. Leave the names that begin with `<view>_step` to the view: one whose transform or index already exists and is not its own is refused with HTTP 400. A deployed view keeps the names it has. |
| **A table without an ingest timestamp**      | The first view that reads such a table adds a column to it, `_last_updated TIMESTAMP DEFAULT _ingest.timestamp`, and fills it for the rows already there: the table is reindexed, once ([in engine `0.26.0` and earlier, its computed columns are computed again](known_limitations.md#an-alter-table-that-reindexes-changes-the-stored-rows)). Declare a column with `DEFAULT _ingest.timestamp` when you create the table to avoid it, and pause the writes to the table while the first view is created if it has none. |
| **UNNEST JOIN**                             | Not supported in materialized views                                  |
| **`RIGHT JOIN` / `FULL OUTER JOIN`**        | Not supported (see below). Use `LEFT JOIN` with swapped table order. |
| **Aggregates need a `GROUP BY`**             | A view that selects an aggregate — a window function, a percentile or a standard deviation included — without a `GROUP BY`, or whose `GROUP BY` reaches none of the tables it reads (a `CROSS JOIN`ed table, or an alias of a table joined more than once that the view does not read: only one alias of such a table is read), is refused at creation: a materialized view computes aggregates per `GROUP BY` group, and without one it would store the source rows and none of the aggregates. The refusal names each aggregate the view would not store: compute it with a query instead. A window function is not stored because its value depends on the other rows of its partition, while a view rewrites a row only when that row changes: compute the window in a query on the view (`SELECT id, SUM(amount) OVER (PARTITION BY status) AS total FROM orders_mv`). Known limitation: beside a `GROUP BY`, a window over a metric aggregate — `SUM(amount) OVER (PARTITION BY status) … GROUP BY city` — is not refused, and the view stores the group's own `SUM(amount)`. *Since engine `0.26.0`* a view that selects a column beside an aggregate without a `GROUP BY` is refused earlier, by the SQL engine itself, with HTTP 400 and the engine's message, which names the columns and the first aggregate, even one nested in an expression — for example *"Non-aggregated fields city cannot be selected beside the aggregate COUNT(\*) without GROUP BY: add a GROUP BY, or write the aggregate as a window in a query on the view"*. Known limitation: when no column is selected beside it, an aggregate nested inside a function or an expression, such as `ROUND(AVG(amount), 2)` or `SUM(amount) / COUNT(*)`, is not detected — the refusal does not name it, and does not refuse a view whose only aggregates are nested this way. |
| **Aggregates of an expression**             | An aggregate whose operand is an expression rather than a column — `MAX(DATE_TRUNC(created_at, MONTH))`, `SUM(CAST(amount AS INT))`, `COUNT(UPPER(name))` — is refused at creation: a materialized view aggregates a column as it is stored, so it would compute `MAX(created_at)`, `SUM(amount)` and `COUNT(*)` in their place. A `CAST` to the column's own declared type (`SUM(CAST(amount AS DOUBLE))` over a `DOUBLE` column, and the `::`, `TRY_CAST` and `CONVERT` spellings) is the column itself, and is accepted, except under a window; a cast to another type is refused. Compute it with a query instead. |
| **One column per aggregate**                | Two aggregates that would produce the same column name — typically unaliased, `COUNT(x), COUNT(DISTINCT x)` or `SUM(amount), MAX(amount)` — are refused at creation; give each its own alias (`COUNT(x) AS n, COUNT(DISTINCT x) AS n_distinct`). The refusal proposes aliases only for the aggregates the view would store under them, and names the others — for example a window function, a percentile, or an aggregate of a field of a `STRUCT` column — to be computed with a query. A `COUNT(*)` is one of the aggregates a view stores, so the refusal proposes an alias for it too. |
| **Aggregates over one table**               | *Since community-extensions `0.3.5`* a view that groups the one table it reads stores the aggregates of its columns: `SELECT city, SUM(amount) AS total FROM orders GROUP BY city`. Earlier versions refuse it (*"Columns without lineage in …"*) unless the view also computes a column. Still refused in such a view, with that message: `COUNT` of a `VARCHAR` / `TEXT` column (Elasticsearch has no field data for it: count a `KEYWORD`), any other aggregate of a text value, `MIN` / `MAX` of a `BOOLEAN` or of a date column declared with a `format` of its own, an aggregate of a `STRUCT` or of one of its fields, and a window over a column beside the `GROUP BY`. |
| **Quota limits**                            | Community: 1 view · Pro: 50 · Enterprise: unlimited                 |
| **Watcher dependency (ES license)**         | Automatic enrich policy re-execution relies on Elasticsearch Watcher, which the free Basic license does not include. The view is still created and `REFRESH MATERIALIZED VIEW` still works (see below) |
| **Eventual consistency**                    | Data is eventually consistent based on refresh frequency and delay   |
| **Join cardinality**                        | JOINs use enrich policies which match on a single field              |
| **Changes a view does not follow**          | A view re-reads a row only when the row is written again with a new ingest timestamp, and it never deletes a row. So a SQL `UPDATE` of a source row does not reach the view (an `INSERT` of the row under its primary key does); a row that stops matching the view's `WHERE` stays in it, and in its group's counts; and a row stored before the joined row it needs keeps `NULL` in the joined columns, even after `REFRESH MATERIALIZED VIEW`. To bring the view up to date, drop it and create it again. |
| **`INNER JOIN` without a match**            | A row of the main table with no matching joined row is stored, with `NULL` in the joined columns, as a `LEFT JOIN` would, and counted by `COUNT(*)`. Add a condition on the joined key to leave it out, `WHERE c.id IS NOT NULL` (*since community-extensions `0.3.5`*). |
| **Columns of the same name in two joined tables** | A view can store or aggregate the other table's column when both tables have one of that name, for example `SELECT d.v, SUM(f.v) … GROUP BY d.v`. Its `WHERE` reads the right one (*since community-extensions `0.3.5`*). Rename the column in one of the tables, and write the table before each column of the `SELECT` list. |

### HAVING in a materialized view

Since engine `0.24.0`, `CREATE MATERIALIZED VIEW` **refuses** a `HAVING` that the Elasticsearch transform behind the view cannot express, naming the clause and the remedy. The refusal is a parse-time rejection (HTTP 400), so it reaches every venue — REPL, JDBC, Flight SQL — and no artifact is deployed.

The same `HAVING` usually stays valid in a plain `SELECT`. This is a limit of the **transform** a view deploys, not of the query engine, and not of Elasticsearch.

**The case you are most likely to meet: an aggregate with no `SELECT` alias.**

```sql
-- REFUSED: SUM(amount) carries no alias
CREATE MATERIALIZED VIEW sales_by_city_mv
AS
SELECT city, SUM(amount)
FROM orders
GROUP BY city
HAVING SUM(amount) > 5;

-- Accepted: the same view, with the aggregate published under an alias
CREATE MATERIALIZED VIEW sales_by_city_mv
AS
SELECT city, SUM(amount) AS total
FROM orders
GROUP BY city
HAVING SUM(amount) > 5;
```

A view's transform names each aggregation after its `SELECT` alias, so an unaliased aggregate leaves the group filter pointing at a metric the view never creates. Adding `AS total` is the whole fix — the `HAVING` itself does not change.

#### Why a view differs from a search

A search has three channels for a `HAVING`; a transform's pivot offers two of them.

| The `HAVING` names                               | A search applies it through                          | A view's pivot                                                                  |
|--------------------------------------------------|------------------------------------------------------|---------------------------------------------------------------------------------|
| a grouping key — `HAVING city = 'Paris'`         | the `terms` aggregation's `include` / `exclude` list | **no such channel** — `group_by` emits `{"terms":{"field":…}}` and nothing else |
| arithmetic over aggregates — `HAVING spread > 3` | a `bucket_script`                                    | a `bucket_script`, for a calculation the `SELECT` list publishes under an alias |
| a metric — `HAVING SUM(amount) > 5`              | a `bucket_selector`                                  | a `bucket_selector`                                                             |

A pivot also computes a narrower set of metrics than a search: only `MIN`, `MAX`, `SUM`, `AVG` and `COUNT` (including `COUNT(DISTINCT …)`).

#### What is refused

| A view's `HAVING` that…                                                                                               | Why                                                                                                                                                                                                    | Remedy                                                                           |
|-----------------------------------------------------------------------------------------------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|----------------------------------------------------------------------------------|
| reads an aggregate with **no `SELECT` alias** — `SELECT city, SUM(amount) … HAVING SUM(amount) > 5`                   | the pivot names each aggregation after its `SELECT` alias, so the condition matches none of them                                                                                                       | publish the aggregate with an alias: `SUM(amount) AS total`                      |
| filters on a **grouping key** — `HAVING city = 'Paris'`                                                               | a transform's `group_by` has no `include` / `exclude` channel                                                                                                                                          | move the condition into the view's `WHERE`                                       |
| has **no `GROUP BY`**                                                                                                 | no `GROUP BY` means no pivot, and a `bucket_selector` hangs on the pivot                                                                                                                               | add a `GROUP BY`, or materialize the aggregate and filter when querying the view |
| names an aggregate **a pivot cannot compute** — `HAVING STDDEV(amount) > 1`                                           | a pivot computes only `MIN`, `MAX`, `SUM`, `AVG` and `COUNT`, so this aggregate exists in no view                                                                                                      | filter when querying the view                                                    |
| names an aggregate the **`SELECT` list does not publish** — `SELECT city, COUNT(*) AS n … HAVING MAX(amount) > 100`   | the filter would read a metric the view does not compute                                                                                                                                               | add `MAX(amount) AS max_amount` to the `SELECT` list                             |
| contains a **nested, child or parent predicate**                                                                      | the pivot would emit the metric condition alone — a partial filter returning the wrong groups at HTTP 200                                                                                              | filter when querying the view                                                    |
| reads the clock — `CURRENT_DATE`, `NOW()` — in the `HAVING` or in a calculation                                       | nothing binds the clock in a transform                                                                                                                                                                 | filter when querying the view                                                    |
| reads a calculation over aggregates that has no alias, whose operands are not `SELECT` items, that reads an aggregate a pivot cannot compute, or whose alias collides with another column | the pivot computes a calculation from the published aggregates, under its alias                                                                                                                        | alias the calculation, and publish its operands in the `SELECT` list             |

Every aggregate a `HAVING` names is read, so two aggregates compared (`HAVING MAX(amount) > MIN(amount)`), a function over several of them (`COALESCE(MAX(a), MIN(b)) > 1`, `GREATEST`, `LEAST`), `ISNULL(MIN(a))` and an alias inside a function filter the groups as the same `HAVING` does in a search. A group with no value of the column reads its `MIN`, `MAX` or `AVG` as `NULL`, as in a search.

#### What still works

- A metric compared with a constant, when the aggregate is published under a `SELECT` alias — `SELECT city, SUM(amount) AS total … HAVING SUM(amount) > 5`. The alias form, `HAVING total > 5`, is equally accepted.
- A JOIN view with a metric-only `HAVING` — the [aggregation example](#materialized-view-with-aggregations) above.
- `COUNT(DISTINCT …)` — `SELECT city, COUNT(DISTINCT customer_id) AS customers … HAVING COUNT(DISTINCT customer_id) > 1`.
- A function grouping key — `SELECT DATE_TRUNC(order_date, MONTH) AS month, SUM(amount) AS total … GROUP BY month HAVING SUM(amount) > 100`.
- A calculation over published aggregates, and a `HAVING` on it — `SELECT city, MAX(amount) AS hi, MIN(amount) AS lo, MAX(amount) - MIN(amount) AS spread … GROUP BY city HAVING spread > 3`. The view stores the calculation with its type: a `DATE - DATE` is a number of days, and a `DATE` / `TIMESTAMP` calculation (`MAX(d) + 1`, `GREATEST(MAX(d), MAX(d2))`) is stored as a date.

#### What changed

Before engine `0.24.0` every refused statement above was **accepted**, and the view then materialized the wrong groups at HTTP 200: the condition was silently dropped and **every** group was materialized, or the deployed `bucket_selector` read an undeclared parameter, rejected every group, and the view came out **empty**. A calculation over aggregates was declared in the view schema and never stored. A view bakes that missing filter into a stored transform which then feeds dashboards, which is why the refusal is preferable. A view already deployed keeps running as it is — the rules apply when a view is created, and `CREATE OR REPLACE` is validated exactly like `CREATE`.

### Supported JOIN types

Only `INNER JOIN` and `LEFT JOIN` (`LEFT OUTER JOIN`) are supported for materialized views.

The MV's ingest pipeline is driven by **writes to the main (left-hand) `FROM` table** — every joined table is enriched into the main-table document via an `EnrichProcessor`. There is no mechanism for the pipeline to fire from the right-hand side, so:

- **`RIGHT JOIN A ON A.x = B.y`** cannot preserve unmatched rows of the joined table when no matching main-table row triggers the pipeline. Rewrite the query with the right-hand table as the main `FROM` table and use `LEFT JOIN`.
- **`FULL OUTER JOIN`** needs to preserve rows from both sides, which the single-direction enrichment pipeline cannot do.

Attempting to create a materialized view with `RIGHT JOIN` or `FULL OUTER JOIN` fails at creation time with an actionable error message; no partial artifacts are deployed.

### Watcher Dependency and Elasticsearch Licensing

Materialized views with JOINs rely on **enrich policies** to denormalize data from lookup tables into the view. When data in a lookup table (e.g. `customers`) changes, the corresponding enrich policy must be **re-executed** so that new documents flowing through the ingest pipeline pick up the updated values.

To automate this re-execution, the engine creates an **Elasticsearch Watcher** that periodically triggers `EXECUTE ENRICH POLICY` calls. However, **Watcher is not included in the free Basic license** — it requires a subscription that includes it, or an active Trial license. See [Elastic's subscription matrix](https://www.elastic.co/subscriptions) for the current tier that first offers Watcher. This is an Elasticsearch-side requirement, independent of the JDBC driver license.

**Impact:**
- **With a license that includes Watcher (Trial, or a paid subscription)**: fully automatic — the watcher re-executes the enrich policies transparently.
- **Without it (the free Basic license)**: `CREATE MATERIALIZED VIEW` **still succeeds** and returns a warning. The view is created, its metadata is persisted and it is immediately queryable — only the *automatic* refresh is unavailable. `SHOW MATERIALIZED VIEW <name>` then reports `auto_refresh` as `unavailable: …` and `watcher_id` as `N/A`. Changes to lookup tables are **not** reflected until the enrich policies are re-executed, which is exactly what `REFRESH MATERIALIZED VIEW <name>` does — it always works, on every license.

The warning looks like this:

```
✅ Success (9549ms)
⚠️ Materialized view 'orders_with_customers_mv' was created, but automatic refresh is
   unavailable: this deployment cannot host the refresh watcher, so the joined data cannot
   be refreshed on a schedule. Run 'REFRESH MATERIALIZED VIEW orders_with_customers_mv'
   whenever the joined tables change, or schedule that statement externally (cron,
   Kubernetes CronJob, Airflow). Reason: Elasticsearch error during createWatcher:
   security_exception - current license is non-compliant for [watcher]
```

The wording names **no cause** — the licence is only one of two ways to end up here, and the
actual one is quoted verbatim after `Reason:`. The other is a cluster with no usable webhook
credentials for the watcher to call back with, which is what `xpack.security.enabled: false`
gives you — the default local, CI and testkit setup. Both are the same outcome: the view exists
and is queryable, only the scheduled refresh is missing, and `REFRESH MATERIALIZED VIEW` is the
manual equivalent.

A **wrong** credential is not this case. Supplying a username with no password, or a bad API key,
keeps failing the statement loudly — that is a fixable misconfiguration, not a missing capability,
and hiding it behind a warning would hide the typo.

A view created this way keeps `auto_refresh: unavailable` even if the cluster is later upgraded to a license that includes Watcher — drop it and create it again to deploy it with a watcher.

**Refreshing a view on a cluster without Watcher:**

Use an external scheduled job (cron, Kubernetes CronJob, Airflow, etc.) to periodically re-execute the enrich policies via SQL:

```sql
-- Re-execute enrich policies manually
EXECUTE ENRICH POLICY orders_with_customers_mv_step1_policy;

-- Or trigger a full refresh
REFRESH MATERIALIZED VIEW orders_with_customers_mv;
```

Note that **transforms** (which power the continuous data sync), **enrich policies** and **ingest pipelines** are all available in the free/basic Elasticsearch license starting from ES 7.5+. The **Watcher** component is the only part of a materialized-view deployment that a Basic license refuses — which is why the view itself is still created.

---

## Quick Reference

### Syntax Summary

```sql
-- Create (IF NOT EXISTS and OR REPLACE are mutually exclusive, and REFRESH EVERY precedes WITH)
CREATE MATERIALIZED VIEW [IF NOT EXISTS] name
  [REFRESH EVERY n {MILLISECONDS|SECONDS|MINUTES|HOURS|DAYS|WEEKS|MONTHS|YEARS}]
  [WITH (delay = 'interval', user_latency = 'interval')]
  AS SELECT ...

-- Replace
CREATE OR REPLACE MATERIALIZED VIEW name
  [REFRESH EVERY n {MILLISECONDS|SECONDS|MINUTES|HOURS|DAYS|WEEKS|MONTHS|YEARS}]
  [WITH (delay = 'interval', user_latency = 'interval')]
  AS SELECT ...

-- Drop
DROP MATERIALIZED VIEW [IF EXISTS] name;

-- Refresh
REFRESH MATERIALIZED VIEW [IF EXISTS] name [WITH SCHEDULE NOW];

-- Inspect
DESCRIBE MATERIALIZED VIEW name;
SHOW MATERIALIZED VIEW name;
SHOW CREATE MATERIALIZED VIEW name;
SHOW MATERIALIZED VIEW STATUS name;
SHOW MATERIALIZED VIEWS;
```

---

[Back to index](README.md)
