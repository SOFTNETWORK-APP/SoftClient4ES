[Back to index](README.md)

# 📘 DML Statements — SQL Gateway for Elasticsearch

---

## Introduction

The SQL Gateway supports the following Data Manipulation Language (DML) operations:

- **INSERT INTO ... VALUES**
- **INSERT INTO ... AS SELECT ... [ON CONFLICT ...]**
- **UPDATE ... SET ... [WHERE]**
- **DELETE FROM ... [WHERE]**
- **COPY INTO ...** (bulk ingestion)

The DML engine is:

- **schema-aware** (PK, defaults, scripts, STRUCT, ARRAY<STRUCT>)
- **pipeline-aware** (default pipeline + user pipelines)
- **partition-aware** (with a [limit](known_limitations.md#a-table-created-with-partition-by-is-not-reached-by-its-name)
  on tables created with `PARTITION BY`)
- **primary-key-aware** (upsert semantics)
- **version-aware** (ES6 → ES9)

All DML operations are translated into Elasticsearch write APIs:

- `INSERT` → index API (bulk)
- `INSERT ... AS SELECT` → search + bulk index
- `UPDATE` → update-by-query
- `DELETE` → delete-by-query
- `COPY INTO` → bulk from file

`DELETE` without a `WHERE` clause is allowed and behaves like a **TRUNCATE TABLE**, removing all documents from the index.

Each DML statement returns:

```scala
  case class DmlResult(
    inserted: Long = 0L,
    updated: Long = 0L,
    deleted: Long = 0L,
    rejected: Long = 0L
  ) extends QueryResult
```

---

## INSERT

### INSERT INTO ... VALUES

```sql
INSERT INTO table_name (col1, col2, ...)
VALUES (v1, v2, ...), (v3, v4, ...), ...;
```

INSERT operations:

- name their columns: `INSERT INTO table_name VALUES (…)` is refused (*"Some rows have invalid number of
  values"*), and only an `INSERT … SELECT` may leave the column list out
- use the table’s **primary key** to generate `_id`
- pass documents through the **table pipeline**
- support:
	- STRUCT
	- ARRAY<STRUCT>
	- DEFAULT values
	- SCRIPT AS generated columns

---

### Full Example: INSERT INTO with STRUCT

```sql
CREATE TABLE IF NOT EXISTS dql_users (
  id INT NOT NULL,
  name VARCHAR FIELDS(
    raw KEYWORD
  ) OPTIONS (fielddata = true),
  age INT SCRIPT AS (YEAR(CURRENT_DATE) - YEAR(birthdate)),
  birthdate DATE,
  profile STRUCT FIELDS(
    city VARCHAR OPTIONS (fielddata = true),
    followers INT
  )
);

INSERT INTO dql_users (id, name, birthdate, profile) VALUES
  (1, 'Alice', '1994-01-01', {city = "Paris", followers = 100}),
  (2, 'Bob',   '1984-05-10', {city = "Lyon",  followers = 50}),
  (3, 'Chloe', '1999-07-20', {city = "Paris", followers = 200}),
  (4, 'David', '1974-03-15', {city = "Marseille", followers = 10});
```

**Behavior**

- `profile` → Elasticsearch `object`
- `name.raw` → multi-field
- DEFAULT, SCRIPT → applied via pipeline
- PK → `_id` generated automatically

---

### Notes:

- Fields not provided in the `VALUES` clause are simply omitted from the document (Elasticsearch does not store `NULL`).
- A `NULL` given to a PRIMARY KEY column is refused with a 400 naming the column, before any row is written (*since `0.26.0`*; a 500 before).
- `NOT NULL` is recorded in the definition of the table and is not checked: a row without the column is stored.
- Unknown fields are rejected if the index mapping is strict.
- All values are validated against the Elasticsearch mapping (type, format, date patterns, etc.).
- Nested structures (`STRUCT`, `ARRAY<STRUCT>`) must match the expected JSON shape.

---

### INSERT INTO ... AS SELECT ... [ON CONFLICT ...]

```sql
INSERT INTO orders (order_id, customer_id, order_date, total)
AS SELECT
  id AS order_id,
  cust AS customer_id,
  date AS order_date,
  amount AS total
FROM staging_orders;
```

**Behavior**

- The SELECT is executed by the Gateway
- Results are inserted using the Bulk API
- Table pipelines are applied
- PK ensures upsert semantics

---

### INSERT INTO ... AS SELECT ... [ON CONFLICT ...] — Validation Workflow**

Before executing an `INSERT ... AS SELECT`, the Gateway performs a full validation pipeline to ensure schema correctness and safe upsert behavior.

### **1. Index Validation**
Ensures the target index name is valid.  
Invalid names return a 400 error.

### **2. SQL Parsing**
Extracts:
- target columns
- SELECT statement
- ON CONFLICT clause
- DO UPDATE flag
- conflict target columns

### **3. Load Index Metadata**
Loads the real Elasticsearch schema:
- primary key
- partitioning
- mapping
- settings

### **3.b Determine Effective Insert Columns**
If the INSERT column list is omitted, the Gateway derives it from the SELECT output.

### **3.c Validate ON CONFLICT Rules**
- If the index has a primary key:
	- conflict target must match the PK exactly
	- INSERT must include all PK columns
	- a key holding `"`, `\` or a control character, a key read in an object (`a.b`), an array key and
	  a key over 512 bytes cost one read of the table's pipeline per statement and one search per bulk
	  request (1,000 rows; more where `index.max_result_window` is below 3,000): a row `0.25.0` or
	  earlier stored under another `_id` is updated where it is (*since `0.26.0`*). Any other key
	  costs no request
- If the index has no primary key:
	- ON CONFLICT requires an explicit conflict target
	- all conflict target columns must be included in INSERT

### **3.d Validate SELECT Output Columns**
Ensures :
- every INSERT column exists in the SELECT output
- aliases are resolved
- SELECT is valid
- a SELECT whose items are all computed (`SELECT n + 1 AS k FROM t`) projects every PRIMARY KEY
  column and the PARTITION BY column of the target (*since `0.25.0`*): such a SELECT reads no other
  column of the source documents, so a key it does not project would be written empty. It is
  refused by name, before any document is written; add the key columns to the SELECT. A SELECT
  with a plain column keeps its behaviour.

Otherwise, a 400 error is returned.

### **4. Derive Bulk Options**
Determines:
- `_id` generation (PK or composite PK): the `_id` the table's pipeline writes
- partitioning suffix: the name of a table created with `PARTITION BY` is not an index's, and
  `INSERT INTO` it answers a 404, see
  [known limitations](known_limitations.md#a-table-created-with-partition-by-is-not-reached-by-its-name)
- upsert behavior (`update = DO UPDATE`)

### **5. Build Document Source**
- For VALUES: convert to JSON array
- For SELECT: read the rows of the query and convert them to JSON; a document holds the SELECT's columns only
  (*since `0.25.0`*: a SELECT of computed columns only also copied every field of the source
  document)
- The documents are the rows the SELECT answers when it is run on its own (*since `0.26.0`*, see
  [Tables filled by an earlier version](#tables-filled-by-an-earlier-version)): a `GROUP BY`, an
  aggregate, a `LIMIT` and a window function with a `LIMIT` are read by the one search the query
  issues, and a `LIMIT` above `max_result_window` (10,000) is paged instead of failing. A `GROUP
  BY`'s `NULL` group is one of those rows: into a target with a PRIMARY KEY, a
  `GROUP BY` or aggregate SELECT answering a row whose key column is `NULL` is refused with a 400
  naming the column, before any document is written (a document id cannot be `NULL`); filter that
  row out (`WHERE <key> IS NOT NULL`). A target whose document id keeps a `NULL` key apart
  (`primary_key_null_aware = true` in its `SHOW CREATE TABLE`) stores that row instead, under an
  id of its own, and every write into it (`VALUES`, `ON CONFLICT DO UPDATE`, `COPY INTO`)
  addresses a row with a `NULL` key column by that id. Within a row:
  - a computed column, an aggregate and a `constant_keyword` column are written as JSON scalars,
    never as one-element arrays; a computed key column therefore gives the document id `r1`, not
    `{0=r1}` or `List(r1)`;
  - a NULL computed value is an absent key, so a column `DEFAULT` applies to it as it does to a NULL
    source column and to `VALUES (NULL)`;
  - a text (a `keyword` or `text` source value, a computed text, a `GROUP BY` or window key) written
    into a column the target indexes as a date (a `date` or `date_nanos` field, a field with a date
    multi-field, a field whose `copy_to` names a date) is written as a date, as `0.25.0` wrote it:
    an ISO date or date-time in its ISO form (`2025-01-06T10:15:30.000+02:00` becomes
    `2025-01-06T10:15:30+02:00`), any other text as stored, so a target whose date format takes
    `0.25.0`'s spelling takes the write; a key column the target indexes as a date gives the
    document id that form. A target whose format requires the dropped fraction refuses it, as it
    did with `0.25.0`;
  - any other `keyword` or `text` value is written exactly as stored, even when it looks like a date
    (`2025-01-06T10:15:30.000+02:00` stays as is), so a key column holding such text gives the
    document id its exact text;
  - a `date` or `date_nanos` source value is written as before: an ISO date or date-time in its ISO
    form (`2025-01-06` stays as is, including a window's DATE `PARTITION BY` column;
    `2025-01-06T10:15:30.000+02:00` becomes `2025-01-06T10:15:30+02:00`: a zero fraction is
    dropped), any other text as stored; a target whose date format requires that fraction refuses
    it;
  - a dotted column keeps its nested shape (`{"obj": {"a": 1}}`);
  - a `GROUP BY` date key is written as the query answers it, a timestamp: a target whose date
    format refuses a time refuses the write;
  - a window function's `PARTITION BY` column, function or path that the SELECT does not output is
    not stored.

### **6. Bulk Insert**
Uses the Bulk API with:
- PK-based `_id`
- partitioning
- pipeline execution
- upsert if DO UPDATE: the columns the statement leaves out keep their stored value, except those with a
  `DEFAULT` and the computed ones (see [Known limitations](known_limitations.md#upserts-and-updates-over-default-and-computed-columns))

Returns:

```scala
DmlResult(inserted = N, rejected = M)
```

---

### Notes

- All columns listed in the `INSERT` target must be present in the `SELECT` list.
- The order of columns does not matter; matching is done by column name.
- Extra columns in the `SELECT` that are not part of the target table are ignored.
- Nested structures (`STRUCT`, `ARRAY<STRUCT>`) are supported as long as the selected expressions produce valid JSON structures for the target fields.
- No type validation is performed at the SQL layer; type errors are reported by Elasticsearch at indexing time.

### Tables filled by an earlier version

Up to `0.25.0`, an `INSERT … SELECT` or a `CREATE TABLE … AS SELECT` could store other rows than its
SELECT answered: with a `GROUP BY` or an aggregate, one document per source row; with a `LIMIT`, every
row; and a computed column as a list of one value (`[4]`, or `[null]` for a `NULL`). To repair such a
table, empty it (`TRUNCATE TABLE`), then run the statement again. Without that, a table whose key is a
computed column keeps the old rows beside the new ones.

---

## UPDATE ... SET ... [WHERE]

### Syntax

```sql
UPDATE table_name
SET col1 = expr1, col2 = expr2, ...
WHERE condition;
```

**Behavior**

- `UPDATE` is implemented using Elasticsearch `update-by-query`.
- Expressions are supported in SET clauses (e.g. `SET x = x + 1`).
- The computed columns (`SCRIPT AS`) are not computed again (see
  [Known limitations](known_limitations.md#upserts-and-updates-over-default-and-computed-columns)).
- `SET field = NULL` removes the field from the document (Elasticsearch does not store SQL NULL).
- Scalar fields, a field of a `STRUCT` (`SET profile.verified = true`) and entire nested objects can be replaced.
- Updating a specific element inside an `ARRAY<STRUCT>` is not supported.
- The `WHERE` compares a `VARCHAR` as the `WHERE` of a `DELETE` does (see below).
- Fields not present in the mapping cannot be added unless dynamic mapping is enabled.
- `UPDATE` targets exactly one table — the one named right after the `UPDATE` keyword. There is
  no `FROM` clause; writing one is a parse error rather than being ignored:

  ```text
  UPDATE does not support a FROM clause (FROM customers): UPDATE targets exactly one table,
  named right after the UPDATE keyword. Filter with WHERE, or pre-join the sources with a
  MATERIALIZED VIEW.
  ```

---

## DELETE FROM ... [WHERE]

**Syntax**

```sql
DELETE FROM table_name
WHERE condition;
```

**Behavior**

- `DELETE` is implemented using Elasticsearch `delete-by-query`.
- `WHERE` is optional.
	- If provided, only matching documents are deleted.
	- If omitted, **all documents in the index are deleted** (equivalent to `TRUNCATE TABLE`).
	- `=`, `<>`, `IN` and `NOT IN` compare the whole value of a `VARCHAR`, as in a `SELECT` (*since
	  `0.26.0`*). Earlier versions compared its words: `DELETE FROM t WHERE label <> 'Paris Nord'` deleted
	  the row `Paris Nord` too.
- Deleting a nested field or an element inside an array is not supported; only whole documents can be removed.
- `DELETE` targets exactly one table. A table list or a `JOIN` is a parse error — precisely
  because the omitted-`WHERE` rule above deletes everything, so a silently dropped clause is the
  difference between removing one document and emptying the index:

  ```sql
  DELETE FROM orders, customers WHERE orders.id = 1  -- rejected: DELETE targets a single table
  DELETE FROM orders JOIN customers ON orders.id = customers.id  -- rejected: JOIN is not supported in DELETE
  ```

  To delete across a relationship, `SELECT` the keys with a `JOIN` query first, then `DELETE` on
  that key.
- A table alias is allowed and is resolved in the `WHERE`: `DELETE FROM orders o WHERE o.status =
  'FAILED'` filters on `status`.

---

## COPY INTO ...

COPY INTO is a **DML operator** that loads documents from external files into an Elasticsearch index.  
It uses **only the Bulk API**, not the SQL engine.

**Syntax**

```sql
COPY INTO table_name
FROM 'path/to/file'
[FILE_FORMAT = 'JSON' | 'JSON_ARRAY' | 'PARQUET' | 'DELTA_LAKE']
[ON CONFLICT (pk_column) DO UPDATE];
```

**Behavior**

COPY INTO performs:

1. **Index name validation**
2. **Loading of the real Elasticsearch schema**
	- mapping
	- primary key
	- partitioning
3. **Primary key extraction**
	- PK → `_id`
	- composite PK → the values joined by `||`
	- a row whose key column is `null` fails the statement with a 400 naming the column (*since
	  `0.26.0`*; a 500 before), except where the table's id keeps a `NULL` key apart
	- a row that leaves its only key column out is rejected, and counted in `rejected`; in a composite
	  key, the column left out reads as an empty text (`1||`)
4. **Partitioning extraction**
	- suffix index name based on date; `COPY INTO` a table created with `PARTITION BY` answers a 404,
	  see [known limitations](known_limitations.md#a-table-created-with-partition-by-is-not-reached-by-its-name)
5. **Bulk ingestion via `bulkFromFile`**
6. **Pipeline execution**
7. **Return of `DmlResult`**
	- `inserted` = successfully indexed docs
	- `rejected` = Bulk failures

There are **no** strategies like `insertAfter`, `updateAfter`, or `deleteAfter`.  
COPY INTO **does not** perform SQL-level operations — everything is Bulk.

**Full Example**

- **Table Definition**

```sql
CREATE TABLE IF NOT EXISTS copy_into_test (
  uuid KEYWORD NOT NULL,
  name VARCHAR,
  birthDate DATE,
  childrenCount INT,
  PRIMARY KEY (uuid)
);
```

- **Data File** (`example_data.json`)

```
{"uuid": "A12", "name": "Homer Simpson", "birthDate": "1967-11-21", "childrenCount": 0}
{"uuid": "A14", "name": "Moe Szyslak", "birthDate": "1967-11-21", "childrenCount": 0}
{"uuid": "A16", "name": "Barney Gumble", "birthDate": "1969-05-09", "childrenCount": 2}
```

- **COPY INTO Statement**

```sql
COPY INTO copy_into_test
FROM 's3://my-bucket/path/to/example_data.json'
FILE_FORMAT = 'JSON'
ON CONFLICT (uuid) DO UPDATE;
```

**Behavior**

- PK = `uuid` → `_id` = the uuid
- ON CONFLICT DO UPDATE → Bulk upsert
- Table pipeline is applied
- Returns `DmlResult(inserted = N, rejected = 0)`

---

### Remote File System Support

`COPY INTO` transparently supports remote file systems by auto-detecting the URI scheme in the `FROM` path.
No SQL syntax change is required — simply use the appropriate URI scheme.

| URI scheme                                   | File system                    | Required JAR                   |
|----------------------------------------------|--------------------------------|--------------------------------|
| `s3a://` or `s3://`                          | AWS S3                         | `hadoop-aws`                   |
| `abfs://`, `abfss://`, `wasb://`, `wasbs://` | Azure ADLS Gen2 / Blob Storage | `hadoop-azure`                 |
| `gs://`                                      | Google Cloud Storage           | `gcs-connector-hadoop3`        |
| `hdfs://`                                    | HDFS                           | _(bundled with hadoop-client)_ |
| _(no scheme / local path)_                   | Local filesystem               | _(no extra JAR needed)_        |

> **Important:** Cloud connector JARs are declared as `provided` dependencies and are **not bundled** in the library.
> They must be present in the runtime classpath (e.g. added to the CLI assembly or the application's fat-jar).

#### Credentials configuration

Authentication is resolved automatically from standard environment variables:

**AWS S3**
```
AWS_ACCESS_KEY_ID         # access key (falls back to DefaultAWSCredentialsProviderChain)
AWS_SECRET_ACCESS_KEY     # secret key
AWS_SESSION_TOKEN         # session token (optional)
AWS_REGION                # region (or AWS_DEFAULT_REGION)
AWS_ENDPOINT_URL          # custom endpoint for S3-compatible stores (MinIO, LocalStack, …)
```

**Azure ADLS Gen2 / Blob Storage**
```
AZURE_STORAGE_ACCOUNT_NAME   # storage account name
AZURE_STORAGE_ACCOUNT_KEY    # shared key (Option 1)
AZURE_CLIENT_ID              # service principal client ID   (Option 2 — OAuth2)
AZURE_CLIENT_SECRET          # service principal secret      (Option 2 — OAuth2)
AZURE_TENANT_ID              # Azure tenant ID               (Option 2 — OAuth2)
AZURE_STORAGE_SAS_TOKEN      # SAS token                     (Option 3)
```

**Google Cloud Storage**
```
GOOGLE_APPLICATION_CREDENTIALS   # path to service-account JSON key file
GOOGLE_CLOUD_PROJECT             # GCS project ID (optional)
```
Falls back to Application Default Credentials (Workload Identity, `gcloud auth`, …) when the variable is absent.

**HDFS**
```
HADOOP_CONF_DIR    # directory containing core-site.xml and hdfs-site.xml
HADOOP_USER_NAME   # Hadoop user name (optional)
```

#### Per-user Hadoop overrides

Any `*.xml` file placed in `~/.softclient4es/` is loaded on top of the auto-detected configuration.
This allows fine-grained property overrides without changing environment variables.

```xml
<!-- ~/.softclient4es/s3a-override.xml -->
<configuration>
  <property>
    <name>fs.s3a.connection.maximum</name>
    <value>200</value>
  </property>
</configuration>
```

#### JVM compatibility — JDK 23 and newer

`JSON`, `JSON_ARRAY` and automatic format detection read **local** files
(`/path/to/file.jsonl`, `file:///path/to/file.jsonl`) directly through `java.nio.file`, so they work
on every supported JVM, **including JDK 23, 24 and 25**.

`PARQUET`, `DELTA_LAKE` and every remote scheme go through Apache Hadoop, and **they now work on
every supported JVM too** — including JDK 23, 24 and 25.

| `COPY INTO` source | JDK 8 – 22 | JDK 23 | JDK 24+ |
|---|---|---|---|
| local `JSON` / `JSON_ARRAY`, schemeless or `file:` | ✔ | ✔ | ✔ |
| local file with auto-detected format | ✔ | ✔ | ✔ |
| local `PARQUET` | ✔ | ✔ | ✔ |
| local `DELTA_LAKE` | ✔ | ✔ | ✔ |
| any remote scheme (`s3a://`, `s3://`, `gs://`, `abfs*://`, `wasb*://`, `hdfs://`) | ✔ | ✔ | ✔ |

##### If you are on an older release

Releases up to and including **0.20.2** fail on **JDK 23 and newer** for `PARQUET`, `DELTA_LAKE` and
remote schemes, with:

| JDK | Error text | `-Djava.security.manager=allow` |
|---|---|---|
| 23 | `getSubject is supported only if a security manager is allowed` | works around it |
| 24 and newer | `getSubject is not supported` | JVM refuses to start |

The cause was Apache Hadoop: `UserGroupInformation.getCurrentUser()` called
`javax.security.auth.Subject.getSubject(AccessControlContext)`, which **JDK 23** re-specified to
throw whenever a Security Manager is not allowed (the default), and which
[JEP 486](https://openjdk.org/jeps/486) made throw *unconditionally* in **JDK 24** while removing the
escape hatch — a JDK 24+ launcher refuses to start if `java.security.manager` is set.

This is fixed upstream in **Hadoop 3.4.3** ([HADOOP-19212](https://issues.apache.org/jira/browse/HADOOP-19212)),
which this client now bundles; `UserGroupInformation` uses `Subject.current()` instead. Local
`JSON` / `JSON_ARRAY` were additionally moved off Hadoop entirely in 0.20.3, which is why they work
on every release.

**If you cannot upgrade yet,** run the host process on **JDK 21** (or any JDK ≤ 22); on JDK 23 you
may instead add `-Djava.security.manager=allow`. For DBeaver, add this to `dbeaver.ini` **before**
`-vmargs` (a DBeaver update overwrites the file):

```
-vm
/path/to/jdk-21/Contents/Home/lib/libjli.dylib
```

Tracked as [SoftClient4ES#183](https://github.com/SOFTNETWORK-APP/SoftClient4ES/issues/183).

**Local path notes:** `~` is **not** expanded — pass an absolute path. Relative paths resolve
against the working directory of the process running the query. A `file://` URI may percent-encode
special characters (`file:///data/my%20file.jsonl`); an unencoded space is accepted too. Leading and
trailing whitespace around the path is ignored. Wildcards/globs (`/data/*.jsonl`) and transparent
`.gz` decompression are **not** supported — they never were, on any JDK.

Note that percent-encoded `file:` URIs are decoded only on the local `JSON` / `JSON_ARRAY` fast
path. `PARQUET` and `DELTA_LAKE` still go through Hadoop, which takes `%20` literally — pass a
schemeless path for those formats.

---

## DML Lifecycle Example

```sql
INSERT INTO dml_chain (id, value) VALUES
  (1, 10),
  (2, 20),
  (3, 30);

UPDATE dml_chain
SET value = 50
WHERE id IN (1, 3);

DELETE FROM dml_chain
WHERE value > 40;

SELECT * FROM dml_chain ORDER BY id ASC;
```

---

## Version Compatibility

| Feature          | ES6  | ES7  | ES8  | ES9  |
|------------------|------|------|------|------|
| INSERT           | ✔    | ✔    | ✔    | ✔    |
| INSERT AS SELECT | ✔    | ✔    | ✔    | ✔    |
| UPDATE           | ✔    | ✔    | ✔    | ✔    |
| DELETE           | ✔    | ✔    | ✔    | ✔    |
| COPY INTO        | ✔    | ✔    | ✔    | ✔    |
| JSON             | ✔    | ✔    | ✔    | ✔    |
| JSON_ARRAY       | ✔    | ✔    | ✔    | ✔    |
| PARQUET          | ✔    | ✔    | ✔    | ✔    |
| DELTA_LAKE       | ✔    | ✔    | ✔    | ✔    |

---

[Back to index](README.md)
