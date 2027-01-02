# JDBC Driver

SoftClient4ES provides a JDBC Type 4 driver that lets you connect any JDBC-compatible tool to Elasticsearch — DBeaver, IntelliJ DataGrip, Apache Superset, Tableau, and custom Java/Scala applications.

---

## Connection Details

| Property | Value |
|----------|-------|
| **JDBC URL** | `jdbc:elastic://localhost:9200` |
| **Driver class** | `app.softnetwork.elastic.jdbc.ElasticDriver` |
| **Group ID** | `app.softnetwork.elastic` |

---

## Driver JARs

Download the self-contained fat JAR for your Elasticsearch version. The JARs are Scala-version-independent and include all required dependencies.

| Elasticsearch | Download |
|---|---|
| ES 6.x | [`softclient4es6-jdbc-driver-0.3.6.jar`](https://github.com/SOFTNETWORK-APP/softclient4es-releases/releases/download/jdbc-v0.3.6/softclient4es6-jdbc-driver-0.3.6.jar) |
| ES 7.x | [`softclient4es7-jdbc-driver-0.3.6.jar`](https://github.com/SOFTNETWORK-APP/softclient4es-releases/releases/download/jdbc-v0.3.6/softclient4es7-jdbc-driver-0.3.6.jar) |
| ES 8.x | [`softclient4es8-jdbc-driver-0.3.6.jar`](https://github.com/SOFTNETWORK-APP/softclient4es-releases/releases/download/jdbc-v0.3.6/softclient4es8-jdbc-driver-0.3.6.jar) |
| ES 9.x | [`softclient4es9-jdbc-driver-0.3.6.jar`](https://github.com/SOFTNETWORK-APP/softclient4es-releases/releases/download/jdbc-v0.3.6/softclient4es9-jdbc-driver-0.3.6.jar) |

Each jar has a `.sha256` file next to it on the [release page](https://github.com/SOFTNETWORK-APP/softclient4es-releases/releases/tag/jdbc-v0.3.6); check a download with
`shasum -a 256 -c softclient4es8-jdbc-driver-0.3.6.jar.sha256`.

---

## JDBC URL Format

```
jdbc:elastic://host:port[?param=value&...]
```

### Authentication Parameters

| Parameter | Description |
|-----------|-------------|
| `user` | Username for basic authentication |
| `password` | Password for basic authentication |
| `api-key` | Elasticsearch API key |
| `bearer` | OAuth/JWT bearer token |
| `scheme` | Connection scheme (`http` or `https`, default: `http`) |

### Examples

```
# Basic connection
jdbc:elastic://localhost:9200

# With authentication
jdbc:elastic://es.example.com:9200?user=elastic&password=changeme

# HTTPS with API key
jdbc:elastic://es.example.com:9243?scheme=https&api-key=your-api-key
```

---

## Your first query

A plain `SELECT` is the fastest way to confirm the connection works:

```sql
SELECT * FROM my_index LIMIT 10;
```

```java
try (Statement stmt = conn.createStatement();
     ResultSet rs = stmt.executeQuery("SELECT * FROM my_index LIMIT 10")) {
    while (rs.next()) {
        System.out.println(rs.getString(1));
    }
}
```

---

## Your first JOIN

Elasticsearch SQL can't JOIN across indices — SoftClient4ES does. **Free in Community: up to 2 cross-index JOINs per query** (a 3-table JOIN). The JOIN runs in an embedded DuckDB engine; your existing single ES cluster needs no extra infrastructure.

A cross-index INNER JOIN over two ES indices — `jdbc_join_emp` (employees) and `jdbc_join_dept` (departments):

```sql
SELECT e.name, e.salary, d.dept_name
FROM jdbc_join_emp e
JOIN jdbc_join_dept d ON e.dept_id = d.dept_id;
-- 5 rows (the orphan employee with dept_id = 99 is dropped by the INNER JOIN)
```

Denormalize the joined result into a brand-new index with `CREATE TABLE … AS SELECT` (CTAS):

```sql
CREATE TABLE jdbc_row1_ctas_join_target AS
SELECT e.name, e.salary, d.dept_name
FROM jdbc_join_emp e
JOIN jdbc_join_dept d ON e.dept_id = d.dept_id;
```

Upsert the joined rows into an existing index idempotently with `INSERT … ON CONFLICT (col) DO UPDATE`:

```sql
INSERT INTO jdbc_row1_insert_join_upsert_target
SELECT e.emp_id, e.name, e.salary, d.dept_name
FROM jdbc_join_emp e
JOIN jdbc_join_dept d ON e.dept_id = d.dept_id
ON CONFLICT (emp_id) DO UPDATE;
```

> **Note:** `CREATE TABLE … AS … ON CONFLICT` and `INSERT … ON CONFLICT … DO NOTHING` are rejected at the JDBC boundary — use `INSERT … ON CONFLICT … DO UPDATE` for idempotent upserts. When the conflict columns are the `PRIMARY KEY` of the target, the upsert updates the rows a plain `INSERT` wrote (*since JDBC driver `0.3.6`*; it stored a second row for the key).

Bind parameters through a JOIN with a `PreparedStatement`:

```java
PreparedStatement ps = conn.prepareStatement(
    "SELECT e.name, d.dept_name " +
    "FROM jdbc_join_emp e " +
    "JOIN jdbc_join_dept d ON e.dept_id = d.dept_id " +
    "WHERE e.salary > ?");
ps.setDouble(1, 3500.0);   // lower threshold → more rows
ResultSet rs1 = ps.executeQuery(); /* … */ rs1.close();
ps.setDouble(1, 6500.0);   // higher threshold → fewer rows (Carol = 8000 survives)
ResultSet rs2 = ps.executeQuery(); /* … */ rs2.close();
```

For the full JOIN matrix, see the Cross-Index JOIN walkthrough (`../sql/joins.md`).

---

## Cross-index JOIN on JDK 16 and later

The JOIN engine is built on Apache Arrow, which reaches into `java.nio` to address off-heap memory. **JDK 16 and later deny that access by default** ([JEP 396](https://openjdk.org/jeps/396)), so on a modern JVM the cross-index JOIN — and only the cross-index JOIN — needs one flag:

```
--add-opens=java.base/java.nio=ALL-UNNAMED
```

That one flag is the whole requirement: it is verified by a test that runs Arrow with that flag and no other module open. Everything else in the driver (queries, DDL, DML, `SHOW`, metadata browsing) works without it.

This bites in practice because a BI tool starts its own JVM and chooses its own flags — Tableau, for instance, bundles Zulu 17.

**Below JDK 16 no flag is needed, but the floor is JDK 11**: the Arrow release this driver bundles is compiled for Java 11, so JDK 8, 9 and 10 cannot run the JOIN engine at all. The rest of the driver is JDK 8 bytecode.

If the flag is missing, the driver normally refuses the JOIN immediately with a message naming the flag, rather than running the query and failing later:

> Cross-index JOIN is unavailable in this JVM: Apache Arrow cannot reach its off-heap memory layer because JDK 16 and later deny the reflective access it needs. Add `--add-opens=java.base/java.nio=ALL-UNNAMED` to the JVM's startup arguments. …

("Normally" because the check is deliberately fail-open: a JVM it cannot read confidently is allowed to try, and Apache Arrow's own error is reported if it then fails.)

The same flag can also be supplied to a JVM you do not launch through the `JAVA_TOOL_OPTIONS` environment variable, or through whatever mechanism the host provides for its own JVM arguments. **We have not yet verified the per-tool procedure for any specific BI tool**, so this page does not print one — the flag and the constraint are what is documented until that verification is done.

> **Not a fix:** the fat JAR's manifest carries an `Add-Opens` attribute, but the JVM honours that **only** for the jar named on a `java -jar` launch. These jars have no `Main-Class`, and a driver JAR loaded from a tool's driver folder is not that jar either, so the attribute does nothing today. The flag on the host JVM is the fix.

Apache Arrow's own message, if you see it in a log, names a longer form of the same flag:

```
Failed to initialize MemoryUtil. You must start Java with
`--add-opens=java.base/java.nio=org.apache.arrow.memory.core,ALL-UNNAMED`
(See https://arrow.apache.org/docs/java/install.html)
```

Both work here. Arrow names its own module first, which matters when Arrow is on the module path; this driver ships as a classpath fat JAR, where `ALL-UNNAMED` alone is what is needed and is the shorter thing to type.

---

## Prepared statements

Elasticsearch has no server-side prepared statements, so the driver substitutes bound parameters into the statement text **on the client, before the engine parses it**. That model is worth understanding because it decides what can and cannot be bound:

- **Values are escaped; identifiers are not bindable.** Every value is rendered as a SQL literal using the engine's own escaping, so a bound value becomes exactly one literal — or, for `setArray`, a list of literals whose commas and parentheses the driver writes. It never becomes anything else. There is no setter that injects a table or column name.
- **A `?` is only a placeholder outside quotes and comments.** `WHERE label = 'what?' AND name = ?` has exactly one parameter; the `?` inside the literal is left alone.
- **One statement per `PreparedStatement`.** A template containing more than one statement is refused when it is prepared. That is the JDBC contract, and it is also what makes the length bound below true: with more than one statement the engine parses on a different thread whose stack the driver does not control.
- **Parameters are length-bounded.** A bound value may render to at most **8192 characters** (after escaping — an apostrophe or a backslash contributes two). Above that the driver raises a `SQLException` naming the limit rather than building a statement the engine's parser cannot read. Store long text in the document and filter on a shorter key, or narrow the value.
- **A parameter you never set is an error**, not an implicit `NULL`, and an index with no matching placeholder is refused at set time. Use `setNull` to bind SQL `NULL` deliberately.

**The metadata before execution.** `PreparedStatement.getMetaData()` answers the `ResultSetMetaData`
its execution reports, without running anything (*since JDBC driver `0.3.5`*; it answered `null`).
It reads the statement as bound so far: the engine's declared schema of it, or, for a statement the
relational engine runs (a cross-index JOIN, a correlated subquery, a derived table, a `WITH`, a set
operation other than `UNION ALL`), that engine's declared result. A `?` not bound yet reads as
`NULL` there, so a column made of a bare `?` is reported as `NULL` until it is bound (the relational
engine types it as DuckDB types a `NULL`); executing still refuses an unset parameter. A column of
no known type is reported as `ANY` (`Types.OTHER`, `java.lang.Object`): there is no value yet to
type it by. `getMetaData()` answers `null` where the result is not known before the statement runs:
a statement that is not a query, a text the parser refuses, a statement or a leg the engine refuses,
one with more JOINs than your plan's `maxJoins` allows.

> **Known limitation, plain `Statement` only:** a multi-statement string executed through `Statement` (not `PreparedStatement`) with a very long literal typed directly into the SQL can still exhaust the parser's stack, and reports a timeout rather than a parse error. Bound parameters are not affected. Split such SQL into separate statements.

```java
PreparedStatement ps = conn.prepareStatement("SELECT * FROM demo WHERE name = ?");
ps.setString(1, "O'Brien");        // renders 'O\'Brien' — one literal, quotes and all
ResultSet rs = ps.executeQuery();
```

### Binding a list with `setArray`

An array is renderable only where the grammar accepts a value list — the `IN` position:

```java
PreparedStatement ps = conn.prepareStatement("SELECT * FROM demo WHERE id IN (?)");
ps.setArray(1, conn.createArrayOf("VARCHAR", new Object[] { "a", "b" }));
```

which becomes:

```sql
SELECT * FROM demo WHERE id IN ('a','b')
```

`... IN ?` (without the parentheses) works too — the driver adds them. Anywhere else, and for a shape the grammar rejects, `setArray` raises a `SQLException` that says which: an **empty** array, an array containing **NULL**, an array of **booleans**, an array mixing **text and numbers**, and an array mixing **whole numbers and decimals**. Bind a homogeneous, non-empty array of text or numbers.

### Character streams

`setAsciiStream`, `setCharacterStream` and `setNCharacterStream` are supported and read into the statement text under the same 8192-character bound; longer content raises a `SQLException` rather than being silently truncated. The overloads that take a `length` bind exactly that many characters, and raise a `SQLException` if the stream ends sooner.

### Permanently unsupported setters

These are not "not yet" — under a text-substitution model there is no correct rendering for them, so they throw `SQLFeatureNotSupportedException` and always will:

| Setter | Why |
|---|---|
| `setBinaryStream`, `setBlob`, `setClob`, `setNClob` | the grammar has no binary literal and no LOB locator; use `setBytes`, which renders Base64 text |
| `setRef`, `setRowId`, `setSQLXML`, `setURL` | no literal form in the grammar |
| `setUnicodeStream` | deprecated by the JDBC specification itself |

`setObject` also refuses a raw array, a collection, a `Reader` or an `InputStream`: those have no literal form, and rendering their `toString` would produce a query that runs and silently matches nothing. Use `createArrayOf` plus `setArray`, or the stream setters.

---

## Java Example

```java
import java.sql.*;

String url = "jdbc:elastic://localhost:9200";
try (Connection conn = DriverManager.getConnection(url)) {
    try (Statement stmt = conn.createStatement()) {
        // DDL
        stmt.execute("CREATE TABLE IF NOT EXISTS demo (id INT, name VARCHAR, PRIMARY KEY (id))");

        // DML
        stmt.execute("INSERT INTO demo (id, name) VALUES (1, 'Alice'), (2, 'Bob')");

        // DQL
        try (ResultSet rs = stmt.executeQuery("SELECT * FROM demo ORDER BY id")) {
            while (rs.next()) {
                System.out.printf("id=%d, name=%s%n",
                    rs.getInt("id"), rs.getString("name"));
            }
        }

        // Cleanup
        stmt.execute("DROP TABLE IF EXISTS demo");
    }
}
```

---

## Supported SQL

The JDBC driver supports the full SQL Gateway syntax:

- **DDL** — CREATE/ALTER/DROP TABLE, pipelines, watchers, enrich policies
- **DML** — INSERT, UPDATE, DELETE, COPY INTO
- **DQL** — SELECT with WHERE, GROUP BY, HAVING, ORDER BY, LIMIT, set operators (`UNION [ALL]` / `INTERSECT` / `EXCEPT`), JOIN UNNEST, window functions
- **SHOW/DESCRIBE** — Tables, pipelines, watchers, enrich policies

**Column types.** A query's `ResultSetMetaData` is the engine's declared schema (*since JDBC driver
`0.3.5`*; it was inferred from the first non-null value of each column): every column, in its order,
typed by its declared type whatever the rows hold, so a column no row holds keeps its type and a
result with no row keeps its columns. A `BIGINT` column is reported as `BIGINT`, a computed column
the engine declares `DOUBLE` (`x * 2` over a `DOUBLE` column) as `DOUBLE`, and a `TINYINT` or
`SMALLINT` column as itself, its values `Integer`s (JDBC 4.3, Table B-3). Only a column of no known
type (`ANY`) is typed from its rows: it takes the type of its first non-null value. `SHOW` and
`DESCRIBE` still report the types of their rows. `getObject` (*since JDBC driver `0.3.5`*) answers
the class `getColumnClassName` names (`Integer` for `TINYINT`, `SMALLINT` and `INTEGER`, `Long` for
`BIGINT`, `Float` for `REAL`, `Double` for the other numbers, `java.sql.Date`, `java.sql.Time` and
`java.sql.Timestamp` for the dates and times, `List` for an array, `Map` for a `STRUCT`) wherever
that class holds the value exactly; a value it cannot hold (a whole number beyond the column's type,
a fraction in a whole-number column) comes back as stored (see [Value
classes](gateway.md#value-classes)).

`getByte`, `getShort`, `getInt`, `getLong` and `getFloat` throw `SQLException` on a number outside
their type (*since engine `0.25.0`*: `Value 3000000000 is out of range for INT`) instead of
answering a wrapped value: `getInt` of a `BIGINT` past the integer range, a value answered as stored
in a column declared narrower than its field (an `INT` over a `long`), an `INT` sum past the
integer range, an `unsigned_long` above 2^63 - 1 through `getLong`, a `DOUBLE` beyond the largest
`REAL` through `getFloat`. A fractional number is still truncated toward zero (`getInt` of `42.9` is
`42`), and NaN or an infinity is no integer.
A set operation's columns follow the declared types. On a JOIN result (*since
arrow-extensions `0.3.4`*) the columns carry DuckDB's types, an integer getter throws `SQLException`
on a value outside its type's range instead of answering a wrapped value, `getBigDecimal` of a
`BIGINT` is exact, and a column the reader has no mapping for (a dictionary-encoded column, for
instance) fails naming the column instead of reading `NULL`.

---

## BI Tool Setup

### DBeaver

1. Open **Database > New Database Connection**
2. Choose **Driver Manager > New**
3. Set Driver Name: `SoftClient4ES`
4. Add the fat JAR file
5. Set Driver Class: `app.softnetwork.elastic.jdbc.ElasticDriver`
6. Set URL Template: `jdbc:elastic://{host}:{port}`
7. Create a new connection using this driver

### IntelliJ DataGrip

1. Open **Database > + > Driver**
2. Add the fat JAR
3. Set Driver Class: `app.softnetwork.elastic.jdbc.ElasticDriver`
4. Create a new data source with URL `jdbc:elastic://localhost:9200`

---

## Version compatibility

| Driver | Scala | ES versions | Clients | Process model |
|--------|-------|-------------|---------|---------------|
| JDBC   | published for Scala 2.13 | ES 6.x / 7.x / 8.x / 9.x | Java/JVM + any JDBC tool (DBeaver, DataGrip, Superset) | In-process |

The fat JARs are **Scala-version-independent for consumers** — they bundle their own Scala runtime, so a Java application (or a Scala 2.12 project) can use the driver without matching Scala versions. You almost never need to think about the Scala axis.

---

## Licensing & self-selection

All client drivers (JDBC, ADBC, and the REPL) plus the Arrow Flight SQL sidecar are **free in Community**, including up to **2 cross-index JOINs per query** (a 3-table JOIN). A 4-table JOIN (a 3rd cross-index JOIN in one query) is rejected by the planner with a message ending `… Upgrade to Pro … See: https://portal.softclient4es.com/pricing`.

Multi-cluster **federation** — joining across *separate* ES clusters — is **Pro+** (`maxClusters` 1 / 5 / ∞). These quickstarts cover the **single-cluster** shape, which is free.

---

## What does NOT work yet

**Since engine `0.24.0`**, subqueries (`IN (SELECT …)` / `NOT IN`, `EXISTS` / `NOT EXISTS`, scalar and quantified comparisons) and derived tables (`FROM (SELECT …)`, `JOIN (SELECT …)`) are supported, correlated or not. **Non-recursive CTEs** (`WITH name AS (SELECT …)`) are supported too, at the top of a `SELECT`; `WITH RECURSIVE` and CTE column lists are refused by name. **Set operators** — `UNION ALL`, `UNION` / `UNION DISTINCT`, `INTERSECT` / `INTERSECT ALL`, `EXCEPT` / `EXCEPT ALL` — are supported as well; everything but `UNION ALL` runs on the relational engine this driver ships. See the Known Limitations & Roadmap (`../sql/known_limitations.md#subqueries-and-derived-tables`) for the forms that are still refused.

---

## Going further

- [ADBC Driver](adbc_driver.md) — the Arrow-native in-process columnar alternative.
- [Arrow Flight SQL](arrow_flight_sql.md) — the gRPC server for polyglot and networked clients.
- Cross-Index JOIN walkthrough (`../sql/joins.md`) — the full JOIN matrix (rows 1/2/3) with worked examples.
- Multi-cluster federation operator guide (`federation_operator_guide.md`) — the Pro+ path: JOIN across separate ES clusters.
- Known Limitations & Roadmap (`../sql/known_limitations.md`) — what works in the current release vs what's coming.

---

## Telemetry

The JDBC driver sends one anonymous usage ping per day (no IP, no SQL, no PII). Opt out either on the JDBC URL — `jdbc:elastic://localhost:9200?telemetry=false` — or with `softclient4es.telemetry.enabled = false` on your application classpath. See [Telemetry & Privacy](telemetry.md) for the full field list and per-surface details.

---

## License

The JDBC driver is licensed under the **Elastic License 2.0** — free to use, not open source.
