[Back to index](README.md)
## Type Conversion Functions

---

### CAST / CONVERT

Cast expression to a target SQL type.

**Syntax:**
```sql
CAST(expr AS TYPE)
CONVERT(expr, TYPE)
```

**Inputs:**
- `expr` - Expression to convert
- `TYPE` - Target data type:
  - `VARCHAR` / `STRING` / `CHAR` / `TEXT` / `KEYWORD`
  - `INT` / `INTEGER` / `BIGINT` / `SMALLINT` / `TINYINT` / `SIGNED` / `UNSIGNED`
  - `DOUBLE` / `FLOAT` / `REAL` / `DECIMAL` / `NUMERIC` / `DEC`
  - `BOOLEAN`
  - `DATE`
  - `TIMESTAMP` / `DATETIME`
  - `TIME`
  - `BINARY` / `VARBINARY`

A length, precision or scale may be written on any type SQL parameterises — `CHAR(10)`,
`VARCHAR(255)`, `DECIMAL(10,2)`, `INT(11)`, `TIMESTAMP(3)` — and is **accepted and ignored**.

Three limitations, stated plainly rather than hidden:

> - `SIGNED` and `UNSIGNED` are both 64-bit **signed** integers (`BIGINT`). Elasticsearch's
>   `unsigned_long` is not addressable from a cast, so a value above `Long.MAX_VALUE` is not
>   representable.
> - `DECIMAL` / `NUMERIC` / `DEC` are **approximate**: they map to `DOUBLE`. Elasticsearch has no
>   exact decimal type.
> - A precision or length is **ignored** — no rounding, no truncation. Nothing pretends otherwise:
>   the statement re-renders **without** it (`CAST(x AS DECIMAL(10,2))` becomes
>   `CAST(x AS DOUBLE)`, `CHAR(10)` becomes `CHAR`), so every artifact that echoes a statement —
>   `SHOW CREATE TABLE`, a materialized view's `.sql`, a log line — shows the type the engine
>   actually applied.
>
> `BOOL` is still not a cast target; write `BOOLEAN`. `BLOB`, `CLOB`, `BIT`, `MONEY`, `UUID` and
> `INTERVAL` as a type are rejected.

`CONVERT(expr USING <charset>)` is accepted as a synonym for `CONVERT(expr, VARCHAR)`:
Elasticsearch stores UTF-8 throughout, so the charset is parsed and dropped.

`CONVERT` also accepts the Transact-SQL argument order, the type first: `CONVERT(BIGINT, expr)` is
`CONVERT(expr, BIGINT)`.

**Output:**
- Value converted to target `TYPE`

**Behavior:**
- Throws error if conversion fails
- Use `TRY_CAST` for safe conversion
- A cast cannot wrap an **aggregate result** — cast the aggregate's input instead
  (`MAX(salary::BIGINT)`, not `MAX(salary)::BIGINT`). See
  [Type Conversion](type_conversion.md#restriction-cast-the-input-of-an-aggregate-not-its-result).

**Examples:**

**Numeric Conversions:**
```sql
-- Convert to DOUBLE
SELECT CAST(salary AS DOUBLE) AS s FROM emp;
-- Result: 12345.0

-- Integer to DOUBLE
SELECT CAST(100 AS DOUBLE) AS d;
-- Result: 100.0

-- String to INT
SELECT CAST('123' AS INT) AS i;
-- Result: 123

-- String to DOUBLE
SELECT CAST('123.45' AS DOUBLE) AS d;
-- Result: 123.45

-- DOUBLE to INT (truncates toward zero)
SELECT CAST(123.99 AS INT) AS i;
-- Result: 123

-- Integer to a NARROWER integer: the high-order bits are discarded, i.e. it WRAPS. It does not
-- clamp to the target's range and it does not raise - Java/Painless cast semantics. Engines that
-- clamp, or reject, an out-of-range narrowing will disagree.
SELECT CAST(300 AS TINYINT) AS b;
-- Result: 44

-- Using CONVERT alias
SELECT CONVERT(salary, DOUBLE) AS s FROM emp;
-- Result: 12345.0
```

**String Conversions:**
```sql
-- Number to VARCHAR
SELECT CAST(12345 AS VARCHAR) AS str;
-- Result: '12345'

-- DOUBLE to VARCHAR
SELECT CAST(123.45 AS VARCHAR) AS str;
-- Result: '123.45'

-- Boolean to VARCHAR
SELECT CAST(true AS VARCHAR) AS str;
-- Result: 'true'

-- Date to VARCHAR
SELECT CAST(CURRENT_DATE AS VARCHAR) AS date_str;
-- Result: '2025-10-27'

-- A DATE, TIMESTAMP, DATETIME or TIME column cast to VARCHAR prints SQL's text, in UTC
-- (d holding 2025-01-06, ts holding 2025-01-06T10:30:00Z, t holding 10:30:00)
SELECT CAST(d AS VARCHAR), CAST(ts AS VARCHAR), CAST(t AS VARCHAR) FROM events;
-- Result: '2025-01-06', '2025-01-06 10:30:00', '10:30:00'
```

A date, timestamp or time converted to text prints the text SQL prints for its type, in UTC:
`YYYY-MM-DD` for a `DATE`, `YYYY-MM-DD HH:MM:SS` (with its fraction, if any: `10:30:00.12`) for a
`TIMESTAMP` or `DATETIME`, `HH:MM:SS` for a `TIME`. The rule is the same wherever the text is
produced: `CAST` / `::VARCHAR`, `CONCAT`, the string functions (`UPPER`, `LENGTH`, `REPLACE`,
`SUBSTRING`, …), in a `SELECT`, a `WHERE`, a `GROUP BY` key and a computed column
(`SCRIPT AS`). A `DATE` column holding an instant prints its UTC day (`2025-01-31T20:30:00Z` gives
`'2025-01-31'`).

Before `0.26.0`, it was the stored instant's ISO text (`'2025-01-06T00:00Z'`,
`'2025-01-06T10:30Z'`). A filter that compares a converted date with that text, such as
`WHERE CAST(d AS VARCHAR) = '2025-01-06T00:00Z'`, no longer matches; compare with SQL's text
(`= '2025-01-06'`) or with the date itself (`WHERE d = '2025-01-06'`). A year outside 0001–9999 and
a fraction finer than the microsecond (a `date_nanos` value) print as Java prints them
(`+10000-01-01`, `10:30:00.123456789`), which differs from DuckDB.

**Date and Time Conversions:**
```sql
-- String to DATE. Both the dash and the slash layout are accepted.
SELECT CAST('2025-01-10' AS DATE) AS d;
-- Result: 2025-01-10

SELECT CAST('2025/01/10' AS DATE) AS d;
-- Result: 2025-01-10

-- String to TIMESTAMP. The ISO spelling and the SQL-standard space-separated spelling are both
-- accepted, and a missing zone defaults to UTC. An explicit offset always wins.
SELECT CAST('2025-01-10T14:30:00Z' AS TIMESTAMP) AS ts;
-- Result: 2025-01-10T14:30:00Z

SELECT CAST('2025-01-10 14:30:00' AS TIMESTAMP) AS ts;
-- Result: 2025-01-10T14:30:00Z

SELECT CAST('2025-01-10T14:30:00+01:00' AS TIMESTAMP) AS ts;
-- Result: 2025-01-10T13:30:00Z

-- Timestamp to DATE
SELECT CAST(CURRENT_TIMESTAMP AS DATE) AS d;
-- Result: 2025-10-27

-- A DAY-FIRST date still RAISES, on purpose: `10/01/2025` could be 10 January or 1 October, and
-- guessing between them is how a date silently becomes a different date. Write it ISO-first.
-- SELECT CAST('10/01/2025' AS DATE) AS d;   -- error

-- Epoch MILLISECONDS to TIMESTAMP. WARNING - the operand is read as milliseconds, not seconds, so
-- a seconds-precision epoch lands in 1970. Multiply by 1000, or use a millisecond epoch.
SELECT CAST(1704902400000 AS TIMESTAMP) AS ts;
-- Result: 2024-01-10 16:00:00

-- The same over an integer or decimal column (created_ms), in a SELECT, in WHERE and in a
-- computed column; a fraction of a millisecond is dropped, toward zero
SELECT CAST(created_ms AS TIMESTAMP) AS created_at FROM events;
```

**Temporal casts in a query** (*since `0.24.0`*):

- A date-only string cast to `TIMESTAMP` or `DATETIME` is its midnight UTC:
  `CAST('2024-01-03' AS TIMESTAMP)` is `2024-01-03T00:00:00Z`, over a `KEYWORD` column too.
- A `DATE` value cast to `BIGINT` is the epoch milliseconds of its midnight UTC, and cast to `TIME`
  is `00:00:00`: this holds for a `CAST(… AS DATE)`, `CURRENT_DATE`, a `DATE` literal, `LAST_DAY` and
  a `CASE` / `COALESCE` / `NULLIF` / `GREATEST` / `LEAST` that answers a `DATE`. A `DATE` **column**
  answers its stored instant: `CAST(d AS BIGINT)` is that instant's epoch milliseconds, and
  `CAST(d AS TIME)` its time of day in UTC.
- A temporal expression cast to `TIME`, `DATE` or `BIGINT` converts its value:
  `CAST(DATE_TRUNC(ts, HOUR) AS TIME)` is the time of day, `AS DATE` the day, `AS BIGINT` the epoch
  milliseconds.
- A number cast to `DATE` is refused, as PostgreSQL refuses it (`(d - d2)::DATE`); a number cast to
  `TIMESTAMP` is read as epoch milliseconds, as above.
- `CAST(NULL AS VARCHAR)` is `NULL`, not the text `'null'`.

DuckDB refuses a `DATE` cast to `BIGINT` or to `TIME`; the values above are this engine's rule.

**Boolean Conversions:**

A cast TO `BOOLEAN` follows the C rule: **zero is false and every other number is true**, and a
string is read by `Boolean.parseBoolean`, so `'true'` (in any case) is true and **every other
string is false**.

> The sharp edge worth knowing: the numeric rule applies to a numeric OPERAND, not to a string that
> looks numeric. `CAST('1' AS BOOLEAN)` is **false**, because `'1'` is not the word `true`. Cast it
> to a number first — `CAST(CAST('1' AS INT) AS BOOLEAN)` — or compare instead (`col = '1'`).

```sql
-- Number to BOOLEAN
SELECT CAST(1 AS BOOLEAN) AS b;
-- Result: true

SELECT CAST(0 AS BOOLEAN) AS b;
-- Result: false

-- String to BOOLEAN
SELECT CAST('true' AS BOOLEAN) AS b;
-- Result: true

SELECT CAST('false' AS BOOLEAN) AS b;
-- Result: false

-- A numeric STRING is not the word 'true', so it is false
SELECT CAST('1' AS BOOLEAN) AS b;
-- Result: false

-- Boolean to INT
SELECT CAST(true AS INT) AS i;
-- Result: 1

SELECT CAST(false AS INT) AS i;
-- Result: 0
```

**Decimal/Numeric Conversions:**

> The precision and scale are parsed and IGNORED - there is no rounding and no padding, and the
> target is `DOUBLE`. The statement re-renders as `CAST(x AS DOUBLE)` so what the engine applied is
> always visible.

```sql
-- The scale is NOT applied: no rounding to 2 decimal places
SELECT CAST(123.456 AS DECIMAL(10, 2)) AS dec;
-- Result: 123.456

-- String to DECIMAL
SELECT CAST('123.456' AS DECIMAL(10, 3)) AS dec;
-- Result: 123.456

-- INT to DECIMAL: widened to a double, NOT padded to the scale
SELECT CAST(100 AS DECIMAL(10, 2)) AS dec;
-- Result: 100.0
```

**Practical Examples:**

**1. Normalize data types in queries:**
```sql
-- Ensure consistent numeric types
SELECT 
  product_id,
  CAST(price AS DECIMAL(10, 2)) AS price,
  CAST(quantity AS INT) AS quantity
FROM products;
```

**2. Convert for calculations:**
```sql
-- A cast is NOT needed to avoid integer division: since 0.24.0 `/` always yields a floating-point
-- result, whatever its operands are (see the `/` operator in operators.md)
SELECT 
  order_id,
  total_items,
  total_price,
  total_price / total_items AS avg_price
FROM orders;

-- What a cast IS for here: reading a NUMBER out of a text column
SELECT CAST(amount_str AS DOUBLE) + fee AS total FROM payments;
```

> ⚠️ A cast still decides what the OPERAND is — `CAST(price AS INTEGER) / 2` over `7.5` divides
> `7`, not `7.5`, and answers `3.5`. What it no longer decides is whether the **division** is
> integral: it never is.

**3. Format output:**
```sql
-- Convert numbers to strings for display
SELECT 
  product_id,
  CONCAT('$', CAST(price AS VARCHAR)) AS formatted_price,
  CONCAT(CAST(quantity AS VARCHAR), ' units') AS stock_info
FROM products;
```

**4. Date string parsing:**
```sql
-- Parse date strings from different formats
SELECT 
  order_id,
  order_date_str,
  CAST(order_date_str AS DATE) AS order_date
FROM orders
WHERE CAST(order_date_str AS DATE) >= '2025-01-01';
```

**5. Type conversion in JOIN conditions:**
```sql
-- Convert types for joining: ON compares columns only, so the cast is made in a derived table
SELECT 
  o.order_id,
  p.product_name
FROM (SELECT order_id, CAST(product_id AS VARCHAR) AS product_code FROM orders) AS o
JOIN products AS p ON o.product_code = p.product_code;
```

**6. Boolean logic:**
```sql
-- Convert flags to boolean
SELECT 
  user_id,
  username,
  CAST(is_active AS BOOLEAN) AS active,
  CAST(is_verified AS BOOLEAN) AS verified
FROM users
WHERE CAST(is_active AS BOOLEAN) = true;
```

**Error Cases (will throw errors):**
```sql
-- Invalid string to INT
SELECT CAST('not-a-number' AS INT);
-- ERROR: Cannot cast 'not-a-number' to INT

-- Invalid date format
SELECT CAST('invalid-date' AS DATE);
-- ERROR: Cannot parse date
```

---

### TRY_CAST / SAFE_CAST

Attempt a cast and return NULL on failure (safer alternative).

**Syntax:**
```sql
TRY_CAST(expr AS TYPE)
SAFE_CAST(expr AS TYPE)
```

**Inputs:**
- `expr` - Expression to convert
- `TYPE` - Target data type (same as CAST)

**Output:**
- Value converted to target `TYPE`, or `NULL` if conversion fails. ⚠️ To `DATE`, `TIME` or `TIMESTAMP`, a
  text that does not convert still fails the query

**Behavior:**
- Returns `NULL` instead of throwing error on failure
- Useful for handling dirty/inconsistent data
- Safe for data validation and cleaning
- `TRY_CAST(…) IS NULL` and `TRY_CAST(…) IS NOT NULL` are parse errors, in a `WHERE` and in a `CASE`. To
  find what is missing or does not convert, replace the `NULL` by a value the column cannot hold,
  `COALESCE(TRY_CAST(x AS DOUBLE), -1) = -1`, or compute the cast in a
  [derived table](dql_statements.md#derived-tables) (run by the relational engine) and test its column
- ⚠️ `ISNULL(TRY_CAST(x AS DOUBLE))` and `ISNOTNULL(TRY_CAST(x AS DOUBLE))` are accepted but test the
  column `x`, not the conversion: `'abc'` is not NULL for them

**Examples:**

**Safe Numeric Conversions:**
```sql
-- Invalid string to INT returns NULL
SELECT TRY_CAST('not-a-number' AS INT) AS maybe_null;
-- Result: NULL

-- Valid conversion works normally
SELECT TRY_CAST('123' AS INT) AS valid;
-- Result: 123

-- Using SAFE_CAST alias
SELECT SAFE_CAST('invalid' AS DOUBLE) AS result;
-- Result: NULL

-- Mixed valid/invalid data
SELECT 
  value,
  TRY_CAST(value AS INT) AS parsed_value
FROM raw_values;
-- Results:
-- '123' -> 123
-- 'abc' -> NULL
-- '456' -> 456
```

**Safe Date Conversions:**
```sql
-- Valid date works
SELECT TRY_CAST('2025-01-10' AS DATE) AS d;
-- Result: 2025-01-10

-- Keep the texts that have the shape of a date, then convert them
SELECT 
  date_str,
  CAST(date_str AS DATE) AS parsed_date
FROM dates_table
WHERE date_str RLIKE '[0-9]{4}[-/][0-9]{2}[-/][0-9]{2}';
```

**In a computed column:**

```sql
-- convert what can be converted, leave the rest NULL
CREATE TABLE orders (
  id INT,
  zip_code KEYWORD,
  zip_n BIGINT SCRIPT AS (TRY_CAST(zip_code AS BIGINT))
);
```

`'75001'` stores `zip_n = 75001`; `'N/A'` is indexed with `zip_n` set to `NULL` — the `_source`
carries `"zip_n": null` and no doc value is written, so the row is skipped by
`WHERE zip_n IS NOT NULL` and by any aggregation over `zip_n`. The document is always stored. See
[DDL statements](ddl_statements.md#computed-columns-script-as-and-stored).

A failed safe cast is a NULL operand for whatever wraps it, following the same rule as a column that
is null: `UPPER(...)`, `LENGTH(...)`, `ABS(...)` and `ROUND(...)` over it are `NULL` for that row,
while `CONCAT(TRY_CAST(zip_code AS BIGINT), '-X')` is `'-X'`, because `CONCAT` skips a NULL
argument, as DuckDB does.

> Before **0.24.0** a safe cast in a computed column produced a malformed script, so the
> `CREATE TABLE` itself failed.
>
> From **0.24.0** `NULLIF` over a cast works too — `NULLIF(TRY_CAST(zip_code AS BIGINT), 0)` and
> `NULLIF(CAST(zip_code AS BIGINT), 0)` alike, in a computed column, a projection and a `WHERE`.
> Before 0.24.0 both were rejected with a script compile error, because the comparison was decided
> by the column's declared type (`KEYWORD`) rather than by what the cast RENDERS. See
> [NULLIF](functions_conditional.md#nullif) for the one shape that is still refused: comparing a
> value that really is text with a number.

**Safe Boolean Conversions:**

> `TRY_CAST` catches a conversion that RAISES. A cast to `BOOLEAN` never raises — every string that
> is not the word `true` is simply `false` — so `TRY_CAST(<anything> AS BOOLEAN)` behaves exactly
> like `CAST`, and never yields `NULL`.

```sql
-- Not the word 'true', so it is false - NOT null
SELECT TRY_CAST('maybe' AS BOOLEAN) AS b;
-- Result: false

SELECT TRY_CAST('true' AS BOOLEAN) AS b1,
       TRY_CAST('false' AS BOOLEAN) AS b2,
       TRY_CAST('1' AS BOOLEAN) AS b3;
-- Results: true, false, false
```

**Practical Examples:**

**1. Data validation and cleaning:**
```sql
-- Identify missing and invalid data: -1 is a price no product has
SELECT 
  product_id,
  price_str,
  TRY_CAST(price_str AS DOUBLE) AS price,
  CASE 
    WHEN COALESCE(TRY_CAST(price_str AS DOUBLE), -1) = -1 
    THEN 'Invalid'
    ELSE 'Valid'
  END AS validation_status
FROM raw_products;

-- The same where any number is a possible value
SELECT 
  r.product_id,
  CASE WHEN r.price IS NULL THEN 'Invalid' ELSE 'Valid' END AS validation_status
FROM (SELECT product_id, TRY_CAST(price_str AS DOUBLE) AS price FROM raw_products) AS r;
```

**2. Handle missing or corrupt data:**
```sql
-- Use COALESCE with TRY_CAST for defaults
SELECT 
  order_id,
  COALESCE(TRY_CAST(quantity_str AS INT), 0) AS quantity,
  COALESCE(TRY_CAST(price_str AS DOUBLE), 0.0) AS price
FROM orders_import;
```

**3. Filter out invalid records:**
```sql
-- Only process valid conversions: a comparison does not keep the rows that do not convert
SELECT 
  user_id,
  age_str,
  TRY_CAST(age_str AS INT) AS age
FROM users_raw
WHERE TRY_CAST(age_str AS INT) >= 0;
```

**4. Data quality reporting:**
```sql
-- Count valid vs invalid conversions
SELECT 
  COUNT(*) AS total_records,
  COUNT(p.price) AS valid_prices,
  COUNT(*) - COUNT(p.price) AS invalid_prices,
  COUNT(p.price) * 100.0 / COUNT(*) AS valid_percentage
FROM (SELECT TRY_CAST(price_str AS DOUBLE) AS price FROM products_import) AS p;
```

Convert in a derived table, as here, before you aggregate: `COUNT(TRY_CAST(price_str AS DOUBLE))` counts
every text of the column, valid or not, and Elasticsearch refuses `SUM(TRY_CAST(price_str AS DOUBLE))`
over a text column.

**5. Safe type conversion in calculations:**
```sql
-- Avoid errors in calculations
SELECT 
  product_id,
  name,
  TRY_CAST(price AS DOUBLE) * TRY_CAST(quantity AS INT) AS total_value
FROM products
WHERE TRY_CAST(price AS DOUBLE) >= 0
  AND TRY_CAST(quantity AS INT) >= 0;
```

**6. Multiple conversion attempts:**
```sql
-- Try multiple formats: 12.5, then 12,5
SELECT 
  amount_str,
  COALESCE(
    TRY_CAST(amount_str AS DOUBLE),
    TRY_CAST(REPLACE(amount_str, ',', '.') AS DOUBLE)
  ) AS amount
FROM amount_strings;
```

**7. ETL data validation:**
```sql
-- Validate imported data before processing
SELECT 
  row_id,
  customer_id,
  amount,
  CASE
    WHEN COALESCE(TRY_CAST(customer_id AS INT), -1) = -1 
      THEN 'Invalid customer_id'
    ELSE 'Invalid amount'
  END AS validation_error
FROM staging_orders
WHERE COALESCE(TRY_CAST(customer_id AS INT), -1) = -1
   OR COALESCE(TRY_CAST(amount AS DOUBLE), -1) = -1;
```

**8. Safe aggregations:**
```sql
-- Aggregate only valid numeric values
SELECT 
  p.category,
  COUNT(*) AS total_products,
  COUNT(p.price) AS products_with_valid_price,
  AVG(p.price) AS avg_price,
  SUM(p.price) AS total_value
FROM (SELECT category, TRY_CAST(price_str AS DOUBLE) AS price FROM products_raw) AS p
GROUP BY p.category;
```

**9. Conditional conversion:**
```sql
-- Apply different conversions based on conditions: one column per type
SELECT 
  field_name,
  field_value,
  CASE WHEN field_name = 'age' THEN TRY_CAST(field_value AS INT) END AS age,
  CASE WHEN field_name = 'salary' THEN TRY_CAST(field_value AS DOUBLE) END AS salary
FROM dynamic_fields;
```

**10. Data migration with validation:**
```sql
-- Migrate data with quality checks
INSERT INTO products_clean (
  product_id,
  name,
  price,
  quantity
)
SELECT 
  product_id,
  name,
  TRY_CAST(price_str AS DOUBLE) AS price,
  TRY_CAST(quantity_str AS INT) AS quantity
FROM products_staging
WHERE TRY_CAST(price_str AS DOUBLE) >= 0
  AND TRY_CAST(quantity_str AS INT) >= 0;
```

---

### CAST vs TRY_CAST Comparison

| Feature               | CAST                  | TRY_CAST              |
|-----------------------|-----------------------|-----------------------|
| On conversion failure | Throws error          | Returns NULL (to `DATE`, `TIME` or `TIMESTAMP`: throws error) |
| Use case              | Clean, validated data | Dirty, uncertain data |
| Performance           | Slightly faster       | Slightly slower       |
| Data validation       | Manual required       | Built-in              |
| Error handling        | Must use try-catch    | Automatic             |
| NULL handling         | Propagates NULL       | Propagates NULL       |

**When to use CAST:**
- Data is already validated
- You want to catch errors explicitly
- Performance is critical
- Conversion should never fail

**When to use TRY_CAST:**
- Working with user input
- Importing external data
- Data quality is uncertain
- Need graceful error handling
- ETL/data cleaning operations
- Want to filter invalid data

---

### Common Type Conversion Patterns

**1. String to Number (safe):**
```sql
SELECT 
  COALESCE(TRY_CAST(value AS INT), 0) AS safe_int,
  COALESCE(TRY_CAST(value AS DOUBLE), 0.0) AS safe_double
FROM data_table;
```

**2. Number to String (formatted):**
```sql
SELECT 
  CONCAT('$', CAST(ROUND(price, 2) AS VARCHAR)) AS formatted_price
FROM products;
```

**3. Date String Parsing (flexible):**
```sql
-- Both 2025-01-10 and 2025/01/10
SELECT 
  CAST(date_str AS DATE) AS parsed_date
FROM dates;
```

**4. Boolean Flags:**
```sql
SELECT 
  CAST(CASE 
    WHEN status = 'active' THEN 1 
    ELSE 0 
  END AS BOOLEAN) AS is_active
FROM users;
```

**5. Type-safe Calculations:**
```sql
SELECT 
  CAST(numerator AS DOUBLE) / CAST(denominator AS DOUBLE) AS ratio
FROM calculations
WHERE denominator != 0;
```

---

### Type Conversion Summary Table

| From Type  | To Type   | CAST Example                  | Notes                           |
|------------|-----------|-------------------------------|---------------------------------|
| VARCHAR    | INT       | `CAST('123' AS INT)`          | Must be valid integer string    |
| VARCHAR    | DOUBLE    | `CAST('123.45' AS DOUBLE)`    | Must be valid number string     |
| VARCHAR    | DATE      | `CAST('2025-01-10' AS DATE)`  | Must be valid date format       |
| VARCHAR    | BOOLEAN   | `CAST('true' AS BOOLEAN)`     | `'true'` is true, ALL else false |
| INT        | VARCHAR   | `CAST(123 AS VARCHAR)`        | Always succeeds                 |
| INT        | DOUBLE    | `CAST(123 AS DOUBLE)`         | Always succeeds                 |
| INT        | BOOLEAN   | `CAST(1 AS BOOLEAN)`          | 0=false, non-zero=true          |
| DOUBLE     | INT       | `CAST(123.99 AS INT)`         | Truncates decimal               |
| DOUBLE     | VARCHAR   | `CAST(123.45 AS VARCHAR)`     | Always succeeds                 |
| BIGINT     | TIMESTAMP | `CAST(epoch_ms AS TIMESTAMP)` | Epoch milliseconds, UTC         |
| DATE       | VARCHAR   | `CAST(date_col AS VARCHAR)`   | `YYYY-MM-DD`, the UTC day (`2024-01-03`) |
| DATE       | TIMESTAMP | `CAST(date_col AS TIMESTAMP)` | Time set to 00:00:00            |
| TIMESTAMP  | DATE      | `CAST(ts_col AS DATE)`        | Drops time component            |
| TIMESTAMP  | VARCHAR   | `CAST(ts_col AS VARCHAR)`     | `YYYY-MM-DD HH:MM:SS[.fraction]`, in UTC (`2024-02-10 23:30:00`) |
| TIME       | VARCHAR   | `CAST(time_col AS VARCHAR)`   | `HH:MM:SS[.fraction]` (`10:30:00`) |
| BOOLEAN    | INT       | `CAST(true AS INT)`           | true=1, false=0                 |
| BOOLEAN    | VARCHAR   | `CAST(true AS VARCHAR)`       | 'true' or 'false'               |

---

### Best Practices

**1. Use TRY_CAST for user input:**
```sql
-- Good
SELECT TRY_CAST(user_input AS INT) FROM form_data;

-- Avoid
SELECT CAST(user_input AS INT) FROM form_data;  -- May fail
```

**2. Validate before CAST:**
```sql
-- Good
SELECT CAST(price AS DOUBLE)
FROM products
WHERE price IS NOT NULL 
  AND price RLIKE '[0-9]+(\\.[0-9]+)?';
```

**3. Provide defaults for failed conversions:**
```sql
-- Good
SELECT COALESCE(TRY_CAST(value AS INT), -1) AS safe_value
FROM data_table;
```

**4. Round with ROUND, not with DECIMAL:**
```sql
-- Good
SELECT ROUND(price, 2) AS price
FROM products;

-- Avoid: the scale is ignored, 12.3456 stays 12.3456
SELECT CAST(price AS DECIMAL(10, 2)) AS price
FROM products;
```

**5. Document conversion logic:**
```sql
-- Good: Clear intent
SELECT 
  order_id,
  -- Convert string price to numeric for calculations
  CAST(price_str AS DECIMAL(10, 2)) AS price
FROM orders;
```

[Back to index](README.md)
