# Informatica Expression-to-SQL Function Reference

Load this reference when translating or reviewing PowerCenter expressions across on-premises SQL dialects (`postgres`, `duckdb`, `oracle`, `teradata`, `spark`, `trino`, `tsql`).

## Conditional & Logical Functions

| Informatica Syntax | Canonical SQL Equivalent | Notes |
| :--- | :--- | :--- |
| `IIF(cond, a, b)` | `CASE WHEN cond THEN a ELSE b END` | 2-arg `IIF(cond, a)` defaults by `a`'s datatype (`0` numeric, `''` string, `NULL` date/time, `FALSE` boolean); fails closed (`INF-PRS-002`) if type is unknown. See rules below. |
| `IIF(ISNULL(x), y, x)` | `COALESCE(x, y)` | Preferred idiomatic null fallback. |
| `ISNULL(x)` | `(x IS NULL)` | Preserves Informatica boolean semantics. |
| `DECODE(TRUE, c1, r1, c2, r2, d)` | `CASE WHEN c1 THEN r1 WHEN c2 THEN r2 ELSE d END` | Searched `CASE`; omit `ELSE` when no default is given. |
| `DECODE(val, k1, r1, k2, r2, d)` | `CASE val WHEN k1 THEN r1 WHEN k2 THEN r2 ELSE d END` | Simple `CASE` on scalar value. |
| `DECODE(val, NULL, r1, k2, r2, d)` | `CASE WHEN (val) IS NULL THEN r1 WHEN (val) = k2 THEN r2 ELSE d END` | Informatica matches a NULL value to a `NULL` search value, so a literal `NULL` search value gives a searched `CASE`. |
| `IN(col, 'a', 'b', 1)` | `(col IN ('a', 'b'))` | A trailing `0`/`1` after string literal values is the CaseFlag. `1` (or no flag) is case-sensitive. |
| `IN(col, 'A', 'b', 0)` | `(LOWER(col) IN ('a', 'b'))` | CaseFlag `0` is case-insensitive. The flag is ignored when no value has letters. |
| `SUM(amt, cond)` / `COUNT(x, cond)` | `SUM(CASE WHEN cond THEN amt END)` | Applies to `SUM`, `COUNT`, `AVG`, `MIN`, `MAX` inside Aggregators. |
| `FIRST(x[, cond])` / `LAST(x[, cond])` | `INF-GEN-006` placeholder | See the FIRST and LAST rules below. Never `MIN` / `MAX`. |
| `ABORT(msg)` | `INF-GEN-006` placeholder | ABORT stops the session; SQL has no equivalent, and a NULL would load bad rows silently. Replace it with a dbt test or an error-row filter. |
| `ERROR(msg)` | `INF-GEN-006` placeholder | Active `ERROR()` skips/rejects the row in PowerCenter; fails closed with `INF-GEN-006` (including `ERROR('transformation error')`). `OUTPUT`-port `DEFAULTVALUE` boilerplate is ignored, and an input-port default can become a row filter (see the port DEFAULTVALUE rules below). |

### IIF omitted value2 rules

- In PowerCenter `IIF(condition, value1 [, value2])`, when `value2` is omitted and `condition` evaluates to `FALSE` or `NULL`, the return value depends on the datatype of `value1`:
  - Numeric (`integer`, `bigint`, `decimal`, `double`, `float`, `number`): returns `0`.
  - String (`string`, `nstring`, `char`, `varchar`, `text`): returns `''` (empty string).
    Oracle stores `''` as `NULL`; see the empty string rules for conditions on it.
  - Date/Time (`date/time`, `date`, `timestamp`): returns `NULL`.
  - Boolean predicates (e.g., `IIF(a > 1, TRUE)`): returns `FALSE`.
- If `value1`'s datatype cannot be determined statically from the expression AST or port/variable type metadata (for example an untyped column reference, a bare `NULL`, or a binary expression), the translator fails closed with `INF-PRS-002` and a `TODO(inf2dbt)` placeholder.

### Empty string rules on Oracle

Oracle stores `''` as `NULL`, so `LTRIM(RTRIM(X)) = ''` is never true there.
PowerCenter keeps them apart: trimming a blank field gives an empty string, which is not NULL.

- A test that can meet an empty string is rewritten on Oracle: `IIF(LENGTH(LTRIM(X)) = 0, ...)` becomes `CASE WHEN (NOT X IS NULL AND (LTRIM(X)) IS NULL) THEN ...`.
  Tests with `!=`, `<`, `NOT`, `DECODE` and `IN` use `CHR(0)` for the empty string where it changes the result.
- `LENGTH`, `INSTR`, `TO_INTEGER` and `TO_DECIMAL` of an empty string give `0`, and `LPAD` / `RPAD` give only padding.
  `COUNT`, `MIN`, `FIRST` and `LAST` include empty strings.
- `ISNULL(LTRIM(X))` and `NVL(LTRIM(X), y)` test `X`, because trimming never gives NULL.
- A column that an earlier transformation computed may hold an empty string or NULL, and Oracle has already lost which one.
  `ISNULL(X)`, `X = ''`, `NVL(X, y)` or `TO_DECIMAL(X)` on such a column blocks with `INF-GEN-006`.
  `X != ''` and `ISNULL(X) OR X = ''` convert, because they treat both the same way.
- `REG_MATCH` with a pattern that matches an empty string, and `GREATEST` / `LEAST` with a possibly empty argument, block with `INF-GEN-006`.
- An empty string written to a column still becomes NULL, as it does when PowerCenter loads Oracle.

### Truth values on Oracle

Oracle 19c has no BOOLEAN type.
A condition used as a value, such as an output port `ISNULL(X)`, becomes `1` or `0`, and a number used as a condition becomes `X <> 0`.

## Date & Time Functions

A bare `{{ run_started_at }}` renders as unquoted datetime text, which is a SQL syntax error; always render it inside a timestamp literal as above.
`SESSSTARTTIME` is the local time of the PowerCenter node, and dbt's `run_started_at` is in UTC.
Set `session_timezone` in `overrides.yml`; without it, every use of `SESSSTARTTIME` blocks with `INF-GEN-006`.
`$PMMappingName`, `$PMFolderName`, `$PMWorkflowName` and `$PMSessionName` become string literals of the mapping being converted.
`$PMWorkflowRunId` becomes `'{{ invocation_id }}'`, the dbt run id, as text.
PowerCenter's run id is an integer, but `invocation_id` is a UUID string, so any numeric use is blocked (`INF-GEN-006`): a numeric Expression or Aggregator port or Lookup default, arithmetic, `SUM` / `AVG`, `TO_INTEGER` / `TO_DECIMAL`, a direct comparison in any expression or in a Filter, Router or Lookup condition, a string port loaded into a numeric target column, and any SQL override that uses it.
Ask the user to either opt into a numeric run id dbt var via `run_id_var` in `overrides.yml` (wired from the Airflow/Cosmos DAG) or keep the column as text.
A string mapping parameter (`$$VAR` of a string type) or any other string value in a numeric Expression or Aggregator port is blocked the same way.
Other `$PM...` and `$Param...` variables become dbt vars with no default, so a missing value fails compile instead of becoming an empty expression.
Mapping parameters and variables with no initial value get the PowerCenter datatype default in `dbt_project.yml`: `''` for strings, `0` for numbers, `1753-01-01 00:00:00` for dates.

| Informatica Syntax | Postgres | DuckDB | Oracle | Spark / Trino |
| :--- | :--- | :--- | :--- | :--- |
| `SYSDATE` | `CURRENT_TIMESTAMP` | `CURRENT_TIMESTAMP AT TIME ZONE 'UTC'` | `SYSDATE` | `CURRENT_TIMESTAMP` |
| `SYSTIMESTAMP` / `SYSTIMESTAMP('US')` / `('NS')` | `CURRENT_TIMESTAMP` | `CURRENT_TIMESTAMP AT TIME ZONE 'UTC'` | `SYSTIMESTAMP` | `CURRENT_TIMESTAMP` |
| `SYSTIMESTAMP('MS')` / `('SS')` | `DATE_TRUNC('MILLISECOND' / 'SECOND', CURRENT_TIMESTAMP)` | same as Postgres | `CAST(SYSTIMESTAMP AS TIMESTAMP(3))` | `DATE_TRUNC(...)` |
| `SESSSTARTTIME` | `TIMESTAMP '{{ run_started_at.astimezone(modules.pytz.timezone("<session_timezone>")).strftime(...) }}'` (dbt run start) | same | same | same (T-SQL: `CAST('...' AS DATETIME2)`) |
| `DATE_DIFF(d1, d2, 'DD')` | `(EXTRACT(EPOCH FROM (CAST(d1 AS TIMESTAMP) - CAST(d2 AS TIMESTAMP))) / 86400.0)` | `((DATE_DIFF('microsecond', CAST(d2 AS TIMESTAMP), CAST(d1 AS TIMESTAMP)) / 1000000.0) / 86400.0)` | `(CAST(d1 AS DATE) - CAST(d2 AS DATE))` (via seconds) | `UNIX_MICROS` / `DATE_DIFF('millisecond', ...)` difference |
| `DATE_DIFF(d1, d2, 'MM')` | month index of d1 minus month index of d2 (see below) | same formula with `LAST_DAY` | `MONTHS_BETWEEN(d1, d2)` | same formula with `LAST_DAY` / `LAST_DAY_OF_MONTH` |
| `ADD_TO_DATE(d, 'DD', n)` | `(d + (n) * INTERVAL '1 DAY')` | `(d + (n) * INTERVAL '1 DAY')` | `(d + NUMTODSINTERVAL(n, 'DAY'))` | `TIMESTAMPADD(DAY, n, d)` / `DATE_ADD('day', n, d)` |
| `GET_DATE_PART(d, 'YYYY')` | `EXTRACT(YEAR FROM d)` | `EXTRACT(YEAR FROM d)` | `EXTRACT(YEAR FROM d)` | `EXTRACT(YEAR FROM d)` |
| `GET_DATE_PART(d, 'DDD')` | `EXTRACT(DOY FROM d)` | `EXTRACT(DAYOFYEAR FROM d)` | `CAST(TO_CHAR(d, 'DDD') AS INT)` | `DAYOFYEAR(d)` / `EXTRACT(DOY FROM d)` |
| `TRUNC(dt)` | `DATE_TRUNC('day', dt)` | `DATE_TRUNC('day', dt)` | `TRUNC(dt)` | `DATE_TRUNC('day', dt)` |
| `TO_DATE(s, 'YYYYMMDD')` | `CAST(TO_TIMESTAMP(s, 'YYYYMMDD') AS TIMESTAMP)` | `STRPTIME(s, '%Y%m%d')` | `TO_DATE(s, 'YYYYMMDD')` | `TO_TIMESTAMP(s, 'yyyyMMdd')` / `DATE_PARSE(s, '%Y%m%d')` |
| `TO_DATE(s)` | `CAST(TO_TIMESTAMP(s, 'MM/DD/YYYY HH24:MI:SS') AS TIMESTAMP)` | `STRPTIME(s, '%m/%d/%Y %H:%M:%S')` | `TO_DATE(s, 'MM/DD/YYYY HH24:MI:SS')` | same default format |
| `TO_CHAR(d)` | `TO_CHAR(d, 'MM/DD/YYYY HH24:MI:SS')` | `STRFTIME(d, '%m/%d/%Y %H:%M:%S')` | `TO_CHAR(d, 'MM/DD/YYYY HH24:MI:SS')` | `DATE_FORMAT(d, 'MM/dd/yyyy HH:mm:ss')` / `DATE_FORMAT(d, '%m/%d/%Y %T')` |
| `TO_CHAR(d, 'YYYYMMDD')` | `TO_CHAR(d, 'YYYYMMDD')` | `STRFTIME(d, '%Y%m%d')` | `TO_CHAR(d, 'YYYYMMDD')` | `DATE_FORMAT(d, 'yyyyMMdd')` / `DATE_FORMAT(d, '%Y%m%d')` |

### DATE_DIFF rules

- `DATE_DIFF(d1, d2, fmt)` returns `d1 - d2` as a fractional number in unit `fmt`.
- Accepted formats: `Y`, `YY`, `YYY`, `YYYY` (years); `MM`, `MON`, `MONTH` (months); `D`, `DD`, `DDD`, `DY`, `DAY` (days); `HH`, `HH12`, `HH24` (hours); `MI`; `SS`; `MS`; `US`; `NS`.
- Any other format, or a format that is not a string literal, gives an `INF-PRS-002` ERROR and a `TODO` placeholder.
- Days, hours, minutes, seconds and sub-seconds come from the exact difference in seconds.
- Months use a month index: `year * 12 + month + (time since the start of the month) / (length of that month)`.
  The result is the index of `d1` minus the index of `d2`.
  For example, Jan 1 minus Mar 28 of 1997 gives `-(2 + 27/31) = -2.87097`.
- Years are the month difference divided by 12.
- Oracle and Teradata use `MONTHS_BETWEEN`, which uses 31-day months for the fraction (a known approximation).

### ADD_TO_DATE rules

- Accepted formats are the DATE_DIFF formats: `Y`, `YY`, `YYY`, `YYYY`, `MM`, `MON`, `MONTH`, `D`, `DD`, `DDD`, `DY`, `DAY`, `HH`, `HH12`, `HH24`, `MI`, `SS`, `MS`, `US`, `NS`.
- Any other format (for example `Q`), or a format that is not a string literal, gives an `INF-PRS-002` ERROR and a `TODO` placeholder.
  The translator never falls back to days.
- Units finer than the target can store give `INF-PRS-002`: `NS` on Postgres, DuckDB, Spark and Teradata, and `US` / `NS` on Trino.
- Months and years clamp to the last day of the result month: Jan 31 + 1 month gives Feb 29 (2020), Apr 30 + 1 month gives May 30.
- Postgres and DuckDB: `(d + (n) * INTERVAL '1 <unit>')`; SQL Server: `DATEADD(<unit>, n, d)`; Spark: `TIMESTAMPADD(<unit>, n, d)`; Trino: `DATE_ADD('<unit>', n, d)`.
- Oracle months: `ADD_MONTHS` alone maps a last day of month to the last day of the result month (Apr 30 to May 31), so the translator takes `LEAST` with day-of-month arithmetic. Oracle days to nanoseconds: `NUMTODSINTERVAL`.
- Teradata months: `ADD_MONTHS` (it clamps; `OADD_MONTHS` is the Oracle variant). Teradata days to microseconds: `CAST(n AS INTERVAL <unit>(4))`, which limits one call to 9999 units.

### TO_DATE rules

- `TO_DATE` returns a timestamp that keeps the time of day (Informatica Date/Time), not a SQL `DATE`.
- Without a format, Informatica uses the session DateTime Format String.
  The translator uses `MM/DD/YYYY HH24:MI:SS`, the PowerCenter default.
  Pass `default_date_format` to `translate_expression` when the session uses another format.
- SQL Server and Teradata give `INF-PRS-002`, because their date format conversion is not implemented.

### TO_CHAR rules

- `TO_CHAR(date)` without a format uses the session DateTime Format String, the same default as `TO_DATE` (`MM/DD/YYYY HH24:MI:SS` unless `default_date_format` says otherwise).
  It never depends on Oracle `NLS_DATE_FORMAT` or on the ISO text of a SQL cast.
- `TO_CHAR(number)` gives plain decimal text, as PowerCenter does: a leading zero before the point, no trailing fraction zeros, no exponent, and `.` as the decimal separator (`0.50` gives `'0.5'`, `15.00` gives `'15'`).
  - Oracle: `REGEXP_REPLACE(TO_CHAR(CAST(n AS NUMBER), 'TM9', 'NLS_NUMERIC_CHARACTERS=''.,'''), '^(-?)[.]', '\10.')`, because Oracle drops the leading zero (`'.5'`).
  - Postgres: the text of `CAST(n AS NUMERIC)`, with trailing fraction zeros removed by `REGEXP_REPLACE`.
  - DuckDB, Spark and Trino: the text of `CAST(n AS VARCHAR)`, with trailing fraction zeros removed by `REGEXP_REPLACE`.
  - Teradata and SQL Server give `INF-PRS-002`, because their number text is not guaranteed.
  - Known limit: a Double value keeps the target's shortest digits (DuckDB, Spark and Trino can show an exponent), while PowerCenter rounds a Double to 15 significant digits.
- `TO_CHAR(string)` stays `CAST(x AS VARCHAR)`.
- When the datatype of the value is unknown, `TO_CHAR(x)` gives `INF-PRS-002`, because the text form depends on it.
- `TO_CHAR(date, format)`: Oracle, Postgres and Teradata keep the format, because their `TO_CHAR` reads PowerCenter formats.
  DuckDB, Spark and Trino translate the elements `YYYY`, `YY`, `MM`, `DD`, `HH24`, `HH12`, `HH`, `MI`, `SS` and the separators space `/ - : . ,`.
  Any other element (for example `MON`, `DY`, `DDD`, `Q`, `AM`, `MS`, or quoted text) or a format that is not a string literal gives `INF-PRS-002`, because these dialects render it differently.

### SYSTIMESTAMP rules

- `SYSTIMESTAMP([format])` uses the same clock as `SYSDATE`; on Oracle it is `SYSTIMESTAMP`, because Oracle `SYSDATE` has no fractional seconds.
- The default precision is `US`. `US` and `NS` keep the full database clock precision.
- `MS` and `SS` truncate with `DATE_TRUNC` on Postgres, DuckDB, Spark and Trino. Oracle, Teradata and SQL Server use a `CAST` to `TIMESTAMP(p)` / `DATETIME2(p)`, which rounds.
- Any other format gives `INF-PRS-002`.

### GET_DATE_PART rules

- `GET_DATE_PART(date, format)` extracts the requested integer date/time component and never falls back silently to `YEAR`.
- Accepted formats:
  - Year (`YYYY`, `YYY`, `YY`, `Y`): `EXTRACT(YEAR FROM d)` (`DATEPART(YEAR, d)` on T-SQL), returning the 4-digit year integer.
  - Month (`MM`, `MON`, `MONTH`): `EXTRACT(MONTH FROM d)` (1-12).
  - Day of month (`DD`): `EXTRACT(DAY FROM d)` (1-31).
  - Day of year (`DDD`, 1-366): `EXTRACT(DOY FROM d)` on Postgres, DuckDB (`DAYOFYEAR`), and Trino; `CAST(TO_CHAR(d, 'DDD') AS INT)` on Oracle; `DAYOFYEAR(d)` on Spark; `DATEPART(DAYOFYEAR, d)` on T-SQL; `TD_DAY_OF_YEAR(d)` on Teradata.
  - Hour (`HH`, `HH24`): `EXTRACT(HOUR FROM d)` (0-23).
  - Minute (`MI`): `EXTRACT(MINUTE FROM d)` (0-59).
  - Second (`SS`): integer second 0-59 (`EXTRACT(SECOND FROM d)` on DuckDB, Spark, Trino, and T-SQL; `CAST(FLOOR(EXTRACT(SECOND FROM d)) AS INT)` on Postgres, Oracle, and Teradata to strip fractional seconds).
  - Milliseconds (`MS`, 0-999): `(EXTRACT(MILLISECOND FROM d) % 1000)` on DuckDB; `(CAST(FLOOR(EXTRACT(MILLISECONDS FROM d)) AS INT) % 1000)` on Postgres; `EXTRACT(MILLISECOND FROM d)` on Trino; `DATEPART(MILLISECOND, d)` on T-SQL; `CAST(TO_CHAR(CAST(d AS TIMESTAMP), 'FF3') AS INT)` on Oracle.
  - Microseconds (`US`, 0-999999): `(EXTRACT(MICROSECOND FROM d) % 1000000)` on DuckDB; `(CAST(FLOOR(EXTRACT(MICROSECONDS FROM d)) AS BIGINT) % 1000000)` on Postgres; `DATEPART(MICROSECOND, d)` on T-SQL; `CAST(TO_CHAR(CAST(d AS TIMESTAMP), 'FF6') AS INT)` on Oracle.
  - Nanoseconds (`NS`, 0-999999999): `DATEPART(NANOSECOND, d)` on T-SQL; `CAST(TO_CHAR(CAST(d AS TIMESTAMP(9)), 'FF9') AS INT)` on Oracle; fails closed with `INF-PRS-002` on dialects with coarser timestamp precision.
- Ambiguous formats (`D`, `DY`, `DAY`, `HH12`), invalid/unknown formats (`Q`, `WW`, `YEAR`, etc.), wrong arity, and non-literal format arguments fail closed with `INF-PRS-002` and a `TODO(inf2dbt)` placeholder.

### FIRST and LAST rules

- In an Aggregator, `FIRST(x[, cond])` / `LAST(x[, cond])` return `x` from the first / last input row (in input order) where `cond` is TRUE and `x` is not NULL.
- SQL rows have no input order, and `MIN` / `MAX` give different results.
  Without an order key the translator returns an `INF-GEN-006` ERROR and a `TODO` placeholder.
- With an `overrides.yml` `row_order` entry for the Aggregator (see [overrides.md](overrides.md)), they become an ordered aggregate:
  - Oracle: `MAX(CASE WHEN f THEN x END) KEEP (DENSE_RANK FIRST ORDER BY CASE WHEN f THEN 0 ELSE 1 END, k)`, where `f` is `x IS NOT NULL AND (cond)`, and `LAST` the same way.
  - DuckDB: `FIRST(x ORDER BY k) FILTER (WHERE x IS NOT NULL AND (cond))`, and `LAST(...)` the same way.
  - Postgres: `(ARRAY_AGG(x ORDER BY k) FILTER (WHERE ...))[1]`, or `[CARDINALITY(...)]` for `LAST`.
  - Trino: `ELEMENT_AT(ARRAY_AGG(x ORDER BY k) FILTER (WHERE ...), 1)`, or `-1` for `LAST`.
  - Other dialects: `INF-GEN-006`.

### Concatenation rules

- Informatica `a || b` and `CONCAT(a, b)` treat a NULL operand as an empty string, and return NULL only when all operands are NULL.
- Postgres, DuckDB and SQL Server: `CONCAT(...)`, which skips NULL arguments; Spark: `CONCAT_WS('', ...)`; Trino, Teradata and others: `COALESCE(x, '')` on each operand.
- When no operand is a literal, the result is wrapped in `CASE WHEN a IS NULL AND b IS NULL THEN NULL ELSE ... END`.
- Oracle keeps `||`, because Oracle already ignores NULL operands.
- PowerCenter converts a number or date operand to text before it concatenates.
  The translator does the same with the `TO_CHAR` rules: `BASE_AMT || '-'` with `BASE_AMT = 0.5` gives `'0.5-'` on every dialect (Oracle would give `'.5-'`).
- An operand with an unknown datatype gives `INF-PRS-002`, because the text form of a number or date depends on it.
  A boolean or binary operand also gives `INF-PRS-002`.

## String, Type, & Special Functions

| Informatica Syntax | Canonical SQL Equivalent | Notes |
| :--- | :--- | :--- |
| `TO_CHAR(x)` (1-arg) | Date: session date format; number: plain decimal text; string: `CAST(x AS VARCHAR)` | See the TO_CHAR rules above. An unknown datatype gives `INF-PRS-002`. |
| `TO_INTEGER(x, TRUE)` | `CAST(TRUNC(CAST(x AS DECIMAL(38, 18))) AS INTEGER)` | `TRUE` or a non-zero integer literal truncates toward zero. See the TO_INTEGER rules below. |
| `TO_INTEGER(x)` / `TO_INTEGER(x, FALSE)` | `CAST(ROUND(CAST(x AS DECIMAL(38, 18))) AS INTEGER)` | No flag, `FALSE` or `0` rounds half away from zero. Oracle uses `NUMBER`, Postgres `NUMERIC`. |
| `TO_BIGINT(x[, flag])` | Same as `TO_INTEGER`, cast to `BIGINT` | Same flag rule. |
| `TO_FLOAT(x)` | `CAST(x AS DOUBLE)` | Oracle renders `DOUBLE PRECISION` (`FLOAT(126)`). |
| `TO_DECIMAL(x, s)` | `CAST(x AS DECIMAL(38, s))` | Rounds half away from zero. The scale must be an integer literal from 0 to 28, otherwise `INF-PRS-002`. Teradata: `CAST(TRUNC(n + SIGN(n) * 0.5E-s, s) AS DECIMAL(38, s))`. |
| `TO_DECIMAL(x)` | `CAST(x AS DECIMAL)` on Postgres / `NUMBER` on Oracle; `DECIMAL(38, 10)` elsewhere | Keeps the fraction. The caller can pass `result_scale` (port scale) to get `DECIMAL(38, result_scale)`. |
| `IS_SPACES(x)` | `(CAST(x AS VARCHAR) ~ '^[[:space:]]*$')` / `REGEXP_MATCHES` / `REGEXP_LIKE` / `REGEXP_SIMILAR` / `PATINDEX` | Preserves `NULL` -> `NULL`, `''` and whitespace -> `TRUE`, other text -> `FALSE`. See rules below. |
| `IS_NUMBER(x)` | `(CAST(x AS VARCHAR) ~ '^[[:space:]]*[+-]?([0-9]+(\.[0-9]*)?\|\.[0-9]+)([eE][+-]?[0-9]+)?[[:space:]]*$')` | Preserves `NULL` -> `NULL`, accepts `.5`, `5.`, `+1e5`, `-2.5E-3`, padded numbers. See rules below. |
| `REPLACECHR(flag, s, 'ab', 'x')` | `TRANSLATE(s, 'ab', 'xx')` | See the REPLACECHR and REPLACESTR rules below. |
| `REPLACESTR(1, s, 'ab', 'x')` | `REPLACE(s, 'ab', 'x')` | One case-sensitive old string. |
| `REPLACESTR(0, s, 'a.', 'cd', 'x')` | `REGEXP_REPLACE(s, 'a\.\|cd', 'x', 'gi')` | Several old strings, or case-insensitive. |
| `REG_MATCH(s, pat)` | `REGEXP_FULL_MATCH(s, pat)` / `s ~ '^(?:pat)$'` / `REGEXP_LIKE(s, '\A(?:pat)\z')` | Full-string anchored match (not substring); preserves `NULL` -> `NULL`. See rules below. |
| `SUBSTR(s, pos, len)` | `SUBSTRING(...)`, wrapped in `CASE` when needed | Start 0 acts as 1, a negative start counts from the end, `len <= 0` gives `''`. A negative start before the first character gives `''` (assumption). Oracle keeps native `SUBSTR`. |
| `LPAD` / `RTRIM` | `LPAD(...)` / `RTRIM(...)` | Preserved natively across dialects. |
| `$$MAPPING_VAR` | `{{ var('mapping_var') }}` | Register defaults in `dbt_project.yml` `vars:`. |
| `$$STRING_VAR` (named in `string_vars`) | `'{{ var("string_var") \| string \| replace("'", "''") }}'` | String parameters become quoted, quote-escaped SQL literals. |
| `SETVARIABLE($$V, expr)` | `expr` | Evaluates value in SQL; persist watermark state via dbt incremental `max()` instead of repository variables. |
| `ERROR(msg)` | `INF-GEN-006` placeholder | Active `ERROR()` in any expression (including `ERROR('transformation error')`) rejects the row in PowerCenter and fails closed with `INF-GEN-006` + `TODO(inf2dbt)`. Ignore PowerCenter Designer's `OUTPUT`-port `DEFAULTVALUE` boilerplate; an input-port default can become a row filter (see the port DEFAULTVALUE rules below). |
| `:LKP.name(args)` | Hoisted `LEFT JOIN` CTE in an Expression; blocked elsewhere (see [transformation-matrix.md](transformation-matrix.md)) | Never leave raw `:LKP.*` in emitted SQL (triggers `INF-VAL-001`). |

### TO_INTEGER and TO_BIGINT rules

- PowerCenter `TO_INTEGER(value [, flag])` truncates the decimal portion when the flag is `TRUE` or a non-zero number, and rounds to the nearest integer when the flag is `FALSE`, `0`, or omitted.
  For example, `15.68` gives `15` with `TRUE` and `16` without a flag, and `-15.68` gives `-15` and `-16`.
- A plain `CAST(x AS INTEGER)` is wrong: it ignores the flag, DuckDB casts a `DOUBLE` half to even, and Spark casts by truncation.
- The value is first cast to an exact decimal (Oracle `NUMBER`, Postgres `NUMERIC`, `DECIMAL(38, 18)` elsewhere), so string input and `DOUBLE` input follow the same rule.
- Truncation uses `TRUNC` (Spark: a `BIGINT` cast, Trino: `TRUNCATE`).
  Rounding uses `ROUND` of the exact decimal, which rounds half away from zero on Oracle, Postgres, DuckDB, Spark, Trino and SQL Server.
- Teradata `ROUND` and `DECIMAL` casts follow the `RoundHalfwayMagUp` DBS Control setting, so Teradata uses `TRUNC(n + SIGN(n) * 0.5)`, which rounds half away from zero on every setting.
- A flag that is not `TRUE`, `FALSE` or an integer literal (a port, a parameter, `NULL`, `1.5`) gives `INF-PRS-002`.
  A date, boolean or binary value also gives `INF-PRS-002`.

### Implicit conversion to text

- PowerCenter converts a number or date argument to text in `||`, `CONCAT`, `SUBSTR`, `LPAD`, `RPAD`, `LTRIM`, `RTRIM`, `UPPER`, `LOWER`, `INITCAP`, `LENGTH`, `INSTR`, `REVERSE`, `SOUNDEX`, `REPLACECHR` and `REPLACESTR`.
- The translator converts such an argument explicitly with the TO_CHAR rules, so `SUBSTR(AMT, 1, 3)` with `AMT = 0.50` gives `'0.5'` on Oracle too.
- Concatenation blocks an operand with an unknown datatype (see the concatenation rules); the string functions above keep it unchanged.
- A number or date written into a string port or string target column without `TO_CHAR` is converted the same way: an Expression output port `O_TXT` with the expression `AMT`, an input/output port of type string fed by a decimal port, and a decimal port connected to a string target column.
  On a dialect with no exact text form (Teradata and SQL Server for numbers, SQL Server for dates) the port is blocked with `INF-GEN-006`.
- A value that passes through a string port into a numeric port or column is then text, so it is blocked as a string into a numeric type (`INF-GEN-006`): PowerCenter converts it twice, and the conversion back to a number depends on the session.

### IS_SPACES and IS_NUMBER rules

- Both functions are lowered inline per target dialect, and `inf2dbt` does not emit a Postgres-only `macros/infa_compat` file.
- `IS_SPACES(x)` returns `NULL` when `x` is `NULL`, `TRUE` (`1`) when `x` is `''` or consists solely of whitespace (space, tab, newline, carriage return, formfeed, vertical tab), and `FALSE` (`0`) when `x` contains any non-whitespace character.
- Because `IS_SPACES(NULL)` evaluates to SQL `UNKNOWN` (`NULL`), both `WHERE IS_SPACES(x)` and `WHERE NOT IS_SPACES(x)` drop `NULL` rows, and `IIF(IS_SPACES(x), a, b)` takes the `ELSE` branch on `NULL`.
- `IS_SPACES` dialect forms:
  - Postgres: `(CAST(x AS VARCHAR) ~ '^[[:space:]]*$')`.
  - DuckDB: `(REGEXP_MATCHES(CAST(x AS TEXT), '^[[:space:]]*$'))`.
  - Oracle: `(REGEXP_LIKE(CAST(x AS VARCHAR2(4000)), '^[[:space:]]*$'))`.
    Oracle treats `''` as `NULL`, so Oracle evaluates `IS_SPACES('')` as `NULL` rather than `TRUE`.
  - Teradata: `(REGEXP_SIMILAR(CAST(x AS VARCHAR(4000)), '^[[:space:]]*$') = 1)`.
  - Spark: `(CAST(x AS STRING) RLIKE '\\A\\s*\\z')`; Trino: `(REGEXP_LIKE(CAST(x AS VARCHAR), '\A\s*\z'))`.
  - SQL Server (`tsql`): `NULL`-preserving `CASE` with `PATINDEX('%[^ ' + CHAR(9) + CHAR(10) + CHAR(11) + CHAR(12) + CHAR(13) + ']%', CAST(x AS NVARCHAR(4000))) = 0` compared to `1`.
- `IS_NUMBER(x)` returns `NULL` when `x` is `NULL`, `FALSE` (`0`) for empty (`''`) or whitespace-only strings (`'   '`), `TRUE` (`1`) for valid signed or unsigned integers, decimals with leading or trailing decimal points (`.5`, `-.5`, `5.`, `+5.`), scientific/exponential notation (`+1e5`, `-2.5E-3`, `.5e2`, `5.e+2`), and numbers padded with leading or trailing whitespace, and `FALSE` (`0`) for malformed inputs (`'1e'`, `'1e+'`, `'.'`, `'+'`, `'1,000'`, `'$100'`, `'abc'`, `'NaN'`, `'Infinity'`).
- `IS_NUMBER` dialect forms:
  - Postgres, DuckDB, Oracle, and Teradata match `^[[:space:]]*[+-]?([0-9]+(\.[0-9]*)?|\.[0-9]+)([eE][+-]?[0-9]+)?[[:space:]]*$` via `~`, `REGEXP_MATCHES`, `REGEXP_LIKE`, and `REGEXP_SIMILAR(...) = 1` respectively.
    Whitespace is matched inside the regex instead of calling `TRIM(...)`, so Oracle evaluates `'   '` as `FALSE` rather than `NULL` (Oracle still stores `''` as `NULL`).
  - Spark (`RLIKE`) and Trino (`REGEXP_LIKE`) match `\A\s*[+-]?([0-9]+(\.[0-9]*)?|\.[0-9]+)([eE][+-]?[0-9]+)?\s*\z` so trailing newlines cannot bypass `$`.
  - SQL Server (`tsql`) uses a `NULL`-preserving `CASE` that returns `0` for blank/whitespace-only inputs (guarding `TRY_CAST('' AS FLOAT) = 0`) and checks `TRY_CAST(CAST(x AS NVARCHAR(4000)) AS FLOAT) IS NOT NULL`.
- Wrong argument counts or unsupported dialects fail closed with `INF-PRS-002`.

### REG_MATCH rules

- PowerCenter `REG_MATCH(subject, pattern)` returns `TRUE` (`1`) only when the **entire** `subject` string matches `pattern` (implicit full-string anchoring, not a substring search), `FALSE` (`0`) otherwise, and `NULL` when either `subject` or `pattern` is `NULL`.
- Dialect forms:
  - DuckDB: `REGEXP_FULL_MATCH(s, pat)` (native RE2 full-string match for both literal and dynamic patterns).
  - Teradata: `(REGEXP_SIMILAR(s, pat) = 1)` (`REGEXP_SIMILAR` enforces full-string matching by default).
  - Postgres: `s ~ '^(?:<pat>)$'` for literal patterns (preserving leading inline flags such as `(?i)` before `^`) and `s ~ ('^(?:' || pat || ')$')` for dynamic patterns (`||` preserves `NULL` when `pat` is `NULL`).
  - Spark: `s RLIKE '\\A(?:<pat>)\\z'` for literal patterns and `s RLIKE CONCAT('\\A(?:', pat, ')\\z')` for dynamic patterns.
  - Trino: `REGEXP_LIKE(s, '\A(?:<pat>)\z')` for literal patterns and `REGEXP_LIKE(s, ('\A(?:' || pat || ')\z'))` for dynamic patterns.
  - Oracle: `REGEXP_LIKE(s, '\A(<pat>)\z')` for literal patterns without backreferences (`\1`-`\9`).
    Oracle POSIX ERE lacks non-capturing `(?:...)` groups and Oracle `||` ignores `NULL`, so backreference patterns and dynamic patterns fail closed with `INF-PRS-002`.
  - SQL Server (`tsql`) and other unsupported dialects fail closed with `INF-PRS-002`.

### ERROR() and port DEFAULTVALUE rules

- Active `ERROR(...)` calls inside expressions (including `ERROR('transformation error')`) skip/reject the row in PowerCenter; SQL has no row-rejection equivalent, so every active `ERROR(...)` call fails closed with `INF-GEN-006` and a `TODO(inf2dbt)` placeholder.
- PowerCenter Designer populates `DEFAULTVALUE="ERROR('transformation error')"` as boilerplate on `OUTPUT` ports for runtime evaluation errors (such as division by zero); that output-port boilerplate is ignored unless invoked inside an active `EXPRESSION`.
- On `INPUT` and `INPUT/OUTPUT` ports outside Lookups, a non-empty, non-`NULL` `DEFAULTVALUE` replaces incoming `NULL` values before transformation expressions, filters, router conditions, or join conditions run.
  - `Expression`, `Filter`, `Router`, `Joiner` (wrapping outer-nullable inputs pre-join so unmatched outer rows stay `NULL`), `Sorter`, and pass-through transformations honour valid input-port defaults via `COALESCE(col, default)`.
  - `ERROR(...)` as the whole default of a connected input port skips the rows where that input is NULL, as PowerCenter does.
    On `Expression`, `Filter`, `Router`, `Sorter` and `Update Strategy` it becomes a `where <port> is not null` step, even when nothing else reads the port, with an `INF-GEN-028` warning.
    PowerCenter counts and logs each skipped row, and a session with "Stop on errors" can fail; the model does neither, so compare the row counts.
    It stays blocked in a mapplet, on every other transformation, and on an unconnected port.
  - Input defaults that invoke `ABORT(...)` or use `ERROR(...)` inside a larger expression, fail expression translation, or violate port typeflow fail closed with `INF-GEN-006` / `INF-PRS-002` + `TODO(inf2dbt)`.
  - Input-port `DEFAULTVALUE` on `Aggregator`, `Rank`, `Union`, and non-lookup `Lookup Procedure` input ports fails closed with `INF-GEN-006` + `TODO(inf2dbt)`.

### Native SQL overrides and Source Filter rules

- Source Qualifier `Sql Query`, Lookup `Lookup Sql Override`, `User Defined Join`, and both single-source and multi-source `Source Filter` attributes are transpiled as **native source-dialect SQL**, never as PowerCenter expressions.
- In native SQL (`native_sql=True`), PowerCenter expands `$$VAR` and `$PM*`/`$Param*` textually before sending SQL to the database, **including inside single-quoted string literals** (for example `WHERE CITY = '$$PRM_CITY'`, `TO_DATE('$$RUN_DT', 'YYYY-MM-DD')`, or `CODE LIKE '$$PREFIX%'`).
  Quoted parameters render as quote-escaped dbt vars (`'{{ var("prm_city") | string | replace("'", "''") }}'`), while SQL `--` and `/* */` comments are left untouched.
  In PowerCenter expressions (`native_sql=False`), `'$$VAR'` inside single quotes remains a literal string.
- When an Oracle `Source Filter` or `User Defined Join` compares directly against an empty string literal (`= ''`, `<> ''`, `IN ('', ...)`, `BETWEEN`) and targets a non-Oracle SQL dialect, conversion fails closed with `INF-GEN-006` because Oracle treats `''` as `NULL` (always `UNKNOWN`).
- Bare ISO date/timestamp literals (`'YYYY-MM-DD'`, `'YYYY-MM-DD HH:MM:SS'`) compared against known temporal columns in native filters are promoted to dialect-safe typed literals (`TO_DATE('YYYY-MM-DD', 'YYYY-MM-DD')` on Oracle to avoid `ORA-01861`; `CAST(... AS DATE)` / `CAST(... AS TIMESTAMP)` / `DATETIME2` on other dialects).

### REPLACECHR and REPLACESTR rules

- CaseFlag `0` or `NULL` is case-insensitive; any other number is case-sensitive.
  A CaseFlag that is not a literal gives `INF-PRS-002`.
- Old strings and the REPLACECHR character set must be string literals (or `NULL`); otherwise `INF-PRS-002`.
  `NULL` or `''` old strings are ignored; when none is left, the input is returned unchanged.
- A `NULL` or `''` new value removes the matches. REPLACECHR uses only the first character of the new value.
- REPLACECHR: `TRANSLATE` on Postgres, DuckDB, Spark, Trino and Oracle. Case-insensitive matching adds the upper and lower case of each character to the set.
  Oracle removal maps a kept sentinel character, because Oracle `''` is `NULL`.
- REPLACESTR replaces all old strings in one left-to-right pass, so a replacement is never matched again.
  One case-sensitive old string uses `REPLACE`. Otherwise the old strings become one escaped regex alternation (`REGEXP_REPLACE` with `g`/`gi`, Oracle and Teradata match parameter `c`/`i`, Spark and Trino `(?i)`).
- REPLACESTR gives `INF-PRS-002` when an old string is a prefix of another (the match order is then ambiguous), or when a regex replacement contains `\` or `$`.
- SQL Server and Teradata (REPLACECHR), and SQL Server (REPLACESTR), give `INF-PRS-002`, because their string matching depends on the column collation.

## Untranslated functions

- Rewrites repeat until the expression is stable, so functions nested at any depth (for example `TO_DECIMAL` inside `TO_CHAR` inside an inlined `SUBSTR` variable) are translated.
- An Informatica-only function call that is still present after translation (for example `REG_EXTRACT`, or `IIF` with a wrong argument count) gives an `INF-PRS-002` ERROR and a `TODO` placeholder. It is never passed through.

## Datatype Notes

- A source `date` (Oracle `DATE` carries a time of day) and SQL Server / Teradata `datetime` map to `timestamp` (`datetime2` on SQL Server, `timestamp(6)` on Teradata), so the time of day is kept.
  The Oracle target keeps `DATE`.
