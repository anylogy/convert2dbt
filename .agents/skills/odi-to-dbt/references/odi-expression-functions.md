# ODI 12c Expression & Substitution Lowering Guide

## Resolution Order (`convert/expr_translator.py`)

1. **`SnpMapExprRef` Placeholders (`@{R0}`, `@{R1}`):**
   Resolved first using `IRefMapAttr` -> exact upstream `<cte_alias>.<column>` to eliminate join ambiguity.
   Every column (`COMP.ATTR`, a 3-part dataset reference, or a bare name that is unique in scope) is then bound to the CTE column that carries it; an unresolved reference is `ODI-GEN-007`.
2. **ODI 12c `DATASET` 3-Part Prefixes:**
   Rewrites `Default.<COMP>.<COL>` into standard 2-part `<cte_alias>.<COL>`.
3. **ODI Variables (`#PROJECT.VAR`, `#GLOBAL.VAR`, `#VAR`):**
   Masked prior to `sqlglot` parsing and restored as `{{ var('<project>_<var>') }}` (lowercase, other characters become `_`).
   `convert` writes the same names into `dbt_project.yml` vars; one name with two values across mappings is `ODI-GEN-012`.
   Unbound variables emit `ODI-ING-002` during `ingest`.
4. **ODI Substitution API (`<%=odiRef...%>`):**
   - `<%=odiRef.getSession("SESS_NO")%>` -> `'{{ invocation_id }}'`.
     `invocation_id` is a UUID string, while ODI's session number is a number, so every numeric use is blocked (`ODI-GEN-007`) on every target.
     A numeric use is a numeric target or component attribute, arithmetic, a numeric aggregate or cast, or a direct comparison (`=`, `<>`, `<`, `>`, `BETWEEN`, `IN`) in a filter, join, lookup or any other expression.
     A comparison counts even with a string (`SESS_NO = 'x'`), because Oracle compares the session number as a number.
     Text use stays allowed, for example `'run-' || <%=odiRef.getSession("SESS_NO")%>`.
     To opt into a numeric run id instead of blocking, set `run_id_var` in `overrides.yml`: `SESS_NO` then lowers to a numeric-cast `{{ var('<run_id_var>') }}` and the generated Airflow/Cosmos DAG supplies a numeric run id into that dbt var (see `references/overrides.md`).
   - Any other `<%=odiRef...%>`, `<?...?>` or `<@...@>` macro emits an `ODI-PRS-003` ERROR and a `TODO(odi2dbt)` placeholder; escalate to `--mode hybrid` or port by hand.
   - Oracle bind variables (`:NAME`) emit `ODI-PRS-002`.
5. **Oracle Sequence Calls:**
   `<SEQ>.NEXTVAL` / `CURRVAL` emit an `ODI-GEN-005` ERROR and a placeholder, so teams choose between deterministic surrogate keys (`dbt_utils.generate_surrogate_key`) and native sequences.
6. **Cross-Dialect Transpilation (`sqlglot`):**
   Parses in the source datastore's ODI technology dialect (`oracle`, `postgres`, `teradata`, `spark`, `tsql`, `duckdb`) and transpiles to `--target-dialect`:
   - `NVL(a, b)` -> `COALESCE(a, b)`
   - `DECODE(x, k1, v1, d)` -> `CASE WHEN x = k1 THEN v1 ELSE d END`
   - `SYSDATE` -> target current timestamp function
   - Parse failures emit `ODI-PRS-001` (never silently dropped).
7. **Oracle semantics kept exactly (source `oracle`, other target):**
   - `''` is NULL; `a || b` treats NULL as `''` and is NULL only when every piece is NULL.
   - A date or a fractional number operand of `||` or `CONCAT` is `ODI-PRS-002`, because Oracle converts it with the session `NLS_DATE_FORMAT` or as text minimum (`'.5'` for 0.5), and a target `CAST` gives ISO dates and `'0.50'`.
     Text, integer literals and `LENGTH` / `INSTR` results are kept; an attribute of unknown type is not detected here, so use `TO_CHAR` with a format in the mapping.
   - `TO_CHAR` without a format, with an NLS parameter, or with language-dependent elements (`MON`, `DY`, `AM`, `L`, `G`, `D`) is `ODI-PRS-002`.
   - Oracle `DATE` has a time of day: it maps to `timestamp`.
   - `SUBSTR(s, 0, n)` starts at 1; a negative or non-literal start is blocked.
   - `TO_NUMBER` is exact (`numeric` / `decimal(38, 10)`), never `DOUBLE`.
   - `TRUNC` is blocked unless its argument is clearly a date; `SYSTIMESTAMP` is blocked; `SYSDATE` -> `LOCALTIMESTAMP`.
   - A function with no exact target equivalent (for example `TO_CHAR` with a format on DuckDB/Spark, or a database UDF) is `ODI-PRS-002`: sqlglot runs with `unsupported_level=RAISE`, so a format is never silently dropped.
8. **Target projection:**
   Each target column is cast to its sized type (`NUMBER(p,s)` -> `decimal(p,s)`); strings are not cast, so an over-long value fails the insert as in ODI.
   An unmapped target column is a typed NULL with `ODI-GEN-009`; an unknown datatype is `ODI-GEN-007`.

## String Values in Numeric Target Columns

ODI lets Oracle convert text loaded into a `NUMBER` column (implicit `TO_NUMBER`, session NLS separators, `''` as NULL).
On a non-Oracle target a `CAST` treats empty, padded and non-numeric text differently, so a string attribute or string expression loaded into a numeric target column is blocked (`ODI-GEN-007`).
On an Oracle target the `CAST` is the same conversion and is kept.
The check types the whole expression from the datatypes of the attributes it reads, so it also catches a string attribute inside `NVL`, `COALESCE`, `CASE` or `DECODE` (Oracle types `DECODE` by its first result), and a string attribute used in `+ - * /`, where Oracle also converts implicitly.
An expression that returns a number from text, such as `LENGTH(SRC.CODE)` or `DECODE(SRC.CODE, 'x', 1, 0)`, is not blocked.

## Number and Date Values in Text Target Columns

ODI lets Oracle convert a `DATE` or `NUMBER` loaded into a text column: a date with the session `NLS_DATE_FORMAT`, a number as text minimum (`'.5'` for 0.5) with the session NLS decimal character.
On a non-Oracle target a `CAST` gives ISO dates and `'0.50'`, so a date, or a number declared with a fractional scale (`NUMBER(p,s)` with `s > 0`, `FLOAT`, `BINARY_DOUBLE`), loaded into a text target column is blocked (`ODI-GEN-007`).
`NVL`, `COALESCE`, `CASE` and `DECODE` keep the fractional scale of their branches.
Known gap: an unconstrained `NUMBER` or a computed number such as `SRC.N / 3` keeps the `CAST`, whose text depends on the physical column type; review such columns on a non-Oracle target.
On an Oracle target the conversion is Oracle's own and is kept.
