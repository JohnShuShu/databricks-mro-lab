# Code style

Conventions this team uses. New grads: follow these in your PRs unless
you have a specific reason not to. If you do, leave a comment in the
code explaining why.

## Python

- PEP 8. Black-formatted, 88-char line length.
- Type hints on function signatures.
- Imports at top of cell (or top of script).
- No `from x import *`.

## SQL

- 2-space indent.
- Lowercase keywords (`select`, not `SELECT`) — yes, this is opinionated;
  the team voted. Capital keywords are fine in cell SQL where it's
  rendered with syntax highlighting.
- Trailing comma in column lists. Easier diffs.
- Explicit column names, never `SELECT *` in pipeline code (interactive
  exploration is fine).

## Naming

- Catalogs / schemas / tables: `lowercase_snake_case`.
- Surrogate keys: `<entity>_key`.
- Natural keys: keep the business name (`esn`, `visit_id`).
- Boolean columns: `is_<x>` or `has_<x>`.
- Date columns: `<event>_date` (DateType) or `<event>_ts` (TimestampType).
  Suffix is the type, not the unit.

## DataFrame patterns

- Use `withColumn` chained, not many separate statements:
  ```python
  out = (df
      .withColumn("a", ...)
      .withColumn("b", ...)
      .withColumn("c", ...)
  )
  ```
  Easier to comment, easier to diff.
- Always parenthesize multi-line method chains:
  ```python
  result = (df
      .filter(col("x") > 0)
      .groupBy("y")
      .agg(_sum("z").alias("z_sum"))
  )
  ```

## Window functions

- **Always specify the frame** when the default isn't what you want.
  See T-005 for what happens when you don't.
- Comment the `partitionBy` / `orderBy` choice if it's non-obvious.

## Idempotency

- Bronze: `mode("overwrite")`. Loading full snapshots.
- Silver: `MERGE INTO` with `ingest_ts >` condition.
- Gold: usually `mode("overwrite")` unless the table is genuinely
  append-only (e.g., `fact_engine_alert` from T-012 might be).

## Comments

- Comment the **why**, not the **what**.
- A comment explaining a non-obvious tradeoff is gold.
- A comment that just restates the line below it is noise.
- TODO comments referencing tickets: `# TODO(T-013): switch to silver`.

## DQ logging

For every silver/gold table, print:

- Row count
- Null PK count (or composite-PK uniqueness check)
- Distinct PK count

This is not a real DQ framework. It's a print statement. But it's
free, it catches the obvious bugs, and it gives you a baseline to
compare across runs.

## File organization

- One notebook per logical step (bronze, silver per source, gold fact).
- Notebooks named with the module number prefix: `01_*`, `02_*`.
- Solutions named with the ticket prefix: `T-005-*.py`.
- Every notebook starts with a markdown cell linking to its ticket.
