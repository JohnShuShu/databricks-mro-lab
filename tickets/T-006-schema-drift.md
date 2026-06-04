# T-006 — Bronze ingest broke when MOA added a column

| | |
|---|---|
| **Reporter** | The on-call engineer (you, retrospectively) |
| **Priority** | P2 |
| **Labels** | `bronze`, `schema-drift`, `defensive` |
| **Story points** | 2 |

## Background

This morning, the `bronze` task failed with:

```
AnalysisException: Found duplicate column(s) in the data schema:
`cust_priority_code`
```

Investigation: MOA added a new column `cust_priority_code` to
`shop_visit` last night without telling anyone. Our explicit-schema
read in T-001 caught it (good — we saw it loudly), but it's blocking
everyone until we fix it.

This is **schema drift**. It's the most common upstream-induced
incident in data engineering. We can't prevent MOA from adding columns
without notice (we've tried — it's a quarterly conversation with their
team lead). But we can be defensive about how bronze handles it.

## What we want

Make bronze ingest survive new columns gracefully. Two options:

1. **Permissive**: ignore unknown columns. Pro: no incidents. Con: we
   silently miss new data we should be ingesting.
2. **Loud-but-recoverable**: log a warning when we see a new column,
   keep it in a "shadow" table for manual review, but don't fail.

We want **option 2**. Specifically:

- The bronze ingest should **not fail** when a new column appears.
- It should log: column name, sample values, row count.
- The new column lands in `mro_lab.bronze.shop_visit_extras` (a
  parallel table), with `(visit_id, new_column_name, value)` rows for
  manual review.
- A team-channel notification fires (just a print for the lab).

## Acceptance criteria

- [ ] Modify `notebooks/01_bronze_ingest.py` (or write a wrapper) so
      it detects extra columns in the source CSV that aren't in our
      declared schema.
- [ ] Extras land in `bronze.shop_visit_extras`.
- [ ] Test with `solutions/T-006-extra-column.csv` (file with an extra
      column added). Run, confirm bronze ingests cleanly + extras
      table populated.
- [ ] Document the policy in `runbooks/schema-drift.md`.

## Hint

Use Spark's `spark.read.csv(...).schema(...)` with
`option("columnNameOfCorruptRecord", "_corrupt")` and a
`badRecordsPath`, OR read the CSV header separately and diff against
your declared schema. Both work — the diff approach is more
explicit and easier to log.

## Estimated time

1.5 hours.
