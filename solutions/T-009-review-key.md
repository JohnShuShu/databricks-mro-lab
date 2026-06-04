# T-009 — Reviewer's key (don't read until you've reviewed)

The reference review for Sam's notebook. Yours should match most of
these — it's OK if you missed 1–2, but if you missed 4+ you may have
been skimming. Re-read.

## Cell 1 — line ~6
**Severity:** blocking
**Issue:** Path `/Volumes/sam_sandbox/raw/work_order/` is hardcoded to
your personal sandbox; the prod workflow can't reach it.
**Suggested fix:** Use `/Volumes/mro_lab/bronze/raw_landings/work_order/`
(the shared volume) or, better, parameterize via a notebook widget.

## Cell 1 — line ~6
**Severity:** blocking
**Issue:** `inferSchema=True` violates our team standard (see T-001
discussion). It also makes a full scan that doubles read cost.
**Suggested fix:** Declare an explicit `StructType` schema.

## Cell 1 — line ~10
**Severity:** suggestion (not blocking, but please remove)
**Issue:** `display(df)` in a scheduled notebook renders the result
on every run, slowing the job and bloating cell output.
**Suggested fix:** Move to a separate "exploration" cell that's
skipped during scheduled runs, or remove entirely.

## Cell 1 — line ~14
**Severity:** blocking
**Issue:** `.dropDuplicates(["work_order_id"])` keeps an arbitrary row
out of the duplicates. When MOA re-emits a corrected row, this can
keep the *original* (incorrect) copy.
**Suggested fix:** Use `Window.partitionBy("work_order_id").orderBy(col("ingest_ts").desc())`
+ `row_number() == 1`, the same pattern as T-002.

## Cell 1 — line ~18
**Severity:** blocking
**Issue:** `mode("append")` is not idempotent. Running the notebook
twice doubles the row count. The team standard for silver is MERGE
(see T-002), or at minimum overwrite.
**Suggested fix:** Switch to MERGE (`DeltaTable.forName(...).merge(...)`).

## Cell 1 (whole notebook)
**Severity:** suggestion
**Issue:** No DQ logging — running this gives no signal whether the
data looks healthy. Even a print of `count()` and `count_if(pk IS NULL)`
would catch most regressions early.
**Suggested fix:** Add a final cell with row count, null PK count,
distinct PK count.

## Cell 1 (whole notebook)
**Severity:** nit
**Issue:** No conform step. `customer_code`, `gate`, `status` and the
other code columns should be trimmed/uppercased to match the silver
pattern. Without this, downstream joins will silently miss rows the
same way the T-002 bug did.
**Suggested fix:** Apply the conform_codes pattern from T-002.
