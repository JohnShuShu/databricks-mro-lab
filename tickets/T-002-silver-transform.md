# T-002 — Silver: clean and conform shop_visit

| | |
|---|---|
| **Reporter** | Priya Subramaniam (Data & Analytics Lead) |
| **Assignee** | You |
| **Priority** | P1 |
| **Sprint** | Onboarding Week 1 |
| **Labels** | `silver`, `data-quality`, `bug` |
| **Story points** | 5 |
| **Linked** | T-001 (depends on bronze) |

## Background

Now that bronze is in place (great work on T-001), it's time to build
silver. In medallion terms, **silver is the "trusted" layer** — the
shape that downstream analysts and engineers should read from when
they want clean, deduplicated, conformed data. If bronze is "what the
source said," silver is "what we believe to be true."

We need to build silver tables for the same 9 sources, but for this
sprint we're scoping you to **just `shop_visit`** because we have a
specific bug to fix as part of building it. The remaining 8 silver
tables follow the same pattern and are tracked in T-013, T-014, and
T-015 (you'll pick those up after this).

## The bug

Last Friday, Sarah from the Customer Success team pinged us:

> Hey — the TAT dashboard is showing only 4 customers under "United
> Airlines" this month. We've had 12 UAL inductions per the shop
> floor. Can you check?

I dug in over the weekend. Here's what I found by running this on a
gold staging table:

```sql
SELECT customer_code, COUNT(*)
FROM mro_lab.bronze.shop_visit
WHERE customer_code LIKE '%UAL%' OR customer_code LIKE '%ual%'
GROUP BY 1
ORDER BY 2 DESC;
```

The result:

| customer_code | count |
|---|---|
| `UAL` | 156 |
| ` UAL` (leading space) | 9 |
| `ual` (lowercased) | 7 |
| `UAL ` (trailing space) | 4 |

So we have 176 total UAL visits, but our gold view joins `customer_code`
to `dim_customer.customer_code` (which is exactly `'UAL'`), and only
156 match. The other 20 are silently dropped. **This is exactly the
class of silent-data-loss bug silver is supposed to prevent.**

The MOA team is aware of the upstream issue and has it on their
roadmap — but realistically, that's months away. We need to defend
ourselves at the silver layer.

## What we want

Build `mro_lab.silver.shop_visit` with these properties.

### 1. Conform string codes

For all `*_code` columns (`customer_code`, `shop_code`, `engine_family`,
`engine_model`, `workscope`, `current_gate`, `status`):

- Trim whitespace.
- Upper-case.
- Convert empty strings to NULL.

This is "conform" in medallion-speak — making variations of the same
value collapse to a single canonical form.

### 2. Deduplicate by primary key

The bronze table has ~3% duplicate rows (you saw this in T-001). For
each `visit_id`, keep **the latest row by `ingest_ts`**. Reason: when
upstream re-emits a row after a restart, the second copy may have
corrected values. Take the newer one.

Use `Window.partitionBy("visit_id").orderBy(col("ingest_ts").desc())`
and `row_number() == 1`.

### 3. Drop rows with null primary key

A few rows in bronze have `null` `visit_id` (or `null` `esn`) due to
upstream nulls. These rows are useless to us — we can't join them and
we can't trust them. Filter them out at the silver boundary, but
**log how many you dropped**. Silent row drops are forbidden;
*intentional* row drops with a count are fine.

### 4. Validate watermark column for incremental processing

Add a derived column `valid_from_ts` = `ingest_ts`. We'll use this in
T-013 to do incremental MERGE into silver instead of full overwrite,
once silver is ready for that pattern.

### 5. Implement as MERGE INTO, not overwrite

Unlike bronze (where `overwrite` is correct because we mirror
snapshots), silver should **MERGE** — when a new bronze row arrives
for an existing `visit_id` with a newer `ingest_ts`, update the
silver row in place. New keys insert; older keys update; nothing
deletes (we don't process deletes from MOA in this sprint).

This makes silver behave like a **slowly-updating current-state table**
— always reflecting the latest known values per visit.

### 6. Verify the bug is fixed

After your silver table is built, this query should return exactly
ONE row, with `customer_code = 'UAL'`:

```sql
SELECT customer_code, COUNT(*)
FROM mro_lab.silver.shop_visit
WHERE customer_code RLIKE '(?i)ual'
GROUP BY 1;
```

If you see two or more rows, conform didn't work. If you see zero,
something else is wrong.

## Acceptance criteria

- [ ] `mro_lab.silver.shop_visit` exists as managed Delta.
- [ ] All `*_code` columns are trimmed, uppercased, empty→null.
- [ ] No duplicate `visit_id` values (`COUNT(*) = COUNT(DISTINCT visit_id)`).
- [ ] No null `visit_id` values.
- [ ] The dropped-row count is printed (and is small — a handful, not
      a thousand).
- [ ] The bug-verification query above returns one row.
- [ ] You ran the notebook twice and got the same result both times
      (idempotency — the MERGE should be a no-op the second time).

## Out of scope

- Other 8 silver tables (T-013–T-015).
- Real DQ framework — still print statements for now.
- Partitioning silver. We'll partition `silver.part_movement` later
  because it's large; `shop_visit` is small enough to skip.

## Where to start

1. Open `notebooks/02_silver_transform.py`.
2. The notebook walks you through **the diagnosis** first (the SQL
   that found the bug), then **the conform pattern**, then **the
   dedup pattern**, then puts it all together with MERGE.
3. The remaining steps (your turn) are wiring the pieces into a final
   silver table and verifying the bug fix.

## Definition of done

- Acceptance criteria met.
- Reflection cell answered.
- Comment on this ticket with: dropped-row count, dup-row count, and
  the customer_code values you saw before vs after conform.

## Estimated time

4 hours. The diagnosis section may feel slow — that's intentional. In
real engineering work, *finding the bug* is most of the job. Writing
the fix is the easy part.
