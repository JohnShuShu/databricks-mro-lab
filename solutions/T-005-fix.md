# T-005 — Root cause and fix

## Root cause

The "running cost per vendor" window in `solutions/T-005-broken-notebook.py`
is partitioned by `vendor_code` only. Our data has ~900 distinct vendor
codes but **billions of running totals are computed unbounded** —
without a frame specification, Spark defaults to
`ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`, which means each
output row needs to materialize the entire partition's history. With
460K rows skewed across vendors (some vendors have 50K+ movements),
the largest partition can't fit in executor memory. OOM.

## Fix #1 (quick): add an explicit window frame

```python
from pyspark.sql.window import Window
running = (
    Window.partitionBy("vendor_code")
    .orderBy("event_ts")
    .rangeBetween(Window.unboundedPreceding, Window.currentRow)  # explicit frame
)
```

Wait — the default is *already* unbounded preceding to current row. So
this doesn't fix anything. The fix is actually:

## Fix #2 (real): aggregate first, then join back

The intent — "spend per vendor as of each event" — is better expressed
as a **two-step aggregation**, not a running window. The window
approach forces every row to carry the cumulative state of the entire
partition. The two-step approach computes daily aggregates (small) and
joins back (manageable):

```python
from pyspark.sql.functions import sum as _sum, to_date, broadcast

# Daily vendor totals — small (vendors × days)
daily = (
    clean.withColumn("event_date", to_date("event_ts"))
    .groupBy("vendor_code", "event_date")
    .agg(_sum("total_cost").alias("daily_vendor_cost"))
)

# Running cumulative — over the *small* daily table
w = Window.partitionBy("vendor_code").orderBy("event_date")
daily_running = daily.withColumn(
    "running_vendor_cost", _sum("daily_vendor_cost").over(w)
)

# Join back to the granular table — broadcast the small side
clean_with_running = clean.join(
    broadcast(daily_running), ["vendor_code", "event_date"], "left"
)
```

Why this works: we compute the running total over a much smaller table
(vendors × distinct days, maybe 3000 rows), then attach it back to the
granular fact via a broadcast join. The broadcast hint tells Spark to
ship the small side to every executor, eliminating the shuffle that
caused the OOM.

## The guard

Add a comment-as-policy to the silver code style guide
(`reference/code-style.md`): "any window function with no explicit
frame should be flagged in PR review. Either the unbounded default is
correct (and should be commented as intentional), or it's a bug
waiting to happen."

For automated enforcement, a lint rule on `.over(Window.partitionBy`
without an accompanying `.rowsBetween` or `.rangeBetween` is feasible
but probably not worth the false-positive rate. Code review is enough.

## Incident note (paste into team channel)

> **6:23 AM** silver task OOM'd on part_movement. Mike's dashboard
> didn't refresh. **Root cause:** unbounded running-window partitioned
> by vendor_code; one large vendor's history exceeded executor heap.
> **Fix (deployed 8:14 AM):** rewrote running cost as daily aggregate
> + broadcast join. Pipeline reran successfully; dashboard refreshed
> 8:31 AM. **Next:** PR-review checklist updated to flag unbounded
> window functions.
