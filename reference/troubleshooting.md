# Troubleshooting

Common problems learners hit, with fixes. If you hit something not
listed here, ping Priya or grep the team Slack archive.

## "Catalog `mro_lab` does not exist"

You skipped or partial-ran `reference/setup.md`. Re-run the
`CREATE CATALOG` block in your workspace SQL editor.

If `CREATE CATALOG` itself errors with permission denied, ask your
workspace admin for `CREATE CATALOG` on the metastore, or for them to
create `mro_lab` and grant you `ALL PRIVILEGES`.

## "Path /Volumes/mro_lab/bronze/raw_landings/... not found"

Either the volume doesn't exist (re-run setup), or you didn't upload
the data. From your laptop:

```bash
databricks fs cp -r data/raw/ \
  dbfs:/Volumes/mro_lab/bronze/raw_landings/ --overwrite
```

## CSV reader complains about timestamps

Empty strings won't auto-parse as null in TIMESTAMP columns. Add
`.option("nullValue", "")` to your reader — see Module 1's `work_order`
walk-through.

## `count()` is slow

`df.count()` triggers a full scan. If your DataFrame is built on top
of multiple wide transformations, every call recomputes everything.
Add `.cache()` once before multiple `count()` calls, or use
`spark.table("...").count()` directly off Delta (which uses Delta's
metadata and is O(1)).

## MERGE is slow or scans the whole target

Delta MERGE benefits from **predicate pushdown**. If your target table
has 10M rows and your source has 100, but MERGE is reading all 10M, you
need an explicit predicate:

```python
silver.alias("t").merge(
    source.alias("s"),
    "t.visit_id = s.visit_id AND t.ingest_ts >= '2026-06-01'"
).whenMatchedUpdate(...).whenNotMatchedInsertAll().execute()
```

The date predicate lets Delta skip files outside the range.

## "Java heap space" / OOM

See T-005. Most common causes: cross-join you didn't write, unbounded
window function, `collect()` to driver. Open the Spark UI, find the
failed stage, look at the physical plan.

## Notebook hangs after cluster auto-terminates

Cluster terminated mid-cell. Restart the cluster (or wait for the
auto-restart on rerun), then re-run from the top. Nothing is lost as
long as your write was committed before the cluster died — Delta is
ACID.

## Bundle deploy fails with auth error

Your CLI auth is stale or never set up. Run `databricks configure` and
re-create a personal access token from User Settings → Developer.
See [setup.md](setup.md#1-install-the-databricks-cli).

## Bundle deploys but workflow doesn't appear

Look in the UI under **Workflows → Jobs**. Filter by your username
(in `dev` mode, bundles auto-prefix resources with your handle). You
might be looking at the prod tab.

## "I ran my notebook, but the table doesn't exist"

Two possibilities:
1. The write didn't complete (check the cell output for an exception
   you missed).
2. You wrote to the wrong table name. Compare `saveAsTable("mro_lab.silver.foo")`
   vs `saveAsTable("foo")` — the second writes to your default
   database (probably `default`), not where you expected.

`SHOW TABLES IN mro_lab.silver` to enumerate what's there.

## My MERGE re-updates rows on every run

Your update condition is wrong — you forgot `s.ingest_ts > t.ingest_ts`
or equivalent. Without it, MERGE updates *every* matched row even when
the source has nothing new. See T-002.

## Spark UI is overwhelming

Three views are most useful for a new grad:

1. **Jobs tab** — top-level. Find the failed stage.
2. **SQL/DataFrame tab** — physical plan. Look for `BroadcastNestedLoopJoin`
   (almost always a bug), large stage durations, skew indicators.
3. **Storage tab** — what's been cached and using memory.

The rest is for advanced tuning. Don't try to learn it all at once.
