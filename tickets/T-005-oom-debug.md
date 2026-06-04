# T-005 — Silver job OOM-killed on `part_movement`

| | |
|---|---|
| **Reporter** | PagerDuty (auto) — escalated to Priya, then to you |
| **Assignee** | You |
| **Priority** | P0 |
| **Labels** | `incident`, `oom`, `silver` |
| **Story points** | 2 |

## Background

This morning the daily workflow failed at 6:23 AM UTC. The `silver` task
errored with:

```
java.lang.OutOfMemoryError: Java heap space
  at org.apache.spark.sql.execution.SortExec...
```

Mike's dashboard didn't refresh. He noticed at 7:04 AM. We need this
fixed today, ideally in the next hour. The silver job that failed was
processing `part_movement` — the largest table in the pipeline.

You've been paged. Time to debug.

## Reproduce locally

The OOM only happens at full scale, not at the development scale you've
been running. Regenerate data at 10× scale to reproduce:

```bash
python scripts/generate_data.py --out data/raw --rows-multiplier 10
databricks fs cp -r data/raw/ dbfs:/Volumes/mro_lab/bronze/raw_landings/ --overwrite
```

This produces ~460K part_movement rows instead of ~46K. Re-run the
notebook in `solutions/T-005-broken-notebook.py` (the actual silver
job for part_movement, with the bug). It will OOM on a small cluster.

## What to figure out

1. **Why does it OOM?** The data isn't actually that large (~50 MB
   parquet at 10×). Open the Spark UI, find the failed stage, look
   at the physical plan. Hint: there's a join you'd never write
   intentionally.

2. **Fix it.** Two ways. Document both, pick one, justify.

3. **Add a guard so it doesn't happen again.** Don't just fix this
   incident — make sure the same class of bug fails loudly at PR
   review time, not at 6:23 AM in production.

## Acceptance criteria

- [ ] You identified the root cause (1-2 sentences in your reflection).
- [ ] You fixed the broken notebook so it runs at 10× scale on the
      smallest cluster.
- [ ] You wrote a 3-bullet incident note for the team channel
      describing what happened, what fixed it, and what's next. Paste
      it into your reflection.

## Out of scope

- Optimizing for absolute peak performance. Just make it not OOM.
- Migrating to a bigger cluster. The data isn't that big — if the only
  fix is "throw hardware at it," you've missed the point.

## Estimated time

1-2 hours, mostly reading the Spark UI.
