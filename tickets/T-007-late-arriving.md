# T-007 — Late-arriving rows: did they make it to gold?

| | |
|---|---|
| **Reporter** | Priya (during weekly retro) |
| **Priority** | P2 |
| **Labels** | `silver`, `gold`, `late-arrival`, `investigation` |
| **Story points** | 2 |

## Background

Yesterday's MOA snapshot included 12 rows with `created_at` two days
old — meaning MOA had been holding onto them and finally emitted them.
This isn't unusual; their batch system queues rows during outages and
flushes them on the next successful run.

The question Priya asked at retro: **did those 12 rows make it into
gold?**

A new grad's intuition: "of course they did, we re-run gold daily."
But it's worth verifying. If our silver MERGE has a watermark filter
(e.g., "only process rows with ingest_ts > yesterday"), late-arriving
rows are silently dropped. This is a real bug class — it's the source
of the incident in `runbooks/incident-2026-03-late-data.md`.

## What we want

1. **Investigate** the path of late-arriving rows through the pipeline.
   For each layer (bronze → silver → gold), determine: are late rows
   processed correctly, or filtered out?
2. **Write a query** that proves the answer. Specifically:
   - Find rows in bronze where `ingest_ts > created_at + 24h` (these
     are the late-arrivers).
   - Confirm they exist in silver.
   - Confirm they roll up correctly in `fact_shop_visit`.
3. **Document the watermark policy** in `runbooks/late-arriving.md`.

## Acceptance criteria

- [ ] Three diagnostic queries (bronze, silver, fact) showing the same
      late-arriving visit_ids in each.
- [ ] A 1-paragraph explanation of why the silver MERGE handles late
      arrivals correctly — or, if it doesn't, a fix.
- [ ] `runbooks/late-arriving.md` written.

## Hint

The silver MERGE in T-002 uses `s.ingest_ts > t.ingest_ts` as the
update condition. Read it again carefully. Does that handle late
arrivals?

Then ask: **what if the late row's `ingest_ts` is *older* than the
existing target row?** What does MERGE do?

## Estimated time

1 hour.
