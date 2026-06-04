# Late-arriving data policy

How this team handles data that lands in bronze later than the event
it represents. Reference for T-007.

## What "late" means here

A row whose `ingest_ts` is materially later than the business event
(`induction_date`, `event_ts`, `applied_at`). Common causes:

- MOA queues rows during outages and flushes on next successful run.
- WMS retries failed exports; the eventual successful export carries
  events from days ago.
- Manual data correction: someone re-emits a corrected row.

## Our handling

**Bronze**: keeps everything. Bronze writes `mode("overwrite")` on
full snapshots, so late rows always appear in the next ingest if
upstream included them.

**Silver**: MERGE INTO with `s.ingest_ts > t.ingest_ts` as the update
condition. Three cases:

| Case | Result |
|---|---|
| Late row's PK is new | INSERT — no risk |
| Late row's PK exists; late row's `ingest_ts` is **newer** than silver | UPDATE — silver absorbs the correction |
| Late row's PK exists; late row's `ingest_ts` is **older** than silver | NO-OP — silver protects its newer state |

The third case is the safety net. It's why the MERGE uses an
`ingest_ts >` predicate instead of an unconditional update.

**Gold**: rebuilds from silver each run (T-003 uses
`mode("overwrite")` for the fact). So gold reflects whatever silver
believes — late arrivals included.

## What we do NOT do

- **No watermark filter on silver reads.** Some teams filter out rows
  with `ingest_ts < some_threshold` to skip already-processed data
  during incremental MERGE. We don't, because (a) MERGE itself is
  idempotent and cheap, and (b) the filter would silently drop late
  rows. We re-MERGE the entire bronze on every run.
- **No "soft replay" mode.** Operators don't get a switch to "replay
  the last 7 days." The right replay is "re-overwrite bronze with
  fresh source data and re-run" — which is what an idempotent
  pipeline gives you for free.

## When this isn't enough

If a downstream metric needs row-level audit ("which silver rows came
from a late arrival?"), we'd add a `is_late_arrival` boolean to silver
based on `ingest_ts - business_event_ts > threshold`. We haven't
needed it.
