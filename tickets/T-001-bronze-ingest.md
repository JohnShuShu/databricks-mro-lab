# T-001 — Land MRO source files into bronze

| | |
|---|---|
| **Reporter** | Priya Subramaniam (Data & Analytics Lead) |
| **Assignee** | You |
| **Priority** | P2 |
| **Sprint** | Onboarding Week 1 |
| **Labels** | `onboarding`, `bronze`, `data-engineering` |
| **Story points** | 3 |

## Background

Welcome to AeroLift Data & Analytics! You've already met the team in
your kickoff session, but here's the lay of the land for context, since
this ticket touches a few systems you may not have seen yet.

The Data & Analytics team owns the lakehouse pipelines that produce two
dashboards Mike (our COO) reviews every morning at 7 AM:

- **TAT-by-customer-by-month** — average turn-around-time, with red
  cells where we're missing contractual TAT.
- **OTD-by-shop** — on-time-delivery percentage, weekly.

Both dashboards read from `mro_lab.gold.*`. Gold is built from silver,
silver from bronze, bronze from raw S3 file drops. We use the
**medallion architecture** (Databricks' name for the bronze/silver/gold
pattern) because it gives us a clean separation between raw landing,
business cleanup, and serving — and an audit trail at every layer in
case anything ever needs to be traced or replayed.

Three upstream systems feed us:

- **MOA** (Maintenance Ops Application) — owned by Shop Floor IT.
  Drops nightly snapshots of shop visits, work orders, hold codes, and
  technicians. This is the noisiest of the three: their job restarts
  emit duplicate rows, and they have a known bug where vendor codes
  occasionally come back with leading whitespace or lowercased.
- **WMS** (Warehouse Management System) — owned by Logistics. Hourly
  drops of part movements (inbound from vendors, outbound to engine
  assembly).
- **ENG** (Engineering Master Data) — owned by Engineering. Weekly
  drops of engine families, models, and contractual TAT per customer.

All three drop CSV into S3, and a separate ingestion job lands them
into a Unity Catalog volume at `/Volumes/mro_lab/bronze/raw_landings/`.
You **don't need to worry about the S3 ingestion** — that's already
done, and is on a different team's roadmap to migrate to autoloader
later this quarter. Your job starts when the files are in the volume.

## Why this matters as your first ticket

Two reasons we're starting you here:

1. **Bronze is the highest-leverage layer to get right.** Everything
   downstream depends on it. If bronze is wrong (missing rows, type
   coercion bugs, accidental dedup), every dashboard is silently
   wrong. Conversely, if bronze is correct, silver/gold problems are
   always solvable from history. We have a saying on the team: *"if
   you ever can't reproduce a metric from bronze, the metric is a
   lie."*

2. **It's the simplest layer.** No transformations, no business logic,
   no joins. You're learning Databricks (Unity Catalog, Delta tables,
   PySpark, the notebook UI) without also having to learn dimensional
   modeling at the same time.

## What we want

For each of the 9 raw source files in
`/Volumes/mro_lab/bronze/raw_landings/`, create a corresponding **Delta
table** in the `mro_lab.bronze` schema. The 9 sources are:
`shop_visit`, `work_order`, `part_movement`, `hold_code`, `technician`,
`engine_master`, `contract_tat`, `customer`, and `shop`.

### Acceptance criteria

1. **Managed Delta tables.** Each bronze table is managed (no `LOCATION`
   clause), in `mro_lab.bronze`. Reason: managed tables are simpler,
   and bronze is small enough that we don't need fine-grained S3
   control. We use external tables when we have a specific reason
   (e.g., another team needs to read the underlying parquet), and we
   don't have one here.

2. **Explicit schemas, not inferred.** This is non-negotiable. We had
   an incident in March where a vendor changed an integer column to
   nullable string, `inferSchema` happily coerced our entire bronze
   table to string, and silver started silently dropping rows that
   couldn't cast back. See `runbooks/incident-2026-03-schema-drift.md`
   for the full post-mortem (you don't have to read it now, but skim
   it during downtime). Explicit schemas turn that class of bug into a
   loud failure at ingest time instead of a silent corruption that
   surfaces in the COO's dashboard three days later.

3. **Idempotent re-runs.** Running the notebook twice produces the
   same end state. Use `mode("overwrite")` for bronze (we're loading
   full snapshots, not incremental deltas — `MERGE` comes later in
   silver where it's actually needed). The "if I run this twice does
   it explode?" check is a real production concern: schedules retry,
   on-call engineers re-run, and a non-idempotent pipeline accumulates
   garbage every time.

4. **Basic data quality logging.** For every bronze table, print: row
   count, null count on the primary-key column, distinct PK count.
   This is **not** a real DQ framework — it's a print statement. We'll
   wire something proper (Soda or DLT expectations) into a future
   sprint. For now we just want the obvious problems visible.

5. **Don't clean the data.** Bronze stays raw. Whitespace, casing,
   dupes — all of it stays. Cleanup happens in silver (T-002 next
   week). If you're tempted to add a `.trim()` or a `.distinct()`,
   stop. The whole point of bronze is to faithfully mirror what
   upstream sent us, so we can always reproduce.

## Out of scope (don't do these, even if you're tempted)

- **Reading from S3 directly.** Files are already in the UC volume.
  Skip the S3 chapter for now.
- **Schema evolution / drift handling.** We'll cover this in T-006.
- **Partitioning.** Bronze tables are small; partitioning would add
  metadata overhead with no read benefit.
- **Liquid clustering / Z-ORDER.** Same reason.
- **Removing duplicates.** They go to silver.

## Where to start

1. Open `notebooks/01_bronze_ingest.py`.
2. The notebook walks you through `shop_visit` and `work_order` in
   full — read carefully, run each cell, understand the *why*. The
   inline comments explain things that aren't obvious from the code.
3. Then repeat the pattern for the remaining 7 tables. Hint at the top
   of the notebook tells you the trickier columns to watch for.
4. Stuck after honest effort? `solutions/01_bronze_ingest_solution.py`
   has a reference implementation. We mean it when we say "honest
   effort" — looking at the solution after struggling teaches you a
   lot. Looking at it before teaches you almost nothing.

## Definition of done

- [ ] All 9 bronze tables exist:
      `SHOW TABLES IN mro_lab.bronze;` returns 9 rows.
- [ ] You ran the notebook twice end-to-end and got identical row
      counts both times.
- [ ] You wrote a 2–3 sentence reflection in the bottom cell of the
      notebook (we'll review these in your 1:1).
- [ ] You've messaged Priya in Teams to say you're done. She'll review
      the catalog state and either close the ticket or leave comments.

## Estimated time

3 hours. If you're hitting 5+ hours, please ping Priya — something is
off and we should pair on it.
