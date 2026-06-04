# Lab plan

This is the design doc for the lab. Read it before you start authoring
solutions to the tickets — it explains the world the tickets live in.

## The fictional company: AeroLift Engine Services

AeroLift is an MRO (Maintenance, Repair, and Overhaul) provider that
services jet engines for airline customers. When an engine comes off an
aircraft for scheduled or unscheduled maintenance, it gets shipped to an
AeroLift shop, disassembled, inspected, repaired, reassembled, tested,
and shipped back. A typical *shop visit* takes 60–120 days and involves
thousands of parts, dozens of technicians, and multiple workscope
revisions.

The company has commercial pressure on **TAT (turn-around-time)**:
faster shop visits mean engines back on aircraft faster, meaning
happier airline customers and lower reserve-engine costs. They also
have pressure on **OTD (on-time-delivery)**: shipping engines back by
their contractual due date.

You're a new data engineer on the AeroLift Data & Analytics team. The
team owns the pipelines that feed the daily TAT/OTD dashboards leadership
reviews every morning.

## Source systems

Three upstream systems feed your pipelines. None of them are clean.

| System | Owner | Cadence | What lands |
|---|---|---|---|
| **MOA** (Maintenance Ops Application) | Shop floor IT | Continuous, snapshotted nightly | Shop visits, work orders, hold codes, technicians |
| **WMS** (Warehouse Mgmt System) | Logistics | Hourly | Parts inbound/outbound, kits, license plates |
| **ENG** (Engineering Master Data) | Engineering | Weekly | Engine families, models, configurations, contractual TAT |

Each system drops files into an S3 bucket. Your job is to land them in
the lakehouse, conform them, and serve analytics.

## Domain model (what you'll build)

### Bronze layer — `mro_lab.bronze.*`

Raw landings, one Delta table per source file. Schema-on-read
preserved. Loaded as-is including duplicates and dirty values.

- `bronze.shop_visit` — one row per ESN per shop visit
- `bronze.work_order` — one row per work order (multiple per visit)
- `bronze.part_movement` — one row per part inbound or outbound
- `bronze.hold_code` — one row per hold event applied to a visit
- `bronze.technician` — slowly-changing employee dimension
- `bronze.engine_master` — engineering reference data
- `bronze.contract_tat` — contractual TAT per customer + engine model

### Silver layer — `mro_lab.silver.*`

Cleaned, deduplicated, conformed. Types correct. Late-arriving rows
merged via `MERGE INTO`. PII handled. This is the source of truth.

- `silver.shop_visit`
- `silver.work_order`
- `silver.part_movement`
- `silver.engine` — current state of each engine across visits
- `silver.technician_scd2` — SCD2 dimension

### Gold layer — `mro_lab.gold.*`

Star schema for analytics. Joinable, fast, business-readable.

- `gold.fact_shop_visit` — grain: one row per visit
  - measures: TAT actual, TAT target, parts cost, labor hours, on-time flag
- `gold.fact_work_order_event` — grain: one row per gate transition
- `gold.dim_engine` — SCD2
- `gold.dim_customer`
- `gold.dim_engine_model`
- `gold.dim_date`

Plus a couple of pre-aggregated views for dashboards:
- `gold.vw_tat_by_customer_month`
- `gold.vw_otd_by_shop`

## Learner journey

Each module is *both* a follow-along notebook and a realistic ticket.
The ticket frames the work; the notebook walks through the solution
with explanation. New grads benefit from seeing the work twice — once
as "here's the assignment" and once as "here's how an experienced
engineer thinks about it."

### Module 1 — Setup & Bronze ingest (≈3h)

**Ticket T-001:** "We've onboarded a new MRO shop. Land their daily
file drop into bronze."

Learner does:
- Reads about Unity Catalog, volumes, managed vs external Delta.
- Creates the lab catalog and schemas (or runs a setup notebook that
  does it for them).
- Uploads synthetic source data to a UC volume.
- Writes a notebook that reads CSV from the volume, infers schema,
  writes to `bronze.shop_visit` as Delta.
- Adds basic data quality checks (row count, null rate on key columns).

Concepts introduced: Delta vs Parquet, schema enforcement, `mode("overwrite")`
vs `MERGE INTO`, idempotency.

### Module 2 — Silver: clean + conform (≈4h)

**Ticket T-002:** "Vendor codes in shop_visit have whitespace and casing
inconsistencies; downstream joins are silently dropping rows."

Learner does:
- Diagnoses the join-loss problem with a `LEFT ANTI JOIN`.
- Builds a silver transformation: trim/upper, dedupe by primary key
  with `Window.row_number() over … partition by … order by ingest_ts desc`.
- Implements `MERGE INTO silver.shop_visit` from bronze for incremental
  updates.
- Adds expectations using simple PySpark assertions (introduces the
  *concept* of DLT expectations without requiring DLT to run).

Concepts: deduplication patterns, MERGE semantics, late-arriving data,
data-quality framing.

### Module 3 — Gold: star schema (≈4h)

**Ticket T-003:** "Sales VP wants a TAT dashboard split by customer and
engine model, with month-over-month trend."

Learner does:
- Designs the star schema (whiteboard exercise in the notebook with
  diagrams).
- Builds `dim_engine` as SCD2 using Delta's MERGE + a current-flag.
- Builds `fact_shop_visit` joining silver tables with surrogate keys.
- Computes TAT = days between `induction_date` and `ship_date`,
  on-time flag = `tat_actual ≤ tat_target`.
- Creates the dashboard view.

Concepts: dimensional modeling, surrogate keys, SCD2, window functions
for current-state.

### Module 4 — Workflows & scheduling (≈2h)

**Ticket T-004:** "Pipeline needs to run daily at 6 AM UTC, retry once
on failure, and email the team if it fails twice."

Learner does:
- Authors a Databricks Asset Bundle (`bundle/databricks.yml`) defining
  the workflow.
- Wires three tasks: bronze, silver, gold — with task dependencies.
- Configures retry, timeout, email notifications.
- Validates with `databricks bundle validate`.
- Deploys with `databricks bundle deploy`.

Concepts: jobs vs workflows, task dependencies, idempotent reruns,
how scheduling interacts with watermarks.

### Module 5 — Day-in-the-life tickets (≈8h split across 7 tickets)

These are the realistic-engineering-work modules. Each is sized for
30 min to 2 hours.

- **T-005 OOM debug.** "Silver job is OOM-killed on `part_movement`. Fix it."
  → diagnose with logs, identify the cross-join from a missing predicate,
  add broadcast hint or repartition. Solution shows the *thinking*, not
  just the fix.

- **T-006 Schema drift.** "Upstream added `cust_priority_code` column
  silently. Bronze ingest broke. Make it not break."
  → introduce schema evolution options, add a CI check.

- **T-007 Late-arriving data.** "Yesterday's shop_visit rows just showed
  up with creation_date two days ago. Did they make it into gold?"
  → trace the path, demonstrate why MERGE on natural key handles this.

- **T-008 Stakeholder ad-hoc.** "Finance wants Q3 parts spend by vendor,
  by EOD."
  → treat the ad-hoc as a real engineer would: write the SQL, save it,
  decide if it should become a permanent gold view (it shouldn't —
  one-off).

- **T-009 PR review.** "Review this junior engineer's notebook." (Provided
  notebook has 5 issues: hardcoded paths, no idempotency, type coercion
  bug, missing tests, bad commit message.)
  → student leaves review comments using a structured rubric.

- **T-010 On-call.** "It's 2 AM and the pipeline failed. Walk through
  the runbook." Provided runbook in `runbooks/on-call.md`. Failure log
  in `runbooks/incident_2026-06-15.log`.
  → student diagnoses, runs the right command, documents what they
  changed.

- **T-011 GDPR-ish request.** "Customer X requested deletion of their
  data." (MRO domain stretch, but realistic — customers do request
  data scrubs.)
  → demonstrate Delta DELETE, VACUUM with retention, and the audit
  trail in `gold` views.

### Module 6 — Capstone (≈6h)

**Ticket T-012:** "Reliability team wants to track engine alert events
end-to-end. Alerts come from a new sensor system. Build it."

Learner does end-to-end:
- Creates a new bronze table from a new source file.
- Adds silver transformation.
- Adds a new fact in gold (`fact_engine_alert`) joined to existing
  dims.
- Adds the new task to the workflow bundle.
- Opens a "PR" (uses git locally).

This is graded on completeness — does the new fact correctly populate
on a fresh end-to-end run from raw files?

## Time budget

| Phase | Estimated time |
|---|---|
| Setup + read README | 1h |
| Module 1 | 3h |
| Module 2 | 4h |
| Module 3 | 4h |
| Module 4 | 2h |
| Module 5 (7 tickets) | 8h |
| Module 6 capstone | 6h |
| **Total** | **~28 hours** |

A new grad doing this part-time as 2-3 hrs/day finishes in 2 weeks.
A focused day-job effort completes in a week.

## What is intentionally NOT in the lab

So the scope stays new-grad sized:

- No streaming. Batch-only. Streaming is module-2 of a hypothetical
  *next* lab.
- No ML / MLflow.
- No DLT. (Conceptually mentioned in T-002; the implementation uses
  plain PySpark.)
- No fine-grained access control / row-level security.
- No multi-region / disaster recovery.
- No cost optimization deep dive.

If a learner finishes early and asks "what's next," point them at
DLT and Streaming for the natural follow-ons.
