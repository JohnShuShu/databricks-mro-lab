# Databricks MRO Lab

A hands-on lab that simulates the day-to-day work of a Databricks Data
Engineer working on aerospace MRO (Maintenance, Repair, and Overhaul)
data. Built for new graduates joining a data engineering team.

You'll build a complete medallion-architecture data platform from raw
files to analytics-ready gold tables — and along the way work through
realistic tickets: schema drift, OOM debugging, stakeholder requests,
PR reviews, and a 2 AM on-call incident.

## What you'll build

By the end of this lab you will have:

- A Unity Catalog `mro_lab` with `bronze`, `silver`, and `gold`
  schemas, populated from synthetic AeroLift Engine Services data.
- A working PySpark pipeline that ingests raw shop-visit, work-order,
  and parts data → cleans and conforms it → produces a star schema for
  TAT (turn-around-time) and on-time-shipment analytics.
- A scheduled Databricks Workflow defined as an Asset Bundle.
- Solutions to 7 realistic engineering tickets pulled from a real-team
  backlog.
- A capstone where you add a new fact end-to-end with a feature branch
  and PR.

## Learner profile

This lab assumes:

- You can write basic Python and SQL.
- You've heard of Spark / DataFrames but haven't shipped a Spark job.
- You've never used Databricks before.
- You have access to a real Databricks workspace with Unity Catalog.

If any of those is wrong, see [reference/prerequisites.md](reference/prerequisites.md).

## How to use this lab

1. Read [reference/setup.md](reference/setup.md) and provision your
   workspace + UC catalog. **Do this first** — the rest assumes it.
2. Run `scripts/generate_data.py` locally to create synthetic source
   files, then upload them to the volume.
3. Work through the modules in order. Each module is a notebook in
   `notebooks/` paired with a ticket in `tickets/`. **Read the ticket
   first** — it frames *why* you're doing what the notebook walks you
   through.
4. Stuck? Each ticket has a matching solution in `solutions/`. Read it
   only after honest effort.

## Module map

| # | Module | Notebook | Ticket | Skills |
|---|---|---|---|---|
| 1 | Setup & Bronze ingest | `01_bronze_ingest.py` | [T-001](tickets/T-001-bronze-ingest.md) | UC volumes, Delta basics, explicit schemas, idempotency |
| 2 | Silver: clean + conform | `02_silver_transform.py` | [T-002](tickets/T-002-silver-transform.md) | dedup with windows, MERGE INTO, conform patterns |
| 3 | Gold: star schema | `03_gold_serve.py` | [T-003](tickets/T-003-gold-star-schema.md) | dim/fact modeling, SCD2, surrogate keys, dim_date |
| 4 | Workflows & scheduling | `04_workflow.py` | [T-004](tickets/T-004-workflow.md) | Asset Bundles, multi-task DAGs, retries, schedules |
| 5 | Day-in-the-life | (multiple) | [T-005](tickets/T-005-oom-debug.md) – [T-011](tickets/T-011-data-deletion.md) | OOM debug, schema drift, late data, ad-hoc, PR review, on-call, deletion |
| 6 | Capstone | `06_capstone.py` (you write it) | [T-012](tickets/T-012-capstone.md) | end-to-end add-a-fact |
| Bonus | Remaining silver layers | (you write it) | [T-013](tickets/T-013-remaining-silver.md) | extracting a reusable function across three near-duplicate cases |

Each module is sized for ~2–6 hours.

## Day-in-the-life tickets (Module 5)

These are the realistic-engineering-work modules. Each is sized for
30 min to 2 hours. Pick them up in any order, or follow the suggested
order:

| Ticket | Title | Key skill |
|---|---|---|
| T-005 | Silver job OOM-killed | Spark UI, window function tuning |
| T-006 | Bronze ingest broke from schema drift | Defensive ingest patterns |
| T-007 | Late-arriving rows: did they make gold? | Watermarks, MERGE semantics |
| T-008 | Finance ad-hoc Q3 spend | Treating ad-hoc as ad-hoc, Saved Queries |
| T-009 | PR review: junior engineer's notebook | Code review reflexes |
| T-010 | 2 AM page: pipeline failed | On-call runbook, triage |
| T-011 | Customer data deletion request | Delta DELETE, VACUUM, audit |

## Repo layout

```
databricks-mro-lab/
├── README.md                   # This file
├── notebooks/                  # Follow-along learner notebooks
│   ├── 01_bronze_ingest.py
│   ├── 02_silver_transform.py
│   ├── 03_gold_serve.py
│   └── 04_workflow.py
├── tickets/                    # Engineering tickets (the assignments)
│   ├── T-001-bronze-ingest.md
│   ├── T-002-silver-transform.md
│   ├── T-003-gold-star-schema.md
│   ├── T-004-workflow.md
│   ├── T-005-oom-debug.md
│   ├── T-006-schema-drift.md
│   ├── T-007-late-arriving.md
│   ├── T-008-finance-adhoc.md
│   ├── T-009-pr-review.md
│   ├── T-010-oncall.md
│   ├── T-011-data-deletion.md
│   └── T-012-capstone.md
├── solutions/                  # Reference implementations
├── runbooks/                   # On-call procedures + fake incident artifacts
├── reference/                  # Setup, glossary, troubleshooting, code style
├── scripts/                    # Data generator + helpers
├── bundle/                     # Databricks Asset Bundle for the workflow
└── data/                       # Generated synthetic data (gitignored)
```

## Reference materials

- [setup.md](reference/setup.md) — one-time setup
- [prerequisites.md](reference/prerequisites.md) — what you should know
- [lab-plan.md](reference/lab-plan.md) — design doc + fictional company
- [glossary.md](reference/glossary.md) — terms cheat sheet
- [troubleshooting.md](reference/troubleshooting.md) — common errors
- [code-style.md](reference/code-style.md) — team conventions
- [on-call.md](runbooks/on-call.md) — incident triage runbook

## Conventions

- Notebooks use `# COMMAND ----------` cell separators (Databricks
  source format).
- Code style follows PEP 8; SQL uses 2-space indent.
- Catalog/schema/table names are `lowercase_snake_case`.
- All medallion tables are managed Delta unless explicitly marked
  external.

## The fictional company

The lab is set at **AeroLift Engine Services**, a fictional MRO
provider servicing jet engines for airline customers. None of the
data is real; none of the schemas come from any company. See
[lab-plan.md](reference/lab-plan.md) for the full company background
and learning objectives.

## Acknowledgements

The MRO data shapes are inspired by real aerospace engine-shop
pipelines but every row is synthetic. No proprietary data, schemas,
or business rules from any company are reproduced.
