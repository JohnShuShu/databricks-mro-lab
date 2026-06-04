# T-012 — Capstone: end-to-end engine alert event pipeline

| | |
|---|---|
| **Reporter** | Priya, on behalf of the Reliability team |
| **Priority** | P2 |
| **Labels** | `capstone`, `bronze`, `silver`, `gold`, `workflow`, `end-to-end` |
| **Story points** | 8 |
| **Linked** | All prior tickets |

## Background

The Reliability team has stood up a new sensor system that emits
engine alert events — temperature spikes, vibration warnings, fuel
flow anomalies. They want this data in the lakehouse alongside our
shop-visit data so they can answer: "for engines that throw alerts in
the field, do we see different TAT or hold patterns when they come in
for service?"

You're going to add this end-to-end. **Bronze → silver → gold → fact
in the star schema → workflow task → ship.** This is your final
exercise. Pretend Priya isn't here to walk you through it.

## What we want

### 1. Generate the new source

A new generator at `scripts/generate_alerts.py` (you write this) that
emits 5,000–20,000 alert events (parameterized) for engines that exist
in `bronze.shop_visit`. Schema:

```
alert_id           STRING (PK)
esn                STRING
alert_type         STRING (e.g., 'EGT_HIGH', 'VIB_HIGH', 'FUEL_FLOW_LOW')
severity           STRING (LOW / MEDIUM / HIGH)
detected_at        TIMESTAMP
flight_phase       STRING (e.g., 'TAKEOFF', 'CRUISE', 'LANDING')
engine_running_hr  INTEGER
ingest_ts          TIMESTAMP
```

Same dirtiness rules as the main generator (whitespace, casing, dupes,
late arrivals).

### 2. Bronze ingest

`mro_lab.bronze.engine_alert` with explicit schema, `mode("overwrite")`,
DQ summary print.

### 3. Silver

`mro_lab.silver.engine_alert` with conform on code columns, dedup by
`alert_id`, MERGE INTO, drop null PKs with count.

### 4. Gold fact

`mro_lab.gold.fact_engine_alert` — grain: one row per alert. Columns:

- `alert_key` (surrogate, hash of `alert_id`)
- `engine_key` (FK to `dim_engine`, with the as-of join)
- `customer_key` (FK to `dim_customer` via the engine's customer at
  time of alert)
- `detected_date_key` (FK to `dim_date`)
- `alert_type`
- `severity`
- `flight_phase`
- `engine_running_hr`

### 5. Pre-aggregated view

`gold.vw_alerts_by_customer_severity_month` — customer × severity ×
month with alert count.

### 6. Workflow task

Add an `alerts` task to `bundle/databricks.yml` that runs after
`silver` and parallel to `gold` (since alerts are independent of the
shop-visit fact). New DAG:

```
bronze ──► silver ──┬─► gold
                    └─► alerts
```

Both `gold` and `alerts` depend on `silver`. Both must succeed for
the workflow to succeed.

### 7. Verify

Single SQL query against gold answering the original business question:

> For engines that threw HIGH-severity alerts in the 90 days before
> their last shop visit, what was the average TAT, vs engines that
> didn't?

If the answer reveals a meaningful difference, your pipeline is
working. If it doesn't, double-check that `alert_key` and
`fact_shop_visit.engine_key` join correctly through `dim_engine`.

## Acceptance criteria

- [ ] Generator produces synthetic alert data with documented dirtiness.
- [ ] All 4 tables exist (`bronze.engine_alert`, `silver.engine_alert`,
      `gold.fact_engine_alert`, `gold.vw_alerts_by_customer_severity_month`).
- [ ] Workflow runs end-to-end; both `gold` and `alerts` complete.
- [ ] The verification query runs and returns sensible numbers.
- [ ] You opened a "PR" locally (commit on a feature branch with a
      meaningful message).

## What we're grading

You're graded on **completeness**, not cleverness:

- Does the new fact correctly populate from a clean run?
- Did you follow the patterns from earlier modules, or invent new
  ones? (Patterns are good. Inventing is good when justified.)
- Did the workflow change deploy and run?
- Is the commit history readable?

## Out of scope

- Real-time / streaming. Batch only.
- Alert rule engine (deciding what counts as an alert). The sensor
  team handles that; we just ingest what they emit.
- Alert correlation / dedup beyond simple PK dedup.

## Estimated time

6 hours.
