# T-003 — Gold: TAT dashboard star schema

| | |
|---|---|
| **Reporter** | Mike Tran (COO) — relayed via Priya |
| **Assignee** | You |
| **Priority** | P1 |
| **Sprint** | Onboarding Week 2 |
| **Labels** | `gold`, `dimensional-modeling`, `dashboard` |
| **Story points** | 8 |
| **Linked** | T-002 (depends on silver) |

## Background

Mike has been asking for a dashboard that he can pull up in his Monday
morning ops meeting. He wants to see, at a glance:

- **Average TAT** (turn-around-time) by customer, by month.
- **OTD%** (on-time-delivery percentage) by shop, by week.
- **Trend lines** for both — is each cell improving, flat, or
  regressing month-over-month?
- A red/amber/green flag when a customer's TAT is over their
  contractual target.

Right now he gets this through ad-hoc emails from Priya every Monday at
5 AM. We want to retire that ritual.

The dashboard tool is Databricks SQL (the workspace already has a
warehouse). The dashboard itself is someone else's problem (Diana on
the BI team). **Your job is to build the gold layer that the dashboard
will read from.**

## What gold is for

Two layers up from raw, gold is **opinionated, dashboard-ready, and
denormalized**. It bakes in business rules:

- "On-time" means `actual_tat_days <= contract_tat_days`.
- "Late by 7+" means `actual_tat_days - contract_tat_days >= 7`.
- "Customer name" is the human-readable form, not the code.

Silver tables stay neutral. Gold makes commitments. If next quarter
we redefine "on-time" to mean "within 5 days of contract" instead of
"≤ contract," gold changes — silver doesn't.

We use a **star schema** because it's the right shape for analytics
queries. One fact (the central event), several dims (the things you
group/filter by). It's been the standard for ~30 years for a reason:
queries are fast, mental model is clear, business users can read SQL
written against it.

## Domain model — what to build

### Facts

**`gold.fact_shop_visit`** — grain: one row per completed shop visit.
This is the central fact for both dashboards.

Columns:
- `visit_key` (surrogate, hash of `visit_id`)
- `engine_key` (FK to `dim_engine`)
- `customer_key` (FK to `dim_customer`)
- `shop_key` (FK to `dim_shop`)
- `induction_date_key` (FK to `dim_date`)
- `ship_date_key` (FK to `dim_date`, nullable for in-progress visits)
- **Measures:**
  - `actual_tat_days` (= ship_date − induction_date, null when WIP)
  - `contract_tat_days` (from contract_tat join)
  - `is_on_time` (boolean: actual ≤ contract)
  - `tat_delta_days` (actual − contract; positive = late)
  - `parts_cost_total` (from part_movement aggregation)
  - `labor_hours_total` (from work_order aggregation)
  - `hold_days_total` (sum of hold durations)
- `is_shipped` (boolean — convenience flag)

### Dimensions

- **`gold.dim_engine`** — SCD2. One row per ESN per change. Tracks
  family, model, customer (engines move between operators), and
  active/historical state.
- **`gold.dim_customer`** — Type 1 (just current state). Customer
  code, name, contract type.
- **`gold.dim_shop`** — Type 1.
- **`gold.dim_engine_model`** — Type 1. Family, model, aircraft class,
  rated thrust.
- **`gold.dim_date`** — Generated, not sourced. Calendar dim covering
  2025-01-01 through 2027-12-31. Standard columns: date, day, month,
  quarter, year, day_of_week, is_weekend, fiscal_quarter, etc.

### Pre-aggregated views (for the dashboard)

- **`gold.vw_tat_by_customer_month`** — customer × month with avg TAT,
  visit count, on-time rate.
- **`gold.vw_otd_by_shop_week`** — shop × week with OTD%.

## Why SCD2 on dim_engine specifically?

In MRO, an engine can change ownership across visits. ESN `700123`
might come in next year leased to a different airline. If we use Type
1 on `dim_engine.customer_code`, we lose the history of who owned the
engine when. SCD2 keeps both.

SCD2 implementation hints:
- Add columns: `valid_from_date`, `valid_to_date`, `is_current`.
- On change of any tracked attribute, expire the current row
  (`valid_to_date = today`, `is_current = false`) and insert a new row.
- For the fact join, use the row where the visit's `induction_date`
  falls between `valid_from_date` and `valid_to_date`.

We don't need SCD2 on customer or shop — those rarely change attributes
in a way that matters analytically.

## Acceptance criteria

- [ ] All 5 dim tables exist in `mro_lab.gold`.
- [ ] `fact_shop_visit` exists with surrogate keys joining to all 5
      dims.
- [ ] `dim_engine` is SCD2: at least some engines have `is_current =
      false` rows representing prior state.
- [ ] `dim_date` covers 2025-01-01 through 2027-12-31 (1095 rows).
- [ ] Pre-aggregated views return data when queried:
      `SELECT * FROM gold.vw_tat_by_customer_month LIMIT 10;`
- [ ] At least one cell in the TAT view exceeds contract TAT (so
      Mike's red-flag works visually). Given our synthetic data with
      ±15% variance around contract, this should fall out naturally.
- [ ] You can answer Mike's three sample questions (in the
      "verification" section of the notebook) with single-table queries
      against gold.

## Out of scope

- The dashboard itself. Diana will build it.
- Real-time / streaming. Daily batch is fine for this dashboard.
- Forecasting / trend lines as ML. Trend is just `LAG()` window.
- TAT targets per customer + engine model. We model only per-customer
  TAT for this sprint.

## Where to start

1. Open `notebooks/03_gold_serve.py`.
2. The notebook walks you through:
   - Generating `dim_date`.
   - Building `dim_customer` (the simple Type 1 case — your reference).
   - Building `dim_engine` as SCD2 (the hard case — also walked through).
3. Then it leaves the remaining dims and the fact for you. Pattern:
   small dims look like `dim_customer`, the engine SCD2 case is its
   own thing, and the fact is a multi-table join with surrogate keys.
4. Verify Mike's three questions at the bottom.

## Definition of done

- Acceptance criteria met.
- Reflection cell answered.
- Comment on this ticket with: row count of `fact_shop_visit`,
  row count of `dim_engine` (history total vs current), and a sample
  output row from `vw_tat_by_customer_month`.

## Estimated time

4 hours. The SCD2 step is genuinely tricky — budget 90 minutes for it
alone.
