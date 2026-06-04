# T-013 — Build the remaining silver tables

| | |
|---|---|
| **Reporter** | Priya |
| **Priority** | P2 |
| **Sprint** | Onboarding Week 2 |
| **Labels** | `silver`, `pattern-application` |
| **Story points** | 5 |
| **Linked** | T-002 (silver.shop_visit), T-003 (gold) |

## Background

T-002 built `silver.shop_visit` and proved out the silver pattern:
conform codes, dedup by PK + ingest_ts, drop null PKs with count, MERGE
INTO. Module 3 (T-003) reads from bronze for `work_order`,
`part_movement`, and `hold_code` with `# TODO(T-013): switch to silver`
markers. Time to backfill those.

This ticket bundles three silver tables instead of one each — they
follow the same pattern and the work is mostly mechanical. Bundling
them is also the right scope: it's the kind of ticket a mid-level
engineer would size as one item, not three. New grads should learn to
recognize when work is parallel-and-similar vs distinct.

## What we want

Three new silver tables, all in `mro_lab.silver`:

| Table | Source | Primary key | Conform columns | Notes |
|---|---|---|---|---|
| `silver.work_order` | `bronze.work_order` | `work_order_id` | `gate`, `status` | Closed-vs-open via `closed_at IS NULL` |
| `silver.part_movement` | `bronze.part_movement` | `movement_id` | `direction`, `vendor_code`, `part_number` | Largest table (45K+ rows base, 460K at 10×) |
| `silver.hold_code` | `bronze.hold_code` | `hold_id` | `reason_code` | `released_at IS NULL` means hold still active |

For each, follow the **silver pattern** from T-002:

1. Conform code columns (trim, upper, empty→null).
2. Dedup by PK keeping latest by `ingest_ts`.
3. Drop null PKs and log the count.
4. Add `valid_from_ts = ingest_ts`.
5. MERGE INTO target with `s.ingest_ts > t.ingest_ts`.

## Refactor opportunity

Three nearly-identical implementations are a code smell. **Extract the
pattern into a reusable function** — `build_silver_table(source,
target, pk_col, code_columns)`. The body is the same five steps. Each
of the three tables becomes a one-line invocation.

This is not over-engineering. It's the right shape for a team where
"add a new silver table for source X" happens monthly. New grads
sometimes hesitate to extract abstractions early; here, the
abstraction is obvious because we have three concrete instances.

If you'd rather copy-paste three times to start, do that — then
**refactor afterwards**. Both paths are fine; just don't ship
copy-paste to main.

## Acceptance criteria

- [ ] Three silver tables exist and pass the same invariants as
      `silver.shop_visit`:
  - [ ] No null PKs.
  - [ ] No duplicate PKs.
  - [ ] Code columns are conformed.
- [ ] You implemented this with a reusable `build_silver_table()`
      function (not three copy-pasted blocks).
- [ ] After this lands, you went back to Module 3's notebook and
      switched the bronze reads to silver. `fact_shop_visit` row count
      should not change (silver→fact joins on the same `visit_id`).
- [ ] Re-run the workflow end-to-end and verify it still completes.

## Out of scope

- Other silver tables (`technician`, `engine_master`, `contract_tat`,
  `customer`, `shop`). The reference dims are stable enough that the
  fact reads them straight from bronze without issue, and the SCD2
  technician dim is its own ticket (T-016 — not in this lab).

## Where to start

1. Open `notebooks/05_remaining_silver.py` (you'll create it). Use
   `solutions/02_silver_transform_solution.py` as a template.
2. Build the function first. Test it on `work_order` until it works.
3. Apply to the other two tables.
4. Update `notebooks/03_gold_serve.py` (your work or solution copy)
   to read from silver. Look for `# TODO(T-013)` markers.
5. Re-run gold and verify `fact_shop_visit` count is unchanged.

## Definition of done

- All three tables exist with the right invariants.
- The reusable function is in code.
- Module 3 reads from silver.
- Reflection: 1 paragraph on what was different about extracting the
  function vs writing three copies. Was it actually faster?

## Estimated time

3 hours. Most of the time is convincing yourself the function works
on all three tables; the implementation is small.
