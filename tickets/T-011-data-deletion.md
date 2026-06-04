# T-011 — Customer data deletion request

| | |
|---|---|
| **Reporter** | Legal team via Priya |
| **Priority** | P1 |
| **Labels** | `compliance`, `delta-delete`, `vacuum` |
| **Story points** | 3 |

## Background

Frontier Airlines (`customer_code = FFT`) ended their contract with us
last quarter. Their legal team has invoked the contractual data-deletion
clause: we have 30 days to remove all FFT-related data from operational
systems, including our analytics warehouse.

This isn't GDPR (we're a US-only company), but it's the same shape of
problem. Real engineers handle this kind of request several times a
year.

## What we want

Build a notebook `notebooks/T-011-deletion.py` that:

1. Identifies all FFT data across bronze/silver/gold:
   - `bronze.shop_visit`, `silver.shop_visit`, `gold.fact_shop_visit`
     where `customer_code = 'FFT'` (or its conformed/joined form)
   - `bronze.contract_tat` where `customer_code = 'FFT'`
   - `gold.dim_customer` where `customer_code = 'FFT'`
   - Cascading: `bronze.work_order`, `bronze.part_movement`,
     `bronze.hold_code`, all `silver.*`, `gold.fact_shop_visit`
     joined to FFT visits.
2. Prints a row count per affected table **before** deleting.
3. Issues `DELETE FROM` against each table.
4. Runs `VACUUM` with `RETAIN 0 HOURS` on the affected Delta tables
   to actually expunge the underlying parquet files (audit-grade
   deletion, not just logical).
5. Prints a row count per table **after** deletion.
6. Generates an audit report at `runbooks/deletion_FFT_2026-XX-XX.md`
   listing tables, before/after counts, and timestamp.

## Acceptance criteria

- [ ] Notebook runs end-to-end in dev.
- [ ] After deletion, `SELECT COUNT(*) FROM <any table> WHERE
      customer_code = 'FFT'` returns 0.
- [ ] After VACUUM, the Delta history shows tombstones beyond
      retention; query with time travel to a pre-delete version
      should fail (or warn).
- [ ] Audit report file exists.

## Out of scope

- Encryption / key-rotation-based crypto-shredding.
- Notifying the dashboard layer (someone else handles).
- Soft-delete / "hidden but recoverable" semantics. Legal wants hard
  delete.

## Hint

`DELETE FROM table WHERE ...` works on Delta tables. After delete,
`VACUUM table RETAIN 0 HOURS` removes the underlying files. Note: with
default Delta settings, `VACUUM` won't go below 168 hours retention
unless you set:

```python
spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
```

This is intentional friction — vacuuming below 168 hours breaks time-
travel for that table. For compliance deletions, you accept that
tradeoff and disable the safeguard explicitly.

## Estimated time

1.5 hours.
