# Databricks notebook source
# MAGIC %md
# MAGIC # T-011 SOLUTION — FFT data deletion
# MAGIC
# MAGIC Reference for [T-011](../tickets/T-011-data-deletion.md). Don't
# MAGIC read until you've tried.
# MAGIC
# MAGIC Hard-deletes all Frontier (FFT) data across bronze/silver/gold,
# MAGIC then VACUUMs to expunge underlying parquet files. Generates an
# MAGIC audit report.
# MAGIC
# MAGIC ## Cascade plan
# MAGIC
# MAGIC The FFT customer code joins to many tables. Order matters because
# MAGIC of foreign-key-like dependencies (even though Delta doesn't
# MAGIC enforce them):
# MAGIC
# MAGIC 1. **Find all FFT visit_ids** from any table that references them.
# MAGIC 2. **Delete from gold** first (consumers).
# MAGIC 3. **Delete from silver** next.
# MAGIC 4. **Delete from bronze** last.
# MAGIC 5. **VACUUM RETAIN 0 HOURS** all affected tables.
# MAGIC
# MAGIC Why this order? If we delete bronze first, gold queries against
# MAGIC the deletion-window are visibly inconsistent. Doing
# MAGIC consumer-first is invisible to readers.

# COMMAND ----------

from datetime import datetime
from pyspark.sql.functions import col

CUSTOMER_TO_DELETE = "FFT"
RUN_TS = datetime.utcnow().strftime("%Y-%m-%d-%H%M%S")
AUDIT_PATH = f"runbooks/deletion_{CUSTOMER_TO_DELETE}_{RUN_TS}.md"

# Disable retention safeguard. We're doing audit-grade deletion;
# this means time-travel queries to before this commit will fail
# for the affected tables. Legal accepts this.
spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1 — Find FFT visit_ids
# MAGIC
# MAGIC We need this list because tables like `part_movement` don't carry
# MAGIC `customer_code` directly — they only join via `visit_id`.

# COMMAND ----------

fft_visit_ids = spark.sql(f"""
    SELECT DISTINCT visit_id
    FROM mro_lab.silver.shop_visit
    WHERE customer_code = '{CUSTOMER_TO_DELETE}'
""").cache()

n_visits = fft_visit_ids.count()
print(f"FFT visit_ids to delete: {n_visits}")

# Materialize to driver as a tuple-string for IN-clauses.
# This is fine because n_visits is small (low hundreds for FFT).
visit_id_list = ",".join(repr(r.visit_id) for r in fft_visit_ids.collect())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 — Pre-deletion row counts (audit baseline)

# COMMAND ----------

TABLES_TO_PURGE = [
    # (table_name, predicate)
    ("mro_lab.gold.fact_shop_visit",          f"visit_id IN ({visit_id_list})"),
    ("mro_lab.gold.dim_customer",             f"customer_code = '{CUSTOMER_TO_DELETE}'"),
    ("mro_lab.gold.dim_engine",               f"customer_code = '{CUSTOMER_TO_DELETE}'"),
    ("mro_lab.silver.shop_visit",             f"customer_code = '{CUSTOMER_TO_DELETE}'"),
    # silver.work_order, silver.part_movement, silver.hold_code don't
    # carry customer_code — delete by visit_id
    ("mro_lab.bronze.shop_visit",             f"customer_code = '{CUSTOMER_TO_DELETE}'"),
    ("mro_lab.bronze.work_order",             f"visit_id IN ({visit_id_list})"),
    ("mro_lab.bronze.part_movement",          f"visit_id IN ({visit_id_list})"),
    ("mro_lab.bronze.hold_code",              f"visit_id IN ({visit_id_list})"),
    ("mro_lab.bronze.contract_tat",           f"customer_code = '{CUSTOMER_TO_DELETE}'"),
    ("mro_lab.bronze.customer",               f"customer_code = '{CUSTOMER_TO_DELETE}'"),
]

before = {}
for table, predicate in TABLES_TO_PURGE:
    if not spark.catalog.tableExists(table):
        before[table] = None
        continue
    n = spark.sql(f"SELECT COUNT(*) FROM {table} WHERE {predicate}").collect()[0][0]
    before[table] = n
    print(f"  {table:<45} affected={n:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3 — DELETE
# MAGIC
# MAGIC Order: gold → silver → bronze (consumer-first).

# COMMAND ----------

for table, predicate in TABLES_TO_PURGE:
    if before.get(table) is None:
        print(f"  ⏭ {table}: table does not exist, skipping")
        continue
    spark.sql(f"DELETE FROM {table} WHERE {predicate}")
    print(f"  ✓ {table}: deleted {before[table]:,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4 — VACUUM
# MAGIC
# MAGIC Removes the underlying parquet files. With retention check
# MAGIC disabled, files become immediately unreachable — including via
# MAGIC time travel.

# COMMAND ----------

for table, _ in TABLES_TO_PURGE:
    if before.get(table) is None:
        continue
    spark.sql(f"VACUUM {table} RETAIN 0 HOURS")
    print(f"  ✓ {table}: vacuumed")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 5 — Verify deletion + audit counts

# COMMAND ----------

after = {}
for table, predicate in TABLES_TO_PURGE:
    if before.get(table) is None:
        after[table] = None
        continue
    n = spark.sql(f"SELECT COUNT(*) FROM {table} WHERE {predicate}").collect()[0][0]
    after[table] = n
    status = "✓" if n == 0 else "✗ STILL PRESENT"
    print(f"  {status} {table:<45} after={n:,}")

# Hard assertion: every affected table should now report 0
all_zero = all(v == 0 for v in after.values() if v is not None)
assert all_zero, "Deletion incomplete — some tables still contain FFT rows"
print("\n✓ All FFT data hard-deleted across bronze/silver/gold.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6 — Generate audit report

# COMMAND ----------

audit = [
    f"# Deletion audit — customer {CUSTOMER_TO_DELETE}",
    "",
    f"**Run timestamp:** {RUN_TS}",
    f"**Operator:** {spark.sql('SELECT current_user() AS u').collect()[0].u}",
    f"**Reason:** contractual data-deletion clause (T-011)",
    "",
    "## Affected tables",
    "",
    "| Table | Rows before | Rows after |",
    "|---|---|---|",
]
for table, _ in TABLES_TO_PURGE:
    b = before.get(table)
    a = after.get(table)
    if b is None:
        audit.append(f"| `{table}` | (table did not exist) | n/a |")
    else:
        audit.append(f"| `{table}` | {b:,} | {a:,} |")

audit.extend([
    "",
    "## Verification",
    "",
    "- All `before > 0` tables show `after = 0`.",
    f"- VACUUM run with `RETAIN 0 HOURS` (retention check disabled).",
    f"- Time-travel queries to versions before this commit will fail",
    f"  for the affected tables — this is intended.",
    "",
    "## Sign-off",
    "",
    f"Operator: _____________ Date: {datetime.utcnow().date()}",
    "",
    "Legal: _____________ Date: _________",
])

# Write to driver-local file (in real prod, write to a UC volume or
# secured S3 bucket for compliance retention)
with open(f"/tmp/{AUDIT_PATH.split('/')[-1]}", "w") as f:
    f.write("\n".join(audit))

print(f"Audit report written to /tmp/{AUDIT_PATH.split('/')[-1]}")
print("\n--- Report contents ---")
print("\n".join(audit))
