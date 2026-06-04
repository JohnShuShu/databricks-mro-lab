# Databricks notebook source
# MAGIC %md
# MAGIC # Module 1 — Bronze ingest
# MAGIC
# MAGIC **Ticket:** [T-001](../tickets/T-001-bronze-ingest.md)
# MAGIC **Time budget:** ~3 hours
# MAGIC **You'll learn:** Unity Catalog basics, Delta vs Parquet, schema
# MAGIC enforcement, idempotent writes, the "bronze layer" concept.
# MAGIC
# MAGIC ## What "bronze" means
# MAGIC
# MAGIC The bronze layer is the **raw landing zone**. Every row from every
# MAGIC source file lands here, **as-is** — including duplicates, whitespace,
# MAGIC casing inconsistencies, and the occasional null where there shouldn't
# MAGIC be one. We don't clean it. We don't transform it. We just give it a
# MAGIC type and put it somewhere queryable.
# MAGIC
# MAGIC Why? Two reasons:
# MAGIC 1. **Auditability.** If silver or gold ever look wrong, we can
# MAGIC    always reproduce them from bronze. Bronze is the source of truth.
# MAGIC 2. **Decoupling.** When upstream changes (a new column, a renamed
# MAGIC    field), bronze absorbs the change. Silver/gold can be updated
# MAGIC    deliberately without an emergency.
# MAGIC
# MAGIC ## How this notebook is structured
# MAGIC
# MAGIC We'll do **`shop_visit` and `work_order` together** with full
# MAGIC explanation. Those two cover the patterns you'll need for the
# MAGIC remaining 7 tables, which you'll do on your own:
# MAGIC
# MAGIC - `shop_visit` shows the **basic** ingest pattern.
# MAGIC - `work_order` shows the **gotcha** of empty-string-as-null in
# MAGIC   timestamp columns (very common in CSV data — and a silent bug
# MAGIC   if you don't handle it).
# MAGIC
# MAGIC The remaining 7 are mechanical repetitions. Use these two as
# MAGIC reference.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 0 — Verify your environment
# MAGIC
# MAGIC Run the next cell. If it errors, see `reference/setup.md`.

# COMMAND ----------

# Check we have the catalog + schemas + volume from setup.md
spark.sql("USE CATALOG mro_lab")
print("Schemas in mro_lab:")
display(spark.sql("SHOW SCHEMAS"))
print("\nFiles in raw_landings volume:")
display(dbutils.fs.ls("/Volumes/mro_lab/bronze/raw_landings/"))

# COMMAND ----------

# MAGIC %md
# MAGIC You should see `bronze`, `silver`, `gold` schemas, and 9 directories
# MAGIC under the volume — one per source table.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Walk-through #1 — `shop_visit` (basic pattern)
# MAGIC
# MAGIC Three things we're going to do:
# MAGIC 1. Declare the schema explicitly (no inference).
# MAGIC 2. Read the CSV.
# MAGIC 3. Write to Delta with `mode("overwrite")` — making the operation
# MAGIC    idempotent.

# COMMAND ----------

from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DateType, TimestampType,
    DecimalType, DoubleType,
)

# Why explicit schema? Schema-on-read with .option("inferSchema","true") is
# convenient for exploration but disastrous for pipelines. Two reasons:
#  - Inference scans the whole file, doubling read cost.
#  - Inferred types change silently when upstream changes (a column with
#    only integers today might gain a nullable string tomorrow). With an
#    explicit schema, that change becomes a loud error at read time
#    instead of a silent type coercion that breaks downstream weeks later.
#
# Note on ID columns: we keep them as String even when they look numeric.
# Reason: leading zeros (`007421` vs `7421`), and we never do arithmetic
# on them. Treating identifiers as strings is a strong default.
shop_visit_schema = StructType([
    StructField("visit_id",          StringType(),  False),
    StructField("esn",               StringType(),  True),   # nullable in source (dirty data)
    StructField("customer_code",     StringType(),  True),
    StructField("shop_code",         StringType(),  True),
    StructField("engine_family",     StringType(),  True),
    StructField("engine_model",      StringType(),  True),
    StructField("workscope",         StringType(),  True),
    StructField("induction_date",    DateType(),    True),
    StructField("ship_date",         DateType(),    True),
    StructField("current_gate",      StringType(),  True),
    StructField("status",            StringType(),  True),
    StructField("contract_tat_days", IntegerType(), True),
    StructField("ingest_ts",         TimestampType(), True),
])

# COMMAND ----------

# Read the raw CSV with our declared schema.
#  - header=True tells Spark the first row is column names (and skip it).
#  - We don't include nullValue here because shop_visit's nullable date
#    columns are already empty when null in this file. We *will* need
#    nullValue for work_order below — keep reading.
src_path = "/Volumes/mro_lab/bronze/raw_landings/shop_visit/"

shop_visit_df = (
    spark.read
    .option("header", True)
    .schema(shop_visit_schema)
    .csv(src_path)
)

# Sanity check before writing — always look at your data before you commit.
print(f"Read {shop_visit_df.count():,} rows from {src_path}")
display(shop_visit_df.limit(5))

# COMMAND ----------

# Write to Delta. mode("overwrite") makes this idempotent — every run
# produces the same end state, regardless of how many times you run it.
#
# An alternative would be MERGE INTO with a primary key, which is what
# we'll use in silver. For bronze, "drop and replace" is fine because:
#  - Source files are full snapshots, not incremental deltas
#  - Bronze is meant to mirror source exactly, not accumulate over time
(
    shop_visit_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("mro_lab.bronze.shop_visit")
)

print("✓ Wrote mro_lab.bronze.shop_visit")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Data quality check
# MAGIC
# MAGIC The ticket asks for row count, null-PK count, and distinct PK
# MAGIC count. This is **not** a real DQ framework — it's a print
# MAGIC statement. We'll wire up something proper in a later module. For
# MAGIC now, we just want to know if the data has obvious problems before
# MAGIC silver tries to consume it.

# COMMAND ----------

dq = spark.sql("""
    SELECT
        COUNT(*) AS row_count,
        COUNT_IF(visit_id IS NULL) AS null_pk_count,
        COUNT(DISTINCT visit_id) AS unique_pk_count
    FROM mro_lab.bronze.shop_visit
""").collect()[0]

print(f"shop_visit  rows={dq.row_count:>7,}  "
      f"null_pk={dq.null_pk_count}  "
      f"unique_pk={dq.unique_pk_count:,}  "
      f"dup_rate={(dq.row_count - dq.unique_pk_count) / dq.row_count * 100:.2f}%")

# COMMAND ----------

# MAGIC %md
# MAGIC Notice the dup rate. That's by design — the upstream MOA system
# MAGIC re-emits rows after restarts. Bronze keeps them all. Silver
# MAGIC (T-002) will dedupe. **This is the right thing.**
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Walk-through #2 — `work_order` (empty-string null gotcha)
# MAGIC
# MAGIC `work_order.closed_at` is a TIMESTAMP. But for open work orders,
# MAGIC the source emits an **empty string** in that column rather than
# MAGIC the literal word `NULL`. This is a CSV quirk you'll see all the
# MAGIC time in real data.
# MAGIC
# MAGIC If you don't tell Spark to treat empty strings as null, it'll try
# MAGIC to parse `""` as a timestamp, fail, and put the whole row in the
# MAGIC corrupt-record column (or drop it, depending on mode). Always
# MAGIC inspect a few rows after the read to confirm types parsed.

# COMMAND ----------

work_order_schema = StructType([
    StructField("work_order_id", StringType(),    False),
    StructField("visit_id",      StringType(),    True),
    StructField("esn",           StringType(),    True),
    StructField("gate",          StringType(),    True),
    StructField("opened_at",     TimestampType(), True),
    StructField("closed_at",     TimestampType(), True),  # empty string when WO open
    StructField("status",        StringType(),    True),
    StructField("labor_hours",   DoubleType(),    True),
    StructField("ingest_ts",     TimestampType(), True),
])

work_order_df = (
    spark.read
    .option("header", True)
    .option("nullValue", "")           # ← the key change vs shop_visit
    .schema(work_order_schema)
    .csv("/Volumes/mro_lab/bronze/raw_landings/work_order/")
)

# Verify: open work orders should have null closed_at, not empty string
# (which would actually fail at the schema-cast layer).
print(f"Read {work_order_df.count():,} rows")
print("\nSample of OPEN work orders — closed_at should be null:")
display(work_order_df.filter("status = 'OPEN'").select("work_order_id", "status", "closed_at").limit(5))

# COMMAND ----------

(
    work_order_df.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("mro_lab.bronze.work_order")
)

dq = spark.sql("""
    SELECT
        COUNT(*) AS row_count,
        COUNT_IF(work_order_id IS NULL) AS null_pk_count,
        COUNT(DISTINCT work_order_id) AS unique_pk_count
    FROM mro_lab.bronze.work_order
""").collect()[0]

print(f"work_order  rows={dq.row_count:>7,}  "
      f"null_pk={dq.null_pk_count}  "
      f"unique_pk={dq.unique_pk_count:,}  "
      f"dup_rate={(dq.row_count - dq.unique_pk_count) / dq.row_count * 100:.2f}%")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC
# MAGIC ## Your turn — ingest the remaining 7 tables
# MAGIC
# MAGIC The pattern is now clear. For each remaining source:
# MAGIC 1. Declare a `StructType` schema. (Open the CSV in your file
# MAGIC    explorer or run `head -1 file.csv` to see columns.)
# MAGIC 2. Read with `.schema(...)`, `.option("header", True)`, and
# MAGIC    `.option("nullValue", "")` (always include `nullValue` — it
# MAGIC    can't hurt, and you'll forget it once and waste an hour).
# MAGIC 3. Write Delta with `mode("overwrite")` to `mro_lab.bronze.<name>`.
# MAGIC 4. Print the DQ summary.
# MAGIC
# MAGIC | Table | PK column(s) | Watch out for |
# MAGIC |---|---|---|
# MAGIC | `part_movement` | `movement_id` | Largest table; `unit_cost` and `total_cost` are decimals — use `DecimalType(12, 2)` and `DecimalType(14, 2)` to avoid float precision drift |
# MAGIC | `hold_code` | `hold_id` | `released_at` empty when hold still active — same pattern as `closed_at` |
# MAGIC | `technician` | `employee_id` + `valid_from` (composite) | `valid_to` empty when current — same pattern |
# MAGIC | `engine_master` | `family` + `model` (composite) | small, just 8 rows. Pure dim |
# MAGIC | `contract_tat` | `customer_code` + `engine_family` (composite) | tiny dim |
# MAGIC | `customer` | `customer_code` | static dim |
# MAGIC | `shop` | `shop_code` | static dim |
# MAGIC
# MAGIC **DQ-summary tip:** for tables with composite PKs, you can use
# MAGIC `COUNT(*) - COUNT(DISTINCT struct(col1, col2))` to spot dups. For
# MAGIC pure dims (`customer`, `shop`, `engine_master`), don't sweat the
# MAGIC dup check — the source is small enough to eyeball.

# COMMAND ----------

# Your part_movement ingest goes here.
# Use the work_order cells above as your reference (same pattern, more columns).
#
# TODO: declare part_movement_schema
# TODO: read CSV with header + nullValue
# TODO: write Delta
# TODO: print DQ summary

# COMMAND ----------

# Your hold_code ingest goes here.

# COMMAND ----------

# Your technician ingest goes here.

# COMMAND ----------

# Your engine_master ingest goes here.

# COMMAND ----------

# Your contract_tat ingest goes here.

# COMMAND ----------

# Your customer + shop ingest goes here.
# These are tiny — feel free to do them both in one cell.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3 — Verify all 9 tables exist
# MAGIC
# MAGIC Once you've ingested everything, this cell should show 9 tables.

# COMMAND ----------

display(spark.sql("SHOW TABLES IN mro_lab.bronze"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4 — Re-run for idempotency
# MAGIC
# MAGIC Run all cells in this notebook again (Run All from the top). Row
# MAGIC counts should be identical. If they're not, something is appending
# MAGIC instead of overwriting.
# MAGIC
# MAGIC This isn't pedantic — it's a real production concern. Schedules
# MAGIC retry, on-call engineers re-run, and a non-idempotent pipeline
# MAGIC accumulates garbage every time.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reflection
# MAGIC
# MAGIC In the comment cell below, write 2-3 sentences answering:
# MAGIC
# MAGIC 1. **Why do we keep duplicates and dirty values in bronze instead
# MAGIC    of cleaning them here?** Think about what would happen if the
# MAGIC    cleaning logic itself had a bug.
# MAGIC 2. **What would go wrong if we used `inferSchema` instead of an
# MAGIC    explicit schema?** Imagine the upstream team adds a nullable
# MAGIC    string column to `shop_visit` next month.
# MAGIC 3. **What's one thing you'd add to this notebook if you were
# MAGIC    going to run it in production every day?** (We'll discuss in
# MAGIC    your 1:1 — there's no single right answer.)
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC When you're done, mark T-001 complete and message Priya in Teams.
# MAGIC Next up: `notebooks/02_silver_transform.py` and ticket T-002.

# COMMAND ----------

# Your reflection here.
