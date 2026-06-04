# Databricks notebook source
# MAGIC %md
# MAGIC # T-013 SOLUTION — Remaining silver tables
# MAGIC
# MAGIC Reference for [T-013](../tickets/T-013-remaining-silver.md). Don't
# MAGIC read until you've tried.
# MAGIC
# MAGIC One reusable function, three invocations. Same pattern as T-002,
# MAGIC parameterized.

# COMMAND ----------

from pyspark.sql.functions import col, upper, trim, when, row_number
from pyspark.sql.window import Window
from delta.tables import DeltaTable


def build_silver_table(
    source_table: str,
    target_table: str,
    pk_col: str,
    code_columns: list[str],
) -> dict:
    """Build or update a silver table from bronze, applying the team's
    standard silver pattern.

    Steps:
      1. Read bronze.
      2. Conform code columns (trim, upper, empty→null).
      3. Dedup by pk_col keeping latest by ingest_ts.
      4. Drop null pk_col and log count.
      5. Add valid_from_ts = ingest_ts.
      6. MERGE INTO target with s.ingest_ts > t.ingest_ts.

    Returns a stats dict for logging.
    """
    bronze = spark.table(source_table)

    # 2. Conform
    out = bronze
    for c in code_columns:
        out = out.withColumn(
            c,
            when(upper(trim(col(c))) == "", None)
            .otherwise(upper(trim(col(c))))
        )

    # 3. Dedup
    w = Window.partitionBy(pk_col).orderBy(col("ingest_ts").desc())
    out = (
        out.withColumn("_rn", row_number().over(w))
           .filter(col("_rn") == 1)
           .drop("_rn")
    )

    # 4. Drop null PK
    null_pk_count = out.filter(col(pk_col).isNull()).count()
    out = out.filter(col(pk_col).isNotNull())

    # 5. Watermark
    out = out.withColumn("valid_from_ts", col("ingest_ts"))

    # Cache: we'll read it twice (bootstrap + merge).
    out.cache()
    incoming = out.count()

    # 6. Bootstrap target if missing
    if not spark.catalog.tableExists(target_table):
        out.limit(0).write.format("delta").saveAsTable(target_table)

    # 7. MERGE
    silver = DeltaTable.forName(spark, target_table)
    update_cols = {c: f"s.{c}" for c in out.columns}
    (silver.alias("t")
        .merge(out.alias("s"), f"t.{pk_col} = s.{pk_col}")
        .whenMatchedUpdate(
            condition="s.ingest_ts > t.ingest_ts",
            set=update_cols,
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    final_count = spark.table(target_table).count()
    out.unpersist()

    return {
        "source": source_table,
        "target": target_table,
        "incoming_rows": incoming,
        "null_pk_dropped": null_pk_count,
        "target_row_count": final_count,
    }


# COMMAND ----------

# Apply to three tables. Each invocation is one line of intent.
results = []

results.append(build_silver_table(
    source_table="mro_lab.bronze.work_order",
    target_table="mro_lab.silver.work_order",
    pk_col="work_order_id",
    code_columns=["gate", "status"],
))

results.append(build_silver_table(
    source_table="mro_lab.bronze.part_movement",
    target_table="mro_lab.silver.part_movement",
    pk_col="movement_id",
    code_columns=["direction", "vendor_code", "part_number"],
))

results.append(build_silver_table(
    source_table="mro_lab.bronze.hold_code",
    target_table="mro_lab.silver.hold_code",
    pk_col="hold_id",
    code_columns=["reason_code"],
))

for r in results:
    print(f"  {r['target']:<35} "
          f"in={r['incoming_rows']:>7,}  "
          f"null_pk_dropped={r['null_pk_dropped']:>3}  "
          f"target_rows={r['target_row_count']:>7,}")

# COMMAND ----------

# Invariant checks across all three tables
import json
for r in results:
    t = r["target"]
    pk = t.rsplit(".", 1)[-1] + "_id" if "movement" in t or "order" in t or "hold" in t else "id"
    # Re-derive PK from the build call's results — we don't actually
    # need it because target table's schema preserves it. Use a
    # generic unique-row check instead:
    chk = spark.sql(f"""
        WITH t AS (SELECT * FROM {t})
        SELECT
            COUNT(*) AS rows,
            COUNT(DISTINCT struct(*)) AS distinct_rows
        FROM t
    """).collect()[0]
    print(f"  {t}: rows={chk.rows:,}  distinct={chk.distinct_rows:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Update Module 3 to read from silver
# MAGIC
# MAGIC Now go back to your `notebooks/03_gold_serve.py` (or
# MAGIC `solutions/03_gold_serve_solution.py`) and switch:
# MAGIC
# MAGIC ```python
# MAGIC parts = spark.table("mro_lab.bronze.part_movement")  # OLD
# MAGIC wo    = spark.table("mro_lab.bronze.work_order")
# MAGIC holds = spark.table("mro_lab.bronze.hold_code")
# MAGIC ```
# MAGIC
# MAGIC to:
# MAGIC
# MAGIC ```python
# MAGIC parts = spark.table("mro_lab.silver.part_movement")  # NEW
# MAGIC wo    = spark.table("mro_lab.silver.work_order")
# MAGIC holds = spark.table("mro_lab.silver.hold_code")
# MAGIC ```
# MAGIC
# MAGIC Re-run the gold notebook. `fact_shop_visit` row count should be
# MAGIC identical (silver and bronze have the same `visit_id` set; only
# MAGIC dirty values are cleaned in silver). If the count drops, that's
# MAGIC a clue: silver dropped some rows whose null-PK we logged.
