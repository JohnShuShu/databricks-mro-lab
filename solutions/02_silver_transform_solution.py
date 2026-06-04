# Databricks notebook source
# MAGIC %md
# MAGIC # Module 2 — Silver: clean and conform `shop_visit` (SOLUTION)
# MAGIC
# MAGIC Reference implementation for [T-002](../tickets/T-002-silver-transform.md).
# MAGIC Don't read until you've tried.

# COMMAND ----------

from pyspark.sql.functions import col, upper, trim, when, row_number
from pyspark.sql.window import Window
from delta.tables import DeltaTable

CODE_COLUMNS = [
    "customer_code", "shop_code", "engine_family", "engine_model",
    "workscope", "current_gate", "status",
]
TARGET = "mro_lab.silver.shop_visit"

# COMMAND ----------

# 1. Read bronze
bronze_df = spark.table("mro_lab.bronze.shop_visit")

# 2. Conform: trim, upper, empty→null
out = bronze_df
for c in CODE_COLUMNS:
    out = out.withColumn(c, when(upper(trim(col(c))) == "", None)
                            .otherwise(upper(trim(col(c)))))

# 3. Dedup: keep latest by ingest_ts per visit_id
w = Window.partitionBy("visit_id").orderBy(col("ingest_ts").desc())
out = (
    out.withColumn("rn", row_number().over(w))
       .filter(col("rn") == 1)
       .drop("rn")
)

# 4. Drop null PK + log
null_pk = out.filter(col("visit_id").isNull()).count()
print(f"Dropping {null_pk} rows with null visit_id")
out = out.filter(col("visit_id").isNotNull())

# 5. Add watermark column
out = out.withColumn("valid_from_ts", col("ingest_ts"))

# 6. Cache before MERGE — we read it twice (once for check, once for merge)
out.cache()
clean_count = out.count()
print(f"Clean rows ready to merge: {clean_count:,}")

# COMMAND ----------

# 7. Create silver target if missing (first-run bootstrap)
if not spark.catalog.tableExists(TARGET):
    out.limit(0).write.format("delta").saveAsTable(TARGET)
    print(f"Bootstrapped {TARGET}")

# 8. MERGE
silver = DeltaTable.forName(spark, TARGET)
update_cols = {c: f"s.{c}" for c in out.columns}
(silver.alias("t")
    .merge(out.alias("s"), "t.visit_id = s.visit_id")
    .whenMatchedUpdate(
        condition="s.ingest_ts > t.ingest_ts",
        set=update_cols,
    )
    .whenNotMatchedInsertAll()
    .execute()
)

# Verify
result_count = spark.table(TARGET).count()
print(f"Silver row count: {result_count:,}")
out.unpersist()

# COMMAND ----------

# 9. Bug verification — should be exactly 1 row
print("Bug verification (should return 1 row, 'UAL'):")
display(spark.sql(f"""
    SELECT customer_code, COUNT(*) AS row_count
    FROM {TARGET}
    WHERE customer_code RLIKE '(?i)ual'
    GROUP BY 1
"""))

# 10. Final sanity checks
checks = spark.sql(f"""
    SELECT
        COUNT(*) AS row_count,
        COUNT_IF(visit_id IS NULL) AS null_pk,
        COUNT(DISTINCT visit_id) AS unique_pk
    FROM {TARGET}
""").collect()[0]
print(f"\nrow_count={checks.row_count:,}  null_pk={checks.null_pk}  "
      f"unique_pk={checks.unique_pk:,}")
assert checks.null_pk == 0, "null PK in silver — bug"
assert checks.row_count == checks.unique_pk, "duplicate PK in silver — bug"
print("\n✓ All silver invariants hold.")
