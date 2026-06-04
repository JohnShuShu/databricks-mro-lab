# Databricks notebook source
# MAGIC %md
# MAGIC # T-005 BROKEN — silver.part_movement (this OOMs at 10× scale)
# MAGIC
# MAGIC This is the bug. Read carefully and find it before scrolling to
# MAGIC `T-005-fix.py`.

# COMMAND ----------

from pyspark.sql.functions import col, upper, trim, when, row_number, sum as _sum
from pyspark.sql.window import Window

bronze = spark.table("mro_lab.bronze.part_movement")

# Conform vendor_code (same pattern as silver.shop_visit)
clean = bronze.withColumn("vendor_code", upper(trim(col("vendor_code"))))

# Dedup by movement_id
w = Window.partitionBy("movement_id").orderBy(col("ingest_ts").desc())
clean = clean.withColumn("rn", row_number().over(w)).filter(col("rn") == 1).drop("rn")

# Enrich with running cost-per-vendor (intended: see how much we've
# spent per vendor as of each part movement event)
#
# *** THE BUG IS IN THE NEXT TWO LINES ***
running = Window.partitionBy("vendor_code").orderBy("event_ts")
clean = clean.withColumn(
    "running_vendor_cost",
    _sum("total_cost").over(running)
)

# COMMAND ----------

# Write to silver
(clean.write.format("delta").mode("overwrite")
    .saveAsTable("mro_lab.silver.part_movement"))

print(f"silver.part_movement: {spark.table('mro_lab.silver.part_movement').count():,} rows")
