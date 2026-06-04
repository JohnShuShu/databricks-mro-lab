# Databricks notebook source
# MAGIC %md
# MAGIC # Module 3 — Gold (SOLUTION)
# MAGIC
# MAGIC Reference for [T-003](../tickets/T-003-gold-star-schema.md). Don't
# MAGIC read until you've tried.

# COMMAND ----------

from pyspark.sql.functions import (
    col, expr, sequence, explode, to_date, year, month, quarter,
    dayofweek, dayofmonth, dayofyear, weekofyear, date_format, lit,
    when, sha2, concat_ws, coalesce, sum as _sum, count as _count,
    countDistinct, datediff, lead, max as _max, min as _min, avg,
)
from pyspark.sql.window import Window

# COMMAND ----------

# === dim_date ===
date_df = (
    spark.range(1)
    .select(explode(sequence(to_date(lit("2025-01-01")),
                             to_date(lit("2027-12-31")))).alias("calendar_date"))
    .withColumn("date_key",     date_format("calendar_date", "yyyyMMdd").cast("int"))
    .withColumn("year",         year("calendar_date"))
    .withColumn("quarter",      quarter("calendar_date"))
    .withColumn("month",        month("calendar_date"))
    .withColumn("month_name",   date_format("calendar_date", "MMMM"))
    .withColumn("day_of_month", dayofmonth("calendar_date"))
    .withColumn("day_of_year",  dayofyear("calendar_date"))
    .withColumn("week_of_year", weekofyear("calendar_date"))
    .withColumn("day_of_week",  dayofweek("calendar_date"))
    .withColumn("day_name",     date_format("calendar_date", "EEEE"))
    .withColumn("is_weekend",   col("day_of_week").isin(1, 7))
    .withColumn("year_month",   date_format("calendar_date", "yyyy-MM"))
    .withColumn("year_quarter", expr("CONCAT(year, '-Q', quarter)"))
)
date_df.write.format("delta").mode("overwrite").saveAsTable("mro_lab.gold.dim_date")

# === Type-1 dims ===
def make_type1_dim(src, target, key_col, key_name, *cols):
    df = spark.table(src)
    skey = sha2(col(key_col).cast("string"), 256).substr(1, 16)
    out = df.withColumn(key_name, skey).select(key_name, key_col, *cols)
    out.write.format("delta").mode("overwrite").saveAsTable(target)
    return out

make_type1_dim("mro_lab.bronze.customer", "mro_lab.gold.dim_customer",
               "customer_code", "customer_key", "customer_name", "contract_type")
make_type1_dim("mro_lab.bronze.shop", "mro_lab.gold.dim_shop",
               "shop_code", "shop_key", "location")

# engine_model has composite natural key
em = spark.table("mro_lab.bronze.engine_master")
(em.withColumn("engine_model_key", sha2(concat_ws("|", "family", "model"), 256).substr(1, 16))
   .select("engine_model_key", "family", "model", "aircraft_class", "rated_thrust_lbf")
   .write.format("delta").mode("overwrite")
   .saveAsTable("mro_lab.gold.dim_engine_model"))

# === SCD2 dim_engine ===
silver_visits = spark.table("mro_lab.silver.shop_visit")
w = Window.partitionBy("esn").orderBy("induction_date")
dim_engine = (
    silver_visits
    .select("esn", "customer_code", "engine_family", "engine_model",
            col("induction_date").alias("valid_from_date"))
    .distinct()
    .withColumn("valid_to_date", lead("valid_from_date").over(w))
    .withColumn("is_current",    col("valid_to_date").isNull())
    .withColumn("engine_key",
                sha2(concat_ws("|", "esn", col("valid_from_date").cast("string")), 256).substr(1, 16))
    .select("engine_key", "esn", "customer_code", "engine_family",
            "engine_model", "valid_from_date", "valid_to_date", "is_current")
)
dim_engine.write.format("delta").mode("overwrite").saveAsTable("mro_lab.gold.dim_engine")

# COMMAND ----------

# === fact_shop_visit ===
# We read from bronze for part_movement / hold_code / work_order since
# silver versions are not built yet (TODO(T-013): switch to silver).

silver = spark.table("mro_lab.silver.shop_visit")
parts  = spark.table("mro_lab.bronze.part_movement")
wo     = spark.table("mro_lab.bronze.work_order")
holds  = spark.table("mro_lab.bronze.hold_code")

parts_agg = (parts.groupBy("visit_id")
                  .agg(_sum("total_cost").alias("parts_cost_total")))
wo_agg    = (wo.groupBy("visit_id")
                .agg(_sum("labor_hours").alias("labor_hours_total")))
holds_agg = (holds
    .withColumn("hold_days",
                when(col("released_at").isNotNull(),
                     datediff(col("released_at").cast("date"),
                              col("applied_at").cast("date")))
                .otherwise(lit(0)))
    .groupBy("visit_id")
    .agg(_sum("hold_days").alias("hold_days_total"))
)

dc = spark.table("mro_lab.gold.dim_customer")
ds = spark.table("mro_lab.gold.dim_shop")
de = spark.table("mro_lab.gold.dim_engine")
dd = spark.table("mro_lab.gold.dim_date").select("date_key", "calendar_date")

fact = (
    silver
    .join(parts_agg, "visit_id", "left")
    .join(wo_agg, "visit_id", "left")
    .join(holds_agg, "visit_id", "left")
    .join(dc, "customer_code", "left")
    .join(ds, "shop_code", "left")
    # As-of join to SCD2 dim_engine
    .join(
        de.select("engine_key", col("esn").alias("e_esn"),
                  "valid_from_date", "valid_to_date"),
        (col("esn") == col("e_esn"))
        & (col("induction_date") >= col("valid_from_date"))
        & (col("valid_to_date").isNull() | (col("induction_date") < col("valid_to_date"))),
        "left"
    )
    # Date keys
    .join(dd.alias("did"), col("induction_date") == col("did.calendar_date"), "left")
    .withColumnRenamed("date_key", "induction_date_key")
    .drop("calendar_date")
    .join(dd.alias("dsd"), col("ship_date") == col("dsd.calendar_date"), "left")
    .withColumnRenamed("date_key", "ship_date_key")
    .drop("calendar_date")
    # Measures
    .withColumn("actual_tat_days",
                when(col("ship_date").isNotNull(),
                     datediff("ship_date", "induction_date")))
    .withColumn("tat_delta_days", col("actual_tat_days") - col("contract_tat_days"))
    .withColumn("is_on_time",     col("actual_tat_days") <= col("contract_tat_days"))
    .withColumn("is_shipped",     col("ship_date").isNotNull())
    .withColumn("parts_cost_total",  coalesce(col("parts_cost_total"),  lit(0)))
    .withColumn("labor_hours_total", coalesce(col("labor_hours_total"), lit(0)))
    .withColumn("hold_days_total",   coalesce(col("hold_days_total"),   lit(0)))
    .withColumn("visit_key", sha2(col("visit_id"), 256).substr(1, 16))
    .select(
        "visit_key", "visit_id", "engine_key", "customer_key", "shop_key",
        "induction_date_key", "ship_date_key",
        "actual_tat_days", "contract_tat_days", "tat_delta_days",
        "is_on_time", "is_shipped",
        "parts_cost_total", "labor_hours_total", "hold_days_total",
    )
)

fact.write.format("delta").mode("overwrite").saveAsTable("mro_lab.gold.fact_shop_visit")
print(f"fact_shop_visit: {spark.table('mro_lab.gold.fact_shop_visit').count():,} rows")

# COMMAND ----------

# === Pre-aggregated views ===
spark.sql("""
CREATE OR REPLACE VIEW mro_lab.gold.vw_tat_by_customer_month AS
SELECT
    c.customer_code,
    c.customer_name,
    d.year_month,
    COUNT(*)                               AS visit_count,
    AVG(f.actual_tat_days)                 AS avg_actual_tat,
    AVG(f.contract_tat_days)               AS avg_contract_tat,
    SUM(CASE WHEN f.is_on_time THEN 1 ELSE 0 END) /
        NULLIF(SUM(CASE WHEN f.is_shipped THEN 1 ELSE 0 END), 0) AS on_time_rate
FROM mro_lab.gold.fact_shop_visit f
JOIN mro_lab.gold.dim_customer c USING (customer_key)
JOIN mro_lab.gold.dim_date d ON f.induction_date_key = d.date_key
GROUP BY c.customer_code, c.customer_name, d.year_month
""")

spark.sql("""
CREATE OR REPLACE VIEW mro_lab.gold.vw_otd_by_shop_week AS
SELECT
    s.shop_code,
    s.location,
    d.year,
    d.week_of_year,
    COUNT(*) AS visit_count,
    SUM(CASE WHEN f.is_on_time THEN 1 ELSE 0 END) AS on_time_count,
    SUM(CASE WHEN f.is_on_time THEN 1 ELSE 0 END) /
        NULLIF(SUM(CASE WHEN f.is_shipped THEN 1 ELSE 0 END), 0) AS otd_pct
FROM mro_lab.gold.fact_shop_visit f
JOIN mro_lab.gold.dim_shop s USING (shop_key)
JOIN mro_lab.gold.dim_date d ON f.induction_date_key = d.date_key
WHERE f.is_shipped
GROUP BY s.shop_code, s.location, d.year, d.week_of_year
""")
print("Views created.")
