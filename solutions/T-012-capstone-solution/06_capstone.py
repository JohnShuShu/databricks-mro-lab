# Databricks notebook source
# MAGIC %md
# MAGIC # Module 6 — Capstone: engine alert events end-to-end (SOLUTION)
# MAGIC
# MAGIC Reference for [T-012](../../tickets/T-012-capstone.md). Don't read
# MAGIC until you've tried.
# MAGIC
# MAGIC One notebook covering all four layers for `engine_alert`. In a
# MAGIC real PR, you'd split this into bronze/silver/gold tasks the same
# MAGIC way `01-04` are split — for the lab, it's clearer kept together.

# COMMAND ----------

from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, TimestampType
)
from pyspark.sql.functions import (
    col, upper, trim, when, row_number, sha2, concat_ws, datediff,
    coalesce, lit, count as _count, sum as _sum,
)
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# COMMAND ----------

# MAGIC %md
# MAGIC ## Bronze — `mro_lab.bronze.engine_alert`

# COMMAND ----------

alert_schema = StructType([
    StructField("alert_id",          StringType(),    False),
    StructField("esn",               StringType(),    True),
    StructField("alert_type",        StringType(),    True),
    StructField("severity",          StringType(),    True),
    StructField("detected_at",       TimestampType(), True),
    StructField("flight_phase",      StringType(),    True),
    StructField("engine_running_hr", IntegerType(),   True),
    StructField("ingest_ts",         TimestampType(), True),
])

bronze_df = (
    spark.read
    .option("header", True)
    .option("nullValue", "")
    .schema(alert_schema)
    .csv("/Volumes/mro_lab/bronze/raw_landings/engine_alert/")
)

(bronze_df.write.format("delta").mode("overwrite")
    .saveAsTable("mro_lab.bronze.engine_alert"))

dq = spark.sql("""
    SELECT COUNT(*) AS rows,
           COUNT_IF(alert_id IS NULL) AS null_pk,
           COUNT(DISTINCT alert_id)   AS uniq_pk
    FROM mro_lab.bronze.engine_alert
""").collect()[0]
print(f"bronze.engine_alert  rows={dq.rows:,}  "
      f"null_pk={dq.null_pk}  unique_pk={dq.uniq_pk:,}  "
      f"dup_rate={(dq.rows - dq.uniq_pk) / dq.rows * 100:.2f}%")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver — `mro_lab.silver.engine_alert`
# MAGIC
# MAGIC Reuses the `build_silver_table` pattern from T-013.

# COMMAND ----------

# Inlined for self-containment; in real code, import from a shared module.
def build_silver_table(source, target, pk_col, code_columns):
    bronze = spark.table(source)
    out = bronze
    for c in code_columns:
        out = out.withColumn(
            c, when(upper(trim(col(c))) == "", None).otherwise(upper(trim(col(c))))
        )
    w = Window.partitionBy(pk_col).orderBy(col("ingest_ts").desc())
    out = out.withColumn("_rn", row_number().over(w)).filter(col("_rn") == 1).drop("_rn")
    null_pk_count = out.filter(col(pk_col).isNull()).count()
    out = out.filter(col(pk_col).isNotNull()).withColumn("valid_from_ts", col("ingest_ts"))
    out.cache()
    if not spark.catalog.tableExists(target):
        out.limit(0).write.format("delta").saveAsTable(target)
    silver = DeltaTable.forName(spark, target)
    update_cols = {c: f"s.{c}" for c in out.columns}
    (silver.alias("t")
        .merge(out.alias("s"), f"t.{pk_col} = s.{pk_col}")
        .whenMatchedUpdate(condition="s.ingest_ts > t.ingest_ts", set=update_cols)
        .whenNotMatchedInsertAll().execute())
    final_count = spark.table(target).count()
    out.unpersist()
    return {"target": target, "null_pk_dropped": null_pk_count, "rows": final_count}


result = build_silver_table(
    source_table="mro_lab.bronze.engine_alert",
    target_table="mro_lab.silver.engine_alert",
    pk_col="alert_id",
    code_columns=["alert_type", "severity", "flight_phase"],
)
print(result)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Gold fact — `mro_lab.gold.fact_engine_alert`
# MAGIC
# MAGIC Grain: one row per alert. Joins:
# MAGIC
# MAGIC - `dim_engine` via as-of join on `(esn, detected_at)`. The alert
# MAGIC   belongs to whatever engine state was current at detection time.
# MAGIC - `dim_customer` derived from the joined `dim_engine.customer_code`.
# MAGIC - `dim_date` on `detected_date`.

# COMMAND ----------

silver_alerts = spark.table("mro_lab.silver.engine_alert")
de = spark.table("mro_lab.gold.dim_engine")
dc = spark.table("mro_lab.gold.dim_customer")
dd = spark.table("mro_lab.gold.dim_date").select("date_key", "calendar_date")

fact = (
    silver_alerts
    # As-of join to dim_engine on detected_at (cast to date for the
    # validity-window comparison)
    .alias("s")
    .join(
        de.alias("e"),
        (col("s.esn") == col("e.esn"))
        & (col("s.detected_at").cast("date") >= col("e.valid_from_date"))
        & (col("e.valid_to_date").isNull()
           | (col("s.detected_at").cast("date") < col("e.valid_to_date"))),
        "left",
    )
    # Customer derived from the engine's customer at alert time
    .join(dc.alias("c"), col("e.customer_code") == col("c.customer_code"), "left")
    # Date key
    .join(dd.alias("d"), col("s.detected_at").cast("date") == col("d.calendar_date"), "left")
    .withColumn("alert_key", sha2(col("s.alert_id"), 256).substr(1, 16))
    .select(
        col("alert_key"),
        col("s.alert_id").alias("alert_id"),
        col("e.engine_key").alias("engine_key"),
        col("c.customer_key").alias("customer_key"),
        col("d.date_key").alias("detected_date_key"),
        col("s.alert_type").alias("alert_type"),
        col("s.severity").alias("severity"),
        col("s.flight_phase").alias("flight_phase"),
        col("s.engine_running_hr").alias("engine_running_hr"),
        col("s.detected_at").alias("detected_at"),
    )
)

(fact.write.format("delta").mode("overwrite")
    .saveAsTable("mro_lab.gold.fact_engine_alert"))

print(f"fact_engine_alert: {spark.table('mro_lab.gold.fact_engine_alert').count():,} rows")

# Sanity: how many alerts couldn't resolve to a dim_engine row?
# (Engines that never appeared in shop_visit aren't in dim_engine.)
unresolved = spark.sql("""
    SELECT COUNT(*) AS n FROM mro_lab.gold.fact_engine_alert WHERE engine_key IS NULL
""").collect()[0].n
print(f"Alerts without resolved engine_key: {unresolved:,}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pre-aggregated view

# COMMAND ----------

spark.sql("""
CREATE OR REPLACE VIEW mro_lab.gold.vw_alerts_by_customer_severity_month AS
SELECT
    c.customer_code,
    c.customer_name,
    d.year_month,
    f.severity,
    COUNT(*) AS alert_count
FROM mro_lab.gold.fact_engine_alert f
LEFT JOIN mro_lab.gold.dim_customer c USING (customer_key)
LEFT JOIN mro_lab.gold.dim_date d ON f.detected_date_key = d.date_key
GROUP BY c.customer_code, c.customer_name, d.year_month, f.severity
""")
display(spark.sql("""
    SELECT * FROM mro_lab.gold.vw_alerts_by_customer_severity_month
    WHERE severity = 'HIGH'
    ORDER BY alert_count DESC LIMIT 10
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verification: the original business question
# MAGIC
# MAGIC > For engines that threw HIGH-severity alerts in the 90 days before
# MAGIC > their last shop visit, what was the average TAT, vs engines that
# MAGIC > didn't?

# COMMAND ----------

display(spark.sql("""
    WITH last_visit_per_engine AS (
        SELECT
            de.esn,
            MAX(d.calendar_date) AS last_visit_date,
            AVG(f.actual_tat_days) AS avg_tat
        FROM mro_lab.gold.fact_shop_visit f
        JOIN mro_lab.gold.dim_engine de ON f.engine_key = de.engine_key
        JOIN mro_lab.gold.dim_date d ON f.induction_date_key = d.date_key
        WHERE f.is_shipped
        GROUP BY de.esn
    ),
    high_alerts AS (
        SELECT DISTINCT s.esn, lvpe.last_visit_date, lvpe.avg_tat
        FROM mro_lab.silver.engine_alert s
        JOIN last_visit_per_engine lvpe ON s.esn = lvpe.esn
        WHERE s.severity = 'HIGH'
          AND DATE(s.detected_at) BETWEEN
              DATE_ADD(lvpe.last_visit_date, -90) AND lvpe.last_visit_date
    )
    SELECT
        CASE WHEN ha.esn IS NOT NULL THEN 'HIGH alert in 90d before visit'
             ELSE 'no HIGH alert' END AS cohort,
        COUNT(DISTINCT lvpe.esn) AS engine_count,
        ROUND(AVG(lvpe.avg_tat), 1) AS avg_tat_days
    FROM last_visit_per_engine lvpe
    LEFT JOIN high_alerts ha ON lvpe.esn = ha.esn
    GROUP BY 1
    ORDER BY 1
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reflection
# MAGIC
# MAGIC The capstone exercises everything from earlier modules. If you
# MAGIC got here without referring to solutions, you can ship an
# MAGIC end-to-end pipeline as a junior engineer. That's the goal.
# MAGIC
# MAGIC Things worth noticing:
# MAGIC
# MAGIC 1. **Bronze→silver→gold doesn't get harder for new sources** once
# MAGIC    you have the patterns and the reusable function from T-013.
# MAGIC    Most production work is mechanical application of patterns.
# MAGIC 2. **The fact-to-dim as-of join is the trickiest part.** It's
# MAGIC    the same pattern as T-003's fact_shop_visit + dim_engine
# MAGIC    join, just applied to a different fact.
# MAGIC 3. **Customer derivation through engine** (alerts don't have
# MAGIC    customer_code directly; they get it via the engine's owner
# MAGIC    at alert time) is a real design decision. The alternative
# MAGIC    would be to add `customer_code` to the alert source — which
# MAGIC    would be wrong, because then a re-leased engine would carry
# MAGIC    the old customer's alerts.
