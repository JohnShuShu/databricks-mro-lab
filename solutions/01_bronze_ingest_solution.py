# Databricks notebook source
# MAGIC %md
# MAGIC # Module 1 — Bronze ingest (SOLUTION)
# MAGIC
# MAGIC Reference implementation for [T-001](../tickets/T-001-bronze-ingest.md).
# MAGIC Don't read this until you've tried the exercise yourself.

# COMMAND ----------

from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    DateType, TimestampType, DecimalType, DoubleType
)

VOL = "/Volumes/mro_lab/bronze/raw_landings"
CSV_OPTS = {"header": True, "nullValue": ""}


def ingest(table: str, schema: StructType, src_subdir: str | None = None):
    """One function — every bronze ingest follows the same pattern."""
    src = f"{VOL}/{src_subdir or table}/"
    df = spark.read.options(**CSV_OPTS).schema(schema).csv(src)
    (df.write.format("delta").mode("overwrite")
        .saveAsTable(f"mro_lab.bronze.{table}"))
    # DQ summary on the canonical PK if it's a single-column key
    return df.count()


# COMMAND ----------

# Schemas — explicit per the ticket. Common pattern: id columns are
# String (so we don't lose leading zeros or accidentally coerce), dates
# are Date, timestamps are Timestamp, costs are Decimal(12,2).

schemas = {
    "shop_visit": StructType([
        StructField("visit_id",          StringType(),  False),
        StructField("esn",               StringType(),  True),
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
    ]),
    "work_order": StructType([
        StructField("work_order_id", StringType(),    False),
        StructField("visit_id",      StringType(),    True),
        StructField("esn",           StringType(),    True),
        StructField("gate",          StringType(),    True),
        StructField("opened_at",     TimestampType(), True),
        StructField("closed_at",     TimestampType(), True),
        StructField("status",        StringType(),    True),
        StructField("labor_hours",   DoubleType(),    True),
        StructField("ingest_ts",     TimestampType(), True),
    ]),
    "part_movement": StructType([
        StructField("movement_id", StringType(),       False),
        StructField("visit_id",    StringType(),       True),
        StructField("direction",   StringType(),       True),
        StructField("part_number", StringType(),       True),
        StructField("quantity",    IntegerType(),      True),
        StructField("unit_cost",   DecimalType(12, 2), True),
        StructField("total_cost",  DecimalType(14, 2), True),
        StructField("event_ts",    TimestampType(),    True),
        StructField("vendor_code", StringType(),       True),
        StructField("ingest_ts",   TimestampType(),    True),
    ]),
    "hold_code": StructType([
        StructField("hold_id",     StringType(),    False),
        StructField("visit_id",    StringType(),    True),
        StructField("reason_code", StringType(),    True),
        StructField("applied_at",  TimestampType(), True),
        StructField("released_at", TimestampType(), True),
        StructField("ingest_ts",   TimestampType(), True),
    ]),
    "technician": StructType([
        StructField("employee_id", StringType(),    False),
        StructField("full_name",   StringType(),    True),
        StructField("shop_code",   StringType(),    True),
        StructField("level",       StringType(),    True),
        StructField("valid_from",  DateType(),      False),
        StructField("valid_to",    DateType(),      True),
        StructField("ingest_ts",   TimestampType(), True),
    ]),
    "engine_master": StructType([
        StructField("family",            StringType(),  False),
        StructField("model",             StringType(),  False),
        StructField("aircraft_class",    StringType(),  True),
        StructField("rated_thrust_lbf",  IntegerType(), True),
    ]),
    "contract_tat": StructType([
        StructField("customer_code",     StringType(),  False),
        StructField("engine_family",     StringType(),  False),
        StructField("contract_type",     StringType(),  True),
        StructField("contract_tat_days", IntegerType(), True),
    ]),
    "customer": StructType([
        StructField("customer_code", StringType(), False),
        StructField("customer_name", StringType(), True),
        StructField("contract_type", StringType(), True),
    ]),
    "shop": StructType([
        StructField("shop_code", StringType(), False),
        StructField("location",  StringType(), True),
    ]),
}

# COMMAND ----------

results = []
for table, schema in schemas.items():
    n = ingest(table, schema)
    results.append((table, n))
    print(f"✓ {table:<18} rows={n:>7,}")

# COMMAND ----------

# DQ summary — row count + null-PK count for single-PK tables
SINGLE_PK = {
    "shop_visit": "visit_id",
    "work_order": "work_order_id",
    "part_movement": "movement_id",
    "hold_code": "hold_id",
    "customer": "customer_code",
    "shop": "shop_code",
}
for t, pk in SINGLE_PK.items():
    r = spark.sql(f"""
        SELECT COUNT(*) AS rows,
               COUNT_IF({pk} IS NULL) AS null_pk,
               COUNT(DISTINCT {pk}) AS uniq
        FROM mro_lab.bronze.{t}
    """).collect()[0]
    print(f"  {t:<14} rows={r.rows:>7,}  null_pk={r.null_pk}  "
          f"dup_rate={(r.rows - r.uniq) / r.rows * 100:.2f}%")

# COMMAND ----------

display(spark.sql("SHOW TABLES IN mro_lab.bronze"))
