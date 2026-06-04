# Databricks notebook source
# MAGIC %md
# MAGIC # T-006 SOLUTION — Schema-drift-tolerant bronze ingest
# MAGIC
# MAGIC Reference for [T-006](../tickets/T-006-schema-drift.md). Don't read
# MAGIC until you've tried.
# MAGIC
# MAGIC Strategy: read the CSV header separately, diff against our declared
# MAGIC schema, route extra columns to a `*_extras` shadow table, log the
# MAGIC diff. The declared columns load normally — extras are quarantined
# MAGIC for human review.

# COMMAND ----------

from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    DateType, TimestampType,
)
from pyspark.sql.functions import col, lit, struct, to_json, expr

VOL = "/Volumes/mro_lab/bronze/raw_landings"
CSV_OPTS = {"header": True, "nullValue": ""}

# Declared schema for shop_visit (same as Module 1)
SHOP_VISIT_SCHEMA = StructType([
    StructField("visit_id",          StringType(),    False),
    StructField("esn",               StringType(),    True),
    StructField("customer_code",     StringType(),    True),
    StructField("shop_code",         StringType(),    True),
    StructField("engine_family",     StringType(),    True),
    StructField("engine_model",      StringType(),    True),
    StructField("workscope",         StringType(),    True),
    StructField("induction_date",    DateType(),      True),
    StructField("ship_date",         DateType(),      True),
    StructField("current_gate",      StringType(),    True),
    StructField("status",            StringType(),    True),
    StructField("contract_tat_days", IntegerType(),   True),
    StructField("ingest_ts",         TimestampType(), True),
])


def ingest_with_drift_handling(table: str, schema: StructType, src_subdir: str | None = None):
    """Bronze ingest that survives new columns from upstream.

    1. Peek at the source header to find columns we don't know about.
    2. Load declared columns into the canonical bronze table (loud failure
       if a *declared* column is missing — that's a real break).
    3. If extras exist, load the full CSV permissively and project the
       extra columns into bronze.<table>_extras, with one row per
       (PK, extra_col_name, value) for downstream review.
    4. Log loudly so we notice.
    """
    src = f"{VOL}/{src_subdir or table}/"

    # 1. Peek at the header
    header_row = (
        spark.read.options(**CSV_OPTS).csv(src).limit(0)
    )
    actual_cols = set(header_row.columns)
    declared_cols = {f.name for f in schema.fields}
    extras = sorted(actual_cols - declared_cols)
    missing = sorted(declared_cols - actual_cols)

    if missing:
        # Declared column gone? That's a real break — escalate.
        raise ValueError(
            f"Schema drift on {table}: declared columns missing from source: {missing}. "
            f"This is a breaking change — file a ticket with MOA before continuing."
        )

    # 2. Load with declared schema, ignoring extras
    df = (
        spark.read.options(**CSV_OPTS).schema(schema).csv(src)
    )
    (df.write.format("delta").mode("overwrite")
       .saveAsTable(f"mro_lab.bronze.{table}"))

    # 3. If extras, capture them
    if extras:
        print(f"⚠ schema drift detected on {table}: new columns {extras}")
        # Permissive read — all string, all columns
        permissive = (
            spark.read.options(**CSV_OPTS, inferSchema="false")
            .csv(src)
        )
        # Spark's permissive read with header=True names columns from the
        # file's header. PK column should be one we know.
        pk_col = "visit_id" if "visit_id" in actual_cols else schema.fields[0].name
        # Pivot extras into long form: (pk, extra_col_name, value)
        unpivot_pairs = ", ".join(
            f"'{c}', `{c}`" for c in extras
        )
        extras_long = permissive.selectExpr(
            f"`{pk_col}` AS pk",
            f"stack({len(extras)}, {unpivot_pairs}) AS (extra_col_name, value)"
        )
        (extras_long.write.format("delta").mode("overwrite")
            .saveAsTable(f"mro_lab.bronze.{table}_extras"))
        # Slack-like notification (just a print for the lab)
        print(f"  → Extras landed in mro_lab.bronze.{table}_extras "
              f"({extras_long.count():,} rows for review)")

    return {"table": table, "extras": extras, "row_count": df.count()}


# COMMAND ----------

result = ingest_with_drift_handling("shop_visit", SHOP_VISIT_SCHEMA)
print(result)

# COMMAND ----------

# Verify: when no drift, no _extras table created.
# When drift exists (test with T-006-extra-column.csv), _extras populated.
display(spark.sql("SHOW TABLES IN mro_lab.bronze LIKE 'shop_visit*'"))
