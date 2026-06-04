# Databricks notebook source
# MAGIC %md
# MAGIC # Silver work_order — PR by Sam (T-009)
# MAGIC
# MAGIC Reviewer: please leave comments in T-009-your-review.md.

# COMMAND ----------

# Bug #1: hardcoded path to *Sam's* sandbox catalog. This will not
# deploy to anyone else's workspace.
df = spark.read.format("csv").option("header", True).option("inferSchema", True).load(
    "/Volumes/sam_sandbox/raw/work_order/"
)

# Bug #2: display() in production. Renders 1000 rows on every run,
# eating cluster memory and slowing the workflow.
display(df)

# Bug #3: dedup with .dropDuplicates() — keeps an *arbitrary* row, not
# the latest. Will silently keep the wrong copy when MOA re-emits.
df = df.dropDuplicates(["work_order_id"])

# Bug #4: appending instead of overwriting. Running this notebook twice
# doubles the row count.
(df.write.format("delta").mode("append")
   .saveAsTable("mro_lab.silver.work_order"))

# Bug #5: no DQ logging. Sam should at least print row count + null PK.

# Bug #6 (subtle): inferSchema=True makes a full data scan, which is
# slow, AND the inferred types will silently change if upstream data
# changes. Should use explicit StructType per the team standard.

# Bug #7 (style/correctness): no conform step. customer_code etc
# should be trimmed/uppercased per the silver pattern in T-002.
