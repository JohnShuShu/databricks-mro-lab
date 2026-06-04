# Databricks notebook source
# MAGIC %md
# MAGIC # Module 2 — Silver: clean and conform `shop_visit`
# MAGIC
# MAGIC **Ticket:** [T-002](../tickets/T-002-silver-transform.md)
# MAGIC **Time budget:** ~4 hours
# MAGIC **You'll learn:** SQL diagnosis, deduplication with `Window`,
# MAGIC `MERGE INTO`, idempotent silver patterns, the difference between
# MAGIC "drop the row silently" and "drop the row with a count."
# MAGIC
# MAGIC ## What "silver" means
# MAGIC
# MAGIC Silver is the **trusted layer**. If bronze is "what the source
# MAGIC said" then silver is "what we believe to be true." It's:
# MAGIC
# MAGIC - **Conformed** — codes are trimmed, uppercased, normalized so
# MAGIC   joins work consistently.
# MAGIC - **Deduplicated** — exactly one row per primary key.
# MAGIC - **Type-correct** — bronze types are kept; silver may also add
# MAGIC   derived columns.
# MAGIC - **Idempotent on re-run** — silver uses `MERGE INTO` rather
# MAGIC   than overwrite, so it can absorb incremental bronze updates.
# MAGIC
# MAGIC Silver is what your colleagues should build dashboards from. Gold
# MAGIC is also clean, but is *opinionated* (star schema, business rules
# MAGIC baked in). Silver is the neutral, well-typed truth.
# MAGIC
# MAGIC ## How this notebook is structured
# MAGIC
# MAGIC We do this one step at a time:
# MAGIC
# MAGIC 1. **Diagnose** the join-loss bug Sarah reported. (Walked through.)
# MAGIC 2. **Build the conform step** — trim, upper, empty→null. (Walked through.)
# MAGIC 3. **Build the dedup step** — `row_number()` over `ingest_ts desc`. (Walked through.)
# MAGIC 4. **Combine into a silver write with MERGE INTO.** (Your turn.)
# MAGIC 5. **Verify the bug is fixed.** (Your turn.)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1 — Diagnose the bug
# MAGIC
# MAGIC Sarah said UAL is showing 4 customers but should show 12. Let's
# MAGIC reproduce what she saw, then prove what's actually going on.

# COMMAND ----------

# What gold (or any downstream join) sees
print("Distinct customer_code values containing 'UAL' (case-insensitive):")
display(spark.sql("""
    SELECT customer_code, COUNT(*) AS row_count
    FROM mro_lab.bronze.shop_visit
    WHERE customer_code RLIKE '(?i)ual'
    GROUP BY customer_code
    ORDER BY row_count DESC
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC There it is. We have multiple variants — `UAL`, ` UAL`, `ual`,
# MAGIC `UAL ` — all referring to the same United Airlines, but a join
# MAGIC against `dim_customer.customer_code = 'UAL'` only matches one of
# MAGIC them. The others are silently dropped.
# MAGIC
# MAGIC This is the bug. We're going to fix it in silver by **conforming**
# MAGIC every code to a canonical form (`TRIM()` + `UPPER()`).
# MAGIC
# MAGIC ### How widespread is this?
# MAGIC
# MAGIC Before fixing, let's check whether other code columns have the
# MAGIC same problem — that informs how much conform logic we need.

# COMMAND ----------

# How many distinct values does each code column have, vs how many
# distinct values do they have *after* trim+upper? The gap is the dirt.
spark.sql("""
    WITH agg AS (
        SELECT
            COUNT(DISTINCT customer_code)                       AS raw_customer,
            COUNT(DISTINCT UPPER(TRIM(customer_code)))          AS conformed_customer,
            COUNT(DISTINCT shop_code)                           AS raw_shop,
            COUNT(DISTINCT UPPER(TRIM(shop_code)))              AS conformed_shop,
            COUNT(DISTINCT engine_family)                       AS raw_family,
            COUNT(DISTINCT UPPER(TRIM(engine_family)))          AS conformed_family
        FROM mro_lab.bronze.shop_visit
    )
    SELECT *, raw_customer - conformed_customer AS customer_dirt,
              raw_shop - conformed_shop AS shop_dirt,
              raw_family - conformed_family AS family_dirt
    FROM agg
""").show(vertical=True)

# COMMAND ----------

# MAGIC %md
# MAGIC The "dirt" columns show how many extra-distinct-values the dirty
# MAGIC data is creating. Any non-zero value means the column has the
# MAGIC same join-loss bug as `customer_code`. Conform fixes all of them
# MAGIC at once.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Step 2 — Build the conform step
# MAGIC
# MAGIC The pattern: for every code column, `UPPER(TRIM(col))` and convert
# MAGIC empty strings to null. We use `nullif(... , '')` to handle the
# MAGIC empty-string case.

# COMMAND ----------

from pyspark.sql.functions import (
    col, upper, trim, when, length, nullif, row_number, lit
)
from pyspark.sql.window import Window

CODE_COLUMNS = [
    "customer_code", "shop_code", "engine_family", "engine_model",
    "workscope", "current_gate", "status",
]


def conform_codes(df, columns):
    """Trim, upper, empty→null for each named column. Returns a new DataFrame."""
    out = df
    for c in columns:
        out = out.withColumn(c, upper(trim(col(c))))
        # After trim+upper, an originally-empty string is now an empty
        # string still. Coerce to null.
        out = out.withColumn(c, when(col(c) == "", None).otherwise(col(c)))
    return out


# Apply and verify
bronze_df = spark.table("mro_lab.bronze.shop_visit")
conformed_df = conform_codes(bronze_df, CODE_COLUMNS)

print("Distinct customer_code values, after conform:")
display(
    conformed_df
    .filter(col("customer_code").rlike("(?i)ual"))
    .groupBy("customer_code").count()
    .orderBy(col("count").desc())
)

# COMMAND ----------

# MAGIC %md
# MAGIC One row, `customer_code = 'UAL'`. Conform works. Note that the
# MAGIC row count for `UAL` is now the sum of the original 4 variants —
# MAGIC no rows lost.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Step 3 — Build the dedup step
# MAGIC
# MAGIC Bronze has duplicate rows by `visit_id` (~3%, from upstream
# MAGIC restarts). For each `visit_id`, we want to keep the **latest** by
# MAGIC `ingest_ts`. The standard SQL pattern is `row_number()` in a
# MAGIC window:

# COMMAND ----------

# Define a window: partition by primary key, order by ingest_ts descending
w = Window.partitionBy("visit_id").orderBy(col("ingest_ts").desc())

# Add row_number; keep only rn = 1 (the latest row per PK)
deduped_df = (
    conformed_df
    .withColumn("rn", row_number().over(w))
    .filter(col("rn") == 1)
    .drop("rn")
)

# Verify
total = conformed_df.count()
deduped = deduped_df.count()
print(f"Before dedup: {total:,} rows")
print(f"After dedup:  {deduped:,} rows")
print(f"Dropped (duplicates): {total - deduped:,} rows")

# Sanity: should now be unique by visit_id
unique = deduped_df.select("visit_id").distinct().count()
print(f"\nDistinct visit_id: {unique:,} (should equal row count above)")
assert deduped == unique, "Dedup left duplicate visit_ids — investigate"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Drop null-PK rows
# MAGIC
# MAGIC The ticket says we drop rows with null `visit_id`, but we **must
# MAGIC log the count**. Silent drops are forbidden; *intentional* drops
# MAGIC with a count are fine. Future-you (debugging at 2 AM) will thank
# MAGIC present-you for this print statement.

# COMMAND ----------

null_pk = deduped_df.filter(col("visit_id").isNull()).count()
print(f"Dropping {null_pk:,} rows with null visit_id")

clean_df = deduped_df.filter(col("visit_id").isNotNull())

# COMMAND ----------

# MAGIC %md
# MAGIC ### Add the watermark column
# MAGIC
# MAGIC `valid_from_ts = ingest_ts`. We'll use this in T-013 to do
# MAGIC incremental MERGE.

# COMMAND ----------

clean_df = clean_df.withColumn("valid_from_ts", col("ingest_ts"))

# Take a final look before writing
display(clean_df.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC
# MAGIC ## Your turn — Step 4: write to silver via MERGE INTO
# MAGIC
# MAGIC We have a clean DataFrame. Time to write it to silver. Two
# MAGIC choices:
# MAGIC
# MAGIC - **`mode("overwrite")`** — drop and replace. Easy, idempotent,
# MAGIC   but loses MERGE semantics: it doesn't allow incremental updates
# MAGIC   from new bronze rows without a full re-read.
# MAGIC - **`MERGE INTO`** — declarative upsert. New `visit_id` inserts;
# MAGIC   existing `visit_id` updates if the incoming `ingest_ts` is
# MAGIC   newer. This is the silver pattern.
# MAGIC
# MAGIC We want **MERGE**. The challenge: the target table doesn't exist
# MAGIC yet on first run. The standard recipe is:
# MAGIC
# MAGIC 1. If silver table doesn't exist, create it from `clean_df` with
# MAGIC    overwrite (this gives us the schema and an empty-or-populated
# MAGIC    table).
# MAGIC 2. Then run MERGE on subsequent calls.
# MAGIC
# MAGIC Or, more elegantly: use Delta's `DeltaTable.createIfNotExists`
# MAGIC + `.merge()` API. We'll show that approach.
# MAGIC
# MAGIC ### Hint
# MAGIC
# MAGIC ```python
# MAGIC from delta.tables import DeltaTable
# MAGIC
# MAGIC TARGET = "mro_lab.silver.shop_visit"
# MAGIC
# MAGIC if not spark.catalog.tableExists(TARGET):
# MAGIC     # First time: create empty target with right schema
# MAGIC     clean_df.limit(0).write.format("delta").saveAsTable(TARGET)
# MAGIC
# MAGIC silver = DeltaTable.forName(spark, TARGET)
# MAGIC (silver.alias("t")
# MAGIC     .merge(clean_df.alias("s"), "t.visit_id = s.visit_id")
# MAGIC     .whenMatchedUpdate(
# MAGIC         condition="s.ingest_ts > t.ingest_ts",  # only update if newer
# MAGIC         set={col: f"s.{col}" for col in clean_df.columns}
# MAGIC     )
# MAGIC     .whenNotMatchedInsertAll()
# MAGIC     .execute()
# MAGIC )
# MAGIC ```
# MAGIC
# MAGIC Why the `condition="s.ingest_ts > t.ingest_ts"` on update? Without
# MAGIC it, re-running the notebook overwrites silver rows with **older**
# MAGIC bronze rows (if late-arriving data sneaks in). The condition makes
# MAGIC the merge a true "keep latest" operation.

# COMMAND ----------

# Your MERGE code goes here. Use the hint above as a starting point.
# Verify after writing: target row count should equal `clean_df` count
# on first run.

# TODO

# COMMAND ----------

# MAGIC %md
# MAGIC ## Your turn — Step 5: verify the bug is fixed
# MAGIC
# MAGIC From the ticket:
# MAGIC
# MAGIC > After your silver table is built, this query should return
# MAGIC > exactly ONE row, with `customer_code = 'UAL'`:
# MAGIC
# MAGIC ```sql
# MAGIC SELECT customer_code, COUNT(*)
# MAGIC FROM mro_lab.silver.shop_visit
# MAGIC WHERE customer_code RLIKE '(?i)ual'
# MAGIC GROUP BY 1;
# MAGIC ```

# COMMAND ----------

# Run the verification query.
# TODO

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 6 — Idempotency check
# MAGIC
# MAGIC Run the entire notebook again (Run All from the top). After the
# MAGIC second run:
# MAGIC
# MAGIC - `silver.shop_visit` row count should be unchanged.
# MAGIC - The MERGE should report 0 rows updated, 0 inserted (because no
# MAGIC   new data arrived).
# MAGIC
# MAGIC If you see updates or inserts on the second run, your MERGE
# MAGIC condition is wrong (likely missing the `ingest_ts > ingest_ts`
# MAGIC predicate, so every row is "updated" with itself).

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reflection
# MAGIC
# MAGIC In the comment cell below, write 2–3 sentences each:
# MAGIC
# MAGIC 1. **Why dedup with `row_number()` instead of `.dropDuplicates()`?**
# MAGIC    Hint: `dropDuplicates()` keeps an arbitrary row, not the latest
# MAGIC    one.
# MAGIC 2. **Why MERGE instead of overwrite for silver?** Think about what
# MAGIC    happens when bronze grows incrementally over time and silver
# MAGIC    needs to absorb just the new rows.
# MAGIC 3. **What's the difference between conforming codes in silver vs
# MAGIC    fixing the bug upstream in MOA?** Why might we choose to do
# MAGIC    both eventually?
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC When you're done, mark T-002 complete. Next: `notebooks/03_gold_serve.py`
# MAGIC and ticket T-003 — building the star schema.

# COMMAND ----------

# Your reflection here.
