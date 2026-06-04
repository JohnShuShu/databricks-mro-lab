# Databricks notebook source
# MAGIC %md
# MAGIC # T-007 SOLUTION — Did late-arriving rows make it to gold?
# MAGIC
# MAGIC Reference for [T-007](../tickets/T-007-late-arriving.md). Don't read
# MAGIC until you've tried.
# MAGIC
# MAGIC ## TL;DR
# MAGIC
# MAGIC **Yes**, late-arriving rows make it to gold *because* of how silver
# MAGIC MERGE was written, not by accident. The condition
# MAGIC `s.ingest_ts > t.ingest_ts` updates target rows when source has
# MAGIC newer data — but `whenNotMatchedInsertAll` inserts every source
# MAGIC row whose PK is missing from the target. A late row whose
# MAGIC `ingest_ts` is older than today's MERGE *but newer than what's in
# MAGIC silver* is correctly applied if its PK already exists.
# MAGIC
# MAGIC The subtle case to verify: a late row whose `ingest_ts` is older
# MAGIC than the existing silver row. Our MERGE *correctly skips it* —
# MAGIC the silver row keeps its newer state. This is "last write wins
# MAGIC by timestamp," not "latest arrival wins."

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1 — Identify late arrivers in bronze
# MAGIC
# MAGIC Definition: a row whose `ingest_ts` is more than 24h after the
# MAGIC event it represents. For shop_visit, the proxy event time is
# MAGIC `induction_date`. We use 24h since induction as the threshold —
# MAGIC anything later is "late."

# COMMAND ----------

late_bronze = spark.sql("""
    SELECT
        visit_id,
        esn,
        induction_date,
        ingest_ts,
        DATEDIFF(DATE(ingest_ts), induction_date) AS days_late
    FROM mro_lab.bronze.shop_visit
    WHERE DATEDIFF(DATE(ingest_ts), induction_date) >= 2
    ORDER BY days_late DESC
""")

n_late = late_bronze.count()
print(f"Late-arriving rows in bronze: {n_late:,}")
display(late_bronze.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 2 — Are those visit_ids in silver?

# COMMAND ----------

late_visit_ids = [r.visit_id for r in late_bronze.select("visit_id").collect()]

silver_check = spark.sql(f"""
    SELECT visit_id, ingest_ts, valid_from_ts
    FROM mro_lab.silver.shop_visit
    WHERE visit_id IN ({','.join(repr(v) for v in late_visit_ids)})
""")

n_in_silver = silver_check.count()
print(f"Late visit_ids found in silver: {n_in_silver:,}/{n_late:,}")
display(silver_check.limit(10))

# Should equal n_late — every late bronze row should land in silver.
# If less, MERGE is dropping them.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 3 — Are they in fact_shop_visit?

# COMMAND ----------

fact_check = spark.sql(f"""
    SELECT visit_id, induction_date_key, ship_date_key, is_shipped
    FROM mro_lab.gold.fact_shop_visit
    WHERE visit_id IN ({','.join(repr(v) for v in late_visit_ids)})
""")

n_in_fact = fact_check.count()
print(f"Late visit_ids found in fact: {n_in_fact:,}/{n_late:,}")
display(fact_check.limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 4 — Why does the silver MERGE handle this correctly?
# MAGIC
# MAGIC Recall the MERGE (from `solutions/02_silver_transform_solution.py`):
# MAGIC
# MAGIC ```python
# MAGIC silver.alias("t").merge(
# MAGIC     out.alias("s"), "t.visit_id = s.visit_id"
# MAGIC ).whenMatchedUpdate(
# MAGIC     condition="s.ingest_ts > t.ingest_ts",
# MAGIC     set=update_cols,
# MAGIC ).whenNotMatchedInsertAll().execute()
# MAGIC ```
# MAGIC
# MAGIC Three branches matter:
# MAGIC
# MAGIC | Source row state vs target | What happens | Late-arrival outcome |
# MAGIC |---|---|---|
# MAGIC | PK not in target | INSERT | Late row lands |
# MAGIC | PK in target, `s.ingest_ts > t.ingest_ts` | UPDATE | Late row replaces older silver row |
# MAGIC | PK in target, `s.ingest_ts <= t.ingest_ts` | NO-OP | Silver keeps newer state — late row ignored |
# MAGIC
# MAGIC The third branch is the safety net. Without
# MAGIC `s.ingest_ts > t.ingest_ts`, a stale late-arriving row could
# MAGIC overwrite a newer silver row.
# MAGIC
# MAGIC ## Step 5 — The watermark policy in plain English
# MAGIC
# MAGIC See `runbooks/late-arriving.md`.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verification: edge case
# MAGIC
# MAGIC What if we deliberately try to MERGE an older bronze copy on top
# MAGIC of silver? Does silver protect itself?

# COMMAND ----------

from delta.tables import DeltaTable

# Pick a visit_id, fetch its current silver state, build a "stale"
# update with an older ingest_ts and a wrong customer_code.
sample = spark.table("mro_lab.silver.shop_visit").limit(1).collect()[0]
print(f"Current silver state for {sample.visit_id}:")
print(f"  ingest_ts={sample.ingest_ts}  customer_code={sample.customer_code}")

# Build a stale-update DataFrame
from datetime import timedelta
stale = spark.createDataFrame(
    [(sample.visit_id, "WRONG_CUST", sample.ingest_ts - timedelta(days=10))],
    ["visit_id", "customer_code", "ingest_ts"],
)

silver = DeltaTable.forName(spark, "mro_lab.silver.shop_visit")
(silver.alias("t").merge(stale.alias("s"), "t.visit_id = s.visit_id")
    .whenMatchedUpdate(
        condition="s.ingest_ts > t.ingest_ts",
        set={"customer_code": "s.customer_code", "ingest_ts": "s.ingest_ts"},
    )
    .execute())

# Verify the stale update did NOT take effect
after = spark.table("mro_lab.silver.shop_visit") \
    .filter(f"visit_id = '{sample.visit_id}'").collect()[0]
print(f"\nAfter stale MERGE attempt:")
print(f"  ingest_ts={after.ingest_ts}  customer_code={after.customer_code}")
assert after.customer_code == sample.customer_code, "Silver was overwritten by stale data — bug!"
print("\n✓ Silver protected itself from stale late-arriving overwrite.")
