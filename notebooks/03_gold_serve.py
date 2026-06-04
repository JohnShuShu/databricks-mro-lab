# Databricks notebook source
# MAGIC %md
# MAGIC # Module 3 — Gold: TAT dashboard star schema
# MAGIC
# MAGIC **Ticket:** [T-003](../tickets/T-003-gold-star-schema.md)
# MAGIC **Time budget:** ~4 hours
# MAGIC **You'll learn:** dimensional modeling, surrogate keys, SCD2,
# MAGIC `dim_date` generation, the difference between silver (neutral
# MAGIC truth) and gold (opinionated business model).
# MAGIC
# MAGIC ## What "gold" means
# MAGIC
# MAGIC Gold is **opinionated, dashboard-ready, denormalized**. It bakes
# MAGIC in business rules ("on-time means actual ≤ contract") that silver
# MAGIC deliberately leaves out. It uses a **star schema** — one fact
# MAGIC table at the center, dim tables surrounding it.
# MAGIC
# MAGIC Why star schemas? They're optimal for the analytics-query shape:
# MAGIC `SELECT measures FROM fact JOIN dims WHERE filter GROUP BY dim
# MAGIC attributes`. Fast joins, simple mental model, business-readable
# MAGIC SQL. They've been the standard for ~30 years.
# MAGIC
# MAGIC ## How this notebook is structured
# MAGIC
# MAGIC We'll walk through three things, then leave the rest to you:
# MAGIC
# MAGIC 1. **Generate `dim_date`** — pure code, no source table needed.
# MAGIC 2. **Build `dim_customer`** — the simple Type-1 dim case.
# MAGIC 3. **Build `dim_engine` as SCD2** — the hard case, the one most
# MAGIC    tutorials skip.
# MAGIC
# MAGIC Then your turn:
# MAGIC 4. Build `dim_shop`, `dim_engine_model` (both Type 1, similar to
# MAGIC    `dim_customer`).
# MAGIC 5. Build `fact_shop_visit` (multi-table join + aggregation).
# MAGIC 6. Build the two pre-aggregated views.
# MAGIC 7. Answer Mike's three verification questions.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 1 — `dim_date` (generated)
# MAGIC
# MAGIC `dim_date` doesn't come from a source table. We generate it. The
# MAGIC trick is `sequence()` and `explode()` on a date range. We add
# MAGIC every column the dashboard might filter or group by, because
# MAGIC adding columns later means rebuilding every fact's date FK.

# COMMAND ----------

from pyspark.sql.functions import (
    col, expr, sequence, explode, to_date, year, month, quarter,
    dayofweek, dayofmonth, dayofyear, weekofyear, date_format, lit,
    when, sha2, concat_ws, coalesce,
)

date_df = (
    spark.range(1)
    .select(
        explode(sequence(to_date(lit("2025-01-01")),
                         to_date(lit("2027-12-31")))).alias("calendar_date")
    )
    .withColumn("date_key",        date_format("calendar_date", "yyyyMMdd").cast("int"))
    .withColumn("year",            year("calendar_date"))
    .withColumn("quarter",         quarter("calendar_date"))
    .withColumn("month",           month("calendar_date"))
    .withColumn("month_name",      date_format("calendar_date", "MMMM"))
    .withColumn("day_of_month",    dayofmonth("calendar_date"))
    .withColumn("day_of_year",     dayofyear("calendar_date"))
    .withColumn("week_of_year",    weekofyear("calendar_date"))
    .withColumn("day_of_week",     dayofweek("calendar_date"))         # 1=Sun … 7=Sat
    .withColumn("day_name",        date_format("calendar_date", "EEEE"))
    .withColumn("is_weekend",      col("day_of_week").isin(1, 7))
    .withColumn("year_month",      date_format("calendar_date", "yyyy-MM"))
    .withColumn("year_quarter",    expr("CONCAT(year, '-Q', quarter)"))
)

(date_df.write.format("delta").mode("overwrite")
    .saveAsTable("mro_lab.gold.dim_date"))

print(f"dim_date rows: {spark.table('mro_lab.gold.dim_date').count():,}")
display(spark.table("mro_lab.gold.dim_date").orderBy("calendar_date").limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC 1095 rows for 3 years. This is a one-time build — we don't
# MAGIC regenerate it daily.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Step 2 — `dim_customer` (Type 1, simple)
# MAGIC
# MAGIC Type 1 means we only keep the current state. If a customer renames
# MAGIC themselves, we update in place — history is gone. That's the
# MAGIC right call for customers because their core attributes (name,
# MAGIC contract type) rarely change in a way that matters analytically.
# MAGIC
# MAGIC The pattern: read silver (or in our case, bronze for the static
# MAGIC dims), add a surrogate key (hash of natural key), write Delta.

# COMMAND ----------

# Read from bronze — customer is a static reference dim, no silver needed
cust = spark.table("mro_lab.bronze.customer")

dim_customer = (
    cust
    .withColumn("customer_key", sha2(col("customer_code"), 256).substr(1, 16))
    .select("customer_key", "customer_code", "customer_name", "contract_type")
)

(dim_customer.write.format("delta").mode("overwrite")
    .saveAsTable("mro_lab.gold.dim_customer"))

print(f"dim_customer rows: {spark.table('mro_lab.gold.dim_customer').count()}")
display(spark.table("mro_lab.gold.dim_customer"))

# COMMAND ----------

# MAGIC %md
# MAGIC About surrogate keys: we hash the natural key (`customer_code`) to
# MAGIC get a stable surrogate. Why not use the natural key directly?
# MAGIC
# MAGIC - It's a string, and joins on string columns are slower than
# MAGIC   joins on bigint or fixed-length hash columns.
# MAGIC - If we ever change the natural key (e.g., switch from `UAL` to
# MAGIC   IATA codes), the surrogate keeps the join stable.
# MAGIC - It hides upstream system identifiers from the dashboard.
# MAGIC
# MAGIC Some teams use auto-increment integer surrogates instead. SHA2 is
# MAGIC a fine choice for Spark — deterministic, distributable, no
# MAGIC sequence-generation contention.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Step 3 — `dim_engine` (SCD2, the hard case)
# MAGIC
# MAGIC SCD2 = Slowly Changing Dimension Type 2 = "track every change as
# MAGIC a new row, with valid_from/valid_to time bounds and an
# MAGIC is_current flag."
# MAGIC
# MAGIC For our engines, the tracked attributes are `customer_code`
# MAGIC (engine ownership can change), `engine_family`, and
# MAGIC `engine_model` (engineering reconfigurations). When any of these
# MAGIC change for a given ESN, we expire the current row and insert a
# MAGIC new one.
# MAGIC
# MAGIC ### The clever bit: SCD2 from snapshots
# MAGIC
# MAGIC Our silver `shop_visit` is a current-state snapshot — we don't
# MAGIC have history rows. To build SCD2 from a stream of snapshots, we
# MAGIC use the **`induction_date` of each visit as the implicit "valid
# MAGIC from"** for that engine's state at the time. Different visits for
# MAGIC the same ESN can have different attributes; each becomes a row in
# MAGIC `dim_engine` with its own validity window.
# MAGIC
# MAGIC This is a real-world technique. You'll see it called
# MAGIC "snapshot-derived SCD2" or "as-of dimensions."

# COMMAND ----------

from pyspark.sql.window import Window
from pyspark.sql.functions import lead, lit, row_number

silver_visits = spark.table("mro_lab.silver.shop_visit")

# Distinct (engine, attribute-set, valid_from) combinations
# Group consecutive visits with the same attributes — only emit a new
# SCD2 row when something actually changed
w_engine = Window.partitionBy("esn").orderBy("induction_date")

engine_history = (
    silver_visits
    .select("esn", "customer_code", "engine_family", "engine_model",
            col("induction_date").alias("valid_from_date"))
    .distinct()
    # For each ESN, find when the *next* version of this engine starts.
    # That's our valid_to_date (exclusive upper bound — open-closed interval).
    .withColumn("valid_to_date",
                lead("valid_from_date").over(w_engine))
    # The latest row per ESN has no valid_to → it's "current"
    .withColumn("is_current", col("valid_to_date").isNull())
)

# Surrogate key: hash of (esn, valid_from_date) so each historical row is unique
dim_engine = (
    engine_history
    .withColumn("engine_key",
                sha2(concat_ws("|", col("esn"), col("valid_from_date").cast("string")), 256)
                .substr(1, 16))
    .select(
        "engine_key", "esn", "customer_code", "engine_family",
        "engine_model", "valid_from_date", "valid_to_date", "is_current",
    )
)

(dim_engine.write.format("delta").mode("overwrite")
    .saveAsTable("mro_lab.gold.dim_engine"))

# Verify SCD2 worked: at least *some* engines should have multiple rows
multi = spark.sql("""
    SELECT COUNT(*) AS engines_with_history
    FROM (
        SELECT esn, COUNT(*) AS n
        FROM mro_lab.gold.dim_engine
        GROUP BY esn
        HAVING COUNT(*) > 1
    )
""").collect()[0]

total = spark.table("mro_lab.gold.dim_engine").count()
current = spark.sql("SELECT COUNT(*) FROM mro_lab.gold.dim_engine WHERE is_current").collect()[0][0]
print(f"dim_engine rows: {total:,}  (current={current:,})")
print(f"Engines with history (>1 row): {multi.engines_with_history:,}")
display(spark.sql("""
    SELECT * FROM mro_lab.gold.dim_engine
    WHERE esn IN (SELECT esn FROM mro_lab.gold.dim_engine GROUP BY esn HAVING COUNT(*) > 1)
    ORDER BY esn, valid_from_date
    LIMIT 10
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC In our synthetic data, most engines have one shop visit in the
# MAGIC window so they have one SCD2 row. Engines with multiple visits
# MAGIC where attributes (customer, model) differed get multiple rows.
# MAGIC The `valid_to_date` of the latest row is null = "still current."
# MAGIC
# MAGIC When we join `fact_shop_visit` to `dim_engine`, we use:
# MAGIC
# MAGIC ```sql
# MAGIC ON f.esn = d.esn
# MAGIC AND f.induction_date >= d.valid_from_date
# MAGIC AND (d.valid_to_date IS NULL OR f.induction_date < d.valid_to_date)
# MAGIC ```
# MAGIC
# MAGIC That's the "as-of" join.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Your turn — Step 4: build the remaining Type-1 dims
# MAGIC
# MAGIC `dim_shop` and `dim_engine_model` are simpler than `dim_customer`
# MAGIC — same pattern, different source table. Build both.

# COMMAND ----------

# Your dim_shop here.
# Source: mro_lab.bronze.shop. Surrogate key: hash of shop_code.
# Columns: shop_key, shop_code, location.

# TODO

# COMMAND ----------

# Your dim_engine_model here.
# Source: mro_lab.bronze.engine_master.
# Surrogate key: hash of (family, model) — composite natural key.
# Columns: engine_model_key, family, model, aircraft_class, rated_thrust_lbf.

# TODO

# COMMAND ----------

# MAGIC %md
# MAGIC ## Your turn — Step 5: build `fact_shop_visit`
# MAGIC
# MAGIC This is the multi-table join. Steps:
# MAGIC
# MAGIC 1. Start from `silver.shop_visit`.
# MAGIC 2. Compute measures:
# MAGIC    - `actual_tat_days = datediff(ship_date, induction_date)` — null when ship_date is null.
# MAGIC    - `tat_delta_days = actual_tat_days - contract_tat_days` — positive = late.
# MAGIC    - `is_on_time = actual_tat_days <= contract_tat_days` — null when WIP.
# MAGIC    - `is_shipped = ship_date IS NOT NULL`.
# MAGIC 3. Aggregate `silver.part_movement` by `visit_id` to get
# MAGIC    `parts_cost_total`. Aggregate `silver.work_order` (you'll
# MAGIC    need to build that silver table first — see hint below).
# MAGIC    Aggregate `silver.hold_code` for `hold_days_total`.
# MAGIC 4. Join to dims to pick up surrogate keys:
# MAGIC    - `customer_key` from `dim_customer` (on customer_code)
# MAGIC    - `shop_key` from `dim_shop`
# MAGIC    - `engine_key` from `dim_engine` with the as-of join shown above
# MAGIC    - `induction_date_key` and `ship_date_key` from `dim_date`
# MAGIC 5. Compute `visit_key = sha2(visit_id, 256).substr(1, 16)`.
# MAGIC 6. Write to `gold.fact_shop_visit`.
# MAGIC
# MAGIC ### Hint on silver tables that don't exist yet
# MAGIC
# MAGIC Module 2 only built `silver.shop_visit`. For this fact you also
# MAGIC need silver versions of `part_movement`, `work_order`, and
# MAGIC `hold_code`. **For this notebook, you can read directly from
# MAGIC bronze** as a shortcut — just be aware that you're using dirty
# MAGIC data. T-013/14/15 will build the proper silver tables, after
# MAGIC which you'll come back here and switch the reads.
# MAGIC
# MAGIC Track this as a TODO comment in your code. Real engineers leave
# MAGIC `# TODO(T-013): switch to silver` markers all the time so future-
# MAGIC them remembers what was a temporary shortcut.

# COMMAND ----------

# Your fact_shop_visit here. This is the longest cell of the lab —
# expect ~30-50 lines. Build it incrementally: aggregate one source,
# verify, then add the next.

# TODO

# COMMAND ----------

# MAGIC %md
# MAGIC ## Your turn — Step 6: pre-aggregated views
# MAGIC
# MAGIC The dashboard reads from these — they're lightweight wrappers
# MAGIC around `fact_shop_visit` joined to dims, with the GROUP BY already
# MAGIC done.
# MAGIC
# MAGIC ### `gold.vw_tat_by_customer_month`
# MAGIC
# MAGIC Columns: `customer_code`, `customer_name`, `year_month`,
# MAGIC `visit_count`, `avg_actual_tat`, `avg_contract_tat`, `on_time_rate`
# MAGIC (count where is_on_time / count where is_shipped).

# COMMAND ----------

# Your vw_tat_by_customer_month here. Use CREATE OR REPLACE VIEW.

# TODO

# COMMAND ----------

# MAGIC %md
# MAGIC ### `gold.vw_otd_by_shop_week`
# MAGIC
# MAGIC Columns: `shop_code`, `location`, `year`, `week_of_year`,
# MAGIC `visit_count`, `on_time_count`, `otd_pct` (= on_time / shipped).

# COMMAND ----------

# Your vw_otd_by_shop_week here.

# TODO

# COMMAND ----------

# MAGIC %md
# MAGIC ## Step 7 — Verify Mike's questions
# MAGIC
# MAGIC Mike has three questions he wants the dashboard to answer. You
# MAGIC should be able to answer each with a single-table query against
# MAGIC `vw_tat_by_customer_month`. Try them.

# COMMAND ----------

# Q1: "Which customer had the highest average TAT in May 2026?"
display(spark.sql("""
    SELECT customer_name, year_month, avg_actual_tat, visit_count
    FROM mro_lab.gold.vw_tat_by_customer_month
    WHERE year_month = '2026-05'
    ORDER BY avg_actual_tat DESC
    LIMIT 5
"""))

# COMMAND ----------

# Q2: "Which shop has the worst OTD% this week?"
display(spark.sql("""
    SELECT shop_code, location, year, week_of_year, otd_pct, visit_count
    FROM mro_lab.gold.vw_otd_by_shop_week
    ORDER BY year DESC, week_of_year DESC, otd_pct ASC
    LIMIT 10
"""))

# COMMAND ----------

# Q3: "Show me UAL's TAT trend over the last 3 months"
display(spark.sql("""
    SELECT year_month, visit_count, avg_actual_tat, avg_contract_tat, on_time_rate
    FROM mro_lab.gold.vw_tat_by_customer_month
    WHERE customer_code = 'UAL'
    ORDER BY year_month DESC
    LIMIT 3
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Reflection
# MAGIC
# MAGIC In the comment cell below, write 2-3 sentences each:
# MAGIC
# MAGIC 1. **Why surrogate keys instead of the natural key?** What
# MAGIC    happens to your fact's joins if MOA renames a customer code?
# MAGIC 2. **Why SCD2 on engines but Type 1 on customers?** When does
# MAGIC    losing history hurt vs not?
# MAGIC 3. **The pre-aggregated views can be replaced by materialized
# MAGIC    views or DLT live tables in production.** What's the tradeoff
# MAGIC    between using a regular VIEW (re-runs the SQL on every read)
# MAGIC    and a materialized view (precomputed table that has to be
# MAGIC    refreshed)?
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC When you're done, mark T-003 complete. Next:
# MAGIC `notebooks/04_workflow.py` and ticket T-004 — wiring this
# MAGIC pipeline into a scheduled Databricks Workflow.

# COMMAND ----------

# Your reflection here.
