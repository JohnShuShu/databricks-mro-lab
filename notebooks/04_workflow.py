# Databricks notebook source
# MAGIC %md
# MAGIC # Module 4 — Workflows: schedule the pipeline
# MAGIC
# MAGIC **Ticket:** [T-004](../tickets/T-004-workflow.md)
# MAGIC **Time budget:** ~2 hours
# MAGIC **You'll learn:** Databricks Asset Bundles, multi-task workflows,
# MAGIC dependency graphs, retries, scheduling.
# MAGIC
# MAGIC Unlike Modules 1–3, this module is **mostly YAML**, not PySpark.
# MAGIC The real artifact is `bundle/databricks.yml`. This notebook is
# MAGIC just orientation — read it, then go work on the bundle file.
# MAGIC
# MAGIC ## Why bundles vs the UI
# MAGIC
# MAGIC You could create a workflow by clicking around in
# MAGIC **Workflows → Create Job**. We don't, for three reasons:
# MAGIC
# MAGIC 1. **Source-controlled.** The workflow lives next to the code it
# MAGIC    runs. Reviewing pipeline changes uses the same PR flow as code.
# MAGIC 2. **Reproducible.** Same YAML deploys to dev, staging, prod — no
# MAGIC    config drift.
# MAGIC 3. **CI/CD-native.** Our CI runs `databricks bundle validate` on
# MAGIC    every PR, `deploy` on every merge to main.
# MAGIC
# MAGIC ## Three concepts to understand
# MAGIC
# MAGIC ### 1. The bundle file (`databricks.yml`)
# MAGIC
# MAGIC One YAML file describes everything: workflows, notebooks they
# MAGIC reference, schedule, retries, notifications, target environments.
# MAGIC See `bundle/databricks.yml` in this repo — there's a starter with
# MAGIC TODO markers.
# MAGIC
# MAGIC ### 2. Tasks and dependencies
# MAGIC
# MAGIC A workflow has multiple **tasks**. Each task runs one thing
# MAGIC (notebook, SQL query, Python script, etc.). Tasks form a DAG via
# MAGIC `depends_on`. Spark up: tasks without dependencies run in
# MAGIC parallel; tasks with `depends_on: [silver]` wait for silver to
# MAGIC succeed.
# MAGIC
# MAGIC Our pipeline is a simple linear chain:
# MAGIC
# MAGIC ```
# MAGIC bronze ──► silver ──► gold
# MAGIC ```
# MAGIC
# MAGIC In bundle YAML:
# MAGIC
# MAGIC ```yaml
# MAGIC tasks:
# MAGIC   - task_key: bronze
# MAGIC     notebook_task:
# MAGIC       notebook_path: ../notebooks/01_bronze_ingest
# MAGIC   - task_key: silver
# MAGIC     depends_on:
# MAGIC       - task_key: bronze
# MAGIC     notebook_task:
# MAGIC       notebook_path: ../notebooks/02_silver_transform
# MAGIC   - task_key: gold
# MAGIC     depends_on:
# MAGIC       - task_key: silver
# MAGIC     notebook_task:
# MAGIC       notebook_path: ../notebooks/03_gold_serve
# MAGIC ```
# MAGIC
# MAGIC ### 3. Schedule and retries
# MAGIC
# MAGIC The schedule is a **quartz cron** expression (6 fields, not 5).
# MAGIC `0 0 6 * * ?` is "6:00 AM every day." Gotcha: don't confuse with
# MAGIC the standard 5-field unix cron.
# MAGIC
# MAGIC Retries: at the **task** level, set `max_retries` and
# MAGIC `min_retry_interval_millis`. Setting both at task level means
# MAGIC each task can fail and retry independently — usually what you
# MAGIC want.
# MAGIC
# MAGIC ## Your work
# MAGIC
# MAGIC Open `bundle/databricks.yml`. The TODOs point you at exactly the
# MAGIC fields that need values. The reference docs are at
# MAGIC https://docs.databricks.com/en/dev-tools/bundles/index.html.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Validate, deploy, run — local commands
# MAGIC
# MAGIC On your laptop, from the repo root:
# MAGIC
# MAGIC ```bash
# MAGIC # 1. Lint the bundle
# MAGIC databricks bundle validate -t dev
# MAGIC
# MAGIC # 2. Deploy to your workspace
# MAGIC databricks bundle deploy -t dev
# MAGIC
# MAGIC # 3. Trigger the workflow manually (don't wait for 6 AM)
# MAGIC databricks bundle run mro_lab_daily -t dev
# MAGIC
# MAGIC # 4. Watch the run in the UI: Workflows → Jobs → mro_lab_daily
# MAGIC ```
# MAGIC
# MAGIC ## Reflection
# MAGIC
# MAGIC In a markdown cell below, answer:
# MAGIC
# MAGIC 1. **Why does silver depend on bronze and gold depend on silver,
# MAGIC    instead of all three running in parallel?** What would happen
# MAGIC    if you removed the `depends_on` declarations?
# MAGIC 2. **Why retry on task failure instead of just letting the
# MAGIC    workflow fail?** What kinds of failures benefit from a retry?
# MAGIC    What kinds don't?
# MAGIC 3. **Quartz cron `0 0 6 * * ?` — what would change if you wrote
# MAGIC    `0 0 6 * * 1-5`?**
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC When you're done, mark T-004 complete. The next module is the
# MAGIC longest: 7 day-in-the-life tickets in `tickets/T-005` through
# MAGIC `T-011`. They're sized for 30min – 2hrs each. Pick them up in
# MAGIC any order; some have dependencies between them (each ticket
# MAGIC notes its dependencies).

# COMMAND ----------

# Your reflection here.
