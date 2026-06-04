# T-012 capstone — reference solution

A reference implementation of the engine-alert end-to-end pipeline.
Don't read until you've made an honest attempt at the capstone
yourself.

## Files

| File | What it is |
|---|---|
| `generate_alerts.py` | Synthetic alert generator. Reads existing ESNs from `data/raw/shop_visit/` so alerts reference real engines |
| `06_capstone.py` | Single notebook covering bronze → silver → gold for `engine_alert` |
| `databricks.yml` | Updated bundle adding the `alerts` task to the workflow |

## Run order (mirrors what the lab asks for)

1. **Generate the data** — laptop:
   ```bash
   python solutions/T-012-capstone-solution/generate_alerts.py \
       --out data/raw --n 10000
   ```

2. **Upload to volume** — laptop:
   ```bash
   databricks fs cp -r data/raw/engine_alert/ \
       dbfs:/Volumes/mro_lab/bronze/raw_landings/engine_alert/ --overwrite
   ```

3. **Run the notebook** — Databricks:
   - Import `06_capstone.py` into your workspace.
   - Run all cells. Bronze, silver, gold fact, view, and verification
     query all execute in sequence.

4. **Update the bundle** — laptop:
   - Replace `bundle/databricks.yml` with the version in this folder
     (or merge in just the new `alerts` task).
   - Validate: `databricks bundle validate -t dev`.
   - Deploy: `databricks bundle deploy -t dev`.
   - Trigger: `databricks bundle run mro_lab_daily -t dev`.

## What's different from a "real" production version

- **One notebook for all three layers.** In real code, `06_capstone.py`
  would split into three notebooks (`bronze_alert`, `silver_alert`,
  `gold_alert`) and the bundle would chain them as separate tasks.
  The lab keeps them in one notebook for clarity.
- **No DLT.** Could be expressed as DLT pipelines for nicer
  orchestration. Out of scope for the lab.
- **No tests.** A real PR would include unit tests for the
  `build_silver_table` reuse and an integration test that runs the
  whole thing on a tiny fixture.

## Verification queries

The "did it work?" checks are at the bottom of `06_capstone.py`. The
last query answers the original business question:

> For engines that threw HIGH-severity alerts in the 90 days before
> their last shop visit, what was the average TAT, vs engines that
> didn't?

In our synthetic data the difference is small (the alert generator
samples uniformly, no causal link). In real MRO data, the cohort with
HIGH alerts typically has 5-15% longer TAT. If you wanted the lab to
*demonstrate* that signal, the alert generator would need to bias
`detected_at` toward engines with longer subsequent visits.
