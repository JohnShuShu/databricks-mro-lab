# Setup

Do this **once** before starting Module 1. Allow ~30 minutes.

## What you need

- A Databricks workspace where you have permission to:
  - Create catalogs (or have an admin create one for you).
  - Create clusters / use a serverless SQL warehouse.
  - Install the Databricks CLI on your laptop.
- Python 3.11+ on your laptop (for the data generator).
- Git.

## 1. Install the Databricks CLI

```bash
# macOS / Linux
brew tap databricks/tap
brew install databricks
databricks --version  # should print v0.220+
```

Configure auth:

```bash
databricks configure
# Host: https://<your-workspace>.cloud.databricks.com
# Token: <personal access token from User Settings > Developer>
```

Verify:

```bash
databricks current-user me
```

## 2. Create the lab catalog

Run this in your workspace's SQL editor (or any notebook):

```sql
CREATE CATALOG IF NOT EXISTS mro_lab
COMMENT 'Databricks MRO Lab — owned by the learner';

CREATE SCHEMA IF NOT EXISTS mro_lab.bronze;
CREATE SCHEMA IF NOT EXISTS mro_lab.silver;
CREATE SCHEMA IF NOT EXISTS mro_lab.gold;

-- Volume for raw file landings
CREATE VOLUME IF NOT EXISTS mro_lab.bronze.raw_landings;
```

Confirm:

```sql
SHOW SCHEMAS IN mro_lab;
SHOW VOLUMES IN mro_lab.bronze;
```

If `CREATE CATALOG` errors with a permissions message, ask your
workspace admin to either grant you `CREATE CATALOG` on the metastore,
or to create `mro_lab` and grant you `ALL PRIVILEGES`.

## 3. Generate synthetic source data

On your laptop:

```bash
cd ~/Repos/databricks-mro-lab
python -m venv .venv && source .venv/bin/activate
pip install -r scripts/requirements.txt
python scripts/generate_data.py --out data/raw --rows-multiplier 1
```

This produces ~50 MB of CSV files under `data/raw/`. They simulate one
month of MRO operations across 4 customers, 3 shops, and ~800 engines.

To generate a larger dataset (e.g. for the OOM ticket in Module 5):

```bash
python scripts/generate_data.py --out data/raw --rows-multiplier 10
```

## 4. Upload the data to your volume

```bash
databricks fs cp -r data/raw/ \
  dbfs:/Volumes/mro_lab/bronze/raw_landings/
```

Verify in a notebook:

```python
display(dbutils.fs.ls("/Volumes/mro_lab/bronze/raw_landings/"))
```

You should see directories: `shop_visit/`, `work_order/`,
`part_movement/`, etc.

## 5. Clone this repo into your workspace

In Databricks: **Workspace → Repos → Add Repo →** paste the URL of your
fork of this lab. The lab notebooks need to be inside Databricks to
run; running them from your laptop won't work.

## 6. Pick a cluster

Recommended for this lab:

- **Cluster type:** Single user
- **DBR:** 14.3 LTS or later (needs Unity Catalog support)
- **Node type:** Smallest available (the data is small)
- **Auto-terminate:** 20 minutes

If you have access to a serverless cluster, use it — faster startup.

## You're ready

Open `notebooks/01_bronze_ingest.py` and start Module 1.
