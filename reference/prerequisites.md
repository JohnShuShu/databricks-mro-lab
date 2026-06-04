# Prerequisites

Before starting this lab, you should have:

## Required

- **Python**: comfortable writing functions, list comprehensions,
  reading other people's code. You don't need to be a Pythonista.
- **SQL**: comfortable with `SELECT`, `JOIN`, `GROUP BY`, `WHERE`.
  You'll learn `MERGE INTO` and window functions in the lab.
- **Git**: clone, commit, push, pull, branch. The lab uses a feature
  branch in Module 6.
- **A Databricks workspace** with Unity Catalog enabled, and
  permission to create catalogs (or an admin who'll create one for
  you). See [setup.md](setup.md).

## Helpful but not required

- **Spark / DataFrame API**: nice if you've seen it. The lab will
  introduce concepts as needed. If you've used pandas, the syntax
  will feel familiar.
- **Dimensional modeling**: not assumed. Module 3 walks through it
  from scratch.
- **YAML**: Module 4 has YAML; if you've seen any (Docker Compose,
  GitHub Actions, Kubernetes), you're fine.

## What this lab does NOT teach

- Streaming / Structured Streaming. Batch-only.
- Machine learning / MLflow.
- Delta Live Tables (DLT). Mentioned conceptually; not built.
- Cost optimization at scale (we're working with tiny synthetic data).
- Multi-region disaster recovery.
- Fine-grained access control / row-level security.

If you finish and want to keep going, the natural next labs are:
**Streaming** and **DLT**. Ask Priya for recommendations.

## Time commitment

About 28 hours of focused work. Done part-time at 2-3 hours/day,
that's ~2 weeks. As an immersive week (40 hrs), you'll finish in 4-5
days.

Don't rush. The point of the lab is to develop the *judgment* of when
to use which pattern, which only comes from sitting with each module
long enough to actually understand the tradeoffs.
