# Glossary

Terms you'll hear on this team and in the broader Databricks/data
engineering world. New grad cheat sheet.

## Medallion architecture

A pattern from Databricks that organizes data into three layers:
**bronze** (raw landings), **silver** (cleaned, conformed, deduplicated),
**gold** (opinionated, dashboard-ready, business-modeled). Names are
metaphorical (bronze < silver < gold in refinement). Most modern
lakehouses use some form of this even when they don't call it
"medallion."

## Delta Lake

The storage format under the hood. Parquet files plus a transaction
log in JSON. Gives Delta tables ACID semantics, time travel, MERGE,
schema enforcement. The "Delta" in `format("delta")`.

## Unity Catalog (UC)

Databricks' centralized governance layer for data assets. Three-level
namespace: `catalog.schema.table`. Provides grants, lineage, audit,
volumes (UC-managed file storage). `mro_lab` is our catalog;
`bronze`/`silver`/`gold` are our schemas.

## Volume

A UC-managed directory for non-tabular data. Where we land raw CSV
before reading it as Delta. Path: `/Volumes/<catalog>/<schema>/<volume>/`.

## Asset Bundle

YAML-defined Databricks resources (workflows, jobs, dashboards) that
deploy from a CLI. Replaces clicking around in the UI. Source-
controlled, reproducible, CI/CD-friendly. See `bundle/databricks.yml`.

## SCD Type 2

Slowly Changing Dimension Type 2 — a dim table that keeps history of
changes via `valid_from`/`valid_to`/`is_current` columns. When a
tracked attribute changes, expire the current row and insert a new
one. Contrast with Type 1 (overwrite, no history).

## Surrogate key

A meaningless identifier (usually a hash or sequence) used as the join
key in a star schema, instead of the natural key (which may be long,
mutable, or composite). We use SHA2 hashes; some teams use bigint
sequences.

## Star schema

Dimensional model: one fact table with FK references to several dim
tables. Optimized for analytics queries (`SELECT measures FROM fact JOIN
dims WHERE filter GROUP BY dim attributes`).

## Idempotent

A pipeline operation that produces the same end state regardless of
how many times it runs. Critical for production: schedules retry,
on-call engineers re-run, and a non-idempotent pipeline accumulates
garbage.

## MERGE INTO

Delta SQL/PySpark operation that does upsert: `WHEN MATCHED UPDATE`,
`WHEN NOT MATCHED INSERT`, `WHEN NOT MATCHED BY SOURCE DELETE`. The
silver-layer pattern when bronze grows incrementally.

## Watermark

A timestamp column that tells the pipeline "everything up to time X
has been processed." Used to skip already-processed rows on
incremental runs. We use `ingest_ts` as our watermark on shop_visit.

## Window function

PySpark `Window.partitionBy(...).orderBy(...)` constructs that let
you compute per-group aggregates without losing the row grain (unlike
`groupBy`, which collapses rows). Essential for dedup (`row_number`),
running totals (`sum().over(window)`), and gap-and-island queries.

## OOM

Out Of Memory. The most common cause of failed Spark jobs. Almost
always caused by:
1. Skewed data (one partition has 10× more rows than others)
2. Cross-join you didn't intend
3. Unbounded window function (T-005)
4. `collect()` on a large DataFrame to the driver
5. UDFs that materialize too much state

## Schema drift

Upstream data changes shape (new column, renamed field, type change)
without warning. The most common upstream-caused incident. Defensive
patterns: explicit schema (loud failure), permissive parser, schema
evolution flags.

## TAT / OTD

In MRO context: **Turn-Around-Time** (days from engine induction to
shipment) and **On-Time Delivery** (% of engines shipped by the
contractual TAT). The two metrics our gold dashboard exists to serve.

## ESN

Engine Serial Number. The natural key for an engine. Stable for the
life of the engine (40+ years for some).
