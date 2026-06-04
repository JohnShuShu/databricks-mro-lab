# T-004 — Schedule the bronze→silver→gold pipeline

| | |
|---|---|
| **Reporter** | Priya Subramaniam (Data & Analytics Lead) |
| **Assignee** | You |
| **Priority** | P1 |
| **Sprint** | Onboarding Week 2 |
| **Labels** | `workflow`, `scheduling`, `bundles` |
| **Story points** | 3 |
| **Linked** | T-001, T-002, T-003 |

## Background

You've built bronze (T-001), silver (T-002), and gold (T-003) as
notebooks you run by hand. That's fine for development. It's not fine
for production — Mike's dashboard refreshes daily at 7 AM, and we are
not getting up at 6:55 AM to click "Run All" on three notebooks.

Time to wire the pipeline into a **Databricks Workflow** that runs on
a schedule.

## Why we use Asset Bundles for this

You could create the workflow in the UI by clicking around in
**Workflows → Create Job**. Don't.

We use **Databricks Asset Bundles** for everything in this team. The
core reasons:

- **Source-controlled.** The workflow definition lives in YAML next
  to the notebooks it runs. Code review for pipeline changes works
  the same as code review for notebook changes.
- **Reproducible across environments.** The same bundle deploys to
  dev, staging, and prod with different parameters. No "works on my
  laptop" drift.
- **CI/CD native.** Our team's CI pipeline runs `databricks bundle
  validate` on every PR and `databricks bundle deploy` on every merge
  to main. UI-defined jobs don't get this.

If you've used Terraform — bundles are the same idea, scoped to
Databricks resources.

## What we want

Create a bundle at `bundle/databricks.yml` that:

1. Defines a single workflow named `mro_lab_daily`.
2. Has three sequential tasks: `bronze`, `silver`, `gold`.
3. Each task runs the corresponding notebook from `notebooks/`.
4. `silver` depends on `bronze`. `gold` depends on `silver`. (Use the
   `depends_on` field.)
5. The workflow is scheduled at **6:00 AM UTC daily** (Mike's dashboard
   refresh is 7 AM — gives us an hour for the pipeline to finish).
6. Retry once on task failure with a 5-minute pause.
7. Email the team at `aerolift-data-eng@aerolift.example.com` if the
   workflow fails twice (i.e., final state).

## Acceptance criteria

- [ ] `bundle/databricks.yml` exists and validates:
      `databricks bundle validate -t dev` returns OK.
- [ ] `databricks bundle deploy -t dev` deploys to your workspace.
- [ ] You triggered the workflow manually (`databricks bundle run
      mro_lab_daily -t dev`) and it completed end-to-end.
- [ ] You can see the workflow in **Workflows → Jobs** with the
      schedule, dependencies, and retry config visible.
- [ ] You wrote a screenshot or 2-line description of the dependency
      graph and pasted it into your reflection.

## Out of scope

- Cluster sizing tuning. Use the smallest available cluster.
- Multi-environment (dev/staging/prod). The bundle has a `dev` target;
  prod is someone else's problem this sprint.
- Conditional execution / branching. Plain sequential chain.
- Notification channels other than email.

## Where to start

1. Install the Databricks CLI if you haven't (see `reference/setup.md`).
2. Open `notebooks/04_workflow.py` — it's a *short* orientation
   notebook (this module is mostly YAML, not PySpark).
3. Open `bundle/databricks.yml` — there's a starter file with comments
   pointing to the parts you need to fill in.
4. Validate, deploy, run. Iterate until it works.

## Definition of done

- All acceptance criteria met.
- The dependency graph diagram is in your reflection.
- The "first scheduled run" is captured in your run history.

## Estimated time

2 hours. Most of the time is reading the bundle reference docs.
