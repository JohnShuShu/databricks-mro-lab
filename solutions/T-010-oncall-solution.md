# T-010 SOLUTION — On-call walkthrough

Reference for [T-010](../tickets/T-010-oncall.md). Don't read until
you've tried.

## Step 1 — Triage

The log (`runbooks/incident_2026-06-15.log`) shows:

```
ERROR [TABLE_OR_VIEW_NOT_FOUND] The table or view
  `mro_lab`.`silver`.`work_order_v2` cannot be found.
```

The MERGE on `silver.shop_visit` succeeded. The MERGE on
`silver.work_order` failed because the code is referencing a table
named `work_order_v2` that doesn't exist.

Categories: this is **not** a transient (network/host) failure, and
it's **not** an OOM. It's an `AnalysisException` — table not found.
Per the runbook, **DO NOT RERUN.** A rerun will hit the exact same
error.

## Step 2 — Diagnose

Two possibilities:

1. **Recent code change:** someone renamed `silver.work_order` to
   `silver.work_order_v2` in a notebook but didn't update the silver
   notebook the workflow runs.
2. **Forgotten migration:** the `_v2` suffix suggests an in-progress
   refactor that never finished.

Quick check:

```sql
SHOW TABLES IN mro_lab.silver LIKE 'work_order%';
```

If the result shows `work_order` (no `_v2`), case 1 — the prod code
references a name that never existed in this environment. Roll back
the offending commit OR rename the reference.

If the result is empty (neither name exists), the `silver.work_order`
table was never created. The bronze→silver step for work_order was
skipped during the original build, and the MERGE is creating-on-first-
write — but only if the *correct* name is referenced.

## Step 3 — Decide

**Fix-then-rerun.** The fix is small (one table-name typo or one
revert) and high-confidence. Don't escalate at 2 AM unless we're
stuck for >20 minutes.

## Step 4 — Execute (what you'd do in real life)

1. Find the bad reference:
   ```bash
   grep -rn "work_order_v2" notebooks/ solutions/
   ```
2. If it's in `notebooks/02_silver_transform.py` from a recent commit:
   ```bash
   git log -p -- notebooks/02_silver_transform.py | head -60
   git revert <bad-commit-sha>     # or fix in place
   ```
3. Deploy:
   ```bash
   git push
   databricks bundle deploy -t prod
   ```
4. Rerun:
   ```bash
   databricks bundle run mro_lab_daily -t prod --task-key silver
   ```
5. Wait for completion. If `silver` succeeds, gold runs automatically
   per the dependency.

## Step 5 — Document

`runbooks/incident_2026-06-15.handoff.md` (filled-in template):

```
## Incident 2026-06-15

Page time:        02:14 UTC
Run ID:           47291
Failed task:      silver

Symptom:          MERGE INTO silver.work_order_v2 — TABLE_OR_VIEW_NOT_FOUND.

Triage decision:  fix-then-rerun (AnalysisException, not transient).

Diagnosis:        commit abc123 (yesterday 4:02 PM by @dani) renamed
                  work_order → work_order_v2 in 02_silver_transform.py
                  but the silver table was never recreated under the
                  new name. The bundle deploy at 4:30 PM picked up
                  the broken reference. Did not fail at deploy time
                  because table-existence isn't validated until
                  runtime.

Action taken:     Reverted abc123 (commit def456). Pushed to main.
                  Bundle redeployed via CI 02:31 UTC. Manually ran
                  silver task — succeeded 02:48 UTC. Gold downstream
                  ran automatically, completed 02:55 UTC.

Outcome:          Pipeline green by 02:55 UTC. Mike's 7 AM dashboard
                  refresh will be on time.

Follow-up tickets: T-010-followup (added bundle-validate-time
                   table-existence check, plus a regression test for
                   the work_order silver table).

Notes for standup: ask @dani about the rename — they may have a
                   reason for v2 we want to honor properly. If so,
                   we need a coordinated migration, not a hot revert.
```

## Step 6 — Sleep

Pipeline green. Standup at 9. Go.

## Follow-up ticket

`tickets/T-010-followup.md`:

```
# T-010-followup — Catch table-existence errors at deploy time

The 2 AM page on 2026-06-15 was caused by a notebook referring to
`silver.work_order_v2` which didn't exist. `databricks bundle
validate` passed because validation is structural-only — it doesn't
check the runtime existence of tables referenced by notebook code.

Proposal: add a pre-deploy step that statically scans
notebooks/*.py for `mro_lab.<schema>.<table>` references, and
asserts each one exists in the target catalog. Run as a CI step on
every PR.

Out of scope: dynamic table names built from variables. The grep can
only catch the literal-string case, which is most of them.
```
