# On-call runbook

## Step 0 — Acknowledge the page

Within 5 minutes of the page, ack it in PagerDuty. This stops the
escalation chain. **Acknowledging is not committing to a resolution
time** — it just tells the system "a human is looking."

If you can't acknowledge within 5 minutes (you're driving, you can't
hear the alarm, etc.), it'll escalate to your senior backup. That's
fine. The system is designed to expect this.

## Step 1 — Triage (5–10 minutes)

Open the failing run. Look at:

1. **Which task failed?** (bronze / silver / gold / a Module 5
   downstream task)
2. **Exit code or exception?** Three categories:
   - `OutOfMemoryError` / 137: resource issue. Usually fix by bumping
     cluster size or refactoring (see T-005).
   - `ConnectionResetError` / `Host is unreachable` / `RetriableException`:
     transient. Usually a rerun resolves it.
   - `AnalysisException`, `ValueError`, business logic errors: real
     bug. Don't blindly rerun.
3. **When did it start failing?** Has the schedule been failing for
   N runs, or is this the first?

## Step 2 — Decide (this is the actual judgment call)

| Symptom | Action |
|---|---|
| Transient (network, host unreachable) — first failure | Rerun |
| Transient — already retried 2+ times | Escalate to senior |
| OOM that changed scale recently | Rerun + open follow-up to bump cluster |
| AnalysisException / column not found | DO NOT RERUN — fix-then-rerun |
| Bronze ingest failed but data exists | Investigate first; bronze failure usually means upstream changed |
| Multiple jobs failed simultaneously | Likely a platform issue — check Databricks status page, escalate |

## Step 3 — Execute

For a rerun:
```bash
databricks bundle run mro_lab_daily -t prod --task-key <failing_task>
```

For fix-then-rerun:
1. Open the relevant notebook.
2. Make the smallest possible fix (don't refactor while sleep-deprived).
3. Commit, push, deploy: `git push && databricks bundle deploy -t prod`.
4. Rerun.

For escalation:
- Page your senior backup via PagerDuty.
- Give them the run ID, what you've checked, and your hypothesis.

## Step 4 — Document

Before you go back to bed, fill out a handoff at
`runbooks/incident_<YYYY-MM-DD>.handoff.md`:

```
## Incident <YYYY-MM-DD>

**Page time:** ...
**Run ID:** ...
**Failed task:** ...
**Symptom:** (1-2 sentences)
**Triage decision:** (rerun / fix-then-rerun / escalate)
**Action taken:** ...
**Outcome:** ...
**Follow-up tickets:** T-XXX (if any)
```

This makes the morning standup quick: you walk through the handoff
and the team asks questions. No information is lost.

## Step 5 — Sleep

Yes, really. The pipeline is fixed. The standup is at 9. Go.
