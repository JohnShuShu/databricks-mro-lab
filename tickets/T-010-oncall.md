# T-010 — On-call: 2 AM page, pipeline failed

| | |
|---|---|
| **Reporter** | PagerDuty (auto) — you're on-call |
| **Priority** | P0 |
| **Labels** | `incident`, `on-call`, `runbook` |
| **Story points** | 2 |

## Background

It's 2:14 AM. Your phone is buzzing. You're on-call this rotation
(yes, new grads carry the pager — week 4 onward, with a senior backup
for the first month).

PagerDuty alert:

> [PROD] mro_lab_daily failed at task=silver. Run ID 47291.

You stumble out of bed, open laptop, and follow the runbook.

## Your task

Walk through `runbooks/on-call.md` step by step on this incident.
The fake incident artifacts are in:

- `runbooks/incident_2026-06-15.log` — last 100 lines of the failing
  task
- `runbooks/incident_2026-06-15.config` — the relevant config

Use the runbook to:

1. Triage: is this a transient failure or a real bug?
2. Diagnose: what's the proximate cause?
3. Decide: rerun, fix-then-rerun, or escalate?
4. Execute and document.

## Acceptance criteria

- [ ] You filled out `runbooks/incident_2026-06-15.handoff.md`
      (template provided) with: triage decision, diagnosis, action
      taken, follow-up tickets opened.
- [ ] If you decided "rerun": you would (in real life) run
      `databricks bundle run mro_lab_daily -t prod`. For the lab,
      just describe what you'd do and why.
- [ ] You opened a follow-up ticket (a markdown stub at
      `tickets/T-010-followup.md`) with whatever long-term fix is
      needed beyond just resolving this incident.

## Out of scope

- Real PagerDuty integration. The page is fictional; the runbook
  practice is real.

## Estimated time

45 minutes.
