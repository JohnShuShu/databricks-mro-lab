# Schema-drift policy

How this team handles upstream column changes. Reference for T-006.

## Categories of drift

| Drift type | What we do |
|---|---|
| **New column added** (extra in source, not in our schema) | Permissive ingest of declared columns; new column quarantined to `<table>_extras`; alert sent. Pipeline continues. |
| **Declared column removed** (missing in source) | **Hard fail.** Pipeline stops. Page on-call; this is a breaking change. |
| **Column type changed** (string → int, etc.) | Hard fail at the schema-cast layer. Same as missing — page on-call. |
| **Column renamed** | Looks like "old removed + new added." Hard fail on the missing side. Caller's responsibility to update the schema deliberately. |

## Why permissive on additions, strict on removals/changes

Adding a column is **non-breaking** for us (we ignore it). Removing or
retyping a column **is breaking** for downstream gold queries. The
sooner we surface the latter, the better.

## How a new column gets adopted

1. Land in `<table>_extras` (automatic via T-006 ingest pattern).
2. PM or analyst reviews the values, decides if we want it.
3. If yes: add the column to the canonical schema in a follow-up PR.
   The MERGE INTO into silver will absorb it once the schema declares it.
4. If no: leave it in extras indefinitely. Costs nothing.

## When MOA notifies us in advance (the rare case)

If MOA tells us a column is coming, we update the schema in a PR
*before* the column lands. The bronze ingest is then strict-clean from
day one, no extras detour.

## Alerts

A row landing in `<table>_extras` should fire a Slack message to
`#data-eng-drift`. (Not implemented in the lab — just a print.)
