# T-009 — PR review: another engineer's notebook

| | |
|---|---|
| **Reporter** | Priya (assigning reviews to grow your eye) |
| **Priority** | P3 |
| **Labels** | `code-review`, `mentoring` |
| **Story points** | 1 |

## Background

Another new grad on the team, Sam, just opened a PR adding a new
silver table for `silver.work_order`. Priya assigned you as reviewer
because she wants to grow your code-review reflexes.

Sam's notebook is at `solutions/T-009-sam-pr.py`. **There are at least
5 issues.** Some are bugs that will break production; some are style
issues; some are subtle anti-patterns that work but won't scale.

## What we want

1. Read the notebook line by line.
2. For each issue: leave a "review comment" in
   `solutions/T-009-your-review.md` formatted like this:

   ```
   ### Cell N — line ~M
   **Severity:** blocking / nit / suggestion
   **Issue:** <one sentence>
   **Suggested fix:** <one sentence>
   ```

3. Aim for **5–8 comments**. Fewer means you missed things; more
   probably means you're nitpicking.
4. Frame your tone as how you'd want to receive feedback: kind,
   specific, with the *why* behind each comment.

## Acceptance criteria

- [ ] At least 5 review comments in `T-009-your-review.md`.
- [ ] Each has severity, issue, fix.
- [ ] You used "Suggestion" (not "Request changes") for nits.

## Anti-pattern checklist (don't peek before reading the PR)

If you're stuck after reading, here's a checklist of things to look
for. Try without it first.

<details>
<summary>Click to expand</summary>

- Hardcoded paths or table names (won't deploy to other environments)
- `display(df)` left in production code
- No idempotency check (running twice doubles row count)
- Missing or wrong dedup logic
- Type inference instead of explicit schema
- Silent row drops (no count logged)
- `print` instead of `logging` (acceptable for notebooks but worth
  flagging if you want consistency)
- Missing comment explaining a non-obvious choice
- Code duplication that suggests a function should exist

</details>

## Estimated time

45 minutes.
