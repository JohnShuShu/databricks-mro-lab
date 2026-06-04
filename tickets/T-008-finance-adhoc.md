# T-008 — Finance wants Q3 parts spend by vendor by EOD

| | |
|---|---|
| **Reporter** | David Park (Finance, via Slack DM) |
| **Priority** | P2 — but Finance escalates fast if late |
| **Labels** | `ad-hoc`, `sql`, `stakeholder` |
| **Story points** | 1 |

## Background

David from Finance pinged you in Slack at 9:14 AM:

> Quick favor — can you pull Q3 parts spend, broken down by vendor,
> top 10? Need it for the close meeting at 2 PM. Thanks!

This is a standard ad-hoc request. New grads sometimes treat these as
"build a permanent gold view." **Don't.** Most ad-hoc requests are one-
offs. Treat them like one-offs unless they keep coming back.

## What we want

1. Write the SQL.
2. Run it in **Databricks SQL** (not a notebook — that's where Finance
   would also run it if we taught them).
3. Save the query in **Saved Queries** with a descriptive name and
   share it with David.
4. **Don't** create a permanent view. Don't "refactor" gold.
5. **Decide**: should this become a permanent view? Write your reasoning
   (1-2 sentences) at the bottom of `solutions/T-008-decision.md`.

## Acceptance criteria

- [ ] David has the answer by 2 PM.
- [ ] You shared a Databricks SQL saved query with him.
- [ ] You wrote a 1-2 sentence decision: permanent view or one-off?

## Hint

`SUM(parts_cost_total)` from `fact_shop_visit` joined to a date filter
on `induction_date` between Q3 start and end. Group by vendor.

But wait — `fact_shop_visit` has `parts_cost_total` aggregated per
visit, not per vendor. To get vendor-level spend you need to go back
to `silver.part_movement`. Consider whether that's the right source.

## Estimated time

30 minutes — including the decision-write-up.
