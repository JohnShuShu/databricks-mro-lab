# T-008 SOLUTION — Finance Q3 spend ad-hoc

Reference for [T-008](../tickets/T-008-finance-adhoc.md). Don't read
until you've tried.

## The query

```sql
SELECT
    pm.vendor_code,
    SUM(pm.total_cost) AS q3_spend_usd,
    COUNT(*)           AS movement_count
FROM mro_lab.silver.part_movement AS pm
JOIN mro_lab.silver.shop_visit AS sv
    USING (visit_id)
WHERE sv.induction_date BETWEEN DATE '2026-07-01' AND DATE '2026-09-30'
GROUP BY pm.vendor_code
ORDER BY q3_spend_usd DESC
LIMIT 10;
```

Notes on the query:

- We **could not** use `gold.fact_shop_visit.parts_cost_total` because
  it's already aggregated per visit, losing vendor-level detail.
  Source-of-truth for vendor breakdown is silver `part_movement`.
- Joining to `shop_visit` lets us filter by `induction_date` (Q3),
  which is the business window finance cares about. We could also
  filter on `pm.event_ts` for "movements that occurred in Q3," but
  finance's question is "spend on engines inducted in Q3," so visit-
  date is right.
- If T-002's silver-for-part_movement isn't built yet, swap to bronze.
  The join is the same.

## How to deliver

1. Open Databricks SQL → New Query.
2. Paste the query, run it.
3. Click **Save** → name it `T-008 — Q3 vendor spend (Finance ad-hoc)`.
4. Click the **Share** button → search for David Park → Can Run.
5. Reply to David's Slack with: "Saved query in Databricks SQL —
   you've got Run access. Top 10 by Q3 spend below. Holler if you
   need a different cut."
6. Paste the top 10 result rows in the Slack thread for archival.

## The decision: permanent view or one-off?

**One-off.** Reasoning:

1. Finance closes monthly, but their parts-spend question is keyed to
   *Q3* specifically — a one-time slice for this close. Next month
   they'll want October-only.
2. We already have `vw_tat_by_customer_month` and could imagine adding
   `vw_parts_by_vendor_month` if it became recurring. But "vendor by
   month" is not a Mike-dashboard metric, and adding gold views every
   time someone asks for a number is how gold becomes unmaintainable.
3. The marginal cost of David re-running the saved query against a
   different date range is ~30 seconds. The marginal cost of a
   permanent view is forever maintenance.

**Trigger for promoting to permanent**: if David comes back asking
the same shape of question 3+ times in a quarter, and the parameter
is consistent (always month-bounded vendor spend, no other variation),
that's our signal to build `vw_parts_by_vendor_month` as a permanent
gold view. Until then, saved queries are the right tool.

## Reflection notes (for the learner)

The thing to internalize: ad-hoc requests are NOT pipeline tickets.
They're a different mode of work — fast, ephemeral, optimized for the
asker's deadline, not for long-term reuse. Mixing the two ("let me
just add this as a gold view real quick") is how engineering teams
end up with sprawling, undocumented gold layers nobody owns.

The senior version of this skill: knowing when to **promote** an
ad-hoc to a permanent view, and when to **gently push back** on the
asker if they ask too often without owning the eventual permanent
form.
