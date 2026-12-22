# 0007. Point-in-Time VN30 Universe

Date: 2026-12-22
Status: Accepted

## Context

The pipeline used to track one fixed list of 30 tickers and mark all of them as VN30 members since 2022. HOSE has changed the basket five times since `2023-12-01`, so `is_vn30_member_on_date` was wrong for former and recent members, tickers that joined later were missing, and sector averages carried survivorship bias.

## Decision

1. **Tracked universe:** `vn30_constituents` and `DEFAULT_VN30_SYMBOLS` list every ticker that has been a member since `2023-12-01` (36 tickers). Each one is loaded for its whole listed history so rolling indicators are ready on the day it joins.
2. **Membership intervals:** `vn30_membership` holds inclusive validity intervals. `assert_vn30_has_30_members` checks that the basket has exactly 30 members after every change.
3. **Consumers:** `fct_daily_stock_metrics` keeps all tracked tickers and flags membership per day. `fct_sector_daily_summary` and the Metabase screener and sector cards only count the members of each date.
4. **Sectors:** `dim_companies.icb_industry_name` uses the curated sector from the seed. The live profile field is free text and split 30 tickers into 13 groups. The original value stays available in Silver and in the snapshot.

## Considered Options

- **Replace the list with today's 30 members:** Rejected because it keeps the survivorship bias and drops the history of former members.
- **Load the basket from an API:** Rejected because no keyless source with effective dates was found. The seed is updated by hand, and its sources are listed in `docs/source_contracts.md`.

## Consequences

- A basket change needs a seed update (see the runbook). A missed update leaves the old membership in place, because the 30-member test cannot detect it.
- `min_equity_coverage` is `32` of 36 tickers.
- Intervals start on `2023-08-07`. A `HISTORY_START_DATE` before that date needs earlier membership rows.
