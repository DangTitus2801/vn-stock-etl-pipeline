# 0001. Public Market Sources, Adjusted Pricing, and Derived Metrics

Date: 2026-12-03
Status: Accepted

## Context

`vnstock` returned HTTP 404 on PyPI (and its v6 index discontinued keyless VCI/TCBS access), while free FX APIs such as `open.er-api.com` and Vietcombank XML lack multi-year historical series. We need keyless, reproducible HTTP data sources covering ~4.2 years (`2022-09-07` warmup through `2026-12-03`) for VN30 equities, `VNINDEX`, company profiles, and daily `USD/VND`, `EUR/VND`, `JPY/VND` exchange rates, using exact financial arithmetic.

## Decision

We ingest equity and index daily bars from **DNSE Entrade Chart API** (`ohlcs/stock` scaled `×1000` via `Decimal` to VND; `ohlcs/index` in points), FX rates from **Yahoo Finance v8** (`USDVND=X`, `EURVND=X`, `JPY=X`, parsed in `Europe/London` timezone), and current company metadata from **Simplize** (strictly projecting an allowlisted schema). All monetary quantities use `Decimal` in Python and `NUMERIC` in PostgreSQL.

## Considered Options

- **Unadjusted prices + manual corporate action adjustment:** Rejected because no keyless public API exposes historical unadjusted VN30 prices plus complete 3-year split/dividend event factors.
- **Direct Yahoo `JPYVND=X` feed:** Rejected because probing confirmed `JPYVND=X` returns only a single current bar. Instead, `JPY/VND` is derived in Silver as `(USD/VND) / (USD/JPY)` with `is_derived = TRUE` (measured cross-rate variance ~`0.3%` vs. direct spot).
- **Silent synthetic fallback on live API failure:** Rejected to prevent fabricated bars from entering `bronze_raw`; `DATA_SOURCE_MODE=live` fails fast after bounded retries, while `fixture` mode is strictly opt-in for CI/tests.

## Consequences

- **Price revisions on historical bars:** Because DNSE retroactively adjusts historical OHLCV after cash dividends and splits, daily runs include a `PriceRevisionDetector` (`> 0.2%` and `> 20 VND` threshold) that triggers a full warmup-to-date reload and Gold recompute for affected tickers (dividends `< 0.2%` are not auto-detected and require a scheduled/manual `backfill`).
- **`turnover_proxy_*` naming:** Live split-event probes (`FPT`, `VCB`, `HPG`) proved DNSE adjusts historical prices while keeping **unadjusted raw traded share volume** (`dnse_volume / yahoo_volume == 1 / split_factor`). Multiplying `close_adj_vnd * volume` therefore understates historical turnover prior to splits and is explicitly named `turnover_proxy_vnd` / `turnover_proxy_usd`.
- **`excess_return_vs_vnindex_pct` naming:** Comparing dividend-adjusted equity prices against the price-only `VNINDEX` measures raw return spread, not risk-adjusted or total-return benchmark attribution.
- **Same-day FX T-1 lag:** At the `18:00 ICT` daily run (`11:00 GMT` / `12:00 BST`), same-day Yahoo FX bars are unclosed and filtered out in `stg_fx_rates`; `close_adj_usd` temporarily carries `T-1` FX (`is_fx_forward_filled = TRUE`, `max_fx_staleness_days = 5` verified empirically across 2022–2026) until overwritten by `T+1`'s 14-day recompute window.
