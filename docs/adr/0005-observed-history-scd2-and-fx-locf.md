# 0005. Observed-History SCD Type 2 & Staleness-Bounded FX LOCF

Date: 2026-12-04
Status: Accepted

## Context

Corporate metadata (`company_name_vi`, `company_name_en`, `icb_industry_code`, `icb_industry_name`) comes from point-in-time profile endpoints rather than effective-dated historical registries. Joining equity bars with un-anchored SCD2 validity timestamps (`dbt_valid_from`) leaves historical facts (`2023-12-01` onward) orphaned prior to the pipeline's first execution date. Simultaneously, daily runs execute at `18:00 ICT` (`11:00 UTC`), while Yahoo Finance's `Europe/London` FX bars (`USD/VND`, `EUR/VND`, `USD/JPY`) remain intraday/unclosed until London midnight, and FX markets close on weekends.

## Decision

1. **Observed-History Backdated SCD Type 2 (`snp_company_profiles` -> `int_company_versions` -> `dim_companies`):**
   - `snp_company_profiles` tracks metadata changes using dbt YAML snapshot (`strategy: check`, `unique_key: symbol`) after passing Gate 1.
   - `int_company_versions` assigns version 1 of each ticker `observed_from_date = DATE '1900-01-01'` (`is_backdated = TRUE`) and constructs half-open non-overlapping intervals `[observed_from_date, observed_to_date]` using `lead(observed_from_date) - 1 day`, collapsing any same-day intermediate updates so `trading_date BETWEEN observed_from_date AND observed_to_date` always resolves **1:1 without fan-out**.
2. **Closed FX Bar Filtering & Staleness-Bounded LOCF (`stg_fx_rates` -> `int_fx_rates_daily_filled`):**
   - `stg_fx_rates` accepts only bars with `rate_date < (_extracted_at AT TIME ZONE 'Europe/London')::date`, excluding intraday unclosed quotes.
   - `int_fx_rates_daily_filled` joins onto the calendar spine, applies forward-fill (`LOCF`) independently per pair up to `max_fx_staleness_days` (`5` calendar days), explicitly forbids backward-fill prior to the earliest observed bar, and triangulates `jpy_vnd_rate = round(usd_vnd_rate / usd_jpy_rate, 6)` in `NUMERIC(18,6)`.

## Considered Options

- **Type 1 Overwrite Dimension (`dim_companies`):** Rejected because sector/name updates would silently rewrite historical lineage without audit history.
- **Unbounded FX Forward-Fill:** Rejected because a multi-week silent upstream FX outage would feed stale conversion rates into USD reporting indefinitely (`assert_fx_bounds_and_staleness` enforces the 5-day ceiling).

## Consequences

- SCD2 point-in-time joins yield zero fan-out and 100% foreign-key referential integrity from day one of historical backfills (`2023-12-01`).
- Daily runs at `18:00 ICT` cleanly populate `usd_vnd_rate` using the prior closed London FX bar (`is_forward_filled = TRUE`, `fx_staleness_days = 1`), updated to finalized spot values on the next day's overlapping window.
