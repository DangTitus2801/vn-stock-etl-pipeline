# External Market Data Source Contracts

**Verified on:** `2026-12-03` (`2026-12-03T04:43:42Z` / `2026-12-03T11:43:42+07:00`)  
**Probe window:** `2022-09-07` (`warmup_start_date = 2023-12-01 - 450 days`) through `2026-12-03` (`FX` buffered from `2022-08-25`)  
**Probe tool:** `scripts/probe_sources.py` (Python 3.12 stdlib, `0.25s` pacing, `20/20` HTTP `200`, `0` HTTP `429`)

> [!NOTE]
> **Terms of Service & Unofficial API Disclaimer:** All upstream endpoints documented here are public, keyless web endpoints used strictly for personal educational portfolio demonstration, with polite request pacing (`>= 0.25s` between calls), generic `User-Agent`, `Retry-After` compliance, and no bulk data committed to version control. Upstream endpoints may alter schemas or enforce rate limits without prior notice.

---

## 1. DNSE Entrade Chart API (VN30 Equities & VNINDEX)

| Property | Equity Contract | Index Contract (`VNINDEX`) |
|---|---|---|
| **Endpoint** | `GET https://services.entrade.com.vn/chart-api/v2/ohlcs/stock?from={epoch}&to={epoch}&symbol={SYMBOL}&resolution=1D` | `GET https://services.entrade.com.vn/chart-api/v2/ohlcs/index?from={epoch}&to={epoch}&symbol=VNINDEX&resolution=1D` |
| **JSON keys** | `["c", "h", "l", "nextTime", "o", "t", "v"]` | `["c", "h", "l", "nextTime", "o", "t", "v"]` |
| **Price unit** | **Thousands of VND** (must multiply by `1000` using `Decimal` to obtain full VND; e.g., `45.1` → `45100.00 VND`) | **Index points** (no `×1000` scaling; e.g., `911.9` – `1927.94`) |
| **Price adjustment** | **Fully adjusted** (retroactively adjusted for stock splits, bonus shares, and cash dividends; matches Yahoo `.VN` `adjclose`) | Unadjusted price-return index |
| **Volume behavior on splits** | **Unadjusted raw traded shares** (empirically verified against Yahoo splits — see below) | Raw index volume |
| **Timestamp timezone** | `Asia/Ho_Chi_Minh` (`ICT`, `UTC+7`): `t` occurs at `09:00:00 ICT` (`1053/1058` bars) or `07:00:00 ICT` (`5/1058` bars) | `Asia/Ho_Chi_Minh`: `09:15:00 ICT` (`657`), `09:00:00 ICT` (`397`), `07:00:00 ICT` (`1`) |
| **4.2-year single-query pagination** | Returned `1058` bars (`2022-09-07` → `2026-12-02`) with **`"nextTime": 0`** (no pagination triggered) | Returned `1055` bars (`2022-09-07` → `2026-12-02`) with **`"nextTime": 0`** |

### Split & Dividend Empirical Verification (DNSE vs. Yahoo Finance `.VN`)

Comparing DNSE against Yahoo Finance `.VN` (`events=div,split`) across 1,057 common trading days (`2022-09-07` → `2026-12-02`) proves two critical behaviors:

1. **DNSE prices are dividend-and-split adjusted:** On `2022-09-07`, `FPT` DNSE `close = 45,790 VND` matches Yahoo `adjclose = 45,650.30 VND` (vs. split-only Yahoo `close = 50,210.33 VND`). Because cash dividends shift historical prices retroactively, a price-revision detector (`> 0.2%` and `> 20 VND`) is required during daily incremental loads.
2. **DNSE volume is NOT split-adjusted:** Across every corporate action, the ratio `dnse_volume / yahoo_volume` equals `1 / cumulative_future_split_factor`, confirming Yahoo multiplies pre-split volume by split ratios while DNSE keeps raw traded shares:
   - **`FPT`** (splits `23:20` on `2023-07-05`, `23:20` on `2024-06-12`, `23:20` on `2025-07-21`, `11:10` on `2026-09-21`): `dnse_volume / yahoo_volume` steps from `0.5977` (`1 / 1.6730`) → `0.6874` → `0.7905` → `0.9091` (`1 / 1.10`) → `1.0000` after `2026-09-21`.
   - **`VCB`** (splits `1181:1000` on `2023-07-25`, `1495:1000` on `2025-03-12`): ratio steps from `0.8467` → `1.0000` (reset on `2023-07-25`) → `0.6689` (`1 / 1.495`) → `1.0000` after `2025-03-12`.
   - **`HPG`** (splits `11:10` on `2024-05-23`, `12:10` on `2025-06-26`, `110:100` on `2026-05-25`): ratio steps from `0.6887` (`1 / 1.452`) → `0.7576` → `0.9091` → `1.0000` after `2026-05-25`.
   - **Modeling consequence:** `close_adj_vnd * volume` mixes adjusted price with unadjusted share count and therefore MUST be named `turnover_proxy_vnd` / `turnover_proxy_usd`.

---

## 2. Yahoo Finance v8 Chart API (Daily FX Rates)

- **Endpoint:** `GET https://query1.finance.yahoo.com/v8/finance/chart/{pair}?period1={epoch}&period2={epoch}&interval=1d`
- **Pairs queried:** `USDVND=X` (`USD/VND`), `EURVND=X` (`EUR/VND`), `JPY=X` (`USD/JPY`).
  - *Note:* `JPYVND=X` returns only 1 bar (no multi-year history) and is **excluded**. `JPY/VND` is derived in Silver as `(USD/VND) / (USD/JPY)` with `is_derived = TRUE`.
- **Verbatim metadata (`chart.result[0].meta`):**
  - `meta.timezone`: `"GMT"`
  - `meta.exchangeTimezoneName`: `"Europe/London"`
  - `meta.currency`: `"VND"` (`USDVND=X`, `EURVND=X`) / `"JPY"` (`JPY=X`)
- **Timestamp & Weekday Distribution (`2022-08-25` → `2026-12-03`):**
  - Total timestamps returned per pair: `1116` (`1111` valid non-null closes + `5` null-close timestamps that must be filtered out).
  - UTC hour distribution: `23:00 UTC` (`652` BST bars) and `00:00 UTC` (`464` GMT bars). Always convert timestamps using `ZoneInfo("Europe/London")` to avoid summer BST off-by-one-day shifts.
  - London weekday counts: `Mon=223, Tue=223, Wed=223, Thu=224, Fri=223` — **zero Saturday/Sunday FX bars** (`0` Sun, `0` Sat).
- **Observed Range (`2022-08-25` → `2026-12-03`):**
  - `USDVND=X`: `23,412.0` – `26,425.0`
  - `EURVND=X`: `22,329.0` – `31,001.0`
  - `JPY=X` (`USD/JPY`): `128.026` – `163.864`
  - Derived `JPY/VND`: `157.2642` – `183.6438`

### Closed-Bar Rule & Empirical `max_fx_staleness_days` Verification

At the scheduled `18:00 ICT` (`11:00 UTC` / `11:00 GMT` or `12:00 BST`) run on date $T$, the `Europe/London` FX bar for calendar date $T$ is still intraday (unclosed). Silver (`stg_fx_rates`) keeps only closed bars where:

```sql
rate_date < (_extracted_at AT TIME ZONE 'Europe/London')::date
```

Empirical staleness measured across all `1,055` `VNINDEX` trading days (`2022-09-07` → `2026-12-02`, and Gold window `>= 2023-12-01`) for `USDVND=X`, `EURVND=X`, `JPY=X`, and derived `JPY/VND`:
- **Settled `T+1` view (`rate_date <= trading_date`):** max `staleness_days = 4` (observed on `2025-04-21`, using `2025-04-17` over Good Friday + Easter weekend + Easter Monday).
- **Same-day `18:00 ICT` cutoff view (`rate_date < trading_date`):** max `staleness_days = 5` (observed on `2025-04-22`, using `2025-04-17`), with **0 null days** in the Gold window (`2023-12-01` → `2026-12-02`).
- **Decision:** Lock `max_fx_staleness_days = 5` (exact tight bound observed across 4.2 years; configurable via `PipelineSettings` if a future 6-day global holiday streak occurs).

---

## 3. Simplize Company Summary API (VN30 Reference Attributes)

- **Endpoint:** `GET https://api2.simplize.vn/api/company/summary/{ticker}`
- **Scope:** Snapshot of current corporate profile only (no historical point-in-time archive).
- **Schema stability check across 10 diverse VN30 tickers (`FPT`, `VCB`, `HPG`, `VNM`, `TCB`, `VIC`, `MWG`, `MBB`, `SSI`, `VHM`):**
  - Top-level `data` keys are **not identical** across banks vs. non-financial corporates (`key_diff_across_tickers`: `["dividendYieldCurrent", "evEbitdaRatio", "noOfRecommendations"]`).
  - Therefore, extractors **must explicitly project only the fixed contract fields** rather than forwarding raw dynamic JSON dictionaries into `dlt` (`schema_contract="freeze"`).
  - All `8` contract fields were present and non-null/non-empty across `10/10` probed tickers (`0` nulls):
    - `ticker` (`str`), `nameVi` (`str`), `nameEn` (`str`), `stockExchange` (`str`, e.g., `"HOSE"`), `bcIndustryGroupCode` (`str`), `bcEconomicSectorName` (`str`), `industryActivity` (`str`), `bcIndustryGroupType` (`str`).
    - Mapped into `CompanyProfile` (`symbol`, `name_vi`, `name_en`, `exchange_code`, `icb_industry_code` ← `bcIndustryGroupCode`, `icb_industry_name` ← `industryActivity`).

---

## 4. Rate Limits & Latency Telemetry

Across `20` sequential requests at `0.25s` inter-request delay (`4` DNSE, `3` Yahoo `.VN`, `3` Yahoo FX, `10` Simplize):
- **Success rate:** `20 / 20` HTTP `200` (`0` HTTP `429`, `0` retries needed).
- **Latency:** min `113.8 ms`, max `1,605.4 ms`, mean `324.9 ms`.
- **Policy:** Keep `0.25s` pacing (with exponential backoff + `Retry-After` handling via `tenacity`) during 12-month backfill chunks and daily 36-ticker runs.

---

## 5. Manually Maintained Reference Data

These seeds were compiled from press coverage of HOSE and government announcements (checked `2026-12-22`), not from an official machine-readable feed.

### VN30 membership (`vn30_membership.csv`)

| Effective date | Joined | Left | Report |
|---|---|---|---|
| `2023-08-07` | SHB, SSB | NVL, PDR | [bnews.vn](https://bnews.vn/hai-co-phieu-ngan-hang-shb-ssb-vao-ro-vn30-thay-the-nvl-va-pdr/299765.html) |
| `2024-02-05` | none | none | [vdsc.com.vn](https://data.vdsc.com.vn/2024/01/dao-danh-muc-vn30-ky-thang-12024-khong-co-thay-doi-trong-ro-chi-so-chinh-3358-1145998.htm) |
| `2024-08-05` | none | none | [24hmoney.vn](https://24hmoney.vn/news/dao-danh-muc-vn30-ky-thang-7-2024-khong-co-thay-doi-trong-ro-chi-so-chinh-nvl-vao-danh-sach-du-phong-c1a2333279.html) |
| `2025-02-03` | LPB | POW | [vietstock.vn](https://vietstock.vn/2025/01/dao-danh-muc-vn30-ky-thang-12025-lpb-the-cho-pow-3358-1263849.htm) |
| `2025-08-04` | DGC | BVH | [cafef.vn](https://cafef.vn/dgc-chinh-thuc-thay-the-bvh-trong-ro-vn30-giua-luc-chi-so-lap-dinh-moi-188250716180755191.chn) |
| `2026-02-02` | VPL | BCM | [vietstock.vn](https://vietstock.vn/2026/01/dao-danh-muc-vn30-ky-thang-12026-vpl-gia-nhap-bcm-bi-loai-ra-3358-1393781.htm) |
| `2026-05-13` (ad hoc) | BSR | DGC | [stockbiz.vn](https://stockbiz.vn/tin-tuc/hose-gach-ten-dgc-khoi-ro-vn30-bsr-chinh-thuc-thay-the-tu-135/39832401) |
| `2026-08-03` | MCH, TCX | PLX, TPB | [tapchikinhtetaichinh.vn](https://tapchikinhtetaichinh.vn/hose-cong-bo-danh-muc-vn30-ky-thang-7-2026-bo-sung-mch-va-tcx-161885.html) |

### Market holidays (`vn_market_holidays.csv`)

- `2026-01-02` and `2026-08-31` have no `VNINDEX` or equity bars upstream. `2026-11-24` is the first year of the Vietnam Culture Day holiday ([thitruongtaichinhtiente.vn](https://thitruongtaichinhtiente.vn/lich-nghi-giao-dich-chung-khoan-ngay-van-hoa-viet-nam-24-11-87209.html)).
- The `2027` rows follow the announced public holidays ([vtcnews.vn](https://vtcnews.vn/chi-tiet-cac-ngay-nghi-le-nam-2027-ar1053141.html)), including the new `27/7` holiday ([moj.gov.vn](https://moj.gov.vn/portal/tin-tuc/chi-tiet/bo-sung-2-ngay-nghi-uoc-huong-nguyen-luong-toy2w9952f.html)). Check them against the HOSE trading calendar once it is published.
- `warn_holiday_seed_mismatch` lists weekdays without a session that the seed does not explain, and seeded holidays that traded.

### `VNINDEX` gaps

The index endpoint has no bar for `2023-04-07` and `2024-08-12`, although the equity endpoint does. Those dates stay trading sessions, and their benchmark return is `NULL` instead of an invented value.
