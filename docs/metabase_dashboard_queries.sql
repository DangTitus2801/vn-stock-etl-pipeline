-- Metabase BI Queries (execute using read-only role `bi_reader` against `gold_marts`)

-- 1. Latest VN30 Equity Screener & Excess Return vs VNINDEX
WITH latest_session AS (
    SELECT max(trading_date) AS max_date
    FROM gold_marts.fct_daily_stock_metrics
)
SELECT
    f.symbol,
    c.company_name_en,
    c.icb_industry_name,
    f.trading_date,
    f.close_adj_vnd,
    f.close_adj_usd,
    f.daily_return_pct,
    f.benchmark_return_pct,
    f.excess_return_vs_vnindex_pct,
    f.sma_20_vnd,
    f.sma_50_vnd,
    f.sma_200_vnd,
    f.volatility_20d_pct,
    f.turnover_proxy_usd,
    f.fx_is_forward_filled
FROM gold_marts.fct_daily_stock_metrics AS f
INNER JOIN latest_session AS ls
    ON f.trading_date = ls.max_date
INNER JOIN gold_marts.dim_companies AS c
    ON f.company_sk = c.company_sk
WHERE f.is_vn30_member_on_date
ORDER BY f.excess_return_vs_vnindex_pct DESC NULLS LAST, f.symbol;

-- 2. Sector Performance Summary (Trailing 20 Trading Sessions)
WITH recent_dates AS (
    SELECT DISTINCT trading_date
    FROM gold_marts.fct_daily_stock_metrics
    ORDER BY trading_date DESC
    LIMIT 20
)
SELECT
    c.icb_industry_name,
    count(DISTINCT f.symbol) AS active_constituents,
    round(avg(f.daily_return_pct), 4) AS avg_daily_return_pct,
    round(avg(f.excess_return_vs_vnindex_pct), 4) AS avg_excess_return_vs_vnindex_pct,
    round(sum(f.turnover_proxy_usd), 2) AS total_turnover_proxy_usd
FROM gold_marts.fct_daily_stock_metrics AS f
INNER JOIN recent_dates AS rd
    ON f.trading_date = rd.trading_date
INNER JOIN gold_marts.dim_companies AS c
    ON f.company_sk = c.company_sk
WHERE f.is_vn30_member_on_date
GROUP BY c.icb_industry_name
ORDER BY avg_excess_return_vs_vnindex_pct DESC NULLS LAST;

-- 3. Cumulative Indexed Performance: Ticker vs VNINDEX (Rebased = 100 at 2023-12-01)
WITH equity_base AS (
    SELECT
        symbol,
        first_value(close_adj_vnd) OVER (PARTITION BY symbol ORDER BY trading_date) AS base_vnd
    FROM gold_marts.fct_daily_stock_metrics
    WHERE symbol IN ('FPT', 'VCB', 'HPG', 'MWG')
),
index_base AS (
    SELECT
        trading_date,
        close_points,
        first_value(close_points) OVER (ORDER BY trading_date) AS base_points
    FROM gold_marts.fct_daily_index_benchmarks
    WHERE index_code = 'VNINDEX'
)
SELECT DISTINCT ON (f.symbol, f.trading_date)
    f.trading_date,
    f.symbol,
    round((f.close_adj_vnd / eb.base_vnd) * 100, 2) AS equity_rebased_100,
    round((ib.close_points / ib.base_points) * 100, 2) AS vnindex_rebased_100
FROM gold_marts.fct_daily_stock_metrics AS f
INNER JOIN equity_base AS eb
    ON f.symbol = eb.symbol
INNER JOIN index_base AS ib
    ON f.trading_date = ib.trading_date
WHERE f.symbol IN ('FPT', 'VCB', 'HPG', 'MWG')
ORDER BY f.symbol, f.trading_date;

-- 4. FX Trend & Forward-Fill Observability (USD/VND, EUR/VND, JPY/VND)
WITH latest_fx AS (
    SELECT max(rate_date) AS max_date
    FROM gold_marts.fct_fx_rates_daily
)
SELECT
    fx.rate_date,
    d.is_trading_day,
    fx.usd_vnd_rate,
    fx.eur_vnd_rate,
    fx.jpy_vnd_rate,
    fx.is_forward_filled,
    fx.fx_source_date,
    fx.fx_staleness_days
FROM gold_marts.fct_fx_rates_daily AS fx
INNER JOIN latest_fx AS lf
    ON fx.rate_date >= lf.max_date - INTERVAL '180 days'
INNER JOIN gold_marts.dim_dates AS d
    ON fx.date_key = d.date_key
ORDER BY fx.rate_date DESC;

-- 5. Sector Breadth & Halted Constituent Monitor (fct_sector_daily_summary)
SELECT
    s.trading_date,
    s.icb_industry_name,
    s.listed_tickers,
    s.active_tickers,
    s.halted_tickers,
    s.avg_daily_return_pct,
    s.avg_excess_return_vs_vnindex_pct,
    s.total_turnover_proxy_usd
FROM gold_marts.fct_sector_daily_summary AS s
ORDER BY s.trading_date DESC, s.total_turnover_proxy_usd DESC NULLS LAST
LIMIT 150;
