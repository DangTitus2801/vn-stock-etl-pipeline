-- End-to-end column & batch lineage trace from gold_marts back to bronze_raw and price_revision_log
SELECT
    g.symbol,
    g.trading_date,
    g.close_adj_vnd AS gold_close_vnd,
    dc.company_sk,
    dc.icb_industry_name,
    dc.observed_from_date,
    dc.is_backdated,
    s._source AS bronze_source,
    s._run_id AS load_run_id,
    s._run_type AS load_run_type,
    s._extracted_at AS extracted_at_utc,
    b.close_vnd AS bronze_close_vnd,
    (prl.run_id IS NOT NULL) AS has_revision_event,
    prl.rel_diff AS latest_revision_rel_diff
FROM gold_marts.fct_daily_stock_metrics AS g
INNER JOIN gold_marts.dim_companies AS dc
    ON g.company_sk = dc.company_sk
INNER JOIN silver_stg.stg_equity_ohlcv AS s
    ON g.symbol = s.symbol
    AND g.trading_date = s.trading_date
INNER JOIN bronze_raw.raw_equity_ohlcv AS b
    ON s.symbol = b.symbol
    AND s.trading_date = b.trading_date
LEFT JOIN LATERAL (
    SELECT
        r.run_id,
        r.rel_diff
    FROM bronze_raw.price_revision_log AS r
    WHERE r.symbol = g.symbol
      AND r.trading_date = g.trading_date
    ORDER BY r.detected_at DESC
    LIMIT 1
) AS prl ON TRUE
ORDER BY g.trading_date DESC, g.symbol ASC;
