{{
    config(
        materialized='incremental',
        unique_key='stock_date_sk',
        incremental_strategy='delete+insert',
        on_schema_change='fail',
        indexes=[{'columns': ['symbol', 'trading_date'], 'unique': True}],
        pre_hook='{{ delete_full_refresh_symbols() }}'
    )
}}

{% set frs = var('full_refresh_symbols', []) %}
{% set rf = var('recompute_from_date', '') %}
{% set lookback = var('lookback_calendar_days', 450) %}
{% set fallback_days = var('recompute_fallback_days', 14) %}
{% if is_incremental() %}
    {% if rf | length > 0 %}
        {% set rf_expr = "date '" ~ rf ~ "'" %}
    {% else %}
        {% set rf_expr = "coalesce((select max(prev.trading_date) - " ~ fallback_days ~ " from " ~ this ~ " as prev), date '" ~ var('history_start_date') ~ "')" %}
    {% endif %}
{% endif %}

with scoped_input as (
    select
        eq.symbol,
        eq.trading_date,
        eq.open_adj_vnd,
        eq.high_adj_vnd,
        eq.low_adj_vnd,
        eq.close_adj_vnd,
        eq.volume,
        cal.session_seq,
        fd.first_trading_date
    from {{ ref('stg_equity_ohlcv') }} as eq
    inner join {{ ref('int_trading_calendar') }} as cal
        on eq.trading_date = cal.calendar_date
    left join {{ ref('int_equity_first_dates') }} as fd
        on eq.symbol = fd.symbol
    {% if is_incremental() %}
        where (
            eq.trading_date >= ({{ rf_expr }} - interval '{{ lookback }} days')::date
            {% if frs | length > 0 %}
                or eq.symbol in (
                    {%- for sym in frs -%}
                        '{{ sym }}'
                        {%- if not loop.last %}, {% endif -%}
                    {%- endfor -%}
                )
            {% endif %}
        )
    {% endif %}
),

with_lags as (
    select
        si.symbol,
        si.trading_date,
        si.open_adj_vnd,
        si.high_adj_vnd,
        si.low_adj_vnd,
        si.close_adj_vnd,
        si.volume,
        si.session_seq,
        si.first_trading_date,
        lag(si.trading_date) over (
            partition by si.symbol
            order by si.trading_date
        ) as previous_observation_date,
        lag(si.close_adj_vnd) over (
            partition by si.symbol
            order by si.trading_date
        ) as prev_close_vnd,
        lag(si.session_seq) over (
            partition by si.symbol
            order by si.trading_date
        ) as prev_session_seq
    from scoped_input as si
),

with_returns as (
    select
        wl.symbol,
        wl.trading_date,
        wl.open_adj_vnd,
        wl.high_adj_vnd,
        wl.low_adj_vnd,
        wl.close_adj_vnd,
        wl.volume,
        wl.previous_observation_date,
        wl.prev_close_vnd,
        wl.first_trading_date,
        case
            when wl.prev_session_seq is not null and wl.session_seq is not null
                then (wl.session_seq - wl.prev_session_seq - 1)::integer
        end as gap_sessions,
        case
            when
                wl.prev_close_vnd is not null
                and wl.prev_close_vnd > 0
                and wl.session_seq is not null
                and wl.prev_session_seq is not null
                and (wl.session_seq - wl.prev_session_seq - 1) = 0
                then round(((wl.close_adj_vnd - wl.prev_close_vnd) / wl.prev_close_vnd * 100)::numeric, 4)
        end as daily_return_pct,
        case
            when wl.open_adj_vnd > 0
                then round(((wl.high_adj_vnd - wl.low_adj_vnd) / wl.open_adj_vnd * 100)::numeric, 4)
        end as intraday_range_pct,
        (
            wl.open_adj_vnd = wl.high_adj_vnd
            and wl.high_adj_vnd = wl.low_adj_vnd
            and wl.low_adj_vnd = wl.close_adj_vnd
        ) as is_flat_candle,
        round((wl.close_adj_vnd * wl.volume)::numeric, 2) as turnover_proxy_vnd
    from with_lags as wl
),

windowed as (
    select
        wr.symbol,
        wr.trading_date,
        wr.open_adj_vnd,
        wr.high_adj_vnd,
        wr.low_adj_vnd,
        wr.close_adj_vnd,
        wr.volume,
        wr.previous_observation_date,
        wr.prev_close_vnd,
        wr.gap_sessions,
        wr.daily_return_pct,
        wr.intraday_range_pct,
        wr.is_flat_candle,
        wr.turnover_proxy_vnd,
        case
            when
                count(*) over (
                    partition by wr.symbol
                    order by wr.trading_date
                    rows between 19 preceding and current row
                ) = 20
                then round(
                    avg(wr.close_adj_vnd) over (
                        partition by wr.symbol
                        order by wr.trading_date
                        rows between 19 preceding and current row
                    )::numeric,
                    2
                )
        end as sma_20_vnd,
        case
            when
                count(*) over (
                    partition by wr.symbol
                    order by wr.trading_date
                    rows between 49 preceding and current row
                ) = 50
                then round(
                    avg(wr.close_adj_vnd) over (
                        partition by wr.symbol
                        order by wr.trading_date
                        rows between 49 preceding and current row
                    )::numeric,
                    2
                )
        end as sma_50_vnd,
        case
            when
                count(*) over (
                    partition by wr.symbol
                    order by wr.trading_date
                    rows between 199 preceding and current row
                ) = 200
                then round(
                    avg(wr.close_adj_vnd) over (
                        partition by wr.symbol
                        order by wr.trading_date
                        rows between 199 preceding and current row
                    )::numeric,
                    2
                )
        end as sma_200_vnd,
        case
            when
                count(wr.daily_return_pct) over (
                    partition by wr.symbol
                    order by wr.trading_date
                    rows between 19 preceding and current row
                ) = 20
                then round(
                    stddev_samp(wr.daily_return_pct) over (
                        partition by wr.symbol
                        order by wr.trading_date
                        rows between 19 preceding and current row
                    )::numeric,
                    4
                )
        end as volatility_20d_pct,
        case
            when
                wr.first_trading_date is not null
                and (wr.trading_date - wr.first_trading_date) >= 364
                then round(
                    max(wr.high_adj_vnd) over (
                        partition by wr.symbol
                        order by wr.trading_date
                        range between interval '364 days' preceding and current row
                    )::numeric,
                    2
                )
        end as high_52w_vnd,
        case
            when
                wr.first_trading_date is not null
                and (wr.trading_date - wr.first_trading_date) >= 364
                then round(
                    min(wr.low_adj_vnd) over (
                        partition by wr.symbol
                        order by wr.trading_date
                        range between interval '364 days' preceding and current row
                    )::numeric,
                    2
                )
        end as low_52w_vnd,
        case
            when
                count(*) over (
                    partition by wr.symbol
                    order by wr.trading_date
                    rows between 20 preceding and 1 preceding
                ) = 20
                then round(
                    (
                        wr.volume::numeric
                        / nullif(
                            avg(wr.volume) over (
                                partition by wr.symbol
                                order by wr.trading_date
                                rows between 20 preceding and 1 preceding
                            ),
                            0
                        )
                    ),
                    4
                )
        end as volume_ratio_20d
    from with_returns as wr
),

in_scope as (
    select
        w.symbol,
        w.trading_date,
        w.open_adj_vnd,
        w.high_adj_vnd,
        w.low_adj_vnd,
        w.close_adj_vnd,
        w.volume,
        w.previous_observation_date,
        w.prev_close_vnd,
        w.gap_sessions,
        w.daily_return_pct,
        w.intraday_range_pct,
        w.is_flat_candle,
        w.sma_20_vnd,
        w.sma_50_vnd,
        w.sma_200_vnd,
        w.volatility_20d_pct,
        w.high_52w_vnd,
        w.low_52w_vnd,
        w.volume_ratio_20d,
        w.turnover_proxy_vnd
    from windowed as w
    where
        w.trading_date >= date '{{ var("history_start_date") }}'
        {% if is_incremental() %}
            and (
                w.trading_date >= {{ rf_expr }}
                {% if frs | length > 0 %}
                    or w.symbol in (
                        {%- for sym in frs -%}
                            '{{ sym }}'
                            {%- if not loop.last %}, {% endif -%}
                        {%- endfor -%}
                    )
                {% endif %}
            )
        {% endif %}
)

select
    {{ surrogate_key(['s.symbol', 's.trading_date']) }} as stock_date_sk,
    comp.company_sk,
    dt.date_key,
    s.symbol,
    s.trading_date,
    s.open_adj_vnd,
    s.high_adj_vnd,
    s.low_adj_vnd,
    s.close_adj_vnd,
    s.volume,
    s.previous_observation_date,
    s.prev_close_vnd,
    s.gap_sessions,
    s.daily_return_pct::numeric(10, 4) as daily_return_pct,
    s.intraday_range_pct::numeric(10, 4) as intraday_range_pct,
    s.is_flat_candle,
    s.sma_20_vnd::numeric(18, 2) as sma_20_vnd,
    s.sma_50_vnd::numeric(18, 2) as sma_50_vnd,
    s.sma_200_vnd::numeric(18, 2) as sma_200_vnd,
    s.volatility_20d_pct::numeric(10, 4) as volatility_20d_pct,
    s.high_52w_vnd::numeric(18, 2) as high_52w_vnd,
    s.low_52w_vnd::numeric(18, 2) as low_52w_vnd,
    case
        when s.high_52w_vnd is not null and s.high_52w_vnd > 0
            then round(((s.close_adj_vnd / s.high_52w_vnd - 1) * 100)::numeric, 4)
    end::numeric(10, 4) as drawdown_52w_pct,
    s.volume_ratio_20d::numeric(10, 4) as volume_ratio_20d,
    s.turnover_proxy_vnd::numeric(24, 2) as turnover_proxy_vnd,
    fx.usd_vnd_rate,
    case
        when fx.usd_vnd_rate is not null and fx.usd_vnd_rate > 0
            then round((s.close_adj_vnd / fx.usd_vnd_rate)::numeric, 4)
    end::numeric(18, 4) as close_adj_usd,
    case
        when fx.usd_vnd_rate is not null and fx.usd_vnd_rate > 0
            then round((s.turnover_proxy_vnd / fx.usd_vnd_rate)::numeric, 2)
    end::numeric(24, 2) as turnover_proxy_usd,
    coalesce(fx.is_forward_filled, false) as fx_is_forward_filled,
    coalesce(mem.symbol is not null, false) as is_vn30_member_on_date,
    idx.daily_return_pct as benchmark_return_pct,
    case
        when s.daily_return_pct is not null and idx.daily_return_pct is not null
            then round((s.daily_return_pct - idx.daily_return_pct)::numeric, 4)
    end::numeric(10, 4) as excess_return_vs_vnindex_pct
from in_scope as s
inner join {{ ref('dim_dates') }} as dt
    on s.trading_date = dt.calendar_date
inner join {{ ref('dim_companies') }} as comp
    on
        s.symbol = comp.symbol
        and s.trading_date between comp.observed_from_date and comp.observed_to_date
left join {{ ref('fct_fx_rates_daily') }} as fx
    on s.trading_date = fx.rate_date
left join {{ ref('fct_daily_index_benchmarks') }} as idx
    on s.trading_date = idx.trading_date and idx.index_code = 'VNINDEX'
left join {{ ref('vn30_membership') }} as mem
    on
        s.symbol = mem.symbol
        and s.trading_date between mem.effective_from_date and mem.effective_to_date
