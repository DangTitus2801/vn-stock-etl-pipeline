{{ config(tags=['silver']) }}

{% set mode = var('data_source_mode', 'live') %}

{% if mode == 'live' %}
    select
        'stg_equity_ohlcv'::text as model_name,
        symbol::text as row_key,
        _source
    from {{ ref('stg_equity_ohlcv') }}
    where _source = 'fixture'
    union all
    select
        'stg_index_ohlcv'::text as model_name,
        index_code::text as row_key,
        _source
    from {{ ref('stg_index_ohlcv') }}
    where _source = 'fixture'
    union all
    select
        'stg_fx_rates'::text as model_name,
        (base_currency || '/' || quote_currency)::text as row_key,
        _source
    from {{ ref('stg_fx_rates') }}
    where _source = 'fixture'
    union all
    select
        'stg_company_profiles'::text as model_name,
        symbol::text as row_key,
        _source
    from {{ ref('stg_company_profiles') }}
    where _source = 'fixture'
{% else %}
    select
        'fixture_mode_allowed'::text as model_name,
        'ok'::text as row_key,
        'fixture'::text as _source
    where false
{% endif %}
