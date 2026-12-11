{% macro delete_full_refresh_symbols() -%}
  {%- set symbols = var('full_refresh_symbols', []) -%}
  {%- if is_incremental() and (symbols | length > 0) -%}
    delete from {{ this }}
    where symbol in (
      {%- for sym in symbols -%}
        '{{ sym | replace("'", "") | trim | upper }}'
        {%- if not loop.last %}, {% endif -%}
      {%- endfor -%}
    )
  {%- else -%}
    select 1
  {%- endif -%}
{%- endmacro %}
