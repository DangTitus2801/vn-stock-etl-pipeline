{% macro surrogate_key(cols) -%}
  md5(concat_ws('|'
  {%- for col in cols -%}
    , coalesce(({{ col }})::text, '∅')
  {%- endfor -%}
  ))
{%- endmacro %}
