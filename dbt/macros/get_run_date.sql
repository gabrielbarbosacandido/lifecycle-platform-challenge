{% macro get_run_date() %}
    {%- set run_date_var = var('run_date', '') -%}
    {%- if run_date_var | trim | length > 0 -%}
        date('{{ run_date_var }}')
    {%- else -%}
        current_date()
    {%- endif -%}
{% endmacro %}
