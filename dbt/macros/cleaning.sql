{# ---phones
   Raw phones come in ~15 US-style formats, some with a leading apostrophe and an 'x123' extension.
#}
{% macro phone_digits(column) -%}
    {#- digits only, extension removed, country prefix +1 / 001 dropped -> 10-digit national number -#}
    nullif(regexp_replace(
        regexp_replace(regexp_replace(ltrim(trim({{ column }}), "'"), r'(?i)x\d+$', ''), r'\D', ''),
        r'^(?:001|1)(\d{10})$', r'\1'), '')
{%- endmacro %}

{% macro phone_extension(column) -%}
    regexp_extract(trim({{ column }}), r'(?i)x(\d+)$')
{%- endmacro %}

{# ---ids and codes #}
{% macro clean_uuid(column) -%}
    {#- '#C2C37A5D-...' (a third of the refund sheet) -> 'c2c37a5d-...' -#}
    nullif(lower(ltrim(trim({{ column }}), '#')), '')
{%- endmacro %}

{% macro clean_code(column) -%}
    nullif(upper(trim({{ column }})), '')
{%- endmacro %}

{# ---Google Sheets values
   Sheets arrive as the text people see. These macros accept the formats Google Sheets commonly shows.
   Sheet timestamps are UTC (verified against Supabase: read as Lisbon time, refund tickets would predate
   their deliveries).
#}
{% macro sheet_timestamp(column) -%}
    coalesce(
        safe.parse_timestamp('%Y-%m-%d %H:%M:%S', trim({{ column }})),
        safe.parse_timestamp('%Y-%m-%d %H:%M', trim({{ column }})),
        safe.parse_timestamp('%Y-%m-%dT%H:%M:%S', trim({{ column }})),
        safe.parse_timestamp('%m/%d/%Y %H:%M:%S', trim({{ column }})),
        safe.parse_timestamp('%m/%d/%Y %H:%M', trim({{ column }})),
        safe.parse_timestamp('%d/%m/%Y %H:%M:%S', trim({{ column }})),
        timestamp(safe.parse_date('%Y-%m-%d', trim({{ column }})))
    )
{%- endmacro %}

{% macro sheet_date(column) -%}
    coalesce(
        safe.parse_date('%Y-%m-%d', substr(trim({{ column }}), 1, 10)),
        safe.parse_date('%m/%d/%Y', split(trim({{ column }}), ' ')[safe_offset(0)]),
        safe.parse_date('%d/%m/%Y', split(trim({{ column }}), ' ')[safe_offset(0)])
    )
{%- endmacro %}

{% macro sheet_number(column) -%}
    {#- '€1,234.50' / '12.5%' / ' 14 ' -> numeric -#}
    safe_cast(nullif(regexp_replace(trim({{ column }}), r'[^0-9.\-]', ''), '') as numeric)
{%- endmacro %}

{# --money and time #}
{% macro money(column) -%}
    cast(round({{ column }}, 2) as numeric)
{%- endmacro %}

{% macro to_local(column) -%}
    datetime({{ column }}, '{{ var("local_timezone") }}')
{%- endmacro %}

{% macro minutes_between(start_col, end_col) -%}
    round(timestamp_diff({{ end_col }}, {{ start_col }}, second) / 60.0, 2)
{%- endmacro %}
