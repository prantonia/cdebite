-- Contract history (SCD Type 2): one row per version, valid_from..valid_to inclusive.
select * from {{ ref('stg_sheets__restaurant_contracts') }}
