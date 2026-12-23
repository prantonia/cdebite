-- One row per contract version. Already SCD Type 2 in the sheet: effective_to is the last valid day
-- (inclusive) and 2099-12-31 means "still current".
with source as (
    select * from {{ source('sheets', 'restaurant_contracts') }}
    where nullif(trim(contract_id), '') is not null
),

typed as (
    select
        trim(contract_id) as contract_id,
        lower(trim(restaurant_id)) as restaurant_id,
        trim(restaurant_name) as restaurant_name,
        {{ sheet_number('commission_pct') }} as commission_pct,
        {{ sheet_number('onboarding_fee') }} as onboarding_fee,
        {{ sheet_date('effective_from') }} as valid_from,
        {{ sheet_date('effective_to') }} as effective_to
    from source
)

select
    contract_id,
    restaurant_id,
    restaurant_name,
    commission_pct,
    onboarding_fee,
    valid_from,
    if(effective_to >= date '2099-01-01', null, effective_to) as valid_to,
    effective_to >= date '2099-01-01' or effective_to is null as is_current
from typed
