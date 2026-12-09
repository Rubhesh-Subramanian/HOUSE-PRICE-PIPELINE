-- Typed, cleaned, residential market sales only.
-- PPD category A = standard sale at full market value. Category B (repossessions, buy-to-let
-- bulk sales, transfers to companies) is excluded because it distorts typical prices.

select
    transaction_id,
    price,
    cast(strptime(transfer_date, '%Y-%m-%d %H:%M') as date)              as transfer_date,
    date_trunc('month', strptime(transfer_date, '%Y-%m-%d %H:%M'))::date as transfer_month,
    upper(trim(postcode))                                                as postcode,
    case property_type
        when 'D' then 'Detached'
        when 'S' then 'Semi-detached'
        when 'T' then 'Terraced'
        when 'F' then 'Flat/maisonette'
    end                                                                  as property_type,
    new_build = 'Y'                                                      as is_new_build,
    case tenure when 'F' then 'Freehold' when 'L' then 'Leasehold' else 'Unknown' end as tenure,
    {{ title_case('district') }} as district,
    {{ title_case('county') }}   as county
from {{ source('land_registry', 'raw_price_paid') }}
where ppd_category = 'A'
  and property_type in ('D', 'S', 'T', 'F')   -- 'O' (other) is non-residential
