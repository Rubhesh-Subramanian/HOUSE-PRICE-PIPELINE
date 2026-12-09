-- Median price and sales volume per district, month and property type.
-- Median rather than mean: a handful of very expensive sales would skew an average.

select
    district,
    county,
    transfer_month,
    property_type,
    count(*)                    as sales,
    median(price)::bigint       as median_price,
    quantile_cont(price, 0.25)::bigint as p25_price,
    quantile_cont(price, 0.75)::bigint as p75_price
from {{ ref('stg_price_paid') }}
group by all
