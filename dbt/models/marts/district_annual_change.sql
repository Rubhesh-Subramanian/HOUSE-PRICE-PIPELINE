-- Year-on-year change in median price per district (all property types).
-- Districts with fewer than `min_sales` sales in either year are flagged as low confidence.

{% set min_sales = 30 %}

with yearly as (
    select
        district,
        extract(year from transfer_date)::int as year,
        count(*)                              as sales,
        median(price)::bigint                 as median_price
    from {{ ref('stg_price_paid') }}
    group by all
)

select
    cur.district,
    cur.year,
    cur.median_price,
    prev.median_price                                                     as prev_median_price,
    round(100.0 * (cur.median_price - prev.median_price) / prev.median_price, 1) as pct_change,
    cur.sales,
    prev.sales                                                            as prev_sales,
    least(cur.sales, prev.sales) < {{ min_sales }}                         as low_confidence
from yearly cur
join yearly prev
  on prev.district = cur.district
 and prev.year = cur.year - 1
