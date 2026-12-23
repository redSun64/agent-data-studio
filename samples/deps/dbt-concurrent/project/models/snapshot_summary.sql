{{ config(materialized='table') }}

select
  region,
  count(*) as orders_cnt,
  sum(amount) as gmv
from ads_state
where status = 'paid'
group by 1
