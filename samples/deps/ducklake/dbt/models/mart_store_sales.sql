{{ config(materialized='table') }}
select
  store,
  sum(amount) as gmv,
  count(*) as order_cnt
from {{ ref('stg_orders') }}
where status = 'paid'
group by 1
