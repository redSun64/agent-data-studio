{{ config(materialized='view') }}
select
  cast(order_id as bigint) as order_id,
  cast(order_date as date) as order_date,
  cast(store as varchar) as store,
  cast(amount as bigint) as amount,
  cast(status as varchar) as status,
  cast(updated_at as timestamp) as updated_at
from {{ source('raw', 'raw_orders') }}
