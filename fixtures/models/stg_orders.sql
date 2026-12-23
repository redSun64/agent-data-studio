{{ config(materialized='incremental', unique_key='order_id', incremental_strategy='delete+insert') }}
select
  cast(order_id as bigint) as order_id,
  cast(order_date as date) as order_date,
  cast(store as varchar) as store,
  cast(amount as bigint) as amount,
  cast(status as varchar) as status,
  cast(updated_at as timestamp) as updated_at
from {{ source('assets', 'raw_orders') }}
{% if is_incremental() %}
where cast(updated_at as timestamp) >= (
  select coalesce(max(updated_at), timestamp '1970-01-01') from {{ this }}
)
{% endif %}
