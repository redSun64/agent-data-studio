select
  cast(order_id as bigint) as order_id,
  cast(order_date as date) as order_date,
  store,
  cast(amount as bigint) as amount,
  status,
  cast(updated_at as timestamp) as updated_at
from {{ ref('orders') }}
