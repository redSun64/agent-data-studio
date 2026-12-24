select *
from {{ ref('mart_store_sales') }}
where gmv < 0 or order_cnt <= 0
