select *
from {{ ref('snapshot_summary') }}
where orders_cnt <= 0 or gmv < 0
