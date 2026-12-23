-- Fails if store A paid GMV differs from the shared fixture expectation (175).
select *
from {{ ref('mart_store_sales') }}
where store = 'A' and gmv <> 175
