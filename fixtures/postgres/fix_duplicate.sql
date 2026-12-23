-- Remove duplicate logical primary keys, keeping one row per order_id.
DELETE FROM public.orders a
USING public.orders b
WHERE a.ctid > b.ctid
  AND a.order_id = b.order_id;
