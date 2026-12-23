-- Second batch: row 4 arrives with the same updated_at watermark as rows 2/3.
-- The dlt incremental cursor must use >= (not >) plus primary-key overlay so the
-- late same-watermark row is not lost, and replaying the batch stays idempotent.
INSERT INTO public.orders (order_id, order_date, store, amount, status, updated_at) VALUES
    (4, '2026-01-01', 'A', 25, 'paid', '2026-01-01 09:05:00');
