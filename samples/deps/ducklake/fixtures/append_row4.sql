-- Second batch: same updated_at watermark as rows 2/3, lower arrival id.
INSERT INTO public.orders (order_id, order_date, store, amount, status, updated_at) VALUES
    (0, '2026-01-01', 'A', 25, 'paid', '2026-01-01 09:05:00');
