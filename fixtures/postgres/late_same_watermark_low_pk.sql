-- Extra edge case: a late-arriving row at the same updated_at watermark with a
-- lower primary key (order_id=0). Watermark queries must not filter by order_id
-- > max(order_id); inclusive cursor + primary-key merge covers it.
INSERT INTO public.orders (order_id, order_date, store, amount, status, updated_at) VALUES
    (0, '2026-01-01', 'A', 5, 'paid', '2026-01-01 09:05:00');
