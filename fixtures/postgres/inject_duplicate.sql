-- Failure scenario: inject a duplicate logical primary key (order_id=2) so the
-- downstream dbt unique test on stg_orders/raw_orders fails and the previous
-- published version remains readable.
INSERT INTO public.orders (order_id, order_date, store, amount, status, updated_at) VALUES
    (2, '2026-01-01', 'A', 50, 'paid', '2026-01-01 09:05:00');
