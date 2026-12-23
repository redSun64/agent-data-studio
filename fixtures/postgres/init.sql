-- PostgreSQL acceptance fixture: first batch (rows 1-3).
-- Table intentionally has no physical PK constraint so tests can inject duplicate
-- order_id rows to exercise the dbt unique test.
DROP TABLE IF EXISTS public.orders;
CREATE TABLE public.orders (
    order_id bigint NOT NULL,
    order_date date NOT NULL,
    store varchar(16) NOT NULL,
    amount bigint NOT NULL,
    status varchar(16) NOT NULL,
    updated_at timestamp NOT NULL
);

INSERT INTO public.orders (order_id, order_date, store, amount, status, updated_at) VALUES
    (1, '2026-01-01', 'A', 100, 'paid',     '2026-01-01 09:00:00'),
    (2, '2026-01-01', 'A',  50, 'paid',     '2026-01-01 09:05:00'),
    (3, '2026-01-01', 'B',  90, 'canceled', '2026-01-01 09:05:00');
