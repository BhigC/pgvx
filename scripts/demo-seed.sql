-- Deterministic 1,000,000-row dataset for pgvx demos, migration labs, and benchmarks.
-- Creates 500,000 rows in `orders` and 500,000 rows in `events`, enables pg_stat_statements,
-- runs VACUUM ANALYZE, and pre-warms shared_buffers.
--
-- Warm-cache query for `pgvx lab run` and `pgvx bench`:
--   SELECT o.status, count(*), sum(o.amount_cents)
--   FROM orders o
--   JOIN events e ON e.order_id = o.id
--   WHERE o.status = 'pending' AND o.customer_id BETWEEN 1000 AND 2000
--   GROUP BY o.status;
--
-- Example index migration race:
--   --variant no_index=""
--   --variant btree="CREATE INDEX idx_orders_status_cust ON orders (status, customer_id); CREATE INDEX idx_events_order_id ON events (order_id);"
--   --variant partial="CREATE INDEX idx_orders_pending_cust ON orders (customer_id) WHERE status = 'pending'; CREATE INDEX idx_events_order_id ON events (order_id);"

CREATE EXTENSION IF NOT EXISTS pg_stat_statements;

DROP TABLE IF EXISTS events;
DROP TABLE IF EXISTS orders;

CREATE TABLE orders (
    id BIGINT PRIMARY KEY,
    customer_id INTEGER NOT NULL,
    region SMALLINT NOT NULL,
    status TEXT NOT NULL,
    amount_cents INTEGER NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    notes TEXT NOT NULL
);

CREATE TABLE events (
    id BIGINT PRIMARY KEY,
    order_id BIGINT NOT NULL REFERENCES orders(id),
    event_type TEXT NOT NULL,
    payload_bytes INTEGER NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL
);

INSERT INTO orders (id, customer_id, region, status, amount_cents, created_at, notes)
SELECT
    g AS id,
    ((g * 37) % 50000) + 1 AS customer_id,
    ((g * 13) % 8)::SMALLINT AS region,
    CASE
        WHEN g % 20 = 0 THEN 'pending'
        WHEN g % 20 = 1 THEN 'refunded'
        WHEN g % 5 = 0 THEN 'shipped'
        ELSE 'completed'
    END AS status,
    ((g * 97) % 25000) + 500 AS amount_cents,
    TIMESTAMPTZ '2026-01-01 00:00:00+00' + ((g % 31536000) * INTERVAL '1 second') AS created_at,
    'order-' || (g % 1000)::TEXT || '-' || repeat('x', 24) AS notes
FROM generate_series(1, 500000) AS g;

INSERT INTO events (id, order_id, event_type, payload_bytes, occurred_at)
SELECT
    g AS id,
    ((g - 1) % 500000) + 1 AS order_id,
    CASE g % 4
        WHEN 0 THEN 'created'
        WHEN 1 THEN 'authorized'
        WHEN 2 THEN 'packed'
        ELSE 'delivered'
    END AS event_type,
    ((g * 53) % 4096) + 64 AS payload_bytes,
    TIMESTAMPTZ '2026-01-01 00:00:00+00' + (((g * 7) % 31536000) * INTERVAL '1 second') AS occurred_at
FROM generate_series(1, 500000) AS g;

VACUUM ANALYZE orders;
VACUUM ANALYZE events;

-- Pre-warm Postgres shared_buffers before capturing a warm Point.
SELECT count(*) AS orders_rows, sum(amount_cents) AS total_amount_cents FROM orders;
SELECT count(*) AS events_rows, sum(payload_bytes) AS total_payload_bytes FROM events;
