CREATE TABLE IF NOT EXISTS orders (
    order_id UUID PRIMARY KEY,
    event_id UUID UNIQUE NOT NULL,
    correlation_id VARCHAR(80) NOT NULL,
    sku VARCHAR(48) NOT NULL,
    quantity INTEGER NOT NULL CHECK(quantity > 0),
    unit_price_cents BIGINT NOT NULL CHECK(unit_price_cents > 0),
    total_cents BIGINT NOT NULL CHECK(total_cents = quantity * unit_price_cents),
    created_ms BIGINT NOT NULL
);

-- A lane can retry independently of the other destination.
CREATE TABLE IF NOT EXISTS outbox (
    sequence_id BIGSERIAL PRIMARY KEY,
    order_id UUID NOT NULL REFERENCES orders(order_id),
    lane TEXT NOT NULL CHECK (lane IN ('KAFKA','ARTEMIS')),
    body TEXT NOT NULL,
    failures INT NOT NULL DEFAULT 0,
    available_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    sent_at TIMESTAMPTZ,
    last_error TEXT,
    UNIQUE(order_id, lane)
);
CREATE INDEX IF NOT EXISTS pending_events ON outbox(lane,available_at,sequence_id) WHERE sent_at IS NULL;
CREATE INDEX IF NOT EXISTS newest_orders ON orders(created_ms DESC);

CREATE TABLE IF NOT EXISTS inventory (
    order_id UUID PRIMARY KEY REFERENCES orders(order_id),
    event_id UUID NOT NULL UNIQUE,
    correlation_id TEXT NOT NULL,
    sku TEXT NOT NULL,
    quantity INTEGER NOT NULL,
    partition_id INT NOT NULL,
    record_offset BIGINT NOT NULL,
    applied_ms BIGINT NOT NULL
);
