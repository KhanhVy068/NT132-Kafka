CREATE TABLE IF NOT EXISTS notifications (
    order_id VARCHAR(100) PRIMARY KEY,
    event_id VARCHAR(100) NOT NULL UNIQUE,
    success BOOLEAN NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS notification_order_prefix ON notifications(order_id varchar_pattern_ops);
