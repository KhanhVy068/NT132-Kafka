
-- 1. Bảng sản phẩm và tồn kho
CREATE TABLE IF NOT EXISTS products (
    product_id VARCHAR(50) PRIMARY KEY,
    stock INTEGER NOT NULL CHECK (stock >= 0),
    version BIGINT NOT NULL DEFAULT 0
        CHECK (version >= 0)
);

-- Shared migration for existing volumes and new databases. NULL names on
-- legacy rows are displayed as product_id without rewriting the rows.
ALTER TABLE products
    ADD COLUMN IF NOT EXISTS product_name VARCHAR(255),
    ADD COLUMN IF NOT EXISTS image_url TEXT,
    ADD COLUMN IF NOT EXISTS is_active BOOLEAN NOT NULL DEFAULT TRUE,
    ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP;

-- CDC Adapter compares before.version with after.version for metadata edits.
ALTER TABLE products REPLICA IDENTITY FULL;

-- 2. Bảng giữ hàng theo đơn
CREATE TABLE IF NOT EXISTS reservations (
    order_id VARCHAR(100) PRIMARY KEY,
    product_id VARCHAR(50) NOT NULL
        REFERENCES products(product_id),
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    status VARCHAR(20) NOT NULL
        CHECK (status IN (
            'RESERVED', 'RELEASED', 'REJECTED'
        )),
    created_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP
);

-- 3. Bảng theo dõi Event đã xử lý
CREATE TABLE IF NOT EXISTS processed_events (
    event_id VARCHAR(100) PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP
);

-- 4. Bảng Transactional Outbox
CREATE TABLE IF NOT EXISTS outbox_events (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id VARCHAR(100) UNIQUE NOT NULL,
    topic VARCHAR(100) NOT NULL,
    message_key VARCHAR(100) NOT NULL,
    payload JSONB NOT NULL,
    published_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL
        DEFAULT CURRENT_TIMESTAMP
);

-- Tăng tốc truy vấn Event chưa gửi
CREATE INDEX IF NOT EXISTS idx_outbox_pending
ON outbox_events (id)
WHERE published_at IS NULL;

CREATE TABLE IF NOT EXISTS consumer_errors (
    topic TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    kafka_offset BIGINT NOT NULL CHECK (kafka_offset >= 0),
    message_key BYTEA,
    raw_payload BYTEA,
    error_class TEXT NOT NULL,
    error_message TEXT NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (topic, partition_id, kafka_offset)
);

-- UC02 telemetry only. The CDC publication still lists products and reservations.
CREATE TABLE IF NOT EXISTS flash_sale_runs (
    run_id VARCHAR(64) PRIMARY KEY,
    product_id VARCHAR(50) NOT NULL REFERENCES products(product_id),
    status TEXT NOT NULL CHECK (status IN
        ('PENDING','RUNNING','STOPPING','DRAINING','COMPLETED','STOPPED','FAILED')),
    started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    snapshot JSONB NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS flash_sale_one_active ON flash_sale_runs ((1))
    WHERE status IN ('PENDING','RUNNING','STOPPING','DRAINING');
CREATE TABLE IF NOT EXISTS flash_sale_snapshots (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id VARCHAR(64) NOT NULL REFERENCES flash_sale_runs(run_id),
    snapshot JSONB NOT NULL
);
CREATE INDEX IF NOT EXISTS flash_sale_timeline ON flash_sale_snapshots(run_id, id);
CREATE INDEX IF NOT EXISTS reservations_order_prefix ON reservations(order_id varchar_pattern_ops);

CREATE TABLE IF NOT EXISTS rebalance_events (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    observed_at TIMESTAMPTZ NOT NULL,
    payload JSONB NOT NULL
);
CREATE INDEX IF NOT EXISTS rb_session ON rebalance_events ((payload->>'session_id'), id);
CREATE INDEX IF NOT EXISTS rb_client ON rebalance_events ((payload->>'client_id'), id);
