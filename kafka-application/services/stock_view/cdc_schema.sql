CREATE TABLE IF NOT EXISTS public.cdc_products (
    product_id VARCHAR(50) PRIMARY KEY,
    stock INTEGER NOT NULL CHECK (stock >= 0),
    version BIGINT NOT NULL CHECK (version >= 0)
);

CREATE TABLE IF NOT EXISTS public.cdc_offsets (
    topic TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    last_offset BIGINT NOT NULL,
    PRIMARY KEY (topic, partition_id)
);
