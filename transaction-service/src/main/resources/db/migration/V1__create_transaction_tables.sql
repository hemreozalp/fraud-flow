CREATE TABLE transactions (
    id UUID PRIMARY KEY,
    customer_id UUID NOT NULL,
    amount_minor BIGINT NOT NULL CHECK (amount_minor > 0),
    currency VARCHAR(3) NOT NULL CHECK (currency = 'TRY'),
    payment_instrument_id VARCHAR(128) NOT NULL,
    ip_address_id VARCHAR(128) NOT NULL,
    device_id VARCHAR(128) NOT NULL,
    country_code VARCHAR(2) NOT NULL,
    status VARCHAR(32) NOT NULL,
    version BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_transactions_customer_created
    ON transactions (customer_id, created_at DESC);
CREATE INDEX idx_transactions_status_created
    ON transactions (status, created_at DESC);

CREATE TABLE api_idempotency (
    operation VARCHAR(64) NOT NULL,
    idempotency_key VARCHAR(128) NOT NULL,
    request_hash VARCHAR(64) NOT NULL,
    response_status INTEGER NOT NULL,
    response_body TEXT NOT NULL,
    correlation_id UUID NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (operation, idempotency_key)
);
