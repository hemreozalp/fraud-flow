CREATE TABLE cases (
    id UUID PRIMARY KEY,
    transaction_id UUID NOT NULL UNIQUE,
    customer_id UUID NOT NULL,
    case_type VARCHAR(32) NOT NULL,
    status VARCHAR(32) NOT NULL,
    risk_decision VARCHAR(16) NOT NULL,
    risk_score INTEGER NOT NULL CHECK (risk_score BETWEEN 0 AND 100),
    risk_reasons TEXT NOT NULL,
    resolution_decision VARCHAR(16),
    resolution_note VARCHAR(1000),
    version BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    resolved_at TIMESTAMPTZ
);

CREATE INDEX idx_cases_status_created ON cases (status, created_at DESC);
CREATE INDEX idx_cases_customer_created ON cases (customer_id, created_at DESC);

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
