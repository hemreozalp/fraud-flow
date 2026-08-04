CREATE TABLE consumed_events (
    event_id UUID PRIMARY KEY,
    event_type VARCHAR(64) NOT NULL,
    consumed_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX idx_transactions_pending_timeout
    ON transactions (created_at)
    WHERE status = 'PENDING_RISK';
