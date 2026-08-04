CREATE TABLE risk_evidence (
    event_id UUID PRIMARY KEY,
    transaction_id UUID NOT NULL REFERENCES transactions(id),
    decision VARCHAR(16) NOT NULL,
    score INTEGER NOT NULL CHECK (score BETWEEN 0 AND 100),
    reasons TEXT NOT NULL,
    event_occurred_at TIMESTAMPTZ NOT NULL,
    received_at TIMESTAMPTZ NOT NULL,
    late BOOLEAN NOT NULL
);

CREATE INDEX idx_risk_evidence_transaction_received
    ON risk_evidence (transaction_id, received_at DESC);
