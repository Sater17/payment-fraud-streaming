CREATE TABLE IF NOT EXISTS transactions (
    event_id UUID PRIMARY KEY,
    event_time TIMESTAMPTZ NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    account_id TEXT NOT NULL,
    card_id TEXT NOT NULL,
    amount NUMERIC(14, 2) NOT NULL,
    currency CHAR(3) NOT NULL,
    merchant_id TEXT NOT NULL,
    country CHAR(2) NOT NULL,
    ip_address INET NOT NULL,
    is_suspicious BOOLEAN NOT NULL DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS fraud_alerts (
    alert_id BIGSERIAL PRIMARY KEY,
    event_id UUID NOT NULL REFERENCES transactions(event_id),
    rule_name TEXT NOT NULL,
    severity TEXT NOT NULL CHECK (severity IN ('medium', 'high', 'critical')),
    reason TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (event_id, rule_name)
);

CREATE INDEX IF NOT EXISTS transactions_event_time_idx
    ON transactions (event_time DESC);
CREATE INDEX IF NOT EXISTS transactions_card_time_idx
    ON transactions (card_id, event_time DESC);
CREATE INDEX IF NOT EXISTS fraud_alerts_created_at_idx
    ON fraud_alerts (created_at DESC);
