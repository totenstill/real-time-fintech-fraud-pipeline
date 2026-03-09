-- Stores each transaction event consumed from Kafka so we can debug pipeline behavior and analyze payment patterns.
CREATE TABLE IF NOT EXISTS transactions (
    id BIGSERIAL PRIMARY KEY,
    transaction_id VARCHAR(100) NOT NULL UNIQUE,
    user_id VARCHAR(100) NOT NULL,
    amount NUMERIC(12, 2) NOT NULL,
    currency VARCHAR(10) NOT NULL,
    country VARCHAR(100) NOT NULL,
    device_type VARCHAR(50) NOT NULL,
    merchant_category VARCHAR(100) NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- Stores fraud findings produced by the consumer so suspicious transactions can be reviewed separately from raw events.
CREATE TABLE IF NOT EXISTS fraud_alerts (
    id BIGSERIAL PRIMARY KEY,
    transaction_id VARCHAR(100) NOT NULL REFERENCES transactions(transaction_id),
    user_id VARCHAR(100) NOT NULL,
    rule_name VARCHAR(100) NOT NULL,
    risk_level VARCHAR(20) NOT NULL,
    reason TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE (transaction_id, rule_name)
);
