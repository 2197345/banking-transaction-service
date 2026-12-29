CREATE TABLE IF NOT EXISTS accounts (
    id VARCHAR(32) PRIMARY KEY,
    cents BIGINT NOT NULL CHECK (cents >= 0)
);

CREATE TABLE IF NOT EXISTS transfers (
    id VARCHAR(36) PRIMARY KEY,
    request_key VARCHAR(80) NOT NULL UNIQUE,
    sender VARCHAR(32) NOT NULL REFERENCES accounts(id),
    recipient VARCHAR(32) NOT NULL REFERENCES accounts(id),
    cents BIGINT NOT NULL CHECK (cents BETWEEN 1 AND 500000),
    created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CHECK (sender <> recipient)
);

CREATE TABLE IF NOT EXISTS outbox (
    transfer_id VARCHAR(36) PRIMARY KEY REFERENCES transfers(id),
    payload TEXT NOT NULL,
    published_at TIMESTAMP WITH TIME ZONE
);

CREATE INDEX IF NOT EXISTS outbox_pending ON outbox(published_at, transfer_id);

-- Initial balances for the local simulation. Restarts preserve existing balances.
INSERT INTO accounts SELECT 'checking', 100000
WHERE NOT EXISTS (SELECT 1 FROM accounts WHERE id = 'checking');
INSERT INTO accounts SELECT 'savings', 25000
WHERE NOT EXISTS (SELECT 1 FROM accounts WHERE id = 'savings');
