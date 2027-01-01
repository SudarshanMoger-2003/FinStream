
CREATE TABLE IF NOT EXISTS ledger_entries (
    id UUID PRIMARY KEY,
    event_id UUID NOT NULL UNIQUE,
    wallet_id UUID NOT NULL,
    payment_id UUID NOT NULL,
    entry_type VARCHAR(20) NOT NULL
        CHECK (entry_type IN ('DEBIT', 'CREDIT')),
    amount BIGINT NOT NULL CHECK (amount > 0),
    currency VARCHAR(3) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_ledger_entries_wallet_id
ON ledger_entries(wallet_id, created_at);

CREATE INDEX IF NOT EXISTS idx_ledger_entries_payment_id
ON ledger_entries(payment_id);
