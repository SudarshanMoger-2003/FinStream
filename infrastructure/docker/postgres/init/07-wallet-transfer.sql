CREATE TABLE IF NOT EXISTS wallet_transfer_credits (
    payment_id UUID PRIMARY KEY,
    wallet_id UUID NOT NULL REFERENCES wallets(id),
    amount BIGINT NOT NULL CHECK (amount > 0),
    currency VARCHAR(3) NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_wallet_transfer_credits_wallet_id
ON wallet_transfer_credits(wallet_id);