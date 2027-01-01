
CREATE TABLE IF NOT EXISTS notifications (
    id UUID PRIMARY KEY,
    event_id UUID NOT NULL UNIQUE,
    payment_id UUID NOT NULL,
    wallet_id UUID NOT NULL,
    notification_type VARCHAR(50) NOT NULL
        CHECK (notification_type IN ('WALLET_CREDITED', 'PAYMENT_FAILED')),
    title VARCHAR(255) NOT NULL,
    message TEXT NOT NULL,
    is_read BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_notifications_wallet_created
    ON notifications(wallet_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_notifications_payment
    ON notifications(payment_id);
