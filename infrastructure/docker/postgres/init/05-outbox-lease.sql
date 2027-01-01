ALTER TABLE outbox_events
ADD COLUMN IF NOT EXISTS locked_until TIMESTAMPTZ,
ADD COLUMN IF NOT EXISTS attempts INT NOT NULL DEFAULT 0;

CREATE INDEX IF NOT EXISTS idx_outbox_events_claim
ON outbox_events(locked_until, created_at)
WHERE status = 'PENDING';
