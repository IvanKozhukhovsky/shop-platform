DROP INDEX notifications.idx_deliveries_event_id;
CREATE UNIQUE INDEX idx_deliveries_recipient
    ON notifications.deliveries(event_id, type, COALESCE(webhook_url, ''));

ALTER TABLE notifications.deliveries
    ADD COLUMN next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    ADD COLUMN claim_id UUID;
CREATE INDEX idx_deliveries_ready ON notifications.deliveries(next_attempt_at, id)
    WHERE status IN ('pending', 'failed');
