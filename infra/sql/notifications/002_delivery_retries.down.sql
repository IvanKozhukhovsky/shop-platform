-- The old model only supports one delivery per event. Keep the original
-- event ID in the email row and retain all webhook rows and their DLQ links.
UPDATE notifications.deliveries SET event_id = event_id || ':webhook:' || id::text
WHERE type = 'webhook' AND event_id IN (
    SELECT event_id FROM notifications.deliveries GROUP BY event_id HAVING COUNT(*) > 1
);
CREATE UNIQUE INDEX idx_deliveries_event_id ON notifications.deliveries(event_id);
DROP INDEX notifications.idx_deliveries_recipient;
DROP INDEX notifications.idx_deliveries_ready;
ALTER TABLE notifications.deliveries DROP COLUMN next_attempt_at, DROP COLUMN claim_id;
