DO $$
BEGIN
    IF EXISTS (SELECT FROM notifications.order_owners)
       OR EXISTS (SELECT FROM notifications.deliveries WHERE application_id <> '00000000-0000-0000-0000-000000000000') THEN
        RAISE EXCEPTION 'cannot downgrade scoped notifications';
    END IF;
END
$$;
DROP TABLE notifications.processed_events, notifications.order_owners;
ALTER TABLE notifications.dead_letter_queue
    DROP COLUMN application_id, DROP COLUMN shop_id,
    ADD FOREIGN KEY (delivery_id) REFERENCES notifications.deliveries(id) ON DELETE CASCADE;
ALTER TABLE notifications.deliveries DROP COLUMN application_id, DROP COLUMN shop_id;
CREATE UNIQUE INDEX idx_deliveries_recipient
    ON notifications.deliveries(event_id,type,COALESCE(webhook_url,''));
