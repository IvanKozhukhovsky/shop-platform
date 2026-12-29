-- Only the legacy worker may drain old deliveries. New recipients are bound
-- to an application and shop before any message can leave the service.
ALTER TABLE notifications.deliveries
    ADD COLUMN application_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD COLUMN shop_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD CHECK ((application_id = '00000000-0000-0000-0000-000000000000') = (shop_id = '00000000-0000-0000-0000-000000000000')),
    ADD UNIQUE (application_id,shop_id,id);
DROP INDEX notifications.idx_deliveries_recipient;
CREATE UNIQUE INDEX idx_deliveries_recipient ON notifications.deliveries
    (application_id,shop_id,event_id,type,COALESCE(webhook_url,''));

ALTER TABLE notifications.dead_letter_queue
    ADD COLUMN application_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD COLUMN shop_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    DROP CONSTRAINT dead_letter_queue_delivery_id_fkey,
    ADD FOREIGN KEY (application_id,shop_id,delivery_id)
        REFERENCES notifications.deliveries(application_id,shop_id,id) ON DELETE CASCADE;

CREATE TABLE notifications.order_owners (
    order_id uuid PRIMARY KEY,
    application_id uuid NOT NULL CHECK (application_id <> '00000000-0000-0000-0000-000000000000'),
    shop_id uuid NOT NULL CHECK (shop_id <> '00000000-0000-0000-0000-000000000000'),
    UNIQUE (application_id,shop_id,order_id)
);
-- Preserve the original fan-out even if a replay arrives after a route change.
CREATE TABLE notifications.processed_events (
    application_id uuid NOT NULL,
    shop_id uuid NOT NULL,
    order_id uuid NOT NULL,
    event_id uuid NOT NULL,
    event_type text NOT NULL,
    PRIMARY KEY (application_id,shop_id,event_id),
    UNIQUE (application_id,shop_id,order_id,event_type),
    FOREIGN KEY (application_id,shop_id,order_id)
        REFERENCES notifications.order_owners(application_id,shop_id,order_id)
);
