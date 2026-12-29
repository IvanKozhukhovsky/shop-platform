-- Preserve the old projection under the zero pair until an explicit offline adoption.
ALTER TABLE reporting.daily_sales
    ADD COLUMN application_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD COLUMN shop_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD CHECK ((application_id = '00000000-0000-0000-0000-000000000000') = (shop_id = '00000000-0000-0000-0000-000000000000')),
    DROP CONSTRAINT daily_sales_pkey,
    ADD PRIMARY KEY (application_id, shop_id, currency, date);
ALTER TABLE reporting.orders_by_status
    ADD COLUMN application_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD COLUMN shop_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD CHECK ((application_id = '00000000-0000-0000-0000-000000000000') = (shop_id = '00000000-0000-0000-0000-000000000000')),
    DROP CONSTRAINT orders_by_status_pkey,
    ADD PRIMARY KEY (application_id, shop_id, currency, status);
ALTER TABLE reporting.processed_events
    ADD COLUMN application_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD COLUMN shop_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD CHECK ((application_id = '00000000-0000-0000-0000-000000000000') = (shop_id = '00000000-0000-0000-0000-000000000000')),
    DROP CONSTRAINT processed_events_pkey,
    ADD PRIMARY KEY (application_id, shop_id, event_id);
-- Orders allocates globally unique UUIDs. Retain the unique owner of each ID.
ALTER TABLE reporting.order_states
    ADD COLUMN application_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD COLUMN shop_id uuid NOT NULL DEFAULT '00000000-0000-0000-0000-000000000000',
    ADD CHECK ((application_id = '00000000-0000-0000-0000-000000000000') = (shop_id = '00000000-0000-0000-0000-000000000000'));
CREATE INDEX reporting_order_owner ON reporting.order_states(application_id, shop_id);
