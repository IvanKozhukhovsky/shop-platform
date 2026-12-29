-- Transient reference for the authorization command, never a provider credential.
ALTER TABLE orders.orders
    ADD COLUMN saved_instrument_id uuid,
    ADD CONSTRAINT saved_card_selection CHECK (saved_instrument_id IS NULL OR (
        saved_instrument_id <> '00000000-0000-0000-0000-000000000000'
        AND application_id <> '00000000-0000-0000-0000-000000000000'
        AND shop_id <> '00000000-0000-0000-0000-000000000000'
        AND method_id = 'card' AND capture_mode = 'manual' AND payment_method = ''
        AND status = 'pending'
        AND ((latest_payment_id IS NULL AND payment_command = '')
          OR (latest_payment_id IS NOT NULL AND payment_command = 'authorize'))
    ));
