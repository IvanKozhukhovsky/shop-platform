-- Keep the PSP request shape stable across upgrades. Previously reserved
-- attempts used implicit method selection and must retry with that same form.
ALTER TABLE payments.idempotency_keys
    ADD COLUMN explicit_method boolean NOT NULL DEFAULT false;
