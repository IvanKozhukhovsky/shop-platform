DROP TABLE inventory.outbox;
ALTER TABLE inventory.idempotency_keys DROP COLUMN request_hash;
ALTER TABLE inventory.reservations DROP COLUMN source;
DROP TABLE inventory.reservation_orders;
