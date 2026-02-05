DROP INDEX  IF EXISTS payments.idx_idempotency_expires;
DROP TABLE  IF EXISTS payments.idempotency_keys;

DROP INDEX  IF EXISTS payments.idx_outbox_unprocessed;
DROP INDEX  IF EXISTS payments.idx_outbox_created_at;
DROP TABLE  IF EXISTS payments.outbox;

DROP INDEX  IF EXISTS payments.idx_payments_created_at;
DROP INDEX  IF EXISTS payments.idx_payments_transaction_id;
DROP INDEX  IF EXISTS payments.idx_payments_status;
DROP INDEX  IF EXISTS payments.idx_payments_order_id;
DROP TABLE  IF EXISTS payments.payments;

DROP SCHEMA IF EXISTS payments;