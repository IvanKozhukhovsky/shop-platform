DO $$
BEGIN
  IF EXISTS (
    SELECT 1 FROM information_schema.columns
    WHERE table_schema = 'payments'
      AND table_name = 'idempotency_keys'
      AND column_name = 'response_status'
  ) THEN
    ALTER TABLE payments.idempotency_keys RENAME COLUMN response_status TO response_code;
  END IF;
END $$;
