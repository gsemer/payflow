ALTER TABLE outbox_events  DROP CONSTRAINT IF EXISTS outbox_event_type_not_empty;
DROP INDEX IF EXISTS idx_payment_ledger_payment_id;
ALTER TABLE payment_ledger DROP CONSTRAINT IF EXISTS payment_ledger_payment_id_fkey;
ALTER TABLE payments
    DROP CONSTRAINT IF EXISTS payments_currency_format,
    DROP CONSTRAINT IF EXISTS payments_status_valid,
    DROP CONSTRAINT IF EXISTS payments_amount_positive;