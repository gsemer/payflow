ALTER TABLE payments       VALIDATE CONSTRAINT payments_amount_positive;
ALTER TABLE payments       VALIDATE CONSTRAINT payments_status_valid;
ALTER TABLE payments       VALIDATE CONSTRAINT payments_currency_format;
ALTER TABLE payment_ledger VALIDATE CONSTRAINT payment_ledger_payment_id_fkey;
ALTER TABLE outbox_events  VALIDATE CONSTRAINT outbox_event_type_not_empty;