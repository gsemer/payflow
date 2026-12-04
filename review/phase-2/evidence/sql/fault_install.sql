-- Test-only fault injection (applied by scripts/lib.sh install_fault). Inactive until a payment_id is inserted into pf2_fault.
CREATE TABLE pf2_fault(payment_id uuid PRIMARY KEY);
CREATE FUNCTION pf2_fault_fn() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  IF EXISTS (SELECT 1 FROM pf2_fault f WHERE f.payment_id = NEW.payment_id) THEN
    RAISE EXCEPTION 'pf2 injected fault: ledger insert rejected for payment %', NEW.payment_id USING ERRCODE = '53300';
  END IF; RETURN NEW; END $$;
CREATE TRIGGER pf2_fault_trg BEFORE INSERT ON payment_ledger FOR EACH ROW EXECUTE FUNCTION pf2_fault_fn();
-- activation:  INSERT INTO pf2_fault VALUES ('<payment uuid>');
-- removal:     DROP TRIGGER pf2_fault_trg ON payment_ledger; DROP FUNCTION pf2_fault_fn(); DROP TABLE pf2_fault;
