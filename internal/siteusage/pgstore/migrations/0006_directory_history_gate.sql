-- Pre-v6 directories have no durable per-version publication proof. Even rows
-- below the current head may have been accepted without ever being published.
-- Do not infer trust from that head, payload equality, or a clean-looking name.
-- This is a bounded explicit-maintenance gate, not an application startup scan.
-- Keep every original byte/receipt; recovery requires separately reviewed proof.
LOCK TABLE site_usage.profile_versions IN SHARE ROW EXCLUSIVE MODE;
DO $directory_history$
BEGIN
 IF EXISTS(SELECT 1 FROM site_usage.profile_versions) THEN
  RAISE EXCEPTION 'legacy directory publication requires verification'
   USING ERRCODE='55000', HINT='Retain the original directory and receipts; use a separately reviewed recovery procedure.';
 END IF;
END $directory_history$;
