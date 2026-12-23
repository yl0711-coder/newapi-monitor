-- Receipts and mutation audit are permanent, independent of business payload GC.
CREATE TABLE site_usage.auth_command_receipts (
 actor name NOT NULL DEFAULT session_user CHECK(actor=session_user),
 command_id text COLLATE "C" NOT NULL CHECK(command_id ~ '^[A-Za-z0-9_-]{1,128}$'),
 body_digest bytea NOT NULL CHECK(octet_length(body_digest)=32),
 operation text NOT NULL CHECK(operation IN ('principal','grant','issue','revoke')),
 result jsonb NOT NULL CHECK(jsonb_typeof(result)='object'),
 transaction_id text NOT NULL DEFAULT pg_current_xact_id()::text,
 committed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(actor,command_id)
);
CREATE TRIGGER auth_receipt_permanent BEFORE UPDATE OR DELETE ON site_usage.auth_command_receipts
 FOR EACH ROW EXECUTE FUNCTION site_usage.guard_permanent_row();
ALTER TABLE site_usage.auth_command_receipts ENABLE ROW LEVEL SECURITY;
ALTER TABLE site_usage.auth_command_receipts FORCE ROW LEVEL SECURITY;
CREATE POLICY auth_receipt_actor ON site_usage.auth_command_receipts
 USING(actor=session_user) WITH CHECK(actor=session_user);

CREATE TABLE site_usage.auth_mutation_audit (
 audit_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 actor name NOT NULL,
 transaction_id text NOT NULL,
 object_kind text NOT NULL CHECK(object_kind IN ('auth_principals','auth_sessions','auth_grants')),
 main_epoch bigint NOT NULL CHECK(main_epoch>0),
 user_id bigint NOT NULL CHECK(user_id>0),
 site_id text COLLATE "C",
 source_epoch bigint,
 session_digest bytea CHECK(session_digest IS NULL OR octet_length(session_digest)=32),
 revision bigint NOT NULL CHECK(revision>0),
 active boolean NOT NULL,
 approval_ref text,
 recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX auth_audit_transaction ON site_usage.auth_mutation_audit(actor,transaction_id,audit_id);
CREATE TRIGGER auth_audit_permanent BEFORE UPDATE OR DELETE ON site_usage.auth_mutation_audit
 FOR EACH ROW EXECUTE FUNCTION site_usage.guard_permanent_row();
CREATE FUNCTION site_usage.record_auth_mutation() RETURNS trigger
 LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog SET row_security=on AS $audit$
 DECLARE s text; e bigint; d bytea; approval text;
 BEGIN
  IF TG_TABLE_NAME='auth_grants' THEN s:=NEW.site_id; e:=NEW.source_epoch; END IF;
  IF TG_TABLE_NAME='auth_sessions' THEN
   d:=sha256(convert_to(NEW.session_id,'UTF8'));
  ELSE approval:=NEW.approval_ref; END IF;
  INSERT INTO site_usage.auth_mutation_audit
   (actor,transaction_id,object_kind,main_epoch,user_id,site_id,source_epoch,session_digest,revision,active,approval_ref)
   VALUES(session_user,pg_current_xact_id()::text,TG_TABLE_NAME,NEW.main_epoch,NEW.user_id,s,e,d,NEW.revision,NEW.active,approval);
  RETURN NEW;
 END $audit$;
CREATE TRIGGER auth_principal_audit AFTER INSERT OR UPDATE ON site_usage.auth_principals
 FOR EACH ROW EXECUTE FUNCTION site_usage.record_auth_mutation();
CREATE TRIGGER auth_session_audit AFTER INSERT OR UPDATE ON site_usage.auth_sessions
 FOR EACH ROW EXECUTE FUNCTION site_usage.record_auth_mutation();
CREATE TRIGGER auth_grant_audit AFTER INSERT OR UPDATE ON site_usage.auth_grants
 FOR EACH ROW EXECUTE FUNCTION site_usage.record_auth_mutation();
REVOKE ALL ON site_usage.auth_command_receipts,site_usage.auth_mutation_audit FROM PUBLIC;
REVOKE ALL ON SEQUENCE site_usage.auth_mutation_audit_audit_id_seq FROM PUBLIC;
REVOKE ALL ON FUNCTION site_usage.record_auth_mutation() FROM PUBLIC;
