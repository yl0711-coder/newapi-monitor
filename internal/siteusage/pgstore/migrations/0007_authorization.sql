-- Explicit maintenance expansion; no accounts, sessions or grants seeded.
CREATE TABLE site_usage.auth_principals (
 main_site text COLLATE "C" NOT NULL DEFAULT 'main' CHECK(main_site='main'),
 main_epoch bigint NOT NULL,
 user_id bigint NOT NULL CHECK(user_id>0),
 revision bigint NOT NULL CHECK(revision>0),
 active boolean NOT NULL DEFAULT false,
 approval_ref text NOT NULL CHECK(octet_length(approval_ref) BETWEEN 1 AND 256),
 PRIMARY KEY(main_epoch,user_id),
 FOREIGN KEY(main_site,main_epoch,user_id) REFERENCES site_usage.accounts ON DELETE RESTRICT
);
CREATE TABLE site_usage.auth_sessions (
 session_id text COLLATE "C" PRIMARY KEY CHECK(session_id ~ '^[A-Za-z0-9_-]{1,128}$'),
 main_epoch bigint NOT NULL,
 user_id bigint NOT NULL,
 revision bigint NOT NULL CHECK(revision>0),
 active boolean NOT NULL DEFAULT false,
 expires_at timestamptz NOT NULL CHECK(isfinite(expires_at)),
 FOREIGN KEY(main_epoch,user_id) REFERENCES site_usage.auth_principals ON DELETE RESTRICT
);
CREATE TABLE site_usage.auth_grants (
 main_epoch bigint NOT NULL,
 user_id bigint NOT NULL,
 site_id text COLLATE "C" NOT NULL CHECK(site_id='aliyun-hk'),
 source_epoch bigint NOT NULL,
 revision bigint NOT NULL CHECK(revision>0),
 active boolean NOT NULL DEFAULT false,
 usage_read boolean NOT NULL DEFAULT false,
 directory_read boolean NOT NULL DEFAULT false,
 expires_at timestamptz NOT NULL CHECK(isfinite(expires_at)),
 approval_ref text NOT NULL CHECK(octet_length(approval_ref) BETWEEN 1 AND 256),
 PRIMARY KEY(main_epoch,user_id,site_id,source_epoch),
 FOREIGN KEY(main_epoch,user_id) REFERENCES site_usage.auth_principals ON DELETE RESTRICT,
 FOREIGN KEY(site_id,source_epoch) REFERENCES site_usage.origins ON DELETE RESTRICT,
 CHECK(NOT directory_read OR usage_read)
);
-- Persist revoked rows and identity. Every update consumes exactly one version,
-- including a no-op: an explicit revoke/regrant command cannot reuse history.
CREATE FUNCTION site_usage.guard_auth_revision() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog AS $auth$
BEGIN
 IF TG_OP='DELETE' THEN
  RAISE EXCEPTION 'authorization history is permanent' USING ERRCODE='23514';
 END IF;
 IF TG_OP='INSERT' THEN
  IF NEW.revision<>1 THEN RAISE EXCEPTION 'initial authorization revision must be one' USING ERRCODE='23514'; END IF;
  RETURN NEW;
 END IF;
 IF NEW.revision::numeric<>OLD.revision::numeric+1 THEN
  RAISE EXCEPTION 'authorization revision must advance once' USING ERRCODE='23514';
 END IF;
 IF TG_TABLE_NAME='auth_principals' THEN
  IF ROW(NEW.main_site,NEW.main_epoch,NEW.user_id) IS DISTINCT FROM ROW(OLD.main_site,OLD.main_epoch,OLD.user_id) THEN
   RAISE EXCEPTION 'authorization subject is immutable' USING ERRCODE='23514'; END IF;
 ELSIF TG_TABLE_NAME='auth_sessions' THEN
  IF ROW(NEW.session_id,NEW.main_epoch,NEW.user_id) IS DISTINCT FROM ROW(OLD.session_id,OLD.main_epoch,OLD.user_id) THEN
   RAISE EXCEPTION 'session subject is immutable' USING ERRCODE='23514'; END IF;
 ELSIF TG_TABLE_NAME='auth_grants' THEN
  IF ROW(NEW.main_epoch,NEW.user_id,NEW.site_id,NEW.source_epoch) IS DISTINCT FROM ROW(OLD.main_epoch,OLD.user_id,OLD.site_id,OLD.source_epoch) THEN
   RAISE EXCEPTION 'grant scope is immutable' USING ERRCODE='23514'; END IF;
 END IF;
 RETURN NEW;
END $auth$;
CREATE TRIGGER auth_principal_revision BEFORE INSERT OR UPDATE OR DELETE ON site_usage.auth_principals
 FOR EACH ROW EXECUTE FUNCTION site_usage.guard_auth_revision();
CREATE TRIGGER auth_session_revision BEFORE INSERT OR UPDATE OR DELETE ON site_usage.auth_sessions
 FOR EACH ROW EXECUTE FUNCTION site_usage.guard_auth_revision();
CREATE TRIGGER auth_grant_revision BEFORE INSERT OR UPDATE OR DELETE ON site_usage.auth_grants
 FOR EACH ROW EXECUTE FUNCTION site_usage.guard_auth_revision();
REVOKE ALL ON site_usage.auth_principals,site_usage.auth_sessions,site_usage.auth_grants FROM PUBLIC;
REVOKE ALL ON FUNCTION site_usage.guard_auth_revision() FROM PUBLIC;
