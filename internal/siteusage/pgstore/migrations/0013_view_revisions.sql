CREATE TABLE site_usage.view_state (
 site_id text COLLATE "C" NOT NULL, source_epoch bigint NOT NULL,
 control_rev bigint NOT NULL DEFAULT 1 CHECK(control_rev>0),
 visibility_rev bigint NOT NULL DEFAULT 1 CHECK(visibility_rev>0),
 directory_revoke_rev bigint NOT NULL DEFAULT 1 CHECK(directory_revoke_rev>0),
 revoke_rev bigint NOT NULL DEFAULT 1 CHECK(revoke_rev>0),
 recovery_rev bigint NOT NULL DEFAULT 1 CHECK(recovery_rev>0),
 blocked_reason text CHECK(blocked_reason ~ '^[A-Za-z0-9_-]{1,128}$'),
 PRIMARY KEY(site_id,source_epoch),
 FOREIGN KEY(site_id,source_epoch) REFERENCES site_usage.origins ON DELETE RESTRICT
);
CREATE TABLE site_usage.view_revisions (
 site_id text COLLATE "C" NOT NULL, source_epoch bigint NOT NULL,
 command_id text COLLATE "C" NOT NULL CHECK(command_id ~ '^[A-Za-z0-9_-]{1,128}$'),
 body_digest bytea NOT NULL CHECK(octet_length(body_digest)=32),
 action text NOT NULL CHECK(action IN ('global','directory','recovery','block','unblock')),
 owner_ref text NOT NULL CHECK(owner_ref ~ '^[A-Za-z0-9_-]{1,128}$'),
 approval_ref text NOT NULL CHECK(octet_length(approval_ref) BETWEEN 1 AND 256),
 actor name NOT NULL DEFAULT session_user,
 result jsonb NOT NULL CHECK(jsonb_typeof(result)='object'),
 recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(site_id,source_epoch,command_id),
 FOREIGN KEY(site_id,source_epoch) REFERENCES site_usage.view_state ON DELETE RESTRICT
);
CREATE TRIGGER view_revision_permanent BEFORE UPDATE OR DELETE ON site_usage.view_revisions
 FOR EACH ROW EXECUTE FUNCTION site_usage.guard_permanent_row();
CREATE FUNCTION site_usage.guard_view_state() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $view$
 BEGIN
 IF TG_OP='DELETE' THEN RAISE EXCEPTION 'view state is permanent' USING ERRCODE='23514'; END IF;
 IF ROW(NEW.site_id,NEW.source_epoch) IS DISTINCT FROM ROW(OLD.site_id,OLD.source_epoch)
 OR NEW.control_rev<OLD.control_rev OR NEW.visibility_rev<OLD.visibility_rev
 OR NEW.directory_revoke_rev<OLD.directory_revoke_rev OR NEW.revoke_rev<OLD.revoke_rev OR NEW.recovery_rev<OLD.recovery_rev THEN
  RAISE EXCEPTION 'view revision cannot regress' USING ERRCODE='23514'; END IF;
 IF NEW.control_rev=OLD.control_rev THEN
  IF ROW(NEW.directory_revoke_rev,NEW.revoke_rev,NEW.recovery_rev,NEW.blocked_reason)
   IS DISTINCT FROM ROW(OLD.directory_revoke_rev,OLD.revoke_rev,OLD.recovery_rev,OLD.blocked_reason)
   OR NEW.visibility_rev::numeric>OLD.visibility_rev::numeric+1 THEN
   RAISE EXCEPTION 'ordinary publication cannot change revocation' USING ERRCODE='23514'; END IF;
 ELSE
  IF NEW.control_rev::numeric<>OLD.control_rev::numeric+1 OR NEW.visibility_rev<>OLD.visibility_rev
   OR NEW.directory_revoke_rev::numeric>OLD.directory_revoke_rev::numeric+1
   OR NEW.revoke_rev::numeric>OLD.revoke_rev::numeric+1 OR NEW.recovery_rev::numeric>OLD.recovery_rev::numeric+1
   OR ((NEW.directory_revoke_rev<>OLD.directory_revoke_rev)::int+(NEW.revoke_rev<>OLD.revoke_rev)::int+(NEW.recovery_rev<>OLD.recovery_rev)::int)<>1
   OR NEW.blocked_reason IS DISTINCT FROM OLD.blocked_reason AND NEW.revoke_rev=OLD.revoke_rev THEN
   RAISE EXCEPTION 'invalid view control transition' USING ERRCODE='23514'; END IF;
 END IF;
 RETURN NEW;
 END $view$;
CREATE TRIGGER guard_view_state BEFORE UPDATE OR DELETE ON site_usage.view_state FOR EACH ROW EXECUTE FUNCTION site_usage.guard_view_state();

-- Future execution ledger only. PlanGC itself is read-only and never inserts
-- a run, takes a write lease or sets a purge marker.
CREATE TABLE site_usage.gc_runs (
 site_id text COLLATE "C" NOT NULL, source_epoch bigint NOT NULL,
 run_id text COLLATE "C" NOT NULL CHECK(run_id ~ '^[A-Za-z0-9_-]{1,128}$'),
 dry_run boolean NOT NULL,
 policy_rev text NOT NULL CHECK(policy_rev ~ '^[A-Za-z0-9_-]{1,128}$'),
 approval_ref text,
 started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 finished_at timestamptz,
 candidates bigint NOT NULL DEFAULT 0 CHECK(candidates>=0),
 skipped bigint NOT NULL DEFAULT 0 CHECK(skipped>=0),
 deleted_rows bigint NOT NULL DEFAULT 0 CHECK(deleted_rows>=0),
 reasons jsonb NOT NULL DEFAULT '{}' CHECK(jsonb_typeof(reasons)='object'),
 state text NOT NULL DEFAULT 'planned' CHECK(state IN ('planned','running','paused','complete','failed')),
 resume_key jsonb CHECK(resume_key IS NULL OR jsonb_typeof(resume_key)='object'),
 audit_digest bytea CHECK(audit_digest IS NULL OR octet_length(audit_digest)=32),
 PRIMARY KEY(site_id,source_epoch,run_id),
 FOREIGN KEY(site_id,source_epoch) REFERENCES site_usage.origins ON DELETE RESTRICT,
 CHECK(NOT dry_run OR deleted_rows=0),
 CHECK(dry_run OR approval_ref IS NOT NULL AND octet_length(approval_ref) BETWEEN 1 AND 256),
 CHECK(finished_at IS NULL OR isfinite(finished_at) AND finished_at>=started_at)
);
REVOKE ALL ON site_usage.view_state,site_usage.view_revisions,site_usage.gc_runs FROM PUBLIC;
REVOKE ALL ON FUNCTION site_usage.guard_view_state() FROM PUBLIC;
