-- Discovery is independent of source/Dynamo cursors and business coverage.
CREATE TABLE site_usage.scan_state (
 site_id text COLLATE "C" NOT NULL, source_epoch bigint NOT NULL,
 binding_id text COLLATE "C" NOT NULL,
 revision bigint NOT NULL DEFAULT 1 CHECK(revision>0),
 round bigint NOT NULL DEFAULT 1 CHECK(round>0),
 continuation text COLLATE "C" NOT NULL DEFAULT '' CHECK(octet_length(continuation)<=4096),
 last_complete_round bigint NOT NULL DEFAULT 0 CHECK(last_complete_round>=0 AND last_complete_round<round),
 last_complete_at timestamptz,
 updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(site_id,source_epoch,binding_id),
 FOREIGN KEY(site_id,source_epoch,binding_id) REFERENCES site_usage.bindings ON DELETE RESTRICT,
 CHECK((last_complete_round=0 AND last_complete_at IS NULL) OR (last_complete_round>0 AND last_complete_at IS NOT NULL AND isfinite(last_complete_at)))
);
CREATE TABLE site_usage.ingest_jobs (
 site_id text COLLATE "C" NOT NULL, source_epoch bigint NOT NULL,
 binding_id text COLLATE "C" NOT NULL,
 object_key text COLLATE "C" NOT NULL CHECK(octet_length(object_key) BETWEEN 1 AND 2048),
 object_version text CHECK(object_version IS NULL OR octet_length(object_version) BETWEEN 1 AND 1024),
 size bigint NOT NULL CHECK(size>=0), etag text NOT NULL CHECK(octet_length(etag)<=1024),
 modified_at timestamptz NOT NULL CHECK(isfinite(modified_at)),
 observation_rev bigint NOT NULL DEFAULT 1 CHECK(observation_rev>0),
 state text NOT NULL CHECK(state IN ('pending','in_flight','retry','imported','quarantined')),
 attempt bigint NOT NULL DEFAULT 0 CHECK(attempt>=0), next_retry timestamptz,
 error_kind text CHECK(error_kind IS NULL OR error_kind ~ '^[a-z_]{1,64}$'),
 evidence_ref text,
 first_seen_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 last_seen_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(site_id,source_epoch,binding_id,object_key),
 FOREIGN KEY(site_id,source_epoch,binding_id) REFERENCES site_usage.scan_state ON DELETE RESTRICT,
 CHECK(next_retry IS NULL OR isfinite(next_retry))
);
CREATE INDEX ingest_jobs_due ON site_usage.ingest_jobs(site_id,source_epoch,state,next_retry,binding_id,object_key);
CREATE TABLE site_usage.scan_pages (
 site_id text COLLATE "C" NOT NULL, source_epoch bigint NOT NULL,
 binding_id text COLLATE "C" NOT NULL, expected_revision bigint NOT NULL CHECK(expected_revision>0),
 body_digest bytea NOT NULL CHECK(octet_length(body_digest)=32),
 result jsonb NOT NULL CHECK(jsonb_typeof(result)='object'),
 committed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(site_id,source_epoch,binding_id,expected_revision),
 FOREIGN KEY(site_id,source_epoch,binding_id) REFERENCES site_usage.scan_state ON DELETE RESTRICT
);
CREATE TRIGGER scan_page_permanent BEFORE UPDATE OR DELETE ON site_usage.scan_pages
 FOR EACH ROW EXECUTE FUNCTION site_usage.guard_permanent_row();

CREATE FUNCTION site_usage.guard_scan_identity() RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog AS $scan$
 BEGIN
 IF TG_OP='DELETE' THEN RAISE EXCEPTION 'scan history permanent' USING ERRCODE='23514'; END IF;
 IF ROW(NEW.site_id,NEW.source_epoch,NEW.binding_id) IS DISTINCT FROM ROW(OLD.site_id,OLD.source_epoch,OLD.binding_id) THEN
 RAISE EXCEPTION 'scan identity immutable' USING ERRCODE='23514'; END IF;
 IF TG_TABLE_NAME='scan_state' THEN
  IF NEW.revision<>OLD.revision+1 OR NEW.round<OLD.round OR NEW.round>OLD.round+1 OR NEW.last_complete_round<OLD.last_complete_round THEN
  RAISE EXCEPTION 'scan progression invalid' USING ERRCODE='23514'; END IF;
 ELSIF ROW(NEW.object_key,NEW.first_seen_at) IS DISTINCT FROM ROW(OLD.object_key,OLD.first_seen_at)
  OR NEW.observation_rev<OLD.observation_rev THEN
  RAISE EXCEPTION 'job identity immutable' USING ERRCODE='23514'; END IF;
 RETURN NEW;
 END $scan$;
CREATE TRIGGER scan_state_guard BEFORE UPDATE OR DELETE ON site_usage.scan_state
 FOR EACH ROW EXECUTE FUNCTION site_usage.guard_scan_identity();
CREATE TRIGGER ingest_job_guard BEFORE UPDATE OR DELETE ON site_usage.ingest_jobs
 FOR EACH ROW EXECUTE FUNCTION site_usage.guard_scan_identity();
ALTER TABLE site_usage.scan_state ENABLE ROW LEVEL SECURITY;
ALTER TABLE site_usage.scan_state FORCE ROW LEVEL SECURITY;
ALTER TABLE site_usage.ingest_jobs ENABLE ROW LEVEL SECURITY;
ALTER TABLE site_usage.ingest_jobs FORCE ROW LEVEL SECURITY;
ALTER TABLE site_usage.scan_pages ENABLE ROW LEVEL SECURITY;
ALTER TABLE site_usage.scan_pages FORCE ROW LEVEL SECURITY;
REVOKE ALL ON site_usage.scan_state,site_usage.ingest_jobs,site_usage.scan_pages FROM PUBLIC;
REVOKE ALL ON FUNCTION site_usage.guard_scan_identity() FROM PUBLIC;
