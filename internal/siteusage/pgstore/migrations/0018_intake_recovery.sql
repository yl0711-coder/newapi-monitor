-- Local candidate only. Verification history is not a business coverage proof.
ALTER TABLE site_usage.ingest_jobs ADD COLUMN verified_at timestamptz
 CHECK(verified_at IS NULL OR isfinite(verified_at));
CREATE INDEX ingest_jobs_audit ON site_usage.ingest_jobs
 (site_id,source_epoch,binding_id,verified_at NULLS FIRST,object_key) WHERE state='imported';
CREATE INDEX ingest_jobs_pending ON site_usage.ingest_jobs
 (site_id,source_epoch,binding_id,first_seen_at,object_key) WHERE state IN ('pending','in_flight');
CREATE INDEX ingest_jobs_retry ON site_usage.ingest_jobs
 (site_id,source_epoch,binding_id,next_retry NULLS FIRST,object_key) WHERE state='retry';
CREATE TABLE site_usage.ingest_rejections (
 site_id text COLLATE "C" NOT NULL, source_epoch bigint NOT NULL,
 binding_id text COLLATE "C" NOT NULL, object_key text COLLATE "C" NOT NULL,
 observation_rev bigint NOT NULL CHECK(observation_rev>0),
 reason text NOT NULL CHECK(reason IN ('unexpected_object','invalid_archive')),
 observed_size bigint NOT NULL CHECK(observed_size>=0),
 observed_etag text NOT NULL CHECK(octet_length(observed_etag)<=1024),
 observed_modified_at timestamptz NOT NULL CHECK(isfinite(observed_modified_at)),
 rejected_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(site_id,source_epoch,binding_id,object_key,observation_rev),
 FOREIGN KEY(site_id,source_epoch,binding_id,object_key) REFERENCES site_usage.ingest_jobs ON DELETE RESTRICT
);
CREATE TRIGGER ingest_rejection_permanent BEFORE UPDATE OR DELETE ON site_usage.ingest_rejections
 FOR EACH ROW EXECUTE FUNCTION site_usage.guard_permanent_row();
ALTER TABLE site_usage.ingest_rejections ENABLE ROW LEVEL SECURITY;
ALTER TABLE site_usage.ingest_rejections FORCE ROW LEVEL SECURITY;
REVOKE ALL ON site_usage.ingest_rejections FROM PUBLIC;
