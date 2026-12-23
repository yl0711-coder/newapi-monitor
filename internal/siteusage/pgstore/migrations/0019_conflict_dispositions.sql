-- A permanent content conflict is not the same as its current disposition.
-- A new claim encountering the same evidence must revoke again; one claim's
-- transaction/replay must never increment revisions twice.
CREATE TABLE site_usage.conflict_dispositions (
 site_id text COLLATE "C" NOT NULL, source_epoch bigint NOT NULL,
 binding_id text COLLATE "C" NOT NULL, object_key text COLLATE "C" NOT NULL,
 claim_rev bigint NOT NULL CHECK(claim_rev>0),
 observation_rev bigint NOT NULL CHECK(observation_rev>0),
 body_sha bytea NOT NULL CHECK(octet_length(body_sha)=32),
 recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(site_id,source_epoch,binding_id,object_key,claim_rev),
 FOREIGN KEY(site_id,source_epoch,binding_id,object_key,body_sha)
 REFERENCES site_usage.ingest_conflicts ON DELETE RESTRICT
);
CREATE TRIGGER conflict_disposition_permanent BEFORE UPDATE OR DELETE ON site_usage.conflict_dispositions
 FOR EACH ROW EXECUTE FUNCTION site_usage.guard_permanent_row();
ALTER TABLE site_usage.conflict_dispositions ENABLE ROW LEVEL SECURITY;
ALTER TABLE site_usage.conflict_dispositions FORCE ROW LEVEL SECURITY;
REVOKE ALL ON site_usage.conflict_dispositions FROM PUBLIC;
