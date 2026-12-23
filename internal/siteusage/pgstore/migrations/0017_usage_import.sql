-- Raw source integers are immutable; aggregation performs NUMERIC sums later.
ALTER TABLE site_usage.hour_state DROP CONSTRAINT hour_state_hour_start_check;
ALTER TABLE site_usage.hour_state ADD CHECK(hour_start>=0 AND hour_start%3600=0);
ALTER TABLE site_usage.ingest_jobs ADD COLUMN claim_rev bigint NOT NULL DEFAULT 0 CHECK(claim_rev>=0),
 ADD COLUMN claim_term bigint CHECK(claim_term>0), ADD COLUMN claimed_at timestamptz;
CREATE TABLE site_usage.token_refs (
 site_id text COLLATE "C" NOT NULL,source_epoch bigint NOT NULL,token_id bigint NOT NULL CHECK(token_id>=0),
 PRIMARY KEY(site_id,source_epoch,token_id),
 FOREIGN KEY(site_id,source_epoch) REFERENCES site_usage.origins ON DELETE RESTRICT
);
CREATE TABLE site_usage.channel_refs (
 site_id text COLLATE "C" NOT NULL,source_epoch bigint NOT NULL,channel_id bigint NOT NULL CHECK(channel_id>=0),
 PRIMARY KEY(site_id,source_epoch,channel_id),
 FOREIGN KEY(site_id,source_epoch) REFERENCES site_usage.origins ON DELETE RESTRICT
);
CREATE TABLE site_usage.imports (
 site_id text COLLATE "C" NOT NULL,source_epoch bigint NOT NULL,
 batch_id text COLLATE "C" NOT NULL CHECK(batch_id ~ '^[0-9a-f]{64}$'),
 binding_id text COLLATE "C" NOT NULL,shard_id bigint NOT NULL,
 object_key text COLLATE "C" NOT NULL,object_version text,
 body_sha bytea NOT NULL CHECK(octet_length(body_sha)=32),
 from_cursor_digest bytea NOT NULL CHECK(octet_length(from_cursor_digest)=32),
 to_cursor_digest bytea NOT NULL CHECK(octet_length(to_cursor_digest)=32),
 schema_version bigint NOT NULL CHECK(schema_version=1),
 new_count bigint NOT NULL CHECK(new_count>=0),dup_count bigint NOT NULL CHECK(dup_count>=0),
 smoke_count bigint NOT NULL CHECK(smoke_count>=0),
 row_count bigint NOT NULL CHECK(row_count=new_count+dup_count AND row_count>=0 AND row_count+smoke_count<=500),
 committed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(site_id,source_epoch,batch_id),
 UNIQUE(site_id,source_epoch,binding_id,object_key),
 FOREIGN KEY(site_id,source_epoch,binding_id,shard_id) REFERENCES site_usage.binding_shards ON DELETE RESTRICT
);
CREATE TABLE site_usage.events (
 site_id text COLLATE "C" NOT NULL,source_epoch bigint NOT NULL,source_log_id bigint NOT NULL CHECK(source_log_id>0),
 first_batch_id text COLLATE "C" NOT NULL,fingerprint bytea NOT NULL CHECK(octet_length(fingerprint)=32),
 fingerprint_ver bigint NOT NULL CHECK(fingerprint_ver=1),ingested_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 schema_version bigint NOT NULL CHECK(schema_version=1),record_kind text NOT NULL CHECK(record_kind='usage'),
 created_at bigint NOT NULL CHECK(created_at>0),event_type text NOT NULL CHECK(event_type IN ('consume','refund')),
 user_id bigint NOT NULL,token_id bigint NOT NULL,channel_id bigint NOT NULL,
 channel_name text CHECK(channel_name IS NULL OR octet_length(channel_name)<=2048),
 group_name text COLLATE "C" NOT NULL CHECK(octet_length(group_name)<=256),
 model text COLLATE "C" NOT NULL CHECK(octet_length(model) BETWEEN 1 AND 256),
 request_id text NOT NULL CHECK(octet_length(request_id)<=256),quota bigint NOT NULL,
 prompt_tokens bigint NOT NULL CHECK(prompt_tokens>=0),completion_tokens bigint NOT NULL CHECK(completion_tokens>=0),
 cache_read_tokens bigint CHECK(cache_read_tokens>=0),cache_write_tokens bigint CHECK(cache_write_tokens>=0),
 PRIMARY KEY(site_id,source_epoch,source_log_id),
 FOREIGN KEY(site_id,source_epoch,first_batch_id) REFERENCES site_usage.imports ON DELETE RESTRICT,
 FOREIGN KEY(site_id,source_epoch,user_id) REFERENCES site_usage.accounts ON DELETE RESTRICT,
 FOREIGN KEY(site_id,source_epoch,token_id) REFERENCES site_usage.token_refs ON DELETE RESTRICT,
 FOREIGN KEY(site_id,source_epoch,channel_id) REFERENCES site_usage.channel_refs ON DELETE RESTRICT
);
CREATE INDEX events_time ON site_usage.events(site_id,source_epoch,created_at,source_log_id);
CREATE INDEX events_user_time ON site_usage.events(site_id,source_epoch,user_id,created_at,source_log_id);
CREATE TABLE site_usage.batch_hours (
 site_id text COLLATE "C" NOT NULL,source_epoch bigint NOT NULL,batch_id text COLLATE "C" NOT NULL,
 hour_start bigint NOT NULL CHECK(hour_start>=0 AND hour_start%3600=0),
 input_count bigint NOT NULL CHECK(input_count>0 AND input_count<=500),
 set_digest bytea NOT NULL CHECK(octet_length(set_digest)=32),
 PRIMARY KEY(site_id,source_epoch,batch_id,hour_start),
 FOREIGN KEY(site_id,source_epoch,batch_id) REFERENCES site_usage.imports ON DELETE RESTRICT
);
CREATE INDEX batch_hours_hour ON site_usage.batch_hours(site_id,source_epoch,hour_start,batch_id);
CREATE TABLE site_usage.ingest_conflicts (
 site_id text COLLATE "C" NOT NULL,source_epoch bigint NOT NULL,binding_id text COLLATE "C" NOT NULL,
 object_key text COLLATE "C" NOT NULL,body_sha bytea NOT NULL CHECK(octet_length(body_sha)=32),
 reason text NOT NULL CHECK(reason IN ('batch_conflict','event_conflict')),
 recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(site_id,source_epoch,binding_id,object_key,body_sha),
 FOREIGN KEY(site_id,source_epoch,binding_id,object_key) REFERENCES site_usage.ingest_jobs ON DELETE RESTRICT
);
CREATE TRIGGER token_ref_permanent BEFORE UPDATE OR DELETE ON site_usage.token_refs FOR EACH ROW EXECUTE FUNCTION site_usage.guard_permanent_row();
CREATE TRIGGER channel_ref_permanent BEFORE UPDATE OR DELETE ON site_usage.channel_refs FOR EACH ROW EXECUTE FUNCTION site_usage.guard_permanent_row();
CREATE TRIGGER import_permanent BEFORE UPDATE OR DELETE ON site_usage.imports FOR EACH ROW EXECUTE FUNCTION site_usage.guard_permanent_row();
CREATE TRIGGER event_permanent BEFORE UPDATE OR DELETE ON site_usage.events FOR EACH ROW EXECUTE FUNCTION site_usage.guard_permanent_row();
CREATE TRIGGER batch_hour_permanent BEFORE UPDATE OR DELETE ON site_usage.batch_hours FOR EACH ROW EXECUTE FUNCTION site_usage.guard_permanent_row();
CREATE TRIGGER ingest_conflict_permanent BEFORE UPDATE OR DELETE ON site_usage.ingest_conflicts FOR EACH ROW EXECUTE FUNCTION site_usage.guard_permanent_row();
ALTER TABLE site_usage.token_refs ENABLE ROW LEVEL SECURITY; ALTER TABLE site_usage.token_refs FORCE ROW LEVEL SECURITY;
ALTER TABLE site_usage.channel_refs ENABLE ROW LEVEL SECURITY; ALTER TABLE site_usage.channel_refs FORCE ROW LEVEL SECURITY;
ALTER TABLE site_usage.imports ENABLE ROW LEVEL SECURITY; ALTER TABLE site_usage.imports FORCE ROW LEVEL SECURITY;
ALTER TABLE site_usage.events ENABLE ROW LEVEL SECURITY; ALTER TABLE site_usage.events FORCE ROW LEVEL SECURITY;
ALTER TABLE site_usage.batch_hours ENABLE ROW LEVEL SECURITY; ALTER TABLE site_usage.batch_hours FORCE ROW LEVEL SECURITY;
ALTER TABLE site_usage.ingest_conflicts ENABLE ROW LEVEL SECURITY; ALTER TABLE site_usage.ingest_conflicts FORCE ROW LEVEL SECURITY;
REVOKE ALL ON site_usage.token_refs,site_usage.channel_refs,site_usage.imports,site_usage.events,site_usage.batch_hours,site_usage.ingest_conflicts FROM PUBLIC;
