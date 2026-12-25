CREATE TABLE ref_control (
    singleton INTEGER PRIMARY KEY CHECK(singleton=1),
    database_id TEXT NOT NULL UNIQUE CHECK(length(database_id)=32),
    environment TEXT NOT NULL CHECK(environment IN ('synthetic','real')),
    recovery_epoch INTEGER NOT NULL CHECK(typeof(recovery_epoch)='integer' AND recovery_epoch>0),
    min_reader INTEGER NOT NULL CHECK(min_reader>0),
    min_writer INTEGER NOT NULL CHECK(min_writer>0)
);
CREATE TABLE ref_schema_migration (
    version INTEGER PRIMARY KEY CHECK(version>0),
    digest TEXT NOT NULL CHECK(length(digest)=64),
    applied_at INTEGER NOT NULL CHECK(applied_at>0)
);
CREATE TABLE ref_audit (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    actor TEXT NOT NULL CHECK(length(actor) BETWEEN 1 AND 160),
    action TEXT NOT NULL CHECK(length(action) BETWEEN 1 AND 80),
    resource TEXT NOT NULL CHECK(length(resource) BETWEEN 1 AND 160),
    reason TEXT NOT NULL CHECK(length(reason) BETWEEN 1 AND 500),
    occurred_at INTEGER NOT NULL CHECK(typeof(occurred_at)='integer' AND occurred_at>0)
);
CREATE TRIGGER ref_audit_no_update BEFORE UPDATE ON ref_audit
BEGIN SELECT RAISE(ABORT,'immutable audit'); END;
CREATE TRIGGER ref_audit_no_delete BEFORE DELETE ON ref_audit
BEGIN SELECT RAISE(ABORT,'immutable audit'); END;
CREATE INDEX ref_audit_object ON ref_audit(resource,occurred_at,seq);
CREATE TABLE ref_dedup (
    actor TEXT NOT NULL,
    action TEXT NOT NULL,
    key TEXT NOT NULL,
    request_digest TEXT NOT NULL CHECK(length(request_digest)=64),
    result_ref TEXT NOT NULL CHECK(length(result_ref) BETWEEN 1 AND 160),
    audit_seq INTEGER NOT NULL REFERENCES ref_audit(seq) ON DELETE RESTRICT,
    PRIMARY KEY(actor,action,key)
);
CREATE TRIGGER ref_dedup_no_update BEFORE UPDATE ON ref_dedup
BEGIN SELECT RAISE(ABORT,'immutable command'); END;
CREATE TRIGGER ref_dedup_no_delete BEFORE DELETE ON ref_dedup
BEGIN SELECT RAISE(ABORT,'immutable command'); END;
CREATE TABLE ref_engine_lock (
    site_id TEXT NOT NULL CHECK(length(site_id) BETWEEN 1 AND 80),
    source_epoch TEXT NOT NULL CHECK(length(source_epoch) BETWEEN 1 AND 80),
    original_month TEXT NOT NULL CHECK(length(original_month)=7),
    engine TEXT NOT NULL CHECK(engine IN ('legacy','referral','frozen')),
    proof_ref TEXT NOT NULL CHECK(length(proof_ref) BETWEEN 1 AND 160),
    revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>0),
    PRIMARY KEY(site_id,source_epoch,original_month)
);
CREATE TABLE ref_job (
    id TEXT PRIMARY KEY CHECK(length(id)=32),
    action TEXT NOT NULL,
    scope TEXT NOT NULL,
    input_digest TEXT NOT NULL CHECK(length(input_digest)=64),
    state TEXT NOT NULL CHECK(state IN ('ready','running','staged','accepted','retry_wait','quarantined','reconcile','cancelled')),
    fence INTEGER NOT NULL DEFAULT 0 CHECK(typeof(fence)='integer' AND fence>=0),
    owner TEXT NOT NULL DEFAULT '',
    lease_until INTEGER NOT NULL DEFAULT 0 CHECK(typeof(lease_until)='integer' AND lease_until>=0),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK(typeof(attempts)='integer' AND attempts BETWEEN 0 AND 3),
    next_at INTEGER NOT NULL DEFAULT 0 CHECK(typeof(next_at)='integer' AND next_at>=0),
    checkpoint TEXT NOT NULL DEFAULT '' CHECK(length(checkpoint)<=4096),
    result_ref TEXT NOT NULL DEFAULT '',
    created_at INTEGER NOT NULL CHECK(typeof(created_at)='integer' AND created_at>0),
    completed_at INTEGER CHECK(completed_at IS NULL OR (typeof(completed_at)='integer' AND completed_at>0)),
    UNIQUE(action,scope,input_digest),
    CHECK((state IN ('running','staged') AND owner<>'' AND lease_until>0) OR
          (state NOT IN ('running','staged') AND owner='' AND lease_until=0)),
    CHECK((state='accepted' AND length(result_ref)>0 AND completed_at IS NOT NULL) OR
          (state<>'accepted' AND completed_at IS NULL AND result_ref=''))
);
CREATE INDEX ref_job_dispatch ON ref_job(state,next_at,created_at,id);
CREATE TRIGGER ref_job_accepted_immutable BEFORE UPDATE ON ref_job
WHEN OLD.state='accepted' BEGIN SELECT RAISE(ABORT,'immutable completion'); END;
