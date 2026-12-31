-- Source identity and INTERNAL import consent do not authorize portal disclosure.
CREATE TABLE ref_source_binding (
 id TEXT PRIMARY KEY CHECK(length(id)=64),
 site_id TEXT NOT NULL,source_epoch TEXT NOT NULL,
 payload TEXT NOT NULL,payload_digest TEXT NOT NULL CHECK(length(payload_digest)=64),
 recorded_at INTEGER NOT NULL CHECK(typeof(recorded_at)='integer' AND recorded_at>0),
 UNIQUE(site_id,source_epoch)
);
CREATE TRIGGER ref_source_binding_no_update BEFORE UPDATE ON ref_source_binding
BEGIN SELECT RAISE(ABORT,'immutable source binding'); END;
CREATE TRIGGER ref_source_binding_no_delete BEFORE DELETE ON ref_source_binding
BEGIN SELECT RAISE(ABORT,'immutable source binding'); END;
CREATE TABLE ref_import_admission (
 id TEXT PRIMARY KEY CHECK(length(id)=64),
 binding_id TEXT NOT NULL REFERENCES ref_source_binding(id) ON DELETE RESTRICT,
 agency_id TEXT NOT NULL REFERENCES ref_agency(id) ON DELETE RESTRICT,
 approval_ref TEXT NOT NULL UNIQUE,
 payload TEXT NOT NULL,payload_digest TEXT NOT NULL CHECK(length(payload_digest)=64),
 recorded_at INTEGER NOT NULL CHECK(typeof(recorded_at)='integer' AND recorded_at>0)
);
CREATE TRIGGER ref_import_admission_no_update BEFORE UPDATE ON ref_import_admission
BEGIN SELECT RAISE(ABORT,'immutable import admission'); END;
CREATE TRIGGER ref_import_admission_no_delete BEFORE DELETE ON ref_import_admission
BEGIN SELECT RAISE(ABORT,'immutable import admission'); END;
CREATE TABLE ref_source_binding_revocation (
 binding_id TEXT PRIMARY KEY REFERENCES ref_source_binding(id) ON DELETE RESTRICT,
 evidence_ref TEXT NOT NULL,recorded_at INTEGER NOT NULL CHECK(recorded_at>0)
);
CREATE TRIGGER ref_source_binding_revocation_no_update BEFORE UPDATE ON ref_source_binding_revocation
BEGIN SELECT RAISE(ABORT,'immutable source revocation'); END;
CREATE TRIGGER ref_source_binding_revocation_no_delete BEFORE DELETE ON ref_source_binding_revocation
BEGIN SELECT RAISE(ABORT,'immutable source revocation'); END;
CREATE TABLE ref_import_admission_revocation (
 admission_id TEXT PRIMARY KEY REFERENCES ref_import_admission(id) ON DELETE RESTRICT,
 evidence_ref TEXT NOT NULL,recorded_at INTEGER NOT NULL CHECK(recorded_at>0)
);
CREATE TRIGGER ref_import_admission_revocation_no_update BEFORE UPDATE ON ref_import_admission_revocation
BEGIN SELECT RAISE(ABORT,'immutable import revocation'); END;
CREATE TRIGGER ref_import_admission_revocation_no_delete BEFORE DELETE ON ref_import_admission_revocation
BEGIN SELECT RAISE(ABORT,'immutable import revocation'); END;
CREATE TABLE ref_import_job_admission (
 job_id TEXT NOT NULL REFERENCES ref_job(id) ON DELETE RESTRICT,
 admission_id TEXT NOT NULL REFERENCES ref_import_admission(id) ON DELETE RESTRICT,
 PRIMARY KEY(job_id,admission_id)
);
CREATE TRIGGER ref_import_job_admission_no_update BEFORE UPDATE ON ref_import_job_admission
BEGIN SELECT RAISE(ABORT,'immutable job admission'); END;
CREATE TRIGGER ref_import_job_admission_no_delete BEFORE DELETE ON ref_import_job_admission
BEGIN SELECT RAISE(ABORT,'immutable job admission'); END;
