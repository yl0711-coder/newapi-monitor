CREATE TABLE ref_calc_trial (
 id TEXT PRIMARY KEY CHECK(length(id)=32),
 site_id TEXT NOT NULL,source_epoch TEXT NOT NULL,
 agency_id TEXT NOT NULL REFERENCES ref_agency(id) ON DELETE RESTRICT,
 org_id TEXT NOT NULL REFERENCES ref_org(id) ON DELETE RESTRICT,
 batch_id TEXT NOT NULL REFERENCES ref_source_acceptance(batch_id) ON DELETE RESTRICT,
 input_digest TEXT NOT NULL UNIQUE CHECK(length(input_digest)=64),
 dependency_digest TEXT NOT NULL CHECK(length(dependency_digest)=64),
 payload TEXT NOT NULL,
 created_at INTEGER NOT NULL CHECK(created_at>0)
);
CREATE INDEX ref_calc_trial_scope ON ref_calc_trial(site_id,source_epoch,agency_id,org_id,id);
CREATE TRIGGER ref_calc_trial_fixed BEFORE UPDATE ON ref_calc_trial BEGIN SELECT RAISE(ABORT,'immutable trial'); END;
CREATE TRIGGER ref_calc_trial_retain BEFORE DELETE ON ref_calc_trial BEGIN SELECT RAISE(ABORT,'retain trial'); END;
UPDATE ref_control SET min_reader=12,min_writer=12 WHERE singleton=1;
