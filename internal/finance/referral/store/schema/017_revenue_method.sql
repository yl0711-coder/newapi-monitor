-- Add a distinct net-consumption revenue method; never reinterpret legacy paid.
-- Rebuild the one CHECK-constrained table and its dependent child atomically.
-- Foreign keys stay ON. All historical payloads, identifiers and heads survive.
CREATE TEMP TABLE tmp_v17_assignment AS SELECT * FROM ref_assignment_condition;
DROP TABLE ref_assignment_condition;
DROP TRIGGER ref_org_context_origin;
CREATE TABLE ref_timeline_interval_v17 (
 revision_id TEXT NOT NULL,kind TEXT NOT NULL,site_id TEXT NOT NULL,source_epoch TEXT NOT NULL,
 from_at INTEGER NOT NULL CHECK(typeof(from_at)='integer' AND from_at>0),
 until_at INTEGER NOT NULL CHECK(typeof(until_at)='integer' AND until_at>from_at AND until_at<=253402271999),
 org_id TEXT,agency_id TEXT REFERENCES ref_agency(id) ON DELETE RESTRICT,
 method TEXT,rate_bps INTEGER,policy_ref TEXT,agreement_ref TEXT,
 PRIMARY KEY(revision_id,from_at),
 FOREIGN KEY(revision_id,kind,site_id,source_epoch) REFERENCES ref_timeline_rev(id,kind,site_id,source_epoch) ON DELETE RESTRICT,
 FOREIGN KEY(org_id) REFERENCES ref_org(id) ON DELETE RESTRICT,
 CHECK((kind='membership' AND org_id IS NOT NULL AND agency_id IS NULL AND method IS NULL AND rate_bps IS NULL AND policy_ref IS NULL AND agreement_ref IS NULL) OR
 (kind='assignment' AND org_id IS NULL AND method IS NULL AND rate_bps IS NULL AND policy_ref IS NULL AND agreement_ref IS NOT NULL AND length(agreement_ref) BETWEEN 1 AND 160) OR
 (kind IN ('default','override') AND org_id IS NULL AND agency_id IS NULL AND method IS NOT NULL AND method IN ('paid','profit','revenue') AND typeof(rate_bps)='integer' AND rate_bps BETWEEN 0 AND 10000 AND policy_ref IS NOT NULL AND length(policy_ref) BETWEEN 1 AND 160 AND agreement_ref IS NOT NULL AND length(agreement_ref) BETWEEN 1 AND 160))
);
INSERT INTO ref_timeline_interval_v17 SELECT * FROM ref_timeline_interval;
DROP TABLE ref_timeline_interval;
ALTER TABLE ref_timeline_interval_v17 RENAME TO ref_timeline_interval;
CREATE INDEX ref_timeline_interval_lookup ON ref_timeline_interval(revision_id,from_at,until_at);
CREATE TRIGGER ref_timeline_interval_overlap BEFORE INSERT ON ref_timeline_interval
WHEN EXISTS(SELECT 1 FROM ref_timeline_interval WHERE revision_id=NEW.revision_id AND from_at<NEW.until_at AND NEW.from_at<until_at)
BEGIN SELECT RAISE(ABORT,'overlapping timeline intervals'); END;
CREATE TRIGGER ref_timeline_interval_sealed BEFORE INSERT ON ref_timeline_interval
WHEN (SELECT sealed FROM ref_timeline_rev WHERE id=NEW.revision_id)<>0
BEGIN SELECT RAISE(ABORT,'sealed timeline revision'); END;
CREATE TRIGGER ref_timeline_interval_no_update BEFORE UPDATE ON ref_timeline_interval BEGIN SELECT RAISE(ABORT,'immutable timeline interval'); END;
CREATE TRIGGER ref_timeline_interval_no_delete BEFORE DELETE ON ref_timeline_interval BEGIN SELECT RAISE(ABORT,'retain timeline interval'); END;
CREATE TABLE ref_assignment_condition (
 revision_id TEXT NOT NULL,from_at INTEGER NOT NULL,
 renumber_ref TEXT NOT NULL CHECK(length(renumber_ref) BETWEEN 1 AND 160),
 renewal_ref TEXT NOT NULL CHECK(length(renewal_ref) BETWEEN 1 AND 160),
 PRIMARY KEY(revision_id,from_at),
 FOREIGN KEY(revision_id,from_at) REFERENCES ref_timeline_interval(revision_id,from_at) ON DELETE RESTRICT
);
INSERT INTO ref_assignment_condition SELECT * FROM tmp_v17_assignment;
DROP TABLE tmp_v17_assignment;
CREATE TRIGGER ref_assignment_condition_sealed BEFORE INSERT ON ref_assignment_condition
WHEN NOT EXISTS(SELECT 1 FROM ref_timeline_rev WHERE id=NEW.revision_id AND kind='assignment' AND sealed=0)
BEGIN SELECT RAISE(ABORT,'invalid assignment conditions'); END;
CREATE TRIGGER ref_assignment_condition_fixed BEFORE UPDATE ON ref_assignment_condition BEGIN SELECT RAISE(ABORT,'immutable assignment conditions'); END;
CREATE TRIGGER ref_assignment_condition_retain BEFORE DELETE ON ref_assignment_condition BEGIN SELECT RAISE(ABORT,'retain assignment conditions'); END;
CREATE TRIGGER ref_org_context_origin BEFORE INSERT ON ref_org_context
WHEN (NEW.observation_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM ref_org_version v WHERE v.id=NEW.observation_id AND v.org_id=NEW.org_id AND v.site_id=NEW.site_id AND v.source_epoch=NEW.source_epoch AND v.sealed=1)) OR
 (NEW.assignment_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM ref_timeline_rev r JOIN ref_timeline_key k ON k.id=r.scope_id JOIN ref_timeline_approval a ON a.revision_id=r.id AND a.state='used' JOIN ref_timeline_interval i ON i.revision_id=r.id AND i.agency_id=NEW.agency_id WHERE r.id=NEW.assignment_id AND r.sealed=1 AND k.kind='assignment' AND k.org_id=NEW.org_id AND k.site_id=NEW.site_id AND k.source_epoch=NEW.source_epoch))
BEGIN SELECT RAISE(ABORT,'invalid organization context origin'); END;
UPDATE ref_control SET min_reader=17,min_writer=17 WHERE singleton=1;
CREATE INDEX ref_import_admission_business ON ref_import_admission(binding_id,agency_id,json_extract(payload,'$.ReceiptID'));
