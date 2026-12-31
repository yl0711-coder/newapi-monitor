CREATE TABLE ref_org (
 id TEXT PRIMARY KEY CHECK(length(id)=32),
 directory_epoch TEXT NOT NULL CHECK(length(directory_epoch) BETWEEN 1 AND 80),
 source_group_id INTEGER NOT NULL CHECK(typeof(source_group_id)='integer' AND source_group_id>0),
 name TEXT NOT NULL CHECK(length(name) BETWEEN 1 AND 128),
 snapshot_digest TEXT NOT NULL CHECK(length(snapshot_digest)=64),
 evidence_ref TEXT NOT NULL CHECK(length(evidence_ref) BETWEEN 1 AND 160),
 actor TEXT NOT NULL REFERENCES ref_staff(id) ON DELETE RESTRICT,
 recorded_at INTEGER NOT NULL CHECK(recorded_at>0),
 UNIQUE(directory_epoch,source_group_id)
);
CREATE TRIGGER ref_org_no_update BEFORE UPDATE ON ref_org BEGIN SELECT RAISE(ABORT,'immutable organization registration'); END;
CREATE TRIGGER ref_org_no_delete BEFORE DELETE ON ref_org BEGIN SELECT RAISE(ABORT,'retain organization identity'); END;
CREATE TABLE ref_timeline_key (
 id TEXT PRIMARY KEY CHECK(length(id)=32),
 kind TEXT NOT NULL CHECK(kind IN ('membership','assignment','default','override')),
 site_id TEXT NOT NULL,source_epoch TEXT NOT NULL,
 user_id INTEGER NOT NULL CHECK(typeof(user_id)='integer' AND user_id>=0),
 org_id TEXT,agency_id TEXT REFERENCES ref_agency(id) ON DELETE RESTRICT,
 FOREIGN KEY(org_id) REFERENCES ref_org(id) ON DELETE RESTRICT,
 UNIQUE(id,kind,site_id,source_epoch),
 CHECK((kind='membership' AND user_id>0 AND org_id IS NULL AND agency_id IS NULL) OR
 (kind='assignment' AND user_id=0 AND org_id IS NOT NULL AND agency_id IS NULL) OR
 (kind='default' AND user_id=0 AND org_id IS NULL AND agency_id IS NOT NULL) OR
 (kind='override' AND user_id=0 AND org_id IS NOT NULL AND agency_id IS NOT NULL))
);
CREATE UNIQUE INDEX ref_membership_key ON ref_timeline_key(site_id,source_epoch,user_id) WHERE kind='membership';
CREATE UNIQUE INDEX ref_assignment_key ON ref_timeline_key(site_id,source_epoch,org_id) WHERE kind='assignment';
CREATE UNIQUE INDEX ref_default_key ON ref_timeline_key(site_id,source_epoch,agency_id) WHERE kind='default';
CREATE UNIQUE INDEX ref_override_key ON ref_timeline_key(site_id,source_epoch,org_id,agency_id) WHERE kind='override';
CREATE TRIGGER ref_timeline_key_no_update BEFORE UPDATE ON ref_timeline_key BEGIN SELECT RAISE(ABORT,'immutable timeline identity'); END;
CREATE TRIGGER ref_timeline_key_no_delete BEFORE DELETE ON ref_timeline_key BEGIN SELECT RAISE(ABORT,'retain timeline identity'); END;
CREATE TABLE ref_timeline_rev (
 id TEXT PRIMARY KEY CHECK(length(id)=32),scope_id TEXT NOT NULL,
 kind TEXT NOT NULL,site_id TEXT NOT NULL,source_epoch TEXT NOT NULL,
 revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>0),
 base_revision INTEGER NOT NULL CHECK(typeof(base_revision)='integer' AND base_revision>=0),
 previous_id TEXT,
 actor TEXT NOT NULL REFERENCES ref_staff(id) ON DELETE RESTRICT,person_id TEXT NOT NULL,
 evidence_ref TEXT NOT NULL CHECK(length(evidence_ref) BETWEEN 1 AND 160),
 reason TEXT NOT NULL CHECK(length(reason) BETWEEN 1 AND 500),recorded_at INTEGER NOT NULL CHECK(recorded_at>0),
 payload_digest TEXT NOT NULL CHECK(length(payload_digest)=64),sealed INTEGER NOT NULL CHECK(sealed IN (0,1)),
 UNIQUE(scope_id,revision),UNIQUE(scope_id,id),UNIQUE(id,kind,site_id,source_epoch),
 FOREIGN KEY(scope_id,kind,site_id,source_epoch) REFERENCES ref_timeline_key(id,kind,site_id,source_epoch) ON DELETE RESTRICT,
 FOREIGN KEY(scope_id,previous_id) REFERENCES ref_timeline_rev(scope_id,id) ON DELETE RESTRICT,
 CHECK((base_revision=0 AND previous_id IS NULL) OR (base_revision>0 AND previous_id IS NOT NULL))
);
CREATE TABLE ref_timeline_interval (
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
 (kind IN ('default','override') AND org_id IS NULL AND agency_id IS NULL AND method IS NOT NULL AND method IN ('paid','profit') AND typeof(rate_bps)='integer' AND rate_bps BETWEEN 0 AND 10000 AND policy_ref IS NOT NULL AND length(policy_ref) BETWEEN 1 AND 160 AND agreement_ref IS NOT NULL AND length(agreement_ref) BETWEEN 1 AND 160))
);
CREATE INDEX ref_timeline_interval_lookup ON ref_timeline_interval(revision_id,from_at,until_at);
CREATE TRIGGER ref_timeline_interval_overlap BEFORE INSERT ON ref_timeline_interval
WHEN EXISTS(SELECT 1 FROM ref_timeline_interval WHERE revision_id=NEW.revision_id AND from_at<NEW.until_at AND NEW.from_at<until_at)
BEGIN SELECT RAISE(ABORT,'overlapping timeline intervals'); END;
CREATE TRIGGER ref_timeline_interval_sealed BEFORE INSERT ON ref_timeline_interval
WHEN (SELECT sealed FROM ref_timeline_rev WHERE id=NEW.revision_id)<>0
BEGIN SELECT RAISE(ABORT,'sealed timeline revision'); END;
CREATE TRIGGER ref_timeline_interval_no_update BEFORE UPDATE ON ref_timeline_interval BEGIN SELECT RAISE(ABORT,'immutable timeline interval'); END;
CREATE TRIGGER ref_timeline_interval_no_delete BEFORE DELETE ON ref_timeline_interval BEGIN SELECT RAISE(ABORT,'retain timeline interval'); END;
CREATE TRIGGER ref_timeline_rev_seal BEFORE UPDATE ON ref_timeline_rev
WHEN OLD.sealed<>0 OR NEW.sealed<>1 OR NEW.id<>OLD.id OR NEW.scope_id<>OLD.scope_id OR NEW.kind<>OLD.kind OR NEW.site_id<>OLD.site_id OR NEW.source_epoch<>OLD.source_epoch OR NEW.revision<>OLD.revision OR NEW.base_revision<>OLD.base_revision OR NEW.previous_id IS NOT OLD.previous_id OR NEW.actor<>OLD.actor OR NEW.person_id<>OLD.person_id OR NEW.evidence_ref<>OLD.evidence_ref OR NEW.reason<>OLD.reason OR NEW.recorded_at<>OLD.recorded_at OR NEW.payload_digest<>OLD.payload_digest
BEGIN SELECT RAISE(ABORT,'immutable timeline revision'); END;
CREATE TRIGGER ref_timeline_rev_no_delete BEFORE DELETE ON ref_timeline_rev BEGIN SELECT RAISE(ABORT,'retain timeline revision'); END;
CREATE TABLE ref_timeline_head (
 scope_id TEXT PRIMARY KEY REFERENCES ref_timeline_key(id) ON DELETE RESTRICT,
 revision_id TEXT NOT NULL,FOREIGN KEY(scope_id,revision_id) REFERENCES ref_timeline_rev(scope_id,id) ON DELETE RESTRICT
);
CREATE TRIGGER ref_timeline_head_sealed_insert BEFORE INSERT ON ref_timeline_head
WHEN NOT EXISTS(SELECT 1 FROM ref_timeline_rev r JOIN ref_timeline_approval a ON a.revision_id=r.id AND a.state='used' WHERE r.id=NEW.revision_id AND r.scope_id=NEW.scope_id AND r.sealed=1 AND r.base_revision=0 AND r.previous_id IS NULL)
BEGIN SELECT RAISE(ABORT,'unapproved or noninitial head'); END;
CREATE TRIGGER ref_timeline_head_sealed_update BEFORE UPDATE ON ref_timeline_head
WHEN NEW.scope_id<>OLD.scope_id OR NOT EXISTS(SELECT 1 FROM ref_timeline_rev r JOIN ref_timeline_approval a ON a.revision_id=r.id AND a.state='used' JOIN ref_timeline_rev old ON old.id=OLD.revision_id AND old.scope_id=OLD.scope_id WHERE r.id=NEW.revision_id AND r.scope_id=NEW.scope_id AND r.sealed=1 AND r.revision>old.revision AND r.base_revision=old.revision AND r.previous_id=old.id)
BEGIN SELECT RAISE(ABORT,'invalid head'); END;
CREATE TRIGGER ref_timeline_head_no_delete BEFORE DELETE ON ref_timeline_head BEGIN SELECT RAISE(ABORT,'retain timeline head'); END;
CREATE TABLE ref_timeline_approval (
 revision_id TEXT PRIMARY KEY REFERENCES ref_timeline_rev(id) ON DELETE RESTRICT,
 approver_id TEXT NOT NULL REFERENCES ref_staff(id) ON DELETE RESTRICT,person_id TEXT NOT NULL,
 grant_revision INTEGER NOT NULL CHECK(grant_revision>0),credential_revision INTEGER NOT NULL CHECK(credential_revision>0),authority_version INTEGER NOT NULL CHECK(authority_version>0),
 recovery_id TEXT NOT NULL,evidence_ref TEXT NOT NULL CHECK(length(evidence_ref) BETWEEN 1 AND 160),
 state TEXT NOT NULL CHECK(state IN ('approved','used','revoked'))
);
CREATE TRIGGER ref_timeline_approval_fixed BEFORE UPDATE ON ref_timeline_approval
WHEN NEW.revision_id<>OLD.revision_id OR NEW.approver_id<>OLD.approver_id OR NEW.person_id<>OLD.person_id OR NEW.grant_revision<>OLD.grant_revision OR NEW.credential_revision<>OLD.credential_revision OR NEW.authority_version<>OLD.authority_version OR NEW.recovery_id<>OLD.recovery_id OR NEW.evidence_ref<>OLD.evidence_ref OR OLD.state<>'approved' OR NEW.state NOT IN ('used','revoked')
BEGIN SELECT RAISE(ABORT,'immutable timeline approval'); END;
CREATE TRIGGER ref_timeline_approval_independent BEFORE INSERT ON ref_timeline_approval
WHEN NEW.state<>'approved' OR NOT EXISTS(SELECT 1 FROM ref_timeline_rev r WHERE r.id=NEW.revision_id AND r.sealed=1 AND r.person_id<>NEW.person_id)
BEGIN SELECT RAISE(ABORT,'unsealed or self-approved revision'); END;
CREATE TRIGGER ref_timeline_approval_no_delete BEFORE DELETE ON ref_timeline_approval BEGIN SELECT RAISE(ABORT,'retain timeline approval'); END;
UPDATE ref_control SET min_reader=8,min_writer=8 WHERE singleton=1;
