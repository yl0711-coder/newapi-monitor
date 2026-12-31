CREATE TABLE ref_org_context (
 org_id TEXT NOT NULL REFERENCES ref_org(id) ON DELETE RESTRICT,
 site_id TEXT NOT NULL,source_epoch TEXT NOT NULL,
 agency_id TEXT NOT NULL REFERENCES ref_agency(id) ON DELETE RESTRICT,
 evidence_ref TEXT NOT NULL CHECK(length(evidence_ref) BETWEEN 1 AND 160),
 observation_id TEXT REFERENCES ref_org_version(id) ON DELETE RESTRICT,
 assignment_id TEXT REFERENCES ref_timeline_rev(id) ON DELETE RESTRICT,
 PRIMARY KEY(org_id,site_id,source_epoch,agency_id),
 CHECK((observation_id IS NOT NULL AND assignment_id IS NULL) OR (observation_id IS NULL AND assignment_id IS NOT NULL))
);
CREATE INDEX ref_org_context_page ON ref_org_context(site_id,source_epoch,agency_id,org_id);
CREATE TRIGGER ref_org_context_fixed BEFORE UPDATE ON ref_org_context BEGIN SELECT RAISE(ABORT,'immutable organization context'); END;
CREATE TRIGGER ref_org_context_retain BEFORE DELETE ON ref_org_context BEGIN SELECT RAISE(ABORT,'retain organization context'); END;
CREATE TRIGGER ref_org_context_origin BEFORE INSERT ON ref_org_context
WHEN (NEW.observation_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM ref_org_version v WHERE v.id=NEW.observation_id AND v.org_id=NEW.org_id AND v.site_id=NEW.site_id AND v.source_epoch=NEW.source_epoch AND v.sealed=1)) OR
 (NEW.assignment_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM ref_timeline_rev r JOIN ref_timeline_key k ON k.id=r.scope_id JOIN ref_timeline_approval a ON a.revision_id=r.id AND a.state='used' JOIN ref_timeline_interval i ON i.revision_id=r.id AND i.agency_id=NEW.agency_id WHERE r.id=NEW.assignment_id AND r.sealed=1 AND k.kind='assignment' AND k.org_id=NEW.org_id AND k.site_id=NEW.site_id AND k.source_epoch=NEW.source_epoch))
BEGIN SELECT RAISE(ABORT,'invalid organization context origin'); END;
CREATE TABLE ref_org_version (
 id TEXT PRIMARY KEY CHECK(length(id)=32),org_id TEXT NOT NULL REFERENCES ref_org(id) ON DELETE RESTRICT,
 site_id TEXT NOT NULL,source_epoch TEXT NOT NULL,
 revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>0),
 previous_id TEXT,name TEXT NOT NULL,deleted INTEGER NOT NULL CHECK(deleted IN (0,1)),
 snapshot_digest TEXT NOT NULL CHECK(length(snapshot_digest)=64),
 observed_at INTEGER NOT NULL CHECK(observed_at>0),recorded_at INTEGER NOT NULL CHECK(recorded_at>0),
 actor TEXT NOT NULL REFERENCES ref_staff(id) ON DELETE RESTRICT,
 evidence_ref TEXT NOT NULL CHECK(length(evidence_ref) BETWEEN 1 AND 160),
 reason TEXT NOT NULL CHECK(length(reason) BETWEEN 1 AND 500),
 sealed INTEGER NOT NULL CHECK(sealed IN (0,1)),
 UNIQUE(org_id,site_id,source_epoch,revision),UNIQUE(org_id,site_id,source_epoch,id),
 CHECK((deleted=0 AND length(name) BETWEEN 1 AND 128) OR (deleted=1 AND name='')),
 CHECK((revision=1 AND previous_id IS NULL) OR (revision>1 AND previous_id IS NOT NULL)),
 FOREIGN KEY(org_id,site_id,source_epoch,previous_id) REFERENCES ref_org_version(org_id,site_id,source_epoch,id) ON DELETE RESTRICT
);
CREATE TABLE ref_org_member (
 version_id TEXT NOT NULL REFERENCES ref_org_version(id) ON DELETE RESTRICT,
 user_id INTEGER NOT NULL CHECK(typeof(user_id)='integer' AND user_id>0),
 PRIMARY KEY(version_id,user_id)
);
CREATE TRIGGER ref_org_member_sealed BEFORE INSERT ON ref_org_member
WHEN NOT EXISTS(SELECT 1 FROM ref_org_version WHERE id=NEW.version_id AND sealed=0 AND deleted=0)
BEGIN SELECT RAISE(ABORT,'sealed or retired directory observation'); END;
CREATE TRIGGER ref_org_member_fixed BEFORE UPDATE ON ref_org_member BEGIN SELECT RAISE(ABORT,'immutable observation member'); END;
CREATE TRIGGER ref_org_member_retain BEFORE DELETE ON ref_org_member BEGIN SELECT RAISE(ABORT,'retain observation member'); END;
CREATE TRIGGER ref_org_version_fixed BEFORE UPDATE ON ref_org_version
WHEN OLD.sealed<>0 OR NEW.sealed<>1 OR NEW.id<>OLD.id OR NEW.org_id<>OLD.org_id OR NEW.site_id<>OLD.site_id OR NEW.source_epoch<>OLD.source_epoch OR NEW.revision<>OLD.revision OR NEW.previous_id IS NOT OLD.previous_id OR NEW.name<>OLD.name OR NEW.deleted<>OLD.deleted OR NEW.snapshot_digest<>OLD.snapshot_digest OR NEW.observed_at<>OLD.observed_at OR NEW.recorded_at<>OLD.recorded_at OR NEW.actor<>OLD.actor OR NEW.evidence_ref<>OLD.evidence_ref OR NEW.reason<>OLD.reason
BEGIN SELECT RAISE(ABORT,'immutable observation'); END;
CREATE TRIGGER ref_org_version_retain BEFORE DELETE ON ref_org_version BEGIN SELECT RAISE(ABORT,'retain observation'); END;
CREATE TABLE ref_org_head (
 org_id TEXT NOT NULL,site_id TEXT NOT NULL,source_epoch TEXT NOT NULL,version_id TEXT NOT NULL,
 PRIMARY KEY(org_id,site_id,source_epoch),
 FOREIGN KEY(org_id,site_id,source_epoch,version_id) REFERENCES ref_org_version(org_id,site_id,source_epoch,id) ON DELETE RESTRICT
);
CREATE TRIGGER ref_org_head_first BEFORE INSERT ON ref_org_head
WHEN NOT EXISTS(SELECT 1 FROM ref_org_version WHERE id=NEW.version_id AND sealed=1 AND revision=1)
BEGIN SELECT RAISE(ABORT,'invalid first observation'); END;
CREATE TRIGGER ref_org_head_forward BEFORE UPDATE ON ref_org_head
WHEN NEW.org_id<>OLD.org_id OR NEW.site_id<>OLD.site_id OR NEW.source_epoch<>OLD.source_epoch OR NOT EXISTS(SELECT 1 FROM ref_org_version n JOIN ref_org_version old ON old.id=OLD.version_id WHERE n.id=NEW.version_id AND n.sealed=1 AND n.revision=old.revision+1 AND n.previous_id=old.id)
BEGIN SELECT RAISE(ABORT,'invalid observation transition'); END;
CREATE TRIGGER ref_org_head_retain BEFORE DELETE ON ref_org_head BEGIN SELECT RAISE(ABORT,'retain observation head'); END;
CREATE TABLE ref_timeline_org_ref (
 revision_id TEXT NOT NULL REFERENCES ref_timeline_rev(id) ON DELETE RESTRICT,
 org_id TEXT NOT NULL,site_id TEXT NOT NULL,source_epoch TEXT NOT NULL,version_id TEXT NOT NULL,
 PRIMARY KEY(revision_id,org_id),
 FOREIGN KEY(org_id,site_id,source_epoch,version_id) REFERENCES ref_org_version(org_id,site_id,source_epoch,id) ON DELETE RESTRICT
);
CREATE TRIGGER ref_timeline_org_ref_sealed BEFORE INSERT ON ref_timeline_org_ref
WHEN NOT EXISTS(SELECT 1 FROM ref_timeline_rev r JOIN ref_org_version v ON v.id=NEW.version_id AND v.sealed=1 WHERE r.id=NEW.revision_id AND r.sealed=0 AND r.site_id=NEW.site_id AND r.source_epoch=NEW.source_epoch)
BEGIN SELECT RAISE(ABORT,'invalid revision observation dependency'); END;
CREATE TRIGGER ref_timeline_org_ref_fixed BEFORE UPDATE ON ref_timeline_org_ref BEGIN SELECT RAISE(ABORT,'immutable observation dependency'); END;
CREATE TRIGGER ref_timeline_org_ref_retain BEFORE DELETE ON ref_timeline_org_ref BEGIN SELECT RAISE(ABORT,'retain observation dependency'); END;
CREATE TABLE ref_assignment_condition (
 revision_id TEXT NOT NULL,from_at INTEGER NOT NULL,
 renumber_ref TEXT NOT NULL CHECK(length(renumber_ref) BETWEEN 1 AND 160),
 renewal_ref TEXT NOT NULL CHECK(length(renewal_ref) BETWEEN 1 AND 160),
 PRIMARY KEY(revision_id,from_at),
 FOREIGN KEY(revision_id,from_at) REFERENCES ref_timeline_interval(revision_id,from_at) ON DELETE RESTRICT
);
CREATE TRIGGER ref_assignment_condition_sealed BEFORE INSERT ON ref_assignment_condition
WHEN NOT EXISTS(SELECT 1 FROM ref_timeline_rev WHERE id=NEW.revision_id AND kind='assignment' AND sealed=0)
BEGIN SELECT RAISE(ABORT,'invalid assignment conditions'); END;
CREATE TRIGGER ref_assignment_condition_fixed BEFORE UPDATE ON ref_assignment_condition BEGIN SELECT RAISE(ABORT,'immutable assignment conditions'); END;
CREATE TRIGGER ref_assignment_condition_retain BEFORE DELETE ON ref_assignment_condition BEGIN SELECT RAISE(ABORT,'retain assignment conditions'); END;
UPDATE ref_control SET min_reader=9,min_writer=9 WHERE singleton=1;
