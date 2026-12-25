CREATE TABLE ref_setup_mandate (
 id TEXT PRIMARY KEY CHECK(length(id)=32),
 approval_ref TEXT NOT NULL UNIQUE CHECK(length(approval_ref) BETWEEN 1 AND 160),
 approved_by TEXT NOT NULL CHECK(length(approved_by) BETWEEN 1 AND 160),
 site_id TEXT NOT NULL CHECK(length(site_id) BETWEEN 1 AND 80),
 source_epoch TEXT NOT NULL CHECK(length(source_epoch) BETWEEN 1 AND 80),
 recovery_id TEXT NOT NULL CHECK(length(recovery_id)=32),
 valid_from INTEGER NOT NULL CHECK(typeof(valid_from)='integer' AND valid_from>0),
 valid_until INTEGER NOT NULL CHECK(typeof(valid_until)='integer' AND valid_until>valid_from),
 max_cases INTEGER NOT NULL CHECK(typeof(max_cases)='integer' AND max_cases BETWEEN 1 AND 32),
 manifest_digest TEXT NOT NULL CHECK(length(manifest_digest)=64),
 state TEXT NOT NULL CHECK(state IN ('active','revoked'))
);
CREATE TRIGGER ref_setup_mandate_fixed_update BEFORE UPDATE ON ref_setup_mandate
WHEN NEW.id<>OLD.id OR NEW.approval_ref<>OLD.approval_ref OR NEW.approved_by<>OLD.approved_by OR
 NEW.site_id<>OLD.site_id OR NEW.source_epoch<>OLD.source_epoch OR NEW.recovery_id<>OLD.recovery_id OR
 NEW.valid_from<>OLD.valid_from OR NEW.valid_until<>OLD.valid_until OR NEW.max_cases<>OLD.max_cases OR
 NEW.manifest_digest<>OLD.manifest_digest OR OLD.state<>'active' OR NEW.state<>'revoked'
BEGIN SELECT RAISE(ABORT,'immutable commissioning mandate'); END;
CREATE TRIGGER ref_setup_mandate_no_delete BEFORE DELETE ON ref_setup_mandate
BEGIN SELECT RAISE(ABORT,'retain commissioning mandate'); END;
CREATE TABLE ref_setup_member (
 mandate_id TEXT NOT NULL REFERENCES ref_setup_mandate(id) ON DELETE RESTRICT,
 staff_id TEXT NOT NULL REFERENCES ref_staff(id) ON DELETE RESTRICT,
 person_id TEXT NOT NULL,
 actions INTEGER NOT NULL CHECK(typeof(actions)='integer' AND actions>0 AND (actions & ~83)=0 AND (actions & 1)=1),
 PRIMARY KEY(mandate_id,staff_id)
);
CREATE TRIGGER ref_setup_member_no_update BEFORE UPDATE ON ref_setup_member BEGIN SELECT RAISE(ABORT,'immutable commissioning member'); END;
CREATE TRIGGER ref_setup_member_no_delete BEFORE DELETE ON ref_setup_member BEGIN SELECT RAISE(ABORT,'retain commissioning member'); END;
CREATE TABLE ref_setup_seal (
 mandate_id TEXT PRIMARY KEY REFERENCES ref_setup_mandate(id) ON DELETE RESTRICT
);
CREATE TRIGGER ref_setup_seal_no_update BEFORE UPDATE ON ref_setup_seal BEGIN SELECT RAISE(ABORT,'immutable commissioning seal'); END;
CREATE TRIGGER ref_setup_seal_no_delete BEFORE DELETE ON ref_setup_seal BEGIN SELECT RAISE(ABORT,'retain commissioning seal'); END;
CREATE TRIGGER ref_setup_member_sealed_insert BEFORE INSERT ON ref_setup_member
WHEN EXISTS(SELECT 1 FROM ref_setup_seal WHERE mandate_id=NEW.mandate_id)
BEGIN SELECT RAISE(ABORT,'sealed commissioning members'); END;
CREATE TABLE ref_setup_case (
 id TEXT PRIMARY KEY CHECK(length(id)=32),
 mandate_id TEXT NOT NULL REFERENCES ref_setup_mandate(id) ON DELETE RESTRICT,
 business_ref TEXT NOT NULL CHECK(length(business_ref) BETWEEN 1 AND 128),
 name TEXT NOT NULL CHECK(length(name) BETWEEN 1 AND 128),
 evidence_ref TEXT NOT NULL CHECK(length(evidence_ref) BETWEEN 1 AND 160),
 creator_id TEXT NOT NULL REFERENCES ref_staff(id) ON DELETE RESTRICT,
 creator_person TEXT NOT NULL,
 revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>0),
 state TEXT NOT NULL CHECK(state IN ('proposed','approved','created','withdrawn')),
 agency_id TEXT REFERENCES ref_agency(id) ON DELETE RESTRICT,
 CHECK((state='created' AND agency_id IS NOT NULL) OR (state<>'created' AND agency_id IS NULL))
);
CREATE INDEX ref_setup_case_page ON ref_setup_case(mandate_id,id);
CREATE TRIGGER ref_setup_case_fixed_update BEFORE UPDATE ON ref_setup_case
WHEN NEW.id<>OLD.id OR NEW.mandate_id<>OLD.mandate_id OR NEW.business_ref<>OLD.business_ref OR NEW.name<>OLD.name OR
 NEW.evidence_ref<>OLD.evidence_ref OR NEW.creator_id<>OLD.creator_id OR NEW.creator_person<>OLD.creator_person OR NEW.revision<>OLD.revision+1 OR
 NOT ((OLD.state='proposed' AND NEW.state IN ('approved','withdrawn')) OR (OLD.state='approved' AND NEW.state IN ('created','withdrawn')))
BEGIN SELECT RAISE(ABORT,'invalid commissioning case transition'); END;
CREATE TRIGGER ref_setup_case_no_delete BEFORE DELETE ON ref_setup_case BEGIN SELECT RAISE(ABORT,'retain commissioning case'); END;
CREATE TABLE ref_setup_approval (
 id TEXT PRIMARY KEY CHECK(length(id)=32),
 case_id TEXT NOT NULL REFERENCES ref_setup_case(id) ON DELETE RESTRICT,
 kind TEXT NOT NULL CHECK(kind IN ('agency','scope')),
 target_id TEXT REFERENCES ref_staff(id) ON DELETE RESTRICT,
 target_grant INTEGER NOT NULL CHECK(typeof(target_grant)='integer' AND target_grant>=0),
 target_credential INTEGER NOT NULL CHECK(typeof(target_credential)='integer' AND target_credential>=0),
 case_revision INTEGER NOT NULL CHECK(typeof(case_revision)='integer' AND case_revision>0),
 approver_id TEXT NOT NULL REFERENCES ref_staff(id) ON DELETE RESTRICT,
 approver_person TEXT NOT NULL,
 approver_grant INTEGER NOT NULL,
 approver_credential INTEGER NOT NULL,
 approver_authority INTEGER NOT NULL CHECK(approver_authority>0),
 recovery_id TEXT NOT NULL CHECK(length(recovery_id)=32),
 evidence_ref TEXT NOT NULL CHECK(length(evidence_ref) BETWEEN 1 AND 160),
 state TEXT NOT NULL CHECK(state IN ('approved','used','revoked')),
 CHECK((kind='agency' AND target_id IS NULL AND target_grant=0 AND target_credential=0) OR
       (kind='scope' AND target_id IS NOT NULL AND target_grant>0 AND target_credential>0))
);
CREATE UNIQUE INDEX ref_setup_agency_approval ON ref_setup_approval(case_id) WHERE kind='agency' AND state IN ('approved','used');
CREATE UNIQUE INDEX ref_setup_first_scope ON ref_setup_approval(case_id,target_id) WHERE kind='scope' AND state IN ('approved','used');
CREATE TRIGGER ref_setup_approval_fixed_update BEFORE UPDATE ON ref_setup_approval
WHEN NEW.id<>OLD.id OR NEW.case_id<>OLD.case_id OR NEW.kind<>OLD.kind OR NEW.target_id IS NOT OLD.target_id OR
 NEW.target_grant<>OLD.target_grant OR NEW.target_credential<>OLD.target_credential OR NEW.case_revision<>OLD.case_revision OR
 NEW.approver_id<>OLD.approver_id OR NEW.approver_person<>OLD.approver_person OR NEW.approver_grant<>OLD.approver_grant OR
 NEW.approver_credential<>OLD.approver_credential OR NEW.approver_authority<>OLD.approver_authority OR
 NEW.recovery_id<>OLD.recovery_id OR NEW.evidence_ref<>OLD.evidence_ref OR OLD.state<>'approved' OR NEW.state NOT IN ('used','revoked')
BEGIN SELECT RAISE(ABORT,'immutable commissioning approval'); END;
CREATE TRIGGER ref_setup_approval_no_delete BEFORE DELETE ON ref_setup_approval BEGIN SELECT RAISE(ABORT,'retain commissioning approval'); END;
CREATE TABLE ref_setup_agency (
 agency_id TEXT PRIMARY KEY REFERENCES ref_agency(id) ON DELETE RESTRICT,
 case_id TEXT NOT NULL UNIQUE REFERENCES ref_setup_case(id) ON DELETE RESTRICT,
 site_id TEXT NOT NULL,
 source_epoch TEXT NOT NULL,
 business_ref TEXT NOT NULL,
 UNIQUE(site_id,source_epoch,business_ref)
);
CREATE TRIGGER ref_setup_agency_no_update BEFORE UPDATE ON ref_setup_agency BEGIN SELECT RAISE(ABORT,'immutable agency origin'); END;
CREATE TRIGGER ref_setup_agency_no_delete BEFORE DELETE ON ref_setup_agency BEGIN SELECT RAISE(ABORT,'retain agency origin'); END;
UPDATE ref_control SET min_reader=7,min_writer=7 WHERE singleton=1;
