CREATE TABLE ref_staff_bootstrap (
 singleton INTEGER PRIMARY KEY CHECK(singleton=1),
 manifest_digest TEXT NOT NULL CHECK(length(manifest_digest)=64),
 approval_ref TEXT NOT NULL CHECK(length(approval_ref) BETWEEN 1 AND 160),
 approved_by TEXT NOT NULL CHECK(length(approved_by) BETWEEN 1 AND 160)
);
CREATE TRIGGER ref_staff_bootstrap_fixed_update BEFORE UPDATE ON ref_staff_bootstrap
BEGIN SELECT RAISE(ABORT,'bootstrap already sealed'); END;
CREATE TRIGGER ref_staff_bootstrap_fixed_delete BEFORE DELETE ON ref_staff_bootstrap
BEGIN SELECT RAISE(ABORT,'bootstrap already sealed'); END;
CREATE TABLE ref_grant_validity (
 staff_id TEXT NOT NULL,
 revision INTEGER NOT NULL,
 scope_ref TEXT NOT NULL REFERENCES ref_scope(id) ON DELETE RESTRICT,
 valid_from INTEGER NOT NULL CHECK(typeof(valid_from)='integer' AND valid_from>0),
 valid_until INTEGER NOT NULL CHECK(typeof(valid_until)='integer' AND valid_until>valid_from),
 approval_ref TEXT NOT NULL CHECK(length(approval_ref) BETWEEN 1 AND 160),
 approved_by TEXT NOT NULL CHECK(length(approved_by) BETWEEN 1 AND 160),
 PRIMARY KEY(staff_id,revision),
 FOREIGN KEY(staff_id,revision) REFERENCES ref_grant_rev(staff_id,revision) ON DELETE RESTRICT
);
CREATE TRIGGER ref_grant_validity_fixed_update BEFORE UPDATE ON ref_grant_validity
BEGIN SELECT RAISE(ABORT,'immutable grant validity'); END;
CREATE TRIGGER ref_grant_validity_fixed_delete BEFORE DELETE ON ref_grant_validity
BEGIN SELECT RAISE(ABORT,'immutable grant validity'); END;
CREATE TABLE ref_grant_approval (
 id TEXT PRIMARY KEY CHECK(length(id)=32),
 target_id TEXT NOT NULL REFERENCES ref_staff(id) ON DELETE RESTRICT,
 expected_grant INTEGER NOT NULL CHECK(expected_grant>0),
 expected_credential INTEGER NOT NULL CHECK(expected_credential>0),
 enabled INTEGER NOT NULL CHECK(enabled IN (0,1)),
 capabilities INTEGER NOT NULL CHECK(typeof(capabilities)='integer' AND capabilities>0 AND (capabilities & ~511)=0 AND (capabilities & 1)=1),
 scope_ref TEXT NOT NULL REFERENCES ref_scope(id) ON DELETE RESTRICT,
 valid_from INTEGER NOT NULL CHECK(typeof(valid_from)='integer' AND valid_from>0),
 valid_until INTEGER NOT NULL CHECK(typeof(valid_until)='integer' AND valid_until>valid_from),
 approver_id TEXT NOT NULL REFERENCES ref_staff(id) ON DELETE RESTRICT,
 approver_person TEXT NOT NULL,
 approver_grant INTEGER NOT NULL,
 approver_credential INTEGER NOT NULL,
 approver_authority INTEGER NOT NULL CHECK(approver_authority>0),
 recovery_id TEXT NOT NULL CHECK(length(recovery_id)=32),
 evidence_ref TEXT NOT NULL CHECK(length(evidence_ref) BETWEEN 1 AND 160),
 state TEXT NOT NULL CHECK(state IN ('approved','used','revoked'))
);
CREATE TRIGGER ref_grant_approval_fixed_update BEFORE UPDATE ON ref_grant_approval
WHEN NEW.id<>OLD.id OR NEW.target_id<>OLD.target_id OR NEW.expected_grant<>OLD.expected_grant OR
 NEW.expected_credential<>OLD.expected_credential OR NEW.enabled<>OLD.enabled OR
 NEW.capabilities<>OLD.capabilities OR NEW.scope_ref<>OLD.scope_ref OR
 NEW.valid_from<>OLD.valid_from OR NEW.valid_until<>OLD.valid_until OR
 NEW.approver_id<>OLD.approver_id OR NEW.approver_person<>OLD.approver_person OR
 NEW.approver_grant<>OLD.approver_grant OR NEW.approver_credential<>OLD.approver_credential OR
 NEW.approver_authority<>OLD.approver_authority OR NEW.recovery_id<>OLD.recovery_id OR
 NEW.evidence_ref<>OLD.evidence_ref OR OLD.state<>'approved' OR NEW.state NOT IN ('used','revoked')
BEGIN SELECT RAISE(ABORT,'immutable or completed grant approval'); END;
CREATE TRIGGER ref_grant_approval_fixed_delete BEFORE DELETE ON ref_grant_approval
BEGIN SELECT RAISE(ABORT,'immutable grant approval'); END;
UPDATE ref_control SET min_reader=5,min_writer=5 WHERE singleton=1;
