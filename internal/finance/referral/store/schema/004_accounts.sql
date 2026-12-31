CREATE TABLE ref_scope (
 id TEXT PRIMARY KEY CHECK(length(id) BETWEEN 1 AND 160),
 sealed INTEGER NOT NULL DEFAULT 0 CHECK(sealed IN (0,1))
);
CREATE TABLE ref_scope_agency (
 scope_ref TEXT NOT NULL REFERENCES ref_scope(id) ON DELETE RESTRICT,
 agency_id TEXT NOT NULL REFERENCES ref_agency(id) ON DELETE RESTRICT,
 PRIMARY KEY(scope_ref,agency_id)
);
CREATE TRIGGER ref_scope_sealed_update BEFORE UPDATE ON ref_scope WHEN OLD.sealed=1
BEGIN SELECT RAISE(ABORT,'sealed scope'); END;
CREATE TRIGGER ref_scope_sealed_delete BEFORE DELETE ON ref_scope WHEN OLD.sealed=1
BEGIN SELECT RAISE(ABORT,'sealed scope'); END;
CREATE TRIGGER ref_scope_member_insert BEFORE INSERT ON ref_scope_agency
WHEN (SELECT sealed FROM ref_scope WHERE id=NEW.scope_ref)=1
BEGIN SELECT RAISE(ABORT,'sealed scope'); END;
CREATE TRIGGER ref_scope_member_update BEFORE UPDATE ON ref_scope_agency
BEGIN SELECT RAISE(ABORT,'immutable scope member'); END;
CREATE TRIGGER ref_scope_member_delete BEFORE DELETE ON ref_scope_agency
WHEN (SELECT sealed FROM ref_scope WHERE id=OLD.scope_ref)=1
BEGIN SELECT RAISE(ABORT,'sealed scope'); END;
ALTER TABLE ref_activation ADD COLUMN issued_agency_revision INTEGER NOT NULL DEFAULT 0 CHECK(typeof(issued_agency_revision)='integer' AND issued_agency_revision>=0);
ALTER TABLE ref_activation ADD COLUMN recipient_proof TEXT NOT NULL DEFAULT '';
ALTER TABLE ref_activation ADD COLUMN issuer_ref TEXT NOT NULL DEFAULT '';
CREATE TRIGGER ref_session_issued_immutable BEFORE UPDATE ON ref_session
BEGIN SELECT RAISE(ABORT,'immutable issued session'); END;
CREATE TRIGGER ref_activation_issued_immutable BEFORE UPDATE ON ref_activation
WHEN NEW.token_digest<>OLD.token_digest OR NEW.principal_id<>OLD.principal_id OR
 NEW.credential_revision<>OLD.credential_revision OR NEW.recovery_id<>OLD.recovery_id OR
 NEW.issued_at<>OLD.issued_at OR NEW.expires_at<>OLD.expires_at OR
 NEW.issued_agency_revision<>OLD.issued_agency_revision OR
 NEW.recipient_proof<>OLD.recipient_proof OR NEW.issuer_ref<>OLD.issuer_ref OR NEW.consumed<OLD.consumed
BEGIN SELECT RAISE(ABORT,'immutable activation issue'); END;
UPDATE ref_control SET min_reader=4,min_writer=4 WHERE singleton=1;
