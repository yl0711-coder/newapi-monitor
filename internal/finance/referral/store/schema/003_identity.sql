CREATE TABLE ref_agency (
 id TEXT PRIMARY KEY CHECK(length(id)=32),
 name TEXT NOT NULL CHECK(length(name) BETWEEN 1 AND 128),
 enabled INTEGER NOT NULL CHECK(enabled IN (0,1)),
 revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>0)
);
CREATE TABLE ref_staff (
 id TEXT PRIMARY KEY CHECK(length(id)=32),
 site_id TEXT NOT NULL CHECK(length(site_id) BETWEEN 1 AND 80),
 source_epoch TEXT NOT NULL CHECK(length(source_epoch) BETWEEN 1 AND 80),
 user_id INTEGER NOT NULL CHECK(typeof(user_id)='integer' AND user_id>0),
 person_id TEXT NOT NULL CHECK(length(person_id) BETWEEN 1 AND 160),
 enabled INTEGER NOT NULL CHECK(enabled IN (0,1)),
 grant_revision INTEGER NOT NULL CHECK(typeof(grant_revision)='integer' AND grant_revision>0),
 credential_revision INTEGER NOT NULL CHECK(typeof(credential_revision)='integer' AND credential_revision>0),
 UNIQUE(site_id,source_epoch,user_id),
 FOREIGN KEY(id,grant_revision) REFERENCES ref_grant_rev(staff_id,revision) ON DELETE RESTRICT DEFERRABLE INITIALLY DEFERRED
);
CREATE TABLE ref_grant_rev (
 staff_id TEXT NOT NULL REFERENCES ref_staff(id) ON DELETE RESTRICT,
 revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>0),
 capabilities INTEGER NOT NULL CHECK(typeof(capabilities)='integer' AND capabilities>0 AND (capabilities & ~511)=0 AND (capabilities & 1)=1),
 scope_ref TEXT NOT NULL CHECK(length(scope_ref) BETWEEN 1 AND 160),
 actor TEXT NOT NULL,
 reason TEXT NOT NULL,
 PRIMARY KEY(staff_id,revision)
);
CREATE TRIGGER ref_agency_revision_forward BEFORE UPDATE ON ref_agency
WHEN NEW.revision<=OLD.revision BEGIN SELECT RAISE(ABORT,'agency revision must advance'); END;
CREATE TRIGGER ref_staff_identity_fixed BEFORE UPDATE ON ref_staff
WHEN NEW.site_id<>OLD.site_id OR NEW.source_epoch<>OLD.source_epoch OR NEW.user_id<>OLD.user_id OR NEW.person_id<>OLD.person_id
BEGIN SELECT RAISE(ABORT,'staff identity cannot be rebound'); END;
CREATE TRIGGER ref_staff_revision_forward BEFORE UPDATE ON ref_staff
WHEN NEW.credential_revision<OLD.credential_revision OR NEW.grant_revision<OLD.grant_revision OR
 (NEW.enabled<>OLD.enabled AND NEW.credential_revision<=OLD.credential_revision)
BEGIN SELECT RAISE(ABORT,'staff credential revision must advance'); END;
CREATE TRIGGER ref_grant_rev_immutable_update BEFORE UPDATE ON ref_grant_rev
BEGIN SELECT RAISE(ABORT,'immutable grant'); END;
CREATE TRIGGER ref_grant_rev_immutable_delete BEFORE DELETE ON ref_grant_rev
BEGIN SELECT RAISE(ABORT,'immutable grant'); END;
CREATE TABLE ref_principal (
 id TEXT PRIMARY KEY CHECK(length(id)=32),
 agency_id TEXT NOT NULL REFERENCES ref_agency(id) ON DELETE RESTRICT,
 login_norm TEXT NOT NULL UNIQUE CHECK(length(login_norm) BETWEEN 3 AND 64 AND login_norm NOT GLOB '*[^a-z0-9._-]*' AND substr(login_norm,1,1) GLOB '[a-z0-9]'),
 password_record TEXT NOT NULL DEFAULT '',
 enabled INTEGER NOT NULL CHECK(enabled IN (0,1)),
 credential_revision INTEGER NOT NULL CHECK(typeof(credential_revision)='integer' AND credential_revision>0),
 grant_revision INTEGER NOT NULL CHECK(typeof(grant_revision)='integer' AND grant_revision>0)
);
CREATE TRIGGER ref_principal_no_rebind BEFORE UPDATE OF agency_id ON ref_principal
WHEN NEW.agency_id<>OLD.agency_id BEGIN SELECT RAISE(ABORT,'create a new principal for agency change'); END;
CREATE TABLE ref_session (
 issued_agency_revision INTEGER NOT NULL CHECK(typeof(issued_agency_revision)='integer' AND issued_agency_revision>=0),
 token_digest TEXT PRIMARY KEY CHECK(length(token_digest)=64),
 id TEXT NOT NULL UNIQUE CHECK(length(id)=32),
 realm TEXT NOT NULL CHECK(realm IN ('staff','agent')),
 staff_id TEXT REFERENCES ref_staff(id) ON DELETE RESTRICT,
 principal_id TEXT REFERENCES ref_principal(id) ON DELETE RESTRICT,
 issued_grant_revision INTEGER NOT NULL CHECK(typeof(issued_grant_revision)='integer' AND issued_grant_revision>0),
 issued_credential_revision INTEGER NOT NULL CHECK(typeof(issued_credential_revision)='integer' AND issued_credential_revision>0),
 issued_authority_version INTEGER NOT NULL CHECK(typeof(issued_authority_version)='integer' AND issued_authority_version>=0),
 bound_monitor_digest TEXT NOT NULL,
 recovery_id TEXT NOT NULL CHECK(length(recovery_id)=32),
 csrf_digest TEXT NOT NULL CHECK(length(csrf_digest)=64),
 issued_at INTEGER NOT NULL CHECK(typeof(issued_at)='integer' AND issued_at>0),
 expires_at INTEGER NOT NULL CHECK(typeof(expires_at)='integer' AND expires_at>issued_at AND expires_at-issued_at<=28800),
 CHECK((realm='staff' AND staff_id IS NOT NULL AND principal_id IS NULL AND issued_authority_version>0 AND length(bound_monitor_digest)=64 AND issued_agency_revision=0) OR
       (realm='agent' AND staff_id IS NULL AND principal_id IS NOT NULL AND issued_authority_version=0 AND bound_monitor_digest='' AND issued_agency_revision>0))
);
CREATE INDEX ref_session_staff ON ref_session(staff_id,expires_at);
CREATE TRIGGER ref_principal_revision_forward BEFORE UPDATE ON ref_principal
WHEN NEW.credential_revision<OLD.credential_revision OR NEW.grant_revision<OLD.grant_revision OR
 ((NEW.password_record<>OLD.password_record OR NEW.login_norm<>OLD.login_norm OR NEW.enabled<>OLD.enabled) AND NEW.credential_revision<=OLD.credential_revision)
BEGIN SELECT RAISE(ABORT,'credential revision must advance'); END;
CREATE INDEX ref_session_agent ON ref_session(principal_id,expires_at);
CREATE TABLE ref_activation (
 token_digest TEXT PRIMARY KEY CHECK(length(token_digest)=64),
 principal_id TEXT NOT NULL REFERENCES ref_principal(id) ON DELETE RESTRICT,
 credential_revision INTEGER NOT NULL CHECK(typeof(credential_revision)='integer' AND credential_revision>0),
 recovery_id TEXT NOT NULL CHECK(length(recovery_id)=32),
 issued_at INTEGER NOT NULL CHECK(typeof(issued_at)='integer' AND issued_at>0),
 expires_at INTEGER NOT NULL CHECK(typeof(expires_at)='integer' AND expires_at>issued_at AND expires_at-issued_at<=900),
 consumed INTEGER NOT NULL DEFAULT 0 CHECK(consumed IN (0,1))
);
CREATE INDEX ref_activation_principal ON ref_activation(principal_id,expires_at);
UPDATE ref_control SET min_reader=3,min_writer=3 WHERE singleton=1;
