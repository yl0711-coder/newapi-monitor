-- Expand publication purpose without mutating migration 013 or disabling FKs.
-- All copies, rebuild and verification are inside the migration transaction.
CREATE TEMP TABLE tmp_v14_ref_publication_review AS SELECT * FROM ref_publication_review;
CREATE TEMP TABLE tmp_v14_ref_publication_decision AS SELECT * FROM ref_publication_decision;
CREATE TEMP TABLE tmp_v14_ref_edition_item AS SELECT * FROM ref_edition_item;
CREATE TEMP TABLE tmp_v14_ref_edition_guard AS SELECT * FROM ref_edition_guard;
CREATE TEMP TABLE tmp_v14_ref_edition AS SELECT * FROM ref_edition;
CREATE TEMP TABLE tmp_v14_ref_edition_seal AS SELECT * FROM ref_edition_seal;
CREATE TEMP TABLE tmp_v14_ref_edition_membership AS SELECT * FROM ref_edition_membership;
CREATE TEMP TABLE tmp_v14_ref_edition_live AS SELECT * FROM ref_edition_live;
CREATE TEMP TABLE tmp_v14_ref_publication_adoption AS SELECT * FROM ref_publication_adoption;
DROP TABLE ref_edition_live;
DROP TABLE ref_publication_adoption;
DROP TABLE ref_edition_membership;
DROP TABLE ref_edition_guard;
DROP TABLE ref_edition_seal;
DROP TABLE ref_edition_item;
DROP TABLE ref_publication_decision;
DROP TABLE ref_publication_review;
DROP TABLE ref_edition;
CREATE TABLE ref_publication_review (
 id TEXT PRIMARY KEY CHECK(length(id)=32),
 agency_id TEXT NOT NULL REFERENCES ref_agency(id) ON DELETE RESTRICT,
 org_id TEXT NOT NULL REFERENCES ref_org(id) ON DELETE RESTRICT,
 principal_id TEXT NOT NULL REFERENCES ref_principal(id) ON DELETE RESTRICT,
 batch_id TEXT NOT NULL REFERENCES ref_source_acceptance(batch_id) ON DELETE RESTRICT,
 month TEXT NOT NULL, purpose TEXT NOT NULL CHECK(purpose IN ('roster','usage','estimate')),
 actor TEXT NOT NULL, person_id TEXT NOT NULL,
 base_revision INTEGER NOT NULL CHECK(base_revision>=0),
 payload TEXT NOT NULL, digest TEXT NOT NULL CHECK(length(digest)=64),
 evidence_ref TEXT NOT NULL, created_at INTEGER NOT NULL CHECK(created_at>0)
);
CREATE INDEX ref_publication_review_scope ON ref_publication_review(agency_id,id);
CREATE TRIGGER ref_publication_review_fixed BEFORE UPDATE ON ref_publication_review BEGIN SELECT RAISE(ABORT,'immutable publication review'); END;
CREATE TRIGGER ref_publication_review_retain BEFORE DELETE ON ref_publication_review BEGIN SELECT RAISE(ABORT,'retain publication review'); END;
CREATE TABLE ref_publication_decision (
 review_id TEXT NOT NULL REFERENCES ref_publication_review(id) ON DELETE RESTRICT,
 kind TEXT NOT NULL CHECK(kind IN ('verify','approve','reject')),
 staff_id TEXT NOT NULL REFERENCES ref_staff(id) ON DELETE RESTRICT,
 person_id TEXT NOT NULL, grant_revision INTEGER NOT NULL, credential_revision INTEGER NOT NULL,
 authority_version INTEGER NOT NULL, recovery_id TEXT NOT NULL, evidence_ref TEXT NOT NULL,
 PRIMARY KEY(review_id,kind)
);
CREATE TRIGGER ref_publication_decision_fixed BEFORE UPDATE ON ref_publication_decision BEGIN SELECT RAISE(ABORT,'immutable publication decision'); END;
CREATE TRIGGER ref_publication_decision_retain BEFORE DELETE ON ref_publication_decision BEGIN SELECT RAISE(ABORT,'retain publication decision'); END;
CREATE TABLE ref_edition_item (
 id TEXT PRIMARY KEY CHECK(length(id)=32),
 review_id TEXT NOT NULL UNIQUE REFERENCES ref_publication_review(id) ON DELETE RESTRICT,
 agency_id TEXT NOT NULL REFERENCES ref_agency(id) ON DELETE RESTRICT,
 month TEXT NOT NULL, purpose TEXT NOT NULL, org_id TEXT NOT NULL REFERENCES ref_org(id) ON DELETE RESTRICT,
 payload TEXT NOT NULL, digest TEXT NOT NULL CHECK(length(digest)=64),
 UNIQUE(id,agency_id,month,purpose,org_id)
);
CREATE TRIGGER ref_edition_item_fixed BEFORE UPDATE ON ref_edition_item BEGIN SELECT RAISE(ABORT,'immutable edition item'); END;
CREATE TRIGGER ref_edition_item_retain BEFORE DELETE ON ref_edition_item BEGIN SELECT RAISE(ABORT,'retain edition item'); END;
CREATE TABLE ref_edition_guard (
 item_id TEXT PRIMARY KEY REFERENCES ref_edition_item(id) ON DELETE RESTRICT,
 revoked INTEGER NOT NULL DEFAULT 0 CHECK(revoked IN (0,1))
);
CREATE TRIGGER ref_edition_guard_no_restore BEFORE UPDATE ON ref_edition_guard WHEN OLD.revoked=1 OR NEW.item_id<>OLD.item_id BEGIN SELECT RAISE(ABORT,'revoked item never restores'); END;
CREATE TRIGGER ref_edition_guard_retain BEFORE DELETE ON ref_edition_guard BEGIN SELECT RAISE(ABORT,'retain edition guard'); END;
CREATE TABLE ref_edition (
 id TEXT PRIMARY KEY CHECK(length(id)=32), agency_id TEXT NOT NULL REFERENCES ref_agency(id) ON DELETE RESTRICT,
 month TEXT NOT NULL, purpose TEXT NOT NULL CHECK(purpose IN ('roster','usage','estimate')),
 revision INTEGER NOT NULL CHECK(revision>0), created_at INTEGER NOT NULL CHECK(created_at>0),
 UNIQUE(agency_id,month,purpose,revision), UNIQUE(id,agency_id,month,purpose), UNIQUE(id,agency_id,month,purpose,revision)
);
CREATE TRIGGER ref_edition_fixed BEFORE UPDATE ON ref_edition BEGIN SELECT RAISE(ABORT,'immutable edition'); END;
CREATE TRIGGER ref_edition_retain BEFORE DELETE ON ref_edition BEGIN SELECT RAISE(ABORT,'retain edition'); END;
CREATE TABLE ref_edition_seal (
 edition_id TEXT PRIMARY KEY REFERENCES ref_edition(id) ON DELETE RESTRICT
);
CREATE TRIGGER ref_edition_seal_fixed BEFORE UPDATE ON ref_edition_seal BEGIN SELECT RAISE(ABORT,'immutable edition seal'); END;
CREATE TRIGGER ref_edition_seal_retain BEFORE DELETE ON ref_edition_seal BEGIN SELECT RAISE(ABORT,'retain edition seal'); END;
CREATE TABLE ref_edition_membership (
 edition_id TEXT NOT NULL, agency_id TEXT NOT NULL, month TEXT NOT NULL,purpose TEXT NOT NULL,org_id TEXT NOT NULL,item_id TEXT NOT NULL,
 PRIMARY KEY(edition_id,org_id),
 FOREIGN KEY(edition_id,agency_id,month,purpose) REFERENCES ref_edition(id,agency_id,month,purpose) ON DELETE RESTRICT,
 FOREIGN KEY(item_id,agency_id,month,purpose,org_id) REFERENCES ref_edition_item(id,agency_id,month,purpose,org_id) ON DELETE RESTRICT
);
CREATE TRIGGER ref_edition_membership_fixed BEFORE UPDATE ON ref_edition_membership BEGIN SELECT RAISE(ABORT,'immutable edition membership'); END;
CREATE TRIGGER ref_edition_membership_retain BEFORE DELETE ON ref_edition_membership BEGIN SELECT RAISE(ABORT,'retain edition membership'); END;
CREATE TRIGGER ref_edition_membership_sealed BEFORE INSERT ON ref_edition_membership WHEN EXISTS(SELECT 1 FROM ref_edition_seal WHERE edition_id=NEW.edition_id) BEGIN SELECT RAISE(ABORT,'sealed edition membership'); END;
CREATE TABLE ref_edition_live (
 agency_id TEXT NOT NULL,month TEXT NOT NULL,purpose TEXT NOT NULL,
 edition_id TEXT NOT NULL REFERENCES ref_edition_seal(edition_id) ON DELETE RESTRICT, revision INTEGER NOT NULL CHECK(revision>0),
 PRIMARY KEY(agency_id,month,purpose),
 FOREIGN KEY(edition_id,agency_id,month,purpose,revision) REFERENCES ref_edition(id,agency_id,month,purpose,revision) ON DELETE RESTRICT
);
CREATE TRIGGER ref_edition_live_forward BEFORE UPDATE ON ref_edition_live WHEN NEW.agency_id<>OLD.agency_id OR NEW.month<>OLD.month OR NEW.purpose<>OLD.purpose OR NEW.revision<=OLD.revision BEGIN SELECT RAISE(ABORT,'edition head must advance in the same scope'); END;
CREATE TRIGGER ref_edition_live_retain BEFORE DELETE ON ref_edition_live BEGIN SELECT RAISE(ABORT,'withdraw by a new edition'); END;
CREATE TABLE ref_publication_adoption (
 review_id TEXT PRIMARY KEY REFERENCES ref_publication_review(id) ON DELETE RESTRICT,
 edition_id TEXT NOT NULL REFERENCES ref_edition(id) ON DELETE RESTRICT
);
CREATE TRIGGER ref_publication_adoption_fixed BEFORE UPDATE ON ref_publication_adoption BEGIN SELECT RAISE(ABORT,'immutable publication adoption'); END;
CREATE TRIGGER ref_publication_adoption_retain BEFORE DELETE ON ref_publication_adoption BEGIN SELECT RAISE(ABORT,'retain publication adoption'); END;


INSERT INTO ref_publication_review SELECT * FROM tmp_v14_ref_publication_review;
INSERT INTO ref_publication_decision SELECT * FROM tmp_v14_ref_publication_decision;
INSERT INTO ref_edition SELECT * FROM tmp_v14_ref_edition;
INSERT INTO ref_edition_item SELECT * FROM tmp_v14_ref_edition_item;
INSERT INTO ref_edition_guard SELECT * FROM tmp_v14_ref_edition_guard;
INSERT INTO ref_edition_membership SELECT * FROM tmp_v14_ref_edition_membership;
INSERT INTO ref_edition_seal SELECT * FROM tmp_v14_ref_edition_seal;
INSERT INTO ref_edition_live SELECT * FROM tmp_v14_ref_edition_live;
INSERT INTO ref_publication_adoption SELECT * FROM tmp_v14_ref_publication_adoption;
DROP TABLE tmp_v14_ref_publication_review;
DROP TABLE tmp_v14_ref_publication_decision;
DROP TABLE tmp_v14_ref_edition_item;
DROP TABLE tmp_v14_ref_edition_guard;
DROP TABLE tmp_v14_ref_edition;
DROP TABLE tmp_v14_ref_edition_seal;
DROP TABLE tmp_v14_ref_edition_membership;
DROP TABLE tmp_v14_ref_edition_live;
DROP TABLE tmp_v14_ref_publication_adoption;
CREATE TABLE ref_publication_estimate (
 review_id TEXT PRIMARY KEY REFERENCES ref_publication_review(id) ON DELETE RESTRICT,
 trial_id TEXT NOT NULL REFERENCES ref_calc_trial(id) ON DELETE RESTRICT
);
CREATE TRIGGER ref_publication_estimate_fixed BEFORE UPDATE ON ref_publication_estimate BEGIN SELECT RAISE(ABORT,'immutable estimate binding'); END;
CREATE TRIGGER ref_publication_estimate_retain BEFORE DELETE ON ref_publication_estimate BEGIN SELECT RAISE(ABORT,'retain estimate binding'); END;
UPDATE ref_control SET min_reader=14,min_writer=14 WHERE singleton=1;
