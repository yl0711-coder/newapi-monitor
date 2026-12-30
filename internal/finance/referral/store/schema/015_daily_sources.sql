CREATE TABLE ref_day_batch (
 id TEXT PRIMARY KEY CHECK(length(id)=64),
 site_id TEXT NOT NULL,source_epoch TEXT NOT NULL,month TEXT NOT NULL,
 facts_digest TEXT NOT NULL CHECK(length(facts_digest)=64),
 original_digest TEXT NOT NULL CHECK(length(original_digest)=64),
 permit_digest TEXT NOT NULL CHECK(length(permit_digest)=64),
 receipt_json TEXT NOT NULL,metadata_json TEXT NOT NULL,metadata_digest TEXT NOT NULL CHECK(length(metadata_digest)=64),
 row_count INTEGER NOT NULL CHECK(typeof(row_count)='integer' AND row_count BETWEEN 0 AND 500000),
 monthly_count INTEGER NOT NULL CHECK(typeof(monthly_count)='integer' AND monthly_count BETWEEN 0 AND 500000),
 received_at INTEGER NOT NULL CHECK(received_at>0),
 UNIQUE(site_id,source_epoch,month,id)
);
CREATE TRIGGER ref_day_batch_fixed BEFORE UPDATE ON ref_day_batch BEGIN SELECT RAISE(ABORT,'immutable daily source'); END;
CREATE TRIGGER ref_day_batch_retain BEFORE DELETE ON ref_day_batch BEGIN SELECT RAISE(ABORT,'retain daily source'); END;
CREATE TABLE ref_day_fact (
 batch_id TEXT NOT NULL REFERENCES ref_day_batch(id) ON DELETE RESTRICT,
 kind TEXT NOT NULL CHECK(kind IN ('monthly','daily')),
 row_no INTEGER NOT NULL CHECK(typeof(row_no)='integer' AND row_no>0),
 day TEXT NOT NULL,user_id INTEGER NOT NULL CHECK(typeof(user_id)='integer' AND user_id>=0),
 source TEXT NOT NULL,row_json TEXT NOT NULL,
 PRIMARY KEY(batch_id,kind,row_no),
 CHECK((kind='monthly' AND day='') OR (kind='daily' AND day<>'' AND user_id>0 AND source IN ('usage','subscription')))
);
CREATE INDEX ref_day_fact_account ON ref_day_fact(batch_id,user_id,day,row_no);
CREATE TRIGGER ref_day_fact_bounds BEFORE INSERT ON ref_day_fact
 WHEN NOT EXISTS(SELECT 1 FROM ref_day_batch b WHERE b.id=NEW.batch_id AND NEW.row_no<=CASE NEW.kind WHEN 'daily' THEN b.row_count ELSE b.monthly_count END)
 OR EXISTS(SELECT 1 FROM ref_day_acceptance a WHERE a.batch_id=NEW.batch_id)
 BEGIN SELECT RAISE(ABORT,'sealed or invalid daily fact'); END;
CREATE TRIGGER ref_day_fact_fixed BEFORE UPDATE ON ref_day_fact BEGIN SELECT RAISE(ABORT,'immutable daily fact'); END;
CREATE TRIGGER ref_day_fact_retain BEFORE DELETE ON ref_day_fact BEGIN SELECT RAISE(ABORT,'retain daily fact'); END;
CREATE TABLE ref_day_chunk (
 batch_id TEXT NOT NULL REFERENCES ref_day_batch(id) ON DELETE RESTRICT,
 kind TEXT NOT NULL CHECK(kind IN ('monthly','daily')),
 start_row INTEGER NOT NULL CHECK(typeof(start_row)='integer' AND start_row>0),
 row_count INTEGER NOT NULL CHECK(typeof(row_count)='integer' AND row_count BETWEEN 1 AND 500),
 digest TEXT NOT NULL CHECK(length(digest)=64),
 PRIMARY KEY(batch_id,kind,start_row)
);
CREATE TRIGGER ref_day_chunk_bounds BEFORE INSERT ON ref_day_chunk
 WHEN NOT EXISTS(SELECT 1 FROM ref_day_batch b WHERE b.id=NEW.batch_id AND NEW.start_row+NEW.row_count-1<=CASE NEW.kind WHEN 'daily' THEN b.row_count ELSE b.monthly_count END)
 OR EXISTS(SELECT 1 FROM ref_day_acceptance a WHERE a.batch_id=NEW.batch_id)
 BEGIN SELECT RAISE(ABORT,'sealed or invalid daily chunk'); END;
CREATE TRIGGER ref_day_chunk_fixed BEFORE UPDATE ON ref_day_chunk BEGIN SELECT RAISE(ABORT,'immutable daily chunk'); END;
CREATE TRIGGER ref_day_chunk_retain BEFORE DELETE ON ref_day_chunk BEGIN SELECT RAISE(ABORT,'retain daily chunk'); END;
CREATE TABLE ref_day_acceptance (
 batch_id TEXT PRIMARY KEY REFERENCES ref_day_batch(id) ON DELETE RESTRICT,
 accepted_at INTEGER NOT NULL CHECK(accepted_at>0)
);
CREATE TRIGGER ref_day_acceptance_fixed BEFORE UPDATE ON ref_day_acceptance BEGIN SELECT RAISE(ABORT,'immutable daily acceptance'); END;
CREATE TRIGGER ref_day_acceptance_retain BEFORE DELETE ON ref_day_acceptance BEGIN SELECT RAISE(ABORT,'retain daily acceptance'); END;
CREATE TABLE ref_day_head (
 site_id TEXT NOT NULL,source_epoch TEXT NOT NULL,month TEXT NOT NULL,
 batch_id TEXT NOT NULL REFERENCES ref_day_acceptance(batch_id) ON DELETE RESTRICT,
 revision INTEGER NOT NULL CHECK(typeof(revision)='integer' AND revision>0),
 PRIMARY KEY(site_id,source_epoch,month),
 FOREIGN KEY(site_id,source_epoch,month,batch_id) REFERENCES ref_day_batch(site_id,source_epoch,month,id) ON DELETE RESTRICT
);
CREATE TRIGGER ref_day_head_forward BEFORE UPDATE ON ref_day_head
 WHEN NEW.site_id<>OLD.site_id OR NEW.source_epoch<>OLD.source_epoch OR NEW.month<>OLD.month OR NEW.revision<>OLD.revision+1
 BEGIN SELECT RAISE(ABORT,'invalid daily head transition'); END;
CREATE TRIGGER ref_day_head_retain BEFORE DELETE ON ref_day_head BEGIN SELECT RAISE(ABORT,'retain daily head'); END;
CREATE TABLE ref_day_org_snapshot (
 id TEXT PRIMARY KEY CHECK(length(id)=32),
 site_id TEXT NOT NULL,source_epoch TEXT NOT NULL,
 agency_id TEXT NOT NULL REFERENCES ref_agency(id) ON DELETE RESTRICT,
 org_id TEXT NOT NULL REFERENCES ref_org(id) ON DELETE RESTRICT,
 batch_id TEXT NOT NULL REFERENCES ref_day_acceptance(batch_id) ON DELETE RESTRICT,
 input_digest TEXT NOT NULL CHECK(length(input_digest)=64),
 payload TEXT NOT NULL,payload_digest TEXT NOT NULL CHECK(length(payload_digest)=64),
 actor TEXT NOT NULL,created_at INTEGER NOT NULL CHECK(created_at>0),
 UNIQUE(site_id,source_epoch,agency_id,org_id,batch_id,input_digest)
);
CREATE TRIGGER ref_day_org_snapshot_fixed BEFORE UPDATE ON ref_day_org_snapshot BEGIN SELECT RAISE(ABORT,'immutable daily organization snapshot'); END;
CREATE TRIGGER ref_day_org_snapshot_retain BEFORE DELETE ON ref_day_org_snapshot BEGIN SELECT RAISE(ABORT,'retain daily organization snapshot'); END;
-- Extend the frozen publication graph transactionally; never modify 013/014.
CREATE TEMP TABLE tmp_v15_estimate AS SELECT * FROM ref_publication_estimate;
DROP TABLE ref_publication_estimate;
CREATE TEMP TABLE tmp_v15_ref_publication_review AS SELECT * FROM ref_publication_review;
CREATE TEMP TABLE tmp_v15_ref_publication_decision AS SELECT * FROM ref_publication_decision;
CREATE TEMP TABLE tmp_v15_ref_edition_item AS SELECT * FROM ref_edition_item;
CREATE TEMP TABLE tmp_v15_ref_edition_guard AS SELECT * FROM ref_edition_guard;
CREATE TEMP TABLE tmp_v15_ref_edition AS SELECT * FROM ref_edition;
CREATE TEMP TABLE tmp_v15_ref_edition_seal AS SELECT * FROM ref_edition_seal;
CREATE TEMP TABLE tmp_v15_ref_edition_membership AS SELECT * FROM ref_edition_membership;
CREATE TEMP TABLE tmp_v15_ref_edition_live AS SELECT * FROM ref_edition_live;
CREATE TEMP TABLE tmp_v15_ref_publication_adoption AS SELECT * FROM ref_publication_adoption;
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
 batch_id TEXT REFERENCES ref_source_acceptance(batch_id) ON DELETE RESTRICT,
 month TEXT NOT NULL, purpose TEXT NOT NULL CHECK(purpose IN ('roster','usage','estimate','daily')),
 actor TEXT NOT NULL, person_id TEXT NOT NULL,
 base_revision INTEGER NOT NULL CHECK(base_revision>=0),
 payload TEXT NOT NULL, digest TEXT NOT NULL CHECK(length(digest)=64),
 evidence_ref TEXT NOT NULL, created_at INTEGER NOT NULL CHECK(created_at>0),
 CHECK((purpose='daily' AND batch_id IS NULL) OR (purpose<>'daily' AND batch_id IS NOT NULL))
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
 month TEXT NOT NULL, purpose TEXT NOT NULL CHECK(purpose IN ('roster','usage','estimate','daily')),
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


INSERT INTO ref_publication_review SELECT * FROM tmp_v15_ref_publication_review;
INSERT INTO ref_publication_decision SELECT * FROM tmp_v15_ref_publication_decision;
INSERT INTO ref_edition SELECT * FROM tmp_v15_ref_edition;
INSERT INTO ref_edition_item SELECT * FROM tmp_v15_ref_edition_item;
INSERT INTO ref_edition_guard SELECT * FROM tmp_v15_ref_edition_guard;
INSERT INTO ref_edition_membership SELECT * FROM tmp_v15_ref_edition_membership;
INSERT INTO ref_edition_seal SELECT * FROM tmp_v15_ref_edition_seal;
INSERT INTO ref_edition_live SELECT * FROM tmp_v15_ref_edition_live;
INSERT INTO ref_publication_adoption SELECT * FROM tmp_v15_ref_publication_adoption;
DROP TABLE tmp_v15_ref_publication_review;
DROP TABLE tmp_v15_ref_publication_decision;
DROP TABLE tmp_v15_ref_edition_item;
DROP TABLE tmp_v15_ref_edition_guard;
DROP TABLE tmp_v15_ref_edition;
DROP TABLE tmp_v15_ref_edition_seal;
DROP TABLE tmp_v15_ref_edition_membership;
DROP TABLE tmp_v15_ref_edition_live;
DROP TABLE tmp_v15_ref_publication_adoption;
CREATE TABLE ref_publication_estimate (
 review_id TEXT PRIMARY KEY REFERENCES ref_publication_review(id) ON DELETE RESTRICT,
 trial_id TEXT NOT NULL REFERENCES ref_calc_trial(id) ON DELETE RESTRICT
);
CREATE TRIGGER ref_publication_estimate_fixed BEFORE UPDATE ON ref_publication_estimate BEGIN SELECT RAISE(ABORT,'immutable estimate binding'); END;
CREATE TRIGGER ref_publication_estimate_retain BEFORE DELETE ON ref_publication_estimate BEGIN SELECT RAISE(ABORT,'retain estimate binding'); END;
INSERT INTO ref_publication_estimate SELECT * FROM tmp_v15_estimate;
DROP TABLE tmp_v15_estimate;
CREATE TABLE ref_publication_daily (
 review_id TEXT PRIMARY KEY REFERENCES ref_publication_review(id) ON DELETE RESTRICT,
 snapshot_id TEXT NOT NULL REFERENCES ref_day_org_snapshot(id) ON DELETE RESTRICT
);
CREATE TRIGGER ref_publication_daily_scope BEFORE INSERT ON ref_publication_daily
 WHEN NOT EXISTS(SELECT 1 FROM ref_publication_review r JOIN ref_day_org_snapshot s ON s.id=NEW.snapshot_id
 WHERE r.id=NEW.review_id AND r.purpose='daily' AND r.batch_id IS NULL AND r.org_id=s.org_id AND r.agency_id=s.agency_id)
 BEGIN SELECT RAISE(ABORT,'daily review scope mismatch'); END;
CREATE TRIGGER ref_publication_daily_fixed BEFORE UPDATE ON ref_publication_daily BEGIN SELECT RAISE(ABORT,'immutable daily publication binding'); END;
CREATE TRIGGER ref_publication_daily_retain BEFORE DELETE ON ref_publication_daily BEGIN SELECT RAISE(ABORT,'retain daily publication binding'); END;
CREATE TRIGGER ref_publication_daily_decision BEFORE INSERT ON ref_publication_decision
 WHEN EXISTS(SELECT 1 FROM ref_publication_review WHERE id=NEW.review_id AND purpose='daily')
 AND NOT EXISTS(SELECT 1 FROM ref_publication_daily WHERE review_id=NEW.review_id)
 BEGIN SELECT RAISE(ABORT,'unbound daily review'); END;
UPDATE ref_control SET min_reader=15,min_writer=15 WHERE singleton=1;
