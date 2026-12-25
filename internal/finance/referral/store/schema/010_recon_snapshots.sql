CREATE TABLE ref_source_batch (
 id TEXT PRIMARY KEY CHECK(length(id)=64),
 site_id TEXT NOT NULL, source_epoch TEXT NOT NULL, month TEXT NOT NULL,
 basis TEXT NOT NULL CHECK(basis IN ('fixed-close','current-calculation')),
 sequence INTEGER NOT NULL CHECK(sequence>=0),
 facts_digest TEXT NOT NULL CHECK(length(facts_digest)=64),
 evidence_digest TEXT NOT NULL,
 permit_digest TEXT NOT NULL CHECK(length(permit_digest)=64),
 receipt_json TEXT NOT NULL, batch_json TEXT NOT NULL,
 row_count INTEGER NOT NULL CHECK(row_count BETWEEN 0 AND 500),
 accepted_at INTEGER NOT NULL CHECK(accepted_at>0),
 UNIQUE(site_id,source_epoch,month,basis,id)
);
CREATE UNIQUE INDEX ref_source_fixed ON ref_source_batch(site_id,source_epoch,month,sequence)
 WHERE basis='fixed-close';
CREATE TABLE ref_source_fact (
 batch_id TEXT NOT NULL REFERENCES ref_source_batch(id) ON DELETE RESTRICT,
 row_no INTEGER NOT NULL CHECK(row_no>0),
 user_id INTEGER NOT NULL CHECK(user_id>=0), customer_id TEXT NOT NULL,
 source TEXT NOT NULL, revenue_micro INTEGER NOT NULL CHECK(typeof(revenue_micro)='integer'),
 cost_micro INTEGER NOT NULL CHECK(typeof(cost_micro)='integer'),
 kind TEXT NOT NULL, row_json TEXT NOT NULL,
 PRIMARY KEY(batch_id,row_no)
);
CREATE INDEX ref_source_account ON ref_source_fact(batch_id,user_id,row_no);
CREATE TABLE ref_source_head (
 site_id TEXT NOT NULL,source_epoch TEXT NOT NULL,month TEXT NOT NULL,basis TEXT NOT NULL,
 batch_id TEXT NOT NULL, revision INTEGER NOT NULL CHECK(revision>0),
 PRIMARY KEY(site_id,source_epoch,month,basis),
 FOREIGN KEY(site_id,source_epoch,month,basis,batch_id)
  REFERENCES ref_source_batch(site_id,source_epoch,month,basis,id) ON DELETE RESTRICT
);
CREATE TRIGGER ref_source_batch_no_update BEFORE UPDATE ON ref_source_batch BEGIN SELECT RAISE(ABORT,'immutable source batch'); END;
CREATE TRIGGER ref_source_batch_no_delete BEFORE DELETE ON ref_source_batch BEGIN SELECT RAISE(ABORT,'immutable source batch'); END;
CREATE TRIGGER ref_source_fact_no_update BEFORE UPDATE ON ref_source_fact BEGIN SELECT RAISE(ABORT,'immutable source fact'); END;
CREATE TRIGGER ref_source_fact_no_delete BEFORE DELETE ON ref_source_fact BEGIN SELECT RAISE(ABORT,'immutable source fact'); END;
UPDATE ref_control SET min_reader=10,min_writer=10 WHERE singleton=1;
