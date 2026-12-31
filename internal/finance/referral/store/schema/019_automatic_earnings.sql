-- Automatic monthly earnings from a finalized Recon close. Every generated
-- result is an immutable edition with its own frozen rule, customers and names.
-- Later configuration, directory or password changes never touch it.
CREATE TABLE ref_earnings_close (
 site_id TEXT NOT NULL,source_epoch TEXT NOT NULL,
 month TEXT NOT NULL CHECK(length(month)=7),
 sequence INTEGER NOT NULL CHECK(typeof(sequence)='integer' AND sequence>0),
 batch_id TEXT NOT NULL REFERENCES ref_source_acceptance(batch_id) ON DELETE RESTRICT,
 adopted_at INTEGER NOT NULL CHECK(adopted_at>0),
 PRIMARY KEY(site_id,source_epoch,month,sequence)
);
CREATE TRIGGER ref_earnings_close_fixed BEFORE UPDATE ON ref_earnings_close BEGIN SELECT RAISE(ABORT,'immutable adopted close'); END;
CREATE TRIGGER ref_earnings_close_retain BEFORE DELETE ON ref_earnings_close BEGIN SELECT RAISE(ABORT,'retain adopted close'); END;
CREATE TABLE ref_earnings_edition (
 id TEXT PRIMARY KEY CHECK(length(id)=32),
 site_id TEXT NOT NULL,source_epoch TEXT NOT NULL,
 agency_id TEXT NOT NULL REFERENCES ref_agency(id) ON DELETE RESTRICT,
 month TEXT NOT NULL,
 version INTEGER NOT NULL CHECK(typeof(version)='integer' AND version>0),
 sequence INTEGER NOT NULL,
 kind TEXT NOT NULL CHECK(kind IN ('first','new_close','recalculated')),
 method TEXT NOT NULL CHECK(method IN ('profit','revenue')),
 rate_bps INTEGER NOT NULL CHECK(typeof(rate_bps)='integer' AND rate_bps BETWEEN 0 AND 10000),
 customers INTEGER NOT NULL CHECK(customers BETWEEN 0 AND 2000),
 actor TEXT NOT NULL CHECK(length(actor) BETWEEN 1 AND 160),
 recorded_at INTEGER NOT NULL CHECK(recorded_at>0),
 UNIQUE(site_id,source_epoch,agency_id,month,version),
 UNIQUE(id,site_id,source_epoch,agency_id,month,version),
 FOREIGN KEY(site_id,source_epoch,month,sequence) REFERENCES ref_earnings_close(site_id,source_epoch,month,sequence) ON DELETE RESTRICT
);
CREATE TRIGGER ref_earnings_edition_fixed BEFORE UPDATE ON ref_earnings_edition BEGIN SELECT RAISE(ABORT,'immutable earnings edition'); END;
CREATE TRIGGER ref_earnings_edition_retain BEFORE DELETE ON ref_earnings_edition BEGIN SELECT RAISE(ABORT,'retain earnings edition'); END;
CREATE TABLE ref_earnings_item (
 id TEXT PRIMARY KEY CHECK(length(id)=32),
 edition_id TEXT NOT NULL REFERENCES ref_earnings_edition(id) ON DELETE RESTRICT,
 position INTEGER NOT NULL CHECK(position>0),
 directory_epoch TEXT NOT NULL,group_id INTEGER NOT NULL CHECK(group_id>0),
 name TEXT NOT NULL CHECK(length(name) BETWEEN 1 AND 128),
 revenue_micro INTEGER NOT NULL CHECK(typeof(revenue_micro)='integer'),
 cost_micro INTEGER,profit_micro INTEGER,
 estimate_fen INTEGER CHECK(estimate_fen IS NULL OR (typeof(estimate_fen)='integer' AND estimate_fen>=0)),
 cost_status TEXT NOT NULL CHECK(cost_status IN ('allocated','estimated','pending')),
 UNIQUE(edition_id,position),UNIQUE(edition_id,directory_epoch,group_id),
 CHECK((cost_status='pending' AND cost_micro IS NULL AND profit_micro IS NULL) OR
  (cost_status<>'pending' AND typeof(cost_micro)='integer' AND typeof(profit_micro)='integer' AND revenue_micro-cost_micro=profit_micro))
);
CREATE TRIGGER ref_earnings_item_fixed BEFORE UPDATE ON ref_earnings_item BEGIN SELECT RAISE(ABORT,'immutable earnings item'); END;
CREATE TRIGGER ref_earnings_item_retain BEFORE DELETE ON ref_earnings_item BEGIN SELECT RAISE(ABORT,'retain earnings item'); END;
CREATE TABLE ref_earnings_head (
 site_id TEXT NOT NULL,source_epoch TEXT NOT NULL,agency_id TEXT NOT NULL,month TEXT NOT NULL,
 edition_id TEXT NOT NULL,version INTEGER NOT NULL,
 paused INTEGER NOT NULL DEFAULT 0 CHECK(paused IN (0,1)),
 PRIMARY KEY(site_id,source_epoch,agency_id,month),
 FOREIGN KEY(edition_id,site_id,source_epoch,agency_id,month,version)
  REFERENCES ref_earnings_edition(id,site_id,source_epoch,agency_id,month,version) ON DELETE RESTRICT
);
-- An edition is complete in the transaction that makes it current.
CREATE TRIGGER ref_earnings_item_sealed BEFORE INSERT ON ref_earnings_item
WHEN EXISTS(SELECT 1 FROM ref_earnings_edition e JOIN ref_earnings_head h ON h.site_id=e.site_id AND h.source_epoch=e.source_epoch AND h.agency_id=e.agency_id AND h.month=e.month AND h.version>=e.version WHERE e.id=NEW.edition_id)
BEGIN SELECT RAISE(ABORT,'sealed earnings edition'); END;
CREATE TRIGGER ref_earnings_head_forward BEFORE UPDATE ON ref_earnings_head WHEN NEW.version<OLD.version BEGIN SELECT RAISE(ABORT,'earnings version moved backwards'); END;
CREATE INDEX ref_management_change_resource ON ref_management_change(site_id,source_epoch,kind,resource,recorded_at);
UPDATE ref_control SET min_reader=19,min_writer=19 WHERE singleton=1;
