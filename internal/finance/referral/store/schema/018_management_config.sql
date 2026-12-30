-- Current operational configuration. Does not grant financial scope, create
-- portal credentials, adopt historical attribution or rewrite issued reports.
CREATE TABLE ref_management_agency (
 agency_id TEXT NOT NULL REFERENCES ref_agency(id) ON DELETE RESTRICT,
 site_id TEXT NOT NULL, source_epoch TEXT NOT NULL,
 owner_staff_id TEXT NOT NULL REFERENCES ref_staff(id) ON DELETE RESTRICT,
 name TEXT NOT NULL CHECK(length(name) BETWEEN 1 AND 128),
 name_key TEXT NOT NULL,
 newapi_account TEXT NOT NULL CHECK(length(newapi_account)<=128),
 method TEXT NOT NULL CHECK(method IN ('profit','revenue')),
 rate_bps INTEGER NOT NULL CHECK(typeof(rate_bps)='integer' AND rate_bps BETWEEN 0 AND 10000),
 revision INTEGER NOT NULL CHECK(revision>0),
 PRIMARY KEY(agency_id,site_id,source_epoch),
 UNIQUE(site_id,source_epoch,name_key)
);
CREATE UNIQUE INDEX ref_management_account_unique ON ref_management_agency(site_id,source_epoch,newapi_account) WHERE newapi_account<>'';
CREATE TABLE ref_management_change (
 id TEXT PRIMARY KEY CHECK(length(id)=32),
 site_id TEXT NOT NULL,source_epoch TEXT NOT NULL,
 kind TEXT NOT NULL CHECK(kind IN ('agency','association')),
 resource TEXT NOT NULL,payload TEXT NOT NULL,
 actor TEXT NOT NULL REFERENCES ref_staff(id) ON DELETE RESTRICT,
 recorded_at INTEGER NOT NULL CHECK(recorded_at>0)
);
CREATE TRIGGER ref_management_change_fixed BEFORE UPDATE ON ref_management_change BEGIN SELECT RAISE(ABORT,'immutable management change'); END;
CREATE TRIGGER ref_management_change_retain BEFORE DELETE ON ref_management_change BEGIN SELECT RAISE(ABORT,'retain management history'); END;
CREATE TABLE ref_management_group (
 site_id TEXT NOT NULL,source_epoch TEXT NOT NULL,directory_epoch TEXT NOT NULL,
 group_id INTEGER NOT NULL CHECK(typeof(group_id)='integer' AND group_id>0),
 agency_id TEXT REFERENCES ref_agency(id) ON DELETE RESTRICT,
 revision INTEGER NOT NULL CHECK(revision>0),
 change_id TEXT NOT NULL REFERENCES ref_management_change(id) ON DELETE RESTRICT,
 PRIMARY KEY(site_id,source_epoch,directory_epoch,group_id)
);
UPDATE ref_control SET min_reader=18,min_writer=18 WHERE singleton=1;
