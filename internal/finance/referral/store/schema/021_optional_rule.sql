-- A partner may exist before a commission rule is agreed. Without one (ruled=0)
-- consumption, cost and gross profit are still kept, but no share is calculated;
-- method and rate then hold no meaning. Everything saved earlier has a rule.
ALTER TABLE ref_management_agency ADD COLUMN ruled INTEGER NOT NULL DEFAULT 1 CHECK(ruled=1 OR (ruled=0 AND rate_bps=0));
ALTER TABLE ref_earnings_edition ADD COLUMN ruled INTEGER NOT NULL DEFAULT 1 CHECK(ruled=1 OR (ruled=0 AND rate_bps=0));
UPDATE ref_control SET min_reader=21,min_writer=21 WHERE singleton=1;
