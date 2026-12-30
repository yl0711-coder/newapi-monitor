CREATE TABLE ref_recovery (
    singleton INTEGER PRIMARY KEY REFERENCES ref_control(singleton) ON DELETE RESTRICT CHECK(singleton=1),
    incarnation TEXT NOT NULL UNIQUE CHECK(length(incarnation)=32),
    state TEXT NOT NULL CHECK(state IN ('active','quarantined')),
    proof_ref TEXT NOT NULL DEFAULT '',
    updated_at INTEGER NOT NULL CHECK(typeof(updated_at)='integer' AND updated_at>0)
);
ALTER TABLE ref_job ADD COLUMN recovery_id TEXT NOT NULL DEFAULT '';
UPDATE ref_control SET min_reader=2,min_writer=2 WHERE singleton=1;
