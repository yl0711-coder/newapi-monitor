-- The password set in Monitor stays valid next to the one a partner chooses.
-- Both are Argon2id records. Every change also advances credential_revision of
-- the principal in the same transaction, so earlier sessions end.
CREATE TABLE ref_principal_original (
 principal_id TEXT PRIMARY KEY REFERENCES ref_principal(id) ON DELETE RESTRICT,
 password_record TEXT NOT NULL CHECK(length(password_record) BETWEEN 1 AND 256)
);
CREATE INDEX ref_audit_actor ON ref_audit(actor,action,seq);
UPDATE ref_control SET min_reader=20,min_writer=20 WHERE singleton=1;
