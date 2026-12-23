-- Service roles are provisioned separately by the database operator. This
-- migration does NOT create/alter roles or grant access to application data.
CREATE TABLE site_usage.access_bindings (
    site_id text COLLATE "C" NOT NULL,
    source_epoch bigint NOT NULL,
    kind text NOT NULL CHECK (kind IN ('writer','report','directory','ops','reader_owner')),
    role_name name NOT NULL UNIQUE,
    role_oid oid NOT NULL UNIQUE,
    config_digest bytea NOT NULL CHECK (octet_length(config_digest)=32),
    approval_ref text NOT NULL CHECK (octet_length(approval_ref) BETWEEN 1 AND 256),
    installed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (site_id,source_epoch,kind),
    FOREIGN KEY (site_id,source_epoch) REFERENCES site_usage.origins ON DELETE RESTRICT
);
CREATE TRIGGER guard_access_binding BEFORE UPDATE OR DELETE ON site_usage.access_bindings
 FOR EACH ROW EXECUTE FUNCTION site_usage.guard_permanent_row();
REVOKE ALL ON site_usage.access_bindings FROM PUBLIC;
