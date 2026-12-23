-- Maintenance-only capability certification, not runtime role provisioning.
-- Existing unversioned bindings are not auto-certified/backfilled.
CREATE TABLE site_usage.auth_access_certificates (
 role_oid oid PRIMARY KEY REFERENCES site_usage.auth_access(role_oid) ON DELETE RESTRICT,
 profile_version integer NOT NULL CHECK(profile_version>0),
 definition_digest bytea NOT NULL CHECK(octet_length(definition_digest)=32),
 approval_ref text NOT NULL CHECK(octet_length(approval_ref) BETWEEN 1 AND 256),
 certified_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TRIGGER auth_certificate_permanent BEFORE UPDATE OR DELETE ON site_usage.auth_access_certificates
 FOR EACH ROW EXECUTE FUNCTION site_usage.guard_permanent_row();
REVOKE ALL ON site_usage.auth_access_certificates FROM PUBLIC;
