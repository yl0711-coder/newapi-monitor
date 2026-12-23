-- Dedicated service identities are installed explicitly, never seeded here.
CREATE TABLE site_usage.auth_access (
 kind text COLLATE "C" PRIMARY KEY CHECK(kind IN ('auth_read','session_write','grant_admin')),
 role_name name NOT NULL UNIQUE,
 role_oid oid NOT NULL UNIQUE,
 approval_ref text NOT NULL CHECK(octet_length(approval_ref) BETWEEN 1 AND 256),
 registered_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TRIGGER auth_access_permanent BEFORE UPDATE OR DELETE ON site_usage.auth_access
 FOR EACH ROW EXECUTE FUNCTION site_usage.guard_permanent_row();
REVOKE ALL ON site_usage.auth_access FROM PUBLIC;
