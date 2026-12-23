-- Old sessions remain unbound and cannot be used by QualifiedAuthority.
-- No inferred version/backfill from the current state of the source.
CREATE TABLE site_usage.auth_session_sources (
 session_id text COLLATE "C" PRIMARY KEY REFERENCES site_usage.auth_sessions ON DELETE RESTRICT,
 source_revision bigint NOT NULL CHECK(source_revision>0)
);
CREATE TRIGGER auth_session_source_permanent BEFORE UPDATE OR DELETE ON site_usage.auth_session_sources
 FOR EACH ROW EXECUTE FUNCTION site_usage.guard_permanent_row();
REVOKE ALL ON site_usage.auth_session_sources FROM PUBLIC;
