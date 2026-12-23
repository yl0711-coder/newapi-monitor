//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"errors"
	"testing"
)

func TestPGUnversionedV13AuthProfileUpgradeIsExplicitAndFailClosed(t *testing.T) {
	for _, missing := range []bool{false, true} {
		name := "complete"
		if missing {
			name = "revoked"
		}
		t.Run(name, func(t *testing.T) {
			f := legacyDirectoryFixture(t)
			migrateThrough(t, f.db, 13)
			s := AuthAccessSpec{"site_usage_test_cert_read", "site_usage_test_cert_session", "site_usage_test_cert_admin", "current_certification"}
			for _, r := range s.roles() {
				f.roles = append(f.roles, r.name)
				execSQL(t, f.db, "CREATE ROLE "+quoteAccessIdentifier(r.name)+" NOLOGIN NOINHERIT")
				execSQL(t, f.db, "INSERT INTO site_usage.auth_access(kind,role_name,role_oid,approval_ref) SELECT $1,$2,oid,'legacy_v13' FROM pg_roles WHERE rolname=$2", r.kind, r.name)
				execSQL(t, f.db, "GRANT USAGE ON SCHEMA site_usage TO "+quoteAccessIdentifier(r.name))
			}
			// Frozen v13 grants, not generated from the current privilege manifest.
			execSQL(t, f.db, "GRANT SELECT ON site_usage.schema_migrations,site_usage.auth_access,site_usage.auth_principals,site_usage.auth_sessions,site_usage.auth_grants,site_usage.auth_session_sources,site_usage.auth_command_receipts,site_usage.auth_mutation_audit TO "+quoteAccessIdentifier(s.Read))
			execSQL(t, f.db, "GRANT SELECT ON site_usage.schema_migrations,site_usage.auth_access,site_usage.auth_principals,site_usage.auth_sessions,site_usage.auth_session_sources,site_usage.auth_command_receipts TO "+quoteAccessIdentifier(s.Session))
			execSQL(t, f.db, "GRANT INSERT ON site_usage.auth_sessions,site_usage.auth_session_sources,site_usage.auth_command_receipts TO "+quoteAccessIdentifier(s.Session))
			execSQL(t, f.db, "GRANT UPDATE(user_id) ON site_usage.auth_principals TO "+quoteAccessIdentifier(s.Session))
			execSQL(t, f.db, "GRANT UPDATE(revision,active) ON site_usage.auth_sessions TO "+quoteAccessIdentifier(s.Session))
			execSQL(t, f.db, "GRANT SELECT ON site_usage.schema_migrations,site_usage.auth_access,site_usage.auth_principals,site_usage.auth_sessions,site_usage.auth_grants,site_usage.auth_command_receipts,site_usage.auth_mutation_audit TO "+quoteAccessIdentifier(s.Admin))
			execSQL(t, f.db, "GRANT INSERT ON site_usage.auth_principals,site_usage.auth_grants,site_usage.auth_command_receipts TO "+quoteAccessIdentifier(s.Admin))
			execSQL(t, f.db, "GRANT UPDATE(revision,active,approval_ref) ON site_usage.auth_principals TO "+quoteAccessIdentifier(s.Admin))
			execSQL(t, f.db, "GRANT UPDATE(revision,active) ON site_usage.auth_sessions TO "+quoteAccessIdentifier(s.Admin))
			execSQL(t, f.db, "GRANT UPDATE(revision,active,usage_read,directory_read,expires_at,approval_ref) ON site_usage.auth_grants TO "+quoteAccessIdentifier(s.Admin))
			if missing {
				execSQL(t, f.db, "REVOKE SELECT ON site_usage.auth_session_sources FROM "+quoteAccessIdentifier(s.Read))
			}
			n, e := Migrate(context.Background(), f.db)
			reviewOK(t, e)
			if n != 7 {
				t.Fatal(n)
			}
			var certificates int
			reviewOK(t, f.db.QueryRow("SELECT count(*) FROM site_usage.auth_access_certificates").Scan(&certificates))
			if certificates != 0 {
				t.Fatal("migration auto-certified")
			}
			e = InstallAuthAccess(context.Background(), f.db, s)
			if missing {
				if !errors.Is(e, ErrAccessUnsafe) {
					t.Fatal(e)
				}
				reviewOK(t, f.db.QueryRow("SELECT count(*) FROM site_usage.auth_access_certificates").Scan(&certificates))
				if certificates != 0 {
					t.Fatal("partial certificate survived")
				}
				var granted bool
				reviewOK(t, f.db.QueryRow("SELECT has_table_privilege($1,'site_usage.auth_session_sources','SELECT')", s.Read).Scan(&granted))
				if granted {
					t.Fatal("revocation restored")
				}
			} else {
				reviewOK(t, e)
				reviewOK(t, f.db.QueryRow("SELECT count(*) FROM site_usage.auth_access_certificates WHERE profile_version=1").Scan(&certificates))
				if certificates != 3 {
					t.Fatal(certificates)
				}
				reviewOK(t, InstallAuthAccess(context.Background(), f.db, s))
				rejectSQL(t, f.db, "DELETE FROM site_usage.auth_access_certificates", "23514")
				rejectSQL(t, f.db, "UPDATE site_usage.auth_access_certificates SET profile_version=2", "23514")
			}
		})
	}
}
