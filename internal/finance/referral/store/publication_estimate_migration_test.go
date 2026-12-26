//go:build unix

package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
)

var publicationTables = []string{"ref_publication_review", "ref_publication_decision", "ref_edition_item", "ref_edition_guard", "ref_edition", "ref_edition_seal", "ref_edition_membership", "ref_edition_live", "ref_publication_adoption"}

func publicationRows(t *testing.T, s *Store) map[string]string {
	t.Helper()
	out := map[string]string{}
	if e := s.Read(bg, func(tx *sql.Tx) error {
		for _, table := range publicationTables {
			rows, e := tx.QueryContext(bg, "SELECT * FROM "+table+" ORDER BY 1")
			if e != nil {
				return e
			}
			cols, e := rows.Columns()
			if e != nil {
				_ = rows.Close()
				return e
			}
			var all [][]any
			for rows.Next() {
				v := make([]any, len(cols))
				p := make([]any, len(cols))
				for i := range v {
					p[i] = &v[i]
				}
				if e = rows.Scan(p...); e != nil {
					break
				}
				all = append(all, v)
			}
			if e == nil {
				e = rows.Err()
			}
			_ = rows.Close()
			if e != nil {
				return e
			}
			raw, _ := json.Marshal(all)
			out[table] = string(raw)
		}
		return nil
	}); e != nil {
		t.Fatal(e)
	}
	return out
}

// Test-only reconstruction of the exact frozen 013 graph, retaining the domain
// generated rows. No production downgrade path is installed or exercised.
func publicationAt13(t *testing.T, f *publicationFixture) {
	t.Helper()
	if count(t, f.s, "ref_publication_estimate") != 0 {
		t.Fatal("cannot reconstruct 013 with estimates")
	}
	if e := f.s.Close(); e != nil {
		t.Fatal(e)
	}
	db, e := openDB(bg, filepath.Join(f.options.Directory, "referral.sqlite"), false)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	c, e := db.Conn(bg)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	start := strings.Index(estimatePublicationSQL, "CREATE TABLE ref_publication_review")
	end := strings.Index(estimatePublicationSQL, "CREATE TABLE ref_publication_estimate")
	restore := strings.Index(estimatePublicationSQL, "INSERT INTO ref_publication_review SELECT")
	if start < 0 || end < 0 || restore < 0 {
		t.Fatal("migration fixture sections")
	}
	if _, e = c.ExecContext(bg, "BEGIN IMMEDIATE"); e != nil {
		t.Fatal(e)
	}
	defer rollbackConnection(c)
	for _, table := range []string{"ref_earnings_item", "ref_earnings_head", "ref_earnings_edition", "ref_earnings_close", "ref_management_group", "ref_management_change", "ref_management_agency", "ref_import_job_admission", "ref_import_admission_revocation", "ref_source_binding_revocation", "ref_import_admission", "ref_source_binding"} {
		var n int
		if e = c.QueryRowContext(bg, "SELECT count(*) FROM "+table).Scan(&n); e != nil || n != 0 {
			t.Fatal("cannot reconstruct 013 with source evidence", table, n, e)
		}
		if _, e = c.ExecContext(bg, "DROP TABLE "+table); e != nil {
			t.Fatal(e)
		}
	}
	script := "DROP INDEX ref_audit_actor; DROP TABLE ref_principal_original; DROP TRIGGER ref_publication_daily_decision; DROP TABLE ref_publication_daily; DROP TABLE ref_day_org_snapshot; DROP TABLE ref_day_head; DROP TABLE ref_day_acceptance; DROP TABLE ref_day_chunk; DROP TABLE ref_day_fact; DROP TABLE ref_day_batch; DROP TABLE ref_publication_estimate;\n" + estimatePublicationSQL[:start] + publicationSQL + "\n" + estimatePublicationSQL[restore:end] + "\nDELETE FROM ref_schema_migration WHERE version>=14; PRAGMA user_version=13;"
	if _, e = c.ExecContext(bg, script); e != nil {
		t.Fatal(e)
	}
	if _, e = c.ExecContext(bg, "COMMIT"); e != nil {
		t.Fatal(e)
	}
}
func reopenPublicationFixture(t *testing.T, f *publicationFixture) {
	t.Helper()
	s, e := Open(bg, f.options)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { _ = s.Close() })
	f.s = s
	f.contracts, e = NewContractTerms(s, testAuthority{}, "main", "e1")
	if e != nil {
		t.Fatal(e)
	}
	f.auth, e = ident.New(s, nil)
	if e != nil {
		t.Fatal(e)
	}
	f.staffFixture.auth, e = ident.New(s, testAuthority{})
	if e != nil {
		t.Fatal(e)
	}
	f.issuer, e = NewStaffSessions(s, testAuthority{})
	if e != nil {
		t.Fatal(e)
	}
}
func TestEstimateMigrationPreservesNonemptyVersion13AndRevokedGuards(t *testing.T) {
	f := publicationFixtureFor(t)
	usage := f.request("usage", "old-usage", 0)
	usageID := estimatePublish(t, f, usage)
	roster := f.request("roster", "old-roster", 0)
	estimatePublish(t, f, roster)
	if _, e := f.contracts.WithdrawPublication(bg, f.tokens[101].Token, f.proof(t, 101, ident.Publish), "old-withdraw", "existing revoked guard", roster.AgencyID, roster.OrganizationID, "2026-11", "roster", 1); e != nil {
		t.Fatal(e)
	}
	before := publicationRows(t, f.s)
	publicationAt13(t, f)
	if _, e := Open(bg, f.options); !errors.Is(e, ErrSchema) {
		t.Fatal("v14 implicitly opened/migrated old database", e)
	}
	backup := filepath.Join(t.TempDir(), "backups")
	original := estimatePublicationSQL
	estimatePublicationSQL += "\nTHIS MUST FAIL;"
	_, failure := Upgrade(bg, f.options, backup)
	estimatePublicationSQL = original
	if failure == nil {
		t.Fatal("fault did not reject upgrade")
	}
	result, e := Upgrade(bg, f.options, backup)
	if e != nil || result.FromVersion != 13 || result.ToVersion != SchemaVersion || result.BackupPath == "" {
		t.Fatal(result, e)
	}
	reopenPublicationFixture(t, f)
	if after := publicationRows(t, f.s); !reflect.DeepEqual(before, after) {
		t.Fatal("publication records changed during graph expansion")
	}
	if _, _, e = f.contracts.ReadPublicationReview(bg, f.tokens[101].Token, f.proof(t, 101, ident.Read), usageID); e != nil {
		t.Fatal("old payload digest incompatible", e)
	}
	if set, e := f.read(t, "usage", nil); e != nil || len(set.Items) != 1 || *set.Items[0].UsageMicro != "480000000" {
		t.Fatal("old usage lost", e)
	}
	if set, e := f.read(t, "roster", nil); e != nil || len(set.Items) != 0 {
		t.Fatal("withdrawn roster revived", e)
	}
	if e = f.s.Read(bg, func(tx *sql.Tx) error {
		rows, e := tx.QueryContext(bg, "PRAGMA foreign_key_check")
		if e != nil {
			return e
		}
		defer rows.Close()
		if rows.Next() {
			return ErrSchema
		}
		return rows.Err()
	}); e != nil {
		t.Fatal(e)
	}
	if e = f.s.write(bg, func(c *sql.Conn) error {
		_, e := c.ExecContext(bg, "UPDATE ref_publication_review SET evidence_ref='changed'")
		return e
	}); e == nil {
		t.Fatal("immutable review trigger lost")
	}
}
