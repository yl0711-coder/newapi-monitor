//go:build unix

package store

import (
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"
)

func TestContractSchemaGuardsAndQueryPlans(t *testing.T) {
	f := contractFixtureFor(t)
	a := f.propose(t, contractProposal(t, "A", 0, 800))
	f.approve(t, a.Resource)
	f.activate(t, a.Resource)
	b := f.propose(t, contractProposal(t, "B", 1, 1000))
	f.approve(t, b.Resource)
	f.activate(t, b.Resource)
	var scope string
	if e := f.s.Read(bg, func(tx *sql.Tx) error {
		return tx.QueryRow("SELECT scope_id FROM ref_timeline_rev WHERE id=?", a.Resource).Scan(&scope)
	}); e != nil {
		t.Fatal(e)
	}
	cases := []struct {
		name, query string
		args        []any
	}{
		{"sealed append", `INSERT INTO ref_timeline_interval SELECT revision_id,kind,site_id,source_epoch,from_at+86400,until_at,org_id,agency_id,method,rate_bps,policy_ref,agreement_ref FROM ref_timeline_interval WHERE revision_id=?`, []any{a.Resource}},
		{"interval mutate", "UPDATE ref_timeline_interval SET rate_bps=999 WHERE revision_id=?", []any{a.Resource}},
		{"interval delete", "DELETE FROM ref_timeline_interval WHERE revision_id=?", []any{a.Resource}},
		{"revision mutate", "UPDATE ref_timeline_rev SET reason='changed' WHERE id=?", []any{a.Resource}},
		{"revision delete", "DELETE FROM ref_timeline_rev WHERE id=?", []any{a.Resource}},
		{"identity mutate", "UPDATE ref_timeline_key SET source_epoch='e2' WHERE id=?", []any{scope}},
		{"identity delete", "DELETE FROM ref_timeline_key WHERE id=?", []any{scope}},
		{"head rewind", "UPDATE ref_timeline_head SET revision_id=? WHERE scope_id=?", []any{a.Resource, scope}},
		{"head delete", "DELETE FROM ref_timeline_head WHERE scope_id=?", []any{scope}},
		{"approval resurrect", "UPDATE ref_timeline_approval SET state='approved' WHERE revision_id=?", []any{a.Resource}},
		{"approval mutate", "UPDATE ref_timeline_approval SET evidence_ref='changed' WHERE revision_id=?", []any{a.Resource}},
		{"approval delete", "DELETE FROM ref_timeline_approval WHERE revision_id=?", []any{a.Resource}},
		{"duplicate nullable key", `INSERT INTO ref_timeline_key VALUES(?,'default','main','e1',0,NULL,?)`, []any{strings.Repeat("f", 32), strings.Repeat("b", 32)}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := f.s.write(bg, func(conn *sql.Conn) error { _, e := conn.ExecContext(bg, c.query, c.args...); return e })
			if e == nil {
				t.Fatal("constraint accepted", c.query)
			}
		})
	}
	for _, q := range []string{`SELECT * FROM ref_timeline_key WHERE kind='default' AND site_id='main' AND source_epoch='e1' AND agency_id='` + strings.Repeat("b", 32) + `'`, `SELECT * FROM ref_timeline_rev WHERE scope_id='` + scope + `' ORDER BY revision DESC LIMIT 26`, `SELECT * FROM ref_timeline_interval WHERE revision_id='` + a.Resource + `' ORDER BY from_at`} {
		e := f.s.Read(bg, func(tx *sql.Tx) error {
			rows, e := tx.Query("EXPLAIN QUERY PLAN " + q)
			if e != nil {
				return e
			}
			defer rows.Close()
			indexed := false
			for rows.Next() {
				var x, y, z int
				var detail string
				if e = rows.Scan(&x, &y, &z, &detail); e != nil {
					return e
				}
				if strings.Contains(detail, "USING INDEX") {
					indexed = true
				}
				if strings.Contains(detail, "USE TEMP B-TREE") {
					t.Fatal(detail)
				}
			}
			if !indexed {
				t.Fatal("no indexed lookup", q)
			}
			return rows.Err()
		})
		if e != nil {
			t.Fatal(e)
		}
	}
}
func TestContractUnsealedTypeNullAndOverlapGuards(t *testing.T) {
	f := contractFixtureFor(t)
	a := f.propose(t, contractProposal(t, "A", 0, 800))
	var r TermRevision
	if e := f.s.Read(bg, func(tx *sql.Tx) error { var e error; r, e = f.contracts.readRevision(bg, tx, a.Resource); return e }); e != nil {
		t.Fatal(e)
	}
	// Each malformed insert is rolled back, not retained as a test artifact.
	for _, kind := range []string{"method-null", "policy-null", "agreement-null", "bad-rate", "cross-source", "overlap", "self-approval", "unapproved-head"} {
		t.Run(kind, func(t *testing.T) {
			e := f.s.write(bg, func(c *sql.Conn) error {
				if kind == "self-approval" {
					_, e := c.ExecContext(bg, `INSERT INTO ref_timeline_approval VALUES(?,?,?,?,?,?,?,'evidence','approved')`, a.Resource, r.Actor, r.PersonID, 1, 1, 7, strings.Repeat("a", 32))
					return e
				}
				if kind == "unapproved-head" {
					_, e := c.ExecContext(bg, "INSERT INTO ref_timeline_head VALUES(?,?)", r.ScopeID, r.ID)
					return e
				}
				id := strings.Repeat("e", 32)
				_, e := c.ExecContext(bg, `INSERT INTO ref_timeline_rev SELECT ?,scope_id,kind,site_id,source_epoch,revision+1,base_revision,previous_id,actor,person_id,evidence_ref,reason,recorded_at,payload_digest,0 FROM ref_timeline_rev WHERE id=?`, id, a.Resource)
				if e != nil {
					return e
				}
				from, until := int64(1793462400), int64(253402271999)
				method, policy, agreement := any("paid"), any("synthetic-policy"), any("contract")
				rate := 1000
				epoch := "e1"
				switch kind {
				case "method-null":
					method = nil
				case "policy-null":
					policy = nil
				case "agreement-null":
					agreement = nil
				case "bad-rate":
					rate = 10001
				case "cross-source":
					epoch = "other"
				case "overlap":
					if _, e = c.ExecContext(bg, `INSERT INTO ref_timeline_interval VALUES(?,'default','main','e1',?,?,NULL,NULL,'paid',800,'policy','contract')`, id, from, until); e != nil {
						return e
					}
				}
				_, e = c.ExecContext(bg, `INSERT INTO ref_timeline_interval VALUES(?,'default','main',?,?,?,NULL,NULL,?,?,?,?)`, id, epoch, from, until, method, rate, policy, agreement)
				return e
			})
			if e == nil {
				t.Fatal("malformed timeline accepted")
			}
		})
	}
	if count(t, f.s, "ref_timeline_rev") != 1 || count(t, f.s, "ref_timeline_interval") != 1 || count(t, f.s, "ref_timeline_head") != 0 {
		t.Fatal("failed inserts retained partial state")
	}
}
func TestContractVersionSevenUpgradePreservesFacts(t *testing.T) {
	o := versionOne(t)
	db, e := openDB(bg, filepath.Join(o.Directory, "referral.sqlite"), false)
	if e != nil {
		t.Fatal(e)
	}
	c, e := db.Conn(bg)
	if e != nil {
		t.Fatal(e)
	}
	for i, script := range migrationScripts()[1:7] {
		if e = upgradeStep(bg, c, i+2, script, Identity{DatabaseID: o.DatabaseID}, o.Environment); e != nil {
			t.Fatal(e)
		}
	}
	if _, e = c.ExecContext(bg, "INSERT INTO ref_agency VALUES(?,'retained partner',1,1)", strings.Repeat("b", 32)); e != nil {
		t.Fatal(e)
	}
	_ = c.Close()
	_ = db.Close()
	if _, e = Open(bg, o); !errors.Is(e, ErrSchema) {
		t.Fatal("implicit upgrade", e)
	}
	out, e := Upgrade(bg, o, filepath.Join(t.TempDir(), "backups"))
	if e != nil || out.FromVersion != 7 || out.ToVersion != SchemaVersion {
		t.Fatal(out, e)
	}
	s, e := Open(bg, o)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	if count(t, s, "ref_agency") != 1 || count(t, s, "ref_engine_lock") != 1 || count(t, s, "ref_timeline_rev") != 0 {
		t.Fatal("facts lost or synthetic terms invented")
	}
	backup, e := openDB(bg, out.BackupPath, true)
	if e != nil {
		t.Fatal(e)
	}
	defer backup.Close()
	var v, n int
	if e = backup.QueryRow("PRAGMA user_version").Scan(&v); e != nil || v != 7 {
		t.Fatal(v, e)
	}
	if e = backup.QueryRow("SELECT count(*) FROM ref_agency").Scan(&n); e != nil || n != 1 {
		t.Fatal(n, e)
	}
}
