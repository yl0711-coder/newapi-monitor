//go:build unix

package store

import (
	"database/sql"
	"encoding/json"
	ident "github.com/yl0711-coder/newapi-monitor/internal/finance/referral/identity"
	"github.com/yl0711-coder/newapi-monitor/internal/finance/referral/terms"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestOrganizationSchemaGuardsAndPagePlan(t *testing.T) {
	f := contractFixtureFor(t)
	org := f.observe(t, 17, 0, "Customer", []int64{1})
	queries := []string{
		`UPDATE ref_org_version SET name='different' WHERE id='` + org.ID + `'`,
		`DELETE FROM ref_org_version WHERE id='` + org.ID + `'`,
		`INSERT INTO ref_org_member VALUES('` + org.ID + `',2)`,
		`DELETE FROM ref_org_member WHERE version_id='` + org.ID + `'`,
		`UPDATE ref_org_context SET agency_id='` + strings.Repeat("f", 32) + `'`,
		`DELETE FROM ref_org_context`,
		`DELETE FROM ref_org_head`,
		`INSERT INTO ref_org_context VALUES('` + org.OrganizationID + `','main','e1','` + strings.Repeat("b", 32) + `','unapproved',NULL,NULL)`,
	}
	for i, q := range queries {
		if e := f.s.write(bg, func(c *sql.Conn) error { _, e := c.ExecContext(bg, q); return e }); e == nil {
			t.Fatal("immutable/typed constraint missed", i)
		}
	}
	if e := f.s.Read(bg, func(tx *sql.Tx) error {
		rows, e := tx.Query("EXPLAIN QUERY PLAN "+orgPageSelect, "main", "e1", strings.Repeat("b", 32), "", 26)
		if e != nil {
			return e
		}
		defer rows.Close()
		indexed := false
		for rows.Next() {
			var a, b, c int
			var detail string
			if e = rows.Scan(&a, &b, &c, &detail); e != nil {
				return e
			}
			if strings.Contains(detail, "ref_org_context_page") {
				indexed = true
			}
			if strings.Contains(detail, "SCAN v") || strings.Contains(detail, "USE TEMP B-TREE") {
				t.Fatal("page scans history or sorts", detail)
			}
		}
		if !indexed {
			t.Fatal("organization page lacks bounded scope index")
		}
		return rows.Err()
	}); e != nil {
		t.Fatal(e)
	}
}
func TestVersionEightDefaultFactsAndIdempotencySurviveUpgrade(t *testing.T) {
	o := versionOne(t)
	db, e := openDB(bg, filepath.Join(o.Directory, "referral.sqlite"), false)
	if e != nil {
		t.Fatal(e)
	}
	c, e := db.Conn(bg)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	defer c.Close()
	for i, s := range migrationScripts()[1:8] {
		if e = upgradeStep(bg, c, i+2, s, Identity{DatabaseID: o.DatabaseID}, o.Environment); e != nil {
			t.Fatal(e)
		}
	}
	if _, e = c.ExecContext(bg, "BEGIN IMMEDIATE"); e != nil {
		t.Fatal(e)
	}
	agency, scope, key, id := strings.Repeat("b", 32), strings.Repeat("c", 32), strings.Repeat("d", 32), strings.Repeat("e", 32)
	now := time.Now().Unix()
	for _, step := range []struct {
		sql  string
		args []any
	}{{"INSERT INTO ref_agency VALUES(?,'legacy partner',1,1)", []any{agency}}, {"INSERT INTO ref_scope VALUES(?,0)", []any{scope}}, {"INSERT INTO ref_scope_agency VALUES(?,?)", []any{scope, agency}}, {"UPDATE ref_scope SET sealed=1 WHERE id=?", []any{scope}}} {
		if _, e = c.ExecContext(bg, step.sql, step.args...); e != nil {
			t.Fatal(e)
		}
	}
	people := []string{strings.Repeat("a", 32), strings.Repeat("f", 32)}
	for n, staff := range people {
		person := []string{"author", "approver"}[n]
		if _, e = c.ExecContext(bg, "INSERT INTO ref_staff VALUES(?,'main','e1',?,?,1,1,1)", staff, 101+n, person); e != nil {
			t.Fatal(e)
		}
		if _, e = c.ExecContext(bg, "INSERT INTO ref_grant_rev VALUES(?,1,?,?,?,?)", staff, int64(ident.Read|ident.Manage|ident.Approve), scope, "old-operator", "old approved roster"); e != nil {
			t.Fatal(e)
		}
		if _, e = c.ExecContext(bg, "INSERT INTO ref_grant_validity VALUES(?,1,?,?,?,?,?)", staff, scope, now-60, now+86400, "old-proof", "old-owner"); e != nil {
			t.Fatal(e)
		}
	}
	in := contractProposal(t, "old-default-key", 0, 800)
	b, e := json.Marshal(in.Intervals)
	if e != nil {
		t.Fatal(e)
	}
	legacyPayload := string(b)
	if strings.Contains(legacyPayload, "RenumberRef") || strings.Contains(legacyPayload, "RenewalRef") {
		t.Fatal("default payload format drifted")
	}
	if _, e = c.ExecContext(bg, "INSERT INTO ref_timeline_key VALUES(?,'default','main','e1',0,NULL,?)", key, agency); e != nil {
		t.Fatal(e)
	}
	if _, e = c.ExecContext(bg, `INSERT INTO ref_timeline_rev VALUES(?,?,'default','main','e1',1,0,NULL,?,'author',?,?,?, ?,0)`, id, key, people[0], in.EvidenceRef, in.Reason, now, digest(legacyPayload)); e != nil {
		t.Fatal(e)
	}
	p := in.Intervals[0]
	if _, e = c.ExecContext(bg, `INSERT INTO ref_timeline_interval VALUES(?,'default','main','e1',?,?,NULL,NULL,'paid',800,?,?)`, id, p.From, p.Until, p.PolicyRef, p.AgreementRef); e != nil {
		t.Fatal(e)
	}
	if _, e = c.ExecContext(bg, "UPDATE ref_timeline_rev SET sealed=1 WHERE id=?", id); e != nil {
		t.Fatal(e)
	}
	recovery, e := activeRecovery(bg, c)
	if e != nil {
		t.Fatal(e)
	}
	for _, step := range []struct {
		sql  string
		args []any
	}{{`INSERT INTO ref_timeline_approval VALUES(?,?,'approver',1,1,7,?,'old-approval','approved')`, []any{id, people[1], recovery.Incarnation}}, {"UPDATE ref_timeline_approval SET state='used' WHERE revision_id=?", []any{id}}, {"INSERT INTO ref_timeline_head VALUES(?,?)", []any{key, id}}} {
		if _, e = c.ExecContext(bg, step.sql, step.args...); e != nil {
			t.Fatal(e)
		}
	}
	payload, e := json.Marshal(in)
	if e != nil {
		t.Fatal(e)
	}
	command := Command{people[0], "terms.propose-default", in.Key, digest(string(payload)), in.Reason}
	result, e := c.ExecContext(bg, "INSERT INTO ref_audit(actor,action,resource,reason,occurred_at) VALUES(?,?,?,?,?)", command.Actor, command.Action, id, command.Reason, now)
	if e != nil {
		t.Fatal(e)
	}
	seq, e := result.LastInsertId()
	if e != nil {
		t.Fatal(e)
	}
	if _, e = c.ExecContext(bg, "INSERT INTO ref_dedup VALUES(?,?,?,?,?,?)", command.Actor, command.Action, command.Key, command.fingerprint(), id, seq); e != nil {
		t.Fatal(e)
	}
	if _, e = c.ExecContext(bg, "COMMIT"); e != nil {
		t.Fatal(e)
	}
	_ = c.Close()
	_ = db.Close()
	upgraded, e := Upgrade(bg, o, filepath.Join(t.TempDir(), "backups"))
	if e != nil || upgraded.FromVersion != 8 || upgraded.ToVersion != SchemaVersion {
		t.Fatal(upgraded, e)
	}
	s, e := Open(bg, o)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	issuer, e := NewStaffSessions(s, testAuthority{})
	if e != nil {
		t.Fatal(e)
	}
	delivery, e := issuer.Issue(bg, StaffLogin{Subject: ident.Subject{SiteID: "main", SourceEpoch: "e1", UserID: 101}, SourceVersion: 7, Role: 100, MonitorToken: "qualified-new-monitor-session", MonitorExpiresAt: time.Now().Add(time.Hour)})
	if e != nil {
		t.Fatal(e)
	}
	auth, e := ident.New(s, testAuthority{})
	if e != nil {
		t.Fatal(e)
	}
	proof, e := auth.AuthorizeStaff(bg, delivery.Token, "qualified-new-monitor-session", ident.Manage)
	if e != nil {
		t.Fatal(e)
	}
	service, e := NewContractTerms(s, testAuthority{}, "main", "e1")
	if e != nil {
		t.Fatal(e)
	}
	replay, e := service.ProposeDefault(bg, delivery.Token, proof, in)
	if e != nil || !replay.Replayed || replay.Resource != id {
		t.Fatal("old default command cannot reconcile", replay, e)
	}
	proof, e = auth.AuthorizeStaff(bg, delivery.Token, "qualified-new-monitor-session", ident.Read)
	if e != nil {
		t.Fatal(e)
	}
	v, e := service.Revision(bg, delivery.Token, proof, id)
	if e != nil || len(v.Intervals) != 1 || v.Intervals[0].RateBPS != 800 || v.Approval.State != "used" || v.Digest != digest(legacyPayload) {
		t.Fatal(v, e)
	}
	backup, e := openDB(bg, upgraded.BackupPath, true)
	if e != nil {
		t.Fatal(e)
	}
	defer backup.Close()
	var version int
	if e = backup.QueryRow("PRAGMA user_version").Scan(&version); e != nil || version != 8 {
		t.Fatal(version, e)
	}
	if _, e = terms.Normalize(terms.Default, v.Intervals); e != nil {
		t.Fatal(e)
	}
}
