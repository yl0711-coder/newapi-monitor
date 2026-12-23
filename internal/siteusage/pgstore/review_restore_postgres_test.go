//go:build siteusage_pgtest

package pgstore

import (
	"bytes"
	"context"
	"database/sql"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"net/url"
	"os"
	"os/exec"
	"testing"
	"time"
)

func TestPGReviewMixedActorsLogicalRestore(t *testing.T) {
	f, b, m, s := authRolesFixture(t)
	ctx := context.Background()
	q := &qualifiedFake{fakeLiveMain: m}
	q.q.Subject = b.Subject
	q.q.SourceRevision = 9
	q.q.Role = 10
	q.q.Enabled = true
	admin := AuthMaintenance{f.client(t, s.Admin), q}
	session := AuthMaintenance{f.client(t, s.Session), q}
	issue := AuthMutation{ID: "restore_issue", Subject: b.Subject, ApprovalRef: "login_basis", Issue: &SessionIssue{PrincipalVersion: 1, SessionID: "restore_session", TTL: time.Hour, Credential: su.MainCredential{Subject: b.Subject, SourceRevision: 9}}}
	receipt, e := session.ExecuteAuth(ctx, issue)
	reviewOK(t, e)
	pause := AuthMutation{ID: "restore_pause", Subject: b.Subject, ApprovalRef: "pause_basis", Principal: &PrincipalMutation{Expected: 1, Active: false}}
	_, e = admin.ExecuteAuth(ctx, pause)
	reviewOK(t, e)
	tables := []string{"auth_command_receipts", "auth_mutation_audit", "auth_session_sources", "auth_sessions", "auth_principals", "auth_grants"}
	snapshot := func(db *sql.DB) string {
		result := ""
		for _, table := range tables {
			var value string
			reviewOK(t, db.QueryRow("SELECT coalesce(jsonb_agg(j ORDER BY j::text),'[]')::text FROM (SELECT to_jsonb(t) j FROM site_usage."+table+" t) x").Scan(&value))
			result += value
		}
		return result
	}
	before := snapshot(f.db)
	execSQL(t, f.db, "CREATE DATABASE astra_copy")
	defer execSQL(t, f.db, "DROP DATABASE astra_copy")
	raw, e := exec.Command("pg_dump", "-U", "p02", "-d", "p02", "-n", "site_usage").Output()
	reviewOK(t, e)
	cmd := exec.Command("psql", "-X", "-q", "-v", "ON_ERROR_STOP=1", "-U", "p02", "-d", "astra_copy")
	cmd.Stdin = bytes.NewReader(raw)
	out, e := cmd.CombinedOutput()
	if e != nil {
		t.Fatalf("restore: %v %.600s", e, out)
	}
	u, e := url.Parse(os.Getenv("SITE_USAGE_TEST_DSN"))
	reviewOK(t, e)
	u.Path = "/astra_copy"
	copyDB, e := sql.Open("pgx", u.String())
	reviewOK(t, e)
	defer copyDB.Close()
	if snapshot(copyDB) != before {
		t.Fatal("restored ledger differs")
	}
	restored := func(role string) *sql.DB {
		v := *u
		v.User = url.UserPassword(role+"_login", "p02-local-service")
		db, e := sql.Open("pgx", v.String())
		reviewOK(t, e)
		t.Cleanup(func() { db.Close() })
		return db
	}
	// Close before DROP DATABASE (defer order, not t.Cleanup).
	rAdmin := restored(s.Admin)
	defer rAdmin.Close()
	rSession := restored(s.Session)
	defer rSession.Close()
	replay, e := (AuthMaintenance{rAdmin, q}).ExecuteAuth(ctx, pause)
	reviewOK(t, e)
	if !replay.Replay {
		t.Fatal(replay)
	}
	replay, e = (AuthMaintenance{rSession, q}).ExecuteAuth(ctx, issue)
	reviewOK(t, e)
	if !replay.Replay {
		t.Fatal(replay)
	}
	if snapshot(copyDB) != before {
		t.Fatal("restore replay mutated ledger")
	}
	if receipt.Session == nil {
		t.Fatal("missing original issue")
	}
	var count int
	reviewOK(t, copyDB.QueryRow("SELECT count(*) FROM site_usage.auth_sessions WHERE active").Scan(&count))
	if count != 0 {
		t.Fatal("old session revived")
	}
}
