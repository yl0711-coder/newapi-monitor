//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"database/sql"
	"errors"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"testing"
	"time"
)

type astraLive struct {
	*qualifiedFake
	beforeSecond func()
	n            int
}

func (m *astraLive) IsMainAdministrator(context.Context, su.AccountRef) (bool, error) {
	return false, errors.New("qualified path must not repeat boolean qualification")
}

func (m *astraLive) ReadMainQualification(ctx context.Context, who su.AccountRef) (su.MainQualification, error) {
	m.n++
	if m.n == 2 {
		m.beforeSecond()
	}
	return m.qualifiedFake.ReadMainQualification(ctx, who)
}
func TestPGReviewFinal(t *testing.T) {
	for _, act := range []string{"block", "directory", "global", "recovery", "ordinary", "id_only", "session", "source", "normal", "block_restore"} {
		t.Run(act, func(t *testing.T) {
			f, b, base, r := authRolesFixture(t)
			ctx := context.Background()
			m := &qualifiedFake{fakeLiveMain: base, q: su.MainQualification{Subject: b.Subject, SourceRevision: 7, Role: 10, Enabled: true}}
			ses := AuthMaintenance{f.client(t, r.Session), m}
			bound, e := ses.CreateQualifiedSession(ctx, su.MainCredential{Subject: b.Subject, SourceRevision: 7}, 1, "ast_bound", time.Hour)
			reviewOK(t, e)
			a := AuthMaintenance{f.client(t, r.Admin), m}
			reviewOK(t, a.SetGrant(ctx, b.Subject, 1, 1, AuthGrant{Scope: hkScope, Active: true, UsageRead: true, DirectoryRead: true, TTL: time.Hour, ApprovalRef: "review"}))
			w, e := NewWriter(f.client(t, f.spec.Writer), hkScope, testWriterBudget())
			reviewOK(t, e)
			l := acquireTestLease(t, w, "astra")
			reviewOK(t, w.EnsureViewState(ctx, l))
			loader := ControlledViewReader{f.client(t, f.spec.Report)}
			v, e := loader.LoadViewRevision(ctx, hkScope)
			reviewOK(t, e)
			live := &astraLive{qualifiedFake: m}
			live.beforeSecond = func() {
				switch act {
				case "session":
					reviewOK(t, ses.RevokeSession(ctx, bound))
				case "source":
					m.q.SourceRevision++
				case "ordinary":
					reviewOK(t, w.withWriterTx(ctx, l, func(ctx context.Context, tx *sql.Tx) error { return advanceVisibilityTx(ctx, tx, hkScope) }))
				case "normal":
					return
				default:
					c := ViewChange{ID: "review", Action: act, ExpectedControl: 1, OwnerRef: "review", ApprovalRef: "ok"}
					if act == "block_restore" {
						c.Action = "block"
						c.BlockedReason = "conflict"
					}
					if act == "id_only" {
						c.Action = "directory"
					}
					if act == "block" {
						c.BlockedReason = "conflict"
					}
					_, _, e := w.ReviseView(ctx, l, c)
					reviewOK(t, e)
					if act == "block_restore" {
						c.ID = "restore"
						c.Action = "unblock"
						c.BlockedReason = ""
						c.ExpectedControl = 2
						_, _, e = w.ReviseView(ctx, l, c)
						reviewOK(t, e)
					}
				}
			}
			got, rev, err := WithAuthorizedViewRead(ctx, QualifiedAuthority{f.client(t, r.Read), live}, bound, hkScope, act != "id_only", loader, &v, func(context.Context, ViewRevision) (int, error) { return 42, nil })
			if live.n != 2 {
				t.Fatalf("main calls=%d err=%v", live.n, err)
			}
			current, e := loader.LoadViewRevision(ctx, hkScope)
			reviewOK(t, e)
			want := CheckViewRevision(v, current, act != "id_only")
			if act == "session" || act == "source" {
				want = su.ErrUnauthenticated
			}
			t.Logf("initial control=%d now=%d want=%v returned=%d error=%v", v.Control, current.Control, want, got, err)
			if want == nil {
				if err != nil || got != 42 || rev != v {
					t.Error("valid result lost")
				}
			} else if !errors.Is(err, want) || got != 0 || rev != (ViewRevision{}) {
				t.Error("must discard")
			}
		})
	}
}
func TestPGReviewPreview(t *testing.T) {
	f, w, _ := retentionFixture(t)
	for i := int64(1); i <= 3; i++ {
		seedDirectoryTerminal(t, f, i, false, false, "rejected")
	}
	for _, limit := range []int64{2, 6} {
		n, objects, bytes := 0, 0, int64(0)
		var after *VersionRef
		for i := 0; i < 5; i++ {
			p, e := w.PlanGC(context.Background(), GCPolicy{"review", 24 * time.Hour}, GCBudget{MaxObjects: 10, MaxEstimatedBytes: limit, After: after})
			reviewOK(t, e)
			n += p.Eligible
			objects += p.Examined
			bytes += p.KnownPayloadBytes
			t.Logf("budget=%d page=%d examined=%d eligible=%d bytes=%d skipped=%v resume=%+v", limit, i, p.Examined, p.Eligible, p.KnownPayloadBytes, p.Skipped, p.Resume)
			if !p.Truncated {
				break
			}
			after = p.Resume
		}
		if n != 3 || objects != 3 || bytes != 6 {
			t.Errorf("budget=%d eligible=%d examined=%d bytes=%d", limit, n, objects, bytes)
		}
	}
}
func TestPGReviewDirLater(t *testing.T) {
	f, w, l := retentionFixture(t)
	seedDirectoryTerminal(t, f, 1, false, false, "rejected")
	seedDirectoryTerminal(t, f, 2, true, true, "accepted")
	v := VersionRef{Scope: hkScope, Kind: "directory", Term: 1, Sequence: 2}
	ctx := context.Background()
	reviewOK(t, w.withWriterTx(ctx, l, func(ctx context.Context, tx *sql.Tx) error {
		_, e := tx.ExecContext(ctx, "UPDATE site_usage.directory_payload_state SET state='purging' WHERE seq=1")
		return e
	}))
	e := w.HoldVersions(ctx, l, []VersionRef{v}, holdSpec())
	t.Logf("rejected older, accepted newer, hold newer=%v", e)
	if e != nil {
		t.Error("unrelated rejected predecessor blocks newer hold")
	}
}
func TestPGReviewSessionAudit(t *testing.T) {
	f, b, m, s := authRolesFixture(t)
	ctx := context.Background()
	q := &qualifiedFake{fakeLiveMain: m, q: su.MainQualification{Subject: b.Subject, SourceRevision: 9, Role: 10, Enabled: true}}
	a := AuthMaintenance{f.client(t, s.Session), q}
	issue := AuthMutation{ID: "astra_issue", Subject: b.Subject, ApprovalRef: "login_basis", Issue: &SessionIssue{PrincipalVersion: 1, SessionID: "synthetic_bound", TTL: time.Hour, Credential: su.MainCredential{Subject: b.Subject, SourceRevision: 9}}}
	receipt, e := a.ExecuteAuth(ctx, issue)
	reviewOK(t, e)
	revoke := AuthMutation{ID: "astra_stop", Subject: b.Subject, ApprovalRef: "revoke_basis", Revoke: receipt.Session}
	_, e = a.ExecuteAuth(ctx, revoke)
	reviewOK(t, e)
	for _, c := range []AuthMutation{issue, revoke} {
		var approval sql.NullString
		var linked bool
		reviewOK(t, f.db.QueryRow("SELECT a.approval_ref,position($2 in r.result::text)>0 FROM site_usage.auth_mutation_audit a JOIN site_usage.auth_command_receipts r USING(actor,transaction_id) WHERE r.command_id=$1 AND a.object_kind='auth_sessions'", c.ID, c.ApprovalRef).Scan(&approval, &linked))
		t.Logf("command=%s auditRef=%v receiptContainsRef=%v", c.ID, approval.Valid, linked)
		if approval.String != c.ApprovalRef && !linked {
			t.Error("missing recoverable approval reference", c.ID)
		}
	}
}
