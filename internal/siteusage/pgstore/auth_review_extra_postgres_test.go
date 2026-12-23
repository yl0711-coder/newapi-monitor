//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"database/sql"
	"errors"
	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
	"sync"
	"testing"
	"time"
)

func TestPGAuthReviewPausedRevokePreservesOtherScopes(t *testing.T) {
	f, b, m := authFixture(t)
	ctx := context.Background()
	a := AuthMaintenance{DB: f.db, Main: m}
	execSQL(t, f.db, "INSERT INTO site_usage.auth_grants VALUES(1,7,'aliyun-hk',2,1,true,true,false,clock_timestamp()+interval '1 hour','other')")
	if e := a.SetPrincipal(ctx, b.Subject, 1, false, "pause"); e != nil {
		t.Fatal(e)
	}
	a.Main = nil
	g := AuthGrant{Scope: hkScope, Active: false, TTL: 24 * time.Hour, DirectoryRead: true, UsageRead: true, ApprovalRef: "remove"}
	var exp time.Time
	if e := f.db.QueryRow("SELECT expires_at FROM site_usage.auth_grants WHERE source_epoch=1").Scan(&exp); e != nil {
		t.Fatal(e)
	}
	if e := a.SetGrant(ctx, b.Subject, 2, 1, g); e != nil {
		t.Fatal(e)
	}
	if e := a.SetGrant(ctx, b.Subject, 2, 1, g); !errors.Is(e, ErrAuthConflict) {
		t.Fatal(e)
	}
	if e := a.SetGrant(ctx, b.Subject, 1, 2, g); !errors.Is(e, ErrAuthConflict) {
		t.Fatal(e)
	}
	g.Scope.SourceEpoch = 99
	if e := a.SetGrant(ctx, b.Subject, 2, 0, g); !errors.Is(e, su.ErrForbidden) {
		t.Fatal(e)
	}
	var active, usage, dir bool
	var nowExp time.Time
	var v int64
	if e := f.db.QueryRow("SELECT active,usage_read,directory_read,expires_at,revision FROM site_usage.auth_grants WHERE source_epoch=1").Scan(&active, &usage, &dir, &nowExp, &v); e != nil || active || !usage || dir || !exp.Equal(nowExp) || v != 2 {
		t.Fatal(active, usage, dir, v, exp, nowExp, e)
	}
	if e := f.db.QueryRow("SELECT active,revision FROM site_usage.auth_grants WHERE source_epoch=2").Scan(&active, &v); e != nil || !active || v != 1 {
		t.Fatal(e, active, v)
	}
}
func TestPGAuthReviewCreateRacesPrincipalRevocation(t *testing.T) {
	for i := 0; i < 4; i++ {
		t.Run(string(rune('a'+i)), func(t *testing.T) {
			f, b, m := authFixture(t)
			a := AuthMaintenance{DB: f.db, Main: m}
			ctx := context.Background()
			var wg sync.WaitGroup
			wg.Add(2)
			start := make(chan struct{})
			var creation, revocation error
			go func() {
				defer wg.Done()
				<-start
				_, creation = a.CreateSession(ctx, b.Subject, 1, "competing", time.Hour)
			}()
			go func() { defer wg.Done(); <-start; revocation = a.SetPrincipal(ctx, b.Subject, 1, false, "revoke") }()
			close(start)
			wg.Wait()
			if revocation != nil {
				t.Fatal(revocation)
			}
			if creation != nil && !errors.Is(creation, ErrAuthConflict) {
				t.Fatal(creation)
			}
			var n int
			if e := f.db.QueryRow("SELECT count(*) FROM site_usage.auth_sessions WHERE active").Scan(&n); e != nil || n != 0 {
				t.Fatal(n, e)
			}
		})
	}
}
func TestPGAuthReviewApprovalGateAtomic(t *testing.T) {
	// Construct the real embedded v7 schema rather than dismantling every future
	// migration from a latest-schema fixture. This still tests atomic v8 failure.
	f := legacyDirectoryFixture(t)
	migrateThrough(t, f.db, 7)
	execSQL(t, f.db, `INSERT INTO site_usage.sites VALUES('main','Main','main.test',true);
 INSERT INTO site_usage.origins(site_id,source_epoch,source_ref,state,approval_ref) VALUES('main',1,'main-test','active','approved');
 INSERT INTO site_usage.accounts(site_id,source_epoch,user_id,identity_kind) VALUES('main',1,7,'source');
 INSERT INTO site_usage.auth_principals VALUES('main',1,7,1,true,'approved');
 INSERT INTO site_usage.auth_grants VALUES(1,7,'aliyun-hk',1,1,true,true,false,clock_timestamp()+interval '1 hour','　')`)
	n, e := Migrate(context.Background(), f.db)
	if e == nil || n != 0 {
		t.Fatal(n, e)
	}
	var version, installed int
	if e = f.db.QueryRow("SELECT max(version) FROM site_usage.schema_migrations").Scan(&version); e != nil || version != 7 {
		t.Fatal(version, e)
	}
	if e = f.db.QueryRow("SELECT count(*) FROM pg_constraint WHERE conname IN ('principal_approval_meaningful','grant_approval_meaningful')").Scan(&installed); e != nil || installed != 0 {
		t.Fatal(installed, e)
	}
	var text string
	if e = f.db.QueryRow("SELECT approval_ref FROM site_usage.auth_grants").Scan(&text); e != nil || text != "　" {
		t.Fatal(text, e)
	}
	execSQL(t, f.db, "UPDATE site_usage.auth_grants SET approval_ref='approved-correction',revision=revision+1")
	steps, err := loadMigrations(migrationFiles)
	if err != nil {
		t.Fatal(err)
	}
	if n, e = Migrate(context.Background(), f.db); e != nil || n != len(steps)-7 {
		t.Fatal(n, e)
	}
}
func TestPGAuthReviewRejectApprovalWithoutWriting(t *testing.T) {
	f, b, m := authFixture(t)
	a := AuthMaintenance{DB: f.db, Main: m}
	for _, ref := range []string{" ", "　", "\u0085", "\u00a0", "\u1680", "\u2000\u202f", "\u205f\u3000", "x\u0085", string([]byte{255}), "x\n"} {
		if e := a.SetPrincipal(context.Background(), b.Subject, 1, true, ref); !errors.Is(e, ErrAuthCommand) {
			t.Fatalf("%q: %v", ref, e)
		}
		if e := a.SetGrant(context.Background(), b.Subject, 1, 1, AuthGrant{Scope: hkScope, Active: true, UsageRead: true, TTL: time.Hour, ApprovalRef: ref}); !errors.Is(e, ErrAuthCommand) {
			t.Fatalf("%q: %v", ref, e)
		}
	}
	for _, table := range []string{"auth_principals", "auth_grants"} {
		var v int
		if e := f.db.QueryRow("SELECT revision FROM site_usage." + table).Scan(&v); e != nil || v != 1 {
			t.Fatal(table, v, e)
		}
		for _, ref := range []string{" ", "　", "\u0085", "\u00a0", "\u1680", "\u2000\u202f", "\u205f\u3000", "x\u0085", "x\n"} {
			_, e := f.db.Exec("UPDATE site_usage."+table+" SET revision=revision+1,approval_ref=$1", ref)
			wantedPGState(t, e, "23514")
		}
	}
}

type probeMain struct {
	db *sql.DB
	t  *testing.T
}

func (m probeMain) IsMainAdministrator(ctx context.Context, _ su.AccountRef) (bool, error) {
	tx, e := m.db.BeginTx(ctx, nil)
	if e != nil {
		return false, e
	}
	defer func() { _ = tx.Rollback() }()
	var ok bool
	e = tx.QueryRowContext(ctx, "SELECT pg_try_advisory_xact_lock($1)", MigrationLock).Scan(&ok)
	if e == nil && !ok {
		m.t.Error("source checked with schema gate held")
	}
	return ok, e
}
func TestPGAuthReviewSourceCallBeforeGate(t *testing.T) {
	f, b, _ := authFixture(t)
	a := AuthMaintenance{DB: f.db, Main: probeMain{f.db, t}}
	if _, e := a.CreateSession(context.Background(), b.Subject, 1, "no_gate_during_source", time.Hour); e != nil {
		t.Fatal(e)
	}
}
