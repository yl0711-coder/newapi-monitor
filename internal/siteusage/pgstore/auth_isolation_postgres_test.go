//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	su "github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

// Fix the wait order with real PG locks, rather than hoping two goroutines
// overlap. Both default levels must work without changing the server default.
func TestPGAuthPauseSeesSessionCommittedWhileWaiting(t *testing.T) {
	for _, isolation := range []string{"READ COMMITTED", "REPEATABLE READ"} {
		t.Run(isolation, func(t *testing.T) {
			f, b, m := authFixture(t)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			create, pause := syntheticDB(t), syntheticDB(t)
			create.SetMaxOpenConns(1)
			pause.SetMaxOpenConns(1)
			execSQL(t, pause, "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL "+isolation)
			var createPID, pausePID, barrierPID int
			if e := create.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&createPID); e != nil {
				t.Fatal(e)
			}
			if e := pause.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&pausePID); e != nil {
				t.Fatal(e)
			}
			barrier, e := f.db.BeginTx(ctx, nil)
			if e != nil {
				t.Fatal(e)
			}
			defer func() { _ = barrier.Rollback() }()
			if e = barrier.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&barrierPID); e != nil {
				t.Fatal(e)
			}
			if _, e = barrier.ExecContext(ctx, "LOCK TABLE site_usage.auth_sessions IN SHARE MODE"); e != nil {
				t.Fatal(e)
			}
			// A wait exceeding the actual command's 250ms lock deadline is a test
			// failure, not an excuse to weaken production limits.
			waitBlocked := func(pid, blocker int) {
				t.Helper()
				deadline := time.Now().Add(110 * time.Millisecond)
				for time.Now().Before(deadline) {
					var blocked bool
					if e := f.db.QueryRowContext(ctx, "SELECT $1::int=ANY(pg_blocking_pids($2::int))", blocker, pid).Scan(&blocked); e != nil {
						t.Fatal(e)
					}
					if blocked {
						return
					}
					time.Sleep(time.Millisecond)
				}
				t.Fatal("required PG lock order not observed")
			}
			type creation struct {
				binding su.SessionBinding
				err     error
			}
			made := make(chan creation, 1)
			paused := make(chan error, 1)
			go func() {
				bb, e := (AuthMaintenance{DB: create, Main: m}).CreateSession(ctx, b.Subject, 1, "ordered_creation", time.Hour)
				made <- creation{bb, e}
			}()
			waitBlocked(createPID, barrierPID)
			go func() {
				paused <- (AuthMaintenance{DB: pause, Main: m}).SetPrincipal(ctx, b.Subject, 1, false, "ordered-pause")
			}()
			waitBlocked(pausePID, createPID)
			if e = barrier.Commit(); e != nil {
				t.Fatal(e)
			}
			result, pe := <-made, <-paused
			if result.err != nil || pe != nil {
				t.Fatal(result.err, pe)
			}
			var total, active, revoked int
			if e = f.db.QueryRowContext(ctx, "SELECT count(*),count(*) FILTER(WHERE active),count(*) FILTER(WHERE NOT active AND revision=2) FROM site_usage.auth_sessions").Scan(&total, &active, &revoked); e != nil {
				t.Fatal(e)
			}
			if total != 2 || active != 0 || revoked != 2 {
				t.Fatal("partial pause", total, active, revoked)
			}
			t.Logf("verified create-before-pause; sessions=%d active=%d revoked=%d", total, active, revoked)
			a := AuthMaintenance{DB: f.db, Main: m}
			var revision int64
			var enabled bool
			if e = f.db.QueryRowContext(ctx, "SELECT revision,active FROM site_usage.auth_principals WHERE user_id=7").Scan(&revision, &enabled); e != nil || revision != 2 || enabled {
				t.Fatal(revision, enabled, e)
			}
			if e = a.SetPrincipal(ctx, b.Subject, 2, true, "readmit"); e != nil {
				t.Fatal(e)
			}
			authority := ledgerAuthority{DB: f.db, Main: m}
			for _, bb := range []su.SessionBinding{b, result.binding} {
				value, e := su.WithAuthorizedRead(ctx, authority, bb, hkScope, false, func(context.Context) (int, error) { t.Fatal("revoked session reached read"); return 42, nil })
				if value != 0 || !errors.Is(e, su.ErrUnauthenticated) {
					t.Fatal("old session restored", value, e)
				}
			}
			fresh, e := a.CreateSession(ctx, b.Subject, 3, "after_readmission", time.Hour)
			if e != nil {
				t.Fatal(e)
			}
			value, e := su.WithAuthorizedRead(ctx, authority, fresh, hkScope, false, func(context.Context) (int, error) { return 42, nil })
			if value != 42 || e != nil {
				t.Fatal("fresh control", value, e)
			}
			var actual string
			if e = pause.QueryRowContext(ctx, "SHOW default_transaction_isolation").Scan(&actual); e != nil {
				t.Fatal(e)
			}
			expected := "read committed"
			if isolation == "REPEATABLE READ" {
				expected = "repeatable read"
			}
			if actual != expected {
				t.Fatal("changed connection default", actual)
			}
		})
	}
}

func TestPGAuthPauseBeforeCreateRejectsOldRevision(t *testing.T) {
	for _, isolation := range []string{"READ COMMITTED", "REPEATABLE READ"} {
		t.Run(isolation, func(t *testing.T) {
			f, b, m := authFixture(t)
			db := syntheticDB(t)
			db.SetMaxOpenConns(1)
			execSQL(t, db, "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL "+isolation)
			a := AuthMaintenance{DB: db, Main: m}
			ctx := context.Background()
			if e := a.SetPrincipal(ctx, b.Subject, 1, false, "pause-first"); e != nil {
				t.Fatal(e)
			}
			bb, e := a.CreateSession(ctx, b.Subject, 1, "stale_creation", time.Hour)
			if !errors.Is(e, ErrAuthConflict) || bb != (su.SessionBinding{}) {
				t.Fatal(bb, e)
			}
			var n int
			if e = f.db.QueryRow("SELECT count(*) FROM site_usage.auth_sessions WHERE active OR session_id='stale_creation'").Scan(&n); e != nil || n != 0 {
				t.Fatal(n, e)
			}
			if e = a.SetPrincipal(ctx, b.Subject, 2, true, "readmit"); e != nil {
				t.Fatal(e)
			}
			value, e := su.WithAuthorizedRead(ctx, ledgerAuthority{DB: f.db, Main: m}, b, hkScope, false, func(context.Context) (int, error) { t.Fatal("old session reached read"); return 42, nil })
			if value != 0 || !errors.Is(e, su.ErrUnauthenticated) {
				t.Fatal(value, e)
			}
		})
	}
}

// All maintenance commands share this wrapper; explicitly assert what PG
// received, including write capability, not merely a mock accepting BeginTx.
func TestPGAuthCommandPinsReadCommitted(t *testing.T) {
	f, _, _ := authFixture(t)
	db := syntheticDB(t)
	db.SetMaxOpenConns(1)
	execSQL(t, db, "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ")
	e := authCommand(context.Background(), db, func(ctx context.Context, tx *sql.Tx) error {
		var level, readonly string
		if e := tx.QueryRowContext(ctx, "SHOW transaction_isolation").Scan(&level); e != nil {
			return e
		}
		if e := tx.QueryRowContext(ctx, "SHOW transaction_read_only").Scan(&readonly); e != nil {
			return e
		}
		if level != "read committed" || readonly != "off" {
			t.Fatalf("wrong transaction options: %s %s", level, readonly)
		}
		return nil
	})
	if e != nil {
		t.Fatal(e)
	}
	_ = f
}
