//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestPGHoldAndPurgeMetadataSerializeBothOrders(t *testing.T) {
	for _, holdFirst := range []bool{true, false} {
		name := "purge_first"
		if holdFirst {
			name = "hold_first"
		}
		t.Run(name, func(t *testing.T) {
			f, w, l := retentionFixture(t)
			// Two synthetic DB connections emulate competing processes. The ordinary
			// fixture intentionally caps its one process at one connection, which would
			// test client-side queuing rather than a real PostgreSQL lock wait.
			w.db.SetMaxOpenConns(2)
			w.db.SetMaxIdleConns(2)
			w.budget.LockTimeout = time.Second
			v := seedBuildMeta(t, f, hkScope, "retired", 25*time.Hour)
			s := holdSpec()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			entered := make(chan int, 1)
			release := make(chan struct{})
			var once sync.Once
			unblock := func() { once.Do(func() { close(release) }) }
			defer unblock()
			first := make(chan error, 1)
			second := make(chan error, 1)
			go func() {
				first <- w.withWriterTx(ctx, l, func(ctx context.Context, tx *sql.Tx) error {
					var e error
					if holdFirst {
						e = holdVersion(ctx, tx, v, s)
					} else {
						if _, e = lockVersion(ctx, tx, v); e == nil {
							_, e = tx.ExecContext(ctx, "UPDATE site_usage.builds SET state='purging' WHERE site_id=$1 AND source_epoch=$2 AND hour_start=$3 AND generation=$4", v.Scope.SiteID, v.Scope.SourceEpoch, v.HourStart, v.Generation)
						}
					}
					if e != nil {
						return e
					}
					var pid int
					if e = tx.QueryRowContext(ctx, "SELECT pg_backend_pid()").Scan(&pid); e != nil {
						return e
					}
					entered <- pid
					select {
					case <-release:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				})
			}()
			var pid int
			select {
			case pid = <-entered:
			case e := <-first:
				t.Fatal("first never locked", e)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			go func() {
				if holdFirst {
					second <- markBuildPurging(ctx, w, l, v)
				} else {
					second <- w.HoldVersions(ctx, l, []VersionRef{v}, s)
				}
			}()
			blocked := false
			end := time.Now().Add(800 * time.Millisecond)
			for !blocked && time.Now().Before(end) {
				e := f.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE usename=$1 AND $2::int=ANY(pg_blocking_pids(pid)))", f.spec.Writer+"_login", pid).Scan(&blocked)
				reviewOK(t, e)
				if !blocked {
					time.Sleep(time.Millisecond)
				}
			}
			if !blocked {
				t.Fatal("real lock wait was not observed")
			}
			unblock()
			reviewOK(t, <-first)
			e := <-second
			if holdFirst {
				if e == nil {
					t.Fatal("hold-first allowed purge")
				}
			} else if !errors.Is(e, ErrVersionProtected) {
				t.Fatal("purge-first admitted reference", e)
			}
		})
	}
}
