//go:build siteusage_pgtest

package pgstore

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"github.com/jackc/pgx/v5/pgconn"
	"testing"
	"time"
)

func writeProfileVersion(ctx context.Context, tx *sql.Tx, seq int64, name *string, profile, publish bool) error {
	payload := []byte(fmt.Sprintf("[\"7\",%q,false]\n", valueOrEmpty(name)))
	digest := sha256.Sum256(payload)
	if _, err := tx.ExecContext(ctx, `INSERT INTO site_usage.directory_runs(site_id,source_epoch,term,seq,binding_id,manifest_seen,observed_at,digest,row_count,chunks,owner_term)
 VALUES('aliyun-hk',1,1,$1,'dir',true,1797732000+$1::bigint,$2,1,1,1)`, seq, digest[:]); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO site_usage.directory_chunks VALUES('aliyun-hk',1,1,$1,0,$2,1,$3)`, seq, digest[:], payload); err != nil {
		return err
	}
	if profile {
		state := "known"
		if name == nil {
			state = "deleted"
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO site_usage.profile_versions VALUES('aliyun-hk',1,7,1,$1,$2,$3)`, seq, name, state); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, `UPDATE site_usage.directory_runs SET status='accepted',finished_at=clock_timestamp() WHERE seq=$1`, seq); err != nil {
		return err
	}
	if publish {
		_, err := tx.ExecContext(ctx, `INSERT INTO site_usage.directory_head VALUES('aliyun-hk',1,1,$1)
 ON CONFLICT(site_id,source_epoch) DO UPDATE SET term=excluded.term,seq=excluded.seq`, seq)
		return err
	}
	return nil
}
func valueOrEmpty(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
func realDirectoryWriter(t *testing.T) (*accessFixtureState, *sql.DB, *Writer, Lease) {
	t.Helper()
	f := accessFixture(t, true)
	db := f.client(t, f.spec.Writer)
	w, err := NewWriter(db, hkScope, testWriterBudget())
	if err != nil {
		t.Fatal(err)
	}
	lease := acquireTestLease(t, w, "directory-regression")
	return f, db, w, lease
}

// Astra LateVersion: changes-only projection is safe with 1 -> 3 -> late 2.
func TestPGDirectoryLateVersionCannotChangePublishedProfile(t *testing.T) {
	_, db, w, lease := realDirectoryWriter(t)
	a, b := "A", "B"
	write := func(seq int64, name *string, profile, publish bool) error {
		return w.withWriterTx(context.Background(), lease, func(ctx context.Context, tx *sql.Tx) error {
			return writeProfileVersion(ctx, tx, seq, name, profile, publish)
		})
	}
	for _, s := range []int64{1, 3} {
		if err := write(s, &a, s == 1, true); err != nil {
			t.Fatal(err)
		}
	}
	if err := write(2, &b, true, false); err == nil {
		t.Fatal("late profile committed")
	} else {
		wantedPGState(t, err, "23514")
	}
	// Old valid versions may be retained as receipts with no profile/head effect.
	if err := write(2, &b, false, false); err != nil {
		t.Fatal("old receipt rejected", err)
	}
	name, _ := profileAt(t, db, hkScope, 7, 1, 3)
	if name.String != "A" {
		t.Fatal("fixed version changed", name)
	}
	if err := write(4, nil, true, true); err != nil {
		t.Fatal(err)
	}
	if err := write(5, &b, true, false); err == nil {
		t.Fatal("accepted-only profile committed")
	} else {
		wantedPGState(t, err, "23514")
	}
	name, state := profileAt(t, db, hkScope, 7, 1, 5)
	if name.Valid || state != "deleted" {
		t.Fatal("old name revived", name, state)
	}
}

// Astra Freeze: locks cover producer + binding as well as the site/origin.
// Freeze-first rejects publication; publication-first makes freeze wait/fail.
func TestPGDirectoryFreezeAndPublicationSerialize(t *testing.T) {
	for _, table := range []string{"directory_producers", "bindings"} {
		t.Run(table, func(t *testing.T) {
			f, _, w, lease := realDirectoryWriter(t)
			freeze := fmt.Sprintf("UPDATE site_usage.%s SET state='frozen' WHERE site_id='aliyun-hk' AND source_epoch=1", table)
			// Already accepted receipt, but never published. Freezing now must prevent
			// first publication without erasing any previous historical head.
			execSQL(t, f.db, `INSERT INTO site_usage.directory_runs(site_id,source_epoch,term,seq,binding_id,manifest_seen,observed_at,digest,row_count,chunks,owner_term)
    VALUES('aliyun-hk',1,1,10,'dir',true,1797732010,decode(repeat('00',32),'hex'),0,0,1);
    UPDATE site_usage.directory_runs SET status='accepted',finished_at=clock_timestamp()`)
			execSQL(t, f.db, freeze)
			err := w.withWriterTx(context.Background(), lease, func(ctx context.Context, tx *sql.Tx) error {
				_, e := tx.ExecContext(ctx, "INSERT INTO site_usage.directory_head VALUES('aliyun-hk',1,1,10)")
				return e
			})
			wantedPGState(t, err, "23514")
			// Producer freeze is permanent: use a fresh fixture below for opposite order.
		})
		t.Run(table+"_publication_first", func(t *testing.T) {
			f, _, w, lease := realDirectoryWriter(t)
			freeze := fmt.Sprintf("UPDATE site_usage.%s SET state='frozen' WHERE site_id='aliyun-hk' AND source_epoch=1", table)
			err := w.withWriterTx(context.Background(), lease, func(ctx context.Context, tx *sql.Tx) error {
				_, e := tx.ExecContext(ctx, `INSERT INTO site_usage.directory_runs(site_id,source_epoch,term,seq,binding_id,manifest_seen,observed_at,digest,row_count,chunks,owner_term)
    VALUES('aliyun-hk',1,1,10,'dir',true,1797732010,decode(repeat('00',32),'hex'),0,0,1);
    UPDATE site_usage.directory_runs SET status='accepted',finished_at=clock_timestamp()`)
				if e != nil {
					return e
				}
				ft, e := f.db.BeginTx(ctx, nil)
				if e != nil {
					return e
				}
				defer func() { _ = ft.Rollback() }()
				if _, e = ft.ExecContext(ctx, "SET LOCAL lock_timeout='40ms'"); e != nil {
					return e
				}
				_, e = ft.ExecContext(ctx, freeze)
				wantedPGState(t, e, "55P03")
				_, e = tx.ExecContext(ctx, "INSERT INTO site_usage.directory_head VALUES('aliyun-hk',1,1,10)")
				return e
			})
			if err != nil {
				t.Fatal(err)
			}
			execSQL(t, f.db, freeze)
			var count int
			if e := f.db.QueryRow("SELECT count(*) FROM site_usage.directory_head").Scan(&count); e != nil || count != 1 {
				t.Fatal("published history lost", count, e)
			}
		})
	}
}

func TestPGDirectoryProfileChecksAreNotMaskedByCommitTrigger(t *testing.T) {
	f, _, w, lease := realDirectoryWriter(t)
	execSQL(t, f.db, `INSERT INTO site_usage.directory_runs(site_id,source_epoch,term,seq,binding_id,manifest_seen,observed_at,digest,row_count,chunks,owner_term)
 VALUES('aliyun-hk',1,1,1,'dir',true,1797732001,decode(repeat('00',32),'hex'),0,0,1)`)
	// Explicit transactions: these errors must occur at INSERT, not COMMIT.
	for _, values := range []string{"NULL,'known'", "'','known'", "'old','missing'", "'old','deleted'", "repeat('x',513),'known'"} {
		tx, e := f.db.BeginTx(context.Background(), nil)
		if e != nil {
			t.Fatal(e)
		}
		_, e = tx.Exec("INSERT INTO site_usage.profile_versions VALUES('aliyun-hk',1,7,1,1," + values + ")")
		wantedPGState(t, e, "23514")
		var check *pgconn.PgError
		if !errors.As(e, &check) || check.ConstraintName != "profile_versions_check" {
			t.Fatal("not an immediate column CHECK", e)
		}
		_ = tx.Rollback()
	}
	zero, e := f.db.BeginTx(context.Background(), nil)
	if e != nil {
		t.Fatal(e)
	}
	_, e = zero.Exec("INSERT INTO site_usage.profile_versions VALUES('aliyun-hk',1,0,1,1,'not-a-user','known')")
	wantedPGState(t, e, "23514")
	var zeroCheck *pgconn.PgError
	if !errors.As(e, &zeroCheck) || zeroCheck.ConstraintName != "profile_versions_user_id_check" {
		t.Fatal("unknown account accepted a name", e)
	}
	_ = zero.Rollback()
	// Valid value reaches deferred publication check (not an immediate rejection).
	tx, e := f.db.BeginTx(context.Background(), nil)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = tx.Exec("INSERT INTO site_usage.profile_versions VALUES('aliyun-hk',1,7,1,1,'A','known')"); e != nil {
		t.Fatal(e)
	}
	wantedPGState(t, tx.Commit(), "23514")
	_ = w
	_ = lease
}

// Astra WaitExpired. Observe pg_stat_activity before expiring the still-held
// lease: the test does not assume the goroutine has started after a fixed sleep.
func TestPGWriterRejectsLeaseExpiredDuringRowLockWait(t *testing.T) {
	f := accessFixture(t, true)
	db := f.client(t, f.spec.Writer)
	budget := testWriterBudget()
	budget.LockTimeout = time.Second
	w, _ := NewWriter(db, hkScope, budget)
	lease := acquireTestLease(t, w, "wait-regression")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	lock, e := f.db.BeginTx(ctx, nil)
	if e != nil {
		t.Fatal(e)
	}
	defer func() { _ = lock.Rollback() }()
	if _, e = lock.ExecContext(ctx, "SELECT term FROM site_usage.writer_fence FOR UPDATE"); e != nil {
		t.Fatal(e)
	}
	done := make(chan error, 1)
	called := false
	go func() {
		done <- w.withWriterTx(ctx, lease, func(context.Context, *sql.Tx) error { called = true; return nil })
	}()
	waiting := false
	for i := 0; i < 100; i++ {
		if _, e := lock.ExecContext(ctx, "SELECT pg_stat_clear_snapshot()"); e != nil {
			t.Fatal(e)
		}
		if e := lock.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE usename=$1 AND wait_event_type='Lock')", f.spec.Writer+"_login").Scan(&waiting); e != nil {
			t.Fatal(e)
		}
		if waiting {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(time.Millisecond):
		}
	}
	if !waiting {
		t.Fatal("writer never reached lock barrier")
	}
	if _, e = lock.ExecContext(ctx, "UPDATE site_usage.writer_fence SET expires_at=clock_timestamp()-interval '1 second'"); e != nil {
		t.Fatal(e)
	}
	if e = lock.Commit(); e != nil {
		t.Fatal(e)
	}
	if e = <-done; !errors.Is(e, ErrLeaseLost) || called {
		t.Fatal("expired callback entered", called, e)
	}
}
