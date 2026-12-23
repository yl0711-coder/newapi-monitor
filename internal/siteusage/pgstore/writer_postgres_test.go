//go:build siteusage_pgtest

package pgstore

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"testing"
	"testing/fstest"
	"time"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

var hkScope = siteusage.Scope{SiteID: siteusage.HongKongSite, SourceEpoch: 1}

func writerFixture(t *testing.T) (*sql.DB, *Writer) {
	t.Helper()
	db := syntheticDB(t)
	if _, err := Migrate(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { execSQL(t, db, `DROP SCHEMA site_usage CASCADE`) })
	execSQL(t, db, `INSERT INTO site_usage.sites VALUES('main','Main','main.test',true),('aliyun-hk','HK','hk.test',true);
 INSERT INTO site_usage.origins(site_id,source_epoch,source_ref,state,approval_ref) VALUES
 ('main',1,'main-source','active','synthetic'),('aliyun-hk',1,'hk-source','active','synthetic'),
 ('aliyun-hk',2,'hk-next','preparing','synthetic')`)
	w, err := NewWriter(db, hkScope, testWriterBudget())
	if err != nil {
		t.Fatal(err)
	}
	return db, w
}

func acquireTestLease(t *testing.T, w *Writer, holder string) Lease {
	t.Helper()
	lease, err := w.Acquire(context.Background(), holder, time.Minute)
	if err != nil || lease.Term <= 0 || lease.ExpiresAt.IsZero() || lease.Scope != w.scope {
		t.Fatal("acquire", lease, err)
	}
	return lease
}

func noAccount(t *testing.T, db *sql.DB, id int64) {
	t.Helper()
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM site_usage.accounts WHERE user_id=$1`, id).Scan(&count); err != nil || count != 0 {
		t.Fatal("rolled-back account survived", count, err)
	}
}

func TestPGWriterAcquireRenewReleaseAndScopeIsolation(t *testing.T) {
	db, w := writerFixture(t)
	ctx := context.Background()
	first := acquireTestLease(t, w, "worker-one")
	if first.Term != 1 {
		t.Fatal(first)
	}
	for _, invalid := range []Lease{
		{Scope: first.Scope, Holder: "wrong-holder", Term: first.Term},
		{Scope: first.Scope, Holder: first.Holder, Term: first.Term + 1},
	} {
		if _, err := w.Renew(ctx, invalid, time.Minute); !errors.Is(err, ErrLeaseLost) {
			t.Fatal("forged lease renewed", err)
		}
	}
	for _, holder := range []string{"worker-one", "worker-two"} {
		if _, err := w.Acquire(ctx, holder, time.Minute); !errors.Is(err, ErrLeaseBusy) {
			t.Fatal("live lease stolen", err)
		}
	}
	main, _ := NewWriter(db, siteusage.Scope{SiteID: siteusage.MainSite, SourceEpoch: 1}, testWriterBudget())
	mainLease := acquireTestLease(t, main, "worker-one")
	if mainLease.Term != 1 {
		t.Fatal("cross-site counter leaked")
	}
	next, _ := NewWriter(db, siteusage.Scope{SiteID: siteusage.HongKongSite, SourceEpoch: 2}, testWriterBudget())
	if _, err := next.Acquire(ctx, "worker-one", time.Minute); !errors.Is(err, ErrSourceInactive) {
		t.Fatal("preparing origin accepted", err)
	}
	if err := main.Release(ctx, first); !errors.Is(err, ErrLeaseInput) {
		t.Fatal("cross-site token accepted", err)
	}
	if err := next.Release(ctx, first); !errors.Is(err, ErrLeaseInput) {
		t.Fatal("cross-epoch token accepted", err)
	}
	renewed, err := w.Renew(ctx, first, 90*time.Second)
	if err != nil || renewed.Term != first.Term || !renewed.ExpiresAt.After(first.ExpiresAt) {
		t.Fatal("renew", renewed, err)
	}
	if err := w.Release(ctx, renewed); err != nil {
		t.Fatal(err)
	}
	second := acquireTestLease(t, w, "worker-two")
	if second.Term != first.Term+1 {
		t.Fatal("term reused", first, second)
	}
	if err := w.Release(ctx, first); !errors.Is(err, ErrLeaseLost) {
		t.Fatal("stale release affected new owner", err)
	}
	if err := main.Release(ctx, mainLease); err != nil {
		t.Fatal("other site affected", err)
	}
	if err := w.Release(ctx, second); err != nil {
		t.Fatal(err)
	}
}

func TestPGWriterExpiredTermsRollbackAndUseDatabaseClock(t *testing.T) {
	db, w := writerFixture(t)
	ctx := context.Background()
	old := acquireTestLease(t, w, "old-process")
	execSQL(t, db, `UPDATE site_usage.writer_fence SET expires_at=clock_timestamp()-interval '1 second' WHERE site_id='aliyun-hk'`)
	called := false
	if err := w.withWriterTx(ctx, old, func(context.Context, *sql.Tx) error { called = true; return nil }); !errors.Is(err, ErrLeaseLost) || called {
		t.Fatal("expired callback ran", err)
	}
	if _, err := w.Renew(ctx, old, time.Minute); !errors.Is(err, ErrLeaseLost) {
		t.Fatal("expired lease revived", err)
	}
	current := acquireTestLease(t, w, "new-process")
	if current.Term != old.Term+1 {
		t.Fatal("takeover failed", current)
	}
	if err := w.withWriterTx(ctx, old, func(context.Context, *sql.Tx) error { called = true; return nil }); !errors.Is(err, ErrLeaseLost) || called {
		t.Fatal("old term committed", err)
	}
	// Local clocks/observed expiry do not decide validity.
	current.ExpiresAt = time.Unix(0, 0)
	if err := w.withWriterTx(ctx, current, func(context.Context, *sql.Tx) error { return nil }); err != nil {
		t.Fatal("caller clock overrode PG clock", err)
	}
	err := w.withWriterTx(ctx, current, func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `INSERT INTO site_usage.accounts(site_id,source_epoch,user_id,identity_kind) VALUES('aliyun-hk',1,701,'source')`); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `UPDATE site_usage.writer_fence SET expires_at=clock_timestamp()-interval '1 second' WHERE site_id='aliyun-hk'`)
		return err
	})
	if !errors.Is(err, ErrLeaseLost) {
		t.Fatal("no precommit lease check", err)
	}
	noAccount(t, db, 701)
	boom := errors.New("synthetic callback failure")
	err = w.withWriterTx(ctx, current, func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `INSERT INTO site_usage.accounts(site_id,source_epoch,user_id,identity_kind) VALUES('aliyun-hk',1,702,'source')`); err != nil {
			return err
		}
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatal(err)
	}
	noAccount(t, db, 702)
	func() {
		defer func() {
			if recover() != "synthetic panic" {
				t.Error("panic was swallowed")
			}
		}()
		_ = w.withWriterTx(ctx, current, func(ctx context.Context, tx *sql.Tx) error {
			if _, err := tx.ExecContext(ctx, `INSERT INTO site_usage.accounts(site_id,source_epoch,user_id,identity_kind) VALUES('aliyun-hk',1,703,'source')`); err != nil {
				t.Fatal(err)
			}
			panic("synthetic panic")
		})
	}()
	noAccount(t, db, 703)
	if err := w.Release(ctx, current); err != nil {
		t.Fatal("rollback did not free lock/preserve lease", err)
	}
}

func TestPGWriterInactiveSourceAndCanceledContext(t *testing.T) {
	db, w := writerFixture(t)
	ctx := context.Background()
	lease := acquireTestLease(t, w, "freeze-test")
	execSQL(t, db, `UPDATE site_usage.origins SET state='frozen' WHERE site_id='aliyun-hk' AND source_epoch=1`)
	called := false
	if err := w.withWriterTx(ctx, lease, func(context.Context, *sql.Tx) error { called = true; return nil }); !errors.Is(err, ErrSourceInactive) || called {
		t.Fatal("frozen source wrote", err)
	}
	if _, err := w.Renew(ctx, lease, time.Minute); !errors.Is(err, ErrSourceInactive) {
		t.Fatal("frozen source renewed", err)
	}
	if err := w.Release(ctx, lease); err != nil {
		t.Fatal("frozen source could not release", err)
	}
	if _, err := w.Acquire(ctx, "blocked", time.Minute); !errors.Is(err, ErrSourceInactive) {
		t.Fatal("frozen source acquired", err)
	}
	execSQL(t, db, `UPDATE site_usage.origins SET state='active' WHERE site_id='aliyun-hk' AND source_epoch=1; UPDATE site_usage.sites SET enabled=false WHERE site_id='aliyun-hk'`)
	if _, err := w.Acquire(ctx, "disabled", time.Minute); !errors.Is(err, ErrSourceInactive) {
		t.Fatal("disabled site acquired", err)
	}
	execSQL(t, db, `UPDATE site_usage.sites SET enabled=true WHERE site_id='aliyun-hk'`)
	lease = acquireTestLease(t, w, "after-enable")
	if lease.Term != 2 {
		t.Fatal("rejected writes advanced term", lease)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := w.Acquire(canceled, "cancel", time.Minute); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := w.withWriterTx(canceled, lease, func(context.Context, *sql.Tx) error { called = true; return nil }); !errors.Is(err, context.Canceled) || called {
		t.Fatal("canceled callback ran", err)
	}
	// A source change performed by callback work must also roll back.
	err := w.withWriterTx(ctx, lease, func(ctx context.Context, tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `UPDATE site_usage.origins SET state='frozen' WHERE site_id='aliyun-hk' AND source_epoch=1`)
		return err
	})
	if !errors.Is(err, ErrSourceInactive) {
		t.Fatal("no precommit source check", err)
	}
	if err := w.Release(ctx, lease); err != nil {
		t.Fatal(err)
	}
}

func TestPGWriterRowLockPreventsTakeoverAndDoesNotLockOtherSite(t *testing.T) {
	db, w := writerFixture(t)
	ctx := context.Background()
	lease := acquireTestLease(t, w, "in-flight")
	locked := make(chan struct{})
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	done := make(chan error, 1)
	go func() {
		done <- w.withWriterTx(ctx, lease, func(ctx context.Context, tx *sql.Tx) error {
			if _, err := tx.ExecContext(ctx, `INSERT INTO site_usage.accounts(site_id,source_epoch,user_id,identity_kind) VALUES('aliyun-hk',1,704,'source'); UPDATE site_usage.writer_fence SET expires_at=clock_timestamp()-interval '1 second' WHERE site_id='aliyun-hk'`); err != nil {
				return err
			}
			close(locked)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	select {
	case <-locked:
	case err := <-done:
		t.Fatal("writer did not enter callback", err)
	case <-time.After(2 * time.Second):
		t.Fatal("writer did not acquire lock")
	}
	budget := testWriterBudget()
	budget.LockTimeout = 40 * time.Millisecond
	competitor, _ := NewWriter(db, hkScope, budget)
	if _, err := competitor.Acquire(ctx, "competitor", time.Minute); !errors.Is(err, ErrWriterBusy) {
		t.Fatal("takeover passed in-flight fence lock", err)
	}
	main, _ := NewWriter(db, siteusage.Scope{SiteID: siteusage.MainSite, SourceEpoch: 1}, budget)
	other := acquireTestLease(t, main, "other-site")
	if other.Term != 1 {
		t.Fatal(other)
	}
	if _, err := Migrate(ctx, db); !errors.Is(err, ErrMigrationBusy) {
		t.Fatal("migration overlapped active writer", err)
	}
	close(release)
	if err := <-done; !errors.Is(err, ErrLeaseLost) {
		t.Fatal("expired in-flight work committed", err)
	}
	noAccount(t, db, 704)
	if err := w.Release(ctx, lease); err != nil {
		t.Fatal("rollback lost original lease", err)
	}
	if next := acquireTestLease(t, w, "competitor"); next.Term != 2 {
		t.Fatal("takeover after rollback", next)
	}
}

func TestPGWriterSchemaInterlockAndFutureWriterRefusal(t *testing.T) {
	db, w := writerFixture(t)
	ctx := context.Background()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.Exec(`SELECT pg_catalog.pg_advisory_xact_lock($1)`, MigrationLock); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Acquire(ctx, "blocked-by-migration", time.Minute); !errors.Is(err, ErrMigrationBusy) {
		t.Fatal("writer overlapped exclusive migration", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	steps, err := loadMigrations(migrationFiles)
	if err != nil {
		t.Fatal(err)
	}
	execSQL(t, db, `INSERT INTO site_usage.schema_migrations(version,name,checksum,min_reader) VALUES($1,'future',decode(repeat('11',32),'hex'),1)`, len(steps)+1)
	if err := CheckCompatibility(ctx, db); err != nil {
		t.Fatal("reader compatibility unexpectedly changed", err)
	}
	if _, err := w.Acquire(ctx, "old-writer", time.Minute); !errors.Is(err, ErrVersion) {
		t.Fatal("old writer accepted future schema", err)
	}
	var count int
	if err := db.QueryRow(`SELECT count(*) FROM site_usage.writer_fence`).Scan(&count); err != nil || count != 0 {
		t.Fatal("incompatible writer changed fence", err)
	}
}

func TestPGWriterFenceHistoryConstraints(t *testing.T) {
	db, w := writerFixture(t)
	_ = acquireTestLease(t, w, "permanent-counter")
	for _, q := range []string{
		`DELETE FROM site_usage.writer_fence`,
		`UPDATE site_usage.writer_fence SET source_epoch=2`,
		`UPDATE site_usage.writer_fence SET holder='forged'`,
		`UPDATE site_usage.writer_fence SET term=0`,
		`UPDATE site_usage.writer_fence SET term=3`,
		`UPDATE site_usage.writer_fence SET term=2`,
		`UPDATE site_usage.writer_fence SET expires_at='infinity'`,
	} {
		rejectSQL(t, db, q, "23514")
	}
	execSQL(t, db, `UPDATE site_usage.writer_fence SET expires_at=clock_timestamp()-interval '1 second'`)
	rejectSQL(t, db, `UPDATE site_usage.writer_fence SET expires_at=clock_timestamp()+interval '1 minute'`, "23514")
	execSQL(t, db, `INSERT INTO site_usage.writer_fence VALUES('main',1,'exhausted',9223372036854775807,clock_timestamp()-interval '1 second')`)
	main, _ := NewWriter(db, siteusage.Scope{SiteID: siteusage.MainSite, SourceEpoch: 1}, testWriterBudget())
	if _, err := main.Acquire(context.Background(), "cannot-wrap", time.Minute); !errors.Is(err, ErrLeaseBusy) {
		t.Fatal("term wrapped or exhausted lease stolen", err)
	}
	rejectSQL(t, db, `INSERT INTO site_usage.writer_fence VALUES('main',2,'missing',1,now())`, "23503")
	rejectSQL(t, db, `INSERT INTO site_usage.writer_fence VALUES('aliyun-hk',2,'',1,now())`, "23514")
}

func TestPGWriterUpgradePreservesIdentityMigration(t *testing.T) {
	db := syntheticDB(t)
	ctx := context.Background()
	first, err := migrationFiles.ReadFile("migrations/0001_identity.sql")
	if err != nil {
		t.Fatal(err)
	}
	if n, err := migrate(ctx, db, fstest.MapFS{"migrations/0001_identity.sql": {Data: first}}); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	defer execSQL(t, db, `DROP SCHEMA site_usage CASCADE`)
	execSQL(t, db, `INSERT INTO site_usage.sites VALUES('aliyun-hk','HK','kept.test',true);
 INSERT INTO site_usage.origins(site_id,source_epoch,source_ref,state,approval_ref) VALUES('aliyun-hk',1,'hk','active','synthetic');
 INSERT INTO site_usage.accounts(site_id,source_epoch,user_id,identity_kind) VALUES('aliyun-hk',1,7,'source')`)
	var before []byte
	if err := db.QueryRow(`SELECT checksum FROM site_usage.schema_migrations WHERE version=1`).Scan(&before); err != nil {
		t.Fatal(err)
	}
	w, _ := NewWriter(db, hkScope, testWriterBudget())
	if _, err := w.Acquire(ctx, "needs-expand", time.Minute); !errors.Is(err, ErrVersion) {
		t.Fatal("writer used unexpanded schema", err)
	}
	steps, err := loadMigrations(migrationFiles)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := Migrate(ctx, db); err != nil || n != len(steps)-1 {
		t.Fatal("expand", n, err)
	}
	if n, err := Migrate(ctx, db); err != nil || n != 0 {
		t.Fatal("repeat", n, err)
	}
	var after []byte
	var domain string
	var id int64
	if err := db.QueryRow(`SELECT checksum FROM site_usage.schema_migrations WHERE version=1`).Scan(&after); err != nil || !bytes.Equal(before, after) {
		t.Fatal("identity migration changed", err)
	}
	if err := db.QueryRow(`SELECT s.domain,a.user_id FROM site_usage.sites s JOIN site_usage.accounts a USING(site_id)`).Scan(&domain, &id); err != nil || domain != "kept.test" || id != 7 {
		t.Fatal("identity rows changed", err)
	}
	_ = acquireTestLease(t, w, "after-expand")
}

func TestPGWriterTransactionDeadlineRollsBack(t *testing.T) {
	db, base := writerFixture(t)
	lease := acquireTestLease(t, base, "deadline")
	budget := testWriterBudget()
	budget.TransactionTimeout = 80 * time.Millisecond
	budget.LockTimeout = 20 * time.Millisecond
	w, _ := NewWriter(db, hkScope, budget)
	err := w.withWriterTx(context.Background(), lease, func(ctx context.Context, tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `INSERT INTO site_usage.accounts(site_id,source_epoch,user_id,identity_kind) VALUES('aliyun-hk',1,705,'source')`); err != nil {
			return err
		}
		_, err := tx.ExecContext(ctx, `SELECT pg_sleep(5)`)
		return err
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("transaction deadline not honored", err)
	}
	noAccount(t, db, 705)
	if err := base.Release(context.Background(), lease); err != nil {
		t.Fatal("cancellation left lock", err)
	}
}
