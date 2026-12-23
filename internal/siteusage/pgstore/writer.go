package pgstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/yl0711-coder/newapi-monitor/internal/siteusage"
)

var (
	ErrWriterConfig   = errors.New("invalid site usage writer configuration")
	ErrLeaseInput     = errors.New("invalid site usage lease")
	ErrLeaseBusy      = errors.New("site usage writer lease unavailable")
	ErrLeaseLost      = errors.New("site usage writer lease lost")
	ErrSourceInactive = errors.New("site usage source is not active")
	ErrWriterBusy     = errors.New("site usage writer lock unavailable")
	ErrCommitUnknown  = errors.New("site usage commit outcome requires verification")
)

// WriterBudget must be supplied by the caller; zero values never disable a
// timeout. P01's local candidate is 2s/5s/250ms, not a production capacity claim.
type WriterBudget struct {
	TransactionTimeout time.Duration
	StatementTimeout   time.Duration
	LockTimeout        time.Duration
	MaxLeaseTTL        time.Duration
}

func (b WriterBudget) validate() error {
	for _, d := range []time.Duration{b.TransactionTimeout, b.StatementTimeout, b.LockTimeout, b.MaxLeaseTTL} {
		if d < time.Millisecond || d%time.Millisecond != 0 {
			return ErrWriterConfig
		}
	}
	if b.LockTimeout > b.TransactionTimeout || b.MaxLeaseTTL <= b.TransactionTimeout {
		return ErrWriterConfig
	}
	return nil
}

// Lease is a fencing identity, not an authorization credential. The database
// expiry is authoritative; a caller's ExpiresAt is only an observation. Every
// process incarnation should use a different opaque Holder, never an email/key.
type Lease struct {
	Scope     siteusage.Scope
	Holder    string
	Term      int64
	ExpiresAt time.Time
}

func validHolder(holder string) bool {
	return len(holder) > 0 && len(holder) <= 128 && utf8.ValidString(holder) &&
		!strings.ContainsRune(holder, 0) && strings.TrimSpace(holder) == holder
}

func (l Lease) validate(scope siteusage.Scope) error {
	if l.Scope != scope || scope.Validate() != nil || !validHolder(l.Holder) || l.Term <= 0 {
		return ErrLeaseInput
	}
	return nil
}

// Writer owns no connections or background goroutines. Its dedicated pool is
// supplied by the caller and shared by all writes for this domain (P01: one).
type Writer struct {
	db     *sql.DB
	scope  siteusage.Scope
	budget WriterBudget
}

func NewWriter(db *sql.DB, scope siteusage.Scope, budget WriterBudget) (*Writer, error) {
	if db == nil || scope.Validate() != nil || budget.validate() != nil {
		return nil, ErrWriterConfig
	}
	return &Writer{db: db, scope: scope, budget: budget}, nil
}

func (w *Writer) validTTL(ttl time.Duration) bool {
	return ttl >= time.Millisecond && ttl%time.Millisecond == 0 && ttl <= w.budget.MaxLeaseTTL
}

// begin protects schema compatibility for the whole write transaction, not just
// a startup check. Explicit migrations take the same advisory lock exclusively.
func (w *Writer) begin(ctx context.Context) (*sql.Tx, error) {
	tx, err := w.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return nil, err
	}
	ok := false
	defer func() {
		if !ok {
			_ = tx.Rollback()
		}
	}()
	ms := func(d time.Duration) string { return strconv.FormatInt(d.Milliseconds(), 10) + "ms" }
	if _, err := tx.ExecContext(ctx, `SELECT
 pg_catalog.set_config('statement_timeout',$1,true),
 pg_catalog.set_config('lock_timeout',$2,true),
 pg_catalog.set_config('idle_in_transaction_session_timeout',$3,true)`,
		ms(w.budget.StatementTimeout), ms(w.budget.LockTimeout), ms(w.budget.TransactionTimeout)); err != nil {
		return nil, err
	}
	var locked bool
	if err := tx.QueryRowContext(ctx, `SELECT pg_catalog.pg_try_advisory_xact_lock_shared($1)`, MigrationLock).Scan(&locked); err != nil {
		return nil, err
	}
	if !locked {
		return nil, ErrMigrationBusy
	}
	steps, err := loadMigrations(migrationFiles)
	if err != nil {
		return nil, err
	}
	n, err := history(ctx, tx, steps, false)
	if err != nil {
		return nil, err
	}
	if n != len(steps) {
		return nil, ErrVersion
	}
	ok = true
	return tx, nil
}

func writerError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	var state interface{ SQLState() string }
	if errors.As(err, &state) && state.SQLState() == "55P03" {
		return ErrWriterBusy
	}
	return err
}

func commitWriter(tx *sql.Tx) error {
	if err := tx.Commit(); err != nil {
		// Do not retry a business write without first looking up its receipt.
		return fmt.Errorf("%w: %w", ErrCommitUnknown, err)
	}
	return nil
}

// active locks metadata after the fence. A concurrent freeze/disable either
// precedes this transaction or waits for it; it cannot change mid-commit.
func (w *Writer) active(ctx context.Context, tx *sql.Tx) error {
	var enabled bool
	var state string
	err := tx.QueryRowContext(ctx, `SELECT s.enabled,o.state
 FROM site_usage.origins o JOIN site_usage.sites s USING(site_id)
 WHERE o.site_id=$1 AND o.source_epoch=$2 FOR SHARE OF o,s`, w.scope.SiteID, w.scope.SourceEpoch).Scan(&enabled, &state)
	if errors.Is(err, sql.ErrNoRows) || err == nil && (!enabled || state != "active") {
		return ErrSourceInactive
	}
	return err
}

func (w *Writer) lockLease(ctx context.Context, tx *sql.Tx, lease Lease) error {
	var holder string
	var term int64
	var live bool
	// Evaluate time only after the row lock has actually been acquired. A target
	// expression in SELECT ... FOR UPDATE can be evaluated before a lock wait.
	err := tx.QueryRowContext(ctx, `SELECT holder,term
 FROM site_usage.writer_fence WHERE site_id=$1 AND source_epoch=$2 FOR UPDATE`,
		w.scope.SiteID, w.scope.SourceEpoch).Scan(&holder, &term)
	if errors.Is(err, sql.ErrNoRows) || err == nil && (holder != lease.Holder || term != lease.Term) {
		return ErrLeaseLost
	}
	if err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, `SELECT expires_at>clock_timestamp()
 FROM site_usage.writer_fence WHERE site_id=$1 AND source_epoch=$2`,
		w.scope.SiteID, w.scope.SourceEpoch).Scan(&live); err != nil {
		return err
	}
	if !live {
		return ErrLeaseLost
	}
	return nil
}

// Acquire never steals a live lease, even from the same Holder. Expired/released
// leases increment their permanent term. Expiry and takeover use only PG time.
func (w *Writer) Acquire(ctx context.Context, holder string, ttl time.Duration) (Lease, error) {
	if !validHolder(holder) || !w.validTTL(ttl) {
		return Lease{}, ErrLeaseInput
	}
	ctx, cancel := context.WithTimeout(ctx, w.budget.TransactionTimeout)
	defer cancel()
	tx, err := w.begin(ctx)
	if err != nil {
		return Lease{}, writerError(ctx, err)
	}
	defer func() { _ = tx.Rollback() }()
	lease := Lease{Scope: w.scope, Holder: holder}
	err = tx.QueryRowContext(ctx, `INSERT INTO site_usage.writer_fence AS f
 (site_id,source_epoch,holder,term,expires_at)
 VALUES($1,$2,$3,1,clock_timestamp()+$4::bigint*interval '1 millisecond')
 ON CONFLICT(site_id,source_epoch) DO UPDATE SET
 holder=EXCLUDED.holder,term=f.term+1,
 expires_at=clock_timestamp()+$4::bigint*interval '1 millisecond'
 WHERE f.expires_at<=clock_timestamp() AND f.term<9223372036854775807
 RETURNING term,expires_at`, w.scope.SiteID, w.scope.SourceEpoch, holder, ttl.Milliseconds()).Scan(&lease.Term, &lease.ExpiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return Lease{}, ErrLeaseBusy
	}
	if err == nil {
		err = w.active(ctx, tx)
	}
	if err == nil {
		err = w.lockLease(ctx, tx, lease)
	}
	if err != nil {
		return Lease{}, writerError(ctx, err)
	}
	if err := commitWriter(tx); err != nil {
		return Lease{}, err
	}
	return lease, nil
}

// withWriterTx is internal: callbacks must use only this transaction, respect
// ctx, do no network I/O, never commit, and never start goroutines. Future import,
// directory, build and GC methods must all pass through this gate. It rechecks
// the fence and source after callback work; expired work is rolled back.
func (w *Writer) withWriterTx(ctx context.Context, lease Lease, fn func(context.Context, *sql.Tx) error) error {
	if lease.validate(w.scope) != nil || fn == nil {
		return ErrLeaseInput
	}
	ctx, cancel := context.WithTimeout(ctx, w.budget.TransactionTimeout)
	defer cancel()
	tx, err := w.begin(ctx)
	if err != nil {
		return writerError(ctx, err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := w.lockLease(ctx, tx, lease); err != nil {
		return writerError(ctx, err)
	}
	if err := w.active(ctx, tx); err != nil {
		return writerError(ctx, err)
	}
	// Source locks can wait after the first lease check. Once all entrance
	// locks are held, recheck PG time before allowing any business work.
	if err := w.lockLease(ctx, tx, lease); err != nil {
		return writerError(ctx, err)
	}
	if err := fn(ctx, tx); err != nil {
		return writerError(ctx, err)
	}
	if err := w.active(ctx, tx); err != nil {
		return writerError(ctx, err)
	}
	if err := w.lockLease(ctx, tx, lease); err != nil {
		return writerError(ctx, err)
	}
	return commitWriter(tx)
}

func (w *Writer) Renew(ctx context.Context, lease Lease, ttl time.Duration) (Lease, error) {
	if !w.validTTL(ttl) {
		return Lease{}, ErrLeaseInput
	}
	var renewed time.Time
	err := w.withWriterTx(ctx, lease, func(ctx context.Context, tx *sql.Tx) error {
		return tx.QueryRowContext(ctx, `UPDATE site_usage.writer_fence
 SET expires_at=clock_timestamp()+$5::bigint*interval '1 millisecond'
 WHERE site_id=$1 AND source_epoch=$2 AND holder=$3 AND term=$4
 RETURNING expires_at`, w.scope.SiteID, w.scope.SourceEpoch, lease.Holder, lease.Term, ttl.Milliseconds()).Scan(&renewed)
	})
	if err != nil {
		return Lease{}, err
	}
	lease.ExpiresAt = renewed
	return lease, nil
}

// Release preserves holder/term and expires the row, including when the source
// has since been frozen. A stale release must never expire a new owner's lease.
func (w *Writer) Release(ctx context.Context, lease Lease) error {
	if lease.validate(w.scope) != nil {
		return ErrLeaseInput
	}
	ctx, cancel := context.WithTimeout(ctx, w.budget.TransactionTimeout)
	defer cancel()
	tx, err := w.begin(ctx)
	if err != nil {
		return writerError(ctx, err)
	}
	defer func() { _ = tx.Rollback() }()
	if err := w.lockLease(ctx, tx, lease); err != nil {
		return writerError(ctx, err)
	}
	_, err = tx.ExecContext(ctx, `UPDATE site_usage.writer_fence SET expires_at=clock_timestamp()
 WHERE site_id=$1 AND source_epoch=$2 AND holder=$3 AND term=$4`, w.scope.SiteID, w.scope.SourceEpoch, lease.Holder, lease.Term)
	if err != nil {
		return writerError(ctx, err)
	}
	return commitWriter(tx)
}
