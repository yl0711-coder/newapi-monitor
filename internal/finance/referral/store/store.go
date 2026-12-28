// Package store owns the independent referral database. It has no Monitor,
// New API, network, credential or production configuration dependency.
package store

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"database/sql/driver"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	_ "github.com/glebarez/go-sqlite" // Register the project's existing SQLite driver.
)

var (
	ErrInvalid       = errors.New("invalid referral input")
	ErrIdentity      = errors.New("referral database identity mismatch")
	ErrSchema        = errors.New("unsupported or modified referral schema")
	ErrBusy          = errors.New("referral writer busy")
	ErrClosed        = errors.New("referral store closed")
	ErrPrivatePath   = errors.New("referral requires private regular files")
	ErrUnsupported   = errors.New("referral requires Unix local storage")
	ErrConflict      = errors.New("referral version or content conflict")
	ErrCommitUnknown = errors.New("referral commit result requires reconciliation")
	ErrNotFound      = errors.New("referral object unavailable")
	ErrRecovery      = errors.New("referral recovery reconciliation required")
)

const SchemaVersion = 21

type Options struct {
	Directory   string
	Environment string
	DatabaseID  string
}
type Identity struct {
	DatabaseID    string
	Environment   string
	RecoveryEpoch int64
}
type Store struct {
	mu             sync.RWMutex
	writer, reader *sql.DB
	lock           *os.File
	id             Identity
	now            func() time.Time
	admission      chan struct{}
	closed         bool
}

func validText(v string, max int) bool {
	return len(v) > 0 && len(v) <= max && strings.TrimSpace(v) == v && !strings.ContainsAny(v, "\x00\r\n")
}
func validID(v string) bool {
	b, e := hex.DecodeString(v)
	return e == nil && len(b) == 16 && strings.ToLower(v) == v
}
func digest(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:])
}
func newID() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}
func checkOptions(o Options, create bool) (string, error) {
	if (o.Environment != "synthetic" && o.Environment != "real") || !filepath.IsAbs(o.Directory) || (!create && !validID(o.DatabaseID)) || (o.DatabaseID != "" && !validID(o.DatabaseID)) {
		return "", ErrInvalid
	}
	if create {
		if err := os.Mkdir(o.Directory, 0700); err != nil && !errors.Is(err, os.ErrExist) {
			return "", err
		}
	}
	st, err := os.Lstat(o.Directory)
	if err != nil {
		return "", err
	}
	if !st.IsDir() || st.Mode().Perm()&0077 != 0 {
		return "", ErrPrivatePath
	}
	return filepath.EvalSymlinks(o.Directory)
}
func openDB(ctx context.Context, path string, reader bool) (*sql.DB, error) {
	q := url.Values{"mode": {"rw"}, "_pragma": {"foreign_keys(1)", "synchronous(FULL)", "busy_timeout(500)"}}
	max := 1
	if reader {
		q.Set("mode", "ro")
		q.Add("_pragma", "query_only(1)")
		max = 4
	}
	u := url.URL{Scheme: "file", Path: path, RawQuery: q.Encode()}
	db, e := sql.Open("sqlite", u.String())
	if e != nil {
		return nil, e
	}
	db.SetMaxOpenConns(max)
	db.SetMaxIdleConns(max)
	if e = db.PingContext(ctx); e != nil {
		db.Close()
		return nil, e
	}
	return db, nil
}

// Open never creates or migrates a database. Initialize is an explicit
// deployment operation, not a side effect of serving a request.
func Open(ctx context.Context, o Options) (*Store, error) {
	dir, e := checkOptions(o, false)
	if e != nil {
		return nil, e
	}
	lock, e := lockWriter(filepath.Join(dir, "writer.lock"))
	if e != nil {
		return nil, e
	}
	s := &Store{lock: lock, now: time.Now, admission: make(chan struct{}, 1)}
	ok := false
	defer func() {
		if !ok {
			s.Close()
		}
	}()
	path := filepath.Join(dir, "referral.sqlite")
	f, e := privateFile(path, os.O_RDWR)
	if e != nil {
		return nil, e
	}
	f.Close()
	if s.writer, e = openDB(ctx, path, false); e != nil {
		return nil, e
	}
	if s.id, e = verify(ctx, s.writer, o); e != nil {
		return nil, e
	}
	// A restored backup is verified above but arrives without WAL.
	var journal string
	if e = s.writer.QueryRowContext(ctx, "PRAGMA journal_mode=WAL").Scan(&journal); e != nil || journal != "wal" {
		return nil, ErrSchema
	}
	if s.reader, e = openDB(ctx, path, true); e != nil {
		return nil, e
	}
	if e = s.checkPragmas(ctx); e != nil {
		return nil, e
	}
	ok = true
	return s, nil
}

// Identity is the immutable identity at Open, not an authorization snapshot.
// Request-time recovery fences must read Recovery inside the operation's tx.
func (s *Store) Identity() Identity { return s.id }
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	var errs []error
	if s.reader != nil {
		errs = append(errs, s.reader.Close())
	}
	if s.writer != nil {
		errs = append(errs, s.writer.Close())
	}
	if s.lock != nil {
		errs = append(errs, s.lock.Close())
	}
	return errors.Join(errs...)
}
func (s *Store) checkPragmas(ctx context.Context) error {
	for _, db := range []*sql.DB{s.writer, s.reader} {
		for name, want := range map[string]int{"foreign_keys": 1, "synchronous": 2} {
			var v int
			if e := db.QueryRowContext(ctx, "PRAGMA "+name).Scan(&v); e != nil || v != want {
				return ErrSchema
			}
		}
	}
	var q int
	if e := s.reader.QueryRowContext(ctx, "PRAGMA query_only").Scan(&q); e != nil || q != 1 {
		return ErrSchema
	}
	return nil
}

// Read gives internal application code one short, consistent read transaction.
// The connection itself rejects writes. There is no raw SQL HTTP interface.
func (s *Store) Read(ctx context.Context, fn func(*sql.Tx) error) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return ErrClosed
	}
	tx, e := s.reader.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if e != nil {
		return e
	}
	defer func() { _ = tx.Rollback() }() // Also runs after Commit; ErrTxDone is expected.
	if e = fn(tx); e != nil {
		return e
	}
	return tx.Commit()
}
func (s *Store) write(ctx context.Context, fn func(*sql.Conn) error) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return ErrClosed
	}
	select {
	case s.admission <- struct{}{}:
		defer func() { <-s.admission }()
	default:
		return ErrBusy
	}
	c, e := s.writer.Conn(ctx)
	if e != nil {
		return e
	}
	defer c.Close()
	if _, e = c.ExecContext(ctx, "BEGIN IMMEDIATE"); e != nil {
		return e
	}
	defer rollbackConnection(c)
	if e = fn(c); e != nil {
		return e
	}
	if _, e = c.ExecContext(ctx, "COMMIT"); e != nil {
		return fmt.Errorf("%w: %w", ErrCommitUnknown, e)
	}
	return nil
}

// A rollback uses its own bounded context, including after cancellation/panic.
// A connection with an unconfirmed rollback must never return to the pool.
func rollbackConnection(c *sql.Conn) {
	cleanup, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, e := c.ExecContext(cleanup, "ROLLBACK"); e != nil && !strings.Contains(e.Error(), "no transaction is active") {
		_ = c.Raw(func(any) error { return driver.ErrBadConn })
	}
}
