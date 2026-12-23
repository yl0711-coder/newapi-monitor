// Package pgstore owns only the new site_usage PostgreSQL domain. Importing it
// does not open a connection or run a migration. Callers supply a dedicated DB.
package pgstore

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

//go:embed migrations/*.sql
var migrationFiles embed.FS

const MigrationLock int64 = 62122201701

var (
	ErrUnmanaged                  = errors.New("site usage schema is not managed by this migrator")
	ErrVersion                    = errors.New("site usage schema version is incompatible")
	ErrChecksum                   = errors.New("site usage migration history differs from the application")
	ErrMigrationBusy              = errors.New("site usage migration already running")
	ErrDirectoryHistoryUnverified = errors.New("legacy directory publication requires verification")
)

type migration struct {
	Version int
	Name    string
	SQL     string
	Digest  [32]byte
}

func loadMigrations(files fs.FS) ([]migration, error) {
	names, err := fs.Glob(files, "migrations/*.sql")
	if err != nil || len(names) == 0 {
		return nil, errors.New("missing site usage migrations")
	}
	out := make([]migration, 0, len(names))
	for i, name := range names {
		parts := strings.SplitN(strings.TrimPrefix(name, "migrations/"), "_", 2)
		version, err := strconv.Atoi(parts[0])
		if err != nil || len(parts) != 2 || version != i+1 {
			return nil, ErrVersion
		}
		b, err := fs.ReadFile(files, name)
		if err != nil || len(bytes.TrimSpace(b)) == 0 {
			return nil, errors.New("empty or unreadable site usage migration")
		}
		out = append(out, migration{version, name, string(b), sha256.Sum256(b)})
	}
	return out, nil
}

type rowQueryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func history(ctx context.Context, q rowQueryer, expected []migration, reader bool) (int, error) {
	rows, err := q.QueryContext(ctx, `SELECT version,name,checksum,min_reader FROM site_usage.schema_migrations ORDER BY version`)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		var version int
		var name string
		var digest []byte
		var minReader int
		if err := rows.Scan(&version, &name, &digest, &minReader); err != nil {
			return 0, err
		}
		if version != n+1 || minReader < 1 || minReader > version || len(digest) != 32 {
			return 0, ErrVersion
		}
		if n >= len(expected) {
			if !reader || minReader > len(expected) {
				return 0, ErrVersion
			}
		} else {
			m := expected[n]
			if name != m.Name || !bytes.Equal(digest, m.Digest[:]) {
				return 0, ErrChecksum
			}
		}
		n++
	}
	return n, rows.Err()
}

// CheckCompatibility does not execute DDL or acquire the migration lock. Old
// readers accept future expand-only steps only when the privileged migration
// history explicitly preserves their version. Old migrators never apply them.
func CheckCompatibility(ctx context.Context, db *sql.DB) error {
	return checkCompatibility(ctx, db, true)
}

// CheckWriterCompatibility never lets an old writer modify a newer schema,
// even when the newer migration permits old readers during an expansion.
func CheckWriterCompatibility(ctx context.Context, db *sql.DB) error {
	return checkCompatibility(ctx, db, false)
}

func checkCompatibility(ctx context.Context, db *sql.DB, reader bool) error {
	if db == nil {
		return errors.New("missing dedicated site usage database")
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	steps, err := loadMigrations(migrationFiles)
	if err != nil {
		return err
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	n, err := history(ctx, tx, steps, reader)
	if err != nil {
		return err
	}
	if n < len(steps) {
		return ErrVersion
	}
	return tx.Commit()
}

const createHistory = `CREATE SCHEMA site_usage;
REVOKE ALL ON SCHEMA site_usage FROM PUBLIC;
CREATE TABLE site_usage.schema_migrations (
 version integer PRIMARY KEY CHECK(version>0),
 name text NOT NULL UNIQUE,
 checksum bytea NOT NULL CHECK(octet_length(checksum)=32),
 min_reader integer NOT NULL CHECK(min_reader BETWEEN 1 AND version),
 applied_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
REVOKE ALL ON site_usage.schema_migrations FROM PUBLIC;`

func prepare(ctx context.Context, tx *sql.Tx) error {
	if _, err := tx.ExecContext(ctx, `SET LOCAL statement_timeout='5s'; SET LOCAL lock_timeout='250ms'`); err != nil {
		return err
	}
	var locked bool
	if err := tx.QueryRowContext(ctx, `SELECT pg_catalog.pg_try_advisory_xact_lock($1)`, MigrationLock).Scan(&locked); err != nil {
		return err
	}
	if !locked {
		return ErrMigrationBusy
	}
	var exists, managed bool
	err := tx.QueryRowContext(ctx, `SELECT
 EXISTS(SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname='site_usage'),
 pg_catalog.to_regclass('site_usage.schema_migrations') IS NOT NULL`).Scan(&exists, &managed)
	if err != nil {
		return err
	}
	if exists && !managed {
		return ErrUnmanaged
	}
	if !exists {
		_, err = tx.ExecContext(ctx, createHistory)
		return err
	}
	return validateHistoryRoot(ctx, tx)
}

// Migrate is an explicit, transactional operation for an external maintenance
// tool, never an application-start hook. Failure rolls back DDL and receipts.
func Migrate(ctx context.Context, db *sql.DB) (int, error) {
	if db == nil {
		return 0, errors.New("missing dedicated site usage database")
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return migrate(ctx, db, migrationFiles)
}

func migrate(ctx context.Context, db *sql.DB, files fs.FS) (int, error) {
	steps, err := loadMigrations(files)
	if err != nil {
		return 0, err
	}
	// A legacy writer may commit while we wait for the directory table lock.
	// Re-read after that lock rather than retaining the pre-lock snapshot.
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()
	if err := prepare(ctx, tx); err != nil {
		return 0, err
	}
	n, err := history(ctx, tx, steps, false)
	if err != nil {
		return 0, err
	}
	for _, step := range steps[n:] {
		if step.Name == "migrations/0006_directory_history_gate.sql" {
			if err := lockDirectoryVisibility(ctx, tx); err != nil {
				return 0, err
			}
		}
		if _, err := tx.ExecContext(ctx, step.SQL); err != nil {
			return 0, migrationError(step.Version, err)
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO site_usage.schema_migrations(version,name,checksum,min_reader) VALUES($1,$2,$3,$4)`, step.Version, step.Name, step.Digest[:], step.Version); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return len(steps) - n, nil
}

func migrationError(version int, err error) error {
	var cause *pgconn.PgError
	if version == 6 && errors.As(err, &cause) && cause.Code == "55000" &&
		cause.Message == ErrDirectoryHistoryUnverified.Error() {
		return fmt.Errorf("%w: %w", ErrDirectoryHistoryUnverified, err)
	}
	return fmt.Errorf("site usage migration %d: %w", version, err)
}
