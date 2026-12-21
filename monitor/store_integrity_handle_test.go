package monitor

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

const integritySelect = "SELECT quick_check FROM pragma_quick_check(100, 'main')"

// Substitute just the expensive scan, so the regression exercises the actual
// production helper's statement ownership and cancellation path.
type failingIntegrityConn struct {
	*sql.Conn
	replacement string
}

func (c failingIntegrityConn) ExecContext(ctx context.Context, q string, args ...any) (sql.Result, error) {
	return c.Conn.ExecContext(ctx, strings.ReplaceAll(q, integritySelect, c.replacement), args...)
}
func (c failingIntegrityConn) QueryContext(ctx context.Context, q string, args ...any) (*sql.Rows, error) {
	return c.Conn.QueryContext(ctx, strings.ReplaceAll(q, integritySelect, c.replacement), args...)
}
func smallIntegritySnapshot(t *testing.T, path string) {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec("CREATE TABLE seed(n INTEGER);INSERT INTO seed VALUES(1)"); err != nil {
		t.Fatal(err)
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestSQLiteQuickCheckRetainsTempConnectionWithNoIdlePool(t *testing.T) {
	path := filepath.Join(t.TempDir(), "small.db")
	smallIntegritySnapshot(t, path)
	db, err := sql.Open("sqlite", sqliteBackupReadOnlyDSN(path))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(2)
	db.SetMaxIdleConns(0)
	if err := sqliteQuickCheckQuery(t.Context(), db); err != nil {
		t.Fatal(err)
	}
}

func TestSQLiteQuickCheckFailureReleasesDeletedSnapshotDescriptors(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("descriptor assertions require Linux /proc")
	}
	for _, kind := range []string{"cancel", "step_error"} {
		t.Run(kind, func(t *testing.T) {
			for i := 0; i < 3; i++ {
				path := filepath.Join(t.TempDir(), fmt.Sprintf("snapshot-%s-%d.db", kind, i))
				smallIntegritySnapshot(t, path)
				db, err := sql.Open("sqlite", sqliteBackupReadOnlyDSN(path))
				if err != nil {
					t.Fatal(err)
				}
				db.SetMaxOpenConns(1)
				conn, err := db.Conn(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				ctx := t.Context()
				cancel := func() {}
				replacement := "SELECT abs(-9223372036854775808)"
				if kind == "cancel" {
					ctx, cancel = context.WithTimeout(ctx, 5*time.Millisecond)
					replacement = "WITH RECURSIVE seq(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM seq WHERE n<100000000) SELECT 'ok' FROM seq"
				}
				checkErr := sqliteQuickCheckQuery(ctx, failingIntegrityConn{conn, replacement})
				expired := ctx.Err() != nil
				cancel()
				connErr := conn.Close()
				closeErr := db.Close()
				if checkErr == nil || connErr != nil || closeErr != nil {
					t.Fatalf("check=%v conn=%v close=%v", checkErr, connErr, closeErr)
				}
				if kind == "cancel" && !expired {
					t.Fatalf("did not exercise cancellation: %v", checkErr)
				}
				if err = os.Remove(path); err != nil {
					t.Fatal(err)
				}
				fds, err := os.ReadDir("/proc/self/fd")
				if err != nil {
					t.Fatal(err)
				}
				for _, fd := range fds {
					link, _ := os.Readlink(filepath.Join("/proc/self/fd", fd.Name()))
					if link == path+" (deleted)" {
						t.Fatalf("failed integrity check leaked snapshot fd %s after Close returned success", fd.Name())
					}
				}
			}
		})
	}
}
