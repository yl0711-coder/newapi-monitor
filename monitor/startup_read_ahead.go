package monitor

import (
	"context"
	"errors"
	"io"
	"os"
	"time"
)

const (
	startupReadAheadLimit = 1 << 30
	startupReadAheadTime  = 15 * time.Second
)

// Read-ahead is only an optional startup I/O hint. It never proves SQLite
// integrity, WAL completeness, schema/row equality or durable publication.
// Keep it out of ordinary runtime backup/restore callers (which have no timer).
// A slow filesystem read may outlive the cooperative timeout; the enclosing
// startup/release deadlines remain authoritative, not this optimization.
func warmStartupSQLite(ctx context.Context, path string, timer *startupTimer, role string) {
	if timer == nil {
		return
	}
	warmCtx, cancel := context.WithTimeout(ctx, startupReadAheadTime)
	defer cancel()
	_ = timer.snapshotOperation(warmCtx, "read_ahead", role, func() error {
		return readAheadStartupFile(warmCtx, path, startupReadAheadLimit)
	})
	// Parent cancellation is checked by the mandatory integrity operation next.
	// Failure of this hint alone must neither fail nor authorize a migration.
}

// Advise away only this startup's already-used file pages, not global caches.
// The kernel may ignore this hint. It is never a data deletion, durability
// proof, or a substitute for the next mandatory SQLite check.
func releaseStartupSQLiteCache(ctx context.Context, path string, timer *startupTimer, role string) {
	if timer == nil || !startupCacheReleaseAvailable {
		return
	}
	_ = timer.snapshotOperation(ctx, "release_cache_hint", role, func() error {
		return discardStartupFileCache(path)
	})
}

func readAheadStartupFile(ctx context.Context, path string, limit int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if limit <= 0 || limit > startupReadAheadLimit {
		return errors.New("invalid startup read-ahead budget")
	}
	before, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !before.Mode().IsRegular() {
		return errors.New("startup read-ahead requires a regular file")
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	opened, err := f.Stat()
	if err != nil {
		return err
	}
	if !snapshotFileUnchanged(before, opened) {
		return errors.New("startup read-ahead file changed while opening")
	}
	return readAheadStartupStream(ctx, f, min(limit, opened.Size()))
}

func readAheadStartupStream(ctx context.Context, reader io.Reader, remaining int64) error {
	buffer := make([]byte, 256<<10)
	for remaining > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, err := reader.Read(buffer[:min(int64(len(buffer)), remaining)])
		remaining -= int64(n)
		if errors.Is(err, io.EOF) {
			return nil // Mandatory SQLite checks, not prefetch, detect truncation.
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrNoProgress
		}
	}
	return ctx.Err()
}
