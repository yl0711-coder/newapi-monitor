//go:build !linux

package monitor

import (
	"context"
	"database/sql"
	"os"
)

func startupSQLiteQuickCheck(ctx context.Context, db *sql.DB, _ string, _ os.FileInfo) error {
	return sqliteQuickCheck(ctx, db)
}
