package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"time"
)

type UpgradeResult struct {
	Identity                 Identity
	FromVersion, ToVersion   int
	BackupPath, ManifestPath string
}
type backupManifest struct {
	Schema                      string
	Identity                    Identity
	FromVersion, ToVersion      int
	BackupPath, SHA256          string
	Bytes, LastAudit, CreatedAt int64
}

// Upgrade is explicit and offline: the process writer lock must be free.
// A consistent SQLite snapshot AND a synced private manifest precede changes.
// No caller-supplied claim of "backup exists" is accepted instead of a backup.
func Upgrade(ctx context.Context, o Options, backupDirectory string) (UpgradeResult, error) {
	var result UpgradeResult
	dir, e := checkOptions(o, false)
	if e != nil {
		return result, e
	}
	lock, e := lockWriter(filepath.Join(dir, "writer.lock"))
	if e != nil {
		return result, e
	}
	defer lock.Close()
	path := filepath.Join(dir, "referral.sqlite")
	f, e := privateFile(path, os.O_RDWR)
	if e != nil {
		return result, e
	}
	f.Close()
	db, e := openDB(ctx, path, false)
	if e != nil {
		return result, e
	}
	defer db.Close()
	id, version, e := inspectSchema(ctx, db, o)
	if e != nil {
		return result, e
	}
	result = UpgradeResult{Identity: id, FromVersion: version, ToVersion: SchemaVersion}
	if version == SchemaVersion {
		_, e = verify(ctx, db, o)
		return result, e
	}
	backupDir, e := checkOptions(Options{backupDirectory, o.Environment, o.DatabaseID}, true)
	if e != nil {
		return result, e
	}
	name, e := newID()
	if e != nil {
		return result, e
	}
	result.BackupPath = filepath.Join(backupDir, "backup-"+name+".sqlite")
	result.ManifestPath = result.BackupPath + ".json"
	f, e = privateFile(result.BackupPath, os.O_CREATE|os.O_EXCL|os.O_RDWR)
	if e != nil {
		return result, e
	}
	f.Close()
	if _, e = db.ExecContext(ctx, "VACUUM main INTO ?", result.BackupPath); e != nil {
		return result, e
	}
	if e = keepWAL(ctx, result.BackupPath); e != nil {
		return result, e
	}
	f, e = privateFile(result.BackupPath, os.O_RDWR)
	if e != nil {
		return result, e
	}
	h := sha256.New()
	n, e := io.Copy(h, f)
	if e == nil {
		e = f.Sync()
	}
	closeErr := f.Close()
	if e != nil {
		return result, e
	}
	if closeErr != nil {
		return result, closeErr
	}
	var lastAudit int64
	if e = db.QueryRowContext(ctx, "SELECT coalesce(max(seq),0) FROM ref_audit").Scan(&lastAudit); e != nil {
		return result, e
	}
	m := backupManifest{"referral-migration-backup/1", id, version, SchemaVersion, result.BackupPath, hex.EncodeToString(h.Sum(nil)), n, lastAudit, time.Now().Unix()}
	out, e := json.MarshalIndent(m, "", "  ")
	if e != nil {
		return result, e
	}
	f, e = privateFile(result.ManifestPath, os.O_CREATE|os.O_EXCL|os.O_RDWR)
	if e != nil {
		return result, e
	}
	_, e = f.Write(out)
	if e == nil {
		e = f.Sync()
	}
	closeErr = f.Close()
	if e != nil {
		return result, e
	}
	if closeErr != nil {
		return result, closeErr
	}
	// Manifest/directory entries must be durable before the live schema changes.
	d, e := os.Open(backupDir)
	if e != nil {
		return result, e
	}
	e = d.Sync()
	d.Close()
	if e != nil {
		return result, e
	}
	for i := version; i < len(migrationScripts()); i++ {
		c, e := db.Conn(ctx)
		if e != nil {
			return result, e
		}
		e = upgradeStep(ctx, c, i+1, migrationScripts()[i], id, o.Environment)
		c.Close()
		if e != nil {
			return result, e
		}
	}
	result.Identity, e = verify(ctx, db, o)
	return result, e
}
func upgradeStep(ctx context.Context, c *sql.Conn, version int, script string, id Identity, environment string) error {
	if _, e := c.ExecContext(ctx, "BEGIN IMMEDIATE"); e != nil {
		return e
	}
	defer rollbackConnection(c)
	if e := applyMigration(ctx, c, version, script, id.DatabaseID, environment); e != nil {
		return e
	}
	if _, e := c.ExecContext(ctx, "COMMIT"); e != nil {
		return ErrCommitUnknown
	}
	return nil
}

// keepWAL lets the previous program open its backup unchanged after a rollback:
// VACUUM INTO writes a rollback-journal file, which Open used to refuse.
func keepWAL(ctx context.Context, path string) error {
	db, e := openDB(ctx, path, false)
	if e != nil {
		return e
	}
	var mode string
	e = db.QueryRowContext(ctx, "PRAGMA journal_mode=WAL").Scan(&mode)
	if closeErr := db.Close(); e == nil {
		e = closeErr
	}
	if e == nil && mode != "wal" {
		e = ErrSchema
	}
	return e
}
