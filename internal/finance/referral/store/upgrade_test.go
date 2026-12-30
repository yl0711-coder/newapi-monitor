//go:build unix

package store

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func versionOne(t *testing.T) Options {
	t.Helper()
	o := Options{filepath.Join(t.TempDir(), "database"), "synthetic", "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}
	dir, e := checkOptions(o, true)
	if e != nil {
		t.Fatal(e)
	}
	f, e := privateFile(filepath.Join(dir, "referral.sqlite"), os.O_CREATE|os.O_EXCL|os.O_RDWR)
	if e != nil {
		t.Fatal(e)
	}
	f.Close()
	db, e := openDB(bg, filepath.Join(dir, "referral.sqlite"), false)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	if _, e = db.Exec("PRAGMA journal_mode=WAL"); e != nil {
		t.Fatal(e)
	}
	c, e := db.Conn(bg)
	if e != nil {
		t.Fatal(e)
	}
	defer c.Close()
	if e = upgradeStep(bg, c, 1, foundationSQL, Identity{DatabaseID: o.DatabaseID}, o.Environment); e != nil {
		t.Fatal(e)
	}
	if _, e = c.ExecContext(bg, "INSERT INTO ref_engine_lock VALUES('main','e1','2026-11','legacy','proof',1); INSERT INTO ref_audit(actor,action,resource,reason,occurred_at) VALUES('actor','seed','old','fixture',1796083200)"); e != nil {
		t.Fatal(e)
	}
	return o
}
func TestExplicitUpgradePreservesOldFactsAndBackup(t *testing.T) {
	o := versionOne(t)
	if _, e := Initialize(bg, o); !errors.Is(e, ErrSchema) {
		t.Fatal("implicit migration", e)
	}
	if _, e := Open(bg, o); !errors.Is(e, ErrSchema) {
		t.Fatal("old schema served", e)
	}
	r, e := Upgrade(bg, o, filepath.Join(t.TempDir(), "backups"))
	if e != nil {
		t.Fatal(e)
	}
	if r.FromVersion != 1 || r.ToVersion != SchemaVersion {
		t.Fatal(r)
	}
	data, e := os.ReadFile(r.ManifestPath)
	if e != nil {
		t.Fatal(e)
	}
	var m backupManifest
	if e = json.Unmarshal(data, &m); e != nil {
		t.Fatal(e)
	}
	bytes, e := os.ReadFile(r.BackupPath)
	if e != nil {
		t.Fatal(e)
	}
	h := sha256.Sum256(bytes)
	if m.SHA256 != hex.EncodeToString(h[:]) || m.Bytes != int64(len(bytes)) || m.LastAudit != 1 {
		t.Fatal("snapshot manifest wrong")
	}
	backup, e := openDB(bg, r.BackupPath, true)
	if e != nil {
		t.Fatal(e)
	}
	defer backup.Close()
	var v, n int
	if e := backup.QueryRow("PRAGMA user_version").Scan(&v); e != nil {
		t.Fatal(e)
	}
	if e := backup.QueryRow("SELECT count(*) FROM ref_engine_lock").Scan(&n); e != nil {
		t.Fatal(e)
	}
	if v != 1 || n != 1 {
		t.Fatal("backup not original", v, n)
	}
	s, e := Open(bg, o)
	if e != nil {
		t.Fatal(e)
	}
	if count(t, s, "ref_engine_lock") != 1 || count(t, s, "ref_audit") != 1 {
		t.Fatal("old facts lost")
	}
	s.Close()
	again, e := Upgrade(bg, o, "")
	if e != nil || again.BackupPath != "" {
		t.Fatal("repeated upgrade", again, e)
	}
}
func TestUpgradeFailureRetainsBackupAndLeavesOldSchema(t *testing.T) {
	o := versionOne(t)
	original := recoverySQL
	defer func() { recoverySQL = original }()
	recoverySQL += "; INVALID MIGRATION"
	r, e := Upgrade(bg, o, filepath.Join(t.TempDir(), "backups"))
	if e == nil || r.BackupPath == "" {
		t.Fatal(r, e)
	}
	if _, e = os.Stat(r.ManifestPath); e != nil {
		t.Fatal("failed evidence lost", e)
	}
	recoverySQL = original
	db, e := openDB(bg, filepath.Join(o.Directory, "referral.sqlite"), true)
	if e != nil {
		t.Fatal(e)
	}
	var v, n int
	if e := db.QueryRow("PRAGMA user_version").Scan(&v); e != nil {
		t.Fatal(e)
	}
	if e := db.QueryRow("SELECT count(*) FROM sqlite_master WHERE name='ref_recovery'").Scan(&n); e != nil {
		t.Fatal(e)
	}
	db.Close()
	if v != 1 || n != 0 {
		t.Fatal("partial migration", v, n)
	}
	if _, e = Upgrade(bg, o, filepath.Join(t.TempDir(), "retry-backups")); e != nil {
		t.Fatal("resume failed", e)
	}
}
func TestUpgradeCannotBypassLiveWriterOrBadBackupDirectory(t *testing.T) {
	s, o := fixture(t)
	if _, e := Upgrade(bg, o, filepath.Join(t.TempDir(), "backups")); !errors.Is(e, ErrBusy) {
		t.Fatal(e)
	}
	s.Close()
	old := versionOne(t)
	if _, e := Upgrade(bg, old, "relative"); !errors.Is(e, ErrInvalid) {
		t.Fatal(e)
	}
	db, e := openDB(bg, filepath.Join(old.Directory, "referral.sqlite"), true)
	if e != nil {
		t.Fatal(e)
	}
	defer db.Close()
	var v int
	if e := db.QueryRow("PRAGMA user_version").Scan(&v); e != nil {
		t.Fatal(e)
	}
	if v != 1 {
		t.Fatal("unprotected upgrade")
	}
}

func TestInterruptedMultiStepUpgradeResumesFromCommittedStep(t *testing.T) {
	o := versionOne(t)
	original := identitySQL
	defer func() { identitySQL = original }()
	identitySQL += "; INVALID THIRD MIGRATION"
	first, e := Upgrade(bg, o, filepath.Join(t.TempDir(), "first-backup"))
	if e == nil || first.BackupPath == "" {
		t.Fatal("injected migration did not fail", e)
	}
	identitySQL = original
	db, e := openDB(bg, filepath.Join(o.Directory, "referral.sqlite"), true)
	if e != nil {
		t.Fatal(e)
	}
	var v int
	if e := db.QueryRow("PRAGMA user_version").Scan(&v); e != nil {
		t.Fatal(e)
	}
	r, e := ReadRecovery(bg, db)
	db.Close()
	if e != nil || v != 2 {
		t.Fatal("committed prior step lost", v, e)
	}
	second, e := Upgrade(bg, o, filepath.Join(t.TempDir(), "second-backup"))
	if e != nil || second.FromVersion != 2 {
		t.Fatal("wrong resume", second, e)
	}
	s, e := Open(bg, o)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	after, e := s.Recovery(bg)
	if e != nil || after != r {
		t.Fatal("re-ran prior step", after, r, e)
	}
	if count(t, s, "ref_engine_lock") != 1 || count(t, s, "ref_audit") != 1 {
		t.Fatal("lost old records")
	}
}

func TestVersionTwoUpgradePreservesRecoveryFence(t *testing.T) {
	o := versionOne(t)
	db, e := openDB(bg, filepath.Join(o.Directory, "referral.sqlite"), false)
	if e != nil {
		t.Fatal(e)
	}
	c, e := db.Conn(bg)
	if e != nil {
		t.Fatal(e)
	}
	if e = upgradeStep(bg, c, 2, recoverySQL, Identity{DatabaseID: o.DatabaseID}, o.Environment); e != nil {
		t.Fatal(e)
	}
	c.Close()
	before, e := ReadRecovery(bg, db)
	if e != nil {
		t.Fatal(e)
	}
	db.Close()
	result, e := Upgrade(bg, o, filepath.Join(t.TempDir(), "v2-backup"))
	if e != nil {
		t.Fatal(e)
	}
	if result.FromVersion != 2 || result.ToVersion != SchemaVersion {
		t.Fatal(result)
	}
	s, e := Open(bg, o)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	after, e := s.Recovery(bg)
	if e != nil || after != before {
		t.Fatal("ordinary migration rotated recovery", after, before, e)
	}
}

func TestStaffAccessMigrationFailureLeavesPriorVersionAndResumes(t *testing.T) {
	o := versionOne(t)
	original := staffAccessSQL
	defer func() { staffAccessSQL = original }()
	staffAccessSQL += "; INVALID FIFTH MIGRATION"
	first, e := Upgrade(bg, o, filepath.Join(t.TempDir(), "failure-backup"))
	if e == nil || first.BackupPath == "" {
		t.Fatal("injected migration failure missing", e)
	}
	staffAccessSQL = original
	db, e := openDB(bg, filepath.Join(o.Directory, "referral.sqlite"), true)
	if e != nil {
		t.Fatal(e)
	}
	var version, tables int
	if e = db.QueryRow("PRAGMA user_version").Scan(&version); e != nil {
		t.Fatal(e)
	}
	if e = db.QueryRow("SELECT count(*) FROM sqlite_master WHERE name='ref_grant_validity'").Scan(&tables); e != nil {
		t.Fatal(e)
	}
	if e = db.Close(); e != nil {
		t.Fatal(e)
	}
	if version != 4 || tables != 0 {
		t.Fatal("partial fifth migration", version, tables)
	}
	second, e := Upgrade(bg, o, filepath.Join(t.TempDir(), "resumed-backup"))
	if e != nil || second.FromVersion != 4 || second.ToVersion != SchemaVersion {
		t.Fatal("resume fifth migration", e)
	}
	s, e := Open(bg, o)
	if e != nil {
		t.Fatal(e)
	}
	defer s.Close()
	if count(t, s, "ref_engine_lock") != 1 || count(t, s, "ref_audit") != 1 {
		t.Fatal("migration lost old evidence")
	}
}
