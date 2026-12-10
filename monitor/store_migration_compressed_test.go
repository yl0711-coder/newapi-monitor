package monitor

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestCompressedMigrationRecoveryRoundtripAndCorruption(t *testing.T) {
	dir := t.TempDir()
	mainPath := filepath.Join(dir, "monitor.db")
	facts := filepath.Join(dir, "usage-facts.db")
	db := createLegacyWALStore(t, mainPath, legacyMainSchema, `INSERT INTO legacy_guard VALUES(1,'current-not-old-snapshot')`)
	if _, err := db.Exec("PRAGMA wal_checkpoint(TRUNCATE)"); err != nil {
		t.Fatal(err)
	}
	db.Close()
	usage := createLegacyWALStore(t, facts, legacyFactsSchema, `INSERT INTO legacy_facts_guard VALUES(1,'current-usage')`)
	if _, err := usage.Exec("PRAGMA wal_checkpoint(TRUNCATE)"); err != nil {
		t.Fatal(err)
	}
	usage.Close()
	backup := filepath.Join(dir, "backup")
	snapshot, err := PrepareCompressedMigrationSnapshot(t.Context(), mainPath, facts, backup, mainPath, facts)
	if err != nil {
		t.Fatal(err)
	}
	manifest, _, err := loadAndVerifyPreMigrationSnapshot(t.Context(), snapshot)
	if err != nil {
		t.Fatal(err)
	}
	if len(manifest.Stores) != 2 || manifest.Stores[0].Encoding != "gzip-v1" || !manifest.Stores[1].Present {
		t.Fatal("invalid recovery manifest")
	}
	target := filepath.Join(dir, "restored")
	if err := RestorePreMigrationSnapshot(t.Context(), snapshot, target); err != nil {
		t.Fatal(err)
	}
	a, _, _ := fileSHA256(mainPath)
	b, _, _ := fileSHA256(filepath.Join(target, "monitor.db"))
	if a != b {
		t.Fatal("restore changed original bytes")
	}
	if err := RestorePreMigrationSnapshot(t.Context(), snapshot, target); err == nil {
		t.Fatal("overwrote existing recovery")
	}
	compressed := filepath.Join(snapshot, manifest.Stores[0].SnapshotFile)
	data, err := os.ReadFile(compressed)
	if err != nil {
		t.Fatal(err)
	}
	data[len(data)/2] ^= 1
	if err := os.WriteFile(compressed, data, 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := loadAndVerifyPreMigrationSnapshot(t.Context(), snapshot); err == nil {
		t.Fatal("accepted corrupt recovery")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := PrepareCompressedMigrationSnapshot(ctx, mainPath, facts, filepath.Join(dir, "cancelled"), mainPath, facts); err == nil {
		t.Fatal("cancel ignored")
	}
}
