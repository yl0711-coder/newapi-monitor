package monitor

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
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
	// MTIME is inside the encoded gzip header. A valid stream with only that
	// header changed has the same decoded bytes and CRC, but must fail physical
	// source verification against the immutable manifest.
	data[len(data)/2] ^= 1
	data[4] ^= 1
	var decoded bytes.Buffer
	if err := copyMigrationSnapshot(t.Context(), &decoded, bytes.NewReader(data), manifest.Stores[0]); err != nil {
		t.Fatalf("test gzip header mutation must leave a valid stream: %v", err)
	}
	digest := sha256.Sum256(decoded.Bytes())
	if hex.EncodeToString(digest[:]) != manifest.Stores[0].FileSHA256 {
		t.Fatal("test gzip header mutation changed decoded bytes")
	}
	if err := os.WriteFile(compressed, data, 0600); err != nil {
		t.Fatal(err)
	}
	badTarget := t.TempDir()
	if err := RestorePreMigrationSnapshot(t.Context(), snapshot, badTarget); err == nil ||
		!strings.Contains(err.Error(), "源快照文件哈希/大小") {
		t.Fatalf("accepted encoded digest mismatch: %v", err)
	}
	if entries, err := os.ReadDir(badTarget); err != nil || len(entries) != 0 {
		t.Fatalf("gzip failure left restore files: %v, %v", entries, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := PrepareCompressedMigrationSnapshot(ctx, mainPath, facts, filepath.Join(dir, "cancelled"), mainPath, facts); err == nil {
		t.Fatal("cancel ignored")
	}
}
