package monitor

import (
	"context"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestRestorePreMigrationRechecksDurableTarget(t *testing.T) {
	dir := t.TempDir()
	mainPath, factsPath := filepath.Join(dir, "monitor.db"), filepath.Join(dir, "usage-facts.db")
	mainDB := createLegacyWALStore(t, mainPath, legacyMainSchema, "INSERT INTO legacy_guard VALUES(1,'restore-main')")
	factsDB := createLegacyWALStore(t, factsPath, legacyFactsSchema, "INSERT INTO legacy_facts_guard VALUES(1,'restore-facts')")
	defer mainDB.Close()
	defer factsDB.Close()
	m := &Monitor{cfg: Settings{StorePath: mainPath, UsageFactsStorePath: factsPath, StoreBackupDir: filepath.Join(dir, "backups")}}
	result, err := m.createPreMigrationSnapshot(t.Context(), mainPath, factsPath, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	manifest, _, err := verifyPreMigrationSnapshotMode(t.Context(), result.SnapshotDir, "", snapshotFilesSized)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, want string
	}{
		{"wrong source hash", "源快照文件哈希/大小"},
		{"bad SQLite with matching hash", "快照 quick_check 失败"},
		{"wrong declared row count", "恢复后 facts 校验失败"},
		{"unexpected live journal", "封存快照包含异常 SQLite 边文件"},
		{"cancelled", "context canceled"},
		{"reserved final name", "store 恢复文件名冲突"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := t.TempDir()
			target := t.TempDir()
			testManifest := manifest
			testManifest.Stores = append([]preMigrationSnapshotStore(nil), manifest.Stores...)
			for i := range testManifest.Stores {
				s := &testManifest.Stores[i]
				if !s.Present {
					t.Fatal("expected both fixture stores")
				}
				data, err := os.ReadFile(filepath.Join(result.SnapshotDir, s.SnapshotFile))
				if err != nil {
					t.Fatal(err)
				}
				path := filepath.Join(input, s.SnapshotFile)
				if s.Role == "facts" {
					switch tc.name {
					case "wrong source hash", "bad SQLite with matching hash":
						data[0] ^= 1 // preserve size, but invalidate the SQLite header
					case "wrong declared row count":
						s.TableRows = maps.Clone(s.TableRows)
						s.TableRows["legacy_facts_guard"]++
					case "unexpected live journal":
						if err := os.WriteFile(path+"-journal", []byte("not sealed"), 0600); err != nil {
							t.Fatal(err)
						}
					case "reserved final name":
						s.SourceFile = preMigrationRestoreReadyName
					}
				}
				if err := os.WriteFile(path, data, 0600); err != nil {
					t.Fatal(err)
				}
				if s.Role == "facts" && tc.name == "bad SQLite with matching hash" {
					s.FileSHA256, _, err = fileSHA256(path)
					if err != nil {
						t.Fatal(err)
					}
				}
			}
			if _, err := marshalAndSyncSnapshotManifest(input, testManifest); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tc.name == "cancelled" {
				cancel()
			}
			err := RestorePreMigrationSnapshot(ctx, input, target)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("expected %q, got %v", tc.want, err)
			}
			entries, err := os.ReadDir(target)
			if err != nil || len(entries) != 0 {
				t.Fatalf("failed two-store restore left entries: %v, %v", entries, err)
			}
		})
	}
}

func TestRestoreReadyDoesNotOverwrite(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, preMigrationRestoreReadyName)
	if err := os.WriteFile(path, []byte("other writer"), 0600); err != nil {
		t.Fatal(err)
	}
	if created, err := writePreMigrationRestoreReady(dir, "other hash"); created || !errors.Is(err, os.ErrExist) {
		t.Fatalf("existing marker must not give ownership: created=%t err=%v", created, err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "other writer" {
		t.Fatalf("existing marker changed: %q, %v", got, err)
	}
}

type migrationRestoreTestWriter func([]byte) (int, error)

func (w migrationRestoreTestWriter) Write(p []byte) (int, error) { return w(p) }

func TestCopyVerifiedRestoreMemberRejectsSourceChangeDuringCopy(t *testing.T) {
	dir := t.TempDir()
	path, replacement := filepath.Join(dir, "source.db"), filepath.Join(dir, "replacement.db")
	// Identical size, bytes and mtime cannot stand in for the opened inode.
	for _, p := range []string{path, replacement} {
		if err := os.WriteFile(p, []byte("standalone data"), 0600); err != nil {
			t.Fatal(err)
		}
		fixed := time.Unix(1700000000, 0)
		if err := os.Chtimes(p, fixed, fixed); err != nil {
			t.Fatal(err)
		}
	}
	digest, n, err := fileSHA256(path)
	if err != nil {
		t.Fatal(err)
	}
	out := migrationRestoreTestWriter(func(p []byte) (int, error) {
		return len(p), os.Rename(replacement, path)
	})
	err = copyVerifiedRestoreMember(t.Context(), out, path, preMigrationSnapshotStore{SizeBytes: n, FileSHA256: digest})
	if err == nil || !strings.Contains(err.Error(), "源快照文件在读取期间变化") {
		t.Fatalf("expected changed source identity to be rejected, got %v", err)
	}
}
