package monitor

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func offloadTestSnapshot(t *testing.T, dir string, edit func(*snapshotOffloadRecord)) {
	t.Helper()
	hash, _, err := fileSHA256Context(t.Context(), filepath.Join(dir, preMigrationManifestName))
	if err != nil {
		t.Fatal(err)
	}
	record := snapshotOffloadRecord{FormatVersion: 1, SnapshotDir: filepath.Base(dir), ManifestSHA256: hash}
	if edit != nil {
		edit(&record)
	}
	raw, _ := json.Marshal(record)
	if err := os.WriteFile(filepath.Join(dir, preMigrationOffloadName), raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

func removeSnapshotStores(t *testing.T, dir string) {
	t.Helper()
	for _, name := range []string{preMigrationMainSnapshotName, preMigrationFactsSnapshotName} {
		if err := os.Remove(filepath.Join(dir, name)); err != nil {
			t.Fatal(err)
		}
	}
}

func TestStartupWithoutOffloadedSnapshotFiles(t *testing.T) {
	f := newReleaseWindowFixture(t)
	first, err := f.monitor(nil).createPreMigrationSnapshot(t.Context(), f.mainPath, f.factsPath, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	restart := func() (preMigrationSnapshotResult, *Monitor, error) {
		m := f.monitor(nil)
		r, err := m.createPreMigrationSnapshot(t.Context(), f.mainPath, f.factsPath, time.Now())
		return r, m, err
	}
	removeSnapshotStores(t, first.SnapshotDir)
	if _, _, err := restart(); err == nil {
		t.Fatal("missing files without a record must refuse startup")
	}
	for name, edit := range map[string]func(*snapshotOffloadRecord){
		"hash":    func(r *snapshotOffloadRecord) { r.ManifestSHA256 = "00" },
		"dir":     func(r *snapshotOffloadRecord) { r.SnapshotDir = "pre-migrate-other" },
		"version": func(r *snapshotOffloadRecord) { r.FormatVersion = 2 },
	} {
		offloadTestSnapshot(t, first.SnapshotDir, edit)
		if _, _, err := restart(); err == nil {
			t.Fatalf("%s: a foreign record must refuse startup", name)
		}
	}
	offloadTestSnapshot(t, first.SnapshotDir, nil)
	again, m, err := restart()
	if err != nil || !again.Reused || again.SnapshotDir != first.SnapshotDir {
		t.Fatalf("%+v %v", again, err)
	}
	if !again.checkedPath(f.mainPath) || !again.checkedPath(f.factsPath) {
		t.Fatal("live stores were not checked")
	}
	if m.takePendingSnapshotVerification() != "" {
		t.Fatal("nothing is left to verify in the background")
	}
	if err := RestorePreMigrationSnapshot(t.Context(), first.SnapshotDir, filepath.Join(t.TempDir(), "restore")); err == nil {
		t.Fatal("restore must need the files")
	}

	// The next release still pins its own full snapshot.
	now := time.Now()
	writeTestReleaseMarker(t, f.backupDir, f.marker(t, true, now, testInode(t, f.mainPath)))
	fresh, err := f.monitor(nil).createPreMigrationSnapshot(t.Context(), f.mainPath, f.factsPath, now.Add(time.Second))
	if err != nil || fresh.Reused || fresh.SnapshotDir == first.SnapshotDir {
		t.Fatalf("%+v %v", fresh, err)
	}

	// A lost live store is still caught without the snapshot files.
	offloadTestSnapshot(t, fresh.SnapshotDir, nil)
	removeSnapshotStores(t, fresh.SnapshotDir)
	_ = f.main.Close()
	for _, suffix := range []string{"", "-wal", "-shm"} {
		_ = os.Remove(f.mainPath + suffix)
	}
	if _, _, err := restart(); err == nil {
		t.Fatal("a missing live store must refuse startup")
	}
}
