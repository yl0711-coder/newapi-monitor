package monitor

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type startupPhaseHandler struct {
	mu      sync.Mutex
	records []slog.Record
	onLog   func(slog.Record)
}

func (h *startupPhaseHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h *startupPhaseHandler) WithAttrs([]slog.Attr) slog.Handler       { return h }
func (h *startupPhaseHandler) WithGroup(string) slog.Handler            { return h }
func (h *startupPhaseHandler) Handle(_ context.Context, record slog.Record) error {
	h.mu.Lock()
	h.records = append(h.records, record.Clone())
	h.mu.Unlock()
	if h.onLog != nil {
		h.onLog(record)
	}
	return nil
}

func startupRecordString(record slog.Record, name string) string {
	var value string
	record.Attrs(func(a slog.Attr) bool {
		if a.Key == name {
			value = a.Value.String()
		}
		return true
	})
	return value
}

func TestStartupCancelAtSnapshotBoundariesKeepsSourcesAndReleasesBothLocks(t *testing.T) {
	for _, point := range []struct{ phase, role, event string }{
		{"source_wal_checkpoint", "facts", "finish"},
		{"source_write_gate", "main", "start"}, {"source_write_gate", "facts", "start"},
		{"source_integrity", "main", "finish"}, {"source_inventory", "facts", "finish"},
		{"snapshot_copy", "main", "finish"}, {"snapshot_fsync", "facts", "finish"},
		{"snapshot_digest", "facts", "finish"}, {"snapshot_manifest_sync", "pair", "finish"},
		{"snapshot_publish", "pair", "start"},
	} {
		t.Run(point.phase+"/"+point.role, func(t *testing.T) {
			dir := t.TempDir()
			mainPath, factsPath := filepath.Join(dir, "main.db"), filepath.Join(dir, "facts.db")
			main := createLegacyWALStore(t, mainPath, legacyMainSchema, "INSERT INTO legacy_guard VALUES(1,'safe')")
			facts := createLegacyWALStore(t, factsPath, legacyFactsSchema, "INSERT INTO legacy_facts_guard VALUES(1,'safe')")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			fired := false
			h := &startupPhaseHandler{onLog: func(r slog.Record) {
				if startupRecordString(r, "phase") == point.phase && startupRecordString(r, "role") == point.role && startupRecordString(r, "event") == point.event {
					fired = true
					cancel()
				}
			}}
			m := &Monitor{cfg: Settings{StorePath: mainPath, UsageFactsStorePath: factsPath, StoreBackupDir: filepath.Join(dir, "backups")},
				startupTimer: &startupTimer{start: time.Now(), last: time.Now(), logger: slog.New(h)}}
			err := m.openStore(mainPath, ctx)
			if !fired || !errors.Is(err, context.Canceled) {
				t.Fatalf("did not cancel at exact boundary: fired=%v err=%v", fired, err)
			}
			if m.storeDB != nil || m.usageFactsDB != nil || sqliteHasColumn(t, main, "metric_samples", "traffic_class_version") {
				t.Fatal("canceled pre-migration gate entered migration")
			}
			for _, name := range []string{preMigrationReadyName, preMigrationRestoreReadyName} {
				if paths, _ := filepath.Glob(filepath.Join(dir, "backups", "*", name)); len(paths) != 0 {
					t.Fatalf("canceled pair published readiness: %v", paths)
				}
			}
			if _, found, err := readPreMigrationPlanReference(m.cfg.StoreBackupDir, mainPath, factsPath); err != nil || found {
				t.Fatalf("canceled pair published reference: found=%v err=%v", found, err)
			}
			writeCtx, stop := context.WithTimeout(t.Context(), 3*time.Second)
			defer stop()
			for _, item := range []struct {
				path, table string
			}{{mainPath, "legacy_guard"}, {factsPath, "legacy_facts_guard"}} {
				db := openReadOnlyTestStore(t, item.path)
				var value string
				if err := db.QueryRowContext(writeCtx, "SELECT value FROM "+item.table+" WHERE id=1").Scan(&value); err != nil || value != "safe" {
					t.Fatalf("cancellation changed committed source content: value=%q err=%v", value, err)
				}
			}
			if _, err := main.ExecContext(writeCtx, "UPDATE legacy_guard SET value='still-safe' WHERE id=1"); err != nil {
				t.Fatalf("main lock leaked: %v", err)
			}
			if _, err := facts.ExecContext(writeCtx, "UPDATE legacy_facts_guard SET value='still-safe' WHERE id=1"); err != nil {
				t.Fatalf("facts lock leaked: %v", err)
			}
		})
	}
}

func TestStartupCancelPinnedVerificationDoesNotReplaceOriginalReference(t *testing.T) {
	main, facts, backups, _, _ := pinnedDigestFixture(t)
	refPath := filepath.Join(backups, preMigrationReferenceName(main, facts))
	before, err := os.ReadFile(refPath)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	h := &startupPhaseHandler{onLog: func(r slog.Record) {
		if startupRecordString(r, "phase") == "pinned_snapshot_verification" && startupRecordString(r, "event") == "start" {
			cancel()
		}
	}}
	m := &Monitor{cfg: Settings{StorePath: main, UsageFactsStorePath: facts, StoreBackupDir: backups},
		startupTimer: &startupTimer{start: time.Now(), last: time.Now(), logger: slog.New(h)}}
	if err := m.openStore(main, ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("pinned verification ignored cancellation: %v", err)
	}
	after, err := os.ReadFile(refPath)
	if err != nil || string(before) != string(after) {
		t.Fatal("cancellation rewrote pinned rollback reference")
	}
}

func TestStartupCanceledSnapshotCanRestartWithVerifiedRollbackPoint(t *testing.T) {
	for _, event := range []string{"start", "finish"} {
		t.Run(event, func(t *testing.T) {
			dir := t.TempDir()
			mainPath, factsPath := filepath.Join(dir, "main.db"), filepath.Join(dir, "facts.db")
			main := createLegacyWALStore(t, mainPath, legacyMainSchema, "INSERT INTO legacy_guard VALUES(1,'safe')")
			createLegacyWALStore(t, factsPath, legacyFactsSchema, "INSERT INTO legacy_facts_guard VALUES(1,'safe')")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			fired := false
			h := &startupPhaseHandler{onLog: func(r slog.Record) {
				if startupRecordString(r, "phase") == "snapshot_publish" && startupRecordString(r, "event") == event {
					fired = true
					cancel()
				}
			}}
			cfg := Settings{StorePath: mainPath, UsageFactsStorePath: factsPath, StoreBackupDir: filepath.Join(dir, "backups")}
			first := &Monitor{cfg: cfg, startupTimer: &startupTimer{start: time.Now(), last: time.Now(), logger: slog.New(h)}}
			if err := first.openStore(mainPath, ctx); !fired || !errors.Is(err, context.Canceled) {
				t.Fatalf("publication cancellation not observed: fired=%v err=%v", fired, err)
			}
			if sqliteHasColumn(t, main, "metric_samples", "traffic_class_version") {
				t.Fatal("cancellation entered migration")
			}
			before, found, err := readPreMigrationPlanReference(cfg.StoreBackupDir, mainPath, factsPath)
			if err != nil || found != (event == "finish") {
				t.Fatalf("wrong publication state: found=%v err=%v", found, err)
			}
			retry := &Monitor{cfg: cfg}
			defer retry.Close()
			if err := retry.openStore(mainPath, t.Context()); err != nil {
				t.Fatalf("next startup could not recover from cancellation: %v", err)
			}
			after, found, err := readPreMigrationPlanReference(cfg.StoreBackupDir, mainPath, factsPath)
			if err != nil || !found || (event == "finish" && before != after) {
				t.Fatalf("restart replaced a published rollback reference: found=%v err=%v", found, err)
			}
			manifest, _, err := loadPreMigrationSnapshot(t.Context(), filepath.Join(cfg.StoreBackupDir, after.SnapshotDir), after.ManifestSHA256)
			if err != nil || len(manifest.Stores) != 2 {
				t.Fatalf("restart did not preserve a verified pair: stores=%d err=%v", len(manifest.Stores), err)
			}
			if !sqliteHasColumn(t, main, "metric_samples", "traffic_class_version") {
				t.Fatal("retry did not finish normal migration")
			}
		})
	}
}
