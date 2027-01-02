package monitor

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Delivery removes a set from this host after both off-host copies verify. A
// release later that day must not copy every database again.
func TestDailyBackupRestartAcceptsDeliveredBackup(t *testing.T) {
	oldStart := storeBackupDailyStartDelay
	storeBackupDailyStartDelay = time.Millisecond
	t.Cleanup(func() { storeBackupDailyStartDelay = oldStart })
	now := time.Now().UTC()
	minute := (now.Hour()*60 + now.Minute() + 24*60 - 1) % (24 * 60)
	for name, tc := range map[string]struct {
		age    time.Duration
		change func(t *testing.T, dir string)
		again  bool
	}{
		"delivered":  {age: 10 * time.Second},
		"older slot": {age: 25 * time.Hour, again: true},
		"no record":  {age: 10 * time.Second, again: true, change: func(t *testing.T, dir string) { rvCheck(t, os.Remove(filepath.Join(dir, storeBackupCompletionName))) }},
		"broken record": {age: 10 * time.Second, again: true, change: func(t *testing.T, dir string) {
			rvCheck(t, os.WriteFile(filepath.Join(dir, storeBackupCompletionName), []byte("{"), 0o600))
		}},
		"other plan": {age: 10 * time.Second, again: true, change: func(t *testing.T, dir string) {
			p := filepath.Join(dir, storeBackupCompletionName)
			raw, err := os.ReadFile(p)
			rvCheck(t, err)
			rvCheck(t, os.WriteFile(p, []byte(strings.Replace(string(raw), `"migration_plan":"`, `"migration_plan":"x`, 1)), 0o600))
		}},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			m := &Monitor{cfg: Settings{StorePath: filepath.Join(dir, "main.db"), UsageFactsStorePath: filepath.Join(dir, "facts.db"), StoreBackupDir: filepath.Join(dir, "backups")}}
			rvCheck(t, m.openStore(m.cfg.StorePath))
			t.Cleanup(m.Close)
			created := now.Add(-tc.age)
			_, err := m.createStoreBackupSet(t.Context(), created, true, true)
			rvCheck(t, err)
			sets, err := filepath.Glob(filepath.Join(m.storeBackupDir(), "*"+created.Format("20060102-150405.000000000")+"*"))
			rvCheck(t, err)
			if len(sets) != 3 {
				t.Fatal("fixture files", sets)
			}
			for _, p := range sets {
				rvCheck(t, os.Remove(p))
			}
			if tc.change != nil {
				tc.change(t, m.storeBackupDir())
			}
			again := &Monitor{cfg: m.cfg, storeDB: m.storeDB, usageFactsDB: m.usageFactsDB}
			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan struct{})
			go func() { again.runDailyStoreBackups(ctx, minute, true, true); close(done) }()
			waitFor(t, "backup health", func() bool { return again.storeBackupSetVerified.Load() })
			cancel()
			<-done
			if n := countBackupSets(t, m.storeBackupDir()); (n == 1) != tc.again || n > 1 {
				t.Fatalf("%d new sets, want another backup: %v", n, tc.again)
			}
			if !tc.again && (again.storeBackupSetLastSuccess.Load() != created.Unix() || again.storeBackupLastSuccess.Load() == 0 || again.usageFactsBackupLastSuccess.Load() == 0) {
				t.Fatal("backup health not restored")
			}
		})
	}
}
