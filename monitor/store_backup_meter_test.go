package monitor

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestRuntimeBackupSetMeterRoundTrip(t *testing.T) {
	p := newTokenMeterStorePaths(t)
	m := openTokenMeterTestStore(t, p, p.meter)
	defer closeTokenMeterTestStore(t, m)
	m.cfg.StoreBackupEnabled = true
	m.cfg.StoreBackupDir = t.TempDir()
	m.cfg.StoreBackupRetention = 2
	seedLegacyTokenMeter(t, m.tokenMeterDB, 9)
	now := time.Now().Add(-time.Minute)
	m.tokenMeterMigrating.Store(true)
	if _, err := m.createStoreBackupSet(t.Context(), now, true, true); err == nil {
		t.Fatal("backed up unfinished migration")
	}
	m.tokenMeterMigrating.Store(false)
	path, err := m.createStoreBackupSet(t.Context(), now, true, true)
	if err != nil {
		t.Fatal(err)
	}
	manifest, err := verifyStoreBackupSetManifest(t.Context(), path)
	if err != nil || manifest.Meter == nil || manifest.Version != 2 {
		t.Fatalf("meter missing %v", err)
	}
	stamp, err := m.adoptStoreBackupSet(t.Context(), time.Now(), true, true, func(time.Time) bool { return true })
	if err != nil || stamp.Unix() != now.Unix() {
		t.Fatalf("adopt: %v %v", stamp, err)
	}
	dst := t.TempDir()
	if err := RestoreStoreBackupSet(t.Context(), path, dst, "main.db", "facts.db"); err != nil {
		t.Fatal(err)
	}
	rp := tokenMeterStorePaths{filepath.Join(dst, "main.db"), filepath.Join(dst, "facts.db"), filepath.Join(dst, tokenMeterStoreFile)}
	if err := m.preflightStoreRestoreActivation(t.Context(), rp.main, rp.facts); err == nil {
		t.Fatal("wrong meter path accepted")
	}
	act := &Monitor{cfg: Settings{TokenMeterStorePath: rp.meter}}
	if err := act.preflightStoreRestoreActivation(t.Context(), rp.main, rp.facts); err != nil {
		t.Fatal(err)
	}
	fresh := openTokenMeterTestStore(t, rp, rp.meter)
	if got := tokenMeterTableCount(t, fresh.tokenMeterDB, "token_meter_observations"); got != 9 {
		t.Errorf("got %d", got)
	}
	closeTokenMeterTestStore(t, fresh)
	if err := os.Rename(rp.meter, rp.meter+".absent"); err != nil {
		t.Fatal(err)
	}
	if err := act.preflightStoreRestoreActivation(t.Context(), rp.main, rp.facts); err == nil {
		t.Fatal("missing activated meter accepted")
	}
	member := filepath.Join(m.cfg.StoreBackupDir, manifest.Meter.File)
	if err := os.Rename(member, member+".absent"); err != nil {
		t.Fatal(err)
	}
	if _, err := verifyStoreBackupSetManifest(t.Context(), path); err == nil {
		t.Fatal("missing meter accepted")
	}
	manifest.Meter = nil
	if manifest.validMembers() {
		t.Fatal("stripped member accepted")
	}
}
