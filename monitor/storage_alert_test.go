package monitor

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func storageAlertFixture(t *testing.T) (*Monitor, *[]string) {
	t.Helper()
	m := newTestMonitor(t)
	dir := t.TempDir()
	m.cfg.StorePath, m.cfg.StoreBackupDir = filepath.Join(dir, "monitor.db"), dir
	m.cfg.StoreBackupEnabled, m.cfg.AlertsDisabled = true, false
	c := defaultAlertConfig()
	c.Enabled, c.SMTPHost, c.Recipients = true, "smtp.invalid", "ops@example.com"
	c.ServerAlertsEnabled, c.ModelAlertsEnabled = false, false
	if err := m.saveAlertConfig(c); err != nil {
		t.Fatal(err)
	}
	var sent []string
	old := alertSendMail
	alertSendMail = func(_ AlertConfig, subject, body string) error {
		sent = append(sent, subject+"|"+body)
		return nil
	}
	t.Cleanup(func() { alertSendMail = old })
	return m, &sent
}

func TestStorageLimitStopsBackupBeforeDiskFills(t *testing.T) {
	m := &Monitor{}
	dir := t.TempDir()
	if err := m.storageAdmitsBackup(dir, 1<<60); err != nil {
		t.Fatalf("limit 0 must stay off: %v", err)
	}
	m.cfg.StorageLimitPercent = 100
	if err := m.storageAdmitsBackup(dir, 1); err != nil {
		t.Fatal(err)
	}
	if err := m.storageAdmitsBackup(dir, 1<<60); err == nil {
		t.Fatal("a backup larger than the disk was admitted")
	}
	if got := diskUsedPercent(28, 49, 10); got < 49 || got > 50 {
		t.Fatalf("percent=%v", got)
	}
	source := filepath.Join(dir, "monitor.db")
	createLegacyWALStore(t, source, legacyMainSchema, "INSERT INTO legacy_guard(id,value) VALUES(1,'safe')")
	m.cfg.StorePath, m.cfg.StoreBackupDir, m.cfg.StorageLimitPercent = source, filepath.Join(dir, "backups"), 1
	if used, avail, err := statDisk(dir); err != nil || diskUsedPercent(used, avail, 0) <= 1 {
		t.Skip("disk is practically empty")
	}
	if _, err := m.createStoreBackupSet(t.Context(), time.Now(), true, false); err == nil || !strings.Contains(err.Error(), "超过上限") {
		t.Fatalf("err=%v", err)
	}
	if m.storeBackupSetLastFailure.Load() == 0 {
		t.Fatal("a refused backup must count as failed")
	}
	if files, _ := filepath.Glob(filepath.Join(dir, "backups", "*")); len(files) != 0 {
		t.Fatalf("left files: %v", files)
	}
}

func TestDiskAlertMailsOncePerLevel(t *testing.T) {
	m, sent := storageAlertFixture(t)
	m.cfg.StorageLimitPercent = 70
	c := m.loadAlertConfig()
	for i, step := range []struct {
		percent float64
		at      int64
		want    int
	}{{69, 1e9, 0}, {72, 1e9, 1}, {73, 1e9 + 3600, 1}, {86, 1e9 + 3700, 2}, {86, 1e9 + 7200, 2}, {72, 1e9 + 7*3600, 3}} {
		m.evaluateDiskAlert(c, step.percent, 5<<30, step.at)
		if len(*sent) != step.want {
			t.Fatalf("step %d: %d mails, want %d: %v", i, len(*sent), step.want, *sent)
		}
	}
	if !strings.Contains((*sent)[1], "严重不足") {
		t.Fatalf("%v", *sent)
	}
}

func TestStorageAlertRetriesSoonAfterFailedMail(t *testing.T) {
	m, sent := storageAlertFixture(t)
	m.cfg.StorageLimitPercent = 70
	c, ok := m.loadAlertConfig(), alertSendMail
	alertSendMail = func(AlertConfig, string, string) error { return errors.New("smtp down") }
	m.evaluateDiskAlert(c, 75, 1, 1e9)
	alertSendMail = ok
	m.evaluateDiskAlert(c, 75, 1, 1e9+600)
	if len(*sent) != 0 {
		t.Fatal("retried too early")
	}
	m.evaluateDiskAlert(c, 75, 1, 1e9+1900)
	if len(*sent) != 1 {
		t.Fatal("not retried")
	}
}

func TestBackupFailureAndHostCheckAlerts(t *testing.T) {
	m, sent := storageAlertFixture(t)
	const now = int64(2e9)
	report := func(at int64, problems ...hostCheckReason) {
		raw, _ := json.Marshal(hostCheckReport{At: at, Problems: problems})
		if err := os.WriteFile(filepath.Join(m.cfg.StoreBackupDir, hostCheckReportName), raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	expect := func(step string, want int, text string) {
		t.Helper()
		if len(*sent) != want || want > 0 && !strings.Contains((*sent)[want-1], text) {
			t.Fatalf("%s: %v", step, *sent)
		}
	}
	m.evaluateStorageAlerts(now)
	expect("nothing wrong, no host check installed", 0, "")
	report(now, hostCheckReason{"reboot", "x"})
	m.evaluateStorageAlerts(now)
	expect("not a backup problem", 0, "")
	report(now, hostCheckReason{"backup.offsite", "S3 <b>"})
	m.evaluateStorageAlerts(now)
	expect("delivery problem", 1, "S3 <b>")
	report(now - 7200)
	m.evaluateStorageAlerts(now)
	expect("stale report", 2, "巡检")
	report(now)
	m.storeBackupSetLastFailure.Store(5)
	m.evaluateStorageAlerts(now)
	expect("failed backup", 3, "备份失败")
	m.storeBackupSetLastSuccess.Store(6)
	m.evaluateStorageAlerts(now + 7*3600)
	expect("report is stale again", 4, "巡检")
	m.cfg.AlertsDisabled = true
	m.storeBackupSetLastFailure.Store(7)
	m.evaluateStorageAlerts(now + 86400)
	expect("alerts disabled", 4, "巡检")
}
