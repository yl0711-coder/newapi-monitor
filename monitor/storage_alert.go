package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

// Storage alerts: a full disk has stopped Monitor before, and a backup that
// silently stops leaving this host is noticed only when it is needed. Both are
// mailed whenever alerting is on; they have no separate switch, so turning off
// the noisier categories cannot hide them.
const (
	storageAlertPrefix          = "storage_"
	storageAlertEvery           = 5 * time.Minute
	storageAlertCooldownMin     = 6 * 60
	storageAlertRetryMin        = 30 // after a mail that could not be sent
	storageCriticalPercent      = 85
	hostCheckReportName         = ".host-check.json"
	hostCheckReportStaleSeconds = 3600
)

// storageInCooldown keeps a delivered alert quiet for hours, but a mail that
// failed to go out only briefly: nobody has been told yet.
func (m *Monitor) storageInCooldown(kind, target string, now int64) bool {
	return m.alertLoggedSince(kind, target, now-storageAlertCooldownMin*60) ||
		m.alertLoggedSince(kind+"_FAILED", target, now-storageAlertRetryMin*60)
}

func (m *Monitor) alertLoggedSince(kind, target string, since int64) bool {
	var count int64
	m.storeDB.Model(&AlertLog{}).Where("kind = ? AND target = ? AND ts > ?", kind, target, since).Count(&count)
	return count > 0
}

// hostCheckReport is written into the backup directory by the host's own
// check. It covers what the container cannot see: off-host backup copies.
type hostCheckReport struct {
	At       int64             `json:"at"`
	Problems []hostCheckReason `json:"problems"`
}

type hostCheckReason struct {
	Key  string `json:"key"`
	Text string `json:"text"`
}

// diskUsedPercent matches df: space reserved for root counts as neither used nor free.
func diskUsedPercent(used, avail, more uint64) float64 {
	if used+avail == 0 {
		return 0
	}
	return 100 * float64(used+more) / float64(used+avail)
}

func statDisk(dir string) (used, avail uint64, err error) {
	var fs syscall.Statfs_t
	if err := syscall.Statfs(dir, &fs); err != nil {
		return 0, 0, err
	}
	size := uint64(fs.Bsize)
	return (fs.Blocks - fs.Bfree) * size, fs.Bavail * size, nil
}

// storageAdmitsBackup refuses a full online backup that would push the disk
// past the configured limit. The live service matters more than one more copy.
func (m *Monitor) storageAdmitsBackup(dir string, sourceBytes int64) error {
	limit := m.cfg.StorageLimitPercent
	if limit <= 0 {
		return nil
	}
	used, avail, err := statDisk(dir)
	if err != nil {
		return err
	}
	if after := diskUsedPercent(used, avail, uint64(max(sourceBytes, 0))); after > float64(limit) {
		return fmt.Errorf("备份后磁盘将用到 %.0f%%，超过上限 %d%%，本次不备份", after, limit)
	}
	return nil
}

func (m *Monitor) runStorageWatchdog(ctx context.Context) {
	ticker := time.NewTicker(storageAlertEvery)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			m.evaluateStorageAlerts(now.Unix())
		}
	}
}

func (m *Monitor) evaluateStorageAlerts(now int64) {
	if m.cfg.AlertsDisabled || !storeUsesFile(m.cfg.StorePath) {
		return
	}
	c := m.loadAlertConfig()
	if !c.Enabled || c.SMTPHost == "" || c.Recipients == "" {
		return
	}
	if used, avail, err := statDisk(filepath.Dir(m.cfg.StorePath)); err != nil {
		slog.Warn("读取磁盘用量失败", "err", err)
	} else {
		m.evaluateDiskAlert(c, diskUsedPercent(used, avail, 0), avail, now)
	}
	if !m.cfg.StoreBackupEnabled {
		return
	}
	if failed := m.storeBackupSetLastFailure.Load(); failed > m.storeBackupSetLastSuccess.Load() {
		m.fire(c, storageAlertPrefix+"backup_failed", "", "数据库备份失败",
			"最近一次数据库备份没有完成，程序会自动重试。线上服务不受影响，请检查磁盘空间和运行日志。", now)
	}
	m.evaluateHostCheck(c, now)
}

func (m *Monitor) evaluateDiskAlert(c AlertConfig, percent float64, avail uint64, now int64) {
	limit := m.cfg.StorageLimitPercent
	if limit <= 0 || percent < float64(limit) {
		return
	}
	// Separate kinds: reaching the critical level is mailed at once, even
	// while the first warning is still in its cooldown.
	kind, title := storageAlertPrefix+"disk_high", "磁盘空间偏紧"
	if percent >= storageCriticalPercent {
		kind, title = storageAlertPrefix+"disk_critical", "磁盘空间严重不足"
	}
	m.fire(c, kind, "", fmt.Sprintf("%s：已用 %.0f%%", title, percent),
		fmt.Sprintf("Monitor 所在磁盘已用 %.0f%%，还剩 %.1f GB。超过 %d%% 时会暂停新的数据库备份，请尽快清理。",
			percent, float64(avail)/(1<<30), limit), now)
}

func (m *Monitor) evaluateHostCheck(c AlertConfig, now int64) {
	raw, err := readSnapshotControlFile(filepath.Join(m.storeBackupDir(), hostCheckReportName))
	if errors.Is(err, os.ErrNotExist) {
		return // no host check installed
	}
	var report hostCheckReport
	if err == nil {
		err = json.Unmarshal(raw, &report)
	}
	if err != nil || now-report.At > hostCheckReportStaleSeconds {
		m.fire(c, storageAlertPrefix+"host_check", "", "服务器巡检没有更新",
			"超过 1 小时没有收到服务器巡检结果，备份外传是否正常暂时无法确认。请检查服务器上的巡检任务。", now)
		return
	}
	for _, p := range report.Problems {
		if strings.HasPrefix(p.Key, "backup.") {
			m.fire(c, storageAlertPrefix+"backup_delivery", p.Key, "备份异常", p.Text, now)
		}
	}
}
