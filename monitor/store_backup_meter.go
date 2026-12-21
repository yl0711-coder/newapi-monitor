package monitor

import (
	"errors"
	"os"
	"path/filepath"
)

var errMeterBackupWaiting = errors.New("Token 计量迁移尚未完成，暂缓创建整套备份")

// V1 sets have no independent meter. V2 must never silently degrade to V1
// when a member is lost in transport.
func (s storeBackupSetManifest) validMembers() bool {
	if s.Version == storeBackupSetVersion {
		return s.Meter == nil
	}
	if s.Version != storeMeterBackupVersion || s.Main == nil || s.Meter == nil {
		return false
	}
	return s.Meter.File == tokenMeterBackupPrefix+s.SetID+storeBackupSuffix &&
		s.Main.File == storeBackupPrefix+s.SetID+storeBackupSuffix &&
		(s.Facts == nil || s.Facts.File == usageFactsBackupPrefix+s.SetID+storeBackupSuffix)
}

func (s storeBackupRestoreReady) validMembers() bool {
	if s.Version == storeBackupRestoreVersion {
		return s.Meter == nil
	}
	return s.Version == storeMeterBackupVersion && s.Meter != nil && s.Meter.File == tokenMeterStoreFile &&
		s.Main.File != tokenMeterStoreFile && s.Facts.File != tokenMeterStoreFile
}

func (m *Monitor) separateMeterBackup() bool {
	return m.tokenMeterDB != nil && m.tokenMeterDB != m.storeDB && storeUsesFile(m.cfg.TokenMeterStorePath)
}

func (m *Monitor) backupSourcePaths(main, facts bool) []string {
	var paths []string
	if main {
		paths = append(paths, m.cfg.StorePath)
	}
	if facts {
		paths = append(paths, m.cfg.UsageFactsStorePath)
	}
	if main && m.separateMeterBackup() {
		paths = append(paths, m.cfg.TokenMeterStorePath)
	}
	return paths
}

func (m *Monitor) checkMeterActivation(dir string, ready storeBackupRestoreReady) error {
	if ready.Meter == nil {
		return nil
	}
	name := filepath.Join(dir, tokenMeterStoreFile)
	if m.cfg.LocalSnapshotOnly || !sameStorePath(name, m.cfg.TokenMeterStorePath) {
		return errors.New("恢复 Token 计量库路径与启动配置不匹配")
	}
	info, err := os.Lstat(name)
	if err != nil || !info.Mode().IsRegular() || info.Size() == 0 {
		return errors.New("恢复卷缺少有效的 Token 计量库")
	}
	return nil
}
