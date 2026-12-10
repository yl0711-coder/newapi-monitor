package monitor

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"

	"gorm.io/gorm"
)

// All figures describe the database filesystem. Existing files already reduce
// AvailableBytes. Future backup space is reserved without assuming compression;
// only the maintenance path's verified backup removes that extra reservation.
type StoreVacuumSpacePlan struct {
	DatabaseBytes         int64 `json:"database_bytes"`
	WALBytes              int64 `json:"wal_bytes"`
	ReusableBytes         int64 `json:"reusable_bytes"`
	AvailableBytes        int64 `json:"available_bytes"`
	BackupAdditionalBytes int64 `json:"backup_additional_bytes"`
	OutputBudgetBytes     int64 `json:"output_budget_bytes"`
	TemporaryBudgetBytes  int64 `json:"temporary_budget_bytes"`
	WALGrowthBudgetBytes  int64 `json:"wal_growth_budget_bytes"`
	ReserveBytes          int64 `json:"reserve_bytes"`
	RequiredFreeBytes     int64 `json:"required_free_bytes"`
	PeakBytes             int64 `json:"peak_bytes"`
	Fits                  bool  `json:"fits"`
}

func storeVacuumSpacePlan(tx *gorm.DB, path string) (StoreVacuumSpacePlan, error) {
	var pages, free, pageSize int64
	for q, dest := range map[string]*int64{"PRAGMA page_count": &pages, "PRAGMA freelist_count": &free, "PRAGMA page_size": &pageSize} {
		if err := tx.Raw(q).Scan(dest).Error; err != nil {
			return StoreVacuumSpacePlan{}, err
		}
	}
	var disk syscall.Statfs_t
	if err := syscall.Statfs(filepath.Dir(path), &disk); err != nil {
		return StoreVacuumSpacePlan{}, err
	}
	wal := int64(0)
	if st, err := os.Stat(path + "-wal"); err == nil {
		wal = st.Size()
	} else if !errors.Is(err, os.ErrNotExist) {
		return StoreVacuumSpacePlan{}, err
	}
	if pages < 0 || pageSize <= 0 || free < 0 || free > pages {
		return StoreVacuumSpacePlan{}, errors.New("invalid SQLite page counts")
	}
	p := StoreVacuumSpacePlan{DatabaseBytes: pages * pageSize, ReusableBytes: free * pageSize, WALBytes: wal,
		AvailableBytes: int64(disk.Bavail * uint64(disk.Bsize)), ReserveBytes: 8 << 30, WALGrowthBudgetBytes: 256 << 20}
	p.OutputBudgetBytes = p.DatabaseBytes - p.ReusableBytes + 64<<20
	p.TemporaryBudgetBytes = p.OutputBudgetBytes
	p.RequiredFreeBytes = p.OutputBudgetBytes + p.TemporaryBudgetBytes + p.WALGrowthBudgetBytes + p.ReserveBytes
	p.PeakBytes = p.DatabaseBytes + wal + p.RequiredFreeBytes
	p.Fits = p.AvailableBytes >= p.RequiredFreeBytes
	return p, nil
}
