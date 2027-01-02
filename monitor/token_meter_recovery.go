package monitor

import (
	"errors"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"gorm.io/gorm"
)

// Existing tables no longer owned by this version may contain new audit or
// notification records. Keep the rows in the main DB (and its backups).
// Release named indexes/triggers for the next rollback; never fire triggers
// or copy possibly conflicting rows into the active ledger.
func archiveRollbackMeter(main *gorm.DB) error {
	prefix := fmt.Sprintf("rollback_%d_", time.Now().UnixNano())
	err := main.Transaction(func(tx *gorm.DB) error {
		tables, err := tokenMeterSchemaTables(tx)
		if err != nil {
			return err
		}
		var objects []tokenMeterSchemaObject
		if err := tx.Raw("SELECT type,name FROM sqlite_master WHERE type IN ('trigger','index') AND (tbl_name GLOB 'token_meter_*' OR tbl_name='ac_token_publication') AND sql IS NOT NULL ORDER BY type DESC,name").Scan(&objects).Error; err != nil {
			return err
		}
		for _, o := range objects {
			kind := "INDEX"
			if o.Type == "trigger" {
				kind = "TRIGGER"
			}
			if err := tx.Exec("DROP " + kind + " " + quoteTokenMeterIdent(o.Name)).Error; err != nil {
				return err
			}
		}
		for _, t := range tables {
			if err := tx.Exec("ALTER TABLE " + quoteTokenMeterIdent(t.Name) + " RENAME TO " + quoteTokenMeterIdent(prefix+t.Name)).Error; err != nil {
				return err
			}
		}
		return nil
	})
	if err == nil {
		slog.Warn("回滚期间计量表已封存，需独立核对；未覆盖当前计量记录", "prefix", prefix)
	}
	return err
}

func (m *Monitor) tokenMeterCopyRoom() error {
	if err := m.tokenMeterDiskRoom(); err != nil {
		return err
	}
	// Use the main file + WAL as a conservative upper bound on source size.
	source, err := storeBackupSourceBytes(m.cfg.StorePath)
	if err != nil {
		return err
	}
	var fs syscall.Statfs_t
	if err := syscall.Statfs(filepath.Dir(m.cfg.TokenMeterStorePath), &fs); err != nil {
		return err
	}
	free := int64(fs.Bavail * uint64(fs.Bsize))
	if free < source+(8<<30)+(256<<20) {
		return errTokenMeterCapacity
	}
	return nil
}

// A rollback during an interrupted copy can modify existing records without
// changing row counts. Compare any durable prefix before resuming by rowid.
func verifyMeterCopyPrefix(conn *gorm.DB, name string, plan tokenMeterCopyPlan) error {
	var exists int
	if err := conn.Raw("SELECT EXISTS(SELECT 1 FROM main." + name + ")").Scan(&exists).Error; err != nil || exists == 0 {
		return err
	}
	var columns []struct {
		Name string
		PK   int
	}
	if err := conn.Raw("PRAGMA main.table_info(" + name + ")").Scan(&columns).Error; err != nil {
		return err
	}
	var equal, key []string
	for _, c := range columns {
		q := quoteTokenMeterIdent(c.Name)
		test := "s." + q + " IS t." + q
		equal = append(equal, test)
		if plan.withoutRowID && c.PK != 0 {
			key = append(key, test)
		}
	}
	if !plan.withoutRowID {
		key = []string{"s.rowid=t.rowid"}
	}
	if len(key) == 0 || len(equal) == 0 {
		return errors.New("计量断点缺少校验字段")
	}
	query := "SELECT EXISTS(SELECT 1 FROM main." + name + " t WHERE NOT EXISTS(SELECT 1 FROM legacy." + name + " s WHERE " + strings.Join(key, " AND ") + " AND " + strings.Join(equal, " AND ") + "))"
	var mismatch int
	if err := conn.Raw(query).Scan(&mismatch).Error; err != nil {
		return err
	}
	if mismatch != 0 {
		return errors.New("计量断点与原表内容不一致，已暂停迁移并保留原表")
	}
	return nil
}
